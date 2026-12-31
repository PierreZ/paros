//! [`EvenStores`], the balancer of the tasks that have a store.

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::time::Duration;

use paros_journal::config::Tunables;

use super::carry::Pair;
use super::{Balancer, JournalLoad, Move, Snapshot, Team};
use crate::cell::id::MachineId;
use crate::cell::team::{Loads, Open, open};

/// Evens out the count of nodes, matchmakers and replicas, spares included, over the
/// machines of the cell. A whole journal goes from its [`Team`] to another one, as a shard of
/// `FoundationDB` goes from one server team to another.
///
/// - One journal moves at a time: while one has a target, there is no move.
/// - The targets are the teams that exist, and the one that the cell builds for a new
///   journal now. The module `team` gives both, as for a new journal: two rules would undo
///   each other.
/// - A journal that is not at home goes first. The heals put it on a team that is no target:
///   one with too many or too few spares, or with other spares than a team with the same
///   members. The journal goes to the team with its members, or to one whose machines are all
///   in its own team, or its own team gets the spares that it needs. Or the heals put a
///   replica or a matchmaker on a machine outside the team: this store comes back.
/// - Then the heaviest team gives a journal to the lightest one. When it has none that can
///   go, the next one takes, then the next one gives. The weight of a team is the sum of
///   the stores of its machines.
/// - Each machine that gives stores and the one that takes them end closer to each other
///   than before: the one that takes stays lighter than the other one was.
/// - Only a journal that is whole moves, and each machine of both teams is steady.
/// - A tie goes to the lowest team in the order of its ids, then to the lowest journal.
///
/// The bounds that follow: a move of the first kind leaves one journal less that is not at
/// home, and one of the second kind makes the sum of the squares of the counts
/// smaller and takes no journal from its home, so the moves end. They end when no single move that the
/// rules allow makes the cell more even. The counts can then differ by more than 1, because the
/// stores of a journal move together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvenStores {
    /// A team is a target only when each of its machines answers for this long without a
    /// break.
    pub steady: Duration,
}

impl Default for EvenStores {
    /// With [`Tunables::replica_silence`], the time after which a silent machine loses
    /// its replicas.
    fn default() -> Self {
        Self {
            steady: Tunables::DEFAULT.replica_silence,
        }
    }
}

impl Balancer for EvenStores {
    fn next(&self, cell: &Snapshot) -> Option<Move> {
        if cell.carries() {
            return None;
        }
        let machines = cell.machines();
        let machines = machines.map(|on| (on, cell.steady(on, self.steady), cell.stores(on)));
        let loads = Loads::of_stores(machines);
        let teams: BTreeSet<Team> = cell.teams().cloned().collect();
        // A journal goes only to a team of its own size.
        let sizes: BTreeSet<usize> = teams.iter().map(|team| team.members().len()).collect();
        let sizes = sizes.into_iter();
        let sizes: Vec<Targets> = sizes
            .map(|members| Targets::of(cell, &loads, &teams, members))
            .collect();
        let mut steady = teams.iter().filter(|team| all_steady(&loads, team));
        let mend = steady.find_map(|team| sizes.iter().find_map(|one| one.mend(team)));
        mend.or_else(|| sizes.iter().find_map(Targets::even))
    }
}

/// Whether each machine of `team` is steady.
fn all_steady(loads: &Loads, team: &Team) -> bool {
    !team.machines().any(|on| loads.silent(on))
}

/// The teams that a journal of `members` members can go to.
struct Targets<'a> {
    cell: &'a Snapshot,
    loads: &'a Loads,
    members: usize,
    /// The ones that exist, one for each set of members, in their order.
    teams: Vec<Team>,
    /// The one that the cell builds now.
    new: Option<Team>,
}

impl<'a> Targets<'a> {
    fn of(cell: &'a Snapshot, loads: &'a Loads, teams: &BTreeSet<Team>, members: usize) -> Self {
        let Open { teams, new } = open(loads, teams.clone(), members);
        let steady = |team: &Team| all_steady(loads, team);
        let mut teams: Vec<Team> = teams.into_iter().filter(steady).collect();
        teams.dedup_by(|one, before| one.members() == before.members());
        let new = new.filter(steady);
        let new = new.map(|new| Team::new(new.members().to_vec(), new.spares().to_vec()));
        Self {
            cell,
            loads,
            members,
            teams,
            new,
        }
    }

    /// The count of the stores of `machine`.
    fn stores(&self, machine: MachineId) -> usize {
        self.loads.tasks(machine)
    }

    /// The move that brings a journal of `team` home. A journal is at home on a team that is
    /// a target and has each store of it.
    fn mend(&self, team: &Team) -> Option<Move> {
        if team.members().len() != self.members {
            return None;
        }
        let steady = |one: &&JournalLoad| one.stores().all(|(_, on)| !self.loads.silent(on));
        let (journal, to) = if self.teams.contains(team) {
            (self.cell.strays_of(team).find(steady)?, team.clone())
        } else {
            let home = self.home(team)?;
            (self.cell.whole_of(team).find(steady)?, home)
        };
        Some(Move::Journal {
            journal: journal.journal,
            to,
        })
    }

    /// Where the journals of `team` go when it is no target.
    fn home(&self, team: &Team) -> Option<Team> {
        let on: BTreeSet<MachineId> = team.machines().collect();
        let mut teams = self.teams.iter();
        let same = teams.clone().find(|one| one.members() == team.members());
        let same = same.or_else(|| teams.find(|one| one.machines().all(|one| on.contains(&one))));
        same.cloned().or_else(|| self.made_whole(team))
    }

    /// The members of `team`, with as many spares as the cell gives: its own ones first,
    /// then the lightest machines.
    fn made_whole(&self, team: &Team) -> Option<Team> {
        let free = self.loads.answering();
        let mut spares: Vec<MachineId> = free.filter(|on| !team.members().contains(on)).collect();
        spares.sort_by_key(|on| (!team.spares().contains(on), self.stores(*on), *on));
        let count = self.loads.spares(self.members);
        spares.truncate(count);
        (spares.len() == count).then(|| Team::new(team.members().to_vec(), spares))
    }

    /// The move that makes the cell more even.
    fn even(&self) -> Option<Move> {
        let stores = |team: &Team| team.machines().map(|on| self.stores(on)).sum();
        let weigh = |team| (stores(team), team);
        let mut from: Vec<(usize, &Team)> = self.teams.iter().map(weigh).collect();
        let mut to: Vec<(usize, &Team)> = self.teams.iter().chain(&self.new).map(weigh).collect();
        from.sort_unstable_by_key(|(weight, team)| (Reverse(*weight), *team));
        to.sort_unstable();
        from.into_iter().find_map(|(most, from)| {
            // Each machine that gives has 2 stores more than its taker, or more.
            let mut lighter = to.iter().take_while(|(few, _)| most >= few + 2);
            lighter.find_map(|(_, to)| {
                if !self.can_give(from, to) {
                    return None;
                }
                let mut whole = self.cell.whole_of(from).filter(|one| !one.strays());
                let journal = whole.find(|journal| self.evens_out(journal, to))?;
                Some(Move::Journal {
                    journal: journal.journal,
                    to: (*to).clone(),
                })
            })
        })
    }

    /// Whether `from` can give to `to` a journal that has one store on each machine: no
    /// journal has less.
    fn can_give(&self, from: &Team, to: &Team) -> bool {
        let loads = |one: &Team, other: &Team| {
            let stays = |on: &MachineId| other.machines().any(|other| other == *on);
            let only = one.machines().filter(|on| !stays(on));
            let mut loads: Vec<usize> = only.map(|on| self.stores(on)).collect();
            loads.sort_unstable();
            loads
        };
        let mut pairs = loads(from, to).into_iter().zip(loads(to, from));
        pairs.all(|(gives, takes)| gives >= takes + 2)
    }

    /// Whether each machine that gives stores of `journal` and the one of `to` that takes
    /// them end closer to each other than before.
    fn evens_out(&self, journal: &JournalLoad, to: &Team) -> bool {
        let pairs = self.cell.pairs(journal, to);
        // Both counts change by the stores that go.
        let closer = |pair: &Pair| self.stores(pair.leaves) > self.stores(pair.joins) + pair.stores;
        !pairs.is_empty() && pairs.iter().all(closer)
    }
}
