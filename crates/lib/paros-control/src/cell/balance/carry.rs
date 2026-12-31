//! The stores of a [`Snapshot`], and what a [`Move::Journal`](super::Move::Journal) does to
//! them.

use std::collections::BTreeSet;

use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::Role;

use super::{JournalKey, JournalLoad, Snapshot, Team, is_helper};
use crate::cell::id::{MachineId, TaskId};
use crate::cell::shape::Shape;

/// A machine that leaves a journal, and the one that gets its stores.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Pair {
    pub(super) leaves: MachineId,
    pub(super) joins: MachineId,
    /// How many stores go.
    pub(super) stores: usize,
}

impl JournalLoad {
    /// Each task that has a store, with its machine.
    pub(super) fn stores(&self) -> impl Iterator<Item = (Role, MachineId)> + '_ {
        let tasks = self.tasks.iter().copied();
        tasks.filter(|(role, _)| !is_helper(*role))
    }

    /// Whether a store is on a machine outside the team.
    pub(super) fn strays(&self) -> bool {
        let on_team = |on| self.team.machines().any(|one| one == on);
        self.stores().any(|(_, on)| !on_team(on))
    }
}

impl Snapshot {
    /// The machines of the cell, the silent ones too.
    pub(super) fn machines(&self) -> impl Iterator<Item = MachineId> + '_ {
        self.machines.keys().copied()
    }

    /// The count of the stores of `machine`.
    #[must_use]
    pub fn stores(&self, machine: MachineId) -> usize {
        self.looks_at_one();
        self.stores.get(&machine).copied().unwrap_or(0)
    }

    /// The teams that carry a journal, in their order.
    pub fn teams(&self) -> impl Iterator<Item = &Team> + '_ {
        self.teams.keys().inspect(|_| self.looks_at_one())
    }

    /// The journals of `team` that are whole, the lowest id first.
    pub fn whole_of(&self, team: &Team) -> impl Iterator<Item = &JournalLoad> + '_ {
        let journals = self.teams.get(team).into_iter();
        self.loads_of(journals.flat_map(|journals| &journals.whole))
    }

    /// The ones that have a store on a machine outside the team.
    pub fn strays_of(&self, team: &Team) -> impl Iterator<Item = &JournalLoad> + '_ {
        let journals = self.teams.get(team).into_iter();
        self.loads_of(journals.flat_map(|journals| &journals.strays))
    }

    fn loads_of<'a>(
        &'a self,
        keys: impl Iterator<Item = &'a JournalKey> + 'a,
    ) -> impl Iterator<Item = &'a JournalLoad> + 'a {
        keys.map(|key| {
            self.looks_at_one();
            &self.journals[key]
        })
    }

    /// Whether a journal has a target.
    #[must_use]
    pub fn carries(&self) -> bool {
        self.targets > 0
    }

    /// The machines that leave `journal` when it goes to `to`, each with the one that gets
    /// its stores. The one that is the lightest without these stores is with the lightest that
    /// joins: when some pairs all end closer than before, these do.
    pub(super) fn pairs(&self, journal: &JournalLoad, to: &Team) -> Vec<Pair> {
        let has: Vec<MachineId> = journal.stores().map(|(_, on)| on).collect();
        let next: BTreeSet<MachineId> = to.machines().collect();
        let of = |on: MachineId| has.iter().filter(|other| **other == on).count();
        let leave: BTreeSet<MachineId> = has.iter().copied().collect();
        let mut leave: Vec<MachineId> = leave.difference(&next).copied().collect();
        leave.sort_by_key(|on| (self.stores(*on) - of(*on), *on));
        let mut join: Vec<MachineId> = next.into_iter().filter(|on| of(*on) == 0).collect();
        join.sort_by_key(|on| (self.stores(*on), *on));
        let pairs = leave.into_iter().zip(join);
        pairs
            .map(|(leaves, joins)| Pair {
                leaves,
                joins,
                stores: of(leaves),
            })
            .collect()
    }

    /// The tasks of `journal` on the team `to`. A machine that has a store of it and stays
    /// keeps it. A machine that joins gets the stores of one that leaves. Then the team
    /// has what the cell gives to a new journal: a node on each machine, and the
    /// matchmakers with their spares.
    pub(super) fn carried(&self, journal: &JournalLoad, to: &Team) -> Vec<(Role, MachineId)> {
        let pairs = self.pairs(journal, to);
        let team: BTreeSet<MachineId> = to.machines().collect();
        let (mut tasks, mut left) = (Vec::new(), Vec::new());
        for (role, on) in &journal.tasks {
            let pair = pairs.iter().find(|pair| pair.leaves == *on);
            match pair {
                _ if is_helper(*role) || team.contains(on) => tasks.push((*role, *on)),
                Some(pair) => tasks.push((*role, pair.joins)),
                None => left.push(*role),
            }
        }
        let with = |tasks: &[(Role, MachineId)], role: Role| -> BTreeSet<MachineId> {
            let same = tasks
                .iter()
                .filter(|(other, _)| other.name() == role.name());
            same.map(|(_, on)| *on).collect()
        };
        // The lightest machine of the team that has no task of the role.
        let free = |tasks: &[(Role, MachineId)], role: Role| {
            let with = with(tasks, role);
            let free = team.iter().filter(|on| !with.contains(on));
            free.copied().min_by_key(|on| (self.stores(*on), *on))
        };
        let ids = |role: &(Role, MachineId)| match role.0 {
            Role::Node(id) | Role::Controller(id) => id.raw(),
            Role::Matchmaker(id) => id.raw(),
            _ => 0,
        };
        let mut next = journal.tasks.iter().map(ids).max().unwrap_or(0) + 1..;
        let mut new = || next.next().expect("a journal never uses every u64");
        // No machine that joins is left for these. Each machine of the team has a node.
        left.retain(|role| matches!(role, Role::Replica(_)));
        for role in left {
            tasks.extend(free(&tasks, role).map(|on| (role, on)));
        }
        while let Some(on) = free(&tasks, Role::Node(NodeId(0))) {
            tasks.push((Role::Node(NodeId(new())), on));
        }
        let matchmaker = |id| Role::Matchmaker(MatchmakerId(id));
        while with(&tasks, matchmaker(0)).len() < Shape::MATCHMAKERS + Shape::SPARES
            && let Some(on) = free(&tasks, matchmaker(0))
        {
            tasks.push((matchmaker(new()), on));
        }
        tasks
    }

    /// Puts the journal `key` on the team `to`.
    pub(super) fn after_journal(&mut self, key: JournalKey, to: &Team) {
        let journal = self.journals.get(&key);
        let journal = journal.expect("a move takes a journal of the cell");
        let tasks = self.carried(journal, to);
        let mut next = JournalLoad {
            tasks,
            team: to.clone(),
            target: None,
            ..journal.clone()
        };
        let before = self.journals.get_mut(&key).expect("it is there");
        std::mem::swap(before, &mut next);
        let (before, now) = (next, &self.journals[&key]);
        for (_, on) in now.stores() {
            *self.stores.entry(on).or_default() += 1;
        }
        for (_, on) in before.stores() {
            let count = self.stores.get_mut(&on).expect("it has a store");
            *count -= 1;
            if *count == 0 {
                self.stores.remove(&on);
            }
        }
        let old = self.teams.get_mut(&before.team).expect("it has a journal");
        old.count -= 1;
        old.whole.remove(&key);
        old.strays.remove(&key);
        if old.count == 0 {
            self.teams.remove(&before.team);
        }
        let new = self.teams.entry(to.clone()).or_default();
        new.count += 1;
        if now.whole {
            new.whole.insert(key);
        }
        self.targets -= usize::from(before.target.is_some());
    }
}
