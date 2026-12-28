//! The teams of a cell: the copysets that its journals share.
//!
//! The rules are those of `FoundationDB` (`addBestMachineTeams` of
//! `DDTeamCollection`), with the words of the copysets paper:
//!
//! 1. A cell wants [`TEAMS_PER_MACHINE`] teams for each machine: `P` of the
//!    paper. A machine is then in about that many teams, and shares the
//!    membership of its journals with about `P * (members - 1)` others, its
//!    scatter width. The spares are not in this count.
//! 2. While the cell has fewer teams, a new journal gets a new team. It
//!    starts with the machine that is in the fewest teams. The others are
//!    the group that shares the fewest teams with it and with each other,
//!    then the group in the fewest teams. When all the machines answer, two
//!    teams share at most one machine in a cell of 14 machines or more with
//!    three members, and of 26 or more with four.
//! 3. After that, a new journal takes the team that has the least load, but a
//!    machine that is in fewer than two teams gets a new one first.
//! 4. A team gets no new journal while it has a silent member, a silent spare
//!    that another machine can replace, or too few spares. It is
//!    then not one of the teams of rule 1: the cell builds another
//!    one, away from the pairs of every team that still carries a journal. So
//!    a cell whose machines were silent has more teams, and some of them can
//!    share two machines.
//! 5. A silent machine is a spare only when too few machines answer: a
//!    journal with a late spare heals, and one with no spare does not.
//!
//! A team is a set of **addresses**. When a machine loses its disk, the
//! machine that replaces it at the same address takes its seats, so the team
//! stays the same one. When another machine takes the seat of a silent one, that journal has
//! other spares, so it is a team of its own from then on. A journal that healed on a spare does not move back: its
//! members in force can then differ from the ones of its team.
//!
//! A team has as many members as the shape of its journals asks for
//! ([`Shape::members`]). A journal goes only on a team of its own size, but
//! the teams of every size count as copysets.
//!
//! No command and no state names a team. The bookings are the teams, as the
//! key ranges of `FoundationDB` are its teams after a restart. So the rules
//! can change, and the records keep their meaning.
//!
//! `FoundationDB` tries four random teams and keeps the best one. This module
//! has no random value: it looks at every group with the first machine. For `N`
//! machines, that is `N * N / 2` groups of three, and `N * N * N / 6` groups
//! of four. The number grows fast with the size: a grid of nine on 30 machines
//! has four million groups, too many for this search.

use std::collections::{BTreeMap, BTreeSet};

use super::id::MachineId;
use super::placement::Booking;
use super::shape::Shape;

/// The teams that the cell wants for each machine
/// (`DESIRED_TEAMS_PER_SERVER` of `FoundationDB`).
///
/// A lower number makes the loss of a journal less frequent when several
/// machines fail together. A higher number spreads the work of a lost
/// machine over more others.
pub const TEAMS_PER_MACHINE: usize = 5;

/// A machine in fewer teams than this gets a new one, also when the cell has
/// all its teams. Machines that were silent leave more teams than the cell
/// wants: without this rule, a machine that joins later is in none.
const TEAMS_OF_A_NEW_MACHINE: usize = 2;

/// The machines of a journal.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Team {
    /// In the order of the ids.
    members: Vec<MachineId>,
    /// The first one replaces the first lost member.
    spares: Vec<MachineId>,
}

/// For each lost machine, the machine in service at its address.
#[derive(Default)]
pub(super) struct Now(BTreeMap<MachineId, MachineId>);

impl FromIterator<(MachineId, MachineId)> for Now {
    fn from_iter<T: IntoIterator<Item = (MachineId, MachineId)>>(lost: T) -> Self {
        Self(lost.into_iter().collect())
    }
}

impl Now {
    /// The machine that replaces `lost`. `None` when `lost` is in service.
    pub(super) fn replaces(&self, lost: MachineId) -> Option<MachineId> {
        self.0.get(&lost).copied()
    }

    /// The machine in service at the address of `machine`.
    pub(super) fn at(&self, machine: MachineId) -> MachineId {
        self.replaces(machine).unwrap_or(machine)
    }
}

impl Team {
    /// The team that carries `booking`: the machines in service at the
    /// addresses of its nodes.
    fn of(booking: &Booking, now: &Now) -> Self {
        let members = booking.nodes.members.values();
        let mut members: Vec<MachineId> = members.map(|on| now.at(*on)).collect();
        members.sort_unstable();
        let mut spares: Vec<MachineId> = Vec::new();
        // The seat of a replacement is at the address of an older seat.
        let held = booking
            .nodes
            .held()
            .filter(|(id, _)| booking.nodes.spares.contains_key(id));
        for on in held.map(|(_, on)| now.at(on)) {
            if !members.contains(&on) && !spares.contains(&on) {
                spares.push(on);
            }
        }
        Self { members, spares }
    }

    pub(super) fn members(&self) -> &[MachineId] {
        &self.members
    }

    pub(super) fn spares(&self) -> &[MachineId] {
        &self.spares
    }

    /// The members, then the spares.
    pub(super) fn machines(&self) -> impl Iterator<Item = MachineId> + '_ {
        self.members.iter().chain(&self.spares).copied()
    }
}

/// What a machine carries: the seats at its address. A replacement carries the
/// ones of the machine that it replaced, from its registration on.
#[derive(Clone, Copy, Default)]
struct Load {
    /// Whether the machine answers.
    answers: bool,
    /// Its nodes and matchmakers that are members of their journal.
    members: usize,
    /// All its tasks.
    tasks: usize,
}

/// What each machine in service carries.
pub(super) struct Loads(BTreeMap<MachineId, Load>);

impl Loads {
    pub(super) fn new<'a>(
        machines: impl Iterator<Item = (MachineId, bool)>,
        booked: impl Iterator<Item = &'a Booking>,
        now: &Now,
    ) -> Self {
        let mut loads: BTreeMap<MachineId, Load> = machines
            .map(|(machine, answers)| {
                let load = Load {
                    answers,
                    ..Load::default()
                };
                (machine, load)
            })
            .collect();
        for booking in booked {
            let seats = booking.carried(now).map(|(role, on)| (role.name(), on));
            for (_, machine) in seats.collect::<BTreeSet<_>>() {
                if let Some(load) = loads.get_mut(&machine) {
                    load.tasks += 1;
                }
            }
            let members = booking.nodes.members.values();
            for machine in members.chain(booking.matchmakers.members.values()) {
                if let Some(load) = loads.get_mut(&now.at(*machine)) {
                    load.members += 1;
                }
            }
        }
        Self(loads)
    }

    pub(super) fn tasks(&self, machine: MachineId) -> usize {
        self.0.get(&machine).map_or(0, |load| load.tasks)
    }

    /// The nodes and matchmakers of `machine` that are members.
    pub(super) fn members(&self, machine: MachineId) -> usize {
        self.0.get(&machine).map_or(0, |load| load.members)
    }

    /// Whether `machine` does not answer.
    pub(super) fn silent(&self, machine: MachineId) -> bool {
        !self.0.get(&machine).is_some_and(|load| load.answers)
    }

    /// The machines that answer.
    pub(super) fn answering(&self) -> impl Iterator<Item = MachineId> + '_ {
        let answering = self.0.iter().filter(|(_, load)| load.answers);
        answering.map(|(machine, _)| *machine)
    }

    /// The spares that a team of `members` members can have.
    fn spares(&self, members: usize) -> usize {
        Shape::SPARES.min(self.0.len().saturating_sub(members))
    }

    /// Whether a new journal of `members` members can go on `team`: the team
    /// has that size, every member answers, and the team has all the spares
    /// that the cell can give, silent ones only when too few machines answer.
    fn fits(&self, team: &Team, members: usize) -> bool {
        let spares = self.spares(members);
        let answering = self.answering().count().saturating_sub(members);
        let silent = team.spares.iter().filter(|spare| self.silent(**spare));
        team.members.len() == members
            && team.spares.len() == spares
            && silent.count() <= spares.saturating_sub(answering)
            && !team.members.iter().any(|member| self.silent(*member))
    }
}

/// How the teams use the machines.
struct Usage {
    /// The teams with this machine as a member.
    teams: BTreeMap<MachineId, usize>,
    /// The groups of members with both machines, the lower id first. The
    /// groups of teams that get no new journal count too: they are copysets.
    shared: BTreeMap<(MachineId, MachineId), usize>,
}

impl Usage {
    fn new(teams: &BTreeSet<Team>, groups: &BTreeSet<Vec<MachineId>>) -> Self {
        let mut usage = Self {
            teams: BTreeMap::new(),
            shared: BTreeMap::new(),
        };
        for machine in teams.iter().flat_map(|team| &team.members) {
            *usage.teams.entry(*machine).or_default() += 1;
        }
        for group in groups {
            for pair in pairs(group) {
                *usage.shared.entry(pair).or_default() += 1;
            }
        }
        usage
    }

    fn teams(&self, machine: MachineId) -> usize {
        self.teams.get(&machine).copied().unwrap_or(0)
    }

    fn shared(&self, one: MachineId, other: MachineId) -> usize {
        let pair = (one.min(other), one.max(other));
        self.shared.get(&pair).copied().unwrap_or(0)
    }
}

/// The team of a new journal of `members` members: see the module. `None`
/// when fewer machines answer.
pub(super) fn choose<'a>(
    loads: &Loads,
    booked: impl Iterator<Item = &'a Booking>,
    now: &Now,
    members: usize,
) -> Option<Team> {
    let count = loads.answering().count();
    if count < members {
        return None;
    }
    let mut teams: BTreeSet<Team> = booked.map(|one| Team::of(one, now)).collect();
    let groups: BTreeSet<_> = teams.iter().map(|team| team.members.clone()).collect();
    teams.retain(|team| loads.fits(team, members));
    let usage = Usage::new(&teams, &groups);
    let wanted = (TEAMS_PER_MACHINE * count).div_ceil(members);
    let least = loads.answering().map(|machine| usage.teams(machine)).min();
    let new = (teams.len() < wanted || least < Some(TEAMS_OF_A_NEW_MACHINE))
        .then(|| build(loads, &teams, &usage, members))
        .flatten();
    new.or_else(|| {
        // The members first, because they carry the data, then all tasks.
        let load = |team: &Team| -> (usize, usize) {
            let members = team.members.iter();
            let members = members.map(|machine| loads.members(*machine)).sum();
            let tasks = team.machines().map(|machine| loads.tasks(machine)).sum();
            (members, tasks)
        };
        teams.into_iter().min_by_key(load)
    })
}

/// A new team of `members` members, or `None` when every team with the
/// least used machine exists.
fn build(loads: &Loads, teams: &BTreeSet<Team>, usage: &Usage, members: usize) -> Option<Team> {
    let known: BTreeSet<&Vec<MachineId>> = teams.iter().map(|team| &team.members).collect();
    let rank = |machine: &MachineId| (usage.teams(*machine), loads.members(*machine), *machine);
    let first = loads.answering().min_by_key(rank)?;
    let others: Vec<MachineId> = loads.answering().filter(|other| *other != first).collect();
    let score = |others: Vec<MachineId>| {
        let used: usize = others.iter().map(|other| usage.teams(*other)).sum();
        let load: usize = others.iter().map(|other| loads.members(*other)).sum();
        let mut members = others;
        members.push(first);
        members.sort_unstable();
        let shared = pairs(&members).map(|(one, other)| usage.shared(one, other));
        (shared.sum::<usize>(), used, load, members)
    };
    let new = groups(&others, members.checked_sub(1)?).into_iter();
    let new = new.map(score).filter(|(.., on)| !known.contains(on));
    let (.., members) = new.min()?;
    let mut spares: Vec<MachineId> = loads
        .0
        .keys()
        .copied()
        .filter(|machine| !members.contains(machine))
        .collect();
    spares.sort_by_key(|machine| (loads.silent(*machine), loads.tasks(*machine), *machine));
    spares.truncate(loads.spares(members.len()));
    Some(Team { members, spares })
}

/// Every pair of `group`, in its order.
fn pairs(group: &[MachineId]) -> impl Iterator<Item = (MachineId, MachineId)> + '_ {
    let pairs = group.iter().enumerate();
    pairs.flat_map(|(rank, one)| group[rank + 1..].iter().map(|other| (*one, *other)))
}

/// Every group of `size` machines of `machines`.
fn groups(machines: &[MachineId], size: usize) -> Vec<Vec<MachineId>> {
    if size == 0 {
        return vec![Vec::new()];
    }
    let with_first = machines.iter().enumerate().flat_map(|(rank, first)| {
        let rest = groups(&machines[rank + 1..], size - 1).into_iter();
        rest.map(|mut group| {
            group.push(*first);
            group
        })
    });
    with_first.collect()
}
