//! The teams of a cell: the copysets that its journals share.
//!
//! The rules are those of `FoundationDB` (`addBestMachineTeams` of
//! `DDTeamCollection`), with the words of the copysets paper:
//!
//! 1. A cell wants [`TEAMS_PER_MACHINE`] teams for each machine: `P` of the
//!    paper. A machine is then in about that many teams, and shares the
//!    membership of its journals with about `P * (MEMBERS - 1)` others, its
//!    scatter width. The spares are not in this count.
//! 2. While the cell has fewer teams, a new journal gets a new team. It
//!    starts with the machine that is in the fewest teams. The two others
//!    are the pair that shares the fewest teams with it and with each other,
//!    then the pair in the fewest teams. In a cell of 14 machines or more
//!    that all answer, two teams share at most one machine.
//! 3. After that, a new journal takes the team that has the least load, but a
//!    machine that is in fewer than two teams gets a new one first.
//! 4. A team gets no new journal while it has a lost machine, a silent member,
//!    a silent spare that another machine can replace, or too few spares. It is
//!    then not one of the teams of rule 1: the cell builds another
//!    one, away from the pairs of every team that still carries a journal. So
//!    a cell whose machines were silent has more teams, and some of them can
//!    share two machines.
//! 5. A silent machine is a spare only when too few machines answer: a
//!    journal with a late spare heals, and one with no spare does not.
//!
//! No command and no state names a team. The bookings are the teams, as the
//! key ranges of `FoundationDB` are its teams after a restart. So the rules
//! can change, and the records keep their meaning.
//!
//! `FoundationDB` tries four random teams and keeps the best one. This module
//! has no random value: it looks at every pair, `N * N / 2` for `N` machines.

use std::collections::{BTreeMap, BTreeSet};

use super::id::MachineId;
use super::placement::{Booking, MEMBERS, SPARES};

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
    members: [MachineId; MEMBERS],
    /// The first one replaces the first lost member.
    spares: Vec<MachineId>,
}

impl Team {
    /// The team that carries `booking`, or `None` when its shape is not the
    /// one of a team.
    fn of(booking: &Booking) -> Option<Self> {
        let mut members: Vec<MachineId> = booking.nodes.members.values().copied().collect();
        members.sort_unstable();
        Some(Self {
            members: members.try_into().ok()?,
            spares: booking.nodes.spares.values().copied().collect(),
        })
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

/// What a machine carries.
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
            for (_, machine) in booking.tasks() {
                if let Some(load) = loads.get_mut(&machine) {
                    load.tasks += 1;
                }
            }
            let members = booking.nodes.members.values();
            for machine in members.chain(booking.matchmakers.members.values()) {
                if let Some(load) = loads.get_mut(machine) {
                    load.members += 1;
                }
            }
        }
        Self(loads)
    }

    pub(super) fn tasks(&self, machine: MachineId) -> usize {
        self.0.get(&machine).map_or(0, |load| load.tasks)
    }

    fn members(&self, machine: MachineId) -> usize {
        self.0.get(&machine).map_or(0, |load| load.members)
    }

    /// Whether `machine` does not answer.
    pub(super) fn silent(&self, machine: MachineId) -> bool {
        !self.0.get(&machine).is_some_and(|load| load.answers)
    }

    /// The machines that answer.
    fn answering(&self) -> impl Iterator<Item = MachineId> + '_ {
        let answering = self.0.iter().filter(|(_, load)| load.answers);
        answering.map(|(machine, _)| *machine)
    }

    /// The spares that a team can have.
    fn spares(&self) -> usize {
        SPARES.min(self.0.len() - MEMBERS)
    }

    /// Whether a new journal can go on `team`: every machine is in service,
    /// every member answers, and the team has all the spares that the cell can
    /// give, silent ones only when too few machines answer.
    fn fits(&self, team: &Team) -> bool {
        let spares = self.spares();
        let answering = self.answering().count().saturating_sub(MEMBERS);
        let silent = team.spares.iter().filter(|spare| self.silent(**spare));
        team.spares.len() == spares
            && silent.count() <= spares.saturating_sub(answering)
            && team.machines().all(|machine| self.0.contains_key(&machine))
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
    fn new(teams: &BTreeSet<Team>, groups: &BTreeSet<[MachineId; MEMBERS]>) -> Self {
        let mut usage = Self {
            teams: BTreeMap::new(),
            shared: BTreeMap::new(),
        };
        for machine in teams.iter().flat_map(|team| team.members) {
            *usage.teams.entry(machine).or_default() += 1;
        }
        for group in groups {
            for (rank, one) in group.iter().enumerate() {
                for other in &group[rank + 1..] {
                    *usage.shared.entry((*one, *other)).or_default() += 1;
                }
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

/// The team of a new journal: see the module. `None` with fewer than
/// [`MEMBERS`] machines that answer.
pub(super) fn choose<'a>(loads: &Loads, booked: impl Iterator<Item = &'a Booking>) -> Option<Team> {
    let count = loads.answering().count();
    if count < MEMBERS {
        return None;
    }
    let mut teams: BTreeSet<Team> = booked.filter_map(Team::of).collect();
    let groups: BTreeSet<_> = teams.iter().map(|team| team.members).collect();
    teams.retain(|team| loads.fits(team));
    let usage = Usage::new(&teams, &groups);
    let wanted = (TEAMS_PER_MACHINE * count).div_ceil(MEMBERS);
    let least = loads.answering().map(|machine| usage.teams(machine)).min();
    let new = (teams.len() < wanted || least < Some(TEAMS_OF_A_NEW_MACHINE))
        .then(|| build(loads, &teams, &usage))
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

/// A new team, or `None` when every team with the least used machine
/// exists.
fn build(loads: &Loads, teams: &BTreeSet<Team>, usage: &Usage) -> Option<Team> {
    let known: BTreeSet<[MachineId; MEMBERS]> = teams.iter().map(|team| team.members).collect();
    let rank = |machine: &MachineId| (usage.teams(*machine), loads.members(*machine), *machine);
    let first = loads.answering().min_by_key(rank)?;
    let others: Vec<MachineId> = loads.answering().filter(|other| *other != first).collect();
    let mut best = None;
    for (at, second) in others.iter().enumerate() {
        for third in &others[at + 1..] {
            let mut members = [first, *second, *third];
            members.sort_unstable();
            if known.contains(&members) {
                continue;
            }
            let shared = usage.shared(first, *second)
                + usage.shared(first, *third)
                + usage.shared(*second, *third);
            let used = usage.teams(*second) + usage.teams(*third);
            let load = loads.members(*second) + loads.members(*third);
            let score = (shared, used, load, members);
            if best.is_none_or(|best| score < best) {
                best = Some(score);
            }
        }
    }
    let (.., members) = best?;
    let mut spares: Vec<MachineId> = loads
        .0
        .keys()
        .copied()
        .filter(|machine| !members.contains(machine))
        .collect();
    spares.sort_by_key(|machine| (loads.silent(*machine), loads.tasks(*machine), *machine));
    spares.truncate(loads.spares());
    Some(Team { members, spares })
}
