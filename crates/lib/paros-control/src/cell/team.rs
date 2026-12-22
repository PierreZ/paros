//! The teams of a cell: the copysets that its journals share.
//!
//! The rules are those of `FoundationDB` (`addBestMachineTeams` of
//! `DDTeamCollection`), with the words of the copysets paper:
//!
//! 1. A cell wants [`TEAMS_PER_MACHINE`] teams for each machine: `P` of the
//!    paper. A machine then shares its journals with at most
//!    `P * (MEMBERS - 1)` others, its scatter width.
//! 2. While the cell has fewer teams, a new journal gets a new team. It
//!    starts with the machine that is in the fewest teams. The two others
//!    are the pair that shares the fewest teams with it and with each other,
//!    then the pair in the fewest teams. So two teams share at most one
//!    machine, as long as the size of the cell permits it.
//! 3. After that, a new journal takes the team that has the least load.
//! 4. A team with a lost machine gets no new journal, and no longer counts:
//!    the cell builds another one.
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
    /// Its nodes and matchmakers that are members of their journal.
    members: usize,
    /// All its tasks.
    tasks: usize,
}

/// What each machine in service carries.
pub(super) struct Loads(BTreeMap<MachineId, Load>);

impl Loads {
    pub(super) fn new<'a>(
        machines: impl Iterator<Item = MachineId>,
        booked: impl Iterator<Item = &'a Booking>,
    ) -> Self {
        let mut loads: BTreeMap<MachineId, Load> =
            machines.map(|machine| (machine, Load::default())).collect();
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

    pub(super) fn add_tasks(&mut self, machine: MachineId, tasks: usize) {
        if let Some(load) = self.0.get_mut(&machine) {
            load.tasks += tasks;
        }
    }

    pub(super) fn tasks(&self, machine: MachineId) -> usize {
        self.0.get(&machine).map_or(0, |load| load.tasks)
    }

    fn members(&self, machine: MachineId) -> usize {
        self.0.get(&machine).map_or(0, |load| load.members)
    }

    fn machines(&self) -> impl Iterator<Item = MachineId> + '_ {
        self.0.keys().copied()
    }

    /// The spares that a team can have.
    fn spares(&self) -> usize {
        SPARES.min(self.0.len() - MEMBERS)
    }

    /// Whether a new journal can go on `team`: every machine is in service,
    /// and the team has all the spares that the cell can give.
    fn fits(&self, team: &Team) -> bool {
        team.spares.len() == self.spares()
            && team.machines().all(|machine| self.0.contains_key(&machine))
    }
}

/// How the teams use the machines.
struct Usage {
    /// The teams with this machine as a member.
    teams: BTreeMap<MachineId, usize>,
    /// The teams with both machines as members, the lower id first.
    shared: BTreeMap<(MachineId, MachineId), usize>,
}

impl Usage {
    fn new(teams: &BTreeSet<Team>) -> Self {
        let mut usage = Self {
            teams: BTreeMap::new(),
            shared: BTreeMap::new(),
        };
        for team in teams {
            for (rank, one) in team.members.iter().enumerate() {
                *usage.teams.entry(*one).or_default() += 1;
                for other in &team.members[rank + 1..] {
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

/// The team of a new journal: see the module.
///
/// # Panics
///
/// With fewer than [`MEMBERS`] machines.
pub(super) fn choose<'a>(loads: &Loads, booked: impl Iterator<Item = &'a Booking>) -> Team {
    let count = loads.0.len();
    assert!(count >= MEMBERS, "a cell has {MEMBERS} machines");
    let teams: BTreeSet<Team> = booked
        .filter_map(Team::of)
        .filter(|team| loads.fits(team))
        .collect();
    let usage = Usage::new(&teams);
    let wanted = (TEAMS_PER_MACHINE * count).div_ceil(MEMBERS);
    let unused = loads.machines().any(|machine| usage.teams(machine) == 0);
    let new = (teams.len() < wanted || unused)
        .then(|| build(loads, &teams, &usage))
        .flatten();
    new.or_else(|| {
        let load = |team: &Team| -> usize {
            let members = team.members.iter();
            members.map(|machine| loads.members(*machine)).sum()
        };
        teams.into_iter().min_by_key(load)
    })
    .expect("a cell with no team can build one")
}

/// A new team, or `None` when every team with the least used machine
/// exists.
fn build(loads: &Loads, teams: &BTreeSet<Team>, usage: &Usage) -> Option<Team> {
    let known: BTreeSet<[MachineId; MEMBERS]> = teams.iter().map(|team| team.members).collect();
    let rank = |machine: &MachineId| (usage.teams(*machine), loads.members(*machine), *machine);
    let first = loads.machines().min_by_key(rank)?;
    let others: Vec<MachineId> = loads.machines().filter(|other| *other != first).collect();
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
        .machines()
        .filter(|machine| !members.contains(machine))
        .collect();
    spares.sort_by_key(|machine| (loads.tasks(*machine), *machine));
    spares.truncate(loads.spares());
    Some(Team { members, spares })
}
