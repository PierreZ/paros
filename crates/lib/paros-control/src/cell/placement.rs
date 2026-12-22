//! The placement of a journal: which machine carries which of its tasks.
//!
//! A journal is born with [`MEMBERS`] nodes and up to [`SPARES`] spare
//! nodes, on different machines, and the same for its matchmakers. When a
//! machine loses its disk, the machine that replaces it at the same address
//! takes its seats ([`Cell::missing`](super::Cell::missing)). So a booking
//! gets more spares and more controllers during its life, always at the
//! addresses of its birth.
//!
//! A journal lives on one team of machines, as a key range of
//! `FoundationDB` lives on one server team. A team is a copyset: when enough
//! machines of one team lose their disks at the same time, its journals are
//! lost. So the cell keeps few teams, and many journals share each one
//! ("Copysets: Reducing the Frequency of Data Loss in Cloud Storage", Cidon
//! et al., 2013, and `DDTeamCollection` of `FoundationDB`). The module `team`
//! holds the rules.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, WriterMode};
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::Role;

use super::id::{MachineId, TaskId, TenantId};
use super::team::{Loads, Now, Team, choose};

/// The members of a journal at its birth, for the nodes and for the
/// matchmakers.
pub const MEMBERS: usize = 3;

/// The most spares of a journal at its birth, for the nodes and for the
/// matchmakers.
pub const SPARES: usize = 2;

/// The controllers of a journal at its birth.
pub const CONTROLLERS: usize = 3;

/// The machines of one kind of task of a journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seats<I> {
    /// The first members.
    pub members: BTreeMap<I, MachineId>,
    /// The tasks that wait to take the place of a lost member. The ones that
    /// came after the birth have the higher ids.
    pub spares: BTreeMap<I, MachineId>,
}

impl<I: Copy + Ord> Seats<I> {
    /// The members, then the spares.
    pub fn all(&self) -> impl Iterator<Item = (I, MachineId)> + '_ {
        let every = self.members.iter().chain(&self.spares);
        every.map(|(id, machine)| (*id, *machine))
    }
}

/// The ids of a journal, and the machine of each of its tasks.
///
/// A booking is for ever: the cell never withdraws a task, and never gives an
/// id again. It only grows ([`Command::Seat`](super::Command::Seat)).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Booking {
    /// The tenant of the journal. With the id of the journal, it is the key
    /// of the journal everywhere above paros-journal.
    pub tenant: TenantId,
    /// The id of the journal, a random value.
    pub journal: JournalId,
    /// Who may write the journal, for ever.
    pub writers: WriterMode,
    /// The nodes.
    pub nodes: Seats<NodeId>,
    /// The matchmakers.
    pub matchmakers: Seats<MatchmakerId>,
    /// The controllers of the journal, which heal it.
    pub controllers: BTreeMap<NodeId, MachineId>,
}

/// The last id that a cell gives to a task. The placement never comes near it.
pub(super) const LAST_ID: u64 = u64::MAX / 2;

/// Why a booking does not fit a cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// An id is below the next free one, is there two times, or is above
    /// the last id of a cell.
    UsedId,
    /// Not [`MEMBERS`] members, or a number of spares or of controllers that
    /// no booking has.
    WrongCount,
    /// A journal of the cell itself has the wrong writer mode.
    WrongWriters,
    /// Two tasks of one kind share a machine.
    SharedMachine,
    /// A machine is not in service in the cell.
    NotInService(MachineId),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UsedId => f.write_str("an id is not new"),
            Self::WrongCount => f.write_str("the number of tasks is wrong"),
            Self::WrongWriters => f.write_str("a journal of the cell has the wrong writers"),
            Self::SharedMachine => f.write_str("two tasks of one kind share a machine"),
            Self::NotInService(machine) => write!(f, "{machine} is not in service"),
        }
    }
}

impl Booking {
    /// Every task, with its machine.
    pub fn tasks(&self) -> impl Iterator<Item = (Role, MachineId)> + '_ {
        let nodes = self.nodes.all().map(|(id, on)| (Role::Node(id), on));
        let matchmakers = self
            .matchmakers
            .all()
            .map(|(id, on)| (Role::Matchmaker(id), on));
        let controllers = self
            .controllers
            .iter()
            .map(|(id, on)| (Role::Controller(*id), *on));
        nodes.chain(matchmakers).chain(controllers)
    }

    /// The ids of the tasks.
    pub(super) fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        let nodes = self.nodes.all().map(|(id, _)| id.raw());
        let matchmakers = self.matchmakers.all().map(|(id, _)| id.raw());
        let controllers = self.controllers.keys().map(|id| id.raw());
        nodes.chain(matchmakers).chain(controllers)
    }

    /// The first free id after this booking, when each of its ids is new:
    /// not below `next`, there once, and not above [`LAST_ID`].
    pub(super) fn ids_from(&self, next: u64) -> Result<u64, Fault> {
        free_after(self.ids(), next)
    }

    /// Checks a booking at its birth: [`Booking::check`], with at most
    /// [`SPARES`] spares of each kind and [`CONTROLLERS`] controllers.
    pub(super) fn check_birth(&self, usable: impl Fn(MachineId) -> bool) -> Result<(), Fault> {
        let spares = self.nodes.spares.len().max(self.matchmakers.spares.len());
        if spares > SPARES || self.controllers.len() != CONTROLLERS {
            return Err(Fault::WrongCount);
        }
        self.check(usable)
    }

    /// Checks the counts that hold for the whole life of a booking, and that
    /// tasks of one kind are on different machines that are all `usable`.
    pub(super) fn check(&self, usable: impl Fn(MachineId) -> bool) -> Result<(), Fault> {
        if self.nodes.members.len() != MEMBERS
            || self.matchmakers.members.len() != MEMBERS
            || self.controllers.len() < CONTROLLERS
        {
            return Err(Fault::WrongCount);
        }
        let mut kinds = BTreeSet::new();
        for (role, machine) in self.tasks() {
            if !kinds.insert((role.name(), machine)) {
                return Err(Fault::SharedMachine);
            }
            if !usable(machine) {
                return Err(Fault::NotInService(machine));
            }
        }
        Ok(())
    }
}

/// The first free id after `ids`, when each of them is new: not below `next`,
/// there once, and not above [`LAST_ID`].
pub(super) fn free_after(ids: impl Iterator<Item = u64>, next: u64) -> Result<u64, Fault> {
    let mut seen = BTreeSet::new();
    for id in ids {
        if !(next..=LAST_ID).contains(&id) || !seen.insert(id) {
            return Err(Fault::UsedId);
        }
    }
    Ok(seen.last().map_or(next, |last| last + 1))
}

/// What a new journal is, before it has a place.
#[derive(Clone, Copy)]
pub(super) struct Wanted {
    pub(super) tenant: TenantId,
    pub(super) journal: JournalId,
    pub(super) writers: WriterMode,
}

/// Books the journal `wanted` on a team of `machines`, next to the journals
/// of `booked`, with task ids from `next`. `None` when fewer than
/// [`MEMBERS`] machines answer: `machines` says it for each one. `now` names
/// the machines in service.
///
/// The nodes and the matchmakers have the same members and the same
/// spares, so a journal has one copyset, not two. The controllers hold no
/// data: they take the machines of the team that answer and have the fewest tasks.
pub(super) fn place<'a>(
    wanted: Wanted,
    machines: impl Iterator<Item = (MachineId, bool)>,
    booked: impl Iterator<Item = &'a Booking> + Clone,
    now: &Now,
    next: u64,
) -> Option<Booking> {
    let loads = Loads::new(machines, booked.clone(), now);
    let team = choose(&loads, booked, now)?;
    let mut ids = next..;
    let mut id = || ids.next().expect("a cell never uses every u64");
    let nodes = seats(&team, || NodeId(id()));
    let matchmakers = seats(&team, || MatchmakerId(id()));
    let mut quiet: Vec<MachineId> = team.machines().collect();
    quiet.sort_by_key(|machine| (loads.silent(*machine), loads.tasks(*machine), *machine));
    let controllers = quiet.into_iter().take(CONTROLLERS);
    Some(Booking {
        tenant: wanted.tenant,
        journal: wanted.journal,
        writers: wanted.writers,
        nodes,
        matchmakers,
        controllers: controllers.map(|machine| (NodeId(id()), machine)).collect(),
    })
}

/// The seats of one kind on `team`. The spares keep the order of the team:
/// the controller of a journal takes the first spare first, so the journals
/// of a team heal on the same machine and stay one copyset.
fn seats<I: Ord>(team: &Team, mut id: impl FnMut() -> I) -> Seats<I> {
    let mut on = |machines: &[MachineId]| {
        let seats = machines.iter().map(|machine| (id(), *machine));
        seats.collect::<BTreeMap<I, MachineId>>()
    };
    Seats {
        members: on(team.members()),
        spares: on(team.spares()),
    }
}
