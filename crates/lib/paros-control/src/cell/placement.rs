//! The placement of a journal: which machine carries which of its tasks.
//!
//! A journal is born with [`MEMBERS`] nodes and up to [`SPARES`] spare
//! nodes, on different machines, and the same for its matchmakers. A node
//! and a matchmaker of one journal may share a machine. Its spares are all
//! that it has to heal with.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::Role;

use super::id::{MachineId, TaskId};

/// The members of a journal at its birth, for the nodes and for the
/// matchmakers.
pub const MEMBERS: usize = 3;

/// The most spares of a journal, for the nodes and for the matchmakers.
pub const SPARES: usize = 2;

/// The controllers of a journal.
pub const CONTROLLERS: usize = 3;

/// The machines of one kind of task of a journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seats<I> {
    /// The first members.
    pub members: BTreeMap<I, MachineId>,
    /// The tasks that wait to take the place of a lost member.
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
/// A booking is for ever: the cell never withdraws one, and never gives an
/// id again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Booking {
    /// The id of the journal.
    pub journal: JournalId,
    /// The nodes.
    pub nodes: Seats<NodeId>,
    /// The matchmakers.
    pub matchmakers: Seats<MatchmakerId>,
    /// The controllers of the journal, which heal it.
    pub controllers: BTreeMap<NodeId, MachineId>,
}

/// The last id that a cell gives. The placement never comes near it, so an
/// id that the fold accepts always leaves room for the next journals.
const LAST_ID: u64 = u64::MAX / 2;

/// Why a booking does not fit a cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// An id is below the next free one, is there two times, or is above
    /// the last id of a cell.
    UsedId,
    /// Not [`MEMBERS`] members, more than [`SPARES`] spares, or not
    /// [`CONTROLLERS`] controllers.
    WrongCount,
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

    /// The ids, the one of the journal first.
    fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        let nodes = self.nodes.all().map(|(id, _)| id.raw());
        let matchmakers = self.matchmakers.all().map(|(id, _)| id.raw());
        let controllers = self.controllers.keys().map(|id| id.raw());
        std::iter::once(self.journal.0)
            .chain(nodes)
            .chain(matchmakers)
            .chain(controllers)
    }

    /// The first free id after this booking, when each of its ids is new:
    /// not below `next`, there once, and not above [`LAST_ID`].
    pub(super) fn ids_from(&self, next: u64) -> Result<u64, Fault> {
        let mut seen = BTreeSet::new();
        for id in self.ids() {
            if !(next..=LAST_ID).contains(&id) || !seen.insert(id) {
                return Err(Fault::UsedId);
            }
        }
        Ok(seen.last().map_or(next, |last| last + 1))
    }

    /// Checks the counts, and that tasks of one kind are on different
    /// machines that are all `usable`.
    pub(super) fn check(&self, usable: impl Fn(MachineId) -> bool) -> Result<(), Fault> {
        let counts = |members: usize, spares: usize| members == MEMBERS && spares <= SPARES;
        if !counts(self.nodes.members.len(), self.nodes.spares.len())
            || !counts(
                self.matchmakers.members.len(),
                self.matchmakers.spares.len(),
            )
            || self.controllers.len() != CONTROLLERS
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

/// What a machine already carries. The order is the order of choice: the
/// machine with the fewest members, then the fewest tasks, then the lowest
/// id.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Load {
    members: usize,
    tasks: usize,
    machine: MachineId,
}

/// Books a journal on `machines`, next to the journals of `booked`, with
/// ids from `next`.
///
/// The placement sees what each machine carries. It does not see whether a
/// machine is alive.
///
/// # Panics
///
/// With fewer than [`MEMBERS`] machines: a cell always has them.
pub(super) fn place<'a>(
    machines: impl Iterator<Item = MachineId>,
    booked: impl Iterator<Item = &'a Booking>,
    next: u64,
) -> Booking {
    let mut loads: BTreeMap<MachineId, Load> = machines
        .map(|machine| {
            let load = Load {
                members: 0,
                tasks: 0,
                machine,
            };
            (machine, load)
        })
        .collect();
    assert!(loads.len() >= MEMBERS, "a cell has {MEMBERS} machines");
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
    let mut ids = next..;
    let mut id = || ids.next().expect("a cell never uses every u64");
    let journal = JournalId(id());
    let nodes = seats(&mut loads, || NodeId(id()));
    let matchmakers = seats(&mut loads, || MatchmakerId(id()));
    let controllers = ranked(&loads)
        .into_iter()
        .take(CONTROLLERS)
        .map(|machine| (NodeId(id()), machine))
        .collect();
    Booking {
        journal,
        nodes,
        matchmakers,
        controllers,
    }
}

/// The machines, the one with the least load first.
fn ranked(loads: &BTreeMap<MachineId, Load>) -> Vec<MachineId> {
    let order: BTreeSet<Load> = loads.values().copied().collect();
    order.into_iter().map(|load| load.machine).collect()
}

/// The members and the spares of one kind, added to `loads`.
fn seats<I: Ord>(loads: &mut BTreeMap<MachineId, Load>, mut id: impl FnMut() -> I) -> Seats<I> {
    let mut seats = Seats {
        members: BTreeMap::new(),
        spares: BTreeMap::new(),
    };
    for (rank, machine) in ranked(loads).into_iter().take(MEMBERS + SPARES).enumerate() {
        let load = loads
            .get_mut(&machine)
            .expect("a ranked machine has a load");
        load.tasks += 1;
        if rank < MEMBERS {
            load.members += 1;
            seats.members.insert(id(), machine);
        } else {
            seats.spares.insert(id(), machine);
        }
    }
    seats
}
