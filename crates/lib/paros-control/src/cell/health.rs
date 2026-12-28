//! What the controller knows about the machines: which ones answer.
//!
//! The controller asks every machine in service for a [`Report`], again and
//! again. One time around is a **round**. The [`View`] keeps what the rounds
//! found. It is for three things: a new journal goes to machines that answer
//! ([`Cell::create`]), the helpers and the controllers of a journal leave a machine
//! that does not ([`Cell::replace`]), and a person sees the cell. A journal moves its
//! nodes and its matchmakers itself.
//!
//! A machine answers when the process at its address gives its id. No answer
//! in time is a miss, and so is another id: the machine lost its disk, and
//! the new one did not register yet.
//!
//! The view is only in memory. A new controller starts with a new one, which
//! knows nothing: it creates no journal before [`View::ready`].

use std::collections::BTreeMap;
use std::time::Duration;

use paros_consensus::journal::Seq;
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Slot};
use paros_journal::task::Kind;

use super::id::MachineId;
use super::load::Load;
use super::shape::{IndexSeat, Shape};
use super::state::Cell;

/// A machine is silent after this many misses, one after the other.
pub const SILENT_AFTER: u32 = 2;

/// Whether a machine answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    /// It never answered this controller, and did not miss enough rounds to
    /// be silent.
    Unknown,
    /// It answered, and did not miss enough rounds since then.
    Answers,
    /// It missed too many rounds, one after the other.
    Silent,
}

/// What one task of a machine does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskHealth {
    /// It runs.
    Runs,
    /// Its store is gone: the machine answers for it that it is lost.
    Lost,
}

/// The last decision of one controller of a journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decided {
    /// What it is.
    pub kind: Kind,
    /// The nodes that it names
    /// ([`Decision::nodes`](paros_journal::task::Decision::nodes)).
    pub nodes: Vec<NodeId>,
    /// The matchmakers that it names.
    pub matchmakers: Vec<MatchmakerId>,
    /// How long the controller has decided this, about one of these members. A
    /// controller that starts again counts from zero.
    pub lasts: Duration,
    /// The tasks with an index that do not answer the controller, each with the
    /// generation of the place that it asked
    /// ([`Silent`](paros_journal::task::Silent)).
    pub silent: BTreeMap<IndexSeat, u64>,
}

/// What a machine says about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    /// The id of the machine that answers.
    pub machine: MachineId,
    /// The next position that its copy of the control journal reads, if it
    /// has a copy.
    pub position: Option<Seq>,
    /// Its tasks, by [`Task::name`](super::Task::name).
    pub tasks: BTreeMap<String, TaskHealth>,
    /// The last decision of each of its tasks that controls a journal, by the
    /// name of the task. One that did not decide yet is not there.
    pub decided: BTreeMap<String, Decided>,
    /// The first slot of the log that each of its replicas does not hold on its disk,
    /// by the name of the task. One that did not say it yet is not there.
    pub holds: BTreeMap<String, Slot>,
    /// How busy it is.
    pub load: Load,
}

/// What the controller knows about one machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seen {
    health: Health,
    missed: u32,
    last: Option<Report>,
}

impl Seen {
    const NEW: Self = Self {
        health: Health::Unknown,
        missed: 0,
        last: None,
    };

    /// Whether the machine answers.
    #[must_use]
    pub fn health(&self) -> Health {
        self.health
    }

    /// The rounds with no answer since the last good one.
    #[must_use]
    pub fn missed(&self) -> u32 {
        self.missed
    }

    /// The last report. It stays when the machine is silent.
    #[must_use]
    pub fn last(&self) -> Option<&Report> {
        self.last.as_ref()
    }
}

/// What the controller knows about each machine in service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct View {
    silent_after: u32,
    machines: BTreeMap<MachineId, Seen>,
    /// One round asked every machine of the view.
    whole: bool,
}

impl View {
    /// The view of a new controller of `cell`: it knows nothing. A machine is
    /// silent after `silent_after` misses, [`SILENT_AFTER`] in a cell. Floor:
    /// above zero.
    ///
    /// # Panics
    ///
    /// When `silent_after` is zero: a programmer error.
    #[must_use]
    pub fn new(cell: &Cell, silent_after: u32) -> Self {
        assert!(
            silent_after > 0,
            "a machine that never missed is not silent"
        );
        let mut view = Self {
            silent_after,
            machines: BTreeMap::new(),
            whole: false,
        };
        view.follow(cell);
        view
    }

    /// Takes the machines in service from `cell`: a new one is
    /// [`Health::Unknown`], and one that left the service goes.
    pub fn follow(&mut self, cell: &Cell) {
        let in_service = |id: &MachineId| cell.machines().get(id).is_some_and(|one| one.in_service);
        self.machines.retain(|id, _| in_service(id));
        for id in cell.machines().keys().filter(|id| in_service(id)) {
            self.machines.entry(*id).or_insert(Seen::NEW);
        }
    }

    /// Takes a round that ended. `asked` holds each machine that the round
    /// asked, with the report from its address, or `None` when none came in
    /// time.
    ///
    /// A machine that registered after the round began is not in `asked`:
    /// the round says nothing about it.
    pub fn round(&mut self, asked: BTreeMap<MachineId, Option<Report>>) {
        self.whole |= self.machines.keys().all(|id| asked.contains_key(id));
        for (id, report) in asked {
            let Some(seen) = self.machines.get_mut(&id) else {
                continue;
            };
            if let Some(report) = report.filter(|report| report.machine == id) {
                *seen = Seen {
                    health: Health::Answers,
                    missed: 0,
                    last: Some(report),
                };
                continue;
            }
            seen.missed = seen.missed.saturating_add(1);
            if seen.missed >= self.silent_after {
                seen.health = Health::Silent;
            }
        }
    }

    /// Whether one round asked every machine of the view. Before that, the view
    /// shows nothing to a person. It stays true.
    #[must_use]
    pub fn whole(&self) -> bool {
        self.whole
    }

    /// Whether the controller knows enough to place a journal: one round
    /// asked every machine, and enough machines answer for the members of a
    /// new journal.
    #[must_use]
    pub fn ready(&self) -> bool {
        let answering = self.machines.keys().filter(|id| self.answers(**id));
        self.whole && answering.count() >= Shape::CELL.members()
    }

    /// Whether `machine` answers, as [`Cell::create`] asks it.
    #[must_use]
    pub fn answers(&self, machine: MachineId) -> bool {
        let seen = self.machines.get(&machine);
        seen.is_some_and(|seen| seen.health == Health::Answers)
    }

    /// Each machine in service.
    #[must_use]
    pub fn machines(&self) -> &BTreeMap<MachineId, Seen> {
        &self.machines
    }
}
