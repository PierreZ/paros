//! What the controller knows about the machines: which ones answer.
//!
//! The controller asks each machine in service for a [`Report`], again and again. An
//! ask has no clock: it ends with an answer, or because the connection ended. The
//! [`View`] keeps what each ask heard ([`Heard`]). It is for three things: a new
//! journal goes to machines that answer ([`Cell::create`]), other machines take the
//! seats of a machine that does not ([`Cell::replace`]), and a person sees the cell. A
//! journal moves its votes itself.
//!
//! A machine is silent for one of two reasons. The failure detector of the transport
//! says that nobody answers at its address. Or the process there gives another id: the
//! machine lost its disk, and the new one did not register yet. A machine that is only
//! slow is not silent.
//!
//! The view is only in memory. A new controller starts with a new one, which
//! knows nothing: it creates no journal before [`View::ready`].

use std::collections::BTreeMap;
use std::time::Duration;

use paros_consensus::journal::Seq;
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Slot};
use paros_journal::task::{Kind, Silent};

use super::id::MachineId;
use super::load::Load;
use super::shape::Shape;
use super::state::Cell;

/// Whether a machine answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    /// It never answered this controller, and nothing says that it is gone.
    Unknown,
    /// It answered, and nothing says that it is gone since then.
    Answers,
    /// It is gone from its address.
    Silent,
}

/// What one ask of a machine heard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Heard {
    /// The report of the machine at the address.
    Report(Box<Report>),
    /// A machine of another cell answers at the address.
    OtherCell,
    /// The connection ended before an answer. It says nothing of the machine.
    Nothing,
    /// The failure detector says that nobody answers at the address.
    Dead,
}

/// What one task of a machine does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskHealth {
    /// It runs.
    Runs,
    /// Its store is gone: the machine answers for it that it is lost.
    Lost,
    /// It is a node that retired: it was outside every configuration in force, and
    /// every matchmaker agreed that no later one names it. Or it is a matchmaker that
    /// a journal controller released: it served no set, the cell wants it out, and
    /// every member of the set in force served that set. That is true for ever, so an
    /// old report still says it.
    Retired,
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
    /// The tasks that do not answer the controller, each with the generation of the
    /// place that it asked ([`Silent`]).
    pub silent: Silent,
}

/// What a machine says about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    /// The id of the machine that answers.
    pub machine: MachineId,
    /// How long the process that answers has run with this id.
    pub runs: Duration,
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

/// The first ask that found another machine at an address, and the last ask since then. The
/// address can also be dead in that time: a process that starts again and again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Taken {
    first: Duration,
    last: Duration,
}

/// What the controller knows about one machine.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Seen {
    /// The first ask that found it silent, with no answer of it since, on the clock of
    /// the controller.
    silent: Option<Duration>,
    /// For how long another machine has its address, between two asks.
    taken: Option<Taken>,
    /// An ask found it silent since the last [`View::resumes`].
    found: bool,
    /// An ask of it ended, since the last [`View::resumes`].
    asked: bool,
    /// Since when it answers without a break ([`Self::answers_since`]).
    answers: Option<Duration>,
    /// When the last ask brought `last`. `None` when it brought nothing.
    fresh: Option<Duration>,
    last: Option<Report>,
}

impl Seen {
    fn hears(&mut self, machine: MachineId, heard: Heard, now: Duration) {
        // A machine that this controller never asked had no break that it knows of.
        let unbroken = if self.asked { now } else { Duration::ZERO };
        self.asked = true;
        self.fresh = None;
        let answered = self.answers.take();
        match heard {
            Heard::Nothing => {}
            Heard::Report(report) if report.machine == machine => {
                (self.silent, self.taken, self.fresh) = (None, None, Some(now));
                self.found = false;
                let started = now.saturating_sub(report.runs);
                self.answers = Some(answered.unwrap_or(unbroken).max(started));
                self.last = Some(*report);
            }
            Heard::Report(_) | Heard::OtherCell => {
                self.silent.get_or_insert(now);
                self.found = true;
                let first = self.taken.map_or(now, |taken| taken.first);
                self.taken = Some(Taken { first, last: now });
            }
            Heard::Dead => {
                self.silent.get_or_insert(now);
                self.found = true;
                if let Some(taken) = &mut self.taken {
                    taken.last = now;
                }
            }
        }
    }

    /// Whether the machine answers.
    #[must_use]
    pub fn health(&self) -> Health {
        match (self.silent, &self.last) {
            (Some(_), _) => Health::Silent,
            (None, Some(_)) => Health::Answers,
            (None, None) => Health::Unknown,
        }
    }

    /// The time of the first ask that found the machine silent, while it is.
    #[must_use]
    pub fn silent_since(&self) -> Option<Duration> {
        self.silent
    }

    /// As [`Self::silent_since`], when an ask found it since the last
    /// [`View::resumes`]. An older word moves nothing.
    #[must_use]
    pub fn found_silent(&self) -> Option<Duration> {
        self.silent.filter(|_| self.found)
    }

    /// Since when the machine answers without a break, on the clock of the controller: the
    /// later of the start of its process, as its report says, and the first report after the
    /// last ask that brought none. `None` when the last ask brought none.
    ///
    /// So a new controller, or one whose asks go on after a pause, does not wait again for a
    /// machine that runs since long. It does not know a break from before its first ask. The clock of a
    /// controller can start with its own process, and then no time before that counts.
    #[must_use]
    pub fn answers_since(&self) -> Option<Duration> {
        self.answers
    }

    /// For how long another machine has the address of this one. The machine lost its
    /// disk, or its place, and never comes back there by itself.
    #[must_use]
    pub fn taken_for(&self) -> Option<Duration> {
        let taken = self.taken?;
        Some(taken.last.saturating_sub(taken.first))
    }

    /// The last report. It stays when the machine is silent.
    #[must_use]
    pub fn last(&self) -> Option<&Report> {
        self.last.as_ref()
    }

    /// The report of the last ask, when it came at `since` or later. `None` when that ask
    /// brought none.
    #[must_use]
    pub fn fresh(&self, since: Duration) -> Option<&Report> {
        self.last()
            .filter(|_| self.fresh.is_some_and(|at| at >= since))
    }
}

/// What the controller knows about each machine in service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct View {
    machines: BTreeMap<MachineId, Seen>,
    /// The controller asked every machine of the view.
    whole: bool,
}

impl View {
    /// The view of a new controller of `cell`: it knows nothing.
    #[must_use]
    pub fn new(cell: &Cell) -> Self {
        let mut view = Self {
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
            self.machines.entry(*id).or_default();
        }
    }

    /// Takes what an ask of `machine` heard, at `now` on the clock of the controller.
    /// The ask of a machine that left the service since then says nothing.
    pub fn hears(&mut self, machine: MachineId, heard: Heard, now: Duration) {
        if let Some(seen) = self.machines.get_mut(&machine) {
            seen.hears(machine, heard, now);
            self.whole |= self.machines.values().all(|seen| seen.asked);
        }
    }

    /// The asks go on at `now`, after a time in which nobody asked: each silence
    /// counts from here again, and moves nothing before an ask finds it again. The machines
    /// that answer are as for a new controller ([`Seen::answers_since`]).
    pub fn resumes(&mut self, now: Duration) {
        for seen in self.machines.values_mut() {
            seen.silent = seen.silent.map(|_| now);
            (seen.answers, seen.asked) = (None, false);
            (seen.taken, seen.found) = (None, false);
        }
    }

    /// Whether an ask of every machine of the view ended. Before that, the view
    /// shows nothing to a person. It stays true.
    #[must_use]
    pub fn whole(&self) -> bool {
        self.whole
    }

    /// Whether the controller knows enough to place a journal: an ask of
    /// every machine ended, and enough machines answer for the members of a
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
        seen.is_some_and(|seen| seen.health() == Health::Answers)
    }

    /// Each machine in service.
    #[must_use]
    pub fn machines(&self) -> &BTreeMap<MachineId, Seen> {
        &self.machines
    }
}
