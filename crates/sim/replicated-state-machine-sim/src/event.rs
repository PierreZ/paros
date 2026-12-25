//! The event stream of a run: what each member asked, and what it learned.
//!
//! The stream lives in the state of the iteration, outside the simulated
//! processes, so it survives every crash. The place of an event in the
//! stream is the real order of the run: no judge reads a clock, because the
//! clocks of the processes drift apart. The types are the simulation's own:
//! they copy no type of a paros crate.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use moonpool_sim::StateHandle;

/// A transfer between two accounts, with an id that no other one has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transfer {
    /// The id.
    pub id: u64,
    /// The account that pays. It may not exist: the ledger then refuses.
    pub from: u32,
    /// The account that is paid. It may not exist either.
    pub to: u32,
    /// How much.
    pub amount: u64,
}

/// What applying a transfer did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// The transfer moved its amount. Else the ledger refused it.
    pub taken: bool,
    /// The number of transfers in the history up to this one.
    pub nth: u64,
    /// The position where it applied.
    pub at: u64,
}

/// One transfer in the history of a ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    /// The position of its record in the journal.
    pub seq: u64,
    /// Its id.
    pub id: u64,
    /// The ledger took it.
    pub taken: bool,
}

/// The whole state of a member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// The balance of each account.
    pub accounts: Vec<u64>,
    /// Every transfer applied, in order.
    pub history: Vec<Entry>,
}

/// A member: the number of its process. The new member at the end of the
/// run takes the next number.
pub type MemberId = usize;

/// An amount of work of the members of a run together.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Work {
    /// The transfers that applied, and whose member learned their place.
    pub transfers: u64,
    /// The calls that ended with a checkpoint that the fold took.
    pub checkpoints: u64,
    /// The truncates.
    pub truncates: u64,
}

/// One kind of the [`Work`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A transfer.
    Transfer,
    /// A checkpoint.
    Checkpoint,
    /// A truncate.
    Truncate,
}

/// The work that a seed asks of the members, and what they did of it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    asked: Work,
    done: Work,
}

impl Progress {
    /// Each kind of work: its name, how much is done, and how much is asked.
    fn kinds(&self) -> [(Kind, &'static str, u64, u64); 3] {
        let Self { asked, done } = self;
        [
            (Kind::Transfer, "transfers", done.transfers, asked.transfers),
            (
                Kind::Checkpoint,
                "checkpoints",
                done.checkpoints,
                asked.checkpoints,
            ),
            (Kind::Truncate, "truncates", done.truncates, asked.truncates),
        ]
    }

    /// The first kind of work that is not done.
    #[must_use]
    pub fn next(&self) -> Option<Kind> {
        let mut kinds = self.kinds().into_iter();
        kinds.find_map(|(kind, _, done, asked)| (done < asked).then_some(kind))
    }

    /// The transfers that applied so far.
    #[must_use]
    pub fn transfers(&self) -> u64 {
        self.done.transfers
    }

    /// What is not done, for a person.
    #[must_use]
    pub fn left(&self) -> Vec<String> {
        let kinds = self.kinds().into_iter();
        kinds
            .filter(|(_, _, done, asked)| done < asked)
            .map(|(_, name, done, asked)| format!("{done} of {asked} {name}"))
            .collect()
    }
}

/// One event of a run. `since` is the place in the stream where a call
/// started ([`Registry::len`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The run has members `0..count`, and the new member `count`.
    Members(usize),
    /// A process started a member, with an empty memory.
    Boot(MemberId),
    /// The member stops by itself and loses everything. Its next event is a
    /// boot.
    Ends(MemberId),
    /// A member is about to propose a transfer.
    Proposed(MemberId, Transfer),
    /// The member learned that its transfer applied at `seq`.
    Applied {
        /// The member.
        member: MemberId,
        /// The transfer.
        id: u64,
        /// The position of its record.
        seq: u64,
        /// The outcome, when the member learned it too.
        outcome: Option<Outcome>,
    },
    /// The journal took the transfer of the member, and the member could
    /// not read where it landed or what it did.
    Landed(MemberId, u64),
    /// The member learned that its transfer never applies: the journal
    /// refused its write, or the member never sent it.
    NeverApplies(MemberId, u64),
    /// The member read to the end of the journal, and folds next at
    /// `position`.
    Synced {
        /// The member.
        member: MemberId,
        /// Where the call started.
        since: usize,
        /// Its next position to fold.
        position: u64,
    },
    /// The member won the writer, and holds the state at the end `position`
    /// of the journal that it won.
    Led {
        /// The member.
        member: MemberId,
        /// Where the call started.
        since: usize,
        /// Its next position to fold.
        position: u64,
    },
    /// The digest of the state of a member at its next position to fold.
    State {
        /// The member.
        member: MemberId,
        /// Its next position to fold.
        position: u64,
        /// The digest of its state.
        digest: u64,
    },
    /// Something else happened that a campaign counts, and no judge reads.
    Count(&'static str),
    /// A call of a member ended in a way that its contract excludes.
    Broken(MemberId, String),
    /// The member stopped after a write, before it read the answer.
    Stopped(MemberId),
    /// The member that stopped goes on.
    Resumed(MemberId),
    /// The member truncated the journal.
    Truncated(MemberId),
    /// The work that the seed asks of the members.
    Asked(Work),
    /// The attacks stop: the members only do the work that is left, and the
    /// line between a member and its handle loses nothing.
    Finish,
    /// The faults of the journal stopped, the run ended, and the moves of
    /// the members stop now.
    Quiet,
    /// The quiet tail gives the turn to a member: it takes the writer,
    /// applies one transfer, writes a checkpoint and truncates.
    Turn(MemberId),
    /// The member did its turn.
    TurnDone(MemberId),
    /// The member proposes a transfer in the turn of another one, or its
    /// call ended.
    Joins(MemberId, bool),
    /// Every turn is done and nobody writes any more: the end of the
    /// journal.
    Tail(u64),
    /// The whole state of a member that reached the tail.
    Final {
        /// The member.
        member: MemberId,
        /// Its next position to fold.
        position: u64,
        /// Its state.
        state: Snapshot,
    },
}

/// The key of the registry in the state of the iteration.
const REGISTRY: &str = "replicated-state-machine-sim registry";

/// What the members do now, and what the quiet tail asks of them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Phase {
    /// The attacks of the members and of their lines stopped.
    pub finishes: bool,
    /// The faults and the moves of the members stopped.
    pub quiet: bool,
    /// The work of the run.
    pub work: Progress,
    /// The member that stopped after a write, until it goes on, starts
    /// again, or another member truncated the journal.
    pub stopped: Option<MemberId>,
    /// The member that won the writer last, until it starts again.
    pub led: Option<MemberId>,
    /// The member that has the turn.
    pub turn: Option<MemberId>,
    /// The members that propose in the turn of another one, one bit each.
    pub joining: u8,
    /// The end of the journal, once nobody writes any more.
    pub tail: Option<u64>,
}

#[derive(Default)]
struct Stream {
    events: Vec<Event>,
    phase: Phase,
    next_id: u64,
    /// How long each answered write of a transfer took, the shortest first.
    writes: Vec<Duration>,
}

/// The event stream of a run. A clone shares the same stream.
#[derive(Clone, Default)]
pub struct Registry(Arc<Mutex<Stream>>);

impl Registry {
    /// The registry of this iteration, created on the first call.
    #[must_use]
    pub fn of(state: &StateHandle) -> Self {
        if let Some(registry) = state.get::<Registry>(REGISTRY) {
            return registry;
        }
        let registry = Registry::default();
        state.publish(REGISTRY, registry.clone());
        registry
    }

    /// Adds `event` to the stream.
    pub fn record(&self, event: Event) {
        let mut stream = self.lock();
        if let Event::Boot(member) = &event {
            stream.phase.joining &= !(1 << member);
            if stream.phase.led == Some(*member) {
                stream.phase.led = None;
            }
        }
        let done = &mut stream.phase.work.done;
        match &event {
            Event::Applied { .. } => done.transfers += 1,
            Event::Count(crate::CHECKPOINT) => done.checkpoints += 1,
            Event::Truncated(_) => done.truncates += 1,
            _ => {}
        }
        match &event {
            Event::Asked(work) => stream.phase.work.asked = *work,
            Event::Stopped(member) => stream.phase.stopped = Some(*member),
            Event::Resumed(member) | Event::Boot(member)
                if stream.phase.stopped == Some(*member) =>
            {
                stream.phase.stopped = None;
            }
            Event::Truncated(member) if stream.phase.stopped != Some(*member) => {
                stream.phase.stopped = None;
            }
            Event::Led { member, .. } => stream.phase.led = Some(*member),
            Event::Finish => stream.phase.finishes = true,
            Event::Quiet => {
                stream.phase.finishes = true;
                stream.phase.quiet = true;
            }
            Event::Joins(member, true) => stream.phase.joining |= 1 << member,
            Event::Joins(member, false) => stream.phase.joining &= !(1 << member),
            Event::Turn(member) => stream.phase.turn = Some(*member),
            Event::TurnDone(_) => stream.phase.turn = None,
            Event::Tail(tail) => stream.phase.tail = Some(*tail),
            _ => {}
        }
        stream.events.push(event);
    }

    /// The place of the next event.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().events.len()
    }

    /// Is the stream empty?
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lock().events.is_empty()
    }

    /// The phase of the run.
    #[must_use]
    pub fn phase(&self) -> Phase {
        self.lock().phase
    }

    /// An id for a transfer that no other transfer of the run has.
    #[must_use]
    pub fn new_id(&self) -> u64 {
        let mut stream = self.lock();
        stream.next_id += 1;
        stream.next_id
    }

    /// A write of a transfer got its answer after `took`.
    pub fn wrote_in(&self, took: Duration) {
        let mut stream = self.lock();
        let at = stream.writes.partition_point(|write| *write < took);
        stream.writes.insert(at, took);
    }

    /// How long an answered write takes: the median so far.
    #[must_use]
    pub fn write_time(&self) -> Option<Duration> {
        let stream = self.lock();
        stream.writes.get(stream.writes.len() / 2).copied()
    }

    /// Every event so far.
    #[must_use]
    pub fn events(&self) -> Vec<Event> {
        self.lock().events.clone()
    }

    fn lock(&self) -> MutexGuard<'_, Stream> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
