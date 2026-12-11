//! The one event stream of a run.
//!
//! Everything a judge or the live page knows comes from this stream. Three
//! writers fill it:
//!
//! - the workload: each call when it is sent, and each answer when it comes
//!   ([`Event::Call`], [`Event::Answer`]), then [`Event::Quiet`];
//! - moonpool-sim: each fault it injects ([`Event::Fault`]);
//! - the system under test: what each acceptor promises and votes
//!   ([`Event::Boot`], [`Event::Promise`], [`Event::Vote`]).
//!
//! Each writer emits a plain `tracing` event. moonpool-sim captures them in
//! its timeline, and [`Event::parse`] reads them back. A system under test
//! needs only `tracing` to report its votes: the production code of parosd
//! never depends on this crate (decision 3 of `README.md`). The names and
//! fields below are the whole contract between the two.
//!
//! | Event | `tracing` message | Fields |
//! |---|---|---|
//! | [`Event::Call`] | `parosd.call` | `client`, `call`, `op`, then the fields of the operation |
//! | [`Event::Answer`] | `parosd.answer` | `client`, `call`, `answer`, then the fields of the answer |
//! | [`Event::Quiet`] | `parosd.quiet` | none |
//! | [`Event::Boot`] | `parosd.boot` | `acceptor`, `round`, `node` (the promise read from disk) |
//! | [`Event::Promise`] | `parosd.promise` | `acceptor`, `round`, `node` |
//! | [`Event::Vote`] | `parosd.vote` | `acceptor`, `slot`, `round`, `node`, `value` |
//! | [`Event::Fault`] | moonpool's own fault events | as moonpool writes them |
//!
//! A system emits `parosd.promise` and `parosd.vote` only once the promise or
//! the vote is durable, before any message that tells a peer about it
//! leaves. `parosd.boot` comes once per boot, before the acceptor answers.

use moonpool_sim::TraceEvent;

use crate::fault::Fault;
use crate::operation::{Answer, Operation};

/// Which client of the workload made a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(pub u32);

/// One call of one client. A retry keeps its call id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CallId(pub u64);

/// Who votes: one acceptor of the system under test, named by the system.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AcceptorId(pub u64);

/// A Paxos ballot, ordered by round, then by node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ballot {
    /// The round.
    pub round: u64,
    /// The node that owns the ballot.
    pub node: u64,
}

/// One event of a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A client sent a call (a retry sends the same call id again).
    Call {
        /// The client.
        client: ClientId,
        /// The call.
        call: CallId,
        /// What it asks.
        op: Operation,
    },
    /// A call got its answer, or the client gave up ([`Answer::Unknown`]).
    Answer {
        /// The client.
        client: ClientId,
        /// The call.
        call: CallId,
        /// The answer.
        answer: Answer,
    },
    /// moonpool-sim injected a fault.
    Fault {
        /// The fault, as [`Fault`] names it.
        fault: Fault,
        /// The machine it hit, when it hit one.
        machine: Option<String>,
    },
    /// An acceptor booted with this promise read from its disk.
    Boot {
        /// The acceptor.
        acceptor: AcceptorId,
        /// The promise it read back.
        promise: Ballot,
    },
    /// An acceptor made a promise durable.
    Promise {
        /// The acceptor.
        acceptor: AcceptorId,
        /// The ballot it promised.
        ballot: Ballot,
    },
    /// An acceptor made a vote durable.
    Vote {
        /// The acceptor.
        acceptor: AcceptorId,
        /// The slot of the log.
        slot: u64,
        /// The ballot of the vote.
        ballot: Ballot,
        /// A fingerprint of the value voted for, chosen by the system.
        value: u64,
    },
    /// The workload stopped. From here on, the run is quiet: the judges
    /// make their last check.
    Quiet,
}

/// One event with its place in the run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stamped {
    /// Its order in the whole run, from 0.
    pub seq: u64,
    /// The simulated time, in milliseconds.
    pub time_ms: u64,
    /// The machine or the workload that emitted it.
    pub source: String,
    /// The event.
    pub event: Event,
}

impl Event {
    /// Reads one event back from the moonpool timeline. `None` for an event
    /// of another name.
    ///
    /// # Errors
    ///
    /// A `parosd.*` event with a missing or malformed field. That is a bug
    /// of its writer, and the run fails on it.
    pub fn parse(trace: &TraceEvent) -> Result<Option<Stamped>, ParseError> {
        todo!()
    }

    /// Writes this event as a `tracing` event, as [`Event::parse`] reads it.
    pub fn emit(&self) {
        todo!()
    }
}

/// A `parosd.*` event that [`Event::parse`] cannot read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError {
    /// The `tracing` message of the event.
    pub name: String,
    /// What is wrong with it.
    pub why: String,
}
