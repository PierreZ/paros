//! The judges of a run.
//!
//! A judge reads the event stream ([`crate::event`]) one event at a time and
//! keeps a verdict. It is a pure state machine: no clock, no random draw, no
//! moonpool type. So the same judge runs after each step of moonpool-sim,
//! on a hand-written history in a unit test, and in the browser on the live
//! page.
//!
//! | Judge | It turns red when | The broken copy that must turn it red |
//! |---|---|---|
//! | [`order::Order`] | two answers name two different records at one position | [`crate::reference::Break::TwoOrders`] |
//! | [`durability::Durability`] | an acknowledged record above `first_seq` is missing from a later read, or from the last read of the quiet check | [`crate::reference::Break::AnswerBeforeSync`] |
//! | [`fresh_reads::FreshReads`] | a read sent after an acknowledged call answers from a view that does not hold that call | [`crate::reference::Break::StaleRead`] |
//! | [`fence::Fence`] | a write or a truncate is accepted under a leader after a `SetLeader` that replaced that leader was acknowledged | [`crate::reference::Break::DeposedLeaderWrites`] |
//! | [`votes::Votes`] | an acceptor takes back a promise across a boot, votes below its promise, or votes two values at one slot and ballot | [`crate::reference::Break::PromiseNotSynced`], [`crate::reference::Break::VoteOverwritten`] |
//!
//! [`Answer::Unknown`](crate::operation::Answer::Unknown) is judged as
//! "maybe": the call may land at any later time, or never. A judge never
//! turns red on a case it cannot decide from the stream; it waits for the
//! event that decides it, and the quiet check decides the rest.
//!
//! A later gate adds a judge, and never makes one less strict. The bound of
//! a heal comes with gate 6.

pub mod durability;
pub mod fence;
pub mod fresh_reads;
pub mod order;
pub mod votes;

use std::sync::Mutex;

use moonpool_sim::{Invariant, TraceQuery};

use crate::event::Stamped;

/// What a judge says about the run so far.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Nothing is wrong so far.
    Green,
    /// The run broke a rule. A red verdict never turns green again.
    Red {
        /// The event at which the judge saw it (`Stamped::seq`).
        at: u64,
        /// The rule, and the calls or votes that break it.
        why: String,
    },
}

/// One judge of the event stream.
pub trait Judge: Send + 'static {
    /// The name of the judge, as the report and the live page show it.
    fn name(&self) -> &'static str;

    /// Reads the next event of the run, and returns the verdict after it.
    fn observe(&mut self, event: &Stamped) -> Verdict;

    /// The verdict at the end of the run, after [`Event::Quiet`] and the
    /// last reads of the quiet check.
    ///
    /// [`Event::Quiet`]: crate::event::Event::Quiet
    fn finish(&mut self) -> Verdict;
}

/// The five judges of gate 1, fresh, in the order of the table above.
#[must_use]
pub fn all() -> Vec<Box<dyn Judge>> {
    todo!()
}

/// The judges as one moonpool invariant: after each step of the
/// simulation, it reads the new `parosd.*` events of the timeline, gives
/// them to each judge in order, and fails the seed at the first red
/// verdict. It also emits each change of a verdict as a `parosd.verdict`
/// event, which the live page draws.
pub struct Bench {
    judges: Mutex<Vec<Box<dyn Judge>>>,
}

impl Bench {
    /// A bench of the given judges.
    #[must_use]
    pub fn new(judges: Vec<Box<dyn Judge>>) -> Self {
        todo!()
    }

    /// The verdict of each judge, by name.
    #[must_use]
    pub fn verdicts(&self) -> Vec<(&'static str, Verdict)> {
        todo!()
    }
}

impl Invariant for Bench {
    fn name(&self) -> &'static str {
        "parosd judges"
    }

    fn observe(&self, query: &dyn TraceQuery, sim_time_ms: u64) {
        todo!()
    }

    fn reset(&mut self) {
        todo!()
    }
}
