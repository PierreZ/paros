//! The judges of a run.
//!
//! A judge reads the event stream ([`crate::event`]) one event at a time and
//! keeps a verdict. It is a pure state machine: no clock, no random draw, no
//! moonpool type. So the same judge runs at the end of a seed of
//! moonpool-sim, on a hand-written history in a unit test, and in the
//! browser on the live page.
//!
//! | Judge | It turns red when |
//! |---|---|
//! | [`chain::Chain`] | the blocks of the hash chain have a hole, a swap or two versions at one position, or an acknowledged block is lost |
//! | [`fresh_reads::FreshReads`] | a read sent after an answer was received sees a journal older than that answer |
//! | [`fence::Fence`] | a write or a truncate is accepted under a leader after a `SetLeader` that replaced that leader was acknowledged |
//! | [`inputs::Inputs`] | an input that the journal must refuse (the unset leader uuid, an empty write, a change with no member or outside the pool, and more) gets another answer than its refusal |
//! | [`votes::Votes`] | an acceptor takes back a promise across a boot, votes below its promise, votes two values at one slot and ballot, or sends a promise or a vote before it is durable |
//! | [`settle::Settle`] | after the faults stop, a change of members that started never ends (a move, a retirement, a handover of the matchmakers, the heal of a wiped node), the journal does not settle in one leader and one configuration, or no write is acknowledged any more |
//!
//! Each judge has tests on hand-written histories (`tests/judges.rs`): a
//! correct history stays green, and each planted break turns its judge red
//! at the event that breaks the rule.
//!
//! [`Answer::Unknown`](crate::operation::Answer::Unknown) is judged as
//! "maybe": the call may land at any later time, or never. A judge never
//! turns red on a case that it cannot decide from the stream.
//!
//! **Time is the order of the stream.** The registry holds the events in
//! the order in which they happened, so "a call sent after an answer" means
//! "its first [`Event::Call`] comes after that [`Event::Answer`]". A retry
//! sends the same call again; a judge always takes the first send, because
//! the call may have been applied at its first send.
//!
//! A later step adds a judge, and never makes one less strict.

pub mod chain;
pub mod fence;
pub mod fresh_reads;
pub mod inputs;
pub mod settle;
pub mod votes;

use std::collections::BTreeMap;

use crate::event::{CallId, Event, Stamped};
use crate::operation::Operation;

/// What a judge says about the run so far.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Nothing is wrong so far.
    Green,
    /// The run broke a rule. A red verdict never turns green again.
    Red {
        /// The event at which the judge saw it ([`Stamped::seq`]).
        at: u64,
        /// The rule, and the calls or votes that break it.
        why: String,
    },
}

impl Verdict {
    /// Is the verdict red?
    #[must_use]
    pub fn is_red(&self) -> bool {
        matches!(self, Verdict::Red { .. })
    }
}

/// One judge of the event stream.
pub trait Judge: Send {
    /// The name of the judge, as the report and the live page show it.
    fn name(&self) -> &'static str;

    /// Reads the next event of the run, and returns the verdict after it.
    fn observe(&mut self, event: &Stamped) -> Verdict;

    /// The verdict at the end of the run, after [`Event::Quiet`] and the
    /// last reads.
    fn finish(&mut self) -> Verdict;
}

/// The six judges, fresh, in the order of the table above.
#[must_use]
pub fn all() -> Vec<Box<dyn Judge>> {
    vec![
        Box::new(chain::Chain::default()),
        Box::new(fresh_reads::FreshReads::default()),
        Box::new(fence::Fence::default()),
        Box::new(inputs::Inputs::default()),
        Box::new(votes::Votes::default()),
        Box::new(settle::Settle::default()),
    ]
}

/// Runs `judges` over `events` and then finishes them. Returns the name and
/// the verdict of each judge, in order. A judge stops reading at its first
/// red verdict.
#[must_use]
pub fn judge(judges: Vec<Box<dyn Judge>>, events: &[Stamped]) -> Vec<(&'static str, Verdict)> {
    judges
        .into_iter()
        .map(|mut judge| {
            let red = events
                .iter()
                .map(|event| judge.observe(event))
                .find(Verdict::is_red);
            (judge.name(), red.unwrap_or_else(|| judge.finish()))
        })
        .collect()
}

/// Runs every judge over `events`, and returns one line for each red
/// verdict: the judge, the event and the rule. Empty when every judge is
/// green.
#[must_use]
pub fn reds(events: &[Stamped]) -> Vec<String> {
    judge(all(), events)
        .into_iter()
        .filter_map(|(name, verdict)| match verdict {
            Verdict::Red { at, why } => Some(format!("judge {name}: red at event {at}: {why}")),
            Verdict::Green => None,
        })
        .collect()
}

/// A red verdict at `at`, for a judge's sticky state.
fn red(at: u64, why: String) -> Verdict {
    Verdict::Red { at, why }
}

/// The calls of the run, as several judges need them: what each call asks,
/// and when it was first sent.
#[derive(Debug, Default)]
pub(crate) struct Calls {
    calls: BTreeMap<CallId, (Operation, u64)>,
}

impl Calls {
    /// Reads `event`: a first send records its operation and its place.
    pub(crate) fn observe(&mut self, event: &Stamped) {
        if let Event::Call { call, op, .. } = &event.event {
            self.calls.entry(*call).or_insert((op.clone(), event.seq));
        }
    }

    /// The operation of `call`, and the place of its first send.
    pub(crate) fn get(&self, call: CallId) -> Option<(&Operation, u64)> {
        self.calls.get(&call).map(|(op, sent)| (op, *sent))
    }
}

/// A running maximum over the stream: the highest value that events at or
/// before a place reported. Values come in stream order.
#[derive(Debug, Default)]
pub(crate) struct Floor {
    /// `(place, maximum so far)`, with both columns increasing.
    steps: Vec<(u64, u64)>,
}

impl Floor {
    /// The event at `place` reports `value`.
    pub(crate) fn raise(&mut self, place: u64, value: u64) {
        if self.steps.last().is_none_or(|(_, max)| value > *max) {
            self.steps.push((place, value));
        }
    }

    /// The highest value reported strictly before `place`, with the place
    /// that reported it.
    pub(crate) fn before(&self, place: u64) -> Option<(u64, u64)> {
        let index = self.steps.partition_point(|(at, _)| *at < place);
        index.checked_sub(1).map(|i| self.steps[i])
    }
}
