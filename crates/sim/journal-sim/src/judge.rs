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
//! | [`once::Once`] | two results of one request of the client table name two outcomes: the request ran two times |
//! | [`writers::Writers`] | with many writers, a write lands twice, in pieces, after its refusal, or before a write acknowledged ahead of it; in every mode, a client of the table has two requests in flight |
//! | [`settle::Settle`] | after the faults stop, a change of members that started never ends (a move, a retirement, a handover of the matchmakers, the heal of a wiped node), the journal does not settle in one leader and one configuration, or no write is acknowledged any more |
//! | [`answered::Answered`] | a write sent while the journal is settled in one leadership gets no answer within the call timeout |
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

pub mod answered;
pub mod chain;
pub mod fence;
pub mod fresh_reads;
pub mod inputs;
pub mod once;
pub mod settle;
pub mod votes;
pub mod writers;

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{CallId, Event, Stamped};
use crate::operation::{Answer, LeaderUuid, Operation};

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

/// The nine judges, fresh, in the order of the table above.
#[must_use]
pub fn all() -> Vec<Box<dyn Judge>> {
    vec![
        Box::new(chain::Chain::default()),
        Box::new(fresh_reads::FreshReads::default()),
        Box::new(fence::Fence::default()),
        Box::new(inputs::Inputs::default()),
        Box::new(votes::Votes::default()),
        Box::new(once::Once::default()),
        Box::new(writers::Writers::default()),
        Box::new(settle::Settle::default()),
        Box::new(answered::Answered::default()),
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

/// What the stream proves about the leader uuids, as the fence and the
/// fresh reads need it: which uuids led, and when each replaced uuid was
/// replaced.
///
/// A `SetLeader { new, old }` is a compare-and-set, and the workload never
/// names a uuid as `new` twice (a fresh uuid each time). So the stream
/// proves that the call applied in two ways: its answer is `Leader`, or
/// any view names `new` as the leader. Either one proves that `old` was
/// replaced at or before that event. A uuid that two calls with other
/// `old` uuids named as `new` (an odd input) proves nothing by a view: it
/// is not known which one applied.
#[derive(Debug, Default)]
pub(crate) struct Leaders {
    /// For each uuid that a `SetLeader` named as `new`, with `new` not its
    /// `old`: the `old` of each such call.
    olds: BTreeMap<LeaderUuid, BTreeSet<Option<LeaderUuid>>>,
    /// Each replaced uuid, and the place of the event that proves it.
    deposed: BTreeMap<LeaderUuid, u64>,
    /// Each uuid that may lead: named as `new` by a `SetLeader` answered
    /// `Leader` or with no answer (`Unknown`), or shown by a view.
    named: BTreeSet<LeaderUuid>,
}

impl Leaders {
    /// Reads `event`. `calls` must have read it first.
    pub(crate) fn observe(&mut self, event: &Stamped, calls: &Calls) {
        let at = event.seq;
        match &event.event {
            Event::Call {
                op: Operation::SetLeader { new, old },
                ..
            } if Some(*new) != *old => {
                self.olds.entry(*new).or_default().insert(*old);
            }
            Event::Answer { call, answer, .. } => {
                if let Some((Operation::SetLeader { new, old }, _)) = calls.get(*call) {
                    match answer {
                        Answer::Leader(_) => {
                            self.named.insert(*new);
                            if let Some(old) = old.filter(|old| old != new) {
                                self.deposed.entry(old).or_insert(at);
                            }
                        }
                        Answer::Unknown => {
                            self.named.insert(*new);
                        }
                        _ => {}
                    }
                }
                if let Some(leader) = answer.view().and_then(|view| view.leader) {
                    self.named.insert(leader);
                    if let Some(olds) = self.olds.get(&leader)
                        && let [Some(old)] = olds.iter().collect::<Vec<_>>().as_slice()
                    {
                        self.deposed.entry(*old).or_insert(at);
                    }
                }
            }
            _ => {}
        }
    }

    /// The place of the event that proves `leader` was replaced, if any.
    pub(crate) fn deposed(&self, leader: LeaderUuid) -> Option<u64> {
        self.deposed.get(&leader).copied()
    }

    /// May `leader` lead: did a `SetLeader` that may have applied, or a
    /// view, name it?
    pub(crate) fn named(&self, leader: LeaderUuid) -> bool {
        self.named.contains(&leader)
    }
}
