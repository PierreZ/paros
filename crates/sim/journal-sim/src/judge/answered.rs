//! The judge of prompt answers: once the journal is steady, every write is
//! answered within one call timeout.
//!
//! After the faults stop, the journal settles in one leader
//! ([`Settle`]). From the first poll that finds it settled, and while it
//! stays settled in that leadership, nothing stops a write: a handle sends
//! it to a batcher or a node, a batcher that does not know the leader asks
//! every node, and the leader answers. A write first sent in that time that
//! ends [`Answer::Unknown`] (no answer within the call timeout of its
//! handle) is red: the journal was steady and still did not answer.
//!
//! A write sent before the journal settled, or whose leadership ended
//! before it was answered, is not judged: a change of leader may cost a
//! timeout. Faults are over then, so such a write is a write of the quiet
//! tail before the journal is steady.

use std::collections::BTreeSet;

use super::settle::Settle;
use super::{Judge, Verdict, red};
use crate::event::{CallId, Event, Stamped};
use crate::operation::{Answer, Operation};

/// Turns red when a write sent while the journal is steady ends with no
/// answer.
#[derive(Debug, Default)]
pub struct Answered {
    /// The judge of the quiet tail, for when the journal is steady.
    settle: Settle,
    /// The writes first sent while the journal stays settled in its
    /// leadership now, with no answer yet.
    waiting: BTreeSet<CallId>,
    /// Every call sent so far: a judge takes the first send of a call.
    seen: BTreeSet<CallId>,
    verdict: Option<Verdict>,
}

impl Judge for Answered {
    fn name(&self) -> &'static str {
        "answered"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if let Some(verdict) = &self.verdict {
            return verdict.clone();
        }
        self.settle.observe(event);
        if !self.settle.settled_now() {
            self.waiting.clear();
        }
        match &event.event {
            Event::Call { call, op, .. } if self.seen.insert(*call) => {
                if matches!(op, Operation::Write { .. }) && self.settle.settled_now() {
                    self.waiting.insert(*call);
                }
            }
            Event::Answer { call, answer, .. } if self.waiting.remove(call) => {
                if matches!(answer, Answer::Unknown) {
                    let verdict = red(
                        event.seq,
                        format!(
                            "write {} was sent while the journal was settled in one leadership, \
                             and it got no answer within the call timeout",
                            call.0
                        ),
                    );
                    self.verdict = Some(verdict.clone());
                    return verdict;
                }
            }
            _ => {}
        }
        Verdict::Green
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
