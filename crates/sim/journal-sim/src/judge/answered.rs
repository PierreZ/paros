//! The judge of prompt answers: once the journal is steady, every write is
//! answered within one call timeout.
//!
//! After the faults stop, the journal settles in one leader
//! ([`Settle`]), and each batcher, unbatcher and proxy leader runs
//! (settle rule 8). From
//! the first poll that finds it settled, and while it stays settled in that
//! leadership, nothing stops a write: a handle sends it to a batcher drawn
//! at random (to the leader it believes when the journal has no batcher),
//! a batcher that does not know the leader asks every node, and the leader
//! answers. A send of a write in that time (its
//! first send, or a send again of a write that ended `Unknown` before) that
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
    /// The writes sent while the journal stays settled in its leadership
    /// now, with no answer to that send yet.
    waiting: BTreeSet<CallId>,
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
            // Each send of a call gets its own answer, in order: a write
            // sent again is judged at that send.
            Event::Call {
                call,
                op: Operation::Write { .. },
                ..
            } if self.settle.settled_now() => {
                self.waiting.insert(*call);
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
