//! The judge of prompt answers: once the journal is steady, every write and
//! every read is answered, with no call timeout of silence
//! (`Tunables::call_timeout` of paros-journal) before its answer. The time while
//! the data of the call still moves does not count, on a link or on the disk of a
//! task that holds the call: on a slow one a large write takes longer, and that is no
//! fault of the journal.
//!
//! After the faults stop, the journal settles in one leader
//! ([`Settle`]), each batcher, unbatcher, proxy leader and replica runs
//! (settle rule 8), and each replica learned the log (settle rule 10). From
//! the first poll that finds it settled, and while it stays in that
//! leadership ([`Settle::answers_now`]), nothing stops a write: a handle sends it to a batcher drawn
//! at random among the ones that are not silent (to the leader it believes when the journal has no batcher),
//! a batcher that does not know the leader asks every node, and the leader
//! answers. A read with no page asks one more node each re-send period, the
//! members that its handle heard of first, until a node that serves gives
//! the page. A send of a write or of a read in that time (its
//! first send, or a send again of a call that ended `Unknown` before) that
//! ends [`Answer::Unknown`] (nothing moved for the call timeout of its
//! handle, and no answer came) is red: the journal was steady and still did not answer.
//! The client measures the silence too, from the network and not from the
//! handle (`under_test/silence.rs`), so a handle that never gives up is red. So
//! is a call with no answer when the run ends, unless the end stopped at a red judge
//! ([`Event::Stopped`]).
//!
//! A call sent before the journal settled, or whose leadership ended
//! before it was answered, is not judged: a change of leader may cost a
//! timeout. Faults are over then, so such a call is a call of the quiet
//! tail before the journal is steady.

use std::collections::BTreeMap;

use super::settle::Settle;
use super::{Judge, Verdict, red};
use crate::event::{CallId, Event, Stamped};
use crate::operation::{Answer, Operation};

/// Turns red when a write or a read sent while the journal is steady ends with no
/// answer.
#[derive(Debug, Default)]
pub struct Answered {
    /// The judge of the quiet tail, for when the journal is steady.
    settle: Settle,
    /// The writes and the reads sent while the journal stays settled in its
    /// leadership now, with no answer to that send yet.
    waiting: BTreeMap<CallId, (u64, &'static str)>,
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
        if !self.settle.answers_now() {
            self.waiting.clear();
        }
        match &event.event {
            // Each send of a call gets its own answer, in order: a call
            // sent again is judged at that send.
            Event::Call {
                call,
                op: op @ (Operation::Write { .. } | Operation::Read { .. }),
                ..
            } if self.settle.answers_now() => {
                self.waiting.insert(*call, (event.seq, op.kind()));
            }
            Event::Answer { call, answer, .. } => {
                if let Some((_, kind)) = self.waiting.remove(call)
                    && matches!(answer, Answer::Unknown)
                {
                    let verdict = red(
                        event.seq,
                        format!(
                            "{kind} {} was sent while the journal was settled in one leadership, \
                             and it got no answer before the call timeout",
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
        if let Some(verdict) = &self.verdict {
            return verdict.clone();
        }
        // A run whose end stopped at a red judge gave no call the time to get its answer:
        // that red is the finding.
        if self.settle.stopped() {
            return Verdict::Green;
        }
        match self.waiting.first_key_value() {
            Some((call, (seq, kind))) => red(
                *seq,
                format!(
                    "{kind} {} was sent while the journal was settled in one leadership, \
                     and the run ended before its answer",
                    call.0
                ),
            ),
            None => Verdict::Green,
        }
    }
}
