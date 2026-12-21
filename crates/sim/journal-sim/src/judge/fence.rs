//! The judge of the writer fence: a replaced leader never writes again.
//!
//! A `SetLeader { new, old }` replaced `old` once the stream proves that
//! it applied: its answer is `Leader`, or a view names `new` as the leader
//! ([`Leaders`]). With message faults many `SetLeader` calls are answered
//! `Unknown`, and the view is then the only proof. A uuid that led before
//! may lead again, so `old` is replaced for good once the stream proves
//! that as many of its leads ended as calls named it as `new`. From that
//! event on, a `Write` or a `Truncate` under `old` that was sent after it
//! is never accepted (`Written`, `Trimmed`). A call sent before that event
//! may still land under `old`: it may have been applied first.
//!
//! The judge also turns red on a write or a truncate accepted under a
//! leader that nobody made the leader: no `SetLeader` that may have
//! applied (answered `Leader`, or with no answer) named it as `new`, and
//! no view showed it. A refused `SetLeader` makes nobody the leader.
//!
//! With many writers ([`Event::Writers`]) there is no fence: a call under
//! the unset uuid is the careful call, and a call accepted under any other
//! uuid is red.

use crate::event::{Event, Stamped};
use crate::judge::{Calls, Judge, Leaders, Verdict, red};
use crate::operation::{Answer, Operation, Writers};

/// Turns red when a replaced leader writes.
#[derive(Debug, Default)]
pub struct Fence {
    calls: Calls,
    leaders: Leaders,
    /// The run has many writers ([`Event::Writers`]): no leader uuid ever
    /// leads.
    many: bool,
    verdict: Option<Verdict>,
}

impl Fence {
    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        self.calls.observe(event);
        if let Event::Writers(writers) = &event.event {
            self.many = *writers == Writers::Many;
        }
        let at = event.seq;
        let Event::Answer { call, answer, .. } = &event.event else {
            self.leaders.observe(event, &self.calls);
            return None;
        };
        let call = *call;
        // The answer is judged before it teaches anything: a write
        // accepted under a leader proves nothing about that leader.
        let verdict = self.judge_answer(call, answer, at);
        self.leaders.observe(event, &self.calls);
        verdict
    }

    fn judge_answer(
        &self,
        call: crate::event::CallId,
        answer: &Answer,
        at: u64,
    ) -> Option<Verdict> {
        let (op, sent) = self.calls.get(call)?;
        match (op, answer) {
            (
                Operation::Write { leader, .. } | Operation::Truncate { leader, .. },
                Answer::Written { .. } | Answer::Trimmed(_),
            ) => {
                if self.many {
                    // Many writers write under the unset uuid, and no
                    // other uuid ever leads.
                    return (leader.0 != 0).then(|| {
                        red(
                            at,
                            format!(
                                "call {} was accepted under leader {:#x} on a journal with \
                                 many writers, where no leader uuid leads",
                                call.0, leader.0
                            ),
                        )
                    });
                }
                if !self.leaders.named(*leader) {
                    return Some(red(
                        at,
                        format!(
                            "call {} was accepted under leader {:#x}, which no SetLeader that may \
                             have applied named and no view showed",
                            call.0, leader.0
                        ),
                    ));
                }
                let replaced = self.leaders.replaced(*leader);
                replaced.filter(|by| sent > *by).map(|by| {
                    red(
                        at,
                        format!(
                            "call {} was sent after leader {:#x} was replaced (event {by}) \
                             and was accepted under it",
                            call.0, leader.0
                        ),
                    )
                })
            }
            _ => None,
        }
    }
}

impl Judge for Fence {
    fn name(&self) -> &'static str {
        "fence"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if self.verdict.is_none() {
            self.verdict = self.judge(event);
        }
        self.verdict.clone().unwrap_or(Verdict::Green)
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
