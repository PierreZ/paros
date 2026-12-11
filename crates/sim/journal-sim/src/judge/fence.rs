//! The judge of the writer fence: a replaced leader never writes again.
//!
//! A `SetLeader { new, old }` that is answered `Leader` replaced `old`.
//! From that answer on, a `Write` or a `Truncate` under `old` that was sent
//! after it is never accepted (`Written`, `Trimmed`). A call sent before
//! the answer may still land under `old`: it may have been applied first.
//!
//! The judge also turns red on a write or a truncate accepted under a
//! leader that no `SetLeader` call ever named as `new`: nobody made it the
//! leader.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{Event, Stamped};
use crate::judge::{Calls, Judge, Verdict, red};
use crate::operation::{Answer, LeaderUuid, Operation};

/// Turns red when a replaced leader writes.
#[derive(Debug, Default)]
pub struct Fence {
    calls: Calls,
    /// Each replaced leader, and the answer that replaced it.
    deposed: BTreeMap<LeaderUuid, u64>,
    /// Every leader that a `SetLeader` call named as `new`.
    named: BTreeSet<LeaderUuid>,
    verdict: Option<Verdict>,
}

impl Fence {
    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        self.calls.observe(event);
        let at = event.seq;
        let (call, answer) = match &event.event {
            Event::Call {
                op: Operation::SetLeader { new, .. },
                ..
            } => {
                self.named.insert(*new);
                return None;
            }
            Event::Answer { call, answer, .. } => (*call, answer),
            _ => return None,
        };
        let (op, sent) = self.calls.get(call)?;
        match (op, answer) {
            (Operation::SetLeader { old: Some(old), .. }, Answer::Leader(_)) => {
                self.deposed.entry(*old).or_insert(at);
                None
            }
            (
                Operation::Write { leader, .. } | Operation::Truncate { leader, .. },
                Answer::Written { .. } | Answer::Trimmed(_),
            ) => {
                if !self.named.contains(leader) {
                    return Some(red(
                        at,
                        format!(
                            "call {} was accepted under leader {:#x}, which no SetLeader named",
                            call.0, leader.0
                        ),
                    ));
                }
                let deposed = self.deposed.get(leader).copied();
                deposed.filter(|by| sent > *by).map(|by| {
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
