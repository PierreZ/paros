//! The judge of views: an answer agrees with the view that it carries.
//!
//! An answer names the state of the journal that decided it
//! ([`View`](crate::operation::View)), so one answer alone can be wrong:
//!
//! - an answer that a call applied shows it: a `Leader` view names the new
//!   leader. A `Trimmed` view leaves `first_seq` at or above what the
//!   truncate asked for (the lowest of its `up_to`, the end that its caller
//!   saw, and the end of the journal), and with one writer it names the
//!   leader of the caller;
//! - a refusal names a reason. A write is refused only when its leader or its
//!   position is not the one of the view (a write under no leader names no
//!   position), a truncate only when its leader is not, and a `SetLeader` only when its `old` is not the
//!   leader of the view. A `SetLeader` that asks for nothing (its `new` is
//!   its `old`, or the unset uuid) is refused in any view;
//! - a refusal names a leader that may have led while its call was in flight,
//!   because the journal judges a call when it applies it: never a uuid that
//!   no `SetLeader` named, and never a leader whose every lead the stream
//!   proved ended before the call was sent ([`Leaders`]);
//! - with one writer, a refused write never lands: no read, before or after
//!   the refusal, holds one of its blocks. A write that is too large never
//!   lands. A write that another
//!   answer refuses never lands when it was sent once, or when the view of a
//!   `Refused` already ends past its position (a send that landed would
//!   answer `Duplicate`); else another send of it may land.
//!   [`writers`](super::writers) holds this rule with many writers;
//! - with one writer, a journal that had a leader has one for ever: the view of a call sent
//!   after an answer that named a leader names one too.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{CallId, Event, Stamped};
use crate::judge::{Calls, Judge, Leaders, Verdict, red};
use crate::operation::{Answer, LeaderUuid, Operation, Writers, under};

/// Turns red when an answer and its view do not agree.
#[derive(Debug, Default)]
pub struct Views {
    calls: Calls,
    /// How many times each call was sent.
    sends: BTreeMap<CallId, u32>,
    /// The journal has many writers.
    many: bool,
    /// The write that carried each block that never lands, by nonce, and the
    /// place of the refusal.
    refused: BTreeMap<u64, (CallId, u64)>,
    /// The place of the first read that held each block, by nonce.
    shown: BTreeMap<u64, u64>,
    /// The place of the first answer that named a leader.
    led: Option<u64>,
    /// Each uuid that a `SetLeader` named as `new`.
    claimed: BTreeSet<LeaderUuid>,
    /// What the stream proves about the leaders.
    leaders: Leaders,
    verdict: Option<Verdict>,
}

impl Views {
    fn judge(&mut self, event: &Stamped) -> Option<String> {
        self.calls.observe(event);
        let why = self.judge_event(event);
        self.leaders.observe(event, &self.calls);
        why
    }

    fn judge_event(&mut self, event: &Stamped) -> Option<String> {
        match &event.event {
            Event::Writers(writers) => self.many = *writers == Writers::Many,
            Event::Call { call, op, .. } => {
                *self.sends.entry(*call).or_default() += 1;
                if let Operation::SetLeader { new: Some(new), .. } = op {
                    self.claimed.insert(*new);
                }
            }
            Event::Answer { call, answer, .. } => {
                let why = self
                    .applied(*call, answer)
                    .or_else(|| self.leaderless(*call, answer))
                    .or_else(|| self.baseless(*call, answer))
                    .or_else(|| self.outdated(*call, answer))
                    .or_else(|| self.lands(event.seq, *call, answer));
                if answer.view().is_some_and(|view| view.leader.is_some()) {
                    self.led.get_or_insert(event.seq);
                }
                return why;
            }
            _ => {}
        }
        None
    }

    /// The view of an answer that says that its call applied shows it.
    fn applied(&self, call: CallId, answer: &Answer) -> Option<String> {
        let (op, _) = self.calls.get(call)?;
        match (op, answer) {
            (Operation::SetLeader { new, .. }, Answer::Leader(view)) if view.leader != *new => {
                Some(format!(
                    "set leader {} won, and its view names another leader: {op:?}, {view:?}",
                    call.0
                ))
            }
            (Operation::Truncate { leader, .. }, Answer::Trimmed(view))
                if view.leader != under(*leader) =>
            {
                Some(format!(
                    "truncate {} is answered trimmed under another leader: {op:?}, {view:?}",
                    call.0
                ))
            }
            (Operation::Truncate { up_to, seen, .. }, Answer::Trimmed(view)) => {
                let asked = (*up_to).min(*seen).min(view.next_seq);
                (view.first_seq < asked).then(|| {
                    format!(
                        "truncate {} is answered trimmed with first_seq {}, below the {} it \
                         asked for",
                        call.0, view.first_seq.0, asked.0
                    )
                })
            }
            _ => None,
        }
    }

    /// With one writer nobody releases the journal: once there is a leader,
    /// every later view names one.
    fn leaderless(&self, call: CallId, answer: &Answer) -> Option<String> {
        if self.many {
            return None;
        }
        let (_, sent) = self.calls.get(call)?;
        let by = self.led.filter(|by| *by < sent)?;
        let view = answer.view()?;
        view.leader.is_none().then(|| {
            format!(
                "the answer to call {} sees no leader after event {by} named one",
                call.0
            )
        })
    }

    /// A refusal names a reason.
    fn baseless(&self, call: CallId, answer: &Answer) -> Option<String> {
        let (op, _) = self.calls.get(call)?;
        let baseless = match (op, answer) {
            // An empty write is refused in any view (`judge::inputs`).
            (
                Operation::Write {
                    leader,
                    seq,
                    blocks,
                },
                Answer::Refused(view),
            ) => {
                // A write under no leader names no position.
                let lead = under(*leader);
                !blocks.is_empty()
                    && view.leader == lead
                    && (lead.is_none() || view.next_seq == *seq)
            }
            (Operation::Truncate { leader, .. }, Answer::TruncateRefused(view)) => {
                view.leader == under(*leader)
            }
            (Operation::SetLeader { new, old }, Answer::LeaderRefused(view)) => {
                view.leader == *old && new != old && *new != Some(LeaderUuid(0))
            }
            _ => false,
        };
        baseless.then(|| {
            format!(
                "call {} is refused with no reason: {op:?}, {answer:?}",
                call.0
            )
        })
    }

    /// A refusal names a leader that may have led while its call was in
    /// flight.
    fn outdated(&self, call: CallId, answer: &Answer) -> Option<String> {
        let (Answer::Refused(view) | Answer::TruncateRefused(view) | Answer::LeaderRefused(view)) =
            answer
        else {
            return None;
        };
        let (_, sent) = self.calls.get(call)?;
        if let Some(leader) = view.leader
            && !self.claimed.contains(&leader)
        {
            return Some(format!(
                "call {} is refused under leader {:#x}, which no SetLeader named",
                call.0, leader.0
            ));
        }
        let by = self.leaders.replaced(view.leader).filter(|by| *by < sent)?;
        Some(format!(
            "call {} is refused with the view {view:?}, whose leader event {by} showed was \
             replaced before the call was sent",
            call.0
        ))
    }

    /// With one writer, no read holds a block of a write that never lands.
    fn lands(&mut self, at: u64, call: CallId, answer: &Answer) -> Option<String> {
        if self.many {
            return None;
        }
        if let Answer::Records { blocks, .. } = answer {
            for block in blocks {
                self.shown.entry(block.nonce).or_insert(at);
            }
            return blocks
                .iter()
                .find_map(|block| self.refused.get(&block.nonce))
                .map(|(write, by)| {
                    format!(
                        "read {} holds a block of write {}, which event {by} refused",
                        call.0, write.0
                    )
                });
        }
        let (
            Operation::Write {
                leader,
                seq,
                blocks,
            },
            _,
        ) = self.calls.get(call)?
        else {
            return None;
        };
        // A write under no leader is sent again as the same request of the
        // client table: its outcome is final.
        let once = leader.0 == 0 || self.sends.get(&call) == Some(&1);
        let never = match answer {
            Answer::TooLarge => true,
            Answer::Refused(view) => once || view.next_seq > *seq,
            Answer::Truncated(_) => once,
            _ => false,
        };
        if !never {
            return None;
        }
        for block in blocks {
            self.refused.insert(block.nonce, (call, at));
        }
        blocks
            .iter()
            .find_map(|block| self.shown.get(&block.nonce))
            .map(|by| {
                format!(
                    "write {} is refused, and the read of event {by} holds a block of it",
                    call.0
                )
            })
    }
}

impl Judge for Views {
    fn name(&self) -> &'static str {
        "views"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if self.verdict.is_none() {
            self.verdict = self.judge(event).map(|why| red(event.seq, why));
        }
        self.verdict.clone().unwrap_or(Verdict::Green)
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
