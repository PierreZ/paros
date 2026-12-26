//! The judge of fresh reads: a read never sees a journal older than what a
//! client already learned.
//!
//! Every answer tells a client where the journal stands: a `Written` answer
//! says that it ends at or after `seq + count`, and a view names its
//! `next_seq` and its `first_seq`. A read sent after such an answer was
//! received must see a journal at least that far: its view has a `next_seq`
//! and a `first_seq` at or above the highest ones that any answer reported
//! before the read was sent. A read in flight while the answer comes may
//! see either side.
//!
//! The same holds for the leader: a read sent after the stream proved that
//! every lead of a leader ended ([`Leaders`]: `Leader` answers, or views
//! that name the uuids that replaced it, as many as the calls that named it
//! as `new`) never sees that leader in its view.
//!
//! This is the real-time order of a linearizable journal, judged on the
//! reads.

use crate::event::{Event, Stamped};
use crate::judge::{Calls, Floor, Judge, Leaders, Verdict, red};
use crate::operation::{Answer, Operation};

/// Turns red when a read sees a journal older than an earlier answer.
#[derive(Debug, Default)]
pub struct FreshReads {
    calls: Calls,
    /// The highest end of the journal that the answers reported.
    next: Floor,
    /// The highest `first_seq` that the answers reported.
    first: Floor,
    leaders: Leaders,
    verdict: Option<Verdict>,
}

impl FreshReads {
    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        self.calls.observe(event);
        let verdict = self.judge_answer(event);
        self.leaders.observe(event, &self.calls);
        verdict
    }

    fn judge_answer(&mut self, event: &Stamped) -> Option<Verdict> {
        let Event::Answer { call, answer, .. } = &event.event else {
            return None;
        };
        let at = event.seq;
        let (op, sent) = self.calls.get(*call)?;
        if matches!(op, Operation::Read { .. })
            && let Some(view) = answer.view()
        {
            if let Some((by, next)) = self.next.before(sent)
                && view.next_seq.0 < next
            {
                return Some(red(
                    at,
                    format!(
                        "read {} sees the journal end at {} after event {by} showed it at {next}",
                        call.0, view.next_seq.0
                    ),
                ));
            }
            if let Some((by, first)) = self.first.before(sent)
                && view.first_seq.0 < first
            {
                return Some(red(
                    at,
                    format!(
                        "read {} sees first_seq {} after event {by} showed it at {first}",
                        call.0, view.first_seq.0
                    ),
                ));
            }
            if let Some(by) = self.leaders.replaced(view.leader).filter(|by| *by < sent) {
                let leader = view.leader.map_or("no leader".to_owned(), |uuid| {
                    format!("leader {:#x}", uuid.0)
                });
                return Some(red(
                    at,
                    format!(
                        "read {} sees {leader}, which event {by} showed was replaced",
                        call.0
                    ),
                ));
            }
        }
        match answer {
            Answer::Written { seq, count } | Answer::Duplicate { seq, count } => {
                self.next.raise(at, seq.0.saturating_add(*count));
            }
            answer => {
                if let Some(view) = answer.view() {
                    self.next.raise(at, view.next_seq.0);
                    self.first.raise(at, view.first_seq.0);
                }
            }
        }
        None
    }
}

impl Judge for FreshReads {
    fn name(&self) -> &'static str {
        "fresh reads"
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
