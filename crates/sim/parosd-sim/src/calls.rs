//! The calls of each journal of the cell, as its machines see them, and the
//! judges that read them.
//!
//! [`Calls`] notes a request when the first task of a machine gets it, and an
//! outcome when the first task sends it. The journal runs a request between these
//! two moments, so an order of the log is an order of the journal. It also holds
//! the calls that a client makes inside [`paros_client::Journal`], such as each try
//! of a take over, and the ones whose client is gone.
//!
//! At the end of a run, the log becomes events of journal-sim, for its judges:
//!
//! - **fence**: a write or a truncate is taken only under the leader in force;
//! - **views**: an answer agrees with the view that it carries;
//! - **writers**, on each created journal: a write lands one time, whole, and after
//!   each write that was acknowledged before it was sent.
//!
//! And for one of this crate, [`OneLead`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use journal_sim::event::{CallId, ClientId, Event, Stamped};
use journal_sim::judge::{Judge, Verdict, fence::Fence, views::Views, writers::Writers};
use journal_sim::operation::{Answer, Block, Digest, LeaderUuid, Operation, Seq, View};
use paros_consensus::Value;
use paros_consensus::contract::reply::Reply;
use paros_consensus::journal::{self, Control, JournalView, Op, Outcome, Request};
use paros_journal::wire::{ClientAnswer, Packet};

/// A request, by its client and its id in the client table.
type Key = (u64, u64);

/// What a machine heard or said.
#[derive(Clone, Debug)]
enum Heard {
    Asked(Key, Op),
    Said(Key, Outcome),
    Page(journal::Seq, Vec<Value>, JournalView),
}

/// The calls of one journal.
#[derive(Clone, Default)]
pub(crate) struct Calls {
    inner: Arc<Mutex<Inner>>,
}

#[derive(Default)]
struct Inner {
    /// Each one with its time.
    log: Vec<(u64, Heard)>,
    asked: BTreeSet<Key>,
    said: BTreeSet<Key>,
}

impl Calls {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A task got `packet`.
    pub(crate) fn hears(&self, packet: &Packet, now_ms: u64) {
        let requests: &[Request] = match packet {
            Packet::Submit { request, .. } => std::slice::from_ref(request),
            Packet::Propose { requests, .. } => requests,
            _ => return,
        };
        let mut inner = self.lock();
        for request in requests {
            let key = (request.client.0, request.id.0);
            if inner.asked.insert(key) {
                let op = request.op.clone();
                inner.log.push((now_ms, Heard::Asked(key, op)));
            }
        }
    }

    /// A task sends `packet`.
    pub(crate) fn says(&self, packet: &Packet, now_ms: u64) {
        let replies: &[Reply] = match packet {
            Packet::Reply(reply) => std::slice::from_ref(reply),
            Packet::Results(results) => &results.replies,
            Packet::Answer {
                answer:
                    ClientAnswer::Records {
                        from,
                        records,
                        view,
                    },
                ..
            } => {
                let page = Heard::Page(*from, records.clone(), *view);
                self.lock().log.push((now_ms, page));
                return;
            }
            _ => return,
        };
        let mut inner = self.lock();
        for reply in replies {
            let key = (reply.client.0, reply.id.0);
            if inner.said.insert(key) {
                let outcome = reply.outcome.clone();
                inner.log.push((now_ms, Heard::Said(key, outcome)));
            }
        }
    }

    /// The verdict of each judge. `is_created` says that a person created the
    /// journal: only there no two writes hold one record.
    pub(crate) fn judge(&self, is_created: bool) -> Vec<(&'static str, Verdict)> {
        let mut judges: Vec<Box<dyn Judge>> = vec![
            Box::new(Fence::default()),
            Box::new(Views::default()),
            Box::new(OneLead::default()),
        ];
        if is_created {
            judges.push(Box::new(Writers::default()));
        }
        journal_sim::judge::judge(judges, &self.events(is_created))
    }

    /// The log as events of journal-sim. In a created journal a write sent again in
    /// a new request is the same call: its first block names it.
    fn events(&self, by_block: bool) -> Vec<Stamped> {
        let mut events = Events::default();
        // Anyone writes a new journal, and a writer can release it.
        events.push(0, Event::Writers(journal_sim::operation::Writers::Many));
        let mut calls = BTreeMap::new();
        let mut writes = BTreeMap::new();
        for (at, heard) in &self.lock().log {
            match heard {
                Heard::Asked(key, op) => {
                    let op = operation(op);
                    let first = match &op {
                        Operation::Write { blocks, .. } if by_block => blocks.first(),
                        _ => None,
                    };
                    let new = events.new_call();
                    let call = first.map_or(new, |block| *writes.entry(block.nonce).or_insert(new));
                    calls.insert(*key, call);
                    events.asks(*at, call, op);
                }
                Heard::Said(key, outcome) => {
                    // A reply of a request that no machine got is a break of the
                    // harness, not of the journal.
                    let call = calls.get(key).expect("a machine got the request");
                    if let Some(answer) = answer(outcome) {
                        events.answers(*at, *call, answer);
                    }
                }
                Heard::Page(from, records, view) => {
                    let call = events.new_call();
                    let max = u32::try_from(records.len()).unwrap_or(u32::MAX);
                    let from = Seq(from.0);
                    events.asks(*at, call, Operation::Read { from, max });
                    let page = Answer::Records {
                        from,
                        blocks: blocks(records),
                        view: seen(view),
                    };
                    events.answers(*at, call, page);
                }
            }
        }
        events.all
    }
}

/// The events of one journal, in order.
#[derive(Default)]
struct Events {
    all: Vec<Stamped>,
    calls: u64,
}

impl Events {
    fn new_call(&mut self) -> CallId {
        self.calls += 1;
        CallId(self.calls)
    }

    fn push(&mut self, time_ms: u64, event: Event) {
        let seq = self.all.len() as u64;
        self.all.push(Stamped {
            seq,
            time_ms,
            event,
        });
    }

    fn asks(&mut self, at: u64, call: CallId, op: Operation) {
        let client = ClientId(0);
        self.push(at, Event::Call { client, call, op });
    }

    fn answers(&mut self, at: u64, call: CallId, answer: Answer) {
        let client = ClientId(0);
        self.push(
            at,
            Event::Answer {
                client,
                call,
                answer,
            },
        );
    }
}

fn uuid(leader: journal::LeaderUuid) -> LeaderUuid {
    LeaderUuid(leader.0)
}

fn seen(view: &JournalView) -> View {
    View {
        leader: view.leader.map(uuid),
        next_seq: Seq(view.next_seq.0),
        first_seq: Seq(view.first_seq.0),
    }
}

/// The blocks of `records`. A record of the cell itself is no block: a fingerprint
/// stands for it.
fn blocks(records: &[Value]) -> Vec<Block> {
    let block = |record: &Value| {
        let bytes = record.as_bytes();
        Block::from_bytes(bytes).unwrap_or_else(|| Block {
            n: 0,
            prev: Digest::EMPTY,
            nonce: bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
                (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
            }),
            pad: 0,
        })
    };
    records.iter().map(block).collect()
}

fn operation(op: &Op) -> Operation {
    match op {
        Op::Write(entry) => Operation::Write {
            leader: uuid(entry.leader),
            seq: Seq(entry.seq.0),
            blocks: blocks(&entry.records),
        },
        Op::Control(Control::Truncate {
            leader,
            up_to,
            seen,
        }) => Operation::Truncate {
            leader: uuid(*leader),
            up_to: Seq(up_to.0),
            seen: Seq(seen.0),
        },
        Op::Control(Control::SetLeader { new, old }) => Operation::SetLeader {
            new: new.map(uuid),
            old: old.map(uuid),
        },
    }
}

/// `None` for an outcome that no reply carries.
fn answer(outcome: &Outcome) -> Option<Answer> {
    Some(match outcome {
        Outcome::Accepted { seq, count } => Answer::Written {
            seq: Seq(seq.0),
            count: *count,
        },
        Outcome::Duplicate { seq, count } => Answer::Duplicate {
            seq: Seq(seq.0),
            count: *count,
        },
        Outcome::Refused(view) => Answer::Refused(seen(view)),
        Outcome::Truncated(view) => Answer::Truncated(seen(view)),
        Outcome::Leader(view) => Answer::Leader(seen(view)),
        Outcome::LeaderRefused(view) => Answer::LeaderRefused(seen(view)),
        Outcome::Trimmed(view) => Answer::Trimmed(seen(view)),
        Outcome::TruncateRefused(view) => Answer::TruncateRefused(seen(view)),
        Outcome::Repeat(_) | Outcome::Stale => return None,
    })
}

/// The judge "one lead": a program draws a new uuid for each claim, so a writer
/// whose lead ended never leads again. A late copy of an old claim shows here, also
/// when it lands after a release.
///
/// The lead of a writer ended when a call that takes its place wins, or when a call
/// sent after it was seen to lead finds another leader, or nobody.
#[derive(Debug, Default)]
pub(crate) struct OneLead {
    /// Each call, and where it was sent the first time.
    sent: BTreeMap<CallId, (Operation, u64)>,
    /// The event that first showed each writer in force.
    led: BTreeMap<LeaderUuid, u64>,
    /// The event that showed that its lead ended.
    ended: BTreeMap<LeaderUuid, u64>,
    verdict: Option<Verdict>,
}

impl OneLead {
    fn answered(&mut self, at: u64, call: CallId, answer: &Answer) -> Option<String> {
        let (op, sent) = self.sent.get(&call)?.clone();
        // A page is in the log only when it leaves, so its read can be older.
        let is_page = matches!(op, Operation::Read { .. });
        let view = answer.view();
        let leads = match (&op, answer) {
            (Operation::Write { leader, .. }, Answer::Written { .. }) => {
                (leader.0 != 0).then_some(*leader)
            }
            _ => view.and_then(|view| view.leader),
        };
        if let Some(writer) = leads
            && !is_page
            && let Some(by) = self.ended.get(&writer).filter(|by| **by < sent)
        {
            return Some(format!(
                "{} {} shows the writer {:#x} in force, whose lead ended before (event {by})",
                op.kind(),
                call.0,
                writer.0
            ));
        }
        if let (Operation::SetLeader { old: Some(old), .. }, Answer::Leader(_)) = (&op, answer) {
            self.ended.entry(*old).or_insert(at);
        }
        if let Some(view) = view
            && !is_page
        {
            for (writer, by) in &self.led {
                if *by < sent && view.leader != Some(*writer) {
                    self.ended.entry(*writer).or_insert(at);
                }
            }
        }
        if let Some(writer) = leads {
            self.led.entry(writer).or_insert(at);
        }
        None
    }
}

impl Judge for OneLead {
    fn name(&self) -> &'static str {
        "one lead"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        let at = event.seq;
        match &event.event {
            Event::Call { call, op, .. } => {
                self.sent.entry(*call).or_insert((op.clone(), at));
            }
            Event::Answer { call, answer, .. } if self.verdict.is_none() => {
                let why = self.answered(at, *call, answer);
                self.verdict = why.map(|why| Verdict::Red { at, why });
            }
            _ => {}
        }
        self.finish()
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ME: LeaderUuid = LeaderUuid(1);
    const OTHER: LeaderUuid = LeaderUuid(2);

    /// One more event: a call, or the answer to one.
    enum Step {
        Asks(u64, Operation),
        Says(u64, Answer),
    }
    use Step::{Asks, Says};

    fn lead(new: Option<LeaderUuid>, old: Option<LeaderUuid>) -> Operation {
        Operation::SetLeader { new, old }
    }

    fn view(leader: Option<LeaderUuid>) -> View {
        View {
            leader,
            ..View::default()
        }
    }

    fn judged(steps: Vec<Step>) -> Verdict {
        let mut events = Events::default();
        for step in steps {
            match step {
                Asks(call, op) => events.asks(0, CallId(call), op),
                Says(call, answer) => events.answers(0, CallId(call), answer),
            }
        }
        let judges: Vec<Box<dyn Judge>> = vec![Box::new(OneLead::default())];
        journal_sim::judge::judge(judges, &events.all).remove(0).1
    }

    /// `ME` claims the journal, and then somebody releases it.
    fn released() -> Vec<Step> {
        vec![
            Asks(1, lead(Some(ME), None)),
            Says(1, Answer::Leader(view(Some(ME)))),
            Asks(2, lead(None, Some(ME))),
            Says(2, Answer::Leader(view(None))),
        ]
    }

    #[test]
    fn a_new_writer_after_a_release_is_green() {
        let mut steps = released();
        // A write of the old writer that was sent before the release.
        steps.insert(
            2,
            Asks(
                3,
                Operation::Write {
                    leader: ME,
                    seq: Seq(0),
                    blocks: Vec::new(),
                },
            ),
        );
        steps.push(Says(
            3,
            Answer::Written {
                seq: Seq(0),
                count: 1,
            },
        ));
        steps.push(Asks(4, lead(Some(OTHER), None)));
        steps.push(Says(4, Answer::Leader(view(Some(OTHER)))));
        assert_eq!(judged(steps), Verdict::Green);
    }

    #[test]
    fn a_writer_that_leads_again_is_red() {
        // Its claim lands again after the release.
        let mut steps = released();
        steps.push(Asks(3, lead(Some(ME), None)));
        steps.push(Says(3, Answer::Leader(view(Some(ME)))));
        assert!(judged(steps).is_red());

        // Only a refusal of another client shows it.
        let mut steps = released();
        steps.push(Asks(3, lead(Some(OTHER), None)));
        steps.push(Says(3, Answer::LeaderRefused(view(Some(ME)))));
        assert!(judged(steps).is_red());

        // The release has no answer, and a later call finds nobody in force.
        let mut steps = released();
        steps.truncate(3);
        steps.push(Asks(3, lead(Some(OTHER), Some(OTHER))));
        steps.push(Says(3, Answer::LeaderRefused(view(None))));
        steps.push(Asks(
            4,
            Operation::Write {
                leader: ME,
                seq: Seq(0),
                blocks: Vec::new(),
            },
        ));
        steps.push(Says(
            4,
            Answer::Written {
                seq: Seq(0),
                count: 1,
            },
        ));
        assert!(judged(steps).is_red());
    }
}
