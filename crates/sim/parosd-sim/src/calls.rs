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
        let (events, requests) = self.events(is_created);
        let mut judges: Vec<Box<dyn Judge>> = vec![
            Box::new(Fence::default()),
            Box::new(Views::default()),
            Box::new(OneLead::new(&events, &requests)),
        ];
        if is_created {
            judges.push(Box::new(Writers::default()));
        }
        journal_sim::judge::judge(judges, &events)
    }

    /// The log as events of journal-sim, and the call of each request. In a created
    /// journal a write sent again in a new request is the same call: its first block
    /// names it.
    fn events(&self, by_block: bool) -> (Vec<Stamped>, BTreeMap<Key, CallId>) {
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
        (events.all, calls)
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
/// The lead of a writer ended when a call sent after it was seen to lead finds
/// another leader, or nobody.
///
/// A program that gets no answer makes the same claim again, as a new request of the
/// same client with no other request between ([`Handle::set_leader`]). The
/// first one can win, another program can release the journal, and then the second one
/// wins too. So a writer leads as often as its one claim has requests. A lead after a
/// release comes only from a request that is newer than each one answered before it.
///
/// [`Handle::set_leader`]: paros_journal::handle::Handle::set_leader
#[derive(Debug, Default)]
pub(crate) struct OneLead {
    /// The request of each call that has one.
    requests: BTreeMap<CallId, Key>,
    /// Each request of the whole log, with the writer that it claims for.
    asked: BTreeMap<Key, Option<LeaderUuid>>,
    /// Each call, and where it was sent the first time.
    sent: BTreeMap<CallId, (Operation, u64)>,
    writers: BTreeMap<LeaderUuid, Lead>,
    verdict: Option<Verdict>,
}

/// What [`OneLead`] knows of one writer.
#[derive(Debug, Default)]
struct Lead {
    /// Each request that claims for it, and the event of its answer.
    claims: BTreeMap<Key, Option<u64>>,
    /// How many times it led.
    leads: usize,
    /// The event that first showed it in force, in the last of these times.
    led: Option<u64>,
    /// The call that found that this lead ended: where it was sent, and its answer.
    ended: Option<(u64, u64)>,
}

impl Lead {
    /// Can a request of its one claim make it lead again, after an end that a call
    /// sent at `sent` found?
    fn can_repeat(
        &self,
        writer: LeaderUuid,
        sent: u64,
        asked: &BTreeMap<Key, Option<LeaderUuid>>,
    ) -> bool {
        let (Some((first, _)), Some((last, _))) =
            (self.claims.first_key_value(), self.claims.last_key_value())
        else {
            return false;
        };
        let is_one_claim = first.0 == last.0
            && asked
                .range(*first..=*last)
                .all(|(_, claimed)| *claimed == Some(writer));
        let is_answered = |at: &Option<u64>| at.is_some_and(|at| at < sent);
        is_one_claim && self.leads < self.claims.len() && !is_answered(&self.claims[last])
    }
}

impl OneLead {
    /// The judge of the log `events`, whose requests are the calls of `requests`.
    fn new(events: &[Stamped], requests: &BTreeMap<Key, CallId>) -> Self {
        let claims = events.iter().filter_map(|event| match &event.event {
            Event::Call {
                call,
                op: Operation::SetLeader { new: Some(new), .. },
                ..
            } => Some((*call, *new)),
            _ => None,
        });
        let claims: BTreeMap<CallId, LeaderUuid> = claims.collect();
        let asked = requests
            .iter()
            .map(|(key, call)| (*key, claims.get(call).copied()));
        Self {
            requests: requests.iter().map(|(key, call)| (*call, *key)).collect(),
            asked: asked.collect(),
            ..Self::default()
        }
    }

    fn asks(&mut self, at: u64, call: CallId, op: &Operation) {
        self.sent.entry(call).or_insert((op.clone(), at));
        if let Operation::SetLeader { new: Some(new), .. } = op {
            let claims = &mut self.writers.entry(*new).or_default().claims;
            claims.insert(self.requests[&call], None);
        }
    }

    fn answered(&mut self, at: u64, call: CallId, answer: &Answer) -> Option<String> {
        let (op, sent) = self.sent.get(&call)?.clone();
        if let Operation::SetLeader { new: Some(new), .. } = &op {
            let claims = &mut self.writers.entry(*new).or_default().claims;
            claims.insert(self.requests[&call], Some(at));
        }
        // A page is in the log only when it leaves, so its read can be older.
        let is_page = matches!(op, Operation::Read { .. });
        let view = answer.view();
        let leads = match (&op, answer) {
            (Operation::Write { leader, .. }, Answer::Written { .. }) => {
                (leader.0 != 0).then_some(*leader)
            }
            _ => view.and_then(|view| view.leader),
        };
        if let Some(writer) = leads {
            let lead = self.writers.entry(writer).or_default();
            if lead.led.is_none() {
                (lead.led, lead.leads) = (Some(at), 1);
            }
            if let Some((from, by)) = lead.ended.filter(|(_, by)| *by < sent && !is_page) {
                if !lead.can_repeat(writer, from, &self.asked) {
                    return Some(format!(
                        "{} {} shows the writer {:#x} in force, whose lead ended before \
                         (event {by})",
                        op.kind(),
                        call.0,
                        writer.0
                    ));
                }
                lead.leads += 1;
                (lead.led, lead.ended) = (Some(at), None);
            }
        }
        if let Some(view) = view
            && !is_page
        {
            for (writer, lead) in &mut self.writers {
                if lead.led.is_some_and(|led| led < sent) && view.leader != Some(*writer) {
                    lead.ended.get_or_insert((sent, at));
                }
            }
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
                self.asks(at, *call, op);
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

    /// The verdict, where the number of a call is the id of its request. The calls of
    /// `of_other` come from another client.
    fn judged_with(steps: Vec<Step>, of_other: &[u64]) -> Verdict {
        let mut requests = BTreeMap::new();
        let mut events = Events::default();
        for step in steps {
            match step {
                Asks(call, op) => {
                    let client = u64::from(of_other.contains(&call));
                    requests.insert((client, call), CallId(call));
                    events.asks(0, CallId(call), op);
                }
                Says(call, answer) => events.answers(0, CallId(call), answer),
            }
        }
        let judges: Vec<Box<dyn Judge>> = vec![Box::new(OneLead::new(&events.all, &requests))];
        journal_sim::judge::judge(judges, &events.all).remove(0).1
    }

    fn judged(steps: Vec<Step>) -> Verdict {
        judged_with(steps, &[])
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

    /// `ME` claims the journal in the requests 1 and 3, and another client releases it
    /// between the two.
    fn claimed_again() -> Vec<Step> {
        let mut steps = released();
        steps.remove(1);
        steps.push(Asks(3, lead(Some(ME), None)));
        steps.push(Says(3, Answer::Leader(view(Some(ME)))));
        steps
    }

    #[test]
    fn a_claim_made_again_after_no_answer_is_green() {
        // The release names the writer that a page showed.
        let mut steps = claimed_again();
        steps.insert(
            1,
            Asks(
                9,
                Operation::Read {
                    from: Seq(0),
                    max: 1,
                },
            ),
        );
        let page = |leader| Answer::Records {
            from: Seq(0),
            blocks: Vec::new(),
            view: view(leader),
        };
        steps.insert(2, Says(9, page(Some(ME))));
        assert_eq!(judged_with(steps, &[2, 9]), Verdict::Green);
    }

    #[test]
    fn a_claim_leads_no_more_than_its_requests() {
        let shown = |mut steps: Vec<Step>| {
            steps.insert(1, Asks(9, lead(Some(OTHER), Some(OTHER))));
            steps.insert(2, Says(9, Answer::LeaderRefused(view(Some(ME)))));
            steps
        };
        assert_eq!(judged_with(shown(claimed_again()), &[2, 9]), Verdict::Green);

        // The client made another call between the two: a new claim.
        assert!(judged_with(shown(claimed_again()), &[9]).is_red());

        // A second release, and it leads a third time.
        let mut steps = shown(claimed_again());
        steps.push(Asks(10, lead(None, Some(ME))));
        steps.push(Says(10, Answer::Leader(view(None))));
        steps.push(Asks(11, lead(Some(OTHER), None)));
        steps.push(Says(11, Answer::LeaderRefused(view(Some(ME)))));
        assert!(judged_with(steps, &[2, 9, 10, 11]).is_red());

        // The older request lands after the newer one and a release.
        let steps = vec![
            Asks(3, lead(Some(ME), None)),
            Says(3, Answer::Leader(view(Some(ME)))),
            Asks(4, lead(None, Some(ME))),
            Says(4, Answer::Leader(view(None))),
            Asks(1, lead(Some(ME), None)),
            Says(1, Answer::Leader(view(Some(ME)))),
        ];
        assert!(judged_with(steps, &[4]).is_red());
    }

    /// A call `id` of another client that finds `leader` in force.
    fn finds(id: u64, leader: Option<LeaderUuid>) -> [Step; 2] {
        let refused = Answer::LeaderRefused(view(leader));
        [Asks(id, lead(Some(OTHER), Some(OTHER))), Says(id, refused)]
    }

    #[test]
    fn a_claim_with_no_answer_leads_once_for_each_request() {
        // No answer of the claim comes, and other clients see each lead and each end.
        let mut steps = vec![Asks(1, lead(Some(ME), None)), Asks(3, lead(Some(ME), None))];
        for (id, leader) in [(10, Some(ME)), (11, None), (12, Some(ME)), (13, None)] {
            steps.extend(finds(id, leader));
        }
        // The request 2 comes after the end of the request 3, and never runs.
        let mut late = steps;
        late.push(Asks(2, lead(Some(ME), None)));
        let others = [10, 11, 12, 13, 14];
        assert_eq!(judged_with(late, &others), Verdict::Green);

        // Two requests, and three leads.
        let mut steps = vec![Asks(1, lead(Some(ME), None)), Asks(2, lead(Some(ME), None))];
        for (id, leader) in [(10, Some(ME)), (11, None), (12, Some(ME)), (13, None)] {
            steps.extend(finds(id, leader));
        }
        steps.extend(finds(14, Some(ME)));
        assert!(judged_with(steps, &others).is_red());
    }

    #[test]
    fn a_release_answered_after_the_repeat_is_green() {
        let mut steps = vec![Asks(1, lead(Some(ME), None))];
        steps.extend(finds(10, Some(ME)));
        steps.push(Asks(11, lead(None, Some(ME))));
        steps.push(Asks(2, lead(Some(ME), None)));
        steps.push(Says(2, Answer::Leader(view(Some(ME)))));
        steps.push(Says(11, Answer::Leader(view(None))));
        steps.extend(finds(12, Some(ME)));
        assert_eq!(judged_with(steps, &[10, 11, 12]), Verdict::Green);
    }
}
