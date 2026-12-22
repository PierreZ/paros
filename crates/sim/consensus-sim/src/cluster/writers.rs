//! The writers of a multi-writer journal (`WriterMode::Multi`): many
//! clients that write and truncate at once, each with one request in
//! flight (the paper's closed-loop client, `journal/command.rs`
//! `Request`), as `301b57d:specs/tla/many-writers/` models them.
//!
//! A multi-writer journal has no leader uuid and no expected position, so
//! the log does not deduplicate a write: only the client table makes a
//! request that lands twice run once. A writer sends its request again,
//! with the same id, to any leader: at its own move, and at its timeout on
//! the clock, until a reply names the request. So a request may be chosen
//! at two slots, at two leaders, and the table answers the copy.
//!
//! The network may keep a copy: one of a request that has its answer reaches,
//! late, a leader that the request went to. The table answers it again, or
//! drops it when the writer's later request ran.
//!
//! The writers also send what a writer of the other mode would send, as
//! adversarial input: a write under a leader uuid, a `SetLeader`, and an
//! empty write. The journal refuses each one, and the writer gets its reply.

use std::collections::BTreeMap;

use moonpool_walk::{Cx, sometimes};
use paros_consensus::contract::Reply;
use paros_consensus::journal::{
    ClientAddress, ClientId, Control, Entry, LeaderUuid, Op, Outcome, Request, RequestId, Seq,
};
use paros_consensus::{NodeId, Value};

use super::{Cluster, Mutant, reach};

/// How many writers write a multi-writer journal.
pub(super) const WRITERS: u64 = 3;
/// The first writer's client id: above the single-writer walk's clients.
const FIRST_WRITER: u64 = 10;
/// A writer sends its request again after this many ticks with no reply.
/// Any value of one tick or more is safe: a re-send keeps its id, and the
/// client table runs the request once. It sits inside the range of an
/// election timeout (`TIMEOUT_MIN` to `TIMEOUT_MIN + TIMEOUT_SPREAD`, 3 to
/// 8 ticks), so a request that a leader change lost goes to the next leader
/// within about one election, and a request still in its round is often
/// sent again too: a copy at a second slot, which the table answers.
const TIMEOUT_TICKS: u64 = 6;
const _: () = assert!(
    TIMEOUT_TICKS >= super::TIMEOUT_MIN
        && TIMEOUT_TICKS < super::TIMEOUT_MIN + super::TIMEOUT_SPREAD,
    "a writer's timeout sits inside the range of an election timeout"
);

/// How many answered requests of a writer the network may still hold a copy
/// of.
const LATE_WINDOW: usize = 4;

/// Oracle: every writer of a multi-writer journal gets an answer for each
/// request once the faults stop. A request that the client table drops as
/// stale gets no reply, so a writer with two requests in flight may wait
/// for good (`301b57d:specs/tla/many-writers/`, control `live_pipeline`).
pub const WRITER_ANSWERED: &str = "a writer of a multi-writer journal gets every answer";

/// One writer: a client of the journal.
#[derive(Debug)]
struct Writer {
    client: ClientId,
    /// The id of its last request.
    last_id: u64,
    /// How many operations it started: each write carries its own number.
    ops: u64,
    /// The requests it waits on, oldest first: one, but two with
    /// [`Mutant::Pipeline`].
    pending: Vec<Pending>,
    /// Its last answered requests, oldest first, each with the leaders it
    /// went to: a copy may still be on its way there.
    answered: Vec<(Request, Vec<NodeId>)>,
    /// The end of the journal its last reply named.
    heard: Seq,
}

/// A request a writer waits on.
#[derive(Debug)]
struct Pending {
    request: Request,
    /// The leaders it went to.
    sent_to: Vec<NodeId>,
    /// The ticks since it was last sent.
    age: u64,
    /// It was sent more than once.
    resent: bool,
}

/// The writers of the walk, and what they learned of the journal.
#[derive(Debug)]
pub(super) struct Writers {
    writers: Vec<Writer>,
    /// The writer of each accepted position, as the parties apply them.
    owners: BTreeMap<u64, ClientId>,
}

impl Default for Writers {
    fn default() -> Self {
        Self {
            writers: (0..WRITERS)
                .map(|i| Writer {
                    client: ClientId(FIRST_WRITER + i),
                    last_id: 0,
                    ops: 0,
                    pending: Vec::new(),
                    answered: Vec::new(),
                    heard: Seq(0),
                })
                .collect(),
            owners: BTreeMap::new(),
        }
    }
}

impl Writer {
    fn request(&mut self, op: Op) -> Request {
        self.last_id += 1;
        Request {
            client: self.client,
            id: RequestId(self.last_id),
            reply_to: ClientAddress::default(),
            op,
        }
    }

    /// A new operation: most often a write of one or two records whose
    /// bytes name the writer and the operation, so a record that lands
    /// twice is seen.
    fn next_op(&mut self, cx: &mut Cx<'_, Cluster>) -> Op {
        self.ops += 1;
        match cx.rng().below(20) {
            0..=2 => {
                // A truncate up to what the writer saw: another writer's
                // records may lie below it.
                let up_to = cx.rng().below(self.heard.0 + 2);
                Op::Control(Control::Truncate {
                    leader: LeaderUuid::UNSET,
                    up_to: Seq(up_to),
                    seen: self.heard,
                })
            }
            3 => Op::Write(Entry {
                leader: LeaderUuid(1),
                seq: self.heard,
                records: vec![self.record(0)],
            }),
            4 => Op::Control(Control::SetLeader {
                new: LeaderUuid(self.client.0.into()),
                old: None,
            }),
            5 => Op::Write(Entry {
                leader: LeaderUuid::UNSET,
                seq: self.heard,
                records: Vec::new(),
            }),
            n => {
                let count = if n % 4 == 0 { 2 } else { 1 };
                Op::Write(Entry {
                    leader: LeaderUuid::UNSET,
                    // A multi-writer write names no position the journal
                    // reads: the walk names the one it last heard.
                    seq: self.heard,
                    records: (0..count).map(|i| self.record(i)).collect(),
                })
            }
        }
    }

    /// A late copy of one of its answered requests, at a `leader` that the
    /// request went to.
    fn late_copy(&self, leader: NodeId, cx: &mut Cx<'_, Cluster>) -> Option<Request> {
        let copies: Vec<&Request> = self
            .answered
            .iter()
            .filter(|(_, sent_to)| sent_to.contains(&leader))
            .map(|(request, _)| request)
            .collect();
        cx.rng().pick(&copies).map(|copy| (*copy).clone())
    }

    /// Record `i` of the writer's current operation: its bytes name the
    /// writer, the operation and `i`.
    fn record(&self, i: u64) -> Value {
        let mut bytes = self.client.0.to_le_bytes().to_vec();
        bytes.extend_from_slice(&self.ops.to_le_bytes());
        bytes.extend_from_slice(&i.to_le_bytes());
        Value::from(bytes)
    }
}

impl Writers {
    /// The requests of one write move, for a leader: a few writers each
    /// send their pending request again, or start a new one when they wait
    /// on none, or the network delivers a late copy of an answered one.
    /// `leader` is where the batch goes; `mutant` is the bug of a
    /// control run.
    pub(super) fn batch(
        &mut self,
        leader: NodeId,
        mutant: Option<Mutant>,
        cx: &mut Cx<'_, Cluster>,
    ) -> Vec<Request> {
        let picks = 1 + cx.rng().below(WRITERS);
        let mut batch = Vec::new();
        for _ in 0..picks {
            let index = usize::try_from(cx.rng().below(WRITERS)).expect("a few writers");
            let writer = &mut self.writers[index];
            if batch.iter().any(|r: &Request| r.client == writer.client) {
                continue;
            }
            if cx.rng().chance(1, 8)
                && let Some(copy) = writer.late_copy(leader, cx)
            {
                batch.push(copy);
                continue;
            }
            let pipelines = mutant == Some(Mutant::Pipeline) && writer.pending.len() < 2;
            if writer.pending.is_empty() || (pipelines && cx.rng().chance(1, 2)) {
                let op = writer.next_op(cx);
                let request = writer.request(op);
                writer.pending.push(Pending {
                    request: request.clone(),
                    sent_to: vec![leader],
                    age: 0,
                    resent: false,
                });
                batch.push(request);
            } else if let Some(request) = Self::again(writer, leader, mutant) {
                batch.push(request);
            }
        }
        batch
    }

    /// The copy of `writer`'s oldest pending request that a re-send to
    /// `leader` carries: the same request, or under [`Mutant::ResendNewId`]
    /// the same operation under a new id.
    fn again(writer: &mut Writer, leader: NodeId, mutant: Option<Mutant>) -> Option<Request> {
        let renamed = (mutant == Some(Mutant::ResendNewId))
            .then(|| writer.pending.first().map(|p| p.request.op.clone()))
            .flatten()
            .map(|op| writer.request(op));
        let pending = writer.pending.first_mut()?;
        if let Some(request) = renamed {
            pending.request = request;
        }
        sometimes!(true, reach::RESENT);
        sometimes!(
            !pending.sent_to.contains(&leader),
            reach::MULTI_RESENT_ELSEWHERE
        );
        pending.sent_to.push(leader);
        pending.age = 0;
        pending.resent = true;
        Some(pending.request.clone())
    }

    /// One tick of the writers' clocks: the requests whose timeout ran out
    /// with no reply, sent again to `leader`.
    pub(super) fn tick(&mut self, leader: NodeId, mutant: Option<Mutant>) -> Vec<Request> {
        let mut batch = Vec::new();
        for writer in &mut self.writers {
            let Some(pending) = writer.pending.first_mut() else {
                continue;
            };
            pending.age += 1;
            if pending.age >= TIMEOUT_TICKS
                && let Some(request) = Self::again(writer, leader, mutant)
            {
                batch.push(request);
            }
        }
        batch
    }

    /// A party sent `reply`: the writer that waits on its request takes it.
    pub(super) fn replied(&mut self, reply: &Reply) {
        let Some(writer) = self.writers.iter_mut().find(|w| w.client == reply.client) else {
            return;
        };
        let Some(at) = writer.pending.iter().position(|p| p.request.id == reply.id) else {
            return;
        };
        let pending = writer.pending.remove(at);
        sometimes!(pending.resent, reach::MULTI_ANSWERED_AFTER_RESEND);
        let end = match &reply.outcome {
            Outcome::Accepted { seq, count } => Seq(seq.0 + count),
            Outcome::Refused(view) | Outcome::WrongMode(view) | Outcome::Trimmed(view) => {
                view.next_seq
            }
            _ => writer.heard,
        };
        writer.heard = writer.heard.max(end);
        if writer.answered.len() == LATE_WINDOW {
            writer.answered.remove(0);
        }
        writer.answered.push((pending.request, pending.sent_to));
    }

    /// A party applied `request` with `outcome`, over the journal's first
    /// position `first` before it: the reach of the multi-writer rules.
    pub(super) fn applied(&mut self, request: &Request, outcome: &Outcome, first: Seq) {
        match (&request.op, outcome) {
            (Op::Write(_), Outcome::Accepted { seq, count }) => {
                for position in seq.0..seq.0 + count {
                    self.owners.insert(position, request.client);
                }
            }
            (Op::Write(entry), Outcome::Repeat(first_run)) => {
                sometimes!(
                    !entry.records.is_empty() && matches!(**first_run, Outcome::Accepted { .. }),
                    reach::MULTI_COPY_ANSWERED
                );
            }
            (Op::Control(Control::Truncate { .. }), Outcome::Trimmed(after)) => {
                sometimes!(
                    self.owners
                        .range(first.0..after.first_seq.0)
                        .any(|(_, owner)| *owner != request.client),
                    reach::MULTI_CUT_OTHER
                );
            }
            (_, Outcome::WrongMode(_)) => {
                sometimes!(true, reach::MULTI_WRONG_MODE);
            }
            _ => {}
        }
    }

    /// [`WRITER_ANSWERED`] at the end of a walk: no writer waits.
    ///
    /// # Errors
    ///
    /// The first writer that still waits, and on what.
    pub(super) fn idle(&self) -> Result<(), String> {
        for writer in &self.writers {
            if let Some(pending) = writer.pending.first() {
                return Err(format!(
                    "{WRITER_ANSWERED}: writer {} waits on request {} ({:?})",
                    writer.client.0, pending.request.id.0, pending.request.op
                ));
            }
        }
        Ok(())
    }
}
