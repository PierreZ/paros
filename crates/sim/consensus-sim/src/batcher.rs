//! The batcher and the unbatcher under the walk (#145 (batchers),
//! Compartmentalized Paxos §3.5 and §4.1-§4.2).
//!
//! Writers are the clients: each has one write in flight (a closed-loop
//! client of the paper), with a new request id for each new write. They
//! push writes of two multi-writer journals into one [`Batcher`]. Its
//! batches travel over the walk's network to the node the batcher thinks
//! leads. The leader lands a batch whole at its journal: the replica runs
//! each request alone, through the client table, and sends one
//! [`ResultBatch`] to the unbatcher, which gives each writer its reply
//! ([`Unbatcher::scatter`]). A node that does not lead refuses the batch:
//! the batcher holds it ([`Batcher::not_leader`]), asks who leads, and
//! sends its held batches to a new leader ([`Batcher::leader_changed`]).
//! The batcher has no disk: a crash loses its lanes and its held batches,
//! and a writer pushes again a write that got no answer. The network drops
//! and duplicates every message, so a batch may land more than once; the
//! client table runs each write once.
//!
//! The oracles, each written from the module contract of `batcher.rs` and
//! `journal/state.rs`:
//!
//! - [`ONE_JOURNAL`]: a batch holds the writes of one journal only.
//! - [`WITHIN_LIMITS`]: a merged batch stays within the limits; only a
//!   write over the limits by itself goes alone.
//! - [`IN_ORDER`]: a batch holds each write's own records.
//! - [`SCATTER`]: each reply gives the write the range that holds its own
//!   records in the journal. An empty write is refused, at the position it
//!   would have taken (a range of no record).
//! - [`RUN_ONCE`]: the records of a write are in its journal at most once.
//!   The leader of this walk lands a batch with a model of the client
//!   table (the replica's own table is judged in the cluster walk, by the
//!   journal rules and [`REPLY_RAN`](crate::oracle::ledger::REPLY_RAN)).
//!   So this oracle judges the batcher: it keeps the client and the id of
//!   each request across its re-sends, and a request it pushes again
//!   after a crash keeps them too, so the table sees a copy.
//!
//! The liveness claim: once the faults stop, every write is answered.

use std::collections::{BTreeMap, BTreeSet};

use moonpool_tla::Value;
use moonpool_walk::{Cx, Model, Phase, sometimes};
use paros_consensus::batcher::{Batch, BatchLimits, Batcher, Unbatcher};
use paros_consensus::contract::ResultBatch;
use paros_consensus::journal::{
    ClientId, Command, Entry, JournalId, JournalView, LeaderUuid, Op, Outcome, Request, RequestId,
    Seq,
};
use paros_consensus::replica::{Committed, replies_of};
use paros_consensus::{Ballot, NodeId, Slot};

use crate::trace::{Trace, int};

/// Oracle: a batch never mixes journals.
pub const ONE_JOURNAL: &str = "a batch holds the writes of one journal";
/// Oracle: a merged batch stays within the limits.
pub const WITHIN_LIMITS: &str = "a merged batch stays within the limits";
/// Oracle: a batch holds each write's own records.
pub const IN_ORDER: &str = "a batch holds each write's own records";
/// Oracle: each write's reply covers its own records.
pub const SCATTER: &str = "the unbatcher answers each write with its own records";
/// Oracle: the client table runs each write once, as the batcher keeps
/// each request's client and id across its re-sends.
pub const RUN_ONCE: &str = "the records of a write are in its journal at most once";

/// The coverage sites of the batcher walk.
pub mod reach {
    /// A batch merged two writes or more.
    pub const MERGED: &str = "batcher walk: a batch merged several writes";
    /// A result batch answered several writers.
    pub const SCATTERED: &str = "batcher walk: a merged answer was scattered";
    /// A write went alone, over the limits.
    pub const ALONE: &str = "batcher walk: a write over the limits went alone";
    /// A write landed twice and ran once.
    pub const TWICE: &str = "batcher walk: a write landed twice";
    /// A batch that a node refused went to a new leader.
    pub const RESENT: &str = "batcher walk: a held batch went to a new leader";
    /// An empty write in a batch with other writes was refused.
    pub const EMPTY_MERGED: &str = "batcher walk: an empty write in a merged batch was refused";
}

/// Writers of the walk.
const WRITERS: u64 = 4;
/// The nodes that may lead.
const NODES: u64 = 2;
/// The limits every seed runs under.
const LIMITS: BatchLimits = BatchLimits {
    max_records: 6,
    max_bytes: 24,
    flush_requests: 3,
};

/// A write's token: the writer, and its own count.
pub type Token = (u64, u64);

/// The client of writer `writer`: ids start at 1, as 0 names no client.
fn client(writer: u64) -> ClientId {
    ClientId(writer + 1)
}

/// The token of a request of the walk.
fn token_of(client: ClientId, id: RequestId) -> Token {
    (client.0 - 1, id.0 - 1)
}

/// A message of the batcher walk.
#[derive(Clone, Debug)]
pub enum BatchMsg {
    /// The batch numbered `id` (from 1, in flush order) on its way to node
    /// `to`.
    Batch { id: u64, to: u64, batch: Batch },
    /// Node `from` does not lead: it refuses the batch numbered `id`.
    NotLeader { id: u64, batch: Batch },
    /// The batcher asks who leads.
    WhoLeads,
    /// The answer: node `leader` leads.
    Leads { leader: u64 },
    /// The results of a landed batch, to the unbatcher.
    Results { batch: ResultBatch },
    /// The answer of one write, to its writer: the range it landed at.
    Answer { token: Token, seq: u64, count: u64 },
}

/// The moves of the batcher walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchAction {
    /// A writer with no write in flight pushes a new write.
    Write,
    /// The batcher's tick flushes every lane.
    Tick,
    /// Every writer pushes again its write with no answer.
    Retry,
    /// Another node starts to lead.
    Elect,
}

/// One step of the batcher walk, for `301b57d:specs/tla/batcher/BatcherTrace.tla`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchEvent {
    /// The planted bug ([`BatchMutant`]) changed what this step did. The
    /// trace leaves it out: it marks the walks of a control of the traces that
    /// hold the bug (`crate::harness::Control`).
    Planted,
    /// A writer made the write `token`: `count` records and `bytes` bytes
    /// for the journal `journal`.
    Write {
        token: Token,
        journal: u64,
        count: u64,
        bytes: u64,
    },
    /// The write `token` joined the lane of its journal.
    Push { token: Token },
    /// A batch of `writes` left the batcher for `journal`.
    Flush { journal: u64, writes: Vec<Token> },
    /// The batcher stopped and lost its lanes.
    Crash,
    /// The batch numbered `id` landed when its journal held `seq` records.
    Land { id: u64, seq: u64 },
    /// A writer heard the range of its write `token`.
    Answer { token: Token, seq: u64, count: u64 },
}

/// A bug planted in the batcher walk, for the trace check's control.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BatchMutant {
    /// No bug.
    #[default]
    None,
    /// The batcher sends a merged lane with its writes in the reverse of
    /// push order. Every oracle of the walk passes; the trace check refuses
    /// the flush.
    ReverseLane,
    /// The leader lands each request with no client table: a copy of a
    /// write that a re-sent or duplicated batch carries runs again. Caught
    /// by [`RUN_ONCE`].
    NoTable,
}

/// A write a writer made.
#[derive(Clone, Debug)]
struct Write {
    journal: JournalId,
    records: Vec<Vec<u8>>,
}

/// The batcher with what it knows of the leader.
struct BatcherNode {
    batcher: Batcher,
    /// The node it thinks leads.
    leader: u64,
}

/// One journal at its leader: the records, and the replica's client table.
#[derive(Default)]
struct JournalLog {
    records: Vec<Vec<u8>>,
    /// Per client, its last request that ran and the range it got.
    table: BTreeMap<ClientId, (RequestId, Outcome)>,
    /// The slots it landed.
    slots: u64,
}

/// The batcher and the multi-writer journals under walk.
pub struct BatchModel {
    batcher: Option<BatcherNode>,
    /// The node that leads now.
    leader: u64,
    /// Every write made, by token.
    writes: BTreeMap<Token, Write>,
    /// The write in flight of each writer.
    pending: BTreeMap<u64, Token>,
    /// Per writer, its next count.
    counts: Vec<u64>,
    /// Per journal, its log at the leader.
    journals: BTreeMap<JournalId, JournalLog>,
    /// Per write, how many times a batch that holds it landed.
    landed: BTreeMap<Token, u64>,
    /// Per write, how many times the replica ran it.
    ran: BTreeMap<Token, u64>,
    /// Each batch sent, by number.
    sent: Vec<Batch>,
    /// The answers heard: a write and its position. The network duplicates
    /// answers; a copy changes nothing, so the trace records the first copy
    /// only (a trace records only the steps that change the model's state).
    heard: BTreeSet<(Token, u64)>,
    /// Whether a held batch went to a new leader.
    resent: bool,
    mutant: BatchMutant,
}

fn journal(id: u64) -> JournalId {
    JournalId(id)
}

impl Model for BatchModel {
    type Msg = BatchMsg;
    type Node = ();
    type Action = BatchAction;
    type Event = BatchEvent;

    fn new(_cx: &mut Cx<'_, Self>) -> Self {
        Self::build(BatchMutant::None)
    }

    fn actions() -> &'static [BatchAction] {
        &[
            BatchAction::Write,
            BatchAction::Tick,
            BatchAction::Retry,
            BatchAction::Elect,
        ]
    }

    fn weight(action: BatchAction, phase: Phase) -> u32 {
        match (action, phase) {
            (BatchAction::Write, Phase::Chaos) => 20,
            (BatchAction::Elect, Phase::Chaos) => 1,
            (BatchAction::Write | BatchAction::Elect, _) => 0,
            (BatchAction::Tick, _) => 6,
            (BatchAction::Retry, _) => 2,
        }
    }

    fn act(&mut self, action: BatchAction, cx: &mut Cx<'_, Self>) {
        match action {
            BatchAction::Write => {
                let writer = cx.rng().below(WRITERS);
                if self.pending.contains_key(&writer) {
                    return;
                }
                let index = usize::try_from(writer).expect("small");
                let token = (writer, self.counts[index]);
                self.counts[index] += 1;
                let count = cx.rng().below(9);
                let records: Vec<Vec<u8>> = (0..count)
                    .map(|i| {
                        let len = usize::try_from(cx.rng().below(6)).expect("small");
                        let mut bytes = vec![u8::try_from(i).expect("small"); len];
                        bytes.extend_from_slice(&token.1.to_le_bytes()[..1]);
                        bytes.push(u8::try_from(writer).expect("small"));
                        bytes
                    })
                    .collect();
                let id = cx.rng().below(2);
                cx.record(BatchEvent::Write {
                    token,
                    journal: id,
                    count,
                    bytes: records.iter().map(|r| r.len() as u64).sum(),
                });
                let write = Write {
                    journal: journal(id),
                    records,
                };
                self.writes.insert(token, write);
                self.pending.insert(writer, token);
                self.push(token, cx);
            }
            BatchAction::Tick => {
                if let Some(node) = self.batcher.as_mut() {
                    let out = node.batcher.tick();
                    self.send(out, cx);
                }
            }
            BatchAction::Retry => {
                let tokens: Vec<Token> = self.pending.values().copied().collect();
                for token in tokens {
                    self.push(token, cx);
                }
            }
            BatchAction::Elect => {
                self.leader = (self.leader + 1) % NODES;
            }
        }
    }

    fn deliver(&mut self, message: BatchMsg, cx: &mut Cx<'_, Self>) {
        match message {
            BatchMsg::Batch { id, to, batch } => {
                if to == self.leader {
                    self.land(id, &batch, cx);
                } else {
                    cx.send(BatchMsg::NotLeader { id, batch });
                }
            }
            BatchMsg::NotLeader { id: _, batch } => {
                if let Some(node) = self.batcher.as_mut() {
                    node.batcher.not_leader(batch);
                    cx.send(BatchMsg::WhoLeads);
                }
            }
            BatchMsg::WhoLeads => cx.send(BatchMsg::Leads {
                leader: self.leader,
            }),
            BatchMsg::Leads { leader } => {
                let Some(node) = self.batcher.as_mut() else {
                    return;
                };
                if node.leader == leader {
                    return;
                }
                node.leader = leader;
                let held = node.batcher.leader_changed();
                self.resent |= !held.is_empty();
                for batch in held {
                    let id = self.number(&batch);
                    cx.send(BatchMsg::Batch {
                        id,
                        to: leader,
                        batch,
                    });
                }
            }
            BatchMsg::Results { batch } => {
                let replies = Unbatcher::scatter(batch);
                sometimes!(replies.len() > 1, reach::SCATTERED);
                for reply in replies {
                    let token = token_of(reply.client, reply.id);
                    let empty = self.writes[&token].records.is_empty();
                    let (seq, count) = match reply.outcome {
                        Outcome::Accepted { seq, count } if !empty => (seq, count),
                        Outcome::Refused(view) if empty => (view.next_seq, 0),
                        _ => panic!(
                            "{SCATTER}: a write with records is accepted, an empty one refused: {reply:?}"
                        ),
                    };
                    cx.send(BatchMsg::Answer {
                        token,
                        seq: seq.0,
                        count,
                    });
                }
            }
            BatchMsg::Answer { token, seq, count } => {
                if self.heard.insert((token, seq)) {
                    cx.record(BatchEvent::Answer { token, seq, count });
                }
                let write = &self.writes[&token];
                assert!(
                    count == write.records.len() as u64,
                    "{SCATTER}: write {token:?} answered {count} records"
                );
                let log = &self.journals[&write.journal].records;
                let start = usize::try_from(seq).expect("small");
                let end = start + write.records.len();
                assert!(
                    log.get(start..end) == Some(&write.records[..]),
                    "{SCATTER}: write {token:?} answered [{seq}, {end}) over other records"
                );
                if self.pending.get(&token.0) == Some(&token) {
                    self.pending.remove(&token.0);
                }
            }
        }
    }

    fn nodes(&self) -> Vec<()> {
        vec![()]
    }

    fn is_up(&self, _node: &()) -> bool {
        self.batcher.is_some()
    }

    fn crash(&mut self, _node: &(), cx: &mut Cx<'_, Self>) {
        if self.batcher.take().is_some() {
            cx.record(BatchEvent::Crash);
        }
    }

    fn restart(&mut self, _node: &(), _cx: &mut Cx<'_, Self>) {
        if self.batcher.is_none() {
            self.batcher = Some(BatcherNode::new());
        }
    }

    fn converged(&self) -> Result<(), String> {
        if self.pending.is_empty() {
            Ok(())
        } else {
            Err(format!("{} writes have no answer", self.pending.len()))
        }
    }

    fn finish(&mut self) {
        sometimes!(self.landed.values().any(|n| *n > 1), reach::TWICE);
        sometimes!(self.resent, reach::RESENT);
    }

    fn describe(&self) -> String {
        format!(
            "batcher up={} leader {} pending {:?} landed {:?}",
            self.batcher.is_some(),
            self.leader,
            self.pending,
            self.landed
        )
    }
}

impl BatcherNode {
    /// A batcher that starts with no lane and guesses node 0 leads.
    fn new() -> Self {
        Self {
            batcher: Batcher::new(LIMITS),
            leader: 0,
        }
    }
}

impl BatchModel {
    /// The walk with `mutant` planted.
    ///
    /// # Panics
    ///
    /// When the walk's limits are not usable.
    #[must_use]
    pub fn build(mutant: BatchMutant) -> Self {
        assert!(LIMITS.valid(), "the walk's limits are usable");
        Self {
            batcher: Some(BatcherNode::new()),
            leader: 0,
            writes: BTreeMap::new(),
            pending: BTreeMap::new(),
            counts: vec![0; usize::try_from(WRITERS).expect("small")],
            journals: BTreeMap::new(),
            landed: BTreeMap::new(),
            ran: BTreeMap::new(),
            sent: Vec::new(),
            heard: BTreeSet::new(),
            resent: false,
            mutant,
        }
    }

    /// The request of the write `token`.
    fn request(&self, token: Token) -> Request {
        let write = &self.writes[&token];
        Request {
            client: client(token.0),
            id: RequestId(token.1 + 1),
            reply_to: paros_consensus::journal::ClientAddress::default(),
            op: Op::Write(Entry {
                leader: LeaderUuid::UNSET,
                seq: Seq(0),
                records: write.records.iter().cloned().map(Into::into).collect(),
            }),
        }
    }

    /// Whether the write `token` goes alone: over the limits by itself.
    fn alone(&self, token: Token) -> bool {
        let write = &self.writes[&token];
        let bytes: usize = write.records.iter().map(Vec::len).sum();
        write.records.len() > LIMITS.max_records || bytes > LIMITS.max_bytes
    }

    /// The write `token` into the batcher. The batches it flushes before
    /// the write joins its lane come before its `Push`; the lane it joined,
    /// when that flushes, comes after. A write that goes alone joins no
    /// lane.
    fn push(&mut self, token: Token, cx: &mut Cx<'_, Self>) {
        let request = self.request(token);
        let alone = self.alone(token);
        let journal = self.writes[&token].journal;
        let Some(node) = self.batcher.as_mut() else {
            return;
        };
        let out = node.batcher.push(journal, request);
        // A lane flushes once it holds `flush_requests`: a lane flushed
        // before the write joins holds fewer, the lane it joined holds that
        // many. A lane may hold an earlier push of the same write, so the
        // tokens do not tell the two apart.
        let (after, before): (Vec<_>, Vec<_>) = out
            .into_iter()
            .partition(|batch| !alone && batch.requests.len() >= LIMITS.flush_requests);
        self.send(before, cx);
        if !alone {
            cx.record(BatchEvent::Push { token });
        }
        self.send(after, cx);
    }

    /// The number of `batch`: the first batch sent that equals it. A held
    /// batch that goes to a new leader is the batch the batcher flushed.
    fn number(&self, batch: &Batch) -> u64 {
        let index = self
            .sent
            .iter()
            .position(|sent| sent == batch)
            .expect("a held batch was flushed");
        index as u64 + 1
    }

    /// Judge each batch as it leaves the batcher, then put it in flight to
    /// the node the batcher thinks leads.
    fn send(&mut self, batches: Vec<Batch>, cx: &mut Cx<'_, Self>) {
        let to = self.batcher.as_ref().map_or(0, |node| node.leader);
        for mut batch in batches {
            if self.mutant == BatchMutant::ReverseLane && batch.requests.len() > 1 {
                batch.requests.reverse();
                cx.record(BatchEvent::Planted);
            }
            let mut tokens = Vec::new();
            for request in &batch.requests {
                let token = token_of(request.client, request.id);
                let write = &self.writes[&token];
                assert!(write.journal == batch.journal, "{ONE_JOURNAL}: {token:?}");
                let Op::Write(entry) = &request.op else {
                    panic!("{IN_ORDER}: {token:?} is a write");
                };
                assert!(
                    entry
                        .records
                        .iter()
                        .map(|r| r.to_vec())
                        .eq(write.records.iter().cloned()),
                    "{IN_ORDER}: {token:?} carries other records"
                );
                tokens.push(token);
            }
            if batch.requests.len() > 1 {
                sometimes!(true, reach::MERGED);
                assert!(
                    batch.records() <= LIMITS.max_records && batch.bytes() <= LIMITS.max_bytes,
                    "{WITHIN_LIMITS}: {} records, {} bytes",
                    batch.records(),
                    batch.bytes()
                );
            } else {
                sometimes!(
                    batch.records() > LIMITS.max_records || batch.bytes() > LIMITS.max_bytes,
                    reach::ALONE
                );
            }
            cx.record(BatchEvent::Flush {
                journal: batch.journal.0,
                writes: tokens,
            });
            self.sent.push(batch.clone());
            let id = self.sent.len() as u64;
            cx.send(BatchMsg::Batch { id, to, batch });
        }
    }

    /// A batch lands whole at the leader of its journal: the replica runs
    /// each request alone through the client table, and sends the results
    /// to the unbatcher.
    fn land(&mut self, id: u64, batch: &Batch, cx: &mut Cx<'_, Self>) {
        let log = self.journals.entry(batch.journal).or_default();
        let seq = log.records.len() as u64;
        cx.record(BatchEvent::Land { id, seq });
        log.slots += 1;
        let slot = Slot(log.slots);
        let mut outcomes = Vec::new();
        for request in &batch.requests {
            let token = token_of(request.client, request.id);
            *self.landed.entry(token).or_default() += 1;
            let seen = if self.mutant == BatchMutant::NoTable {
                None
            } else {
                log.table.get(&request.client)
            };
            let outcome = match seen {
                Some((last, _)) if request.id < *last => Outcome::Stale,
                Some((last, outcome)) if request.id == *last => {
                    Outcome::Repeat(Box::new(outcome.clone()))
                }
                _ => {
                    let Op::Write(entry) = &request.op else {
                        unreachable!("the walk writes only")
                    };
                    let at = log.records.len() as u64;
                    let before = self.writes[&token].records.len();
                    log.records
                        .extend(entry.records.iter().map(|record| record.to_vec()));
                    // A multi-writer journal refuses an empty write, at the
                    // position it would have taken.
                    let empty = entry.records.is_empty();
                    sometimes!(empty && batch.requests.len() > 1, reach::EMPTY_MERGED);
                    let outcome = if empty {
                        Outcome::Refused(JournalView {
                            leader: None,
                            next_seq: Seq(at),
                            first_seq: Seq(0),
                        })
                    } else {
                        Outcome::Accepted {
                            seq: Seq(at),
                            count: entry.records.len() as u64,
                        }
                    };
                    assert!(before == entry.records.len(), "{IN_ORDER}: {token:?}");
                    let runs = self.ran.entry(token).or_default();
                    *runs += 1;
                    assert!(*runs == 1, "{RUN_ONCE}: {token:?} ran {runs} times");
                    log.table
                        .insert(request.client, (request.id, outcome.clone()));
                    outcome
                }
            };
            outcomes.push(outcome);
        }
        let committed = Committed {
            slot,
            ballot: Ballot {
                round: 1,
                node: NodeId(self.leader + 1),
                step: 0,
            },
            command: Command::Batch(batch.requests.clone()),
            outcomes,
        };
        let replies = replies_of(&committed);
        if !replies.is_empty() {
            cx.send(BatchMsg::Results {
                batch: ResultBatch {
                    unbatcher: None,
                    slot,
                    replies,
                },
            });
        }
    }
}

/// The name of the write `token` in a trace.
fn token_name((writer, count): Token) -> Value {
    Value::Str(format!("w{writer}_{count}"))
}

/// The events of one batcher walk as a trace of `BatcherTrace.tla`.
#[must_use]
pub fn trace<'a>(events: impl IntoIterator<Item = &'a BatchEvent>) -> Trace {
    let mut trace = Trace::new();
    for event in events {
        match event {
            BatchEvent::Planted => {}
            BatchEvent::Write {
                token,
                journal,
                count,
                bytes,
            } => trace.event(
                "write",
                [
                    ("tok", token_name(*token)),
                    ("wr", int(token.0)),
                    ("k", int(token.1)),
                    ("jr", int(*journal)),
                    ("n", int(*count)),
                    ("bytes", int(*bytes)),
                ],
            ),
            BatchEvent::Push { token } => trace.event("push", [("tok", token_name(*token))]),
            BatchEvent::Flush { journal, writes } => trace.event(
                "flush",
                [
                    ("jr", int(*journal)),
                    (
                        "ws",
                        Value::Seq(writes.iter().map(|t| token_name(*t)).collect()),
                    ),
                ],
            ),
            BatchEvent::Crash => trace.event("crash", Vec::<(&str, Value)>::new()),
            BatchEvent::Land { id, seq } => {
                trace.event("land", [("id", int(*id)), ("seq", int(*seq))]);
            }
            BatchEvent::Answer { token, seq, count } => trace.event(
                "answer",
                [
                    ("tok", token_name(*token)),
                    ("seq", int(*seq)),
                    ("n", int(*count)),
                ],
            ),
        }
    }
    trace.define("TraceJournals", Value::Set((0..2).map(int).collect()));
    trace.define("TraceMaxRecords", int(LIMITS.max_records as u64));
    trace.define("TraceMaxBytes", int(LIMITS.max_bytes as u64));
    trace
}
