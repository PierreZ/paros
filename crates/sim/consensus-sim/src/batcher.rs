//! The batcher and the unbatcher under the walk (#145 (batchers),
//! Compartmentalized Paxos §4.1-§4.2).
//!
//! Each party is a [`Machine`], and `moonpool-walk` owns the messages and the
//! crashes. Writers are the clients ([`WriterRole`]): each has one write in
//! flight (a closed-loop client of the paper), with a new request id for each
//! new write. They send writes of two multi-writer journals to one [`Batcher`]
//! ([`BatcherRole`]). Its batches go to the node the batcher thinks leads. The
//! leader lands a batch whole at its journal: the replica runs each request
//! alone, through the client table, and sends one [`ResultBatch`] to the
//! unbatcher ([`UnbatcherRole`]), which gives each writer its reply
//! ([`Unbatcher::scatter`]). A node that does not lead refuses the batch:
//! the batcher holds it ([`Batcher::not_leader`]), asks who leads, and
//! sends its held batches to a new leader ([`Batcher::leader_changed`]).
//! The batcher and the unbatcher have no disk: a crash loses the lanes and the
//! held batches, and a writer sends again a write that got no answer. The
//! network drops and duplicates every message, so a batch may land more than
//! once; the client table runs each write once. The nodes of the log
//! ([`LogRole`]) are one party, because the walk has no Paxos: who leads
//! changes, and the journals stay. The writers and the log are parties of the
//! test, and they do not crash.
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
//!   each request across its re-sends, and a request that comes again
//!   after a crash keeps them too, so the table sees a copy.
//!
//! The liveness claim: once the faults stop, every write is answered.
//!
//! **A Quint model follows the walk** ([`BatcherWalk::followed`]):
//! `crates/lib/paros-consensus/models/Batcher.qnt`. It takes each step with its
//! arguments: the writes of each batch in order and its node, the held batches that go to a
//! new leader, the position and the results of each landing, and the answers of
//! the unbatcher. The oracles above do not depend on it.

use std::collections::{BTreeMap, BTreeSet};

use moonpool_machine::{
    Done, Follow, Label, Machine, Modeled, Networked, Step, Value as Shown, View, label, record,
    view,
};
use moonpool_tla::Value;
use moonpool_walk::{Happened, Run, System, Weight, World, sometimes};
use paros_consensus::batcher::{Batch, BatchLimits, Batcher, Unbatcher};
use paros_consensus::contract::ResultBatch;
use paros_consensus::contract::reply::Reply;
use paros_consensus::journal::{
    ClientAddress, ClientId, Command, Entry, JournalId, JournalView, LeaderUuid, Op, Outcome,
    Request, RequestId, Seq,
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

/// The coverage sites of the model that follows the walk.
pub mod model_reach {
    /// A batch with several writes left the batcher.
    pub const MERGED: &str = "the model reached merged";
    /// A write got the answer of a position that is not the first.
    pub const ANSWERED: &str = "the model reached answered";
    /// The batcher held two batches.
    pub const HELD_TWO: &str = "the model reached heldTwo";
}

/// The definitions of the model that some walk must make true.
const MODEL_REACH: [&str; 3] = ["merged", "answered", "heldTwo"];

/// Writers of the walk, `0..`.
const WRITERS: u64 = 4;
/// The journals of the walk, `0..`.
const JOURNALS: u64 = 2;
/// The nodes that may lead, `0..`.
const NODES: u64 = 2;
/// The names of the other parties.
const BATCHER: u64 = 10;
const UNBATCHER: u64 = 11;
const LOG: u64 = 20;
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

/// The base of the count in the number of a write.
const COUNTS: u64 = 1_000_000;

/// A write as a number of the model, from 1.
fn number((writer, count): Token) -> u64 {
    assert!(count < COUNTS, "a walk makes few writes");
    writer * COUNTS + count + 1
}

/// The write of a number of the model.
fn token(number: u64) -> Token {
    ((number - 1) / COUNTS, (number - 1) % COUNTS)
}

/// One step of the batcher walk, for `301b57d:specs/tla/batcher/BatcherTrace.tla`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchEvent {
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

/// A message of the batcher walk.
#[derive(Clone, Debug)]
pub enum BatchMsg {
    /// A write on its way to the batcher.
    Write {
        journal: JournalId,
        request: Request,
    },
    /// A batch on its way to node `node`.
    Batch { node: u64, batch: Batch },
    /// A node that does not lead refuses the batch.
    NotLeader { batch: Batch },
    /// The batcher asks who leads.
    WhoLeads,
    /// The answer: node `leader` leads.
    Leads { leader: u64 },
    /// The results of a landed batch, to the unbatcher.
    Results { batch: ResultBatch },
    /// The answer of one write, to its writer.
    Answer { reply: Reply },
}

/// What a step of a party hands to the world.
#[derive(Clone, Debug)]
pub enum Output {
    /// A message on its way to the party `to`.
    Send { to: u64, message: BatchMsg },
    /// A writer made this write.
    Made { token: Token, write: Write },
    /// The replica ran a write: its records are in the journal from `seq`.
    Ran {
        token: Token,
        journal: JournalId,
        seq: u64,
        records: Vec<Vec<u8>>,
    },
    /// The planted bug ([`BatchMutant`]) changed what this step did.
    Planted,
}

impl Output {
    fn send(to: u64, message: BatchMsg) -> Self {
        Self::Send { to, message }
    }
}

/// The message of an output.
fn sent(output: Output) -> Vec<(u64, BatchMsg)> {
    match output {
        Output::Send { to, message } => vec![(to, message)],
        Output::Made { .. } | Output::Ran { .. } | Output::Planted => Vec::new(),
    }
}

/// The messages of a step.
fn messages(outputs: &[Output]) -> impl Iterator<Item = &BatchMsg> {
    outputs.iter().filter_map(|output| match output {
        Output::Send { message, .. } => Some(message),
        Output::Made { .. } | Output::Ran { .. } | Output::Planted => None,
    })
}

/// The batches of a step, each with the node that it goes to.
fn batches(outputs: &[Output]) -> impl Iterator<Item = (u64, &Batch)> {
    messages(outputs).filter_map(|message| match message {
        BatchMsg::Batch { node, batch } => Some((*node, batch)),
        _ => None,
    })
}

/// The writes of a batch.
fn tokens(batch: &Batch) -> Vec<Token> {
    let requests = batch.requests.iter();
    requests
        .map(|request| token_of(request.client, request.id))
        .collect()
}

/// The writes of a batch as the model has them.
fn numbers(batch: &Batch) -> Shown {
    Shown::list(tokens(batch).into_iter().map(number))
}

/// The range that a reply gives its write: a position and a count of records.
/// The journal refuses an empty write at the position it would have taken.
fn range(reply: &Reply) -> (u64, u64) {
    match &reply.outcome {
        Outcome::Accepted { seq, count } => (seq.0, *count),
        Outcome::Refused(view) => (view.next_seq.0, 0),
        _ => panic!("{SCATTER}: a reply names a range: {reply:?}"),
    }
}

/// Replies as the model has them.
fn ranges<'a>(replies: impl IntoIterator<Item = &'a Reply>) -> Shown {
    Shown::list(replies.into_iter().map(|reply| {
        let (seq, n) = range(reply);
        let tok = number(token_of(reply.client, reply.id));
        record! { tok: tok, seq: seq, n: n }
    }))
}

/// A write a writer made.
#[derive(Clone, Debug)]
pub struct Write {
    journal: JournalId,
    records: Vec<Vec<u8>>,
}

impl Write {
    fn bytes(&self) -> usize {
        self.records.iter().map(Vec::len).sum()
    }
}

/// What makes a writer take a step.
#[derive(Clone, Debug)]
pub enum WriterInput {
    /// Make this write, when no write is in flight. The writer ends each record
    /// with its count and its name.
    Write(Write),
    /// Send again the write in flight.
    Retry,
    /// A message of the unbatcher.
    Message(BatchMsg),
}

/// A client: one write in flight.
pub struct WriterRole {
    writer: u64,
    /// The writes that it made.
    count: u64,
    pending: Option<Write>,
}

impl WriterRole {
    /// The write in flight.
    fn token(&self) -> Token {
        (self.writer, self.count - 1)
    }

    /// Send the write in flight to the batcher.
    fn push(&self) -> Option<Output> {
        let write = self.pending.as_ref()?;
        let (writer, count) = self.token();
        let request = Request {
            client: client(writer),
            id: RequestId(count + 1),
            reply_to: ClientAddress::default(),
            op: Op::Write(Entry {
                leader: LeaderUuid::UNSET,
                seq: Seq(0),
                records: write.records.iter().cloned().map(Into::into).collect(),
            }),
        };
        let journal = write.journal;
        Some(Output::send(BATCHER, BatchMsg::Write { journal, request }))
    }
}

impl Machine for WriterRole {
    type Config = u64;
    type Input = WriterInput;
    type Output = Output;
    type Disk = ();

    fn boot(writer: &u64, (): &()) -> Self {
        Self {
            writer: *writer,
            count: 0,
            pending: None,
        }
    }

    fn step(&mut self, input: WriterInput) -> Step<Self> {
        let made = match input {
            WriterInput::Write(mut write) => {
                if self.pending.is_some() {
                    return Step::new();
                }
                self.count += 1;
                let token = self.token();
                for record in &mut write.records {
                    record.push(token.1.to_le_bytes()[0]);
                    record.push(u8::try_from(self.writer).expect("small"));
                }
                self.pending = Some(write.clone());
                Some(Output::Made { token, write })
            }
            WriterInput::Retry => None,
            WriterInput::Message(BatchMsg::Answer { reply }) => {
                if self.pending.is_some() && token_of(reply.client, reply.id) == self.token() {
                    self.pending = None;
                }
                return Step::new();
            }
            WriterInput::Message(message) => unreachable!("a writer gets answers: {message:?}"),
        };
        Step::new().send_all(made).send_all(self.push())
    }
}

impl Networked for WriterRole {
    type Message = BatchMsg;

    fn receive(message: BatchMsg) -> Option<WriterInput> {
        Some(WriterInput::Message(message))
    }

    fn send(output: Output) -> Vec<(u64, BatchMsg)> {
        sent(output)
    }
}

impl Modeled for WriterRole {
    fn labels(&self, done: &Done<'_, Self>) -> Vec<Label> {
        let w = self.writer;
        if let Some(WriterInput::Message(BatchMsg::Answer { reply })) = done.input {
            let (seq, n) = range(reply);
            let t = number(token_of(reply.client, reply.id));
            return vec![label!("Answer", w = w, t = t, seq = seq, n = n)];
        }
        let made = done.outputs.iter().find_map(|output| {
            let Output::Made { token, write } = output else {
                return None;
            };
            Some(label!(
                "Write",
                w = w,
                t = number(*token),
                k = token.1 + 1,
                j = write.journal.0,
                n = write.records.len(),
                b = write.bytes(),
            ))
        });
        made.into_iter().collect()
    }

    fn view(&self) -> View {
        let waits = self.pending.as_ref().map_or(0, |_| number(self.token()));
        view! { waits[self.writer] = waits }
    }
}

/// What makes the batcher take a step.
#[derive(Clone, Debug)]
pub enum BatcherInput {
    /// Its tick flushes every lane.
    Tick,
    /// A message of a writer or of a node of the log.
    Message(BatchMsg),
}

/// The batcher of the core as a [`Machine`], with what it knows of the leader.
pub struct BatcherRole {
    mutant: BatchMutant,
    core: Batcher,
    /// The node it thinks leads.
    leader: u64,
}

impl BatcherRole {
    /// The batches on their way to the node it thinks leads.
    fn flush(&self, batches: Vec<Batch>) -> Vec<Output> {
        let node = self.leader;
        let mut outputs = Vec::new();
        for mut batch in batches {
            if self.mutant == BatchMutant::ReverseLane && batch.requests.len() > 1 {
                batch.requests.reverse();
                outputs.push(Output::Planted);
            }
            outputs.push(Output::send(LOG, BatchMsg::Batch { node, batch }));
        }
        outputs
    }
}

impl Machine for BatcherRole {
    type Config = BatchMutant;
    type Input = BatcherInput;
    type Output = Output;
    type Disk = ();

    /// A batcher that starts with no lane and guesses node 0 leads.
    fn boot(mutant: &BatchMutant, (): &()) -> Self {
        Self {
            mutant: *mutant,
            core: Batcher::new(LIMITS),
            leader: 0,
        }
    }

    fn step(&mut self, input: BatcherInput) -> Step<Self> {
        let outputs = match input {
            BatcherInput::Tick => {
                let batches = self.core.tick();
                self.flush(batches)
            }
            BatcherInput::Message(BatchMsg::Write { journal, request }) => {
                let batches = self.core.push(journal, request);
                self.flush(batches)
            }
            BatcherInput::Message(BatchMsg::NotLeader { batch }) => {
                self.core.not_leader(batch);
                vec![Output::send(LOG, BatchMsg::WhoLeads)]
            }
            BatcherInput::Message(BatchMsg::Leads { leader: node }) if node != self.leader => {
                self.leader = node;
                let held = self.core.leader_changed();
                sometimes!(!held.is_empty(), reach::RESENT);
                held.into_iter()
                    .map(|batch| Output::send(LOG, BatchMsg::Batch { node, batch }))
                    .collect()
            }
            BatcherInput::Message(BatchMsg::Leads { .. }) => Vec::new(),
            BatcherInput::Message(message) => unreachable!("not for a batcher: {message:?}"),
        };
        Step::new().send_all(outputs)
    }
}

impl Networked for BatcherRole {
    type Message = BatchMsg;

    fn receive(message: BatchMsg) -> Option<BatcherInput> {
        Some(BatcherInput::Message(message))
    }

    fn send(output: Output) -> Vec<(u64, BatchMsg)> {
        sent(output)
    }
}

fn flush_label((node, batch): (u64, &Batch)) -> Label {
    label!("Flush", l = node, j = batch.journal.0, ws = numbers(batch))
}

impl Modeled for BatcherRole {
    /// The batches that a write flushes before it joins its lane come before
    /// its `Push`; the lane it joined, when that flushes, comes after. A write
    /// that goes alone joins no lane.
    fn labels(&self, done: &Done<'_, Self>) -> Vec<Label> {
        let message = match done.input {
            None => return Vec::new(),
            Some(BatcherInput::Tick) => return batches(done.outputs).map(flush_label).collect(),
            Some(BatcherInput::Message(message)) => message,
        };
        match message {
            BatchMsg::Write { journal, request } => {
                let one = Batch {
                    journal: *journal,
                    requests: vec![request.clone()],
                };
                let alone = one.records() > LIMITS.max_records || one.bytes() > LIMITS.max_bytes;
                // A lane flushes once it holds `flush_requests`: a lane flushed
                // before the write joins holds fewer, the lane it joined holds
                // that many. A lane may hold an earlier copy of the same write,
                // so the writes do not tell the two apart.
                let (after, before): (Vec<_>, Vec<_>) =
                    batches(done.outputs).partition(|(_, batch)| {
                        !alone && batch.requests.len() >= LIMITS.flush_requests
                    });
                let t = number(token_of(request.client, request.id));
                let push = (!alone).then(|| label!("Push", t = t));
                let before = before.into_iter().map(flush_label);
                before
                    .chain(push)
                    .chain(after.into_iter().map(flush_label))
                    .collect()
            }
            BatchMsg::NotLeader { batch } => {
                vec![label!("Hold", j = batch.journal.0, ws = numbers(batch))]
            }
            BatchMsg::Leads { leader } => {
                let dests = Shown::set(batches(done.outputs).map(|(node, _)| node));
                let again = Shown::list(batches(done.outputs).map(|(_, batch)| {
                    record! { jr: batch.journal.0, ws: numbers(batch) }
                }));
                vec![label!("Learn", l = *leader, dests = dests, again = again)]
            }
            _ => Vec::new(),
        }
    }

    fn view(&self) -> View {
        view! {
            pending = self.core.pending(),
            holds = self.core.held(),
            guess = self.leader,
        }
    }

    fn crash(_mutant: &BatchMutant, (): &()) -> Vec<Label> {
        vec![label!("CrashBatcher")]
    }
}

/// The unbatcher of the core as a [`Machine`]: it holds nothing.
pub struct UnbatcherRole;

impl Machine for UnbatcherRole {
    type Config = ();
    type Input = ResultBatch;
    type Output = Output;
    type Disk = ();

    fn boot((): &(), (): &()) -> Self {
        Self
    }

    fn step(&mut self, batch: ResultBatch) -> Step<Self> {
        let replies = Unbatcher::scatter(batch);
        sometimes!(replies.len() > 1, reach::SCATTERED);
        Step::new().send_all(replies.into_iter().map(|reply| {
            let (writer, _) = token_of(reply.client, reply.id);
            Output::send(writer, BatchMsg::Answer { reply })
        }))
    }
}

impl Networked for UnbatcherRole {
    type Message = BatchMsg;

    fn receive(message: BatchMsg) -> Option<ResultBatch> {
        match message {
            BatchMsg::Results { batch } => Some(batch),
            message => unreachable!("not for an unbatcher: {message:?}"),
        }
    }

    fn send(output: Output) -> Vec<(u64, BatchMsg)> {
        sent(output)
    }
}

impl Modeled for UnbatcherRole {
    fn labels(&self, done: &Done<'_, Self>) -> Vec<Label> {
        let Some(batch) = done.input else {
            return Vec::new();
        };
        let answers = messages(done.outputs).filter_map(|message| match message {
            BatchMsg::Answer { reply } => Some(reply),
            _ => None,
        });
        vec![label!(
            "Scatter",
            batch = ranges(&batch.replies),
            out = ranges(answers)
        )]
    }
}

/// What makes the log take a step.
#[derive(Clone, Debug)]
pub enum LogInput {
    /// Another node starts to lead.
    Elect,
    /// A message of the batcher.
    Message(BatchMsg),
}

/// One journal at its leader: its length, and the replica's client table.
#[derive(Default)]
struct JournalLog {
    records: u64,
    /// Per client, its last request that ran and the range it got.
    table: BTreeMap<ClientId, (RequestId, Outcome)>,
    /// The slots it landed.
    slots: u64,
}

/// The nodes of the log: the one that leads, and the journals.
pub struct LogRole {
    mutant: BatchMutant,
    leader: u64,
    journals: BTreeMap<JournalId, JournalLog>,
}

impl LogRole {
    /// A batch lands whole at the leader of its journal: the replica runs
    /// each request alone through the client table, and sends the results
    /// to the unbatcher.
    fn land(&mut self, batch: Batch) -> Vec<Output> {
        let journal = batch.journal;
        let log = self.journals.entry(journal).or_default();
        log.slots += 1;
        let slot = Slot(log.slots);
        let mut outputs = Vec::new();
        let mut outcomes = Vec::new();
        for request in &batch.requests {
            let seen = log.table.get(&request.client);
            let seen = seen.filter(|_| self.mutant != BatchMutant::NoTable);
            let outcome = match seen {
                Some((last, _)) if request.id < *last => Outcome::Stale,
                Some((last, outcome)) if request.id == *last => {
                    Outcome::Repeat(Box::new(outcome.clone()))
                }
                _ => {
                    let Op::Write(entry) = &request.op else {
                        unreachable!("the walk writes only")
                    };
                    let (seq, count) = (log.records, entry.records.len() as u64);
                    log.records += count;
                    outputs.push(Output::Ran {
                        token: token_of(request.client, request.id),
                        journal,
                        seq,
                        records: entry.records.iter().map(|record| record.to_vec()).collect(),
                    });
                    // A multi-writer journal refuses an empty write, at the
                    // position it would have taken.
                    sometimes!(count == 0 && batch.requests.len() > 1, reach::EMPTY_MERGED);
                    let outcome = if count == 0 {
                        Outcome::Refused(JournalView {
                            leader: None,
                            next_seq: Seq(seq),
                            first_seq: Seq(0),
                        })
                    } else {
                        Outcome::Accepted {
                            seq: Seq(seq),
                            count,
                        }
                    };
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
            command: Command::Batch(batch.requests),
            outcomes,
        };
        let replies = replies_of(&committed);
        if !replies.is_empty() {
            let batch = ResultBatch {
                unbatcher: None,
                slot,
                replies,
            };
            outputs.push(Output::send(UNBATCHER, BatchMsg::Results { batch }));
        }
        outputs
    }
}

impl Machine for LogRole {
    type Config = BatchMutant;
    type Input = LogInput;
    type Output = Output;
    type Disk = ();

    fn boot(mutant: &BatchMutant, (): &()) -> Self {
        Self {
            mutant: *mutant,
            leader: 0,
            journals: BTreeMap::new(),
        }
    }

    fn step(&mut self, input: LogInput) -> Step<Self> {
        let leader = self.leader;
        let outputs = match input {
            LogInput::Elect => {
                self.leader = (leader + 1) % NODES;
                Vec::new()
            }
            LogInput::Message(BatchMsg::Batch { node, batch }) if node == leader => {
                self.land(batch)
            }
            LogInput::Message(BatchMsg::Batch { batch, .. }) => {
                vec![Output::send(BATCHER, BatchMsg::NotLeader { batch })]
            }
            LogInput::Message(BatchMsg::WhoLeads) => {
                vec![Output::send(BATCHER, BatchMsg::Leads { leader })]
            }
            LogInput::Message(message) => unreachable!("not for the log: {message:?}"),
        };
        Step::new().send_all(outputs)
    }
}

impl Networked for LogRole {
    type Message = BatchMsg;

    fn receive(message: BatchMsg) -> Option<LogInput> {
        Some(LogInput::Message(message))
    }

    fn send(output: Output) -> Vec<(u64, BatchMsg)> {
        sent(output)
    }
}

impl Modeled for LogRole {
    fn labels(&self, done: &Done<'_, Self>) -> Vec<Label> {
        match done.input {
            Some(LogInput::Elect) => vec![label!("Elect", l = self.leader)],
            Some(LogInput::Message(BatchMsg::Batch { node, batch })) if *node == self.leader => {
                let j = batch.journal;
                let end = self.journals.get(&j).map_or(0, |log| log.records);
                let ran = done.outputs.iter().map(|output| match output {
                    Output::Ran { records, .. } => records.len() as u64,
                    _ => 0,
                });
                let seq = end - ran.sum::<u64>();
                let results = messages(done.outputs).find_map(|message| match message {
                    BatchMsg::Results { batch } => Some(ranges(&batch.replies)),
                    _ => None,
                });
                let out = results.unwrap_or_else(|| ranges([]));
                vec![label!(
                    "Land",
                    j = j.0,
                    ws = numbers(batch),
                    seq = seq,
                    out = out
                )]
            }
            _ => Vec::new(),
        }
    }

    fn view(&self) -> View {
        let ends = (0..JOURNALS).map(|j| {
            let log = self.journals.get(&JournalId(j));
            (j, log.map_or(0, |log| log.records))
        });
        view! { leader = self.leader, ends = Shown::map(ends) }
    }
}

/// What the oracles remember of one run.
#[derive(Debug, Default)]
pub struct Ledger {
    /// Every write made.
    writes: BTreeMap<Token, Write>,
    /// The records of each journal.
    journals: BTreeMap<JournalId, Vec<Vec<u8>>>,
    /// Per write, how many times a batch that holds it landed.
    landed: BTreeMap<Token, u64>,
    /// The writes that the replica ran.
    ran: BTreeSet<Token>,
    /// The first rule that a step broke.
    broken: Option<String>,
    /// Whether the planted bug changed a step.
    planted: bool,
}

impl Ledger {
    /// The rule `why` holds only when `holds`.
    fn rule(&mut self, holds: bool, why: impl FnOnce() -> String) {
        if !holds {
            self.broken.get_or_insert_with(why);
        }
    }

    fn on_writer(&mut self, done: &Done<'_, WriterRole>) {
        for output in done.outputs {
            if let Output::Made { token, write } = output {
                self.writes.insert(*token, write.clone());
            }
        }
        if let Some(WriterInput::Message(BatchMsg::Answer { reply })) = done.input {
            self.answered(reply);
        }
    }

    /// Oracle: the reply gives the write the range of its own records.
    fn answered(&mut self, reply: &Reply) {
        let token = token_of(reply.client, reply.id);
        let write = &self.writes[&token];
        let accepted = matches!(reply.outcome, Outcome::Accepted { .. });
        let (seq, count) = range(reply);
        let (length, empty) = (write.records.len() as u64, write.records.is_empty());
        let start = usize::try_from(seq).expect("small");
        let journal = self.journals.get(&write.journal);
        let at = journal.and_then(|log| log.get(start..start + write.records.len()));
        let own = at == Some(&write.records[..]);
        self.rule(accepted != empty, || {
            format!("{SCATTER}: a write with records is accepted, an empty one refused: {reply:?}")
        });
        self.rule(count == length, || {
            format!("{SCATTER}: write {token:?} answered {count} records")
        });
        self.rule(own, || {
            format!("{SCATTER}: write {token:?} answered [{seq}, +{length}) over other records")
        });
    }

    /// Oracle: each batch as it leaves the batcher.
    fn on_batcher(&mut self, done: &Done<'_, BatcherRole>) {
        self.planted |= done.outputs.iter().any(|o| matches!(o, Output::Planted));
        for (_, batch) in batches(done.outputs) {
            for request in &batch.requests {
                let token = token_of(request.client, request.id);
                let write = &self.writes[&token];
                let journal = write.journal;
                let own = matches!(&request.op, Op::Write(entry)
                    if entry.records.iter().map(|record| record.to_vec()).eq(write.records.iter().cloned()));
                self.rule(journal == batch.journal, || {
                    format!("{ONE_JOURNAL}: {token:?}")
                });
                self.rule(own, || {
                    format!("{IN_ORDER}: {token:?} carries other records")
                });
            }
            let (records, bytes) = (batch.records(), batch.bytes());
            let fits = records <= LIMITS.max_records && bytes <= LIMITS.max_bytes;
            let merged = batch.requests.len() > 1;
            sometimes!(merged, reach::MERGED);
            sometimes!(!merged && !fits, reach::ALONE);
            self.rule(!merged || fits, || {
                format!("{WITHIN_LIMITS}: {records} records, {bytes} bytes")
            });
        }
    }

    fn on_log(&mut self, done: &Done<'_, LogRole>) {
        let landed = !matches!(
            messages(done.outputs).next(),
            Some(BatchMsg::NotLeader { .. })
        );
        if let (Some(LogInput::Message(BatchMsg::Batch { batch, .. })), true) = (done.input, landed)
        {
            for token in tokens(batch) {
                let times = self.landed.entry(token).or_default();
                *times += 1;
                sometimes!(*times > 1, reach::TWICE);
            }
        }
        for output in done.outputs {
            let Output::Ran {
                token,
                journal,
                seq,
                records,
            } = output
            else {
                continue;
            };
            let log = self.journals.entry(*journal).or_default();
            let end = log.len() as u64;
            log.extend(records.iter().cloned());
            let first = self.ran.insert(*token);
            self.rule(first, || format!("{RUN_ONCE}: {token:?} ran again"));
            self.rule(*seq == end, || {
                format!("a write lands at the end of its journal: {token:?} at {seq}, not {end}")
            });
        }
    }
}

/// One run of the batcher walk.
pub type BatcherWorld = World<BatchMsg, Ledger>;

/// The walks of the batcher, with a planted bug or none.
#[derive(Clone, Copy, Debug, Default)]
pub struct BatcherWalk {
    mutant: BatchMutant,
}

impl BatcherWalk {
    /// The walks with the planted bug `mutant`.
    #[must_use]
    pub fn with(mutant: BatchMutant) -> Self {
        Self { mutant }
    }

    /// The parties, the moves and the oracles.
    ///
    /// # Panics
    ///
    /// Never: the sizes of a write are small.
    #[must_use]
    pub fn system(self) -> System<BatchMsg, Ledger> {
        let mutant = self.mutant;
        System::new()
            .machines::<WriterRole>(0..WRITERS, |writer| writer)
            .machines::<BatcherRole>([BATCHER], move |_| mutant)
            .machines::<UnbatcherRole>([UNBATCHER], |_| ())
            .machines::<LogRole>([LOG], move |_| mutant)
            .never_crash((0..WRITERS).chain([LOG]))
            .on("write", Weight::chaos(20), |stage| {
                let writer = stage.rng().below(WRITERS);
                let journal = JournalId(stage.rng().below(JOURNALS));
                let count = u8::try_from(stage.rng().below(9)).expect("small");
                let records = (0..count).map(|i| {
                    let len = usize::try_from(stage.rng().below(6)).expect("small");
                    vec![i; len]
                });
                let records = records.collect();
                let write = Write { journal, records };
                stage.input::<WriterRole>(writer, WriterInput::Write(write));
            })
            .on("tick", Weight::always(6), |stage| {
                stage.input::<BatcherRole>(BATCHER, BatcherInput::Tick);
            })
            .on("retry", Weight::always(2), |stage| {
                for writer in 0..WRITERS {
                    stage.input::<WriterRole>(writer, WriterInput::Retry);
                }
            })
            .on("elect", Weight::chaos(1), |stage| {
                stage.input::<LogRole>(LOG, LogInput::Elect);
            })
            .observe::<WriterRole>(|ledger: &mut Ledger, _, done| ledger.on_writer(done))
            .observe::<BatcherRole>(|ledger: &mut Ledger, _, done| ledger.on_batcher(done))
            .observe::<LogRole>(|ledger: &mut Ledger, _, done| ledger.on_log(done))
            .always("a step keeps the rules", |world: &BatcherWorld| {
                world.ledger().broken.clone().map_or(Ok(()), Err)
            })
            .eventually("every write is answered", |world: &BatcherWorld| {
                let writers = (0..WRITERS).filter_map(|id| world.role::<WriterRole>(id));
                let waiting = writers.filter(|writer| writer.pending.is_some()).count();
                if waiting == 0 {
                    Ok(())
                } else {
                    Err(format!("{waiting} writes have no answer"))
                }
            })
    }

    /// The system with `model` beside it: `Batcher.qnt`.
    #[must_use]
    pub fn followed(self, model: impl Follow + 'static) -> System<BatchMsg, Ledger> {
        self.system()
            .model(model, |_| {
                label!(
                    "start",
                    clients = Shown::set(0..WRITERS),
                    journals = Shown::set(0..JOURNALS),
                    max_records = LIMITS.max_records,
                    max_bytes = LIMITS.max_bytes,
                )
            })
            .must_reach(MODEL_REACH)
    }
}

/// Whether the planted bug changed a step of the run.
#[must_use]
pub fn planted(run: &Run<BatcherWorld>) -> bool {
    run.model.ledger().planted
}

/// The numbers of a label.
struct Args<'a>(&'a Label);

impl Args<'_> {
    fn one(&self, name: &str) -> u64 {
        whole(&self.0.args[name])
    }

    fn writes(&self) -> Vec<Token> {
        let Shown::List(writes) = &self.0.args["ws"] else {
            panic!("a batch is a list: {}", self.0);
        };
        writes.iter().map(|write| token(whole(write))).collect()
    }
}

fn whole(value: &Shown) -> u64 {
    let Shown::Int(value) = value else {
        panic!("{value} is a number");
    };
    u64::try_from(*value).expect("a number of the walk is small")
}

/// The steps of a run, for [`trace`]: the labels that the parties gave to their
/// steps, those that change the state of `Batcher.tla`.
///
/// # Panics
///
/// When a batch lands that never left the batcher.
#[must_use]
pub fn events(run: &Run<BatcherWorld>) -> Vec<BatchEvent> {
    let mut batches: Vec<(u64, Vec<Token>)> = Vec::new();
    // The network duplicates answers. A copy changes nothing.
    let mut heard = BTreeSet::new();
    let mut events = Vec::new();
    for fact in run.events() {
        let Happened::Step(_, label) = fact else {
            continue;
        };
        let args = Args(label);
        events.push(match label.action.as_str() {
            "Write" => BatchEvent::Write {
                token: token(args.one("t")),
                journal: args.one("j"),
                count: args.one("n"),
                bytes: args.one("b"),
            },
            "Push" => BatchEvent::Push {
                token: token(args.one("t")),
            },
            "Flush" => {
                let (journal, writes) = (args.one("j"), args.writes());
                batches.push((journal, writes.clone()));
                BatchEvent::Flush { journal, writes }
            }
            "CrashBatcher" => BatchEvent::Crash,
            "Land" => {
                let batch = (args.one("j"), args.writes());
                let index = batches.iter().position(|sent| *sent == batch);
                BatchEvent::Land {
                    id: index.expect("a batch that lands was flushed") as u64 + 1,
                    seq: args.one("seq"),
                }
            }
            "Answer" => {
                let (token, seq) = (token(args.one("t")), args.one("seq"));
                if !heard.insert((token, seq)) {
                    continue;
                }
                let count = args.one("n");
                BatchEvent::Answer { token, seq, count }
            }
            _ => continue,
        });
    }
    events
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
