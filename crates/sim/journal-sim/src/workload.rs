//! The one workload: a few clients make random calls, with swarm testing.
//! The writes build one hash chain.
//!
//! Each seed draws how many clients run (one to three) and which kinds of
//! call they make (moonpool's swarm of operations), so a seed with only
//! writes and leader changes happens as often as a seed with every kind.
//! Each client:
//!
//! - draws a fresh leader uuid and calls `SetLeader` with the leader it last
//!   saw;
//! - writes small batches of blocks at the `next_seq` it last saw, under
//!   the leader it believes current, so that some writes are refused and
//!   many are accepted;
//! - reads from a random position between the `first_seq` and the
//!   `next_seq` it last saw;
//! - truncates to a random position below the `next_seq` it last saw, and
//!   always keeps the last block;
//! - at the levels with message faults, sends a call again under the same
//!   call id when its answer was [`Answer::Unknown`].
//!
//! **The hash chain.** The chain is one state: `H`, the digest of every
//! block so far, and `N`, the number of blocks. It starts at
//! `H` = [`Digest::EMPTY`], `N` = 0. A block `b` at position `N` links to
//! `H` ([`Block::prev`]), and after it `H` = `hash(H, b)`
//! ([`Block::digest`]) and `N` = `N + 1`. Each block carries its `N` and
//! the `H` before it. A client writes only when it knows `H` at the
//! `next_seq` it writes at: from its own last write, or from a read of the
//! last block. Else, as after a `SetLeader`, it rebuilds `N` and `H` from a
//! read of the last block first. When
//! a write is acknowledged, the client records [`Event::AppendBlock`] with
//! `N` and `H` after each of its blocks. The chain judge folds every block
//! that the journal returns, so a hole, a swap or a lost block breaks the
//! chain.
//!
//! The clients run while the faults run ([`Workload::run`]). Then, in the
//! quiet tail ([`Workload::check`]), the workload records [`Event::Quiet`]
//! and reads the whole journal from its `first_seq`, sending each read
//! again until it has an answer. A system that never answers there fails
//! the seed: the quiet tail is where liveness is judged. Last, the four
//! judges read the stream, and a red verdict fails the seed.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{
    RandomProvider, SimContext, SimulationError, SimulationResult, TimeProvider, Workload,
    assert_sometimes, swarm_op_enabled,
};

use crate::event::{CallId, ClientId, Event, Registry};
use crate::judge;
use crate::level::Level;
use crate::operation::{Answer, Block, Digest, LeaderUuid, Operation, Seq, View};
use crate::system::{JournalClient, System};

/// How long the clients make calls while the faults run.
pub const RUN_FOR: Duration = Duration::from_secs(30);

/// How long a client waits for one answer.
const CALL_TIMEOUT: Duration = Duration::from_secs(3);

/// How long the quiet tail may take to read the whole journal back.
const QUIET_FOR: Duration = Duration::from_secs(120);

/// The kinds of call the swarm draws from. Each seed turns on a subset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    /// `Write` a small batch.
    Write,
    /// `Read` from a position.
    Read,
    /// `Truncate` below the last seen `next_seq`.
    Truncate,
    /// `SetLeader` to a fresh uuid.
    SetLeader,
}

impl Kind {
    /// Every kind, in the order of this enum.
    pub const ALL: [Self; 4] = [Self::Write, Self::Read, Self::Truncate, Self::SetLeader];

    /// The kinds that this seed turns on: a subset drawn once per seed, or
    /// every kind when the draw turns them all off.
    fn enabled() -> Vec<Self> {
        let on: Vec<Self> = (0u8..)
            .zip(Self::ALL)
            .filter(|(id, _)| swarm_op_enabled(*id))
            .map(|(_, kind)| kind)
            .collect();
        if on.is_empty() {
            Self::ALL.to_vec()
        } else {
            on
        }
    }
}

/// The workload that drives a [`System`] and writes the event stream.
pub struct JournalWorkload {
    system: Arc<dyn System>,
    level: Level,
    tally: Tally,
}

impl JournalWorkload {
    /// A workload of `system` at `level`. At the end of each seed it adds
    /// the answers of the seed to `tally`.
    #[must_use]
    pub fn new(system: Arc<dyn System>, level: Level, tally: Tally) -> Self {
        Self {
            system,
            level,
            tally,
        }
    }
}

/// How many answers of each kind the seeds of a campaign got, and how many
/// events of each kind the system under test recorded, across all its
/// seeds. A campaign reads it to show that the workload and the system did
/// their work: a judge that read no vote proves nothing.
#[derive(Clone, Debug, Default)]
pub struct Tally(Arc<std::sync::Mutex<BTreeMap<&'static str, u64>>>);

impl Tally {
    /// The count of each kind of answer ([`Answer::kind`]) and of each kind
    /// of event of the system under test ([`Event::system_kind`]).
    ///
    /// # Panics
    ///
    /// A task panicked while it held the tally.
    #[must_use]
    pub fn counts(&self) -> BTreeMap<&'static str, u64> {
        self.0
            .lock()
            .expect("the tally lock: a prior task panicked")
            .clone()
    }

    fn add(&self, events: &[crate::event::Stamped]) {
        let mut counts = self
            .0
            .lock()
            .expect("the tally lock: a prior task panicked");
        for event in events {
            let kind = match &event.event {
                Event::Answer { answer, .. } => Some(answer.kind()),
                event => event.system_kind(),
            };
            if let Some(kind) = kind {
                *counts.entry(kind).or_default() += 1;
            }
        }
    }
}

/// The time now, in milliseconds of simulated time.
fn now_ms(ctx: &SimContext) -> u64 {
    u64::try_from(ctx.time().now().as_millis()).unwrap_or(u64::MAX)
}

/// What one client of the workload believes, and how it records.
struct Client<'a> {
    id: ClientId,
    ctx: &'a SimContext,
    registry: &'a Registry,
    journal: &'a dyn JournalClient,
    calls: &'a AtomicU64,
    /// The view of the last answer.
    view: View,
    /// The leader uuid this client made the leader, if it is still the
    /// leader as far as it knows.
    mine: Option<LeaderUuid>,
    /// The blocks this client wrote so far, for unique nonces.
    written: u64,
    /// The end of the chain as this client last knew it: the `next_seq`
    /// and `H` there.
    tail: (Seq, Digest),
}

impl Client<'_> {
    /// Sends `op` under `call`, records the call and its answer, and learns
    /// the view of the answer.
    async fn send(&mut self, call: CallId, op: &Operation) -> Answer {
        self.registry.record(
            now_ms(self.ctx),
            Event::Call {
                client: self.id,
                call,
                op: op.clone(),
            },
        );
        let answer = self.journal.call(op, CALL_TIMEOUT).await;
        self.registry.record(
            now_ms(self.ctx),
            Event::Answer {
                client: self.id,
                call,
                answer: answer.clone(),
            },
        );
        if let (
            Operation::Write { blocks, .. },
            Answer::Written { seq, .. } | Answer::Duplicate { seq, .. },
        ) = (op, &answer)
        {
            for (n, block) in (seq.0 + 1..).zip(blocks) {
                self.registry.record(
                    now_ms(self.ctx),
                    Event::AppendBlock {
                        client: self.id,
                        n,
                        h: block.digest(),
                    },
                );
            }
        }
        self.learn(op, &answer);
        answer
    }

    fn learn(&mut self, op: &Operation, answer: &Answer) {
        match (op, answer) {
            (
                Operation::Write { blocks, .. },
                Answer::Written { seq, count } | Answer::Duplicate { seq, count },
            ) => {
                let end = Seq(seq.0 + count);
                if end >= self.view.next_seq
                    && let Some(last) = blocks.last()
                {
                    self.view.next_seq = end;
                    self.tail = (end, last.digest());
                }
            }
            (_, Answer::Written { .. } | Answer::Duplicate { .. }) => {}
            (_, Answer::Records { from, blocks, view }) => {
                self.view = *view;
                if self.mine != view.leader {
                    self.mine = None;
                }
                if let Some(last) = blocks.last()
                    && from.0 + blocks.len() as u64 == view.next_seq.0
                {
                    self.tail = (view.next_seq, last.digest());
                }
            }
            (Operation::SetLeader { new, .. }, Answer::Leader(view)) => {
                self.view = *view;
                self.mine = Some(*new);
            }
            (_, answer) => {
                if let Some(view) = answer.view() {
                    self.view = view;
                    if self.mine != view.leader {
                        self.mine = None;
                    }
                }
            }
        }
    }

    fn new_call(&self) -> CallId {
        CallId(self.calls.fetch_add(1, Ordering::Relaxed))
    }

    /// The next call of this client, of a kind the seed turned on.
    fn draw(&mut self, kinds: &[Kind]) -> Option<Operation> {
        let random = self.ctx.random();
        let kind = kinds[random.random_range(0..kinds.len())];
        let leader = self.mine.or(self.view.leader);
        let (first, next) = (self.view.first_seq.0, self.view.next_seq.0);
        Some(match kind {
            Kind::SetLeader => Operation::SetLeader {
                new: LeaderUuid(random.random::<u128>().max(1)),
                old: self.view.leader,
            },
            Kind::Write if self.tail.0.0 != next => {
                // H at `next` is not known: read the last block first.
                Operation::Read {
                    from: Seq(next.checked_sub(1)?.max(first)),
                    max: 1,
                }
            }
            Kind::Write => {
                let leader = leader?;
                let count = random.random_range(1..5);
                let mut h = self.tail.1;
                let blocks = (0..count)
                    .map(|n| {
                        let block = Block {
                            n: next + n + 1,
                            prev: h,
                            nonce: (u64::from(self.id.0) + 1) << 40 | (self.written + n),
                        };
                        h = block.digest();
                        block
                    })
                    .collect();
                self.written += count;
                Operation::Write {
                    leader,
                    seq: Seq(next),
                    blocks,
                }
            }
            Kind::Read => Operation::Read {
                from: Seq(random.random_range(first..next + 1)),
                max: random.random_range(1..17),
            },
            // Truncates keep the last block, so that a new writer can learn
            // H at the end of the chain.
            Kind::Truncate if next <= first => return None,
            Kind::Truncate => Operation::Truncate {
                leader: leader?,
                up_to: Seq(random.random_range(first..next)),
            },
        })
    }

    /// The calls of the faulty phase, until `end` of simulated time.
    async fn run(&mut self, end: u64, kinds: &[Kind], retries: bool) {
        let mut unknown: Option<(CallId, Operation)> = None;
        while now_ms(self.ctx) < end {
            let pause = Duration::from_millis(self.ctx.random().random_range(0..200));
            if self.ctx.time().sleep(pause).await.is_err() {
                return;
            }
            let (call, op) = match unknown.take() {
                Some(retry) if retries && self.ctx.random().random_bool(0.5) => {
                    assert_sometimes!(true, "journal-sim: a call is sent again");
                    retry
                }
                _ => {
                    let leader_first = Operation::SetLeader {
                        new: LeaderUuid(self.ctx.random().random::<u128>().max(1)),
                        old: self.view.leader,
                    };
                    let op = self.draw(kinds).unwrap_or(leader_first);
                    (self.new_call(), op)
                }
            };
            if self.send(call, &op).await == Answer::Unknown {
                unknown = Some((call, op));
            }
        }
    }

    /// The last reads of the quiet tail: the whole journal from its
    /// `first_seq`, each read sent again until it is answered.
    async fn read_all(&mut self, end: u64) -> SimulationResult<()> {
        let mut from = Seq(0);
        let mut call = self.new_call();
        loop {
            if now_ms(self.ctx) > end {
                return Err(SimulationError::InvalidState(format!(
                    "liveness: the journal did not answer the last reads from {} within {QUIET_FOR:?}",
                    from.0
                )));
            }
            let op = Operation::Read { from, max: 64 };
            match self.send(call, &op).await {
                Answer::Records { blocks, view, .. } => {
                    from = Seq(from.0 + blocks.len() as u64);
                    if from >= view.next_seq {
                        return Ok(());
                    }
                }
                Answer::Truncated(view) => from = view.first_seq,
                Answer::Unknown => {
                    // The same read again, under the same call id.
                    let _ = self.ctx.time().sleep(Duration::from_millis(500)).await;
                    continue;
                }
                answer => {
                    return Err(SimulationError::InvalidState(format!(
                        "a read was answered {answer:?}"
                    )));
                }
            }
            call = self.new_call();
        }
    }
}

#[async_trait]
impl Workload for JournalWorkload {
    fn name(&self) -> &'static str {
        "journal workload"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let registry = Registry::of(ctx.state());
        let connection = self.system.connect(ctx).await?;
        let calls = AtomicU64::new(0);
        let kinds = Kind::enabled();
        let count = ctx.random().random_range(1..4u32);
        let end = now_ms(ctx) + u64::try_from(RUN_FOR.as_millis()).unwrap_or(u64::MAX);
        let retries = self.level.retries();
        let clients = (0..count).map(|id| {
            let kinds = kinds.clone();
            let mut client = Client {
                id: ClientId(id),
                ctx,
                registry: &registry,
                journal: connection.client.as_ref(),
                calls: &calls,
                view: View::default(),
                mine: None,
                written: 0,
                tail: (Seq(0), Digest::EMPTY),
            };
            async move { client.run(end, &kinds, retries).await }
        });
        let clients = futures::future::join_all(clients);
        moonpool_sim::select! {
            () = connection.driver => Err(SimulationError::IoError(
                "the network runtime of the client stopped".into(),
            )),
            _ = clients => {
                ctx.state().publish(CALLS, calls.load(Ordering::Relaxed));
                Ok(())
            },
        }
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let registry = Registry::of(ctx.state());
        registry.record(now_ms(ctx), Event::Quiet);
        let connection = self.system.connect(ctx).await?;
        let calls = AtomicU64::new(ctx.state().get::<u64>(CALLS).unwrap_or(1 << 32));
        let end = now_ms(ctx) + u64::try_from(QUIET_FOR.as_millis()).unwrap_or(u64::MAX);
        let mut reader = Client {
            id: ClientId(u32::MAX),
            ctx,
            registry: &registry,
            journal: connection.client.as_ref(),
            calls: &calls,
            view: View::default(),
            mine: None,
            written: 0,
            tail: (Seq(0), Digest::EMPTY),
        };
        let liveness = moonpool_sim::select! {
            () = connection.driver => Err(SimulationError::IoError(
                "the network runtime of the client stopped".into(),
            )),
            result = reader.read_all(end) => result,
        };
        // The judges run also when the last reads fail: a liveness error
        // must not hide a safety red.
        let events = registry.since(0);
        self.tally.add(&events);
        let red = judge::reds(&events);
        match (red.is_empty(), liveness) {
            (true, result) => result,
            (false, Ok(())) => Err(SimulationError::InvalidState(red.join("; "))),
            (false, Err(error)) => Err(SimulationError::InvalidState(format!(
                "{}; {error}",
                red.join("; ")
            ))),
        }
    }
}

/// The key under which the run phase leaves its next call id for the quiet
/// tail, so that no call id is used twice.
const CALLS: &str = "journal-sim next call id";
