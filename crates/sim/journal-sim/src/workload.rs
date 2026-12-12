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
//! **The operator.** Beside the clients, an operator changes the members
//! of the journal, when the swarm of the seed turns it on
//! ([`Operator`]). It reads the configuration in force, then moves the
//! journal onto other nodes of the pool (the spares that the seed drew
//! among them), or hands the matchmaker set over to other matchmakers of
//! the matchmaker pool. It asks no node to retire: the journal controller,
//! which runs in every seed, retires each node that left. Every change runs
//! while the faults run, and the clients keep writing across it: the chain
//! must stay unbroken across every change.
//!
//! **Wipes.** From [`Level::Wipe`] on, a seed whose swarm turns wipes on
//! ([`wipes_on`]) lets moonpool wipe the disk of a process that runs Paxos
//! nodes, and the journal controller replaces a wiped node with a spare.
//! The operator then makes no move, so that the controller alone moves
//! the journal off a wiped node. It may still hand the matchmakers over. In the quiet tail, the workload waits
//! until the configuration in force names no wiped node, or no fresh spare
//! is left ([`System::wipes`]): the journal must heal with nobody watching.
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
//! again until it has an answer. A seed whose operator hands the
//! matchmakers over then waits until no handover is under way. A system
//! that never answers there fails the seed: the quiet tail is where
//! liveness is judged. Last, the four
//! judges read the stream, and a red verdict fails the seed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{
    RandomProvider, SimContext, SimulationError, SimulationResult, TimeProvider, Workload,
    assert_sometimes, swarm_op_enabled,
};

use crate::event::{AcceptorId, CallId, ClientId, Event, Registry};
use crate::judge;
use crate::level::Level;
use crate::operation::{
    Answer, Block, Change, ChangeAnswer, ConfigTag, Digest, LeaderUuid, Operation, Seq, View,
};
use crate::system::{JournalClient, System};
use crate::topology::{TaskId, Topology};
use crate::writes::WriteLimits;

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
    /// every kind when the draw turns them all off. A truncate keeps the
    /// last block, so it needs blocks: a seed that truncates also writes.
    fn enabled() -> Vec<Self> {
        let mut on: Vec<Self> = (0u8..)
            .zip(Self::ALL)
            .filter(|(id, _)| swarm_op_enabled(*id))
            .map(|(_, kind)| kind)
            .collect();
        if on.is_empty() {
            return Self::ALL.to_vec();
        }
        if on.contains(&Self::Truncate) && !on.contains(&Self::Write) {
            on.insert(0, Self::Write);
        }
        on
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

    /// Counts what the system declared with `shard!` in one seed: the
    /// declarations, and the moves that started, ended and were aborted;
    /// and how often the attrition pushed a shard to its edge and aimed at
    /// a move.
    fn add_shards(&self, shards: &moonpool_sim::ShardCounts) {
        let mut counts = self
            .0
            .lock()
            .expect("the tally lock: a prior task panicked");
        for (kind, count) in [
            ("shard declared", shards.declarations),
            ("shard move started", shards.moves_started),
            ("shard move done", shards.moves_done),
            ("shard move aborted", shards.moves_aborted),
            ("shard edge", shards.edge),
            ("shard aimed", shards.aimed),
        ] {
            *counts.entry(kind).or_default() += count;
        }
    }

    fn add(&self, events: &[crate::event::Stamped]) {
        let mut counts = self
            .0
            .lock()
            .expect("the tally lock: a prior task panicked");
        for event in events {
            let kind = match &event.event {
                Event::Answer { answer, .. } => Some(answer.kind()),
                Event::Change { answer, .. } => Some(answer.kind()),
                event => event.system_kind(),
            };
            if let Some(kind) = kind {
                *counts.entry(kind).or_default() += 1;
            }
        }
    }

    /// Counts a seed in which moonpool wiped more than one process.
    fn add_wipes(&self, wiped: usize) {
        if wiped > 1 {
            *self
                .0
                .lock()
                .expect("the tally lock: a prior task panicked")
                .entry("seed with many wiped processes")
                .or_default() += 1;
        }
    }
}

/// How many processes that run a task moonpool wiped in this seed. A wipe
/// of a process with no task tests nothing, so it does not count.
fn wiped_with_tasks(ctx: &SimContext) -> usize {
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return 0;
    };
    moonpool_sim::WipeLedger::unhealed(ctx.state())
        .into_iter()
        .filter_map(|ip| topology.process_of(&ip.to_string()))
        .filter(|process| topology.tasks_in(*process).next().is_some())
        .count()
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
    /// The write limits of the run, and the size of its blocks.
    limits: WriteLimits,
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
                // Mostly a small write; sometimes a write at the limits, and
                // sometimes one block above them, which the journal must
                // refuse whole.
                let page = self.limits.page();
                let count = match random.random_range(0..8u8) {
                    0 => page + 1,
                    1 => page,
                    _ => random.random_range(1..page.min(4) + 1),
                };
                let pad = self.limits.pad();
                let mut h = self.tail.1;
                let blocks = (0..count)
                    .map(|n| {
                        let block = Block {
                            n: next + n + 1,
                            prev: h,
                            nonce: (u64::from(self.id.0) + 1) << 40 | (self.written + n),
                            pad,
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

/// The swarm ids of the two changes of the operator, after the kinds of
/// call ([`Kind::ALL`]). Id 5 is free.
const RECONFIGURE: u8 = 4;
const HAND_OVER: u8 = 6;

/// The swarm id of the wipes of a disk.
const WIPE: u8 = 7;

/// Does this seed wipe disks at `level`? From [`Level::Wipe`] on, the swarm
/// of each seed decides. A system reads it to run its controller, and to
/// tell moonpool which wipes it survives.
#[must_use]
pub fn wipes_on(level: Level) -> bool {
    level >= Level::Wipe && swarm_op_enabled(WIPE)
}

/// The operator: it changes the members of the journal while the clients
/// write.
///
/// Each round, it reads the configuration in force from the leader. Then,
/// when no move is under way, it moves the journal onto a new majority of
/// 3 or 5 nodes drawn from the pool; or, when no handover runs, it hands the
/// matchmaker set over to 3 or 5 matchmakers drawn from the matchmaker
/// pool. It follows the rules of an operator of Matchmaker Paxos:
///
/// - a move names the configuration that it replaces (a compare-and-set),
///   so a repeated move is refused; a deposed leader that does not know it
///   yet can still start a late one;
/// - it never names a node that left (a node that sent a vote and is not
///   a member now): the journal never books such an id again, and the
///   controller may retire it at any time;
/// - a handover names the generation of the set that it replaces (a
///   compare-and-set), so a repeated handover is refused.
struct Operator<'a> {
    ctx: &'a SimContext,
    registry: &'a Registry,
    journal: &'a dyn JournalClient,
    /// The seed moves the journal onto other nodes.
    moves: bool,
    /// The seed hands the matchmaker set over.
    hand_over: bool,
    /// The highest matchmaker generation that the operator read.
    generation: u64,
    /// The system, which says which nodes retired.
    system: &'a dyn System,
    /// Every node that a configuration in force named, as the operator
    /// read it.
    seen: BTreeSet<TaskId>,
}

impl Operator<'_> {
    /// The operator of this seed, if its swarm turns moves or handovers
    /// on.
    fn enabled<'a>(
        ctx: &'a SimContext,
        registry: &'a Registry,
        journal: &'a dyn JournalClient,
        system: &'a dyn System,
        level: Level,
    ) -> Option<Operator<'a>> {
        // In a seed that wipes disks, the controller alone moves the
        // journal off a wiped node: the operator only hands the
        // matchmakers over.
        let moves = !wipes_on(level) && swarm_op_enabled(RECONFIGURE);
        let hand_over = swarm_op_enabled(HAND_OVER);
        (moves || hand_over).then_some(Operator {
            ctx,
            registry,
            journal,
            moves,
            hand_over,
            generation: 0,
            system,
            seen: BTreeSet::new(),
        })
    }

    async fn send(&self, change: Change) -> ChangeAnswer {
        let answer = self.journal.change(&change, CALL_TIMEOUT).await;
        self.registry.record(
            now_ms(self.ctx),
            Event::Change {
                change,
                answer: answer.clone(),
            },
        );
        answer
    }

    /// The changes of the faulty phase, until `end` of simulated time.
    async fn run(&mut self, end: u64) {
        while now_ms(self.ctx) < end {
            let pause = Duration::from_millis(self.ctx.random().random_range(0..1000));
            if self.ctx.time().sleep(pause).await.is_err() {
                return;
            }
            let ChangeAnswer::Members {
                since,
                members,
                pool,
                moving,
                generation,
                matchmakers,
                matchmaker_pool,
                handing_over,
            } = self.send(Change::Members).await
            else {
                continue;
            };
            self.seen.extend(members.iter().copied());
            if generation > self.generation {
                assert_sometimes!(true, "journal-sim: the matchmakers handed over");
                self.generation = generation;
            }
            let hand_over = self.hand_over
                && !handing_over
                && (!self.moves || self.ctx.random().random_bool(0.3));
            if hand_over {
                self.hand_over(generation, &matchmakers, &matchmaker_pool)
                    .await;
            } else if self.moves && !moving {
                self.move_to_new(since, &members, &pool).await;
            }
        }
    }

    /// Moves the journal onto a new majority drawn from the pool, with no
    /// node that left: a member keeps its place or goes, and a node that
    /// left is never booked again, so the controller may retire it at any
    /// time without a move that names it. A node left when a configuration
    /// that the operator read named it, or it sent a vote, and it is not a
    /// member now. A node of the first configuration may have sent no vote
    /// yet, so the vote alone does not say it.
    async fn move_to_new(&mut self, since: ConfigTag, members: &[TaskId], pool: &[TaskId]) {
        let retired = self.system.retired(self.ctx);
        let voted: BTreeSet<TaskId> = self
            .registry
            .since(0)
            .iter()
            .filter_map(|event| match event.event {
                Event::VoteSent { acceptor, .. } => u16::try_from(acceptor.0).ok().map(TaskId),
                _ => None,
            })
            .collect();
        let free: Vec<TaskId> = pool
            .iter()
            .filter(|id| !retired.contains(id))
            .filter(|id| members.contains(id) || !(voted.contains(id) || self.seen.contains(id)))
            .copied()
            .collect();
        let chosen = self.draw(&free, &[3, 5]);
        if chosen.is_empty() || chosen == members {
            return;
        }
        assert_sometimes!(true, "journal-sim: the operator moves the journal");
        self.send(Change::Reconfigure {
            since,
            members: chosen,
        })
        .await;
    }

    /// Hands the matchmaker set of `generation` over to 3 or 5 matchmakers
    /// drawn from the matchmaker pool.
    async fn hand_over(&mut self, generation: u64, matchmakers: &[TaskId], pool: &[TaskId]) {
        let chosen = self.draw(pool, &[3, 5]);
        if chosen.is_empty() || chosen == matchmakers {
            return;
        }
        assert_sometimes!(true, "journal-sim: the operator hands the matchmakers over");
        self.send(Change::HandOver {
            generation,
            matchmakers: chosen,
        })
        .await;
    }

    /// A sorted draw of `n` of `from`, with `n` drawn among the `sizes`
    /// that `from` can fill; empty when it can fill none.
    fn draw(&self, from: &[TaskId], sizes: &[usize]) -> Vec<TaskId> {
        let mut free = from.to_vec();
        let sizes: Vec<usize> = sizes.iter().copied().filter(|n| *n <= free.len()).collect();
        let Some(&size) = sizes.get(self.ctx.random().random_range(0..sizes.len().max(1))) else {
            return Vec::new();
        };
        let mut chosen = Vec::with_capacity(size);
        while chosen.len() < size {
            chosen.push(free.swap_remove(self.ctx.random().random_range(0..free.len())));
        }
        chosen.sort();
        chosen
    }
}

#[async_trait]
impl Workload for JournalWorkload {
    fn name(&self) -> &'static str {
        "journal workload"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let registry = Registry::of(ctx.state());
        let limits = WriteLimits::of(ctx);
        registry.record(now_ms(ctx), Event::Limits(limits));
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
                limits,
            };
            async move { client.run(end, &kinds, retries).await }
        });
        let operator = async {
            if let Some(mut operator) = Operator::enabled(
                ctx,
                &registry,
                connection.client.as_ref(),
                self.system.as_ref(),
                self.level,
            ) {
                operator.run(end).await;
            }
        };
        let clients = futures::future::join(futures::future::join_all(clients), operator);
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
            limits: WriteLimits::of(ctx),
        };
        let system = Arc::clone(&self.system);
        let quiet = async {
            reader.read_all(end).await?;
            handed_over(ctx, &registry, connection.client.as_ref(), end).await?;
            healed(
                ctx,
                &registry,
                system.as_ref(),
                connection.client.as_ref(),
                end,
            )
            .await?;
            left_nodes_retire(
                ctx,
                &registry,
                system.as_ref(),
                connection.client.as_ref(),
                end,
            )
            .await
        };
        let liveness = moonpool_sim::select! {
            () = connection.driver => Err(SimulationError::IoError(
                "the network runtime of the client stopped".into(),
            )),
            result = quiet => result,
        };
        // The judges run also when the last reads fail: a liveness error
        // must not hide a safety red.
        let events = registry.since(0);
        self.tally.add(&events);
        self.tally.add_shards(&ctx.shards().counts());
        self.tally.add_wipes(wiped_with_tasks(ctx));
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

/// Waits until no handover of the matchmakers is under way, until `end`,
/// in a seed whose operator hands the matchmakers over: a handover that
/// started ends with nobody watching. The last answer shows the set that
/// the handovers of the seed left in force.
async fn handed_over(
    ctx: &SimContext,
    registry: &Registry,
    journal: &dyn JournalClient,
    end: u64,
) -> SimulationResult<()> {
    if !swarm_op_enabled(HAND_OVER) {
        return Ok(());
    }
    let mut last = None;
    loop {
        if now_ms(ctx) > end {
            return Err(SimulationError::InvalidState(format!(
                "liveness: a handover of the matchmakers did not end within {QUIET_FOR:?}; \
                 it last answered {last:?}"
            )));
        }
        let answer = journal.change(&Change::Members, CALL_TIMEOUT).await;
        registry.record(
            now_ms(ctx),
            Event::Change {
                change: Change::Members,
                answer: answer.clone(),
            },
        );
        if let ChangeAnswer::Members {
            handing_over: false,
            ..
        } = answer
        {
            return Ok(());
        }
        last = Some(answer);
        let _ = ctx.time().sleep(Duration::from_millis(500)).await;
    }
}

/// Waits until the journal healed from every wipe, with nobody watching,
/// until `end`: no move is under way, and the configuration in force names
/// no wiped node, or no fresh spare is left to replace one. A fresh spare
/// is a spare node that is not a member, was not wiped, and never sent a
/// vote (a vote leaves only to a leader whose configuration names the
/// node; a spare also writes the records that it catches up, so a durable
/// record proves nothing), and did not retire. The controller offers only
/// fresh spares, and may retire a spare that a lost campaign named, so a
/// journal whose spares all went to other silent members or retired cannot
/// heal, and that is its contract.
/// Nothing to wait for when no disk was wiped. The wipes are read again at
/// each poll: a process wiped late boots again during the tail.
async fn healed(
    ctx: &SimContext,
    registry: &Registry,
    system: &dyn System,
    journal: &dyn JournalClient,
    end: u64,
) -> SimulationResult<()> {
    let mut last = None;
    loop {
        let events = registry.since(0);
        let mut wipes = system.wipes(ctx);
        let mut acted = BTreeSet::new();
        for event in &events {
            match event.event {
                Event::Wiped { acceptor } => {
                    wipes
                        .wiped
                        .extend(u16::try_from(acceptor.0).ok().map(TaskId));
                }
                Event::VoteSent { acceptor, .. } => {
                    acted.extend(u16::try_from(acceptor.0).ok().map(TaskId));
                }
                _ => {}
            }
        }
        if wipes.wiped.is_empty() {
            return Ok(());
        }
        if now_ms(ctx) > end {
            return Err(SimulationError::InvalidState(format!(
                "liveness: the journal did not heal from the wipe of nodes {:?} within \
                 {QUIET_FOR:?}; it last answered {last:?}",
                wipes.wiped
            )));
        }
        let answer = journal.change(&Change::Members, CALL_TIMEOUT).await;
        registry.record(
            now_ms(ctx),
            Event::Change {
                change: Change::Members,
                answer: answer.clone(),
            },
        );
        if let ChangeAnswer::Members {
            members, moving, ..
        } = &answer
            && !moving
        {
            let whole = members.iter().all(|member| !wipes.wiped.contains(member));
            let fresh = wipes.spares.iter().any(|spare| {
                !members.contains(spare) && !wipes.wiped.contains(spare) && !acted.contains(spare)
            });
            if whole {
                assert_sometimes!(true, "journal-sim: the journal healed after a wipe");
                return Ok(());
            }
            if !fresh {
                assert_sometimes!(true, "journal-sim: no fresh spare is left after a wipe");
                return Ok(());
            }
        }
        last = Some(answer);
        let _ = ctx.time().sleep(Duration::from_millis(500)).await;
    }
}

/// The nodes that a configuration named, from the events of the run: each
/// node that sent a vote or reported that a configuration names it, and
/// the nodes whose last report names none. Adds each wiped node to `wiped`.
fn names(
    registry: &Registry,
    wiped: &mut BTreeSet<TaskId>,
) -> (BTreeSet<TaskId>, BTreeSet<TaskId>) {
    let mut named = BTreeSet::new();
    let mut unnamed = BTreeSet::new();
    for event in &registry.since(0) {
        let task = |acceptor: AcceptorId| u16::try_from(acceptor.0).ok().map(TaskId);
        match event.event {
            Event::Wiped { acceptor } => wiped.extend(task(acceptor)),
            Event::VoteSent { acceptor, .. } => named.extend(task(acceptor)),
            Event::Named {
                acceptor,
                named: now,
            } => {
                if let Some(task) = task(acceptor) {
                    if now {
                        unnamed.remove(&task);
                        named.insert(task);
                    } else {
                        unnamed.insert(task);
                    }
                }
            }
            _ => {}
        }
    }
    (named, unnamed)
}

/// Waits until every node that left the journal is settled, with nobody
/// watching, until `end`. A node **left** when it sent a vote (a vote
/// leaves only to a leader whose configuration names the node) or once
/// reported that a configuration names it, it is not a
/// member of the configuration in force, and its disk was not wiped (a
/// wiped node never runs under its id again). The judge reads the nodes
/// only once no move and no matchmaker handover is under way, so it also
/// waits until both end: the journal settles in one configuration and one
/// matchmaker set. A node that left is settled when:
///
/// - it retired: the journal controller retires each node that left and
///   knows it (rule 6 of `paros-controller`, and rule 2 when a node is
///   stranded above the leader). A retired node answers no call, so the
///   judge reads the retirements from the system ([`System::retired`]); or
/// - its last feedback names no configuration that names it (it restarted,
///   and each such configuration was collected): it is a spare again, as a
///   fresh machine is (Pierre, 2026-12-12). A spare is settled only if the
///   journal can use it, so the judge books it: it moves the journal onto
///   the configuration in force with its lowest member replaced by that
///   node, and waits until that move ends. The replaced member then left,
///   and must retire in turn. A matchmaker that holds the node retired
///   refuses the move (`retired member`): the node is no spare, and it
///   settles only by its retirement (the controller reads the retired
///   nodes from the matchmakers and finishes it, rule 6).
async fn left_nodes_retire(
    ctx: &SimContext,
    registry: &Registry,
    system: &dyn System,
    journal: &dyn JournalClient,
    end: u64,
) -> SimulationResult<()> {
    let mut booked: BTreeSet<TaskId> = BTreeSet::new();
    let mut held_retired: BTreeSet<TaskId> = BTreeSet::new();
    loop {
        let mut wiped = system.wipes(ctx).wiped;
        let (named, unnamed) = names(registry, &mut wiped);
        let answer = journal.change(&Change::Members, CALL_TIMEOUT).await;
        registry.record(
            now_ms(ctx),
            Event::Change {
                change: Change::Members,
                answer: answer.clone(),
            },
        );
        let mut waiting = Vec::new();
        if let ChangeAnswer::Members {
            since,
            members,
            moving,
            handing_over,
            ..
        } = &answer
            && !moving
            && !handing_over
        {
            let retired = system.retired(ctx);
            let left: Vec<TaskId> = named
                .iter()
                .filter(|node| !members.contains(node) && !wiped.contains(node))
                .copied()
                .collect();
            waiting = left
                .iter()
                .filter(|node| !retired.contains(node))
                .copied()
                .collect();
            if waiting.is_empty() {
                if !left.is_empty() {
                    assert_sometimes!(true, "journal-sim: every node that left retired");
                }
                return Ok(());
            }
            // A spare again: book it once the members are steady. A node
            // that a matchmaker holds retired is refused, and settles only
            // by its retirement.
            if let Some(&spare) = waiting
                .iter()
                .find(|node| unnamed.contains(node) && !held_retired.contains(node))
                && let Some(&lowest) = members.first()
            {
                booked.insert(spare);
                let mut chosen: Vec<TaskId> = members
                    .iter()
                    .copied()
                    .filter(|id| *id != lowest)
                    .chain([spare])
                    .collect();
                chosen.sort();
                let change = Change::Reconfigure {
                    since: *since,
                    members: chosen,
                };
                let answer = journal.change(&change, CALL_TIMEOUT).await;
                if answer == ChangeAnswer::Refused("retired member") {
                    held_retired.insert(spare);
                }
                if matches!(answer, ChangeAnswer::Started(_)) {
                    assert_sometimes!(
                        true,
                        "journal-sim: a node that forgot it left is booked again"
                    );
                }
                registry.record(now_ms(ctx), Event::Change { change, answer });
            }
        }
        if now_ms(ctx) > end {
            return Err(SimulationError::InvalidState(format!(
                "liveness: nodes {waiting:?} left and did not settle within {QUIET_FOR:?} \
                 (booked again: {booked:?}); the journal last answered {answer:?}"
            )));
        }
        let _ = ctx.time().sleep(Duration::from_millis(500)).await;
    }
}

/// The key under which the run phase leaves its next call id for the quiet
/// tail, so that no call id is used twice.
const CALLS: &str = "journal-sim next call id";
