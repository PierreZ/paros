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
//! - on the edges that the seed turns on ([`crate::edges`]), sends a call
//!   that a careful client never sends: an unset or foreign leader, an
//!   empty write, a write past the end or at a taken position, a record
//!   above the byte limit, a read or a truncate past the end or below the
//!   first record, a read of zero or `u32::MAX` records, an odd
//!   `SetLeader`. Each one is judged against its exact refusal
//!   ([`crate::judge::inputs`]).
//!
//! On hard disks ([`System::reads_beside_writes`]) the quiet tail also has one
//! program that writes block after block, and beside it readers of the journal:
//! the reads must get their answers while the writes go on.
//!
//! **The operator.** Beside the clients, an operator changes the members
//! of the journal, when the swarm of the seed turns it on
//! (`Operator`). It reads the configuration in force, then moves the
//! journal onto other nodes of the pool (the spares that the seed drew
//! among them), or hands the matchmaker set over to other matchmakers of
//! the matchmaker pool. A node that left is a spare again (departure M3),
//! so nobody retires it but the operator, as an edge. On the edges of
//! the seed it also makes the changes that a careful operator never makes:
//! a stale or forged tag or generation, the set in force, an empty set, a
//! node outside the pool, a repeated id, a second change at once, the
//! retirement of a member or of a node that retired (both refused, or
//! unanswered), the retirement of a node outside the pool (refused before
//! it leaves), and the retirement of a spare while no member is lost and
//! another spare stays. Every change runs
//! while the faults run, and the clients keep writing across it: the chain
//! must stay unbroken across every change.
//!
//! **The crowd.** The journal remembers the last request of every client
//! that ever sent one, and seals that table with each truncation. On a seed
//! whose swarm turns the crowd on, 100 to 250 clients each read the journal
//! and then make one call, all at the same time, so the table of the journal
//! is larger than a metainfo block (4,004 bytes) when a later truncation, a
//! trim point or a restart carries it. The reads at once pass the reads that
//! a node holds on the seeds that draw a low bound (L27), and get `Busy`
//! answers.
//!
//! **Wipes.** From [`Level::Wipe`] on, a seed whose swarm turns wipes on
//! ([`wipes_on`]) lets moonpool wipe the disk of a process that runs Paxos
//! nodes, and the journal controller replaces a wiped node with a spare.
//! The operator still moves the journal on the seeds whose swarm turns
//! moves on, so a wipe can land during a move that the operator started.
//! It never names a lost node: it asks the system before each move
//! ([`System::may_book`]), which also knows a wipe that has not reached
//! its next boot yet, and a disk that the record rot ruined before its
//! node read the damage. The journal must heal with nobody watching: the judge of the
//! quiet tail ([`Settle`]) turns red when a wiped node stays a member.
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
//! **Many writers.** On a seed whose journal has many writers
//! ([`Writers::Many`], drawn by the system under test), a write names the
//! unset uuid and no position, and its blocks link to nothing: the journal
//! gives the write its position, and the nonce of each block names its
//! journal, its writer and its write ([`judge::writers`]). A client also claims the
//! journal at times (a `SetLeader` from no leader to a fresh uuid): it then
//! writes and truncates alone, under its uuid and at the position it names,
//! until a client releases the journal (a `SetLeader` to no leader). The
//! others learn of the leader from their refused calls. A write that names a
//! wrong position is the odd input there.
//! The log does not deduplicate a write under the unset uuid: a write that ends [`Answer::Unknown`]
//! is sent again only as the same request of the client table, under the
//! ticket of the handle (`Handle::append_ticket` of paros-journal), and the
//! judge of the writers holds that it lands once. In the quiet tail, after
//! the write of the reader, three writers write at once, and each must see
//! its writes acknowledged before the end of the tail, sending each unknown
//! write again until it is answered ([`writers_answered`]).
//!
//! The clients run while the faults run ([`Workload::run`]). Then, in the
//! quiet tail ([`Workload::check`], or the end of [`Workload::run`] in a run
//! in waves, whose processes moonpool stops before `check()`), the
//! workload records [`Event::Quiet`],
//! waits until the journal settled ([`Settle`]: every change of members
//! that started ended, one leader, one configuration, one matchmaker set
//! that serves) and stayed so, in one leadership, for
//! [`STEADY_WINDOWS`](crate::judge::settle::STEADY_WINDOWS) windows of
//! beats, writes one more block, and reads the whole journal from
//! its `first_seq`, sending each call again until it has an answer. Then
//! it waits until the journal settled again, so the judge reads a state
//! that stays. A system that never settles or never answers there fails the seed: the
//! quiet tail is where liveness is judged. Last, the judges read the
//! stream, and a red verdict fails the seed.
//!
//! **Several journals.** A workload may drive several journals of one run
//! ([`JournalWorkload::of_journals`]). Each one gets its own clients, its
//! own operator and its own quiet tail, all at the same time, and each
//! stream has judges of its own: one broken journal fails the seed. The quiet
//! tail ends for all of them at one instant (`gate.rs`), so the judges also
//! read what a journal does while a slower one settles.

pub mod gate;
pub mod work;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{
    RandomProvider, SIM_FAULT_EVENT_NAME, SimContext, SimulationError, SimulationResult,
    TimeProvider, TraceQuery, Workload, assert_sometimes, current_sim_seed, in_chaos,
    swarm_op_enabled,
};

use crate::edges::{Edge, Edges};
use crate::event::{
    AcceptorId, Ask, CallId, ClientId, Event, JournalRef, Registry, Stamped, journal_key,
};
use crate::inputs;
use crate::judge;
use crate::judge::settle::Settle;
use crate::level::Level;
use crate::longest::{GAP_SETTLED, Longest, SETTLED, WHOLE_END};
use crate::operation::{
    Answer, Block, Change, ChangeAnswer, ConfigTag, Digest, LeaderUuid, Operation, Seq, View,
    Writers,
};
use crate::system::{JournalClient, System};
use crate::topology::{TaskId, Topology};
use crate::writes::WriteLimits;
use gate::Gate;

/// How long the clients make calls while the faults run.
pub const RUN_FOR: Duration = Duration::from_secs(30);

/// The shape of a run in waves ([`crate::campaign::Campaign::waves`]):
/// [`COUNT`](waves::COUNT) windows of faults of [`RUN_FOR`] each, with a
/// quiet gap between two. In each gap the faults stop, the operator stops,
/// and the journal must settle as it does in the quiet tail, by the same
/// judge; the clients go on with their calls. Each later window starts from
/// the journal that the last one healed: used spares, retired nodes, a
/// matchmaker set handed over, a floor that moved.
pub mod waves {
    use std::time::Duration;

    /// How many windows of faults there are.
    pub const COUNT: u32 = 3;
    /// The least and the most time with no fault between two windows. The
    /// journal has the least of them to settle, as long as the quiet tail
    /// gives it ([`super::QUIET_FOR`]).
    pub const GAP: [Duration; 2] = [Duration::from_secs(120), Duration::from_secs(150)];

    // The error of a gap that does not settle names `QUIET_FOR` as its time.
    const _: () = assert!(GAP[0].as_secs() == super::QUIET_FOR.as_secs());

    /// Did the last window start?
    #[must_use]
    pub fn is_last() -> bool {
        moonpool_sim::chaos_window() + 1 >= COUNT
    }
}

/// When the calls of the faulty phase end: at a time, or at the end of the
/// last window of a run in waves.
#[derive(Clone, Copy, Debug)]
enum Until {
    /// At this time, in milliseconds of simulated time.
    At(u64),
    /// When the last window of a run in waves ends.
    LastWindow,
}

impl Until {
    /// Is the faulty phase over?
    fn over(self, ctx: &SimContext) -> bool {
        match self {
            Self::At(end) => now_ms(ctx) >= end,
            Self::LastWindow => waves::is_last() && !in_chaos(),
        }
    }
}

/// How long the journal may take, once the faults stop, to settle and take
/// writes again (the liveness rule of the quiet tail). The last reads come
/// after it and are bounded only by [`LAST_READS_STALL`].
pub const QUIET_FOR: Duration = Duration::from_secs(120);

/// The limit of the last reads of the quiet tail: how long they may go with
/// no answered read. The reads end when they read the whole journal, however
/// long that takes, as long as reads are answered: each read is sent again
/// until it is answered. Only a journal that stops answering them meets
/// this limit, and the run then names the blocks that are left.
const LAST_READS_STALL: Duration = Duration::from_secs(60);

/// The pause of the quiet tail before it tries again: a call that ended
/// unknown, or a change that cannot start yet. It is the default resend
/// period of the handle (`Tunables::resend` of paros-journal).
const PAUSE: Duration = Duration::from_millis(500);

/// The kinds of call the swarm draws from. Each seed turns on a subset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    /// `Write` a small batch.
    Write,
    /// `Read` from a position.
    Read,
    /// `Truncate` below the last seen `next_seq`.
    Truncate,
    /// `SetLeader` to a fresh uuid, or to none with many writers.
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
    /// The journals of the run, each as the system of that journal.
    journals: Vec<Arc<dyn System>>,
    level: Level,
    tally: Tally,
    /// The run comes in waves ([`waves`]).
    in_waves: bool,
    /// In waves, the quiet tails that `run()` ran ([`Tails`]).
    tails: Option<Tails>,
}

/// The end of each journal's quiet tail, and the events of every journal.
///
/// A run in waves has no chaos at its end, so moonpool stops the processes
/// before `check()`: its quiet tail runs at the end of `run()`, on the live
/// processes, and `check()` judges what it left. A run of one window ends
/// its chaos with the run, and its tail runs in `check()`.
type Tails = (
    Vec<SimulationResult<()>>,
    BTreeMap<JournalRef, Vec<Stamped>>,
);

impl JournalWorkload {
    /// Runs the quiet tail of each journal, all at once.
    async fn tails(&self, ctx: &SimContext) -> Tails {
        let gate = Gate::new(
            ctx.state(),
            self.journals.iter().map(|system| system.journal()),
        );
        let tails = self
            .journals
            .iter()
            .map(|system| tail(ctx, system.as_ref(), &gate, &self.tally));
        let ended = futures::future::join_all(tails).await;
        // The judges come after it, and take no simulated time.
        if ended.iter().all(Result::is_ok) {
            self.tally.since_last_fault(ctx, WHOLE_END);
        }
        (ended, gate.streams())
    }

    /// The streams of each journal as they are, with no quiet tail: the
    /// end of a run in waves whose gap failed.
    fn unended(&self, ctx: &SimContext) -> Tails {
        let gate = Gate::new(
            ctx.state(),
            self.journals.iter().map(|system| system.journal()),
        );
        for system in &self.journals {
            gate.failed(system.journal());
        }
        let ended = self.journals.iter().map(|_| Ok(())).collect();
        (ended, gate.streams())
    }

    /// A workload of `system` at `level`. At the end of each seed it adds
    /// the answers of the seed to `tally`.
    #[must_use]
    pub fn new(system: Arc<dyn System>, level: Level, tally: Tally) -> Self {
        Self::of_journals(vec![system], level, tally)
    }

    /// A workload that drives each of `journals` at the same time, with
    /// clients, an operator and a quiet tail of its own, and judges each
    /// one alone.
    #[must_use]
    pub fn of_journals(journals: Vec<Arc<dyn System>>, level: Level, tally: Tally) -> Self {
        Self {
            journals,
            level,
            tally,
            in_waves: false,
            tails: None,
        }
    }

    /// The same workload for a run in waves ([`waves`]): its clients run
    /// until the last window ends, and the journal must settle in each gap.
    #[must_use]
    pub(crate) fn in_waves(self) -> Self {
        Self {
            in_waves: true,
            ..self
        }
    }
}

/// How many answers of each kind the seeds of a campaign got, and how many
/// events of each kind the system under test recorded, across all its
/// seeds. A campaign reads it to show that the workload and the system did
/// their work: a judge that read no vote proves nothing.
///
/// A count belongs to the seed that runs on the thread of its caller. A seed
/// that runs two times, for the determinism canary, is one seed.
#[derive(Clone, Debug, Default)]
pub struct Tally {
    kinds: Arc<std::sync::Mutex<BTreeMap<&'static str, Did>>>,
    longest: Arc<std::sync::Mutex<Longest>>,
}

/// What the campaign did of one kind.
#[derive(Clone, Debug, Default)]
struct Did {
    /// How often, over all the seeds.
    times: u64,
    /// The seeds that did it at least once.
    seeds: BTreeSet<u64>,
}

impl Tally {
    /// The count of each kind of answer ([`Answer::kind`]) and of each kind
    /// of event of the system under test ([`Event::system_kind`]), and the
    /// count of the seeds that drew each input class
    /// ([`crate::inputs::CLASSES`]).
    ///
    /// # Panics
    ///
    /// A task panicked while it held the tally.
    #[must_use]
    pub fn counts(&self) -> BTreeMap<&'static str, u64> {
        let kinds = self.lock();
        kinds.iter().map(|(kind, did)| (*kind, did.times)).collect()
    }

    /// How many seeds did each kind of [`Tally::counts`] at least once.
    ///
    /// # Panics
    ///
    /// A task panicked while it held the tally.
    pub(crate) fn seeds(&self) -> impl Iterator<Item = (&'static str, u64)> + use<> {
        let kinds = self.lock().clone();
        kinds
            .into_iter()
            .map(|(kind, did)| (kind, did.seeds.len() as u64))
    }

    /// Adds `n` to the count of `kind`: for a workload of another crate too
    /// ([`Campaign::workload`](crate::campaign::Campaign::workload)).
    ///
    /// # Panics
    ///
    /// A task panicked while it held the tally.
    pub fn count(&self, kind: &'static str, n: u64) {
        let mut kinds = self.lock();
        let did = kinds.entry(kind).or_default();
        did.times += n;
        if n > 0 {
            did.seeds.insert(current_sim_seed());
        }
    }

    /// Keeps the time from the last fault to now as the value of `what` of the seed
    /// that runs ([`crate::longest`]): for a workload of another crate too. While
    /// faults run there is no such time.
    pub fn since_last_fault(&self, ctx: &SimContext, what: &'static str) {
        if let Some(stopped) = moonpool_sim::chaos_ended_at() {
            self.took(what, ctx.time().now().saturating_sub(stopped));
        }
    }

    /// Keeps `time` as the value of `what` of the seed that runs.
    fn took(&self, what: &'static str, time: Duration) {
        self.lock_longest().keep(what, time, current_sim_seed());
    }

    /// The longest value of each measure, over all the seeds.
    pub(crate) fn longest(&self) -> Longest {
        self.lock_longest().clone()
    }

    fn lock_longest(&self) -> std::sync::MutexGuard<'_, Longest> {
        self.longest
            .lock()
            .expect("the tally lock: a prior task panicked")
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<&'static str, Did>> {
        self.kinds
            .lock()
            .expect("the tally lock: a prior task panicked")
    }

    /// Counts what the system declared with `shard!` in one seed: the
    /// declarations, the moves that started and ended, the faults that the
    /// fault engine refused, and whether a shard met its edge.
    fn add_shards(
        &self,
        shards: &moonpool_sim::ShardCounts,
        reports: &BTreeMap<String, moonpool_sim::ShardReport>,
    ) {
        // A seed meets the edge when a shard of the journal spends time
        // with room for no more loss: the fault engine then refuses each
        // fault that would cost one more copy of it.
        let edge = reports
            .values()
            .any(|report| report.room[0] > std::time::Duration::ZERO);
        for (kind, count) in [
            ("shard declared", shards.declarations),
            ("shard move started", shards.moves_started),
            ("shard move done", shards.moves_done),
            ("shard faults refused", shards.refused_total()),
            ("shard at its edge", u64::from(edge)),
        ] {
            self.count(kind, count);
        }
    }

    fn add(&self, events: &[crate::event::Stamped]) {
        let mut kinds: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut classes = BTreeSet::new();
        for event in events {
            let kind = match &event.event {
                Event::Answer { answer, .. } => Some(answer.kind()),
                Event::Change { answer, .. } => Some(answer.kind()),
                Event::Input(class) => {
                    classes.insert(*class);
                    None
                }
                event => event.system_kind(),
            };
            if let Some(kind) = kind {
                *kinds.entry(kind).or_default() += 1;
            }
        }
        // An input class counts the seeds that drew it: a test asks that a
        // class shows up in many seeds, not many times in one.
        for (kind, count) in kinds.into_iter().chain(classes.into_iter().map(|c| (c, 1))) {
            self.count(kind, count);
        }
    }

    /// Counts a seed in which moonpool wiped more than one process, and
    /// the failed disks of the processes that run a task.
    fn add_disk_losses(&self, losses: &DiskLosses) {
        if losses.wiped > 1 {
            self.count("seed with many wiped processes", 1);
        }
        self.count("disk failed under a task", losses.failed as u64);
        self.count("disk full under a task", losses.full as u64);
    }
}

/// What moonpool did to the disks of the processes that run a task in one
/// seed. A fault on a process with no task tests nothing, so it does not
/// count.
struct DiskLosses {
    /// The processes that moonpool wiped.
    wiped: usize,
    /// The disks that failed.
    failed: usize,
    /// The writes that found a full disk.
    full: usize,
}

fn disk_losses_with_tasks(ctx: &SimContext) -> DiskLosses {
    let mut losses = DiskLosses {
        wiped: 0,
        failed: 0,
        full: 0,
    };
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return losses;
    };
    for process in
        (0..topology.processes.len()).filter(|process| topology.tasks_in(*process).next().is_some())
    {
        let ip = &topology.processes[process];
        losses.wiped += usize::from(crate::under_test::disks::wipes(ctx, ip) > 0);
        losses.failed += crate::runner::disk_failures(ctx, ip);
        losses.full += crate::runner::full_disk_writes(ctx, ip);
    }
    losses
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
    /// Every leader uuid this client saw lead or tried to make the leader.
    seen: BTreeSet<LeaderUuid>,
    /// An answer named a leader to this client.
    saw_leader: bool,
    /// Records the input classes of its calls: off for the reads of the
    /// quiet tail, which measure no draw.
    classify: bool,
    /// For each edge it took, the turn of its cases ([`Client::turn`]).
    turns: BTreeMap<Edge, usize>,
    /// How many times it took each edge.
    taken: BTreeMap<Edge, usize>,
    /// The journal has many writers ([`Writers::Many`]): while nobody leads,
    /// a write names the unset uuid and no position, and is sent again only
    /// as the same request of the client table (its ticket).
    many: bool,
}

impl<'a> Client<'a> {
    /// A fresh client `id` of the journal behind `journal`, that knows
    /// nothing yet.
    fn new(
        id: ClientId,
        ctx: &'a SimContext,
        registry: &'a Registry,
        journal: &'a dyn JournalClient,
        calls: &'a AtomicU64,
        writers: Writers,
    ) -> Self {
        Self {
            id,
            ctx,
            registry,
            journal,
            calls,
            view: View::default(),
            mine: None,
            written: 0,
            tail: (Seq(0), Digest::EMPTY),
            limits: WriteLimits::of(ctx),
            seen: BTreeSet::new(),
            saw_leader: false,
            classify: true,
            turns: BTreeMap::new(),
            taken: BTreeMap::new(),
            many: writers == Writers::Many,
        }
    }
}

impl Client<'_> {
    /// Sends `op` under `call`, records its input classes, the call and its
    /// answer, and learns the view of the answer.
    async fn send(&mut self, call: CallId, op: &Operation, again: bool) -> Answer {
        let belief = inputs::Belief {
            view: self.view,
            seen: self.seen.clone(),
            limits: self.limits,
            many: self.many,
        };
        // A call sent again is judged as one: its own class is "a call sent
        // again", recorded where it is drawn.
        if self.classify && !again {
            for class in inputs::of_call(op, &belief) {
                self.registry.record(now_ms(self.ctx), Event::Input(class));
            }
        }
        if let Operation::SetLeader { new: Some(new), .. } = op {
            self.seen.insert(*new);
        }
        self.registry.record(
            now_ms(self.ctx),
            Event::Call {
                client: self.id,
                call,
                op: op.clone(),
            },
        );
        let moves_before = self.ctx.shards().counts().moves_done;
        let answer = self.journal.call(call, op).await;
        // A shard move (of the nodes or of the matchmakers) that ended
        // while the call was out: the call crossed a move.
        if self.ctx.shards().counts().moves_done > moves_before {
            match answer {
                Answer::Records { .. } => {
                    assert_sometimes!(true, "journal-sim: a read is answered across a move");
                }
                Answer::Written { .. } => {
                    assert_sometimes!(true, "journal-sim: a write is acknowledged across a move");
                }
                _ => {}
            }
        }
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
            for (n, block) in (1u64..)
                .zip(blocks)
                .map(|(i, block)| (seq.0.saturating_add(i), block))
            {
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
        if self.many {
            self.mark_switches(op, &answer);
        }
        self.learn(op, &answer);
        if let Some(leader) = self.view.leader {
            self.saw_leader = true;
            self.seen.insert(leader);
        }
        answer
    }

    /// One of many writers got `answer` to `op`: did it cross a claim or a
    /// release?
    fn mark_switches(&self, op: &Operation, answer: &Answer) {
        let Operation::Write { leader, blocks, .. } = op else {
            return;
        };
        match answer {
            Answer::Written { .. } if leader.0 != 0 => {
                assert_sometimes!(
                    true,
                    "journal-sim: one of many writers writes under its claim"
                );
            }
            Answer::Written { .. } if self.saw_leader => {
                assert_sometimes!(true, "journal-sim: anyone writes again after a release");
            }
            Answer::Refused(view)
                if leader.0 == 0 && !blocks.is_empty() && view.leader.is_some() =>
            {
                assert_sometimes!(
                    true,
                    "journal-sim: a claim shuts out a write under no leader"
                );
            }
            _ => {}
        }
    }

    fn learn(&mut self, op: &Operation, answer: &Answer) {
        match (op, answer) {
            (
                Operation::Write { blocks, .. },
                Answer::Written { seq, count } | Answer::Duplicate { seq, count },
            ) => {
                let end = Seq(seq.0.saturating_add(*count));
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
                } else if view.first_seq == view.next_seq
                    && let Some(h) = self.registry.digest_at(view.next_seq.0)
                {
                    // A truncate let every record go: H at the end is in the
                    // log of the run, if a write of the last block was
                    // acknowledged.
                    self.tail = (view.next_seq, h);
                }
            }
            (Operation::SetLeader { new, .. }, Answer::Leader(view)) => {
                self.view = *view;
                self.mine = *new;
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

    /// The truncate that a strike asks a client for, while the faults run
    /// ([`Registry::ask_truncate`]).
    fn asked(&self) -> Option<Operation> {
        let leader = self.leads_or_open()?;
        let (first, next) = (self.view.first_seq, self.view.next_seq);
        let up_to = match self.registry.asked_truncate(first, next)? {
            Ask::Any => Seq(first.0 + (next.0 - first.0).div_ceil(2)),
            Ask::UpTo(up_to) => up_to,
        };
        Some(Operation::Truncate {
            leader,
            up_to,
            seen: next,
        })
    }

    /// The next call of this client: of a kind the seed turned on, by the
    /// weights of the seed, and sometimes on an edge that the seed turned
    /// on.
    fn draw(&mut self, edges: &Edges) -> Option<Operation> {
        let random = self.ctx.random();
        let kind = edges.kind(random);
        if let Some(edge) = edges.edge(random, kind, &self.taken) {
            *self.taken.entry(edge).or_default() += 1;
            return self.odd(edge, kind);
        }
        if self.many {
            return self.draw_many(kind);
        }
        let leader = self.mine.or(self.view.leader);
        let (first, next) = (self.view.first_seq.0, self.view.next_seq.0);
        Some(match kind {
            Kind::SetLeader => self.take_over(),
            Kind::Write if self.tail.0.0 != next => {
                // H at `next` is not known: read the last block first.
                Operation::Read {
                    from: Seq(next.saturating_sub(1).max(first)),
                    max: 1,
                }
            }
            Kind::Write => {
                // Mostly a small write; sometimes a write at the limits, and
                // sometimes one block above them, which the journal must
                // refuse whole.
                let page = self.limits.page();
                let count = match random.random_range(0..8u8) {
                    0 => page + 1,
                    1 => page,
                    _ => random.random_range(1..page.min(4) + 1),
                };
                Operation::Write {
                    leader: leader?,
                    seq: Seq(next),
                    blocks: self.blocks(next, self.tail.1, count, self.limits.pad()),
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
                seen: Seq(next),
            },
        })
    }

    /// The uuid under which the journal takes a truncate of this client now, as
    /// far as it knows: its own, or the unset one of many writers while nobody
    /// leads.
    fn leads_or_open(&self) -> Option<LeaderUuid> {
        let open = self.many && self.view.leader.is_none();
        let mine = self.mine.filter(|_| self.view.leader == self.mine);
        mine.or(open.then_some(LeaderUuid(0)))
    }

    /// A `SetLeader` from the leader that this client last saw to a fresh
    /// uuid.
    fn take_over(&self) -> Operation {
        Operation::SetLeader {
            new: Some(self.fresh_leader()),
            old: self.view.leader,
        }
    }

    /// The call that opens the journal to this client: a release of the
    /// leader it last saw, when another writer leads.
    fn release_other(&self) -> Option<Operation> {
        self.view
            .leader
            .filter(|leader| Some(*leader) != self.mine)
            .map(|leader| Operation::SetLeader {
                new: None,
                old: Some(leader),
            })
    }

    /// The next call of `kind` of one of many writers. While nobody leads:
    /// a write of a few blocks under the unset uuid that names no position,
    /// a truncate under it below the end it saw, a read, or a claim. While
    /// this client leads: the same calls under its uuid, the write at the
    /// end it saw, or a release. While another writer leads: a call under
    /// the unset uuid, which the journal refuses, or a release of that
    /// leader, or a claim in its place.
    fn draw_many(&mut self, kind: Kind) -> Option<Operation> {
        let random = self.ctx.random();
        let (first, next) = (self.view.first_seq.0, self.view.next_seq.0);
        let mine = self.mine.filter(|_| self.view.leader == self.mine);
        let leader = mine.unwrap_or(LeaderUuid(0));
        Some(match kind {
            Kind::SetLeader if self.view.leader.is_some() && random.random_bool(0.75) => {
                Operation::SetLeader {
                    new: None,
                    old: self.view.leader,
                }
            }
            Kind::SetLeader => self.take_over(),
            // A leader that left without a release shuts the others out: a
            // writer that wants to write opens the journal again.
            Kind::Write
                if let Some(release) = self.release_other()
                    && random.random_bool(0.25) =>
            {
                release
            }
            Kind::Write => {
                let page = self.limits.page();
                let count = match random.random_range(0..8u8) {
                    0 => page + 1,
                    1 => page,
                    _ => random.random_range(1..page.min(4) + 1),
                };
                Operation::Write {
                    leader,
                    seq: Seq(if mine.is_some() { next } else { 0 }),
                    blocks: self.blocks(0, Digest::EMPTY, count, self.limits.pad()),
                }
            }
            Kind::Read => Operation::Read {
                from: Seq(random.random_range(first..next + 1)),
                max: random.random_range(1..17),
            },
            Kind::Truncate if next <= first => return None,
            Kind::Truncate => Operation::Truncate {
                leader,
                up_to: Seq(random.random_range(first..next)),
                seen: Seq(next),
            },
        })
    }

    /// The case to take of the `cases` of `edge`: each in turn, from a
    /// first one drawn per client, so that a seed that turns an edge on
    /// takes each of its cases soon.
    fn turn(&mut self, edge: Edge, cases: usize) -> usize {
        let random = self.ctx.random();
        let turn = self
            .turns
            .entry(edge)
            .or_insert_with(|| random.random_range(0..1024usize));
        *turn += 1;
        *turn % cases
    }

    /// A leader uuid that no call named before: never zero.
    fn fresh_leader(&self) -> LeaderUuid {
        LeaderUuid(self.ctx.random().random::<u128>().max(1))
    }

    /// `count` blocks of the chain from position `at`, linked to `h`, each
    /// with `pad` bytes of padding and a nonce that no other block of the run
    /// has, in this journal or another one.
    fn blocks(&mut self, at: u64, mut h: Digest, count: u64, pad: u32) -> Vec<Block> {
        let journal = self.registry.journal();
        let blocks = (0..count)
            .map(|n| {
                let block = Block {
                    n: at.saturating_add(n + 1),
                    prev: h,
                    nonce: Block::nonce_of(journal, self.id, self.written + n),
                    pad,
                };
                h = block.digest();
                block
            })
            .collect();
        self.written += count;
        blocks
    }

    /// The read that a call of `kind` on `edge` needs first, if any.
    ///
    /// A write on these edges links to H at the next position: when this
    /// client does not know it, the journal may take the write rightly (its
    /// leader may lead after all) and the chain would break by the
    /// workload's fault. So the client reads the last block first, as a
    /// write does. A write of many writers links to nothing: the journal
    /// gives it its position.
    fn read_before(&self, edge: Edge, kind: Kind) -> Option<Operation> {
        let (first, next) = (self.view.first_seq.0, self.view.next_seq.0);
        let links = match edge {
            Edge::UnsetLeader | Edge::ForeignLeader => {
                !matches!(kind, Kind::SetLeader | Kind::Truncate)
            }
            Edge::HugeRecord => true,
            _ => false,
        };
        (links && !self.many && self.tail.0.0 != next).then(|| Operation::Read {
            from: Seq(next.saturating_sub(1).max(first)),
            max: 1,
        })
    }

    /// A call of `kind` on `edge`: an input that a careful client never
    /// sends. A write on an edge carries blocks that claim the position it
    /// names, so that a journal that takes it by mistake breaks the chain.
    fn odd(&mut self, edge: Edge, kind: Kind) -> Option<Operation> {
        let random = self.ctx.random();
        let (first, next) = (self.view.first_seq.0, self.view.next_seq.0);
        if let Some(read) = self.read_before(edge, kind) {
            return Some(read);
        }
        let leader = self.writer();
        let pad = self.limits.pad();
        Some(match (edge, kind) {
            (Edge::UnsetLeader, Kind::SetLeader) => Operation::SetLeader {
                new: Some(LeaderUuid(0)),
                old: self.view.leader,
            },
            // With one writer, every write links to the chain at the
            // position it names. The journal takes a write under the unset
            // uuid at its own next position while nobody leads, so a client
            // sends one only after it saw a leader.
            (Edge::UnsetLeader, Kind::Write | Kind::Read)
                if !self.many && self.view.leader.is_none() =>
            {
                return None;
            }
            (Edge::UnsetLeader, Kind::Truncate) => Operation::Truncate {
                leader: LeaderUuid(0),
                up_to: Seq(random.random_range(first..next + 1)),
                seen: Seq(next),
            },
            (Edge::UnsetLeader, _) => Operation::Write {
                leader: LeaderUuid(0),
                seq: Seq(next),
                blocks: self.blocks(next, self.tail.1, 1, pad),
            },
            (Edge::ForeignLeader, Kind::SetLeader) => Operation::SetLeader {
                new: Some(self.fresh_leader()),
                old: Some(self.fresh_leader()),
            },
            (Edge::ForeignLeader, Kind::Truncate) => Operation::Truncate {
                leader: self.foreign_leader(),
                up_to: Seq(random.random_range(first..next + 1)),
                seen: Seq(next),
            },
            (Edge::ForeignLeader, _) => Operation::Write {
                leader: self.foreign_leader(),
                seq: Seq(next),
                blocks: self.blocks(next, self.tail.1, 1, pad),
            },
            (Edge::EmptyWrite, _) => Operation::Write {
                leader: leader?,
                seq: Seq(next),
                blocks: Vec::new(),
            },
            (Edge::PastTheEnd | Edge::TakenPosition, _) => self.odd_position(edge, leader?)?,
            (Edge::HugeRecord, _) => {
                // One record one byte above the byte limit. The handle
                // refuses it before it leaves: no byte of it travels.
                let pad = u32::try_from(
                    self.limits
                        .bytes
                        .saturating_add(1)
                        .saturating_sub(Block::SIZE as u64),
                )
                .ok()?;
                Operation::Write {
                    leader: leader?,
                    seq: Seq(next),
                    blocks: self.blocks(next, self.tail.1, 1, pad),
                }
            }
            (Edge::OddRead, _) => {
                let mut choices = vec![next + 1, next.saturating_add(1 << 20), u64::MAX];
                if first > 0 {
                    choices.extend([first - 1, 0, first - 1]);
                }
                Operation::Read {
                    from: Seq(choices[self.turn(edge, choices.len())]),
                    max: random.random_range(1..17),
                }
            }
            (Edge::OddMax, _) => Operation::Read {
                from: Seq(random.random_range(first..next + 1)),
                max: [0, u32::MAX][self.turn(edge, 2)],
            },
            (Edge::OddTruncate, _) => {
                // At or past `next_seq`, every record goes, and no read can
                // return the last block: a writer then learns H at the end
                // from the log of the run, when a write of the last block
                // was acknowledged ([`Registry::digest_at`]).
                let mut choices = vec![next, next + 1, u64::MAX];
                if first > 0 {
                    choices.push(first - 1);
                }
                let up_to = choices[self.turn(edge, choices.len())];
                // The end the client says it saw: its own view, an older
                // one, or past the end (a client that lies; a copy of its
                // call may then trim up to what it named).
                let mut seen = vec![next, next + 1, u64::MAX];
                if first < next {
                    seen.push(first);
                }
                let seen = seen[random.random_range(0..seen.len())];
                Operation::Truncate {
                    leader: leader?,
                    up_to: Seq(up_to),
                    seen: Seq(seen),
                }
            }
            (Edge::OddSetLeader, _) => self.odd_set_leader()?,
        })
    }

    /// A write on [`Edge::PastTheEnd`] or [`Edge::TakenPosition`], under
    /// `leader`.
    fn odd_position(&mut self, edge: Edge, leader: LeaderUuid) -> Option<Operation> {
        let random = self.ctx.random();
        let (first, next) = (self.view.first_seq.0, self.view.next_seq.0);
        let pad = self.limits.pad();
        if self.many {
            // Under the unset uuid, a write that names a position anyway:
            // a journal with no leader takes it at its next position,
            // whatever it names. Under a leader, the journal judges it.
            let mut choices = vec![
                next + 1,
                next.saturating_add(1 << 40),
                u64::MAX,
                next,
                first,
            ];
            if first > 0 {
                choices.extend([first - 1, 0]);
            }
            let at = choices[self.turn(edge, choices.len())];
            return Some(Operation::Write {
                leader,
                seq: Seq(at),
                blocks: self.blocks(0, Digest::EMPTY, 1, pad),
            });
        }
        if edge == Edge::PastTheEnd {
            // The journal is at or past the `next_seq` this client saw,
            // so a write there may be taken: it links to H at its
            // position, from the log of the run, so that the chain
            // stays whole if the journal reached it. A write 2^40
            // records past the end, or at the last position, is past
            // the end for sure.
            let near = next + random.random_range(1..3u64);
            let (at, prev) = match self.turn(edge, 3) {
                0 => (near, self.registry.digest_at(near)?),
                1 => (next.saturating_add(1 << 40), Digest(random.random())),
                _ => (u64::MAX, Digest(random.random())),
            };
            Some(Operation::Write {
                leader,
                seq: Seq(at),
                blocks: self.blocks(at, prev, 1, pad),
            })
        } else {
            // A position below `next_seq`: inside the journal, or below
            // its first record. The blocks are new: they differ from
            // the ones taken there.
            let mut choices = vec![random.random_range(first..next.max(first + 1)), first];
            if first > 0 {
                choices.extend([first - 1, 0]);
            }
            let at = choices[self.turn(edge, choices.len())];
            if at >= next {
                return None;
            }
            Some(Operation::Write {
                leader,
                seq: Seq(at),
                blocks: self.blocks(at, Digest(random.random()), 1, pad),
            })
        }
    }

    /// The uuid that this client writes under. With many writers: the one
    /// it leads under, else the unset uuid. With one: the leader it set or
    /// last saw, if any.
    fn writer(&self) -> Option<LeaderUuid> {
        if self.many {
            Some(self.mine.unwrap_or(LeaderUuid(0)))
        } else {
            self.mine.or(self.view.leader)
        }
    }

    /// A uuid that never led, or one that this client saw replaced: a
    /// deposed writer that writes on.
    fn foreign_leader(&mut self) -> LeaderUuid {
        let replaced = self.replaced(true);
        if replaced.is_empty() || self.ctx.random().random_bool(0.5) {
            self.fresh_leader()
        } else {
            replaced[self.ctx.random().random_range(0..replaced.len())]
        }
    }

    /// The uuids this client saw lead that do not lead now (nor, with
    /// `mine`, the one this client set last).
    fn replaced(&self, mine: bool) -> Vec<LeaderUuid> {
        self.seen
            .iter()
            .copied()
            .filter(|uuid| Some(*uuid) != self.view.leader && !(mine && Some(*uuid) == self.mine))
            .collect()
    }

    /// A `SetLeader` on an edge.
    ///
    /// The last case names as `new` a uuid that this client named or saw
    /// before, and that does not lead now: a uuid that led before wins
    /// again (`docs/knowledge/concepts/writer-fence.md`), and a client that
    /// still writes under it is accepted again.
    fn odd_set_leader(&mut self) -> Option<Operation> {
        Some(match self.turn(Edge::OddSetLeader, 4) {
            0 => Operation::SetLeader {
                new: self.view.leader,
                old: self.view.leader,
            },
            1 => Operation::SetLeader {
                new: Some(self.fresh_leader()),
                old: None,
            },
            2 => {
                let replaced = self.replaced(false);
                let old =
                    *replaced.get(self.ctx.random().random_range(0..replaced.len().max(1)))?;
                Operation::SetLeader {
                    new: Some(self.fresh_leader()),
                    old: Some(old),
                }
            }
            _ => {
                let replaced = self.replaced(false);
                let new =
                    *replaced.get(self.ctx.random().random_range(0..replaced.len().max(1)))?;
                Operation::SetLeader {
                    new: Some(new),
                    old: self.view.leader,
                }
            }
        })
    }

    /// The call of one of many writers whose draw had none: a write. With
    /// one writer, the client takes the journal instead.
    fn fallback(&mut self) -> Option<Operation> {
        self.many.then(|| self.draw_many(Kind::Write)).flatten()
    }

    /// The calls of the faulty phase, until `until`.
    async fn run(&mut self, until: Until, edges: &Edges, retries: bool) {
        let mut unknown: Option<(CallId, Operation)> = None;
        while !until.over(self.ctx) {
            let pause = Duration::from_millis(self.ctx.random().random_range(0..200));
            if self.ctx.time().sleep(pause).await.is_err() {
                return;
            }
            let mut again = false;
            let (call, op) = match unknown.take() {
                Some(retry) if retries && self.ctx.random().random_bool(0.5) => {
                    again = true;
                    assert_sometimes!(true, "journal-sim: a call is sent again");
                    self.registry
                        .record(now_ms(self.ctx), Event::Input("a call sent again"));
                    retry
                }
                given_up => {
                    // The workload never sends that call again: the system
                    // lets go of what it kept for it.
                    if let Some((call, _)) = given_up {
                        self.journal.forget(call);
                    }
                    let op = self
                        .asked()
                        .or_else(|| self.draw(edges))
                        .or_else(|| self.fallback())
                        .unwrap_or_else(|| self.take_over());
                    (self.new_call(), op)
                }
            };
            if self.send(call, &op, again).await == Answer::Unknown {
                unknown = Some((call, op));
            }
        }
    }

    /// The last reads of the quiet tail: the whole journal from its
    /// `first_seq`, each read sent again until it is answered. Each read
    /// asks for a full page under the write limits of the run, the most
    /// that a node returns: a client that reads a journal back reads it in
    /// the largest pages it can. The reads end when they are done, not at a
    /// time; only [`LAST_READS_STALL`] bounds a journal that stops answering.
    async fn read_all(&mut self) -> SimulationResult<()> {
        self.read_up_to(Seq(u64::MAX)).await
    }

    /// Reads the journal from its start as [`Client::read_all`], and stops at `end`
    /// when the journal goes on past it.
    async fn read_up_to(&mut self, end: Seq) -> SimulationResult<()> {
        let mut answered = now_ms(self.ctx);
        let mut from = Seq(0);
        let mut call = self.new_call();
        loop {
            if now_ms(self.ctx) > answered + millis(LAST_READS_STALL) {
                return Err(SimulationError::InvalidState(format!(
                    "liveness: the last reads got no answer for {LAST_READS_STALL:?}: the \
                     blocks from {} to {} are left to read",
                    from.0, self.view.next_seq.0
                )));
            }
            let op = Operation::Read {
                from,
                max: u32::try_from(self.limits.page()).unwrap_or(u32::MAX),
            };
            match self.send(call, &op, false).await {
                Answer::Records { blocks, view, .. } => {
                    answered = now_ms(self.ctx);
                    from = Seq(from.0 + blocks.len() as u64);
                    if from >= view.next_seq.min(end) {
                        return Ok(());
                    }
                }
                Answer::Truncated(view) => {
                    answered = now_ms(self.ctx);
                    from = view.first_seq;
                }
                Answer::Unknown => {
                    // The same read again, under the same call id.
                    let _ = self.ctx.time().sleep(PAUSE).await;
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

/// The size of a write of the quiet tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Size {
    /// The size that the client draws.
    Drawn,
    /// One block.
    OneBlock,
}

impl Size {
    /// `op`, with one block at most when that is the size.
    fn cut(self, mut op: Operation) -> Operation {
        if self == Self::OneBlock
            && let Operation::Write { blocks, .. } = &mut op
        {
            blocks.truncate(1);
        }
        op
    }
}

impl Client<'_> {
    /// The last write of the quiet tail: one write, under a leader that
    /// this client sets if it knows none, sent again until it is
    /// acknowledged. With many writers, this client first releases the
    /// journal from a leader that the run left, the write goes under the
    /// unset uuid, and a write sent again is the same request of the client
    /// table. A settled journal still takes writes.
    async fn write_once(&mut self, end: u64, size: Size) -> SimulationResult<()> {
        // An ordinary write: the tail takes no edge.
        let plain = Edges {
            on: Vec::new(),
            rate: 0.0,
            weights: vec![(Kind::Write, 1)],
        };
        let mut unknown: Option<(CallId, Operation)> = None;
        loop {
            if now_ms(self.ctx) > end {
                return Err(SimulationError::InvalidState(format!(
                    "liveness: no write was acknowledged before the end of the quiet tail \
                     ({QUIET_FOR:?})"
                )));
            }
            let (first, next) = (self.view.first_seq.0, self.view.next_seq.0);
            if !self.many
                && first == next
                && next > 0
                && self.tail.0.0 != next
                && let Some(h) = self
                    .registry
                    .digest_at(next)
                    .or_else(|| self.registry.sent_digest_at(next))
            {
                // A truncate let every record go, and no write of the last
                // block was acknowledged: no read and no log of the run
                // knows `H` at the end. The tail links to the last block
                // sent there, so that one more write can still prove that
                // the journal takes writes.
                self.tail = (Seq(next), h);
            }
            let again = unknown.is_some();
            let (call, op) = unknown.take().unwrap_or_else(|| {
                let open = self.many.then(|| self.release_other()).flatten();
                let op = match open.or_else(|| self.draw(&plain)) {
                    Some(op) => size.cut(op),
                    None => self.take_over(),
                };
                (self.new_call(), op)
            });
            match self.send(call, &op, again).await {
                Answer::Unknown => {
                    unknown = Some((call, op));
                    let _ = self.ctx.time().sleep(PAUSE).await;
                }
                Answer::Written { .. } | Answer::Duplicate { .. } => return Ok(()),
                _ => {}
            }
        }
    }
}

/// The swarm ids of the two changes of the operator, after the kinds of
/// call ([`Kind::ALL`]).
const RECONFIGURE: u8 = 4;
const HAND_OVER: u8 = 6;

/// The swarm id of the restarts of a controller task.
const CONTROLLER_RESTART: u8 = 5;

/// The swarm id of the wipes of a disk.
const WIPE: u8 = 7;

/// The swarm id of the crowd ([`crowd`]).
const CROWD: u8 = 8;

/// The swarm id of the loss of a helper.
const HELPER_LOSS: u8 = 9;

/// The first id of the clients of the crowd, above every other client.
const FIRST_OF_CROWD: u32 = 1_000;

/// Does this seed wipe disks at `level`? From [`Level::Wipe`] on, the swarm
/// of each seed decides. A system reads it to run its controller, and to
/// tell moonpool which wipes it survives.
#[must_use]
pub fn wipes_on(level: Level) -> bool {
    level >= Level::Wipe && swarm_op_enabled(WIPE)
}

/// Does the operator of this seed move the journal at `level`? Every seed
/// of [`Level::Reboot`] moves, so that the attrition, which strikes the
/// replicas of a moving shard more often (`level::AIM`), finds a move in
/// flight in as many seeds as it can. The levels above keep the swarm's
/// choice, and with it the seeds that reboot and never move, and the seeds
/// that wipe and never move (the controller alone moves the journal off a
/// wiped node). A system reads it to draw a spare node for the moves.
#[must_use]
pub fn moves_on(level: Level) -> bool {
    level == Level::Reboot || swarm_op_enabled(RECONFIGURE)
}

/// Does this seed restart its controller tasks at `level`, apart from the
/// restarts of their processes? From [`Level::Reboot`] on, the swarm of
/// each seed decides. A controller task keeps its memory only while it
/// runs, so a restart is the loss of everything that it learned.
#[must_use]
pub fn controller_restarts_on(level: Level) -> bool {
    level >= Level::Reboot && swarm_op_enabled(CONTROLLER_RESTART)
}

/// Does this seed lose batchers, unbatchers and proxy leaders for good at
/// `level`? From [`Level::Reboot`] on, the swarm of each seed decides. Such a
/// task keeps nothing, so the system starts another one in its place.
#[must_use]
pub fn helpers_lost_on(level: Level) -> bool {
    level >= Level::Reboot && swarm_op_enabled(HELPER_LOSS)
}

/// The operator: it changes the members of the journal while the clients
/// write.
///
/// Each round, it reads the configuration in force from the leader. Then,
/// when no move is under way, it moves the journal onto a new configuration
/// drawn from the pool, of a size of `System::move_sizes` (3 or 5 nodes, or
/// the size of the grid); or, when no handover runs, it hands the
/// matchmaker set over to 3 or 5 matchmakers drawn from the matchmaker
/// pool. It follows the rules of an operator of Matchmaker Paxos:
///
/// - a move names the configuration that it replaces (a compare-and-set),
///   so a repeated move is refused; a deposed leader that does not know it
///   yet can still start a late one;
/// - it never names a node that retired or that a matchmaker holds
///   retired: the journal never books such an id again. A node that left
///   is a spare again (departure M3), and the operator may name it or
///   retire it;
/// - a handover names the generation of the set that it replaces (a
///   compare-and-set), so a repeated handover is refused;
/// - it never names a node whose store refused on damage
///   ([`Event::Damaged`]): an operator knows that such a machine is broken,
///   and the journal controller replaces it. The same holds for a
///   matchmaker that lost its store ([`Event::MatchmakerLost`]), and a
///   handover never names a matchmaker whose store a fault took, also
///   before the store reads the damage ([`System::may_hand_over`]).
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
    /// What it read last, and what it asked: the input classes of its
    /// changes are judged from it.
    belief: inputs::OperatorBelief,
    /// The odd changes that this seed turns on, and how often.
    edges: ChangeEdges,
    /// The odd changes that it made.
    taken: BTreeSet<ChangeEdge>,
    /// The nodes that it asked to retire ([`ChangeEdge::RetireSpare`]): it
    /// asks each one again at each round until it retires, since a restart
    /// forgets the check of a node.
    retiring: BTreeSet<TaskId>,
    /// What the operator learned from the events of the run so far.
    seen: std::sync::Mutex<Seen>,
}

/// What the operator learned from the events of the run, read once each
/// with a cursor: it asks at each turn, and a run has many events.
#[derive(Default)]
struct Seen {
    /// The index of the next event to read.
    cursor: usize,
    /// The matchmakers that lost their store ([`Event::MatchmakerLost`]).
    lost_matchmakers: BTreeSet<TaskId>,
    /// The nodes that a matchmaker reported it holds retired.
    held_retired: BTreeSet<TaskId>,
    /// Whether each node's last report says, as a spare, that its store is
    /// whole ([`crate::event::NodeReport::is_whole_spare`]).
    whole: BTreeMap<AcceptorId, bool>,
    /// The nodes whose store refused on damage or whose disk was wiped.
    lost_nodes: BTreeSet<TaskId>,
}

impl Seen {
    /// Learns from `event`.
    fn learn(&mut self, event: &Event) {
        let task = |id: u64| u16::try_from(id).ok().map(TaskId);
        match event {
            Event::MatchmakerLost { matchmaker } => {
                self.lost_matchmakers.extend(task(matchmaker.0));
            }
            Event::MatchmakerReport { report, .. } => {
                self.held_retired
                    .extend(report.retired.iter().filter_map(|node| task(node.0)));
            }
            Event::NodeReport { acceptor, report } => {
                self.whole
                    .insert(*acceptor, report.is_whole_spare(*acceptor));
            }
            Event::Damaged { acceptor } | Event::Wiped { acceptor } => {
                self.lost_nodes.extend(task(acceptor.0));
            }
            _ => {}
        }
    }
}

/// The configuration in force, as the operator read it in one round.
struct Read<'a> {
    since: ConfigTag,
    members: &'a [TaskId],
    pool: &'a [TaskId],
    moving: bool,
    generation: u64,
    matchmakers: &'a [TaskId],
    matchmaker_pool: &'a [TaskId],
}

/// A change that a careful operator never makes, or makes rarely.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ChangeEdge {
    /// A move from a tag below the one it read.
    StaleSince,
    /// A move from a tag that no configuration has.
    ForgedSince,
    /// A move onto the members in force.
    Unchanged,
    /// A move that names a node outside the pool.
    OutsidePool,
    /// A move onto no member.
    EmptySet,
    /// A move that names a node twice.
    RepeatedId,
    /// A move onto one, two or four nodes.
    OddSize,
    /// A move while a move runs.
    WhileMoving,
    /// A retirement of a member of the configuration in force.
    RetireMember,
    /// A retirement of a node that retired.
    RetireAgain,
    /// A retirement of a node outside the pool: the handle refuses it
    /// "unknown member" before it leaves.
    RetireOutside,
    /// A move that names a node that answered that it retired: a leader
    /// that heard the retirement refuses it, and every matchmaker refuses
    /// its campaign, so it never takes effect.
    NamesRetired,
    /// A retirement of a spare (a node outside the configuration in force,
    /// one that left or one that never served): an operator takes its
    /// machine out of the journal. A node that left is a spare again
    /// (departure M3), so only an operator retires it while its machine is
    /// free. A careful operator does so only while no member is lost and
    /// another spare stays.
    RetireSpare,
    /// A handover: from a stale generation (0), from a forged one (1),
    /// onto the set in force (2), with a matchmaker outside the pool (3),
    /// onto no matchmaker (4), with a repeated matchmaker (5), while a
    /// handover runs (6), onto one matchmaker (7), or onto two or four
    /// (8).
    HandOver(u8),
}

/// The odd changes of a seed: each is on with odds of three in four, and
/// the operator takes one on a share of its rounds drawn per seed.
struct ChangeEdges {
    on: Vec<ChangeEdge>,
    rate: f64,
}

impl ChangeEdges {
    fn draw(random: &impl RandomProvider, moves: bool, hand_over: bool) -> Self {
        let mut all = Vec::new();
        if moves {
            all.extend([
                ChangeEdge::StaleSince,
                ChangeEdge::ForgedSince,
                ChangeEdge::Unchanged,
                ChangeEdge::OutsidePool,
                ChangeEdge::EmptySet,
                ChangeEdge::RepeatedId,
                ChangeEdge::OddSize,
                ChangeEdge::WhileMoving,
            ]);
        }
        all.extend([
            ChangeEdge::RetireMember,
            ChangeEdge::RetireAgain,
            ChangeEdge::RetireOutside,
            ChangeEdge::RetireSpare,
        ]);
        if moves {
            all.push(ChangeEdge::NamesRetired);
        }
        if hand_over {
            all.extend((0..9).map(ChangeEdge::HandOver));
        }
        let on = all
            .into_iter()
            .filter(|_| random.random_bool(0.75))
            .collect();
        let rate = [0.1, 0.25, 0.5][random.random_range(0..3usize)];
        Self { on, rate }
    }

    /// The odd change of this round, if the draw takes one: among the
    /// edges that apply to what the operator knows (a node that retired, a
    /// set after a handover). An edge not `taken` yet comes first, on half
    /// of the rounds, so that a seed takes each edge it turns on early. An
    /// edge is taken only once its change leaves, so an edge whose guard
    /// the faults keep closed stays new. A spare to retire comes first
    /// among the new edges while one `spare_fits`.
    fn pick(
        &self,
        random: &impl RandomProvider,
        retired: bool,
        handed_over: bool,
        spare_fits: bool,
        taken: &BTreeSet<ChangeEdge>,
    ) -> Option<ChangeEdge> {
        let fit: Vec<ChangeEdge> = self
            .on
            .iter()
            .copied()
            .filter(|edge| match edge {
                ChangeEdge::RetireAgain | ChangeEdge::NamesRetired => retired,
                ChangeEdge::HandOver(0) => handed_over,
                _ => true,
            })
            .collect();
        let new: Vec<ChangeEdge> = fit
            .iter()
            .copied()
            .filter(|edge| !taken.contains(edge))
            .collect();
        if !new.is_empty() && random.random_bool(0.5) {
            // A spare to retire comes first while one fits: the faults of
            // the top level take the spares early in the run, and an
            // operator retires a spare only while another stays.
            if spare_fits && new.contains(&ChangeEdge::RetireSpare) {
                return Some(ChangeEdge::RetireSpare);
            }
            // A move that names a retired node comes next: a node retires
            // late in a run, and few edges stay after its answer.
            if new.contains(&ChangeEdge::NamesRetired) {
                return Some(ChangeEdge::NamesRetired);
            }
            return Some(new[random.random_range(0..new.len())]);
        }
        if fit.is_empty() || !random.random_bool(self.rate) {
            return None;
        }
        Some(fit[random.random_range(0..fit.len())])
    }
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
        let moves = moves_on(level);
        let hand_over = swarm_op_enabled(HAND_OVER);
        (moves || hand_over).then_some(Operator {
            ctx,
            registry,
            journal,
            moves,
            hand_over,
            generation: 0,
            system,
            belief: inputs::OperatorBelief::default(),
            retiring: BTreeSet::new(),
            edges: ChangeEdges::draw(ctx.random(), moves, hand_over),
            taken: BTreeSet::new(),
            seen: std::sync::Mutex::default(),
        })
    }

    async fn send(&mut self, change: Change) -> ChangeAnswer {
        for class in inputs::of_change(&change, &self.belief) {
            self.registry.record(now_ms(self.ctx), Event::Input(class));
        }
        let answer = self.journal.change(&change).await;
        match (&change, &answer) {
            (
                Change::Members,
                ChangeAnswer::Members {
                    since,
                    members,
                    pool,
                    moving,
                    generation,
                    matchmakers,
                    matchmaker_pool,
                },
            ) => {
                let belief = &mut self.belief;
                belief.since = *since;
                belief.members.clone_from(members);
                belief.pool.clone_from(pool);
                belief.moving = *moving;
                belief.generation = *generation;
                belief.matchmakers.clone_from(matchmakers);
                belief.matchmaker_pool.clone_from(matchmaker_pool);
                belief.handing_over = false;
                let retired = self.system.retired(self.ctx);
                belief.retired.extend(retired.iter().copied());
                // A node that retired needs no ask any more, and a member
                // cannot retire: the operator stops asking, and a move may
                // name the member again. The nodes that are gone come after,
                // so that the operator's belief and its draws agree.
                self.retiring
                    .retain(|node| !retired.contains(node) && !members.contains(node));
                let free = self.free(pool);
                self.belief.gone = pool
                    .iter()
                    .filter(|id| !free.contains(id))
                    .copied()
                    .collect();
            }
            (Change::Reconfigure { .. }, ChangeAnswer::Started(_)) => self.belief.moving = true,
            (Change::HandOver { .. }, ChangeAnswer::HandingOver(_)) => {
                self.belief.handing_over = true;
            }
            (Change::Retire(node), ChangeAnswer::Retired) => {
                self.belief.retired.insert(*node);
            }
            _ => {}
        }
        self.registry.record(
            now_ms(self.ctx),
            Event::Change {
                change,
                answer: answer.clone(),
            },
        );
        answer
    }

    /// The changes of the faulty phase, until `until` is over.
    async fn run(&mut self, until: Until) {
        while !until.over(self.ctx) {
            let pause = Duration::from_millis(self.ctx.random().random_range(0..400));
            if self.ctx.time().sleep(pause).await.is_err() {
                return;
            }
            // The operator rests in a quiet gap, as in the quiet tail: the
            // journal settles there.
            if !in_chaos() {
                continue;
            }
            let ChangeAnswer::Members {
                since,
                members,
                pool,
                moving,
                generation,
                matchmakers,
                matchmaker_pool,
            } = self.send(Change::Members).await
            else {
                continue;
            };
            for node in self.retiring.clone() {
                self.send(Change::Retire(node)).await;
            }
            if generation > self.generation {
                assert_sometimes!(true, "journal-sim: the matchmakers handed over");
                self.generation = generation;
            }
            let hand_over = self.hand_over && (!self.moves || self.ctx.random().random_bool(0.3));
            let read = Read {
                since,
                members: &members,
                pool: &pool,
                moving,
                generation,
                matchmakers: &matchmakers,
                matchmaker_pool: &matchmaker_pool,
            };
            let spare_fits = !self.retirable_spares(&read).is_empty();
            if let Some(edge) = self.edges.pick(
                self.ctx.random(),
                !self.belief.retired.is_empty(),
                generation > 0,
                spare_fits,
                &self.taken,
            ) {
                if self.odd(edge, &read).await {
                    self.taken.insert(edge);
                }
            } else if hand_over {
                self.hand_over(generation, &matchmakers, &matchmaker_pool)
                    .await;
            } else if self.moves && !moving {
                self.move_to_new(since, &members, &pool).await;
            }
        }
    }

    /// A change on `edge`: a change that a careful operator never makes,
    /// or makes rarely. It keeps the rules of an operator: it never names a
    /// node that left ([`Self::free`]). False when the read gives the edge
    /// no fit change (for example, no two spares to retire one of): the
    /// edge stays not taken, and the seed tries it again on a later round.
    /// An edge of two changes (a second move or handover while the first
    /// runs) is true only when its second change leaves.
    async fn odd(&mut self, edge: ChangeEdge, read: &Read<'_>) -> bool {
        let random = self.ctx.random();
        let free = self.free(read.pool);
        let joinable = self.joinable(read.pool, read.members);
        let outside = |pool: &[TaskId]| TaskId(pool.iter().map(|id| id.0).max().unwrap_or(0) + 1);
        match edge {
            ChangeEdge::StaleSince | ChangeEdge::ForgedSince => {
                let since = if edge == ChangeEdge::ForgedSince {
                    ConfigTag(u64::MAX, 0, 0)
                } else if read.since.0 > 0 {
                    ConfigTag(read.since.0 - 1, read.since.1, 0)
                } else {
                    return false;
                };
                let members = self.draw(&free, &self.system.move_sizes(self.ctx));
                self.refused_move(since, members).await;
            }
            ChangeEdge::Unchanged => {
                // Bound to the tag it read: if the configuration moved
                // since, the move is refused and names no node that is
                // gone. A member that is gone (lost its disk, retired: not
                // in `free`) is never named, so a configuration with one is
                // not sent.
                if read.members.iter().any(|id| !free.contains(id)) {
                    return false;
                }
                self.refused_move(read.since, read.members.to_vec()).await;
            }
            ChangeEdge::OutsidePool => {
                let mut members = self.draw(&free, &[2, 4]);
                members.push(outside(read.pool));
                self.refused_move(read.since, members).await;
            }
            ChangeEdge::EmptySet => {
                self.refused_move(read.since, Vec::new()).await;
            }
            ChangeEdge::RepeatedId => {
                let mut members = self.draw(&joinable, &[2, 3, 4]);
                if let Some(&id) = members.first() {
                    members.push(id);
                }
                return self.start_move(read.since, members).await.is_some();
            }
            ChangeEdge::OddSize => {
                let members = self.draw(&joinable, &[1, 2, 4]);
                return self.start_move(read.since, members).await.is_some();
            }
            ChangeEdge::WhileMoving => {
                // A move, then at once a second one from the same read: the
                // first one runs, as the operator knows from its answer.
                let sizes = self.system.move_sizes(self.ctx);
                let members = self.draw(&joinable, &sizes);
                if !read.moving
                    && !matches!(
                        self.start_move(read.since, members).await,
                        Some(ChangeAnswer::Started(_))
                    )
                {
                    return false;
                }
                let members = self.draw(&joinable, &sizes);
                return self.start_move(read.since, members).await.is_some();
            }
            ChangeEdge::RetireMember => {
                // A member answers that it waits: a member never retires.
                if read.members.is_empty() {
                    return false;
                }
                let node = read.members[random.random_range(0..read.members.len())];
                self.send(Change::Retire(node)).await;
            }
            ChangeEdge::RetireAgain => {
                // A node that retired never runs again: no answer comes.
                let Some(node) = self.a_retired() else {
                    return false;
                };
                self.send(Change::Retire(node)).await;
            }
            ChangeEdge::RetireOutside => {
                self.send(Change::Retire(outside(read.pool))).await;
            }
            ChangeEdge::NamesRetired => {
                let Some(members) = self.names_retired(&joinable) else {
                    return false;
                };
                return self.start_move(read.since, members).await.is_some();
            }
            ChangeEdge::RetireSpare => {
                // The node waits for the matchmakers' check, then retires;
                // a matchmaker that holds it retired keeps it out of every
                // later configuration. A careful operator keeps a spare
                // for a member that loses its store: it retires one only
                // while no member is lost and another spare stays (a
                // decided wipe counts, [`System::may_book`]). The node
                // pool of the fault engine drops the spare from the call
                // on, before the call leaves (`Handle::retire`).
                let spares = self.retirable_spares(read);
                if spares.is_empty() {
                    return false;
                }
                let node = spares[random.random_range(0..spares.len())];
                assert_sometimes!(true, "journal-sim: the operator retires a spare");
                self.registry.record(
                    now_ms(self.ctx),
                    Event::Decommissioned {
                        acceptor: AcceptorId(u64::from(node.0)),
                    },
                );
                self.retiring.insert(node);
                self.send(Change::Retire(node)).await;
            }
            ChangeEdge::HandOver(case) => return self.odd_hand_over(case, read).await,
        }
        true
    }

    /// A handover on case `case` of [`ChangeEdge::HandOver`]: a stale or
    /// forged generation, the set in force, a set with a matchmaker outside
    /// the pool, an empty set, a repeated id, a second handover at once, or
    /// a set of an odd or even size. False when the read gives the case no
    /// fit handover; case 6 is true only when its second handover leaves.
    async fn odd_hand_over(&mut self, case: u8, read: &Read<'_>) -> bool {
        let pool = read.matchmaker_pool;
        let free = self.free_matchmakers(pool);
        let (generation, matchmakers) = match case {
            0 if read.generation == 0 => return false,
            0 => (read.generation - 1, self.draw(&free, &[3])),
            1 => (u64::MAX, self.draw(&free, &[3])),
            2 => (read.generation, read.matchmakers.to_vec()),
            3 => {
                let mut set = self.draw(&free, &[2]);
                set.push(TaskId(pool.iter().map(|id| id.0).max().unwrap_or(0) + 1));
                (read.generation, set)
            }
            4 => (read.generation, Vec::new()),
            6 => {
                // A handover, then at once a second one: the first
                // one runs, as the operator knows from its answer.
                let first = self.draw(&free, &[3, 5]);
                if !matches!(
                    self.send_hand_over(read.generation, first).await,
                    Some(ChangeAnswer::HandingOver(_))
                ) {
                    return false;
                }
                (read.generation, self.draw(&free, &[3, 5]))
            }
            5 => {
                let mut set = self.draw(&free, &[2, 3]);
                if let Some(&id) = set.first() {
                    set.push(id);
                }
                (read.generation, set)
            }
            7 => (read.generation, self.draw(&free, &[1])),
            _ => (read.generation, self.draw(&free, &[2, 4])),
        };
        self.send_hand_over(generation, matchmakers).await.is_some()
    }

    /// Sends a handover of the set of `generation` to `matchmakers`, if the
    /// system lets the operator name them ([`System::may_hand_over`]: no
    /// lost matchmaker). The answer, or `None` when it sent nothing.
    async fn send_hand_over(
        &mut self,
        generation: u64,
        matchmakers: Vec<TaskId>,
    ) -> Option<ChangeAnswer> {
        if !self.system.may_hand_over(self.ctx, &matchmakers) {
            assert_sometimes!(true, "journal-sim: the operator names no lost matchmaker");
            return None;
        }
        Some(
            self.send(Change::HandOver {
                generation,
                matchmakers,
            })
            .await,
        )
    }

    /// The matchmakers of `pool` that a handover may name: every one that
    /// did not lose its store ([`Event::MatchmakerLost`]). An operator
    /// knows that such a machine lost its disk.
    fn free_matchmakers(&self, pool: &[TaskId]) -> Vec<TaskId> {
        let seen = self.seen();
        pool.iter()
            .filter(|id| !seen.lost_matchmakers.contains(id))
            .copied()
            .collect()
    }

    /// Sends a move that the journal must refuse (a stale or forged tag,
    /// the configuration in force, a node outside the pool, no node): it
    /// books nothing, since it never runs.
    async fn refused_move(&mut self, since: ConfigTag, members: Vec<TaskId>) {
        self.send(Change::Reconfigure { since, members }).await;
    }

    /// Two or four of `joinable` and one node that answered that it
    /// retired, if the operator knows such a node and enough joinable
    /// nodes.
    fn names_retired(&self, joinable: &[TaskId]) -> Option<Vec<TaskId>> {
        let node = self.a_retired()?;
        let mut members = self.draw(joinable, &[2, 4]);
        if members.is_empty() {
            return None;
        }
        members.push(node);
        Some(members)
    }

    /// A node that answered that it retired, drawn at random, if any.
    fn a_retired(&self) -> Option<TaskId> {
        let retired: Vec<TaskId> = self.belief.retired.iter().copied().collect();
        if retired.is_empty() {
            return None;
        }
        Some(retired[self.ctx.random().random_range(0..retired.len())])
    }

    /// The spares that a careful operator may retire now: none while a
    /// member is lost or while fewer than two spares stay ([`System::may_book`]
    /// counts a decided wipe).
    fn retirable_spares(&self, read: &Read<'_>) -> Vec<TaskId> {
        if !self.system.may_book(self.ctx, read.members) {
            return Vec::new();
        }
        let spares: Vec<TaskId> = self
            .free(read.pool)
            .into_iter()
            .filter(|id| !read.members.contains(id) && self.system.may_book(self.ctx, &[*id]))
            .collect();
        if spares.len() < 2 {
            return Vec::new();
        }
        spares
    }

    /// Sends a move onto `members` from the configuration bound to
    /// `since`, if the system lets the operator book them
    /// ([`System::may_book`]: no lost node). The answer, or `None` when it
    /// sent nothing.
    async fn start_move(&mut self, since: ConfigTag, members: Vec<TaskId>) -> Option<ChangeAnswer> {
        if !self.system.may_book(self.ctx, &members) {
            assert_sometimes!(true, "journal-sim: the operator names no lost node");
            return None;
        }
        Some(self.send(Change::Reconfigure { since, members }).await)
    }

    /// Moves the journal onto a new configuration drawn from the pool, with no
    /// node that left: a member keeps its place or goes, and a node that
    /// left is never booked again, so the controller may retire it at any
    /// time without a move that names it. A node left when a configuration
    /// that the operator read named it, or it sent a vote, and it is not a
    /// member now. A node of the first configuration may have sent no vote
    /// yet, so the vote alone does not say it.
    async fn move_to_new(&mut self, since: ConfigTag, members: &[TaskId], pool: &[TaskId]) {
        let free = self.joinable(pool, members);
        let chosen = self.draw(&free, &self.system.move_sizes(self.ctx));
        if chosen.is_empty() || chosen == members {
            return;
        }
        assert_sometimes!(true, "journal-sim: the operator moves the journal");
        self.start_move(since, chosen).await;
    }

    /// The nodes of `pool` that a move may name: every node that did not
    /// retire, that it did not ask to retire, that no matchmaker reported
    /// it holds retired, whose disk was
    /// not wiped and whose store did not refuse on damage. A node that left
    /// is a spare again (departure M3). A wiped node never runs again under
    /// its id, and an operator knows that its machine lost its disk. A node
    /// that one matchmaker holds retired is no spare (#1711): a move that
    /// names it can become effective only at the other matchmakers, so
    /// every campaign on that configuration counts on one matchmaker fewer
    /// until a handover drops the record.
    fn free(&self, pool: &[TaskId]) -> Vec<TaskId> {
        let mut retired = self.system.retired(self.ctx);
        retired.extend(self.held_retired());
        let lost = self.lost_nodes();
        pool.iter()
            .filter(|id| !retired.contains(id) && !lost.contains(id))
            .filter(|id| !self.retiring.contains(id))
            .copied()
            .collect()
    }

    /// Hands the matchmaker set of `generation` over to 3 or 5 matchmakers
    /// drawn from the matchmaker pool, none of them lost.
    async fn hand_over(&mut self, generation: u64, matchmakers: &[TaskId], pool: &[TaskId]) {
        let free = self.free_matchmakers(pool);
        let chosen = self.draw(&free, &[3, 5]);
        if chosen.is_empty() || chosen == matchmakers {
            return;
        }
        assert_sometimes!(true, "journal-sim: the operator hands the matchmakers over");
        self.send_hand_over(generation, chosen).await;
    }

    /// The nodes that a matchmaker reported it holds retired, in any
    /// report of the run: the record is durable and crosses a handover.
    fn held_retired(&self) -> BTreeSet<TaskId> {
        self.seen().held_retired.clone()
    }

    /// The nodes of [`Self::free`] that a move that starts may name: the
    /// members of `members`, and each other node whose last report says
    /// as a spare that its store is whole (departure M12). Rot that struck a node
    /// while it was out stays unread until its scrub ends a pass. A move
    /// that the leader refuses names no node that joins, so it draws from
    /// [`Self::free`].
    fn joinable(&self, pool: &[TaskId], members: &[TaskId]) -> Vec<TaskId> {
        let whole = self.whole_spares();
        self.free(pool)
            .into_iter()
            .filter(|id| members.contains(id) || whole.contains(id))
            .collect()
    }

    /// The nodes whose last report says as a spare that their store is whole: a scrub
    /// read all of it, and the node repaired each record that its store
    /// handed over as faulty. A move names only such a node (departure
    /// M12): rot that struck a node out of every configuration stays unread
    /// until its scrub ends a pass.
    fn whole_spares(&self) -> BTreeSet<TaskId> {
        self.seen()
            .whole
            .iter()
            .filter(|(_, spare)| **spare)
            .filter_map(|(acceptor, _)| u16::try_from(acceptor.0).ok().map(TaskId))
            .collect()
    }

    /// The nodes whose store refused on damage or whose disk was wiped in
    /// this run: neither runs again under its id.
    fn lost_nodes(&self) -> BTreeSet<TaskId> {
        self.seen().lost_nodes.clone()
    }

    /// What the operator learned from the events of the run, after it read
    /// the events that are new since it last asked.
    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        let mut seen = self
            .seen
            .lock()
            .expect("the operator's lock: a prior task panicked");
        let cursor = seen.cursor;
        self.registry.read(cursor, |events| {
            for event in events {
                seen.learn(&event.event);
            }
            seen.cursor += events.len();
        });
        seen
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

/// The crowd ([module docs](self)): at a random moment of the faulty phase,
/// 100 to 250 clients each read the journal and then truncate it at its
/// first position, all at once. Such a call lets no record go, and the
/// client table gets a row for each one that runs (about 40 bytes), on a
/// journal with one writer or many.
async fn crowd(
    ctx: &SimContext,
    registry: &Registry,
    journal: &dyn JournalClient,
    calls: &AtomicU64,
    writers: Writers,
) {
    let wait = Duration::from_millis(ctx.random().random_range(1_000..15_000u64));
    if ctx.time().sleep(wait).await.is_err() {
        return;
    }
    let member = |n: u32| {
        let id = ClientId(FIRST_OF_CROWD + n);
        Client::new(id, ctx, registry, journal, calls, writers)
    };
    let mut first = member(0);
    let look = Operation::Read {
        from: Seq(0),
        max: 1,
    };
    first.send(first.new_call(), &look, false).await;
    let view = first.view;
    let size = ctx.random().random_range(100..251u32);
    futures::future::join_all((1..=size).map(|n| {
        let mut client = member(n);
        client.view = view;
        let look = look.clone();
        async move {
            client.send(client.new_call(), &look, false).await;
            let op = Operation::Truncate {
                leader: view.leader.unwrap_or(LeaderUuid(0)),
                up_to: view.first_seq,
                seen: view.next_seq,
            };
            client.send(client.new_call(), &op, false).await;
        }
    }))
    .await;
}

#[async_trait]
impl Workload for JournalWorkload {
    fn name(&self) -> &'static str {
        "journal workload"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let runs = self
            .journals
            .iter()
            .map(|system| drive(ctx, system.as_ref(), self.level, self.in_waves, &self.tally));
        let ran = futures::future::try_join_all(runs).await;
        if self.in_waves {
            self.tails = Some(match ran {
                Ok(_) => self.tails(ctx).await,
                // A gap failed and the run is red with its error. moonpool
                // stops the processes before `check()`, so no tail runs:
                // the judges read the streams as the gap left them.
                Err(_) => self.unended(ctx),
            });
        }
        ran.map(drop)
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let (ended, streams) = match self.tails.take() {
            Some(tails) => tails,
            None => self.tails(ctx).await,
        };
        let mut unended = Vec::new();
        for (system, ended) in self.journals.iter().zip(ended) {
            if let Err(error) = ended {
                unended.push(format!("journal {}: {error}", system.journal().0));
            }
        }
        for events in streams.values() {
            self.tally.add(events);
        }
        // Each journal of the run has a quiet tail and judges: one that this
        // workload does not drive would pass with nobody looking.
        for (journal, registry) in Registry::all(ctx.state()) {
            if !streams.contains_key(&journal) && !registry.is_empty() {
                unended.push(format!("journal {}: no workload judges it", journal.0));
            }
        }
        self.tally
            .add_shards(&ctx.shards().counts(), &ctx.shards().reports());
        self.tally.add_disk_losses(&disk_losses_with_tasks(ctx));
        // The judges run also when the last reads fail: a liveness error
        // must not hide a safety red.
        let mut red = judge::reds_of_run(&streams);
        red.extend(unended);
        if red.is_empty() {
            Ok(())
        } else {
            Err(SimulationError::InvalidState(red.join("; ")))
        }
    }
}

/// Drives the journal of `system` while the faults run: its clients and its
/// operator, until [`RUN_FOR`] is over, or in waves until the last window
/// ends, with the judge of the quiet tail in each gap ([`gaps`]).
async fn drive(
    ctx: &SimContext,
    system: &dyn System,
    level: Level,
    in_waves: bool,
    tally: &Tally,
) -> SimulationResult<()> {
    let registry = Registry::of(ctx.state(), system.journal());
    record_drawn(ctx, system);
    let writers = system.writers(ctx);
    let connection = system.connect(ctx).await?;
    let calls = AtomicU64::new(0);
    let edges = Edges::draw(ctx.random(), &Kind::enabled());
    let count = ctx.random().random_range(1..4u32);
    let until = if in_waves {
        Until::LastWindow
    } else {
        Until::At(now_ms(ctx) + millis(RUN_FOR))
    };
    let retries = level.retries();
    let clients = (0..count).map(|id| {
        let edges = edges.clone();
        let mut client = Client::new(
            ClientId(id),
            ctx,
            &registry,
            connection.client.as_ref(),
            &calls,
            writers,
        );
        async move { client.run(until, &edges, retries).await }
    });
    let operator = async {
        if let Some(mut operator) =
            Operator::enabled(ctx, &registry, connection.client.as_ref(), system, level)
        {
            operator.run(until).await;
        }
    };
    let crowd = async {
        if swarm_op_enabled(CROWD) {
            crowd(ctx, &registry, connection.client.as_ref(), &calls, writers).await;
        }
    };
    // A quiet gap that does not settle ends the run at once: the windows
    // after it would only strike a journal that is already red.
    let gaps = async {
        if in_waves {
            let journal = connection.client.as_ref();
            gaps(ctx, &registry, system, journal, &calls, tally).await?;
        }
        futures::future::pending::<SimulationResult<()>>().await
    };
    let clients = futures::future::join3(futures::future::join_all(clients), operator, crowd);
    moonpool_sim::select! {
        () = connection.driver => Err(SimulationError::IoError(
            "the network runtime of the client stopped".into(),
        )),
        red = gaps => red,
        (_, (), ()) = clients => {
            ctx.state().publish(&journal_key(CALLS, system.journal()), calls.load(Ordering::Relaxed));
            Ok(())
        },
    }
}

/// The quiet tail of the journal of `system`: it waits until the journal
/// settled, writes, and reads the whole journal back.
///
/// # Errors
///
/// The journal did not settle or did not answer in time.
async fn tail(
    ctx: &SimContext,
    system: &dyn System,
    gate: &Gate,
    tally: &Tally,
) -> SimulationResult<()> {
    let ended = settle_and_read(ctx, system, gate, tally).await;
    if ended.is_err() {
        gate.failed(system.journal());
    }
    ended
}

/// The work of [`tail`].
async fn settle_and_read(
    ctx: &SimContext,
    system: &dyn System,
    gate: &Gate,
    tally: &Tally,
) -> SimulationResult<()> {
    let registry = Registry::of(ctx.state(), system.journal());
    record_quiet(ctx, system);
    let connection = system.connect(ctx).await?;
    let calls = AtomicU64::new(
        ctx.state()
            .get::<u64>(&journal_key(CALLS, system.journal()))
            .unwrap_or(1 << 32),
    );
    let end = now_ms(ctx) + millis(QUIET_FOR);
    let writers = system.writers(ctx);
    let mut reader = Client::new(
        ClientId(u32::MAX),
        ctx,
        &registry,
        connection.client.as_ref(),
        &calls,
        writers,
    );
    reader.classify = false;
    // The last reads run also when the journal did not settle, so that
    // the judge of the chain still reads every acknowledged block. The
    // tail settles once more at the end, and again after the last reads
    // for as long as a report that came meanwhile unsettles it: the
    // judge reads the last reports, and a report that came after a
    // settle (a member that misses a window after a cut heals) must
    // settle again, so the run ends in a state that stays.
    let quiet = async {
        // One tail for both waits: a node that served as a member after
        // the faults stopped stays proven, so the second wait books it
        // no more.
        let mut tail = Tail::default();
        let settled = match settle(
            ctx,
            &registry,
            system,
            connection.client.as_ref(),
            &mut reader,
            &mut tail,
            end,
        )
        .await
        {
            Ok(()) => {
                tally.since_last_fault(ctx, SETTLED);
                last_writes(&mut reader, writers, end).await
            }
            Err(error) => Err(error),
        };
        // The time that the reads of a slow disk take is not a time to
        // settle: every later settle has one common end, from here on.
        let (settled, end) = match settled {
            Ok(()) if system.reads_beside_writes() => {
                let journal = connection.client.as_ref();
                let read = read_beside_writes(ctx, &registry, journal, &calls, writers).await;
                (read, now_ms(ctx) + millis(QUIET_FOR))
            }
            settled => (settled, end),
        };
        // The second settle can write too (a spare that is not whole
        // again), so the last reads come after it: they read every
        // block that the tail wrote.
        let mut settled = match settled {
            Ok(()) => {
                settle(
                    ctx,
                    &registry,
                    system,
                    connection.client.as_ref(),
                    &mut reader,
                    &mut tail,
                    end,
                )
                .await
            }
            failed => failed,
        };
        // The last reads run to their end also when the journal did not
        // settle: with none, the judge of the chain names each block
        // missing, also when the journal holds them all.
        let mut started = now_ms(ctx);
        let mut read = watched_reads(ctx, &registry, &mut reader).await;
        // A report that came during the last reads (a late message of
        // the faults, as a `Stop` that freezes a matchmaker of the old
        // set, or a change of leadership) leaves the journal unsettled
        // or not steady: the tail settles and reads once more, so the
        // judges read a state that stays. It does so for as long as
        // another journal of the run still settles ([`Gate`]).
        while settled.is_ok() && read.is_ok() && !gate.closed() {
            let looked = now_ms(ctx);
            gate.reopened(system.journal());
            settled = settle(
                ctx,
                &registry,
                system,
                connection.client.as_ref(),
                &mut reader,
                &mut tail,
                end,
            )
            .await;
            // The journal changed since the last reads started, or the tail
            // waited for it: it is read again as it is now.
            let steady = registry.read(0, Settle::of).steady_ms();
            let since = steady.map(|steady| looked.saturating_sub(steady));
            if now_ms(ctx) > looked || since.is_none_or(|since| since > started) {
                started = now_ms(ctx);
                read = watched_reads(ctx, &registry, &mut reader).await;
                continue;
            }
            if gate.ready(system.journal()) {
                break;
            }
            let _ = ctx.time().sleep(PAUSE).await;
        }
        settled.and(read)
    };
    moonpool_sim::select! {
        () = connection.driver => Err(SimulationError::IoError(
            "the network runtime of the client stopped".into(),
        )),
        result = quiet => result,
    }
}

/// The writes of the quiet tail once the journal settled: one of `reader`, then
/// those of [`writers_answered`] on a journal with many writers.
async fn last_writes(reader: &mut Client<'_>, writers: Writers, end: u64) -> SimulationResult<()> {
    reader.write_once(end, Size::Drawn).await?;
    if writers == Writers::Many {
        let (registry, journal) = (reader.registry, reader.journal);
        writers_answered(reader.ctx, registry, journal, reader.calls, end).await?;
    }
    Ok(())
}

/// The last reads, with a look at the journal every [`PAUSE`] beside them
/// ([`Event::Look`]). On a slow disk the reads take minutes, and a late repair
/// can change the leadership meanwhile: the looks count from then how long the
/// journal stays settled. [`settle`] still looks once more after the reads, with
/// all its checks, and that look decides.
async fn watched_reads(
    ctx: &SimContext,
    registry: &Registry,
    reader: &mut Client<'_>,
) -> SimulationResult<()> {
    let looks = async {
        while ctx.time().sleep(PAUSE).await.is_ok() {
            registry.record(now_ms(ctx), Event::Look);
        }
        // The run stops, and the reads end with it.
        std::future::pending::<()>().await;
    };
    moonpool_sim::select! {
        read = reader.read_all() => read,
        () = looks => unreachable!("the looks end with the reads"),
    }
}

/// `duration` in whole milliseconds.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Records what the seed drew for `system`: the first events of a run,
/// which the judges read.
pub fn record_drawn(ctx: &SimContext, system: &dyn System) {
    let registry = Registry::of(ctx.state(), system.journal());
    let record = |event| registry.record(now_ms(ctx), event);
    record(Event::Limits(WriteLimits::of(ctx)));
    if let Some(pool) = system.pool(ctx) {
        record(Event::Pool(pool));
    }
    if let Some(tasks) = system.write_path(ctx) {
        record(Event::WritePath(tasks));
    }
    if let Some(replicas) = system.replicas(ctx) {
        record(Event::Replicas(replicas));
    }
    if let Some(pool) = system.matchmaker_pool(ctx) {
        record(Event::MatchmakerPool(pool));
    }
    if let Some(members) = system.first_members(ctx) {
        record(Event::FirstMembers(members));
    }
    record(Event::Writers(system.writers(ctx)));
}

/// The client of the judge of each quiet gap: it makes the one write that
/// [`settle`] asks for while a spare is not whole. Its id is below the
/// reader of the quiet tail (`u32::MAX`) and its [`TAIL_WRITERS`], because
/// the nonce of a block names its client.
const GAP_CLIENT: u32 = u32::MAX - 1 - TAIL_WRITERS;

/// The quiet gaps of a run in waves: at the end of each window but the
/// last, it records [`Event::Gap`] and waits until the journal settles, as
/// the quiet tail does ([`settle`]), but lets a disk be late
/// ([`System::learned_late`]) because the clients still write, within the
/// shortest gap
/// ([`waves::GAP`]); then it records [`Event::Resume`] when the next window
/// starts.
///
/// # Errors
///
/// The journal did not settle in a gap: the error names the window before
/// the gap and what is still open.
async fn gaps(
    ctx: &SimContext,
    registry: &Registry,
    system: &dyn System,
    journal: &dyn JournalClient,
    calls: &AtomicU64,
    tally: &Tally,
) -> SimulationResult<()> {
    let mut reader = Client::new(
        ClientId(GAP_CLIENT),
        ctx,
        registry,
        journal,
        calls,
        system.writers(ctx),
    );
    reader.classify = false;
    loop {
        while in_chaos() {
            if ctx.time().sleep(PAUSE).await.is_err() {
                return Ok(());
            }
        }
        if waves::is_last() {
            return Ok(());
        }
        let window = moonpool_sim::chaos_window();
        let learned_late_ms = millis(system.learned_late(ctx));
        record_pause(ctx, system, Event::Gap { learned_late_ms });
        let ended = moonpool_sim::chaos_ended_at().map_or_else(|| now_ms(ctx), millis);
        let end = ended + millis(waves::GAP[0]);
        let mut tail = Tail::default();
        settle(ctx, registry, system, journal, &mut reader, &mut tail, end)
            .await
            .map_err(|error| {
                SimulationError::InvalidState(format!(
                    "in the quiet gap after window {}: {error}",
                    window + 1
                ))
            })?;
        // The next window can be open already, so the time counts from `ended`.
        let took = now_ms(ctx).saturating_sub(ended);
        tally.took(GAP_SETTLED, Duration::from_millis(took));
        assert_sometimes!(true, "journal-sim: the journal settles in a quiet gap");
        while !in_chaos() {
            if ctx.time().sleep(PAUSE).await.is_err() {
                return Ok(());
            }
        }
        registry.record(now_ms(ctx), Event::Resume);
    }
}

/// Records that the faults stopped: the quiet tail starts.
pub fn record_quiet(ctx: &SimContext, system: &dyn System) {
    record_pause(ctx, system, Event::Quiet);
}

/// Records the pace of the beats of `system`, then `pause`: the quiet tail
/// ([`Event::Quiet`]) or a quiet gap ([`Event::Gap`]).
fn record_pause(ctx: &SimContext, system: &dyn System, pause: Event) {
    let registry = Registry::of(ctx.state(), system.journal());
    let window_ms = millis(system.window());
    registry.record(now_ms(ctx), Event::Pace { window_ms });
    registry.record(now_ms(ctx), pause);
}

/// The one write that [`settle`] asks for while a spare is not whole.
#[async_trait]
pub trait OneWrite: Send {
    /// Tries to write to the journal, and starts no new try after `end`, in
    /// milliseconds of simulated time. A write that gets no answer fails
    /// nothing.
    async fn try_write(&mut self, end: u64);
}

#[async_trait]
impl OneWrite for Client<'_> {
    async fn try_write(&mut self, end: u64) {
        let _ = self.write_once(end, Size::Drawn).await;
    }
}

/// The coverage marks of a journal that settled: what it healed from.
fn settled_marks(ctx: &SimContext, system: &dyn System, events: &[Stamped], judge: &Settle) {
    // The place in the stream of the last wipe of a node or a
    // matchmaker: the number of events up to the strike that came
    // before its boot, so that a run that started at or past it started
    // after the wipe.
    let last_wipe = events
        .iter()
        .filter(|event| matches!(event.event, Event::Wiped { .. }))
        .map(|event| event.time_ms)
        .max()
        .map(|booted| {
            let struck = crate::under_test::disks::last_wipe_ms(ctx, booted).unwrap_or(booted);
            events
                .iter()
                .filter(|event| event.time_ms <= struck)
                .count() as u64
        });
    if events
        .iter()
        .any(|event| matches!(event.event, Event::Damaged { .. }))
    {
        assert_sometimes!(true, "journal-sim: the journal healed after a damage");
    }
    if judge.retired_any() {
        assert_sometimes!(true, "journal-sim: a node retired");
    }
    if judge.waited_for_a_replica() {
        assert_sometimes!(true, "journal-sim: the journal waits for a replica alone");
    }
    if crate::helix::reached(events) {
        assert_sometimes!(true, "journal-sim: every node holds a faulty slot at once");
    }
    if let Some(last_wipe) = last_wipe {
        assert_sometimes!(true, "journal-sim: the journal healed after a wipe");
        if judge.no_spare_left() {
            assert_sometimes!(true, "journal-sim: no spare is left after a wipe");
        }
        // The configuration in force came from a run of a
        // controller that started after the last wipe struck: a
        // restart that remembered nothing of the journal before it.
        let members: Vec<TaskId> = judge
            .members()
            .into_iter()
            .filter_map(|node| u16::try_from(node.0).ok().map(TaskId))
            .collect();
        if system
            .controllers(ctx)
            .moved_by_a_run_after(&members, last_wipe.saturating_sub(1))
        {
            assert_sometimes!(
                true,
                "journal-sim: controllers restarted, then a heal ended"
            );
        }
    }
}

/// The shards of `journal` that keep fewer clean copies than their rule needs
/// now, and how many. The name of a shard of a journal starts with the journal,
/// so a journal does not wait for the shards of another one on its machines.
fn below_rule(ctx: &SimContext, journal: JournalRef) -> Vec<String> {
    let own = format!("journal {} ", journal.0);
    let below = ctx.shards().below_rule();
    let below = below.iter().filter(|below| below.shard.starts_with(&own));
    below.map(ToString::to_string).collect()
}

/// The processes that moonpool's faults took down and did not start again:
/// a process is down from its shutdown or kill until its next restart. A
/// process that moonpool retires never comes back, and nothing waits for it.
fn down_processes(ctx: &SimContext) -> Vec<String> {
    let mut down: BTreeMap<&str, bool> = BTreeMap::new();
    let events = ctx.observability().snapshot(SIM_FAULT_EVENT_NAME);
    for event in &events {
        let (Some(kind), Some(ip)) = (event.str("kind"), event.str("ip")) else {
            continue;
        };
        match kind {
            "process_graceful_shutdown" | "process_force_kill" => {
                down.insert(ip, true);
            }
            "process_restart" | "process_spawn" | "process_retire" => {
                down.insert(ip, false);
            }
            _ => {}
        }
    }
    down.into_iter()
        .filter(|(_, down)| *down)
        .map(|(ip, _)| ip.to_owned())
        .collect()
}

/// Waits until the journal settled, with nobody watching, until `end`: the
/// judge of the quiet tail ([`Settle`]) reads the event stream at each poll
/// and says what is still open. The judge decides; the tail waits, and
/// acts only as an operator or a client of the journal does.
///
/// The tail books spares: a node that left is a spare again, whether it
/// voted or not (departure M3): the journal controller offers it. A spare
/// is settled only if the journal can use it, so the tail waits until each
/// such node served as a member of a settled configuration since the
/// faults stopped, and books it until then: once no move and no handover
/// runs, it moves the journal onto the configuration in force with its
/// lowest member replaced by that node. The replaced member then left and
/// is a spare again; it served as a member, so it is proven, and two nodes
/// do not take turns for ever. A matchmaker that holds the node retired
/// refuses the move (`retired member`): the node is no spare, and it
/// settles only by its retirement (the controller reads the retired nodes
/// from the matchmakers and finishes it, rule 6). A node that the operator
/// asked to retire is no spare: the tail asks it again until it retires.
/// While a spare is not whole, the tail also tries one write per poll, as a
/// client does ([`Settle::spares_not_whole`] says why).
/// The tail waits until every shard of the journal keeps the clean copies that
/// its rule needs ([`below_rule`]), which moonpool asserts for each
/// shard at the end of the run. A leader that declares nodes which tolerate
/// fewer failures asks more clean copies of the replicas, so damage that the
/// faults were allowed to do leaves the tier below its rule until the scrub of
/// the replicas finds each damaged record and they learn it again. The judge
/// does not see it: a damaged record is learned.
/// The tail waits until every process that moonpool took down is up again
/// ([`down_processes`]) and every failed disk is replaced
/// ([`failed_disks`](crate::runner::failed_disks)): the faults stopped
/// only then. A disk fails on an I/O, which parks; the process meets the
/// failure when that I/O passes its time limit (`Tunables::storage_timeout`)
/// and crashes itself onto a replacement disk. A node that a wipe
/// left blank answers that it is lost only once its process runs, and the
/// journal controllers count it as gone only once they hear that.
///
/// # Errors
///
/// The journal did not settle before `end`: the error names what is still
/// open.
pub async fn settle(
    ctx: &SimContext,
    registry: &Registry,
    system: &dyn System,
    journal: &dyn JournalClient,
    writer: &mut dyn OneWrite,
    tail: &mut Tail,
    end: u64,
) -> SimulationResult<()> {
    loop {
        registry.record(now_ms(ctx), Event::Poll);
        let judge = registry.read(0, Settle::of);
        let mut open = judge.unsettled();
        if open.is_empty() {
            let stale = system.stale_shards(ctx);
            if !stale.is_empty() {
                open.push(format!(
                    "a view beyond the configuration in force: {stale:?}"
                ));
            }
        }
        if open.is_empty() {
            open.extend(below_rule(ctx, system.journal()));
        }
        let down = down_processes(ctx);
        if !down.is_empty() {
            open.push(format!("processes {down:?} are down"));
        }
        let failed = crate::runner::failed_disks(ctx);
        if !failed.is_empty() {
            open.push(format!("processes {failed:?} have a failed disk"));
        }
        if open.is_empty() {
            // The journal settled: what it healed from counts now, also
            // when the tail then moves it onto a node that left (the move
            // of the heal is then no longer the configuration in force).
            settled_marks(ctx, system, &registry.since(0), &judge);
            tail.proven.extend(
                judge
                    .members()
                    .into_iter()
                    .filter_map(|node| u16::try_from(node.0).ok().map(TaskId)),
            );
        }
        // A node whose disk the fault engine took is no spare, also before
        // the node reads the loss at its next boot or load
        // (`System::may_book`): its store is gone for good.
        let unproven: Vec<TaskId> = judge
            .spares_again()
            .into_iter()
            .filter_map(|node| u16::try_from(node.0).ok().map(TaskId))
            .filter(|node| !tail.proven.contains(node) && system.may_book(ctx, &[*node]))
            .collect();
        if open.is_empty() && unproven.is_empty() && judge.steady() {
            settled_marks(ctx, system, &registry.since(0), &judge);
            return Ok(());
        }
        if !unproven.is_empty() {
            open.push(format!(
                "nodes {unproven:?} left and no settled configuration took them since the \
                 faults stopped"
            ));
        }
        if now_ms(ctx) > end {
            let steady = judge
                .steady_ms()
                .map_or_else(|| "not settled".into(), |ms| format!("settled for {ms} ms"));
            return Err(SimulationError::InvalidState(format!(
                "liveness: the journal did not settle and stay settled within {QUIET_FOR:?} \
                 ({steady}; booked again: {:?}; not booked, a decided wipe leaves no \
                 majority: {:?}): {}",
                tail.booked,
                tail.declined,
                open.join("; ")
            )));
        }
        // A node that the operator asked to retire is asked again: a
        // restart forgets the check of a node.
        let mut unknown = false;
        for node in judge.to_retire() {
            if let Ok(node) = u16::try_from(node.0) {
                let change = Change::Retire(TaskId(node));
                let answer = journal.change(&change).await;
                unknown |= answer == ChangeAnswer::Refused("unknown member");
                registry.record(now_ms(ctx), Event::Change { change, answer });
            }
        }
        // A handle knows a node that joined after its `JournalConfig` only
        // once it read the pool from the leader (`Handle::members`): the
        // operator reads it, and asks again at the next poll.
        if unknown {
            let change = Change::Members;
            let answer = journal.change(&change).await;
            registry.record(now_ms(ctx), Event::Change { change, answer });
        }
        // A move names a spare only once it reports a whole store
        // (departure M12); rule 5 waits for each spare to report one.
        if let Some(&spare) = unproven
            .iter()
            .find(|node| judge.whole(AcceptorId(u64::from(node.0))))
            && let Some(replaced) = book_again(ctx, registry, system, journal, spare, tail).await
        {
            tail.proven.insert(replaced);
        }
        // A spare that is not whole may wait for the journal to choose
        // more slots ([`Settle::spares_not_whole`]): the tail tries one
        // write, for the time of one silent call. A write that gets no answer fails
        // nothing here: the next poll names what is still open, and the
        // write after the settle must be acknowledged.
        if !judge.spares_not_whole().is_empty() {
            let call = paros_journal::config::Tunables::DEFAULT
                .call_timeout
                .as_millis();
            let call = u64::try_from(call).unwrap_or(u64::MAX);
            writer.try_write(end.min(now_ms(ctx) + call)).await;
        }
        let _ = ctx.time().sleep(PAUSE).await;
    }
}

/// Moves the journal onto the configuration in force with its lowest
/// member replaced by `spare`, once no move runs ([`settle`]). Returns the
/// replaced member when the move started: it served as a member of the
/// configuration in force, so it is proven.
async fn book_again(
    ctx: &SimContext,
    registry: &Registry,
    system: &dyn System,
    journal: &dyn JournalClient,
    spare: TaskId,
    tail: &mut Tail,
) -> Option<TaskId> {
    let answer = journal.change(&Change::Members).await;
    registry.record(
        now_ms(ctx),
        Event::Change {
            change: Change::Members,
            answer: answer.clone(),
        },
    );
    if let ChangeAnswer::Members {
        since,
        members,
        moving: false,
        ..
    } = answer
        && let Some(&replaced) = members.first()
    {
        let mut chosen: Vec<TaskId> = members
            .iter()
            .copied()
            .filter(|id| *id != replaced)
            .chain([spare])
            .collect();
        chosen.sort();
        // No move onto a target that a decided wipe leaves with no
        // quorum. No spare is kept in reserve: no wipe comes now.
        if !system.keeps_quorum(ctx, &chosen) {
            tail.declined.insert(spare);
            return None;
        }
        tail.booked.insert(spare);
        let change = Change::Reconfigure {
            since,
            members: chosen,
        };
        let answer = journal.change(&change).await;
        let started = matches!(answer, ChangeAnswer::Started(_));
        if started {
            assert_sometimes!(true, "journal-sim: a node that left is booked again");
        }
        registry.record(now_ms(ctx), Event::Change { change, answer });
        return started.then_some(replaced);
    }
    None
}

/// What the quiet tail booked ([`settle`]).
#[derive(Default)]
pub struct Tail {
    /// The nodes that served as members of a settled configuration since
    /// the faults stopped: each one is a usable spare once it leaves.
    proven: BTreeSet<TaskId>,
    /// The nodes that it booked again.
    booked: BTreeSet<TaskId>,
    /// The nodes that it did not book: a decided wipe leaves the target
    /// with no quorum.
    declined: BTreeSet<TaskId>,
}

/// How many of many writers write at once in the quiet
/// tail, and how many writes each one makes there.
const TAIL_WRITERS: u32 = 3;
const TAIL_WRITES: u32 = 2;

/// The many writers in the quiet tail, once the journal
/// settled and took a write: [`TAIL_WRITERS`] writers write at once, and
/// each one must see [`TAIL_WRITES`] of its writes acknowledged before
/// `end`. A write that ends [`Answer::Unknown`] is sent again, as the same
/// request of the client table, until it is answered, as
/// [`Client::write_once`] does. The tail checks that writes are acknowledged
/// again once the faults stop; the judge of the writers holds that each
/// write lands once and the rule of one request in flight for each client
/// ([`crate::judge::writers`]).
async fn writers_answered(
    ctx: &SimContext,
    registry: &Registry,
    journal: &dyn JournalClient,
    calls: &AtomicU64,
    end: u64,
) -> SimulationResult<()> {
    let writers = (0..TAIL_WRITERS).map(|k| async move {
        let mut writer = Client::new(
            ClientId(u32::MAX - 1 - k),
            ctx,
            registry,
            journal,
            calls,
            Writers::Many,
        );
        writer.classify = false;
        let mut written = 0;
        let mut unknown: Option<(CallId, Operation)> = None;
        while written < TAIL_WRITES {
            if now_ms(ctx) > end {
                return Err(SimulationError::InvalidState(format!(
                    "liveness: writer {} of the quiet tail saw {written} of its {TAIL_WRITES} \
                     writes acknowledged before the end of the quiet tail ({QUIET_FOR:?}): \
                     every writer gets its answers once the faults stop",
                    writer.id.0
                )));
            }
            let again = unknown.is_some();
            let (call, op) = unknown.take().unwrap_or_else(|| {
                let blocks = writer.blocks(0, Digest::EMPTY, 1, writer.limits.pad());
                let op = Operation::Write {
                    leader: LeaderUuid(0),
                    seq: Seq(0),
                    blocks,
                };
                (writer.new_call(), op)
            });
            match writer.send(call, &op, again).await {
                Answer::Written { .. } => written += 1,
                Answer::Unknown => {
                    unknown = Some((call, op));
                    let _ = ctx.time().sleep(PAUSE).await;
                }
                // A claim of the run that landed late: open the journal
                // again, then write.
                Answer::Refused(_) if writer.view.leader.is_some() => {
                    let release = writer.release_other().expect("another writer leads");
                    writer.send(writer.new_call(), &release, false).await;
                }
                answer => {
                    return Err(SimulationError::InvalidState(format!(
                        "writer {} of the quiet tail got {} to call {}: a write under no \
                         leader is acknowledged, unknown, or refused by a leader",
                        writer.id.0,
                        answer.kind(),
                        call.0
                    )));
                }
            }
        }
        assert_sometimes!(
            true,
            "journal-sim: every writer of the quiet tail is answered"
        );
        Ok(())
    });
    futures::future::join_all(writers)
        .await
        .into_iter()
        .collect::<SimulationResult<Vec<()>>>()
        .map(|_| ())
}

/// How many blocks the program of [`read_beside_writes`] writes before the reads
/// start: more than a node reads one by one from a hard disk before a call ends.
const BESIDE_BLOCKS: u64 = 300;

/// How many times each reader of [`read_beside_writes`] reads the journal.
const BESIDE_ROUNDS: u32 = 3;

/// The readers of [`read_beside_writes`]. Each one asks its own nodes, so the
/// disks serve several pages at once.
const BESIDE_READERS: u32 = 3;

/// A program writes one block after the other, and beside it a few readers read
/// all that the journal held at the start, again and again. The writes never stop
/// before the readers are done, and the program ends its last write. So a journal that answers reads only once nobody
/// writes is red: a reader waits [`LAST_READS_STALL`] at most for an answer
/// ([`Client::read_all`]), each write [`QUIET_FOR`], and the judge of prompt
/// answers ([`crate::judge::answered`]) holds each call to its timeout.
async fn read_beside_writes(
    ctx: &SimContext,
    registry: &Registry,
    journal: &dyn JournalClient,
    calls: &AtomicU64,
    writers: Writers,
) -> SimulationResult<()> {
    // The nonce of a block names its client: no other client has these ids.
    let client = |below| {
        let id = ClientId(GAP_CLIENT - below);
        let mut client = Client::new(id, ctx, registry, journal, calls, writers);
        client.classify = false;
        client
    };
    let mut writer = client(1);
    let readers: Vec<Client> = (0..BESIDE_READERS).map(|at| client(2 + at)).collect();
    for _ in 0..BESIDE_BLOCKS {
        let end = now_ms(ctx) + millis(QUIET_FOR);
        writer.write_once(end, Size::OneBlock).await?;
    }
    // A reader whose pages hold one block is no faster than the writer, so it
    // never reaches an end that moves.
    let written = writer.view.next_seq;
    let read = AtomicBool::new(false);
    let writing = async {
        while !read.load(Ordering::Relaxed) {
            let end = now_ms(ctx) + millis(QUIET_FOR);
            writer.write_once(end, Size::OneBlock).await?;
        }
        Ok::<(), SimulationError>(())
    };
    let reading = readers.into_iter().map(|mut reader| async move {
        for _ in 0..BESIDE_ROUNDS {
            reader.read_up_to(written).await?;
        }
        Ok::<(), SimulationError>(())
    });
    let reading = async {
        futures::future::try_join_all(reading).await?;
        read.store(true, Ordering::Relaxed);
        Ok(())
    };
    futures::future::try_join(writing, reading).await?;
    assert_sometimes!(
        true,
        "journal-sim: a reader reads the journal while a program writes"
    );
    Ok(())
}

/// The key under which the run phase leaves its next call id for the quiet
/// tail, so that no call id is used twice.
const CALLS: &str = "journal-sim next call id";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seed_that_runs_two_times_counts_as_one_seed() {
        let tally = Tally::default();
        // The determinism canary runs seed 7 again.
        for (seed, moves) in [(7, 3), (7, 3), (8, 1), (9, 0)] {
            moonpool_sim::set_sim_seed(seed);
            tally.count("move", moves);
        }
        assert_eq!(tally.counts(), BTreeMap::from([("move", 7)]));
        assert_eq!(tally.seeds().collect::<Vec<_>>(), [("move", 2)]);
    }
}
