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
//! quiet tail ([`judge::settle`]) turns red when a wiped node stays a member.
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
//! its writes acknowledged, sending each unknown
//! write again until it is answered (`Last::writers_answered`).
//!
//! The clients run while the faults run ([`Workload::run`]). Then, in the
//! quiet tail ([`Workload::check`], or the end of [`Workload::run`] in a run
//! in waves, whose processes moonpool stops before `check()`), the
//! workload records [`Event::Quiet`] and runs the check of the end of a run
//! ([`crate::end`]): it waits until the journal is settled
//! ([`crate::end::journals`]) and stays so, writes one more block, waits until the
//! journal is settled again, and reads the whole journal from
//! its `first_seq`, sending each call again until it has an answer. Then
//! it waits until the journal is settled once more, so the judge reads a state
//! that stays; a journal that changed since the reads started is read again. A system that never settles or never answers there fails the seed: the
//! quiet tail is where liveness is judged. Last, the judges read the
//! stream, and a red verdict fails the seed.
//!
//! **Several journals.** A workload may drive several journals of one run
//! ([`JournalWorkload::of_journals`]). Each one gets its own clients and its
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
    RandomProvider, SimContext, SimulationError, SimulationResult, TimeProvider, Workload,
    assert_sometimes, current_sim_seed, in_chaos, swarm_op_enabled,
};

use crate::edges::{Edge, Edges};
use crate::end::journals::{Journal, OneWrite};
use crate::end::{AGAIN, Budget, End, Left};
use crate::event::{
    AcceptorId, Ask, CallId, ClientId, Event, JournalRef, MatchmakerRef, Registry, Stamped,
    journal_key,
};
use crate::inputs;
use crate::judge;
use crate::level::Level;
use crate::longest::{GAP_SETTLED, Longest, SETTLED, SILENCE, WHOLE_END};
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
    /// gives it ([`QUIET_FOR`](crate::end::QUIET_FOR)).
    pub const GAP: [Duration; 2] = [Duration::from_secs(120), Duration::from_secs(150)];

    const _: () = assert!(GAP[0].as_secs() == crate::end::QUIET_FOR.as_secs());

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
    /// In waves, the quiet tail that `run()` ran ([`Tail`]).
    tail: Option<Tail>,
}

/// How the quiet tail of the run ended, and the events of every journal at that instant.
///
/// A run in waves has no chaos at its end, so moonpool stops the processes
/// before `check()`: its quiet tail runs at the end of `run()`, on the live
/// processes, and `check()` judges what it left. A run of one window ends
/// its chaos with the run, and its tail runs in `check()`.
type Tail = (
    Vec<SimulationResult<()>>,
    BTreeMap<JournalRef, Vec<Stamped>>,
);

impl JournalWorkload {
    /// The quiet tail of the run, for all of its journals at once: the judges read what each
    /// journal did until the last one was done.
    async fn tail(&self, ctx: &SimContext) -> Tail {
        for system in &self.journals {
            record_quiet(ctx, system.as_ref());
        }
        let journals = self.journals.iter().map(|system| system.journal());
        let gate = &Gate::new(ctx.state(), journals);
        let ends = self.journals.iter().map(|system| {
            let budget = Budget::from_last_fault(ctx);
            async move {
                let ended = self.end_of(ctx, system.as_ref(), &budget, gate).await;
                if ended.is_err() {
                    gate.failed(system.journal());
                }
                (ended, budget.longest_silence(ctx))
            }
        });
        let (ended, silences): (Vec<_>, Vec<_>) =
            futures::future::join_all(ends).await.into_iter().unzip();
        // The judges come after it, and take no simulated time.
        if ended.iter().all(Result::is_ok) {
            self.tally.since_last_fault(ctx, WHOLE_END);
            self.tally
                .took(SILENCE, silences.into_iter().max().unwrap_or_default());
        }
        (ended, gate.streams())
    }

    /// The stream of each journal as it is now.
    fn streams(&self, ctx: &SimContext) -> BTreeMap<JournalRef, Vec<Stamped>> {
        let journals = self.journals.iter().map(|system| system.journal());
        journals
            .map(|journal| (journal, Registry::of(ctx.state(), journal).since(0)))
            .collect()
    }

    /// The end of one journal of [`Self::tail`], within `budget`.
    async fn end_of(
        &self,
        ctx: &SimContext,
        system: &dyn System,
        budget: &Budget,
        gate: &Gate,
    ) -> SimulationResult<()> {
        let connection = system.connect(ctx).await?;
        let next = ctx.state().get(&journal_key(CALLS, system.journal()));
        let last = Last {
            ctx,
            registry: &Registry::of(ctx.state(), system.journal()),
            system,
            journal: connection.client.as_ref(),
            calls: &AtomicU64::new(next.unwrap_or(1 << 32)),
        };
        let mut helper = last.client(TAIL_HELPER);
        let mut journal = Journal::new(ctx, system, last.journal, &mut helper);
        let mut reader = last.client(u32::MAX);
        let quiet = async {
            let mut end = End::new(ctx, &mut journal, budget);
            let ended = self.steps(&mut end, budget, gate, &last, &mut reader).await;
            if ended.is_err() {
                // The run is red. The judge of the chain still reads each block that the
                // journal gives, so that it names only the ones that are missing.
                let _ = reader.read_up_to(Seq(u64::MAX), Reads::WhileAnswered).await;
            }
            ended
        };
        moonpool_sim::select! {
            () = connection.driver => Err(SimulationError::IoError(
                "the network runtime of a client stopped".into(),
            )),
            ended = quiet => ended,
        }
    }

    /// The steps of the end of one journal: it settles, takes the last writes, settles, and
    /// gives the last reads. It ends settled, at the instant at which `gate` finds each
    /// journal of the run so.
    async fn steps(
        &self,
        end: &mut End<'_>,
        budget: &Budget,
        gate: &Gate,
        last: &Last<'_>,
        reader: &mut Client<'_>,
    ) -> SimulationResult<()> {
        let ctx = last.ctx;
        end.settle().await?;
        self.tally.since_last_fault(ctx, SETTLED);
        let left = Left::new(ctx, budget);
        end.writes(&left, last.write(reader, &left)).await?;
        // The check can write too while a spare is not whole, so the last
        // reads come after it: they read every block that the tail wrote.
        end.settle().await?;
        loop {
            let started = ctx.time().now();
            let reads = reader.read_up_to(Seq(u64::MAX), Reads::UntilDone(&left));
            end.reads(&left, reads).await?;
            end.settle().await?;
            // A report that came since the reads started (a late message of
            // the faults, as a `Stop` that freezes a matchmaker of the old
            // set, or a change of leadership) starts the looks again: a
            // journal that changed is read again as it is now.
            while end.settled_since().is_some_and(|since| since <= started) {
                if gate.ready(last.system.journal()) {
                    return Ok(());
                }
                // Another journal still ends.
                left.waits();
                let _ = ctx.time().sleep(AGAIN).await;
                if gate.closed() {
                    return Ok(());
                }
                gate.reopened(last.system.journal());
                end.settle().await?;
            }
        }
    }

    /// A workload of `system` at `level`. At the end of each seed it adds
    /// the answers of the seed to `tally`.
    #[must_use]
    pub fn new(system: Arc<dyn System>, level: Level, tally: Tally) -> Self {
        Self::of_journals(vec![system], level, tally)
    }

    /// A workload that drives each of `journals` at the same time, with
    /// clients and an operator of its own, and judges each
    /// one alone.
    #[must_use]
    pub fn of_journals(journals: Vec<Arc<dyn System>>, level: Level, tally: Tally) -> Self {
        Self {
            journals,
            level,
            tally,
            in_waves: false,
            tail: None,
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
pub(crate) fn now_ms(ctx: &SimContext) -> u64 {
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

    /// The name of this client in the error of a run that does not end.
    fn who(&self) -> String {
        format!(
            "journal {}, client {}",
            self.registry.journal().0,
            self.id.0
        )
    }

    /// Reads the journal from its `first_seq` to its end, or to `end` when it goes on past
    /// it. Each read asks for a full page under the write limits of the run, the most
    /// that a node returns: a client that reads a journal back reads it in
    /// the largest pages it can.
    async fn read_up_to(&mut self, end: Seq, reads: Reads<'_>) -> SimulationResult<()> {
        let mut from = Seq(0);
        // An answer that takes these reads further than ever before advances the last work.
        let (who, mut furthest) = (self.who(), from);
        let mut advances = |to: Seq| {
            if let Reads::UntilDone(left) = reads
                && to > furthest
            {
                furthest = to;
                left.advances(&who);
            }
        };
        let mut call = self.new_call();
        loop {
            if let Reads::UntilDone(left) = reads {
                let next = self.view.next_seq.min(end).0;
                let what = format!("the blocks from {} to {next} are left to read", from.0);
                left.says(self.who(), what);
            }
            let op = Operation::Read {
                from,
                max: u32::try_from(self.limits.page()).unwrap_or(u32::MAX),
            };
            match self.send(call, &op, false).await {
                Answer::Records { blocks, view, .. } => {
                    from = Seq(from.0 + blocks.len() as u64);
                    advances(from);
                    if from >= view.next_seq.min(end) {
                        if let Reads::UntilDone(left) = reads {
                            left.done(self.who());
                        }
                        return Ok(());
                    }
                }
                Answer::Truncated(view) => {
                    from = view.first_seq;
                    advances(from);
                }
                Answer::Unknown if matches!(reads, Reads::WhileAnswered) => return Ok(()),
                Answer::Unknown => {
                    // The same read again, under the same call id.
                    let _ = self.ctx.time().sleep(AGAIN).await;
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

/// When the reads of a client end before they read all.
#[derive(Clone, Copy)]
enum Reads<'a> {
    /// Never: each read is sent again until it is answered. The blocks that are left go
    /// here.
    UntilDone(&'a Left<'a>),
    /// At the first read with no answer.
    WhileAnswered,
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
    /// table. A settled journal still takes writes. It starts no new try after `end`.
    async fn write_once(&mut self, end: Duration, size: Size) {
        // An ordinary write: the tail takes no edge.
        let plain = Edges {
            on: Vec::new(),
            rate: 0.0,
            weights: vec![(Kind::Write, 1)],
        };
        let mut unknown: Option<(CallId, Operation)> = None;
        while self.ctx.time().now() <= end {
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
                    let _ = self.ctx.time().sleep(AGAIN).await;
                }
                Answer::Written { .. } | Answer::Duplicate { .. } => return,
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
    /// The nodes that it wants out of the journal ([`ChangeEdge::LeaveMember`]).
    leaving: BTreeSet<TaskId>,
    /// The matchmakers that it wants out of the journal
    /// ([`ChangeEdge::LeaveMatchmaker`]): it never names them in a handover again.
    matchmakers_leaving: BTreeSet<TaskId>,
    /// It asks a member to leave only while another one is silent
    /// ([`Self::may_leave`]).
    beside_silence: bool,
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
    /// The members that the last leader that reported calls silent
    /// ([`System::silent_windows`]).
    silent: BTreeSet<TaskId>,
}

impl Seen {
    /// Learns from `event`, in a run whose controllers call a member silent after
    /// `silent_windows`.
    fn learn(&mut self, event: &Event, silent_windows: u64) {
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
                if let Some(lead) = &report.leading {
                    let missed = lead
                        .missed
                        .iter()
                        .filter(|(_, windows)| *windows >= silent_windows);
                    self.silent = missed.filter_map(|(node, _)| task(node.0)).collect();
                }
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
    /// A member that works must leave the journal for ever, as when a cell gives its
    /// machine other work: the program tells the journal controllers
    /// ([`System::leave`]), and one of them replaces the member and retires it. The
    /// operator asks it under the same rule as [`ChangeEdge::RetireSpare`], since the
    /// journal then has one spare fewer.
    LeaveMember,
    /// A matchmaker that works must leave the journal for ever, as when a cell gives
    /// its machine other work: the program tells the journal controllers
    /// ([`System::leave_matchmaker`]), and one of them hands the set over to a spare
    /// and releases the matchmaker. The operator asks it only while no matchmaker of
    /// the set in force lost its store and two spare matchmakers stay, a member or a
    /// spare alike.
    LeaveMatchmaker,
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
            ChangeEdge::LeaveMember,
            ChangeEdge::LeaveMatchmaker,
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
    /// the faults keep closed stays new. A spare to retire or a member that
    /// leaves comes first among the new edges while it is one of `spares`, the
    /// edges that take a spare and may do so now.
    fn pick(
        &self,
        random: &impl RandomProvider,
        retired: bool,
        handed_over: bool,
        spares: &[ChangeEdge],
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
            // An edge that takes a spare comes first while one fits: the faults
            // of the top level take the spares early in the run, and an
            // operator gives one up only while another stays.
            let spares: Vec<ChangeEdge> =
                (spares.iter().copied().filter(|edge| new.contains(edge))).collect();
            if !spares.is_empty() {
                return Some(spares[random.random_range(0..spares.len())]);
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
            leaving: BTreeSet::new(),
            matchmakers_leaving: BTreeSet::new(),
            beside_silence: ctx.random().random_bool(0.5),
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
            let mut spares = Vec::new();
            if !self.retirable_spares(&read).is_empty() {
                spares.push(ChangeEdge::RetireSpare);
                if !self.may_leave(&read).is_empty() {
                    spares.push(ChangeEdge::LeaveMember);
                }
            }
            if !self.may_leave_matchmaker(&read).is_empty() {
                spares.push(ChangeEdge::LeaveMatchmaker);
            }
            if let Some(edge) = self.edges.pick(
                self.ctx.random(),
                !self.belief.retired.is_empty(),
                generation > 0,
                &spares,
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
            ChangeEdge::LeaveMember => return self.leave(read),
            ChangeEdge::LeaveMatchmaker => return self.leave_matchmaker(read),
            ChangeEdge::HandOver(case) => return self.odd_hand_over(case, read).await,
        }
        true
    }

    /// The members of `read` that the operator may ask to leave now. In a seed that
    /// leaves `beside_silence`, only while the leader calls another one silent: the journal must not give up a member that works then.
    fn may_leave(&self, read: &Read<'_>) -> Vec<TaskId> {
        // A journal of one node refuses every move (`Replication::Single`): its node
        // can never leave.
        if read.members.len() == 1 {
            return Vec::new();
        }
        let silent = self.seen().silent.clone();
        let fits = |id: &&TaskId| {
            let beside = || silent.iter().any(|other| other != *id);
            !self.leaving.contains(id) && (!self.beside_silence || beside())
        };
        read.members.iter().filter(fits).copied().collect()
    }

    /// Asks a member of `read` to leave ([`ChangeEdge::LeaveMember`]). False when none
    /// may leave now.
    fn leave(&mut self, read: &Read<'_>) -> bool {
        let members = self.may_leave(read);
        if members.is_empty() || self.retirable_spares(read).is_empty() {
            return false;
        }
        let node = members[self.ctx.random().random_range(0..members.len())];
        assert_sometimes!(true, "journal-sim: a member that works must leave");
        let acceptor = AcceptorId(u64::from(node.0));
        self.registry
            .record(now_ms(self.ctx), Event::Leaves { acceptor });
        self.leaving.insert(node);
        self.system.leave(self.ctx, node);
        true
    }

    /// The matchmakers that the operator may ask to leave now: a member of the set in
    /// force or a spare that does not leave yet, while no member of the set lost its
    /// store and two spares stay beside it. None before the first handover is read.
    fn may_leave_matchmaker(&self, read: &Read<'_>) -> Vec<TaskId> {
        let free = self.free_matchmakers(read.matchmaker_pool);
        if read.matchmakers.is_empty() || read.matchmakers.iter().any(|id| !free.contains(id)) {
            return Vec::new();
        }
        let spares = free.iter().filter(|id| !read.matchmakers.contains(id));
        if spares.count() < 2 {
            return Vec::new();
        }
        free
    }

    /// Asks a matchmaker of `read` to leave ([`ChangeEdge::LeaveMatchmaker`]). False
    /// when none may leave now.
    fn leave_matchmaker(&mut self, read: &Read<'_>) -> bool {
        let matchmakers = self.may_leave_matchmaker(read);
        if matchmakers.is_empty() {
            return false;
        }
        let matchmaker = matchmakers[self.ctx.random().random_range(0..matchmakers.len())];
        if read.matchmakers.contains(&matchmaker) {
            assert_sometimes!(true, "journal-sim: a matchmaker that works must leave");
        } else {
            assert_sometimes!(true, "journal-sim: a spare matchmaker must leave");
        }
        let leaves = Event::MatchmakerLeaves {
            matchmaker: MatchmakerRef(u64::from(matchmaker.0)),
        };
        self.registry.record(now_ms(self.ctx), leaves);
        self.matchmakers_leaving.insert(matchmaker);
        self.system.leave_matchmaker(self.ctx, matchmaker);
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
    /// did not lose its store ([`Event::MatchmakerLost`]) and that the operator does
    /// not want out ([`ChangeEdge::LeaveMatchmaker`]). An operator knows that such a
    /// machine lost its disk.
    fn free_matchmakers(&self, pool: &[TaskId]) -> Vec<TaskId> {
        let seen = self.seen();
        pool.iter()
            .filter(|id| {
                !seen.lost_matchmakers.contains(id) && !self.matchmakers_leaving.contains(id)
            })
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
    /// retire, that it did not ask to retire or to leave, that no matchmaker reported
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
            .filter(|id| !self.retiring.contains(id) && !self.leaving.contains(id))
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
        let silent_windows = self.system.silent_windows(self.ctx);
        self.registry.read(cursor, |events| {
            for event in events {
                seen.learn(&event.event, silent_windows);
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
            self.tail = Some(match ran {
                Ok(_) => self.tail(ctx).await,
                // A gap failed and the run is red with its error. moonpool
                // stops the processes before `check()`, so no tail runs:
                // the judges read the streams as the gap left them.
                Err(_) => (Vec::new(), self.streams(ctx)),
            });
        }
        ran.map(drop)
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let (ended, streams) = match self.tail.take() {
            Some(tail) => tail,
            None => self.tail(ctx).await,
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

/// One journal in the quiet tail, for its last writes and its last reads.
struct Last<'a> {
    ctx: &'a SimContext,
    registry: &'a Registry,
    system: &'a dyn System,
    journal: &'a dyn JournalClient,
    calls: &'a AtomicU64,
}

impl<'a> Last<'a> {
    /// A client of this journal. The nonce of a block names its client, so no other client
    /// of the run has `id`.
    fn client(&self, id: u32) -> Client<'a> {
        let mut client = Client::new(
            ClientId(id),
            self.ctx,
            self.registry,
            self.journal,
            self.calls,
            self.system.writers(self.ctx),
        );
        client.classify = false;
        client
    }

    /// The last writes, once the journal settled: one of `reader`, then those of
    /// [`Self::writers_answered`] on a journal with many writers, then those of
    /// [`Self::read_beside_writes`] on hard disks.
    async fn write(&self, reader: &mut Client<'_>, left: &Left<'_>) -> SimulationResult<()> {
        left.says(reader.who(), "the last write is not acknowledged");
        reader.write_once(FOREVER, Size::Drawn).await;
        left.advances(reader.who());
        left.done(reader.who());
        if self.system.writers(self.ctx) == Writers::Many {
            self.writers_answered(left).await?;
        }
        if self.system.reads_beside_writes() {
            self.read_beside_writes(left).await?;
        }
        Ok(())
    }
}

/// The end of a try that only the budget of the run ends.
const FOREVER: Duration = Duration::MAX;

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
/// the check of the end asks for while a spare is not whole. Its id is below the
/// reader of the quiet tail (`u32::MAX`) and its [`TAIL_WRITERS`], because
/// the nonce of a block names its client.
const GAP_CLIENT: u32 = u32::MAX - 1 - TAIL_WRITERS;

/// The client that makes this write in the quiet tail. Its id is below the ones of
/// [`Last::read_beside_writes`].
const TAIL_HELPER: u32 = GAP_CLIENT - 2 - BESIDE_READERS;

/// The quiet gaps of a run in waves: at the end of each window but the
/// last, it records [`Event::Gap`] and waits until the journal settles, as
/// the quiet tail does ([`End::settle`]), but lets a disk be late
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
            if ctx.time().sleep(AGAIN).await.is_err() {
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
        let mut one = Journal::new(ctx, system, journal, &mut reader);
        let budget = Budget::from_last_fault(ctx);
        End::new(ctx, &mut one, &budget)
            .settle()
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
            if ctx.time().sleep(AGAIN).await.is_err() {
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
    let pace = Event::Pace {
        window_ms: millis(system.window()),
        silent_windows: system.silent_windows(ctx),
    };
    registry.record(now_ms(ctx), pace);
    registry.record(now_ms(ctx), pause);
}

#[async_trait]
impl OneWrite for Client<'_> {
    async fn try_write(&mut self, end: Duration) {
        self.write_once(end, Size::Drawn).await;
    }
}

/// How many of many writers write at once in the quiet
/// tail, and how many writes each one makes there.
const TAIL_WRITERS: u32 = 3;
const TAIL_WRITES: u32 = 2;

/// How many blocks the program of [`read_beside_writes`] writes before the reads
/// start: more than a node reads one by one from a hard disk before a call ends.
const BESIDE_BLOCKS: u64 = 300;

/// How many times each reader of [`read_beside_writes`] reads the journal.
const BESIDE_ROUNDS: u32 = 3;

/// The readers of [`read_beside_writes`]. Each one asks its own nodes, so the
/// disks serve several pages at once.
const BESIDE_READERS: u32 = 3;

impl Last<'_> {
    /// The many writers in the quiet tail, once the journal
    /// settled and took a write: [`TAIL_WRITERS`] writers write at once, and
    /// each one must see [`TAIL_WRITES`] of its writes acknowledged. A write that ends [`Answer::Unknown`] is sent again, as the same
    /// request of the client table, until it is answered, as
    /// [`Client::write_once`] does. The tail checks that writes are acknowledged
    /// again once the faults stop; the judge of the writers holds that each
    /// write lands once and the rule of one request in flight for each client
    /// ([`crate::judge::writers`]).
    async fn writers_answered(&self, left: &Left<'_>) -> SimulationResult<()> {
        let writers = (0..TAIL_WRITERS).map(|k| async move {
            let mut writer = self.client(u32::MAX - 1 - k);
            let mut written = 0;
            let mut unknown: Option<(CallId, Operation)> = None;
            while written < TAIL_WRITES {
                let what = format!("{written} of {TAIL_WRITES} writes are acknowledged");
                left.says(writer.who(), what);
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
                    Answer::Written { .. } => {
                        written += 1;
                        left.advances(writer.who());
                    }
                    Answer::Unknown => {
                        unknown = Some((call, op));
                        let _ = self.ctx.time().sleep(AGAIN).await;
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
            left.done(writer.who());
            assert_sometimes!(
                true,
                "journal-sim: every writer of the quiet tail is answered"
            );
            Ok(())
        });
        futures::future::try_join_all(writers).await.map(drop)
    }

    /// A program writes one block after the other, and beside it a few readers read
    /// all that the journal held at the start, again and again. The writes never stop
    /// before the readers are done, and the program ends its last write. So a journal that
    /// answers reads only once nobody writes is red: each reader and the program are silent
    /// alone ([`Budget`]), and the judge of prompt answers ([`crate::judge::answered`]) holds each call to its
    /// timeout.
    async fn read_beside_writes(&self, left: &Left<'_>) -> SimulationResult<()> {
        let mut writer = self.client(GAP_CLIENT - 1);
        let readers: Vec<Client> = (0..BESIDE_READERS)
            .map(|at| self.client(GAP_CLIENT - 2 - at))
            .collect();
        let program = writer.who();
        for written in 0..BESIDE_BLOCKS {
            left.says(
                &program,
                format!("{written} of {BESIDE_BLOCKS} blocks are written"),
            );
            writer.write_once(FOREVER, Size::OneBlock).await;
            left.advances(&program);
        }
        left.says(&program, "it writes while the others read");
        // A reader whose pages hold one block is no faster than the writer, so it
        // never reaches an end that moves.
        let written = writer.view.next_seq;
        let read = AtomicBool::new(false);
        let writing = async {
            // They end with the reads, and hide no reader: each one is silent alone.
            while !read.load(Ordering::Relaxed) {
                writer.write_once(FOREVER, Size::OneBlock).await;
                left.advances(&program);
            }
            left.done(&program);
            Ok::<(), SimulationError>(())
        };
        let reading = readers.into_iter().map(|mut reader| async move {
            for _ in 0..BESIDE_ROUNDS {
                reader.read_up_to(written, Reads::UntilDone(left)).await?;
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
