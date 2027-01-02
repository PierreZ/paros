//! The system under test: one journal of `paros-journal`, run by the
//! runner, and its client.
//!
//! Each seed draws the tasks of the journal: `2F + 1` nodes of the first
//! configuration, zero to three spare nodes, `2M + 1` matchmakers of the
//! first set and one or two spare matchmakers, with `F` and `M` in
//! `1..=2`, and two or three journal controllers. Each kind runs in a
//! group of processes of its own ([`Tasks::groups`]): the nodes and the
//! matchmakers, which the fault engine of moonpool judges on what the
//! journal declares; the controllers, which hold nothing and take any
//! fault; and the batchers, the unbatchers and the proxy leaders, which hold nothing either. The runner places the tasks in the processes of their group and
//! starts each one at each boot, with the recording wrappers
//! around its storage and its network ([`recorded`]). The client of the
//! workload is a `paros-journal` handle: the four calls, and the changes of
//! the operator (members, retirements, handovers of the matchmakers).
//!
//! The journal declares its own shards (`paros_journal::shard`): the
//! first connection declares the first configuration and the matchmakers;
//! then the leader declares the configuration it leads with and its last
//! prior configuration while that one's garbage collection is not
//! effective, a node that starts a move declares it, and the controller
//! that runs a handover declares the matchmaker set it chose. The node
//! stores declare each entry as a record of the shard of the nodes
//! (`record!`), so a fault on the disk costs one entry, not the whole
//! copy. A node that retired stops; the
//! runner does not start it again at the next boot of its process.
//!
//! **Controllers.** Every seed draws two or three journal controllers
//! (`run_controller`), as a journal runs: they replace a silent member,
//! finish the retirement of a node that a matchmaker holds retired, depose a leader that a stranded node keeps
//! from retiring, and own the matchmaker set (they run each handover). A
//! controller is a task of its own, on a machine of its own in the group
//! of the controllers: a crash of its process restarts it with no memory. A
//! seed that restarts its controllers
//! ([`controller_restarts_on`]) also restarts each controller task alone,
//! until the quiet tail. The system logs each start and each order of a
//! controller ([`System::controllers`]) for two must-reach marks: the move
//! that healed the journal came from a controller that restarted after the
//! last wipe, and
//! two controllers ordered a move in the same beat.
//!
//! **Matchmakers.** A matchmaker takes every fault of its level, as a
//! node does: a wipe of its process and a damage of its store lose it for
//! good (it holds no identity mark any more and never serves under its id
//! again), and the owner of the set replaces it with a spare
//! (#1766 (matchmaker failure: one owner), rules 1 and 2). The fault
//! engine judges each fault on what the owner declares: the set in force
//! keeps a majority, the set before it too until a majority of the new set
//! serves (the durable knower), and the pool of matchmakers keeps as many
//! clean copies as the set that the owner chose last, so a lost member
//! always has a spare (`paros_journal::shard`). The machine of a lost
//! matchmaker then runs a new matchmaker under a new id
//! (`run_matchmaker_machine`, #1869 (pool refills)); it records
//! [`Event::MatchmakerJoined`](crate::event::Event::MatchmakerJoined), and the controllers offer it as a spare.
//!
//! **Wipes** (step 5 of the plan). A seed that wipes disks ([`wipes_on`])
//! also draws at least one spare node. moonpool's fault engine decides each
//! wipe on the live state, with no budget (always near the limit): each set
//! that the journal declares keeps the clean copies that its quorum system
//! asks (`keep_of`: a majority, or all but `tolerated_failures` on a grid). A wipe
//! deletes every file of the process. When the process boots again, each of
//! its nodes finds its store gone ([`Disks::wiped`]), records
//! [`Recorder::wiped`] once, and never runs again under its id: a node with
//! no identity mark does not run. It answers that it is lost instead
//! ([`run_lost`]), and so does a node whose store refused on damage.
//! The controller then moves the journal onto a spare at once. Two planted
//! breaks:
//! [`ParosJournal::rebooking_wiped`] formats the blank disk again under the
//! old id, and the judge of votes turns red; [`ParosJournal::stale_accepts`]
//! takes and answers each accept below the durable promise of a node
//! (`stale`), and the judge of votes turns red.
//!
//! The network is paros-journal-moonpool on moonpool-rpc: each task owns one
//! runtime, listening at its address, and the client of the workload owns
//! one too. So the faults of the network of moonpool reach the journal. The
//! storage is paros-journal-moonpool on moonpool-journal, on the simulated
//! disk of each process ([`disks`]): a crash, a reboot and a wipe act on
//! the files of the stores, and the stores merge their old files as they
//! run.
//!
//! This module is the only one that knows paros-journal. The judges and
//! the operations share no code with it.

pub mod agreement;
pub mod aimed_loss;
pub mod aimed_rot;
mod base_again;
pub mod column_wipe;
pub mod crossed;
pub mod disks;
pub mod full_disk;
pub mod held;
pub mod helpers;
pub mod journals;
pub mod large_files;
pub mod late_move;
pub mod lossy;
mod offers;
pub mod older_state;
pub mod owners;
pub mod planted;
pub mod record_rot;
pub mod recorded;
pub mod replica;
pub mod silence;
pub mod slow_leaver;
pub mod slow_watermarks;
pub mod stale;
pub mod starvation;
mod translate;
pub mod whole;
pub mod writers;

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{self, Either};
use futures::stream::{FuturesUnordered, StreamExt};
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::Keep;
use moonpool_sim::shard::Replica;
use moonpool_sim::{
    GroupFaults, RandomProvider, Shards, SimContext, SimProviders, SimRandomProvider,
    SimTimeProvider, SimulationBuilder, SimulationError, SimulationResult, TimeProvider,
    assert_sometimes,
};
use paros_consensus::contract::Limits;
use paros_consensus::journal::{
    Command, Entry, JournalId, LeaderUuid, Op, Request, Seq as CoreSeq,
};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, QuorumSystem};
use paros_consensus::{NodeId, Value};
use paros_journal::config::{
    Address, JournalConfig, Place, Places, REPORT_BEATS, Role, WINDOW_BYTES,
};
use paros_journal::handle::{CallError, Handle, Ticket};
use paros_journal::numbers::NoMetrics;
use paros_journal::task::{
    Observer, Policy, TaskError, run_batcher, run_controller, run_lost, run_matchmaker, run_node,
    run_proxy_leader, run_replica, run_unbatcher,
};
use paros_journal::wire::{ChangeRefusal, ClientCall, Packet, RetireWait};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, RpcNetwork, storage};

use crate::event::{CallId, Event, JournalRef, Registry, journal_key, of_journal};
use crate::judge::settle::STEADY_WINDOWS;
use crate::level::Level;
use crate::operation::{
    Answer, Block, Change, ChangeAnswer, ConfigTag, LeaderUuid as SimLeader, Operation, Seq, View,
    Writers,
};
use crate::runner::{self, Recorder, Stop, Tasks};
use crate::system::{Connection, Controllers, Driver, JournalClient, System};
use crate::topology::{Group, MOST_JOURNALS, Shape, Task, TaskId, Topology};
use crate::workload::{controller_restarts_on, helpers_lost_on, moves_on, wipes_on};
use crate::writes::WriteLimits;
use agreement::Agreement;
use crossed::{Crossed, Crossing, Strike};
use disks::{Disks, MatchmakerDisk, NodeDisk};
use held::{HeldBack, HeldSlots, Late};
use helpers::{Booked, Found, Program};
use lossy::{Loss, Lossy, LostBase};
use planted::{Break, Edge, Planted};
use recorded::{Framed, Ordered, RecordedMatchmakerStorage, RecordedNetwork, RecordedStorage};
use replica::{Borrowed, Relearned};
use silence::Progress;
use slow_leaver::Slowed;
use slow_watermarks::{SlowWatermarks, Watermarks};
use stale::{SharedStorage, StaleAccepts};
use starvation::Starving;
use whole::WholeReports;
use writers::WriterBreak;

/// The node that never learns the log under [`Break::Lag`]: a member of the
/// first configuration.
const LAGS: NodeId = NodeId(1);

/// The role of a node task of the first configuration.
const NODE: &str = "node";

/// The role of a spare node task: a node of the pool outside the first
/// configuration.
const SPARE: &str = "spare";

/// The key of the nodes that retired, in the state of the iteration.
const RETIRED: &str = "journal-sim retired nodes";

/// The key of the judges of the watermarks ([`Learners`]), in the state of the
/// iteration.
const LEARNERS: &str = "journal-sim learners";

/// The role of a matchmaker task of the first set.
const MATCHMAKER: &str = "matchmaker";

/// The role of a spare matchmaker task: a matchmaker of the pool outside
/// the first set.
const SPARE_MATCHMAKER: &str = "spare matchmaker";

/// The role of a journal controller task.
const CONTROLLER: &str = "controller";

/// The role of a batcher task (Compartmentalized Paxos §4.1).
const BATCHER: &str = "batcher";

/// The role of an unbatcher task (§4.2).
const UNBATCHER: &str = "unbatcher";

/// The role of a proxy leader task (Compartmentalized Paxos §3.1).
const PROXY_LEADER: &str = "proxy leader";

/// The counts of proxy leaders that a seed draws from: a journal with none
/// runs the Phase 2 of each slot on its leader, and a journal runs no
/// proxy leader alone.
const PROXY_LEADER_COUNTS: [usize; 3] = [0, 2, 3];

/// The role of a replica of the replica tier (Compartmentalized Paxos
/// §3.3): it learns the chosen log, answers the clients of its slots, and
/// votes in no configuration.
const REPLICA: &str = "replica";

/// The most batchers, and the most unbatchers, that a seed draws. A seed
/// draws each count from zero: a journal with none sends the requests of
/// its handle to the node it believes leads, and the replies from the
/// leader.
const MOST_BATCHERS: usize = 2;

/// The thresholds of the controllers on half of the seeds: a feedback is
/// fresh for two seconds of beats, a member is silent after two windows of
/// the leader, and a matchmaker is stuck after five seconds of beats.
const CONTROLLER_POLICY: Policy = Policy {
    max_age: 8,
    silent_windows: 2,
    install_ticks: 20,
};

/// The key of the pages of the core of a seed in its state.
const LIMITS: &str = "journal-sim core limits";

/// The pages of the core of this seed, drawn on the first call: half of
/// the seeds run the default pages (each at its ceiling, but the registry
/// page), the others draw
/// small pages of the promises, the apply walk and the client
/// table of a trim point, one to eight entries, so that each walks its
/// continuation: a `Promise` over many
/// pages, an apply walk that yields and a trim point over many pages. An
/// answer then holds as many pages of that table as a page holds rows, so
/// that a push does not bring a whole table. The
/// registry page is drawn alone, one, two or the default, so that a
/// matchmaker answer, a stop answer and a bootstrap come in many pages,
/// and a leader feedback leaves out its older prior configurations.
///
/// The recovery page stays at its ceiling, as in parosd: a leader proposes
/// one page of its recovery for each write of its disk, so a small page on a
/// hard disk holds a journal unsettled, and its heal waits, for as long as
/// the recovery has slots (about 4 slots a second with a page of 1). A
/// recovery still comes in many pages when it has more than a page of open
/// slots. consensus-sim keeps the paged walk with a page of 1.
///
/// The window is drawn alone too: a third of the seeds keep the default, which
/// no run fills, and the others keep at most 16 blocks in memory, or none. So
/// readers, peers and the core itself read old records from the disk.
///
/// The beats from one watermark report to the next are drawn alone too: a
/// quarter of the seeds keep the default, the others report on one beat of 1 to
/// 5. The aimed strikes wait for two reports (`starvation::marks_move`), and with
/// the default a run has time for one or two of them.
fn core_limits(ctx: &SimContext) -> Limits {
    if let Some(limits) = ctx.state().get::<Limits>(LIMITS) {
        return limits;
    }
    let block = WriteLimits::of(ctx).block;
    let random = ctx.random();
    let default = Limits::DEFAULT;
    let one_block = Command::single(Request::anonymous(Op::Write(Entry {
        leader: LeaderUuid::UNSET,
        seq: CoreSeq(0),
        records: vec![Value::from(vec![
            0;
            usize::try_from(block)
                .expect("a small block")
        ])],
    })));
    let mut limits = Limits {
        registry_page: [1, 2, default.registry_page][random.random_range(0..3usize)],
        window_bytes: match random.random_range(0..3u32) {
            0 => WINDOW_BYTES,
            // Room for up to 16 writes of one block.
            _ => one_block.footprint() * random.random_range(0..17u64),
        },
        report_beats: if random.random_bool(0.25) {
            REPORT_BEATS
        } else {
            random.random_range(1..6u64)
        },
        ..default
    };
    if random.random_bool(0.5) {
        limits.promise_page = random.random_range(1..9usize);
        limits.apply_page = random.random_range(1..9usize);
        limits.table_page = random.random_range(1..9usize);
        limits.table_answer = limits.table_page;
    }
    ctx.state().publish(LIMITS, limits);
    limits
}

/// How long a task keeps a learned record in memory at most, while it does not
/// wait for its disk (the time of the disk is not in it): it writes the record
/// at the first of its own beats after
/// [`Tunables::learned_wait`](paros_journal::config::Tunables::learned_wait).
/// A report of a learner writes it sooner, but no time bounds the next
/// report: a leader that waits for its disk repeats the same beat, and a
/// learner that misses the beat of a report waits for the next one
/// (`Limits::report_beats`).
fn learned_late() -> Duration {
    let tunables = paros_journal::config::Tunables::DEFAULT;
    tunables.learned_wait + tunables.tick
}

/// The key of the call bound of a seed in its state.
const HELD: &str = "journal-sim held calls";

/// How many calls, reads and readers a node of this seed holds, drawn on
/// the first call: half of the seeds keep the default, the others hold 8
/// to 64, so that the clients and the operator meet the bound and get
/// `Busy` answers.
fn held_calls(ctx: &SimContext, default: usize) -> usize {
    if let Some(held) = ctx.state().get::<usize>(HELD) {
        return held;
    }
    let random = ctx.random();
    let held = if random.random_bool(0.5) {
        default
    } else {
        random.random_range(8..65usize)
    };
    ctx.state().publish(HELD, held);
    held
}

/// The key of the batch delay of a seed in its state.
const BATCH_DELAY: &str = "journal-sim batch delay";

/// How long the batchers of this seed hold a request, drawn on the first
/// call: half of the seeds keep the delay of the tunables, and the others
/// draw one up to a beat of the nodes. A short delay sends most requests
/// alone, and a long one fills the batches and holds a request while the
/// leader changes.
fn batch_delay(ctx: &SimContext, default: Duration, beat: Duration) -> Duration {
    if let Some(delay) = ctx.state().get::<Duration>(BATCH_DELAY) {
        return delay;
    }
    let random = ctx.random();
    let delay = if random.random_bool(0.5) {
        default
    } else {
        let beat_ms = u64::try_from(beat.as_millis()).expect("a beat of some milliseconds");
        Duration::from_millis(random.random_range(0..beat_ms + 1))
    };
    ctx.state().publish(BATCH_DELAY, delay);
    delay
}

/// The key of the silence window of the replicas of a seed in its state.
const REPLICA_SILENCE: &str = "journal-sim replica silence";

/// For how long the machine of a replica of this seed is dead before another one takes
/// its place, drawn on the first call: half of the seeds keep the window of the
/// tunables, and the others draw one up to 5 seconds, so that a cut or a pause
/// moves a replica that runs still.
fn replica_silence(ctx: &SimContext, default: Duration) -> Duration {
    if let Some(silence) = ctx.state().get::<Duration>(REPLICA_SILENCE) {
        return silence;
    }
    let random = ctx.random();
    let silence = if random.random_bool(0.5) {
        default
    } else {
        Duration::from_millis(random.random_range(1_000..5_000u64))
    };
    ctx.state().publish(REPLICA_SILENCE, silence);
    silence
}

/// The key of the pace of the controllers of a seed in its state.
const PACE: &str = "journal-sim controller pace";

/// The most windows of a leader after which the controllers of a seed call a
/// member silent.
const MOST_SILENT_WINDOWS: u64 = 2;

// The quiet tail lasts twice as long, for every seed.
const _: () = assert!(2 * MOST_SILENT_WINDOWS == STEADY_WINDOWS);
const _: () = assert!(CONTROLLER_POLICY.silent_windows <= MOST_SILENT_WINDOWS);

/// The pace of the controllers of this seed, drawn on the first call:
/// their thresholds and the time between two of their beats, `None` for the
/// beat of the tunables. Half of the
/// seeds run [`CONTROLLER_POLICY`] at the beat of the tunables; the others
/// draw a feedback fresh for 1 to 8 beats, a member silent after 1 or 2
/// windows of the leader (where the judge of the quiet tail calls it silent
/// too, [`System::silent_windows`]), a matchmaker stuck after 3 to 10
/// seconds of beats, and a beat of 25 to 250 ms. A program picks
/// these, and a fast, tight controller acts while the leader still
/// recovers (rule 8) or while the configuration before a move is still in
/// force (rule 9): the journal must stay safe and heal at any pace.
fn controller_pace(ctx: &SimContext) -> (Policy, Option<Duration>) {
    if let Some((max_age, silent_windows, install_ticks, beat)) =
        ctx.state().get::<(u64, u64, u64, Option<Duration>)>(PACE)
    {
        let policy = Policy {
            max_age,
            silent_windows,
            install_ticks,
        };
        return (policy, beat);
    }
    let random = ctx.random();
    let (policy, beat) = if random.random_bool(0.5) {
        (CONTROLLER_POLICY, None)
    } else {
        let beat_ms = random.random_range(25..251u64);
        // Item M3 tells a member that missed its `Chosen` again at each
        // beat; item M2 waits a few seconds more before it replaces it.
        let install_ms = random.random_range(3_000..10_001u64);
        let policy = Policy {
            max_age: random.random_range(1..9u64),
            silent_windows: random.random_range(1..MOST_SILENT_WINDOWS + 1),
            install_ticks: install_ms.div_ceil(beat_ms),
        };
        (policy, Some(Duration::from_millis(beat_ms)))
    };
    ctx.state().publish(
        PACE,
        (
            policy.max_age,
            policy.silent_windows,
            policy.install_ticks,
            beat,
        ),
    );
    (policy, beat)
}

/// The key of the count of connections, for a fresh address for each.
const CONNECTIONS: &str = "journal-sim connections";

/// The port of the runtime of the first connection of a workload; the next
/// ones count up from it. It is above the ports of the tasks
/// (`crate::topology`), which are in processes of their own anyway.
const CLIENT_PORT: u16 = 6000;

/// A planted break: what a task sends that its disk does not cover.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Early {
    /// Each node takes an accept below its durable promise, writes the vote
    /// and answers it (`stale`).
    StaleAccept,
    /// The nodes and the replicas report slots before they are durable
    /// ([`held::HeldBack`]).
    Report(Late),
}

/// One journal of `paros-journal` on moonpool-rpc and moonpool-journal.
#[derive(Clone, Copy, Debug, Default)]
pub struct ParosJournal {
    /// Which journal of the run it is.
    journal: JournalRef,
    /// The level that the campaign runs at.
    level: Level,
    /// The planted break: a node whose disk was wiped runs again under its
    /// id, on a disk formatted again.
    rebook_wiped: bool,
    /// The planted break of what a node sends before it is durable, if any.
    early: Option<Early>,
    /// The planted break of a fault rule past the edge: the shards of the
    /// nodes need fewer copies than the journal can heal with
    /// ([`planted::past_the_edge`]).
    edge: Edge,
    /// The first configuration of the seeds ([`ParosJournal::on_a_grid`],
    /// [`ParosJournal::of_five`]).
    members: Members,
    /// Whether the wipes follow each other fast
    /// ([`ParosJournal::under_fast_wipes`]).
    fast_wipes: bool,
    /// The planted break that keeps the journal from settling ([`planted`]),
    /// if any.
    planted: Option<Break>,
    /// The planted break of the stores ([`lossy`]), if any.
    loss: Option<Loss>,
    /// The planted break of a writer rule ([`writers`]), if any. Such a
    /// journal has many writers on every seed.
    writer_break: Option<WriterBreak>,
    /// The planted break of a record that comes from another journal of the
    /// run ([`crossed`]), if any.
    crossing: Option<Crossing>,
    /// How the clients of every seed write ([`ParosJournal::of_program`]). `None`:
    /// each seed draws it.
    writers: Option<Writers>,
    /// The least size of a record that one write always holds, in bytes:
    /// the write limits of a seed are raised to it.
    record_floor: u64,
    /// The disks of the machines, and the files of the stores on them.
    storage: Storage,
    /// Each watermark reaches the readers late, once the faults stopped
    /// ([`slow_watermarks`]).
    watermarks: Option<Watermarks>,
}

/// The disks of the machines of a journal, and the files of the stores on them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Storage {
    /// The disks that each seed draws, with small files.
    #[default]
    Small,
    /// Hard disks, with small files ([`ParosJournal::on_hard_disks`]).
    HardDisks,
    /// The disks that each seed draws, with the files of parosd
    /// ([`ParosJournal::with_shipped_stores`]).
    Shipped,
}

/// The operations that a hard disk does each second.
const HARD_DISK: u64 = 100;

impl ParosJournal {
    /// The same journal as journal `journal` of a run.
    #[must_use]
    fn numbered(self, journal: JournalRef) -> Self {
        Self { journal, ..self }
    }

    /// The id of the journal.
    fn id(self) -> JournalId {
        JournalId(self.journal.0)
    }

    /// Runs the stateless `task`: a journal controller, a batcher, an
    /// unbatcher or a proxy leader. None keeps anything: a crash of its process loses only
    /// what it holds, the handles send their requests again, and a
    /// controller learns the journal again from the feedback of its tasks.
    async fn stateless<N: paros_journal::ports::Network>(
        self,
        ctx: &SimContext,
        config: &JournalConfig,
        task: &Task,
        topology: &Topology,
        network: N,
        recorder: &Recorder,
    ) -> Result<(), TaskError> {
        let clock = MoonpoolClock(ctx.time().clone());
        if task.role == CONTROLLER {
            // The controller runs each handover, so a planted break of a
            // handover lives in its network.
            let network = Ordered {
                inner: Planted::new(network, self.planted),
            };
            // The controller holds the reconfigurer of the matchmaker set:
            // its future lives on the heap.
            return Box::pin(controller(
                ctx,
                config,
                (task, topology),
                &network,
                clock,
                (self.level, self.planted),
            ))
            .await;
        }
        let role = helpers::helper_role(topology, task).expect("a helper");
        let _serving = recorder.serves();
        let network = RecordedNetwork::new(network, recorder.clone(), Arc::new(|| {}));
        match role {
            Role::Batcher(index) => run_batcher(config, index, network, clock).await,
            Role::ProxyLeader(index) => {
                let _runs = Booked::of(ctx.state(), self.journal).proxy_runs();
                run_proxy_leader(config, index, network).await
            }
            Role::Unbatcher(index) => run_unbatcher(config, index, network).await,
            _ => unreachable!("a helper has one of these roles"),
        }
    }

    /// Runs the helper `task` (a batcher, an unbatcher or a proxy leader) at
    /// each place that it gets ([`helpers`]), until a runtime stops. An old
    /// one runs beside the new one until its own program reads that it was
    /// replaced. A process that starts again can start the old one first: a
    /// machine starts its tasks from its own disk, before it reads the
    /// bookings.
    async fn run_helper(
        &self,
        role: Role,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: &Recorder,
    ) -> Result<(), Stop> {
        let booked = Booked::of(ctx.state(), self.journal);
        let serve =
            |generation| self.serve_helper((role, generation), task, topology, ctx, recorder);
        let mut newest = booked.generation(role);
        let mut running = FuturesUnordered::new();
        if newest > 1 && ctx.random().random_bool(0.5) {
            running.push(serve(newest - 1));
        }
        running.push(serve(newest));
        loop {
            let look = ctx.time().sleep(Duration::from_millis(helpers::LOOK_MS));
            if running.is_empty() {
                look.await.map_err(stopped)?;
            } else if let Either::Left((Some(ended), _)) =
                future::select(running.next(), pin!(look)).await
            {
                ended?;
            }
            let now = booked.generation(role);
            if now > newest {
                newest = now;
                assert_sometimes!(
                    !running.is_empty(),
                    "journal-sim: a helper that was replaced runs beside the new one"
                );
                running.push(serve(newest));
            }
        }
    }

    /// Runs the helper `task` at its place of `generation` until it must stop
    /// ([`helpers::leaves`]).
    async fn serve_helper(
        &self,
        (role, generation): (Role, u64),
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: &Recorder,
    ) -> Result<(), Stop> {
        if Booked::of(ctx.state(), self.journal).is_lost(role, generation) {
            return Ok(());
        }
        let config = self.config(ctx, topology);
        let here = helpers::helper_at(task, generation);
        let address = task_address(&here);
        let here_now = Place {
            generation,
            address: address.clone(),
        };
        // The first place is no news.
        let _news = config.move_task(role, here_now);
        let (runtime, network) = runtime(ctx, &config, &here.address, &address).await?;
        let serves = pin!(beside(
            runtime,
            self.stateless(ctx, &config, task, topology, network, recorder),
        ));
        let loses = helpers_lost_on(self.level);
        let leaves = pin!(helpers::leaves(ctx, &config, (role, generation), loses));
        match future::select(serves, leaves).await {
            Either::Left((ran, _)) => ran.map_err(stopped)?.map_err(task_stopped),
            Either::Right(_) => Ok(()),
        }
    }

    /// The configuration that a node reads. With the break of a kept list, the
    /// news of the program reach another one.
    fn config_of_node(self, config: JournalConfig) -> JournalConfig {
        match self.planted {
            Some(Break::KeepsOldList) => JournalConfig {
                places: Places::default(),
                ..config
            },
            _ => config,
        }
    }

    /// The network of a node, as the run sees it: the planted break of a
    /// change, the check that every configuration in force is declared,
    /// and the recorder of its promises, votes and reports.
    fn node_network<N>(
        self,
        id: NodeId,
        network: N,
        ctx: &SimContext,
        config: &JournalConfig,
        recorder: Recorder,
        retiring: Arc<dyn Fn() + Send + Sync>,
    ) -> RecordedNetwork<Declared<Planted<Starving<Slowed<N>>>>> {
        let (state, task) = (ctx.state(), node_task(id));
        let slowed = Slowed::new(network, state, self.journal, task);
        RecordedNetwork::new(
            Declared {
                recorder: recorder.clone(),
                inner: Planted::new(
                    Starving::new(slowed, state, self.journal, task),
                    self.planted.filter(|planted| match planted {
                        Break::Lag => id == LAGS,
                        Break::ReplicaLag => false,
                        _ => true,
                    }),
                ),
                shards: ctx.shards(),
                hosts: Self::declared_hosts(config),
                undeclared: Undeclared::of(ctx.state(), self.journal),
                asked: Asked::of(ctx.state(), self.journal, &config.members),
                keep: paros_journal::shard::keep_of(config),
                edge: self.edge,
            },
            recorder,
            retiring,
        )
    }

    /// The host of each node, as the journal declares it. Each later node
    /// of a machine ([`incarnation`]) is at the address of its own task.
    fn declared_hosts(config: &JournalConfig) -> std::collections::BTreeMap<NodeId, String> {
        config
            .nodes
            .iter()
            .flat_map(|(id, address)| {
                let task = node_task(*id).0;
                let first = paros_journal_moonpool::address::host(address);
                (0..INCARNATIONS).map(move |n| {
                    let host = incarnation_host(&first, n);
                    (node_id(TaskId(task + n * STRIDE)), host)
                })
            })
            .collect()
    }

    /// The journal with the planted break `planted`, which keeps one kind
    /// of change from ever ending. The judge of the quiet tail must turn
    /// red on it.
    #[must_use]
    pub fn planted(planted: Break) -> Self {
        Self {
            planted: Some(planted),
            ..Self::default()
        }
    }

    /// The journal with the planted break of a fault rule past the edge: the
    /// shards of the nodes need no copy, so the fault engine may wipe a
    /// majority of a configuration, or every spare. The journal itself does
    /// not change. A judge of the chain or of liveness must turn red on it.
    #[must_use]
    pub fn past_the_edge() -> Self {
        Self {
            edge: Edge::NoCopy,
            ..Self::default()
        }
    }

    /// The journal with the planted break of a fault rule one store past the
    /// edge: each shard of the nodes needs one copy fewer than the journal
    /// declares, so the fault engine may take one store more than the
    /// quorum system tolerates. A judge of the chain or of liveness must
    /// turn red on it.
    #[must_use]
    pub fn one_past_the_edge() -> Self {
        Self {
            edge: Edge::OneMore,
            ..Self::default()
        }
    }

    /// The same journal, run on an acceptor grid in every seed, and never
    /// as a single journal: a control aims its planted break at grids. From
    /// the wipe level on, a nemesis asks for wipes of a whole column of the
    /// grid ([`column_wipe`]), with a planted break or without.
    #[must_use]
    pub fn on_a_grid(self) -> Self {
        Self {
            members: Members::Grid,
            ..self
        }
    }

    /// The same journal, with five members and three spares in every seed: a
    /// control aims its planted break at a configuration that outlives two
    /// failures. From the wipe level on, each seed also makes the strike
    /// `aim`, and no other strike of [`Aim`].
    #[must_use]
    pub fn of_five(self, aim: Aim) -> Self {
        Self {
            members: Members::Five(aim),
            ..self
        }
    }

    /// The same journal, wiped several times a second at a level that wipes
    /// disks. The fault engine takes each wipe that the rules of the shards
    /// allow, so it is at the edge of the rules most of the time.
    #[must_use]
    pub fn under_fast_wipes(self) -> Self {
        Self {
            fast_wipes: true,
            ..self
        }
    }

    /// The same journal on machines whose disks do [`HARD_DISK`] operations each
    /// second in every seed, and whose learners keep no old record in memory.
    /// The quiet tail reads it while a program writes one block after the other:
    /// each page is many old records, read beside the commits.
    #[must_use]
    pub fn on_hard_disks(self) -> Self {
        Self {
            storage: Storage::HardDisks,
            ..self
        }
    }

    /// The same journal on stores with the file sizes that parosd ships: a file
    /// pair of 64 MiB, a growth step of 256 KiB, an open that reads 1 MiB of
    /// hints at once. The other journals have pairs of 64 KiB, so that a run fills
    /// many.
    #[must_use]
    pub fn with_shipped_stores(self) -> Self {
        Self {
            storage: Storage::Shipped,
            ..self
        }
    }

    /// The disks of the tasks of this journal.
    fn disks(self, ctx: &SimContext) -> Disks {
        let disks = Disks::of(ctx.state(), self.journal);
        if self.storage == Storage::Shipped {
            disks.with_files(storage::JournalConfig::default())
        } else {
            disks
        }
    }

    /// The journal whose acceptors answer each reader after the read window,
    /// once the faults stopped ([`slow_watermarks`]). With
    /// [`Watermarks::Forgotten`], the judge of prompt answers must turn red.
    #[must_use]
    pub fn with_watermarks(watermarks: Watermarks) -> Self {
        Self {
            watermarks: Some(watermarks),
            ..Self::default()
        }
    }

    /// The journal with the planted break of a wiped node that comes back
    /// under its old id. The judge of votes must turn red on it.
    #[must_use]
    pub fn rebooking_wiped() -> Self {
        Self {
            rebook_wiped: true,
            ..Self::default()
        }
    }

    /// The journal with many writers on every seed, and the planted break
    /// `planted` of a writer rule in the handle's network. A judge must
    /// turn red on it.
    #[must_use]
    pub fn writer_break(planted: WriterBreak) -> Self {
        Self {
            writer_break: Some(planted),
            ..Self::default()
        }
    }

    /// The journal with the planted break `crossing`: a record of another
    /// journal of the run comes into it. A judge of this journal must turn
    /// red on it. It needs a run of several journals
    /// ([`journals::ParosJournals`]).
    #[must_use]
    pub fn crossed(crossing: Crossing) -> Self {
        Self {
            crossing: Some(crossing),
            ..Self::default()
        }
    }

    /// How the clients of the seed write: as many writers on every seed of a
    /// planted break of a writer rule, else drawn once.
    fn writers(self, ctx: &SimContext) -> Writers {
        let forced = self.writer_break.map(|_| Writers::Many).or(self.writers);
        writers::mode(ctx, self.journal, forced)
    }

    /// The journal of a program that writes it as `writers`, on every seed. The write limits of every seed hold a record of
    /// `record_floor` bytes: a program has a record that it cannot split.
    #[must_use]
    pub fn of_program(writers: Writers, record_floor: u64) -> Self {
        Self {
            writers: Some(writers),
            record_floor,
            ..Self::default()
        }
    }

    /// The configuration of the journal that `topology` runs, with the write
    /// limits of the seed raised to the least record.
    fn config(self, ctx: &SimContext, topology: &Topology) -> JournalConfig {
        // The tier is checked against the quorum system of the journal, so
        // it comes after it.
        let replicas = topology
            .tasks
            .iter()
            .filter(|task| task.role == REPLICA)
            .map(task_address);
        let mut config = journal_config(ctx, self.id(), topology)
            .with_quorum(quorum_of(ctx, self.journal))
            .with_replicas(replicas);
        let floor = usize::try_from(self.record_floor).expect("a record of a few bytes");
        config.tunables.write_bytes = config.tunables.write_bytes.max(floor);
        if self.storage == Storage::HardDisks {
            config.limits.window_bytes = 0;
        }
        // The break of a lost page needs a bootstrap of more than one page.
        if self.planted == Some(Break::LostPage) {
            config.limits.registry_page = 1;
        }
        // A task starts with every leave that the cell asked so far, as parosd builds
        // its configuration from the description of the journal
        // (`paros_control::cell::Description::config`): a controller that starts again
        // knows each leave booked before its start, and takes none of them for a spare.
        let booked = Booked::of(ctx.state(), self.journal);
        for node in booked.leaving() {
            config.leave_node(node);
        }
        for matchmaker in booked.matchmakers_leaving() {
            config.leave_matchmaker(matchmaker);
        }
        config
    }

    /// Opens a handle of the journal on the machine of `ctx`, a process or a
    /// workload, on a network runtime of its own. `call_timeout` replaces the
    /// time that the handle waits for an answer. The first handle of a run
    /// declares the first configuration to the fault engine.
    ///
    /// # Errors
    ///
    /// The network runtime of the handle does not start.
    pub async fn open(
        self,
        ctx: &SimContext,
        call_timeout: Option<Duration>,
    ) -> SimulationResult<Opened> {
        let topology = runner::topology(ctx, &self).of_journal(self.journal);
        // The number of the connection for its journal, and a port that no
        // connection of another journal takes.
        let number = of_journal::<Arc<AtomicU64>>(ctx.state(), CONNECTIONS, self.journal)
            .fetch_add(1, Ordering::Relaxed);
        let port = number
            .checked_mul(u64::from(MOST_JOURNALS))
            .and_then(|port| port.checked_add(self.journal.0 - 1))
            .and_then(|port| u16::try_from(port).ok())
            .and_then(|port| CLIENT_PORT.checked_add(port))
            .ok_or_else(|| stopped("no client port is left on this machine"))?;
        let socket = format!("{}:{port}", ctx.my_ip());
        let address = paros_journal_moonpool::address(
            socket.parse().map_err(stopped)?,
            &format!("client-{number}"),
        );
        let mut config = self.config(ctx, &topology);
        if let Some(call_timeout) = call_timeout {
            config.tunables.call_timeout = call_timeout;
        }
        let (driver, network) = runtime(ctx, &config, &socket, &address).await?;
        if number == 0 {
            // Until a leader declares the configurations in force, the
            // simulation keeps the first one whole.
            paros_journal::shard::declare_first(&config, paros_journal_moonpool::address::host);
        }
        let network = writers::Writers::new(
            Crossed::new(
                SlowWatermarks::new(network, self.watermarks, ctx, self.journal, &config),
                self.crossing,
                ctx,
                self.journal,
            ),
            self.writer_break,
            number,
            ctx,
            self.journal,
            &config,
        );
        let waits = Arc::clone(&network.waits);
        let progress = network.progress.clone();
        let (handle, receiver) = Handle::new(
            config.clone(),
            address,
            network,
            MoonpoolClock(ctx.time().clone()),
            &MoonpoolRandom(ctx.random().clone()),
        );
        // The connection ends when its network stops: the handle has no
        // way to send or to hear an answer any more.
        let driver = async move {
            let _ = beside(driver, receiver.run()).await;
        };
        Ok(Opened {
            handle,
            waits,
            progress,
            config,
            driver: Box::pin(driver),
        })
    }

    /// The journal with the planted break `loss` of the stores: a store
    /// loses one kind of write in silence. The judge of the stores must turn
    /// red on it.
    #[must_use]
    pub fn losing(loss: Loss) -> Self {
        Self {
            loss: Some(loss),
            ..Self::default()
        }
    }

    /// The journal with the planted break of a stale accept: a node writes
    /// and answers an accept below its durable promise. The judge of votes
    /// must turn red on it.
    #[must_use]
    pub fn stale_accepts() -> Self {
        Self {
            early: Some(Early::StaleAccept),
            ..Self::default()
        }
    }

    /// The planted break of an early report, if any.
    fn late(&self) -> Option<Late> {
        match self.early {
            Some(Early::Report(late)) => Some(late),
            _ => None,
        }
    }

    /// The journal with the planted break of an early report: the nodes and
    /// the replicas report slots that their disks do not hold yet. The judge
    /// of the watermarks ([`held`]) must turn red on it.
    #[must_use]
    pub fn reports_early(late: Late) -> Self {
        Self {
            early: Some(Early::Report(late)),
            ..Self::default()
        }
    }
}

/// The node id of task `task`: ids start at one.
fn node_id(task: TaskId) -> NodeId {
    NodeId(u64::from(task.0) + 1)
}

/// The task of node `id`: a task of the topology, or an incarnation of
/// one ([`incarnation`]).
///
/// # Panics
///
/// When `id` is zero or above 65,536: no journal under test has one.
#[must_use]
pub fn node_task(id: NodeId) -> TaskId {
    TaskId(u16::try_from(id.0 - 1).expect("a node id of a task"))
}

/// The task ids of the incarnations of one machine are `STRIDE` apart:
/// incarnation `n` of task `t` is task `t + n * STRIDE`, above every task
/// of the topology.
const STRIDE: u16 = 1024;

/// The task of the topology whose machine runs task `id`: `id` itself, or the
/// task that `id` is a later incarnation of ([`incarnation`]).
fn machine_task(topology: &Topology, id: TaskId) -> Option<&Task> {
    topology
        .tasks
        .iter()
        .find(|task| task.id.0 == id.0 % STRIDE)
}

/// How many nodes, or matchmakers, one machine runs at most in one
/// iteration: the port of
/// each one (`PORT + id` of the topology) must fit a `u16`.
const INCARNATIONS: u16 = 50;

/// The host, as the journal declares it, of incarnation `n` of the node
/// whose first incarnation is at `host` (`ip:port`): the same ip, the port
/// of the incarnation ([`incarnation`]).
fn incarnation_host(host: &str, n: u16) -> String {
    let socket: std::net::SocketAddr = host
        .parse()
        .expect("a node of the topology is at an ip:port");
    let port = n
        .checked_mul(STRIDE)
        .and_then(|offset| socket.port().checked_add(offset))
        .expect("the port of an incarnation fits a u16");
    std::net::SocketAddr::new(socket.ip(), port).to_string()
}

/// Incarnation `n` of the machine of node or matchmaker task `task`: its
/// node or matchmaker after the stores of `n` of them on the machine were
/// lost (#1869 (pool refills)). It
/// is a task of its own, with its own id (so its own node id and acceptor
/// id), the same role and process, and its own port. Incarnation 0 is the
/// task itself.
fn incarnation(task: &Task, n: u16) -> Task {
    assert!(
        task.id.0 < STRIDE,
        "a task of the topology has an id below the stride of the incarnations"
    );
    let offset = n
        .checked_mul(STRIDE)
        .expect("the id of an incarnation fits a u16");
    let (ip, port) = task
        .address
        .rsplit_once(':')
        .expect("the topology gives each task an ip:port");
    let port: u16 = port.parse().expect("a port of the topology");
    Task {
        id: TaskId(task.id.0 + offset),
        role: task.role,
        process: task.process,
        address: format!(
            "{ip}:{}",
            port.checked_add(offset)
                .expect("the port of an incarnation fits a u16")
        ),
    }
}

/// The nodes that retired in this iteration. A retired node never runs
/// again: the runner does not start it at the next boot of its process.
#[derive(Clone, Default)]
struct Retired(Arc<Mutex<BTreeSet<TaskId>>>);

impl Retired {
    fn of(state: &moonpool_sim::StateHandle, journal: JournalRef) -> Self {
        of_journal(state, RETIRED, journal)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<TaskId>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The judge of the watermarks of each node and replica, which outlives the
/// boots of its process.
#[derive(Clone, Default)]
struct Learners(Arc<Mutex<BTreeMap<TaskId, HeldSlots>>>);

impl Learners {
    fn of(state: &moonpool_sim::StateHandle, journal: JournalRef) -> Self {
        of_journal(state, LEARNERS, journal)
    }

    fn judge(&self, task: TaskId) -> HeldSlots {
        let mut judges = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        judges.entry(task).or_default().clone()
    }
}

/// Runs matchmaker `task` on its store, beside the driver of its runtime,
/// until it stops.
async fn serve_matchmaker(
    ctx: &SimContext,
    config: &JournalConfig,
    task: &Task,
    store: Lossy<MatchmakerDisk>,
    driver: Runtime,
    network: SimNetwork,
    recorder: &Recorder,
) -> Result<Result<(), TaskError>, io::Error> {
    let storage =
        RecordedMatchmakerStorage::new(store, recorder, Agreement::matchmaker(ctx, recorder));
    let network = RecordedNetwork::new(network, recorder.clone(), Arc::new(|| {}));
    // A large future: it lives on the heap.
    let id = matchmaker_id(task.id);
    let clock = MoonpoolClock(ctx.time().clone());
    let matchmaker = Box::pin(run_matchmaker(config, id, storage, network, clock));
    beside(driver, matchmaker).await
}

/// `serve`, the run of matchmaker `task`. With [`Break::EndsWhenAsked`], it ends
/// with no error once the program wants the matchmaker out.
async fn ends_when_asked<T>(
    planted: Option<Break>,
    ctx: &SimContext,
    config: &JournalConfig,
    task: &Task,
    serve: impl Future<Output = Result<Result<(), T>, io::Error>>,
) -> Result<Result<(), T>, io::Error> {
    if planted != Some(Break::EndsWhenAsked) {
        return serve.await;
    }
    let asked = asked_to_leave(ctx, config, matchmaker_id(task.id));
    match future::select(pin!(serve), pin!(asked)).await {
        Either::Left((ran, _)) => ran,
        Either::Right(((), _)) => Ok(Ok(())),
    }
}

/// How often a matchmaker of [`Break::EndsWhenAsked`] looks whether its program wants
/// it out: much less than a beat of its controllers, so that it ends before they act.
const ASKED_LOOK: Duration = Duration::from_millis(50);

/// Ends once the program wants `matchmaker` out of the journal
/// ([`Break::EndsWhenAsked`]).
async fn asked_to_leave(ctx: &SimContext, config: &JournalConfig, matchmaker: MatchmakerId) {
    while !config.matchmakers_leaving().contains(&matchmaker) {
        if ctx.time().sleep(ASKED_LOOK).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// The key of [`Joined`] in the state of the iteration.
const JOINED: &str = "journal-sim joined";

/// The later nodes and matchmakers of the machines ([`incarnation`]) that
/// ran in this iteration, in the state of the iteration: each one is recorded as
/// joined once, at its first boot, and not again after a restart of its
/// process.
#[derive(Clone, Default)]
struct Joined(Arc<Mutex<BTreeSet<TaskId>>>);

impl Joined {
    fn of(state: &moonpool_sim::StateHandle, journal: JournalRef) -> Self {
        of_journal(state, JOINED, journal)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<TaskId>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The key of [`Undeclared`] in the state of the iteration.
const UNDECLARED: &str = "journal-sim undeclared";

/// Each node whose loss its machine told the journal
/// (`paros_journal::shard::lose_node`), with the number of declarations of the
/// run before that call. From that one on, no declaration names the node, and
/// each one before it does: the judges of the declarations read both.
#[derive(Clone, Default)]
struct Undeclared(Arc<Mutex<std::collections::BTreeMap<NodeId, usize>>>);

impl Undeclared {
    fn of(state: &moonpool_sim::StateHandle, journal: JournalRef) -> Self {
        of_journal(state, UNDECLARED, journal)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<NodeId, usize>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The hosts of `members` that declaration `at` of the run names, sorted:
    /// `hosts` gives the host of each node.
    fn declared<'a>(
        &self,
        members: &[NodeId],
        at: usize,
        hosts: &'a std::collections::BTreeMap<NodeId, String>,
    ) -> Vec<&'a str> {
        let undeclared = self.lock();
        let named = members
            .iter()
            .filter(|id| undeclared.get(id).is_none_or(|since| at < *since));
        let named = named.filter_map(|id| hosts.get(id)).map(String::as_str);
        let named: BTreeSet<&str> = named.collect();
        named.into_iter().collect()
    }
}

/// The key of [`Asked`] in the state of the iteration.
const ASKED: &str = "journal-sim asked configurations";

/// The members of each configuration that a run can have: the first one, and
/// the target of each move that reached a node, in order of the ids.
#[derive(Clone, Default)]
struct Asked(Arc<Mutex<BTreeSet<Vec<NodeId>>>>);

impl Asked {
    fn of(state: &moonpool_sim::StateHandle, journal: JournalRef, first: &[NodeId]) -> Self {
        let asked: Self = of_journal(state, ASKED, journal);
        asked.add(first);
        asked
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<Vec<NodeId>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(&self, members: &[NodeId]) {
        // A call can name a node twice; its target has it once.
        let members: BTreeSet<NodeId> = members.iter().copied().collect();
        self.lock().insert(members.into_iter().collect());
    }
}

/// The key of the log of the controllers, in the state of the iteration.
const CONTROLLERS: &str = "journal-sim controllers";

/// The longest life of a controller task in a seed that restarts it, apart
/// from the restarts of its process: a third of the faulty phase. The
/// shortest is two beats of the controller ([`controller`]).
const CONTROLLER_LIFETIME_MAX: Duration = Duration::from_secs(10);

/// What the controllers did, in the state of the iteration: each start,
/// and the time of the last move that each controller ordered. It survives reboots.
#[derive(Clone, Default)]
struct ControllerLog(Arc<Mutex<ControllerRecords>>);

#[derive(Default)]
struct ControllerRecords {
    /// Each start of a controller task, with the length of the event
    /// stream when it started ([`Controllers::starts`]).
    starts: Vec<(TaskId, usize)>,
    /// The time of the last move that each controller task ordered.
    orders: std::collections::BTreeMap<TaskId, u64>,
    /// Each move ordered, with the start of its run ([`Controllers::moves`]).
    moves: Vec<(Vec<TaskId>, usize)>,
    /// The steps of each handover that each run sent ([`owners`]).
    owners: owners::Owners,
}

impl ControllerLog {
    fn of(state: &moonpool_sim::StateHandle, journal: JournalRef) -> Self {
        of_journal(state, CONTROLLERS, journal)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ControllerRecords> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Controller `task`, in its run that started at place `started` of
    /// the stream, ordered a move onto `members` at `now`. Another
    /// controller that ordered one less than a beat before ordered it in
    /// the same beat.
    fn order(&self, task: TaskId, started: usize, members: Vec<TaskId>, now: u64, beat: u64) {
        let mut records = self.lock();
        records.moves.push((members, started));
        let together = records
            .orders
            .iter()
            .any(|(other, at)| *other != task && now.saturating_sub(*at) < beat);
        if together {
            assert_sometimes!(
                true,
                "journal-sim: two controllers ordered a move in the same beat"
            );
        }
        records.orders.insert(task, now);
    }
}

/// The network of a controller: it logs each move that the controller
/// orders (a reconfiguration call to the leader) and each step of a
/// handover that it sends ([`owners`]), and forwards everything.
/// Two moves in one beat are the case that the compare-and-set of the
/// leader settles. The time is the clock of the controller's process, which
/// drifts from the cut level on: a mark, never a judge, reads it.
struct Watched<'a, N> {
    inner: &'a N,
    task: TaskId,
    /// The place in the stream where this run started.
    started: usize,
    log: ControllerLog,
    registry: Registry,
    time: SimTimeProvider,
    beat: u64,
    /// The judge of the nodes that this run moves the journal onto.
    offers: offers::Offers,
    /// The latest configuration that a report named, for the planted break
    /// of a controller that takes the report of a member for the one of a
    /// spare ([`Break::MemberIsSpare`]).
    believes: Option<Mutex<planted::Latest>>,
    /// The reports that the controller hears again, for the planted break of a
    /// controller that takes a silent node for one that answers
    /// ([`Break::HearsTheSilent`]).
    echoes: Option<Mutex<planted::Echoes>>,
}

impl<N: paros_journal::ports::Network> paros_journal::ports::Network for Watched<'_, N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        self.offers.sends(&packet);
        if let Packet::Call {
            call: ClientCall::Reconfigure { members, .. },
            ..
        } = &packet
        {
            let now = u64::try_from(self.time.now().as_millis()).unwrap_or(u64::MAX);
            let members = members.iter().map(|id| node_task(*id)).collect();
            self.log
                .order(self.task, self.started, members, now, self.beat);
        }
        self.log
            .lock()
            .owners
            .send((self.task, self.started), &packet, &self.registry);
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        let echoes = self.echoes.as_ref();
        let echoes = || echoes.map(|all| all.lock().unwrap_or_else(PoisonError::into_inner));
        if let Some(echo) = echoes().and_then(|mut echoes| echoes.copy()) {
            return Ok(echo);
        }
        let mut packet = self.inner.receive().await?;
        self.offers.received(&packet);
        if let Some(mut echoes) = echoes() {
            echoes.hears(&packet);
        }
        if let Some(latest) = &self.believes {
            let mut latest = latest.lock().unwrap_or_else(PoisonError::into_inner);
            latest.tell(&mut packet);
        }
        Ok(packet)
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}

/// Runs the controller `task` until its network fails. The task logs each
/// start. In a seed that restarts its controllers
/// ([`controller_restarts_on`]), the task also starts again with no memory
/// after a drawn time, from two beats to [`CONTROLLER_LIFETIME_MAX`], or at
/// the first beat after moonpool wipes a process, apart from the restarts
/// of its process, until the quiet tail: there the faults stop, and the run
/// keeps its memory so that the journal can settle. In a quiet gap of a run
/// in waves, the life stops and goes on in the next window. The restart at a wipe
/// steers the heal to a run that remembers nothing from before the wipe.
async fn controller<N: paros_journal::ports::Network>(
    ctx: &SimContext,
    config: &JournalConfig,
    (task, topology): (&Task, &Topology),
    network: &N,
    clock: MoonpoolClock<SimTimeProvider>,
    (level, planted): (Level, Option<Break>),
) -> Result<(), paros_journal::task::TaskError> {
    let (policy, tick) = controller_pace(ctx);
    let tick = tick.unwrap_or(config.tunables.controller_tick);
    let mut config = config.clone();
    config.tunables.controller_tick = tick;
    let journal = JournalRef(config.journal.0);
    let log = ControllerLog::of(ctx.state(), journal);
    let registry = Registry::of(ctx.state(), journal);
    let booked = Booked::of(ctx.state(), journal);
    let restarts = controller_restarts_on(level);
    let beat = u64::try_from(tick.as_millis()).unwrap_or(u64::MAX);
    let lifetimes = u64::try_from((2 * tick).as_millis()).unwrap_or(u64::MAX)
        ..u64::try_from(CONTROLLER_LIFETIME_MAX.as_millis()).unwrap_or(u64::MAX);
    loop {
        let started = registry.len();
        {
            let mut records = log.lock();
            let before = records
                .starts
                .iter()
                .rev()
                .find(|(other, _)| *other == task.id)
                .copied();
            records.owners.start(before);
            records.starts.push((task.id, started));
        }
        let offers = offers::Offers::new(policy.max_age);
        let watched = Watched {
            inner: network,
            task: task.id,
            started,
            log: log.clone(),
            registry: registry.clone(),
            time: ctx.time().clone(),
            beat,
            offers: offers.clone(),
            believes: planted
                .filter(|planted| *planted == Break::MemberIsSpare)
                .map(|_| Mutex::default()),
            echoes: planted
                .filter(|planted| *planted == Break::HearsTheSilent)
                .map(|_| Mutex::default()),
        };
        let found = Found::new(ctx);
        let run = run_controller(
            &config,
            node_id(task.id),
            watched,
            clock.clone(),
            MoonpoolRandom(ctx.random().clone()),
            policy,
            Observer {
                metrics: NoMetrics,
                decided: |decision: &_, silent: &_| {
                    offers.decides(decision);
                    let now = u64::try_from(ctx.time().now().as_millis()).unwrap_or(u64::MAX);
                    let due = found.due(silent, now, registry.quiet());
                    booked.replace(&due, topology, &registry, now);
                },
            },
        );
        if !restarts || registry.is_ending() {
            return run.await;
        }
        let lifetime = Duration::from_millis(ctx.random().random_range(lifetimes.clone()));
        let wiped = disks::last_wipe_ms(ctx, u64::MAX);
        // A life counts only while the faults run: in a quiet gap the task
        // keeps its memory, and its life goes on in the next window.
        let life = async {
            let mut left = lifetime;
            while !left.is_zero() {
                let before = ctx.time().now();
                // A sleep fails when the run stops: the task then keeps its
                // life until its network fails, as no time passes any more.
                if ctx.time().sleep(tick.min(left)).await.is_err() {
                    return future::pending().await;
                }
                if registry.is_ending() {
                    return;
                }
                if !registry.quiet() {
                    left = left.saturating_sub(ctx.time().now().saturating_sub(before));
                }
                if disks::last_wipe_ms(ctx, u64::MAX) != wiped {
                    assert_sometimes!(true, "journal-sim: a controller task restarts at a wipe");
                    return;
                }
            }
        };
        match future::select(std::pin::pin!(run), std::pin::pin!(life)).await {
            Either::Left((ran, _)) => return ran,
            // A life that ends in the quiet tail does not restart: the run
            // goes on with its memory.
            Either::Right(((), run)) if registry.is_ending() => return run.await,
            Either::Right(_) => {
                assert_sometimes!(true, "journal-sim: a controller task restarted");
            }
        }
    }
}

/// The index of the batcher, unbatcher or proxy leader `task` in the
/// configuration of the journal: its place among the tasks of its role.
fn stateless_index(topology: &Topology, task: &Task) -> usize {
    topology
        .tasks
        .iter()
        .filter(|other| other.role == task.role)
        .position(|other| other.id == task.id)
        .expect("a task of the topology")
}

/// The matchmaker id of task `task`.
fn matchmaker_id(task: TaskId) -> MatchmakerId {
    MatchmakerId(u64::from(task.0))
}

/// The task of matchmaker `id`.
///
/// # Panics
///
/// When `id` is above 65,535: no journal under test has one.
#[must_use]
pub fn matchmaker_task(id: MatchmakerId) -> TaskId {
    TaskId(u16::try_from(id.0).expect("a matchmaker id of a task"))
}

/// The address of `task` in the journal: the socket of its runtime, then
/// its role and id.
fn task_address(task: &Task) -> Address {
    let socket = task
        .address
        .parse()
        .expect("the topology gives each task an ip:port");
    paros_journal_moonpool::address(socket, &format!("{}-{}", task.role, task.id.0))
}

/// The configuration of the journal that `topology` runs: the nodes and
/// the spares are the pool, the nodes the first configuration; the
/// matchmakers and the spare matchmakers are the matchmaker pool, the
/// matchmakers the first set.
fn journal_config(ctx: &SimContext, journal: JournalId, topology: &Topology) -> JournalConfig {
    let limits = WriteLimits::of(ctx);
    let tasks = |roles: &'static [&'static str]| {
        topology
            .tasks
            .iter()
            .filter(move |task| roles.contains(&task.role))
            .map(|task| (task.id, task_address(task)))
    };
    let mut config = JournalConfig::new(
        journal,
        tasks(&[NODE, SPARE]).map(|(id, address)| (node_id(id), address)),
        tasks(&[MATCHMAKER, SPARE_MATCHMAKER]).map(|(id, address)| (matchmaker_id(id), address)),
    )
    .with_members(tasks(&[NODE]).map(|(id, _)| node_id(id)))
    .with_matchmaker_members(tasks(&[MATCHMAKER]).map(|(id, _)| matchmaker_id(id)))
    .with_controllers(tasks(&[CONTROLLER]).map(|(id, address)| (node_id(id), address)))
    .with_batchers(
        tasks(&[BATCHER]).map(|(_, address)| address),
        tasks(&[UNBATCHER]).map(|(_, address)| address),
    )
    .with_proxy_leaders(tasks(&[PROXY_LEADER]).map(|(_, address)| address));
    config.tunables.write_records = usize::try_from(limits.records).expect("a limit of a seed");
    config.tunables.write_bytes = usize::try_from(limits.bytes).expect("a limit of a seed");
    config.tunables.held_calls = held_calls(ctx, config.tunables.held_calls);
    config.tunables.batch_delay =
        batch_delay(ctx, config.tunables.batch_delay, config.tunables.tick);
    config.tunables.replica_silence = replica_silence(ctx, config.tunables.replica_silence);
    config.limits = core_limits(ctx);
    config
}

/// The network of a task or a client in the simulation.
type SimNetwork = Framed<RpcNetwork<SimProviders>>;

/// Starts a moonpool-rpc runtime at `socket` with the endpoints of the
/// journal, and gives the network of `me` on it. The caller polls the
/// driver beside the work that uses the network.
///
/// The runtime runs with the frame of the journal
/// (`paros_journal_moonpool::rpc_config`). A packet above the frame fails
/// the seed ([`Framed`]).
async fn runtime(
    ctx: &SimContext,
    config: &JournalConfig,
    socket: &str,
    me: &Address,
) -> SimulationResult<(Runtime, SimNetwork)> {
    let rpc_config = paros_journal_moonpool::rpc_config(config, RpcConfig::default());
    let (driver, rpc) = RpcDriver::listen(ctx.providers().clone(), socket, rpc_config.clone())
        .await
        .map_err(stopped)?;
    let network = JournalRpc::register(&rpc, &rpc_config)
        .map_err(stopped)?
        .network(config, me)
        .map_err(stopped)?;
    let program = Program::new(ctx, config);
    let network = Framed {
        inner: network,
        program: program.clone(),
    };
    Ok((Runtime { driver, program }, network))
}

/// The network runtime of a task or a client, and its program, which tells
/// it where the helpers of the journal run ([`helpers`]).
struct Runtime {
    driver: RpcDriver<SimProviders>,
    program: Program,
}

/// Runs `work` beside the runtime of `driver`, until `work` ends. A runtime
/// that stops first is an error: the work has no network any more.
async fn beside<T>(
    runtime: Runtime,
    work: impl std::future::Future<Output = T>,
) -> Result<T, io::Error> {
    let program = std::pin::pin!(runtime.program.run());
    let driver = std::pin::pin!(async move {
        match future::select(pin!(runtime.driver.run()), program).await {
            Either::Left((error, _)) => error,
            Either::Right((never, _)) => match never {},
        }
    });
    let work = std::pin::pin!(work);
    match future::select(work, driver).await {
        Either::Left((result, _)) => Ok(result),
        Either::Right((error, _)) => Err(error),
    }
}

fn stopped(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// The stop of a task whose store failed with `error`: an operating
/// failure of the disk restarts the process, a storage I/O past its time
/// limit is a hung disk ([`Stop::Hung`]), and a refusal of the store fails
/// the seed. A node's refusal on evidence of damage never gets here:
/// the task lost its state ([`damaged`]). A refusal while a store formats
/// (the program's first boot of the task) or on a broken rule of the store
/// is a finding.
fn disk(error: io::Error) -> Stop {
    if storage::refuses(&error) {
        Stop::Broken(stopped(error))
    } else if error.kind() == io::ErrorKind::TimedOut {
        Stop::Hung(error.to_string())
    } else {
        if error.kind() == io::ErrorKind::StorageFull {
            assert_sometimes!(true, "journal-sim: a task stops on a full disk");
        }
        Stop::Disk(error.to_string())
    }
}

/// The stop of a task of paros-journal: a failure of its storage is a
/// failure of the disk ([`disk`]); every other stop breaks the contract.
fn task_stopped(error: TaskError) -> Stop {
    match error {
        TaskError::Storage(error) => disk(error),
        other => Stop::Broken(stopped(other)),
    }
}

/// The nodes lost for good in this run: wiped (also before the wipe
/// reaches their next boot), blank, with a store that refused on damage,
/// ruined by the record rot (also before the node reads the damage), or
/// whose copy of the node pool moonpool's fault engine counts as lost
/// (damage that the node reads only at its next load). Each node of a
/// machine counts, the first one and each later one that joined
/// ([`incarnation`]). Empty before the topology is drawn.
fn lost_nodes(ctx: &SimContext, journal: JournalRef) -> BTreeSet<TaskId> {
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return BTreeSet::new();
    };
    let disks = Disks::of(ctx.state(), journal);
    let joined = Joined::of(ctx.state(), journal).lock().clone();
    let damaged = ctx
        .shards()
        .lost(&paros_journal::shard::node_pool(JournalId(journal.0)));
    topology
        .tasks
        .iter()
        .filter(|task| task.role == NODE || task.role == SPARE)
        .flat_map(|task| {
            let ip = &topology.processes[task.process];
            let later = joined
                .iter()
                .copied()
                .filter(move |id| id.0 % STRIDE == task.id.0);
            std::iter::once(task.id)
                .chain(later)
                .map(move |id| (id, ip))
        })
        .filter(|(id, ip)| {
            disks.gone(ctx, *id, ip)
                || ip
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| damaged.contains(&ip))
        })
        .map(|(id, _)| id)
        .collect()
}

/// The matchmakers lost for good in this run, each incarnation of a
/// machine ([`incarnation`]) on its own: wiped (also before the wipe
/// reaches their next boot), blank, with a store that refused on damage,
/// or whose copy of the matchmaker pool moonpool's fault engine counts as
/// lost (damage that the store reads only at its next boot). Empty before
/// the topology is drawn.
fn lost_matchmakers(ctx: &SimContext, journal: JournalRef) -> BTreeSet<TaskId> {
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return BTreeSet::new();
    };
    let disks = Disks::of(ctx.state(), journal);
    let joined = Joined::of(ctx.state(), journal).lock().clone();
    let damaged = ctx
        .shards()
        .lost(&paros_journal::shard::matchmaker_pool(JournalId(journal.0)));
    topology
        .tasks
        .iter()
        .filter(|task| task.role == MATCHMAKER || task.role == SPARE_MATCHMAKER)
        .flat_map(|task| {
            let ip = &topology.processes[task.process];
            let later = joined
                .iter()
                .copied()
                .filter(move |id| id.0 % STRIDE == task.id.0);
            std::iter::once(task.id)
                .chain(later)
                .map(move |id| (id, ip))
        })
        .filter(|(id, ip)| {
            disks.gone(ctx, *id, ip)
                || ip
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| damaged.contains(&ip))
        })
        .map(|(id, _)| id)
        .collect()
}

/// Does a target of `nodes` keep what `quorum` needs of nodes outside
/// `lost` ([`paros_journal::shard::keep_for`]: a majority, or all but the
/// failures that a grid tolerates)? A repeated node counts once.
fn quorum_kept(quorum: QuorumSystem, lost: &BTreeSet<TaskId>, nodes: &[TaskId]) -> bool {
    let nodes: BTreeSet<TaskId> = nodes.iter().copied().collect();
    let kept = nodes.iter().filter(|node| !lost.contains(node)).count();
    kept >= paros_journal::shard::keep_for(quorum, nodes.len()).needs(nodes.len())
}

/// Does `task` stay down in this iteration? A retired node and a task
/// whose store refused on damage never run again under their id; a task
/// whose disk moonpool wiped ([`Disks::wiped`]) is recorded once, and its
/// run refuses the blank disk. A matchmaker that lost its store is lost
/// for good, as a node is: it holds no identity mark, and the owner of the
/// set replaces it with a spare (#1766 (matchmaker failure: one owner),
/// rule 1).
fn stays_down(
    task: &Task,
    ctx: &SimContext,
    disks: &Disks,
    retired: &Retired,
    recorder: &Recorder,
) -> bool {
    let journal = JournalId(recorder.journal().0);
    if retired.lock().contains(&task.id) {
        return true;
    }
    let node = task.role == NODE || task.role == SPARE;
    if disks.wiped(ctx, task.id, ctx.my_ip()) && disks.wipe(task.id) {
        if node {
            recorder.wiped();
            assert_sometimes!(
                ctx.shards()
                    .get(&paros_journal::shard::nodes(journal))
                    .is_some_and(|nodes| nodes.is_moving()),
                "journal-sim: a wipe is seen during a move"
            );
        } else {
            recorder.matchmaker_lost();
            assert_sometimes!(true, "journal-sim: a matchmaker loses its disk");
            let shards = ctx.shards();
            let sets = paros_journal::shard::matchmaker_sets(journal);
            assert_sometimes!(
                shards
                    .names()
                    .iter()
                    .filter(|name| name.starts_with(&sets))
                    .any(|name| shards.get(name).is_some_and(|set| set.is_moving())),
                "journal-sim: a matchmaker is wiped while a set is published"
            );
        }
    }
    // A task whose store refused on damage lost its state: it never runs
    // again under its id, as a wiped task.
    disks.damaged(task.id)
}

/// How many processes a seed gives the nodes and the spare nodes: three
/// nodes and a spare to heal a wiped disk onto at least, five nodes and
/// three spares at most.
const NODE_PROCESSES: std::ops::RangeInclusive<usize> = 4..=8;

/// The node processes of a run on a grid on every seed
/// ([`ParosJournal::on_a_grid`]): the smallest grid, 2 by 2, and a spare.
const GRID_NODE_PROCESSES: std::ops::RangeInclusive<usize> = 5..=8;

/// The node processes of a run of five members on every seed
/// ([`ParosJournal::of_five`]): the five and three spares.
const FIVE_NODE_PROCESSES: std::ops::RangeInclusive<usize> = 8..=8;

/// The spare nodes of a run on a grid on every seed that plants
/// [`Edge::OneMore`], at least. The break leaves the rule of the node pool
/// alone, and the pool refuses the loss of a node that no spare replaces: with
/// one spare, the fault engine never takes the one store more.
const SPARES_PAST_THE_EDGE: usize = 2;

/// The node processes of such a run: the smallest grid and
/// [`SPARES_PAST_THE_EDGE`].
const GRID_NODE_PROCESSES_PAST_THE_EDGE: std::ops::RangeInclusive<usize> = 6..=8;

/// How many processes a seed gives the matchmakers and the spare
/// matchmakers: three matchmakers and a spare at least, five and two
/// spares at most. Each seed has a spare matchmaker (#1766 (matchmaker
/// failure: one owner), open point 5), so the fault engine can take a
/// matchmaker and the owner can replace it.
const MATCHMAKER_PROCESSES: std::ops::RangeInclusive<usize> = 4..=7;

/// How many processes a seed gives the journal controllers, one controller
/// each: two or three (#1766 (matchmaker failure: one owner), open point
/// 4), so that the owner of a handover can change.
const CONTROLLER_PROCESSES: std::ops::RangeInclusive<usize> = 2..=3;

/// How many processes a seed gives the replicas: two or three, one for each
/// replica, so each replica, a copy of the shard of the tier, is on its own
/// machine. A seed runs one replica on each of them, when they are more
/// than the failures that the first configuration tolerates; otherwise it
/// runs no tier (two processes and five members), and its nodes learn alone.
const REPLICA_PROCESSES: std::ops::RangeInclusive<usize> = 2..=3;

/// The share of the seeds that run a single journal: one node, no copy
/// elsewhere (`paros_journal::config::Replication::Single`).
const SINGLE_ODDS: f64 = 0.125;

/// The share of the replicated seeds whose journal runs an acceptor grid
/// (Compartmentalized Paxos §3.2) when its processes hold one.
const GRID_ODDS: f64 = 0.3;

/// The grids that a seed draws from, as (rows, columns): each tolerates
/// one failure, so a seed that wipes has the one spare it needs.
const GRIDS: [(usize, usize); 3] = [(2, 2), (2, 3), (3, 2)];

/// The strike that a run makes in every seed, from the wipe level on
/// ([`ParosJournal::of_five`], [`ParosJournal::on_a_grid`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Aim {
    /// The only learners of a slot lose their disks ([`aimed_loss`]).
    Learners,
    /// The journal moves onto nodes that lag ([`late_move`]). It has no replica
    /// tier.
    LateMove,
    /// The nodes of one column of the grid lose their disks at one instant
    /// ([`column_wipe`]). It strikes on a grid only.
    Column,
    /// The journal needs a spare while a node that left does not know it yet
    /// ([`slow_leaver`]).
    SlowLeaver,
    /// A base that a scrub wrote again reads damaged for one boot, and then
    /// right again above slots that the node cleared ([`base_again`]), from the
    /// rot level on.
    OldBase,
}

/// The first configuration of the seeds of a campaign.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Members {
    /// Each seed draws it: a share of the replicated seeds run a grid
    /// ([`GRID_ODDS`]).
    #[default]
    Swarm,
    /// Every seed whose node processes hold a grid runs one, and no seed
    /// runs a single journal.
    Grid,
    /// Every seed runs a majority of five members, with three spares.
    Five(Aim),
}

/// The key of the quorum system of a journal in the state of the run,
/// drawn with the topology.
const QUORUM: &str = "journal-sim quorum system";

/// Publishes `quorum` as the quorum system of `journal` in this run.
fn publish_quorum(ctx: &SimContext, journal: JournalRef, quorum: QuorumSystem) {
    ctx.state().publish(&journal_key(QUORUM, journal), quorum);
}

/// The quorum system of `journal` in this run, which its topology drew.
///
/// # Panics
///
/// Before the topology of the run is drawn: a bug of the simulation.
fn quorum_of(ctx: &SimContext, journal: JournalRef) -> QuorumSystem {
    ctx.state()
        .get::<QuorumSystem>(&journal_key(QUORUM, journal))
        .expect("the topology draws the quorum system of each journal")
}

/// The most failures, one or two, that a set of `2f + 1` members on at most
/// `processes` processes survives.
fn most_failures(processes: usize) -> usize {
    assert!(processes >= 3, "a set needs three processes");
    ((processes - 1) / 2).min(2)
}

#[async_trait]
impl Tasks for ParosJournal {
    fn journals(&self) -> Vec<JournalRef> {
        vec![self.journal]
    }

    /// Four groups of processes, each on machines of its own: the nodes
    /// and the spare nodes, which hold the data and declare it (`shard!`
    /// of the leader); the matchmakers and the spare matchmakers, whose set
    /// and pool the journal controller declares; the journal controllers,
    /// which hold nothing and take any fault at random (#1766 (matchmaker
    /// failure: one owner), open point 4); and the other stateless tasks
    /// (the batchers, the unbatchers and the proxy leaders), which take
    /// any fault at random too. The replicas follow the shard of their tier
    /// (`paros_journal::shard::replicas`), which the leader declares with
    /// the nodes. The nodes, the matchmakers, the controllers and the replicas are spread: each
    /// runs on a machine of its own, as a placement of a journal puts them,
    /// so each copy of a shard is on its own machine, and the loss of one
    /// machine takes one controller. The batchers, the unbatchers and the
    /// proxy leaders share their machines.
    fn groups(&self) -> Vec<Group> {
        vec![
            Group {
                name: "nodes",
                roles: &[NODE, SPARE],
                processes: match (self.members, self.edge) {
                    (Members::Swarm, _) => NODE_PROCESSES,
                    (Members::Grid, Edge::OneMore) => GRID_NODE_PROCESSES_PAST_THE_EDGE,
                    (Members::Grid, _) => GRID_NODE_PROCESSES,
                    (Members::Five(_), _) => FIVE_NODE_PROCESSES,
                },
                faults: GroupFaults::Dynamic,
                spread: true,
            },
            Group {
                name: "matchmakers",
                roles: &[MATCHMAKER, SPARE_MATCHMAKER],
                processes: MATCHMAKER_PROCESSES,
                faults: GroupFaults::Dynamic,
                spread: true,
            },
            Group {
                name: "controllers",
                roles: &[CONTROLLER],
                processes: CONTROLLER_PROCESSES,
                faults: GroupFaults::Random,
                spread: true,
            },
            Group {
                name: "replicas",
                roles: &[REPLICA],
                processes: REPLICA_PROCESSES,
                faults: GroupFaults::Dynamic,
                spread: true,
            },
            Group {
                name: "stateless",
                roles: &[BATCHER, UNBATCHER, PROXY_LEADER],
                processes: 1..=2,
                faults: GroupFaults::Random,
                spread: false,
            },
        ]
    }

    fn draw(&self, ctx: &SimContext) -> Shape {
        let wipes = wipes_on(self.level);
        // Each node and each matchmaker has a process of its own, so the
        // processes of a group bound its tasks. A seed that wipes disks has
        // a spare to heal onto, and a seed whose operator moves the journal
        // has a spare to move onto: with none, every move it draws names
        // the members in force.
        let node_processes = Topology::processes_in(ctx, "nodes");
        let least_spares = if self.members == Members::Grid && self.edge == Edge::OneMore {
            SPARES_PAST_THE_EDGE
        } else {
            usize::from(wipes || moves_on(self.level))
        };
        let grids: Vec<(usize, usize)> = GRIDS
            .into_iter()
            .filter(|(rows, cols)| rows * cols + least_spares <= node_processes)
            .collect();
        assert!(
            self.members != Members::Grid || !grids.is_empty(),
            "a run on a grid on every seed has the processes of a 2 by 2 grid and its spares"
        );
        let grid_odds = match self.members {
            Members::Swarm => GRID_ODDS,
            Members::Grid => 1.0,
            Members::Five(_) => 0.0,
        };
        // Swarm: a seed in `SINGLE_ODDS` runs a single journal
        // (`Replication::Single`): one node, which no move ever leaves.
        // The fault engine takes no copy that the shard needs, so the one
        // node only reboots; the moves of the operator are refused.
        let (quorum, nodes) =
            if self.members == Members::Swarm && ctx.random().random_bool(SINGLE_ODDS) {
                (QuorumSystem::Majority, 1)
            } else if !grids.is_empty() && ctx.random().random_bool(grid_odds) {
                // Swarm: an acceptor grid. Every configuration of the journal
                // has this shape, and every move of the operator names as many
                // nodes.
                let (rows, cols) = grids[ctx.random().random_range(0..grids.len())];
                (QuorumSystem::Grid { rows, cols }, rows * cols)
            } else if matches!(self.members, Members::Five(_)) {
                (QuorumSystem::Majority, 5)
            } else {
                let f = ctx
                    .random()
                    .random_range(1..most_failures(node_processes - least_spares) + 1);
                (QuorumSystem::Majority, 2 * f + 1)
            };
        publish_quorum(ctx, self.journal, quorum);
        // Half of the seeds take every spare that the processes hold: an
        // operator retires a spare only while another stays, so a seed
        // with one spare never retires a node.
        let most_spares = (node_processes - nodes).min(3);
        let spares = if matches!(self.members, Members::Five(_)) || ctx.random().random_bool(0.5) {
            most_spares
        } else {
            ctx.random().random_range(least_spares..most_spares + 1)
        };
        let matchmaker_processes = Topology::processes_in(ctx, "matchmakers");
        let m = ctx
            .random()
            .random_range(1..most_failures(matchmaker_processes - 1) + 1);
        let matchmakers = 2 * m + 1;
        let spare_matchmakers = ctx
            .random()
            .random_range(1..(matchmaker_processes - matchmakers).min(2) + 1);
        // Every seed runs its controllers, as a journal does: one on each
        // process of their group.
        let controllers = Topology::processes_in(ctx, "controllers");
        // Swarm: zero to two batchers and zero to two unbatchers. A handle
        // that forgets a silent batcher needs another one to pass it over
        // for.
        let least = match self.writer_break {
            Some(WriterBreak::ForgetsSilence) => MOST_BATCHERS,
            _ => 0,
        };
        let batchers = ctx.random().random_range(least..MOST_BATCHERS + 1);
        let unbatchers = ctx.random().random_range(0..MOST_BATCHERS + 1);
        // Swarm: zero, two or three proxy leaders, more than the failures
        // that the first configuration tolerates (a tier of `f + 1` or
        // more, `AcceptorConfig::try_with_counts`).
        let failures = quorum.tolerated_failures(nodes);
        let counts: Vec<usize> = PROXY_LEADER_COUNTS
            .into_iter()
            .filter(|count| *count == 0 || *count > failures)
            .collect();
        let proxy_leaders = counts[ctx.random().random_range(0..counts.len())];
        // A tier of one replica on each process of the group, when it has
        // more replicas than the failures that the first configuration
        // tolerates ([`REPLICA_PROCESSES`]). With a tier, a move waits for no
        // node that lags, so a run that aims at that wait has none.
        let replica_processes = Topology::processes_in(ctx, "replicas");
        let tier = self.members != Members::Five(Aim::LateMove);
        let replicas = if tier && replica_processes > failures {
            replica_processes
        } else {
            0
        };
        let mut roles = vec![NODE; nodes];
        roles.extend(vec![SPARE; spares]);
        roles.extend(vec![MATCHMAKER; matchmakers]);
        roles.extend(vec![SPARE_MATCHMAKER; spare_matchmakers]);
        roles.extend(vec![CONTROLLER; controllers]);
        roles.extend(vec![BATCHER; batchers]);
        roles.extend(vec![UNBATCHER; unbatchers]);
        roles.extend(vec![PROXY_LEADER; proxy_leaders]);
        roles.extend(vec![REPLICA; replicas]);
        Shape {
            roles,
            // The journal declares its own shards: its leader knows which
            // nodes hold the data after each change of members.
            holders: Vec::new(),
            // In the group of the nodes, the nodes of the first
            // configuration take the processes first, so a fault hits the
            // data as often as it can.
            first: vec![NODE],
        }
    }

    async fn run(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: Recorder,
    ) -> Result<(), Stop> {
        let empty = self.planted == Some(Break::EmptyReplica);
        if task.role != CONTROLLER || (self.edge == Edge::Within && !empty) {
            return self.run_task(task, topology, ctx, recorder).await;
        }
        let served = pin!(self.run_task(task, topology, ctx, recorder));
        let declares = pin!(async {
            if empty {
                planted::names_no_replica(ctx, self.id()).await;
            } else {
                planted::past_the_edge(ctx, self.id(), self.edge).await;
            }
        });
        match future::select(served, declares).await {
            Either::Left((ended, _)) => ended,
            Either::Right(((), served)) => served.await,
        }
    }
}

impl ParosJournal {
    /// Runs `task` until it ends.
    async fn run_task(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: Recorder,
    ) -> Result<(), Stop> {
        if task.role == NODE || task.role == SPARE {
            return self.run_machine(task, topology, ctx, &recorder).await;
        }
        if task.role == REPLICA {
            return self.run_replica(task, topology, ctx, &recorder).await;
        }
        if task.role == MATCHMAKER || task.role == SPARE_MATCHMAKER {
            return self
                .run_matchmaker_machine(task, topology, ctx, &recorder)
                .await;
        }
        if let Some(role) = helpers::helper_role(topology, task) {
            return Box::pin(self.run_helper(role, task, topology, ctx, &recorder)).await;
        }
        let config = self.config(ctx, topology);
        match self.run_one(task, topology, ctx, recorder, &config).await? {
            Ended::Lost | Ended::Rests => {
                ctx.shutdown().cancelled().await;
                Ok(())
            }
        }
    }
}

impl ParosJournal {
    /// Runs replica `task` of the replica tier at each place that it gets
    /// ([`helpers`]), until a runtime stops. The store of an old place stays until the
    /// new replica holds as much, so each place whose store is there runs, also
    /// after the process starts again.
    async fn run_replica(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: &Recorder,
    ) -> Result<(), Stop> {
        let role = Role::Replica(stateless_index(topology, task));
        let booked = Booked::of(ctx.state(), self.journal);
        let serve =
            |generation| self.serve_replica((role, generation), task, topology, ctx, recorder);
        let mut newest = 0;
        let mut running = FuturesUnordered::new();
        loop {
            let now = booked.generation(role);
            let places = newest + 1..=now;
            running.extend(
                places
                    .filter(|generation| !booked.has_left(role, *generation))
                    .map(serve),
            );
            newest = now;
            let look = ctx.time().sleep(Duration::from_millis(helpers::LOOK_MS));
            match future::select(running.next(), pin!(look)).await {
                Either::Left((Some(ended), _)) => ended?,
                Either::Left((None, look)) => look.await.map_err(stopped)?,
                Either::Right(_) => {}
            }
        }
    }

    /// Runs the replica `role` at its place of `generation`, until the program may
    /// delete its store: the replica at a newer place holds as much. A replica whose
    /// store refused on damage, at a level that damages disks, runs again at once
    /// on a new store under the same index, on the same runtime, as a replica whose
    /// disk a wipe emptied does at its next boot ([`Disks::replica`]): it holds no
    /// promise and no vote, and catches up from the nodes. A former replica that
    /// lost its store has nothing to give, and ends. At a level with honest disks,
    /// damage is a finding ([`task_stopped`]).
    async fn serve_replica(
        &self,
        (role, generation): (Role, u64),
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: &Recorder,
    ) -> Result<(), Stop> {
        let booked = Booked::of(ctx.state(), self.journal);
        let index = stateless_index(topology, task);
        let here = helpers::helper_at(task, generation);
        let address = task_address(&here);
        let mut config = self.config(ctx, topology);
        config.replicas[index] = address.clone();
        let here_now = Place {
            generation,
            address: address.clone(),
        };
        // The first place is no news.
        let _news = config.move_task(role, here_now);
        let disks = self.disks(ctx);
        let (driver, network) = runtime(ctx, &config, &here.address, &address).await?;
        let held = Learners::of(ctx.state(), self.journal).judge(here.id);
        let network =
            RecordedNetwork::new(network, recorder.clone(), Arc::new(|| {})).holding(held.clone());
        let planted = self
            .planted
            .filter(|planted| *planted == Break::ReplicaLag && index == 0);
        let network = Planted::new(network, planted);
        let _serving = recorder.serves();
        let newest = || booked.generation(role) == generation;
        let opened = || booked.runs(role, generation);
        let replica = async {
            let mut lost = false;
            loop {
                // Until the store loads, the replica holds nothing.
                if newest() {
                    recorder.replica_holds(0);
                } else if lost || disks.loses_replica(ctx, here.id) {
                    let dropped = disks.drop_replica(ctx, here.id, index, &config).await;
                    dropped.map_err(disk)?;
                    booked.leaves(role, generation);
                    return Ok(());
                }
                let (inner, again) = disks
                    .replica(ctx, here.id, index, &config, lost)
                    .await
                    .map_err(disk)?;
                let store = Relearned {
                    inner,
                    again,
                    held: held.clone(),
                    recorder: recorder.clone(),
                    newest: &newest,
                    opened: &opened,
                };
                let store = HeldBack::new(store, self.late());
                let clock = MoonpoolClock(ctx.time().clone());
                let network = Borrowed(&network);
                let run = run_replica(&config, index, store, network, clock, |_| {});
                match Box::pin(run).await {
                    Err(TaskError::Storage(error))
                        if storage::is_damage(&error) && self.level.damages_disks() =>
                    {
                        // A replica is not lost with its store (no event,
                        // unlike a node): it starts again empty.
                        lost = true;
                    }
                    Err(error) => return Err(task_stopped(error)),
                    Ok(()) => {
                        // The new one holds as much. A crash in the delete leaves
                        // files, so the next start of the process deletes them.
                        let dropped = disks.drop_replica(ctx, here.id, index, &config).await;
                        dropped.map_err(disk)?;
                        booked.leaves(role, generation);
                        return Ok(());
                    }
                }
            }
        };
        Box::pin(beside(driver, replica)).await.map_err(stopped)?
    }
}

/// How a task of [`ParosJournal::run_one`] ended.
enum Ended {
    /// The node or the matchmaker lost its store for good: it checked that
    /// its store refuses, and it never runs again under its id.
    Lost,
    /// The task retired, or stops for good in this iteration for another
    /// reason.
    Rests,
}

impl Ended {
    /// [`Ended::Lost`] when `lost`, else [`Ended::Rests`].
    fn lost_if(lost: bool) -> Self {
        if lost { Self::Lost } else { Self::Rests }
    }
}

impl ParosJournal {
    /// Runs `task` (a node of one incarnation of its machine, a
    /// matchmaker or a stateless task) under `config`, until it ends: a
    /// node or a matchmaker that lost its store for good ends
    /// [`Ended::Lost`], once it checked that its store refuses; a task that
    /// retired or stopped for good ends [`Ended::Rests`].
    async fn run_one(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: Recorder,
        config: &JournalConfig,
    ) -> Result<Ended, Stop> {
        let config = config.clone();
        let disks = self.disks(ctx);
        let retired = Retired::of(ctx.state(), self.journal);
        let node = task.role == NODE || task.role == SPARE;
        let matchmaker = task.role == MATCHMAKER || task.role == SPARE_MATCHMAKER;
        if stays_down(task, ctx, &disks, &retired, &recorder) {
            // A node or a matchmaker whose store refused on damage is lost.
            return Ok(Ended::lost_if(
                (node || matchmaker) && disks.damaged(task.id),
            ));
        }
        // A node with no identity mark never runs under its id: `run_node`
        // refuses its blank disk (below), its machine is a new node now, and
        // the journal heals onto a spare.
        let blank = node && disks.blank(task.id);
        if blank && self.rebook_wiped {
            disks
                .format_again(ctx, task.id, config.node_config(node_id(task.id)))
                .await
                .map_err(disk)?;
        }
        let blank = blank && !self.rebook_wiped;
        let (driver, network) = runtime(ctx, &config, &task.address, &task_address(task)).await?;
        let clock = MoonpoolClock(ctx.time().clone());
        let ran = if task.role == CONTROLLER {
            let stateless = self.stateless(ctx, &config, task, topology, network, &recorder);
            Box::pin(beside(driver, stateless)).await
        } else if matchmaker {
            let ran = self.matchmaker_runs(ctx, &config, task, driver, network, &recorder);
            match Box::pin(ran).await? {
                Some(ran) => ran,
                None => return Ok(Ended::Lost),
            }
        } else {
            let config = self.config_of_node(config);
            let id = node_id(task.id);
            let storage = self
                .node_store(ctx, &disks, task, &config, &recorder)
                .await?;
            // The node is retired once its answer `Retired` leaves: a crash
            // of the process right after it boots the node no more (the
            // early exit above), so the event is recorded here, once.
            let retiring = {
                let (retired, id, recorder) = (retired.clone(), task.id, recorder.clone());
                Arc::new(move || {
                    if retired.lock().insert(id) {
                        recorder.retired();
                    }
                })
            };
            let network = self
                .node_network(id, network, ctx, &config, recorder.clone(), retiring)
                .judging(storage.whole.clone())
                .holding(storage.held.clone());
            let storage = HeldBack::new(storage, self.late());
            let program = driver.program.clone();
            let random = MoonpoolRandom(ctx.random().clone());
            let node = async {
                let ran = if self.early == Some(Early::StaleAccept) {
                    let storage = SharedStorage::new(storage);
                    let network = StaleAccepts::new(network, storage.clone(), id, &config);
                    let network = program.hears(network, self.planted);
                    Box::pin(run_node(
                        &config, id, storage, network, clock, random, NoMetrics,
                    ))
                    .await
                } else {
                    let network = program.hears(network, self.planted);
                    Box::pin(run_node(
                        &config, id, storage, network, clock, random, NoMetrics,
                    ))
                    .await
                };
                if blank {
                    return ran;
                }
                if ran.is_ok() {
                    // The node retired: it never runs again in this
                    // iteration. Its runtime stays up, so that the answer
                    // to the retirement leaves.
                    if retired.lock().insert(task.id) {
                        recorder.retired();
                    }
                    ctx.shutdown().cancelled().await;
                }
                ran
            };
            // The node holds its core and its handover: a large future,
            // kept on the heap.
            Box::pin(beside(driver, node)).await
        };
        let ran = ran.map_err(stopped)?;
        if blank {
            // A node must refuse its blank disk, and nothing else: then it
            // never runs again under its id in this iteration of the
            // workload, and answers that it is lost.
            refused_blank(ran, node_id(task.id), task)?;
        } else if let Err(TaskError::Storage(ref error)) = ran
            && storage::is_damage(error)
            && self.level.damages_disks()
        {
            // A store that refused on damage lost its task, a node or a
            // matchmaker alike, at a level that damages disks; at a level
            // with honest disks, and for any other refusal, it is a
            // finding (`task_stopped`). A node or a matchmaker then answers that it is lost.
            damaged(&disks, task, node, &recorder);
        } else {
            return ran.map_err(task_stopped).map(|()| Ended::Rests);
        }
        Ok(Ended::lost_if(node || matchmaker))
    }

    /// Runs matchmaker `task` under `config` until it ends. `None` when its store was
    /// blank: it refused it, and it never runs again under its id. A matchmaker that
    /// ends with no error ended on a release.
    async fn matchmaker_runs(
        &self,
        ctx: &SimContext,
        config: &JournalConfig,
        task: &Task,
        driver: Runtime,
        network: SimNetwork,
        recorder: &Recorder,
    ) -> Result<Option<Result<Result<(), TaskError>, io::Error>>, Stop> {
        let disks = self.disks(ctx);
        let lost = disks.blank(task.id);
        let store = disks.matchmaker(ctx, task.id).await.map_err(disk)?;
        let store = Lossy::new(store, self.loss);
        let serve = Box::pin(serve_matchmaker(
            ctx, config, task, store, driver, network, recorder,
        ));
        let ran = ends_when_asked(self.planted, ctx, config, task, serve).await;
        if matches!(ran, Ok(Ok(()))) {
            recorder.released();
        }
        if lost {
            // A matchmaker must refuse its blank disk, and nothing else: then it never
            // runs again under its id.
            refused_blank_store(ran.map_err(stopped)?, task)?;
            return Ok(None);
        }
        Ok(Some(ran))
    }

    /// The store of node `task`, recorded, with the planted break of the
    /// stores, if any.
    async fn node_store(
        &self,
        ctx: &SimContext,
        disks: &Disks,
        task: &Task,
        config: &JournalConfig,
        recorder: &Recorder,
    ) -> Result<RecordedStorage<Lossy<NodeDisk>>, Stop> {
        let node = config.node_config(node_id(task.id));
        let inner = disks.node(ctx, task.id, node).await.map_err(disk)?;
        Ok(RecordedStorage {
            inner: Lossy::new(inner, self.loss),
            recorder: recorder.clone(),
            agreement: Agreement::node(ctx, recorder),
            whole: WholeReports::new(ctx, recorder),
            held: Learners::of(ctx.state(), self.journal).judge(task.id),
            sealed_damaged: false,
            base: LostBase::default(),
            damaged: BTreeSet::new(),
        })
    }

    /// Runs the machine of node `task`: its node, and after each loss of
    /// the store of a node, a new node under a new id
    /// ([`incarnation`]), as an operator hands the machine to the journal
    /// again (#1869 (pool refills)). The new node runs with the
    /// `JournalConfig` of the journal and its own id and address, and
    /// announces itself to the controllers, which offer it as a spare. Each
    /// node that lost its store answers that it is lost ([`serve_lost`])
    /// until the iteration ends. A node that retired ends the machine: an
    /// operator took it out of the journal.
    async fn run_machine(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: &Recorder,
    ) -> Result<(), Stop> {
        let base = self.config(ctx, topology);
        let joined = Joined::of(ctx.state(), self.journal);
        let mut lost = FuturesUnordered::new();
        for n in 0.. {
            assert!(
                n < INCARNATIONS,
                "the machine of task {} lost the stores of {INCARNATIONS} nodes in one iteration",
                task.id.0
            );
            let node = incarnation(task, n);
            let mut config = base.clone();
            let recorder = recorder.incarnation(node.id);
            if n > 0 {
                config.nodes.insert(node_id(node.id), task_address(&node));
            }
            let previous: Vec<Task> = (0..n).map(|m| incarnation(task, m)).collect();
            let ended = {
                let run = std::pin::pin!(async {
                    if n > 0 && !joined.lock().contains(&node.id) {
                        let disks = self.disks(ctx);
                        for lost in &previous {
                            disks.clear_node(ctx, lost.id).await.map_err(disk)?;
                        }
                        assert_sometimes!(
                            true,
                            "journal-sim: a lost node's machine joins under a new id"
                        );
                        joined.lock().insert(node.id);
                        recorder.joined();
                    }
                    self.run_one(&node, topology, ctx, recorder, &config).await
                });
                beside_lost(run, &mut lost).await?
            };
            match ended {
                Ended::Lost if !self.rebook_wiped => {
                    // Before the machine joins again: from now on no shard
                    // counts a copy of this node.
                    let host = paros_journal_moonpool::address::host;
                    Undeclared::of(ctx.state(), self.journal)
                        .lock()
                        .entry(node_id(node.id))
                        .or_insert_with(|| ctx.shards().events().len());
                    paros_journal::shard::lose_node(&config, node_id(node.id), host);
                    lost.push(serve_lost(ctx, config, Role::Node(node_id(node.id)), node));
                }
                // The planted break formats the blank disk again under the
                // old id, so the machine runs no new node; a node that
                // retired ends the machine.
                Ended::Lost => {
                    lost.push(serve_lost(ctx, config, Role::Node(node_id(node.id)), node));
                    break;
                }
                Ended::Rests => break,
            }
        }
        while let Some(served) = lost.next().await {
            served?;
        }
        ctx.shutdown().cancelled().await;
        Ok(())
    }
}

impl ParosJournal {
    /// Runs the machine of matchmaker `task`: its matchmaker, and after
    /// each loss of the store of a matchmaker, a new matchmaker under a new
    /// id ([`incarnation`]), as an operator hands the machine to the journal
    /// again (#1869 (pool refills)). The new matchmaker runs with the
    /// `JournalConfig` of the journal and its own id and address, and
    /// announces itself to the controllers, which offer it as a spare
    /// matchmaker. A matchmaker that lost its store answers that it is lost
    /// ([`serve_lost`]).
    async fn run_matchmaker_machine(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: &Recorder,
    ) -> Result<(), Stop> {
        let host = paros_journal_moonpool::address::host;
        let base = self.config(ctx, topology);
        let joined = Joined::of(ctx.state(), self.journal);
        let mut lost = FuturesUnordered::new();
        for n in 0.. {
            assert!(
                n < INCARNATIONS,
                "the machine of task {} lost the stores of {INCARNATIONS} matchmakers in one \
                 iteration",
                task.id.0
            );
            let matchmaker = incarnation(task, n);
            let id = matchmaker_id(matchmaker.id);
            let mut config = base.clone();
            let recorder = recorder.incarnation(matchmaker.id);
            if n > 0 {
                config.matchmakers.insert(id, task_address(&matchmaker));
                if !joined.lock().contains(&matchmaker.id) {
                    let previous: Vec<Task> = (0..n).map(|m| incarnation(task, m)).collect();
                    let disks = self.disks(ctx);
                    for lost in &previous {
                        disks.clear_matchmaker(ctx, lost.id).await.map_err(disk)?;
                    }
                    assert_sometimes!(
                        true,
                        "journal-sim: a lost matchmaker's machine joins under a new id"
                    );
                    joined.lock().insert(matchmaker.id);
                    recorder.matchmaker_joined();
                }
                let address = task_address(&matchmaker);
                paros_journal::shard::join_matchmaker(&config, id, address, host);
            }
            let ended = {
                let run = self.run_one(&matchmaker, topology, ctx, recorder, &config);
                beside_lost(std::pin::pin!(run), &mut lost).await?
            };
            match ended {
                Ended::Lost => {
                    paros_journal::shard::lose_matchmaker(&config, id);
                    let role = Role::Matchmaker(id);
                    lost.push(serve_lost(ctx, config, role, matchmaker));
                }
                Ended::Rests => break,
            }
        }
        while let Some(served) = lost.next().await {
            served?;
        }
        ctx.shutdown().cancelled().await;
        Ok(())
    }
}

/// Runs `run`. The tasks of the machine that lost their store answer meanwhile:
/// each one answers until the iteration ends, so one that ends first ended on an
/// error.
async fn beside_lost(
    run: impl Future<Output = Result<Ended, Stop>> + Unpin,
    lost: &mut FuturesUnordered<impl Future<Output = Result<(), Stop>>>,
) -> Result<Ended, Stop> {
    let serving = std::pin::pin!(async {
        while let Some(served) = lost.next().await {
            served?;
        }
        future::pending::<Result<Ended, Stop>>().await
    });
    match future::select(run, serving).await {
        Either::Left((ended, _)) | Either::Right((ended, _)) => ended,
    }
}

/// Runs the answer of `role`, the node or the matchmaker of `task` whose store is lost
/// ([`run_lost`]) on a runtime of its own, until the iteration ends:
/// the journal controllers learn at once that it is lost.
async fn serve_lost(
    ctx: &SimContext,
    config: JournalConfig,
    role: Role,
    task: Task,
) -> Result<(), Stop> {
    let (driver, network) = runtime(ctx, &config, &task.address, &task_address(&task)).await?;
    let lost = run_lost(&config, role, network);
    // The lost task answers until the iteration ends: a failure of its
    // runtime or of its network breaks its contract, as for every task.
    beside(driver, lost)
        .await
        .map_err(stopped)?
        .map_err(task_stopped)?;
    ctx.shutdown().cancelled().await;
    Ok(())
}

/// Records that a store of `task` refused on evidence of damage: a node
/// lost its promises and votes, a matchmaker its registry, and the task
/// never runs again under its id. moonpool's fault engine placed the
/// damage only where each declared shard keeps what its rule needs (the
/// node stores declare each entry with `record!`; a damage of a matchmaker
/// store counts against its set and the matchmaker pool), so the journal
/// heals: the controller replaces the task with a spare. A damaged store
/// that the engine did not allow would be a red of the judges or of
/// liveness.
fn damaged(disks: &Disks, task: &Task, node: bool, recorder: &Recorder) {
    if disks.damage(task.id) {
        if node {
            recorder.damaged();
        } else {
            recorder.matchmaker_lost();
        }
    }
    if node {
        assert_sometimes!(true, "journal-sim: a node store refused on damage");
    } else {
        assert_sometimes!(true, "journal-sim: a matchmaker store refused on damage");
    }
}

/// Checks that the run of a matchmaker on a blank disk ended with the
/// refusal of its store: it holds no identity mark. A failed call of the
/// disk while the store reads is a failure of the disk ([`disk`]): the
/// process restarts, and the disk is still blank.
fn refused_blank_store(ran: Result<(), TaskError>, task: &Task) -> Result<(), Stop> {
    match ran {
        Err(TaskError::Storage(error))
            if storage::refuses(&error) && !storage::is_damage(&error) =>
        {
            Ok(())
        }
        Err(TaskError::Storage(error)) if !storage::refuses(&error) => Err(disk(error)),
        ran => Err(Stop::Broken(SimulationError::InvalidState(format!(
            "matchmaker task {} did not refuse its blank disk: {ran:?}",
            task.id.0
        )))),
    }
}

/// Checks that the run of a node on a blank disk ended with the refusal of
/// that disk, under the node's own id. A failed call of the disk while the
/// node reads the blank store is a failure of the disk ([`disk`]): the
/// process restarts, and the disk is still blank.
fn refused_blank(ran: Result<(), TaskError>, id: NodeId, task: &Task) -> Result<(), Stop> {
    match ran {
        Err(TaskError::Blank(refused)) if refused == id => Ok(()),
        Err(TaskError::Storage(error)) => Err(disk(error)),
        ran => Err(Stop::Broken(SimulationError::InvalidState(format!(
            "node task {} did not refuse its blank disk: {ran:?}",
            task.id.0
        )))),
    }
}

/// Adds the fault injectors of the system to `builder`. From the
/// wipe level on, two strikes aim at the learners of the journal, in each of
/// `journals`: one wipes the few members that alone learned new slots
/// (`aimed_loss`), and one makes the journal move onto nodes that lag
/// (`late_move`). Each is in half of the seeds that wipe disks. A third one, in
/// a quarter of them, makes the journal need a spare while a node that left does
/// not know it yet (`slow_leaver`). A run with an `aim` makes that strike in
/// every seed: it has the late move and the slow leaver only as its aim, and no
/// aimed loss beside them. From the
/// torn-write level on, a disk also fills for a while (`full_disk`). The
/// rot levels also rot every location of one record of a node (the case
/// where a node store refuses on damage), and aim rot at the records of a
/// node in an order of crashes that reaches the rare heals of a faulty
/// record (`aimed_rot`), or that makes a node take an older sealed state from
/// a peer (`older_state`), or that makes the scrub of a node write its base
/// again (`base_again`), in each of `journals`. A run that aims at the last one
/// has none of the other strikes: they need the same copy to spare.
fn nemeses(
    mut builder: SimulationBuilder,
    level: Level,
    journals: &[JournalRef],
    aim: Option<Aim>,
) -> SimulationBuilder {
    if level >= Level::Wipe {
        for &journal in journals {
            // Each strike needs the spares, so a run that aims has no other
            // one, but for the aimed loss beside a column wipe.
            if !matches!(aim, Some(Aim::LateMove | Aim::SlowLeaver | Aim::OldBase)) {
                let always = aim == Some(Aim::Learners);
                builder = builder
                    .fault_factory(move || Box::new(aimed_loss::AimedLoss { journal, always }));
            }
            if aim.is_none_or(|aim| aim == Aim::LateMove) {
                let always = aim.is_some();
                builder = builder
                    .fault_factory(move || Box::new(late_move::LateMove { journal, always }));
            }
            if aim.is_none_or(|aim| aim == Aim::SlowLeaver) {
                let always = aim.is_some();
                builder = builder
                    .fault_factory(move || Box::new(slow_leaver::SlowLeaver { journal, always }));
            }
            if aim == Some(Aim::Column) {
                builder =
                    builder.fault_factory(move || Box::new(column_wipe::ColumnWipe { journal }));
            }
        }
    }
    if level.damages_disks() {
        builder = builder.fault_factory(|| Box::new(full_disk::FullDisk));
    }
    if level >= Level::Rot {
        for &journal in journals {
            // The strikes at the state of a node wait for a copy to spare, and
            // two strikes that starve a journal take turns.
            if aim != Some(Aim::OldBase) {
                builder = builder
                    .fault_factory(move || Box::new(record_rot::RecordRot { journal }))
                    .fault_factory(move || Box::new(aimed_rot::AimedRot { journal }))
                    .fault_factory(move || Box::new(older_state::OlderState { journal }));
            }
            // A run that aims keeps its time for its own strike.
            if aim.is_none_or(|aim| aim == Aim::OldBase) {
                let always = aim.is_some();
                builder = builder
                    .fault_factory(move || Box::new(base_again::BaseAgain { journal, always }));
            }
        }
    }
    builder
}

#[async_trait]
impl System for ParosJournal {
    fn journal(&self) -> JournalRef {
        self.journal
    }

    fn name(&self) -> &'static str {
        "paros-journal on moonpool-rpc and moonpool-journal"
    }

    fn survives_rot(&self) -> bool {
        true
    }

    fn wipe_interval_ms(&self) -> Option<std::ops::Range<usize>> {
        self.fast_wipes.then_some(100..400)
    }

    fn groups(&self) -> Vec<&'static str> {
        Tasks::groups(self).iter().map(|group| group.name).collect()
    }

    fn at_level(&mut self, level: Level) {
        self.level = level;
    }

    fn retired(&self, ctx: &SimContext) -> BTreeSet<TaskId> {
        Retired::of(ctx.state(), self.journal).lock().clone()
    }

    /// The `CheckQuorum` window of a leader at the top of the range of
    /// election timeouts: the election timeout, in beats of a node.
    fn window(&self) -> Duration {
        let tunables = paros_journal::config::Tunables::DEFAULT;
        tunables.tick * u32::try_from(tunables.election_ticks.1).expect("a few beats")
    }

    fn silent_windows(&self, ctx: &SimContext) -> u64 {
        controller_pace(ctx).0.silent_windows
    }

    fn learned_late(&self) -> Duration {
        learned_late()
    }

    fn pool(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let topology = Topology::drawn(ctx.state())?;
        Some(
            topology
                .tasks
                .iter()
                .filter(|task| task.role == NODE || task.role == SPARE)
                .map(|task| task.id)
                .collect(),
        )
    }

    fn write_path(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let topology = Topology::drawn(ctx.state())?;
        Some(
            topology
                .tasks
                .iter()
                .filter(|task| [BATCHER, UNBATCHER, PROXY_LEADER, REPLICA].contains(&task.role))
                .map(|task| task.id)
                .collect(),
        )
    }

    fn replicas(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let topology = Topology::drawn(ctx.state())?;
        let tasks = topology.tasks.iter();
        let replicas = tasks.filter(|task| task.role == REPLICA);
        Some(replicas.map(|task| task.id).collect())
    }

    fn stale_shards(&self, ctx: &SimContext) -> Vec<String> {
        let shards = ctx.shards();
        let nodes = paros_journal::shard::nodes(self.id());
        let mut stale: Vec<String> = Vec::new();
        let in_force = shards.get(&nodes);
        // A registration that names another configuration than the one in
        // force: a later floor, a floor that every matchmaker took or a
        // later matchmaker set ends each one (#1853 (stale registration
        // shards)).
        let registrations = format!("journal {} registration of node ", self.journal.0);
        for name in shards.names() {
            if !name.starts_with(&registrations) {
                continue;
            }
            let standing = shards.get(&name).filter(|s| !s.members().is_empty());
            let named = standing.map(|s| {
                let mut members = s.members().to_vec();
                members.sort();
                members
            });
            let force = in_force.as_ref().map(|s| {
                let mut members = s.members().to_vec();
                members.sort();
                members
            });
            if named.is_some() && named != force {
                stale.push(name);
            }
        }
        if in_force.is_some_and(|s| s.is_moving()) {
            stale.push(nodes);
        }
        stale
    }

    fn matchmaker_pool(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let topology = Topology::drawn(ctx.state())?;
        Some(
            topology
                .tasks
                .iter()
                .filter(|task| task.role == MATCHMAKER || task.role == SPARE_MATCHMAKER)
                .map(|task| task.id)
                .collect(),
        )
    }

    fn writers(&self, ctx: &SimContext) -> Writers {
        ParosJournal::writers(*self, ctx)
    }

    fn first_members(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let topology = Topology::drawn(ctx.state())?;
        Some(
            topology
                .tasks
                .iter()
                .filter(|task| task.role == NODE)
                .map(|task| task.id)
                .collect(),
        )
    }

    /// No when a node of `nodes` is lost ([`lost_nodes`]). The engine of
    /// moonpool counts each machine that a declaration adds as a whole
    /// copy: a lost node in a target would count as one, and a later fault
    /// could take the real majority of the target. A wipe that has not
    /// reached its next boot yet counts, and so does a disk that the record
    /// rot ruined before its node read the damage. Yes in a seed that loses
    /// no node.
    fn may_book(&self, ctx: &SimContext, nodes: &[TaskId]) -> bool {
        let lost = lost_nodes(ctx, self.journal);
        !nodes.iter().any(|node| lost.contains(node))
    }

    /// No when `matchmakers` names a lost matchmaker ([`lost_matchmakers`]):
    /// the booking of the target would count it as a whole copy
    /// (`paros_journal::shard::HandOverBookings`). Yes before the topology
    /// is drawn.
    fn may_hand_over(&self, ctx: &SimContext, matchmakers: &[TaskId]) -> bool {
        let lost = lost_matchmakers(ctx, self.journal);
        !matchmakers.iter().any(|id| lost.contains(id))
    }

    /// No when the lost nodes of `nodes` ([`lost_nodes`]) leave less than
    /// the quorum system of the journal needs ([`quorum_kept`]). A repeated
    /// node counts once: the journal takes `[1, 3, 1]` as the target
    /// `{1, 3}`, which a lost node 3 leaves with no majority.
    fn keeps_quorum(&self, ctx: &SimContext, nodes: &[TaskId]) -> bool {
        quorum_kept(
            quorum_of(ctx, self.journal),
            &lost_nodes(ctx, self.journal),
            nodes,
        )
    }

    /// The one size of a grid journal, or 3 or 5 nodes; each a size whose
    /// configuration the proxy leaders and the replicas of the journal can
    /// serve: none, or more than the failures that it tolerates
    /// (`JournalConfig::configuration`).
    fn move_sizes(&self, ctx: &SimContext) -> Vec<usize> {
        let quorum = quorum_of(ctx, self.journal);
        let topology = runner::topology(ctx, self).of_journal(self.journal);
        let count = |role: &str| {
            topology
                .tasks
                .iter()
                .filter(|task| task.role == role)
                .count()
        };
        let (proxies, replicas) = (count(PROXY_LEADER), count(REPLICA));
        let sizes = match quorum {
            QuorumSystem::Grid { rows, cols } => vec![rows * cols],
            QuorumSystem::Majority => vec![3, 5],
        };
        sizes
            .into_iter()
            .filter(|size| {
                let failures = quorum.tolerated_failures(*size);
                (proxies == 0 || proxies > failures) && (replicas == 0 || replicas > failures)
            })
            .collect()
    }

    /// The node pool of the fault engine drops the node at once: the operator checked
    /// that the journal keeps its spares without it, and a fault that comes before a
    /// controller hears of it may not spend the node again.
    fn leave(&self, ctx: &SimContext, node: TaskId) {
        if self.planted == Some(Break::DeafToLeaves) {
            return;
        }
        let config = self.config(ctx, &runner::topology(ctx, self).of_journal(self.journal));
        let node = node_id(node);
        let host = Self::declared_hosts(&config).remove(&node);
        let host = host.expect("the operator names a node of the pool");
        paros_journal::shard::asked_to_retire(&config, (host, node));
        Booked::of(ctx.state(), self.journal).wants_out(node);
    }

    /// The matchmaker pool of the fault engine drops the matchmaker at once, as the
    /// node pool drops a node that leaves.
    fn leave_matchmaker(&self, ctx: &SimContext, matchmaker: TaskId) {
        if self.planted == Some(Break::DeafToMatchmakerLeaves) {
            return;
        }
        Booked::of(ctx.state(), self.journal).wants_matchmaker_out(matchmaker_id(matchmaker));
        let config = self.config(ctx, &runner::topology(ctx, self).of_journal(self.journal));
        paros_journal::shard::matchmakers_leave(&config, paros_journal_moonpool::address::host);
    }

    fn controllers(&self, ctx: &SimContext) -> Controllers {
        let log = ControllerLog::of(ctx.state(), self.journal);
        let records = log.lock();
        Controllers {
            starts: records.starts.clone(),
            moves: records.moves.clone(),
        }
    }

    fn processes(&self, builder: SimulationBuilder) -> SimulationBuilder {
        let builder = runner::processes(builder, &Arc::new(*self), self.level);
        let aim = match self.members {
            Members::Swarm => None,
            Members::Grid => Some(Aim::Column),
            Members::Five(aim) => Some(aim),
        };
        let builder = nemeses(builder, self.level, &[self.journal], aim);
        match self.storage {
            Storage::Small => builder,
            Storage::HardDisks => builder.tune_storage_chaos(|disk| disk.iops = HARD_DISK),
            Storage::Shipped => builder.fault_factory(|| Box::new(large_files::LargeFiles)),
        }
    }

    fn reads_beside_writes(&self) -> bool {
        self.storage == Storage::HardDisks
    }

    async fn connect(&self, ctx: &SimContext) -> SimulationResult<Connection> {
        let Opened {
            handle,
            waits,
            progress,
            config,
            driver,
        } = self.open(ctx, None).await?;
        let matchmaker_pool = config
            .matchmakers
            .keys()
            .copied()
            .map(matchmaker_task)
            .collect();
        let hosts = Self::declared_hosts(&config);
        let client = ParosClient {
            journal: self.id(),
            handle,
            matchmaker_pool,
            time: ctx.time().clone(),
            random: ctx.random().clone(),
            shards: ctx.shards(),
            hosts,
            undeclared: Undeclared::of(ctx.state(), self.journal),
            tickets: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            strike: Strike::of(ctx.state(), self.journal),
            registry: Registry::of(ctx.state(), self.journal),
            waits,
            progress,
        };
        Ok(Connection {
            client: Arc::new(client),
            driver,
        })
    }
}

/// The handle of paros-journal that a client of the simulation calls.
pub type JournalHandle = Handle<WorkloadNetwork, WorkloadClock>;

/// A handle of the journal ([`ParosJournal::open`]), and what it runs on.
pub struct Opened {
    /// The handle.
    pub handle: JournalHandle,
    /// The caller counts here each time it waits on a ticket again.
    waits: Arc<AtomicU64>,
    /// What moves on the links of the handle.
    progress: Progress,
    /// The configuration of the journal.
    pub config: JournalConfig,
    /// The network runtime of the handle: the caller polls it beside its
    /// calls. It ends when the network stops.
    pub driver: Driver,
}

/// The odds that two clones of the ticket of a write wait at once.
const TWO_WAITS_ODDS: f64 = 0.25;

/// The client of the workload: a handle of paros-journal.
struct ParosClient {
    journal: JournalId,
    handle: JournalHandle,
    /// Every matchmaker of the journal, by task.
    matchmaker_pool: Vec<TaskId>,
    time: SimTimeProvider,
    random: SimRandomProvider,
    /// The shards of the run: a move that started is declared.
    shards: Shards,
    /// The host of each node, as the journal declares it.
    hosts: std::collections::BTreeMap<NodeId, String>,
    /// The nodes that no declaration names any more.
    undeclared: Undeclared,
    /// The ticket of each write under the unset uuid that has no outcome, by
    /// its call: the workload sends the same write again under it, so the
    /// journal runs it once. A ticket stays until its write has an outcome
    /// or the workload gives the write up ([`JournalClient::forget`]).
    tickets: std::sync::Mutex<Tickets>,
    /// The planted break of a record of another journal, and where the client
    /// records that a reader got one.
    strike: Strike,
    registry: Registry,
    /// How many times a write waited on its ticket again
    /// ([`Event::Copy`](crate::event::Event::Copy)).
    waits: Arc<AtomicU64>,
    /// What moves on the links of the handle, as the network says it.
    progress: Progress,
}

type Tickets = std::collections::BTreeMap<CallId, Ticket<WorkloadNetwork, WorkloadClock>>;
type WorkloadNetwork = writers::Writers<Crossed<SlowWatermarks<SimNetwork>>>;
type WorkloadClock = MoonpoolClock<SimTimeProvider>;

/// The view of the simulation for a view of the journal.
fn view(view: paros_consensus::journal::JournalView) -> View {
    View {
        leader: view.leader.map(|leader| SimLeader(leader.0)),
        next_seq: Seq(view.next_seq.0),
        first_seq: Seq(view.first_seq.0),
    }
}

/// The answer of the simulation for a refusal of the handle.
///
/// # Panics
///
/// On an answer that does not fit its call: a bug of the journal, which
/// fails the seed.
fn refusal(error: CallError) -> Answer {
    match error {
        CallError::Refused(at) => Answer::Refused(view(at)),
        CallError::Truncated(at) => Answer::Truncated(view(at)),
        CallError::LeaderRefused(at) => Answer::LeaderRefused(view(at)),
        CallError::TruncateRefused(at) => Answer::TruncateRefused(view(at)),
        CallError::Unknown => Answer::Unknown,
        CallError::TooLarge => Answer::TooLarge,
        error @ (CallError::Unexpected(_)
        | CallError::Unfit(_)
        | CallError::ChangeRefused(_)
        | CallError::RetireWaits(_)) => {
            panic!("an answer that does not fit its call: {error:?}")
        }
    }
}

impl ParosClient {
    async fn answer(&self, call: CallId, op: &Operation) -> Answer {
        let handle = &self.handle;
        match op {
            Operation::Write {
                leader,
                seq,
                blocks,
            } => {
                let records: Vec<Value> = blocks
                    .iter()
                    .map(|block| Value::from(block.to_bytes()))
                    .collect();
                let result = if leader.0 == 0 {
                    self.unfenced(call, CoreSeq(seq.0), records).await
                } else {
                    handle
                        .write(LeaderUuid(leader.0), CoreSeq(seq.0), records)
                        .await
                };
                match result {
                    Ok(written) if written.duplicate => Answer::Duplicate {
                        seq: Seq(written.seq.0),
                        count: written.count,
                    },
                    Ok(written) => Answer::Written {
                        seq: Seq(written.seq.0),
                        count: written.count,
                    },
                    Err(error) => refusal(error),
                }
            }
            Operation::Read { from, max } => {
                let max = usize::try_from(*max).unwrap_or(usize::MAX);
                match handle.read(CoreSeq(from.0), max).await {
                    Ok(page) => {
                        let blocks: Vec<Block> = page
                            .records
                            .iter()
                            .map(|record| {
                                Block::from_bytes(record)
                                    .expect("the journal returns the bytes of a block")
                            })
                            .collect();
                        if self.strike.reaches(&blocks) {
                            let now = self.time.now().as_millis();
                            let now = u64::try_from(now).unwrap_or(u64::MAX);
                            self.registry.record(now, Event::Crossed);
                        }
                        Answer::Records {
                            from: Seq(page.from.0),
                            blocks,
                            view: view(page.view),
                        }
                    }
                    Err(error) => refusal(error),
                }
            }
            Operation::SetLeader { new, old } => {
                let uuid = |leader: SimLeader| LeaderUuid(leader.0);
                match handle.set_leader(new.map(uuid), old.map(uuid)).await {
                    Ok(at) => Answer::Leader(view(at)),
                    Err(error) => refusal(error),
                }
            }
            Operation::Truncate {
                leader,
                up_to,
                seen,
            } => {
                match handle
                    .truncate(LeaderUuid(leader.0), CoreSeq(up_to.0), CoreSeq(seen.0))
                    .await
                {
                    Ok(at) => Answer::Trimmed(view(at)),
                    Err(error) => refusal(error),
                }
            }
        }
    }
}

impl ParosClient {
    fn tickets(&self) -> std::sync::MutexGuard<'_, Tickets> {
        self.tickets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The write `call` of `records` at `seq` under the unset uuid (a journal
    /// with no leader takes it at its next position, whatever `seq` names): under
    /// the ticket of `call` when it has one, or a new one. A
    /// wait that ends with no reply keeps the ticket.
    async fn unfenced(
        &self,
        call: CallId,
        seq: CoreSeq,
        records: Vec<Value>,
    ) -> Result<paros_journal::handle::Written, CallError> {
        let held = self.tickets().get(&call).cloned();
        let ticket = if let Some(ticket) = held {
            assert_sometimes!(
                true,
                "journal-sim: an unfenced write waits on its ticket again"
            );
            self.waits.fetch_add(1, Ordering::Relaxed);
            ticket
        } else {
            let ticket = self.handle.write_ticket(LeaderUuid::UNSET, seq, records)?;
            self.tickets().insert(call, ticket.clone());
            ticket
        };
        let result = if self.random.random_bool(TWO_WAITS_ODDS) {
            // Two clones of the ticket wait at once: one of them gets the
            // reply, and the journal runs the request once.
            let (one, two) = (ticket.clone(), ticket);
            match future::select(pin!(one.wait()), pin!(two.wait())).await {
                Either::Left((Err(CallError::Unknown), other))
                | Either::Right((Err(CallError::Unknown), other)) => other.await,
                Either::Left((result, _)) | Either::Right((result, _)) => result,
            }
        } else {
            ticket.wait().await
        };
        if result != Err(CallError::Unknown) {
            self.tickets().remove(&call);
        }
        result
    }

    async fn change_answer(&self, change: &Change) -> ChangeAnswer {
        let handle = &self.handle;
        let tag =
            |ballot: paros_consensus::Ballot| ConfigTag(ballot.round, ballot.node.0, ballot.step);
        let tasks = |ids: &[NodeId]| ids.iter().copied().map(node_task).collect();
        match change {
            Change::Members => match handle.members().await {
                Ok(members) => ChangeAnswer::Members {
                    since: tag(members.since),
                    members: tasks(&members.members),
                    pool: tasks(&members.pool),
                    moving: members.moving,
                    generation: members.matchmakers.generation.0,
                    matchmakers: members
                        .matchmakers
                        .members()
                        .iter()
                        .copied()
                        .map(matchmaker_task)
                        .collect(),
                    matchmaker_pool: self.matchmaker_pool.clone(),
                },
                Err(error) => change_refusal(error),
            },
            Change::Reconfigure { since, members } => {
                let since = paros_consensus::Ballot {
                    round: since.0,
                    node: NodeId(since.1),
                    step: since.2,
                };
                let members: Vec<NodeId> = members.iter().copied().map(node_id).collect();
                let before = self.shards.events().len();
                match handle.reconfigure(since, members.clone()).await {
                    Ok(ballot) => {
                        self.assert_declared(&members, before);
                        ChangeAnswer::Started(tag(ballot))
                    }
                    Err(error) => change_refusal(error),
                }
            }
            Change::Retire(task) => match handle.retire(node_id(*task)).await {
                Ok(()) => ChangeAnswer::Retired,
                Err(error) => change_refusal(error),
            },
            Change::HandOver {
                generation,
                matchmakers,
            } => {
                let matchmakers = matchmakers.iter().copied().map(matchmaker_id).collect();
                match handle
                    .hand_over_matchmakers(MatchmakerGeneration(*generation), matchmakers)
                    .await
                {
                    Ok(generation) => ChangeAnswer::HandingOver(generation.0),
                    Err(error) => change_refusal(error),
                }
            }
        }
    }

    /// Asserts that the journal declared the move to `members` that it
    /// answered as started: some declaration made after the call left
    /// (event `from` of the run on) and that the simulation did not drop
    /// names `members` as its last set: the target of a move, or the
    /// configuration in force once the move is done, without the members
    /// whose loss came before ([`Undeclared`]). A later declaration
    /// may replace it before the answer arrives (a later move of the
    /// leader, or a later leader), so the judge reads the history of the
    /// declarations, not only the last one.
    ///
    /// # Panics
    ///
    /// When no declaration names the target: a bug of the journal, which
    /// fails the seed.
    fn assert_declared(&self, members: &[NodeId], from: usize) {
        let name = paros_journal::shard::nodes(self.journal);
        let events = self.shards.events();
        let declared = events
            .iter()
            .enumerate()
            .skip(from)
            .filter(|(_, event)| event.name == name)
            .any(|(at, event)| {
                // The target is the set the declaration names next, or its
                // members once the move is done.
                let Some(sets) = &event.sets else {
                    return false;
                };
                if event.stale {
                    return false;
                }
                let Some(last) = sets.last() else {
                    return false;
                };
                let mut set: Vec<&str> = last.iter().map(Replica::address).collect();
                set.sort_unstable();
                set.dedup();
                set == self.undeclared.declared(members, at, &self.hosts)
            });
        assert!(
            declared,
            "a move to {members:?} started, and the journal declared it in no event since the call left: {:?}",
            &events[from.min(events.len())..]
        );
    }
}

/// The rules that the journal may give the shard of the nodes with the sets
/// `declared`: `keep`, its own rule, when no configuration misses a member,
/// and else the number of copies that the largest whole configuration asks.
///
/// Each declared set is matched with the configurations that name these hosts
/// without the members `lost` (`named`): one of `in_force`, the view of the
/// leader, for as many sets as that view has, and for a further set one of
/// `asked`, those that the run asked for. Two of `asked` that differ only in
/// lost members give the same hosts, so the rule of each passes for a further
/// set, `keep` too when one of them is whole.
///
/// # Panics
///
/// When the run asked for no configuration that names a declared set: a bug
/// of the journal, which fails the seed.
fn rules_due(
    keep: Keep,
    in_force: &[Vec<NodeId>],
    asked: &BTreeSet<Vec<NodeId>>,
    declared: &[Vec<String>],
    lost: &BTreeSet<NodeId>,
    named: impl Fn(&[NodeId]) -> Vec<String>,
) -> Vec<Keep> {
    let is_whole = |config: &[NodeId]| !config.iter().any(|id| lost.contains(id));
    let needs = |config: &[NodeId]| keep.needs(config.len());
    let mut least = in_force.iter().map(|one| needs(one)).max().unwrap_or(0);
    // Whether every set can be whole, and whether one can miss a member.
    let mut all_whole = in_force.iter().all(|one| is_whole(one));
    let mut some_lost = !all_whole;
    let mut copies = BTreeSet::from([least]);
    let mut seen: BTreeSet<&[NodeId]> = in_force.iter().map(Vec::as_slice).collect();
    for set in declared {
        let of_leader = seen.iter().copied().find(|one| named(one) == *set);
        if let Some(of_leader) = of_leader {
            seen.remove(of_leader);
            continue;
        }
        let further = asked.iter().map(Vec::as_slice);
        let further: Vec<&[NodeId]> = further.filter(|one| named(one) == *set).collect();
        let sizes: BTreeSet<usize> = further.iter().map(|one| needs(one)).collect();
        let smallest = sizes.first().unwrap_or_else(|| {
            panic!("the journal declares {set:?}, and the run asked for {asked:?}")
        });
        least = least.max(*smallest);
        copies.extend(&sizes);
        all_whole &= further.iter().any(|one| is_whole(one));
        some_lost |= !further.iter().all(|one| is_whole(one));
    }
    let copies = copies.into_iter().filter(|n| some_lost && *n >= least);
    let whole = all_whole.then_some(keep);
    whole.into_iter().chain(copies.map(Keep::AtLeast)).collect()
}

/// The network of a node, checked: each configuration that the node, as
/// the leader, reports in force is declared to the simulation now
/// (`shard!`), with the rule of the journal (`keep_of`): the one it leads with and
/// each prior configuration whose garbage collection is not effective, each
/// a set of the shard of the nodes.
/// The fault engine of moonpool protects only what the journal declares,
/// so a configuration in force that no shard names would lose its
/// protection: a move whose declaration a later one replaced, and that
/// still ended, is such a case. It changes nothing.
///
/// A leader that a later ballot deposed and that does not know it yet
/// reports the configuration it believes, which the journal may have
/// collected since. A later ballot is promised durably before its leader
/// can bind or collect a configuration, so the check reads only a leader
/// whose ballot no durable promise exceeds
/// ([`Registry::highest_promise`](crate::event::Registry::highest_promise)).
/// A lost campaign that leaves a higher promise behind turns the check off
/// until the leader moves above it, so a must-reach mark proves that the
/// check still reads a leader after the faults stop at every level. The
/// rule is not narrower: a winner may need no quorum of the deposed
/// leader's configuration (it was collected long before), and may send no
/// vote and no report before the deposed leader's next feedback.
struct Declared<N> {
    inner: N,
    /// Where the promises of the run are recorded.
    recorder: Recorder,
    /// The shards of the run.
    shards: Shards,
    /// The host of each node, as the journal declares it.
    hosts: std::collections::BTreeMap<NodeId, String>,
    /// The nodes that no declaration names any more.
    undeclared: Undeclared,
    /// The configurations that the run asked for.
    asked: Asked,
    /// The rule of the shard of the nodes ([`paros_journal::shard::keep_of`]).
    keep: Keep,
    /// The planted break of a fault rule past the edge, which declares the
    /// shards again under its own rule ([`Edge::declares`]).
    edge: Edge,
}

impl<N> Declared<N> {
    /// The hosts of `members`, without the ones that are lost, sorted.
    fn named(&self, members: &[NodeId]) -> Vec<String> {
        let named = self.undeclared.declared(members, usize::MAX, &self.hosts);
        named.into_iter().map(str::to_owned).collect()
    }

    /// Asserts that `keep`, the rule of the shard of the nodes over the sets
    /// `declared` of at most `members` copies, is the one of the journal, or
    /// what the planted break makes of it. With a lost member, the rule is a
    /// number of copies: what the largest whole configuration asks. The view
    /// of the leader, `in_force`, leaves out the target of a move and what it
    /// cut off its prior configurations ([`rules_due`]).
    fn assert_rule(
        &self,
        in_force: &[Vec<NodeId>],
        declared: &[Vec<String>],
        keep: Keep,
        members: usize,
    ) {
        let lost: BTreeSet<NodeId> = self.undeclared.lock().keys().copied().collect();
        let asked = self.asked.lock().clone();
        let named = |config: &[NodeId]| self.named(config);
        let rules = rules_due(self.keep, in_force, &asked, declared, &lost, named);
        let mut rules = rules.into_iter();
        assert!(
            rules.any(|rule| keep == rule || self.edge.declares(rule, members, keep)),
            "the journal declares its nodes with the rule {keep:?} over sets of at most \
             {members} copies, its own rule (`keep_of`) is {:?}, its configurations in force are \
             {in_force:?}, and the lost nodes are {lost:?}",
            self.keep
        );
    }

    /// Asserts that each configuration in force in `feedback` of a leader is
    /// a set of the shard of the nodes, without the members that are lost
    /// ([`Undeclared`]), and that the shard has the rule of the journal
    /// ([`paros_journal::shard::keep_of`]): with a lost member, the number of
    /// copies that it asks of the largest whole configuration. A set that the
    /// view of the leader does not have is one that the run asked for
    /// ([`Asked`]).
    ///
    /// # Panics
    ///
    /// When one is not: a bug of the journal, which fails the seed.
    fn assert_declared(&self, feedback: &paros_consensus::contract::feedback::NodeFeedback) {
        let Some(leading) = &feedback.leading else {
            return;
        };
        if self
            .recorder
            .highest_promise()
            .is_some_and(|promised| promised > recorded::ballot(feedback.ballot))
        {
            return;
        }
        assert_sometimes!(
            self.recorder.quiet(),
            "journal-sim: the declared check reads a quiet leader"
        );
        assert_sometimes!(
            leading.prior.len() + leading.prior_cut > 1,
            "journal-sim: a leader holds two prior configurations"
        );
        let hosts = |members: &[NodeId]| self.named(members);
        // The sets of `shard` (sorted hosts), and whether its rule is the one
        // that the journal gives, or that the planted break put there.
        let sets = |shard: &str| {
            let state = self.shards.get(shard);
            let sets: Vec<Vec<String>> = state
                .iter()
                .flat_map(|state| state.sets.iter())
                .map(|replicas| {
                    let mut hosts: Vec<String> =
                        replicas.iter().map(|r| r.address().to_owned()).collect();
                    hosts.sort_unstable();
                    hosts.dedup();
                    hosts
                })
                .collect();
            let rule = state.as_ref().map(|state| {
                let members = state.sets.iter().map(Vec::len).max().unwrap_or(0);
                (state.keep, members)
            });
            (sets, rule)
        };
        let (declared, rule) = sets(&paros_journal::shard::nodes(JournalId(
            self.recorder.journal().0,
        )));
        if let Some((keep, members)) = rule {
            let in_force = leading.prior.iter().chain([&feedback.acceptors]);
            let in_force: Vec<_> = in_force.map(|config| config.members().to_vec()).collect();
            self.assert_rule(&in_force, &declared, keep, members);
        }
        let config = hosts(feedback.acceptors.members());
        assert!(
            declared.contains(&config),
            "the leader {:?} reports its configuration {config:?} in force, and the journal \
             declares {declared:?}",
            feedback.id
        );
        for (index, prior) in leading.prior.iter().rev().enumerate() {
            let prior = hosts(prior.members());
            assert!(
                declared.contains(&prior),
                "the leader {:?} reports the prior configuration {prior:?} in force, and the \
                 journal declares {declared:?}",
                feedback.id
            );
            assert_sometimes!(true, "journal-sim: a leader declares a prior configuration");
            if index > 0 {
                assert_sometimes!(
                    true,
                    "journal-sim: a leader declares an older prior configuration"
                );
            }
        }
    }
}

impl<N: paros_journal::ports::Network> paros_journal::ports::Network for Declared<N> {
    async fn send(&self, to: &Address, packet: paros_journal::wire::Packet) -> io::Result<()> {
        if let paros_journal::wire::Packet::Feedback {
            feedback: paros_journal::wire::Feedback::Node { node: feedback, .. },
            ..
        } = &packet
        {
            self.assert_declared(feedback);
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<paros_journal::wire::Packet> {
        let packet = self.inner.receive().await?;
        if let Packet::Call {
            call: ClientCall::Reconfigure { members, .. },
            ..
        } = &packet
        {
            self.asked.add(members);
        }
        Ok(packet)
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}

/// The answer of the simulation for a refused change.
///
/// # Panics
///
/// On an answer that does not fit its call: a bug of the journal, which
/// fails the seed.
fn change_refusal(error: CallError) -> ChangeAnswer {
    match error {
        CallError::Unknown => ChangeAnswer::Unknown,
        CallError::ChangeRefused(refusal) => ChangeAnswer::Refused(match refusal {
            ChangeRefusal::Stale => "stale",
            ChangeRefusal::Moving => "moving",
            ChangeRefusal::Unchanged => "unchanged",
            ChangeRefusal::UnknownMember => "unknown member",
            ChangeRefusal::Retired => "retired member",
            ChangeRefusal::Unproven => "unproven",
            ChangeRefusal::RoundExhausted => "round exhausted",
            ChangeRefusal::HandingOver => "handing over",
            ChangeRefusal::Replication => "replication",
        }),
        CallError::RetireWaits(wait) => ChangeAnswer::Waits(match wait {
            RetireWait::Member => "member",
            RetireWait::Leader => "leader",
            RetireWait::NoFloor => "no floor",
            RetireWait::Checking => "checking",
        }),
        error => panic!("a change answered with a refusal that does not fit it: {error:?}"),
    }
}

#[async_trait]
impl JournalClient for ParosClient {
    async fn call(&self, call: CallId, op: &Operation) -> Answer {
        let asked = self.progress.now();
        let answer = pin!(Box::pin(self.answer(call, op)));
        let answer = match future::select(answer, pin!(self.progress.silent())).await {
            Either::Left((answer, _)) => answer,
            Either::Right(((), _)) => Answer::Unknown,
        };
        assert_sometimes!(
            matches!(op, Operation::Read { .. })
                && !matches!(answer, Answer::Unknown)
                && self.progress.now().saturating_sub(asked) > self.progress.call_timeout(),
            "journal-sim: a read gets its answer after the call timeout"
        );
        answer
    }

    fn forget(&self, call: CallId) {
        // The ticket drops, and its client of the client table goes back to
        // the handle.
        self.tickets().remove(&call);
    }

    async fn change(&self, change: &Change) -> ChangeAnswer {
        let answer = pin!(Box::pin(self.change_answer(change)));
        match future::select(answer, pin!(self.progress.silent())).await {
            Either::Left((answer, _)) => answer,
            Either::Right(((), _)) => ChangeAnswer::Unknown,
        }
    }
}

#[cfg(test)]
mod tests;
