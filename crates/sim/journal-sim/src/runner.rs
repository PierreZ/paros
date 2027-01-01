//! The runner: it starts the tasks of a journal in the processes of a
//! seed, and it gives each task a [`Recorder`] into the registry.
//!
//! Stage 1 has no host of roles (plan, "The runner"). The runner is this
//! small piece of journal-sim:
//!
//! - it registers the groups of processes of the system with moonpool
//!   ([`processes`]), each with the faults its group and the level allow,
//!   and moonpool draws how many processes each group has;
//! - each process, at each boot, reads the [`Topology`] of the seed and
//!   starts the tasks placed in it, with fresh memory;
//! - it declares the data of the journal with `shard!`, for a system that
//!   gives its holders ([`Shape::holders`]): the addresses of the tasks that
//!   hold it, which must keep a majority. So the faults of moonpool stay
//!   inside what the journal tolerates, also when several tasks share one
//!   process. The holders never change, so each boot declares the same
//!   shard again. A system whose holders change declares its own shards;
//! - when a task stops because its disk failed ([`Stop::Disk`]) or hangs
//!   past the time limit of one storage I/O ([`Stop::Hung`], only on a disk
//!   that is failed ([`disk_failed`]), else the seed is red), the
//!   process crashes itself and restarts, as a supervisor restarts a
//!   process that exits on an I/O error. A task never goes on after a
//!   failed write (fsyncgate: the page cache may hold pages that the
//!   device lost), and the crash makes the restart read only what the
//!   disk holds. Any other stop of a task fails the seed;
//! - it gives each task a [`Recorder`]. The system under test puts thin
//!   wrappers around its storage and its network, and the wrappers call the
//!   recorder. The code of the task does not know that it is observed.
//!
//! The registry keeps only what a judge reads: the boot, the durable
//! promises and votes, and each promise and vote that a task sends, which
//! the judge of votes ([`crate::judge::votes`]) reads; and what each task
//! reports about itself in its feedback, which the judge of the quiet tail
//! ([`crate::judge::settle`]) reads.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::{FuturesUnordered, TryStreamExt as _};
use moonpool_sim::{
    Keep, Process, RandomProvider, RebootKind, SimContext, SimFaultEvent, SimulationBuilder,
    SimulationError, SimulationResult, TimeProvider, shard,
};

use crate::event::store::{MatchmakerImage, MatchmakerWrite, NodeImage, NodeWrite};
use crate::event::{
    AcceptorId, Ballot, DamagedRecord, Event, JournalRef, MatchmakerRef, MatchmakerReport,
    NodeReport, Registry, VoteRecord,
};
use crate::level::Level;
use crate::topology::{Group, PROCESSES, Shape, Task, TaskId, Topology};

/// The process address `ip`, or `None` when it names no IP.
fn ip_of(ip: &str) -> Option<IpAddr> {
    ip.parse().ok()
}

/// How many times the disk of the process at `ip` failed so far: each
/// failure parks every later call of the process until a crash or a wipe
/// reboots it onto a replacement disk ([`disk_failed`]), from moonpool's
/// fault history.
#[must_use]
pub fn disk_failures(ctx: &SimContext, ip: &str) -> usize {
    ip_of(ip).map_or(0, |ip| ctx.faults().disk_failures(ip))
}

/// The processes whose disk is failed now ([`disk_failed`]). A failed
/// disk parks the I/O that met it; the process meets the failure when
/// that I/O passes its time limit, and crashes itself onto a replacement
/// disk.
#[must_use]
pub fn failed_disks(ctx: &SimContext) -> Vec<String> {
    disk_states(ctx)
        .into_iter()
        .filter_map(|(ip, failed)| failed.then_some(ip))
        .collect()
}

/// Is the disk of the process at `ip` failed now: its last disk failure
/// came after its last crash and its last wipe, from moonpool's fault
/// history. A crash or a wipe reboots the process onto a replacement
/// disk; an exit in place (a graceful reboot whose grace ran out, a
/// restart) keeps the failed disk, so the next boot finds it failed too.
#[must_use]
pub fn disk_failed(ctx: &SimContext, ip: &str) -> bool {
    disk_states(ctx).get(ip).copied().unwrap_or(false)
}

/// Whether the disk of each process that the fault history names is
/// failed now: the last disk failure, crash or wipe of the process wins
/// ([`disk_failed`]).
fn disk_states(ctx: &SimContext) -> BTreeMap<String, bool> {
    let mut states = BTreeMap::new();
    for record in ctx.faults().records() {
        match record.event {
            SimFaultEvent::StorageDiskFailure { ip } => {
                states.insert(ip, true);
            }
            SimFaultEvent::StorageCrash { ip } | SimFaultEvent::StorageWipe { ip } => {
                states.insert(ip, false);
            }
            _ => {}
        }
    }
    states
}

/// How many writes of the process at `ip` found its disk full so far
/// (`ENOSPC`), from moonpool's fault history.
#[must_use]
pub fn full_disk_writes(ctx: &SimContext, ip: &str) -> usize {
    ip_of(ip).map_or(0, |ip| ctx.faults().full_disk_writes(ip))
}

/// How long a process that crashed itself on a failed disk stays down, in
/// milliseconds: the time a supervisor takes to start it again.
const RESTART_MS: std::ops::Range<u64> = 50..1_000;

/// Why a task stopped before the process shut down.
#[derive(Debug)]
pub enum Stop {
    /// The disk of the task failed: a call to the device did not complete,
    /// and what the disk holds is still true. The process crashes itself
    /// and restarts; the task loads its storage again.
    Disk(String),
    /// A storage I/O of the task passed its time limit: the disk hangs.
    /// The process crashes itself and restarts, as on [`Stop::Disk`], onto
    /// a replacement disk. Only a disk that failed hangs: a limit that a
    /// healthy disk passes fails the seed (the limit is too short for the
    /// slowest I/O of the run).
    Hung(String),
    /// The task broke its contract: the seed is red.
    Broken(SimulationError),
}

impl From<SimulationError> for Stop {
    fn from(error: SimulationError) -> Self {
        Stop::Broken(error)
    }
}

impl std::fmt::Display for Stop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Stop::Disk(error) => write!(f, "the disk failed: {error}"),
            Stop::Hung(error) => write!(f, "the disk hangs: {error}"),
            Stop::Broken(error) => write!(f, "{error}"),
        }
    }
}

/// What a system under test gives the runner: the tasks of a journal.
#[async_trait]
pub trait Tasks: Send + Sync + 'static {
    /// Draws the tasks of one seed.
    fn draw(&self, ctx: &SimContext) -> Shape;

    /// How many processes a seed may have: moonpool draws a count in this
    /// range. [`PROCESSES`] unless the system needs more.
    fn process_count(&self) -> RangeInclusive<usize> {
        PROCESSES
    }

    /// The groups of processes of the system: one group of
    /// [`Tasks::process_count`] processes for every role ([`Group::all`])
    /// unless the system splits its roles.
    fn groups(&self) -> Vec<Group> {
        vec![Group::all(self.process_count())]
    }

    /// The journals of the run. The runner starts each task of the
    /// topology once for each of them, in the same process: a machine
    /// carries a node of every journal, as in a cell.
    fn journals(&self) -> Vec<JournalRef> {
        vec![JournalRef::default()]
    }

    /// Runs `task` for the journal of `recorder` ([`Recorder::journal`])
    /// until it stops or the process reboots. The task finds its peers of
    /// the same journal in `topology`, and reports through `recorder` from
    /// the wrappers around its storage and its network.
    ///
    /// # Errors
    ///
    /// [`Stop::Disk`]: the disk of the task failed, and the runner crashes
    /// the process. [`Stop::Broken`]: the task stopped on an error that its
    /// contract does not permit, and the runner fails the seed.
    async fn run(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: Recorder,
    ) -> Result<(), Stop>;
}

/// Registers the processes of the runner in `builder`: one group of
/// processes for each group of [`Tasks::groups`], with the fault rule of
/// the group and the kinds of fault that `level` gives it.
#[must_use]
pub fn processes<T: Tasks>(
    mut builder: SimulationBuilder,
    tasks: &Arc<T>,
    level: Level,
) -> SimulationBuilder {
    for group in tasks.groups() {
        let tasks = Arc::clone(tasks);
        let name = group.name;
        builder = builder
            .processes(group.processes.clone(), move || {
                Box::new(Runner {
                    tasks: Arc::clone(&tasks),
                    group: name,
                })
            })
            .faults(group.faults)
            .only(&level.kinds());
    }
    builder
}

/// The topology of the seed, for a workload: the same that the processes
/// see.
#[must_use]
pub fn topology<T: Tasks>(ctx: &SimContext, tasks: &T) -> Topology {
    Topology::of(ctx, &tasks.groups(), |ctx| tasks.draw(ctx))
}

/// The time of the simulation, in milliseconds.
fn now_ms(ctx: &SimContext) -> u64 {
    u64::try_from(ctx.time().now().as_millis()).unwrap_or(u64::MAX)
}

/// A task of the write path that runs ([`Recorder::serves`]).
pub struct Serving {
    recorder: Recorder,
    task: TaskId,
}

impl Drop for Serving {
    fn drop(&mut self) {
        self.recorder.record(Event::Stops { task: self.task });
    }
}

/// One process of the runner. moonpool creates a fresh one at each boot.
struct Runner<T> {
    tasks: Arc<T>,
    /// The name of its group.
    group: &'static str,
}

#[async_trait]
impl<T: Tasks> Process for Runner<T> {
    fn name(&self) -> &str {
        self.group
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let topology = topology(ctx, self.tasks.as_ref());
        let me = topology.process_of(ctx.my_ip()).ok_or_else(|| {
            moonpool_sim::SimulationError::InvalidState(format!(
                "process {} is not in the topology",
                ctx.my_ip()
            ))
        })?;
        if !topology.holders.is_empty() {
            shard!(
                "journal",
                keep = Keep::Majority,
                members = topology.holder_addresses()
            );
        }
        let journals: Vec<(JournalRef, Topology)> = self
            .tasks
            .journals()
            .into_iter()
            .map(|journal| (journal, topology.clone().of_journal(journal)))
            .collect();
        // The first stop of any task ends the process. `try_join_all` reads
        // the results of a long or unsized list in order, so the stop of a
        // later task would wait until every task before it ends.
        let tasks: FuturesUnordered<_> = journals
            .iter()
            .flat_map(|(journal, topology)| {
                topology.tasks_in(me).map(|task| {
                    let recorder = Recorder::new(*journal, task.id, ctx);
                    self.tasks.run(task, topology, ctx, recorder)
                })
            })
            .collect();
        let stopped = moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => Ok(()),
            result = tasks.try_collect::<()>() => result,
        };
        match stopped {
            Ok(()) => Ok(()),
            Err(Stop::Hung(error)) if !disk_failed(ctx, ctx.my_ip()) => panic!(
                "a storage I/O of process {} passed its time limit on a disk that did not fail: {error}",
                ctx.my_ip()
            ),
            Err(stop @ (Stop::Disk(_) | Stop::Hung(_))) => {
                moonpool_sim::assert_sometimes!(
                    matches!(stop, Stop::Hung(_)),
                    "journal-sim: a failed disk hangs past the I/O time limit"
                );
                // The process exits on the failure and its supervisor starts
                // it again: a crash, so that the restart reads what the
                // device holds and not what the page cache kept.
                // The process takes its task of every journal down.
                for (journal, _) in &journals {
                    Registry::of(ctx.state(), *journal).record(now_ms(ctx), Event::DiskFailed);
                }
                let down = ctx.random().random_range(RESTART_MS);
                ctx.crash_self(RebootKind::Crash, Some(Duration::from_millis(down)))
                    .expect("a process of the runner crashes itself on a failed disk");
                // The kill lands at the next tick of the scheduler.
                ctx.shutdown().cancelled().await;
                Ok(())
            }
            // A task that stops on any other error breaks its contract: the
            // seed is red. moonpool fails a seed on a panic of a process,
            // not on its error.
            Err(Stop::Broken(error)) => panic!(
                "a task of process {} stopped on an error: {error}",
                ctx.my_ip()
            ),
        }
    }
}

/// What a task reports into the registry. A wrapper around the storage or
/// the network of the task calls it, never the code of the task.
///
/// The acceptor id of the events is the id of the task. Only a task that
/// holds the data of the journal (an acceptor) promises and votes, so only
/// its wrappers call the recorder.
#[derive(Clone)]
pub struct Recorder {
    journal: JournalRef,
    registry: Registry,
    acceptor: AcceptorId,
    now: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl Recorder {
    /// The recorder of `task` into the registry of `journal`, on the clock
    /// of `ctx`.
    #[must_use]
    pub fn new(journal: JournalRef, task: TaskId, ctx: &SimContext) -> Self {
        let time = ctx.time().clone();
        Self {
            journal,
            registry: Registry::of(ctx.state(), journal),
            acceptor: AcceptorId(u64::from(task.0)),
            now: Arc::new(move || u64::try_from(time.now().as_millis()).unwrap_or(u64::MAX)),
        }
    }

    fn record(&self, event: Event) {
        self.registry.record((self.now)(), event);
    }

    /// The journal that the task serves: its events go to the stream of
    /// this journal.
    #[must_use]
    pub fn journal(&self) -> JournalRef {
        self.journal
    }

    /// The recorder of `task`, a task that runs in the process of this
    /// recorder's task: a later node of the same machine
    /// (`under_test::incarnation`).
    #[must_use]
    pub fn incarnation(&self, task: TaskId) -> Self {
        Self {
            acceptor: AcceptorId(u64::from(task.0)),
            ..self.clone()
        }
    }

    /// The task booted and read `promise`, `votes` and the `damaged`
    /// records from its storage, and the learned records whose value
    /// rotted, at the slots `learned_faulty`. A faulty vote and a faulty
    /// learned record are each a record the core heals from its peers: an
    /// acceptor keeps its votes only above the floor point, and below it
    /// the learned record is the copy of the slot on this node.
    pub fn booted(
        &self,
        promise: Ballot,
        votes: Vec<VoteRecord>,
        damaged: Vec<DamagedRecord>,
        learned_faulty: Vec<u64>,
    ) {
        moonpool_sim::assert_sometimes!(
            !damaged.is_empty() || !learned_faulty.is_empty(),
            "journal-sim: a node boots with a faulty record"
        );
        self.record(Event::Boot {
            acceptor: self.acceptor,
            promise,
            votes,
            damaged,
        });
        if !learned_faulty.is_empty() {
            self.record(Event::LearnedFaulty {
                acceptor: self.acceptor,
                slots: learned_faulty,
            });
        }
    }

    /// The node hands `writes` to its store ([`Event::Persists`]).
    pub fn persists(&self, writes: Vec<NodeWrite>) {
        self.record(Event::Persists {
            acceptor: self.acceptor,
            writes,
        });
    }

    /// The store of the node made its last batch durable.
    pub fn persisted(&self) {
        self.record(Event::Persisted {
            acceptor: self.acceptor,
        });
    }

    /// The node read `image` back from its store at a boot.
    pub fn read_store(&self, image: NodeImage) {
        self.record(Event::StoreRead {
            acceptor: self.acceptor,
            image: Box::new(image),
        });
    }

    /// The matchmaker hands `writes` to its store.
    pub fn matchmaker_persists(&self, writes: Vec<MatchmakerWrite>) {
        self.record(Event::MatchmakerPersists {
            matchmaker: MatchmakerRef(self.acceptor.0),
            writes,
        });
    }

    /// The store of the matchmaker made its last batch durable.
    pub fn matchmaker_persisted(&self) {
        self.record(Event::MatchmakerPersisted {
            matchmaker: MatchmakerRef(self.acceptor.0),
        });
    }

    /// The matchmaker read `image` back from its store at a boot, with the
    /// scalars of a store just `formatted` or not.
    pub fn read_matchmaker_store(&self, image: MatchmakerImage, formatted: bool) {
        self.record(Event::MatchmakerStoreRead {
            matchmaker: MatchmakerRef(self.acceptor.0),
            image: Box::new(image),
            formatted,
        });
    }

    /// The storage made the learned record of `value` durable at `slot`.
    pub fn learned(&self, slot: u64, value: u64) {
        self.record(Event::Learned {
            acceptor: self.acceptor,
            slot,
            value,
        });
    }

    /// The storage made the promise `ballot` durable.
    pub fn promised(&self, ballot: Ballot) {
        self.record(Event::Promise {
            acceptor: self.acceptor,
            ballot,
        });
    }

    /// The storage made a vote durable.
    pub fn voted(&self, slot: u64, ballot: Ballot, value: u64) {
        self.record(Event::Vote {
            acceptor: self.acceptor,
            slot,
            ballot,
            value,
        });
    }

    /// The disk of the task was wiped: it lost what it promised and voted.
    pub fn wiped(&self) {
        self.record(Event::Wiped {
            acceptor: self.acceptor,
        });
    }

    /// The task is a new node of its machine, under a new id
    /// (`under_test::incarnation`): it joins the pool of the journal.
    pub fn joined(&self) {
        self.record(Event::Joined {
            acceptor: self.acceptor,
        });
    }

    /// A store of the node refused on evidence of damage: it lost what it
    /// promised and voted.
    pub fn damaged(&self) {
        self.record(Event::Damaged {
            acceptor: self.acceptor,
        });
    }

    /// A store of this task opened clean where moonpool's fault engine
    /// priced its copy lost ([`Event::PricedTooHigh`]).
    pub fn priced_too_high(&self) {
        self.record(Event::PricedTooHigh);
    }

    /// The matchmaker of this task lost its store
    /// ([`Event::MatchmakerLost`]).
    pub fn matchmaker_lost(&self) {
        self.record(Event::MatchmakerLost {
            matchmaker: MatchmakerRef(self.acceptor.0),
        });
    }

    /// The task is a new matchmaker of its machine, under a new id
    /// ([`Event::MatchmakerJoined`]).
    pub fn matchmaker_joined(&self) {
        self.record(Event::MatchmakerJoined {
            matchmaker: MatchmakerRef(self.acceptor.0),
        });
    }

    /// The node of this acceptor reports its state.
    pub fn reports_node(&self, report: NodeReport) {
        self.record(Event::NodeReport {
            acceptor: self.acceptor,
            report,
        });
    }

    /// The store of the replica of this recorder holds each slot below `end`
    /// ([`Event::ReplicaHolds`]).
    pub fn replica_holds(&self, end: u64) {
        let replica = self.task();
        self.record(Event::ReplicaHolds { replica, end });
    }

    /// The task of this recorder runs a role of the write path
    /// ([`Event::Serves`]) until the guard drops ([`Event::Stops`]): its
    /// task ends, or its process stops.
    #[must_use]
    pub fn serves(&self) -> Serving {
        let task = self.task();
        self.record(Event::Serves { task });
        Serving {
            recorder: self.clone(),
            task,
        }
    }

    /// The task of this recorder.
    pub(crate) fn task(&self) -> TaskId {
        TaskId(u16::try_from(self.acceptor.0).expect("a task id fits in 16 bits"))
    }

    /// The matchmaker of this task reports its state.
    pub fn reports_matchmaker(&self, report: MatchmakerReport) {
        self.record(Event::MatchmakerReport {
            matchmaker: MatchmakerRef(self.acceptor.0),
            report,
        });
    }

    /// The matchmaker of this task found the set `members` of `generation`
    /// chosen ([`Event::SetChosen`]).
    pub fn chose_set(&self, generation: u64, members: Vec<MatchmakerRef>) {
        self.record(Event::SetChosen {
            matchmaker: MatchmakerRef(self.acceptor.0),
            generation,
            members,
        });
    }

    /// Are the faults stopped now ([`Registry::quiet`])?
    #[must_use]
    pub fn quiet(&self) -> bool {
        self.registry.quiet()
    }

    /// How many times the faults stopped or started again
    /// ([`Registry::phase`]).
    #[must_use]
    pub fn phase(&self) -> u64 {
        self.registry.phase()
    }

    /// The members of the matchmaker set in force
    /// ([`Registry::matchmakers_in_force`]).
    #[must_use]
    pub fn matchmakers_in_force(&self) -> Vec<MatchmakerRef> {
        self.registry.matchmakers_in_force()
    }

    /// The highest ballot that an acceptor promised durably
    /// ([`Registry::highest_promise`]).
    #[must_use]
    pub fn highest_promise(&self) -> Option<Ballot> {
        self.registry.highest_promise()
    }

    /// The node of this acceptor retired.
    pub fn retired(&self) {
        self.record(Event::Retired {
            acceptor: self.acceptor,
        });
    }

    /// The matchmaker of this task ended on a release.
    pub fn released(&self) {
        self.record(Event::MatchmakerReleased {
            matchmaker: MatchmakerRef(self.acceptor.0),
        });
    }

    /// The network takes a message that promises `ballot`, before its
    /// bytes leave.
    pub fn sends_promise(&self, ballot: Ballot) {
        self.record(Event::PromiseSent {
            acceptor: self.acceptor,
            ballot,
        });
    }

    /// The network takes the result of request `request` of `client`, chosen in `slot`,
    /// with its outcome as text, before its bytes leave.
    pub fn sends_reply(&self, client: u64, request: u64, slot: u64, outcome: String) {
        self.record(Event::Reply {
            client,
            request,
            slot,
            outcome,
        });
    }

    /// The network takes a message that carries a vote, before its bytes
    /// leave.
    pub fn sends_vote(&self, slot: u64, ballot: Ballot, value: u64) {
        self.record(Event::VoteSent {
            acceptor: self.acceptor,
            slot,
            ballot,
            value,
        });
    }
}
