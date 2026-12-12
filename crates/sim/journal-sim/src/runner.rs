//! The runner: it starts the tasks of a journal in the processes of a
//! seed, and it gives each task a [`Recorder`] into the registry.
//!
//! Stage 1 has no host of roles (plan, "The runner"). The runner is this
//! small piece of journal-sim:
//!
//! - it registers one group of processes with moonpool ([`processes`]),
//!   and moonpool draws how many the seed has;
//! - each process, at each boot, reads the [`Topology`] of the seed and
//!   starts the tasks placed in it, with fresh memory;
//! - it declares the data of the journal with `shard!`, for a system that
//!   gives its holders ([`Shape::holders`]): the addresses of the tasks that
//!   hold it, and how many of them it may lose. So the faults of moonpool
//!   stay inside what the journal tolerates, also when several tasks share
//!   one process. A system whose holders change declares its own shards;
//! - it gives each task a [`Recorder`]. The system under test puts thin
//!   wrappers around its storage and its network, and the wrappers call the
//!   recorder. The code of the task does not know that it is observed.
//!
//! The registry keeps only what a judge reads: the boot, the durable
//! promises and votes, and each promise and vote that a task sends. The
//! judge of votes ([`crate::judge::votes`]) reads them.

use std::ops::RangeInclusive;
use std::sync::Arc;

use async_trait::async_trait;
use moonpool_sim::{
    Process, SimContext, SimulationBuilder, SimulationResult, TimeProvider, shard,
    shard::{Replica, Replication},
};

use crate::event::{AcceptorId, Ballot, DamagedRecord, Event, Registry, VoteRecord};
use crate::topology::{GROUP, PROCESSES, Shape, Task, TaskId, Topology};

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

    /// Runs `task` until it stops or the process reboots. The task finds
    /// its peers in `topology`, and reports through `recorder` from the
    /// wrappers around its storage and its network.
    ///
    /// # Errors
    ///
    /// The task stopped on an error that its contract does not permit. The
    /// runner then fails the seed.
    async fn run(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: Recorder,
    ) -> SimulationResult<()>;
}

/// Registers the processes of the runner in `builder`: one group of
/// [`Tasks::process_count`] processes that run the tasks of `tasks`.
#[must_use]
pub fn processes<T: Tasks>(builder: SimulationBuilder, tasks: Arc<T>) -> SimulationBuilder {
    builder.processes(tasks.process_count(), move || {
        Box::new(Runner {
            tasks: Arc::clone(&tasks),
        })
    })
}

/// The topology of the seed, for a workload: the same that the processes
/// see.
#[must_use]
pub fn topology<T: Tasks>(ctx: &SimContext, tasks: &T) -> Topology {
    Topology::of(ctx, |ctx| tasks.draw(ctx))
}

/// One process of the runner. moonpool creates a fresh one at each boot.
struct Runner<T> {
    tasks: Arc<T>,
}

#[async_trait]
impl<T: Tasks> Process for Runner<T> {
    fn name(&self) -> &str {
        GROUP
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
            let replicas = topology
                .holder_addresses()
                .into_iter()
                .map(Replica::new)
                .collect();
            shard!(
                "journal",
                current = Replication::tolerates(replicas, topology.tolerates, topology.tolerates)
            );
        }
        let registry = Registry::of(ctx.state());
        let tasks = topology.tasks_in(me).map(|task| {
            let recorder = Recorder::new(registry.clone(), task.id, ctx);
            self.tasks.run(task, &topology, ctx, recorder)
        });
        // A task that stops on an error breaks its contract: the seed is red.
        // moonpool fails a seed on a panic of a process, not on its error.
        let stopped = moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => Ok(()),
            result = futures::future::try_join_all(tasks) => result.map(drop),
        };
        if let Err(error) = stopped {
            panic!(
                "a task of process {} stopped on an error: {error}",
                ctx.my_ip()
            );
        }
        Ok(())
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
    registry: Registry,
    acceptor: AcceptorId,
    now: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl Recorder {
    fn new(registry: Registry, task: TaskId, ctx: &SimContext) -> Self {
        let time = ctx.time().clone();
        Self {
            registry,
            acceptor: AcceptorId(u64::from(task.0)),
            now: Arc::new(move || u64::try_from(time.now().as_millis()).unwrap_or(u64::MAX)),
        }
    }

    fn record(&self, event: Event) {
        self.registry.record((self.now)(), event);
    }

    /// The task booted and read `promise`, `votes` and the `damaged`
    /// records from its storage.
    pub fn booted(&self, promise: Ballot, votes: Vec<VoteRecord>, damaged: Vec<DamagedRecord>) {
        self.record(Event::Boot {
            acceptor: self.acceptor,
            promise,
            votes,
            damaged,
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

    /// The node of this acceptor reports whether it knows a configuration
    /// that names it.
    pub fn reports_named(&self, named: bool) {
        self.record(Event::Named {
            acceptor: self.acceptor,
            named,
        });
    }

    /// The node of this acceptor retired.
    pub fn retired(&self) {
        self.record(Event::Retired {
            acceptor: self.acceptor,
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
