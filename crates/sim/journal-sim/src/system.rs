//! What a system under test gives the simulation.
//!
//! A system is a set of processes that moonpool-sim boots, kills and
//! restarts, and a client that the workload calls. The simulation knows
//! nothing else of it. Step 3 of the plan implements it with one journal of
//! `paros-journal` on the moonpool adapter.
//!
//! The processes run the production code on the moonpool providers that
//! [`SimContext`] gives them, with no variant for the simulation. The
//! [`runner`](crate::runner) starts their tasks, and its wrappers report
//! their promises and votes to the [`Registry`](crate::event::Registry).

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{AttritionVictims, SimContext, SimulationBuilder, SimulationResult};

use crate::level::Level;
use crate::operation::{Answer, Change, ChangeAnswer, Operation};
use crate::topology::TaskId;

/// A journal that the simulation runs and judges.
#[async_trait]
pub trait System: Send + Sync + 'static {
    /// The name of the system, as the report shows it.
    fn name(&self) -> &'static str;

    /// Does the system survive a rotted record? A system with one copy of
    /// each record cannot: the levels never rot its disk.
    fn survives_rot(&self) -> bool;

    /// The system runs at `level`. A campaign calls it once, before it
    /// builds the simulation. A system that does nothing more at a higher
    /// level ignores it.
    fn at_level(&mut self, level: Level) {
        let _ = level;
    }

    /// Adds the processes of the system to `builder`.
    fn processes(&self, builder: SimulationBuilder) -> SimulationBuilder;

    /// The processes that the levels may stop, and how many may be down at
    /// one time.
    fn victims(&self) -> (AttritionVictims, usize);

    /// The nodes that stopped after a retirement in this run, for the
    /// operator: it never books a retired node. A system that never retires
    /// a node gives none.
    fn retired(&self, ctx: &SimContext) -> BTreeSet<TaskId> {
        let _ = ctx;
        BTreeSet::new()
    }

    /// The journal controllers of the run, for the coverage marks of the
    /// quiet tail. A system with no controller gives none.
    fn controllers(&self, ctx: &SimContext) -> Controllers {
        let _ = ctx;
        Controllers::default()
    }

    /// The longest window of beats of a leader of the system: the judge of
    /// the quiet tail asks the journal to stay settled in one leadership
    /// for [`STEADY_WINDOWS`](crate::judge::settle::STEADY_WINDOWS) of
    /// them. A system with no leader gives zero.
    fn window(&self) -> Duration {
        Duration::ZERO
    }

    /// The pool of nodes that the topology of the seed drew: every node
    /// that a configuration may name. The judge of the inputs reads it
    /// from here, not from the system's own answer. A system with no pool
    /// gives none.
    fn pool(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let _ = ctx;
        None
    }

    /// May the operator start a move onto `nodes` now? A system whose
    /// kill policy keeps a fresh spare for each lost node until its heal
    /// ends says no when the move would name a spare that a heal needs, or
    /// when a majority of `nodes` is not left once the lost nodes are out
    /// (a wipe already decided counts). It does not count the members that
    /// are down, as the kill policy does at a wipe: the operator does not
    /// know which process is down. A booking is never released, also when
    /// the move is refused: the policy stays on the safe side.
    /// On yes, it holds the spares of `nodes` as used from now on, so that
    /// a later wipe counts on none of them. A system that wipes nothing
    /// says yes.
    fn may_book(&self, ctx: &SimContext, nodes: &[TaskId]) -> bool {
        let _ = (ctx, nodes);
        true
    }

    /// Does a move onto `nodes` keep a majority of nodes that are not lost
    /// (a wipe already decided counts)? The quiet tail asks only this: no
    /// wipe comes after the faults stop, so it keeps no spare in reserve.
    /// A system that wipes nothing says yes.
    fn keeps_majority(&self, ctx: &SimContext, nodes: &[TaskId]) -> bool {
        let _ = (ctx, nodes);
        true
    }

    /// A connection to the system, for the workload.
    ///
    /// # Errors
    ///
    /// The network runtime of the client does not start.
    async fn connect(&self, ctx: &SimContext) -> SimulationResult<Connection>;
}

/// What a system says about its journal controllers
/// ([`System::controllers`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Controllers {
    /// Each start of a controller, with the length of the event stream
    /// ([`Registry::len`](crate::event::Registry::len)) when it started: the
    /// first start, and each restart (of its process, or of the task
    /// alone). A controller keeps nothing across a restart. The place in
    /// the stream orders a start against the events with no clock: the
    /// clocks of the processes drift apart from the cut level on.
    pub starts: Vec<(TaskId, usize)>,
    /// Each move that a controller ordered: the members that it asked for,
    /// and the place in the stream where the run that ordered it started.
    pub moves: Vec<(Vec<TaskId>, usize)>,
}

impl Controllers {
    /// Did a run of a controller that started after the event at place
    /// `seq` of the stream order a move onto exactly `members`? Every
    /// controller first starts with the stream, before any event of the
    /// system, so such a run is a restart, and it remembers nothing from
    /// before that event.
    #[must_use]
    pub fn moved_by_a_run_after(&self, members: &[TaskId], seq: u64) -> bool {
        let mut members = members.to_vec();
        members.sort_unstable();
        self.moves.iter().any(|(asked, started)| {
            let mut asked = asked.clone();
            asked.sort_unstable();
            asked == members && *started as u64 > seq
        })
    }
}

/// The future that runs the network of a client. The workload polls it
/// beside its calls, and drops it at the end.
pub type Driver = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A client of the system, with the network runtime that it needs.
pub struct Connection {
    /// The client. Each client of the workload calls through it.
    pub client: Arc<dyn JournalClient>,
    /// The network runtime of the client.
    pub driver: Driver,
}

/// The client of one journal, as the workload calls it.
#[async_trait]
pub trait JournalClient: Send + Sync {
    /// Sends one call and waits for its answer, at most `timeout`.
    ///
    /// The client gives up after `timeout` and returns [`Answer::Unknown`].
    /// It never sends a call again by itself: the workload decides when a
    /// call is sent again, so that each send is an event of the stream. A
    /// retry has the same operation, and the system must see it as the
    /// same call.
    async fn call(&self, op: &Operation, timeout: Duration) -> Answer;

    /// Sends one change of members and waits for its answer, at most
    /// `timeout`. Like [`JournalClient::call`], it never sends it again by
    /// itself.
    async fn change(&self, change: &Change, timeout: Duration) -> ChangeAnswer;
}
