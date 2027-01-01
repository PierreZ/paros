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
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{SimContext, SimulationBuilder, SimulationResult};

use crate::event::{CallId, JournalRef};
use crate::level::Level;
use crate::operation::{Answer, Change, ChangeAnswer, Operation, Writers};
use crate::topology::TaskId;

/// A journal that the simulation runs and judges.
#[async_trait]
pub trait System: Send + Sync + 'static {
    /// The name of the system, as the report shows it.
    fn name(&self) -> &'static str;

    /// The journal that the calls of this trait are about: its events go to
    /// the stream of this journal ([`Registry::of`](crate::event::Registry::of)).
    fn journal(&self) -> JournalRef;

    /// Does the system survive a rotted record? A system with one copy of
    /// each record cannot: the levels never rot its disk.
    fn survives_rot(&self) -> bool;

    /// The time between two wipes at a level that wipes disks, in
    /// milliseconds; `None` for that of moonpool. The fault engine still
    /// judges each wipe.
    fn wipe_interval_ms(&self) -> Option<Range<usize>> {
        None
    }

    /// The system runs at `level`. A campaign calls it once, before it
    /// builds the simulation. A system that does nothing more at a higher
    /// level ignores it.
    fn at_level(&mut self, level: Level) {
        let _ = level;
    }

    /// Does the quiet tail read the journal while a program writes it, one
    /// block after the other ([`crate::workload`])? No by default.
    fn reads_beside_writes(&self) -> bool {
        false
    }

    /// The names of the groups of processes of the system, as
    /// [`System::processes`] registers them: the groups that lose power
    /// together in an outage ([`Level::apply_to`]). A system that gives
    /// none has no outage.
    fn groups(&self) -> Vec<&'static str> {
        Vec::new()
    }

    /// Adds the processes of the system to `builder`: its groups, each
    /// with the faults that its group and the level of [`System::at_level`]
    /// allow.
    fn processes(&self, builder: SimulationBuilder) -> SimulationBuilder;

    /// The nodes that stopped after a retirement in this run, for the
    /// operator: it never books a retired node. A system that never retires
    /// a node gives none.
    fn retired(&self, ctx: &SimContext) -> BTreeSet<TaskId> {
        let _ = ctx;
        BTreeSet::new()
    }

    /// The program wants `node` out of the journal, for ever: each journal
    /// controller learns it. A system with no controller does nothing.
    fn leave(&self, ctx: &SimContext, node: TaskId) {
        let _ = (ctx, node);
    }

    /// The program wants `matchmaker` out of the journal, for ever: each journal
    /// controller learns it. A system with no controller does nothing.
    fn leave_matchmaker(&self, ctx: &SimContext, matchmaker: TaskId) {
        let _ = (ctx, matchmaker);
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
    /// them. A system with no leader gives zero, and has no quiet tail
    /// ([`End::new`](crate::end::End::new)).
    fn window(&self) -> Duration {
        Duration::ZERO
    }

    /// The windows of beats in a row that a member misses before the journal
    /// controllers of this run call it silent. A system with no controller
    /// gives one: each missed window counts.
    fn silent_windows(&self, ctx: &SimContext) -> u64 {
        let _ = ctx;
        1
    }

    /// The longest time that a node or a replica keeps a learned record in
    /// memory before it starts to write it to its disk. The time of the network
    /// and of the disk is not in it. The judge of the quiet tail lets
    /// a disk be so late in a quiet gap, where the clients still write. A
    /// system that keeps none gives zero.
    fn learned_late(&self, ctx: &SimContext) -> Duration {
        let _ = ctx;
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

    /// The pool of matchmakers that the topology of the seed drew: every
    /// matchmaker that a set may name. The judge of the quiet tail reads it
    /// from here, not from the system's own reports. A system with no pool
    /// gives none.
    fn matchmaker_pool(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let _ = ctx;
        None
    }

    /// The nodes of the first configuration that the topology of the seed
    /// drew. The judge of the inputs reads from here whether the journal is
    /// single. A system with no such configuration gives none.
    fn first_members(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let _ = ctx;
        None
    }

    /// The tasks of the write path that the topology of the seed drew: the
    /// batchers, the unbatchers and the proxy leaders, which hold nothing
    /// and through which a write goes, and the replicas, which answer the
    /// writes of their slots. The judge of the quiet tail asks each of them to run
    /// before it calls the journal settled. A system with no such task
    /// gives none.
    fn write_path(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let _ = ctx;
        None
    }

    /// The replicas of the replica tier that the topology of the seed drew.
    /// The judge of the quiet tail asks each of them to learn the log before
    /// it calls the journal settled. A system with no such tier gives none.
    fn replicas(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let _ = ctx;
        None
    }

    /// How the clients write the journal of this seed. A system with one
    /// writer gives [`Writers::One`].
    fn writers(&self, ctx: &SimContext) -> Writers {
        let _ = ctx;
        Writers::One
    }

    /// The shards of the nodes of the journal that stand beyond the state
    /// in force, once the journal settled with no move: a view with a next
    /// configuration or an older one. Each one keeps nodes from the faults
    /// that nothing needs any more. A system that declares no shard gives
    /// none.
    fn stale_shards(&self, ctx: &SimContext) -> Vec<String> {
        let _ = ctx;
        Vec::new()
    }

    /// May the operator start a move onto `nodes` now? A system that
    /// loses nodes says no when a majority of `nodes` is not left once the
    /// lost nodes are out: a move onto them could never end, and every
    /// later leader would need a majority of them. A system that loses no
    /// node says yes.
    fn may_book(&self, ctx: &SimContext, nodes: &[TaskId]) -> bool {
        let _ = (ctx, nodes);
        true
    }

    /// May the operator ask for a handover of the matchmaker set to
    /// `matchmakers` now? A system that loses matchmakers says no when one
    /// of them is lost: the caller books the members of the target with
    /// moonpool's fault engine, which counts each one as a whole copy, so
    /// that the pool holds as many clean matchmakers as the target once it
    /// is chosen. A system that loses no matchmaker says yes.
    fn may_hand_over(&self, ctx: &SimContext, matchmakers: &[TaskId]) -> bool {
        let _ = (ctx, matchmakers);
        true
    }

    /// Does a move onto `nodes` keep what its quorum system needs of nodes
    /// that are not lost (a majority, or all but the failures that a grid
    /// tolerates)? The quiet tail asks this. A system that loses no node
    /// says yes.
    fn keeps_quorum(&self, ctx: &SimContext, nodes: &[TaskId]) -> bool {
        let _ = (ctx, nodes);
        true
    }

    /// The sizes of a configuration that a move of the operator names: 3
    /// or 5 nodes, or the one size of a grid journal (`rows * cols`).
    fn move_sizes(&self, ctx: &SimContext) -> Vec<usize> {
        let _ = ctx;
        vec![3, 5]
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
    /// Sends one call and waits for its answer.
    ///
    /// The client gives up after a time with no progress and returns
    /// [`Answer::Unknown`]: while the data of the call moves, it waits
    /// (`Tunables::call_timeout` of paros-journal).
    /// The system may send copies of one call by itself (the handle sends
    /// a request again under the same id), and runs them at most once; the
    /// workload decides when a call is sent again under a new event of the
    /// stream. A retry has the same `call` and the same operation, and the
    /// system must see it as the same call. Two calls can have equal
    /// operations (two empty writes): only `call` tells them apart.
    async fn call(&self, call: CallId, op: &Operation) -> Answer;

    /// The workload gives up `call`, which ended [`Answer::Unknown`]:
    /// it never sends it again. A system that kept something to send it
    /// again as the same call lets go of it.
    fn forget(&self, call: CallId) {
        let _ = call;
    }

    /// Sends one change of members and waits for its answer, as
    /// [`JournalClient::call`] does. Like [`JournalClient::call`], it never sends it again by
    /// itself.
    async fn change(&self, change: &Change) -> ChangeAnswer;
}
