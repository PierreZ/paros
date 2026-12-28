//! The machines of the example: they run each task of the journal on its
//! own disk and address, and the program can lose a disk and bring a
//! machine back under a new id.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::matchmaker::MemRegistry;
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::{Address, JournalConfig, Role};
use paros_journal::handle::Handle;
use paros_journal::measured::{MeasuredNetwork, MeasuredStorage};
use paros_journal::numbers::NoMetrics;
use paros_journal::ports::{Clock, Network, Storage};
use paros_journal::task::{
    Observer, Policy, TaskError, run_batcher, run_controller, run_matchmaker, run_node,
    run_proxy_leader, run_replica, run_unbatcher,
};
use paros_journal::wire::Packet;

use paros_metrics::MemoryMetrics;

use super::clock::{Draws, VirtualClock};
use super::disks::{MatchmakerDisk, NodeDisk};
use super::executor::Executor;
use super::wire::{Mailboxes, Wire};

/// The gate that the journal controller waits at before it starts.
const CONTROLLER_GATE: &str = "start-controller";

/// Every wait of the example ends within this much simulated time, or the
/// example fails: a wait that never ends would only stop at the timeout of
/// CI.
const WAIT_LIMIT: Duration = Duration::from_secs(60);

/// A write of a disk that takes longer is a slow one.
const SLOW_WRITE: Duration = Duration::from_millis(100);

/// The machines of one process: a network, a clock and a disk for each
/// node.
pub struct Machines {
    config: JournalConfig,
    pub clock: VirtualClock,
    pub mailboxes: Rc<RefCell<Mailboxes>>,
    disks: RefCell<BTreeMap<NodeId, NodeDisk>>,
    /// The nodes whose task ended because they retired.
    retired: Rc<RefCell<BTreeSet<NodeId>>>,
    /// What the tasks count of their disks and of their network.
    pub metrics: Rc<MemoryMetrics>,
    /// The network of the program itself: it opens the gates of the tasks
    /// that start later.
    program: Wire,
}

impl Machines {
    pub fn new(config: JournalConfig) -> Self {
        let mailboxes = Rc::new(RefCell::new(Mailboxes::default()));
        let program = Wire {
            me: Address::from("program"),
            mailboxes: Rc::clone(&mailboxes),
        };
        Self {
            config,
            clock: VirtualClock::default(),
            mailboxes,
            disks: RefCell::default(),
            retired: Rc::default(),
            metrics: Rc::default(),
            program,
        }
    }

    /// The network of the task at `me`.
    fn wire(&self, me: &Address) -> Wire {
        Wire {
            me: me.clone(),
            mailboxes: Rc::clone(&self.mailboxes),
        }
    }

    /// The network of the task `role` at `me`, counted.
    fn counted_wire(&self, role: Role, me: &Address) -> MeasuredNetwork<Wire, Rc<MemoryMetrics>> {
        MeasuredNetwork::new(self.wire(me), Rc::clone(&self.metrics), role)
    }

    /// The disk of the task `role`, counted.
    fn counted_disk<S: Storage>(
        &self,
        role: Role,
        disk: S,
    ) -> MeasuredStorage<S, VirtualClock, Rc<MemoryMetrics>> {
        let (clock, metrics) = (self.clock.clone(), Rc::clone(&self.metrics));
        MeasuredStorage::new(disk, clock, metrics, role, SLOW_WRITE)
    }

    /// Runs each task of the journal on `executor`, and a journal
    /// controller with `policy`. A node of `later` has a blank disk and
    /// waits until [`Machines::bring_back`]; the controller waits until
    /// [`Machines::start_controller`].
    pub fn spawn(&self, executor: &mut Executor, later: &[NodeId], policy: Policy) {
        for (role, address) in self.config.tasks() {
            println!("   {} at {address}", role.name());
            match role {
                Role::Node(id) => self.spawn_node(executor, id, later.contains(&id)),
                Role::Matchmaker(id) => self.spawn_matchmaker(executor, id),
                Role::Controller(id) => self.spawn_controller(executor, id, policy),
                Role::Batcher(index) => self.spawn_batcher(executor, index),
                Role::Unbatcher(index) => self.spawn_unbatcher(executor, index),
                Role::ProxyLeader(index) => self.spawn_proxy_leader(executor, index),
                Role::Replica(index) => self.spawn_replica(executor, index),
            }
        }
    }

    /// Runs batcher `index`: it keeps nothing on disk.
    fn spawn_batcher(&self, executor: &mut Executor, index: usize) {
        let (config, clock) = (self.config.clone(), self.clock.clone());
        let network = self.counted_wire(Role::Batcher(index), &config.batchers[index]);
        executor.spawn(async move {
            let stopped = run_batcher(&config, index, network, clock).await;
            panic!("the batcher stopped: {stopped:?}");
        });
    }

    /// Runs unbatcher `index`: it keeps nothing on disk.
    fn spawn_unbatcher(&self, executor: &mut Executor, index: usize) {
        let config = self.config.clone();
        let network = self.counted_wire(Role::Unbatcher(index), &config.unbatchers[index]);
        executor.spawn(async move {
            let stopped = run_unbatcher(&config, index, network).await;
            panic!("the unbatcher stopped: {stopped:?}");
        });
    }

    /// Runs proxy leader `index`: it keeps nothing on disk.
    fn spawn_proxy_leader(&self, executor: &mut Executor, index: usize) {
        let config = self.config.clone();
        let network = self.counted_wire(Role::ProxyLeader(index), &config.proxy_leaders[index]);
        executor.spawn(async move {
            let stopped = run_proxy_leader(&config, index, network).await;
            panic!("the proxy leader stopped: {stopped:?}");
        });
    }

    /// Runs replica `index` on a disk of its own: it keeps the chosen log.
    fn spawn_replica(&self, executor: &mut Executor, index: usize) {
        let config = self.config.clone();
        let disk = NodeDisk::formatted(config.replica_config(index));
        let disk = self.counted_disk(Role::Replica(index), disk);
        let network = self.counted_wire(Role::Replica(index), &config.replicas[index]);
        let clock = self.clock.clone();
        executor.spawn(async move {
            let stopped = run_replica(&config, index, disk, network, clock, |_| {}).await;
            panic!("replica {index} stopped: {stopped:?}");
        });
    }

    /// Runs the journal controller `id` with `policy`, once
    /// [`Machines::start_controller`] opens its gate.
    fn spawn_controller(&self, executor: &mut Executor, id: NodeId, policy: Policy) {
        let (config, clock) = (self.config.clone(), self.clock.clone());
        let network = self.counted_wire(Role::Controller(id), &config.controllers[&id]);
        let start = self.gate(CONTROLLER_GATE);
        let metrics = Rc::clone(&self.metrics);
        executor.spawn(async move {
            start.await;
            let random = Draws(Cell::new(0x2545_f491_4f6c_dd1d ^ id.0));
            let stopped = run_controller(
                &config,
                id,
                network,
                clock,
                random,
                policy,
                Observer::of(metrics),
            )
            .await;
            panic!("the controller stopped: {stopped:?}");
        });
    }

    /// A handle at `me`, with its receiver running on `executor`.
    pub fn handle(&self, executor: &mut Executor, me: &str) -> Handle<Wire, VirtualClock> {
        // Each handle draws its own ids: two handles with the same draws
        // would speak as one client of the client table.
        // FNV-1a of the address.
        let salt = me.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        });
        let me = Address::from(me);
        let ids = Draws(Cell::new(0x6a09_e667_f3bc_c908 ^ salt));
        let network = self.wire(&me);
        let (handle, receiver) =
            Handle::new(self.config.clone(), me, network, self.clock.clone(), &ids);
        executor.spawn(async move {
            let _ = receiver.run().await;
        });
        handle
    }

    /// The machine of node `id` stops, and its disk is wiped.
    pub fn lose_disk(&self, id: NodeId) {
        self.disks.borrow()[&id].wipe();
        let address = self.config.nodes[&id].clone();
        self.mailboxes.borrow_mut().down.insert(address);
    }

    /// Runs node `id` again on its disk, as a careless program would after
    /// [`Machines::lose_disk`].
    pub async fn run_again(&self, id: NodeId) -> Result<(), TaskError> {
        let disk = self.disks.borrow()[&id].clone();
        let clock = self.clock.clone();
        let (program, random) = (self.program.clone(), Draws(Cell::new(1)));
        run_node(&self.config, id, disk, program, clock, random, NoMetrics).await
    }

    /// A machine comes back with an empty disk under the new id `id`: the
    /// program formats the disk with the identity of `id`, and the node
    /// starts.
    pub async fn bring_back(&self, id: NodeId) {
        self.disks.borrow()[&id].format(self.config.node_config(id));
        self.open(&format!("start-{}", self.config.nodes[&id]))
            .await;
    }

    /// Whether the task of node `id` ended because the node retired.
    pub fn retired(&self, id: NodeId) -> bool {
        self.retired.borrow().contains(&id)
    }

    /// The journal controller starts.
    pub async fn start_controller(&self) {
        self.open(CONTROLLER_GATE).await;
    }

    /// How many packets went through the network.
    pub fn sent(&self) -> usize {
        self.mailboxes.borrow().sent
    }

    /// Panics when `what` began at `start` and is still not done after
    /// [`WAIT_LIMIT`].
    pub fn give_up_after(&self, start: Duration, what: &str) {
        let waited = self.clock.now().saturating_sub(start);
        assert!(
            waited < WAIT_LIMIT,
            "{what} did not end within {WAIT_LIMIT:?} of simulated time"
        );
    }

    fn spawn_node(&self, executor: &mut Executor, id: NodeId, later: bool) {
        let disk = if later {
            NodeDisk::blank()
        } else {
            NodeDisk::formatted(self.config.node_config(id))
        };
        self.disks.borrow_mut().insert(id, disk.clone());
        let lost = Rc::clone(&disk.lost);
        let disk = self.counted_disk(Role::Node(id), disk);
        let config = self.config.clone();
        let network = self.counted_wire(Role::Node(id), &config.nodes[&id]);
        let (clock, random) = (
            self.clock.clone(),
            Draws(Cell::new(0x9e37_79b9_7f4a_7c15 ^ id.0)),
        );
        let start = later.then(|| self.gate(&format!("start-{}", config.nodes[&id])));
        let (retired, metrics) = (Rc::clone(&self.retired), Rc::clone(&self.metrics));
        executor.spawn(async move {
            if let Some(start) = start {
                start.await;
            }
            // A node runs until it retires, until its storage or its network
            // fails, which never happens here, or until its machine stops.
            let retired = Rc::clone(&retired);
            let mut node = Box::pin(run_node(&config, id, disk, network, clock, random, metrics));
            let stopped = std::future::poll_fn(|cx| {
                if lost.get() {
                    Poll::Ready(None)
                } else {
                    node.as_mut().poll(cx).map(Some)
                }
            })
            .await;
            match stopped {
                Some(Ok(())) => {
                    retired.borrow_mut().insert(id);
                    println!("   node {id} stopped: it retired");
                }
                Some(Err(error)) => panic!("node {id} stopped: {error}"),
                None => println!("   node {id} stopped: its machine is gone"),
            }
        });
    }

    /// Matchmaker `id`, with a disk that holds the identity mark: a member
    /// of the first set serves generation 0, a spare waits for a handover.
    fn spawn_matchmaker(&self, executor: &mut Executor, id: MatchmakerId) {
        let store = MemRegistry::formatted();
        let disk = MatchmakerDisk(Rc::new(RefCell::new(store)));
        let disk = self.counted_disk(Role::Matchmaker(id), disk);
        let (config, clock) = (self.config.clone(), self.clock.clone());
        let network = self.counted_wire(Role::Matchmaker(id), &config.matchmakers[&id]);
        executor.spawn(async move {
            let stopped = run_matchmaker(&config, id, disk, network, clock).await;
            panic!("matchmaker {} stopped: {stopped:?}", id.0);
        });
    }

    /// A future that ends when a packet reaches `name`.
    fn gate(&self, name: &str) -> impl Future<Output = ()> + use<> {
        let gate = self.wire(&Address::from(name));
        async move {
            let _ = gate.receive().await;
        }
    }

    async fn open(&self, name: &str) {
        let start = Packet::AskFeedback {
            reply_to: self.program.me.clone(),
            ask: 0,
        };
        let _ = self.program.send(&Address::from(name), start).await;
    }
}

/// The numbers of `ids`, as the trace prints them.
pub fn ids(ids: &[NodeId]) -> Vec<u64> {
    ids.iter().map(|id| id.0).collect()
}
