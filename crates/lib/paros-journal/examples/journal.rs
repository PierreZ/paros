//! One journal in one process: three nodes, two spare nodes, three
//! matchmakers, a spare matchmaker, a journal controller and a handle.
//!
//! A program that is not paros uses the journal like this. It implements
//! the four traits of `paros_journal::ports` (here: disks and a network in
//! memory, a clock that the program moves, a small random source), runs
//! each task of the journal, and makes the four calls through a handle.
//! Then an operator moves the journal onto the spare node, retires the
//! node that left, and hands the matchmakers over to a set with the spare
//! matchmaker. Last, a node loses its disk: it never runs again under its
//! id, its machine comes back as the second spare, and the journal
//! controller moves the journal onto it with nobody watching.
//!
//! The library starts no runtime, so this example has a small executor of
//! its own (`Executor`): it polls the tasks that are awake, and when none
//! is, it moves the clock to the next timer. Nothing is random but the
//! seed of the election timeouts, so each run prints the same trace.
//!
//! Run it with `cargo run -p paros-journal --example journal`.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use paros_consensus::contract::MemStorage;
use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId};
use paros_consensus::{NodeId, Value, WriteOp};
use paros_journal::config::{Address, JournalConfig, Role};
use paros_journal::handle::{CallError, Handle};
use paros_journal::ports::{Clock, Network, Random, Storage};
use paros_journal::task::{
    HandoverRound, Policy, TaskError, run_controller, run_matchmaker, run_node,
};
use paros_journal::wire::{ChangeRefusal, Packet, RetireWait};

// ---- the four traits, in memory ---------------------------------------------

/// The disk of a node: the reference store of paros-consensus, formatted
/// with the node's identity (its `Config`) when the program creates the
/// node. A wiped disk holds nothing, not even the identity. A persist is
/// durable when it returns.
#[derive(Clone)]
struct NodeDisk {
    store: Rc<RefCell<Option<MemStorage>>>,
    /// The machine of the disk stopped: the task that ran on it is gone.
    lost: Rc<Cell<bool>>,
}

impl NodeDisk {
    /// A disk formatted for the node of `config`.
    fn formatted(config: paros_consensus::Config) -> Self {
        Self {
            store: Rc::new(RefCell::new(Some(MemStorage::new(config)))),
            lost: Rc::default(),
        }
    }

    /// A disk that no node was given yet: it holds no identity mark.
    fn blank() -> Self {
        Self {
            store: Rc::default(),
            lost: Rc::default(),
        }
    }

    /// The program formats the disk for the node of `config`.
    fn format(&self, config: paros_consensus::Config) {
        let mut store = self.store.borrow_mut();
        assert!(store.is_none(), "the program formats only a blank disk");
        *store = Some(MemStorage::new(config));
    }

    /// The machine stops and its disk is lost: it comes back with an empty
    /// one.
    fn wipe(&self) {
        self.lost.set(true);
        *self.store.borrow_mut() = None;
    }
}

impl Storage for NodeDisk {
    type Image = Option<MemStorage>;
    type Write = WriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
        std::future::ready(Ok(self.store.borrow().clone()))
    }

    fn persist(&mut self, writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
        let written = match self.store.borrow_mut().as_mut() {
            Some(disk) => {
                disk.apply(writes);
                Ok(())
            }
            None => Err(io::Error::other("the disk was wiped")),
        };
        std::future::ready(written)
    }
}

/// The disk of a node's handover of the matchmakers: the round of its
/// decree.
struct RoundDisk(Rc<Cell<u64>>);

impl Storage for RoundDisk {
    type Image = HandoverRound;
    type Write = HandoverRound;

    fn load(&mut self) -> impl Future<Output = io::Result<HandoverRound>> {
        std::future::ready(Ok(HandoverRound(self.0.get())))
    }

    fn persist(&mut self, writes: &[HandoverRound]) -> impl Future<Output = io::Result<()>> {
        if let Some(HandoverRound(round)) = writes.last() {
            self.0.set(*round);
        }
        std::future::ready(Ok(()))
    }
}

/// The disk of a matchmaker: formatted at its creation for a member of the
/// first set, fresh for a spare.
struct MatchmakerDisk(Rc<RefCell<MemRegistry>>);

impl Storage for MatchmakerDisk {
    type Image = MemRegistry;
    type Write = MatchmakerWriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<MemRegistry>> {
        std::future::ready(Ok(self.0.borrow().clone()))
    }

    fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> impl Future<Output = io::Result<()>> {
        for write in writes {
            self.0.borrow_mut().apply(write);
        }
        std::future::ready(Ok(()))
    }
}

/// A queue of packets for each address, and the waker of its receiver.
#[derive(Default)]
struct Mailboxes {
    queues: BTreeMap<Address, VecDeque<Packet>>,
    wakers: BTreeMap<Address, Waker>,
    /// The addresses whose machine is down: nothing reaches them, and
    /// nothing leaves them.
    down: std::collections::BTreeSet<Address>,
    /// How many packets went through the network.
    sent: usize,
}

/// The network of one address: it delivers every packet, in order.
#[derive(Clone)]
struct Wire {
    me: Address,
    mailboxes: Rc<RefCell<Mailboxes>>,
}

impl Network for Wire {
    fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
        let mut mailboxes = self.mailboxes.borrow_mut();
        if mailboxes.down.contains(&self.me) || mailboxes.down.contains(to) {
            return std::future::ready(Ok(()));
        }
        mailboxes.sent += 1;
        mailboxes
            .queues
            .entry(to.clone())
            .or_default()
            .push_back(packet);
        if let Some(waker) = mailboxes.wakers.remove(to) {
            waker.wake();
        }
        std::future::ready(Ok(()))
    }

    async fn receive(&self) -> io::Result<Packet> {
        std::future::poll_fn(|cx| {
            let mut mailboxes = self.mailboxes.borrow_mut();
            if mailboxes.down.contains(&self.me) {
                return Poll::Pending;
            }
            let next = mailboxes
                .queues
                .get_mut(&self.me)
                .and_then(VecDeque::pop_front);
            if let Some(packet) = next {
                return Poll::Ready(Ok(packet));
            }
            mailboxes.wakers.insert(self.me.clone(), cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Every task of this program runs in one process.
    fn host(&self, address: &Address) -> String {
        address.0.clone()
    }
}

/// The time of the program: the executor moves it to the next timer when
/// every task waits.
#[derive(Clone, Default)]
struct VirtualClock(Rc<Timers>);

#[derive(Default)]
struct Timers {
    now: Cell<Duration>,
    waiting: RefCell<Vec<(Duration, Waker)>>,
}

impl Clock for VirtualClock {
    fn now(&self) -> Duration {
        self.0.now.get()
    }

    async fn sleep(&self, duration: Duration) {
        let deadline = self.now() + duration;
        std::future::poll_fn(|cx| {
            if self.now() >= deadline {
                Poll::Ready(())
            } else {
                self.0
                    .waiting
                    .borrow_mut()
                    .push((deadline, cx.waker().clone()));
                Poll::Pending
            }
        })
        .await;
    }
}

impl VirtualClock {
    /// Moves the time to the next timer and wakes it. False when no task
    /// waits on the clock.
    fn advance(&self) -> bool {
        let mut waiting = self.0.waiting.borrow_mut();
        let Some(next) = waiting.iter().map(|(at, _)| *at).min() else {
            return false;
        };
        self.0.now.set(self.0.now.get().max(next));
        let now = self.0.now.get();
        let (due, later): (Vec<_>, Vec<_>) = waiting.drain(..).partition(|(at, _)| *at <= now);
        *waiting = later;
        drop(waiting);
        for (_, waker) in due {
            waker.wake();
        }
        true
    }
}

/// A small random source (xorshift): it draws election timeouts and the first
/// call id of the handle. A fixed seed keeps the example the same at each run;
/// a program draws from a source that differs at each start.
struct Draws(Cell<u64>);

impl Random for Draws {
    fn between(&self, low: u64, high: u64) -> u64 {
        let mut x = self.0.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0.set(x);
        low + x % (high - low)
    }
}

// ---- the executor -------------------------------------------------------------

/// A task's flag: set when its waker is called.
struct Awake(AtomicBool);

impl Wake for Awake {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// A task that the executor runs, with its flag.
type Task = (Pin<Box<dyn Future<Output = ()>>>, Arc<Awake>);

/// Runs futures on one thread until the main one is done.
struct Executor {
    tasks: Vec<Task>,
}

impl Executor {
    fn spawn(&mut self, task: impl Future<Output = ()> + 'static) {
        let awake = Arc::new(Awake(AtomicBool::new(true)));
        self.tasks.push((Box::pin(task), awake));
    }

    /// Polls the awake tasks, and moves `clock` when none is awake, until
    /// `main` is done.
    fn run<T>(mut self, clock: &VirtualClock, main: impl Future<Output = T>) -> T {
        let mut main = std::pin::pin!(main);
        let main_awake = Arc::new(Awake(AtomicBool::new(true)));
        loop {
            let mut polled = false;
            if main_awake.0.swap(false, Ordering::Relaxed) {
                polled = true;
                let waker = Waker::from(Arc::clone(&main_awake));
                if let Poll::Ready(value) = main.as_mut().poll(&mut Context::from_waker(&waker)) {
                    return value;
                }
            }
            // A task that is done leaves the executor: a node that retired.
            self.tasks.retain_mut(|(task, awake)| {
                if !awake.0.swap(false, Ordering::Relaxed) {
                    return true;
                }
                polled = true;
                let waker = Waker::from(Arc::clone(awake));
                task.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            });
            assert!(polled || clock.advance(), "every task waits on nothing");
        }
    }
}

// ---- the program --------------------------------------------------------------

fn main() {
    // Five nodes in the pool: nodes 1, 2 and 3 are the first
    // configuration, and nodes 4 and 5 are spares. Node 5 is the new id of
    // a machine that comes back with an empty disk: it runs only then.
    // Four matchmakers: 0, 1 and 2 are the first set, and matchmaker 3 is
    // a spare.
    let nodes = [1, 2, 3, 4, 5].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = [0, 1, 2, 3].map(|m| (MatchmakerId(m), Address(format!("matchmaker-{m}"))));
    let config = JournalConfig::new(JournalId(7), nodes, matchmakers)
        .with_members([NodeId(1), NodeId(2), NodeId(3)])
        .with_matchmaker_members([MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)]);
    assert_eq!(config.spares(), [NodeId(4), NodeId(5)]);
    assert_eq!(config.spare_matchmakers(), [MatchmakerId(3)]);
    let mailboxes = Rc::new(RefCell::new(Mailboxes::default()));
    let wire = |me: &Address| Wire {
        me: me.clone(),
        mailboxes: Rc::clone(&mailboxes),
    };
    let clock = VirtualClock::default();
    let mut executor = Executor { tasks: Vec::new() };
    // A task that waits for a packet at `gate` before it starts: the
    // program starts it later, from the main future.
    let gate = |name: &str| {
        let gate = wire(&Address::from(name));
        async move {
            let _ = gate.receive().await;
        }
    };
    let disks: Rc<RefCell<BTreeMap<NodeId, NodeDisk>>> = Rc::default();

    // 1. Run each task of the journal, with its own disk and its address.
    println!("== the tasks of the journal");
    for (role, address) in config.tasks() {
        println!("   {} at {address}", role.name());
        let config = config.clone();
        let network = wire(&address);
        match role {
            Role::Node(id) => {
                // Node 5 is the machine of node 2 after its disk is lost:
                // the program formats its disk when the machine comes back.
                let disk = if id == NodeId(5) {
                    NodeDisk::blank()
                } else {
                    NodeDisk::formatted(config.node_config(id))
                };
                disks.borrow_mut().insert(id, disk.clone());
                let rounds = RoundDisk(Rc::new(Cell::new(0)));
                let clock = clock.clone();
                let random = Draws(Cell::new(0x9e37_79b9_7f4a_7c15 ^ id.0));
                let start = gate(if id == NodeId(5) { "start-node-5" } else { "" });
                let now = id != NodeId(5);
                executor.spawn(async move {
                    if !now {
                        start.await;
                    }
                    // A node runs until it retires, until its storage or its
                    // network fails, which never happens here, or until its
                    // machine stops.
                    let lost = Rc::clone(&disk.lost);
                    let mut node =
                        Box::pin(run_node(&config, id, disk, rounds, network, clock, random));
                    let stopped = std::future::poll_fn(|cx| {
                        if lost.get() {
                            Poll::Ready(None)
                        } else {
                            node.as_mut().poll(cx).map(Some)
                        }
                    })
                    .await;
                    match stopped {
                        Some(Ok(())) => println!("   node {id} stopped: it retired"),
                        Some(Err(error)) => panic!("node {id} stopped: {error}"),
                        None => println!("   node {id} stopped: its machine is gone"),
                    }
                });
            }
            Role::Matchmaker(id) => spawn_matchmaker(&mut executor, config, id, network),
        }
    }

    // 2. A journal controller: one more task, at its own address. It
    //    starts after the operator's changes, so that it does not retire
    //    node 3 before the operator does.
    let controller = Address::from("controller");
    spawn_controller(
        &mut executor,
        &config,
        wire(&controller),
        &clock,
        gate("start-controller"),
    );

    // 3. Open a handle at its own address, and run its receiver beside the
    //    calls.
    let me = Address::from("client");
    let (ids, net) = (Draws(Cell::new(0x6a09_e667_f3bc_c908)), wire(&me));
    let (handle, receiver) = Handle::new(config.clone(), me.clone(), net, clock.clone(), &ids);
    executor.spawn(async move {
        let _ = receiver.run().await;
    });

    // 4. The four calls, then a change of members, a handover of the
    //    matchmakers and a retirement that the new matchmakers check. Then a disk is lost, and the
    //    controller heals the journal.
    let lost = LostDisk {
        config: &config,
        disks: &disks,
        mailboxes: &mailboxes,
        program: wire(&Address::from("program")),
        clock: &clock,
    };
    executor.run(&clock, async {
        four_calls(&handle).await;
        change_members(&handle, &clock).await;
        hand_over_matchmakers(&handle, &clock).await;
        retire(&handle, &clock).await;
        lost.heal(&handle).await;
    });
    println!(
        "== done at {} ms of the program's clock, {} packets sent",
        clock.now().as_millis(),
        mailboxes.borrow().sent
    );
}

/// Spawns matchmaker `id` on `network`, with a disk formatted for a member
/// of the first set, or fresh for a spare.
fn spawn_matchmaker(
    executor: &mut Executor,
    config: JournalConfig,
    id: MatchmakerId,
    network: Wire,
) {
    let store = if config.matchmaker_members.contains(&id) {
        MemRegistry::formatted()
    } else {
        MemRegistry::default()
    };
    let disk = MatchmakerDisk(Rc::new(RefCell::new(store)));
    executor.spawn(async move {
        let stopped = run_matchmaker(&config, id, disk, network).await;
        panic!("matchmaker {} stopped: {stopped:?}", id.0);
    });
}

/// Spawns a journal controller on `network`, which starts once `start` is
/// done.
fn spawn_controller(
    executor: &mut Executor,
    config: &JournalConfig,
    network: Wire,
    clock: &VirtualClock,
    start: impl Future<Output = ()> + 'static,
) {
    let config = config.clone();
    let clock = clock.clone();
    let policy = Policy {
        max_age: 4,
        silent_windows: 2,
        install_ticks: 16,
    };
    executor.spawn(async move {
        start.await;
        let me = network.me.clone();
        let random = Draws(Cell::new(0x2545_f491_4f6c_dd1d));
        let stopped = run_controller(&config, me, network, clock, random, policy).await;
        panic!("the controller stopped: {stopped:?}");
    });
}

/// The four calls of the handle, each with what it shows.
async fn four_calls(handle: &Handle<Wire, VirtualClock>) {
    let writer = LeaderUuid(41);
    println!("== set leader: the client becomes the writer");
    // The handle asks the nodes in turn until one leads. Node 5 does not
    // run yet, so a call that reaches it gets no answer: the handle answers
    // `Unknown` and never sends it again. The program sends it again: a set
    // leader that was applied is refused with this writer as the leader.
    let view = loop {
        match handle.set_leader(writer, None).await {
            Ok(view) => break view,
            Err(CallError::LeaderRefused(view)) if view.leader == Some(writer) => break view,
            Err(CallError::Unknown) => println!("   no answer: ask again"),
            Err(error) => panic!("the first writer takes the journal: {error:?}"),
        }
    };
    assert_eq!(view.leader, Some(writer));
    println!(
        "   the writer is {}, the next position is {}",
        writer.0, view.next_seq.0
    );

    println!("== write: three records, one call each");
    for (n, text) in ["alpha", "bravo", "charlie"].into_iter().enumerate() {
        let at = Seq(n as u64);
        let written = handle
            .write(writer, at, vec![Value::from(text.as_bytes().to_vec())])
            .await
            .expect("the writer appends at the next position");
        assert_eq!(
            (written.seq, written.count, written.duplicate),
            (at, 1, false)
        );
        println!("   {text:?} at position {}", written.seq.0);
    }
    // The same write again, at the same position: the journal answers
    // that it holds it already, and nothing moves.
    let again = handle
        .write(writer, Seq(2), vec![Value::from(b"charlie".to_vec())])
        .await
        .expect("a retry is answered");
    assert!(again.duplicate, "a retry of a write is a duplicate");
    println!("   \"charlie\" again at position 2: a duplicate, nothing moved");

    println!("== read: from the first position");
    let page = handle.read(Seq(0), 10).await.expect("a read is served");
    let texts: Vec<String> = page
        .records
        .iter()
        .map(|record| String::from_utf8_lossy(record).into_owned())
        .collect();
    assert_eq!(texts, ["alpha", "bravo", "charlie"]);
    assert_eq!(page.view.next_seq, Seq(3));
    println!("   {texts:?}, the journal ends at {}", page.view.next_seq.0);

    // The truncate names the end the writer saw (the view of the read): a
    // copy of the call that the network delivers later trims no record
    // written after that read.
    println!("== truncate: below position 2");
    let view = handle
        .truncate(writer, Seq(2), page.view.next_seq)
        .await
        .expect("the writer truncates");
    assert_eq!(view.first_seq, Seq(2));
    let gone = handle.read(Seq(0), 10).await;
    assert!(matches!(gone, Err(CallError::Truncated(view)) if view.first_seq == Seq(2)));
    println!("   a read from 0 is refused: the journal starts at 2");

    println!("== a new writer fences the old one");
    let next = LeaderUuid(42);
    handle
        .set_leader(next, Some(writer))
        .await
        .expect("the new writer names the current one");
    let stale = handle
        .write(writer, Seq(3), vec![Value::from(b"delta".to_vec())])
        .await;
    assert!(matches!(stale, Err(CallError::Refused(view)) if view.leader == Some(next)));
    println!("   a write of the old writer is refused");
}

/// The operator moves the journal from nodes 1, 2 and 3 onto nodes 1, 2
/// and 4. The writer of the journal does not change.
async fn change_members(handle: &Handle<Wire, VirtualClock>, clock: &VirtualClock) {
    println!("== members: the leader reports the configuration in force");
    let before = handle.members().await.expect("a leader answers");
    assert_eq!(before.members, [NodeId(1), NodeId(2), NodeId(3)]);
    assert_eq!(
        before.pool,
        [NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5)]
    );
    assert!(!before.moving);
    println!(
        "   nodes {:?}, bound to ballot {}",
        ids(&before.members),
        before.since
    );

    println!("== reconfigure: move the journal onto nodes 1, 2 and 4");
    let new = vec![NodeId(1), NodeId(2), NodeId(4)];
    let ballot = handle
        .reconfigure(before.since, new.clone())
        .await
        .expect("the leader starts the move");
    println!("   the move runs at ballot {ballot}: Phase 1 over the old and the new nodes");
    // The same call again names a configuration that is not in force any
    // more: a compare-and-set, so nothing moves twice.
    let again = handle.reconfigure(before.since, new.clone()).await;
    assert!(matches!(again, Err(CallError::ChangeRefused(_))));
    let start = clock.now();
    let after = loop {
        clock.sleep(Duration::from_millis(50)).await;
        give_up_after(clock, start, "the move of the journal");
        // Node 3 led and left: once the move ran, it resigned, and a node
        // of the new configuration leads at a higher ballot.
        if let Ok(members) = handle.members().await
            && members.since >= ballot
            && members.members == new
            && !members.moving
        {
            break members;
        }
    };
    assert_eq!(after.members, new);
    println!(
        "   done: nodes {:?}, and the leader forgot the old configuration",
        ids(&after.members)
    );
}

/// The operator hands the matchmakers over from {0, 1, 2} to {1, 2, 3}:
/// the spare matchmaker 3 joins and matchmaker 0 leaves. The journal keeps
/// its leader and its records.
async fn hand_over_matchmakers(handle: &Handle<Wire, VirtualClock>, clock: &VirtualClock) {
    println!("== hand over: matchmakers 0, 1 and 2 hand over to 1, 2 and 3");
    let before = handle.members().await.expect("a leader answers");
    assert_eq!(before.matchmakers.generation, MatchmakerGeneration(0));
    let target = vec![MatchmakerId(1), MatchmakerId(2), MatchmakerId(3)];
    let refused = |result: Result<MatchmakerGeneration, CallError>| match result {
        Err(CallError::ChangeRefused(refusal)) => refusal,
        other => panic!("the leader refuses the handover: {other:?}"),
    };
    // Matchmaker 9 is not in the pool, and the set in force is no change.
    let outside = vec![MatchmakerId(1), MatchmakerId(2), MatchmakerId(9)];
    let same = vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)];
    let generation_0 = before.matchmakers.generation;
    assert_eq!(
        refused(handle.hand_over_matchmakers(generation_0, outside).await),
        ChangeRefusal::UnknownMember
    );
    assert_eq!(
        refused(handle.hand_over_matchmakers(generation_0, same).await),
        ChangeRefusal::Unchanged
    );
    let generation = handle
        .hand_over_matchmakers(before.matchmakers.generation, target.clone())
        .await
        .expect("the leader starts the handover");
    println!(
        "   the leader stops generation {}, bootstraps the new set, and decides it",
        generation.0
    );
    // The same call again is refused: one handover at a time.
    assert_eq!(
        refused(
            handle
                .hand_over_matchmakers(generation_0, target.clone())
                .await
        ),
        ChangeRefusal::HandingOver
    );
    let start = clock.now();
    let after = loop {
        clock.sleep(Duration::from_millis(50)).await;
        give_up_after(clock, start, "the handover of the matchmakers");
        if let Ok(members) = handle.members().await
            && members.matchmakers.generation > generation
            && !members.handing_over
        {
            break members;
        }
    };
    assert_eq!(after.matchmakers.members(), target);
    assert_eq!(after.matchmakers.generation, MatchmakerGeneration(1));
    // Once it is done, generation 0 is not in force any more.
    assert_eq!(
        refused(
            handle
                .hand_over_matchmakers(generation_0, target.clone())
                .await
        ),
        ChangeRefusal::Stale
    );
    println!(
        "   done: generation {} is matchmakers {:?}",
        after.matchmakers.generation.0,
        after
            .matchmakers
            .members()
            .iter()
            .map(|id| id.0)
            .collect::<Vec<_>>()
    );
    let written = handle
        .write(LeaderUuid(42), Seq(3), vec![Value::from(b"delta".to_vec())])
        .await
        .expect("the journal serves writes after the handover");
    assert_eq!(written.seq, Seq(3));
    println!("   the writer appends \"delta\" at position 3");
}

/// Node 3 left the configuration: the operator retires it. Every
/// matchmaker of the set in force agrees first: the new set, since the
/// handover ran while node 3 knew only the old one. The records stay.
async fn retire(handle: &Handle<Wire, VirtualClock>, clock: &VirtualClock) {
    println!("== retire: node 3 left; it stops once the matchmakers agree");
    let start = clock.now();
    loop {
        give_up_after(clock, start, "the retirement of node 3");
        match handle.retire(NodeId(3)).await {
            Ok(()) => break,
            Err(CallError::RetireWaits(wait)) => {
                println!("   node 3 waits: {wait:?}");
                assert_ne!(wait, RetireWait::Member, "node 3 is not a member any more");
            }
            Err(error) => panic!("a retirement fails: {error:?}"),
        }
        clock.sleep(Duration::from_millis(50)).await;
    }
    println!("   node 3 retired");

    println!("== the records stay");
    let page = handle.read(Seq(2), 10).await.expect("a read is served");
    assert_eq!(
        page.records,
        [
            Value::from(b"charlie".to_vec()),
            Value::from(b"delta".to_vec())
        ]
    );
    println!("   the journal still holds \"charlie\" and \"delta\" at positions 2 and 3");
}

/// Every wait of the example ends within this much simulated time, or the
/// example fails: a wait that never ends would only stop at the timeout of
/// CI.
const WAIT_LIMIT: Duration = Duration::from_secs(60);

/// Panics when `what` began at `start` and is still not done after
/// [`WAIT_LIMIT`].
fn give_up_after(clock: &VirtualClock, start: Duration, what: &str) {
    let waited = clock.now().saturating_sub(start);
    assert!(
        waited < WAIT_LIMIT,
        "{what} did not end within {WAIT_LIMIT:?} of simulated time"
    );
}

/// What the program needs to lose a disk and heal the journal.
struct LostDisk<'a> {
    config: &'a JournalConfig,
    disks: &'a RefCell<BTreeMap<NodeId, NodeDisk>>,
    mailboxes: &'a RefCell<Mailboxes>,
    /// The network of the program itself: it opens the gates.
    program: Wire,
    clock: &'a VirtualClock,
}

impl LostDisk<'_> {
    /// Node 2 loses its disk. It never runs again under its id; its
    /// machine comes back as node 5, a spare. The journal controller sees
    /// node 2 silent and moves the journal onto node 5. Nobody calls the
    /// journal meanwhile.
    async fn heal(&self, handle: &Handle<Wire, VirtualClock>) {
        println!("== a disk is lost: node 2 stops, and its disk is wiped");
        let before = handle.members().await.expect("a leader answers");
        assert_eq!(before.members, [NodeId(1), NodeId(2), NodeId(4)]);
        let wiped = self.disks.borrow()[&NodeId(2)].clone();
        wiped.wipe();
        self.mailboxes
            .borrow_mut()
            .down
            .insert(Address::from("node-2"));

        println!("== node 2 does not run again under its id");
        // Node 2 forgot what it promised and voted: the empty disk has no
        // identity mark, and the node refuses to run on it.
        let rounds = RoundDisk(Rc::new(Cell::new(0)));
        let again = run_node(
            self.config,
            NodeId(2),
            wiped,
            rounds,
            self.program.clone(),
            self.clock.clone(),
            Draws(Cell::new(1)),
        )
        .await;
        assert!(matches!(again, Err(TaskError::Blank(NodeId(2)))));
        println!(
            "   the empty disk holds no identity mark: {}",
            again.unwrap_err()
        );

        println!("== the machine comes back as node 5, and the controller starts");
        // The program gives the machine a new id, and formats its empty
        // disk with the identity of that id.
        self.disks.borrow()[&NodeId(5)].format(self.config.node_config(NodeId(5)));
        for gate in ["start-node-5", "start-controller"] {
            let start = Packet::AskFeedback {
                reply_to: Address::from("program"),
            };
            let _ = self.program.send(&Address::from(gate), start).await;
        }
        let start = self.clock.now();
        let healed = loop {
            self.clock.sleep(Duration::from_millis(250)).await;
            give_up_after(self.clock, start, "the heal onto node 5");
            if let Ok(members) = handle.members().await
                && !members.moving
                && members.members == [NodeId(1), NodeId(4), NodeId(5)]
            {
                break members;
            }
        };
        println!(
            "   the controller moved the journal onto nodes {:?}",
            ids(&healed.members)
        );

        let page = handle.read(Seq(2), 10).await.expect("a read is served");
        assert_eq!(
            page.records,
            [
                Value::from(b"charlie".to_vec()),
                Value::from(b"delta".to_vec())
            ]
        );
        println!("   the journal still holds \"charlie\" and \"delta\"");
    }
}

/// The numbers of `ids`, as the trace prints them.
fn ids(ids: &[NodeId]) -> Vec<u64> {
    ids.iter().map(|id| id.0).collect()
}
