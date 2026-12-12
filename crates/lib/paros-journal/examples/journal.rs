//! One journal in one process: three nodes, a spare node, three
//! matchmakers, a spare matchmaker and a handle.
//!
//! A program that is not paros uses the journal like this. It implements
//! the four traits of `paros_journal::ports` (here: disks and a network in
//! memory, a clock that the program moves, a small random source), runs
//! each task of the journal, and makes the four calls through a handle.
//! Then an operator moves the journal onto the spare node, retires the
//! node that left, and hands the matchmakers over to a set with the spare
//! matchmaker.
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
use paros_journal::task::{HandoverRound, run_matchmaker, run_node};
use paros_journal::wire::{ChangeRefusal, Packet, RetireWait};

// ---- the four traits, in memory ---------------------------------------------

/// The disk of a node: the reference store of paros-consensus. A persist
/// is durable when it returns.
struct NodeDisk(Rc<RefCell<MemStorage>>);

impl Storage for NodeDisk {
    type Image = MemStorage;
    type Write = WriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<MemStorage>> {
        std::future::ready(Ok(self.0.borrow().clone()))
    }

    fn persist(&mut self, writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
        self.0.borrow_mut().apply(writes);
        std::future::ready(Ok(()))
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

/// A small random source (xorshift): it only draws election timeouts.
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
    // Four nodes in the pool: nodes 1, 2 and 3 are the first
    // configuration, and node 4 is a spare. Four matchmakers: 0, 1 and 2
    // are the first set, and matchmaker 3 is a spare.
    let nodes = [1, 2, 3, 4].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = [0, 1, 2, 3].map(|m| (MatchmakerId(m), Address(format!("matchmaker-{m}"))));
    let config = JournalConfig::new(JournalId(7), nodes, matchmakers)
        .with_members([NodeId(1), NodeId(2), NodeId(3)])
        .with_matchmaker_members([MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)]);
    assert_eq!(config.spares(), [NodeId(4)]);
    assert_eq!(config.spare_matchmakers(), [MatchmakerId(3)]);
    let mailboxes = Rc::new(RefCell::new(Mailboxes::default()));
    let wire = |me: &Address| Wire {
        me: me.clone(),
        mailboxes: Rc::clone(&mailboxes),
    };
    let clock = VirtualClock::default();
    let mut executor = Executor { tasks: Vec::new() };

    // 1. Run each task of the journal, with its own disk and its address.
    println!("== the tasks of the journal");
    for (role, address) in config.tasks() {
        println!("   {} at {address}", role.name());
        let config = config.clone();
        let network = wire(&address);
        match role {
            Role::Node(id) => {
                let disk = NodeDisk(Rc::new(RefCell::new(MemStorage::new(
                    config.node_config(id),
                ))));
                let rounds = RoundDisk(Rc::new(Cell::new(0)));
                let clock = clock.clone();
                let random = Draws(Cell::new(0x9e37_79b9_7f4a_7c15 ^ id.0));
                executor.spawn(async move {
                    // A node runs until it retires, or until its storage or
                    // its network fails, which never happens here.
                    match run_node(&config, id, disk, rounds, network, clock, random).await {
                        Ok(()) => println!("   node {id} stopped: it retired"),
                        Err(error) => panic!("node {id} stopped: {error}"),
                    }
                });
            }
            Role::Matchmaker(id) => {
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
        }
    }

    // 2. Open a handle at its own address, and run its receiver beside the
    //    calls.
    let me = Address::from("client");
    let (handle, receiver) = Handle::new(config, me.clone(), wire(&me), clock.clone());
    executor.spawn(async move {
        let _ = receiver.run().await;
    });

    // 3. The four calls, then a change of members, a retirement and a
    //    handover of the matchmakers.
    executor.run(&clock, async {
        four_calls(&handle).await;
        change_members(&handle, &clock).await;
        retire(&handle, &clock).await;
        hand_over_matchmakers(&handle, &clock).await;
    });
    println!(
        "== done at {} ms of the program's clock, {} packets sent",
        clock.now().as_millis(),
        mailboxes.borrow().sent
    );
}

/// The four calls of the handle, each with what it shows.
async fn four_calls(handle: &Handle<Wire, VirtualClock>) {
    let writer = LeaderUuid(41);
    println!("== set leader: the client becomes the writer");
    let view = handle
        .set_leader(writer, None)
        .await
        .expect("the first writer takes the journal");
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

    println!("== truncate: below position 2");
    let view = handle
        .truncate(writer, Seq(2))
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
    assert_eq!(before.pool, [NodeId(1), NodeId(2), NodeId(3), NodeId(4)]);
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
    let after = loop {
        clock.sleep(Duration::from_millis(50)).await;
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
    let after = loop {
        clock.sleep(Duration::from_millis(50)).await;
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
/// matchmaker agrees first. The records stay.
async fn retire(handle: &Handle<Wire, VirtualClock>, clock: &VirtualClock) {
    println!("== retire: node 3 left; it stops once the matchmakers agree");
    loop {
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
    assert_eq!(page.records, [Value::from(b"charlie".to_vec())]);
    println!("   the journal still holds \"charlie\" at position 2");
}

/// The numbers of `ids`, as the trace prints them.
fn ids(ids: &[NodeId]) -> Vec<u64> {
    ids.iter().map(|id| id.0).collect()
}
