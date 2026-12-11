//! One journal in one process: three nodes, three matchmakers and a handle.
//!
//! A program that is not paros uses the journal like this. It implements
//! the four traits of `paros_journal::ports` (here: disks and a network in
//! memory, a clock that the program moves, a small random source), runs
//! each task of the journal, and makes the four calls through a handle.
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
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value, WriteOp};
use paros_journal::config::{Address, JournalConfig, Role};
use paros_journal::handle::{CallError, Handle};
use paros_journal::ports::{Clock, Network, Random, Storage};
use paros_journal::task::{run_matchmaker, run_node};
use paros_journal::wire::Packet;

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

/// The disk of a matchmaker, formatted at its creation.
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
            for (task, awake) in &mut self.tasks {
                if awake.0.swap(false, Ordering::Relaxed) {
                    polled = true;
                    let waker = Waker::from(Arc::clone(awake));
                    // A task of the journal runs until its storage or its
                    // network fails, which never happens here.
                    let poll = task.as_mut().poll(&mut Context::from_waker(&waker));
                    assert!(poll.is_pending(), "a task of the journal stopped");
                }
            }
            assert!(polled || clock.advance(), "every task waits on nothing");
        }
    }
}

// ---- the program --------------------------------------------------------------

fn main() {
    let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("matchmaker-{m}"))));
    let config = JournalConfig::new(JournalId(7), nodes, matchmakers);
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
                let clock = clock.clone();
                let random = Draws(Cell::new(0x9e37_79b9_7f4a_7c15 ^ id.0));
                executor.spawn(async move {
                    let stopped = run_node(&config, id, disk, network, clock, random).await;
                    panic!("node {id} stopped: {stopped:?}");
                });
            }
            Role::Matchmaker(id) => {
                let disk = MatchmakerDisk(Rc::new(RefCell::new(MemRegistry::formatted())));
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

    // 3. The four calls.
    executor.run(&clock, four_calls(&handle));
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
