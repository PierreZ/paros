use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use paros_consensus::contract::reply::Reply;
use paros_consensus::journal::{
    ClientId, Entry, JournalState, LeaderUuid, Op, Request, RequestId, Seq,
};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Slot};
use paros_metrics::{MemoryMetrics, check_definitions};

use super::*;
use crate::ports::Scrubbed;

/// One poll of a future.
fn poll<T>(future: impl Future<Output = T>) -> Poll<T> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

/// The answer of a future that waits for nothing.
fn now<T>(future: impl Future<Output = T>) -> T {
    match poll(future) {
        Poll::Ready(answer) => answer,
        Poll::Pending => panic!("the future waits"),
    }
}

#[derive(Clone, Default)]
struct Hand(Rc<Cell<Duration>>);

impl Clock for Hand {
    fn now(&self) -> Duration {
        self.0.get()
    }

    async fn sleep(&self, _: Duration) {
        std::future::pending::<()>().await;
    }
}

/// How the next write of a [`Disk`] ends.
#[derive(Clone, Copy)]
enum Next {
    Durable(Duration),
    Fails(Duration),
    Hangs,
}

/// A disk that takes the time that the test says.
struct Disk {
    clock: Hand,
    next: Rc<Cell<Next>>,
    written: Rc<RefCell<Vec<u32>>>,
}

impl Storage for Disk {
    type Image = Vec<u32>;
    type Write = u32;

    fn load(&mut self) -> impl Future<Output = io::Result<Vec<u32>>> {
        std::future::ready(Ok(self.written.borrow().clone()))
    }

    async fn persist(&mut self, writes: &[u32]) -> io::Result<()> {
        let (took, answer) = match self.next.get() {
            Next::Durable(took) => (took, Ok(())),
            Next::Fails(took) => (took, Err(io::ErrorKind::TimedOut.into())),
            Next::Hangs => std::future::pending().await,
        };
        self.clock.0.set(self.clock.now() + took);
        self.written.borrow_mut().extend(writes);
        answer
    }

    fn scrub(&mut self, soon: bool) -> impl Future<Output = io::Result<Scrub>> {
        std::future::ready(Ok(Scrub {
            read: soon,
            found: Scrubbed::Damage,
            stores: 1,
        }))
    }
}

#[test]
fn the_definitions_keep_the_rules_of_names() {
    assert_eq!(check_definitions(&DEFINITIONS), Ok(()));
}

#[test]
fn a_write_is_counted_by_its_outcome_and_its_time() {
    let metrics = MemoryMetrics::new();
    let clock = Hand::default();
    let next = Rc::new(Cell::new(Next::Hangs));
    let written = Rc::default();
    let disk = Disk {
        clock: clock.clone(),
        next: Rc::clone(&next),
        written: Rc::clone(&written),
    };
    let slow = Duration::from_millis(10);
    let role = Role::Node(NodeId(1));
    let mut disk = MeasuredStorage::new(disk, clock.clone(), &metrics, role, slow);
    let seen = || {
        [
            metrics.value(STORE_WRITES.definition(), &["node", "ok"]),
            metrics.value(STORE_WRITES.definition(), &["node", "failed"]),
            metrics.value(STORE_WRITE_TIME.definition(), &["node"]),
            metrics.value(STORE_SLOW_WRITES.definition(), &["node"]),
        ]
        .map(|value| value.expect("the series is there from the start"))
    };
    assert_eq!(seen(), [0; 4]);

    // The task stopped in the middle of the write.
    assert!(poll(disk.persist(&[0])).is_pending());
    assert_eq!(seen(), [0; 4]);

    // A write at the limit is not slow.
    next.set(Next::Durable(slow));
    now(disk.persist(&[1, 2])).expect("durable");
    assert_eq!(seen(), [1, 0, 10_000_000, 0]);

    next.set(Next::Durable(slow + Duration::from_nanos(1)));
    now(disk.persist(&[3])).expect("durable");
    assert_eq!(seen(), [2, 0, 20_000_001, 1]);

    next.set(Next::Fails(slow * 2));
    let failed = now(disk.persist(&[4])).expect_err("the disk failed");
    assert_eq!(failed.kind(), io::ErrorKind::TimedOut);
    assert_eq!(seen(), [2, 1, 40_000_001, 2]);

    // The other calls go through as they are, and count no write.
    assert_eq!(*written.borrow(), [1, 2, 3, 4]);
    assert_eq!(now(disk.load()).expect("a load"), [1, 2, 3, 4]);
    for soon in [false, true] {
        let answer = now(disk.scrub(soon)).expect("a scrub");
        assert_eq!((answer.read, answer.found), (soon, Scrubbed::Damage));
    }
    assert_eq!(seen(), [2, 1, 40_000_001, 2]);
}

/// The names of the series: a dashboard holds them, so a new name for a role
/// in a report must not change them unseen.
#[test]
fn the_name_of_a_role_is_a_label() {
    let roles = [
        Role::Node(NodeId(1)),
        Role::Matchmaker(MatchmakerId(1)),
        Role::Controller(NodeId(1)),
        Role::Batcher(1),
        Role::Unbatcher(1),
        Role::ProxyLeader(1),
        Role::Replica(1),
    ];
    let names = [
        "node",
        "matchmaker",
        "controller",
        "batcher",
        "unbatcher",
        "proxy leader",
        "replica",
    ];
    assert_eq!(roles.map(Role::name), names);
}

/// A network that gives back what it sent, and fails at an address.
#[derive(Default)]
struct Echo(RefCell<VecDeque<Packet>>);

impl Network for Echo {
    fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
        std::future::ready(if to.0 == "gone" {
            Err(io::ErrorKind::ConnectionRefused.into())
        } else {
            self.0.borrow_mut().push_back(packet);
            Ok(())
        })
    }

    async fn receive(&self) -> io::Result<Packet> {
        std::future::poll_fn(|_| match self.0.borrow_mut().pop_front() {
            Some(Packet::AskFeedback { ask: 0, .. }) => {
                Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
            }
            Some(packet) => Poll::Ready(Ok(packet)),
            None => Poll::Pending,
        })
        .await
    }

    fn host(&self, address: &Address) -> String {
        format!("host of {address}")
    }

    fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
        None
    }

    fn is_dead(&self, _address: &Address) -> bool {
        false
    }
}

#[test]
fn an_answer_to_a_client_is_counted_by_its_outcome() {
    let metrics = MemoryMetrics::new();
    let network = MeasuredNetwork::new(Echo::default(), &metrics, Role::Node(NodeId(1)));
    let counts = || ANSWERS.map(|one| metrics.value(CALLS.definition(), &[one]));
    assert_eq!(
        counts(),
        [Some(0); 4],
        "each series is there from the start"
    );
    let answer = |answer| Packet::Answer { id: 1, answer };
    let client = Address::from("client");
    let send = |packet| now(network.send(&client, packet));
    let view = JournalState::default().view();
    let ends = |outcome| {
        Packet::Reply(Reply {
            client: ClientId(1),
            id: RequestId(1),
            reply_to: client.to_client(),
            slot: Slot(1),
            outcome,
        })
    };
    let accepted = Outcome::Accepted {
        seq: Seq(0),
        count: 1,
    };
    for packet in [
        ends(accepted),
        ends(Outcome::Refused(view)),
        ends(Outcome::TruncateRefused(view)),
        answer(ClientAnswer::Truncated(view)),
        answer(ClientAnswer::SteppedDown),
        answer(ClientAnswer::NotLeader(None, None)),
        answer(ClientAnswer::Busy),
        answer(ClientAnswer::NotServed),
        // Between two tasks: a batcher sends the requests again.
        Packet::NotLeader {
            from: NodeId(1),
            hint: None,
            at: None,
            requests: vec![Request::anonymous(Op::Write(Entry {
                leader: LeaderUuid(1),
                seq: Seq(0),
                records: Vec::new(),
            }))],
        },
        Packet::AskFeedback {
            reply_to: client.clone(),
            ask: 1,
        },
    ] {
        send(packet).expect("sent");
    }
    assert_eq!(counts(), [1, 3, 1, 1].map(Some));
    // A client that is gone got no answer.
    let gone = Address::from("gone");
    now(network.send(&gone, answer(ClientAnswer::NotServed))).expect_err("nobody is there");
    assert_eq!(counts(), [1, 3, 1, 1].map(Some));
}

#[test]
fn a_packet_is_counted_by_its_way_and_its_outcome() {
    let metrics = MemoryMetrics::new();
    let network = MeasuredNetwork::new(Echo::default(), &metrics, Role::ProxyLeader(3));
    let seen = || {
        [
            ["sent", "ok"],
            ["sent", "failed"],
            ["received", "ok"],
            ["received", "failed"],
        ]
        .map(|[way, outcome]| {
            metrics
                .value(
                    NETWORK_PACKETS.definition(),
                    &["proxy leader", way, outcome],
                )
                .expect("the series is there from the start")
        })
    };
    let ask = |ask| Packet::AskFeedback {
        reply_to: Address::from("me"),
        ask,
    };
    let there = Address::from("there");
    assert_eq!(seen(), [0; 4]);

    // A loop drops a `receive` when its clock fires first.
    assert!(poll(network.receive()).is_pending());
    assert_eq!(seen(), [0; 4]);

    now(network.send(&there, ask(7))).expect("sent");
    now(network.send(&there, ask(0))).expect("sent");
    assert_eq!(seen(), [2, 0, 0, 0]);
    now(network.send(&Address::from("gone"), ask(8))).expect_err("nobody is there");
    assert_eq!(seen(), [2, 1, 0, 0]);
    let came = now(network.receive()).expect("a packet");
    assert!(matches!(came, Packet::AskFeedback { ask: 7, .. }));
    assert_eq!(seen(), [2, 1, 1, 0]);
    now(network.receive()).expect_err("the network stopped");
    assert_eq!(seen(), [2, 1, 1, 1]);

    assert_eq!(network.host(&there), "host of there");
}
