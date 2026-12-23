//! Three nodes of plain Multi-Paxos through the facade, with `paros::` paths
//! only.
//!
//! A program depends on `paros` alone. This example is the smallest driver
//! that such a program writes: three `ColocatedNode`s, one in-memory disk
//! for each, and a wire that the example controls. The loop obeys the one
//! rule of the contract, **persist before send**: each batch of `ready()` is
//! written to the disk before its messages leave.
//!
//! Run it with `cargo run -p paros --example consensus`. It asserts what it
//! shows, so CI runs it as a test.
//!
//! 1. Node 1 campaigns and wins: Phase 1, one time for the whole log.
//! 2. A client becomes the writer of the journal with `SetLeader`; the
//!    replica of the leader answers it.
//! 3. The leader appends two records; each node serves them.
//!
//! A proposal is a batch of requests. Each request names its client and its
//! request id: the replicas keep the last request of each client, so a copy
//! of a request runs once.
//! 4. Node 3 crashes, restarts from its disk, and catches up.

use std::collections::{BTreeMap, VecDeque};

use paros::consensus::contract::MemStorage;
use paros::consensus::contract::Reply;
use paros::consensus::journal::{
    ClientId, Control, Entry, JournalId, LeaderUuid, Op, Outcome, Request, RequestId, Seq,
};
use paros::consensus::node::ProposeResult;
use paros::consensus::replica::LogRead;
use paros::consensus::{ColocatedNode, Config, Limits, Message, NodeId, Slot, Value};

const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const WRITER: LeaderUuid = LeaderUuid(0xA11CE);
const CLIENT: ClientId = ClientId(1);
/// The most batches that one pump drains before the example calls it a bug.
const BUDGET: usize = 1_000;

/// The nodes, their disks, the wire, what each node learned and the
/// replies of the client.
struct Cluster {
    disks: BTreeMap<NodeId, MemStorage>,
    nodes: BTreeMap<NodeId, ColocatedNode>,
    wire: VecDeque<(NodeId, Message)>,
    learned: BTreeMap<NodeId, BTreeMap<Slot, Vec<Outcome>>>,
    replies: BTreeMap<RequestId, Reply>,
    next_request: u64,
}

impl Cluster {
    fn new() -> Self {
        let mut cluster = Self {
            disks: BTreeMap::new(),
            nodes: BTreeMap::new(),
            wire: VecDeque::new(),
            learned: BTreeMap::new(),
            replies: BTreeMap::new(),
            next_request: 0,
        };
        for id in NODES {
            let config = Config::new(id, JournalId::UNSET).with_peers(NODES);
            cluster.disks.insert(id, MemStorage::new(config));
            cluster.restart(id);
        }
        cluster
    }

    /// Boot node `id` from what its disk holds.
    fn restart(&mut self, id: NodeId) {
        let node = ColocatedNode::new(&self.disks[&id], Limits::DEFAULT);
        self.nodes.insert(id, node);
    }

    fn node(&mut self, id: NodeId) -> &mut ColocatedNode {
        self.nodes.get_mut(&id).expect("the node runs")
    }

    /// The driver loop of one node: persist, then send, then learn, then
    /// advance, until the node has nothing more to say.
    fn pump(&mut self, id: NodeId) {
        let Some(node) = self.nodes.get_mut(&id) else {
            return;
        };
        let disk = self.disks.get_mut(&id).expect("each node has a disk");
        for _ in 0..BUDGET {
            let pool = node.pool().to_vec();
            let ready = node.ready();
            if ready.is_empty() {
                ready.advance();
                return;
            }
            // Plain Multi-Paxos has no matchmaker and serves no quorum read
            // here: those buckets of the batch stay empty.
            assert_eq!(ready.to_matchmakers(), []);
            assert_eq!(ready.read_states(), []);
            disk.apply(ready.writes());
            for (audience, message) in ready.messages() {
                for to in audience.resolve(&pool, id) {
                    self.wire.push_back((to, message.clone()));
                }
            }
            let learned = self.learned.entry(id).or_default();
            for committed in ready.committed() {
                learned.insert(committed.slot, committed.outcomes.clone());
            }
            // The replica of the leader answers the clients: a plain
            // deployment has no replica tier and no unbatcher.
            for batch in ready.results() {
                for reply in &batch.replies {
                    self.replies.insert(reply.id, reply.clone());
                }
            }
            ready.advance();
            node.advance_recovery();
        }
        panic!("node {id} did not become quiet");
    }

    /// Deliver until the wire is empty. A message to a node that is down is
    /// lost.
    fn settle(&mut self) {
        for id in NODES {
            self.pump(id);
        }
        while let Some((to, message)) = self.wire.pop_front() {
            if let Some(node) = self.nodes.get_mut(&to) {
                node.step(message);
                self.pump(to);
            }
        }
    }

    /// One beat of the clock on every running node: `tick`. The core sends
    /// each `Accept` one time: a slot that a lost message stalls heals by a
    /// new round, which the leader opens one election timeout later. A
    /// deployment with matchmakers has two more calls on its beat
    /// (`paros-consensus/examples/common/cluster.rs`, `Cluster::tick`).
    fn tick(&mut self) {
        for id in NODES {
            if let Some(node) = self.nodes.get_mut(&id) {
                node.tick();
            }
        }
        self.settle();
    }

    /// A batch of one request of the client, with a new request id.
    fn request(&mut self, op: Op) -> Vec<Request> {
        self.next_request += 1;
        vec![Request {
            client: CLIENT,
            id: RequestId(self.next_request),
            reply_to: paros::consensus::journal::ClientAddress::default(),
            op,
        }]
    }

    fn propose(&mut self, result: ProposeResult) -> Slot {
        let ProposeResult::Accepted(slot) = result else {
            panic!("the leader admits the proposal: {result:?}");
        };
        self.settle();
        slot
    }

    /// The records that node `id` serves, as text.
    fn journal(&mut self, id: NodeId) -> Vec<String> {
        let first = self.node(id).replica().journal().view().first_seq;
        match self.node(id).read_log(first, usize::MAX, usize::MAX) {
            LogRead::Page(page) => page
                .records
                .iter()
                .map(|record| String::from_utf8_lossy(record).into_owned())
                .collect(),
            other => panic!("node {id} serves its journal: {other:?}"),
        }
    }
}

fn main() {
    let [n1, n2, n3] = NODES;
    let mut cluster = Cluster::new();

    println!("== 1. node 1 campaigns");
    cluster.node(n1).campaign();
    cluster.settle();
    assert!(cluster.node(n1).is_leader());
    cluster.tick();
    assert_eq!(cluster.node(n2).leader(), Some(n1));
    println!("   node 1 leads at ballot {}", cluster.node(n1).ballot());

    println!("== 2. a client becomes the writer");
    let batch = cluster.request(Op::Control(Control::SetLeader {
        new: Some(WRITER),
        old: None,
    }));
    let id = batch[0].id;
    let result = cluster.node(n1).propose(batch);
    let slot = cluster.propose(result);
    let reply = &cluster.replies[&id];
    assert_eq!(reply.slot, slot);
    assert!(matches!(
        &reply.outcome,
        Outcome::Leader(view) if view.leader == Some(WRITER)
    ));
    println!("   the replica of node 1 answers request {}", id.0);

    println!("== 3. two records");
    for (seq, text) in [(0, "alpha"), (1, "bravo")] {
        let entry = Entry {
            leader: WRITER,
            seq: Seq(seq),
            records: vec![Value::from(text.as_bytes().to_vec())],
        };
        let batch = cluster.request(Op::Write(entry));
        let result = cluster.node(n1).propose(batch);
        let slot = cluster.propose(result);
        for id in NODES {
            assert_eq!(
                cluster.learned[&id].get(&slot).map(Vec::as_slice),
                Some(
                    [Outcome::Accepted {
                        seq: Seq(seq),
                        count: 1
                    }]
                    .as_slice()
                ),
                "node {id} judged slot {slot} as the leader did"
            );
        }
    }
    for id in NODES {
        assert_eq!(cluster.journal(id), ["alpha", "bravo"]);
    }
    println!("   each node serves [\"alpha\", \"bravo\"]");

    println!("== 4. node 3 crashes and comes back");
    cluster.nodes.remove(&n3);
    let entry = Entry {
        leader: WRITER,
        seq: Seq(2),
        records: vec![Value::from(b"charlie".to_vec())],
    };
    let batch = cluster.request(Op::Write(entry));
    let result = cluster.node(n1).propose(batch);
    cluster.propose(result);
    cluster.restart(n3);
    assert_eq!(cluster.journal(n3), ["alpha", "bravo"]);
    cluster.tick();
    assert_eq!(cluster.journal(n3), ["alpha", "bravo", "charlie"]);
    println!("   node 3 caught up from the beat of the leader");
}
