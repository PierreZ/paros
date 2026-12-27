//! The trim points that a server holds for its learners
//! ([`crate::replica::catch_up::held_points`]), with a replica of the tier as
//! the learner and as the server.

use super::{ACCEPTORS, ballot, config, plain_replica, sent};
use crate::contract::limits::Limits;
use crate::contract::mem_storage::MemStorage;
use crate::contract::message::{Audience, Message, Party};
use crate::journal::state::{Executed, JournalState, Outcome};
use crate::journal::{ClientAddress, ClientId, Command, Entry, LeaderUuid, Op, Request};
use crate::journal::{RequestId, Seq};
use crate::membership::ReplicaId;
use crate::node::ColocatedNode;
use crate::replica::catch_up::held_points::HOLD_TICKS;
use crate::replica_node::ReplicaNode;
use crate::types::{NodeId, Slot, Value};

/// The clients that write: one page of the client table for each.
const CLIENTS: u64 = 24;

/// One row of the client table for each round trip.
const ONE_ROW: Limits = Limits {
    table_page: 1,
    table_answer: 1,
    ..Limits::DEFAULT
};

/// The commit of one write at `slot`: the clients write in turn.
fn commit(from: u64, slot: u64) -> Message {
    Message::Commit {
        from: Party::Node(NodeId(from)),
        ballot: ballot(1),
        slot: Slot(slot),
        command: Command::single(Request {
            client: ClientId(slot % CLIENTS + 1),
            id: RequestId(slot / CLIENTS + 1),
            reply_to: ClientAddress::default(),
            op: Op::Write(Entry {
                leader: LeaderUuid(1),
                seq: Seq(slot),
                records: vec![Value::from(vec![1])],
            }),
        }),
    }
}

/// What `server` sends to replica 10.
fn answers(server: &mut ColocatedNode) -> Vec<Message> {
    let ready = server.ready();
    let messages = ready
        .messages()
        .iter()
        .filter(|(to, _)| *to == Audience::Node(NodeId(10)))
        .map(|(_, message)| message.clone())
        .collect();
    ready.advance();
    messages
}

/// Replica 10 with a faulty record at slot 0, which hears no leader and so
/// asks each acceptor at each tick, and the three acceptors.
struct Heal {
    learner: ReplicaNode,
    servers: Vec<ColocatedNode>,
}

impl Heal {
    /// Every acceptor holds the slots below `slots`.
    fn new(limits: Limits, slots: u64) -> Self {
        let id = ReplicaId(0);
        let mut disk = MemStorage::new(config(10));
        let mut learner = ReplicaNode::new(id, &disk, limits);
        for slot in 0..8 {
            learner.step(commit(0, slot));
            let ready = learner.ready();
            disk.apply(ready.writes());
            ready.advance();
        }
        disk.rot_learned(Slot(0));
        let servers = ACCEPTORS.map(|id| {
            let mut server = ColocatedNode::new(&MemStorage::new(config(id)), limits);
            for slot in 0..slots {
                server.step(commit((id + 1) % 3, slot));
            }
            let _ = answers(&mut server);
            server
        });
        Self {
            learner: ReplicaNode::new(id, &disk, limits),
            servers: servers.into(),
        }
    }

    /// Acceptor `server` cuts its log below `floor`.
    fn cut(&mut self, server: usize, floor: u64) {
        let server = &mut self.servers[server];
        server.compact(Slot(floor - 1));
        let _ = answers(server);
        assert_eq!(server.learned().floor(), Slot(floor), "the floor moves");
    }

    /// One tick of every node and one round trip with the acceptors in
    /// `reached`, whose answers come in that order.
    fn round(&mut self, reached: &[u64]) {
        self.learner.tick();
        for server in &mut self.servers {
            server.tick();
        }
        let asked = sent(&mut self.learner);
        assert!(asked.len() < 100, "the requests do not multiply");
        for id in reached {
            let server = &mut self.servers[usize::try_from(*id).expect("a small id")];
            for (_, request) in asked.iter().filter(|(to, _)| *to == NodeId(*id)) {
                server.step(request.clone());
            }
            for answer in answers(server) {
                self.learner.step(answer);
            }
        }
    }
}

/// Three acceptors truncate at different times, so each holds another point
/// for one replica. Then their floors are equal. A learner with little
/// patience goes from point to point and advances through none. The holds that
/// it does not advance through lapse, so the acceptors answer at one point
/// again, and it jumps.
#[test]
fn a_learner_with_little_patience_heals_from_peers_that_held_other_points() {
    for patience in [1, 2, 32] {
        for order in [[0, 1, 2], [2, 1, 0]] {
            let limits = Limits {
                table_patience: patience,
                ..ONE_ROW
            };
            let mut heal = Heal::new(limits, 60);
            for (server, floor) in [40, 41, 42].into_iter().enumerate() {
                heal.cut(server, floor);
            }
            heal.round(&order);
            for server in 0..3 {
                heal.cut(server, 50);
            }
            let mut rounds = 0;
            while heal.learner.first_slot() < Slot(40) {
                rounds += 1;
                assert!(
                    rounds < 3 * HOLD_TICKS,
                    "patience {patience}, order {order:?}: the learner never jumps"
                );
                heal.round(&order);
            }
        }
    }
}

/// The floor of the only acceptor that a replica reaches moves in each round
/// trip. The replica still takes the whole client table, at the point of the
/// first answer, and heals its faulty record.
#[test]
fn a_replica_heals_while_each_round_trip_moves_the_floor() {
    let mut heal = Heal::new(ONE_ROW, 200);
    let mut floor = 30;
    heal.cut(0, floor);
    while heal.learner.first_slot() == Slot(0) {
        assert!(floor < 100, "the replica never jumps");
        heal.round(&[0]);
        floor += 1;
        heal.cut(0, floor);
    }
    assert_eq!(heal.learner.first_slot(), Slot(30), "the first answer");
    assert_eq!(
        heal.learner.replica().journal().clients.len() as u64,
        CLIENTS,
        "the jump holds the whole table"
    );
}

/// A replica holds a trim point as a server too, and its ticks end the hold of
/// a learner that stopped.
#[test]
fn a_replica_drops_the_point_of_a_learner_that_stopped() {
    let mut replica = plain_replica(ONE_ROW);
    let jump = |replica: &mut ReplicaNode, point| {
        let row = |client| {
            let outcome = Outcome::Accepted {
                seq: Seq(client),
                count: 1,
            };
            let id = RequestId(client);
            (ClientId(client), Executed { id, outcome })
        };
        let state = JournalState {
            clients: (1..=3).map(row).collect(),
            ..JournalState::default()
        };
        // The first one is unasked: the replica asks, and takes the second.
        for _ in 0..2 {
            replica.step(Message::TrimmedTo {
                from: NodeId(0),
                point: Slot(point),
                state: state.clone(),
                start: None,
                next: None,
            });
        }
        assert_eq!(replica.first_slot(), Slot(point));
        let _ = sent(replica);
    };
    let ask = |replica: &mut ReplicaNode, client: Option<u64>| {
        replica.step(Message::CatchUpRequest {
            from: NodeId(1),
            from_slot: Slot(0),
            table_from: client.map(ClientId),
        });
        match sent(replica).as_slice() {
            [(NodeId(1), Message::TrimmedTo { point, .. })] => *point,
            other => panic!("one trim point answers the request: {other:?}"),
        }
    };
    jump(&mut replica, 4);
    assert_eq!(ask(&mut replica, None), Slot(4));
    jump(&mut replica, 6);
    assert_eq!(ask(&mut replica, Some(2)), Slot(4), "the held point");
    for _ in 1..HOLD_TICKS {
        replica.tick();
    }
    assert_eq!(ask(&mut replica, Some(2)), Slot(4), "the hold still stands");
    replica.tick();
    assert_eq!(ask(&mut replica, None), Slot(6), "the hold ended");
}
