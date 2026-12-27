//! The clocks of a node stand still while the data that it waits for moves
//! (`node/links.rs`).

use super::*;
use crate::links::Moving;
use crate::membership::ProxyId;

const TIMEOUT: u64 = 4;

/// A link that carried `carried` bytes, and on which 400 bytes can wait: a
/// share of a wait of [`TIMEOUT`] ticks is 100 bytes.
fn link(carried: u64) -> Moving {
    Moving { carried, most: 400 }
}

/// Ticks `node` while `peer` has a link that carried `carried` bytes.
fn tick_with(node: &mut ColocatedNode, peer: Party, carried: u64) {
    node.tick_over(|party| (party == peer).then(|| link(carried)));
}

/// Three nodes that node 0 leads, with the `Accept`s of slot 0 lost.
fn leader_with_a_lost_round() -> [ColocatedNode; 3] {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    nodes[0].propose_entry(entry(1, 1, 10));
    let sent = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, sent, |_, m| m.kind() != "Accept");
    nodes[0].set_election_timeout(TIMEOUT);
    nodes
}

#[test]
fn a_follower_waits_while_data_of_its_leader_moves() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    nodes[1].set_election_timeout(TIMEOUT);
    for _ in 0..10 * TIMEOUT {
        tick_with(&mut nodes[1], Party::Node(NodeId(0)), 7);
        assert!(nodes[1].stands());
    }
    assert_eq!(nodes[1].role(), NodeRole::Follower);
    // The link of a peer that it does not wait for holds nothing.
    for _ in 0..TIMEOUT {
        tick_with(&mut nodes[1], Party::Node(NodeId(2)), 7);
    }
    assert_eq!(nodes[1].role(), NodeRole::Candidate);
}

#[test]
fn a_follower_ends_its_wait_once_the_link_carried_all_that_can_wait_on_it() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    nodes[1].set_election_timeout(TIMEOUT);
    // The link never rests, and the beat of the leader is lost.
    let mut carried = 0;
    while nodes[1].role() == NodeRole::Follower {
        assert!(carried <= 3 * 400, "steady traffic hides a dead leader");
        tick_with(&mut nodes[1], Party::Node(NodeId(0)), carried);
        carried += 50;
    }
    assert!(
        carried >= 400,
        "{carried} bytes are less than what can wait"
    );
}

#[test]
fn a_candidate_sends_no_second_prepare_while_a_promise_moves() {
    let mut nodes = cluster::<3>();
    nodes[0].campaign();
    nodes[0].set_election_timeout(TIMEOUT);
    let ballot = nodes[0].ballot();
    let _ = drain(&mut nodes[0]);
    for _ in 0..10 * TIMEOUT {
        tick_with(&mut nodes[0], Party::Node(NodeId(2)), 7);
        assert_eq!(drain(&mut nodes[0]), Vec::new());
    }
    assert_eq!(nodes[0].ballot(), ballot, "the campaign goes on");
    for _ in 0..TIMEOUT {
        nodes[0].tick();
    }
    assert!(nodes[0].ballot() > ballot, "silence ends the campaign");
}

#[test]
fn a_leader_beats_and_opens_no_round_while_the_first_moves() {
    let mut nodes = leader_with_a_lost_round();
    for _ in 0..10 * TIMEOUT {
        tick_with(&mut nodes[0], Party::Node(NodeId(1)), 7);
        let sent = drain(&mut nodes[0]);
        assert!(
            sent.iter().any(|(_, m)| m.kind() == "Heartbeat"),
            "the beats go on: {sent:?}"
        );
        // A follower that waits for the slot opens no round either.
        let ballot = nodes[0].ballot();
        nodes[0].step(Message::Recover {
            from: NodeId(2),
            ballot,
            slot: Slot(0),
        });
    }
    assert_eq!(nodes[0].counters().recover_rounds, 0);
    for _ in 0..TIMEOUT {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    assert_eq!(nodes[0].counters().recover_rounds, 1, "silence ends it");
}

#[test]
fn the_word_of_a_proxy_leader_holds_the_clocks_of_the_leader() {
    let mut nodes = [0, 1, 2].map(|id| {
        let mut storage = MemStorage::for_node(id, &[0, 1, 2]);
        storage.config.proxy_count = 2;
        ColocatedNode::new(&storage, Limits::DEFAULT)
    });
    make_leader(&mut nodes, 0);
    let leader = &mut nodes[0];
    let answer = |leader: &mut ColocatedNode, moving| {
        leader.step(Message::ProxyHeartbeatAck {
            from: ProxyId(1),
            ballot: leader.ballot(),
            beat: leader.beats,
            moving,
        });
    };
    for _ in 0..20 {
        answer(leader, Some(link(7)));
        leader.tick();
        assert!(leader.stands(), "the round moves behind the proxy leader");
    }
    // The proxy leader stops: its last word ends.
    let stands = (0..20).filter(|_| {
        leader.tick();
        leader.stands()
    });
    assert!(stands.count() < 10);
    // Its data arrived.
    answer(leader, Some(link(7)));
    answer(leader, None);
    leader.tick();
    assert!(!leader.stands());
}
