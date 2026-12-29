//! The clocks of a node stand still while the data that it waits for moves
//! (`node/links.rs`).

use super::*;
use crate::contract::AcceptorWrite;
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

/// A node that campaigns again soon waits two ticks only: each of them is a
/// half of what can wait on the link.
#[test]
fn a_short_wait_also_takes_all_that_can_wait_on_the_link() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    nodes[1].set_election_timeout(TIMEOUT);
    nodes[1].next_campaign = crate::node::NextCampaign::Soon;
    let mut carried = 0;
    while nodes[1].role() == NodeRole::Follower {
        assert!(carried <= 3 * 400, "steady traffic hides a dead leader");
        tick_with(&mut nodes[1], Party::Node(NodeId(0)), carried);
        carried += 100;
    }
    assert!(carried > 400, "the beat can still wait on the link");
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
    // Also in a tick that counts, because the link carried its share.
    tick_with(&mut nodes[0], Party::Node(NodeId(1)), 7 + 100);
    assert!(!nodes[0].stands());
    let ballot = nodes[0].ballot();
    nodes[0].step(Message::Recover {
        from: NodeId(2),
        ballot,
        slot: Slot(0),
    });
    assert_eq!(
        nodes[0].counters().recover_rounds,
        0,
        "the data still moves"
    );
    for _ in 0..TIMEOUT {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    assert_eq!(nodes[0].counters().recover_rounds, 1, "silence ends it");
}

/// Three nodes that node 0 leads, with two proxy leaders.
fn leader_with_proxies() -> ColocatedNode {
    let mut nodes = [0, 1, 2].map(|id| {
        let mut storage = MemStorage::for_node(id, &[0, 1, 2]);
        storage.config.proxy_count = 2;
        ColocatedNode::new(&storage, Limits::DEFAULT)
    });
    make_leader(&mut nodes, 0);
    let [mut leader, ..] = nodes;
    leader.set_election_timeout(TIMEOUT);
    leader
}

/// The proxy leader 1 answers the newest beat, with the bytes that each of its
/// links that move carried.
fn answer(leader: &mut ColocatedNode, moving: &[(u64, u64)]) {
    let moving = moving.iter();
    leader.step(Message::ProxyHeartbeatAck {
        from: ProxyId(1),
        ballot: leader.ballot(),
        beat: leader.beats,
        moving: moving
            .map(|(node, carried)| (NodeId(*node), link(*carried)))
            .collect(),
    });
}

#[test]
fn a_link_of_a_proxy_leader_that_rests_between_two_values_passes_no_share() {
    let mut leader = leader_with_proxies();
    // Both links carried much before this wait, and one rests at every other
    // beat.
    for beat in 0..20 {
        let both = [(1, 100_000 + beat), (2, 200_000 + beat)];
        let some = if beat % 2 == 0 { &both[..] } else { &both[..1] };
        answer(&mut leader, some);
        leader.tick();
        assert!(leader.stands(), "beat {beat}: no link carried its share");
    }
}

#[test]
fn a_round_behind_two_links_waits_for_what_both_can_hold() {
    let mut leader = leader_with_proxies();
    // 400 bytes can wait on each link, so a share is 200 bytes.
    let mut tick = |carried| {
        answer(&mut leader, &[(1, carried)]);
        tick_with(&mut leader, Party::Proxy(ProxyId(1)), carried);
        leader.stands()
    };
    assert!(tick(0));
    assert!(tick(100), "half a share");
    assert!(!tick(200), "each link carried its share");
}

#[test]
fn the_word_of_a_proxy_leader_holds_the_clocks_of_the_leader() {
    let leader = &mut leader_with_proxies();
    for _ in 0..20 {
        answer(leader, &[(1, 7)]);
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
    answer(leader, &[(1, 7)]);
    answer(leader, &[]);
    leader.tick();
    assert!(!leader.stands());
}

/// Node 1 leads at a higher ballot, and `leader` hears it.
fn depose(leader: &mut ColocatedNode) {
    let ballot = Ballot {
        round: leader.ballot().round + 1,
        node: NodeId(1),
        ..leader.ballot()
    };
    leader.step(Message::Heartbeat {
        from: NodeId(1),
        ballot,
        commit: None,
        config: None,
        fence: None,
        gc_floor: None,
        floor: Slot(0),
        beat: 1,
    });
    assert_eq!(leader.role(), NodeRole::Follower);
}

#[test]
fn a_word_to_a_leader_holds_no_clock_once_it_is_deposed() {
    let of_the_proxy: fn(&mut ColocatedNode) = |leader| answer(leader, &[(1, 7)]);
    let of_the_disk: fn(&mut ColocatedNode) = |leader| answer_of_member(leader, Some(7));
    for word in [of_the_proxy, of_the_disk] {
        let leader = &mut leader_with_proxies();
        word(leader);
        depose(leader);
        leader.tick();
        assert!(!leader.stands(), "the word was for the old leadership");
    }
}

/// Member 1 answers the newest beat, with what its disk carried if it waits for
/// it.
fn answer_of_member(leader: &mut ColocatedNode, disk: Option<u64>) {
    leader.step(Message::HeartbeatAck {
        from: NodeId(1),
        ballot: leader.ballot(),
        floor: None,
        watermark: None,
        chosen_watermark: Slot(0),
        disk: disk.map(link),
        beat: leader.beats,
    });
}

#[test]
fn the_disk_of_a_member_that_works_holds_the_clocks_of_the_leader() {
    let [mut leader, ..] = leader_with_a_lost_round();
    for _ in 0..10 * TIMEOUT {
        answer_of_member(&mut leader, Some(7));
        leader.tick();
        let _ = drain(&mut leader);
        assert!(leader.stands(), "the disk of the member works");
    }
    assert_eq!(leader.counters().recover_rounds, 0);
    // The disk is done: the next answer says so.
    answer_of_member(&mut leader, None);
    leader.tick();
    assert!(!leader.stands());
}

#[test]
fn the_disk_of_a_member_that_goes_silent_holds_no_clock() {
    let [mut leader, ..] = leader_with_a_lost_round();
    answer_of_member(&mut leader, Some(7));
    let stands = (0..20).filter(|_| {
        leader.tick();
        let _ = drain(&mut leader);
        leader.stands()
    });
    assert!(stands.count() < 10, "the last word of the member ends");
}

#[test]
fn a_vote_that_is_lost_ends_the_wait_for_a_disk_that_never_rests() {
    let [mut leader, ..] = leader_with_a_lost_round();
    let mut carried = 0;
    while leader.counters().recover_rounds == 0 {
        assert!(carried <= 4 * 400, "a busy disk hides a lost vote");
        answer_of_member(&mut leader, Some(carried));
        leader.tick();
        // A follower that misses the slot asks for a new round.
        let ballot = leader.ballot();
        leader.step(Message::Recover {
            from: NodeId(2),
            ballot,
            slot: Slot(0),
        });
        let _ = drain(&mut leader);
        carried += 100;
    }
    assert!(carried >= 400, "the vote can still wait for the disk");
}

/// The first page of a recovery is a large write. The followers hear the new
/// leader before it goes to the disk.
#[test]
fn a_new_leader_beats_before_it_writes_its_recovery() {
    let mut nodes = leader_with_a_lost_round();
    campaign(&mut nodes[1]);
    let asked = drain(&mut nodes[1]);
    let (_, prepare) = asked
        .into_iter()
        .find(|(to, _)| *to == NodeId(0))
        .expect("the campaign asks each member");
    nodes[0].step(prepare);
    for (_, promise) in drain(&mut nodes[0]) {
        nodes[1].step(promise);
    }
    assert!(nodes[1].is_leader());
    let votes = |writes: &[WriteOp]| {
        let vote = |write: &WriteOp| {
            matches!(
                write,
                WriteOp::Acceptor(AcceptorWrite::AppendAccepted { .. })
            )
        };
        writes.iter().any(vote)
    };
    let (sent, writes) = drain_with(&mut nodes[1], |ready| ready.writes().to_vec());
    assert!(sent.iter().any(|(_, m)| m.kind() == "Heartbeat"));
    assert!(!votes(&writes), "the beat waits for no vote: {writes:?}");
    nodes[1].advance_recovery();
    assert!(votes(&drain_writes(&mut nodes[1])), "then the recovery");
}
