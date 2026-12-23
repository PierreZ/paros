//! GC on a cell with a replica tier: the replicas hold the log, and the
//! leader can be behind them.

use super::gc::{answer, gc_requests};
use super::*;

/// Deliver `queue` and all that follows to the nodes and to the two replicas
/// (ids 10 and 11), but for what `keep` drops.
fn deliver_tier(
    nodes: &mut [ColocatedNode],
    replicas: &mut [crate::ReplicaNode],
    mut queue: Vec<(NodeId, Message)>,
    keep: impl Fn(NodeId, &Message) -> bool,
) {
    while let Some((to, msg)) = queue.pop() {
        if !keep(to, &msg) {
            continue;
        }
        if to.0 >= 10 {
            let r = &mut replicas[usize::try_from(to.0 - 10).expect("small")];
            r.step(msg);
            let pool = r.config().pool().to_vec();
            let me = r.config().id;
            let ready = r.ready();
            for (audience, msg) in ready.messages() {
                for to in audience.resolve(&pool, me) {
                    queue.push((to, msg.clone()));
                }
            }
            ready.advance();
        } else {
            let n = node_at(nodes, to);
            n.step(msg);
            queue.extend(drain_tier(n));
        }
    }
}

/// Drain a node; a `Learners` audience reaches the replicas too.
fn drain_tier(n: &mut ColocatedNode) -> Vec<(NodeId, Message)> {
    let pool = n.config().pool().to_vec();
    let me = n.config().id;
    let ready = n.ready();
    let mut out = Vec::new();
    for (audience, msg) in ready.messages() {
        out.extend(
            audience
                .resolve(&pool, me)
                .into_iter()
                .map(|to| (to, msg.clone())),
        );
        if *audience == crate::contract::message::Audience::Learners {
            out.extend([10, 11].map(|r| (NodeId(r), msg.clone())));
        }
    }
    ready.advance();
    out
}

/// One node of three is down (f = 1), both replicas are up and hold every
/// slot, and no message is lost once node 1 leads. The journal is idle. The
/// GC of node 1 must end.
#[test]
fn an_idle_leader_behind_its_replica_tier_collects() {
    let config = |id: u64| {
        let mut storage = MemStorage::for_node(id, &[0, 1, 2]);
        storage.config.matchmakers = vec![MatchmakerId(0)];
        storage.config.replica_count = 2;
        storage
    };
    let mut nodes: Vec<ColocatedNode> = (0..3)
        .map(|id| ColocatedNode::new(&config(id), Limits::DEFAULT))
        .collect();
    let mut replicas: Vec<crate::ReplicaNode> = (0..2)
        .map(|i| {
            crate::ReplicaNode::new(
                crate::membership::ReplicaId(i),
                &config(10 + i),
                Limits::DEFAULT,
            )
        })
        .collect();
    let mut mms = registries(1);
    campaign(&mut nodes[0]);
    for reply in matchmake(&mut mms, drain_match_requests(&mut nodes[0])) {
        nodes[0].on_match_reply(reply);
    }
    let sent = drain_tier(&mut nodes[0]);
    deliver_tier(&mut nodes, &mut replicas, sent, |_, _| true);
    assert!(nodes[0].is_leader());
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    // The network loses the `Commit`s and the pages to the nodes 1 and 2.
    let lossy = |to: NodeId, m: &Message| {
        !matches!(m, Message::Commit { .. } | Message::CatchUpResponse { .. }) || to.0 >= 10
    };
    for seq in 0..200 {
        let _ = nodes[0].propose_entry(entry(1, seq + 1, 7));
        let sent = drain_tier(&mut nodes[0]);
        deliver_tier(&mut nodes, &mut replicas, sent, lossy);
    }
    for _ in 0..3 {
        nodes[0].tick();
        let sent = drain_tier(&mut nodes[0]);
        deliver_tier(&mut nodes, &mut replicas, sent, lossy);
    }
    assert_eq!(nodes[1].acceptor().first_slot(), Slot(200));
    assert_eq!(nodes[1].first_unchosen(), Slot(0));
    // Node 0 is down from here on. Nothing else fails.
    let up = |to: NodeId, _: &Message| to.0 != 0;
    for _ in 0..5 {
        if !nodes[1].is_leader() {
            campaign(&mut nodes[1]);
            for reply in matchmake(&mut mms, drain_match_requests(&mut nodes[1])) {
                nodes[1].on_match_reply(reply);
            }
            let sent = drain_tier(&mut nodes[1]);
            deliver_tier(&mut nodes, &mut replicas, sent, up);
        }
    }
    assert!(nodes[1].is_leader());
    nodes[1].set_election_timeout(10);
    nodes[2].set_election_timeout(1000);
    for _ in 0..50 {
        for i in 1..3 {
            nodes[i].tick();
            let sent = drain_tier(&mut nodes[i]);
            deliver_tier(&mut nodes, &mut replicas, sent, up);
        }
        let requests = gc_requests(&mut nodes[1]);
        for ack in answer(&mut mms, &requests) {
            let _ = nodes[1].on_gc_ack(&ack);
        }
    }
    assert!(nodes[1].is_leader(), "node 1 still leads");
    assert!(
        nodes[1].gc_effective().is_some(),
        "node 1 collected nothing: its prefix ends at {:?}, its fence is {:?}",
        nodes[1].first_unchosen(),
        nodes[1].gc_fence(),
    );
}

/// Node 0 leads alone, beside a tier of two replicas.
fn tier_leader(matchmakers: Vec<MatchmakerId>) -> ColocatedNode {
    let mut storage = MemStorage::for_node(0, &[0]);
    storage.config.matchmakers = matchmakers;
    storage.config.replica_count = 2;
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    campaign(&mut n);
    for reply in matchmake(&mut registries(1), drain_match_requests(&mut n)) {
        n.on_match_reply(reply);
    }
    assert!(n.is_leader());
    let _ = drain_tier(&mut n);
    n
}

/// The answer of the replica `id` (node `10 + id`) to the beat `beat` at
/// `ballot`.
fn answers(id: u64, ballot: Ballot, beat: u64, watermark: Slot) -> Message {
    Message::ChosenWatermark {
        from: NodeId(10 + id),
        replica: crate::membership::ReplicaId(id),
        ballot,
        beat,
        watermark,
    }
}

/// A leader asks a replica only for what it misses, and only on a matchmaker
/// deployment: a plain Multi-Paxos leader sends what it always sent.
#[test]
fn a_leader_pulls_only_from_a_replica_that_is_ahead() {
    let pulls = |matchmakers: Vec<MatchmakerId>, ahead: u64| {
        let mut n = tier_leader(matchmakers);
        let watermark = Slot(n.first_unchosen().0 + ahead);
        n.step(answers(0, n.ballot(), 1, watermark));
        drain_tier(&mut n)
            .iter()
            .any(|(to, m)| to.0 == 10 && matches!(m, Message::CatchUpRequest { .. }))
    };
    assert!(pulls(vec![MatchmakerId(0)], 1));
    assert!(!pulls(vec![MatchmakerId(0)], 0));
    assert!(!pulls(Vec::new(), 1));
}

/// A node that does not lead pulls on the beat of its leader, not on the
/// report of a replica.
#[test]
fn a_follower_does_not_pull_on_a_report() {
    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    storage.config.matchmakers = vec![MatchmakerId(0)];
    storage.config.replica_count = 2;
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    n.step(answers(0, n.ballot(), 1, Slot(5)));
    assert_eq!(drain_tier(&mut n), Vec::new());
}

/// The leader counts a place of the tier at its answer to the latest beat of
/// the leadership: an empty store that got the place lowers the floor point,
/// and an answer to a beat of another ballot counts for nothing. The
/// configuration has one member, so its floor point is the highest report
/// (`f = 0`).
#[test]
fn a_place_of_the_tier_counts_at_its_latest_answer_to_this_leadership() {
    let mut n = tier_leader(Vec::new());
    let led = n.ballot();
    let mut point_after = |ballot: Ballot, beat: u64, watermark: u64| {
        n.step(answers(1, ballot, beat, Slot(watermark)));
        n.floor_point()
    };
    assert_eq!(point_after(led, 4, 8), Slot(8));
    assert_eq!(point_after(led, 6, 0), Slot(0), "an empty store");
    assert_eq!(point_after(led, 5, 8), Slot(0), "a late answer");
    assert_eq!(point_after(led, 7, 3), Slot(3));
    let later = Ballot {
        round: led.round + 1,
        ..led
    };
    assert_eq!(point_after(later, 8, 9), Slot(3), "another leadership");
}

/// The floor point stops at the leader's own prefix only on a matchmaker
/// deployment: on plain Multi-Paxos no learner retires.
#[test]
fn a_plain_leader_takes_the_floor_point_of_its_replicas() {
    let floor = |matchmakers: Vec<MatchmakerId>| {
        let mut n = tier_leader(matchmakers);
        for id in 0..2 {
            n.step(answers(id, n.ballot(), 1, Slot(5)));
        }
        (n.first_unchosen(), n.floor_point())
    };
    assert_eq!(floor(Vec::new()), (Slot(0), Slot(5)));
    assert_eq!(floor(vec![MatchmakerId(0)]), (Slot(0), Slot(0)));
}
