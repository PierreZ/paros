//! The held tally at the node (R7 of §4.7): the reports of the replicas
//! that the fold names, more than `F` of them, and the end in the chain.

use super::chain::{drain_publishes, publish, rolled};
use super::*;
use crate::journal::{Command, Hold, Outcome, ReplicaSet, SegmentId, Seq};
use crate::node::RollResult;

fn held(from: u64, segment: u64, end: Slot) -> Message {
    stamped(from, segment, end, 0)
}

/// A report stamped with the version of the set that its sender knows.
fn stamped(from: u64, segment: u64, end: Slot, version: u32) -> Message {
    Message::SegmentHeld {
        from: NodeId(from),
        segment: SegmentId(segment),
        end,
        version,
    }
}

/// Segment 1 (replicas 3 and 4, named by the first `Roll`) is sealed by a
/// second `Roll`. The leader marks it `Held` once two replicas (`F + 1`
/// over three acceptors) reported it and its own publish of the end
/// completed, in either order.
#[test]
fn a_segment_is_held_once_f_plus_one_replicas_report_it_and_its_end_is_published() {
    let (mut nodes, mut mms, _) = rolled(Some(ReplicaSet::new([NodeId(3), NodeId(4)])));
    // One write in segment 1, so that no `Truncate` has released it.
    own_and_write(&mut nodes, &mut Vec::new());
    // The second `Roll` names other replicas, for segment 2: the replicas
    // of segment 1 are the ones its own `Roll` named.
    let RollResult::Accepted { slot, .. } =
        nodes[0].roll(Some(ReplicaSet::new([NodeId(5), NodeId(6)])))
    else {
        panic!("the leader admits a second roll");
    };
    for _ in 0..3 {
        for i in 0..nodes.len() {
            let q = drain(&mut nodes[i]);
            deliver_all(&mut nodes, q);
        }
    }
    let end = Slot(slot.0 + 1);
    assert_eq!(nodes[0].replica().journal().segment.id, SegmentId(2));
    // Reports that do not count: a node that is no replica of the
    // segment, another end, and a segment that names no replicas.
    nodes[0].step(held(1, 1, end));
    nodes[0].step(held(5, 1, end));
    nodes[0].step(held(6, 1, end));
    nodes[0].step(held(3, 1, slot));
    nodes[0].step(held(3, 0, Slot(1)));
    nodes[0].step(held(3, 7, end));
    nodes[0].step(held(3, 1, end));
    assert_eq!(nodes[0].held_segments().count(), 0, "one copy, F = 1");
    nodes[0].step(held(4, 1, end));
    assert_eq!(
        nodes[0].held_segments().count(),
        0,
        "the end is not in the chain yet"
    );
    nodes[0].resend_segment_publishes();
    let requests = drain_publishes(&mut nodes[0]);
    let acks = publish(&mut mms, &requests);
    for ack in acks.iter().filter(|a| a.sealed == SegmentId(1)) {
        let _ = nodes[0].on_segment_ack(ack);
    }
    assert_eq!(nodes[0].held_segments().collect::<Vec<_>>(), [SegmentId(1)]);
    // A follower that hears the reports after its publish completed marks
    // it at the last report.
    nodes[1].resend_segment_publishes();
    let requests = drain_publishes(&mut nodes[1]);
    for ack in publish(&mut mms, &requests) {
        let _ = nodes[1].on_segment_ack(&ack);
    }
    // The first segment holds no write, so it is released once its end is
    // in the chain: this follower's own publish completed.
    nodes[1].step(held(3, 1, end));
    assert_eq!(
        nodes[1].held_segments().collect::<Vec<_>>(),
        [SegmentId::FIRST]
    );
    nodes[1].step(held(4, 1, end));
    assert_eq!(
        nodes[1].held_segments().collect::<Vec<_>>(),
        [SegmentId::FIRST, SegmentId(1)]
    );
    // The leader's publish of the first segment's end has not completed,
    // so it does not hold that segment, and the held segments of the log
    // are a prefix: no `Hold` is proposed.
    for _ in 0..3 {
        for i in 0..nodes.len() {
            let q = drain(&mut nodes[i]);
            deliver_all(&mut nodes, q);
        }
    }
    assert_eq!(nodes[0].replica().journal().held, None);
    assert!(
        nodes[0]
            .chosen_commands()
            .all(|(_, c)| !matches!(c, Command::Hold(_))),
        "a segment past one that is not held gets no Hold"
    );
}

/// The replicas of the first segment come from the configuration
/// (`Config::segment_replicas`).
#[test]
fn the_first_segment_is_held_by_the_replicas_of_the_configuration() {
    let first = ReplicaSet::new([NodeId(8), NodeId(9)]);
    let (mut nodes, mut mms) = super::route::cluster_with_first(Some(&first), 3);
    let q = super::route::matchmade(&mut nodes, 0, &mut mms);
    deliver_all(&mut nodes, q);
    assert!(nodes[0].is_leader());
    // One write in the first segment, so that no `Truncate` has released
    // it: only its replicas make it held.
    let mut routed = Vec::new();
    own_and_write(&mut nodes, &mut routed);
    let RollResult::Accepted { slot, .. } = nodes[0].roll(None) else {
        panic!("the leader admits a roll");
    };
    // The leader routes the slots of the first segment to its replicas,
    // which are not nodes of this test.
    for _ in 0..3 {
        for i in 0..nodes.len() {
            let q = super::route::drain_routed(&mut nodes[i], &mut routed);
            routed.extend(super::route::deliver_routed(&mut nodes, q));
        }
    }
    assert!(
        routed
            .iter()
            .any(|(_, segment, set, _)| *segment == SegmentId::FIRST && *set == first)
    );
    nodes[0].resend_segment_publishes();
    let requests = drain_publishes(&mut nodes[0]);
    for ack in publish(&mut mms, &requests) {
        let _ = nodes[0].on_segment_ack(&ack);
    }
    let end = Slot(slot.0 + 1);
    nodes[0].step(held(8, 0, end));
    assert_eq!(nodes[0].held_segments().count(), 0);
    nodes[0].step(held(9, 0, end));
    assert_eq!(
        nodes[0].held_segments().collect::<Vec<_>>(),
        [SegmentId::FIRST]
    );
    // The leader proposes the `Hold` of the first segment at once, with the
    // end and the position of its fold; every node folds it.
    let hold = Hold {
        segment: SegmentId::FIRST,
        end,
        next_seq: Seq(1),
    };
    let proposed: Vec<_> = nodes[0]
        .proposer
        .rounds()
        .iter()
        .filter(|(_, round)| *round.command() == Command::Hold(hold))
        .map(|(slot, _)| *slot)
        .collect();
    assert_eq!(proposed.len(), 1, "one Hold for the held segment");
    // Another report proposes no second `Hold`.
    nodes[0].step(held(8, 0, end));
    assert_eq!(
        nodes[0]
            .proposer
            .rounds()
            .iter()
            .filter(|(_, round)| matches!(round.command(), Command::Hold(_)))
            .count(),
        1
    );
    for _ in 0..3 {
        for i in 0..nodes.len() {
            let q = super::route::drain_routed(&mut nodes[i], &mut routed);
            routed.extend(super::route::deliver_routed(&mut nodes, q));
        }
    }
    for node in &nodes {
        assert_eq!(node.replica().journal().held, Some(hold));
        assert_eq!(
            node.replica().outcome_at(proposed[0]),
            Some(&Outcome::HeldTo(hold))
        );
        // The acceptors drop the held segment at the fold of its `Hold`:
        // its replicas hold it whole, and no retry above the end reads it.
        assert_eq!(node.acceptor().first_slot(), end, "the drop to the end");
        assert_eq!(
            node.replica().journal().first_seq,
            Seq(0),
            "nothing truncated"
        );
    }
}

/// Claim the journal for leader uuid 1 and write one record at position 0,
/// decided on every node.
fn own_and_write(nodes: &mut [ColocatedNode], routed: &mut Vec<super::route::Routed>) {
    let _ = nodes[0].propose_control(Control::SetLeader {
        new: LeaderUuid(1),
        old: None,
    });
    let _ = nodes[0].propose(Entry {
        leader: LeaderUuid(1),
        seq: Seq(0),
        records: vec![val(1)],
    });
    for _ in 0..3 {
        for i in 0..nodes.len() {
            let q = super::route::drain_routed(&mut nodes[i], routed);
            routed.extend(super::route::deliver_routed(nodes, q));
        }
    }
    assert_eq!(
        nodes[0].replica().journal().next_seq,
        Seq(1),
        "the write is accepted"
    );
}

/// A follower whose tally marks a segment proposes nothing: only the
/// leader proposes a `Hold`.
#[test]
fn a_follower_proposes_no_hold() {
    let first = ReplicaSet::new([NodeId(8), NodeId(9)]);
    let (mut nodes, mut mms) = super::route::cluster_with_first(Some(&first), 3);
    let q = super::route::matchmade(&mut nodes, 0, &mut mms);
    deliver_all(&mut nodes, q);
    let RollResult::Accepted { slot, .. } = nodes[0].roll(None) else {
        panic!("the leader admits a roll");
    };
    let mut routed = Vec::new();
    for _ in 0..3 {
        for i in 0..nodes.len() {
            let q = super::route::drain_routed(&mut nodes[i], &mut routed);
            routed.extend(super::route::deliver_routed(&mut nodes, q));
        }
    }
    nodes[1].resend_segment_publishes();
    let requests = drain_publishes(&mut nodes[1]);
    for ack in publish(&mut mms, &requests) {
        let _ = nodes[1].on_segment_ack(&ack);
    }
    let end = Slot(slot.0 + 1);
    nodes[1].step(held(8, 0, end));
    nodes[1].step(held(9, 0, end));
    assert_eq!(
        nodes[1].held_segments().collect::<Vec<_>>(),
        [SegmentId::FIRST]
    );
    assert!(
        nodes[1].proposer.rounds().is_empty(),
        "a follower opens no round"
    );
    assert_eq!(nodes[1].known_held(), None);
}

/// A plain deployment ignores every report.
#[test]
fn a_plain_node_ignores_a_report() {
    let mut nodes: [ColocatedNode; 3] = cluster();
    nodes[0].step(held(1, 0, Slot(1)));
    assert_eq!(nodes[0].held_segments().count(), 0);
}

/// A node cut off while its peers hold the first segment and drop its
/// records asks, once it hears the leader again, from below their floor.
/// It jumps to the floor (the held end) with the state sealed there, then
/// folds the `Hold` from the catch-up above it: it ends with the same
/// journal state, the same held floor and the same acceptor floor as its
/// peers.
#[test]
fn a_laggard_jumps_past_a_held_segment_and_folds_its_hold() {
    let first = ReplicaSet::new([NodeId(8), NodeId(9)]);
    let (mut nodes, mut mms) = super::route::cluster_with_first(Some(&first), 3);
    let q = super::route::matchmade(&mut nodes, 0, &mut mms);
    // Node 2 hears nothing from here on, until it reconnects below.
    let mut routed = Vec::new();
    routed.extend(super::route::deliver_routed(&mut nodes[..2], q));
    assert!(nodes[0].is_leader());
    own_and_write(&mut nodes[..2], &mut routed);
    let RollResult::Accepted { slot, .. } = nodes[0].roll(None) else {
        panic!("the leader admits a roll");
    };
    for _ in 0..3 {
        for i in 0..2 {
            let q = super::route::drain_routed(&mut nodes[i], &mut routed);
            routed.extend(super::route::deliver_routed(&mut nodes[..2], q));
        }
    }
    nodes[0].resend_segment_publishes();
    let requests = drain_publishes(&mut nodes[0]);
    for ack in publish(&mut mms, &requests) {
        let _ = nodes[0].on_segment_ack(&ack);
    }
    let end = Slot(slot.0 + 1);
    nodes[0].step(held(8, 0, end));
    nodes[0].step(held(9, 0, end));
    for _ in 0..3 {
        for i in 0..2 {
            let q = super::route::drain_routed(&mut nodes[i], &mut routed);
            routed.extend(super::route::deliver_routed(&mut nodes[..2], q));
        }
    }
    for node in &nodes[..2] {
        assert!(node.replica().journal().held.is_some());
        assert_eq!(node.acceptor().first_slot(), end, "the peers dropped");
    }
    assert_eq!(nodes[2].hard_state().chosen_index, None, "the laggard");
    // The laggard reconnects: the leader's beats make it ask, and the
    // answer below the floor is a jump.
    let mut jumped = false;
    for _ in 0..(4 * crate::node::HEARTBEAT_TICKS) {
        for i in 0..nodes.len() {
            nodes[i].tick();
            let mut queue = super::route::drain_routed(&mut nodes[i], &mut routed);
            while let Some((to, message)) = queue.pop() {
                jumped |= to == NodeId(2)
                    && matches!(message, Message::TrimmedTo { point, .. } if point == end);
                let Some(n) = nodes.iter_mut().find(|n| n.config().id == to) else {
                    continue;
                };
                n.step(message);
                queue.extend(super::route::drain_routed(n, &mut routed));
            }
        }
    }
    assert!(jumped, "the laggard asked below the floor and got a jump");
    let leader = nodes[0].replica().journal();
    assert_eq!(nodes[2].replica().journal(), leader);
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        nodes[0].hard_state().chosen_index
    );
    assert_eq!(nodes[2].acceptor().first_slot(), end, "the floor jumped");
    // The laggard heard no report: its tally holds nothing, and as a
    // leader it would propose from past the `Hold` its fold applied.
    assert_eq!(nodes[2].held_segments().count(), 0);
    assert_eq!(nodes[2].known_held(), leader.held.map(|h| h.segment));
    assert_eq!(nodes[2].known_held(), Some(SegmentId::FIRST));
}

/// Drain the reads of the heals of `n`, step each at its matchmaker, and
/// return the answers.
fn read_at(n: &mut ColocatedNode, mms: &mut [Matchmaker]) -> Vec<crate::matchmaker::HealReply> {
    let (q, reads) = drain_with(n, |ready| ready.heal_reads().to_vec());
    assert_eq!(q, Vec::new(), "a read of the heals sends no peer message");
    let mut replies = Vec::new();
    for (id, request) in reads {
        let mm = &mut mms[usize::try_from(id.0).expect("matchmaker index")];
        mm.step_heal(request);
        let batch = mm.ready();
        replies.extend(batch.heal_replies().iter().cloned());
        batch.advance();
    }
    replies
}

/// A leader whose tally holds the first segment (replicas 8 and 9, one
/// write in it) and whose `Hold` of it is chosen. Returns the end of the
/// segment.
fn held_first(first: &ReplicaSet) -> ([ColocatedNode; 3], Vec<Matchmaker>, Slot) {
    let (mut nodes, mut mms) = super::route::cluster_with_first(Some(first), 3);
    let q = super::route::matchmade(&mut nodes, 0, &mut mms);
    deliver_all(&mut nodes, q);
    // Nothing is sealed: the leader reads nothing, and no fold noted a
    // sealed segment.
    nodes[0].read_heals();
    assert_eq!(read_at(&mut nodes[0], &mut mms), []);
    assert!(nodes[0].sealed_segment(SegmentId::FIRST).is_none());
    // One write, so that no `Truncate` has released the segment.
    let mut routed = Vec::new();
    own_and_write(&mut nodes, &mut routed);
    let RollResult::Accepted { slot, .. } = nodes[0].roll(None) else {
        panic!("the leader admits a roll");
    };
    for _ in 0..3 {
        for i in 0..nodes.len() {
            let q = super::route::drain_routed(&mut nodes[i], &mut routed);
            routed.extend(super::route::deliver_routed(&mut nodes, q));
        }
    }
    nodes[0].resend_segment_publishes();
    let requests = drain_publishes(&mut nodes[0]);
    for ack in publish(&mut mms, &requests) {
        let _ = nodes[0].on_segment_ack(&ack);
    }
    let end = Slot(slot.0 + 1);
    // Every fold noted the sealed segment, with the set that keeps it: the
    // set that the first heal changes.
    for node in &nodes {
        let sealed = node
            .sealed_segment(SegmentId::FIRST)
            .expect("the fold sealed the first segment");
        assert_eq!((sealed.start, sealed.end), (Slot(0), end));
        assert_eq!(sealed.replicas.as_ref(), Some(first));
    }
    nodes[0].step(held(8, 0, end));
    nodes[0].step(held(9, 0, end));
    assert_eq!(nodes[0].held_at(SegmentId::FIRST), Some(0));
    // The `Hold` of the held segment is chosen.
    for _ in 0..3 {
        for i in 0..nodes.len() {
            let q = super::route::drain_routed(&mut nodes[i], &mut routed);
            routed.extend(super::route::deliver_routed(&mut nodes, q));
        }
    }
    assert!(nodes[0].replica().journal().held.is_some());
    (nodes, mms, end)
}

/// The leader reads the heals from the chain on each beat (R8, the rule
/// `beat` of `specs/tla/heal-learn/`): it learns a heal it did not run, and
/// its tally judges the held segment again over the healed set. The segment
/// stays held, its `Hold` stands, and it is held in force again once `F + 1`
/// members of the healed set report it; the member that the heal removed
/// counts no more (`specs/tla/held-reseat/`).
#[test]
fn the_leader_learns_a_heal_from_the_chain_and_judges_the_segment_again() {
    use crate::journal::{Heal, HealNumber};
    use crate::matchmaker::{HealReply, HealRequest};
    let first = ReplicaSet::new([NodeId(8), NodeId(9)]);
    let (mut nodes, mut mms, end) = held_first(&first);
    // The chain holds no heal yet: the read changes nothing.
    nodes[0].read_heals();
    for reply in read_at(&mut nodes[0], &mut mms) {
        assert_eq!(nodes[0].on_heal_reply(&reply), []);
    }
    // A follower reads nothing.
    nodes[1].read_heals();
    assert_eq!(read_at(&mut nodes[1], &mut mms), []);
    // Another node saw heal 1 chosen (9 out, 7 in) and published it to a
    // majority.
    let heal = Heal {
        base: first.clone(),
        replicas: ReplicaSet::new([NodeId(7), NodeId(8)]),
    };
    for mm in &mut mms[..2] {
        mm.step_heal(HealRequest::Publish {
            from: NodeId(2),
            generation: crate::membership::MatchmakerGeneration(0),
            segment: SegmentId::FIRST,
            start: Slot(0),
            end,
            heals: [(HealNumber::FIRST, heal.clone())].into_iter().collect(),
        });
        mm.ready().advance();
    }
    nodes[0].read_heals();
    let replies = read_at(&mut nodes[0], &mut mms);
    assert_eq!(replies.len(), 3, "one read for each matchmaker");
    // An answer from outside the believed set, and another heal reply,
    // change nothing.
    let HealReply::Heals { .. } = &replies[0] else {
        panic!("a read is answered with the heals");
    };
    let mut foreign = replies[0].clone();
    if let HealReply::Heals { matchmaker, .. } = &mut foreign {
        *matchmaker = MatchmakerId(9);
    }
    assert_eq!(nodes[0].on_heal_reply(&foreign), []);
    let published = HealReply::Published {
        matchmaker: MatchmakerId(0),
        generation: crate::membership::MatchmakerGeneration(0),
        segment: SegmentId::FIRST,
        last: Some(HealNumber::FIRST),
    };
    assert_eq!(nodes[0].on_heal_reply(&published), []);
    assert_eq!(nodes[0].held_at(SegmentId::FIRST), Some(0));
    let moved: Vec<SegmentId> = replies
        .iter()
        .flat_map(|reply| nodes[0].on_heal_reply(reply))
        .collect();
    assert_eq!(moved, [SegmentId::FIRST], "the heal is learned once");
    assert_eq!(
        nodes[0].held_segments().collect::<Vec<_>>(),
        [SegmentId::FIRST],
        "the segment stays held through the heal"
    );
    assert_eq!(
        nodes[0].held_at(SegmentId::FIRST),
        Some(0),
        "the healed set is not judged yet"
    );
    nodes[0].step(stamped(9, 0, end, 1));
    nodes[0].step(stamped(8, 0, end, 1));
    assert!(
        nodes[0].held_at(SegmentId::FIRST) == Some(0),
        "the removed member counts no more"
    );
    nodes[0].step(held(7, 0, end));
    assert!(
        nodes[0].held_at(SegmentId::FIRST) == Some(0),
        "a report stamped with the set before the heal counts no more"
    );
    nodes[0].step(stamped(7, 0, end, 1));
    assert_eq!(nodes[0].held_at(SegmentId::FIRST), Some(1));
    assert_eq!(nodes[1].held_at(SegmentId::FIRST), None);
    assert_eq!(
        nodes[0]
            .chosen_commands()
            .filter(|(_, c)| matches!(c, Command::Hold(_)))
            .count(),
        1,
        "a judgement again proposes no second Hold"
    );
    let (q, _) = drain_with(&mut nodes[0], |ready| ready.heal_reads().to_vec());
    assert!(
        q.iter().all(|(_, m)| !matches!(
            m,
            Message::Accept {
                command: Command::Hold(_),
                ..
            }
        )),
        "a judgement again proposes no second Hold"
    );
}

/// A plain deployment reads no heal and ignores every heal reply.
#[test]
fn a_plain_node_reads_no_heal() {
    let mut nodes: [ColocatedNode; 3] = cluster();
    nodes[0].campaign();
    nodes[0].read_heals();
    let (_, reads) = drain_with(&mut nodes[0], |ready| ready.heal_reads().to_vec());
    assert_eq!(reads, []);
    let reply = crate::matchmaker::HealReply::Heals {
        matchmaker: MatchmakerId(0),
        generation: crate::membership::MatchmakerGeneration(0),
        segment: SegmentId::FIRST,
        heals: std::collections::BTreeMap::new(),
        next: None,
    };
    assert_eq!(nodes[0].on_heal_reply(&reply), []);
    assert_eq!(nodes[0].held_at(SegmentId::FIRST), None);
}

/// A read refused by a member that serves a later set teaches that set,
/// and the next read asks it whole; a refusal from outside the believed
/// set changes nothing.
#[test]
fn a_refused_read_of_the_heals_teaches_the_later_set() {
    use crate::matchmaker::HealReply;
    use crate::membership::{MatchmakerGeneration, MatchmakerSet};
    let first = ReplicaSet::new([NodeId(8), NodeId(9)]);
    let (mut nodes, _mms, _) = held_first(&first);
    let successor = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    let refusal = |matchmaker| HealReply::Refused {
        matchmaker: MatchmakerId(matchmaker),
        generation: MatchmakerGeneration(0),
        segment: SegmentId::FIRST,
        newer: Some(successor.clone()),
    };
    assert_eq!(nodes[0].on_heal_reply(&refusal(9)), []);
    assert_eq!(
        nodes[0].deployment_matchmakers().generation,
        MatchmakerGeneration(0)
    );
    assert_eq!(nodes[0].on_heal_reply(&refusal(2)), []);
    assert_eq!(
        nodes[0].deployment_matchmakers().generation,
        MatchmakerGeneration(1)
    );
    let (_, _) = drain_with(&mut nodes[0], |ready| ready.heal_reads().to_vec());
    nodes[0].read_heals();
    let (_, reads) = drain_with(&mut nodes[0], |ready| ready.heal_reads().to_vec());
    assert_eq!(reads.len(), 3, "the new set is asked whole");
    assert!(
        reads
            .iter()
            .all(|(_, r)| r.generation() == MatchmakerGeneration(1)),
        "a read names the taught generation"
    );
}
