//! The replicas' watermark reports, the leader's floor point and the
//! acceptor floor it raises (`node/watermark.rs`,
//! `301b57d:specs/tla/replica-watermark/`).

use super::*;
use crate::contract::write::{AcceptorWrite, MustSync};
use crate::membership::{MAX_ROLE_COUNT, ReplicaId};

/// One batch of `n`: what it sends and what it writes.
fn batch(n: &mut ColocatedNode) -> (Vec<(NodeId, Message)>, Vec<WriteOp>) {
    drain_with(n, |ready| ready.writes().to_vec())
}

/// The floor point that the beats of `msgs` carry.
fn beat_floors(msgs: &[(NodeId, Message)]) -> Vec<Slot> {
    msgs.iter()
        .filter_map(|(_, m)| match m {
            Message::Heartbeat { floor, .. } => Some(*floor),
            _ => None,
        })
        .collect()
}

/// A leader of a cluster of three with two slots chosen on every node.
fn two_chosen() -> [ColocatedNode; 3] {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    for seq in 1..=2 {
        let _ = nodes[0].propose_entry(entry(1, seq, 10));
        pump(&mut nodes, 0);
    }
    for node in &nodes {
        assert_eq!(node.replica().first_unchosen(), Slot(2));
    }
    nodes
}

/// A beat whose floor point is `floor`.
fn beat_with_floor(from: u64, b: Ballot, floor: Slot) -> Message {
    let mut beat = beat(from, b);
    if let Message::Heartbeat { floor: carried, .. } = &mut beat {
        *carried = floor;
    }
    beat
}

#[test]
fn a_follower_reports_its_watermark_on_the_ack_after_a_sync() {
    let mut nodes = two_chosen();
    let leading = nodes[0].ballot();
    nodes[1].step(beat(0, leading));
    let (msgs, writes) = batch(&mut nodes[1]);
    let report: Vec<Slot> = msgs
        .iter()
        .filter_map(|(to, m)| match m {
            Message::HeartbeatAck {
                chosen_watermark, ..
            } if *to == NodeId(0) => Some(*chosen_watermark),
            _ => None,
        })
        .collect();
    assert_eq!(report, vec![Slot(2)], "the ack names the watermark");
    assert!(
        writes.contains(&WriteOp::Report(Slot(2))),
        "the report is in the batch: {writes:?}"
    );
    assert_eq!(
        MustSync::for_batch(&writes),
        MustSync::Sync,
        "the report is synced before it leaves"
    );
    // The same watermark again needs no second sync.
    nodes[1].step(beat(0, leading));
    let (_, writes) = batch(&mut nodes[1]);
    assert!(
        !writes.iter().any(|w| matches!(w, WriteOp::Report(_))),
        "a report that did not rise writes nothing: {writes:?}"
    );
}

#[test]
fn the_leader_carries_the_floor_point_of_f_plus_one_members() {
    let mut nodes = two_chosen();
    // Only the leader's own report: one of the two it waits for (f = 1).
    nodes[0].tick();
    let (msgs, _) = batch(&mut nodes[0]);
    assert!(beat_floors(&msgs).iter().all(|f| *f == Slot(0)));
    // Node 1's ack names its watermark: two members reported slot 2.
    nodes[0].step(Message::HeartbeatAck {
        disk: None,
        from: NodeId(1),
        ballot: nodes[0].ballot(),
        floor: None,
        watermark: None,
        chosen_watermark: Slot(2),
        beat: 0,
    });
    let _ = drain(&mut nodes[0]);
    nodes[0].tick();
    let (msgs, writes) = batch(&mut nodes[0]);
    let floors = beat_floors(&msgs);
    assert!(!floors.is_empty() && floors.iter().all(|f| *f == Slot(2)));
    assert!(
        writes.contains(&WriteOp::AcceptorFloor(Slot(2))),
        "the leader's own acceptor takes its point: {writes:?}"
    );
    assert_eq!(nodes[0].acceptor().first_slot(), Slot(2));
    assert!(nodes[0].acceptor().record(Slot(1)).is_none());
    // A follower takes the point from the beat and drops its votes below.
    deliver_filtered(&mut nodes, msgs, |to, _| to == NodeId(2));
    assert_eq!(nodes[2].acceptor().first_slot(), Slot(2));
    assert!(nodes[2].acceptor().record(Slot(0)).is_none());
    // The learned log keeps every slot: the replica's floor is the fold's.
    assert_eq!(nodes[2].learned.floor(), Slot(0));
    assert!(nodes[2].chosen_at(Slot(0)).is_some());
}

/// One learner is not `f + 1`: a node that compacts its own log, or jumps to
/// a trim point, keeps its votes, and a campaign still reads them. Were they
/// dropped, a damaged sealed state on this node would leave no copy of the
/// slots.
#[test]
fn a_compaction_of_one_learner_drops_no_vote() {
    let mut nodes = two_chosen();
    nodes[0].compact(Slot(1));
    let (_, writes) = batch(&mut nodes[0]);
    assert_eq!(nodes[0].learned_floor(), Slot(2), "the learner compacted");
    assert_eq!(nodes[0].acceptor().first_slot(), Slot(0));
    assert!(
        !writes
            .iter()
            .any(|w| matches!(w, WriteOp::AcceptorFloor(_))),
        "no floor point, no acceptor floor: {writes:?}"
    );
    // A candidate that asks from slot 0 reads both votes; no `Nack` teaches
    // it a floor that one learner holds.
    campaign(&mut nodes[2]);
    let asked = drain(&mut nodes[2]);
    for (_, prepare) in asked.into_iter().filter(|(to, _)| *to == NodeId(0)) {
        nodes[0].step(prepare);
    }
    let answers = drain(&mut nodes[0]);
    let reported: Vec<Slot> = answers
        .iter()
        .find_map(|(_, m)| match m {
            Message::Promise { accepted, .. } => Some(accepted.keys().copied().collect()),
            _ => None,
        })
        .expect("the node that compacted promises");
    assert_eq!(reported, vec![Slot(0), Slot(1)]);
    // The jump of a learner that lagged drops no vote either.
    let _ = nodes[1].catch_up_request(Slot(2));
    nodes[1].step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(5),
        state: crate::journal::JournalState::default(),
        start: None,
        next: None,
    });
    assert_eq!(nodes[1].learned_floor(), Slot(5), "the learner jumped");
    assert_eq!(nodes[1].acceptor().first_slot(), Slot(0));
    assert!(nodes[1].acceptor().record(Slot(1)).is_some());
}

#[test]
fn a_report_of_a_node_outside_the_configuration_moves_no_point() {
    let mut nodes = two_chosen();
    nodes[0].step(Message::HeartbeatAck {
        disk: None,
        from: NodeId(9),
        ballot: nodes[0].ballot(),
        floor: None,
        watermark: None,
        chosen_watermark: Slot(2),
        beat: 0,
    });
    let _ = drain(&mut nodes[0]);
    nodes[0].tick();
    let (msgs, _) = batch(&mut nodes[0]);
    assert!(beat_floors(&msgs).iter().all(|f| *f == Slot(0)));
    assert_eq!(nodes[0].acceptor().first_slot(), Slot(0));
}

/// A plain deployment has no replica tier: a `ChosenWatermark` from an
/// address outside the pool is no report.
#[test]
fn a_replica_report_on_a_plain_deployment_is_ignored() {
    let mut nodes = two_chosen();
    nodes[0].step(Message::ChosenWatermark {
        from: NodeId(100),
        replica: ReplicaId(0),
        ballot: nodes[0].ballot(),
        beat: 1,
        watermark: Slot(2),
    });
    let ballot = nodes[0].ballot();
    assert_eq!(nodes[0].reports.of_tier(ballot, [ReplicaId(0)]), Vec::new());
}

/// A replica report is heard for a rank under the tier cap only.
#[test]
fn a_replica_report_above_the_tier_cap_is_ignored() {
    let mut storage = MemStorage::for_node(0, &[0]);
    storage.config.replica_count = 2;
    let mut leader = ColocatedNode::new(&storage, Limits::DEFAULT);
    campaign(&mut leader);
    assert!(leader.is_leader());
    let ballot = leader.ballot();
    let last = u64::try_from(MAX_ROLE_COUNT).expect("the cap fits a u64");
    for id in [last - 1, last] {
        leader.step(Message::ChosenWatermark {
            from: NodeId(100),
            replica: ReplicaId(id),
            ballot,
            beat: 1,
            watermark: Slot(2),
        });
    }
    let heard = |id| leader.reports.of_tier(ballot, [ReplicaId(id)]);
    assert_eq!(heard(last - 1), vec![Slot(2)]);
    assert_eq!(heard(last), Vec::new());
}

#[test]
fn a_floor_point_at_any_ballot_raises_the_acceptor_floor_once() {
    let mut n = node(2, &[0, 1, 2]);
    // A stale beat below the promise still carries a fact.
    n.step(prepare(1, ballot(5, 1)));
    let _ = drain(&mut n);
    n.step(beat_with_floor(0, ballot(1, 0), Slot(4)));
    let (_, writes) = batch(&mut n);
    assert_eq!(writes, vec![WriteOp::AcceptorFloor(Slot(4))]);
    assert_eq!(n.acceptor().first_slot(), Slot(4));
    assert!(n.proposer().next_slot() >= Slot(4));
    // A lower point moves nothing; a stranger's point is ignored.
    n.step(beat_with_floor(0, ballot(1, 0), Slot(3)));
    n.step(beat_with_floor(9, ballot(1, 9), Slot(8)));
    let (_, writes) = batch(&mut n);
    assert!(writes.is_empty(), "{writes:?}");
    assert_eq!(n.acceptor().first_slot(), Slot(4));
}

#[test]
fn a_campaign_asks_from_an_acceptor_floor_above_its_prefix() {
    let mut n = node(2, &[0, 1, 2]);
    n.step(beat_with_floor(0, ballot(1, 0), Slot(4)));
    let _ = drain(&mut n);
    assert_eq!(n.replica().first_unchosen(), Slot(0));
    campaign(&mut n);
    let msgs = drain(&mut n);
    let froms: Vec<Slot> = msgs
        .iter()
        .filter_map(|(_, m)| match m {
            Message::Prepare { from_slot, .. } => Some(*from_slot),
            _ => None,
        })
        .collect();
    assert!(
        !froms.is_empty() && froms.iter().all(|f| *f == Slot(4)),
        "{froms:?}"
    );
}

#[test]
fn a_slot_below_the_acceptor_floor_is_learned_with_no_vote() {
    let mut n = node(2, &[0, 1, 2]);
    n.step(beat_with_floor(0, ballot(1, 0), Slot(4)));
    let _ = drain(&mut n);
    n.step(commit(0, ballot(1, 0), 1, ucmd(1, 1, 7)));
    let writes = drain_writes(&mut n);
    assert!(
        n.chosen_at(Slot(1)).is_some(),
        "the replica learns the slot"
    );
    assert!(
        !writes.iter().any(|w| matches!(w, WriteOp::Acceptor(_))),
        "the acceptor writes no vote below its floor: {writes:?}"
    );
    assert!(n.acceptor().record(Slot(1)).is_none());
}

#[test]
fn a_node_learns_a_page_from_a_replica_of_the_tier_only() {
    let mut storage = MemStorage::for_node(2, &[0, 1, 2]);
    storage.config.replica_count = 2;
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    let page = || Message::CatchUpResponse {
        from: NodeId(10),
        entries: BTreeMap::from([(Slot(0), (ballot(1, 0), ucmd(1, 1, 7)))]),
        ends: Some(Slot(0)),
    };
    n.step(page());
    assert!(n.chosen_at(Slot(0)).is_some(), "a tier replica teaches");
    // With no tier, an id outside the pool teaches nothing.
    let mut plain = node(2, &[0, 1, 2]);
    plain.step(page());
    assert!(plain.chosen_at(Slot(0)).is_none());
}

#[test]
fn a_win_above_its_prefix_fills_no_slot_below_the_acceptor_floor() {
    let mut nodes = cluster::<3>();
    for n in &mut nodes[1..] {
        n.step(beat_with_floor(0, ballot(1, 0), Slot(4)));
        let _ = drain(n);
    }
    campaign(&mut nodes[2]);
    pump(&mut nodes, 2);
    assert!(nodes[2].is_leader(), "node 2 wins");
    assert!(
        nodes[2].proposer().next_slot() >= Slot(4),
        "the allocator starts at the acceptor floor, got {}",
        nodes[2].proposer().next_slot()
    );
    for n in &nodes {
        for slot in 0..4 {
            assert_eq!(chosen_at(n, slot), None, "no Noop fills slot {slot}");
        }
    }
}

/// Five members, and the stores of two members lost: the only two learners
/// of a chosen slot. Two reports of five give no floor point, so the votes
/// stay. A journal declares "keep a majority" of its nodes, so a simulation
/// may take two stores of five.
#[test]
fn a_chosen_slot_survives_the_loss_of_two_stores_of_five() {
    let mut nodes = cluster::<5>();
    make_leader(&mut nodes, 0);

    // Slot 0: nodes 0, 1 and 2 vote (a majority); only 0 and 1 learn it.
    // Nodes 3 and 4 are cut; the Commit to node 2 is lost.
    let _ = nodes[0].propose_entry(entry(1, 1, 10));
    let sent = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, sent, |to, msg| match to {
        NodeId(0 | 1) => true,
        NodeId(2) => matches!(msg, Message::Accept { .. }),
        _ => false,
    });
    assert!(chosen_at(&nodes[0], 0).is_some(), "the leader chose slot 0");
    assert!(chosen_at(&nodes[1], 0).is_some(), "node 1 learned slot 0");
    assert!(
        nodes[2].acceptor().record(Slot(0)).is_some(),
        "node 2 voted"
    );
    assert!(chosen_at(&nodes[2], 0).is_none(), "node 2 did not learn it");
    // Two beats: node 1 reports its watermark, and the next beat carries the
    // floor point to every member. Two reports are fewer than f + 1 = 3, so
    // it does not pass slot 0.
    for _ in 0..2 {
        nodes[0].tick();
        let beats = drain(&mut nodes[0]);
        deliver_filtered(&mut nodes, beats, |to, msg| match to {
            NodeId(0 | 1) => true,
            _ => matches!(msg, Message::Heartbeat { .. }),
        });
    }
    // The stores of nodes 0 and 1 are lost. Three of five stay: a majority.
    let survivors = &nodes[2..];
    let held: Vec<u64> = survivors
        .iter()
        .filter(|n| n.chosen_at(Slot(0)).is_some() || n.acceptor().record(Slot(0)).is_some())
        .map(|n| n.config().id.0)
        .collect();
    assert!(
        !held.is_empty(),
        "slot 0 was chosen and acknowledged, and no survivor holds a vote or \
         a learned record of it (acceptor floors: {:?})",
        survivors
            .iter()
            .map(|n| n.acceptor().first_slot())
            .collect::<Vec<_>>()
    );
}

/// The syncs of a cell of three that chooses one command on each of `writes`
/// beats, under `limits`: the batches of all nodes that hold no vote.
fn syncs_with_no_vote(limits: Limits, writes: u64) -> usize {
    let mut nodes: [ColocatedNode; 3] = std::array::from_fn(|i| {
        ColocatedNode::new(&MemStorage::for_node(i as u64, &[0, 1, 2]), limits)
    });
    make_leader(&mut nodes, 0);
    let mut syncs = 0;
    let mut run = |nodes: &mut [ColocatedNode; 3]| {
        let mut queue = vec![];
        loop {
            for node in nodes.iter_mut() {
                let (sent, batch) = batch(node);
                queue.extend(sent);
                let vote = |w: &WriteOp| {
                    matches!(w, WriteOp::Acceptor(AcceptorWrite::AppendAccepted { .. }))
                };
                if MustSync::for_batch(&batch) == MustSync::Sync && !batch.iter().any(vote) {
                    syncs += 1;
                }
            }
            if queue.is_empty() {
                return;
            }
            for (to, message) in queue.drain(..) {
                node_at(nodes, to).step(message);
            }
        }
    };
    for seq in 1..=writes {
        let _ = nodes[0].propose_entry(entry(1, seq, 10));
        run(&mut nodes);
        nodes[0].tick();
        run(&mut nodes);
    }
    for node in &nodes {
        assert_eq!(node.replica().first_unchosen(), Slot(writes));
        assert!(node.acceptor().first_slot() > Slot(0), "the floor rises");
    }
    syncs
}

/// The reports and the floor of a steady journal cost a few syncs for many
/// writes. The control reports on each beat, and pays them for each write
/// (#2302 (a cell on slow disks)).
#[test]
fn few_reports_cost_few_syncs() {
    let limits = Limits {
        report_beats: 20,
        ..Limits::DEFAULT
    };
    // Three nodes, one sync each on the beats 20 and 40 (and 60 at most).
    let few = syncs_with_no_vote(limits, 60);
    assert!(few <= 9, "{few} syncs");
    let each = syncs_with_no_vote(Limits::DEFAULT, 60);
    assert!(each >= 3 * 59, "{each} syncs on each beat");
}

/// Records leave the memory only below the report and the floor, so a memory
/// past its limit brings both on the next beats, and then goes down.
#[test]
fn a_full_memory_waits_for_no_reporting_beat() {
    let limits = Limits {
        report_beats: u64::MAX,
        window_bytes: 0,
        ..Limits::DEFAULT
    };
    let mut nodes: [ColocatedNode; 3] = std::array::from_fn(|i| {
        ColocatedNode::new(&MemStorage::for_node(i as u64, &[0, 1, 2]), limits)
    });
    make_leader(&mut nodes, 0);
    let _ = nodes[0].propose_entry(entry(1, 1, 10));
    pump(&mut nodes, 0);
    assert!(nodes.iter().all(|n| n.learned.footprint() > 0));
    // The first beat brings the reports, the second one the floor.
    for _ in 0..2 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    for node in &nodes {
        assert_eq!(node.acceptor().first_slot(), Slot(1));
        assert_eq!(node.learned.footprint(), 0);
    }
}

/// A memory at its limit whose old records are all below the marks waits for no
/// mark: the next durable batch lets them go (#2302 (a cell on slow disks)).
#[test]
fn a_full_memory_that_can_shrink_brings_no_report() {
    let mut nodes: [ColocatedNode; 3] = std::array::from_fn(|i| {
        ColocatedNode::new(&MemStorage::for_node(i as u64, &[0, 1, 2]), Limits::DEFAULT)
    });
    make_leader(&mut nodes, 0);
    for seq in 1..=3 {
        let _ = nodes[0].propose_entry(entry(1, seq, 10));
        pump(&mut nodes, 0);
        for _ in 0..2 {
            nodes[0].tick();
            pump(&mut nodes, 0);
        }
    }
    let node = &mut nodes[1];
    assert_eq!(node.durable_mark(), Slot(3));
    // The memory is at its limit, and one more record comes before the beat.
    node.limits.window_bytes = node.learned.footprint();
    node.limits.report_beats = u64::MAX;
    let _ = nodes[0].propose_entry(entry(1, 4, 10));
    pump(&mut nodes, 0);
    assert!(nodes[1].learned.footprint() <= nodes[1].limits.window_bytes);
    nodes[1].limits.window_bytes = nodes[1].learned.footprint() - 1;
    assert!(!nodes[1].marks_wait(None, None), "slot 1 can leave");
    // Only slot 3 stays, and a memory that holds just that is not full.
    let (_, last) = nodes[1].learned_record(Slot(3)).expect("a held slot");
    let last = last.footprint();
    nodes[1].limits.window_bytes = last;
    assert!(!nodes[1].marks_wait(None, None), "slot 3 fits");
    nodes[1].limits.window_bytes = last - 1;
    assert!(nodes[1].marks_wait(None, None), "slot 3 needs both marks");
}

/// Between two reports a learner repeats its last synced one, and a page of
/// slots that waits brings the next one early.
#[test]
fn a_learner_repeats_its_report_until_a_page_waits() {
    let limits = Limits {
        report_beats: u64::MAX,
        promise_page: 2,
        ..Limits::DEFAULT
    };
    let mut nodes: [ColocatedNode; 3] = std::array::from_fn(|i| {
        ColocatedNode::new(&MemStorage::for_node(i as u64, &[0, 1, 2]), limits)
    });
    make_leader(&mut nodes, 0);
    let report = |nodes: &mut [ColocatedNode; 3], seq| {
        let _ = nodes[0].propose_entry(entry(1, seq, 10));
        pump(nodes, 0);
        let leading = nodes[0].ballot();
        let mut beat = beat(0, leading);
        if let Message::Heartbeat { beat: number, .. } = &mut beat {
            *number = seq;
        }
        nodes[1].step(beat);
        let (sent, writes) = batch(&mut nodes[1]);
        let synced = writes.iter().any(|w| matches!(w, WriteOp::Report(_)));
        let said = sent.iter().find_map(|(_, m)| match m {
            Message::HeartbeatAck {
                chosen_watermark, ..
            } => Some(*chosen_watermark),
            _ => None,
        });
        (said.expect("the node acks the beat"), synced)
    };
    assert_eq!(report(&mut nodes, 1), (Slot(0), false), "one slot waits");
    assert_eq!(report(&mut nodes, 2), (Slot(2), true), "a page waits");
    assert_eq!(report(&mut nodes, 3), (Slot(2), false), "it repeats");
}

/// A report waits for the sync of every learned record below it, so the beat of a win
/// brings none: the followers hear their new leader first. The next beat reports.
#[test]
fn the_beat_of_a_win_waits_for_no_learned_record() {
    let mut nodes = two_chosen();
    let node = &mut nodes[1];
    campaign(node);
    let _ = drain(node);
    node.step(promise(2, node.ballot()));
    assert!(node.is_leader());
    let reports = |writes: &[WriteOp]| writes.iter().any(|op| matches!(op, WriteOp::Report(_)));
    let (msgs, writes) = batch(node);
    assert_eq!(beat_floors(&msgs), [Slot(0); 2]);
    assert!(!reports(&writes), "{writes:?}");
    node.tick();
    assert!(reports(&batch(node).1), "the second beat reports");
}
