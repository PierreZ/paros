//! Stage 8 (CTRL) protocol-aware recovery: the Promise tri-state, the
//! blocked-slot wait/resolve machinery, in-place repair, the application
//! repair pump, and the §5.1.1 mixed-epoch named regression.

use super::*;
use crate::contract::write::AcceptorWrite;

/// Keep every message except the ones that would let slot 3's round complete
/// beyond the intended holders: the proposer's `Accepted` acks, every
/// `Commit`, and (when `isolate_node2`) the `Accept` to node 2.
fn keep_slot3_undecided(to: NodeId, m: &Message, isolate_node2: bool) -> bool {
    match m {
        Message::Commit { .. } => false,
        Message::Accepted { .. } => to != NodeId(0),
        Message::Accept { .. } => !(isolate_node2 && to == NodeId(2)),
        _ => true,
    }
}

/// Build a 3-node cluster with slots 0..=2 chosen everywhere, then reboot
/// `victim` with the votes and learned records in `rotted` classified faulty (value
/// lost, identity kept).
fn rebooted_with_rot(rotted: &[u64]) -> ColocatedNode {
    let nodes = cluster_with_three_chosen();
    let mut storage = MemStorage::from_node(&nodes[1]);
    for &slot in rotted {
        // Both copies of the slot rot: a readable learned record heals the
        // vote at boot.
        storage.rot(Slot(slot));
        storage.rot_learned(Slot(slot));
    }
    ColocatedNode::new(&storage, Limits::DEFAULT)
}

#[test]
fn boot_loads_faulty_entries_disjoint_from_the_log() {
    let n = rebooted_with_rot(&[1]);
    assert_eq!(n.acceptor().faulty().len(), 1);
    let (&slot, _ballot) = n
        .acceptor()
        .faulty()
        .iter()
        .next()
        .expect("one faulty entry");
    assert_eq!(slot, Slot(1));
    assert!(!n.acceptor().records().contains_key(&Slot(1)));
    // The rotted slot was chosen: the durable prefix is untouched.
    assert_eq!(n.hard_state().chosen_index, Some(Slot(2)));
}

/// R2: a rotted copy is reported as `faulty(ballot)` in the Promise — never as
/// "nothing accepted here", and never as a readable record.
#[test]
fn promise_reports_faulty_tristate_never_none() {
    let mut n = rebooted_with_rot(&[1]);
    // An unchosen accepted slot above the prefix, rotted, must be reported.
    // Rot slot 1 (chosen) is below a fresh candidate's from_slot; craft a
    // prepare from slot 0 to cover the whole log instead.
    n.step(prepare(2, ballot(9, 2)));
    let msgs = drain(&mut n);
    let promise = msgs
        .iter()
        .find_map(|(to, m)| match m {
            Message::Promise {
                accepted, faulty, ..
            } if *to == NodeId(2) => Some((accepted.clone(), faulty.clone())),
            _ => None,
        })
        .expect("a promise was sent");
    let (accepted, faulty) = promise;
    assert!(!accepted.contains_key(&Slot(1)), "faulty is never `have`");
    assert!(
        faulty.contains_key(&Slot(1)),
        "faulty is reported, not `none`"
    );
    assert!(accepted.contains_key(&Slot(0)));
    assert!(accepted.contains_key(&Slot(2)));
}

/// A leader's `Accept` over a faulty slot repairs it in place (fill, never
/// delete), and the repair is counted for the audit.
#[test]
fn accept_repairs_a_faulty_slot_in_place() {
    // Rot an *unchosen* accepted slot: reboot a follower that accepted slot 3
    // but never learned it chosen.
    let mut nodes = cluster_with_three_chosen();
    let _ = nodes[0].propose_entry(entry(1, 4, 40));
    let q = drain(&mut nodes[0]);
    // Deliver the Accept to node 1 but drop its ack and the commit, so node 1
    // holds an accepted-but-unchosen record at slot 3.
    deliver_filtered(&mut nodes, q, |to, m| keep_slot3_undecided(to, m, false));
    assert!(nodes[1].acceptor().records().contains_key(&Slot(3)));
    let mut storage = MemStorage::from_node(&nodes[1]);
    storage.rot(Slot(3));
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(n.acceptor().faulty().len(), 1);

    // The leader re-sends its pending Accept: the fresh record replaces the
    // lost one.
    n.step(accept(0, nodes[0].ballot(), 3, ucmd(1, 4, 40)));
    assert!(
        n.acceptor().faulty().is_empty(),
        "the faulty entry was repaired"
    );
    assert!(n.acceptor().records().contains_key(&Slot(3)));
    let repaired = n.counters().repair.repaired;
    assert_eq!(repaired, 1);
}

/// R3 Case 2 at the election itself: with the faulty reporter excluded, a full
/// Q1 of `none` still fills the slot with a `Noop` (uncommitted faulty items
/// are decided as early as possible).
#[test]
fn full_none_quorum_noop_fills_over_an_excluded_faulty_reporter() {
    // Node 1 holds a faulty record at slot 3 (accepted from a deposed leader,
    // never chosen anywhere); nodes 0 and 2 have nothing at slot 3.
    let mut nodes = cluster_with_three_chosen();
    let _ = nodes[0].propose_entry(entry(1, 4, 40));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, m| keep_slot3_undecided(to, m, true));
    let mut storage = MemStorage::from_node(&nodes[1]);
    storage.rot(Slot(3));
    nodes[1] = ColocatedNode::new(&storage, Limits::DEFAULT);
    // Node 0 must forget its own copy of slot 3 (it proposed it), so the
    // quorum genuinely reports none: rebuild node 0 from a log without it.
    let mut s0 = MemStorage::from_node(&nodes[0]);
    s0.accepted.remove(&Slot(3));
    nodes[0] = ColocatedNode::new(&s0, Limits::DEFAULT);

    // Node 2 campaigns: Q1 = {0, 2} reports none at slot 3; node 1 reports
    // faulty. {0, 2} is a full quorum of none — the slot is decided Noop even
    // before node 1's report could block anything.
    make_leader(&mut nodes, 2);
    // Let the accept/commit rounds finish.
    pump(&mut nodes, 2);
    assert_eq!(
        nodes[2].chosen_at(Slot(3)),
        Some(&Command::Noop),
        "the faulty-but-uncommitted slot was decided as a no-op"
    );
    // The repaired follower's copy was overwritten by the decided Noop.
    assert!(nodes[1].acceptor().faulty().is_empty());
}

/// R3 Case 3 → Case 1: a slot whose only clean copy sits on a node outside the
/// winning quorum stays **blocked** (no no-op fill!) until the straggler's late
/// Promise resolves it with the real value.
#[test]
fn blocked_slot_waits_then_resolves_case1_from_a_straggler() {
    let mut nodes = cluster_with_three_chosen();
    let _ = nodes[0].propose_entry(entry(1, 4, 40));
    let q = drain(&mut nodes[0]);
    // Only node 1 accepts slot 3; the round never completes.
    deliver_filtered(&mut nodes, q, |to, m| keep_slot3_undecided(to, m, true));
    // Node 0 reboots with its own copy of slot 3 rotted (it was the proposer's
    // self-accept), so the identity survives but the value is lost.
    let mut s0 = MemStorage::from_node(&nodes[0]);
    s0.rot(Slot(3));
    nodes[0] = ColocatedNode::new(&s0, Limits::DEFAULT);

    // Node 0 campaigns; node 2 answers (none at slot 3), node 1's promise is
    // withheld. Tally at slot 3: self faulty(b), node 2 none — one qualifying
    // answer short of a quorum that excludes the faulty reporter.
    campaign(&mut nodes[0]);
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _m| to != NodeId(1));
    assert!(nodes[0].is_leader(), "the campaign still wins");
    assert_eq!(
        nodes[0].counters().blocked_repairs,
        1,
        "slot 3 is blocked: wait"
    );
    assert!(
        !nodes[0].replica.is_chosen(Slot(3)),
        "a blocked slot is never no-op filled"
    );

    // The straggler answers the re-queried Prepare with have(b, 40): Case 1.
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    nodes[0].tick();
    pump(&mut nodes, 0);
    assert_eq!(nodes[0].counters().blocked_repairs, 0, "the probe closed");
    assert_eq!(
        chosen_at(&nodes[0], 3),
        Some(val(40)),
        "the straggler's clean copy was recovered, not overwritten"
    );
    let crate::node::RepairCounters { case1, case2, .. } = nodes[0].counters().repair;
    assert_eq!(case1, 1);
    assert_eq!(case2, 0);
}

/// R3 Case 3 → Case 2: a slot only the rebooted proposer ever accepted, and
/// lost, stays blocked until the straggler's late `none` makes a quorum of
/// `none` without the faulty reporter; the probe then decides it a `Noop`.
#[test]
fn blocked_slot_waits_then_resolves_case2_from_a_straggler() {
    let mut nodes = cluster_with_three_chosen();
    let _ = nodes[0].propose_entry(entry(1, 4, 40));
    let q = drain(&mut nodes[0]);
    // No `Accept` leaves: node 0's own record is the only copy of slot 3.
    deliver_filtered(&mut nodes, q, |_, m| {
        !matches!(m, Message::Accept { .. } | Message::Commit { .. })
    });
    let mut s0 = MemStorage::from_node(&nodes[0]);
    s0.rot(Slot(3));
    nodes[0] = ColocatedNode::new(&s0, Limits::DEFAULT);

    campaign(&mut nodes[0]);
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _m| to != NodeId(1));
    assert!(nodes[0].is_leader(), "the campaign still wins");
    assert_eq!(
        nodes[0].counters().blocked_repairs,
        1,
        "slot 3 is blocked: wait"
    );

    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    nodes[0].tick();
    pump(&mut nodes, 0);
    assert_eq!(nodes[0].counters().blocked_repairs, 0, "the probe closed");
    assert_eq!(
        nodes[0].chosen_at(Slot(3)),
        Some(&Command::Noop),
        "a quorum of none decides the slot a no-op"
    );
    let crate::node::RepairCounters { case1, case2, .. } = nodes[0].counters().repair;
    assert_eq!(case1, 0);
    assert_eq!(case2, 1);
}

/// CTRL §4.2: a leader that cannot finish recovery (the only holder of a
/// blocked slot's value stays unreachable) resigns after the recovery timeout
/// so another node can try.
#[test]
fn recovery_timeout_steps_the_leader_down() {
    let mut nodes = cluster_with_three_chosen();
    let _ = nodes[0].propose_entry(entry(1, 4, 40));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, m| keep_slot3_undecided(to, m, true));
    let mut s0 = MemStorage::from_node(&nodes[0]);
    s0.rot(Slot(3));
    nodes[0] = ColocatedNode::new(&s0, Limits::DEFAULT);
    campaign(&mut nodes[0]);
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _m| to != NodeId(1));
    assert!(nodes[0].is_leader());
    assert_eq!(nodes[0].counters().blocked_repairs, 1);

    // Nothing from node 1 ever arrives; node 2 keeps acking beats (so
    // `CheckQuorum` stays satisfied — the leader can reach a quorum, it just
    // cannot finish recovery), and the probe times out. A multi-tick election
    // timeout gives the ack round trips room inside each CheckQuorum window.
    nodes[0].set_election_timeout(5);
    for _ in 0..=5 * super::super::REPAIR_TIMEOUT_ELECTIONS {
        nodes[0].tick();
        let q = drain(&mut nodes[0]);
        deliver_filtered(&mut nodes, q, |to, _m| to != NodeId(1));
        if nodes[0].counters().repair.step_downs > 0 {
            break;
        }
    }
    let step_downs = nodes[0].counters().repair.step_downs;
    assert_eq!(step_downs, 1, "the recovery timeout fired");
    assert!(!nodes[0].is_leader(), "the blocked leader resigned");
}

/// A faulty record inside the *chosen* prefix is a hole in the journal
/// fold — the fold stops at it rather than judge anything past it (#204) —
/// and heals through ordinary commit-replay catch-up, pulled from the first
/// faulty slot on the tick.
#[test]
fn faulty_chosen_slot_heals_via_catchup() {
    let nodes = cluster_with_three_chosen();
    let mut storage = MemStorage::from_node(&nodes[1]);
    storage.rot_learned(Slot(1));
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    // The fold stops at the rotted slot: it is chosen, its value is not
    // here, and folding past it would judge slot 2 against the wrong state.
    assert_eq!(n.replica().fold_hole(), Some(Slot(1)));
    assert!(
        !n.replica().covers(Some(Slot(1))),
        "a read waits on the hole"
    );

    // The tick pull asks peers for the decided range from the faulty slot.
    n.set_election_timeout(NO_CHECK_QUORUM);
    n.tick();
    let msgs = drain(&mut n);
    assert!(
        msgs.iter().any(|(_, m)| matches!(
            m,
            Message::CatchUpRequest {
                from_slot: Slot(1),
                ..
            }
        )),
        "the repair pulls from the first faulty slot"
    );

    // A peer replays the decided range; the record heals.
    let mut entries = BTreeMap::new();
    for s in 1..=2u64 {
        let (b, c) = nodes[0]
            .learned()
            .records()
            .get(&Slot(s))
            .cloned()
            .expect("chosen");
        entries.insert(Slot(s), (b, c));
    }
    n.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries,
    });
    assert!(
        n.learned().faulty().is_empty(),
        "the faulty record was healed"
    );
    assert_eq!(n.replica().fold_hole(), None, "the fold runs to the end");
    assert_eq!(n.replica().folded(), Slot(3));
    assert_eq!(n.replica().journal(), nodes[0].replica().journal());
}

/// A candidate with a faulty record inside its chosen prefix heals it at
/// the win, from the promise quorum's report alone: the value was chosen,
/// so its Phase-2 quorum meets the promise quorum and the highest-ballot
/// report is the chosen value. No `Commit`, `Accept` or catch-up reaches the
/// candidate here, so only the heal of the win can fill the hole.
#[test]
fn a_fresh_leader_heals_a_faulty_chosen_slot_from_its_promises() {
    let mut nodes = cluster_with_three_chosen();
    let expected = nodes[0].replica().journal();
    let mut storage = MemStorage::from_node(&nodes[1]);
    storage.rot_learned(Slot(1));
    nodes[1] = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(nodes[1].replica().fold_hole(), Some(Slot(1)));
    assert_eq!(nodes[1].learned().faulty().len(), 1);

    campaign(&mut nodes[1]);
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |_, m| {
        matches!(m, Message::Prepare { .. } | Message::Promise { .. })
    });

    let n = &nodes[1];
    assert!(n.is_leader(), "node 1 won on a promise quorum");
    assert_eq!(
        chosen_at(n, 1),
        Some(val(20)),
        "slot 1 holds its chosen value"
    );
    assert_eq!(n.replica().fold_hole(), None, "the fold runs to the end");
    assert_eq!(n.replica().journal(), expected);
}

/// A faulty record inside the chosen prefix is a hole in the journal fold:
/// what it decided is unknown here until it heals, so every later slot's
/// outcome is too. The walk holds meanwhile — judging a later write against
/// a state that misses the hole would answer it differently here than
/// everywhere else — and resumes once the record heals.
#[test]
fn a_faulty_chosen_record_holds_the_walk_until_the_fold_heals() {
    let nodes = cluster_with_three_chosen();
    let mut storage = MemStorage::from_node(&nodes[1]);
    storage.rot_learned(Slot(1));
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    let _ = drain(&mut n);
    let record = |s: u64| {
        nodes[0]
            .learned()
            .records()
            .get(&Slot(s))
            .cloned()
            .expect("chosen")
    };
    let (ballot, original) = record(1);

    // Slot 3 is chosen above the hole.
    n.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries: BTreeMap::from([(Slot(3), (ballot, original.clone()))]),
    });
    assert!(n.replica().is_chosen(Slot(3)));
    assert_eq!(
        n.replica().chosen_index(),
        Some(Slot(2)),
        "the walk holds while the fold has a hole"
    );
    let (_, committed) = drain_with(&mut n, |r| r.committed().to_vec());
    assert!(committed.is_empty(), "nothing walked past the hole");

    // The record heals: the fold and then the walk resume.
    n.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries: BTreeMap::from([(Slot(1), record(1))]),
    });
    assert!(n.learned().faulty().is_empty(), "the record healed");
    assert_eq!(n.replica().chosen_index(), Some(Slot(3)));
    assert_eq!(n.replica().folded(), Slot(4));
    let (_, committed) = drain_with(&mut n, |r| {
        r.committed()
            .iter()
            .map(|c| (c.slot, c.command.clone()))
            .collect::<Vec<_>>()
    });
    assert_eq!(
        committed,
        vec![(Slot(3), original)],
        "the walk hands slot 3 on once the fold reaches it"
    );
}

/// Per-slot attribution on the serving side: a peer never serves catch-up past
/// its own faulty slot — silence, not a silently gapped replay.
#[test]
fn serve_catchup_stops_at_the_servers_own_faulty_hole() {
    let nodes = cluster_with_three_chosen();
    let mut storage = MemStorage::from_node(&nodes[1]);
    storage.rot_learned(Slot(1));
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    n.step(Message::CatchUpRequest {
        from: NodeId(2),
        from_slot: Slot(0),
    });
    let msgs = drain(&mut n);
    let served: Vec<Slot> = msgs
        .iter()
        .find_map(|(_, m)| match m {
            Message::CatchUpResponse { entries, .. } => {
                Some(entries.keys().copied().collect::<Vec<_>>())
            }
            _ => None,
        })
        .expect("slot 0 is served");
    assert_eq!(served, vec![Slot(0)], "the replay stops at the faulty hole");
}

/// A faulty record below a peer's trim point is healed by the jump: the
/// slot is chosen and trimmed cluster-wide, so the node drops its copy with
/// the prefix, and its chosen index — already past the point — stays.
#[test]
fn a_trim_point_jump_drops_a_faulty_record_below_it() {
    let nodes = cluster_with_three_chosen();
    let mut storage = MemStorage::from_node(&nodes[1]);
    storage.rot_learned(Slot(1));
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert!(!n.learned().faulty().is_empty());
    let chosen = n.hard_state().chosen_index;

    // A trim point is taken only as the answer to an open request: the node
    // asks from the first slot it misses, its rotted record.
    assert_eq!(
        n.catch_up_need(),
        Slot(1),
        "the node misses its rotted slot"
    );
    let _ = n.catch_up_request(n.catch_up_need());
    n.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(2),
        state: crate::journal::JournalState::default(),
    });
    assert!(
        n.learned().faulty().is_empty(),
        "the rotted copy went with the prefix"
    );
    assert_eq!(n.learned().floor(), Slot(2));
    assert_eq!(n.acceptor().first_slot(), Slot(2));
    assert_eq!(
        n.hard_state().chosen_index,
        chosen,
        "the chosen index stays"
    );
}

/// The CTRL §5.1.1 mixed-epoch state, restated for Multi-Paxos: three
/// different recovery decisions in one election. `S1:[a¹,·] S2:[b²,c³]
/// S3:[b²,·]` with `a` rotted on S1 and `b`,`c` rotted on S2. The new leader
/// (S2, faulty itself) must recover `b` from S3's clean copy (Case 1),
/// no-op-decide its own uncommitted `c` (Case 2), and overwrite S1's rotted
/// `a` with the decided `b` (leader-instructed discard through consensus).
#[test]
fn ctrl_5_1_1_mixed_epoch_three_decisions_in_one_election() {
    let a = ucmd(1, 1, 0xa);
    let b = ucmd(2, 1, 0xb);
    let c = ucmd(3, 1, 0xc);

    // A real disk's promise always dominates its accepted ballots (the accept
    // path raises the promise in the same flushed batch), and the boot
    // read-back re-asserts it — so each crafted storage carries a promise at
    // its highest accepted ballot.
    let mut s1 = MemStorage::for_node(0, &[0, 1, 2]);
    s1.hard_state.max_promised_ballot = ballot(1, 0);
    s1.accepted.insert(Slot(0), (ballot(1, 0), a));
    s1.rot(Slot(0));

    let mut s2 = MemStorage::for_node(1, &[0, 1, 2]);
    s2.hard_state.max_promised_ballot = ballot(3, 1);
    s2.accepted.insert(Slot(0), (ballot(2, 1), b.clone()));
    s2.accepted.insert(Slot(1), (ballot(3, 1), c));
    s2.rot(Slot(0));
    s2.rot(Slot(1));

    let mut s3 = MemStorage::for_node(2, &[0, 1, 2]);
    s3.hard_state.max_promised_ballot = ballot(2, 1);
    s3.accepted.insert(Slot(0), (ballot(2, 1), b.clone()));

    let mut nodes = [
        ColocatedNode::new(&s1, Limits::DEFAULT),
        ColocatedNode::new(&s2, Limits::DEFAULT),
        ColocatedNode::new(&s3, Limits::DEFAULT),
    ];
    // S2 — a leader with faulty entries may be elected.
    make_leader(&mut nodes, 1);
    pump(&mut nodes, 1);
    for _ in 0..3 {
        for n in &mut nodes {
            n.tick();
        }
        let q: Vec<_> = nodes.iter_mut().flat_map(drain).collect();
        deliver_all(&mut nodes, q);
    }

    // Decision 1: slot 0 recovered as `b` (S3's clean copy wins; the P2c
    // threshold rules out anything hidden above ballot 2).
    // Decision 3: S1's rotted `a` was overwritten by the decided `b`.
    for n in &nodes {
        assert_eq!(chosen_at(n, 0), Some(val(0xb)), "slot 0 decided b");
        assert!(n.acceptor().faulty().is_empty(), "every rotted copy healed");
    }
    // Decision 2: S2's own uncommitted `c` was discarded by deciding Noop —
    // S1 and S3 form a full Q1 of none at slot 1.
    for n in &nodes {
        assert_eq!(
            n.chosen_at(Slot(1)),
            Some(&Command::Noop),
            "slot 1 decided as a no-op"
        );
    }
    assert_eq!(nodes[1].counters().blocked_repairs, 0);
}

// ---- scrub repair (#362) ------------------------------------------------------

/// A scrub found a damaged copy of a slot the node holds. The node writes
/// the record it holds again, once, in its next batch. A store that applies
/// the batch boots with the record whole. The chosen prefix does not move.
#[test]
fn a_scrub_repair_writes_the_held_record_again() {
    let mut nodes = cluster_with_three_chosen();
    let n = &mut nodes[1];
    let (held_ballot, held) = n
        .acceptor()
        .record(Slot(1))
        .cloned()
        .expect("slot 1 is held");
    // The disk lost its copy of slot 1; the node still holds it in memory.
    let mut disk = MemStorage::from_node(n);
    disk.accepted.remove(&Slot(1));
    let chosen = n.hard_state().chosen_index;
    assert_eq!(n.repair_record(Slot(1)), Some(held_ballot));
    assert_eq!(n.counters().repair.repaired, 1);
    assert_eq!(n.hard_state().chosen_index, chosen);
    let writes = drain_writes(n);
    assert_eq!(
        writes,
        vec![WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
            slot: Slot(1),
            ballot: held_ballot,
            value: held.clone(),
        })]
    );
    disk.apply(&writes);
    let rebooted = ColocatedNode::new(&disk, Limits::DEFAULT);
    assert_eq!(
        rebooted.acceptor().record(Slot(1)),
        Some(&(held_ballot, held))
    );
    assert!(rebooted.acceptor().faulty().is_empty());
}

/// A node with no readable record at a slot has nothing to repair from.
/// The repair writes nothing and counts nothing. This is true for a slot
/// never accepted and for a slot the boot found faulty.
#[test]
fn a_scrub_repair_without_a_readable_record_writes_nothing() {
    let mut n = rebooted_with_rot(&[1]);
    let _ = drain(&mut n);
    assert_eq!(
        n.repair_record(Slot(1)),
        None,
        "a faulty slot heals elsewhere"
    );
    assert_eq!(n.repair_record(Slot(9)), None, "a slot never accepted");
    assert_eq!(n.counters().repair.repaired, 0);
    assert!(
        drain_writes(&mut n).is_empty(),
        "a repair of a slot never accepted writes nothing"
    );
    assert_eq!(
        n.acceptor().faulty().len(),
        1,
        "the faulty slot stays faulty"
    );
}

// ---- the Phase-1 configuration on a matchmaker deployment -------------------

/// Node 0 of a matchmaker deployment over `{0, 1, 2}` with one matchmaker,
/// in Phase 1 after its matchmaking completed, its batch drained. The
/// matchmaker reports one earlier registration of `{0, 1, 2}`, so Phase 1
/// must cover it.
fn deployed_candidate() -> ColocatedNode {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 1);
    campaign(&mut n);
    let _ = drain_match_requests(&mut n);
    let mut history = BTreeMap::new();
    history.insert(ballot(1, 9), Registration::belief(cfg(&[0, 1, 2])));
    let step = n.on_match_reply(match_reply(
        0,
        0,
        n.ballot(),
        MatchOutcome::Registered {
            from_ballot: Ballot::zero(),
            history,
            next_from_ballot: None,
            gc_watermark: Ballot::zero(),
        },
    ));
    assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
    let _ = drain(&mut n);
    assert_eq!(n.role(), NodeRole::Candidate);
    assert!(!n.matchmaking_pending());
    n
}

/// The `Prepare`s in `msgs` addressed to `to`: their first slot and the
/// configuration they carry.
fn prepares_to(msgs: &[(NodeId, Message)], to: NodeId) -> Vec<(Slot, Option<AcceptorConfig>)> {
    msgs.iter()
        .filter_map(|(at, m)| match m {
            Message::Prepare {
                from_slot, config, ..
            } if *at == to => Some((*from_slot, config.clone())),
            _ => None,
        })
        .collect()
}

/// A `Promise` page from `from` at `ballot`, from slot 0.
fn promise_page(
    from: u64,
    at: Ballot,
    accepted: BTreeMap<Slot, (Ballot, Command)>,
    faulty: BTreeMap<Slot, Ballot>,
    next_from_slot: Option<Slot>,
) -> Message {
    promise(from, at)
        .accepted(accepted)
        .faulty(faulty)
        .next(next_from_slot)
}

/// On a matchmaker deployment, the `Prepare` that asks for a promiser's
/// next page carries the campaign's configuration. On plain Multi-Paxos it
/// carries none.
#[test]
fn a_promise_page_request_carries_the_campaign_configuration() {
    let mut accepted = BTreeMap::new();
    accepted.insert(Slot(0), (ballot(0, 1), ucmd(1, 1, 1)));
    let mut n = deployed_candidate();
    n.step(promise_page(
        1,
        n.ballot(),
        accepted.clone(),
        BTreeMap::new(),
        Some(Slot(1)),
    ));
    assert_eq!(
        prepares_to(&drain(&mut n), NodeId(1)),
        vec![(Slot(1), Some(cfg(&[0, 1, 2])))]
    );

    let mut plain = node(0, &[0, 1, 2]);
    campaign(&mut plain);
    let _ = drain(&mut plain);
    plain.step(promise_page(
        1,
        plain.ballot(),
        accepted,
        BTreeMap::new(),
        Some(Slot(1)),
    ));
    assert_eq!(
        prepares_to(&drain(&mut plain), NodeId(1)),
        vec![(Slot(1), None)]
    );
}

/// On a matchmaker deployment, the repair probe's re-sent `Prepare` to a
/// straggler carries the configuration in force. The leader's campaign is
/// closed, so the configuration comes from the leadership, not from an
/// election.
#[test]
fn a_repair_probe_requery_carries_the_configuration_in_force() {
    let mut n = deployed_candidate();
    let mut faulty = BTreeMap::new();
    faulty.insert(Slot(0), ballot(0, 2));
    n.step(promise_page(2, n.ballot(), BTreeMap::new(), faulty, None));
    assert!(n.is_leader());
    assert_eq!(n.counters().blocked_repairs, 1, "slot 0 waits for node 1");
    n.set_election_timeout(NO_CHECK_QUORUM);
    let _ = drain(&mut n);
    n.tick();
    assert_eq!(
        prepares_to(&drain(&mut n), NodeId(1)),
        vec![(Slot(0), Some(cfg(&[0, 1, 2])))]
    );
}

/// A trim-point jump resolves a leader's blocked repair: the jump says that
/// every slot below the point is chosen and trimmed at a quorum, so the
/// probe drops the blocked slot below it, and a probe with no blocked slot
/// left closes. This is the path of the split floor: the candidate asked
/// for catch-up as it campaigned, it won before the trimmed peer's answer
/// came, and a promiser reported the slot faulty.
#[test]
fn a_trim_point_jump_resolves_a_blocked_repair_below_it() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let mut faulty = BTreeMap::new();
    faulty.insert(Slot(0), ballot(0, 2));
    n.step(promise_page(2, n.ballot(), BTreeMap::new(), faulty, None));
    assert!(n.is_leader());
    assert_eq!(n.counters().blocked_repairs, 1, "slot 0 waits for node 1");
    let promised = n.hard_state().max_promised_ballot;

    // A trim point is taken only as the answer to a request.
    let _ = n.catch_up_request(Slot(0));
    n.step(Message::TrimmedTo {
        from: NodeId(1),
        point: Slot(1),
        state: crate::journal::JournalState::default(),
    });
    assert_eq!(n.counters().blocked_repairs, 0, "the jump resolved slot 0");
    assert!(n.proposer().probe().is_none(), "the probe closed");
    assert_eq!(n.acceptor().first_slot(), Slot(1));
    assert!(n.is_leader(), "the jump keeps the leadership");
    assert_eq!(
        n.hard_state().max_promised_ballot,
        promised,
        "the promise did not move"
    );
}

/// A leader reads votes, not what its colocated replica learned (#1791 (C5
/// code), Compartmentalized Paxos §3.3): a `Commit` that its replica learns
/// leaves a blocked slot in the repair probe, and only a floor point past
/// the slot drops it.
#[test]
fn a_learned_slot_stays_blocked_until_the_floor_point_passes_it() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let mut faulty = BTreeMap::new();
    faulty.insert(Slot(0), ballot(0, 2));
    n.step(promise_page(2, n.ballot(), BTreeMap::new(), faulty, None));
    assert!(n.is_leader());
    assert_eq!(n.counters().blocked_repairs, 1, "slot 0 waits for node 1");

    n.step(messages::commit(1, ballot(0, 1), 0, Command::Noop));
    let _ = drain(&mut n);
    assert!(n.replica.is_chosen(Slot(0)), "the replica learned slot 0");
    assert!(
        n.proposer()
            .probe()
            .is_some_and(|probe| probe.blocked().contains(&Slot(0))),
        "the leader does not read its replica: slot 0 stays blocked"
    );

    n.raise_acceptor_floor(Slot(1));
    assert!(
        n.proposer().probe().is_none(),
        "the floor point dropped slot 0"
    );
    assert_eq!(n.counters().blocked_repairs, 0);
    assert!(n.is_leader(), "the raise keeps the leadership");
}

/// End to end: a blocked slot that the replicas learned leaves the repair
/// probe through the floor point of the beats, before the repair timeout.
#[test]
fn the_floor_point_of_the_beats_closes_a_learned_blocked_slot() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let won = n.ballot();
    let mut faulty = BTreeMap::new();
    faulty.insert(Slot(0), ballot(0, 2));
    n.step(promise_page(2, won, BTreeMap::new(), faulty, None));
    assert_eq!(n.counters().blocked_repairs, 1, "slot 0 waits for node 1");
    n.step(messages::commit(1, ballot(0, 1), 0, Command::Noop));
    let _ = drain(&mut n);
    assert_eq!(n.replica().first_unchosen(), Slot(1));

    // Node 1's acks and the leader's own report: f + 1 replicas hold slot
    // 0. Each ack also keeps the leader's quorum window.
    let ack = Message::HeartbeatAck {
        from: NodeId(1),
        ballot: won,
        chosen: None,
        watermark: None,
        chosen_watermark: Slot(1),
    };
    let mut q = Vec::new();
    for _ in 0..2 {
        n.step(ack.clone());
        let _ = drain(&mut n);
        n.tick();
        q.extend(drain(&mut n));
    }
    assert_eq!(n.acceptor().first_slot(), Slot(1), "the floor point is 1");
    assert!(n.proposer().probe().is_none(), "the raise closed the probe");
    assert_eq!(n.counters().blocked_repairs, 0);
    assert!(n.is_leader());
    assert!(
        !q.iter()
            .any(|(_, m)| matches!(m, Message::Accept { slot, .. } if *slot == Slot(0))),
        "no repair round opens at slot 0"
    );
}

/// A learner's `Recover` at a slot the repair probe holds opens no new
/// round: the probe decides the slot when the straggler answers.
#[test]
fn a_recover_at_a_blocked_slot_waits_for_the_probe() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let won = n.ballot();
    let mut faulty = BTreeMap::new();
    faulty.insert(Slot(0), ballot(0, 2));
    n.step(promise_page(2, won, BTreeMap::new(), faulty, None));
    assert_eq!(n.counters().blocked_repairs, 1, "slot 0 waits for node 1");

    n.step(Message::Recover {
        from: NodeId(1),
        ballot: won,
        slot: Slot(0),
    });
    let _ = drain(&mut n);
    assert!(n.is_leader(), "the leadership stays");
    assert_eq!(n.ballot(), won, "no new round");
    assert_eq!(n.counters().blocked_repairs, 1);

    // The straggler answers with no vote: Case 2 decides a Noop.
    n.step(promise_page(1, won, BTreeMap::new(), BTreeMap::new(), None));
    let q = drain(&mut n);
    assert!(n.proposer().probe().is_none(), "the probe closed");
    assert!(q.iter().any(|(_, m)| matches!(
        m,
        Message::Accept { slot, command, .. } if *slot == Slot(0) && *command == Command::Noop
    )));
}

/// A leader's own stall at a slot its repair probe holds opens no new
/// round: the repair timeout resigns it (CTRL), with the same ballot.
#[test]
fn a_leader_stalled_at_a_blocked_slot_keeps_its_ballot_until_the_repair_timeout() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let won = n.ballot();
    let mut faulty = BTreeMap::new();
    faulty.insert(Slot(0), ballot(0, 2));
    n.step(promise_page(2, won, BTreeMap::new(), faulty, None));
    assert_eq!(n.counters().blocked_repairs, 1, "slot 0 waits for node 1");
    // Slot 1 is chosen above the blocked slot: the leader's log stalls.
    n.step(messages::commit(2, ballot(0, 2), 1, Command::Noop));
    let _ = drain(&mut n);
    n.set_election_timeout(5);
    let ack = Message::HeartbeatAck {
        from: NodeId(2),
        ballot: won,
        chosen: None,
        watermark: None,
        chosen_watermark: Slot(0),
    };
    let mut ticks = 0;
    while n.is_leader() {
        assert!(ticks < 100, "the repair timeout resigns the leader");
        assert_eq!(n.ballot(), won, "no new round while the probe holds slot 0");
        n.step(ack.clone());
        n.tick();
        let _ = drain(&mut n);
        ticks += 1;
    }
    assert_eq!(
        n.counters().repair.step_downs,
        1,
        "the repair timeout resigned it"
    );
    assert!(ticks >= 15, "it waited three election timeouts: {ticks}");
}

/// A straggler's promise resolves a blocked slot that the replica already
/// learned: the repair round proposes the chosen command (P2c), and the
/// leader keeps its leadership.
#[test]
fn a_straggler_resolves_a_learned_blocked_slot_with_the_chosen_command() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let won = n.ballot();
    let mut faulty = BTreeMap::new();
    faulty.insert(Slot(0), ballot(0, 1));
    n.step(promise_page(2, won, BTreeMap::new(), faulty, None));
    assert!(n.is_leader());
    assert_eq!(n.counters().blocked_repairs, 1, "slot 0 waits for node 1");

    n.step(messages::commit(1, ballot(0, 1), 0, Command::Noop));
    let _ = drain(&mut n);
    assert!(n.replica.is_chosen(Slot(0)), "the replica learned slot 0");

    let mut accepted = BTreeMap::new();
    accepted.insert(Slot(0), (ballot(0, 1), Command::Noop));
    n.step(promise_page(1, won, accepted, BTreeMap::new(), None));
    let q = drain(&mut n);
    assert!(n.is_leader(), "the straggler keeps the leadership");
    assert!(n.proposer().probe().is_none(), "slot 0 is resolved");
    assert!(
        q.iter().any(|(_, m)| matches!(
            m,
            Message::Accept { slot, command, .. } if *slot == Slot(0) && *command == Command::Noop
        )),
        "the repair round proposes the chosen command"
    );
}

/// A campaign asks Phase 1 from its floor point, not from what its replica
/// learned: the leader recovers a chosen slot above the point from the votes
/// of its promise quorum.
#[test]
fn a_campaign_asks_from_the_floor_point_not_from_its_replica() {
    let mut nodes = cluster_with_three_chosen();
    assert!(
        nodes[1].replica.is_chosen(Slot(2)),
        "node 1 learned slots 0..=2"
    );
    assert_eq!(nodes[1].acceptor().first_slot(), Slot(0));
    campaign(&mut nodes[1]);
    let q = drain(&mut nodes[1]);
    assert!(
        q.iter()
            .filter(|(_, m)| matches!(m, Message::Prepare { .. }))
            .all(|(_, m)| matches!(m, Message::Prepare { from_slot, .. } if *from_slot == Slot(0))),
        "the Prepare asks from the floor point"
    );
}

/// A leadership that a higher ballot passed decides no blocked repair: the
/// straggler's answer folds into the probe, and no repair round opens.
#[test]
fn a_leadership_a_higher_ballot_passed_decides_no_repair() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let won = n.ballot();
    let mut faulty = BTreeMap::new();
    faulty.insert(Slot(0), ballot(0, 2));
    n.step(promise_page(2, won, BTreeMap::new(), faulty, None));
    assert!(n.is_leader());
    assert_eq!(n.counters().blocked_repairs, 1, "slot 0 waits for node 1");
    let _ = drain(&mut n);
    n.step(Message::Commit {
        from: Party::Node(NodeId(1)),
        ballot: ballot(won.round + 1, 1),
        slot: Slot(5),
        command: ucmd(9, 5, 5),
    });
    let _ = drain(&mut n);
    assert!(
        n.ballot() < n.acceptor().promised(),
        "the promise passed the ballot"
    );
    let repairs = n.counters().repair;
    n.step(promise_page(1, won, BTreeMap::new(), BTreeMap::new(), None));
    let out = drain(&mut n);
    assert_eq!(n.counters().repair, repairs, "no repair is decided");
    assert!(
        !out.iter()
            .any(|(_, m)| matches!(m, Message::Accept { slot: Slot(0), .. })),
        "a passed leadership sends no repair Accept"
    );
}

/// A faulty vote inside the learned prefix is no hole of the chosen log:
/// the replica reads the slot from its learned record, so the fold runs on
/// and no catch-up is pulled. The boot writes the vote again from that
/// record, at the ballot the disk kept.
#[test]
fn a_faulty_vote_inside_the_learned_prefix_heals_at_boot() {
    let nodes = cluster_with_three_chosen();
    let mut storage = MemStorage::from_node(&nodes[1]);
    let lost = storage.rot(Slot(1));
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert!(n.acceptor().faulty().is_empty(), "the vote healed");
    assert_eq!(
        n.acceptor().record(Slot(1)),
        nodes[1].acceptor().record(Slot(1)),
        "the healed vote is the vote the disk lost"
    );
    assert_eq!(n.acceptor().record(Slot(1)).map(|(b, _)| *b), Some(lost));
    assert_eq!(n.replica().fold_hole(), None, "the fold runs to the end");
    assert_eq!(n.replica().folded(), Slot(3));
    assert_eq!(n.replica().journal(), nodes[0].replica().journal());
    let writes = n.ready().writes().to_vec();
    assert!(
        writes.iter().any(|op| matches!(
            op,
            WriteOp::Acceptor(AcceptorWrite::AppendAccepted { slot: Slot(1), .. })
        )),
        "the boot writes the vote again"
    );
}

/// A learn is a relaxed write, and the chosen index after it too. A crash
/// that keeps the learned records and loses the chosen index boots a node
/// that learns those records again: its walk passes them, and the first
/// batch writes the chosen index back and no learned record. A crash that
/// loses a learned suffix with the chosen index over it boots a node that
/// lacks the slot until a later learn brings it.
#[test]
fn a_boot_learns_again_the_records_above_its_chosen_index() {
    let nodes = cluster_with_three_chosen();
    let mut kept = MemStorage::from_node(&nodes[1]);
    kept.hard_state.chosen_index = Some(Slot(0));
    let mut n = ColocatedNode::new(&kept, Limits::DEFAULT);
    assert_eq!(n.replica().chosen_index(), Some(Slot(2)));
    assert_eq!(n.replica().folded(), Slot(3));
    assert_eq!(n.replica().journal(), nodes[0].replica().journal());
    let writes = n.ready().writes().to_vec();
    assert!(
        writes.contains(&WriteOp::SetChosenIndex(Slot(2))),
        "the first batch writes the chosen index back"
    );
    assert!(
        !writes
            .iter()
            .any(|op| matches!(op, WriteOp::Learned { .. })),
        "a record read back is not written again"
    );

    let mut lost = MemStorage::from_node(&nodes[1]);
    lost.hard_state.chosen_index = Some(Slot(1));
    lost.learned.remove(&Slot(2));
    let mut m = ColocatedNode::new(&lost, Limits::DEFAULT);
    assert_eq!(m.replica().chosen_index(), Some(Slot(1)));
    assert!(!m.replica().is_chosen(Slot(2)));
    let (ballot, command) = nodes[0]
        .learned()
        .records()
        .get(&Slot(2))
        .cloned()
        .expect("chosen");
    m.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries: BTreeMap::from([(Slot(2), (ballot, command))]),
    });
    assert_eq!(m.replica().chosen_index(), Some(Slot(2)));
    assert_eq!(m.replica().journal(), nodes[0].replica().journal());
}

/// A slot learned out of order, above a gap, is known chosen at boot too:
/// a faulty vote of that slot heals from its learned record, though the walk
/// has not passed it yet.
#[test]
fn a_faulty_vote_above_a_gap_heals_at_boot() {
    let nodes = cluster_with_three_chosen();
    let mut storage = MemStorage::from_node(&nodes[1]);
    storage.hard_state.chosen_index = Some(Slot(0));
    storage.learned.remove(&Slot(1));
    storage.rot(Slot(2));
    let n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(n.replica().chosen_index(), Some(Slot(0)), "slot 1 is a gap");
    assert!(
        n.acceptor().faulty().is_empty(),
        "the vote of slot 2 healed"
    );
    assert_eq!(
        n.acceptor().record(Slot(2)),
        nodes[1].acceptor().record(Slot(2))
    );
}

/// A faulty learned record above the durable chosen index is a record the
/// crash may have lost: the boot treats the slot as not learned, and only a
/// slot of the chosen prefix is a faulty hole.
#[test]
fn a_faulty_learned_record_above_the_chosen_index_is_not_learned() {
    let nodes = cluster_with_three_chosen();
    let mut storage = MemStorage::from_node(&nodes[1]);
    storage.hard_state.chosen_index = Some(Slot(1));
    storage.rot_learned(Slot(2));
    let n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert!(n.learned().faulty().is_empty(), "no hole above the prefix");
    assert_eq!(n.replica().chosen_index(), Some(Slot(1)));
    assert!(!n.replica().is_chosen(Slot(2)));
    assert_eq!(n.replica().fold_hole(), None);
}

/// The view of the learned log: a chosen slot reads its learned record (the
/// ballot that chose it and its command), apart from the vote.
#[test]
fn the_learned_record_of_a_chosen_slot_is_in_view() {
    let nodes = cluster_with_three_chosen();
    let (ballot, command) = nodes[1].learned_record(Slot(1)).expect("slot 1 is learned");
    assert_eq!(
        nodes[1].learned().records().get(&Slot(1)),
        Some(&(ballot, command.clone()))
    );
    assert_eq!(nodes[1].chosen_at(Slot(1)), Some(command));
    assert_eq!(nodes[1].learned_record(Slot(9)), None);
}
