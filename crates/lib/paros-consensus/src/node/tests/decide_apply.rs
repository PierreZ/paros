use super::*;
use crate::contract::limits::COLUMN_MOVE_RESENDS;

#[test]
fn leader_streams_multiple_slots_and_all_nodes_agree() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    for (seq, b) in [(1u64, 10u8), (2, 20), (3, 30)] {
        let r = nodes[0].propose(entry(1, seq, b));
        assert!(
            matches!(r, ProposeResult::Accepted(_)),
            "leader admits proposal"
        );
        pump(&mut nodes, 0);
    }

    for n in &nodes {
        assert_eq!(chosen_at(n, 0), Some(val(10)));
        assert_eq!(chosen_at(n, 1), Some(val(20)));
        assert_eq!(chosen_at(n, 2), Some(val(30)));
        let listed: Vec<(Slot, Option<Value>)> = n
            .chosen_commands()
            .map(|(slot, command)| (slot, command.write().map(|e| e.records[0].clone())))
            .filter(|(_, value)| value.is_some())
            .collect();
        assert_eq!(
            listed,
            vec![
                (Slot(0), Some(val(10))),
                (Slot(1), Some(val(20))),
                (Slot(2), Some(val(30))),
            ],
            "`chosen_commands` lists every chosen write, in slot order"
        );
        let summed: u64 = n
            .acceptor()
            .records()
            .values()
            .filter_map(|(_, command)| command.write())
            .flat_map(|entry| entry.records.iter())
            .map(|record| record.len() as u64)
            .sum();
        assert_eq!(summed, 3, "three one-byte records are retained");
        assert_eq!(
            n.retained_bytes(),
            summed,
            "the retained bytes are the records' bytes"
        );
        assert_eq!(
            n.hard_state().chosen_index,
            Some(Slot(2)),
            "the contiguous prefix reached slot 2"
        );
    }
}

#[test]
fn non_leader_propose_redirects() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    // node 1 learned the leader via the election traffic.
    let r = nodes[1].propose(entry(1, 1, 7));
    assert_eq!(r, ProposeResult::NotLeader(Some(NodeId(0))));
    assert!(
        drain(&mut nodes[1]).is_empty(),
        "a follower proposes nothing"
    );
}

#[test]
fn chosen_index_advances_only_over_contiguous_prefix() {
    // Learn slots 0 and 2 (gap at 1): the applied prefix stops at 0. Filling
    // slot 1 then jumps it to 2.
    let mut n = node(1, &[0, 1, 2]);
    let b = ballot(3, 0);
    n.step(commit(0, b, 0, ucmd(1, 1, 10)));
    n.step(commit(0, b, 2, ucmd(1, 3, 30)));
    assert_eq!(
        n.hard_state().chosen_index,
        Some(Slot(0)),
        "gap at slot 1 holds the prefix at slot 0"
    );
    n.step(commit(0, b, 1, ucmd(1, 2, 20)));
    assert_eq!(
        n.hard_state().chosen_index,
        Some(Slot(2)),
        "filling the gap advances the prefix to slot 2"
    );
}

/// One command per (slot, ballot) (P2b, #317): an `Accepted` at the open
/// round's own ballot that names another command is a broken invariant, not a
/// vote to ignore.
#[test]
#[should_panic(expected = "an Accepted at an open round's ballot names the round's command")]
fn accepted_fingerprint_must_match_the_inflight_command() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let camp = n.ballot();
    n.step(promise(1, camp));
    let _ = drain(&mut n);

    let ProposeResult::Accepted(slot) = n.propose(entry(4, 5, 6)) else {
        panic!("leader must admit the proposal");
    };
    let expected = command_fingerprint(n.proposer.rounds().by_slot()[&slot].command());
    n.step(Message::Accepted {
        from: NodeId(1),
        ballot: camp,
        slot,
        vhash: expected ^ 1,
    });
}

#[test]
fn restart_rebuilds_state_from_hard_state() {
    // A node that had chosen slots 0..=1 and accepted (uncommitted) slot 2
    // recovers ballot, next_slot, and dedup tables on construction.
    let mut accepted = BTreeMap::new();
    accepted.insert(Slot(0), (ballot(2, 0), ucmd(1, 1, 10)));
    accepted.insert(Slot(1), (ballot(2, 0), ucmd(1, 2, 20)));
    accepted.insert(Slot(2), (ballot(2, 0), ucmd(1, 3, 30)));
    let hard_state = HardState {
        max_promised_ballot: ballot(2, 0),
        chosen_index: Some(Slot(1)),
    };
    let storage = MemStorage {
        hard_state,
        accepted,
        ..MemStorage::for_node(1, &[0, 1, 2])
    };
    let n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(n.ballot(), ballot(2, 0), "resumes the promised ballot");
    assert_eq!(
        n.proposer().next_slot(),
        Slot(3),
        "next_slot is past the highest accepted slot"
    );
    assert_eq!(n.role(), NodeRole::Follower);
    // The journal fold: slot 0 and 1 are folded (refused writes, since
    // nobody owns the journal), slot 2 is not.
    assert_eq!(n.replica().folded(), Slot(2));
    assert!(matches!(
        n.replica().outcome_at(Slot(1)),
        Some(crate::journal::Outcome::Refused(_))
    ));
    assert_eq!(n.replica().outcome_at(Slot(2)), None);
}

#[test]
fn propose_control_is_leader_only() {
    let mut nodes = cluster_with_three_chosen();
    // A follower refuses to admit a control command and redirects to the leader.
    let r = nodes[1].propose_control(Control::Truncate {
        leader: LeaderUuid(7),
        up_to: Seq(1),
        seen: Seq(u64::MAX),
    });
    assert!(
        matches!(r, ProposeResult::NotLeader(Some(NodeId(0)))),
        "a non-leader redirects the truncate to the leader"
    );
    assert_eq!(
        nodes[1].acceptor().first_slot(),
        Slot(0),
        "no truncation on a redirect"
    );
}

#[test]
fn commit_below_floor_is_not_relearned() {
    let mut nodes = cluster_with_three_chosen();
    let n = &mut nodes[0];
    n.compact(Slot(2)); // floor -> 3
    let _ = drain(n);

    n.step(commit(1, ballot(1, 0), 1, ucmd(7, 7, 88)));
    assert!(
        chosen_at(n, 1).is_none(),
        "a below-floor commit is not relearned"
    );
    assert!(
        !n.acceptor().records().contains_key(&Slot(1)),
        "a below-floor commit records nothing below the floor"
    );
}

/// The catch-up half of the same freeze: a `Commit` for a slot already in
/// `chosen` must still re-drive the contiguous walk. Pre-fix, `mark_chosen`'s
/// early return skipped it, so a node stuck one below an already-known slot
/// looped `CatchUpRequest` forever while holding the very commit it needed.
#[test]
fn a_replayed_commit_for_a_known_slot_still_advances_the_prefix() {
    let mut x = node(0, &[0, 1, 2]);
    x.step(commit(2, ballot(3, 2), 1, ucmd(1, 1, 0xBB)));
    let _ = drain(&mut x);
    assert_eq!(
        x.hard_state().chosen_index,
        None,
        "slot 1 is above the hole at 0"
    );

    // Slot 0 arrives; the prefix advances through both.
    x.step(commit(2, ballot(3, 2), 0, ucmd(1, 0, 0xCC)));
    let _ = drain(&mut x);
    assert_eq!(x.hard_state().chosen_index, Some(Slot(1)));

    // A duplicated / catch-up-replayed commit for a known slot is a no-op for
    // state but must never wedge: the early return still re-drives the walk.
    x.step(commit(2, ballot(3, 2), 1, ucmd(1, 1, 0xBB)));
    let _ = drain(&mut x);
    assert_eq!(x.hard_state().chosen_index, Some(Slot(1)));
}

/// The driver-named column (#141's sim half): `propose_in` addresses the
/// round to the column the driver named instead of `slot % cols`, the
/// re-send stays on it, and the decision is judged by it — while a stray
/// column is a programmer error.
#[test]
fn a_driver_named_column_is_the_round_s_column() {
    let mut nodes: Vec<ColocatedNode> = (0..6).map(grid_node).collect();
    make_leader(&mut nodes, 0);
    // Slot 0 would go to column 0 = {0, 3}; the driver names column 2 =
    // {2, 5}, of which the leader is not a member.
    assert!(matches!(
        nodes[0].propose_in(entry(1, 1, 10), Some(2), Delegation::Auto),
        ProposeResult::Accepted(Slot(0))
    ));
    let first = drain(&mut nodes[0]);
    assert_eq!(sent_to(&first, "Accept"), vec![NodeId(2), NodeId(5)]);
    assert_eq!(nodes[0].proposer.rounds().column(Slot(0)), Some(Some(2)));
    assert!(
        nodes[0].proposer.rounds().by_slot()[&Slot(0)]
            .accepted_by()
            .expect("colocated")
            .is_empty(),
        "the leader is outside the named column and casts no vote"
    );
    nodes[0].resend_pending();
    assert_eq!(
        sent_to(&drain(&mut nodes[0]), "Accept"),
        vec![NodeId(2), NodeId(5)]
    );
    // The slot's own column {0, 3} decides nothing for this round.
    let ballot = nodes[0].ballot();
    nodes[0].step(accepted(3, ballot, 0, command_fingerprint(&ucmd(1, 1, 10))));
    assert_eq!(chosen_at(&nodes[0], 0), None);
    deliver_all(&mut nodes, first);
    for n in &nodes {
        assert_eq!(chosen_at(n, 0), Some(val(10)));
    }
    // `None` is exactly `propose`: slot 1 -> column 1 = {1, 4}.
    assert!(matches!(
        nodes[0].propose_in(entry(1, 2, 20), None, Delegation::Auto),
        ProposeResult::Accepted(Slot(1))
    ));
    assert_eq!(
        sent_to(&drain(&mut nodes[0]), "Accept"),
        vec![NodeId(1), NodeId(4)]
    );
}

/// Re-send the leader's open rounds `times` times and return what it sent
/// on the last call.
fn resend(node: &mut ColocatedNode, times: u64) -> Vec<(NodeId, Message)> {
    let mut sent = Vec::new();
    for _ in 0..times {
        node.resend_pending();
        sent = drain(node);
    }
    sent
}

/// A stuck round moves to the next column (#1663 (the leader picks a live
/// column)): after `COLUMN_MOVE_RESENDS` re-sends with no decision the same
/// slot, ballot and command go to column `c + 1`, the old column's votes
/// stop counting, and the new column decides it.
#[test]
fn a_stuck_round_moves_to_the_next_column() {
    let mut nodes: Vec<ColocatedNode> = (0..6).map(grid_node).collect();
    make_leader(&mut nodes, 0);
    // Slot 0 goes to column 0 = {0, 3}; node 3 never answers.
    assert!(matches!(
        nodes[0].propose(entry(1, 1, 10)),
        ProposeResult::Accepted(Slot(0))
    ));
    let first = drain(&mut nodes[0]);
    assert_eq!(sent_to(&first, "Accept"), vec![NodeId(3)]);
    let waited = resend(&mut nodes[0], COLUMN_MOVE_RESENDS - 1);
    assert_eq!(sent_to(&waited, "Accept"), vec![NodeId(3)], "it waits");
    assert_eq!(nodes[0].proposer.rounds().column(Slot(0)), Some(Some(0)));
    let moved = resend(&mut nodes[0], 1);
    assert_eq!(nodes[0].proposer.rounds().column(Slot(0)), Some(Some(1)));
    assert_eq!(nodes[0].proposer.rounds().by_slot()[&Slot(0)].moves(), 1);
    assert!(
        nodes[0].proposer.rounds().by_slot()[&Slot(0)]
            .accepted_by()
            .expect("colocated")
            .is_empty(),
        "the leader's own vote was column 0's and does not count in column 1"
    );
    assert!(
        sent_to(&moved, "Accept").ends_with(&[NodeId(1), NodeId(4)]),
        "the move sends the Accept to the new column"
    );
    // A late vote from the old column counts for nothing.
    let ballot = nodes[0].ballot();
    nodes[0].step(accepted(3, ballot, 0, command_fingerprint(&ucmd(1, 1, 10))));
    assert_eq!(chosen_at(&nodes[0], 0), None);
    deliver_filtered(&mut nodes, moved, |to, _| to != NodeId(3));
    for n in nodes.iter().filter(|n| n.config().id != NodeId(3)) {
        assert_eq!(chosen_at(n, 0), Some(val(10)));
    }
    assert!(
        nodes[0].proposer.rounds().by_slot().is_empty(),
        "a decided round is closed"
    );
}

/// Each move of a round doubles its wait, and the move wraps from the last
/// column to the first: a round with two dead columns of three reaches the
/// live one, and a round whose columns are all slow stops moving.
#[test]
fn each_move_doubles_the_wait_and_wraps_around() {
    let mut nodes: Vec<ColocatedNode> = (0..6).map(grid_node).collect();
    make_leader(&mut nodes, 0);
    // Slot 2 goes to column 2 = {2, 5}.
    for i in 0..3 {
        let _ = nodes[0].propose(entry(1, i + 1, 10 + u8::try_from(i).expect("small")));
    }
    let _ = drain(&mut nodes[0]);
    let column = |n: &ColocatedNode| n.proposer.rounds().column(Slot(2));
    let _ = resend(&mut nodes[0], COLUMN_MOVE_RESENDS);
    assert_eq!(column(&nodes[0]), Some(Some(0)), "column 2 wraps to 0");
    let _ = resend(&mut nodes[0], 2 * COLUMN_MOVE_RESENDS - 1);
    assert_eq!(column(&nodes[0]), Some(Some(0)), "the second wait is twice");
    let _ = resend(&mut nodes[0], 1);
    assert_eq!(column(&nodes[0]), Some(Some(1)));
    let _ = resend(&mut nodes[0], 4 * COLUMN_MOVE_RESENDS - 1);
    assert_eq!(
        column(&nodes[0]),
        Some(Some(1)),
        "the third wait is four times"
    );
    let _ = resend(&mut nodes[0], 1);
    assert_eq!(column(&nodes[0]), Some(Some(2)));
    assert_eq!(nodes[0].proposer.rounds().by_slot()[&Slot(2)].moves(), 3);
}

/// A delegated round is its proxy's: it never moves while it stays
/// delegated, and the re-sends write nothing.
#[test]
fn a_delegated_round_does_not_move() {
    let mut nodes: Vec<ColocatedNode> = (0..6)
        .map(|id| {
            let mut storage = MemStorage::for_node(id, &[0, 1, 2, 3, 4, 5]);
            storage.config.quorum_system = crate::membership::QuorumSystem::grid(2, 3);
            storage.config.proxy_count = 2;
            ColocatedNode::new(&storage, Limits::DEFAULT)
        })
        .collect();
    make_leader(&mut nodes, 0);
    assert!(matches!(
        nodes[0].propose(entry(1, 1, 10)),
        ProposeResult::Accepted(Slot(0))
    ));
    let _ = drain(&mut nodes[0]);
    assert!(
        nodes[0].proposer.rounds().by_slot()[&Slot(0)]
            .proxy()
            .is_some()
    );
    for _ in 0..4 * COLUMN_MOVE_RESENDS {
        nodes[0].resend_pending();
        let ready = nodes[0].ready();
        assert!(ready.writes().is_empty(), "a re-delegation writes nothing");
        ready.advance();
    }
    let round = &nodes[0].proposer.rounds().by_slot()[&Slot(0)];
    assert_eq!(round.column(), Some(0));
    assert_eq!(round.moves(), 0);
    assert!(round.proxy().is_some());
    // Taken back after many re-delegations, the round waits its whole budget
    // in its own column before it moves: the proxy was the dead party.
    let taken = nodes[0].take_back_delegated(1);
    assert_eq!(taken.len(), 1, "the stalled delegated round is taken back");
    let _ = drain(&mut nodes[0]);
    for _ in 0..COLUMN_MOVE_RESENDS - 1 {
        nodes[0].resend_pending();
        let _ = drain(&mut nodes[0]);
    }
    let round = &nodes[0].proposer.rounds().by_slot()[&Slot(0)];
    assert!(round.proxy().is_none(), "the round is colocated now");
    assert_eq!(round.column(), Some(0), "a taken-back round waits first");
    nodes[0].resend_pending();
    let _ = drain(&mut nodes[0]);
    assert_eq!(
        nodes[0].proposer.rounds().by_slot()[&Slot(0)].column(),
        Some(1),
        "then it moves like any colocated round"
    );
}
