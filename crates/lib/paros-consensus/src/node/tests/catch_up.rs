use super::*;

#[test]
fn follower_missing_only_slot_zero_catches_up_on_an_idle_beat() {
    // Pins the #56 bug: the heartbeat used to encode "nothing chosen" as
    // `Slot(0)`, so a leader that had genuinely chosen slot 0 was
    // indistinguishable on the wire from a leader that had chosen nothing. A
    // follower with an empty prefix read the beat as "no lag" and never pulled,
    // and every other healing path is closed here — the leader re-sends
    // `Accept`s only for slots still in `proposer` (slot 0 left it at
    // `try_decide`), the reverse push needs the sender to be strictly behind,
    // and the healthy beats keep resetting `election_elapsed` so the follower
    // never campaigns. With `commit: Option<Slot>` the beat says `Some(Slot(0))`,
    // which is strictly above the follower's `None`, and the ordinary catch-up
    // pull heals it.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    // Slot 0 — the *only* slot this cluster ever decides. Node 2 receives the
    // `Accept` but not the `Commit`, so it accepted the value without ever
    // learning it was chosen: an empty contiguous prefix (`chosen_index: None`).
    nodes[0].propose_entry(entry(1, 1, 10));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, m| {
        !(to == NodeId(2) && matches!(m, Message::Commit { .. }))
    });
    assert_eq!(
        nodes[0].hard_state().chosen_index,
        Some(Slot(0)),
        "the leader chose slot 0"
    );
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        None,
        "follower 2 never learned slot 0 was chosen"
    );

    // The cluster now idles: nothing but heartbeats. Several beats, so a single
    // dropped round trip could not explain a failure to converge.
    for _ in 0..3 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }

    assert_eq!(
        chosen_at(&nodes[2], 0),
        Some(val(10)),
        "an idle beat advertising `Some(Slot(0))` reveals the lag"
    );
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        Some(Slot(0)),
        "follower 2 converged to the cluster's one-slot chosen prefix"
    );
}

#[test]
fn a_leader_that_lost_its_chosen_index_is_pushed_the_first_slot_back() {
    // The other half of #56, on the reverse-push guard: a leader whose relaxed
    // (non-fsync'd) chosen index did not survive a crash beats `None`, and a
    // follower that *does* know slot 0 is decided must push it back. Under the
    // old encoding both sides said `Slot(0)` — the leader meaning "nothing", the
    // follower meaning "slot 0" — so `commit < ci` was false, nobody pushed, and
    // the leader kept advertising an empty prefix that no follower could correct.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    nodes[0].propose_entry(entry(1, 1, 10));
    pump(&mut nodes, 0);

    // The leader forgets: it beats an empty watermark at its current ballot.
    let b = nodes[0].ballot();
    nodes[1].step(beat(0, b));
    let replayed = drain(&mut nodes[1]).into_iter().any(|(to, m)| {
        to == NodeId(0)
            && matches!(m, Message::CatchUpResponse { ref entries, .. } if entries.contains_key(&Slot(0)))
    });
    assert!(
        replayed,
        "the follower pushes the decided slot back to the leader that forgot it"
    );
}

#[test]
fn follower_fills_a_hole_via_commit_replay_catch_up() {
    // Pins the #18 bug: a follower that missed both the `Accept` and the `Commit`
    // for a decided slot keeps a permanent hole (the leader re-sends `Accept`s only
    // for still-pending slots, never a `Commit`), until commit-replay catch-up
    // heals it. `paros_sim::audit` catches this in simulation; this is the
    // deterministic unit pin.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    // Slot 0: healthy — every node learns it.
    nodes[0].propose_entry(entry(1, 1, 10));
    pump(&mut nodes, 0);

    // Slot 1: drop *every* message addressed to node 2. Node 0 still decides with
    // the {0,1} quorum, so slot 1 is chosen — but node 2 misses both the `Accept`
    // and the `Commit`, opening a permanent hole.
    nodes[0].propose_entry(entry(1, 2, 20));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(2));
    assert_eq!(
        chosen_at(&nodes[0], 1),
        Some(val(20)),
        "leader chose slot 1"
    );
    assert_eq!(
        chosen_at(&nodes[2], 1),
        None,
        "follower 2 has a hole at slot 1"
    );

    // Slot 2: healthy again — node 2 receives it, but its *contiguous* prefix is
    // stuck behind the slot-1 hole.
    nodes[0].propose_entry(entry(1, 3, 30));
    pump(&mut nodes, 0);
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        Some(Slot(0)),
        "follower 2's prefix stalls at the hole (slot 2 chosen out of order)"
    );

    // A heartbeat now advertises the leader's commit = slot 2. Node 2 sees it is
    // behind, requests the decided range, the leader replays slots 1..=2, and node
    // 2 fills the hole and converges to the cluster prefix.
    nodes[0].tick();
    pump(&mut nodes, 0);
    assert_eq!(
        chosen_at(&nodes[2], 1),
        Some(val(20)),
        "the hole is filled via commit-replay catch-up"
    );
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        Some(Slot(2)),
        "follower 2 converged to the cluster's chosen prefix"
    );
}

#[test]
fn compact_clamps_to_chosen_index_and_prunes_both_maps() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    assert_eq!(leader.hard_state().chosen_index, Some(Slot(2)));

    // A partial compaction drops slots 0..=1 and keeps slot 2.
    let floor = leader.compact(Slot(1));
    assert_eq!(floor, Slot(2), "floor is one past the last dropped slot");
    assert_eq!(leader.acceptor().first_slot(), Slot(2));
    assert_eq!(
        leader
            .acceptor()
            .records()
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![Slot(2)],
        "only slot 2 is retained in the accepted log"
    );
    assert_eq!(
        leader.replica.chosen().iter().copied().collect::<Vec<_>>(),
        vec![Slot(2)],
        "only slot 2 is retained in the chosen map"
    );

    // Over-requesting past the chosen index clamps to it: everything drops.
    let floor = leader.compact(Slot(100));
    assert_eq!(floor, Slot(3), "clamped to chosen_index + 1");
    assert_eq!(leader.acceptor().first_slot(), Slot(3));
    assert!(leader.acceptor().records().is_empty());
    assert!(leader.replica.chosen().is_empty());
}

#[test]
fn truncate_control_command_raises_the_floor_cluster_wide_on_apply() {
    // Leader-driven, Paxos-decided truncation: the leader decides a
    // `Truncate` control command into the log; every node truncates lazily
    // when it applies that slot (the fused-node analogue of a cluster-wide
    // floor), dropping every slot whose records all lie below the new first
    // position (#204).
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let _ = nodes[0].propose_anonymous_control(Control::SetLeader {
        new: LeaderUuid(1),
        old: None,
    });
    pump(&mut nodes, 0);
    // Slots 1..=3 hold positions 0..=2.
    for seq in 0..3u64 {
        let _ = nodes[0].propose_entry(Entry {
            leader: LeaderUuid(1),
            seq: Seq(seq),
            records: vec![val(u8::try_from(seq).expect("small"))],
        });
        pump(&mut nodes, 0);
    }
    for n in &nodes {
        assert_eq!(n.acceptor().first_slot(), Slot(0), "no truncation yet");
        assert_eq!(n.hard_state().chosen_index, Some(Slot(3)));
    }

    // The leader admits the truncate as a control command at the next slot (4).
    let r = nodes[0].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(2),
        seen: Seq(u64::MAX),
    });
    assert!(
        matches!(r, ProposeResult::Accepted(Slot(4))),
        "control command takes the next free slot"
    );
    pump(&mut nodes, 0);

    // Once every node applied slot 4, it lazily compacted below the slot
    // holding position 2 (slot 3): the floor rose to 3 everywhere, and the
    // control slot itself is chosen.
    for (i, n) in nodes.iter().enumerate() {
        assert_eq!(
            n.acceptor().first_slot(),
            Slot(3),
            "node {i} truncated to the decided floor"
        );
        assert_eq!(
            n.hard_state().chosen_index,
            Some(Slot(4)),
            "node {i} chose the control slot"
        );
        assert!(
            !n.acceptor().records().contains_key(&Slot(2)),
            "node {i} dropped slot 2"
        );
        assert!(
            n.acceptor().records().contains_key(&Slot(3)),
            "node {i} keeps slot 3"
        );
        assert_eq!(n.replica().journal().first_seq, Seq(2));
    }
}

#[test]
fn compact_below_the_current_floor_is_a_no_op() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    leader.compact(Slot(1)); // floor -> 2
    let _ = drain(leader); // clear the pending Truncate write

    let floor = leader.compact(Slot(0)); // below the current floor
    assert_eq!(floor, Slot(2), "the floor does not move backward");
    assert!(
        !drain_writes(leader)
            .iter()
            .any(|w| matches!(w, WriteOp::Truncate { .. })),
        "a below-floor compaction emits no Truncate write"
    );
}

#[test]
fn a_compact_batch_requires_fsync() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    let _ = drain(leader); // clear any pending writes from the proposal round

    let floor = leader.compact(Slot(2));
    assert_eq!(floor, Slot(3));
    let writes = drain_writes(leader);
    assert!(
        writes
            .iter()
            .any(|w| matches!(w, WriteOp::Truncate { first, .. } if *first == Slot(3))),
        "the batch carries the Truncate delta"
    );
    assert!(
        writes.iter().any(WriteOp::needs_sync),
        "a truncate must fsync before the batch's messages are sent"
    );
}

#[test]
fn restart_from_truncated_storage_rebuilds_floor_and_next_slot() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    leader.compact(Slot(2)); // full compaction: floor -> 3, accepted empty
    assert!(leader.acceptor().records().is_empty());

    let storage = MemStorage::from_node(leader);
    let restarted = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(
        restarted.acceptor().first_slot(),
        Slot(3),
        "floor survives a restart"
    );
    assert!(
        restarted.acceptor().records().is_empty(),
        "the truncated log rebuilds empty"
    );
    assert_eq!(
        restarted.hard_state().chosen_index,
        Some(Slot(2)),
        "the chosen index is unchanged by truncation"
    );
    assert_eq!(
        restarted.proposer().next_slot(),
        Slot(3),
        "next_slot falls back to first-unchosen when the log is empty"
    );
}

#[test]
fn serve_catchup_sends_nothing_below_the_floor() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    leader.compact(Slot(1)); // floor -> 2 (slot 2 retained)
    let _ = drain(leader);

    // A request below the floor cannot be served: the decided entries are gone.
    leader.step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(0),
    });
    let out = drain(leader);
    assert!(
        !sends(&out, "CatchUpResponse"),
        "a below-floor catch-up request is answered with nothing"
    );

    // A request at the floor is served normally (positive control).
    leader.step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(2),
    });
    let out = drain(leader);
    assert!(
        out.iter().any(|(_, m)| matches!(
            m,
            Message::CatchUpResponse { entries, .. } if entries.contains_key(&Slot(2))
        )),
        "a request at the floor still gets the retained decided entry"
    );
}

#[test]
fn below_floor_catchup_request_is_answered_with_the_trim_point() {
    // A node truncated its chosen prefix; a peer that missed it asks for a slot
    // below the floor. We cannot replay the trimmed entries, so we tell it
    // where the retained log starts — no bytes, no ballot (#186).
    let mut nodes = cluster_with_three_chosen();
    let n = &mut nodes[0];
    n.compact(Slot(1)); // floor -> 2, chosen_index 2
    let _ = drain(n);

    n.step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(0), // below our floor
    });
    let out = drain(n);
    assert!(
        out.iter().any(|(to, m)| *to == NodeId(1)
            && matches!(m, Message::TrimmedTo { point, .. } if *point == Slot(2))),
        "the requester is told the trim point"
    );
    assert!(
        !sends(&out, "CatchUpResponse"),
        "a below-floor request is answered by the trim point, not a replay"
    );
}

#[test]
fn a_trim_point_jump_moves_the_prefix_and_never_the_promise() {
    // A node that missed a trimmed prefix learns the trim point 6: it jumps
    // its chosen prefix to 5, raises its floor to 6, and keeps its promise
    // (#180's rule).
    let mut n = node(1, &[0, 1, 2]);
    assert_eq!(n.hard_state().chosen_index, None);
    let promised = n.hard_state().max_promised_ballot;

    // A trim point is taken only as the answer to a request.
    let _ = n.catch_up_request(Slot(0));
    n.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(6),
        state: crate::journal::JournalState {
            leader: Some(LeaderUuid(7)),
            term: 1,
            next_seq: Seq(4),
            first_seq: Seq(2),
            clients: std::collections::BTreeMap::default(),
        },
    });
    assert_eq!(
        n.hard_state().chosen_index,
        Some(Slot(5)),
        "jumped to one below the trim point"
    );
    assert_eq!(n.acceptor().first_slot(), Slot(6), "the floor is the point");
    assert_eq!(
        n.hard_state().max_promised_ballot,
        promised,
        "a trim-point jump never moves the promise"
    );
    assert_eq!(
        n.replica().journal().next_seq,
        Seq(4),
        "the journal state below the point is adopted"
    );

    let r = n.ready();
    assert!(
        r.writes().iter().any(|w| matches!(
            w,
            WriteOp::TrimmedTo { point, .. } if *point == Slot(6)
        )),
        "the jump surfaced a durable WriteOp::TrimmedTo"
    );
    assert!(
        r.committed().is_empty(),
        "a jump walks nothing: the slots below the point are gone"
    );
    r.advance();

    // A stale point at or below our floor is ignored.
    n.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(4),
        state: crate::journal::JournalState::default(),
    });
    assert_eq!(n.hard_state().chosen_index, Some(Slot(5)));
    assert_eq!(n.acceptor().first_slot(), Slot(6));
}

/// A trim-point jump must re-drive the contiguous walk: a `Commit` learned
/// out of order can already sit in `chosen` just above the point, and
/// without the walk the node freezes at `point - 1` forever — catch-up loops
/// (`mark_chosen`'s already-chosen early return never re-drives either), and
/// if the node later leads, its read fence sits above its prefix so no read
/// ever confirms.
#[test]
fn a_trim_point_jump_advances_over_an_out_of_order_chosen_slot() {
    let mut x = node(0, &[0, 1, 2]);

    // Slot 10 arrives out of order (reordered/duplicated `Commit`): chosen,
    // but far above the (empty) contiguous prefix.
    x.step(commit(2, ballot(3, 2), 10, ucmd(1, 1, 0xAA)));
    let _ = drain(&mut x);
    assert_eq!(x.hard_state().chosen_index, None, "nothing contiguous yet");
    assert!(x.replica.is_chosen(Slot(10)));

    // A peer answers the below-floor catch-up with its trim point 10.
    // A trim point is taken only as the answer to a request.
    let _ = x.catch_up_request(Slot(0));
    x.step(Message::TrimmedTo {
        from: NodeId(2),
        point: Slot(10),
        state: crate::journal::JournalState::default(),
    });
    let _ = drain(&mut x);

    assert_eq!(
        x.hard_state().chosen_index,
        Some(Slot(10)),
        "the walk resumed over the out-of-order chosen slot at the point"
    );
    assert_eq!(
        x.replica().chosen_gap(),
        None,
        "no stranded chosen slot survives the jump"
    );
}

/// A leader that never saw its successor's `Prepare` learns the
/// successor's `Commit`s: its promise moves, its role does not. Among them
/// is a `Truncate` whose apply compacts its floor past its own allocator
/// frontier; the frontier follows the acceptor floor up
/// (`raise_acceptor_floor`), and the passed ballot alone refuses a client
/// `Write`.
fn stale_leader_whose_floor_passed_its_frontier() -> [ColocatedNode; 3] {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let _ = nodes[0].propose_anonymous_control(Control::SetLeader {
        new: LeaderUuid(1),
        old: None,
    });
    pump(&mut nodes, 0);
    for seq in 0..3u64 {
        let _ = nodes[0].propose_entry(Entry {
            leader: LeaderUuid(1),
            seq: Seq(seq),
            records: vec![val(u8::try_from(seq).expect("small"))],
        });
        pump(&mut nodes, 0);
    }
    let frontier = nodes[0].proposer().next_slot();
    assert_eq!(frontier, Slot(4));

    // Node 1 campaigns and wins with {1, 2}; node 0 never sees the Prepare.
    campaign(&mut nodes[1]);
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    assert!(nodes[1].is_leader(), "node 1 won without node 0");
    assert!(nodes[0].is_leader(), "node 0 still believes it leads");
    nodes[1].set_election_timeout(NO_CHECK_QUORUM);

    // Node 1 decides two writes and a Truncate past everything node 0
    // allocated. Node 0 receives only the Commits (no Accept, no beat).
    let only_commits =
        |to: NodeId, m: &Message| to != NodeId(0) || matches!(m, Message::Commit { .. });
    for seq in 3..5u64 {
        let _ = nodes[1].propose_entry(Entry {
            leader: LeaderUuid(1),
            seq: Seq(seq),
            records: vec![val(u8::try_from(seq).expect("small"))],
        });
        let q = drain(&mut nodes[1]);
        deliver_filtered(&mut nodes, q, only_commits);
    }
    let r = nodes[1].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(5),
        seen: Seq(u64::MAX),
    });
    assert!(matches!(r, ProposeResult::Accepted(_)));
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, only_commits);

    assert!(nodes[0].is_leader(), "node 0 is a still-Leader");
    assert!(
        nodes[0].ballot() < nodes[0].acceptor().promised(),
        "node 0's promise passed its ballot"
    );
    assert!(
        nodes[0].acceptor().first_slot() > Slot(4),
        "node 0's floor passed its old allocator frontier"
    );
    assert!(
        nodes[0].acceptor().first_slot() <= nodes[0].proposer().next_slot(),
        "node 0's frontier followed its floor: floor {:?}, frontier {:?}",
        nodes[0].acceptor().first_slot(),
        nodes[0].proposer().next_slot()
    );
    nodes
}

#[test]
fn a_leadership_a_higher_ballot_passed_proposes_nothing() {
    let mut nodes = stale_leader_whose_floor_passed_its_frontier();
    // Seed 935391525055755403 on merge(a2ec3f7, 55b319d): this Write panicked.
    let r = nodes[0].propose_entry(entry(1, 9, 99));
    assert!(
        matches!(r, ProposeResult::NotLeader(_)),
        "a leadership a higher ballot passed proposes nothing, got {r:?}"
    );
}

/// A leadership a higher ballot passed fills no watermark: a peer's
/// `PreReadAck` that names a vote far past its frontier opens no `Noop`,
/// because its allocator may sit below the floor (the guard of
/// `fill_to_watermark` that `propose_command` refuses after).
#[test]
fn a_leadership_a_higher_ballot_passed_fills_no_watermark() {
    let mut nodes = stale_leader_whose_floor_passed_its_frontier();
    assert!(
        nodes[0].leadership_settled(),
        "node 0 is settled: only its passed ballot stops the fill"
    );
    let fills = nodes[0].counters().watermark_fills;
    let frontier = nodes[0].proposer().next_slot();
    nodes[0].step(Message::PreReadAck {
        from: NodeId(1),
        ctx: 77,
        watermark: Some(Slot(100)),
        config_since: None,
    });
    assert_eq!(
        nodes[0].counters().watermark_fills,
        fills,
        "a passed leadership opens no fill"
    );
    assert_eq!(
        nodes[0].proposer().next_slot(),
        frontier,
        "a passed leadership allocates nothing"
    );
}

/// A follower behind the beats pulls from the beat's sender, and once its
/// pulls at one chosen index outlast the fallback it asks the whole pool;
/// a beat with no gap starts the count over.
#[test]
fn a_stalled_pull_asks_the_whole_pool_after_the_fallback() {
    let mut n = node(1, &[0, 1, 2]);
    n.set_election_timeout(1);
    let beat = |commit: Option<Slot>| Message::Heartbeat {
        from: NodeId(0),
        ballot: ballot(1, 0),
        commit,
        config: None,
        fence: None,
        gc_floor: None,
        floor: Slot(0),
    };
    let pulls = |n: &mut ColocatedNode, commit: Option<Slot>| -> Vec<NodeId> {
        n.step(beat(commit));
        drain(n)
            .into_iter()
            .filter(|(_, m)| matches!(m, Message::CatchUpRequest { .. }))
            .map(|(to, _)| to)
            .collect()
    };
    for _ in 0..crate::node::PULL_FALLBACK_BEATS {
        assert_eq!(pulls(&mut n, Some(Slot(5))), vec![NodeId(0)]);
    }
    let all = pulls(&mut n, Some(Slot(5)));
    assert!(all.len() > 1, "the whole pool is asked: {all:?}");
    // A beat with no gap resets the count: the next pulls ask the sender.
    assert_eq!(pulls(&mut n, None), Vec::new());
    for _ in 0..crate::node::PULL_FALLBACK_BEATS {
        assert_eq!(pulls(&mut n, Some(Slot(5))), vec![NodeId(0)]);
    }
}

/// The pull count belongs to one chosen index: a follower that learns a slot
/// between two pulls starts the count over and keeps asking the sender.
#[test]
fn a_pull_at_a_new_chosen_index_starts_the_count_over() {
    let mut n = node(1, &[0, 1, 2]);
    n.set_election_timeout(1);
    let pulls = |n: &mut ColocatedNode| -> Vec<NodeId> {
        n.step(beat(0, ballot(1, 0)).commit(Some(Slot(5))));
        drain(n)
            .into_iter()
            .filter(|(_, m)| matches!(m, Message::CatchUpRequest { .. }))
            .map(|(to, _)| to)
            .collect()
    };
    for _ in 0..crate::node::PULL_FALLBACK_BEATS {
        assert_eq!(pulls(&mut n), vec![NodeId(0)]);
    }
    n.step(commit(0, ballot(1, 0), 0, ucmd(7, 7, 1)));
    let _ = drain(&mut n);
    assert_eq!(n.hard_state().chosen_index, Some(Slot(0)));
    for _ in 0..crate::node::PULL_FALLBACK_BEATS {
        assert_eq!(pulls(&mut n), vec![NodeId(0)], "the count started over");
    }
    assert!(pulls(&mut n).len() > 1, "the fallback still comes");
}

/// A follower ahead of a beat replays what the sender misses, from one past
/// the sender's chosen index; a beat at its own chosen index asks nothing.
#[test]
fn a_follower_ahead_replays_from_past_the_beat_s_commit() {
    let mut nodes = cluster_with_three_chosen();
    let replay = |n: &mut ColocatedNode, commit: Option<Slot>| -> Vec<Slot> {
        n.step(beat(0, n.hard_state().max_promised_ballot).commit(commit));
        drain(n)
            .into_iter()
            .filter_map(|(_, m)| match m {
                Message::CatchUpResponse { entries, .. } => Some(entries.into_keys()),
                _ => None,
            })
            .flatten()
            .collect()
    };
    assert_eq!(replay(&mut nodes[1], Some(Slot(0))), vec![Slot(1), Slot(2)]);
    nodes[1].step(beat(0, nodes[1].hard_state().max_promised_ballot).commit(Some(Slot(2))));
    assert!(
        !drain(&mut nodes[1]).iter().any(|(_, m)| matches!(
            m,
            Message::CatchUpResponse { .. } | Message::TrimmedTo { .. }
        )),
        "a beat at the follower's own chosen index asks no replay"
    );
}

/// A trim-point jump during a campaign moves the floor past a slot that a
/// promise reported faulty: the won leadership's repair probe leaves that
/// slot out, so a late promise that holds the slot decides nothing below
/// the floor.
#[test]
fn a_jump_during_a_campaign_keeps_its_slot_out_of_the_repair_probe() {
    let mut c = node(0, &[0, 1, 2, 3, 4]);
    campaign(&mut c);
    let b = c.ballot;
    let _ = drain(&mut c);
    c.step(promise(1, b).faulty(BTreeMap::from([(Slot(0), ballot(1, 4))])));
    let _ = c.catch_up_request(Slot(0));
    c.step(Message::TrimmedTo {
        from: NodeId(4),
        point: Slot(1),
        state: crate::journal::JournalState::default(),
    });
    assert_eq!(c.acceptor().first_slot(), Slot(1));
    c.step(promise(2, b));
    assert!(c.is_leader(), "promises of 0, 1 and 2 elect node 0");
    assert!(
        c.proposer().probe().is_none(),
        "the only faulty slot lies below the floor: nothing is blocked"
    );
    assert_eq!(c.counters().blocked_repairs, 0);
    c.step(promise(3, b).accepted(BTreeMap::from([(Slot(0), (ballot(1, 4), Command::Noop))])));
    assert!(c.is_leader());
    assert!(c.proposer().probe().is_none());
}

/// A compaction during a campaign moves the floor past a slot that a
/// promise reported faulty: the candidate learns the slots chosen at a
/// lower ballot, one of them a decided `Truncate`, and the won
/// leadership's repair probe leaves the slot out.
#[test]
fn a_compaction_during_a_campaign_keeps_its_slot_out_of_the_repair_probe() {
    let mut c = node(4, &[0, 1, 2, 3, 4]);
    campaign(&mut c);
    let b = c.ballot;
    let low = ballot(b.round, 1);
    assert!(low < b);
    let _ = drain(&mut c);
    c.step(promise(1, b).faulty(BTreeMap::from([(Slot(1), low)])));
    let commands = [
        crate::test_support::control_command(Control::SetLeader {
            new: LeaderUuid(1),
            old: None,
        }),
        crate::test_support::write_command(Entry {
            leader: LeaderUuid(1),
            seq: Seq(0),
            records: vec![val(0)],
        }),
        crate::test_support::write_command(Entry {
            leader: LeaderUuid(1),
            seq: Seq(1),
            records: vec![val(1)],
        }),
        crate::test_support::control_command(Control::Truncate {
            leader: LeaderUuid(1),
            up_to: Seq(1),
            seen: Seq(u64::MAX),
        }),
    ];
    for (slot, command) in (0u64..).zip(commands) {
        c.step(Message::Commit {
            from: Party::Node(NodeId(1)),
            ballot: low,
            slot: Slot(slot),
            command,
        });
    }
    assert_eq!(c.role, NodeRole::Candidate, "the campaign is still open");
    assert!(c.acceptor().first_slot() >= Slot(2));
    c.step(promise(2, b));
    assert!(c.is_leader(), "promises of 4, 1 and 2 elect node 4");
    assert!(
        c.proposer().probe().is_none(),
        "the only faulty slot lies below the floor: nothing is blocked"
    );
    c.step(promise(3, b).accepted(BTreeMap::from([(Slot(1), (low, Command::Noop))])));
    assert!(c.is_leader());
    assert!(c.proposer().probe().is_none());
}

/// A replay page stops at the byte budget of its server
/// (`Limits::page_bytes`): one entry per page when the budget holds one,
/// and the first entry always crosses, even above the budget.
#[test]
fn a_replay_page_stops_at_its_byte_budget() {
    use crate::types::Weigh;
    let weight = crate::test_support::write_command(entry(1, 1, 10)).weight();
    let replay_under = |page_bytes: u64| -> Vec<Slot> {
        let limits = Limits {
            page_bytes,
            ..Limits::DEFAULT
        };
        let mut nodes: [ColocatedNode; 3] =
            std::array::from_fn(|i| limited_node(i as u64, &[0, 1, 2], limits));
        make_leader(&mut nodes, 0);
        for (seq, b) in [(1u64, 10u8), (2, 20), (3, 30)] {
            let _ = nodes[0].propose_entry(entry(1, seq, b));
            pump(&mut nodes, 0);
        }
        let n = &mut nodes[1];
        n.step(beat(0, n.hard_state().max_promised_ballot).commit(Some(Slot(0))));
        drain(n)
            .into_iter()
            .filter_map(|(_, m)| match m {
                Message::CatchUpResponse { entries, .. } => Some(entries.into_keys()),
                _ => None,
            })
            .flatten()
            .collect()
    };
    assert_eq!(replay_under(u64::MAX), vec![Slot(1), Slot(2)]);
    assert_eq!(replay_under(2 * weight), vec![Slot(1), Slot(2)]);
    assert_eq!(
        replay_under(2 * weight - 1),
        vec![Slot(1)],
        "one byte short"
    );
    assert_eq!(replay_under(1), vec![Slot(1)], "the first entry crosses");
}
