use super::*;
use crate::contract::AcceptorWrite;
use crate::membership::ProxyId;

#[test]
fn promise_and_accept_batches_require_fsync() {
    // An acceptor promoting its promise on a higher Prepare must fsync before it
    // replies Promise.
    let mut n = node(0, &[0, 1, 2]);
    n.step(prepare(1, ballot(3, 1)));
    assert!(
        drain_writes(&mut n).iter().any(WriteOp::needs_sync),
        "a promise-raise must fsync before Promise is sent"
    );

    // An acceptor accepting a value must fsync before it replies Accepted.
    n.step(accept(1, ballot(3, 1), 0, ucmd(1, 1, 9)));
    assert!(
        drain_writes(&mut n).iter().any(WriteOp::needs_sync),
        "an accepted-append must fsync before Accepted is sent"
    );
}

/// The same `Accept` again needs no write: the vote is durable. The answer
/// leaves all the same, because the first one can be lost.
#[test]
fn an_accept_for_a_vote_it_holds_is_answered_with_no_write() {
    let mut n = node(0, &[0, 1, 2]);
    for round in 0..2 {
        n.step(accept(1, ballot(3, 1), 0, ucmd(1, 1, 9)));
        let wrote = n.ready().writes().iter().any(WriteOp::needs_sync);
        assert_eq!(wrote, round == 0, "round {round}");
        let out = drain(&mut n);
        assert!(
            matches!(out.as_slice(), [(_, Message::Accepted { .. })]),
            "round {round}: {out:?}"
        );
    }
    // The same command at a higher ballot is another vote.
    n.step(accept(2, ballot(4, 2), 0, ucmd(1, 1, 9)));
    assert!(drain_writes(&mut n).iter().any(WriteOp::needs_sync));
}

/// A leader votes when it opens a round. The `Accept` that its proxy leader sends
/// to every acceptor reaches it too, and costs no second write.
#[test]
fn a_leader_writes_its_vote_once_with_proxy_leaders() {
    let mut storage = MemStorage::for_node(0, &[0]);
    storage.config.proxy_count = 2;
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    n.set_election_timeout(5);
    for _ in 0..10 {
        n.tick();
        let _ = drain(&mut n);
    }
    assert!(n.is_leader(), "a lone acceptor elects itself");
    let _ = n.propose_entry(entry(1, 1, 10));
    let votes = |writes: Vec<WriteOp>| {
        let vote =
            |op: &WriteOp| matches!(op, WriteOp::Acceptor(AcceptorWrite::AppendAccepted { .. }));
        writes.iter().filter(|op| vote(op)).count()
    };
    assert_eq!(votes(drain_writes(&mut n)), 1);
    let (slot, (at, command)) = n
        .acceptor()
        .records()
        .last_key_value()
        .map(|(slot, record)| (*slot, record.clone()))
        .expect("its vote");
    let mut from_proxy = accept(0, at, slot.0, command);
    if let Message::Accept { reply_to, .. } = &mut from_proxy {
        *reply_to = Party::Proxy(ProxyId(0));
    }
    n.step(from_proxy);
    assert!(
        n.pending_messages
            .iter()
            .any(|(_, m)| matches!(m, Message::Accepted { .. })),
        "the vote goes to the proxy leader"
    );
    assert_eq!(votes(drain_writes(&mut n)), 0);
}

#[test]
fn acceptor_rejects_below_promised_ballot() {
    let mut n = node(0, &[0, 1, 2]);
    n.step(prepare(1, ballot(5, 1)));
    let _ = drain(&mut n);
    n.step(accept(2, ballot(3, 2), 0, ucmd(1, 1, 9)));
    assert!(
        !n.acceptor().records().contains_key(&Slot(0)),
        "must not accept below the promised ballot"
    );
    let out = drain(&mut n);
    assert!(matches!(out.as_slice(), [(_, Message::Nack { .. })]));
}

/// SDD regression for the "stale chosen value resurrected on restart" bug, first
/// proven as a DST safety-oracle violation under crash/restart chaos. A node holds
/// a stale lower-ballot accept from a failed earlier ballot, then learns via
/// `Commit` that a *different* value was chosen for that slot. A restart
/// rebuilds `chosen` from the learned log, never from the votes, so the stale
/// vote stays a vote (an acceptor only votes) and the chosen value comes back.
#[test]
fn chosen_value_survives_restart_over_a_stale_accept() {
    let mut n = node(0, &[0, 1, 2]);

    // Accept a value at a low ballot that is never chosen (its proposer died
    // before reaching a quorum); this node was the only acceptor.
    n.step(accept(1, ballot(1, 1), 0, ucmd(9, 9, 1)));

    // Learn a DIFFERENT value was chosen for slot 0 at a higher ballot (this node
    // was not in the choosing quorum, so it never accepted that value).
    n.step(commit(2, ballot(2, 2), 0, ucmd(7, 7, 2)));
    assert_eq!(
        chosen_at(&n, 0),
        Some(val(2)),
        "learns the chosen value live"
    );

    // Restart: rebuild from the durable state (scalars + accepted log).
    let storage = MemStorage::from_node(&n);
    let restarted = ColocatedNode::new(&storage, Limits::DEFAULT);

    assert_eq!(
        chosen_at(&restarted, 0),
        Some(val(2)),
        "restart must rebuild the chosen value, not the stale never-chosen accept"
    );
    // The retained bytes read back at boot: the same records, the same sum.
    assert_eq!(
        restarted.retained_bytes(),
        n.retained_bytes(),
        "a reboot reads the retained bytes back"
    );
    assert_eq!(
        n.retained_bytes(),
        2,
        "the stale vote and the learned record weigh one byte each"
    );
    assert_eq!(
        restarted
            .acceptor()
            .record(Slot(0))
            .and_then(|(_, c)| crate::test_support::only_write(c))
            .map(|e| e.records[0].clone()),
        Some(val(1)),
        "a learn writes no vote: the stale vote stays as it was cast"
    );
}

#[test]
fn prepare_below_floor_is_nacked_not_promised() {
    let mut nodes = cluster_with_three_chosen();
    let n = &mut nodes[0];
    n.raise_acceptor_floor(Slot(2));
    let _ = drain(n);
    let promise_before = n.hard_state().max_promised_ballot;

    // A higher ballot that would normally win a promise, but its from_slot is
    // below our floor: those slots are chosen and we dropped their votes.
    n.step(prepare(1, ballot(9, 1)));
    let out = drain(n);
    assert!(
        matches!(out.as_slice(), [(_, Message::Nack { slot, .. })] if *slot == Slot(0)),
        "a below-floor prepare is nacked, not promised"
    );
    assert_eq!(
        n.hard_state().max_promised_ballot,
        promise_before,
        "a below-floor prepare must not raise the promise (else a blind laggard deposes the leader)"
    );
}

#[test]
fn accept_below_floor_is_ignored() {
    let mut nodes = cluster_with_three_chosen();
    let n = &mut nodes[0];
    n.raise_acceptor_floor(Slot(3)); // the votes of the whole prefix go
    let _ = drain(n);

    n.step(accept(1, ballot(9, 1), 1, ucmd(1, 1, 99)));
    let out = drain(n);
    assert!(
        out.is_empty(),
        "a below-floor accept is ignored: no Accepted and no Nack"
    );
    assert!(
        !n.acceptor().records().contains_key(&Slot(1)),
        "a below-floor accept records nothing"
    );
}

/// A `Prepare` whose ballot names a node outside the pool, or an `Accept`
/// whose reply party is outside it, is ignored whole: no promise moves and
/// nothing is answered.
#[test]
fn a_message_naming_a_stranger_is_ignored() {
    let mut n = node(1, &[0, 1, 2]);
    let promised = n.hard_state().max_promised_ballot;
    n.step(prepare(0, ballot(4, 9)));
    assert!(
        drain(&mut n).is_empty(),
        "no promise to a stranger's ballot"
    );
    assert_eq!(n.hard_state().max_promised_ballot, promised);
    n.step(Message::Accept {
        reply_to: Party::Node(NodeId(9)),
        leader: NodeId(0),
        ballot: ballot(4, 0),
        slot: Slot(0),
        command: ucmd(1, 1, 9),
        config: None,
        chosen: Slot(0),
        column: None,
    });
    assert!(drain(&mut n).is_empty(), "no answer to a stranger");
    assert_eq!(n.hard_state().max_promised_ballot, promised);
    n.step(accept(0, ballot(4, 9), 0, ucmd(1, 1, 9)));
    assert!(drain(&mut n).is_empty(), "no accept of a stranger's ballot");
    assert_eq!(n.hard_state().max_promised_ballot, promised);
}

/// With `CheckQuorum` off (an election timeout of zero), a leader that
/// hears no ack keeps leading.
#[test]
fn a_leader_with_check_quorum_off_never_resigns() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    nodes[0].set_election_timeout(0);
    for _ in 0..10 {
        nodes[0].tick();
        let _ = drain(&mut nodes[0]);
    }
    assert!(nodes[0].is_leader());
}

/// A beat ack at a ballot other than the leader's own is no contact: a
/// leader that hears only stale acks resigns on `CheckQuorum`, and one that
/// hears acks at its ballot keeps leading.
#[test]
fn a_stale_beat_ack_does_not_hold_the_leadership() {
    for stale in [true, false] {
        let mut nodes = cluster::<3>();
        make_leader(&mut nodes, 0);
        let mine = nodes[0].ballot();
        let acked = if stale {
            Ballot {
                round: mine.round - 1,
                node: NodeId(1),
                step: 0,
            }
        } else {
            mine
        };
        nodes[0].set_election_timeout(3);
        for _ in 0..10 {
            nodes[0].tick();
            let _ = drain(&mut nodes[0]);
            for from in [1, 2] {
                nodes[0].step(Message::HeartbeatAck {
                    disk: None,
                    from: NodeId(from),
                    ballot: acked,
                    floor: None,
                    watermark: None,
                    chosen_watermark: Slot(0),
                    beat: 0,
                });
            }
        }
        assert_eq!(nodes[0].is_leader(), !stale, "stale acks: {stale}");
    }
}
