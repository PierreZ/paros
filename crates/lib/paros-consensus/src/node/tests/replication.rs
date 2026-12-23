use super::*;

#[test]
fn follower_resets_election_clock_on_leader_traffic() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    // Arm node 1 with a timeout of 3 ticks. It ages two ticks (still Follower),
    // then leader contact (a streamed Accept) resets its clock, so two more
    // ticks still leave it a Follower. Without the reset it would have hit 3.
    nodes[1].set_election_timeout(3);
    nodes[1].tick();
    nodes[1].tick();
    assert_eq!(
        nodes[1].role(),
        NodeRole::Follower,
        "two ticks is under the timeout"
    );
    let r = nodes[0].propose_entry(entry(1, 1, 9));
    assert!(matches!(r, ProposeResult::Accepted(_)));
    pump(&mut nodes, 0);
    nodes[1].tick();
    nodes[1].tick();
    assert_eq!(
        nodes[1].role(),
        NodeRole::Follower,
        "leader contact reset the clock, so it still has not timed out"
    );
}

#[test]
fn a_leader_without_an_ack_quorum_steps_down_after_its_window() {
    // Pins the #95 CheckQuorum contract after its sim red→green (23 zombie
    // seeds, e.g. 901969623722906706): an isolated leader must not stay
    // Leader past an ack-quorum-less election-timeout window.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    nodes[0].set_election_timeout(3);
    // Tick without ever delivering the beats (a fully partitioned leader):
    // the first window may have been pre-credited by `make_leader`'s
    // delivered beat, so demotion lands within two windows at the latest.
    let mut demoted_at = None;
    for i in 0..10 {
        nodes[0].tick();
        let _ = drain(&mut nodes[0]);
        if !nodes[0].is_leader() {
            demoted_at = Some(i);
            break;
        }
    }
    let at = demoted_at.expect("an isolated leader demotes itself (CheckQuorum)");
    // Negative space: a window that closed with no quorum is not held.
    // (`make_leader`'s delivered beat may have held the first one.)
    assert!(
        nodes[0].counters().quorum_windows_held <= 1,
        "an isolated leader holds no window past the pre-credited one"
    );
    assert!(at <= 6, "within two ack windows, demoted at tick {at}");
    assert_eq!(nodes[0].role(), NodeRole::Follower);
    assert_eq!(nodes[0].counters().quorum_lost_step_downs, 1);
    assert!(
        nodes[0].needs_election_timeout(),
        "the demoted leader re-enters the ordinary election path"
    );
}

/// The tick (0-based) at which an otherwise cut-off leader demotes itself,
/// when one `Accepted` from node 1 at its ballot, held in flight, reaches it
/// just before tick `late` (`None`: it never arrives).
fn demotion_tick_with_late_accepted(late: Option<u64>) -> u64 {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let r = nodes[0].propose_entry(entry(1, 1, 9));
    assert!(matches!(r, ProposeResult::Accepted(_)));
    // The Accept reaches node 1 only; its Accepted is held in flight.
    let accept = drain(&mut nodes[0])
        .into_iter()
        .find(|(to, m)| *to == NodeId(1) && matches!(m, Message::Accept { .. }))
        .expect("the leader streams the Accept to node 1");
    step_at(&mut nodes, accept.0, accept.1);
    let mut accepted: Vec<Message> = drain(&mut nodes[1])
        .into_iter()
        .filter(|(to, m)| *to == NodeId(0) && matches!(m, Message::Accepted { .. }))
        .map(|(_, m)| m)
        .collect();
    assert_eq!(accepted.len(), 1, "node 1 accepts at the leader's ballot");
    nodes[0].set_election_timeout(4);
    for i in 0..40 {
        if late == Some(i) {
            nodes[0].step(accepted.pop().expect("one Accepted in flight"));
        }
        nodes[0].tick();
        let _ = drain(&mut nodes[0]);
        if !nodes[0].is_leader() {
            return i;
        }
    }
    panic!("a cut-off leader demotes itself (CheckQuorum)");
}

#[test]
fn a_late_accepted_refills_the_check_quorum_window_like_a_beat_ack() {
    // An `Accepted` at the leader's ballot credits the `CheckQuorum` window
    // exactly like a `HeartbeatAck` (`node/phase2.rs`), however late it
    // arrives. The deposed-leader oracle in paros-sim measures its clock
    // from the last such ack: it must count `Accepted` too, or a late one
    // keeps a deposed leader one window past the oracle's budget (seed
    // 3803511711107086380 on #842 (remove role slots)).
    let without = demotion_tick_with_late_accepted(None);
    let late = without.saturating_sub(1);
    let with = demotion_tick_with_late_accepted(Some(late));
    assert!(
        with > without,
        "the late Accepted kept the window full: demoted at {with}, not {without}"
    );
    assert!(
        with <= late + 2 * 4,
        "within two windows of the last ack: demoted at {with}, ack at {late}"
    );
}

#[test]
fn a_leader_hearing_acks_keeps_leadership_across_windows() {
    // The healthy half of CheckQuorum: every delivered beat is acked by both
    // followers, so the window refills each time it closes and leadership is
    // never disturbed.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    nodes[0].set_election_timeout(2);
    for _ in 0..8 {
        nodes[0].tick();
        pump(&mut nodes, 0); // beats out, acks back, window credited
        assert!(nodes[0].is_leader(), "a reachable leader never demotes");
    }
    assert_eq!(nodes[0].counters().quorum_lost_step_downs, 0);
    // Every window closed with an ack quorum, and each is counted held:
    // eight ticks of two-tick windows (the driver's election backoff
    // reads it as a settlement).
    assert!(
        nodes[0].counters().quorum_windows_held >= 3,
        "a followed leader holds its windows: {}",
        nodes[0].counters().quorum_windows_held
    );
}

#[test]
fn voluntary_step_down_resigns_and_drops_the_volatile_leadership_state() {
    // The public [`ColocatedNode::step_down`] half of the same property: a leader that
    // resigns of its own accord (no deposing Prepare, no crash) keeps every
    // durable commitment — the promised ballot and the accepted log — and drops
    // exactly the volatile leadership state: the in-flight Phase-2 rounds and the
    // standing authority. This is the primitive the simulation drives to
    // make a never-re-sent hole permanent (#54) and to create election churn.
    let mut nodes = cluster_with_three_chosen();
    let promise_before = nodes[0].hard_state().max_promised_ballot;
    let ballot_before = nodes[0].ballot();

    nodes[0].propose_entry(entry(9, 1, 90));
    let _ = drain(&mut nodes[0]);
    // Snapshot the log *after* the proposal self-accepted into slot 3: that
    // accept is durable and must survive the resignation too.
    let log_before = nodes[0].acceptor().records().clone();
    assert!(
        !nodes[0].proposer.rounds().by_slot().is_empty(),
        "a Phase-2 round is in flight"
    );

    nodes[0].step_down();

    assert!(!nodes[0].is_leader(), "the leader resigned");
    assert_eq!(nodes[0].role(), NodeRole::Follower);
    assert_eq!(
        nodes[0].leader(),
        None,
        "it resigned rather than handing over, so it knows no leader"
    );
    assert!(
        nodes[0].proposer.rounds().by_slot().is_empty(),
        "the volatile in-flight rounds go with the leadership — this is what makes \
         a hole below a decided slot permanent"
    );
    assert!(
        nodes[0].needs_election_timeout(),
        "it asks the driver for a fresh randomized election timeout"
    );
    assert_eq!(
        nodes[0].hard_state().max_promised_ballot,
        promise_before,
        "the durable promise never regresses on a step-down"
    );
    assert_eq!(
        nodes[0].ballot(),
        ballot_before,
        "and its operating ballot is unchanged"
    );
    assert_eq!(
        *nodes[0].acceptor().records(),
        log_before,
        "the accepted log is durable state, untouched"
    );

    // Idempotent, and a no-op on a node that never led.
    nodes[0].step_down();
    nodes[1].step_down();
    assert!(!nodes[1].is_leader());
    assert!(
        drain(&mut nodes[1]).is_empty(),
        "a non-leader resigns silently"
    );
}

#[test]
fn a_lost_accept_heals_by_a_new_round_not_a_re_send() {
    // The leader never re-sends an `Accept` (`node/recover.rs`): a round
    // whose `Accept`s were all lost stays pending while the leader's
    // election clock has not run out, and one election timeout later the
    // leader opens a new round, whose Phase 1 reports its own vote and
    // re-proposes the command, which decides it.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    // Slot 0: healthy.
    nodes[0].propose_entry(entry(1, 1, 10));
    pump(&mut nodes, 0);

    // Slot 1: every `Accept` is lost, so the round is pending on the leader alone.
    nodes[0].propose_entry(entry(1, 2, 20));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |_, msg| {
        !matches!(msg, Message::Accept { .. })
    });

    // Beat for a while under the test's long election timeout. The beats
    // keep the followers from campaigning, so nothing else heals the slot.
    for _ in 0..5 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    assert_eq!(
        chosen_at(&nodes[1], 1),
        None,
        "no re-send, so the follower never even saw slot 1"
    );
    assert_eq!(
        nodes[0].hard_state().chosen_index,
        Some(Slot(0)),
        "and the leader's own prefix is frozen one below the pending slot"
    );

    // One election timeout with the round open, and the leader opens a
    // new round that decides it. It asks for a new timeout, as after a
    // campaign that it lost.
    assert_eq!(nodes[0].log_stalled_for(), 5);
    nodes[0].set_election_timeout(2);
    assert!(!nodes[0].needs_election_timeout());
    for _ in 0..2 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    assert_eq!(nodes[0].counters().recover_rounds, 1);
    assert!(nodes[0].needs_election_timeout());
    assert!(nodes[0].is_leader(), "the new round won");
    nodes[0].advance_recovery();
    pump(&mut nodes, 0);
    assert_eq!(
        chosen_at(&nodes[1], 1),
        Some(val(20)),
        "the new round re-proposed the leader's own vote"
    );
    assert_eq!(
        nodes[0].hard_state().chosen_index,
        Some(Slot(1)),
        "the prefix walks past it"
    );
    assert!(!nodes[0].has_pending_accepts());
}

#[test]
fn a_step_down_makes_a_never_re_sent_hole_permanent_until_the_noop_fill() {
    // The #54 arc built entirely from the two public decisions the simulation
    // perturbs — no crash, no packet-loss emulation at the protocol layer. The
    // driver skips the re-send of slot 1 (safe, pure optimization loss) while slot
    // 2 decides normally, and then the leader resigns (also safe). The volatile
    // `proposer` map goes with the leadership, so nothing will ever re-propose
    // slot 1 — and a promise quorum that never saw it steps clean over it. The
    // `Command::Noop` gap fill is the only thing that closes it.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    // Slot 0: healthy.
    nodes[0].propose_entry(entry(1, 1, 10));
    pump(&mut nodes, 0);

    // Slot 1: its `Accept`s are lost and the driver never re-sends it.
    nodes[0].propose_entry(entry(1, 2, 20));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |_, msg| {
        !matches!(msg, Message::Accept { .. })
    });

    // Slot 2: reaches node 1, so the {0,1} quorum decides it — an *undecided* slot
    // now sits below a *decided* one.
    nodes[0].propose_entry(entry(1, 3, 30));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, msg| {
        !(matches!(msg, Message::Accept { .. }) && to == NodeId(2))
    });
    assert_eq!(chosen_at(&nodes[1], 2), Some(val(30)));

    // The leader resigns. Slot 1 lived only in its volatile `proposer` map.
    nodes[0].step_down();
    assert!(
        nodes[0].proposer.rounds().by_slot().is_empty(),
        "the only record that slot 1 was still being proposed is gone"
    );

    // Nodes 1 and 2 elect; neither ever saw slot 1, so `Election::recovered` holds
    // slot 2 alone and `next_slot` jumps over the hole.
    campaign(&mut nodes[1]);
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    assert!(nodes[1].is_leader());
    assert_eq!(
        nodes[1].counters().election_gap_fills,
        1,
        "the new leader found the hole the quorum never reported and filled it"
    );

    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    assert_eq!(
        nodes[1].hard_state().chosen_index,
        Some(Slot(2)),
        "the frozen prefix walks past the filled hole"
    );
    assert_eq!(
        nodes[1].replica().chosen_gap(),
        None,
        "nothing is stranded any more"
    );
}
