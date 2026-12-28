use super::*;
use crate::node::replication::SOON_TICKS;

#[test]
fn election_fires_after_timeout_and_becomes_candidate() {
    let mut n = node(0, &[0, 1, 2]);
    n.set_election_timeout(3);
    n.tick();
    n.tick();
    assert_eq!(n.role(), NodeRole::Follower, "not yet timed out");
    n.tick();
    assert_eq!(
        n.role(),
        NodeRole::Candidate,
        "election fired on the 3rd tick"
    );
    assert!(n.needs_election_timeout(), "driver must reseed the timeout");
    let out = drain(&mut n);
    // On the election timeout the candidate broadcasts a Prepare *and* a proactive
    // catch-up probe to each of the two peers (the probe heals a silently-behind
    // node that is not hearing a fresh leader commit): 4 messages total.
    let prepares: Vec<_> = out
        .iter()
        .filter(|(_, m)| matches!(m, Message::Prepare { from_slot, .. } if *from_slot == Slot(0)))
        .collect();
    let probes: Vec<_> = out
        .iter()
        .filter(|(_, m)| matches!(m, Message::CatchUpRequest { from_slot, .. } if *from_slot == Slot(0)))
        .collect();
    assert_eq!(prepares.len(), 2, "Prepare broadcast to the two peers");
    assert_eq!(probes.len(), 2, "catch-up probe broadcast to the two peers");
    assert_eq!(out.len(), 4, "only Prepare + catch-up probe are broadcast");
}

#[test]
fn promise_quorum_makes_leader() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    assert_eq!(nodes[0].role(), NodeRole::Leader);
    assert_eq!(nodes[0].leader(), Some(NodeId(0)));
}

/// Build the #54 wedge: slot 1 reaches the leader alone, slot 2 reaches a
/// follower and is chosen, then the leader dies and the survivors elect. Returns
/// the three nodes with node 1 freshly elected. The hole at slot 1 is what the
/// promise quorum {1,2} never saw — and what `next_slot` (3, from the recovered
/// slot 2) jumped clean over.
fn wedge_after_election() -> [ColocatedNode; 3] {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    // Slot 0: healthy, so every node's chosen prefix starts at slot 0.
    nodes[0].propose_entry(entry(1, 1, 10));
    pump(&mut nodes, 0);

    // Slot 1: every `Accept` is lost, so only the leader holds it. Undecided.
    nodes[0].propose_entry(entry(1, 2, 20));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |_, msg| {
        !matches!(msg, Message::Accept { .. })
    });
    assert!(
        nodes[0].has_pending_accepts(),
        "the driver can see that a re-send would do useful work"
    );

    // Slot 2: the `Accept` reaches node 1 only — enough for the {0,1} quorum, so
    // slot 2 *is* chosen and both followers learn it from the `Commit`.
    nodes[0].propose_entry(entry(1, 3, 30));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, msg| {
        !(matches!(msg, Message::Accept { .. }) && to == NodeId(2))
    });
    assert_eq!(
        chosen_at(&nodes[1], 2),
        Some(val(30)),
        "slot 2 is chosen even though slot 1 never left the leader"
    );

    // Node 0 dies. Node 1 campaigns; the promise quorum is {1,2}, neither of which
    // ever saw slot 1, so `Election::recovered` holds only slot 2.
    campaign(&mut nodes[1]);
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    assert!(nodes[1].is_leader(), "the survivors elected node 1");
    nodes
}

#[test]
fn election_fills_a_hole_the_promise_quorum_never_reported() {
    // Pins the #54 bug: `try_become_leader` used to re-propose only the slots in
    // `Election::recovered`, so a slot that reached the old leader alone — below a
    // later slot that *did* reach the promise quorum — was neither recovered nor
    // re-allocated (`next_slot` jumped over it). Nothing would ever propose it
    // again, freezing the contiguous chosen prefix one below it forever. The new
    // leader now fills it with a `Command::Noop`. `paros_sim::audit` catches this
    // in simulation (its chosen-gap check); this is the deterministic unit pin.
    let mut nodes = wedge_after_election();

    assert_eq!(
        nodes[1].counters().election_gap_fills,
        1,
        "the election found exactly one hole (slot 1) and filled it"
    );
    assert!(
        matches!(
            nodes[1].acceptor().records().get(&Slot(1)),
            Some((_, Command::Noop))
        ),
        "the hole was filled with a no-op, not a client value"
    );

    // The fill is an ordinary Phase-2 round: node 2 accepts it, the quorum decides,
    // and the frozen prefix finally walks past the hole.
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    assert_eq!(
        nodes[1].hard_state().chosen_index,
        Some(Slot(2)),
        "the chosen prefix advances over the filled hole to the recovered suffix"
    );
    assert_eq!(
        nodes[1].replica().chosen_gap(),
        None,
        "no chosen slot is stranded above the applied prefix any more"
    );

    // And the leader can serve fresh proposals past it, which is what the wedge
    // used to make impossible.
    nodes[1].propose_entry(entry(1, 4, 40));
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    assert_eq!(
        nodes[1].hard_state().chosen_index,
        Some(Slot(3)),
        "the log keeps growing after the fill"
    );
}

#[test]
fn new_leader_recovers_inflight_entry_under_its_ballot() {
    // 3-node cluster. Node 1 has accepted slot 0 at an old ballot but it was
    // never chosen. Node 2 wins a new election; its recovery must re-propose that
    // entry under node 2's higher ballot (gap fill / takeover).
    let mut nodes = cluster::<3>();
    let old = ballot(1, 0);
    let recovered = ucmd(5, 1, 99);
    nodes[1].step(accept(0, old, 0, recovered.clone()));
    let _ = drain(&mut nodes[1]); // Accepted reply, dropped (node 0 is gone)
    assert!(nodes[1].acceptor().records().contains_key(&Slot(0)));

    // Node 2 campaigns. Deliver only to node 1 (node 0 is partitioned).
    campaign(&mut nodes[2]);
    let q = drain(&mut nodes[2]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));

    assert!(nodes[2].is_leader(), "node 2 won with node 1's promise");
    // Node 2 re-proposed the recovered entry for slot 0 under its own ballot.
    let (b, e) = nodes[2]
        .acceptor()
        .records()
        .get(&Slot(0))
        .expect("slot 0 re-accepted");
    assert_eq!(
        e, &recovered,
        "recovered value re-proposed, not overwritten"
    );
    assert!(*b > old, "re-proposed under the new, higher ballot");
    assert_eq!(
        nodes[2].proposer().next_slot(),
        Slot(1),
        "next_slot is past the recovered slot"
    );
}

#[test]
fn recovery_picks_highest_ballot_value_per_slot() {
    // 5-node cluster (quorum 3): node 4 self + 2 promises. Two promises report
    // different values for slot 0 at different ballots; the higher-ballot value
    // must win the recovery merge.
    let mut n = node(4, &[0, 1, 2, 3, 4]);
    campaign(&mut n); // Candidate at ballot {1,4}, Prepare from_slot 0
    let _ = drain(&mut n);
    let camp = n.ballot();

    let low = (ballot(1, 0), ucmd(1, 1, 1));
    let high = (ballot(1, 3), ucmd(1, 1, 2));
    let mut acc_low = BTreeMap::new();
    acc_low.insert(Slot(0), low);
    let mut acc_high = BTreeMap::new();
    acc_high.insert(Slot(0), high.clone());
    n.step(promise(0, camp).accepted(acc_low));
    assert!(!n.is_leader(), "one promise short of quorum");
    n.step(promise(3, camp).accepted(acc_high));
    assert!(n.is_leader(), "quorum reached");
    let (_, e) = n
        .acceptor()
        .records()
        .get(&Slot(0))
        .expect("slot 0 re-accepted");
    assert_eq!(
        e, &high.1,
        "the highest-ballot accepted value is re-proposed"
    );
}

#[test]
fn nack_steps_a_candidate_down_instead_of_stalling() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n); // Candidate
    let _ = drain(&mut n);
    assert_eq!(n.role(), NodeRole::Candidate);
    let camp = n.ballot();
    n.step(Message::Nack {
        from: NodeId(1),
        ballot: camp,
        slot: Slot(0),
        floor: Slot(0),
    });
    assert_eq!(
        n.role(),
        NodeRole::Follower,
        "a Nack of our campaign steps us down (livelock fix)"
    );
    assert!(
        n.needs_election_timeout(),
        "and asks for a fresh randomized timeout"
    );
}

/// A below-floor Nack names the sender's acceptor floor: a candidate whose
/// floor lags raises its own, and its next campaign asks from there.
#[test]
fn a_nack_teaches_a_lagging_candidate_the_acceptor_floor() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let camp = n.ballot();
    n.step(Message::Nack {
        from: NodeId(1),
        ballot: camp,
        slot: Slot(0),
        floor: Slot(2),
    });
    assert_eq!(n.role(), NodeRole::Follower);
    assert_eq!(n.acceptor().first_slot(), Slot(2), "the floor follows");
    campaign(&mut n);
    let q = drain(&mut n);
    assert!(
        q.iter()
            .filter(|(_, m)| matches!(m, Message::Prepare { .. }))
            .all(|(_, m)| matches!(m, Message::Prepare { from_slot, .. } if *from_slot == Slot(2))),
        "the next campaign asks from the taught floor: {q:?}"
    );
    // A Nack from outside the pool teaches nothing.
    n.step(Message::Nack {
        from: NodeId(99),
        ballot: n.ballot(),
        slot: Slot(0),
        floor: Slot(5),
    });
    assert_eq!(n.acceptor().first_slot(), Slot(2));
}

/// Tick `n` under a long election timeout until it campaigns above `lost`,
/// at most `SOON_TICKS` ticks. Returns whether it did.
pub(super) fn campaigns_soon(n: &mut ColocatedNode, lost: Ballot) -> bool {
    n.set_election_timeout(100 * SOON_TICKS);
    for _ in 0..SOON_TICKS {
        n.tick();
    }
    n.ballot().round > lost.round
}

/// A campaign that asked from below a floor opens again after `SOON_TICKS`,
/// from the floor it learned. A `Nack` that teaches no floor speaks for a
/// higher ballot, so the node waits its whole election timeout. So does a
/// node that hears a leader or another campaign first, and one that
/// campaigned since.
#[test]
fn a_campaign_from_below_the_floor_opens_again_soon() {
    let nack = |ballot: Ballot, floor: u64| Message::Nack {
        from: NodeId(1),
        ballot,
        slot: Slot(0),
        floor: Slot(floor),
    };
    let lost = |floor: u64| {
        let mut n = node(0, &[0, 1, 2]);
        campaign(&mut n);
        let camp = n.ballot();
        n.step(nack(camp, floor));
        assert_eq!(n.role(), NodeRole::Follower);
        let _ = drain(&mut n);
        (n, camp)
    };
    let (mut taught, camp) = lost(2);
    assert!(campaigns_soon(&mut taught, camp), "it asked too low");
    // The second refusal at the same floor teaches nothing more.
    let camp = taught.ballot();
    taught.step(nack(camp, 2));
    let _ = drain(&mut taught);
    assert!(
        !campaigns_soon(&mut taught, camp),
        "one floor, one campaign"
    );

    let (mut refused, camp) = lost(0);
    assert!(!campaigns_soon(&mut refused, camp), "a duel waits");

    let (mut open, _) = lost(2);
    open.campaign();
    let _ = drain(&mut open);
    let camp = open.ballot();
    assert!(!campaigns_soon(&mut open, camp), "a campaign is open");

    let (_, camp) = lost(2);
    let leader = ballot(camp.round + 1, 1);
    let beat = Message::Heartbeat {
        from: NodeId(1),
        ballot: leader,
        commit: None,
        config: None,
        fence: None,
        floor: Slot(0),
        gc_floor: None,
        beat: 1,
    };
    let vote = Message::Accept {
        leader: NodeId(1),
        ballot: leader,
        reply_to: Party::Node(NodeId(1)),
        chosen: Slot(0),
        column: None,
        slot: Slot(2),
        command: ucmd(9, 0, 1),
        config: None,
    };
    let prepare = Message::Prepare {
        reply_to: NodeId(1),
        ballot: leader,
        from_slot: Slot(2),
        config: None,
    };
    for heard in [beat, vote, prepare] {
        let (mut led, _) = lost(2);
        led.step(heard);
        let _ = drain(&mut led);
        let followed = led.ballot();
        assert!(!campaigns_soon(&mut led, followed), "another node works");
    }
}

#[test]
fn a_non_member_nack_cannot_depose_a_campaign() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let camp = n.ballot();

    n.step(Message::Nack {
        from: NodeId(99),
        ballot: camp,
        slot: Slot(0),
        floor: Slot(0),
    });

    assert_eq!(n.role(), NodeRole::Candidate);
    assert_eq!(n.ballot(), camp);
}

#[test]
fn promise_suffix_is_served_in_bounded_pages() {
    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    for slot in 0..130 {
        storage.accepted.insert(
            Slot(slot),
            (
                ballot(0, 0),
                ucmd(7, slot, u8::try_from(slot).expect("test slot fits u8")),
            ),
        );
    }
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    let prepared = ballot(1, 1);
    let mut cursor = Slot(0);
    let mut pages = Vec::new();

    loop {
        n.step(prepare(1, prepared).first_slot(cursor));
        let out = drain(&mut n);
        let [
            (
                NodeId(1),
                Message::Promise {
                    accepted,
                    next_from_slot,
                    ..
                },
            ),
        ] = out.as_slice()
        else {
            panic!("expected one Promise page, got {out:?}");
        };
        assert!(accepted.len() <= PROMISE_BATCH);
        pages.push(accepted.len());
        let Some(next) = next_from_slot else {
            break;
        };
        cursor = *next;
    }

    assert_eq!(pages, vec![PROMISE_BATCH, PROMISE_BATCH, 2]);
}

#[test]
fn a_partial_promise_page_does_not_count_toward_the_quorum() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let camp = n.ballot();
    let accepted = (0..PROMISE_BATCH as u64)
        .map(|slot| {
            (
                Slot(slot),
                (
                    ballot(0, 1),
                    ucmd(8, slot, u8::try_from(slot).expect("test slot fits u8")),
                ),
            )
        })
        .collect();

    n.step(
        promise(1, camp)
            .accepted(accepted)
            .next(Some(Slot(PROMISE_BATCH as u64))),
    );
    assert_eq!(n.role(), NodeRole::Candidate);
    let _ = drain(&mut n);

    n.step(promise(1, camp).first_slot(Slot(PROMISE_BATCH as u64)));
    assert_eq!(n.role(), NodeRole::Leader);
}

/// A correct acceptor cuts a promise page at `PROMISE_BATCH` records, so a
/// longer page from a pooled peer is ignored whole: it counts toward no
/// quorum, and the same promise in a bounded page still wins.
#[test]
fn a_promise_page_past_the_batch_is_ignored() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let camp = n.ballot();
    let accepted: BTreeMap<Slot, (Ballot, Command)> = (0..=PROMISE_BATCH as u64)
        .map(|slot| (Slot(slot), (ballot(0, 1), ucmd(8, slot, 1))))
        .collect();
    assert_eq!(accepted.len(), PROMISE_BATCH + 1);

    n.step(promise(1, camp).accepted(accepted));
    assert_eq!(n.role(), NodeRole::Candidate);
    let _ = drain(&mut n);

    n.step(promise(1, camp));
    assert_eq!(n.role(), NodeRole::Leader);
}

#[test]
fn a_leader_that_learns_a_slot_chosen_above_its_ballot_steps_down() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let [mut n, _, _] = nodes;
    let stale = n.ballot();
    let _ = drain(&mut n);
    // A slot chosen at a higher ballot proves that a Phase-1 quorum promised
    // that ballot: the leadership at `stale` can decide nothing more. The
    // learn writes no vote and raises no promise, so the leader steps down
    // here and does not wait for a deposing message.
    let learned = ballot(stale.round + 1, 1);
    n.step(commit(1, learned, 0, ucmd(5, 1, 9)));
    let _ = drain(&mut n);
    assert_eq!(n.role(), NodeRole::Follower);
    assert!(n.proposer.election().is_none());
    assert_eq!(
        n.hard_state().max_promised_ballot,
        stale,
        "a learn does not raise the promise"
    );
    assert_eq!(chosen_at(&n, 0), Some(val(9)));
}

/// A leader that won over a promise quorum reporting `2 * PROMISE_BATCH + 2`
/// accepted slots, with `page` as its recovery page size (#330).
fn recovering_leader(page: usize) -> ColocatedNode {
    let mut n = limited_node(
        0,
        &[0, 1, 2],
        Limits {
            recovery_page: page,
            ..Limits::DEFAULT
        },
    );
    campaign(&mut n);
    let _ = drain(&mut n);
    let camp = n.ballot();

    for (from, len, next) in [
        (0_u64, PROMISE_BATCH, Some(PROMISE_BATCH as u64)),
        (
            PROMISE_BATCH as u64,
            PROMISE_BATCH,
            Some((2 * PROMISE_BATCH) as u64),
        ),
        ((2 * PROMISE_BATCH) as u64, 2, None),
    ] {
        let accepted = (from..from + len as u64)
            .map(|slot| {
                (
                    Slot(slot),
                    (
                        ballot(0, 1),
                        ucmd(9, slot, u8::try_from(slot).expect("test slot fits u8")),
                    ),
                )
            })
            .collect();
        n.step(
            promise(1, camp)
                .first_slot(Slot(from))
                .accepted(accepted)
                .next(next.map(Slot)),
        );
        if next.is_some() {
            let _ = drain(&mut n);
        }
    }

    assert_eq!(n.role(), NodeRole::Leader);
    n
}

#[test]
fn a_recovery_page_counts_its_gap_fills() {
    // Node 1 reports slots 0 and 2: the page re-proposes both and fills the
    // hole at slot 1 with a no-op, so it started three rounds and one fill.
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let accepted = [0_u64, 2]
        .into_iter()
        .map(|slot| {
            (
                Slot(slot),
                (
                    ballot(0, 1),
                    ucmd(9, slot, u8::try_from(slot).expect("test slot fits u8")),
                ),
            )
        })
        .collect();
    n.step(promise(1, n.ballot()).accepted(accepted));
    assert_eq!(n.role(), NodeRole::Leader);
    let ready = n.ready();
    assert_eq!(ready.recovery_batch(), Some((3, 1, 0)));
    ready.advance();
    assert_eq!(n.counters().election_gap_fills, 1);
}

#[test]
fn a_pending_recovery_page_holds_the_next_one() {
    // The driver has not advanced the first page: a call to release the next
    // one starts nothing, and the first page is reported unchanged.
    let mut n = recovering_leader(7);
    n.advance_recovery();
    let ready = n.ready();
    let (started, gap_fills, remaining) = ready
        .recovery_batch()
        .expect("a recovering leader reports a page");
    ready.advance();
    assert_eq!((started, gap_fills), (7, 0));
    assert_eq!(remaining, 2 * PROMISE_BATCH + 2 - 7);
}

#[test]
fn a_recovering_leader_is_not_settled() {
    let mut n = recovering_leader(RECOVERY_BATCH);
    assert!(!n.leadership_settled(), "its recovery is open");
    while n.proposer.recovery().is_some() {
        n.ready().advance();
        n.advance_recovery();
    }
    assert!(n.leadership_settled());
}

#[test]
fn leader_recovery_is_split_across_ready_batches() {
    let mut n = recovering_leader(RECOVERY_BATCH);
    let ready = n.ready();
    assert_eq!(ready.recovery_batch(), Some((RECOVERY_BATCH, 0, 66)));
    ready.advance();
    n.advance_recovery();
    let ready = n.ready();
    assert_eq!(ready.recovery_batch(), Some((RECOVERY_BATCH, 0, 2)));
    ready.advance();
    n.advance_recovery();
    let ready = n.ready();
    assert_eq!(ready.recovery_batch(), Some((2, 0, 0)));
    ready.advance();
    assert!(n.proposer.recovery().is_none());
}

#[test]
fn a_small_recovery_page_spans_more_pages() {
    // 130 recovered slots at seven per page: eighteen full pages and a
    // last page of four, every one bounded by the node's own page size.
    let mut n = recovering_leader(7);
    assert_eq!(n.limits().recovery_page, 7);
    let mut pages = 0_usize;
    let mut total = 0_usize;
    loop {
        let ready = n.ready();
        let (started, gap_fills, remaining) = ready
            .recovery_batch()
            .expect("a recovering leader reports a page");
        ready.advance();
        assert!(started <= 7);
        assert_eq!(gap_fills, 0);
        pages += 1;
        total += started;
        if remaining == 0 {
            break;
        }
        n.advance_recovery();
    }
    assert_eq!(total, 130);
    assert_eq!(pages, 19);
    assert!(n.proposer.recovery().is_none());
}

#[test]
#[should_panic(expected = "a recovery page visits at least one slot")]
fn a_zero_recovery_page_is_refused() {
    let _ = limited_node(
        0,
        &[0, 1, 2],
        Limits {
            recovery_page: 0,
            ..Limits::DEFAULT
        },
    );
}

#[test]
#[should_panic(expected = "a recovery page never exceeds its ceiling")]
fn a_recovery_page_above_its_ceiling_is_refused() {
    let _ = limited_node(
        0,
        &[0, 1, 2],
        Limits {
            recovery_page: RECOVERY_BATCH + 1,
            ..Limits::DEFAULT
        },
    );
}

#[test]
fn leader_never_lowers_its_promise_on_self_accept() {
    // A leader streams, but a competing higher Prepare raises its promise; the
    // next self-accept must not pull the promise back down.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let higher = ballot(99, 2);
    nodes[0].step(prepare(2, higher));
    let _ = drain(&mut nodes[0]);
    assert_eq!(nodes[0].hard_state().max_promised_ballot, higher);
    // The leader (now superseded) tries to stream; self-accept must be skipped.
    let _ = nodes[0].propose_entry(entry(1, 1, 1));
    assert_eq!(
        nodes[0].hard_state().max_promised_ballot,
        higher,
        "self-accept never lowers the promise"
    );
}

#[test]
fn single_node_cluster_elects_and_chooses_immediately() {
    let mut n = node(0, &[0]);
    campaign(&mut n);
    assert!(n.is_leader(), "a single node wins its own election");
    let r = n.propose_entry(entry(1, 1, 42));
    assert_eq!(r, ProposeResult::Accepted(Slot(0)));
    assert_eq!(
        chosen_at(&n, 0),
        Some(val(42)),
        "chosen immediately (quorum of one)"
    );
}

/// The safety crux of Stage 5, as a directed core reproduction: a quorum that
/// truncated a chosen slot refuses a candidate blind to that slot. Without the
/// floor guard this candidate would win with an empty-looking Promise and
/// re-propose a different value into the already-chosen slot (two values chosen
/// for one slot, the DST-found `18153519926117387038` violation).
#[test]
fn truncated_quorum_refuses_a_blind_candidate() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    // Slots 0 and 1 chosen everywhere.
    for (seq, b) in [(1u64, 10u8), (2, 20)] {
        let _ = nodes[0].propose_entry(entry(1, seq, b));
        pump(&mut nodes, 0);
    }
    // Slot 2 chosen on the quorum {0, 1} only: drop everything addressed to node 2.
    let _ = nodes[0].propose_entry(entry(1, 3, 30));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(2));
    assert_eq!(nodes[0].hard_state().chosen_index, Some(Slot(2)));
    assert_eq!(nodes[1].hard_state().chosen_index, Some(Slot(2)));
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        Some(Slot(1)),
        "node 2 missed slot 2"
    );

    // The caught-up quorum {0, 1} compacts past slot 2, and the floor point
    // of the two learners (f + 1) drops its votes.
    for node in &mut nodes[..2] {
        node.compact(Slot(2));
        node.raise_acceptor_floor(Slot(3));
    }
    let _ = drain(&mut nodes[0]);
    let _ = drain(&mut nodes[1]);
    assert_eq!(nodes[0].acceptor().first_slot(), Slot(3));
    assert_eq!(nodes[1].acceptor().first_slot(), Slot(3));

    // Node 2, blind to slot 2, campaigns: its Prepare's from_slot is its
    // floor point (0), below the quorum's floor (3).
    campaign(&mut nodes[2]);
    assert_eq!(nodes[2].role(), NodeRole::Candidate);
    let q = drain(&mut nodes[2]);
    assert!(
        q.iter().any(|(_, m)| matches!(
            m,
            Message::Prepare { from_slot, .. } if *from_slot == Slot(0)
        )),
        "node 2 prepares from its floor point at slot 0"
    );
    deliver_all(&mut nodes, q);

    // The quorum Nacked (below floor), so the blind candidate is deposed, never
    // becomes leader, and never learns a (possibly different) value for slot 2.
    assert_eq!(
        nodes[2].role(),
        NodeRole::Follower,
        "a blind candidate is deposed by the below-floor Nacks, never leads"
    );
    assert!(
        chosen_at(&nodes[2], 2).is_none(),
        "slot 2 is not re-chosen with a new value on the blind node"
    );
}

/// #67/#88, route 1 (`mark_chosen`, via `on_commit` / `on_catchup_response`):
/// a candidate that learns a higher-ballot commit mid-campaign closes its
/// campaign, so a late promise wins nothing, and the next campaign recovers
/// the reported slot properly.
///
/// Before any guard, the win went through and the damage was downstream:
/// `start_accept_round`'s "never lower our promise" guard skipped the
/// self-accept for every recovered slot, so those never entered `accepted`;
/// `next_slot` — derived from `accepted` — landed *below* an in-flight slot,
/// and the next `propose` re-broadcast a second command for one
/// `(ballot, slot)` (`paros_sim::audit`'s "one ballot proposes at most one
/// command for a slot" catches it).
#[test]
fn a_candidate_that_learns_a_higher_ballot_commit_closes_its_campaign() {
    let mut x = node(0, &[0, 1, 2]);
    let b = ballot(1, 0);
    let b_prime = ballot(1, 2);
    assert!(b_prime > b, "same round, higher node id");

    // X campaigns at `b` and promises it to itself.
    x.on_check_leader();
    assert_eq!(x.role, NodeRole::Candidate);
    assert_eq!(x.ballot, b);
    let _ = drain(&mut x);

    // A `Commit` at `b'` arrives: some other proposer won `b'` with a quorum X
    // was not part of, and decided slot 0. X learns it as a *learner*: the
    // learn raises no promise, but a slot chosen above `b` closes the
    // campaign at `b`.
    x.step(commit(2, b_prime, 0, Command::Noop));
    let _ = drain(&mut x);
    assert_eq!(
        x.hard_state().max_promised_ballot,
        b,
        "a learn does not raise the promise"
    );
    assert_eq!(x.role, NodeRole::Follower, "the campaign is closed");
    assert!(x.proposer.election().is_none());

    // The delayed `Promise(b)` lands: a perfectly well-formed promise for a
    // campaign X has closed. The quorum is there — the win is not.
    let mut reported = BTreeMap::new();
    reported.insert(Slot(3), (ballot(0, 1), ucmd(9, 9, 0xA0)));
    x.step(promise(1, b).accepted(reported));
    assert_eq!(x.role, NodeRole::Follower, "a late promise wins nothing");
    assert!(
        x.proposer.rounds().by_slot().is_empty(),
        "nothing is proposed at the stale ballot"
    );
    let _ = drain(&mut x);

    // Self-heal: the next campaign takes a fresh round above `b'`, and the
    // same reported slot is recovered *properly* this time.
    x.on_check_leader();
    let b2 = x.ballot;
    assert!(
        b2 > b_prime,
        "the fresh campaign sits above the learned ballot"
    );
    let _ = drain(&mut x);
    let mut reported = BTreeMap::new();
    reported.insert(Slot(3), (ballot(0, 1), ucmd(9, 9, 0xA0)));
    x.step(Message::Promise {
        faulty: BTreeMap::new(),
        from: NodeId(1),
        ballot: b2,
        // The fresh campaign solicits from its floor point (slot 0): the
        // leader reads votes, not what its replica learned (#1791 (C5
        // code)), so slot 0 is asked again although it learned it chosen.
        from_slot: Slot(0),
        accepted: reported,
        next_from_slot: None,
        won: None,
    });
    assert_eq!(x.role, NodeRole::Leader, "the healthy win goes through");
    assert!(
        x.ballot >= x.hard_state().max_promised_ballot,
        "a leader's ballot covers its own promise"
    );
    assert!(
        x.proposer.rounds().by_slot().contains_key(&Slot(3)),
        "slot 3 is re-proposed (P2c)"
    );
    assert!(
        x.acceptor().records().contains_key(&Slot(3)),
        "and its self-accept was recorded"
    );
    assert_eq!(
        x.proposer().next_slot(),
        Slot(4),
        "the allocator sits above the recovered slot"
    );
}

/// #67, route 1: the containment — why the anomaly above is not a safety
/// violation.
///
/// The stale leader's promise was raised by a value **chosen** at `b'`. Chosen
/// means a Phase-1 quorum promised `b'` and a Phase-2 quorum accepted at `b'`,
/// both strictly *before* the commit reached the candidate, which is before it
/// won. Promises never decrease, so every member of that Phase-1 quorum is
/// pinned at `b'` from then on, and both gates that could give the stale leader a
/// quorum reject it: [`ColocatedNode::on_accept`] and [`ColocatedNode::on_heartbeat`] each
/// require `ballot >= max_promised_ballot`. The stale leader cannot even count
/// itself towards an accept quorum — `start_accept_round` skips its own
/// self-accept for the same reason.
///
/// So the acceptors available to ballot `b` are at most the complement of a
/// Phase-1 quorum, `n - q1`, and `n - q1 < q2` holds for every quorum system
/// Paxos admits (Phase-1 and Phase-2 quorums must intersect). Nothing is decided
/// at `b`, no read confirms at `b`, and the first `Nack` sends the stale leader
/// back to Follower. The duplicate `Accept`s die on the wire.
#[test]
fn an_acceptor_pinned_at_the_higher_ballot_gives_the_stale_leader_nothing() {
    let b = ballot(1, 0);
    let b_prime = ballot(1, 2);

    // A peer that promised `b'` — i.e. a member of the Phase-1 quorum that any
    // decision at `b'` had to have.
    let mut p = node(1, &[0, 1, 2]);
    p.step(prepare(2, b_prime));
    let _ = drain(&mut p);
    assert_eq!(p.hard_state().max_promised_ballot, b_prime);

    // It rejects the stale leader's `Accept` …
    p.step(accept(0, b, 3, ucmd(1, 2, 3)));
    let out = drain(&mut p);
    assert!(
        out.iter().all(|(_, m)| matches!(m, Message::Nack { .. })),
        "a Nack, never an Accepted: {out:?}"
    );

    // … and stays silent on its beat, so no read round of the stale leader's can
    // reach a confirmation quorum either.
    p.step(beat(0, b));
    let out = drain(&mut p);
    assert!(
        !sends(&out, "HeartbeatAck"),
        "a below-promise beat is not acked: {out:?}"
    );
}

#[test]
fn campaign_above_opens_a_campaign_without_waiting_for_the_clock() {
    let mut n = node(0, &[0, 1, 2]);
    n.set_election_timeout(10);
    let promised = n.acceptor().promised();
    n.campaign_above(ballot(7, 2));
    assert_eq!(n.role(), NodeRole::Candidate, "the campaign opened at once");
    assert!(
        n.acceptor().promised() > promised,
        "the campaign raised the promise"
    );
    assert!(
        n.acceptor().promised() > ballot(7, 2),
        "the campaign opened above the ballot seen"
    );
    assert!(n.needs_election_timeout(), "driver must reseed the timeout");
    let out = drain(&mut n);
    assert_eq!(
        out.iter()
            .filter(|(_, m)| matches!(m, Message::Prepare { .. }))
            .count(),
        2,
        "Prepare broadcast to the two peers"
    );
}

#[test]
fn campaign_above_is_a_no_op_on_the_leader() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let promised = nodes[0].acceptor().promised();
    nodes[0].campaign_above(ballot(9, 1));
    assert_eq!(
        nodes[0].role(),
        NodeRole::Leader,
        "the leader keeps leading"
    );
    assert_eq!(
        nodes[0].acceptor().promised(),
        promised,
        "the leader's promise does not move"
    );
}

/// A candidate still matchmaking keeps its campaign: `campaign_above`
/// neither re-asks the matchmakers nor opens a second ballot.
#[test]
fn campaign_above_is_a_no_op_while_matchmaking() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 1);
    campaign(&mut n);
    let mine = n.ballot();
    assert!(
        !drain_match_requests(&mut n).is_empty(),
        "matchmaking is open"
    );
    n.campaign_above(ballot(mine.round + 3, 2));
    assert_eq!(n.role(), NodeRole::Candidate);
    assert_eq!(n.ballot(), mine, "the campaign keeps its ballot");
    assert!(
        drain_match_requests(&mut n).is_empty(),
        "nothing is asked again"
    );
}

/// #376: an acceptor holding a value the next leadership never saw campaigns
/// before that leadership's `Accept` overwrites it. The `Accept` is refused,
/// and the campaign's Phase 1 reads both values for the slot: P2c keeps the
/// higher ballot's.
#[test]
fn campaign_above_an_overwrite_reads_both_values() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    // Slot 0 reaches the leader alone: every `Accept` is lost.
    nodes[0].propose_entry(entry(1, 1, 10));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |_, msg| {
        !matches!(msg, Message::Accept { .. })
    });
    // Node 1 campaigns with node 2; node 0 never answers, so the new
    // leadership does not see slot 0 and puts another value there.
    campaign(&mut nodes[1]);
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    assert_eq!(
        nodes[1].role(),
        NodeRole::Leader,
        "node 1 won without node 0"
    );
    nodes[1].propose_entry(entry(2, 1, 20));
    let q = drain(&mut nodes[1]);
    let overwrite = q
        .iter()
        .find(|(to, m)| {
            *to == NodeId(0) && matches!(m, Message::Accept { slot, .. } if *slot == Slot(0))
        })
        .cloned()
        .expect("the new leader sends node 0 an Accept for slot 0");
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    assert_eq!(
        chosen_at(&nodes[1], 0),
        Some(val(20)),
        "slot 0 is chosen with the new value"
    );
    // Node 0, deposed without knowing it, contests before the overwrite
    // reaches it.
    nodes[0].step_down();
    let Message::Accept { ballot: seen, .. } = overwrite.1 else {
        unreachable!("found as an Accept")
    };
    nodes[0].campaign_above(seen);
    step_at(&mut nodes, overwrite.0, overwrite.1);
    let held = nodes[0].acceptor().record(Slot(0)).cloned();
    assert!(
        held.is_some_and(|(b, _)| b.node == NodeId(0)),
        "the raised promise refused the overwrite"
    );
    // Its Phase 1 meets node 2, which holds the chosen value.
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(1));
    assert_eq!(nodes[0].role(), NodeRole::Leader, "node 0 won with node 2");
    pump(&mut nodes, 0);
    assert_eq!(
        chosen_at(&nodes[0], 0),
        Some(val(20)),
        "P2c kept the higher ballot's value"
    );
}

/// #428 (paging livelock): while a campaign pages one peer's long suffix,
/// every tick re-sends the campaign's `Prepare` to the peers that already
/// answered completely, so their election clocks stay quiet; the repeated
/// `Promise` folds as nothing. No paging, no keep-alive. The keep-alive
/// asks from one past the highest slot the tally merged, so an answered
/// peer re-affirms with an empty page, never its whole suffix again.
#[test]
fn a_paging_campaign_keeps_its_promisers_quiet() {
    let mut nodes = cluster::<5>();
    campaign(&mut nodes[0]);
    nodes[0].set_election_timeout(1_000);
    let _ = drain(&mut nodes[0]);
    let camp = nodes[0].ballot();

    // Node 1 answers at once, completely: no paging yet, so a tick sends
    // no Prepare.
    nodes[0].step(promise(1, camp));
    assert_eq!(nodes[0].role(), NodeRole::Candidate);
    let _ = drain(&mut nodes[0]);
    nodes[0].tick();
    let quiet = drain(&mut nodes[0]);
    assert!(
        !sends(&quiet, "Prepare"),
        "a campaign that does not page sends no keep-alive: {quiet:?}"
    );

    // Node 2 answers one page of a longer suffix: the campaign pages it.
    let page = BTreeMap::from([(Slot(0), (ballot(0, 2), ucmd(9, 0, 1)))]);
    nodes[0].step(promise(2, camp).accepted(page).next(Some(Slot(1))));
    let continuation = drain(&mut nodes[0]);
    assert!(matches!(
        continuation.as_slice(),
        [(
            NodeId(2),
            Message::Prepare {
                from_slot: Slot(1),
                ..
            }
        )]
    ));

    // A tick re-sends the campaign's Prepare to node 1 alone: the same
    // ballot, from one past the highest slot the tally merged (slot 0).
    nodes[0].tick();
    let keep_alive: Vec<_> = drain(&mut nodes[0])
        .into_iter()
        .filter(|(_, m)| matches!(m, Message::Prepare { .. }))
        .collect();
    assert_eq!(
        keep_alive.len(),
        1,
        "one keep-alive, to node 1: {keep_alive:?}"
    );
    let (to, keep) = keep_alive[0].clone();
    assert_eq!(to, NodeId(1));
    assert!(matches!(
        keep,
        Message::Prepare { ballot, from_slot: Slot(1), .. } if ballot == camp
    ));

    // Node 1 already promised the ballot: the keep-alive resets its clock,
    // writes nothing, and its repeated Promise counts for nothing.
    nodes[1].step(prepare(0, camp).first_slot(Slot(1)));
    let _ = drain(&mut nodes[1]);
    nodes[1].tick();
    nodes[1].tick();
    assert_eq!(nodes[1].election_elapsed, 2);
    nodes[1].step(prepare(0, camp).first_slot(Slot(1)));
    assert_eq!(
        nodes[1].election_elapsed, 0,
        "a keep-alive resets the clock"
    );
    let (reply, writes) = drain_with(&mut nodes[1], |r| r.writes().len());
    assert_eq!(writes, 0, "a re-affirmed promise writes nothing");
    let [(NodeId(0), promise)] = reply.as_slice() else {
        panic!("expected one Promise, got {reply:?}");
    };
    assert!(
        matches!(
            promise,
            Message::Promise { from_slot: Slot(1), accepted, faulty, next_from_slot: None, .. }
                if accepted.is_empty() && faulty.is_empty()
        ),
        "a keep-alive is answered with an empty page: {promise:?}"
    );
    nodes[0].step(promise.clone());
    assert_eq!(
        nodes[0].role(),
        NodeRole::Candidate,
        "a repeat is no quorum"
    );
    assert_eq!(
        nodes[0].proposer.election().map(|e| e.promised().len()),
        Some(2),
        "a repeated Promise counts once"
    );
}

/// A slot chosen above a campaign's ballot proves that a Phase-1 quorum
/// promised a higher ballot, on the plain path too: a candidate in Phase 1
/// that learns such a slot by a catch-up replay closes its campaign, so a
/// late promise at the old ballot elects nobody. The learn raises no promise.
#[test]
fn a_replayed_slot_chosen_above_a_phase_one_campaign_closes_it() {
    let mut n = node(1, &[0, 1, 2]);
    n.set_election_timeout(1);
    n.tick();
    assert_eq!(n.role(), NodeRole::Candidate);
    let b = n.ballot();
    let _ = drain(&mut n);
    let above = ballot(b.round + 1, 2);
    n.step(Message::CatchUpResponse {
        from: NodeId(2),
        entries: BTreeMap::from([(Slot(0), (above, ucmd(7, 7, 2)))]),
        ends: Some(Slot(0)),
    });
    assert_eq!(chosen_at(&n, 0), Some(val(2)), "the slot is learned chosen");
    assert_eq!(n.hard_state().max_promised_ballot, b, "the promise stays");
    assert_eq!(n.role(), NodeRole::Follower, "the campaign is closed");
    n.step(promise(2, b));
    assert_eq!(n.role(), NodeRole::Follower, "a late promise elects nobody");
}

/// `campaign` opens a campaign without the clock: no tick passes, the node
/// is a candidate above its promise, and it asks for the next timeout. On a
/// leader it changes nothing.
#[test]
fn campaign_opens_an_election_without_the_clock() {
    let mut nodes = cluster::<3>();
    let before = nodes[0].ballot();
    nodes[0].campaign();
    assert_eq!(nodes[0].role(), NodeRole::Candidate);
    assert!(nodes[0].ballot() > before, "a campaign takes a fresh round");
    assert_eq!(nodes[0].election_elapsed(), 0, "no tick passed");
    assert!(nodes[0].needs_election_timeout());
    let q = drain(&mut nodes[0]);
    assert!(sends(&q, "Prepare"));
    deliver_all(&mut nodes, q);
    assert!(nodes[0].is_leader());

    let ballot = nodes[0].ballot();
    nodes[0].campaign();
    assert!(nodes[0].is_leader(), "a leader stays the leader");
    assert_eq!(nodes[0].ballot(), ballot, "and keeps its ballot");
}

/// A batch is empty on a fresh node, holds work after an input, and is
/// empty again after `advance`.
#[test]
fn a_ready_is_empty_until_an_input_queues_work() {
    let mut n = node(0, &[0, 1, 2]);
    let ready = n.ready();
    assert!(ready.is_empty(), "a fresh node owes nothing");
    ready.advance();

    n.campaign();
    let ready = n.ready();
    assert!(
        !ready.is_empty(),
        "a campaign queues a promise and a Prepare"
    );
    assert!(!ready.writes().is_empty(), "the promise is to persist");
    assert!(!ready.messages().is_empty(), "the Prepare is to send");
    ready.advance();
    let ready = n.ready();
    assert!(ready.is_empty(), "an advanced batch is gone");
    ready.advance();
}

/// A batch that holds only matchmaker requests is not empty: a driver that
/// skipped it would never register.
#[test]
fn a_ready_with_only_match_requests_is_not_empty() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 1);
    fire_election(&mut n);
    let ready = n.ready();
    assert!(!ready.match_requests().is_empty(), "the probe is queued");
    assert!(ready.messages().is_empty(), "no peer message yet");
    assert!(!ready.is_empty());
    ready.advance();
}

/// A membership that is not sorted is refused at boot, and the message
/// names the field and the fix.
#[test]
#[should_panic(
    expected = "Config::peers is not sorted and deduplicated (Config::with_peers sorts it)"
)]
fn an_unsorted_membership_is_refused_at_boot_by_name() {
    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    storage.config.peers = vec![NodeId(2), NodeId(0), NodeId(1)];
    let _ = ColocatedNode::new(&storage, Limits::DEFAULT);
}

/// The same membership through `Config::with_peers` boots.
#[test]
fn a_membership_from_with_peers_boots_in_any_order() {
    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    storage.config =
        storage
            .config
            .clone()
            .with_peers([NodeId(2), NodeId(0), NodeId(1), NodeId(0)]);
    let n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(n.acceptors().members(), [NodeId(0), NodeId(1), NodeId(2)]);
}

/// A node with no election timeout never campaigns on a tick, and counts
/// each such tick so that a driver sees the missing call; the first
/// timeout stops the count and the clock elects.
#[test]
fn a_node_without_an_election_timeout_counts_its_silent_ticks() {
    let mut n = node(1, &[1, 2, 3]);
    assert!(
        n.needs_election_timeout(),
        "a fresh node asks for a timeout"
    );
    for _ in 0..50 {
        n.tick();
    }
    assert_eq!(n.counters().ticks_without_election_timeout, 50);
    assert!(drain(&mut n).is_empty(), "no clock, no campaign");

    n.set_election_timeout(3);
    for _ in 0..3 {
        n.tick();
    }
    assert_eq!(
        n.counters().ticks_without_election_timeout,
        50,
        "a set timeout stops the count"
    );
    assert!(
        drain(&mut n)
            .iter()
            .any(|(_, m)| matches!(m, Message::Prepare { .. })),
        "the clock opens a campaign"
    );
}

/// On a matchmaker deployment, a Prepare of a node outside the
/// configuration does not restart a member's election clock, a keep-alive
/// included: a spare waits two timeouts so that a member campaigns first,
/// and the campaigns of several spares in turn must not keep every member
/// from campaigning. A member's Prepare, and any Prepare to a spare,
/// restart it. The configuration that a Prepare carries, when it carries
/// one, decides who is a member.
#[test]
fn a_spare_prepare_keeps_a_member_election_clock() {
    let mut member = deployed_node(1, &[0, 1, 2], &[0, 1, 2, 3, 4], 3);
    member.set_election_timeout(100);
    member.tick();
    member.tick();
    assert_eq!(member.election_elapsed(), 2);
    member.step(prepare(3, ballot(5, 3)));
    assert_eq!(
        member.acceptor().promised(),
        ballot(5, 3),
        "the member promises the spare"
    );
    assert_eq!(
        member.election_elapsed(),
        2,
        "the spare's Prepare keeps the clock"
    );
    member.step(prepare(3, ballot(5, 3)));
    assert_eq!(
        member.election_elapsed(),
        2,
        "the spare's keep-alive keeps the clock"
    );
    member.step(prepare(0, ballot(6, 0)));
    assert_eq!(member.acceptor().promised(), ballot(6, 0));
    assert_eq!(
        member.election_elapsed(),
        0,
        "a member's Prepare restarts the clock"
    );

    // The configuration that a Prepare carries decides: a candidate
    // inside it restarts the clock, even outside the member's own.
    let carried = |nodes: &[u64]| {
        AcceptorConfig::new(
            nodes.iter().copied().map(NodeId).collect(),
            crate::membership::QuorumSystem::Majority,
        )
    };
    let with = |reply_to: u64, b: Ballot, nodes: &[u64]| Message::Prepare {
        reply_to: NodeId(reply_to),
        ballot: b,
        from_slot: Slot(0),
        config: Some(carried(nodes)),
    };
    member.tick();
    member.step(with(4, ballot(7, 4), &[1, 2, 3]));
    assert_eq!(member.acceptor().promised(), ballot(7, 4));
    assert_eq!(
        member.election_elapsed(),
        1,
        "a candidate outside the configuration it carries keeps the clock"
    );
    member.step(with(3, ballot(8, 3), &[1, 2, 3]));
    assert_eq!(member.acceptor().promised(), ballot(8, 3));
    assert_eq!(
        member.election_elapsed(),
        0,
        "a candidate inside the configuration it carries restarts the clock"
    );

    // A spare's clock restarts on another spare's Prepare.
    let mut spare = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3, 4], 3);
    spare.set_election_timeout(100);
    spare.tick();
    spare.step(prepare(4, ballot(5, 4)));
    assert_eq!(spare.election_elapsed(), 0, "a spare's clock restarts");

    // The plain deployment is unchanged: every Prepare restarts the clock.
    let mut plain = node(1, &[0, 1, 2]);
    plain.set_election_timeout(100);
    plain.tick();
    plain.step(prepare(2, ballot(5, 2)));
    assert_eq!(plain.election_elapsed(), 0);
}
