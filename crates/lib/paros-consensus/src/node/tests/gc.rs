//! Matchmaker garbage collection (#123), end to end at the leader: the
//! request goes out once the forgettability condition holds, the real
//! matchmakers answer it, and the floor becomes effective only at a
//! matchmaker quorum, naming the acceptors the shrink removed.

use super::*;
use crate::collector::GcStep;
use crate::matchmaker::{GcAck, GcRequest, ReconfigurePurpose, ReconfigureRequest};

/// Three nodes and three matchmakers; node 0 leads, then shrinks the
/// configuration from `{0, 1, 2}` to `{0, 1}` and decides one write under
/// it, so its GC campaign is covered and node 2 is retirable.
fn shrunk_cluster() -> ([ColocatedNode; 3], Vec<Matchmaker>) {
    shrunk_cluster_after(0)
}

/// [`shrunk_cluster`], with `proposed` writes chosen before the shrink.
fn shrunk_cluster_after(proposed: u64) -> ([ColocatedNode; 3], Vec<Matchmaker>) {
    let mut nodes = [0, 1, 2].map(|i| deployed_node(i, &[0, 1, 2], &[0, 1, 2], 3));
    let mut mms = registries(3);
    campaign(&mut nodes[0]);
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(&mut nodes, 0);
    assert!(nodes[0].is_leader());
    for seq in 0..proposed {
        let _ = nodes[0].propose_entry(entry(1, seq + 10, 1));
        pump(&mut nodes, 0);
    }
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[0, 1])),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(&mut nodes, 0);
    assert!(nodes[0].is_leader());
    assert_eq!(*nodes[0].acceptors(), cfg(&[0, 1]));
    let _ = nodes[0].propose_entry(entry(1, 1, 1));
    pump(&mut nodes, 0);
    // One beat carries the floor point; the acks report each follower's
    // acceptor floor, which is what covers the campaign.
    nodes[0].tick();
    pump(&mut nodes, 0);
    (nodes, mms)
}

/// The GC requests the leader has out now (a delivery above may have drained
/// earlier copies: the driver's re-send cadence queues them again).
fn gc_requests(n: &mut ColocatedNode) -> Vec<(MatchmakerId, GcRequest)> {
    n.resend_gc();
    drain_with(n, |ready| ready.gc_requests().to_vec()).1
}

/// Each addressed matchmaker answers its request as a driver does.
fn answer(mms: &mut [Matchmaker], requests: &[(MatchmakerId, GcRequest)]) -> Vec<GcAck> {
    requests
        .iter()
        .map(|(id, request)| {
            let mm = &mut mms[usize::try_from(id.0).expect("matchmaker index")];
            let outcome = mm.advance_gc_watermark(request.generation, request.watermark);
            mm.ready().advance();
            mm.gc_ack(request, outcome)
        })
        .collect()
}

/// The floor is the leader's ballot, every matchmaker of the set is asked,
/// one ack is not enough, and the second makes the floor effective and
/// retires the removed acceptor. The requests go on to the matchmaker that
/// did not ack, as frankenpaxos asks every matchmaker, and stop once it
/// acks; its ack changes nothing else.
#[test]
fn a_matchmaker_quorum_makes_the_floor_effective_and_retires_the_removed_acceptor() {
    let (mut nodes, mut mms) = shrunk_cluster();
    assert!(
        nodes[0].gc_pending(),
        "a covered campaign has a request out"
    );
    let requests = gc_requests(&mut nodes[0]);
    let mut asked: Vec<MatchmakerId> = requests.iter().map(|(m, _)| *m).collect();
    asked.sort_unstable();
    assert_eq!(
        asked,
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)]
    );
    let ballot = nodes[0].ballot();
    assert!(requests.iter().all(|(_, r)| r.watermark == ballot));

    let acks = answer(&mut mms, &requests);
    assert_eq!(nodes[0].on_gc_ack(&acks[0]), GcStep::Acked { remaining: 1 });
    assert_eq!(
        nodes[0].on_gc_ack(&acks[0]),
        GcStep::Ignored,
        "a duplicate ack never counts twice"
    );
    assert!(nodes[0].gc_pending());
    assert_eq!(
        nodes[0].on_gc_ack(&acks[1]),
        GcStep::Effective {
            watermark: ballot,
            retired: vec![NodeId(2)],
        }
    );
    // The feedback of the leader reports the effective floor, and no prior
    // configuration is in force any more.
    let leading = nodes[0].feedback().leading.expect("node 0 leads");
    assert_eq!(leading.gc_effective, Some(ballot));
    assert!(
        leading.prior.is_empty(),
        "no prior configuration is in force"
    );
    assert!(
        nodes[0].gc_pending(),
        "an effective floor asks the matchmaker that did not take it"
    );
    let again = gc_requests(&mut nodes[0]);
    assert_eq!(
        again.iter().map(|(m, _)| *m).collect::<Vec<_>>(),
        vec![MatchmakerId(2)],
        "a re-send asks only the matchmaker that did not ack"
    );
    assert_eq!(nodes[0].on_gc_ack(&acks[2]), GcStep::Ignored);
    assert!(
        !nodes[0].gc_pending(),
        "a floor that every matchmaker took needs no request"
    );
    assert!(
        gc_requests(&mut nodes[0]).is_empty(),
        "nothing is re-sent once every matchmaker took the floor"
    );
}

/// The campaign judges Region 1 by its election fence: the highest slot
/// proposed below the shrink's ballot (the two writes at slots 0 and 1).
#[test]
fn the_gc_campaign_carries_its_election_fence() {
    let (nodes, _) = shrunk_cluster_after(2);
    assert_eq!(nodes[0].gc_fence(), Some(Slot(1)));
    assert_eq!(nodes[1].gc_fence(), None, "a follower collects nothing");
}

/// An ack the open campaign did not ask for is ignored whole: one from a
/// matchmaker outside the set, one at a lower floor, and any ack at a follower.
#[test]
fn an_ack_the_campaign_did_not_ask_for_is_ignored() {
    let (mut nodes, mut mms) = shrunk_cluster();
    let requests = gc_requests(&mut nodes[0]);
    let good = answer(&mut mms, &requests[..1]).remove(0);
    let stranger = GcAck {
        matchmaker: MatchmakerId(9),
        ..good.clone()
    };
    let lower = GcAck {
        watermark: Ballot::zero(),
        ..good.clone()
    };
    for ack in [&stranger, &lower] {
        assert_eq!(nodes[0].on_gc_ack(ack), GcStep::Ignored, "{ack:?}");
    }
    assert_eq!(
        nodes[1].on_gc_ack(&good),
        GcStep::Ignored,
        "a follower collects nothing"
    );
    assert_eq!(
        nodes[0].on_gc_ack(&good),
        GcStep::Acked { remaining: 1 },
        "the ignored acks counted for nothing"
    );
}

/// The request addressed to matchmaker 0.
fn to_zero(requests: &[(MatchmakerId, GcRequest)]) -> Vec<(MatchmakerId, GcRequest)> {
    requests
        .iter()
        .filter(|(m, _)| *m == MatchmakerId(0))
        .copied()
        .collect()
}

/// Stop generation 0 at matchmaker `mm`, and tell it the successor if any.
fn stop(mm: &mut Matchmaker, successor: Option<&crate::membership::MatchmakerSet>) {
    mm.step_reconfigure(ReconfigureRequest {
        from: NodeId(5),
        purpose: ReconfigurePurpose::Stop {
            generation: MatchmakerGeneration(0),
        },
    });
    mm.ready().advance();
    if let Some(successor) = successor {
        mm.step_reconfigure(ReconfigureRequest {
            from: NodeId(5),
            purpose: ReconfigurePurpose::Chosen {
                generation: MatchmakerGeneration(0),
                successor: successor.clone(),
            },
        });
        mm.ready().advance();
    }
}

/// A stable leader learns a handover only from a GC refusal (#475): the
/// refusal names the successor, the leader believes it, and its next
/// requests address the new set.
#[test]
fn a_refused_ack_teaches_the_successor_set() {
    let (mut nodes, mut mms) = shrunk_cluster();
    let requests = gc_requests(&mut nodes[0]);
    let successor = crate::membership::MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    stop(&mut mms[0], Some(&successor));
    let refusal = answer(&mut mms, &to_zero(&requests)).remove(0);
    assert!(!refusal.applied);
    assert_eq!(nodes[0].on_gc_ack(&refusal), GcStep::Ignored);
    assert_eq!(nodes[0].matchmaker_set(), Some(&successor));
    let again = gc_requests(&mut nodes[0]);
    assert!(
        !again.is_empty(),
        "the leader asks the successor set for its GC acks"
    );
    assert!(
        again
            .iter()
            .all(|(_, r)| r.generation == MatchmakerGeneration(1)),
        "the tally starts over at the new generation"
    );
}

/// A refusal counts for nothing in the tally, even when its own floor sits
/// at or above the ballot (MMP §3.4: the floor is effective at f + 1
/// `GarbageB`, the acks of matchmakers that applied it). Here the
/// successor names a matchmaker outside the leader's pool, so the leader
/// cannot learn it: the refusal must not stand in for an applied ack
/// (`301b57d:specs/tla/handover-gc/`, `collector_watermark` breaks `FloorCarried`).
#[test]
fn a_refusal_whose_successor_is_outside_the_pool_is_not_counted() {
    let (mut nodes, mut mms) = shrunk_cluster();
    let requests = gc_requests(&mut nodes[0]);
    let applied = answer(&mut mms, &requests[1..2]).remove(0);
    assert_eq!(nodes[0].on_gc_ack(&applied), GcStep::Acked { remaining: 1 });
    let successor = crate::membership::MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(9)],
    );
    stop(&mut mms[0], Some(&successor));
    let mut refusal = answer(&mut mms, &to_zero(&requests)).remove(0);
    assert!(!refusal.applied);
    // A leader of the later generation raised this matchmaker's floor above
    // the ballot of node 0.
    refusal.watermark = ballot(nodes[0].ballot().round + 1, 1);
    assert_eq!(nodes[0].on_gc_ack(&refusal), GcStep::Ignored);
    assert_eq!(
        nodes[0].matchmaker_set().map(|m| m.generation),
        Some(MatchmakerGeneration(0)),
        "a set outside the pool is not learned"
    );
    assert!(
        nodes[0].gc_effective().is_none(),
        "one applied ack is no quorum"
    );
    assert!(nodes[0].gc_pending(), "the floor still waits");
}

/// A generation frozen with no successor refuses until its owner finishes
/// the handover: the leader reports it, and finishes nothing itself.
#[test]
fn a_frozen_generation_is_reported_to_the_driver() {
    let (mut nodes, mut mms) = shrunk_cluster();
    let requests = gc_requests(&mut nodes[0]);
    stop(&mut mms[0], None);
    let refusal = answer(&mut mms, &to_zero(&requests)).remove(0);
    assert!(refusal.stopped);
    assert_eq!(
        nodes[0].on_gc_ack(&refusal),
        GcStep::Frozen {
            generation: MatchmakerGeneration(0),
        }
    );
    assert!(nodes[0].gc_pending(), "the floor still waits");
}

/// A frozen refusal reports the handover only for the generation the leader
/// holds: a late one that echoes another generation is ignored.
#[test]
fn a_frozen_refusal_of_another_generation_is_ignored() {
    let (mut nodes, mut mms) = shrunk_cluster();
    let requests = gc_requests(&mut nodes[0]);
    stop(&mut mms[0], None);
    let refusal = answer(&mut mms, &to_zero(&requests)).remove(0);
    assert!(!refusal.applied);
    assert!(refusal.stopped);
    let mut other = refusal.clone();
    other.generation = MatchmakerGeneration(1);
    assert_eq!(nodes[0].on_gc_ack(&other), GcStep::Ignored);
    assert!(nodes[0].gc_pending(), "the floor still waits");
    // The control: the same refusal at the leader's generation reports it.
    assert!(matches!(
        nodes[0].on_gc_ack(&refusal),
        GcStep::Frozen { .. }
    ));
}

/// The floor a leadership made effective rides its beats, and a follower
/// keeps the highest one a beat it *followed* carried: a beat below its
/// promise teaches nothing, a plain deployment keeps none, and the floor is
/// what `may_retire_heard` judges a released slot's retirement on.
#[test]
fn a_followed_beat_s_floor_is_kept_and_a_refused_one_is_not() {
    // Node 3, a spare of the bootstrap `{0, 1, 2}`.
    let mut n = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 1);
    assert!(n.gc_floor_heard().is_none());
    assert!(!n.may_retire_heard());
    assert_eq!(
        n.last_member_ballot().max(n.registration_fence()),
        Ballot::zero(),
        "no configuration named the spare"
    );
    let w = ballot(9, 1);
    n.step(beat(1, w).config(cfg(&[1, 2])).gc_floor(w));
    n.ready().advance();
    assert_eq!(n.gc_floor_heard(), Some(w));
    assert!(!n.is_acceptor());
    // The matchmakers have not been asked which registrations name it.
    assert!(!n.may_retire(w));
    assert!(n.retirement_unchecked(w));
    let _ = check_registrations(&mut n, w, None);
    assert!(n.may_retire(w));
    assert!(n.may_retire_heard());
    assert_eq!(
        n.last_member_ballot().max(n.registration_fence()),
        Ballot::zero(),
        "a configuration that leaves it outside does not name it"
    );
    // A beat below the promise is refused whole: its floor is not heard.
    let old = ballot(8, 1);
    n.step(beat(1, old).config(cfg(&[1, 2, 3])).gc_floor(old));
    n.ready().advance();
    assert_eq!(n.gc_floor_heard(), Some(w), "a heard floor never falls");
    assert!(!n.is_acceptor());
    // A later leadership that names this node again: its floor is heard,
    // and the node is a member, so it does not retire.
    let newer = ballot(10, 1);
    n.step(beat(1, newer).config(cfg(&[1, 2, 3])).gc_floor(newer));
    n.ready().advance();
    assert_eq!(n.gc_floor_heard(), Some(newer));
    assert!(n.is_acceptor());
    assert!(!n.may_retire_heard());
    assert_eq!(
        n.last_member_ballot().max(n.registration_fence()),
        newer,
        "the node reports the ballot that names it"
    );
    // Plain Multi-Paxos hears no floor.
    let mut plain = node(1, &[0, 1, 2]);
    plain.step(beat(0, ballot(2, 0)).gc_floor(ballot(2, 0)));
    plain.ready().advance();
    assert!(plain.gc_floor_heard().is_none());
    assert!(!plain.may_retire_heard());
}

/// While the floor is not effective the leader still needs every
/// configuration of `H_b`; once it is, only the current one.
#[test]
fn configurations_in_force_drop_the_prior_ones_once_the_floor_is_effective() {
    let (mut nodes, mut mms) = shrunk_cluster();
    let (prior, current) = nodes[0].configs_in_force().expect("node 0 leads");
    assert_eq!(*current, cfg(&[0, 1]));
    assert_eq!(prior, vec![&cfg(&[0, 1, 2])]);
    let leading = nodes[0].feedback().leading.expect("node 0 leads");
    assert_eq!(
        leading.prior,
        vec![cfg(&[0, 1, 2])],
        "the feedback reports it"
    );
    // Node 2 reports a configuration that leaves it outside.
    let outside = nodes[2].feedback();
    assert_eq!(outside.acceptors, cfg(&[0, 1]));
    assert!(!outside.acceptors.contains(NodeId(2)));
    // A matchmaker reports the newest reconfiguration of the journal.
    let mm = mms[0].feedback();
    assert_eq!(mm.id, mms[0].id());
    assert!(mm.active);
    assert_eq!(mm.set, *mms[0].set());
    assert_eq!(mm.reconfigured.map(|(_, c)| c), Some(cfg(&[0, 1])));
    let requests = gc_requests(&mut nodes[0]);
    let acks = answer(&mut mms, &requests);
    let _ = nodes[0].on_gc_ack(&acks[0]);
    assert!(matches!(
        nodes[0].on_gc_ack(&acks[1]),
        GcStep::Effective { .. }
    ));
    let (prior, current) = nodes[0].configs_in_force().expect("node 0 leads");
    assert_eq!(*current, cfg(&[0, 1]));
    assert!(prior.is_empty(), "an effective floor forgot {prior:?}");
}

/// A refusal teaches only a successor later than the generation it
/// answered; one at that same generation teaches nothing.
#[test]
fn a_refusal_naming_its_own_generation_teaches_nothing() {
    let (mut nodes, mut mms) = shrunk_cluster();
    let requests = gc_requests(&mut nodes[0]);
    let good = answer(&mut mms, &to_zero(&requests)).remove(0);
    let set = crate::membership::MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    let odd = GcAck {
        applied: false,
        generation: MatchmakerGeneration(1),
        newer: Some(set),
        ..good
    };
    assert_eq!(nodes[0].on_gc_ack(&odd), GcStep::Ignored);
    assert_eq!(
        nodes[0].matchmaker_set().map(|m| m.generation),
        Some(MatchmakerGeneration(0)),
        "the leader still believes generation 0"
    );
}

/// After a refusal taught the successor, the tally starts over: a quorum
/// of the new generation's acks makes the floor effective.
#[test]
fn the_successor_s_acks_make_the_floor_effective() {
    let (mut nodes, mut mms) = shrunk_cluster();
    let requests = gc_requests(&mut nodes[0]);
    let first = answer(&mut mms, &requests[1..2]).remove(0);
    assert_eq!(nodes[0].on_gc_ack(&first), GcStep::Acked { remaining: 1 });
    let successor = crate::membership::MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    stop(&mut mms[0], Some(&successor));
    let refusal = answer(&mut mms, &to_zero(&requests)).remove(0);
    assert_eq!(nodes[0].on_gc_ack(&refusal), GcStep::Ignored);
    let ballot = nodes[0].ballot();
    let ack = |m: u64| GcAck {
        matchmaker: MatchmakerId(m),
        generation: MatchmakerGeneration(1),
        applied: true,
        watermark: ballot,
        newer: None,
        stopped: false,
    };
    assert_eq!(
        nodes[0].on_gc_ack(&ack(1)),
        GcStep::Acked { remaining: 1 },
        "the ack of generation 0 does not count at generation 1"
    );
    assert!(matches!(
        nodes[0].on_gc_ack(&ack(2)),
        GcStep::Effective { .. }
    ));
}

/// A beat's floor sits at or below its ballot: one below is kept, and one
/// above the ballot is ignored.
#[test]
fn a_beat_s_floor_above_its_ballot_is_ignored() {
    let mut n = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 1);
    let beat = |floor: Ballot| Message::Heartbeat {
        from: NodeId(1),
        ballot: ballot(9, 1),
        commit: None,
        config: Some(cfg(&[1, 2])),
        fence: None,
        gc_floor: Some(floor),
        floor: Slot(0),
    };
    n.step(beat(ballot(12, 1)));
    n.ready().advance();
    assert_eq!(n.gc_floor_heard(), None);
    n.step(beat(ballot(7, 1)));
    n.ready().advance();
    assert_eq!(n.gc_floor_heard(), Some(ballot(7, 1)));
}

/// Leg 4: a registration at the watermark itself names the node, so a floor
/// at that watermark does not retire it, checked or not.
#[test]
fn a_registration_at_the_watermark_keeps_the_node() {
    let mut n = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 1);
    let w = ballot(9, 1);
    n.step(beat(1, w).config(cfg(&[1, 2])).gc_floor(w));
    n.ready().advance();
    assert!(n.retirement_unchecked(w));
    let _ = check_registrations(&mut n, w, Some(w));
    assert_eq!(n.last_member_ballot(), w);
    assert!(!n.retirement_unchecked(w));
    assert!(!n.may_retire(w));
}

/// A retirement check needs every matchmaker: with two of three agreed,
/// the check is still open, a second call opens no new check, and the node
/// still reports a check in flight.
#[test]
fn a_check_waits_for_every_matchmaker() {
    let mut n = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 3);
    let w = ballot(9, 1);
    n.step(beat(1, w).config(cfg(&[1, 2])).gc_floor(w));
    n.ready().advance();
    assert!(n.check_retirement(w));
    let tag = check_tag(&n);
    let _ = drain_match_requests(&mut n);
    for m in [0, 1] {
        let _ = n.on_match_reply(match_reply(m, 3, tag, retire_answer(w, None)));
    }
    n.ready().advance();
    assert!(!n.may_retire(w), "matchmaker 2 has not agreed");
    assert!(n.check_retirement(w), "the check is still in flight");
    assert_eq!(check_tag(&n), tag, "no second check");
    assert_eq!(drain_match_requests(&mut n), Vec::new());
    // The check asks the missing matchmaker again once an election
    // timeout passed, and the rest of the pool, which can
    // name a later set if a handover replaced this one (#1734 (retire check
    // stalls on an inactive matchmaker)).
    n.set_election_timeout(3);
    let mut asked = Vec::new();
    for _ in 0..3 {
        n.tick();
        n.step(beat(1, w).config(cfg(&[1, 2])).gc_floor(w));
        asked.extend(drain_match_requests(&mut n).into_iter().map(|(m, _)| m));
    }
    assert_eq!(
        asked,
        vec![MatchmakerId(2), MatchmakerId(0), MatchmakerId(1)],
        "the missing one first, then the rest of the pool"
    );
}

/// A check whose last agreement lands after the node heard a later
/// belief does not let the node retire on the old floor: leg 5 judges the
/// belief at the close.
#[test]
fn a_check_that_closes_under_a_later_belief_lets_nothing_retire() {
    let mut n = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 3);
    let w = ballot(9, 1);
    let beat = |b: Ballot| Message::Heartbeat {
        from: NodeId(1),
        ballot: b,
        commit: None,
        config: Some(cfg(&[1, 2])),
        fence: None,
        gc_floor: Some(w),
        floor: Slot(0),
    };
    n.step(beat(w));
    n.ready().advance();
    assert!(n.check_retirement(w));
    let tag = check_tag(&n);
    let _ = drain_match_requests(&mut n);
    let agree = |m: u64| match_reply(m, 3, tag, retire_answer(w, None));
    for m in [0, 1] {
        let _ = n.on_match_reply(agree(m));
    }
    n.ready().advance();
    n.step(beat(ballot(11, 1)));
    n.ready().advance();
    let _ = n.on_match_reply(agree(2));
    n.ready().advance();
    assert!(
        !n.retire_mark().checked,
        "no checked mark under a later belief"
    );
    assert!(!n.may_retire(w));
}

/// A move onto fresh nodes, whose acceptor floors come from the floor point
/// of the configuration that leaves (#1962 (GC lets the last copies go)).
/// The members of that configuration may retire only when `f + 1` learners
/// of the new one hold every slot below the floor. No message is lost once
/// the spares run.
#[test]
fn a_retired_configuration_leaves_f_plus_one_learners_of_each_slot_below_the_floor() {
    const WRITES: u64 = 600;
    let pool = [0, 1, 2, 3, 4, 5];
    // The default limits: a catch-up page holds at most `CATCHUP_BATCH`
    // (64) entries, and a learner gets one page for each beat.
    let limits = Limits::DEFAULT;
    let deployed = |id: u64| {
        let mut storage = MemStorage::for_node(id, &[0, 1, 2]);
        storage.config.nodes = pool.iter().copied().map(NodeId).collect();
        storage.config.matchmakers = vec![MatchmakerId(0)];
        ColocatedNode::new(&storage, limits)
    };
    let mut nodes: Vec<ColocatedNode> = (0..6).map(deployed).collect();
    let mut mms = registries(1);
    let old = |to: NodeId, _: &Message| to.0 < 3;

    // Node 0 leads {0, 1, 2}. The spares 3, 4 and 5 do not run yet.
    campaign(&mut nodes[0]);
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, old);
    assert!(nodes[0].is_leader());
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    for seq in 0..WRITES {
        let _ = nodes[0].propose_entry(entry(1, seq + 1, 7));
        let q = drain(&mut nodes[0]);
        deliver_filtered(&mut nodes, q, old);
    }
    // Two beats: the members report, then the leader carries the floor point.
    for _ in 0..2 {
        nodes[0].tick();
        let q = drain(&mut nodes[0]);
        deliver_filtered(&mut nodes, q, old);
    }
    let point = Slot(WRITES);
    for n in &nodes[..3] {
        assert_eq!(n.hard_state().chosen_index, Some(Slot(WRITES - 1)));
        assert_eq!(
            n.acceptor().first_slot(),
            point,
            "the floor point of {{0, 1, 2}}"
        );
    }

    // The spares start. From here the network is reliable. One beat reaches
    // the whole pool: a spare takes the floor point, and pulls one page.
    nodes[0].tick();
    pump(&mut nodes, 0);
    for n in &nodes[3..] {
        assert_eq!(n.acceptor().first_slot(), point, "a spare takes the point");
    }

    // The owner moves the journal onto the spares.
    let new = cfg(&[3, 4, 5]);
    assert!(matches!(
        nodes[0].reconfigure(&new),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(&mut nodes, 0);
    assert_eq!(*nodes[0].acceptors(), new);
    // The removed leader resigns once settled, and a member campaigns.
    let mut ticks = 0;
    while nodes[0].is_leader() {
        nodes[0].tick();
        pump(&mut nodes, 0);
        ticks += 1;
        assert!(ticks < 5, "the removed leader resigns");
    }
    campaign(&mut nodes[3]);
    let requests = drain_match_requests(&mut nodes[3]);
    for reply in matchmake(&mut mms, requests) {
        nodes[3].on_match_reply(reply);
    }
    pump(&mut nodes, 3);
    assert!(nodes[3].is_leader(), "node 3 leads {{3, 4, 5}}");
    nodes[3].set_election_timeout(NO_CHECK_QUORUM);

    // Its GC: a Phase-2 quorum of {3, 4, 5} reports an acceptor floor above
    // the fence, so the floor is effective and {0, 1, 2} may retire.
    let mut watermark = None;
    for _ in 0..200 {
        nodes[3].tick();
        pump(&mut nodes, 3);
        let requests = gc_requests(&mut nodes[3]);
        for ack in answer(&mut mms, &requests) {
            if let GcStep::Effective { watermark: w, .. } = nodes[3].on_gc_ack(&ack) {
                watermark = Some(w);
            }
        }
        if watermark.is_some() {
            break;
        }
    }
    let watermark = watermark.expect("the floor of node 3 is effective");
    // One more beat carries the effective floor to the removed nodes; each
    // asks the matchmaker for its retirement check, and may retire.
    nodes[3].tick();
    pump(&mut nodes, 3);
    for i in 0..3 {
        assert!(
            nodes[i].check_retirement(watermark),
            "node {i} asks its check"
        );
        let requests = drain_match_requests(&mut nodes[i]);
        for reply in matchmake(&mut mms, requests) {
            nodes[i].on_match_reply(reply);
        }
        assert!(nodes[i].may_retire(watermark), "node {i} may retire");
    }

    // {0, 1, 2} are shut down. Each slot below the acceptor floors of the
    // members in force must have f + 1 = 2 learners among them.
    for n in &nodes[3..] {
        assert_eq!(n.acceptor().first_slot(), point);
    }
    let orphans: Vec<u64> = (0..WRITES)
        .filter(|s| {
            nodes[3..]
                .iter()
                .filter(|n| n.chosen_at(Slot(*s)).is_some())
                .count()
                < 2
        })
        .collect();
    assert!(
        orphans.is_empty(),
        "below the acceptor floor {point} of the configuration in force, f + 1 learners hold \
         every slot; the nodes that may retire hold the only copies of slots {orphans:?}"
    );
}

/// The same move with no beat of the old leadership at the new members: a
/// `Nack` of an old member teaches each of them the floor (`on_nack`).
#[test]
fn a_floor_taught_by_a_nack_of_the_configuration_that_leaves_covers_its_gc() {
    const WRITES: u64 = 600;
    let pool = [0, 1, 2, 3, 4, 5];
    let deployed = |id: u64| deployed_node(id, &[0, 1, 2], &pool, 1);
    let mut nodes: Vec<ColocatedNode> = (0..6).map(deployed).collect();
    let mut mms = registries(1);
    let old = |to: NodeId, _: &Message| to.0 < 3;
    let elect = |nodes: &mut Vec<ColocatedNode>, mms: &mut Vec<Matchmaker>, i: usize| {
        campaign(&mut nodes[i]);
        let requests = drain_match_requests(&mut nodes[i]);
        for reply in matchmake(mms, requests) {
            nodes[i].on_match_reply(reply);
        }
        pump(nodes, i);
    };

    campaign(&mut nodes[0]);
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, old);
    assert!(nodes[0].is_leader());
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    for seq in 0..WRITES {
        let _ = nodes[0].propose_entry(entry(1, seq + 1, 7));
        let q = drain(&mut nodes[0]);
        deliver_filtered(&mut nodes, q, old);
    }
    for _ in 0..2 {
        nodes[0].tick();
        let q = drain(&mut nodes[0]);
        deliver_filtered(&mut nodes, q, old);
    }
    let point = Slot(WRITES);
    // The move onto nodes that never heard a beat of {0, 1, 2}.
    let new = cfg(&[3, 4, 5]);
    assert!(matches!(
        nodes[0].reconfigure(&new),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(&mut nodes, 0);
    let mut ticks = 0;
    while nodes[0].is_leader() {
        nodes[0].tick();
        pump(&mut nodes, 0);
        ticks += 1;
        assert!(ticks < 5, "the removed leader resigns");
    }
    for n in &nodes[3..] {
        assert_eq!(n.acceptor().first_slot(), Slot(0), "no beat taught a floor");
    }
    // Each new member campaigns once from slot 0: an old member refuses it
    // below its floor, and the `Nack` teaches the floor.
    for i in 3..6 {
        elect(&mut nodes, &mut mms, i);
        assert!(!nodes[i].is_leader());
        assert_eq!(
            nodes[i].acceptor().first_slot(),
            point,
            "a Nack taught node {i}"
        );
    }
    // A matchmaker refuses a round below the last one it registered, and
    // the node campaigns again above it.
    for _ in 0..4 {
        if !nodes[3].is_leader() {
            elect(&mut nodes, &mut mms, 3);
        }
    }
    assert!(nodes[3].is_leader(), "node 3 leads {{3, 4, 5}}");
    nodes[3].set_election_timeout(NO_CHECK_QUORUM);
    let mut watermark = None;
    for _ in 0..200 {
        nodes[3].tick();
        pump(&mut nodes, 3);
        let requests = gc_requests(&mut nodes[3]);
        for ack in answer(&mut mms, &requests) {
            if let GcStep::Effective { watermark: w, .. } = nodes[3].on_gc_ack(&ack) {
                watermark = Some(w);
            }
        }
        if watermark.is_some() {
            break;
        }
    }
    let watermark = watermark.expect("the floor of node 3 is effective");
    nodes[3].tick();
    pump(&mut nodes, 3);
    for i in 0..3 {
        assert!(
            nodes[i].check_retirement(watermark),
            "node {i} asks its check"
        );
        let requests = drain_match_requests(&mut nodes[i]);
        for reply in matchmake(&mut mms, requests) {
            nodes[i].on_match_reply(reply);
        }
        assert!(nodes[i].may_retire(watermark), "node {i} may retire");
    }
    let orphans = (0..WRITES)
        .filter(|s| {
            nodes[3..]
                .iter()
                .filter(|n| n.chosen_at(Slot(*s)).is_some())
                .count()
                < 2
        })
        .count();
    assert!(
        orphans == 0,
        "below the acceptor floor {point} of the configuration in force, f + 1 learners hold \
         every slot; the nodes that may retire hold the only copies of {orphans} slots"
    );
}
