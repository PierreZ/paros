//! Matchmaker garbage collection (#123), end to end at the leader: the
//! request goes out once the forgettability condition holds, the real
//! matchmakers answer it, and the floor becomes effective only at a
//! matchmaker quorum, naming the acceptors the shrink removed.

use super::*;
use crate::collector::GcStep;
use crate::matchmaker::{GcAck, GcRequest, ReconfigurePurpose, ReconfigureRequest};
use crate::node::replication::SOON_TICKS;

/// Three nodes and three matchmakers; node 0 leads, then shrinks the
/// configuration from `{0, 1, 2}` to `{0, 1}` and decides one write under
/// it, so its GC campaign is covered and node 2 is retirable.
fn shrunk_cluster() -> ([ColocatedNode; 3], Vec<Matchmaker>) {
    shrunk_cluster_after(0)
}

/// [`shrunk_cluster`], with `proposed` writes chosen before the shrink.
fn shrunk_cluster_after(proposed: u64) -> ([ColocatedNode; 3], Vec<Matchmaker>) {
    shrink(
        [0, 1, 2].map(|i| deployed_node(i, &[0, 1, 2], &[0, 1, 2], 3)),
        proposed,
    )
}

/// The moves of [`shrunk_cluster_after`] over `nodes`.
fn shrink(mut nodes: [ColocatedNode; 3], proposed: u64) -> ([ColocatedNode; 3], Vec<Matchmaker>) {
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
pub(super) fn gc_requests(n: &mut ColocatedNode) -> Vec<(MatchmakerId, GcRequest)> {
    n.resend_gc();
    drain_with(n, |ready| ready.gc_requests().to_vec()).1
}

/// Each addressed matchmaker answers its request as a driver does.
pub(super) fn answer(mms: &mut [Matchmaker], requests: &[(MatchmakerId, GcRequest)]) -> Vec<GcAck> {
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

/// A leadership that waits for its GC gets a report and a floor on its first
/// beat, however seldom the learners report: a quiet journal ends a move. Once
/// the floor is effective, the marks wait for a reporting beat again.
#[test]
fn a_gc_that_waits_needs_no_reporting_beat() {
    let nodes = [0, 1, 2].map(|i| {
        let mut node = deployed_node(i, &[0, 1, 2], &[0, 1, 2], 3);
        node.limits.report_beats = u64::MAX;
        node
    });
    let (mut nodes, mut mms) = shrink(nodes, 1);
    assert!(nodes[0].gc_pending(), "the first beat covers the campaign");
    let floors = |nodes: &[ColocatedNode; 3]| nodes.each_ref().map(|n| n.acceptor().first_slot());
    let requests = gc_requests(&mut nodes[0]);
    for ack in answer(&mut mms, &requests) {
        let _ = nodes[0].on_gc_ack(&ack);
    }
    assert!(nodes[0].gc_effective().is_some());
    let before = floors(&nodes);
    let _ = nodes[0].propose_entry(entry(1, 2, 1));
    pump(&mut nodes, 0);
    for _ in 0..3 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    assert_eq!(floors(&nodes), before, "no reporting beat came");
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
            from_ballot: None,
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
        beat: 1,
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
        beat: 1,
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

/// The writes of [`move_onto_fresh_nodes`]: more than nine catch-up pages of
/// `CATCHUP_BATCH` entries, and a learner gets one page for each beat.
const LONG_LOG: u64 = 600;

/// Node `i` registers its campaign or its move, and every message is
/// delivered.
fn register(nodes: &mut [ColocatedNode], mms: &mut [Matchmaker], i: usize) {
    let requests = drain_match_requests(&mut nodes[i]);
    for reply in matchmake(mms, requests) {
        nodes[i].on_match_reply(reply);
    }
}

/// Node 0 leads `{0, 1, 2}` and chooses [`LONG_LOG`] slots, and the floor
/// point of these members passes them all. The nodes 3, 4 and 5 start
/// after that. When `beat`, one beat of node 0 reaches them. Then node 0 moves
/// the journal onto `{3, 4, 5}` and resigns.
fn move_onto_fresh_nodes(beat: bool) -> (Vec<ColocatedNode>, Vec<Matchmaker>) {
    let pool = [0, 1, 2, 3, 4, 5];
    let mut nodes: Vec<ColocatedNode> = (0..6)
        .map(|id| deployed_node(id, &[0, 1, 2], &pool, 1))
        .collect();
    let mut mms = registries(1);
    let to_old = |nodes: &mut [ColocatedNode]| {
        let sent = drain(&mut nodes[0]);
        deliver_filtered(nodes, sent, |to, _| to.0 < 3);
    };
    campaign(&mut nodes[0]);
    register(&mut nodes, &mut mms, 0);
    to_old(&mut nodes);
    assert!(nodes[0].is_leader());
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    for seq in 0..LONG_LOG {
        let _ = nodes[0].propose_entry(entry(1, seq + 1, 7));
        to_old(&mut nodes);
    }
    // Two beats: the members report, then the leader carries the point.
    for _ in 0..2 {
        nodes[0].tick();
        to_old(&mut nodes);
    }
    for n in &nodes[..3] {
        assert_eq!(n.acceptor().first_slot(), Slot(LONG_LOG));
    }
    if beat {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[3, 4, 5])),
        ReconfigureResult::Started(_)
    ));
    register(&mut nodes, &mut mms, 0);
    pump(&mut nodes, 0);
    for _ in 0..5 {
        if nodes[0].is_leader() {
            nodes[0].tick();
            pump(&mut nodes, 0);
        }
    }
    assert!(!nodes[0].is_leader(), "the removed leader resigns");
    (nodes, mms)
}

/// Node `i` campaigns, and every message is delivered.
fn elect(nodes: &mut [ColocatedNode], mms: &mut [Matchmaker], i: usize) {
    campaign(&mut nodes[i]);
    register(nodes, mms, i);
    pump(nodes, i);
}

/// Node 3 leads `{3, 4, 5}` until its GC floor is effective, and the nodes
/// 0, 1 and 2 retire on it. Each slot below the acceptor floors of the
/// members in force then has `f + 1 = 2` learners among them.
fn retire_the_old_members(mut nodes: Vec<ColocatedNode>, mut mms: Vec<Matchmaker>) {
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
    // One more beat carries the effective floor to the removed nodes.
    nodes[3].tick();
    pump(&mut nodes, 3);
    for n in &mut nodes[..3] {
        assert!(n.check_retirement(watermark), "a node asks its check");
        let requests = drain_match_requests(n);
        for reply in matchmake(&mut mms, requests) {
            n.on_match_reply(reply);
        }
        assert!(n.may_retire(watermark), "a removed node may retire");
    }
    let in_force = &nodes[3..];
    for n in in_force {
        assert_eq!(n.acceptor().first_slot(), Slot(LONG_LOG));
    }
    let holders = |slot: u64| {
        let held = in_force
            .iter()
            .filter(|n| n.chosen_at(Slot(slot)).is_some());
        held.count()
    };
    let orphans: Vec<u64> = (0..LONG_LOG).filter(|slot| holders(*slot) < 2).collect();
    assert!(
        orphans.is_empty(),
        "the nodes that may retire hold the last copies of the slots {orphans:?}"
    );
}

/// A move onto fresh nodes, whose acceptor floors come from the floor point
/// of the configuration that leaves (#1962 (GC lets the last copies go)).
/// The members of that configuration may retire only when `f + 1` learners
/// of the new one hold every slot below the floor. No message is lost once
/// the fresh nodes run.
#[test]
fn a_retired_configuration_leaves_f_plus_one_learners_of_each_slot_below_the_floor() {
    let (mut nodes, mut mms) = move_onto_fresh_nodes(true);
    for n in &nodes[3..] {
        assert_eq!(
            n.acceptor().first_slot(),
            Slot(LONG_LOG),
            "a beat taught it"
        );
    }
    elect(&mut nodes, &mut mms, 3);
    retire_the_old_members(nodes, mms);
}

/// The same move with no beat of the old leadership at the new members: a
/// `Nack` of an old member teaches each of them the floor (`on_nack`).
#[test]
fn a_floor_taught_by_a_nack_of_the_configuration_that_leaves_covers_its_gc() {
    let (mut nodes, mut mms) = move_onto_fresh_nodes(false);
    for i in 3..6 {
        assert_eq!(nodes[i].acceptor().first_slot(), Slot(0), "no beat came");
        // An old member refuses a campaign from slot 0, below its floor.
        elect(&mut nodes, &mut mms, i);
        assert!(!nodes[i].is_leader());
        assert_eq!(nodes[i].acceptor().first_slot(), Slot(LONG_LOG));
    }
    // A matchmaker refuses a round below the last one it registered, and
    // the node campaigns again above it.
    for _ in 0..4 {
        if !nodes[3].is_leader() {
            elect(&mut nodes, &mut mms, 3);
        }
    }
    retire_the_old_members(nodes, mms);
}

/// Nodes 0 to 6 are the members, with `f = 1`, and node 0 leads. The network
/// cuts nodes 0, 1 and 2 from the rest. Node 3 wins, moves the journal onto
/// nodes 3, 7 and 8, and makes its GC floor effective. It then chooses four
/// more slots, whose `Commit`s reach only nodes 1 and 2. Node 0 still leads
/// its own ballot. Returns the nodes and the first of the four slots.
fn an_old_leader_beats_on() -> (Vec<ColocatedNode>, Slot) {
    let pool: Vec<u64> = (0..9).collect();
    let members: Vec<u64> = (0..7).collect();
    let mut nodes: Vec<ColocatedNode> = pool
        .iter()
        .map(|id| deployed_node(*id, &members, &pool, 1))
        .collect();
    let mut mms = registries(1);
    elect(&mut nodes, &mut mms, 0);
    for n in &mut nodes {
        n.set_election_timeout(NO_CHECK_QUORUM);
    }
    // The operator names the lower `f`: nodes 1 and 2 are then `f + 1`.
    let moved = nodes[0].reconfigure(&cfg(&members).with_failures(1));
    assert!(matches!(moved, ReconfigureResult::Started(_)));
    register(&mut nodes, &mut mms, 0);
    pump(&mut nodes, 0);
    assert_eq!(nodes[0].acceptors().failures(), 1);
    let _ = nodes[0].propose_entry(entry(1, 1, 7));
    pump(&mut nodes, 0);
    for _ in 0..2 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    let far_side = |nodes: &mut Vec<ColocatedNode>| {
        let sent = drain(&mut nodes[3]);
        deliver_filtered(nodes, sent, |to, _| to.0 >= 3);
    };
    // The first campaign can be below the ballot of node 0.
    while !nodes[3].is_leader() {
        campaign(&mut nodes[3]);
        register(&mut nodes, &mut mms, 3);
        far_side(&mut nodes);
    }
    nodes[3].set_election_timeout(NO_CHECK_QUORUM);
    let moved = nodes[3].reconfigure(&cfg(&[3, 7, 8]));
    assert!(matches!(moved, ReconfigureResult::Started(_)));
    register(&mut nodes, &mut mms, 3);
    far_side(&mut nodes);
    for _ in 0..10 {
        nodes[3].tick();
        far_side(&mut nodes);
        let requests = gc_requests(&mut nodes[3]);
        for ack in answer(&mut mms, &requests) {
            let _ = nodes[3].on_gc_ack(&ack);
        }
    }
    assert!(nodes[3].gc_effective().is_some(), "the old members may go");
    let first = nodes[3].proposer().next_slot();
    for seq in 2..6 {
        let _ = nodes[3].propose_entry(entry(1, seq, 7));
        let sent = drain(&mut nodes[3]);
        deliver_filtered(&mut nodes, sent, |to, msg| match msg {
            Message::Commit { .. } => to.0 == 1 || to.0 == 2,
            _ => to.0 >= 3,
        });
    }
    assert!(nodes[0].is_leader(), "node 0 heard no later ballot");
    (nodes, first)
}

/// Two beats of node 0: its members answer the first one, and the second one
/// reaches the members of the later configuration.
fn beat_at_the_later_members(nodes: &mut [ColocatedNode]) {
    for later in [false, true] {
        nodes[0].tick();
        let sent = drain(&mut nodes[0]);
        deliver_filtered(nodes, sent, |to, msg| match msg {
            Message::Heartbeat { .. } => (to.0 >= 7) == later,
            Message::HeartbeatAck { .. } => to.0 == 0,
            _ => false,
        });
    }
}

/// A leader that does not know the later ballot hears that `f + 1` of its
/// members hold slots which that ballot chose. Its floor point stops at its
/// own prefix: the later configuration keeps its votes, because the old
/// members may retire.
#[test]
fn the_floor_point_of_a_deposed_leader_stops_at_its_own_prefix() {
    let (mut nodes, first) = an_old_leader_beats_on();
    assert!(nodes[1].first_unchosen() > first && nodes[2].first_unchosen() > first);
    beat_at_the_later_members(&mut nodes);
    for later in [7, 8] {
        let acceptor = nodes[later].acceptor();
        assert!(
            acceptor.first_slot() <= first,
            "node {later} keeps its votes"
        );
        assert!(acceptor.records().contains_key(&first));
    }
}

/// A trim point names no ballot. A leader that jumps past its prefix and past
/// the acceptor floor may skip slots of a later ballot, so it stops leading,
/// and no floor point of it covers them.
#[test]
fn a_leader_that_jumps_past_the_acceptor_floor_stops_leading() {
    let (mut nodes, first) = an_old_leader_beats_on();
    let _ = nodes[0].catch_up_request(first);
    nodes[0].step(Message::TrimmedTo {
        from: NodeId(1),
        point: Slot(first.0 + 4),
        state: crate::journal::JournalState::default(),
        start: None,
        next: None,
    });
    assert!(nodes[0].first_unchosen() > first, "the jump is taken");
    beat_at_the_later_members(&mut nodes);
    for later in [7, 8] {
        let acceptor = nodes[later].acceptor();
        assert!(acceptor.records().contains_key(&first), "node {later}");
    }
    assert!(!nodes[0].is_leader(), "the jump ends the leadership");
    // Node 0 waits for a live leader before it campaigns: the beat of node
    // 3 stops its clock, and it never campaigns against node 3.
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    nodes[3].tick();
    let sent = drain(&mut nodes[3]);
    deliver_filtered(&mut nodes, sent, |to, msg| {
        to.0 == 0 && matches!(msg, Message::Heartbeat { .. })
    });
    assert_eq!(nodes[0].leader(), Some(NodeId(3)));
    for _ in 0..4 * SOON_TICKS {
        nodes[0].tick();
        let _ = drain(&mut nodes[0]);
    }
    assert_eq!(nodes[0].leader(), Some(NodeId(3)));
    assert_eq!(
        nodes[0].ballot(),
        nodes[3].ballot(),
        "node 0 follows node 3 and does not campaign"
    );
    assert!(nodes[3].is_leader());
}

/// A leader at the highest ballot that jumps past its acceptor floor stops
/// leading, and its followers still wait for its beats. It campaigns after
/// `SOON_TICKS` with no leader, not after its election timeout; with no
/// election clock it never campaigns by itself.
#[test]
fn a_leader_that_jumps_past_its_floor_campaigns_soon() {
    for timeout in [NO_CHECK_QUORUM, 0] {
        let ids: [u64; 3] = [0, 1, 2];
        let mut nodes = ids.map(|id| deployed_node(id, &ids, &ids, 1));
        elect(&mut nodes, &mut registries(1), 0);
        let _ = nodes[0].propose_entry(entry(1, 1, 7));
        pump(&mut nodes, 0);
        let led = nodes[0].ballot();
        let own = nodes[0].first_unchosen();
        nodes[0].end_past_floor(Slot(own.0 + 1));
        assert!(!nodes[0].is_leader());
        assert_eq!(
            nodes[1].leader(),
            Some(NodeId(0)),
            "node 1 waits for node 0"
        );
        nodes[0].set_election_timeout(timeout);
        // A late decision of its own old round is no sign of a leader.
        nodes[0].step(Message::Commit {
            from: Party::Node(NodeId(1)),
            slot: Slot(0),
            ballot: led,
            command: ucmd(1, 1, 7),
        });
        // `SOON_TICKS` is two ticks: none after one, a campaign after two.
        nodes[0].tick();
        assert_eq!(nodes[0].ballot(), led, "one tick is too soon");
        nodes[0].tick();
        if timeout == 0 {
            assert_eq!(nodes[0].ballot(), led, "no clock, no campaign");
        } else {
            assert!(
                nodes[0].ballot().round > led.round,
                "node 0 campaigns again, above its old round"
            );
        }
    }
}

/// A floor point covers the slots below the acceptor floor already, so a
/// leader that jumps no higher leads on.
#[test]
fn a_leader_that_jumps_below_the_acceptor_floor_leads_on() {
    let (mut nodes, first) = an_old_leader_beats_on();
    let point = Slot(first.0 + 4);
    nodes[0].raise_acceptor_floor(point);
    let _ = nodes[0].catch_up_request(first);
    nodes[0].step(Message::TrimmedTo {
        from: NodeId(1),
        point,
        state: crate::journal::JournalState::default(),
        start: None,
        next: None,
    });
    assert!(nodes[0].first_unchosen() >= point, "the jump is taken");
    assert!(nodes[0].is_leader());
}

/// A jump to the leader's own prefix, over a hole of its fold, skips no slot
/// of a later ballot, so the leader leads on.
#[test]
fn a_leader_that_jumps_to_its_own_prefix_leads_on() {
    let ids: [u64; 3] = [0, 1, 2];
    let mut nodes = ids.map(|id| deployed_node(id, &ids, &ids, 1));
    elect(&mut nodes, &mut registries(1), 0);
    let _ = nodes[0].propose_entry(entry(1, 1, 7));
    pump(&mut nodes, 0);
    let own = nodes[0].first_unchosen();
    assert!(own > nodes[0].acceptor().first_slot());
    nodes[0].end_past_floor(own);
    assert!(nodes[0].is_leader());
    nodes[0].end_past_floor(Slot(own.0 + 1));
    assert!(!nodes[0].is_leader(), "one slot more ends the leadership");
}

/// With the default `f` of each size, and as many members down for good as the
/// configuration tolerates, the floor point passes every chosen slot and the
/// GC floor of each move is effective: 5 to 5, 5 to 3, 3 to 5, and moves that
/// change only `f`.
#[test]
fn the_floor_point_and_gc_advance_with_f_members_down_through_each_size() {
    let pool: Vec<u64> = (0..9).collect();
    let mut nodes: Vec<ColocatedNode> = pool
        .iter()
        .map(|id| deployed_node(*id, &[0, 1, 2, 3, 4], &pool, 1))
        .collect();
    let mut mms = registries(1);
    let mut seq = 0;
    let mut run = |nodes: &mut Vec<ColocatedNode>, to: Option<AcceptorConfig>, down: &[u64]| {
        let flow = |nodes: &mut Vec<ColocatedNode>| {
            for _ in 0..40 {
                let mut sent = Vec::new();
                for n in nodes.iter_mut() {
                    sent.extend(drain(n));
                }
                if sent.is_empty() {
                    break;
                }
                for (dst, msg) in sent {
                    if !down.contains(&dst.0) {
                        step_at(nodes, dst, msg);
                    }
                }
            }
        };
        match to {
            None => campaign(&mut nodes[0]),
            Some(config) => assert!(matches!(
                nodes[0].reconfigure(&config),
                ReconfigureResult::Started(_)
            )),
        }
        register(nodes, &mut mms, 0);
        nodes[0].set_election_timeout(NO_CHECK_QUORUM);
        flow(nodes);
        assert!(nodes[0].is_leader());
        for _ in 0..3 {
            seq += 1;
            let _ = nodes[0].propose_entry(entry(1, seq, 7));
            flow(nodes);
        }
        let end = nodes[0].first_unchosen();
        for _ in 0..12 {
            nodes[0].tick();
            flow(nodes);
            let requests = gc_requests(&mut nodes[0]);
            for ack in answer(&mut mms, &requests) {
                let _ = nodes[0].on_gc_ack(&ack);
            }
        }
        let f = nodes[0].acceptors().failures();
        assert_eq!(nodes[0].acceptor().first_slot(), end, "floor, f = {f}");
        assert!(nodes[0].gc_effective().is_some(), "GC, f = {f}");
    };
    run(&mut nodes, None, &[3, 4]);
    run(
        &mut nodes,
        Some(cfg(&[0, 1, 2, 3, 4]).with_failures(1)),
        &[3, 4],
    );
    run(&mut nodes, Some(cfg(&[0, 1, 2, 3, 4])), &[3, 4]);
    run(&mut nodes, Some(cfg(&[0, 1, 2, 3, 5])), &[3, 4]);
    run(&mut nodes, Some(cfg(&[0, 1, 2, 5, 6])), &[3, 4]);
    run(&mut nodes, Some(cfg(&[0, 1, 2])), &[2, 3, 4]);
    run(&mut nodes, Some(cfg(&[0, 1, 2, 5, 7])), &[2, 3, 4, 7]);
}

/// #1873 rule E: a leader reports at most a registry page of prior
/// configurations in its feedback, the newest, and counts the ones it
/// leaves out; `configs_in_force` still names every one.
#[test]
fn the_feedback_reports_a_page_of_prior_configurations() {
    let page = Limits {
        registry_page: 1,
        ..Limits::DEFAULT
    };
    let mut nodes = [0, 1, 2].map(|i| deployed_node_with(i, &[0, 1, 2], &[0, 1, 2], 3, page));
    let mut mms = registries(3);
    campaign(&mut nodes[0]);
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(&mut nodes, 0);
    assert!(nodes[0].is_leader());
    for target in [cfg(&[0, 1]), cfg(&[0, 2])] {
        assert!(matches!(
            nodes[0].reconfigure(&target),
            ReconfigureResult::Started(_)
        ));
        let requests = drain_match_requests(&mut nodes[0]);
        for reply in matchmake(&mut mms, requests) {
            nodes[0].on_match_reply(reply);
        }
        pump(&mut nodes, 0);
        assert!(nodes[0].is_leader());
        assert_eq!(*nodes[0].acceptors(), target);
    }
    let (prior, _) = nodes[0].configs_in_force().expect("node 0 leads");
    assert_eq!(prior, vec![&cfg(&[0, 1, 2]), &cfg(&[0, 1])]);
    let leading = nodes[0].feedback().leading.expect("node 0 leads");
    assert_eq!(leading.prior, vec![cfg(&[0, 1])], "the newest page");
    assert_eq!(leading.prior_cut, 1, "the older one is counted");
}
