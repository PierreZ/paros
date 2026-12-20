use super::*;
use crate::membership::QuorumSystem;

fn config(members: &[u64]) -> AcceptorConfig {
    AcceptorConfig::new(
        members.iter().copied().map(NodeId).collect(),
        QuorumSystem::Majority,
    )
}

fn set(generation: u64) -> MatchmakerSet {
    MatchmakerSet::new(
        MatchmakerGeneration(generation),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    )
}

fn ballot(round: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(0),
        step: 0,
    }
}

fn ack(matchmaker: u64, generation: u64, watermark: Ballot) -> GcAck {
    GcAck {
        matchmaker: MatchmakerId(matchmaker),
        generation: MatchmakerGeneration(generation),
        applied: true,
        watermark,
        newer: None,
        stopped: false,
    }
}

/// The fence the collector was built with is the one it reports: the GC
/// wiring judges the cover by it.
#[test]
fn the_fence_is_the_one_the_campaign_gave() {
    let gc = Collector::new(MatchmakerGeneration(0), Some(Slot(7)), &[]);
    assert_eq!(gc.fence(), Some(Slot(7)));
    let open = Collector::new(MatchmakerGeneration(0), None, &[]);
    assert_eq!(open.fence(), None);
}

/// An effective floor that was never requested is a state no fold reaches:
/// the check must name it.
#[test]
#[should_panic(expected = "an effective floor was requested first")]
fn an_effective_floor_that_was_never_requested_breaks_the_check() {
    let mut gc = Collector::new(MatchmakerGeneration(0), None, &[]);
    gc.effective = Some((ballot(1), Vec::new()));
    gc.assert_invariants();
}

/// An ack counted before the requests went out breaks the check.
#[test]
#[should_panic(expected = "no ack is counted before the requests")]
fn an_ack_before_the_requests_breaks_the_check() {
    let mut gc = Collector::new(MatchmakerGeneration(0), None, &[]);
    gc.acked_by.insert(MatchmakerId(0));
    gc.assert_invariants();
}

/// A floor that retires a node `H_b` never named breaks the check.
#[test]
#[should_panic(expected = "a floor retires only members of H_b")]
fn a_floor_that_retires_a_stranger_breaks_the_check() {
    let mut gc = Collector::new(MatchmakerGeneration(0), None, &[config(&[0, 1, 2])]);
    gc.requested = true;
    gc.effective = Some((ballot(1), vec![NodeId(9)]));
    gc.assert_invariants();
}

/// A new generation starts the tally over: the requests must go out again
/// and the acks of the replaced generation count for nothing.
#[test]
fn a_new_generation_starts_the_tally_over() {
    let mut gc = Collector::new(MatchmakerGeneration(0), None, &[]);
    gc.request();
    let b = ballot(3);
    let c = config(&[0, 1, 2]);
    assert_eq!(
        gc.fold_ack(&ack(0, 0, b), &set(0), b, &c),
        GcStep::Acked { remaining: 1 }
    );
    gc.reset_for_generation(MatchmakerGeneration(1));
    assert!(!gc.requested(), "the new generation is asked again");
    assert_eq!(
        gc.fold_ack(&ack(1, 1, b), &set(1), b, &c),
        GcStep::Ignored,
        "no ack counts before the requests to the new generation"
    );
    gc.request();
    assert_eq!(
        gc.fold_ack(&ack(1, 1, b), &set(1), b, &c),
        GcStep::Acked { remaining: 1 },
        "the ack of the replaced generation is not carried over"
    );
}

/// An ack whose generation matches the set but not the generation the
/// tally addressed is ignored: the tally counts one generation only.
#[test]
fn an_ack_for_a_set_the_tally_did_not_address_is_ignored() {
    let mut gc = Collector::new(MatchmakerGeneration(0), None, &[]);
    gc.request();
    let b = ballot(3);
    let c = config(&[0, 1, 2]);
    for m in 0..3 {
        assert_eq!(
            gc.fold_ack(&ack(m, 1, b), &set(1), b, &c),
            GcStep::Ignored,
            "matchmaker {m}"
        );
    }
    assert!(gc.effective().is_none());
}

/// A refusal never counts, even with a floor at or above the ballot: one
/// applied ack and one refusal are not a quorum (MMP §3.4,
/// `301b57d:specs/tla/handover-gc/` `collector_applied`).
#[test]
fn a_refusal_is_never_counted() {
    let mut gc = Collector::new(MatchmakerGeneration(0), None, &[config(&[0, 1, 2])]);
    gc.request();
    let b = ballot(3);
    let c = config(&[0, 1]);
    assert_eq!(
        gc.fold_ack(&ack(0, 0, b), &set(0), b, &c),
        GcStep::Acked { remaining: 1 }
    );
    let refusal = GcAck {
        applied: false,
        ..ack(1, 0, ballot(9))
    };
    assert_eq!(gc.fold_ack(&refusal, &set(0), b, &c), GcStep::Ignored);
    assert!(
        gc.effective().is_none(),
        "a refusal made the floor effective"
    );
    assert_eq!(
        gc.fold_ack(&ack(1, 0, b), &set(0), b, &c),
        GcStep::Effective {
            watermark: b,
            retired: vec![NodeId(2)],
        },
        "the same matchmaker's applied ack still counts"
    );
}

/// The cover is Matchmaker Paxos §3.5 scenario 3: a Phase-2 quorum of the
/// configuration reports an acceptor floor strictly above the fence. A floor
/// at the fence leaves the fence slot's votes in place, so it does not count.
#[test]
fn the_cover_counts_acceptor_floors_above_the_fence() {
    let c = config(&[0, 1, 2]);
    let mut gc = Collector::new(MatchmakerGeneration(0), Some(Slot(4)), &[]);
    let own = Some((NodeId(0), Some(Slot(5))));
    assert!(!gc.covered(&c, own), "no peer has reported");
    gc.note_floor(NodeId(1), Some(Slot(4)));
    assert!(!gc.covered(&c, own), "a floor at the fence does not count");
    gc.note_floor(NodeId(1), Some(Slot(5)));
    assert!(gc.covered(&c, own), "a floor above the fence counts");
    assert!(
        !gc.covered(&c, Some((NodeId(0), Some(Slot(4))))),
        "the own floor at the fence does not count"
    );
}

/// Only members of the configuration count toward the cover, and a lower
/// report never lowers a peer's tally.
#[test]
fn the_cover_counts_members_only_and_keeps_the_highest_floor() {
    let c = config(&[0, 1, 2]);
    let mut gc = Collector::new(MatchmakerGeneration(0), Some(Slot(2)), &[]);
    gc.note_floor(NodeId(7), Some(Slot(9)));
    gc.note_floor(NodeId(1), Some(Slot(9)));
    assert!(
        !gc.covered(&c, None),
        "a non-member and one member are no quorum"
    );
    gc.note_floor(NodeId(2), Some(Slot(3)));
    gc.note_floor(NodeId(2), Some(Slot(1)));
    gc.note_floor(NodeId(2), None);
    assert!(
        gc.covered(&c, None),
        "a lower report keeps the higher floor"
    );
}

/// With no fence (nothing to cover), every member counts.
#[test]
fn an_open_fence_is_covered_by_any_quorum() {
    let c = config(&[0, 1, 2]);
    let gc = Collector::new(MatchmakerGeneration(0), None, &[]);
    assert!(gc.covered(&c, None));
}

/// Once the floor is effective, a late ack counts toward the tally that
/// asks every matchmaker (frankenpaxos) only when it applied the floor in
/// force, for the generation of the tally: each leg alone is not enough
/// (#1853 (stale registration shards)).
#[test]
fn a_late_ack_completes_the_tally_only_when_it_applied_the_floor_in_force() {
    let mut gc = Collector::new(MatchmakerGeneration(0), None, &[config(&[0, 1, 2])]);
    gc.request();
    let b = ballot(3);
    let c = config(&[0, 1]);
    gc.fold_ack(&ack(0, 0, b), &set(0), b, &c);
    assert!(matches!(
        gc.fold_ack(&ack(1, 0, b), &set(0), b, &c),
        GcStep::Effective { .. }
    ));
    assert!(gc.follows(&set(0)) && !gc.follows(&set(1)));
    assert!(!gc.complete(&set(0)), "matchmaker 2 did not take the floor");
    let refused = GcAck {
        applied: false,
        ..ack(2, 0, b)
    };
    let below = ack(2, 0, ballot(2));
    let other = ack(2, 1, b);
    for late in [refused, below] {
        assert_eq!(gc.fold_ack(&late, &set(0), b, &c), GcStep::Ignored);
        assert!(!gc.complete(&set(0)), "{late:?} counted");
    }
    assert_eq!(gc.fold_ack(&other, &set(1), b, &c), GcStep::Ignored);
    assert!(!gc.complete(&set(0)), "an ack of generation 1 counted");
    assert_eq!(gc.fold_ack(&other, &set(0), b, &c), GcStep::Ignored);
    assert!(
        !gc.complete(&set(0)),
        "an ack of generation 1 counted for 0"
    );
    assert_eq!(gc.fold_ack(&ack(2, 0, b), &set(0), b, &c), GcStep::Ignored);
    assert!(gc.complete(&set(0)), "every matchmaker took the floor");
    assert!(!gc.complete(&set(1)), "a later generation is not complete");
}
