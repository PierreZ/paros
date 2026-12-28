//! The retire fence (#1002 (retire fence gaps)): a node retires only when no
//! registration above the floor names it. #893 (retire fence) fenced the
//! registrant's own campaign, in memory. Two paths stayed open: a removed
//! member that a stale belief of another node names (gap A), and the
//! registrant after a restart (gap B). Either one leaves a registration
//! above the floor whose Phase-1 quorum needs a node that is gone, and no
//! later campaign wins.

use super::*;
use crate::contract::write::{RetireMark, WriteOp};
use crate::matchmaker::{
    Bound, MatchPurpose, MatchRefusal, MatchmakerReconfigurer, ReconfigurerPhase,
};
use crate::membership::MatchmakerSet;
use crate::node::{OrderResult, StoredConfig};

/// Persist `n`'s ready batch into `storage`, as a driver does, and return
/// the matchmaking requests it sends.
fn persist(n: &mut ColocatedNode, storage: &mut MemStorage) -> Vec<(MatchmakerId, MatchRequest)> {
    let ready = n.ready();
    storage.apply(ready.writes());
    let requests = ready.match_requests().to_vec();
    ready.advance();
    requests
}

/// `node` hears a beat of node 0, the leader at `ballot`, with
/// `config` in force and `gc_floor` effective; it persists what it wrote.
fn hear_leader(
    node: &mut ColocatedNode,
    ballot: Ballot,
    config: AcceptorConfig,
    gc_floor: Option<Ballot>,
) {
    node.step(Message::Heartbeat {
        from: NodeId(0),
        ballot,
        commit: None,
        config: Some(config),
        fence: None,
        gc_floor,
        floor: Slot(0),
        beat: 1,
    });
    node.ready().advance();
}

/// Register `config` at `ballot` from `from` at every matchmaker of `mms`.
fn register(mms: &mut [Matchmaker], request: &MatchRequest) {
    for mm in mms.iter_mut() {
        mm.step(request.clone());
        mm.ready().advance();
    }
}

/// Gap A. Configuration `{0,3}`, a majority of two: every Phase 1 needs both.
/// A reconfiguration to `{0,1,2}` wins at 12 and its floor is effective.
/// Node 2 missed it, and its campaign registers the stale belief
/// `(13, {0,3})`. Node 3 did
/// not campaign: its fence is its last membership, below 12. If it retired
/// on the floor 12, every later campaign would need its promise and no
/// leader would win again. The node must not retire on the floor alone.
#[test]
fn a_stale_belief_of_another_node_holds_the_removed_member() {
    let mut mms = registries(3);
    let mut n3 = deployed_node(3, &[0, 1, 2, 3], &[0, 1, 2, 3], 3);
    let generation = n3
        .matchmaker_set()
        .expect("a matchmaker deployment")
        .generation;
    let old = cfg(&[0, 3]);
    let new = cfg(&[0, 1, 2]);
    // Node 0 led at 3 under `{0,3}`: node 3 was a member at 3.
    let member_at = ballot(3, 0);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(0), member_at, old.clone(), generation),
    );
    hear_leader(&mut n3, member_at, old.clone(), None);
    assert!(n3.is_acceptor());
    assert_eq!(n3.last_member_ballot(), member_at);
    // The reconfiguration to `{0,1,2}` wins at 12 and its floor is
    // effective at every matchmaker.
    let w = ballot(12, 0);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(0), w, new.clone(), generation),
    );
    for mm in &mut mms {
        let _ = mm.advance_gc_watermark(generation, w);
        mm.ready().advance();
    }
    // Node 2 missed it: its campaign registers the stale belief at 13. The
    // matchmakers answer with the reconfiguration, node 2 stops, and the
    // registration stays.
    let stale = ballot(13, 2);
    register(
        &mut mms,
        &MatchRequest::new(NodeId(2), stale, old.clone(), generation),
    );
    // Node 3 hears the leader at 12: it is outside, its belief is bound to
    // the floor, and the beat carries the floor.
    hear_leader(&mut n3, w, new.clone(), Some(w));
    assert!(!n3.is_acceptor());
    assert_eq!(n3.acceptors_since(), w);
    assert_eq!(n3.gc_floor_heard(), Some(w));
    // Why it matters: the next campaign's `H_b` holds the stale belief,
    // and `{0,1,2}` is no Phase-1 quorum of it.
    let next = MatchRequest::new(NodeId(0), ballot(14, 0), new.clone(), generation);
    let mut prior = Vec::new();
    for mm in &mut mms {
        mm.step(next.clone());
        let ready = mm.ready();
        for reply in ready.match_replies() {
            if let MatchOutcome::Registered { history, .. } = &reply.outcome {
                prior.extend(history.values().map(|r| r.config.clone()));
            }
        }
        ready.advance();
    }
    assert!(prior.contains(&old), "the stale belief is in `H_b`");
    let survivors = [0, 1, 2].map(NodeId).into_iter().collect();
    assert!(!old.has_phase1_quorum(&survivors));
    // So node 3 may not retire on the floor 12, by `Retire` or on a beat.
    assert!(
        !n3.may_retire(w),
        "a registration above the floor names this node"
    );
    assert!(!n3.may_retire_heard());
    // The check asks the matchmakers. Each one names the stale belief at
    // 13, and the fence rises to it, durably.
    assert!(n3.retirement_unchecked(w));
    assert_eq!(n3.feedback().retirement_unchecked, Some(w));
    assert!(n3.check_retirement_heard(), "the check opens");
    let requests = drain_match_requests(&mut n3);
    assert!(all_check(&requests, w), "a check on the floor");
    let mut writes = Vec::new();
    for reply in matchmake(&mut mms, requests) {
        let _ = n3.on_match_reply(reply);
        let ready = n3.ready();
        writes.extend(ready.writes().to_vec());
        ready.advance();
    }
    assert!(n3.query.retire().is_none(), "a name ends the check");
    assert!(!n3.is_acceptor());
    assert_eq!(n3.registration_fence(), stale);
    assert!(writes.contains(&WriteOp::RegistrationFence(stale)));
    assert!(!n3.retirement_unchecked(w), "the check is done");
    assert!(!n3.may_retire(w));
    assert!(!n3.may_retire_heard());
    assert_eq!(n3.gc_floor_heard(), Some(w));
    assert_eq!(
        n3.feedback().retirement_unchecked,
        None,
        "a checked node that may not retire asks for no check"
    );
    // A later leader (node 3 still answers, so it can win) makes its floor
    // effective above the stale belief: the matchmakers collect it.
    let later = ballot(15, 0);
    for mm in &mut mms {
        let _ = mm.advance_gc_watermark(generation, later);
        mm.ready().advance();
    }
    hear_leader(&mut n3, later, new, Some(later));
    assert!(!n3.may_retire_heard(), "a new belief is checked again");
    assert!(n3.check_retirement_heard());
    let requests = drain_match_requests(&mut n3);
    for reply in matchmake(&mut mms, requests) {
        let _ = n3.on_match_reply(reply);
    }
    assert_eq!(n3.registration_fence(), stale, "nothing names it any more");
    assert!(n3.may_retire(later));
    assert!(n3.may_retire_heard());
    assert_eq!(
        n3.feedback().retirement_unchecked,
        None,
        "a node that may retire waits for no check"
    );
}

/// Gap B. Node 1 registers its belief, which names it, and its campaign is
/// refused; the owner then orders a configuration that leaves it out. It
/// restarts on that configuration, which it stored. The fence must still be
/// the registration's ballot: the registration is still in the
/// matchmakers' histories.
#[test]
fn a_restarted_registrant_keeps_the_fence_of_its_registration() {
    let mut storage = MemStorage::for_node(1, &[0, 1, 2]);
    storage.config.nodes = [0, 1, 2].map(NodeId).to_vec();
    storage.config.matchmakers = vec![MatchmakerId(0)];
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    // A leader at 3 taught node 1 `{0, 1, 2}`.
    let learned = ballot(3, 0);
    n.step(prepare(0, learned).config(cfg(&[0, 1, 2])));
    let _ = persist(&mut n, &mut storage);
    // Its campaign registers that belief: the fence follows.
    campaign(&mut n);
    let b = n.ballot();
    let _ = persist(&mut n, &mut storage);
    assert_eq!(n.last_member_ballot(), b);
    // The matchmaker refuses the campaign, and the owner orders `{0}`.
    let refusal = MatchRefusal::Stale {
        highest: ballot(b.round, 2),
    };
    let step = n.on_match_reply(MatchReply {
        generation: n.matchmaker_set().expect("a set").generation,
        ..match_reply(0, 1, b, MatchOutcome::Refused(refusal.clone()))
    });
    assert_eq!(step, MatchStep::Refused(refusal));
    assert_eq!(n.order_configuration(&cfg(&[0])), OrderResult::Stored);
    let _ = persist(&mut n, &mut storage);
    // The restart: node 1 boots on the configuration it stored, `{0}`
    // (#1777 (campaign with the stored configuration)), and is outside.
    let mut r = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(r.belief_source(), BeliefSource::Heard);
    assert_eq!(*r.acceptors(), cfg(&[0]));
    assert!(
        r.last_member_ballot() >= b,
        "the fence of the registration survives the restart"
    );
    let w = ballot(4, 0);
    assert!(w < b);
    assert!(
        !r.may_retire(w),
        "a registration above the floor names this node"
    );
    // A beat of a later leadership carries a floor above the registration.
    let later = ballot(6, 0);
    r.step(beat(0, later).config(cfg(&[0])).gc_floor(later));
    let _ = persist(&mut r, &mut storage);
    assert!(later > b);
    let _ = check_registrations(&mut r, later, None);
    assert!(r.may_retire(later));
    // Plain Multi-Paxos writes no fence and checks nothing.
    let mut plain = node(1, &[0, 1, 2]);
    campaign(&mut plain);
    assert!(
        plain
            .ready()
            .writes()
            .iter()
            .all(|w| !matches!(w, WriteOp::RegistrationFence(_)))
    );
    assert!(!plain.check_retirement(later));
    assert_eq!(plain.registration_fence(), Ballot::zero());
}

/// A retirement check opens while the node follows a live leader, whose
/// beats hold the election clock. Its answers are lost: the check asks
/// again on its own clock, once an election timeout passed.
#[test]
fn a_retirement_check_under_a_live_leader_is_asked_again() {
    let mut n = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 3);
    let w = ballot(9, 1);
    let beat = beat(1, w).config(cfg(&[1, 2])).gc_floor(w);
    n.step(beat.clone());
    n.ready().advance();
    assert!(n.check_retirement_heard());
    // The answers are lost.
    assert_eq!(drain_match_requests(&mut n).len(), 3);
    n.set_election_timeout(3);
    for _ in 0..2 {
        n.step(beat.clone());
        n.tick();
        assert!(drain_match_requests(&mut n).is_empty(), "not yet");
    }
    n.step(beat.clone());
    n.tick();
    let again = drain_match_requests(&mut n);
    assert!(!again.is_empty(), "the check is asked again");
    assert!(all_check(&again, w), "each request is a check on the floor");
    assert_eq!(n.leader(), Some(NodeId(1)), "the leader is still followed");
    // A second call while the check is open opens nothing new.
    let tag = check_tag(&n);
    assert!(n.check_retirement_heard());
    assert_eq!(check_tag(&n), tag);
}

/// The TLA+ trace of #1002 (retire fence gaps), found by the model of
/// PR #1021: a slow registration reaches a matchmaker after that
/// matchmaker answered the retire check. Configuration `{0,2}`, a majority
/// of two: every Phase 1 needs both. A reconfiguration to `{0,1}` wins at 12
/// at matchmakers 0 and 1, and its floor is effective there. Node 1's slow
/// campaign registers the stale belief `(13, {0,2})` at matchmaker 0 first. Node 2 asks
/// every matchmaker; matchmaker 1 answers first, and only then does the
/// slow registration reach it; matchmaker 2 answers next. A quorum (1 and 2)
/// said that nothing names node 2, but matchmakers 0 and 1 hold the stale
/// belief, so every matchmaker quorum holds it in `H_b`, and every later
/// Phase 1 needs node 2's promise.
///
/// The rule Pierre chose on 2026-11-12: every matchmaker of the set must
/// answer, and a matchmaker that answered refuses each later registration
/// that names the node.
#[test]
fn a_registration_after_the_check_does_not_strand_a_retired_member() {
    let mut mms = registries(3);
    let mut n2 = deployed_node(2, &[0, 1, 2], &[0, 1, 2], 3);
    let generation = n2
        .matchmaker_set()
        .expect("a matchmaker deployment")
        .generation;
    let old = cfg(&[0, 2]);
    let new = cfg(&[0, 1]);
    // Node 0 led at 3 under `{0,2}`: node 2 was a member at 3.
    let member_at = ballot(3, 0);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(0), member_at, old.clone(), generation),
    );
    hear_leader(&mut n2, member_at, old.clone(), None);
    // The reconfiguration to `{0,1}` wins at 12 at matchmakers 0 and 1, and
    // its floor is effective there.
    let w = ballot(12, 0);
    let reconfigure = MatchRequest::reconfigure(NodeId(0), w, new.clone(), generation);
    register(&mut mms[..2], &reconfigure);
    for mm in &mut mms[..2] {
        let _ = mm.advance_gc_watermark(generation, w);
        mm.ready().advance();
    }
    // Node 1's slow campaign registers the stale belief at matchmaker 0.
    let stale = MatchRequest::new(NodeId(1), ballot(13, 1), old.clone(), generation);
    register(&mut mms[..1], &stale);
    // Node 2 hears the leader at 12 with the floor.
    hear_leader(&mut n2, w, new.clone(), Some(w));
    assert!(!n2.is_acceptor());
    assert_eq!(n2.gc_floor_heard(), Some(w));
    assert!(n2.check_retirement_heard(), "the check opens a probe");
    let requests = drain_match_requests(&mut n2);
    let ask = |id: u64| {
        requests
            .iter()
            .filter(|(to, _)| *to == MatchmakerId(id))
            .cloned()
            .collect::<Vec<_>>()
    };
    // Matchmaker 1 answers first.
    for reply in matchmake(&mut mms, ask(1)) {
        let _ = n2.on_match_reply(reply);
        n2.ready().advance();
    }
    // The slow registration reaches matchmaker 1 only now: it must not
    // register a configuration that names a node it said may retire.
    mms[1].step(stale.clone());
    let ready = mms[1].ready();
    let outcomes: Vec<MatchOutcome> = ready
        .match_replies()
        .iter()
        .map(|r| r.outcome.clone())
        .collect();
    ready.advance();
    assert!(
        outcomes
            .iter()
            .all(|o| !matches!(o, MatchOutcome::Registered { .. })),
        "a matchmaker that answered the check refuses a belief naming the node"
    );
    // Matchmaker 2 answers next: a quorum has answered.
    for reply in matchmake(&mut mms, ask(2)) {
        let _ = n2.on_match_reply(reply);
        n2.ready().advance();
    }
    assert!(
        !n2.may_retire(w),
        "a quorum is not every matchmaker: matchmaker 0 holds the stale belief"
    );
    // Matchmaker 0 answers last and names the stale belief.
    for reply in matchmake(&mut mms, ask(0)) {
        let _ = n2.on_match_reply(reply);
        n2.ready().advance();
    }
    assert!(!n2.may_retire(w), "a registration above the floor names it");
    assert!(!n2.may_retire_heard());
}

/// Node 2 of `{0,1,2}` retires from the journal: node 0 removes it at 12,
/// the floor 12 is effective at every matchmaker, and every matchmaker
/// agrees to node 2's retirement check. The checked mark is durable in
/// `storage`. Returns the floor, the old and the new configurations and the
/// matchmaker generation.
fn retire_node_2(
    mms: &mut [Matchmaker],
    storage: &mut MemStorage,
) -> (Ballot, AcceptorConfig, AcceptorConfig, MatchmakerGeneration) {
    storage.config.nodes = [0, 1, 2].map(NodeId).to_vec();
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    let mut n2 = ColocatedNode::new(storage, Limits::DEFAULT);
    let generation = n2.matchmaker_set().expect("a set").generation;
    let old = cfg(&[0, 1, 2]);
    let new = cfg(&[0, 1]);
    // Node 0 led at 3 under `{0,1,2}`, then removed node 2 at 12; the floor
    // 12 is effective at every matchmaker.
    let member_at = ballot(3, 0);
    register(
        mms,
        &MatchRequest::reconfigure(NodeId(0), member_at, old.clone(), generation),
    );
    n2.step(beat(0, member_at).config(old.clone()));
    let _ = persist(&mut n2, storage);
    let w = ballot(12, 0);
    register(
        mms,
        &MatchRequest::reconfigure(NodeId(0), w, new.clone(), generation),
    );
    for mm in mms.iter_mut() {
        let _ = mm.advance_gc_watermark(generation, w);
        mm.ready().advance();
    }
    n2.step(beat(0, w).config(new.clone()).gc_floor(w));
    let _ = persist(&mut n2, storage);
    // The check: every matchmaker agrees, and the mark is checked, durably.
    assert!(n2.check_retirement_heard());
    let requests = persist(&mut n2, storage);
    for reply in matchmake(mms, requests) {
        let _ = n2.on_match_reply(reply);
        let _ = persist(&mut n2, storage);
    }
    assert!(n2.may_retire(w));
    let checked = RetireMark { checked: true };
    assert_eq!(n2.retire_mark(), checked);
    assert_eq!(storage.retire_mark, checked, "the check is durable");
    (w, old, new, generation)
}

/// A retirement is final: a removed node id is never booked again
/// (`301b57d:specs/tla/retire-fence`, `Rebook = FALSE`). Node 2 retired, and its
/// process restarts from the kept store before the driver shuts it down.
/// The boot reads the checked mark and keeps it: nothing asks the
/// matchmakers to take the node back, and every matchmaker still refuses a
/// registration that names it. The node boots on the configuration it
/// stored, which leaves it outside, and it never campaigns.
#[test]
fn a_retired_node_that_boots_again_stays_retired() {
    let mut mms = registries(3);
    let mut storage = MemStorage::for_node(2, &[0, 1, 2]);
    let (_, old, _, generation) = retire_node_2(&mut mms, &mut storage);
    let mut r = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(r.retire_mark(), RetireMark { checked: true });
    // Two election timeouts: a node outside its stored configuration waits
    // two, and a retired node opens nothing at either.
    for _ in 0..2 {
        fire_election(&mut r);
        let ready = r.ready();
        let writes = ready.writes().to_vec();
        let requests = ready.match_requests().to_vec();
        ready.advance();
        assert!(writes.is_empty(), "a retired node writes nothing");
        assert!(requests.is_empty(), "a retired node asks no matchmaker");
    }
    assert!(!r.is_acceptor());
    assert_eq!(
        r.role(),
        NodeRole::Follower,
        "a retired node never campaigns"
    );
    let back = MatchRequest::reconfigure(NodeId(0), ballot(19, 0), old, generation);
    let refused = matchmake(
        &mut mms,
        (0..3).map(|m| (MatchmakerId(m), back.clone())).collect(),
    );
    assert!(refused.iter().all(|r| matches!(
        r.outcome,
        MatchOutcome::Refused(MatchRefusal::Retired { node: NodeId(2) })
    )));
}

/// Five acceptors under majorities. A reconfiguration from `{0,1,2,3,4}` to
/// `{0,1,2,3,5}` wins at 12 and its floor is effective. Node 4 left and
/// crashed, as the paper allows. Node 3 missed the change and its campaign
/// registers the stale belief `(13, {0,1,2,3,4})` above the floor. Then nodes
/// 0 and 1 crash: two failures of five, inside what `{0,1,2,3,5}` is sized
/// for. Node 2's campaign gets the stale belief in `H_b`, and that
/// configuration has no live Phase-1 quorum: no campaign wins again, and only
/// a leader can raise the floor past the registration.
///
/// The registry still hands the stale belief to every campaign: the gap is
/// closed one layer up. Node 3 is alive and testifies that it never opened
/// Phase 1 at 13, so Phase 1 drops `{0,1,2,3,4}` from `H_b`
/// (`node/tests/matchmaking.rs`,
/// `an_abandoned_registration_testified_by_its_owner_needs_no_quorum`).
#[test]
fn a_crashed_member_named_by_a_stale_belief_stays_in_the_history() {
    let mut mms = registries(3);
    let n = deployed_node(2, &[0, 1, 2, 3, 4], &[0, 1, 2, 3, 4], 3);
    let generation = n
        .matchmaker_set()
        .expect("a matchmaker deployment")
        .generation;
    let old = cfg(&[0, 1, 2, 3, 4]);
    let new = cfg(&[0, 1, 2, 3, 5]);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(0), ballot(3, 0), old.clone(), generation),
    );
    let w = ballot(12, 0);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(0), w, new.clone(), generation),
    );
    for mm in &mut mms {
        let _ = mm.advance_gc_watermark(generation, w);
        mm.ready().advance();
    }
    // Node 3's stale belief, above the floor. Node 4 crashed, so no
    // matchmaker recorded it and nothing refuses the registration.
    register(
        &mut mms,
        &MatchRequest::new(NodeId(3), ballot(13, 3), old.clone(), generation),
    );
    // Nodes 0 and 1 crash. Node 2 campaigns under the configuration in force.
    let next = MatchRequest::new(NodeId(2), ballot(14, 2), new.clone(), generation);
    let mut prior = Vec::new();
    let mut registered = 0;
    for mm in &mut mms {
        mm.step(next.clone());
        let ready = mm.ready();
        for reply in ready.match_replies() {
            if let MatchOutcome::Registered { history, .. } = &reply.outcome {
                registered += 1;
                prior.extend(history.values().map(|r| r.config.clone()));
            }
        }
        ready.advance();
    }
    assert_eq!(registered, mms.len(), "every matchmaker registers node 2");
    let survivors: std::collections::BTreeSet<NodeId> = [2, 3, 5].map(NodeId).into_iter().collect();
    assert!(
        new.has_phase1_quorum(&survivors),
        "the configuration in force is live"
    );
    assert!(
        new.has_phase2_quorum(&survivors),
        "the configuration in force is live"
    );
    assert!(prior.contains(&old), "the stale belief is in H_b");
    assert!(
        !old.has_phase1_quorum(&survivors),
        "without the owner testimony, no campaign could win"
    );
}

/// #1686 (stale probe answer as a retirement agreement). A check raises no
/// durable scalar, so the tag a node draws after a crash can repeat a tag
/// of its earlier life. The answer that #1686 found came from a plain
/// probe, which no node sends any more; today every answer with `named` at
/// `None` comes with a durable retirement record. The node still counts
/// only an answer that echoes the floor of its own check, so a hand-built
/// answer on another floor (wire input that no current matchmaker sends
/// here) stays a guard this test pins. Node 2 of `{0,1,2}` is removed at 12
/// and outside. The answer from matchmaker 2 at the reused tag echoes the
/// floor 3. After the restart the node checks its retirement on the floor
/// 12 at that tag; matchmakers 0 and 1 agree, and the ask to matchmaker 2
/// is lost. Then the stale answer arrives. It is no agreement: matchmaker 2
/// does not hold the node retired and still takes a registration that
/// names it, whose Phase 1 would need the retired node's promise (the trace
/// of #1021 (retire fence)).
#[test]
fn an_answer_on_another_floor_is_no_retirement_agreement() {
    let mut mms = registries(3);
    let mut storage = MemStorage::for_node(2, &[0, 1, 2]);
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    let mut n2 = ColocatedNode::new(&storage, Limits::DEFAULT);
    let generation = n2.matchmaker_set().expect("a set").generation;
    let old = cfg(&[0, 1, 2]);
    let new = cfg(&[0, 1]);
    let member_at = ballot(3, 0);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(0), member_at, old.clone(), generation),
    );
    n2.step(beat(0, member_at).config(old.clone()));
    let _ = persist(&mut n2, &mut storage);
    let w = ballot(12, 0);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(0), w, new.clone(), generation),
    );
    for mm in &mut mms {
        let _ = mm.advance_gc_watermark(generation, w);
        mm.ready().advance();
    }
    n2.step(beat(0, w).config(new.clone()));
    let _ = persist(&mut n2, &mut storage);
    // An answer at the tag that the check after the crash draws (the node
    // promised the leader's ballot `w`, so its next round is above it),
    // that echoes the floor `member_at`, not `w`. Wire input: matchmaker 2
    // records nothing.
    let tag = ballot(w.round + 1, 2);
    let stale = vec![MatchReply {
        matchmaker: MatchmakerId(2),
        to: NodeId(2),
        ballot: tag,
        generation,
        outcome: MatchOutcome::Probed {
            named: None,
            retiring: member_at,
        },
    }];
    // The crash: the node boots again from its store.
    let mut r = ColocatedNode::new(&storage, Limits::DEFAULT);
    r.step(beat(0, w).config(new.clone()).gc_floor(w));
    let _ = persist(&mut r, &mut storage);
    assert!(r.check_retirement_heard());
    let asks = persist(&mut r, &mut storage);
    assert!(
        asks.iter().all(|(_, q)| q.ballot == tag),
        "the check after the crash reuses the tag of the stale answer"
    );
    // Matchmakers 0 and 1 agree; the ask to matchmaker 2 is lost.
    let (lost, asked): (Vec<_>, Vec<_>) =
        asks.into_iter().partition(|(m, _)| *m == MatchmakerId(2));
    let agreed = matchmake(&mut mms, asked);
    assert!(agreed.iter().all(|r| matches!(
        r.outcome,
        MatchOutcome::Probed {
            named: None,
            retiring,
            ..
        } if retiring == w
    )));
    for reply in agreed.into_iter().chain(stale) {
        let _ = r.on_match_reply(reply);
        let _ = persist(&mut r, &mut storage);
    }
    // Matchmaker 2 still takes a registration that names node 2 (asked of
    // a copy, so that the control below runs on the real one).
    let back = MatchRequest::new(NodeId(1), ballot(19, 1), old, generation);
    let mut copy = vec![mms[0].clone(), mms[1].clone(), mms[2].clone()];
    let taken = matchmake(&mut copy, vec![(MatchmakerId(2), back)]);
    assert!(matches!(
        taken[..],
        [MatchReply {
            outcome: MatchOutcome::Registered { .. },
            ..
        }]
    ));
    assert!(
        !r.may_retire(w),
        "an answer on another floor is no agreement to a retirement"
    );
    assert_eq!(r.retire_mark(), RetireMark::default());
    // The control: the lost ask reaches matchmaker 2 at last. It agrees,
    // and now every leg holds, so the node retires.
    let late = matchmake(&mut mms, lost);
    assert!(!late.is_empty(), "matchmaker 2 answers the check");
    for reply in late {
        let _ = r.on_match_reply(reply);
        let _ = persist(&mut r, &mut storage);
    }
    assert!(r.may_retire(w), "every matchmaker agreed to the check");
    assert_eq!(storage.retire_mark, RetireMark { checked: true });
}

/// A leader that heard the matchmakers hold node 4 retired, so that no
/// matchmaker quorum can register a configuration naming it, refuses to
/// reconfigure onto one: the campaign could never end (#1692).
#[test]
fn a_reconfiguration_no_matchmaker_quorum_can_take_is_refused() {
    let (mut nodes, _mms) = super::reconfigure::deployed_cluster();
    let leader = &mut nodes[0];
    for m in 0..2 {
        leader.retired_heard.hear(MatchmakerId(m), NodeId(4));
    }
    assert_eq!(
        leader.reconfigure(&cfg(&[0, 1, 4])),
        ReconfigureResult::Refused(ReconfigureRefusal::Retired)
    );
}

/// Deliver `requests` to `mms` and fold the answers at `node`.
fn answer_from(
    node: &mut ColocatedNode,
    mms: &mut [Matchmaker],
    requests: Vec<(MatchmakerId, MatchRequest)>,
) {
    for reply in matchmake(mms, requests) {
        let _ = node.on_match_reply(reply);
    }
}

/// Hand the matchmakers over from the set in force to the same members, with
/// `silent` down while the old set stops. Returns the new set.
fn hand_over_without(mms: &mut [Matchmaker], silent: u64) -> MatchmakerSet {
    let old = mms[0].set().clone();
    let mut owner = MatchmakerReconfigurer::new(NodeId(7), 7);
    owner
        .start(&old, old.members().to_vec())
        .expect("a handover to the same members starts");
    while owner.is_busy() {
        let stopping = matches!(owner.phase(), ReconfigurerPhase::Stopping { .. });
        let ready = owner.ready();
        let requests = ready.requests().to_vec();
        ready.advance();
        assert!(!requests.is_empty(), "the handover makes progress");
        for (to, request) in requests {
            if stopping && to == MatchmakerId(silent) {
                continue;
            }
            let mm = &mut mms[usize::try_from(to.0).expect("index")];
            mm.step(request);
            let ready = mm.ready();
            let replies = ready.reconfigure_replies();
            ready.advance();
            for reply in replies {
                let _ = owner.on_reply(reply);
            }
        }
    }
    let new = mms[0].set().clone();
    assert!(new.generation > old.generation, "the handover finished");
    assert!(mms.iter().all(|mm| *mm.set() == new), "every member serves");
    new
}

/// A retirement check of node 4 reaches matchmakers 0 and 1 and never
/// matchmaker 2, so it does not complete. Leader 0 hears the two refusals of
/// a move onto `{0,1,4}` and leads again. A handover whose stop quorum is
/// matchmakers 1 and 2 drops the records (departure M2), so no matchmaker of
/// the new set holds node 4 retired. Returns the nodes, the matchmakers, the
/// new set, which no node learned yet, and one refusal of the old set.
fn refusals_that_a_handover_dropped() -> (
    Vec<ColocatedNode>,
    Vec<Matchmaker>,
    MatchmakerSet,
    MatchReply,
) {
    let (mut nodes, mut mms) = super::reconfigure::deployed_cluster_with(3);
    let generation = mms[0].set().generation;
    let check = MatchRequest::retire_check(
        NodeId(4),
        ballot(50, 4),
        cfg(&[0, 1, 2]),
        generation,
        Ballot::zero(),
    );
    let agreed = matchmake(
        &mut mms,
        (0..2).map(|m| (MatchmakerId(m), check.clone())).collect(),
    );
    assert!(
        agreed
            .iter()
            .all(|r| matches!(r.outcome, MatchOutcome::Probed { named: None, .. })),
        "two of three hold node 4 retired"
    );
    let named = cfg(&[0, 1, 4]);
    let result = nodes[0].reconfigure(&named);
    assert!(matches!(result, ReconfigureResult::Started(_)));
    let requests = drain_match_requests(&mut nodes[0]);
    let replies = matchmake(&mut mms, requests);
    let refusal = replies
        .iter()
        .find(|r| {
            matches!(
                r.outcome,
                MatchOutcome::Refused(MatchRefusal::Retired { node: NodeId(4) })
            )
        })
        .cloned()
        .expect("a matchmaker refuses node 4");
    for reply in replies {
        let _ = nodes[0].on_match_reply(reply);
    }
    assert!(!nodes[0].is_leader(), "no quorum takes the move");
    // The control: while the set that refused is in force, the leader
    // refuses the move itself.
    campaign(&mut nodes[0]);
    let requests = drain_match_requests(&mut nodes[0]);
    answer_from(&mut nodes[0], &mut mms, requests);
    pump(&mut nodes, 0);
    assert!(nodes[0].is_leader(), "node 0 leads again");
    assert_eq!(
        nodes[0].reconfigure(&named),
        ReconfigureResult::Refused(ReconfigureRefusal::Retired)
    );
    let set = hand_over_without(&mut mms, 0);
    assert!(
        mms.iter().all(|mm| mm.feedback().retired.is_empty()),
        "the handover drops the records of the check"
    );
    (nodes, mms, set, refusal)
}

/// A refusal is true only in the generation that gave it: a handover drops
/// the record of a check that did not complete (M2), so a node that learns
/// the new set moves onto a configuration that every matchmaker takes.
#[test]
fn a_record_that_a_handover_dropped_blocks_no_configuration() {
    let (mut nodes, mut mms, set, _) = refusals_that_a_handover_dropped();
    assert!(nodes[0].learn_matchmakers(&set));
    let named = cfg(&[0, 1, 4]);
    let result = nodes[0].reconfigure(&named);
    assert!(
        matches!(result, ReconfigureResult::Started(_)),
        "no matchmaker holds node 4 retired: {result:?}"
    );
    let requests = drain_match_requests(&mut nodes[0]);
    answer_from(&mut nodes[0], &mut mms, requests);
    pump(&mut nodes, 0);
    assert!(nodes[0].is_leader(), "the move completes");
    assert_eq!(*nodes[0].acceptors(), named);
}

/// A matchmaker of the new set that refuses a released belief names the
/// configuration that it keeps: the node stores it, also when the old set
/// refused it.
#[test]
fn a_record_that_a_handover_dropped_blocks_no_kept_configuration() {
    let (mut nodes, _, set, _) = refusals_that_a_handover_dropped();
    assert!(nodes[0].learn_matchmakers(&set));
    // A higher ballot ends the reign of node 0, so it campaigns again.
    nodes[0].step(Message::Heartbeat {
        from: NodeId(1),
        ballot: ballot(20, 1),
        commit: None,
        config: Some(cfg(&[0, 1, 2])),
        fence: None,
        gc_floor: None,
        floor: Slot(0),
        beat: 1,
    });
    nodes[0].ready().advance();
    assert!(!nodes[0].is_leader());
    campaign(&mut nodes[0]);
    let kept = ballot(90, 1);
    let refusal = MatchRefusal::Released {
        watermark: ballot(80, 1),
        newest: Some((kept, cfg(&[0, 1, 4]))),
    };
    let reply = MatchReply {
        generation: set.generation,
        ..super::matchmaking::refused(1, nodes[0].ballot(), refusal)
    };
    let _ = nodes[0].on_match_reply(reply);
    assert_eq!(
        nodes[0].stored_config(),
        Some(&StoredConfig {
            bound: Bound::Heard(kept),
            config: cfg(&[0, 1, 4]),
        }),
        "no matchmaker holds node 4 retired"
    );
}

/// A refusal of the old set that arrives after the node learned the new one
/// says nothing about the new one.
#[test]
fn a_late_refusal_of_an_older_generation_blocks_no_configuration() {
    let (mut nodes, _, set, refusal) = refusals_that_a_handover_dropped();
    assert!(nodes[0].learn_matchmakers(&set));
    for m in 0..2 {
        let late = MatchReply {
            matchmaker: MatchmakerId(m),
            ..refusal.clone()
        };
        let _ = nodes[0].on_match_reply(late);
    }
    let result = nodes[0].reconfigure(&cfg(&[0, 1, 4]));
    assert!(
        matches!(result, ReconfigureResult::Started(_)),
        "an old refusal blocks no move: {result:?}"
    );
}

/// Node 3 is outside `{0,1,2}`, which a reconfiguration made effective at
/// 12 at every matchmaker; a leader's beat carries that floor. The node
/// opens its retirement check and drains its requests. Returns the node,
/// the matchmakers, the floor and the check's requests.
fn checking_outsider() -> (
    ColocatedNode,
    Vec<Matchmaker>,
    Ballot,
    Vec<(MatchmakerId, MatchRequest)>,
) {
    let mut mms = registries(3);
    let mut n3 = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 3);
    let generation = n3
        .matchmaker_set()
        .expect("a matchmaker deployment")
        .generation;
    let new = cfg(&[0, 1, 2]);
    let w = ballot(12, 0);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(0), w, new.clone(), generation),
    );
    for mm in &mut mms {
        let _ = mm.advance_gc_watermark(generation, w);
        mm.ready().advance();
    }
    hear_leader(&mut n3, w, new, Some(w));
    assert!(!n3.is_acceptor());
    assert!(n3.check_retirement_heard(), "the check opens");
    let requests = drain_match_requests(&mut n3);
    assert_eq!(requests.len(), 3);
    assert!(
        requests
            .iter()
            .all(|(_, r)| r.purpose == MatchPurpose::Retire { watermark: w })
    );
    (n3, mms, w, requests)
}

/// A retirement check counts only the answers of the members of the set in
/// force, at its generation: an answer from outside the set, and an answer
/// of a member for another generation, agree to nothing. The control: the
/// same answers at the set's generation complete the check.
#[test]
fn a_check_counts_only_the_answers_of_the_set_in_force() {
    let (mut n3, mut mms, w, requests) = checking_outsider();
    let replies = matchmake(&mut mms, requests);
    assert_eq!(replies.len(), 3, "every matchmaker answers the check");
    let generation = replies[0].generation;
    // An outsider at the set's generation.
    let mut outsider = replies[0].clone();
    outsider.matchmaker = MatchmakerId(9);
    assert_eq!(n3.on_match_reply(outsider), MatchStep::Ignored);
    // Each member, but for another generation.
    for reply in &replies {
        let mut other = reply.clone();
        other.generation = MatchmakerGeneration(generation.0 + 1);
        let _ = n3.on_match_reply(other);
        n3.ready().advance();
    }
    assert!(!n3.may_retire(w), "no answer of another generation agrees");
    for reply in replies {
        let _ = n3.on_match_reply(reply);
        n3.ready().advance();
    }
    assert!(n3.may_retire(w), "the set's answers complete the check");
}

/// A refusal of matchmaker `mm` to the check open on `n`.
fn refuse_check(n: &mut ColocatedNode, mm: u64, refusal: MatchRefusal) -> MatchStep {
    let tag = check_tag(n);
    let generation = n.matchmaker_set().expect("matchmakers").generation;
    let step = n.on_match_reply(MatchReply {
        matchmaker: MatchmakerId(mm),
        to: NodeId(3),
        ballot: tag,
        generation,
        outcome: MatchOutcome::Refused(refusal),
    });
    n.ready().advance();
    step
}

/// #1711 (retire stuck after a matchmaker handover): a handover replaces
/// the matchmaker set while a retirement check runs. A matchmaker of the
/// old set refuses the check as stopped and names the new set; the
/// node learns it. No agreement of the old set can complete the check, so
/// the check of the old set ends, and the node asks the new set the same
/// floor at once, on a fresh tag, with no call of the driver.
#[test]
fn a_retirement_check_moves_to_the_set_that_a_handover_chose() {
    let (mut n3, _, w, _) = checking_outsider();
    let old_tag = check_tag(&n3);
    let successor = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    let step = n3.on_match_reply(MatchReply {
        matchmaker: MatchmakerId(0),
        to: NodeId(3),
        ballot: old_tag,
        generation: MatchmakerGeneration(0),
        outcome: MatchOutcome::Refused(MatchRefusal::Stopped {
            successor: Some(successor.clone()),
        }),
    });
    assert_eq!(step, MatchStep::Superseded { set: successor });
    assert_eq!(
        n3.matchmaker_set().map(|s| s.generation),
        Some(MatchmakerGeneration(1))
    );
    let new_tag = check_tag(&n3);
    assert!(new_tag > old_tag, "the moved check asks on a fresh tag");
    let requests = drain_match_requests(&mut n3);
    assert!(n3.check_retirement_heard(), "the moved check is open");
    assert!(
        drain_match_requests(&mut n3).is_empty(),
        "a call asks nothing while the moved check is open"
    );
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|(_, r)| {
        r.generation == MatchmakerGeneration(1)
            && r.purpose == MatchPurpose::Retire { watermark: w }
    }));
}

/// A refusal that names no later set (here `Inactive`, a matchmaker that
/// did not join yet) leaves the check open: the other matchmakers agree,
/// a call meanwhile asks nothing, and the check's own clock asks the one
/// that refused again, and the check completes on its answer.
#[test]
fn a_refusal_with_no_later_set_leaves_the_check_open() {
    let (mut n3, mut mms, w, requests) = checking_outsider();
    let _ = refuse_check(&mut n3, 0, MatchRefusal::Inactive);
    let rest: Vec<_> = requests.into_iter().filter(|(mm, _)| mm.0 != 0).collect();
    for reply in matchmake(&mut mms, rest) {
        let _ = n3.on_match_reply(reply);
        n3.ready().advance();
    }
    assert!(n3.retirement_unchecked(w), "matchmaker 0 did not agree");
    assert!(n3.check_retirement_heard(), "the check is still open");
    assert!(
        drain_match_requests(&mut n3).is_empty(),
        "a call asks nothing while the check is open"
    );
    n3.set_election_timeout(1);
    n3.tick();
    let requests = drain_match_requests(&mut n3);
    assert!(
        requests.iter().any(|(mm, _)| mm.0 == 0),
        "the check's clock asks matchmaker 0 again"
    );
    assert!(
        requests
            .iter()
            .all(|(_, r)| r.purpose == MatchPurpose::Retire { watermark: w })
    );
    for reply in matchmake(&mut mms, requests) {
        let _ = n3.on_match_reply(reply);
        n3.ready().advance();
    }
    assert!(n3.may_retire(w));
    assert!(n3.may_retire_heard());
}

/// Matchmakers 0 and 1 agree, and the check waits for matchmaker 2. A call
/// meanwhile opens nothing. Then a handover stops
/// matchmaker 2, which refuses and names the new set. The node learns it,
/// the agreements of the old set count for nothing, and the node asks
/// every member of the new set again.
#[test]
fn a_waiting_retirement_check_moves_to_a_later_set() {
    let (mut n3, mut mms, w, requests) = checking_outsider();
    // Matchmakers 0 and 1 answer; matchmaker 2 does not yet.
    let tag = check_tag(&n3);
    let first: Vec<_> = requests.into_iter().filter(|(mm, _)| mm.0 < 2).collect();
    for reply in matchmake(&mut mms, first) {
        let _ = n3.on_match_reply(reply);
        n3.ready().advance();
    }
    assert!(n3.retirement_unchecked(w), "matchmaker 2 did not agree yet");
    assert!(n3.check_retirement_heard());
    assert!(
        drain_match_requests(&mut n3).is_empty(),
        "the open check asks nothing new"
    );
    let successor = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    let step = n3.on_match_reply(MatchReply {
        matchmaker: MatchmakerId(2),
        to: NodeId(3),
        ballot: tag,
        generation: MatchmakerGeneration(0),
        outcome: MatchOutcome::Refused(MatchRefusal::Stopped {
            successor: Some(successor.clone()),
        }),
    });
    assert_eq!(step, MatchStep::Superseded { set: successor });
    let requests = drain_match_requests(&mut n3);
    assert!(
        n3.retirement_unchecked(w),
        "no member of the new set agreed"
    );
    assert!(n3.check_retirement_heard(), "the moved check is open");
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|(_, r)| {
        r.generation == MatchmakerGeneration(1)
            && r.purpose == MatchPurpose::Retire { watermark: w }
    }));
}

/// A reply of matchmaker `mm` to node 3 at `tag`, at generation 0.
fn refuse_at(n: &mut ColocatedNode, mm: u64, tag: Ballot, refusal: MatchRefusal) -> MatchStep {
    let step = n.on_match_reply(MatchReply {
        matchmaker: MatchmakerId(mm),
        to: NodeId(3),
        ballot: tag,
        generation: MatchmakerGeneration(0),
        outcome: MatchOutcome::Refused(refusal),
    });
    n.ready().advance();
    step
}

/// Node 3 follows leader 1 and checks its retirement at generation 0,
/// `{0,1,2}`, in a pool of six matchmakers. Matchmakers 0 and 1 agree;
/// matchmaker 2 answers `Inactive`. Returns the node, the
/// check's tag, the floor and the leader's beat.
fn stuck_check() -> (ColocatedNode, Ballot, Ballot, Message) {
    let mut storage = MemStorage::for_node(3, &[0, 1, 2]);
    storage.config.nodes = [0, 1, 2, 3].into_iter().map(NodeId).collect();
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    storage.config.matchmaker_pool = (0..6).map(MatchmakerId).collect();
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    let mut mms = registries(3);
    let w = ballot(9, 1);
    let beat = beat(1, w).config(cfg(&[1, 2])).gc_floor(w);
    n.step(beat.clone());
    n.ready().advance();
    assert!(n.check_retirement_heard());
    let requests = drain_match_requests(&mut n);
    let tag = requests[0].1.ballot;
    // Matchmakers 0 and 1 agree.
    let agreeing: Vec<_> = requests.into_iter().filter(|(mm, _)| mm.0 < 2).collect();
    for reply in matchmake(&mut mms, agreeing) {
        let _ = n.on_match_reply(reply);
        n.ready().advance();
    }
    assert!(n.retirement_unchecked(w), "matchmaker 2 did not agree");
    assert_eq!(
        refuse_at(&mut n, 2, tag, MatchRefusal::Inactive),
        MatchStep::Ignored
    );
    (n, tag, w, beat)
}

/// #1734 (retire check stalls on an inactive matchmaker): node 3 follows a
/// leader and checks its retirement at generation 0, `{0,1,2}`, in a pool of
/// six matchmakers. Matchmakers 0 and 1 agree; matchmaker 2 never installed
/// and answers `Inactive` for good. A handover meanwhile put generation 1,
/// `{1,3,4}`, in force. The check's re-ask must reach a matchmaker that can
/// name generation 1: one of the pool outside the set (its `Generation`
/// refusal) or a member that already agreed (its refusal of the old
/// generation). Then the check ends with the old set, and the next call asks
/// generation 1.
#[test]
fn a_retirement_check_stuck_on_an_inactive_member_learns_the_later_set() {
    let (mut n, tag, w, beat) = stuck_check();
    // An election timeout under the followed leader asks the check again.
    n.set_election_timeout(3);
    for _ in 0..2 {
        n.step(beat.clone());
        n.tick();
        assert!(drain_match_requests(&mut n).is_empty(), "not yet");
    }
    n.step(beat.clone());
    n.tick();
    let again = drain_match_requests(&mut n);
    assert_eq!(n.leader(), Some(NodeId(1)), "the leader is still followed");
    let asked: Vec<u64> = again.iter().map(|(mm, _)| mm.0).collect();
    assert!(
        asked.iter().any(|&mm| mm != 2),
        "the re-ask reaches a matchmaker that can name a later set: {asked:?}"
    );
    assert!(
        again
            .iter()
            .all(|(_, r)| r.ballot == tag && r.purpose == MatchPurpose::Retire { watermark: w }),
        "the re-ask is the check's own question: {again:?}"
    );
    let later = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(1), MatchmakerId(3), MatchmakerId(4)],
    );
    assert_eq!(
        refuse_at(&mut n, 2, tag, MatchRefusal::Inactive),
        MatchStep::Ignored
    );
    // An outsider counts only by a `Generation` refusal, and only from the
    // pool (wire input).
    let stopped = MatchRefusal::Stopped {
        successor: Some(later.clone()),
    };
    assert_eq!(refuse_at(&mut n, 5, tag, stopped), MatchStep::Ignored);
    let foreign = MatchRefusal::Generation {
        current: later.clone(),
    };
    assert_eq!(refuse_at(&mut n, 9, tag, foreign), MatchStep::Ignored);
    assert_eq!(
        n.matchmaker_set().map(|s| s.generation),
        Some(MatchmakerGeneration(0)),
        "neither refusal moves the belief"
    );
    // Matchmaker 3, outside the believed set, names generation 1.
    let step = n.on_match_reply(MatchReply {
        matchmaker: MatchmakerId(3),
        to: NodeId(3),
        ballot: tag,
        generation: MatchmakerGeneration(0),
        outcome: MatchOutcome::Refused(MatchRefusal::Generation {
            current: later.clone(),
        }),
    });
    assert_eq!(step, MatchStep::Superseded { set: later });
    assert_eq!(
        n.leader(),
        Some(NodeId(1)),
        "learning a set keeps the leader"
    );
    let requests = drain_match_requests(&mut n);
    assert!(n.check_retirement_heard(), "the moved check is open");
    let asked: Vec<u64> = requests.iter().map(|(mm, _)| mm.0).collect();
    assert_eq!(asked, vec![1, 3, 4]);
    assert!(requests.iter().all(|(_, r)| {
        r.generation == MatchmakerGeneration(1)
            && r.purpose == MatchPurpose::Retire { watermark: w }
    }));
}

/// A node whose retirement check is open campaigns not: its election
/// clock asks the check again, on the same tag, and the check stays open.
/// A campaign would end the check, and the node is outside the
/// configuration in force at the floor.
#[test]
fn an_open_retirement_check_holds_the_campaign() {
    let (mut n3, _, w, _) = checking_outsider();
    let tag = check_tag(&n3);
    n3.set_election_timeout(1);
    let mut asked = Vec::new();
    for _ in 0..4 {
        n3.tick();
        asked.extend(drain_match_requests(&mut n3));
    }
    assert_eq!(n3.role(), NodeRole::Follower, "no campaign opens");
    assert!(n3.matchmaking.is_none());
    assert_eq!(check_tag(&n3), tag, "the check stays open");
    assert!(!asked.is_empty(), "the clock asks the check again");
    assert!(
        asked.iter().all(|(_, r)| {
            r.ballot == tag && r.purpose == MatchPurpose::Retire { watermark: w }
        })
    );
}

/// An owner's order that names the checking node lifts the hold: the node
/// campaigns on the order, and the campaign ends the check. Without it the
/// check could end with every matchmaker holding the node retired, and the
/// order would be dead.
#[test]
fn an_order_naming_the_node_lifts_the_hold_of_a_check() {
    let (mut n3, _, _, _) = checking_outsider();
    assert_eq!(
        n3.order_configuration(&cfg(&[1, 2, 3])),
        OrderResult::Stored
    );
    n3.campaign();
    assert_eq!(n3.role(), NodeRole::Candidate, "the order campaigns");
    assert!(n3.query.retire().is_none(), "the campaign ends the check");
}

/// A check's tag is a round the node never campaigns at: it raises the
/// round floor over it, so a campaign once the check is over sits strictly
/// above it, and a late answer to the check is never a campaign's. A
/// driver's campaign waits for the open check as the clock does.
#[test]
fn a_campaign_after_a_check_opens_above_its_tag() {
    let (mut n3, _, _, _) = checking_outsider();
    let tag = check_tag(&n3);
    assert!(tag.round <= n3.round_floor, "the tag is under the floor");
    n3.campaign();
    assert_eq!(n3.role(), NodeRole::Follower, "the open check holds it");
    assert_eq!(check_tag(&n3), tag);
    n3.query.forget();
    n3.campaign();
    assert_eq!(n3.role(), NodeRole::Candidate);
    assert!(n3.ballot > tag, "the campaign opens above the tag");
}

/// A node that learns a later matchmaker set outside any refusal (here
/// from its driver) moves its open check there: the old agreements count
/// for nothing, and every member of the new set is asked the same floor
/// on a fresh tag.
#[test]
fn a_learned_set_moves_an_open_check() {
    let (mut n3, mut mms, w, requests) = checking_outsider();
    let first: Vec<_> = requests.into_iter().filter(|(mm, _)| mm.0 < 2).collect();
    for reply in matchmake(&mut mms, first) {
        let _ = n3.on_match_reply(reply);
        n3.ready().advance();
    }
    let tag = check_tag(&n3);
    let successor = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    assert!(n3.learn_matchmakers(&successor));
    assert!(check_tag(&n3) > tag, "a fresh tag");
    let asked = drain_match_requests(&mut n3);
    let ids: Vec<u64> = asked.iter().map(|(mm, _)| mm.0).collect();
    assert_eq!(ids, vec![0, 1, 2], "every member of the new set is asked");
    assert!(asked.iter().all(|(_, r)| {
        r.generation == MatchmakerGeneration(1)
            && r.purpose == MatchPurpose::Retire { watermark: w }
    }));
    assert!(
        n3.retirement_unchecked(w),
        "no member of the new set agreed"
    );
}

/// Whether every request is a retirement check on the floor `floor`.
fn all_check(requests: &[(MatchmakerId, MatchRequest)], floor: Ballot) -> bool {
    requests
        .iter()
        .all(|(_, r)| r.purpose.retire_watermark() == Some(floor))
}
