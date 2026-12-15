//! The retire fence (#1002 (retire fence gaps)): a node retires only when no
//! registration above the floor names it. #893 (retire fence) fenced the
//! registrant's own campaign, in memory. Two paths stayed open: a removed
//! member that a stale belief of another node names (gap A), and the
//! registrant after a restart (gap B). Either one leaves a registration
//! above the floor whose Phase-1 quorum needs a node that is gone, and no
//! later campaign wins.

use super::*;
use crate::contract::write::{RetireMark, WriteOp};
use crate::matchmaker::{MatchPurpose, MatchRefusal};
use crate::membership::MatchmakerSet;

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
    assert!(n3.check_retirement_heard(), "the check opens a probe");
    let requests = drain_match_requests(&mut n3);
    assert!(requests.iter().all(|(_, r)| r.purpose.is_probe()));
    let mut writes = Vec::new();
    for reply in matchmake(&mut mms, requests) {
        let _ = n3.on_match_reply(reply);
        let ready = n3.ready();
        writes.extend(ready.writes().to_vec());
        ready.advance();
    }
    assert!(n3.membership_probe().is_none(), "a quorum closed the probe");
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

/// Gap B. Node 1 registers its belief at 13, which names it, and meets the
/// reconfiguration at 12 that left it out. Its fence is 13. It restarts on
/// the configuration at 12, which it stored. The fence must still be 13:
/// the registration is still in the matchmakers' histories.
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
    // The reconfiguration to `{0}` at `w`, below `b`: the campaign stops.
    let w = ballot(4, 0);
    assert!(w < b);
    let effective = Some((w, cfg(&[0])));
    let step = n.on_match_reply(MatchReply {
        generation: n.matchmaker_set().expect("a set").generation,
        ..match_reply(
            0,
            1,
            b,
            MatchOutcome::Registered {
                from_ballot: Ballot::zero(),
                history: BTreeMap::new(),
                next_from_ballot: None,
                gc_watermark: Ballot::zero(),
                effective: effective.clone(),
            },
        )
    });
    assert_eq!(step, MatchStep::StaleConfiguration { newest: w });
    let _ = persist(&mut n, &mut storage);
    // The restart: node 1 boots on the configuration it stored, `{0}` at
    // `w` (#1777 (campaign with the stored configuration)), and is outside.
    let r = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(r.belief_source(), BeliefSource::Heard);
    assert_eq!(*r.acceptors(), cfg(&[0]));
    assert!(
        r.membership_probe().is_none(),
        "a stored configuration needs no probe"
    );
    let mut r = r;
    assert_eq!(r.acceptors_since(), w);
    assert!(
        r.last_member_ballot() >= b,
        "the fence of the registration survives the restart"
    );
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
/// beats hold the election clock. Its answers are lost: the probe asks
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
    assert!(!again.is_empty(), "the probe is asked again");
    assert!(again.iter().all(|(_, r)| r.purpose.is_probe()));
    assert_eq!(n.leader(), Some(NodeId(1)), "the leader is still followed");
    // A second call while the probe is open opens nothing new.
    let tag = n.membership_probe().expect("open").ballot();
    assert!(n.check_retirement_heard());
    assert_eq!(n.membership_probe().expect("open").ballot(), tag);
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
/// (`specs/tla/retire-fence`, `Rebook = FALSE`). Node 2 retired, and its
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

/// #1686 (stale probe answer as a retirement agreement). A probe raises no
/// durable scalar, so the tag a node draws after a crash can repeat a tag
/// of its earlier life. Node 2 of `{0,1,2}` is removed at 12 and outside.
/// Before a crash it re-probes its membership on the election clock: a
/// plain probe, and matchmaker 2 answers that no registration names it. It
/// records nothing. The answer is still in flight at the crash. After the
/// restart the node checks its retirement on the floor 12 at the same tag;
/// matchmakers 0 and 1 agree, and the ask to matchmaker 2 is lost. Then the
/// old plain answer arrives. It is no agreement: matchmaker 2 does not hold
/// the node retired and still takes a registration that names it, whose
/// Phase 1 would need the retired node's promise (the trace of #1021
/// (retire fence)).
#[test]
fn a_plain_probe_answer_from_before_a_crash_is_no_retirement_agreement() {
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
    // A plain probe of an incarnation that stored no configuration (the
    // store lost the write before the crash): a boot on the bootstrap
    // probes its membership on the election clock.
    // It promised the leader's ballot `w`, so its probe draws the tag that
    // the check after the crash draws again.
    let mut lost = storage.clone();
    lost.stored_config = None;
    lost.hard_state.max_promised_ballot = w;
    let mut early = ColocatedNode::new(&lost, Limits::DEFAULT);
    fire_election(&mut early);
    let plain = persist(&mut early, &mut lost);
    assert!(!plain.is_empty(), "a bootstrap belief probes");
    assert!(plain.iter().all(|(_, q)| q.purpose == MatchPurpose::Probe));
    let tag = plain[0].1.ballot;
    let stale = matchmake(
        &mut mms,
        plain
            .into_iter()
            .filter(|(m, _)| *m == MatchmakerId(2))
            .collect(),
    );
    assert!(!stale.is_empty(), "matchmaker 2 answers the plain probe");
    assert!(
        stale.iter().all(|r| matches!(
            r.outcome,
            MatchOutcome::Probed {
                named: None,
                retiring: None,
                ..
            }
        )),
        "no registration names node 2 at matchmaker 2, and it records nothing"
    );
    // The crash: the node boots again from its store.
    let mut r = ColocatedNode::new(&storage, Limits::DEFAULT);
    r.step(beat(0, w).config(new.clone()).gc_floor(w));
    let _ = persist(&mut r, &mut storage);
    assert!(r.check_retirement_heard());
    let asks = persist(&mut r, &mut storage);
    assert!(
        asks.iter().all(|(_, q)| q.ballot == tag),
        "the check after the crash reuses the tag of the plain probe"
    );
    // Matchmakers 0 and 1 agree; the ask to matchmaker 2 is lost.
    let (lost, asked): (Vec<_>, Vec<_>) =
        asks.into_iter().partition(|(m, _)| *m == MatchmakerId(2));
    let agreed = matchmake(&mut mms, asked);
    assert!(agreed.iter().all(|r| matches!(
        r.outcome,
        MatchOutcome::Probed {
            named: None,
            retiring: Some(floor),
            ..
        } if floor == w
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
        "a plain probe answer is no agreement to a retirement"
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

/// #1692 (no leader after a check of a named node). Two controllers race:
/// one orders the leader, node 2, to reconfigure `{0,1,2}` to `{1,4,5}` at
/// 3.2, and only matchmaker 2 takes the registration; the other orders the
/// retirement check of node 4 on the floor 2.2. Matchmakers 0 and 1 hold
/// no registration that names node 4: they agree and hold it retired.
/// Matchmaker 2 names 3.2, so the check fails and node 4 never retires.
/// Matchmaker 2 keeps 3.2 as its effective configuration, so a probe of
/// node 1 adopts `{1,4,5}`, and every campaign on it is refused `Retired`
/// by matchmakers 0 and 1. The node must learn the refusal and fall back to
/// the configuration below, `{0,1,2}`, which a matchmaker quorum takes;
/// else no leader is elected again.
#[test]
fn a_belief_refused_for_a_retired_node_falls_back_to_the_configuration_below() {
    let old = cfg(&[0, 1, 2]);
    let (campaigned, prepared) = race_check_and_reconfiguration(Some(&old), None);
    assert!(
        campaigned.contains(&old),
        "node 1 falls back to the configuration below: {campaigned:?}"
    );
    assert!(
        prepared,
        "a matchmaker quorum takes the campaign, and Phase 1 runs"
    );
}

/// The same race, with `{0,1,3}` as the configuration below: the node falls
/// back to what the probe answers name, never to the bootstrap `{0,1,2}`.
#[test]
fn a_dead_belief_falls_back_to_the_answer_and_not_to_the_bootstrap() {
    let old = cfg(&[0, 1, 3]);
    let (campaigned, prepared) = race_check_and_reconfiguration(Some(&old), None);
    assert!(
        campaigned.contains(&old),
        "node 1 falls back to the configuration below: {campaigned:?}"
    );
    assert!(
        !campaigned.contains(&cfg(&[0, 1, 2])),
        "node 1 never falls back to the bootstrap: {campaigned:?}"
    );
    assert!(prepared, "a matchmaker quorum takes the campaign");
}

/// The same race, with a campaign of node 3 on `{0,1,2}` at 5.3 as the
/// highest registration of matchmakers 0 and 1, above the reconfiguration
/// to `{0,1,3}` at 2.2. The node knows no won leadership, so the effective
/// configuration of the answers comes first: it falls back to `{0,1,3}`,
/// never to the campaign, which may never have won.
#[test]
fn a_dead_belief_falls_back_to_the_effective_answer_before_a_later_campaign() {
    let old = cfg(&[0, 1, 3]);
    let (campaigned, _) = race_check_and_reconfiguration(
        Some(&old),
        Some((NodeId(3), ballot(5, 3), cfg(&[0, 1, 2]))),
    );
    let named = cfg(&[1, 4, 5]);
    let after: Vec<_> = campaigned.iter().filter(|c| **c != named).collect();
    assert_eq!(
        after.first(),
        Some(&&old),
        "node 1 falls back to the effective configuration first: {campaigned:?}"
    );
}

/// The same race with no reconfiguration below: matchmakers 0 and 1 hold
/// none, and matchmaker 2's answer is dead. No answer names a configuration
/// to fall back to, so the node falls back to the bootstrap, which a
/// matchmaker quorum takes (the walk's red run of version 2 of #1692).
#[test]
fn a_dead_belief_with_no_answer_falls_back_to_the_bootstrap() {
    let (campaigned, prepared) = race_check_and_reconfiguration(None, None);
    assert!(
        campaigned.contains(&cfg(&[0, 1, 2])),
        "node 1 falls back to the bootstrap: {campaigned:?}"
    );
    assert!(prepared, "a matchmaker quorum takes the campaign");
}

/// The race of #1692 at three real matchmakers: `below`, when given, is
/// registered as a reconfiguration at 2.2 at all three; the reconfiguration
/// to `{1,4,5}` at 3.2 reaches only matchmaker 2; the check of node 4 on
/// the floor 2.2 makes matchmakers 0 and 1 hold it retired. `late`, when
/// given, is a campaign registered at matchmakers 0 and 1 only: their
/// highest registration. Node 1 then runs on the election clock, matchmaker
/// 2 answering first. Returns the configurations node 1 campaigned on, and
/// whether Phase 1 ran.
fn race_check_and_reconfiguration(
    below: Option<&AcceptorConfig>,
    late: Option<(NodeId, Ballot, AcceptorConfig)>,
) -> (Vec<AcceptorConfig>, bool) {
    let mut mms = registries(3);
    let mut n1 = deployed_node(1, &[0, 1, 2], &[0, 1, 2, 3, 4, 5], 3);
    let generation = n1
        .matchmaker_set()
        .expect("a matchmaker deployment")
        .generation;
    let named = cfg(&[1, 4, 5]);
    let w = ballot(2, 2);
    if let Some(below) = below {
        register(
            &mut mms,
            &MatchRequest::reconfigure(NodeId(2), w, below.clone(), generation),
        );
    }
    let reconfigure = MatchRequest::reconfigure(NodeId(2), ballot(3, 2), named.clone(), generation);
    mms[2].step(reconfigure);
    mms[2].ready().advance();
    if let Some((node, at, config)) = late {
        let late = MatchRequest::new(node, at, config, generation);
        for mm in &mut mms[..2] {
            mm.step(late.clone());
            mm.ready().advance();
        }
    }
    let belief = below.cloned().unwrap_or_else(|| cfg(&[0, 1, 2]));
    let mut ask = MatchRequest::probe(NodeId(4), ballot(1, 4), belief, generation);
    ask.purpose = MatchPurpose::Retire { watermark: w };
    let answers = matchmake(
        &mut mms,
        (0..3).map(|m| (MatchmakerId(m), ask.clone())).collect(),
    );
    for reply in &answers {
        let MatchOutcome::Probed { named: held, .. } = reply.outcome else {
            panic!("a check is answered with a probe answer");
        };
        let expected = (reply.matchmaker == MatchmakerId(2)).then_some(ballot(3, 2));
        assert_eq!(held, expected, "only matchmaker 2 names node 4");
    }
    let mut campaigned = Vec::new();
    let mut retired_refusals = 0;
    let mut prepared = false;
    for _ in 0..4 {
        fire_election(&mut n1);
        loop {
            let (msgs, mut requests) = drain_with(&mut n1, |ready| ready.match_requests().to_vec());
            prepared |= sends(&msgs, "Prepare");
            requests.reverse();
            if requests.is_empty() {
                break;
            }
            for (_, request) in &requests {
                if !request.purpose.is_probe() && !campaigned.contains(&request.config) {
                    campaigned.push(request.config.clone());
                }
            }
            for reply in matchmake(&mut mms, requests) {
                if matches!(
                    reply.outcome,
                    MatchOutcome::Refused(MatchRefusal::Retired { node: NodeId(4) })
                ) {
                    retired_refusals += 1;
                }
                let _ = n1.on_match_reply(reply);
            }
        }
    }
    assert!(
        campaigned.contains(&named),
        "node 1 first campaigns on the belief its probe adopted"
    );
    assert!(retired_refusals > 0, "matchmakers 0 and 1 refuse it");
    (campaigned, prepared)
}

/// The race of #1692 with a reconfiguration that leaves every member of the
/// configuration below: `{0,1,2}` to `{3,4,5}` at 3.2 reaches only
/// matchmaker 2, and matchmakers 0 and 1 hold node 4 retired. Node 0 never
/// campaigns on `{3,4,5}`, so no campaign refusal teaches it: its probe
/// adopts `{3,4,5}` from matchmaker 2 and leaves it outside, and a node of
/// `{3,4,5}` falls back to `{0,1,2}`, outside too. No leader is elected
/// again unless the probe answers name what each matchmaker holds retired:
/// matchmakers 0 and 1 name node 4 for the believed `{3,4,5}`, which then
/// falls back to `{0,1,2}`, and node 0 campaigns on it.
#[test]
fn a_probe_from_outside_a_dead_belief_learns_it_is_dead() {
    let mut mms = registries(3);
    let mut n0 = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3, 4, 5], 3);
    let generation = n0
        .matchmaker_set()
        .expect("a matchmaker deployment")
        .generation;
    let old = cfg(&[0, 1, 2]);
    let named = cfg(&[3, 4, 5]);
    let w = ballot(2, 2);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(2), w, old.clone(), generation),
    );
    mms[2].step(MatchRequest::reconfigure(
        NodeId(2),
        ballot(3, 2),
        named.clone(),
        generation,
    ));
    mms[2].ready().advance();
    let mut ask = MatchRequest::probe(NodeId(4), ballot(1, 4), old.clone(), generation);
    ask.purpose = MatchPurpose::Retire { watermark: w };
    let _ = matchmake(
        &mut mms,
        (0..3).map(|m| (MatchmakerId(m), ask.clone())).collect(),
    );
    let mut believed = Vec::new();
    let mut campaigned = Vec::new();
    let mut prepared = false;
    for _ in 0..6 {
        fire_election(&mut n0);
        loop {
            let (msgs, mut requests) = drain_with(&mut n0, |ready| ready.match_requests().to_vec());
            prepared |= sends(&msgs, "Prepare");
            // Matchmaker 2, the one holder of the reconfiguration, answers
            // first.
            requests.sort_by_key(|(m, _)| *m != MatchmakerId(2));
            if requests.is_empty() {
                break;
            }
            for (_, request) in &requests {
                let seen = if request.purpose.is_probe() {
                    &mut believed
                } else {
                    &mut campaigned
                };
                if !seen.contains(&request.config) {
                    seen.push(request.config.clone());
                }
            }
            for reply in matchmake(&mut mms, requests) {
                let _ = n0.on_match_reply(reply);
            }
        }
    }
    assert!(
        believed.contains(&named),
        "node 0 first adopts the reconfiguration from matchmaker 2: {believed:?}"
    );
    assert!(
        campaigned.contains(&old),
        "node 0 falls back to the configuration below: {campaigned:?}"
    );
    assert!(prepared, "a matchmaker quorum takes the campaign");
}

/// A later answer of the same probe can show the highest configuration
/// dead: node 0 heard that matchmaker 2 holds node 4 retired; matchmaker 0
/// answers first with `{3,4,5}` (one holder is no proof yet), then
/// matchmaker 1 names node 4 too and `{0,1,3}` as its effective
/// configuration, and the quorum closes. The close skips `{3,4,5}` and
/// adopts `{0,1,3}`, which a quorum takes, rather than nothing.
#[test]
fn a_probe_close_skips_a_configuration_a_later_answer_showed_dead() {
    let mut n0 = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3, 4, 5], 3);
    n0.retired_heard.hear(MatchmakerId(2), NodeId(4));
    fire_election(&mut n0);
    let tag = n0
        .membership_probe()
        .map(crate::matchmaking::MembershipProbe::ballot)
        .expect("the clock opens a probe");
    let _ = drain_with(&mut n0, |ready| ready.match_requests().to_vec());
    let dead = (ballot(4, 2), cfg(&[3, 4, 5]));
    let below = (ballot(2, 2), cfg(&[0, 1, 3]));
    let answer =
        |effective: &(Ballot, AcceptorConfig), retired: Vec<NodeId>| MatchOutcome::Probed {
            effective: Some(effective.clone()),
            latest: Some(effective.clone()),
            named: None,
            retiring: None,
            retired,
        };
    let _ = n0.on_match_reply(match_reply(0, 0, tag, answer(&dead, Vec::new())));
    let step = n0.on_match_reply(match_reply(1, 0, tag, answer(&below, vec![NodeId(4)])));
    assert!(
        matches!(step, MatchStep::ProbeClosed { member: true, .. }),
        "the probe closes with node 0 inside: {step:?}"
    );
    let (_, requests) = drain_with(&mut n0, |ready| ready.match_requests().to_vec());
    assert!(
        requests
            .iter()
            .all(|(_, r)| !r.purpose.is_probe() && r.config == below.1),
        "node 0 campaigns on {{0,1,3}}: {requests:?}"
    );
}

/// The mirror of the case above (#1692): the reconfiguration to `{1,4,5}`
/// reaches matchmakers 0 and 2, a quorum, and only matchmaker 1 answered
/// the check of node 4 first and holds it retired. Matchmaker 1's refusal
/// counts as no answer, and matchmakers 0 and 2 take every campaign on
/// `{1,4,5}`. One refusal proves nothing: the node keeps the configuration
/// and never falls back to `{0,1,2}`, which would roll the reconfiguration
/// back.
#[test]
fn a_refusal_that_leaves_a_quorum_keeps_the_belief() {
    let mut mms = registries(3);
    let mut n1 = deployed_node(1, &[0, 1, 2], &[0, 1, 2, 3, 4, 5], 3);
    let generation = n1
        .matchmaker_set()
        .expect("a matchmaker deployment")
        .generation;
    let old = cfg(&[0, 1, 2]);
    let named = cfg(&[1, 4, 5]);
    let w = ballot(2, 2);
    register(
        &mut mms,
        &MatchRequest::reconfigure(NodeId(2), w, old.clone(), generation),
    );
    let mut ask = MatchRequest::probe(NodeId(4), ballot(1, 4), old.clone(), generation);
    ask.purpose = MatchPurpose::Retire { watermark: w };
    let _ = matchmake(&mut mms, vec![(MatchmakerId(1), ask)]);
    let reconfigure = MatchRequest::reconfigure(NodeId(2), ballot(3, 2), named.clone(), generation);
    for m in [0, 2] {
        mms[m].step(reconfigure.clone());
        mms[m].ready().advance();
    }
    let mut campaigned = Vec::new();
    let mut retired_refusals = 0;
    let mut prepared = 0;
    for _ in 0..4 {
        fire_election(&mut n1);
        loop {
            let (msgs, mut requests) = drain_with(&mut n1, |ready| ready.match_requests().to_vec());
            if sends(&msgs, "Prepare") {
                prepared += 1;
            }
            // Matchmaker 1 answers first.
            requests.sort_by_key(|(m, _)| *m != MatchmakerId(1));
            if requests.is_empty() {
                break;
            }
            for (_, request) in &requests {
                if !request.purpose.is_probe() && !campaigned.contains(&request.config) {
                    campaigned.push(request.config.clone());
                }
            }
            for reply in matchmake(&mut mms, requests) {
                if matches!(
                    reply.outcome,
                    MatchOutcome::Refused(MatchRefusal::Retired { node: NodeId(4) })
                ) {
                    retired_refusals += 1;
                }
                let _ = n1.on_match_reply(reply);
            }
        }
    }
    assert!(retired_refusals > 1, "matchmaker 1 refuses each campaign");
    assert_eq!(
        campaigned,
        vec![named],
        "node 1 campaigns only on the effective configuration"
    );
    assert!(
        prepared > 1,
        "matchmakers 0 and 2 take each campaign, and Phase 1 runs"
    );
}

/// #1692 after a restart (the second review). A reconfiguration to
/// `{1,2,3}` at 2.2 reaches only matchmaker 2; a campaign on it at 3.3
/// registers at all three and wins. Node 0 retires: every matchmaker holds
/// it retired. Then the race: a reconfiguration to `{1,3,4}` at 4.3 reaches
/// only matchmaker 2, and the check of node 4 makes matchmakers 0 and 1
/// hold it retired. A node that boots again knows no leadership won. Its
/// probe adopts `{1,3,4}` (dead), then the bootstrap `{0,1,2}` (dead too).
/// It must still find `{1,2,3}`, the configuration in force.
#[test]
fn a_restarted_node_finds_the_configuration_in_force_after_the_race() {
    let mut mms = registries(3);
    let mut n1 = deployed_node(1, &[0, 1, 2], &[0, 1, 2, 3, 4, 5], 3);
    let generation = n1
        .matchmaker_set()
        .expect("a matchmaker deployment")
        .generation;
    let in_force = cfg(&[1, 2, 3]);
    mms[2].step(MatchRequest::reconfigure(
        NodeId(2),
        ballot(2, 2),
        in_force.clone(),
        generation,
    ));
    mms[2].ready().advance();
    register(
        &mut mms,
        &MatchRequest::new(NodeId(3), ballot(3, 3), in_force.clone(), generation),
    );
    let w = ballot(3, 3);
    let check = |node: u64| {
        let mut ask =
            MatchRequest::probe(NodeId(node), ballot(1, node), cfg(&[0, 1, 2]), generation);
        ask.purpose = MatchPurpose::Retire { watermark: w };
        ask
    };
    let _ = matchmake(
        &mut mms,
        (0..3).map(|m| (MatchmakerId(m), check(0))).collect(),
    );
    mms[2].step(MatchRequest::reconfigure(
        NodeId(3),
        ballot(4, 3),
        cfg(&[1, 3, 4]),
        generation,
    ));
    mms[2].ready().advance();
    let _ = matchmake(
        &mut mms,
        (0..2).map(|m| (MatchmakerId(m), check(4))).collect(),
    );
    let mut campaigned = Vec::new();
    let mut prepared = false;
    for _ in 0..6 {
        fire_election(&mut n1);
        loop {
            let (msgs, mut requests) = drain_with(&mut n1, |ready| ready.match_requests().to_vec());
            prepared |= sends(&msgs, "Prepare");
            requests.reverse();
            if requests.is_empty() {
                break;
            }
            for (_, request) in &requests {
                if !request.purpose.is_probe() && !campaigned.contains(&request.config) {
                    campaigned.push(request.config.clone());
                }
            }
            for reply in matchmake(&mut mms, requests) {
                let _ = n1.on_match_reply(reply);
            }
        }
    }
    assert!(
        campaigned.contains(&in_force),
        "node 1 finds the configuration in force: {campaigned:?}"
    );
    assert!(prepared, "a matchmaker quorum takes the campaign");
}

/// The highest registration that a matchmaker reports may name a node that
/// this node's pool has not admitted yet (a campaign of node 9 on a
/// configuration that names it): a correct matchmaker can send it. It is
/// never a fallback (the #189 guard), and the node falls back to the
/// bootstrap.
#[test]
fn a_latest_registration_outside_the_pool_is_no_fallback() {
    let (campaigned, prepared) =
        race_check_and_reconfiguration(None, Some((NodeId(9), ballot(9, 9), cfg(&[1, 2, 9]))));
    assert!(
        !campaigned.contains(&cfg(&[1, 2, 9])),
        "node 1 never campaigns on a configuration outside its pool"
    );
    assert!(
        campaigned.contains(&cfg(&[0, 1, 2])),
        "node 1 falls back to the bootstrap: {campaigned:?}"
    );
    // The campaign of node 9 holds matchmakers 0 and 1 at 9.9, so the
    // bootstrap campaign needs more rounds than this test runs.
    let _ = prepared;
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

/// Node 3 is outside `{0,1,2}`, which a reconfiguration made effective at
/// 12 at every matchmaker; a leader's beat carries that floor. The node
/// opens its retirement check and drains the requests of its probe.
/// Returns the node, the matchmakers, the floor and the probe's requests.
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
    assert!(n3.check_retirement_heard(), "the check opens a probe");
    let requests = drain_match_requests(&mut n3);
    assert_eq!(requests.len(), 3);
    assert!(
        requests
            .iter()
            .all(|(_, r)| r.purpose == MatchPurpose::Retire { watermark: w })
    );
    (n3, mms, w, requests)
}

/// A refusal of matchmaker `mm` to the probe open on `n`.
fn refuse_probe(n: &mut ColocatedNode, mm: u64, refusal: MatchRefusal) -> MatchStep {
    let tag = n.membership_probe().expect("a probe is open").ballot();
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
/// old set refuses the check's probe as stopped and names the new set; the
/// node learns it. No agreement of the old set can complete the check, so
/// the check ends with the old set, and the next call asks the new set.
#[test]
fn a_retirement_check_moves_to_the_set_that_a_handover_chose() {
    let (mut n3, _, w, _) = checking_outsider();
    let successor = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    let step = refuse_probe(
        &mut n3,
        0,
        MatchRefusal::Stopped {
            successor: Some(successor.clone()),
        },
    );
    assert_eq!(step, MatchStep::Superseded { set: successor });
    assert_eq!(
        n3.matchmaker_set().map(|s| s.generation),
        Some(MatchmakerGeneration(1))
    );
    assert!(n3.check_retirement_heard(), "the check asks again");
    assert!(n3.membership_probe().is_some(), "on a probe of its own");
    let requests = drain_match_requests(&mut n3);
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|(_, r)| {
        r.generation == MatchmakerGeneration(1)
            && r.purpose == MatchPurpose::Retire { watermark: w }
    }));
}

/// A refusal that names no later set (here `Inactive`, a matchmaker that
/// did not join yet) ends the probe that the check rides on. No later
/// answer can reach the check, so the next call opens a probe for it again,
/// and the check completes on its answers.
#[test]
fn a_retirement_check_whose_probe_ended_asks_again() {
    let (mut n3, mut mms, w, requests) = checking_outsider();
    let _ = refuse_probe(&mut n3, 0, MatchRefusal::Inactive);
    assert!(
        n3.membership_probe().is_some(),
        "a refusal is no answer: the probe waits for matchmakers 1 and 2"
    );
    assert!(
        n3.retirement_unchecked(w),
        "the refusal ends the check, which needs every member"
    );
    let rest: Vec<_> = requests.into_iter().filter(|(mm, _)| mm.0 != 0).collect();
    for reply in matchmake(&mut mms, rest) {
        let _ = n3.on_match_reply(reply);
        n3.ready().advance();
    }
    assert!(n3.membership_probe().is_none(), "a quorum closed the probe");
    assert!(
        n3.retirement_unchecked(w),
        "the ended check counted nothing"
    );
    assert!(n3.check_retirement_heard(), "the check asks again");
    let requests = drain_match_requests(&mut n3);
    assert_eq!(requests.len(), 3);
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

/// The check's probe closes outside on a quorum (matchmakers 0 and 1),
/// and the check waits for matchmaker 2. A call meanwhile opens nothing:
/// the closed probe still folds the late answers. Then a handover stops
/// matchmaker 2, which refuses and names the new set. The node learns it,
/// the check ends with the old set, and the next call asks the new set.
#[test]
fn a_retirement_check_on_a_closed_probe_moves_to_a_later_set() {
    let (mut n3, mut mms, w, requests) = checking_outsider();
    // Matchmakers 0 and 1 answer; matchmaker 2 does not yet.
    let tag = n3.membership_probe().expect("open").ballot();
    let first: Vec<_> = requests.into_iter().filter(|(mm, _)| mm.0 < 2).collect();
    for reply in matchmake(&mut mms, first) {
        let _ = n3.on_match_reply(reply);
        n3.ready().advance();
    }
    assert!(n3.membership_probe().is_none(), "a quorum closed the probe");
    assert!(n3.retirement_unchecked(w), "matchmaker 2 did not agree yet");
    assert!(n3.check_retirement_heard());
    assert!(
        drain_match_requests(&mut n3).is_empty(),
        "the closed probe still folds the check's answers"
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
    n3.ready().advance();
    assert_eq!(step, MatchStep::Superseded { set: successor });
    assert!(n3.check_retirement_heard(), "the check asks again");
    let requests = drain_match_requests(&mut n3);
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|(_, r)| {
        r.generation == MatchmakerGeneration(1)
            && r.purpose == MatchPurpose::Retire { watermark: w }
    }));
}

/// The check's probe closes on a quorum whose effective configuration
/// names a node outside the pool: the probe ends with nothing kept, so the
/// check that rode on it ends too, and the next call asks again.
#[test]
fn a_retirement_check_whose_probe_meets_an_unknown_member_asks_again() {
    let (mut n3, _, w, _) = checking_outsider();
    let tag = n3.membership_probe().expect("open").ballot();
    let outside = MatchOutcome::Probed {
        effective: Some((ballot(13, 0), cfg(&[0, 1, 9]))),
        latest: None,
        named: None,
        retiring: Some(w),
        retired: Vec::new(),
    };
    let mut last = MatchStep::Ignored;
    for mm in 0..2 {
        last = n3.on_match_reply(MatchReply {
            matchmaker: MatchmakerId(mm),
            to: NodeId(3),
            ballot: tag,
            generation: MatchmakerGeneration(0),
            outcome: outside.clone(),
        });
        n3.ready().advance();
    }
    assert_eq!(last, MatchStep::UnknownMember);
    assert!(n3.membership_probe().is_none());
    assert!(n3.check_retirement_heard(), "the check asks again");
    let requests = drain_match_requests(&mut n3);
    assert_eq!(requests.len(), 3);
    assert!(
        requests
            .iter()
            .all(|(_, r)| r.purpose == MatchPurpose::Retire { watermark: w })
    );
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
/// `{0,1,2}`, in a pool of six matchmakers. Matchmakers 0 and 1 agree and
/// close the probe; matchmaker 2 answers `Inactive`. Returns the node, the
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
    // Matchmakers 0 and 1 agree; the probe closes on their quorum.
    let agreeing: Vec<_> = requests.into_iter().filter(|(mm, _)| mm.0 < 2).collect();
    for reply in matchmake(&mut mms, agreeing) {
        let _ = n.on_match_reply(reply);
        n.ready().advance();
    }
    assert!(n.membership_probe().is_none(), "a quorum closed the probe");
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
    n.ready().advance();
    assert_eq!(step, MatchStep::Superseded { set: later });
    assert_eq!(
        n.leader(),
        Some(NodeId(1)),
        "learning a set keeps the leader"
    );
    assert!(n.check_retirement_heard(), "the check asks again");
    let requests = drain_match_requests(&mut n);
    let asked: Vec<u64> = requests.iter().map(|(mm, _)| mm.0).collect();
    assert_eq!(asked, vec![1, 3, 4]);
    assert!(requests.iter().all(|(_, r)| {
        r.generation == MatchmakerGeneration(1)
            && r.purpose == MatchPurpose::Retire { watermark: w }
    }));
}
