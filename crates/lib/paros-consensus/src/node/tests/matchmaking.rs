//! The leader-side matchmaking phase (#120) and the cross-configuration
//! Phase 1 (#121), pinned at the mechanism: what a campaign sends before and
//! after its matchmaker quorum, how histories union, and — the
//! safety-critical rule — that Phase 1 completes only with a promise quorum
//! of **every** prior configuration, never of their union.

use super::messages::match_reply;
use super::*;
use crate::contract::write::{Bound, StoredConfig};

/// Reply to `n`'s open matchmaking from `mms`, folding every answer.
fn run_matchmaking(n: &mut ColocatedNode, mms: &mut [Matchmaker]) -> Vec<MatchStep> {
    let requests = drain_match_requests(n);
    let replies = matchmake(mms, requests);
    replies
        .into_iter()
        .map(|reply| n.on_match_reply(reply))
        .collect()
}

/// A registered reply from `mm` for `ballot`, hand-built (the wire shape,
/// independent of any registry instance).
pub(super) fn registered(
    mm: u64,
    ballot: Ballot,
    history: &[(Ballot, AcceptorConfig)],
    wm: Ballot,
) -> MatchReply {
    let history = history
        .iter()
        .map(|(b, c)| (*b, Registration::belief(c.clone())))
        .collect();
    registered_with(mm, ballot, history, wm)
}

/// A registered reply carrying an explicit ledger (beliefs and
/// reconfigurations).
pub(super) fn registered_with(
    mm: u64,
    ballot: Ballot,
    history: BTreeMap<Ballot, Registration>,
    wm: Ballot,
) -> MatchReply {
    registered_reply(
        mm,
        ballot,
        MatchOutcome::Registered {
            from_ballot: wm,
            history,
            next_from_ballot: None,
            gc_watermark: wm,
        },
    )
}

/// One page of a paged answer: it starts at `from`, and `next` is the cursor
/// the following page begins at (`None` for the last page).
fn registered_page(
    mm: u64,
    ballot: Ballot,
    from: Ballot,
    history: BTreeMap<Ballot, Registration>,
    next: Option<Ballot>,
) -> MatchReply {
    registered_reply(
        mm,
        ballot,
        MatchOutcome::Registered {
            from_ballot: from,
            history,
            next_from_ballot: next,
            gc_watermark: Ballot::zero(),
        },
    )
}

/// The generation-0 reply from `mm` to `ballot`'s candidate carrying
/// `outcome`.
fn registered_reply(mm: u64, ballot: Ballot, outcome: MatchOutcome) -> MatchReply {
    MatchReply {
        matchmaker: MatchmakerId(mm),
        to: ballot.node,
        ballot,
        generation: MatchmakerGeneration(0),
        outcome,
    }
}

/// A ledger entry that was a candidate's belief.
fn belief(ballot: Ballot, members: &[u64]) -> (Ballot, Registration) {
    (ballot, Registration::belief(cfg(members)))
}

/// A ledger entry that was a reconfiguration request.
pub(super) fn reconfigured(ballot: Ballot, members: &[u64]) -> (Ballot, Registration) {
    (ballot, Registration::reconfiguration(cfg(members)))
}

/// Invariant 1 (#120): on a matchmaker deployment a campaign sends its
/// registration first and no `Prepare` until a matchmaker quorum has
/// answered; the plain path sends `Prepare` at once and never a request.
#[test]
fn a_campaign_registers_before_it_prepares() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    assert_eq!(n.role(), NodeRole::Candidate);
    assert!(n.matchmaking_pending());
    let msgs = drain(&mut n);
    assert!(
        sent_to(&msgs, "Prepare").is_empty(),
        "no Prepare before the quorum"
    );
    let requests = drain_match_requests(&mut n);
    // The batch was drained above; re-run to see the requests were queued
    // with the campaign (one per matchmaker, all at the campaign ballot).
    assert!(requests.is_empty(), "drained with the batch");
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    let requests = drain_match_requests(&mut n);
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|(_, r)| r.ballot == n.ballot()));
    assert!(requests.iter().all(|(_, r)| r.config == cfg(&[0, 1, 2])));

    // Plain Multi-Paxos: straight to Prepare, no request ever.
    let mut plain = node(0, &[0, 1, 2]);
    campaign(&mut plain);
    assert!(!plain.matchmaking_pending());
    let msgs = drain(&mut plain);
    assert_eq!(sent_to(&msgs, "Prepare").len(), 2);
    assert!(
        drain_match_requests(&mut plain).is_empty(),
        "a node without matchmakers sends no match request"
    );
    assert!(msgs.iter().all(|(_, m)| !matches!(
        m,
        Message::Prepare {
            config: Some(_),
            ..
        }
    )));
}

/// A minority of matchmakers answering is not enough; the quorum's last
/// reply opens Phase 1 with a `Prepare` to every member, carrying the
/// registered configuration.
#[test]
fn a_matchmaker_quorum_opens_phase_one() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    let mut mms = registries(3);
    campaign(&mut n);
    let requests = drain_match_requests(&mut n);
    let replies = matchmake(&mut mms, requests);
    let step = n.on_match_reply(replies[0].clone());
    assert_eq!(step, MatchStep::Registered { remaining: 1 });
    assert!(n.matchmaking_pending());
    assert!(
        sent_to(&drain(&mut n), "Prepare").is_empty(),
        "no Prepare leaves before a matchmaker quorum registers"
    );
    let step = n.on_match_reply(replies[1].clone());
    assert!(matches!(
        step,
        MatchStep::Completed {
            registered_by: 2,
            ..
        }
    ));
    assert!(!n.matchmaking_pending());
    let msgs = drain(&mut n);
    let mut targets = sent_to(&msgs, "Prepare");
    targets.sort_unstable();
    assert_eq!(targets, vec![NodeId(1), NodeId(2)]);
    assert!(msgs.iter().any(|(_, m)| matches!(
        m,
        Message::Prepare { config: Some(c), .. } if *c == cfg(&[0, 1, 2])
    )));
    // The third, late reply changes nothing.
    assert_eq!(n.on_match_reply(replies[2].clone()), MatchStep::Ignored);
}

/// Invariant 4: refusals from a quorum abandon the campaign — follower
/// again, no `Prepare`, and the next campaign runs at a strictly higher
/// round. The first refusal is only a missing answer (#1677 (wait for
/// f + 1 `MatchB`)).
#[test]
fn a_refused_registration_never_becomes_a_leadership() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    let mut mms = registries(3);
    // Another proposer is already registered above us everywhere.
    let above = MatchRequest::new(
        NodeId(1),
        ballot(7, 1),
        cfg(&[0, 1, 2]),
        MatchmakerGeneration(0),
    );
    for mm in &mut mms {
        mm.step(above.clone());
        mm.ready().advance();
    }
    campaign(&mut n);
    let first_round = n.ballot().round;
    let steps = run_matchmaking(&mut n, &mut mms);
    assert_eq!(
        steps[0],
        MatchStep::Ignored,
        "one refusal is one missing answer"
    );
    assert!(matches!(
        steps[1],
        MatchStep::Refused(MatchRefusal::Stale { .. })
    ));
    assert_eq!(n.role(), NodeRole::Follower);
    assert!(!n.matchmaking_pending());
    assert!(
        sent_to(&drain(&mut n), "Prepare").is_empty(),
        "an abandoned campaign sends no Prepare"
    );
    // The refusal's `highest` lifts the next campaign strictly above the
    // round that refused this one — never one round up from our own, which
    // the same registration would refuse again (the leapfrog livelock).
    campaign(&mut n);
    assert!(n.ballot().round > first_round);
    assert_eq!(n.ballot().round, 8, "one above the refuser's highest (7)");
}

/// Invariants 2 and 3: `H_b` is the union of every replying matchmaker's
/// history — a configuration reported by only one of them is in — filtered
/// by the **maximum** reported watermark, and a duplicate reply is folded
/// once.
#[test]
fn the_prior_set_is_the_union_above_the_maximum_watermark() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3, 4], 3);
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    let c_a = cfg(&[0, 1, 2]);
    let c_b = cfg(&[2, 3, 4]);
    let c_old = cfg(&[1, 2, 3]);
    // Matchmaker 0 saw the old config at round 1 and A at round 2; matchmaker
    // 1 saw A at round 2 and B at round 3 and has GC'd below round 2.
    let r0 = registered(
        0,
        b,
        &[(ballot(1, 1), c_old.clone()), (ballot(2, 1), c_a.clone())],
        Ballot::zero(),
    );
    let r1 = registered(
        1,
        b,
        &[(ballot(2, 1), c_a.clone()), (ballot(3, 2), c_b.clone())],
        ballot(2, 1),
    );
    assert_eq!(
        n.on_match_reply(r0.clone()),
        MatchStep::Registered { remaining: 1 }
    );
    assert_eq!(
        n.on_match_reply(r0),
        MatchStep::Ignored,
        "a duplicate reply folds once"
    );
    let step = n.on_match_reply(r1);
    let MatchStep::Completed {
        prior, watermark, ..
    } = step
    else {
        panic!("quorum closes the phase: {step:?}");
    };
    assert_eq!(
        watermark,
        ballot(2, 1),
        "the maximum watermark, not the minimum"
    );
    assert_eq!(
        prior,
        vec![c_a.clone(), c_b.clone()],
        "the union above the watermark: A (shared), B (only matchmaker 1); the old config is collected"
    );
    // The Prepare fans out to the union of the prior configurations and C_b.
    let msgs = drain(&mut n);
    let mut targets = sent_to(&msgs, "Prepare");
    targets.sort_unstable();
    assert_eq!(targets, vec![NodeId(1), NodeId(2), NodeId(3), NodeId(4)]);
}

/// A history naming a configuration other than the registered one is `H_b`
/// to cover, never a reason to abandon the campaign or change the node's
/// belief (the ledger records every registration, aborted ones included —
/// adopting "the newest" flip-flopped a candidate between two beliefs
/// forever). The campaign completes, Phase 1 covers both, and the
/// leadership runs under the configuration it registered.
#[test]
fn a_history_naming_another_configuration_is_covered_not_adopted() {
    let mut n = deployed_node(2, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    let other = cfg(&[2, 3, 4]);
    let step = n.on_match_reply(registered(
        0,
        b,
        &[
            (ballot(1, 0), cfg(&[0, 1, 2])),
            (ballot(4, 1), other.clone()),
        ],
        Ballot::zero(),
    ));
    let MatchStep::Completed { prior, .. } = step else {
        panic!("the campaign completes: {step:?}");
    };
    assert_eq!(prior, vec![cfg(&[0, 1, 2]), other]);
    assert_eq!(n.role(), NodeRole::Candidate);
    assert_eq!(*n.acceptors(), cfg(&[0, 1, 2]), "the belief is untouched");
    let mut targets = sent_to(&drain(&mut n), "Prepare");
    targets.sort_unstable();
    assert_eq!(targets, vec![NodeId(0), NodeId(1), NodeId(3), NodeId(4)]);
}

/// Re-sending targets only the matchmakers that have not answered, and is a
/// no-op once the phase closed.
#[test]
fn resend_targets_only_the_unanswered_matchmakers() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    n.on_match_reply(registered(1, b, &[], Ballot::zero()));
    n.resend_matchmaking();
    let mut targets: Vec<u64> = drain_match_requests(&mut n)
        .into_iter()
        .map(|(mm, _)| mm.0)
        .collect();
    targets.sort_unstable();
    assert_eq!(targets, vec![0, 2]);
    n.on_match_reply(registered(2, b, &[], Ballot::zero()));
    assert!(!n.matchmaking_pending());
    n.resend_matchmaking();
    assert!(
        drain_match_requests(&mut n).is_empty(),
        "an abandoned campaign re-sends no match request"
    );
}

/// The election timeout does **not** abandon a campaign stuck in
/// matchmaking (lost replies, a slow matchmaker link): the ballot is promised
/// and registered, so the clock re-sends the requests to every unanswered
/// matchmaker and the campaign stays at its ballot. A late reply still
/// completes it. (Abandoning made a matchmaker link slower than one election
/// timeout an unwinnable deployment: every campaign re-registered one round
/// higher, forever.)
#[test]
fn the_election_clock_re_sends_a_stuck_matchmaking() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    let first = n.ballot();
    drain_match_requests(&mut n);
    n.on_match_reply(registered(1, first, &[], Ballot::zero()));
    n.set_election_timeout(2);
    n.tick();
    n.tick();
    assert_eq!(n.role(), NodeRole::Candidate);
    assert_eq!(n.ballot(), first, "the clock never moves the ballot");
    assert!(n.matchmaking_pending());
    assert_eq!(n.counters().matchmaking_timeouts, 1);
    let mut targets: Vec<u64> = drain_match_requests(&mut n)
        .into_iter()
        .map(|(mm, _)| mm.0)
        .collect();
    targets.sort_unstable();
    assert_eq!(
        targets,
        vec![0, 2],
        "only the unanswered matchmakers are re-asked"
    );
    // A late reply completes the same campaign.
    assert!(matches!(
        n.on_match_reply(registered(2, first, &[], Ballot::zero())),
        MatchStep::Completed { .. }
    ));
    assert_eq!(n.ballot(), first);
}

/// #1677 (wait for f + 1 `MatchB`): a `Stale` refusal is for good at its
/// ballot, so a campaign that one refused needs every other matchmaker. With
/// matchmaker 1 down and matchmaker 2 registered, the campaign cannot
/// complete. The election timeout ends it, as the paper's proposer timeout
/// does, and the next campaign opens above the refuser's round.
#[test]
fn a_timeout_ends_a_campaign_a_matchmaker_refused_for_good() {
    let (mut n, b) = campaigning();
    n.on_match_reply(registered(2, b, &[], Ballot::zero()));
    let step = n.on_match_reply(refused(
        0,
        b,
        MatchRefusal::Stale {
            highest: ballot(6, 1),
        },
    ));
    assert_eq!(
        step,
        MatchStep::Ignored,
        "one refusal is one missing answer"
    );
    assert!(n.matchmaking_pending());
    n.set_election_timeout(2);
    n.tick();
    n.tick();
    assert!(
        n.ballot().round > 6,
        "the next campaign opens above the refuser's round: {:?}",
        n.ballot()
    );
    assert_eq!(n.counters().matchmaking_timeouts, 0, "nothing was re-asked");
}

// ---- cross-configuration Phase 1 (#121) --------------------------------------

/// Drive `n` through matchmaking with an explicit history and return the
/// Phase-1 `Prepare` targets.
fn open_phase1(n: &mut ColocatedNode, prior: &[AcceptorConfig]) -> Vec<NodeId> {
    campaign(n);
    let b = n.ballot();
    drain_match_requests(n);
    let history: Vec<(Ballot, AcceptorConfig)> = prior
        .iter()
        .enumerate()
        .map(|(i, c)| (ballot(u64::try_from(i).unwrap() + 1, 9), c.clone()))
        .collect();
    let step = n.on_match_reply(registered(0, b, &history, Ballot::zero()));
    assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
    let mut targets = sent_to(&drain(n), "Prepare");
    targets.sort_unstable();
    targets
}

/// A campaign of node 0 in `{0, 1, 2}` with the spare node 3, that pages
/// the suffix of node 1.
fn paging_with_a_spare() -> ColocatedNode {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3], 1);
    let targets = open_phase1(&mut n, &[cfg(&[0, 1, 2])]);
    assert!(!targets.contains(&NodeId(3)), "Phase 1 skips the spare");
    n.set_election_timeout(1_000);
    let page = BTreeMap::from([(Slot(0), (ballot(0, 2), ucmd(9, 0, 1)))]);
    n.step(promise(1, n.ballot()).accepted(page).next(Some(Slot(1))));
    assert!(!n.is_leader(), "a paged answer is not complete yet");
    let _ = drain(&mut n);
    n
}

/// A paging campaign keeps a spare quiet: the spare may campaign, and its
/// higher ballot would end a campaign that reads a long suffix. Its promise
/// still counts for nothing.
#[test]
fn a_paging_campaign_keeps_a_spare_quiet() {
    let mut n = paging_with_a_spare();
    let camp = n.ballot();
    n.tick();
    let sent = drain(&mut n);
    let keep_alive: Vec<Message> = sent
        .into_iter()
        .filter(|(to, m)| *to == NodeId(3) && matches!(m, Message::Prepare { .. }))
        .map(|(_, m)| m)
        .collect();
    assert_eq!(keep_alive.len(), 1, "one keep-alive: {keep_alive:?}");

    let mut spare = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 1);
    spare.set_election_timeout(1_000);
    spare.tick();
    spare.tick();
    assert_eq!(spare.election_elapsed(), 2);
    spare.step(keep_alive[0].clone());
    assert_eq!(spare.election_elapsed(), 0, "the spare's clock restarts");

    n.step(promise(3, camp));
    assert!(!n.is_leader(), "the spare's promise counts for nothing");
}

/// A removed member can hold votes that the campaign never reads. The
/// keep-alive draws none of them, and no acceptor floor refuses it.
#[test]
fn a_keep_alive_draws_no_vote_of_a_removed_member() {
    let mut n = paging_with_a_spare();
    let camp = n.ballot();
    n.tick();
    let sent = drain(&mut n);
    let (_, keep_alive) = sent
        .iter()
        .find(|(to, m)| *to == NodeId(3) && matches!(m, Message::Prepare { .. }))
        .expect("the removed member gets a keep-alive");

    let mut removed = deployed_node(3, &[0, 1, 2, 3], &[0, 1, 2, 3], 1);
    for slot in 0..20 {
        removed.step(accept(1, ballot(0, 1), slot, ucmd(9, slot, 1)));
    }
    let _ = drain(&mut removed);
    removed.step(keep_alive.clone());
    let answers = drain(&mut removed);
    let [
        (
            NodeId(0),
            Message::Promise {
                ballot,
                accepted,
                next_from_slot,
                ..
            },
        ),
    ] = answers.as_slice()
    else {
        panic!("one promise: {answers:?}");
    };
    assert_eq!(*ballot, camp);
    assert!(accepted.is_empty(), "no vote crosses: {accepted:?}");
    assert_eq!(*next_from_slot, None);
}

/// A leader with an open repair probe asks the prior configurations again, so
/// a prior member can refuse it, although no round asks that member.
#[test]
fn a_nack_of_a_prior_member_deposes_a_leader_with_an_open_probe() {
    let mut n = deployed_node(0, &[0, 3, 4], &[0, 1, 2, 3, 4, 5], 1);
    open_phase1(&mut n, &[cfg(&[0, 1, 2])]);
    n.set_election_timeout(1_000);
    let camp = n.ballot();
    let votes = BTreeMap::from([(Slot(0), (ballot(0, 2), ucmd(9, 0, 1)))]);
    let faulty = BTreeMap::from([(Slot(1), ballot(0, 2))]);
    n.step(promise(3, camp));
    n.step(promise(1, camp).accepted(votes).faulty(faulty));
    assert!(n.is_leader());
    assert!(n.proposer().probe().is_some(), "slot 1 is blocked");
    assert!(n.proposer().rounds().is_open_at(Slot(0), camp));
    let _ = drain(&mut n);
    let nack = |from: u64| Message::Nack {
        from: NodeId(from),
        ballot: camp,
        slot: Slot(0),
        floor: Slot(0),
    };
    n.step(nack(5));
    assert!(n.is_leader(), "node 5 is in no configuration");
    n.step(nack(2));
    assert!(!n.is_leader(), "the probe asks node 2");
}

/// A `Nack` of `camp` at slot 1.
fn nack_at_one(from: u64, camp: Ballot, floor: u64) -> Message {
    Message::Nack {
        from: NodeId(from),
        ballot: camp,
        slot: Slot(1),
        floor: Slot(floor),
    }
}

/// The `Nack` of a spare leaves the campaign open: the win needs no answer
/// of it. The `Nack` of a member ends the campaign.
#[test]
fn a_nack_of_a_spare_does_not_end_a_campaign() {
    let mut n = paging_with_a_spare();
    let camp = n.ballot();
    n.step(nack_at_one(3, camp, 0));
    assert_eq!(n.role(), NodeRole::Candidate, "a spare's Nack is ignored");
    n.step(nack_at_one(2, camp, 0));
    assert_eq!(n.role(), NodeRole::Follower, "a member's Nack ends it");
}

/// The `Nack` of a node outside the leader's configuration can come after
/// the win, at a slot where the new leader has a round open: the node got the
/// first `Prepare` as the owner of an abandoned ballot, or as a member of a
/// configuration that a testimony dropped. It does not end the leadership,
/// because the round asks only members. The `Nack` of a member ends it.
#[test]
fn a_late_nack_of_a_spare_does_not_depose_the_leader() {
    let mut n = paging_with_a_spare();
    let camp = n.ballot();
    let page = BTreeMap::from([(Slot(1), (ballot(0, 2), ucmd(9, 1, 1)))]);
    n.step(promise(1, camp).first_slot(Slot(1)).accepted(page));
    assert!(n.is_leader(), "the last page wins");
    let _ = drain(&mut n);
    assert!(
        n.proposer().rounds().is_open_at(Slot(1), camp),
        "the leader recovers slot 1"
    );
    n.step(nack_at_one(3, camp, 0));
    assert!(n.is_leader(), "a spare's Nack does not depose the leader");
    n.step(nack_at_one(2, camp, 0));
    assert!(!n.is_leader(), "a member's Nack deposes it");
}

/// The acceptor floor that a `Nack` carries is a fact about chosen slots, so
/// a candidate learns it from a spare too, and its campaign stays open.
#[test]
fn a_nack_of_a_spare_still_teaches_its_floor() {
    let mut n = paging_with_a_spare();
    let camp = n.ballot();
    n.step(nack_at_one(3, camp, 5));
    assert_eq!(n.acceptor().first_slot(), Slot(5), "the floor is learned");
    assert_eq!(n.role(), NodeRole::Candidate, "the campaign stays open");
}

/// A keep-alive asks a peer that answered and is a member of the campaign's
/// configuration only (node 2, absent from the prior one): the audience is
/// the union of the configurations, never their intersection.
#[test]
fn a_keep_alive_reaches_a_member_of_one_configuration_only() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3], 1);
    let targets = open_phase1(&mut n, &[cfg(&[0, 1, 3])]);
    assert!(
        targets.contains(&NodeId(3)),
        "Phase 1 asks the prior member"
    );
    n.set_election_timeout(1_000);
    let camp = n.ballot();
    n.step(promise(2, camp));
    // Node 3 answers one page of a longer suffix: the campaign pages it.
    let page = BTreeMap::from([(Slot(0), (ballot(0, 2), ucmd(9, 0, 1)))]);
    n.step(promise(3, camp).accepted(page).next(Some(Slot(1))));
    assert!(!n.is_leader(), "a paged answer is not complete yet");
    let _ = drain(&mut n);
    n.tick();
    let mut keep_alive = sent_to(&drain(&mut n), "Prepare");
    keep_alive.sort_unstable();
    assert_eq!(
        keep_alive,
        vec![NodeId(2)],
        "node 3 still pages: it gets its continuation"
    );
}

/// Identical consecutive configurations: one promise quorum, as today.
#[test]
fn identical_configurations_need_one_quorum() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 1);
    open_phase1(&mut n, &[cfg(&[0, 1, 2]), cfg(&[0, 1, 2])]);
    n.step(promise(1, n.ballot()));
    assert!(n.is_leader(), "self + one peer is a majority of {{0,1,2}}");
}

/// Overlapping configurations: one promise counts toward every
/// configuration containing its sender, and the shared majority wins both.
#[test]
fn one_promise_counts_toward_every_configuration_containing_it() {
    let mut n = deployed_node(2, &[0, 1, 2], &[0, 1, 2, 3], 1);
    // {0,1,2} and {1,2,3}: node 2 (self) and node 1 are in both.
    open_phase1(&mut n, &[cfg(&[0, 1, 2]), cfg(&[1, 2, 3])]);
    assert!(!n.is_leader(), "self alone is one of two in each");
    n.step(promise(1, n.ballot()));
    assert!(
        n.is_leader(),
        "node 1's single promise completes both configurations at once"
    );
}

/// Disjoint configurations complete only when both independently answer.
#[test]
fn disjoint_configurations_each_need_their_own_quorum() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3, 4, 5], 1);
    open_phase1(&mut n, &[cfg(&[0, 1, 2]), cfg(&[3, 4, 5])]);
    n.step(promise(1, n.ballot()));
    n.step(promise(2, n.ballot()));
    assert!(!n.is_leader(), "all of {{0,1,2}} is no quorum of {{3,4,5}}");
    n.step(promise(3, n.ballot()));
    assert!(!n.is_leader());
    n.step(promise(4, n.ballot()));
    assert!(n.is_leader());
}

/// **The headline negative case**: a promise set larger than any single
/// quorum — a majority of the *union* — that still fails one old
/// configuration must not complete Phase 1. `quorum(union)` would have
/// elected here; `∀C: quorum(C)` refuses.
#[test]
fn a_majority_of_the_union_that_fails_one_configuration_does_not_win() {
    let mut n = deployed_node(0, &[0, 1, 2, 3], &[0, 1, 2, 3, 4, 5, 6], 1);
    // union = {0..=6}: 7 nodes, majority 4. {4,5,6} needs 2.
    open_phase1(&mut n, &[cfg(&[0, 1, 2, 3]), cfg(&[4, 5, 6])]);
    for from in [1, 2, 3, 4] {
        n.step(promise(from, n.ballot()));
    }
    // Five promises (self + 4) out of seven: a majority of the union, all of
    // {0,1,2,3}, but only one of {4,5,6}.
    assert!(
        !n.is_leader(),
        "a union majority that fails a prior configuration never elects"
    );
    assert_eq!(n.role(), NodeRole::Candidate);
    n.step(promise(5, n.ballot()));
    assert!(n.is_leader(), "the second {{4,5,6}} promise completes it");
}

/// Several historic configurations (3+ in `H_b`), none complete until all are.
#[test]
fn every_one_of_several_historic_configurations_must_be_covered() {
    let mut n = deployed_node(0, &[0, 1], &[0, 1, 2, 3, 4, 5], 1);
    open_phase1(&mut n, &[cfg(&[0, 1]), cfg(&[2, 3]), cfg(&[4, 5])]);
    n.step(promise(1, n.ballot()));
    n.step(promise(2, n.ballot()));
    n.step(promise(3, n.ballot()));
    n.step(promise(4, n.ballot()));
    assert!(!n.is_leader(), "{{4,5}} needs both");
    n.step(promise(5, n.ballot()));
    assert!(n.is_leader());
}

/// Empty `H_b` (nothing below the watermark): Phase 1 is trivially complete
/// — explicitly, at the boundary — and the leader starts from its own prefix.
#[test]
fn an_empty_history_completes_phase_one_at_once() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 1);
    let targets = open_phase1(&mut n, &[]);
    assert!(n.is_leader(), "nothing to intersect with");
    assert_eq!(targets, vec![NodeId(1), NodeId(2)], "C_b is still prepared");
    assert_eq!(n.proposer().next_slot(), Slot(0));
}

/// Safe-value selection sees every response: a value held only by an old
/// configuration's member is re-proposed, never no-op-filled.
#[test]
fn a_value_held_only_by_an_old_configuration_is_re_proposed() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    open_phase1(&mut n, &[cfg(&[0, 1, 2]), cfg(&[3, 4])]);
    n.step(promise(1, n.ballot()));
    let old = ballot(2, 9);
    n.step(promise(3, n.ballot()).accepted(BTreeMap::from([(Slot(0), (old, ucmd(7, 1, 42)))])));
    assert!(!n.is_leader(), "{{3,4}} needs both");
    n.step(promise(4, n.ballot()));
    assert!(n.is_leader());
    let msgs = drain(&mut n);
    let re_proposed = msgs.iter().any(|(_, m)| {
        matches!(m, Message::Accept { slot, command, .. } if *slot == Slot(0) && *command == ucmd(7, 1, 42))
    });
    assert!(re_proposed, "the old configuration's only copy wins P2c");
}

/// Gap fill under several configurations: a slot nobody reported is
/// no-op-filled only once every prior configuration's quorum is in — the
/// fill is licensed by the same predicate as the win.
#[test]
fn gap_fill_waits_for_every_configuration() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    open_phase1(&mut n, &[cfg(&[0, 1, 2]), cfg(&[3, 4])]);
    n.step(promise(1, n.ballot()));
    // A record at slot 1 and nothing at slot 0: slot 0 is the hole.
    n.step(
        promise(3, n.ballot())
            .accepted(BTreeMap::from([(Slot(1), (ballot(2, 9), ucmd(7, 2, 43)))])),
    );
    assert!(!n.is_leader());
    assert!(
        drain(&mut n)
            .iter()
            .all(|(_, m)| !matches!(m, Message::Accept { .. }))
    );
    n.step(promise(4, n.ballot()));
    assert!(n.is_leader());
    assert_eq!(
        n.counters().election_gap_fills,
        1,
        "slot 0 is filled once {{3,4}} is covered"
    );
}

/// A leader outside an old configuration is still answered by its members:
/// the acceptor guard is "the ballot's owner, from the pool", never "in my
/// configuration". And a spare accepts from the moment it is prepared.
#[test]
fn a_removed_member_still_answers_phase_one_for_a_non_member_leader() {
    // Nodes 3 and 4 are spares; nodes 0..=2 are the bootstrap
    // configuration. Node 3 campaigns with a configuration of its own.
    let mut old = deployed_node(1, &[0, 1, 2], &[0, 1, 2, 3], 1);
    let mut spare = deployed_node(4, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    let leader_ballot = ballot(5, 3);
    let prep = prepare(3, leader_ballot).config(cfg(&[3]));
    old.step(prep.clone());
    let msgs = drain(&mut old);
    assert!(
        msgs.iter()
            .any(|(to, m)| *to == NodeId(3) && matches!(m, Message::Promise { .. })),
        "the old member promises a ballot owned by a node outside its configuration"
    );
    // ...and learned the configuration the ballot was registered with.
    assert_eq!(*old.acceptors(), cfg(&[3]));
    assert_eq!(old.acceptors_since(), leader_ballot);
    spare.step(prep);
    assert!(sends(&drain(&mut spare), "Promise"));
    // A plain node ignores the configuration field outright.
    let mut plain = node(1, &[0, 1, 2]);
    plain.step(prepare(0, ballot(5, 0)).config(cfg(&[0])));
    assert_eq!(*plain.acceptors(), cfg(&[0, 1, 2]));
    assert_eq!(plain.acceptors_since(), Ballot::zero());
}

// ---- the effective configuration (#122, review of #132) --------------------

/// A campaign on a superseded configuration completes (MMP §3.2: any
/// configuration is safe to campaign with): the quorum's histories name a
/// reconfiguration to `{2, 3, 4}`, so `H_b` holds it, and Phase 1 asks a
/// quorum of it as well as of the configuration the campaign registered.
/// The belief does not move: the owner chooses the configuration (#1779).
#[test]
fn a_campaign_on_a_superseded_configuration_covers_it_in_phase_one() {
    let mut n = deployed_node(2, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    let history = BTreeMap::from([
        belief(ballot(1, 0), &[0, 1, 2]),
        reconfigured(ballot(4, 1), &[2, 3, 4]),
        belief(ballot(6, 0), &[0, 1, 2]),
    ]);
    let step = n.on_match_reply(registered_with(0, b, history, Ballot::zero()));
    let MatchStep::Completed { prior, .. } = step else {
        panic!("the campaign completes: {step:?}");
    };
    assert!(
        prior.contains(&cfg(&[2, 3, 4])),
        "H_b holds the reconfiguration"
    );
    assert_eq!(n.role(), NodeRole::Candidate);
    assert_eq!(*n.acceptors(), cfg(&[0, 1, 2]), "the belief stands");
    let prepared = sent_to(&drain(&mut n), "Prepare");
    for member in [0, 1, 3, 4] {
        assert!(
            prepared.contains(&NodeId(member)),
            "Phase 1 asks node {member} of a configuration of H_b"
        );
    }
}

/// Beliefs are not facts: a history made only of other candidates'
/// registrations — however many, however new — never moves a belief. This is
/// the negative space of the flip-flop the hunt found.
#[test]
fn other_candidates_beliefs_never_change_a_belief() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    let history = BTreeMap::from([
        belief(ballot(3, 1), &[2, 3, 4]),
        belief(ballot(5, 2), &[1, 2, 3]),
        belief(ballot(7, 1), &[3, 4]),
    ]);
    let step = n.on_match_reply(registered_with(0, b, history, Ballot::zero()));
    assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
    assert_eq!(*n.acceptors(), cfg(&[0, 1, 2]), "the belief stands");
    assert_eq!(n.role(), NodeRole::Candidate);
}

/// A reconfiguring leader's campaign registers its target, whatever the
/// ledger held before, and the request it sends is flagged as one.
#[test]
fn a_reconfiguration_campaign_registers_its_target() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3], 1);
    let mut mms = registries(1);
    campaign(&mut n);
    let requests = drain_match_requests(&mut n);
    assert!(
        requests
            .iter()
            .all(|(_, r)| !r.purpose.is_reconfiguration())
    );
    for reply in matchmake(&mut mms, requests) {
        n.on_match_reply(reply);
    }
    drain(&mut n);
    n.step(promise(1, n.ballot()));
    assert!(n.is_leader());
    let new = cfg(&[0, 1, 3]);
    let b = n.ballot();
    assert_eq!(
        n.reconfigure(&new),
        ReconfigureResult::Started(b.next_step())
    );
    let to = b.next_step();
    let requests = drain_match_requests(&mut n);
    assert!(
        requests
            .iter()
            .all(|(_, r)| r.purpose.is_reconfiguration() && r.config == new)
    );
    // The ledger names an unrelated older reconfiguration: irrelevant to a
    // reconfiguration campaign, which completes and prepares its own target.
    let history = BTreeMap::from([
        belief(ballot(1, 0), &[0, 1, 2]),
        reconfigured(ballot(2, 2), &[1, 2, 3]),
    ]);
    let step = n.on_match_reply(registered_with(0, to, history, Ballot::zero()));
    assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
    // A leader's move bypasses Phase 1 (MMP §4.4): it leads its target at
    // the next step of its ballot.
    assert_eq!(n.role(), NodeRole::Leader);
    assert_eq!(n.ballot(), to);
    assert_eq!(n.acceptors(), &new);
}

/// A campaign above a GC floor that collected every older configuration
/// completes with its own configuration alone: no future leader needs the
/// collected ones (MMP §3.4).
#[test]
fn a_campaign_above_the_floor_covers_its_own_configuration_alone() {
    let mut n = deployed_node(2, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    let floor = ballot(9, 0);
    let step = n.on_match_reply(registered_with(0, b, BTreeMap::new(), floor));
    let MatchStep::Completed {
        prior, watermark, ..
    } = step
    else {
        panic!("the campaign completes: {step:?}");
    };
    assert_eq!(watermark, floor);
    assert!(
        prior.is_empty(),
        "the floor collected every older configuration"
    );
    assert_eq!(*n.acceptors(), cfg(&[0, 1, 2]));
}

/// A node's belief about its own membership comes only from what it heard,
/// so a member of `C_w` that never heard `C_w` — a spare pulled in by a
/// reconfiguration whose `Prepare` and beats never reached it, or a member
/// that rebooted to its bootstrap belief — is outside the configuration it
/// believes in force and its membership fence sits below the watermark. It
/// must still refuse a retirement at `w` (#165: the sweep shut down node 5
/// of `C_9` with its promise at round 3), until it hears the configuration
/// the floor kept and can tell whether that names it — exactly `C_w`,
/// neither an older belief nor a newer one.
#[test]
fn a_belief_older_than_the_floor_refuses_to_retire() {
    // Node 3, a spare of the bootstrap `{0, 1, 2}`. `C_9 = {1, 2, 3}` names
    // it, but nothing at 9 ever reached it.
    let mut n = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    let w = ballot(9, 1);
    assert!(!n.is_acceptor());
    assert_eq!(n.acceptors_since(), Ballot::zero());
    assert!(!n.may_retire(w), "a belief bound below the floor is stale");

    // The leader's beat at 9 carries `C_9`: now it knows it is a member.
    n.step(beat(1, w).config(cfg(&[1, 2, 3])));
    n.ready().advance();
    assert!(n.is_acceptor());
    assert!(!n.may_retire(w));

    // A spare that hears the configuration the floor kept, and is not in
    // it, may retire: its belief is now a fact about `C_w`.
    let mut spare = deployed_node(4, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    assert!(!spare.may_retire(w));
    spare.step(beat(1, w).config(cfg(&[1, 2, 3])));
    spare.ready().advance();
    assert!(!spare.is_acceptor());
    let _ = check_registrations(&mut spare, w, None);
    assert!(spare.may_retire(w));
    // A floor above what it heard is again beyond its knowledge.
    assert!(!spare.may_retire(ballot(10, 1)));

    // A belief bound *above* the floor is stale too: node 3, a member of
    // `C_9` that heard nothing at 9, hears a later configuration at 11 that
    // drops it. `C_9` still names it and the floor at 9 did not collect
    // `C_9`, so the old watermark proves nothing.
    let mut late = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    late.step(beat(1, ballot(11, 1)).config(cfg(&[0, 1, 2])));
    late.ready().advance();
    assert!(!late.is_acceptor());
    assert!(!late.may_retire(w));
}

/// A matchmaker whose registry only ever saw beliefs reports no
/// reconfiguration to the owner of the configurations.
#[test]
fn an_ordinary_registration_is_no_reconfiguration() {
    let mut mms = registries(1);
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 1);
    campaign(&mut n);
    let requests = drain_match_requests(&mut n);
    for reply in matchmake(&mut mms, requests) {
        match reply.outcome {
            MatchOutcome::Registered { .. } => {}
            MatchOutcome::Refused(r) => panic!("expected a registration, got {r:?}"),
            MatchOutcome::Probed { .. } => panic!("expected a registration, got a probe answer"),
        }
    }
    assert_eq!(mms[0].feedback().reconfigured, None);
}

/// A full page of beliefs at rounds `1..=REGISTRY_PAGE`, all naming
/// `members` — what a matchmaker's first page looks like when its registry
/// does not fit in one answer.
fn full_page(members: &[u64]) -> BTreeMap<Ballot, Registration> {
    (1..=crate::contract::limits::REGISTRY_PAGE)
        .map(|round| belief(ballot(round as u64, 1), members))
        .collect()
}

/// Review finding P9: a registry that retains more than `REGISTRY_PAGE`
/// registrations answers in pages, and a page that is not the last counts
/// for nothing — the candidate re-asks with the cursor, and the quorum
/// closes only on a complete answer.
#[test]
fn a_paged_answer_counts_only_once_its_last_page_lands() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3], 1);
    campaign(&mut n);
    let b = n.ballot();
    assert_eq!(drain_match_requests(&mut n).len(), 1);
    let cursor = ballot(200, 1);
    let step = n.on_match_reply(registered_page(
        0,
        b,
        Ballot::zero(),
        full_page(&[0, 1, 3]),
        Some(cursor),
    ));
    assert_eq!(step, MatchStep::Paged { next: cursor });
    // The candidate asked that matchmaker for the rest, from the cursor,
    // and opened no Phase 1.
    let requests = drain_match_requests(&mut n);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].0, MatchmakerId(0));
    assert_eq!(requests[0].1.from_ballot, Some(cursor));
    assert!(
        sent_to(&drain(&mut n), "Prepare").is_empty(),
        "an incomplete answer opens no Phase 1"
    );
    // A page at the wrong cursor is not the one owed: ignored whole.
    assert_eq!(
        n.on_match_reply(registered_page(0, b, Ballot::zero(), BTreeMap::new(), None)),
        MatchStep::Ignored
    );
    // A page carrying a continuation but no registration is malformed: a
    // matchmaker's page size is at least one (#338).
    assert_eq!(
        n.on_match_reply(registered_page(
            0,
            b,
            cursor,
            BTreeMap::new(),
            Some(ballot(300, 1))
        )),
        MatchStep::Ignored
    );
    // The last page closes the answer, and the union spans both pages.
    let second = BTreeMap::from([belief(ballot(200, 1), &[1, 2, 3])]);
    let step = n.on_match_reply(registered_page(0, b, cursor, second, None));
    let MatchStep::Completed { prior, .. } = step else {
        panic!("the last page closes the quorum: {step:?}");
    };
    assert_eq!(prior, vec![cfg(&[0, 1, 3]), cfg(&[1, 2, 3])]);
}

/// The matchmaker side: a registry larger than one page answers a prefix
/// and names the cursor the rest starts at, and the cursor request answers
/// the remainder without registering anything twice. Every registration
/// names its own configuration, so none is left out.
#[test]
fn a_registry_larger_than_a_page_answers_a_prefix_and_a_cursor() {
    let mut mm = registries(1);
    let mm = &mut mm[0];
    let page = crate::contract::limits::REGISTRY_PAGE;
    for round in 1..=page + 1 {
        mm.step(MatchRequest::new(
            NodeId(1),
            ballot(round as u64, 1),
            cfg(&[0, 1, 2 + round as u64]),
            MatchmakerGeneration(0),
        ));
        mm.ready().advance();
    }
    let top = ballot(page as u64 + 5, 1);
    mm.step(MatchRequest::new(
        NodeId(1),
        top,
        cfg(&[0, 1, 2]),
        MatchmakerGeneration(0),
    ));
    let ready = mm.ready();
    let first = ready.match_replies()[0].outcome.clone();
    ready.advance();
    let MatchOutcome::Registered {
        from_ballot,
        history,
        next_from_ballot,
        ..
    } = first
    else {
        panic!("expected a registration");
    };
    assert_eq!(from_ballot, Ballot::zero());
    assert_eq!(history.len(), page);
    assert_eq!(next_from_ballot, Some(ballot(page as u64 + 1, 1)));
    // The cursor request re-answers idempotently, from where the first page
    // stopped, and registers nothing.
    mm.step(
        MatchRequest::new(NodeId(1), top, cfg(&[0, 1, 2]), MatchmakerGeneration(0))
            .paged_from(next_from_ballot.expect("a cursor")),
    );
    let ready = mm.ready();
    assert!(ready.writes().is_empty(), "a cursor request writes nothing");
    let second = ready.match_replies()[0].outcome.clone();
    ready.advance();
    let MatchOutcome::Registered {
        from_ballot,
        history,
        next_from_ballot,
        ..
    } = second
    else {
        panic!("expected a registration");
    };
    assert_eq!(from_ballot, ballot(page as u64 + 1, 1));
    assert_eq!(history.len(), 1);
    assert_eq!(next_from_ballot, None);
}

/// The matchmaker side (#570 (election duel outlasts the recovery tail)):
/// a belief a later registration repeats is left out of the history, so a
/// registry that a leaderless cluster filled with failed campaigns of one
/// configuration answers in one page, even on a one-record page. Each
/// configuration keeps its highest record, so the candidate's union is
/// unchanged, and a reconfiguration that repeats a configuration is left out
/// like a belief. Each
/// owner's lowest record of a configuration is kept too (PR #1064 (gone-node
/// gap)): the owner testimony needs it.
/// Before, the answer took one round trip per earlier campaign: witness
/// seed 16302262455227242419 on c739108, where every campaign's
/// matchmaking outlasted its rivals' capped election timeouts and no
/// `q1 = n` Phase 1 won through the recovery tail.
#[test]
fn a_page_leaves_out_a_belief_a_later_registration_repeats() {
    let mut mm = Matchmaker::new(
        &MatchmakerConfig {
            id: MatchmakerId(0),
            bootstrap: (0..1).map(MatchmakerId).collect(),
        },
        &crate::matchmaker::MemRegistry::formatted(),
        Limits {
            registry_page: 1,
            ..Limits::DEFAULT
        },
    );
    let mm = &mut mm;
    // Rounds 1..=40: one belief repeated by every failed campaign, a
    // reconfiguration to the same members at 20, and a second belief at 30.
    for round in 1..=40_u64 {
        let request = match round {
            20 => MatchRequest::reconfigure(
                NodeId(1),
                ballot(round, 1),
                cfg(&[0, 1, 2]),
                MatchmakerGeneration(0),
            ),
            30 => MatchRequest::new(
                NodeId(2),
                ballot(round, 2),
                cfg(&[1, 2, 3]),
                MatchmakerGeneration(0),
            ),
            _ => MatchRequest::new(
                NodeId(1),
                ballot(round, 1),
                cfg(&[0, 1, 2]),
                MatchmakerGeneration(0),
            ),
        };
        mm.step(request);
        mm.ready().advance();
    }
    let top = ballot(50, 3);
    let ask = |from: Option<Ballot>| {
        let request = MatchRequest::new(NodeId(3), top, cfg(&[0, 1, 2]), MatchmakerGeneration(0));
        match from {
            Some(cursor) => request.paged_from(cursor),
            None => request,
        }
    };
    let answer = |mm: &mut Matchmaker, from: Option<Ballot>| {
        mm.step(ask(from));
        let ready = mm.ready();
        let outcome = ready.match_replies()[0].outcome.clone();
        ready.advance();
        let MatchOutcome::Registered {
            history,
            next_from_ballot,
            ..
        } = outcome
        else {
            panic!("expected a registration: {outcome:?}");
        };
        (history, next_from_ballot)
    };
    let mut from = None;
    let mut pages = Vec::new();
    loop {
        let (history, next) = answer(mm, from);
        assert!(history.len() <= 1, "a one-record page: {history:?}");
        pages.extend(history);
        from = next;
        if from.is_none() {
            break;
        }
    }
    // Three records over three round trips, not forty: the owner's lowest
    // record of the repeated configuration, the second belief, and the
    // highest record of the repeated configuration. The reconfiguration at
    // 20 repeats it and is left out.
    let kept: Vec<Ballot> = pages.iter().map(|(b, _)| *b).collect();
    assert_eq!(kept, vec![ballot(1, 1), ballot(30, 2), ballot(40, 1)]);
    assert_eq!(pages[0].1.config, cfg(&[0, 1, 2]));
    assert_eq!(pages[1].1.config, cfg(&[1, 2, 3]));
    assert_eq!(pages[2].1.config, cfg(&[0, 1, 2]));
    // A page asked from a cursor inside the repeated run leaves out the same
    // records: both criteria are judged over the whole window.
    let (history, next) = answer(mm, Some(ballot(21, 1)));
    assert_eq!(
        history.keys().copied().collect::<Vec<_>>(),
        vec![ballot(30, 2)]
    );
    assert_eq!(next, Some(ballot(40, 1)));
}

/// The page keeps each owner's lowest record of a configuration, so the
/// owner testimony sees every owner that registered it (PR #1064 (gone-node
/// gap)). Node 4 led at round 2 and registered `C`; node 3 then campaigned
/// at round 6 on the same `C`. Before, the page kept only round 6, the
/// candidate asked only node 3 for its testimony and dropped `C`, and the
/// value node 4 chose was lost (canary seed 302539344398330003 on 02e6c0b).
#[test]
fn a_page_keeps_every_owner_of_a_repeated_belief() {
    let mut mm = Matchmaker::new(
        &MatchmakerConfig {
            id: MatchmakerId(0),
            bootstrap: (0..1).map(MatchmakerId).collect(),
        },
        &crate::matchmaker::MemRegistry::formatted(),
        Limits::DEFAULT,
    );
    let c = cfg(&[0, 1, 2, 3, 4]);
    for (round, owner) in [(2, 4), (5, 3), (6, 3)] {
        mm.step(MatchRequest::new(
            NodeId(owner),
            ballot(round, owner),
            c.clone(),
            MatchmakerGeneration(0),
        ));
        mm.ready().advance();
    }
    let top = ballot(7, 2);
    mm.step(MatchRequest::new(
        NodeId(2),
        top,
        c.clone(),
        MatchmakerGeneration(0),
    ));
    let ready = mm.ready();
    let outcome = ready.match_replies()[0].outcome.clone();
    ready.advance();
    let page = crate::matchmaking::RegisteredPage::from_outcome(outcome)
        .expect("a registration answers with a page")
        .expect("the registration is taken");
    // Node 4's only record and node 3's lowest; node 3's round 6 is the
    // highest record of `C`, kept too.
    assert_eq!(
        page.history.keys().copied().collect::<Vec<_>>(),
        vec![ballot(2, 4), ballot(5, 3), ballot(6, 3)]
    );
    let mut m = crate::matchmaking::Matchmaking::new(
        top,
        c.clone(),
        crate::matchmaker::RegistrationKind::Belief,
    );
    m.fold(MatchmakerId(0), page);
    let abandonable = m.abandonable();
    assert_eq!(abandonable.len(), 1, "C lies strictly above the floor");
    assert_eq!(
        abandonable[0].1,
        vec![ballot(2, 4), ballot(5, 3), ballot(6, 3)],
        "the testimony of node 4 is needed too"
    );
}

/// A GC raise between two pages of one answer collects the cursor itself:
/// the matchmaker's next page starts at its raised watermark, *above* the
/// cursor the candidate asked for, and reports that watermark beside it.
/// The candidate takes the page — everything it skipped sits below a floor
/// the fold maxes into the closing watermark — and the campaign completes
/// with the union filtered at the raised floor. Refusing it wedged the
/// campaign at that matchmaker for good: `tick` never abandons a pending
/// matchmaking, so the candidate re-asked from the collected cursor forever
/// (the handover model's claim 4 found it on seed 8 once its tail raised
/// floors between pages). A page above the cursor that does *not* start at
/// the sender's watermark is still not the one owed.
#[test]
fn a_page_that_starts_at_a_raised_watermark_above_the_cursor_is_taken() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3], 1);
    campaign(&mut n);
    let b = n.ballot();
    let cursor = ballot(200, 1);
    assert_eq!(
        n.on_match_reply(registered_page(
            0,
            b,
            Ballot::zero(),
            full_page(&[0, 1, 3]),
            Some(cursor),
        )),
        MatchStep::Paged { next: cursor }
    );
    drain_match_requests(&mut n);
    // Above the cursor but not at the reported floor: a page of some other
    // shape, ignored whole.
    let raised = ballot(300, 1);
    let second = BTreeMap::from([belief(ballot(301, 1), &[1, 2, 3])]);
    assert_eq!(
        n.on_match_reply(registered_page(0, b, raised, second.clone(), None)),
        MatchStep::Ignored
    );
    // The same page at the floor it reports: taken, and it closes the answer.
    let mut reply = registered_page(0, b, raised, second, None);
    if let MatchOutcome::Registered { gc_watermark, .. } = &mut reply.outcome {
        *gc_watermark = raised;
    }
    let step = n.on_match_reply(reply);
    let MatchStep::Completed {
        prior, watermark, ..
    } = step
    else {
        panic!("the page at the raised floor closes the quorum: {step:?}");
    };
    assert_eq!(
        watermark, raised,
        "the raised floor is the closing watermark"
    );
    assert_eq!(
        prior,
        vec![cfg(&[1, 2, 3])],
        "the first page's configurations sit below the raised floor"
    );
}

/// The same wedge end to end against a real registry: a registry larger
/// than a page answers a prefix and a cursor, its floor rises over that
/// cursor before the re-ask lands, and the re-asked page starts at the new
/// floor. The candidate's campaign completes anyway. Every registration
/// names its own configuration, so none is left out of a page.
#[test]
fn a_floor_raised_over_the_cursor_between_two_pages_still_completes_the_campaign() {
    let page = crate::contract::limits::REGISTRY_PAGE as u64;
    let mut mms = registries(1);
    for round in 1..=page + 1 {
        mms[0].step(MatchRequest::new(
            NodeId(1),
            ballot(round, 1),
            cfg(&[0, 1, 2 + round]),
            MatchmakerGeneration(0),
        ));
        mms[0].ready().advance();
    }
    // The candidate's first campaign is stale against that registry; the
    // refusal raises its round floor and the next one opens above it.
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3], 1);
    campaign(&mut n);
    assert!(matches!(
        run_matchmaking(&mut n, &mut mms).as_slice(),
        [MatchStep::Refused(MatchRefusal::Stale { .. })]
    ));
    campaign(&mut n);
    let b = n.ballot();
    assert!(b > ballot(page + 1, 1));
    let cursor = ballot(page + 1, 1);
    assert_eq!(
        run_matchmaking(&mut n, &mut mms),
        vec![MatchStep::Paged { next: cursor }]
    );
    // A leader's GC lands between the two pages, strictly above the cursor
    // and below the campaign.
    let raised = ballot(page + 1, 5);
    assert!(raised > cursor && raised < b);
    assert_eq!(
        mms[0].advance_gc_watermark(MatchmakerGeneration(0), raised),
        crate::matchmaker::GcOutcome::Raised
    );
    mms[0].ready().advance();
    // The re-ask from the cursor is answered from the raised floor, and the
    // candidate closes on it: nothing below the floor is owed to Phase 1.
    let steps = run_matchmaking(&mut n, &mut mms);
    let [
        MatchStep::Completed {
            prior, watermark, ..
        },
    ] = steps.as_slice()
    else {
        panic!("the campaign completes on the page at the raised floor: {steps:?}");
    };
    assert_eq!(*watermark, raised);
    assert!(
        prior.is_empty(),
        "every prior configuration sits below the raised floor"
    );
}

/// A candidate still in its matchmaking phase that learns a slot chosen at a
/// higher ballot closes its campaign, as a higher `Prepare` closes it: a
/// Phase-1 quorum promised that ballot, so the campaign can win nothing. The
/// learn raises no promise. Its matchmaker quorum answering afterwards opens
/// no Phase 1, and its next campaign opens at a fresh ballot.
#[test]
fn a_slot_chosen_above_a_matchmaking_campaign_closes_it() {
    let mut n = deployed_node(1, &[0, 1, 2], &[0, 1, 2], 3);
    let mut mms = registries(3);
    campaign(&mut n);
    let b = n.ballot();
    assert_eq!(n.role(), NodeRole::Candidate);
    assert!(n.matchmaking_pending());
    let requests = drain_match_requests(&mut n);
    let replies = matchmake(&mut mms, requests);
    // Another proposer chose slot 0 at a ballot above the campaign's.
    let above = ballot(b.round + 1, 2);
    n.step(commit(2, above, 0, ucmd(7, 7, 2)));
    assert_eq!(chosen_at(&n, 0), Some(val(2)), "the slot is learned chosen");
    assert_eq!(
        n.hard_state().max_promised_ballot,
        b,
        "a learn raises no promise"
    );
    assert_eq!(n.role(), NodeRole::Follower, "the campaign is closed");
    assert!(!n.matchmaking_pending());
    // The matchmaker quorum's answers arrive late: they fold into nothing.
    for reply in replies {
        assert_eq!(n.on_match_reply(reply), MatchStep::Ignored);
    }
    assert!(
        sent_to(&drain(&mut n), "Prepare").is_empty(),
        "no Phase 1 opens"
    );
    // The next campaign opens at a fresh ballot.
    campaign(&mut n);
    assert_eq!(n.role(), NodeRole::Candidate);
    assert!(n.ballot() > b);
    assert_eq!(n.hard_state().max_promised_ballot, n.ballot());
}

/// Only a leader names the configurations in force (#760 (moonpool owns
/// fault placement)): a follower and a candidate do not know them.
#[test]
fn only_a_leader_names_its_configurations_in_force() {
    let mut n = deployed_node(2, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    assert!(n.configs_in_force().is_none());
    campaign(&mut n);
    assert!(n.configs_in_force().is_none());
}

// ---- refusals, foreign replies and the read-only role ------------------------

/// A refusal of `ballot`'s registration from `mm` at generation 0.
pub(super) fn refused(mm: u64, ballot: Ballot, refusal: MatchRefusal) -> MatchReply {
    registered_reply(mm, ballot, MatchOutcome::Refused(refusal))
}

/// A three-matchmaker node of `{0, 1, 2}` with its campaign open (its
/// requests drained). Returns the node and the campaign ballot.
fn campaigning() -> (ColocatedNode, Ballot) {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    drain_match_requests(&mut n);
    assert_eq!(n.role(), NodeRole::Candidate);
    let b = n.ballot();
    (n, b)
}

/// The matchmaker set `{0, 1, 2}` at `generation`.
fn set_at(generation: u64) -> crate::membership::MatchmakerSet {
    crate::membership::MatchmakerSet::new(
        MatchmakerGeneration(generation),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    )
}

/// A `BelowWatermark` refusal from a quorum stops the campaign. The next
/// campaign opens above the round of the watermark, not one round above
/// its own.
#[test]
fn a_below_watermark_refusal_lifts_the_next_campaign_above_the_watermark() {
    let (mut n, b) = campaigning();
    let refusal = MatchRefusal::BelowWatermark {
        watermark: ballot(20, 1),
    };
    let first = n.on_match_reply(refused(0, b, refusal.clone()));
    assert_eq!(
        first,
        MatchStep::Ignored,
        "one refusal is one missing answer"
    );
    assert!(n.matchmaking_pending());
    let step = n.on_match_reply(refused(1, b, refusal.clone()));
    assert_eq!(step, MatchStep::Refused(refusal));
    assert_eq!(n.role(), NodeRole::Follower);
    assert!(!n.matchmaking_pending());
    assert!(
        sent_to(&drain(&mut n), "Prepare").is_empty(),
        "an abandoned campaign sends no Prepare"
    );
    campaign(&mut n);
    assert_eq!(n.ballot().round, 21, "one above the watermark round (20)");
}

/// A refusal that names no successor set and no ballot (`Stopped` with no
/// successor, `Inactive`, or a `Generation` that is not later) stops the
/// campaign. It does not change the believed set and does not lift the
/// next round past one above the last.
#[test]
fn a_refusal_without_a_successor_keeps_the_set_and_the_round_floor() {
    for refusal in [
        MatchRefusal::Stopped { successor: None },
        MatchRefusal::Inactive,
        MatchRefusal::Generation { current: set_at(0) },
    ] {
        let (mut n, b) = campaigning();
        let first = n.on_match_reply(refused(1, b, refusal.clone()));
        assert_eq!(first, MatchStep::Ignored, "{refusal:?}");
        let step = n.on_match_reply(refused(2, b, refusal.clone()));
        assert_eq!(step, MatchStep::Refused(refusal.clone()), "{refusal:?}");
        assert_eq!(n.role(), NodeRole::Follower, "{refusal:?}");
        assert!(!n.matchmaking_pending(), "{refusal:?}");
        assert_eq!(
            n.matchmaker_set().map(|s| s.generation),
            Some(MatchmakerGeneration(0)),
            "{refusal:?}"
        );
        campaign(&mut n);
        assert_eq!(n.ballot().round, b.round + 1, "{refusal:?}");
    }
}

/// A refusal that names a later matchmaker set (`Stopped` with a
/// successor, or `Generation` from a later generation) stops the campaign
/// and makes that set the believed set. The next campaign asks the new
/// generation.
#[test]
fn a_refusal_naming_a_later_set_supersedes_the_believed_set() {
    for refusal in [
        MatchRefusal::Stopped {
            successor: Some(set_at(1)),
        },
        MatchRefusal::Generation { current: set_at(1) },
    ] {
        let (mut n, b) = campaigning();
        let step = n.on_match_reply(refused(2, b, refusal.clone()));
        assert_eq!(
            step,
            MatchStep::Superseded { set: set_at(1) },
            "{refusal:?}"
        );
        assert_eq!(n.role(), NodeRole::Follower, "{refusal:?}");
        assert_eq!(n.matchmaker_set(), Some(&set_at(1)), "{refusal:?}");
        campaign(&mut n);
        let requests = drain_match_requests(&mut n);
        assert_eq!(requests.len(), 3, "{refusal:?}");
        assert!(
            requests
                .iter()
                .all(|(_, r)| r.generation == MatchmakerGeneration(1)),
            "{refusal:?}"
        );
    }
}

/// The first refusal of a quorum stops the campaign. A later refusal of the
/// same campaign that names a later set (`Generation` or `Stopped` with a
/// successor) still makes that set the believed set: a member that is not
/// active yet must not hide the one that moved on (replay-recipe
/// 9659811566879741864 314278:14017104087104089761 on b0ccf25). A late
/// refusal that names no later set changes nothing.
#[test]
fn a_late_refusal_naming_a_later_set_supersedes_the_believed_set() {
    for late in [
        MatchRefusal::Generation { current: set_at(1) },
        MatchRefusal::Stopped {
            successor: Some(set_at(1)),
        },
    ] {
        let (mut n, b) = campaigning();
        let _ = n.on_match_reply(refused(1, b, MatchRefusal::Inactive));
        let first = n.on_match_reply(refused(2, b, MatchRefusal::Inactive));
        assert_eq!(first, MatchStep::Refused(MatchRefusal::Inactive));
        assert!(!n.matchmaking_pending(), "{late:?}");
        let step = n.on_match_reply(refused(0, b, late.clone()));
        assert_eq!(step, MatchStep::Superseded { set: set_at(1) }, "{late:?}");
        assert_eq!(n.role(), NodeRole::Follower, "{late:?}");
        assert_eq!(n.matchmaker_set(), Some(&set_at(1)), "{late:?}");
        assert!(sent_to(&drain(&mut n), "Prepare").is_empty(), "{late:?}");
        campaign(&mut n);
        let requests = drain_match_requests(&mut n);
        assert!(
            requests
                .iter()
                .all(|(_, r)| r.generation == MatchmakerGeneration(1)),
            "{late:?}"
        );
    }
    for late in [
        MatchRefusal::Generation { current: set_at(0) },
        MatchRefusal::Stopped { successor: None },
        MatchRefusal::Inactive,
    ] {
        let (mut n, b) = campaigning();
        let _ = n.on_match_reply(refused(1, b, MatchRefusal::Inactive));
        let _ = n.on_match_reply(refused(2, b, MatchRefusal::Inactive));
        let step = n.on_match_reply(refused(0, b, late.clone()));
        assert_eq!(step, MatchStep::Ignored, "{late:?}");
        assert_eq!(n.matchmaker_set(), Some(&set_at(0)), "{late:?}");
    }
}

/// A late refusal that names a later set does not touch a campaign the
/// node opened since: the new campaign answers for its own ballot.
#[test]
fn a_late_refusal_leaves_a_newer_campaign_alone() {
    let (mut n, b) = campaigning();
    let _ = n.on_match_reply(refused(1, b, MatchRefusal::Inactive));
    let _ = n.on_match_reply(refused(2, b, MatchRefusal::Inactive));
    campaign(&mut n);
    drain_match_requests(&mut n);
    assert_eq!(n.role(), NodeRole::Candidate);
    let step = n.on_match_reply(refused(
        0,
        b,
        MatchRefusal::Generation { current: set_at(1) },
    ));
    assert_eq!(step, MatchStep::Ignored);
    assert_eq!(n.role(), NodeRole::Candidate);
    assert_eq!(n.matchmaker_set(), Some(&set_at(0)));
}

/// A successor set that names a matchmaker outside the pool is not a set
/// this node can reach. The campaign stops as a plain refusal, and the
/// believed set does not change.
#[test]
fn a_successor_set_outside_the_pool_is_a_plain_refusal() {
    let (mut n, b) = campaigning();
    let outside = crate::membership::MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(9)],
    );
    let refusal = MatchRefusal::Stopped {
        successor: Some(outside),
    };
    let _ = n.on_match_reply(refused(1, b, refusal.clone()));
    let step = n.on_match_reply(refused(0, b, refusal.clone()));
    assert_eq!(step, MatchStep::Refused(refusal));
    assert_eq!(n.role(), NodeRole::Follower);
    assert_eq!(
        n.matchmaker_set().map(|s| s.generation),
        Some(MatchmakerGeneration(0))
    );
}

/// A reply for another journal, for another generation, of the wrong kind,
/// or to a node with no matchmakers changes nothing. The open campaign
/// still needs the same number of registrations.
#[test]
fn a_reply_the_campaign_did_not_ask_for_is_ignored() {
    let (mut n, b) = campaigning();
    let good = registered(0, b, &[], Ballot::zero());
    let mut other_generation = good.clone();
    other_generation.generation = MatchmakerGeneration(1);
    let probed = registered_reply(
        1,
        b,
        MatchOutcome::Probed {
            named: None,
            retiring: Ballot::zero(),
        },
    );
    for reply in [other_generation, probed] {
        assert_eq!(
            n.on_match_reply(reply.clone()),
            MatchStep::Ignored,
            "{reply:?}"
        );
        assert!(n.matchmaking_pending());
    }
    assert_eq!(
        n.on_match_reply(good.clone()),
        MatchStep::Registered { remaining: 1 },
        "the ignored replies counted for nothing"
    );

    // Plain Multi-Paxos names no matchmakers and answers no reply.
    let mut plain = node(0, &[0, 1, 2]);
    assert_eq!(plain.on_match_reply(good), MatchStep::Ignored);
    assert!(!plain.matchmaking_pending());
}

/// The node shows its open matchmaking phase, and only while it is open.
/// The phase runs at the node's ballot, registers the believed
/// configuration, and counts each registration.
#[test]
fn the_matchmaking_role_shows_the_open_phase_only() {
    let plain = node(0, &[0, 1, 2]);
    assert!(plain.matchmaking_role().is_none());

    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    let set = n
        .matchmaker_set()
        .cloned()
        .expect("a matchmaker deployment");
    assert!(n.matchmaking_role().is_none(), "no campaign yet");
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    let m = n.matchmaking_role().expect("the campaign matchmakes");
    assert_eq!(m.ballot(), b);
    assert_eq!(*m.config(), cfg(&[0, 1, 2]));
    assert_eq!(m.registered(), 0);
    assert_eq!(m.remaining(&set), 2);

    n.on_match_reply(registered(0, b, &[], Ballot::zero()));
    let m = n.matchmaking_role().expect("one reply is not a quorum");
    assert_eq!(m.registered(), 1);
    assert_eq!(m.remaining(&set), 1);

    n.on_match_reply(registered(1, b, &[], Ballot::zero()));
    assert!(
        n.matchmaking_role().is_none(),
        "the quorum closed the phase"
    );
}

/// A node that won a leadership under `{0, 1, 2}`, with one matchmaker.
/// Returns the node and the won ballot.
fn won_leader() -> (ColocatedNode, Ballot) {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3, 4], 1);
    // A refusal of an earlier round taught the node a floor: the won
    // ballot leaves room for a ballot below it.
    n.round_floor = 1;
    open_phase1(&mut n, &[]);
    assert!(n.is_leader());
    let won = n.ballot();
    (n, won)
}

/// A reconfiguration below a leadership this node won, to a configuration
/// that leadership did not run, was missed by its quorum and is not in
/// force. The campaign keeps its belief, and Phase 1 still covers the
/// missed configuration.
#[test]
fn a_campaign_keeps_its_belief_over_a_reconfiguration_below_its_won_leadership() {
    let (mut n, won) = won_leader();
    assert!(won.round >= 2, "room for a ballot below the won one");
    n.step_down();
    assert_eq!(n.role(), NodeRole::Follower);
    campaign(&mut n);
    let b = n.ballot();
    assert!(b > won);
    drain_match_requests(&mut n);
    let missed = ballot(won.round - 1, 4);
    let history = BTreeMap::from([reconfigured(missed, &[0, 1, 3])]);
    let step = n.on_match_reply(registered_with(0, b, history, Ballot::zero()));
    let MatchStep::Completed { prior, .. } = step else {
        panic!("the belief stands: {step:?}");
    };
    assert!(prior.contains(&cfg(&[0, 1, 3])), "Phase 1 covers it");
    assert_eq!(*n.acceptors(), cfg(&[0, 1, 2]));
    let msgs = drain(&mut n);
    assert!(msgs.iter().any(|(_, m)| matches!(
        m,
        Message::Prepare { config: Some(c), .. } if *c == cfg(&[0, 1, 2])
    )));
}

/// A campaign's registration stays in the matchmakers' histories whether or
/// not the campaign goes on, and every later Phase 1 covers it, so the
/// membership fence follows the registration at once (witness
/// `3055323747627105565 515957:2164842326828835157` on 2949e4e: a node
/// retirable below its own registration left no leader for the rest of the
/// run). The node retires only on a floor above it, which a beat of the
/// leadership that collected it carries.
#[test]
fn a_belief_registered_above_the_floor_holds_the_fence_until_a_floor_passes_it() {
    let mut n = deployed_node(1, &[0, 1, 2], &[0, 1, 2], 1);
    // A leader at 3 taught this node `{0, 1, 2}`: a member at 3.
    let learned = ballot(3, 0);
    n.step(prepare(0, learned).config(cfg(&[0, 1, 2])));
    n.ready().advance();
    assert_eq!(n.acceptors_since(), learned);
    assert_eq!(n.last_member_ballot(), learned);
    // Its own campaign registers that belief: the fence follows at once.
    campaign(&mut n);
    let b = n.ballot();
    assert!(b > learned);
    assert_eq!(
        n.last_member_ballot(),
        b,
        "a registration naming this node moves the fence"
    );
    drain_match_requests(&mut n);
    assert!(n.gc_floor_heard().is_none());
    assert!(!n.may_retire_heard());
    // A later leadership covered the registration (its Phase 1 reached this
    // node) and made its own floor effective: its beat carries both.
    let later = ballot(b.round + 1, 0);
    n.step(beat(0, later).config(cfg(&[0])).gc_floor(later));
    n.ready().advance();
    assert_eq!(n.acceptors_since(), later);
    assert_eq!(n.gc_floor_heard(), Some(later));
    let _ = check_registrations(&mut n, later, None);
    assert!(n.may_retire(later));
    assert!(
        n.may_retire_heard(),
        "a floor above the registration retires the node"
    );
}

// ---- abandoned registrations (the gone-node gap, PR #1064) -------------------

/// The review's example on a node. `{0,1,2,3,4}` became `{0,1,2,3,5}` at
/// round 12 and its floor is effective there. Node 3 missed it, and its
/// abandoned campaign registered `(13, {0,1,2,3,4})`. Node 4 left and
/// crashed, then nodes 0 and 1 crashed. Node 2 campaigns at 14 with node 3
/// and node 5 alive: `{0,1,2,3,5}` has a quorum, `{0,1,2,3,4}` has not.
/// Returns the node, its ballot and the stale registration's ballot.
fn campaign_over_an_abandoned_registration() -> (ColocatedNode, Ballot, Ballot) {
    let new = cfg(&[0, 1, 2, 3, 5]);
    let old = cfg(&[0, 1, 2, 3, 4]);
    let mut n = deployed_node(2, &[0, 1, 2, 3, 5], &[0, 1, 2, 3, 4, 5], 1);
    let floor = ballot(12, 0);
    let stale = ballot(13, 3);
    // Node 2 promised node 3's ballot once, so its own campaign opens above.
    n.step(prepare(3, stale));
    let _ = drain(&mut n);
    campaign(&mut n);
    let b = n.ballot();
    assert!(b > stale, "the campaign opens above the stale registration");
    drain_match_requests(&mut n);
    let step = n.on_match_reply(registered(0, b, &[(floor, new), (stale, old)], floor));
    assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
    let _ = drain(&mut n);
    (n, b, stale)
}

/// A promise of `b` from `from` that carries the owner testimony `won`.
fn testifying_promise(from: u64, b: Ballot, won: Option<Ballot>) -> Message {
    promise(from, b).won(won)
}

/// The fix: node 3 sent its `Prepare` at 13 but testifies that it never won
/// Phase 1 there, so ballot 13 holds no vote and `{0,1,2,3,4}` leaves `H_b`
/// (the shape of a node that restarts on a stale stored configuration whose
/// members are gone, campaigns on it and loses). Nodes 2, 3 and 5 elect a
/// leader under the configuration in force.
#[test]
fn an_abandoned_registration_testified_by_its_owner_needs_no_quorum() {
    let (mut n, b, _) = campaign_over_an_abandoned_registration();
    n.step(testifying_promise(3, b, Some(ballot(11, 3))));
    assert!(
        !n.is_leader(),
        "two of five is no quorum of the configuration in force"
    );
    n.step(testifying_promise(5, b, None));
    assert!(n.is_leader(), "the abandoned configuration leaves H_b");
}

/// The owner of an abandoned ballot is asked even when no configuration of
/// `H_b` names it: its testimony comes only in a promise of the candidate's
/// ballot. Node 4 owns `(13, {0,1,2,3})`; the candidate's configurations are
/// `{0,1,2,3,5}` and `{0,1,2,3}`, so without the ask node 4 never answers.
#[test]
fn a_candidate_asks_the_owner_of_an_abandoned_ballot() {
    let new = cfg(&[0, 1, 2, 3, 5]);
    let old = cfg(&[0, 1, 2, 3]);
    let mut n = deployed_node(2, &[0, 1, 2, 3, 5], &[0, 1, 2, 3, 4, 5], 1);
    let floor = ballot(12, 0);
    let stale = ballot(13, 4);
    n.step(prepare(4, stale));
    let _ = drain(&mut n);
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    let step = n.on_match_reply(registered(0, b, &[(floor, new), (stale, old)], floor));
    assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
    let msgs = drain(&mut n);
    let asked = sent_to(&msgs, "Prepare");
    assert_eq!(
        asked.iter().filter(|to| **to == NodeId(4)).count(),
        1,
        "the owner of the abandoned ballot is asked once: {asked:?}"
    );
    assert!(!asked.contains(&NodeId(2)), "a candidate never asks itself");
    // Nodes 0 and 1 are gone: {0,1,2,3} has no quorum without the skip.
    n.step(testifying_promise(3, b, None));
    n.step(testifying_promise(5, b, None));
    assert!(!n.is_leader(), "ballot 13 may hold a vote");
    n.step(testifying_promise(4, b, Some(ballot(11, 4))));
    assert!(n.is_leader(), "the owner's testimony drops {{0,1,2,3}}");
}

/// The campaign needs the testimony of the owner of an abandoned ballot, a
/// node outside its configurations: the owner's `Nack` ends the campaign, and
/// the floor that it carries is where the next one asks from. Once the owner
/// testified, its `Nack` ends nothing.
#[test]
fn a_nack_of_an_owner_ends_a_campaign_that_waits_for_its_testimony() {
    let new = cfg(&[0, 1, 2, 3, 5]);
    let old = cfg(&[0, 1, 2, 3]);
    let open = || {
        let mut n = deployed_node(2, &[0, 1, 2, 3, 5], &[0, 1, 2, 3, 4, 5], 1);
        let floor = ballot(12, 0);
        let stale = ballot(13, 4);
        n.step(prepare(4, stale));
        let _ = drain(&mut n);
        campaign(&mut n);
        let b = n.ballot();
        drain_match_requests(&mut n);
        let history = [(floor, new.clone()), (stale, old.clone())];
        let step = n.on_match_reply(registered(0, b, &history, floor));
        assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
        let _ = drain(&mut n);
        n
    };
    let nack = |ballot: Ballot| Message::Nack {
        from: NodeId(4),
        ballot,
        slot: Slot(0),
        floor: Slot(5),
    };

    let mut n = open();
    n.step(nack(n.ballot()));
    assert_eq!(n.role(), NodeRole::Follower, "the owner's Nack ends it");
    assert_eq!(n.acceptor().first_slot(), Slot(5), "the floor is learned");

    let mut n = open();
    n.step(testifying_promise(4, n.ballot(), Some(ballot(13, 4))));
    assert_eq!(n.role(), NodeRole::Candidate, "the quorums are missing");
    n.step(nack(n.ballot()));
    assert_eq!(n.role(), NodeRole::Candidate, "its testimony is in already");
}

/// An owner outside the pool is never asked: no message leaves the pool.
#[test]
fn a_candidate_never_asks_an_owner_outside_its_pool() {
    let new = cfg(&[0, 1, 2, 3, 5]);
    let old = cfg(&[0, 1, 2, 3]);
    let mut n = deployed_node(2, &[0, 1, 2, 3, 5], &[0, 1, 2, 3, 5], 1);
    let floor = ballot(12, 0);
    let stale = ballot(13, 4);
    n.step(prepare(3, ballot(13, 3)));
    let _ = drain(&mut n);
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    let step = n.on_match_reply(registered(0, b, &[(floor, new), (stale, old)], floor));
    assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
    let asked = sent_to(&drain(&mut n), "Prepare");
    assert!(
        !asked.contains(&NodeId(4)),
        "node 4 is outside the pool: {asked:?}"
    );
    assert!(
        asked.contains(&NodeId(3)),
        "the members are asked: {asked:?}"
    );
}

/// Matchmaker 1 missed the floor 12 and still reports the dead configuration
/// `{0,1,2,3,4}` at a ballot below it, so an abandoned registration of that
/// configuration above the floor keeps its place in `H_b`. The candidate
/// passes the floor on, and the next campaign hears no such report: it drops
/// the configuration on the owner's testimony and wins (#1917 (an old
/// configuration registered again)).
#[test]
fn a_candidate_passes_the_floor_on_to_a_matchmaker_that_missed_it() {
    let new = cfg(&[0, 1, 2, 3, 5]);
    let old = cfg(&[0, 1, 2, 3, 4]);
    let (floor, stale) = (ballot(12, 0), ballot(13, 3));
    let mut mms = registries(3);
    let mut register = |mm: usize, b: Ballot, config: &AcceptorConfig| {
        mms[mm].step(MatchRequest::new(
            b.node,
            b,
            config.clone(),
            MatchmakerGeneration(0),
        ));
        mms[mm].ready().advance();
    };
    // Matchmaker 2 is gone. Only matchmaker 0 took the floor.
    register(1, ballot(11, 1), &old);
    for mm in [0, 1] {
        register(mm, floor, &new);
        register(mm, stale, &old);
    }
    mms[0].advance_gc_watermark(MatchmakerGeneration(0), floor);
    mms[0].ready().advance();

    let mut n = deployed_node(2, &[0, 1, 2, 3, 5], &[0, 1, 2, 3, 4, 5], 3);
    n.step(prepare(3, stale));
    let _ = drain(&mut n);
    // Nodes 0, 1 and 4 are gone, so `old` has no quorum: the campaign needs
    // the testimony of node 3 to count.
    let attempt = |n: &mut ColocatedNode, mms: &mut [Matchmaker]| {
        campaign(n);
        let b = n.ballot();
        let mut requests = drain_match_requests(n);
        requests.retain(|(m, _)| m.0 != 2);
        for reply in matchmake(mms, requests) {
            n.on_match_reply(reply);
        }
        let passed = drain_with(n, |ready| ready.gc_requests().to_vec()).1;
        n.step(testifying_promise(3, b, Some(ballot(11, 3))));
        n.step(testifying_promise(5, b, None));
        passed
    };
    let passed = attempt(&mut n, &mut mms);
    assert!(
        !n.is_leader(),
        "the report at 11 keeps the dead configuration"
    );
    let [(to, request)] = passed.as_slice() else {
        panic!("one matchmaker is behind: {passed:?}");
    };
    assert_eq!((*to, request.watermark), (MatchmakerId(1), floor));
    mms[1].step(*request);
    mms[1].ready().advance();

    let passed = attempt(&mut n, &mut mms);
    assert!(passed.is_empty(), "nobody is behind: {passed:?}");
    assert!(n.is_leader(), "the dead configuration leaves H_b");
}

/// A leader that moves hears the floors too, and passes the highest one on.
#[test]
fn a_leader_that_moves_passes_the_floor_on() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3], 3);
    let mut mms = registries(3);
    campaign(&mut n);
    let requests = drain_match_requests(&mut n);
    for reply in matchmake(&mut mms, requests) {
        n.on_match_reply(reply);
    }
    drain(&mut n);
    n.step(promise(1, n.ballot()));
    assert!(n.is_leader());
    let floor = n.ballot();
    assert_eq!(
        n.reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Started(floor.next_step())
    );
    mms[0].step(crate::matchmaker::GcRequest {
        from: NodeId(0),
        generation: MatchmakerGeneration(0),
        watermark: floor,
    });
    mms[0].ready().advance();
    // The move closes on matchmakers 0 and 1. Its own floor is not covered
    // yet, so the one request out is the floor that it passes on.
    let mut requests = drain_match_requests(&mut n);
    requests.retain(|(m, _)| m.0 != 2);
    for reply in matchmake(&mut mms, requests) {
        n.on_match_reply(reply);
    }
    let passed = drain_with(&mut n, |ready| ready.gc_requests().to_vec()).1;
    let passed: Vec<_> = passed.iter().map(|(m, r)| (*m, r.watermark)).collect();
    assert_eq!(passed, [(MatchmakerId(1), floor)]);
}

/// The control: a testimony that does not rule out ballot 13 (node 3 won
/// at 13 or above, or sent none) keeps `{0,1,2,3,4}` in `H_b`, and with
/// nodes 0, 1 and 4 gone no campaign wins: the gap as it was.
#[test]
fn an_abandoned_registration_without_testimony_still_needs_its_quorum() {
    for won in [None, Some(ballot(13, 3))] {
        let (mut n, b, stale) = campaign_over_an_abandoned_registration();
        assert!(won.is_none_or(|p| p >= stale));
        n.step(testifying_promise(3, b, won));
        n.step(testifying_promise(5, b, None));
        assert!(!n.is_leader(), "{won:?}: ballot 13 may hold a vote");
    }
}

/// The leader's own registration at the floor is never dropped, even when
/// its owner testifies: that ballot led.
#[test]
fn a_registration_at_the_floor_is_never_dropped() {
    let new = cfg(&[0, 1, 2, 3, 5]);
    let mut n = deployed_node(2, &[0, 1, 2, 3, 5], &[0, 1, 2, 3, 4, 5], 1);
    let floor = ballot(12, 0);
    n.step(prepare(0, floor));
    let _ = drain(&mut n);
    campaign(&mut n);
    let b = n.ballot();
    drain_match_requests(&mut n);
    let step = n.on_match_reply(registered(0, b, &[(floor, new)], floor));
    assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
    let _ = drain(&mut n);
    n.step(testifying_promise(0, b, Some(Ballot::zero())));
    assert!(
        !n.is_leader(),
        "the floor's configuration still needs its quorum"
    );
    n.step(testifying_promise(3, b, None));
    assert!(n.is_leader(), "a quorum of the floor's configuration wins");
}

/// #1677 (wait for f + 1 `MatchB`): one refusal is one missing answer. The
/// two matchmakers that did not refuse still make a quorum, and the
/// campaign completes on their pages (MMP §3.2, Algorithm 1). The refusal
/// still lifts the round floor of a later campaign.
#[test]
fn a_campaign_completes_on_the_quorum_that_did_not_refuse() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    let mut mms = registries(3);
    let above = MatchRequest::new(
        NodeId(1),
        ballot(7, 1),
        cfg(&[0, 1, 2]),
        MatchmakerGeneration(0),
    );
    mms[0].step(above);
    mms[0].ready().advance();
    campaign(&mut n);
    let steps = run_matchmaking(&mut n, &mut mms);
    assert!(
        steps.contains(&MatchStep::Ignored),
        "the refusal of matchmaker 0 is folded as a missing answer: {steps:?}"
    );
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, MatchStep::Completed { .. })),
        "matchmakers 1 and 2 complete the campaign: {steps:?}"
    );
    assert!(!n.matchmaking_pending());
}

/// The `won` testimony of a node's promise to `to` at `b`, as it sent it.
fn testimony_to(msgs: &[(NodeId, Message)], to: u64, b: Ballot) -> Option<Ballot> {
    msgs.iter()
        .find_map(|(dest, m)| match m {
            Message::Promise { ballot, won, .. } if *dest == NodeId(to) && *ballot == b => {
                Some(*won)
            }
            _ => None,
        })
        .expect("the node promised the ballot")
}

/// A campaign that sent its `Prepare` but never won testifies below its own
/// ballot: the ballot opened no Phase 2, and the node now promised a higher
/// one, so it never will. A candidate may skip a configuration that only such
/// ballots registered (`301b57d:specs/tla/abandoned-ballot/`, `Skip = "phase2"`).
#[test]
fn a_campaign_that_never_won_testifies_below_its_ballot() {
    let mut n = deployed_node(1, &[0, 1, 2], &[0, 1, 2], 1);
    campaign(&mut n);
    let own = n.ballot();
    drain_match_requests(&mut n);
    let step = n.on_match_reply(registered(
        0,
        own,
        &[(Ballot::zero(), cfg(&[0, 1, 2]))],
        Ballot::zero(),
    ));
    assert!(matches!(step, MatchStep::Completed { .. }), "{step:?}");
    let msgs = drain(&mut n);
    assert!(sends(&msgs, "Prepare"), "the campaign opened Phase 1");
    let higher = Ballot {
        round: own.round + 1,
        node: NodeId(2),
        step: 0,
    };
    n.step(prepare(2, higher));
    let msgs = drain(&mut n);
    assert_eq!(
        testimony_to(&msgs, 2, higher),
        Some(Ballot::zero()),
        "a ballot that only prepared is no win"
    );
}

/// A win writes the testimony in its own batch, before anything it sends,
/// and a restart reads it back: the restarted node never testifies below a
/// ballot it won, whatever its promise.
#[test]
fn a_win_writes_its_testimony_and_a_restart_reads_it_back() {
    let mut n = deployed_node(1, &[0, 1, 2], &[0, 1, 2], 1);
    let mut storage = MemStorage::from_node(&n);
    campaign(&mut n);
    let own = n.ballot();
    storage.apply(&drain_writes(&mut n));
    drain_match_requests(&mut n);
    let _ = n.on_match_reply(registered(
        0,
        own,
        &[(Ballot::zero(), cfg(&[0, 1, 2]))],
        Ballot::zero(),
    ));
    storage.apply(&drain_writes(&mut n));
    n.step(promise(0, own));
    assert!(n.is_leader(), "two of three elect");
    let writes = drain_writes(&mut n);
    assert!(
        writes.contains(&WriteOp::Phase2Opened(own)),
        "the win writes its testimony: {writes:?}"
    );
    storage.apply(&writes);
    assert_eq!(n.phase2_opened(), own);

    let mut back = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(
        back.phase2_opened(),
        own,
        "the boot reads the testimony back"
    );
    let higher = Ballot {
        round: own.round + 1,
        node: NodeId(2),
        step: 0,
    };
    back.step(prepare(2, higher));
    let msgs = drain(&mut back);
    assert_eq!(testimony_to(&msgs, 2, higher), Some(own));
}

/// A plain deployment never wins a matchmaker testimony: no write, and no
/// testimony on its promises.
#[test]
fn a_plain_win_writes_no_testimony() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    assert_eq!(nodes[0].phase2_opened(), Ballot::zero());
    let higher = Ballot {
        round: nodes[0].ballot().round + 1,
        node: NodeId(1),
        step: 0,
    };
    nodes[2].step(prepare(1, higher));
    let msgs = drain(&mut nodes[2]);
    assert_eq!(testimony_to(&msgs, 1, higher), None);
}

/// A campaign whose configuration names a node that a matchmaker quorum
/// holds retired can never register: the refusals name the highest
/// registration each matchmaker keeps, and the node stores it for its next
/// campaign, which opens above it. One refusal proves nothing, whatever it
/// names.
#[test]
fn a_refusal_naming_a_retired_node_stores_the_configuration_a_matchmaker_keeps() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    let _ = drain_match_requests(&mut n);
    let b = n.ballot();
    let kept = ballot(9, 1);
    let retired = |node: u64, members: &[u64]| MatchRefusal::Retired {
        node: NodeId(node),
        newest: Some((kept, cfg(members))),
    };
    // The negative space: none of these changes the store.
    let _ = n.on_match_reply(refused(0, b, retired(7, &[0, 1])));
    let _ = n.on_match_reply(refused(0, b, retired(2, &[0, 2])));
    let _ = n.on_match_reply(refused(0, b, retired(2, &[0, 9])));
    let _ = n.on_match_reply(refused(0, b, retired(2, &[0, 1])));
    assert_eq!(
        n.stored_config(),
        None,
        "one matchmaker's refusal proves nothing"
    );
    let _ = n.on_match_reply(refused(1, b, retired(2, &[0, 1])));
    assert_eq!(
        n.stored_config(),
        Some(&StoredConfig {
            bound: Bound::Heard(kept),
            config: cfg(&[0, 1]),
        }),
        "a matchmaker quorum refuses: the node stores the kept configuration"
    );
    // The next campaign registers it, above its registration.
    let _ = drain(&mut n);
    campaign(&mut n);
    assert!(n.ballot().round > kept.round, "the campaign opens above it");
    let requests = drain_match_requests(&mut n);
    assert_ne!(requests, Vec::new());
    assert!(
        requests.iter().all(|(_, r)| r.config == cfg(&[0, 1])),
        "the next campaign registers the kept configuration"
    );
}

/// A kept configuration that names the retired node is never stored, even
/// when the matchmakers that hold it retired make no quorum: here the
/// quorum refuses the campaign for two different nodes.
#[test]
fn a_refusal_never_stores_a_configuration_that_names_the_retired_node() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    let _ = drain_match_requests(&mut n);
    let b = n.ballot();
    let one = MatchRefusal::Retired {
        node: NodeId(1),
        newest: None,
    };
    let _ = n.on_match_reply(refused(1, b, one));
    let two = MatchRefusal::Retired {
        node: NodeId(2),
        newest: Some((ballot(9, 1), cfg(&[0, 2]))),
    };
    let _ = n.on_match_reply(refused(0, b, two));
    assert_eq!(
        n.stored_config(),
        None,
        "a configuration naming the retired node is no replacement"
    );
}

/// A kept configuration outside the pool is never stored, even when a
/// matchmaker quorum refuses the campaign: the node cannot reach a member
/// it does not know.
#[test]
fn a_refusal_never_stores_a_configuration_outside_the_pool() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    let _ = drain_match_requests(&mut n);
    let b = n.ballot();
    for mm in 0..2 {
        let refusal = MatchRefusal::Retired {
            node: NodeId(2),
            newest: Some((ballot(9, 1), cfg(&[0, 9]))),
        };
        let _ = n.on_match_reply(refused(mm, b, refusal));
    }
    assert_eq!(
        n.stored_config(),
        None,
        "a configuration outside the pool is no replacement"
    );
}

/// An owner's order that names a node a matchmaker quorum holds retired is
/// dead: the refusals replace it with the configuration the matchmakers
/// keep.
#[test]
fn a_refusal_naming_a_retired_node_replaces_an_order() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    let _ = n.order_configuration(&cfg(&[0, 2]));
    let _ = drain(&mut n);
    campaign(&mut n);
    let requests = drain_match_requests(&mut n);
    assert!(requests.iter().all(|(_, r)| r.config == cfg(&[0, 2])));
    let b = n.ballot();
    let kept = ballot(9, 1);
    for mm in 0..2 {
        let refusal = MatchRefusal::Retired {
            node: NodeId(2),
            newest: Some((kept, cfg(&[0, 1]))),
        };
        let _ = n.on_match_reply(refused(mm, b, refusal));
    }
    assert_eq!(
        n.stored_config(),
        Some(&StoredConfig {
            bound: Bound::Heard(kept),
            config: cfg(&[0, 1]),
        }),
        "the dead order is replaced"
    );
}

/// The rule of `301b57d:specs/tla/owner-config/` (`Stale = "refuse"`), on the
/// node's side: a node that stores nothing registers the bootstrap bound at
/// ballot zero. A matchmaker quorum refuses it as released, naming the
/// newest registration it keeps; the node stores that configuration, bound
/// to that registration, and its next campaign registers it, above it.
#[test]
fn a_released_belief_stores_the_configuration_a_matchmaker_keeps() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    let requests: Vec<_> = drain_match_requests(&mut n)
        .into_iter()
        .filter(|(_, r)| r.purpose.retire_watermark().is_none())
        .collect();
    assert_ne!(requests, Vec::new());
    assert!(
        requests
            .iter()
            .all(|(_, r)| r.bound == Bound::Heard(Ballot::zero())),
        "the bootstrap belief is bound at ballot zero"
    );
    let b = n.ballot();
    let kept = ballot(9, 2);
    let refusal = MatchRefusal::Released {
        watermark: ballot(8, 2),
        newest: Some((kept, cfg(&[0, 1]))),
    };
    assert_eq!(
        n.on_match_reply(refused(0, b, refusal.clone())),
        MatchStep::Ignored,
        "one refusal is one missing answer"
    );
    assert_eq!(
        n.stored_config(),
        Some(&StoredConfig {
            bound: Bound::Heard(kept),
            config: cfg(&[0, 1]),
        }),
        "the refusal teaches the kept configuration at once"
    );
    assert_eq!(
        n.on_match_reply(refused(1, b, refusal.clone())),
        MatchStep::Refused(refusal)
    );
    assert_eq!(n.role(), NodeRole::Follower);
    let (_, writes) = drain_with(&mut n, |ready| ready.writes().to_vec());
    assert!(
        writes.contains(&WriteOp::StoredConfig(StoredConfig {
            bound: Bound::Heard(kept),
            config: cfg(&[0, 1]),
        })),
        "the stored configuration is durable"
    );
    campaign(&mut n);
    assert!(
        n.ballot().round > kept.round,
        "the next campaign opens above the kept registration"
    );
    let requests = drain_match_requests(&mut n);
    assert_ne!(requests, Vec::new());
    for (_, request) in &requests {
        assert_eq!(request.config, cfg(&[0, 1]));
        assert_eq!(request.bound, Bound::Heard(kept));
    }
}

/// The feedback names the configuration of the next campaign: a refusal
/// stores the one in use, which leaves the node outside, while its belief
/// still names it. Rule 2 of `paros-controller` reads it.
#[test]
fn a_refused_campaign_reports_that_the_next_one_leaves_the_node_outside() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    assert!(n.feedback().next_member, "the bootstrap names node 0");
    campaign(&mut n);
    let b = n.ballot();
    let refusal = MatchRefusal::Released {
        watermark: ballot(8, 2),
        newest: Some((ballot(9, 2), cfg(&[1, 2]))),
    };
    for matchmaker in [0, 1] {
        let _ = n.on_match_reply(refused(matchmaker, b, refusal.clone()));
    }
    let feedback = n.feedback();
    assert!(
        feedback.acceptors.contains(feedback.id),
        "the belief still names node 0"
    );
    assert!(!feedback.next_member, "its next campaign does not");
    let _ = n.order_configuration(&cfg(&[0, 1]));
    assert!(n.feedback().next_member, "an order names it again");
}

/// An owner's order is bound to no ballot, and a released refusal never
/// replaces it; neither does a configuration outside the pool replace a
/// belief.
#[test]
fn an_order_and_the_pool_bound_what_a_refusal_stores() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    assert_eq!(n.campaign_bound(), Bound::Heard(Ballot::zero()));
    n.store_released(ballot(9, 2), cfg(&[0, 1, 7]));
    assert_eq!(n.stored_config(), None, "a configuration outside the pool");
    let _ = n.order_configuration(&cfg(&[0, 1]));
    assert_eq!(n.campaign_bound(), Bound::Order);
    n.store_released(ballot(9, 2), cfg(&[1, 2]));
    assert_eq!(
        n.stored_config(),
        Some(&StoredConfig {
            bound: Bound::Order,
            config: cfg(&[0, 1]),
        }),
        "an order stays"
    );
}

/// A released refusal from a matchmaker that keeps no registration names
/// nothing to store: the belief stays, and the next campaign still opens
/// above the floor.
#[test]
fn a_released_refusal_with_no_kept_registration_stores_nothing() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    campaign(&mut n);
    drain_match_requests(&mut n);
    let b = n.ballot();
    let refusal = MatchRefusal::Released {
        watermark: ballot(8, 2),
        newest: None,
    };
    let _ = n.on_match_reply(refused(0, b, refusal.clone()));
    assert_eq!(
        n.on_match_reply(refused(1, b, refusal.clone())),
        MatchStep::Refused(refusal)
    );
    assert_eq!(n.campaign_bound(), Bound::Heard(Ballot::zero()));
    campaign(&mut n);
    assert!(
        n.ballot().round > 8,
        "the next campaign opens above the floor"
    );
}

/// An owner's order is exempt for the first campaign that registers it,
/// and bound to that campaign's ballot from then on; another configuration
/// leaves it as it is.
#[test]
fn an_order_is_bound_to_the_first_campaign_that_registers_it() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 3);
    let _ = n.order_configuration(&cfg(&[0, 1]));
    drain_with(&mut n, |_| ());
    assert_eq!(n.campaign_bound(), Bound::Order);
    n.bind_order(&cfg(&[1, 2]));
    assert_eq!(n.campaign_bound(), Bound::Order, "another configuration");
    n.bind_order(&cfg(&[0, 1]));
    let bound = Bound::Heard(n.ballot());
    assert_eq!(n.campaign_bound(), bound);
    let (_, writes) = drain_with(&mut n, |ready| ready.writes().to_vec());
    assert!(writes.contains(&WriteOp::StoredConfig(StoredConfig {
        bound,
        config: cfg(&[0, 1]),
    })));
}

/// #858 for a campaign: a node that heard a configuration naming it
/// campaigns on the generation it booted with, and every matchmaker of
/// that generation is gone for good (a spare a move booked after the set
/// moved off its birth machines). The campaign's re-ask on an election
/// timeout asks the pool outside the believed set too, and a later
/// generation's `Generation` refusal abandons the campaign and moves the
/// belief; nothing else an outsider says counts.
#[test]
fn a_campaign_whose_set_is_gone_learns_the_set_in_force_from_the_pool() {
    let mut storage = MemStorage::for_node(3, &[3, 4, 5]);
    storage.config.nodes = (0..6).map(NodeId).collect();
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    storage.config.matchmaker_pool = (0..6).map(MatchmakerId).collect();
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    campaign(&mut n);
    assert_eq!(n.role(), NodeRole::Candidate);
    let tag = n
        .matchmaking_role()
        .map(crate::matchmaking::Matchmaking::ballot)
        .expect("a campaign is open");
    let first = drain_match_requests(&mut n);
    assert!(
        !first.is_empty() && first.iter().all(|(m, _)| m.0 < 3),
        "the first registration goes to the believed set only"
    );
    // Nobody of {0, 1, 2} answers: the election timeout re-asks the pool.
    fire_election(&mut n);
    assert_eq!(n.ballot(), tag, "the re-ask keeps the campaign's ballot");
    let asked: Vec<u64> = drain_match_requests(&mut n)
        .iter()
        .map(|(m, _)| m.0)
        .collect();
    assert!(asked.contains(&4), "the re-ask reaches the pool");
    let later = crate::membership::MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(3), MatchmakerId(4), MatchmakerId(5)],
    );
    let outside = |outcome: MatchOutcome| match_reply(4, 3, tag, outcome);
    // The negative space: a refusal that names no later set is ignored,
    // and the campaign stays open.
    assert_eq!(
        n.on_match_reply(outside(MatchOutcome::Refused(MatchRefusal::Inactive))),
        MatchStep::Ignored
    );
    assert_eq!(n.role(), NodeRole::Candidate, "the campaign stays open");
    // A later generation's refusal moves the belief.
    let refusal = MatchRefusal::Generation {
        current: later.clone(),
    };
    assert_eq!(
        n.on_match_reply(outside(MatchOutcome::Refused(refusal))),
        MatchStep::Superseded { set: later.clone() }
    );
    assert_eq!(n.matchmaker_set(), Some(&later));
    assert_eq!(n.role(), NodeRole::Follower, "the campaign is abandoned");
    assert!(n.matchmaking_role().is_none());
}
