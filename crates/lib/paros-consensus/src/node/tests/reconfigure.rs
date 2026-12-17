//! Online reconfiguration (#122), pinned at the mechanism: the refusals, the
//! round change, the cross-configuration Phase 1 that follows, Phase 2 under
//! the new configuration only, and the removed leader's resignation.

use super::*;
use crate::matchmaker::{MatchPurpose, RegistrationKind};

fn accept_targets(msgs: &[(NodeId, Message)]) -> Vec<NodeId> {
    let mut targets = sent_to(msgs, "Accept");
    targets.sort_unstable();
    targets.dedup();
    targets
}

/// A three-node matchmaker deployment over a five-node pool with one
/// registry, node 0 elected leader through a real matchmaking round.
pub(super) fn deployed_cluster() -> ([ColocatedNode; 5], Vec<Matchmaker>) {
    deployed_cluster_with(1)
}

/// [`deployed_cluster`] with `matchmakers` matchmakers in the set.
fn deployed_cluster_with(matchmakers: u64) -> ([ColocatedNode; 5], Vec<Matchmaker>) {
    let pool = [0, 1, 2, 3, 4];
    let mut nodes = [
        deployed_node(0, &[0, 1, 2], &pool, matchmakers),
        deployed_node(1, &[0, 1, 2], &pool, matchmakers),
        deployed_node(2, &[0, 1, 2], &pool, matchmakers),
        deployed_node(3, &[0, 1, 2], &pool, matchmakers),
        deployed_node(4, &[0, 1, 2], &pool, matchmakers),
    ];
    let mut mms = registries(matchmakers);
    campaign(&mut nodes[0]);
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(&mut nodes, 0);
    assert!(nodes[0].is_leader());
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    nodes[0].tick();
    pump(&mut nodes, 0);
    (nodes, mms)
}

/// Plain Multi-Paxos refuses every reconfiguration; a matchmaker deployment
/// refuses the no-op, the unknown member, and the non-leader.
#[test]
fn reconfiguration_is_refused_where_it_cannot_run() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    assert_eq!(
        nodes[0].reconfigure(&cfg(&[0, 1])),
        ReconfigureResult::Refused(ReconfigureRefusal::NoMatchmakers)
    );
    assert!(nodes[0].is_leader(), "a refusal changes nothing");

    let (mut nodes, _) = deployed_cluster();
    assert_eq!(
        nodes[1].reconfigure(&cfg(&[0, 1])),
        ReconfigureResult::NotLeader(Some(NodeId(0)))
    );
    assert_eq!(
        nodes[0].reconfigure(&cfg(&[0, 1, 2])),
        ReconfigureResult::Refused(ReconfigureRefusal::Unchanged)
    );
    assert_eq!(
        nodes[0].reconfigure(&cfg(&[0, 1, 9])),
        ReconfigureResult::Refused(ReconfigureRefusal::UnknownMember)
    );
    assert!(nodes[0].is_leader());
}

/// The full flow of a move (MMP §4.4): the leader registers `(b + 1,
/// C_new)` while it keeps proposing at `b` on `C_old`; once a matchmaker
/// quorum registered it, it leads at `b + 1` under `C_new` with no Phase 1,
/// proposes each open round of `b` again there, and a joining node votes.
#[test]
fn a_reconfiguration_moves_the_leadership_to_a_fresh_ballot_and_configuration() {
    let (mut nodes, mut mms) = deployed_cluster();
    let old_ballot = nodes[0].ballot();
    let _ = nodes[0].propose_entry(entry(1, 1, 1));
    pump(&mut nodes, 0);
    assert_eq!(nodes[0].hard_state().chosen_index, Some(Slot(0)));

    // Grow: {0,1,2} -> {0,1,2,3,4}.
    let new = cfg(&[0, 1, 2, 3, 4]);
    let started = nodes[0].reconfigure(&new);
    let ReconfigureResult::Started(b) = started else {
        panic!("{started:?}");
    };
    assert_eq!(b, old_ballot.next_step(), "a move takes the next step");
    assert!(nodes[0].is_leader(), "a move keeps the leadership");
    assert_eq!(nodes[0].ballot(), old_ballot);
    assert!(nodes[0].matchmaking_pending());
    let requests = drain_match_requests(&mut nodes[0]);
    // No stall: the leader proposes at `b` on `C_old` during the move. The
    // accepts stay in flight, so the round is still open at the switch.
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 2, 2)),
        ProposeResult::Accepted(_)
    ));
    let in_flight = drain(&mut nodes[0]);
    assert_eq!(accept_targets(&in_flight), vec![NodeId(1), NodeId(2)]);
    let replies = matchmake(&mut mms, requests);
    let step = nodes[0].on_match_reply(replies[0].clone());
    let MatchStep::Completed { prior, .. } = step else {
        panic!("{step:?}");
    };
    assert_eq!(
        prior,
        vec![cfg(&[0, 1, 2])],
        "H_b' is the old configuration"
    );
    // The switch: the open round of `b` is proposed again at `b + 1` to
    // every member of `C_new`, and the only `Prepare`s are the fence Phase 1
    // of `C_old`, for the quorum reads.
    assert!(nodes[0].is_leader());
    assert_eq!(nodes[0].ballot(), b);
    assert_eq!(*nodes[0].acceptors(), new);
    assert_eq!(nodes[0].acceptors_since(), b);
    let q = drain(&mut nodes[0]);
    let prepared: Vec<NodeId> = q
        .iter()
        .filter(|(_, m)| matches!(m, Message::Prepare { .. }))
        .map(|(to, _)| *to)
        .collect();
    assert_eq!(prepared, vec![NodeId(1), NodeId(2)], "the fence asks C_old");
    assert_eq!(
        accept_targets(&q),
        vec![NodeId(1), NodeId(2), NodeId(3), NodeId(4)]
    );
    // The accepts of `b + 1` land first: a quorum of `C_new` votes, but the
    // decision waits for the fence (the decision hold).
    let (fence_q, accepts): (Vec<_>, Vec<_>) = q
        .into_iter()
        .partition(|(_, m)| matches!(m, Message::Prepare { .. }));
    deliver_all(&mut nodes, accepts);
    pump(&mut nodes, 0);
    assert_eq!(
        nodes[0].hard_state().chosen_index,
        Some(Slot(0)),
        "the decision waits for the fence"
    );
    // The late accepts of `b` are refused (their acceptors promised `b +
    // 1`); the fence's promises of `C_old` end the hold.
    deliver_all(&mut nodes, in_flight);
    deliver_all(&mut nodes, fence_q);
    pump(&mut nodes, 0);
    assert_eq!(nodes[0].hard_state().chosen_index, Some(Slot(1)));
    assert!(
        nodes[3].acceptor().records().contains_key(&Slot(1)),
        "a joining node accepted"
    );
    // Phase 2 under C_new goes on at `b + 1`.
    let _ = nodes[0].propose_entry(entry(1, 3, 3));
    let q = drain(&mut nodes[0]);
    assert_eq!(
        accept_targets(&q),
        vec![NodeId(1), NodeId(2), NodeId(3), NodeId(4)]
    );
    deliver_all(&mut nodes, q);
    pump(&mut nodes, 0);
    assert_eq!(nodes[0].hard_state().chosen_index, Some(Slot(2)));
    // A leader mid-change is refused a second change; once done, the no-op
    // is refused as unchanged.
    assert_eq!(
        nodes[0].reconfigure(&new),
        ReconfigureResult::Refused(ReconfigureRefusal::Unchanged)
    );
}

/// While the GC of a reconfiguration is not effective, the old
/// configuration is still in force: the next campaign needs a Phase-1 seal
/// of it too. Only a member of the current configuration credits a window,
/// so the members that both configurations share prove the old one. A
/// window that only a new member acked proves nothing for it, and a second
/// reconfiguration is refused until a shared member acks.
#[test]
fn a_second_reconfiguration_needs_a_proof_for_the_configuration_still_in_force() {
    let (mut nodes, mut mms) = deployed_cluster();
    close_window(&mut nodes, 0);
    let new = cfg(&[0, 1, 3]);
    assert!(matches!(
        nodes[0].reconfigure(&new),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(&mut nodes, 0);
    assert!(nodes[0].is_leader());
    assert_eq!(*nodes[0].acceptors(), new);
    let (prior, _) = nodes[0].configs_in_force().expect("a leader");
    assert_eq!(prior, vec![&cfg(&[0, 1, 2])], "the GC is not effective");
    // A window that the new member 3 acks: {0, 3} is a majority of
    // {0, 1, 3}, not of {0, 1, 2}.
    close_window_alone(&mut nodes[0], &[3]);
    let next = cfg(&[0, 1, 4]);
    assert_eq!(
        nodes[0].reconfigure(&next),
        ReconfigureResult::Refused(ReconfigureRefusal::Unproven)
    );
    // The shared member 1 acks the open window: {0, 1} is a majority of
    // both.
    nodes[0].step(Message::HeartbeatAck {
        from: NodeId(1),
        ballot: nodes[0].ballot(),
        chosen: None,
        watermark: None,
        chosen_watermark: Slot(0),
    });
    drain(&mut nodes[0]);
    let result = nodes[0].reconfigure(&next);
    assert!(
        matches!(result, ReconfigureResult::Started(_)),
        "{result:?}"
    );
}

/// A reconfiguration that matchmakers refuse as naming a retired node
/// (#1002 (retire fence gaps)) counts each such refusal as no answer
/// (#1677 (wait for f + 1 `MatchB`)). Once the others cannot make a quorum,
/// it is abandoned: the leader steps down with the belief it led under, and
/// its next campaign registers that belief, not the refused configuration.
#[test]
fn a_reconfiguration_refused_by_a_quorum_as_naming_a_retired_node_is_abandoned() {
    let (mut nodes, _) = deployed_cluster_with(3);
    let old = cfg(&[0, 1, 2]);
    let new = cfg(&[0, 1, 2, 3]);
    let ReconfigureResult::Started(b) = nodes[0].reconfigure(&new) else {
        panic!("the reconfiguration starts");
    };
    let requests = drain_match_requests(&mut nodes[0]);
    assert!(
        !requests.is_empty(),
        "the reconfiguration sends match requests"
    );
    let set = nodes[0].matchmaker_set().cloned().expect("a set");
    let refuse = |node: &mut ColocatedNode, mm: u64| {
        node.on_match_reply(MatchReply {
            generation: set.generation,
            ..match_reply(
                mm,
                0,
                b,
                MatchOutcome::Refused(MatchRefusal::Retired {
                    node: NodeId(3),
                    newest: None,
                }),
            )
        })
    };
    // One refusal of three: the other two can still make a quorum.
    let step = refuse(&mut nodes[0], 0);
    assert!(matches!(step, MatchStep::Ignored), "{step:?}");
    assert!(nodes[0].matchmaking_pending(), "a minority does not end it");
    // The same matchmaker again changes nothing.
    let step = refuse(&mut nodes[0], 0);
    assert!(matches!(step, MatchStep::Ignored), "{step:?}");
    assert!(nodes[0].matchmaking_pending());
    // A second: no quorum is left, so the campaign is abandoned.
    let step = refuse(&mut nodes[0], 1);
    assert!(
        matches!(step, MatchStep::Refused(MatchRefusal::Retired { .. })),
        "{step:?}"
    );
    assert_eq!(nodes[0].role(), NodeRole::Follower);
    assert!(!nodes[0].matchmaking_pending());
    assert_eq!(*nodes[0].acceptors(), old, "the belief it led under stays");
    // The next campaign registers the belief, as a belief.
    fire_election(&mut nodes[0]);
    let requests = drain_match_requests(&mut nodes[0]);
    assert!(!requests.is_empty(), "the node campaigns again");
    assert!(
        requests.iter().all(|(_, q)| q.config == old
            && q.purpose == MatchPurpose::Register(RegistrationKind::Belief))
    );
}

/// A node whose own campaign a matchmaker refuses as naming this very node
/// retired does not come back: a retirement is final, and a removed node id
/// is never booked again (`specs/tla/retire-fence`, `Rebook = FALSE`). The
/// refusal counts as no answer, and the node writes and asks nothing new.
#[test]
fn a_node_refused_as_retired_itself_asks_nothing_new() {
    let (mut nodes, _) = deployed_cluster_with(3);
    let new = cfg(&[0, 1, 2, 3]);
    let ReconfigureResult::Started(b) = nodes[0].reconfigure(&new) else {
        panic!("the reconfiguration starts");
    };
    let _ = drain_match_requests(&mut nodes[0]);
    let set = nodes[0].matchmaker_set().cloned().expect("a set");
    let step = nodes[0].on_match_reply(MatchReply {
        generation: set.generation,
        ..match_reply(
            0,
            0,
            b,
            MatchOutcome::Refused(MatchRefusal::Retired {
                node: NodeId(0),
                newest: None,
            }),
        )
    });
    assert!(matches!(step, MatchStep::Ignored), "{step:?}");
    assert!(nodes[0].matchmaking_pending(), "the campaign stays open");
    let ready = nodes[0].ready();
    let writes = ready.writes().len();
    let requests = ready.match_requests().len();
    ready.advance();
    assert_eq!(writes, 0, "a refusal writes nothing");
    assert_eq!(requests, 0, "a refusal asks nothing new");
}

/// A matchmaker that refused a reconfiguration as naming a retired node
/// and registers it later (its page lands after its refusal) no longer
/// counts as refusing.
#[test]
fn a_refusal_ends_when_the_matchmaker_registers() {
    use crate::matchmaking::{MatchFold, Matchmaking, RegisteredPage};
    use crate::membership::MatchmakerSet;
    let set = MatchmakerSet::new(
        MatchmakerGeneration(0),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    let mut m = Matchmaking::new(
        ballot(9, 0),
        cfg(&[0, 1, 2, 3]),
        RegistrationKind::Reconfiguration,
    );
    m.refuse(MatchmakerId(0));
    m.refuse(MatchmakerId(1));
    assert!(
        !m.quorum_reachable(&set),
        "two refusals of three leave no quorum"
    );
    let page = RegisteredPage {
        from_ballot: Ballot::zero(),
        history: std::collections::BTreeMap::new(),
        next_from_ballot: None,
        gc_watermark: Ballot::zero(),
    };
    assert_eq!(m.fold(MatchmakerId(1), page), MatchFold::Registered);
    m.assert_invariants();
    assert!(m.quorum_reachable(&set), "the registration ended a refusal");
}

/// A matchmaker that registered the campaign cannot also refuse it: its
/// late refusal is ignored, and only the refusals of the others count.
#[test]
fn a_refusal_after_a_registration_is_ignored() {
    use crate::matchmaking::{MatchFold, Matchmaking, RegisteredPage};
    use crate::membership::MatchmakerSet;
    let set = MatchmakerSet::new(
        MatchmakerGeneration(0),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    let mut m = Matchmaking::new(
        ballot(9, 0),
        cfg(&[0, 1, 2, 3]),
        RegistrationKind::Reconfiguration,
    );
    let page = RegisteredPage {
        from_ballot: Ballot::zero(),
        history: std::collections::BTreeMap::new(),
        next_from_ballot: None,
        gc_watermark: Ballot::zero(),
    };
    assert_eq!(m.fold(MatchmakerId(0), page), MatchFold::Registered);
    m.refuse(MatchmakerId(0));
    m.refuse(MatchmakerId(1));
    m.assert_invariants();
    assert!(
        m.quorum_reachable(&set),
        "the registered matchmaker and the silent one still make a quorum"
    );
    m.refuse(MatchmakerId(2));
    assert!(
        !m.quorum_reachable(&set),
        "the refusals of the two others leave no quorum"
    );
}

/// Shrink away from the leader: it drives the change, casts no vote of its
/// own under `C_new`, contacts only `C_new` for accepts, and resigns once its
/// inherited work is decided — then the members campaign first.
#[test]
fn a_leader_removed_by_its_own_reconfiguration_resigns_once_settled() {
    let (mut nodes, mut mms) = deployed_cluster();
    let new = cfg(&[1, 2, 3]);
    assert!(matches!(
        nodes[0].reconfigure(&new),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(&mut nodes, 0);
    assert!(nodes[0].is_leader());
    assert!(!nodes[0].is_acceptor());
    let _ = nodes[0].propose_entry(entry(1, 1, 1));
    let q = drain(&mut nodes[0]);
    assert_eq!(accept_targets(&q), vec![NodeId(1), NodeId(2), NodeId(3)]);
    // The removed leader recorded the round in its own log — the allocator
    // is durable by construction — but the record is a stray copy under
    // `C_new`, not a vote: it is a proposer and learner, not an acceptor.
    assert!(nodes[0].acceptor().records().contains_key(&Slot(0)));
    assert!(
        nodes[0].proposer().rounds().by_slot()[&Slot(0)]
            .accepted_by()
            .expect("colocated")
            .is_empty(),
        "a removed leader's own record is not a vote under C_new"
    );
    deliver_all(&mut nodes, q);
    assert_eq!(nodes[0].hard_state().chosen_index, Some(Slot(0)));
    // Settled: the next tick resigns.
    nodes[0].tick();
    assert_eq!(nodes[0].role(), NodeRole::Follower);
    assert_eq!(nodes[0].counters().membership.step_downs, 1);
    // ...and the members campaign first: one election timeout opens no
    // campaign of the non-member, which waits two (`election_window`).
    fire_election(&mut nodes[0]);
    assert_eq!(nodes[0].role(), NodeRole::Follower);
    assert_eq!(
        *nodes[1].acceptors(),
        new,
        "members learned C_new from the fence Prepare"
    );
    campaign(&mut nodes[1]);
    assert_eq!(nodes[1].role(), NodeRole::Candidate);
    assert!(
        drain_match_requests(&mut nodes[1])
            .iter()
            .all(|(_, r)| r.config == new)
    );
}

/// A leader that reconfigures is a candidate until the new ballot wins, so a
/// second request meanwhile is refused as not a leader.
#[test]
fn a_reconfiguring_leader_refuses_a_second_reconfiguration() {
    let (mut nodes, mut mms) = deployed_cluster();
    // Reconfigure once, and ask again mid-move: the leader still leads,
    // and refuses a second move until the first ends.
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[0, 1, 2, 3])),
        ReconfigureResult::Started(_)
    ));
    assert_eq!(
        nodes[0].reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Refused(ReconfigureRefusal::Moving)
    );
    assert!(nodes[0].is_leader());
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(&mut nodes, 0);
    assert!(nodes[0].is_leader());
    assert_eq!(*nodes[0].acceptors(), cfg(&[0, 1, 2, 3]));
}

/// A configuration `new` produced is always well formed: `AcceptorConfig`'s
/// fields are private and `new` — which asserts it — is the only constructor,
/// so a malformed one cannot be *built* and `reconfigure` needs no refusal
/// for it.
#[test]
fn a_constructed_configuration_is_well_formed() {
    assert!(cfg(&[0, 1, 3]).is_well_formed());
    assert!(cfg(&[0, 1]).is_well_formed());
    assert!(cfg(&[2, 0, 1, 1]).is_well_formed());
}

/// A node that restarts on a checked retire mark campaigns never, whatever
/// configuration it stores: a retirement is final, and any node of the pool
/// may campaign (#1777 (campaign with the stored configuration)), so the
/// retired node is held back by its mark. A retirement check asked of it is
/// no panic.
#[test]
fn a_retired_node_never_campaigns() {
    use crate::contract::write::RetireMark;
    let (mut nodes, _) = deployed_cluster_with(3);
    // Node 1 restarts on a disk whose retirement every matchmaker took.
    let mut disk = MemStorage::from_node(&nodes[1]);
    disk.retire_mark = RetireMark { checked: true };
    let mut n = ColocatedNode::new(&disk, Limits::DEFAULT);
    assert_eq!(
        n.belief_source(),
        BeliefSource::Heard,
        "the stored configuration is the belief"
    );
    // The leader's beat teaches the belief again.
    nodes[0].tick();
    let beats = drain(&mut nodes[0]);
    for (to, msg) in beats {
        if to == NodeId(1) {
            n.step(msg);
        }
    }
    let _ = drain(&mut n);
    // The leader is gone: node 1 opens nothing, at the timeout or when the
    // driver asks.
    fire_election(&mut n);
    n.campaign();
    assert_eq!(n.role(), NodeRole::Follower);
    assert!(
        drain_match_requests(&mut n).is_empty(),
        "nothing is asked yet"
    );
    let _ = n.check_retirement(ballot(1, 0));
    assert_eq!(n.retire_mark(), RetireMark { checked: true });
    let ready = n.ready();
    let writes = ready.writes().len();
    ready.advance();
    assert_eq!(writes, 0, "a retired node writes nothing");
}

/// Node 0 leads `deployed_cluster`, then learns slot 40 chosen at a ballot
/// above its own through a `Commit`: it still leads, with its promise past
/// its ballot, until a deposing message arrives.
fn passed_leader() -> ([ColocatedNode; 5], Ballot) {
    let (mut nodes, _) = deployed_cluster();
    let mine = nodes[0].ballot();
    nodes[0].step(commit(1, ballot(mine.round + 5, 1), 40, ucmd(1, 1, 9)));
    nodes[0].ready().advance();
    assert!(nodes[0].is_leader(), "a Commit does not depose the leader");
    assert!(nodes[0].hard_state().max_promised_ballot > mine);
    assert_eq!(nodes[0].ballot(), mine);
    (nodes, mine)
}

/// The leader simply advances (MMP §4.3): a leader whose promise a later
/// ballot passed still reconfigures, at a ballot above that promise.
#[test]
fn a_leader_whose_promise_was_passed_advances_above_it() {
    let (mut nodes, _) = passed_leader();
    let passed = nodes[0].hard_state().max_promised_ballot;
    let ReconfigureResult::Started(fresh) = nodes[0].reconfigure(&cfg(&[0, 1])) else {
        panic!("a passed leader still advances");
    };
    assert!(fresh > passed, "the fresh ballot is above the promise");
}

/// On a full grid of 2 x 2 a `CheckQuorum` window holds on one column, a
/// Phase-2 quorum, but a Phase-1 quorum needs a whole row, and a seal of
/// the grid, which the next campaign asks of it, also needs a member of
/// each row. A leader whose proof is one column, or one row,
/// refuses a reconfiguration.
#[test]
fn a_window_held_by_one_column_or_one_row_of_a_grid_proves_nothing() {
    let pool: Vec<NodeId> = (0..5).map(NodeId).collect();
    let mut storage = MemStorage::for_node(0, &[0, 1, 2, 3]);
    storage.config.nodes.clone_from(&pool);
    storage.config.matchmakers = vec![MatchmakerId(0)];
    storage.config.quorum_system = crate::membership::QuorumSystem::grid(2, 2);
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    let mut mms = registries(1);
    campaign(&mut n);
    let requests = drain_match_requests(&mut n);
    for reply in matchmake(&mut mms, requests) {
        n.on_match_reply(reply);
    }
    drain(&mut n);
    assert!(n.is_leader(), "the first campaign bypasses Phase 1");
    let grid = |members: &[u64]| {
        AcceptorConfig::new(
            members.iter().copied().map(NodeId).collect(),
            crate::membership::QuorumSystem::grid(2, 2),
        )
    };
    let next = grid(&[0, 1, 2, 4]);
    assert_eq!(
        n.reconfigure(&next),
        ReconfigureResult::Refused(ReconfigureRefusal::Unproven),
        "a bypassed election proves nothing"
    );
    // Column 0 is {0, 2}: its acks hold the window, a Phase-2 quorum.
    close_window_alone(&mut n, &[2]);
    assert_eq!(
        n.reconfigure(&next),
        ReconfigureResult::Refused(ReconfigureRefusal::Unproven),
        "one column is no Phase-1 quorum of the grid"
    );
    // Row 0 is {0, 1}: a whole row, a Phase-1 quorum, but no
    // seal. The next campaign asks the grid of today for a seal, since it is
    // a prior configuration there, so these acks of the open window prove
    // nothing.
    n.step(Message::HeartbeatAck {
        from: NodeId(1),
        ballot: n.ballot(),
        chosen: None,
        watermark: None,
        chosen_watermark: Slot(0),
    });
    drain(&mut n);
    assert_eq!(
        n.reconfigure(&next),
        ReconfigureResult::Refused(ReconfigureRefusal::Unproven),
        "one row is no seal of a full-column grid"
    );
    close_window_alone(&mut n, &[1, 2]);
    assert!(matches!(
        n.reconfigure(&next),
        ReconfigureResult::Started(_)
    ));
}

/// A later ballot passes the promise of a moving leader (a `Commit` carries
/// it): its acceptor may not promise the next step, so the move ends the
/// leadership at once, as a slot chosen above a candidate's ballot ends
/// its campaign. The matchmakers' late answers switch nothing.
#[test]
fn a_passed_promise_ends_a_move() {
    let (mut nodes, mut mms) = deployed_cluster();
    let b = nodes[0].ballot();
    assert_eq!(
        nodes[0].reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Started(b.next_step())
    );
    let requests = drain_match_requests(&mut nodes[0]);
    nodes[0].step(commit(1, ballot(b.round + 5, 1), 40, ucmd(1, 1, 9)));
    nodes[0].ready().advance();
    assert_eq!(nodes[0].role(), NodeRole::Follower, "the move ends");
    assert!(nodes[0].matchmaking_role().is_none(), "no move stays open");
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    assert_eq!(nodes[0].role(), NodeRole::Follower);
    assert_eq!(*nodes[0].acceptors(), cfg(&[0, 1, 2]), "no switch");
}

/// A leader whose fence Phase 1 is open is not settled, so a second
/// reconfiguration does not move by the next step until the fence is
/// covered (the chained bypass waits for the fence, `ChainRule` of
/// `specs/tla/zero-stall/`).
#[test]
fn a_second_move_waits_for_the_fence_of_the_first() {
    let (mut nodes, mut mms) = deployed_cluster();
    let b = nodes[0].ballot();
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    // The fence `Prepare`s to nodes 1 and 2 stay in flight.
    let fence = drain(&mut nodes[0]);
    assert!(nodes[0].is_leader());
    assert_eq!(nodes[0].ballot(), b.next_step());
    assert!(nodes[0].proposer().fence().is_some());
    assert!(!nodes[0].may_bypass_phase1(), "the fence is open");
    deliver_all(&mut nodes, fence);
    pump(&mut nodes, 0);
    assert!(nodes[0].proposer().fence().is_none());
    assert!(nodes[0].may_bypass_phase1(), "the fence is covered");
}

/// A leader whose log lost a round it allocated (neither chosen nor open)
/// does not move: the switch would fill that slot with a `Noop`, and the
/// slot may hold a value chosen at its ballot. It campaigns instead, and a
/// full Phase 1 reports the slot.
#[test]
fn a_leader_with_a_dropped_round_campaigns_instead_of_moving() {
    let (mut nodes, _mms) = deployed_cluster();
    let b = nodes[0].ballot();
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 1, 1)),
        ProposeResult::Accepted(_)
    ));
    let slot = Slot(nodes[0].proposer.next_slot().0 - 1);
    drain(&mut nodes[0]);
    assert!(nodes[0].allocated_slots_held());
    nodes[0].proposer.rounds_mut().close(slot);
    assert!(
        !nodes[0].allocated_slots_held(),
        "slot {slot} is neither chosen nor open"
    );
    let ReconfigureResult::Started(to) = nodes[0].reconfigure(&cfg(&[0, 1, 3])) else {
        panic!("a matchmaker leader starts a reconfiguration");
    };
    assert_ne!(to, b.next_step(), "no move over a dropped round");
    assert!(to.round > b.round, "a fresh campaign");
}

/// A leader whose acceptor floor rose above its chosen prefix (in a run, a
/// floor point: `f + 1` learners hold the slots, the raise dropped their
/// rounds) still holds every slot it allocated from the floor up, and
/// moves. The test raises the floor by hand: the state of the leader is
/// built, not reached through reports.
#[test]
fn a_leader_with_an_acceptor_floor_above_its_prefix_still_moves() {
    let (mut nodes, _mms) = deployed_cluster();
    let b = nodes[0].ballot();
    for seq in 1..=2u8 {
        assert!(matches!(
            nodes[0].propose_entry(entry(1, u64::from(seq), seq)),
            ProposeResult::Accepted(_)
        ));
    }
    drain(&mut nodes[0]);
    let point = nodes[0].proposer.next_slot();
    assert!(
        point > nodes[0].first_unchosen(),
        "the rounds are open here"
    );
    nodes[0].raise_acceptor_floor(point);
    drain(&mut nodes[0]);
    assert!(nodes[0].allocated_slots_held());
    let ReconfigureResult::Started(to) = nodes[0].reconfigure(&cfg(&[0, 1, 3])) else {
        panic!("a matchmaker leader starts a reconfiguration");
    };
    assert_eq!(to, b.next_step(), "the leader moves");
}

/// A round a leader opens under an open fence runs colocated, even on a
/// configuration with proxies: a proxy decides on its own tally and would
/// pass the decision hold. Once the fence is covered, rounds go to the
/// proxies again.
#[test]
fn a_round_under_an_open_fence_runs_colocated() {
    let (mut nodes, mut mms) = deployed_cluster();
    let next = cfg(&[0, 1, 3]).with_counts(2, 0);
    assert!(matches!(
        nodes[0].reconfigure(&next),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let fence = drain(&mut nodes[0]);
    assert!(nodes[0].proposer().fence().is_some());
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 1, 1)),
        ProposeResult::Accepted(_)
    ));
    assert!(
        nodes[0].delegated_rounds().is_empty(),
        "a round under an open fence is not delegated"
    );
    deliver_all(&mut nodes, fence);
    pump(&mut nodes, 0);
    assert!(nodes[0].proposer().fence().is_none());
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 2, 2)),
        ProposeResult::Accepted(_)
    ));
    assert!(
        !nodes[0].delegated_rounds().is_empty(),
        "a round after the fence goes to a proxy"
    );
}

/// A move whose fence Phase 1 stays open for an election timeout ends the
/// leadership: an old configuration does not answer, and a fresh campaign
/// covers it with a full Phase 1.
#[test]
fn a_move_open_for_an_election_timeout_ends_the_leadership() {
    let (mut nodes, mut mms) = deployed_cluster();
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    drain(&mut nodes[0]);
    nodes[0].set_election_timeout(3);
    for _ in 0..2 {
        nodes[0].tick();
        let q = drain(&mut nodes[0]);
        assert!(nodes[0].is_leader());
        assert!(
            q.iter().any(|(_, m)| matches!(m, Message::Prepare { .. })),
            "the fence asks again on each tick"
        );
    }
    nodes[0].tick();
    assert_eq!(nodes[0].role(), NodeRole::Follower);
    assert!(nodes[0].proposer().fence().is_none());
}

/// A log that stalls before a move and stays stalled under its fence: the
/// recovery of the stalled log opens a new round while the batch still holds
/// the fence's Prepares of the step. The campaign sends no Prepare of its
/// own ballot before its matchmaker quorum, and it ends the fence.
#[test]
fn a_stalled_move_recovers_by_a_new_round() {
    let (mut nodes, mut mms) = deployed_cluster();
    let before = nodes[0].ballot();
    nodes[0].set_election_timeout(3);
    // The accepts of slot 1 are lost: the log stalls from this tick.
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 1, 1)),
        ProposeResult::Accepted(_)
    ));
    drain(&mut nodes[0]);
    nodes[0].tick();
    drain(&mut nodes[0]);
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    drain(&mut nodes[0]);
    assert!(nodes[0].proposer().fence().is_some());
    for _ in 0..2 {
        nodes[0].tick();
        drain(&mut nodes[0]);
    }
    assert_eq!(
        nodes[0].role(),
        NodeRole::Candidate,
        "the recovery campaigns"
    );
    assert!(nodes[0].ballot() > before.next_step());
    assert!(nodes[0].proposer().fence().is_none());
}
