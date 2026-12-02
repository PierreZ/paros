//! The `Roll` (§4.7 of `docs/architecture/04-7-segments.md`), pinned at the
//! node: the refusals of `roll`, the cut that every node folds at the same
//! slot, and a second roll pipelined above the first (no pause).

use super::reconfigure::deployed_cluster;
use super::*;
use crate::contract::limits::Limits;
use crate::journal::{Command, Keepers, Outcome, ReplicaSet, Roll, Segment, SegmentId};
use crate::node::{RollRefusal, RollResult};

/// A plain deployment refuses a roll (D5), and a follower of a matchmaker
/// deployment names its leader.
#[test]
fn a_roll_is_refused_without_matchmakers_and_off_the_leader() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    assert_eq!(
        nodes[0].roll(None),
        RollResult::Refused(RollRefusal::NoMatchmakers)
    );
    assert!(
        drain(&mut nodes[0]).is_empty(),
        "a refused roll sends nothing"
    );

    let (mut nodes, _) = deployed_cluster();
    assert_eq!(nodes[1].roll(None), RollResult::NotLeader(Some(NodeId(0))));
}

/// The leader rolls twice without waiting (no pause): the second `Roll`
/// names the segment after the first, from the leader's open round (R4c).
/// Every node folds both at the same slots, so each segment has one end.
#[test]
fn every_node_folds_a_pipelined_pair_of_rolls_at_the_same_slots() {
    let (mut nodes, _) = deployed_cluster();
    let RollResult::Accepted { slot: first, next } = nodes[0].roll(None) else {
        panic!("the leader admits a roll");
    };
    assert_eq!(next, SegmentId(1));
    let RollResult::Accepted { slot: second, next } =
        nodes[0].roll(Some(ReplicaSet::new([NodeId(3), NodeId(4)])))
    else {
        panic!("the leader admits a second roll before the first is chosen");
    };
    assert_eq!(
        next,
        SegmentId(2),
        "the second roll builds on the open first"
    );
    assert!(second > first);
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    let one = Segment {
        id: SegmentId(1),
        start: Slot(first.0 + 1),
    };
    let two = Segment {
        id: SegmentId(2),
        start: Slot(second.0 + 1),
    };
    for n in &nodes[..3] {
        assert_eq!(n.replica().outcome_at(first), Some(&Outcome::Rolled(one)));
        assert_eq!(n.replica().outcome_at(second), Some(&Outcome::Rolled(two)));
        assert_eq!(n.replica().journal().segment, two);
    }
    // The next roll builds on the folded tail.
    let RollResult::Accepted { next, .. } = nodes[0].roll(None) else {
        panic!("the leader admits a third roll");
    };
    assert_eq!(next, SegmentId(3));
}

/// A leader whose bounded recovery has not yet opened the round of a
/// recovered `Roll` still counts it in the tail (R4c): the values its
/// Phase 1 recovered hold it until the pump proposes them again.
#[test]
fn the_tail_counts_a_roll_that_a_paged_recovery_has_not_opened_yet() {
    paged_recovery_holds_the_roll(false);
}

/// The same with a report below the recovery's cursor: the candidate learned
/// slot 0 chosen before it won, so its recovery starts at slot 1 and the
/// report of slot 0 stays behind in the recovered values. Asking the tail
/// then is a correct driver's call, not a broken invariant.
#[test]
fn the_tail_skips_a_report_below_the_recovery_cursor() {
    paged_recovery_holds_the_roll(true);
}

fn paged_recovery_holds_the_roll(learned_first: bool) {
    let limits = Limits {
        recovery_page: 1,
        ..Limits::DEFAULT
    };
    let mut candidate = ColocatedNode::new(&MemStorage::for_node(1, &[0, 1, 2]), limits);
    campaign(&mut candidate);
    let ballot = candidate.ballot();
    let _ = drain(&mut candidate);

    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    let roll = Command::Roll(Roll {
        next: SegmentId(1),
        replicas: None,
    });
    let commands = [ucmd(7, 0, 1), ucmd(7, 1, 2), roll, ucmd(7, 2, 3)];
    for (slot, command) in commands.iter().enumerate() {
        let slot = Slot(u64::try_from(slot).expect("fits"));
        storage
            .accepted
            .insert(slot, (Ballot::zero(), command.clone()));
    }
    if learned_first {
        candidate.step(Message::Commit {
            from: Party::Node(NodeId(0)),
            ballot: Ballot::zero(),
            slot: Slot(0),
            command: commands[0].clone(),
        });
        let _ = drain(&mut candidate);
        assert!(!candidate.is_leader(), "the campaign is still open");
        assert!(candidate.replica.chosen().contains(&Slot(0)));
    }
    let mut acceptor = ColocatedNode::new(&storage, Limits::DEFAULT);
    acceptor.step(Message::Prepare {
        reply_to: NodeId(1),
        ballot,
        from_slot: Slot(0),
        config: None,
    });
    for (_, message) in drain(&mut acceptor) {
        if matches!(message, Message::Promise { .. }) {
            candidate.step(message);
        }
    }
    assert!(candidate.is_leader(), "one promise and its own elect it");
    let _ = drain(&mut candidate);

    let recovery = candidate
        .proposer
        .recovery()
        .expect("a paged recovery stays open");
    assert!(
        recovery.cursor() <= Slot(2),
        "the recovery has not handed out the Roll's slot"
    );
    assert!(
        recovery.pending().any(|(slot, _)| *slot == Slot(2)),
        "the Roll waits in the recovery, not in a round"
    );
    assert!(!candidate.proposer.rounds().contains_key(&Slot(2)));
    assert_eq!(candidate.tail_segment(), SegmentId(1));
}

/// A node of a three-member matchmaker deployment over a pool of five, where
/// a segment is kept by the set of machines that wrote it: the members keep
/// the first segment.
pub(super) fn moving_storage(id: u64) -> MemStorage {
    let mut storage = MemStorage::for_node(id, &[0, 1, 2]);
    storage.config.nodes = (0..5).map(NodeId).collect();
    storage.config.matchmakers = vec![MatchmakerId(0)];
    storage.config.segment_replicas = Some(ReplicaSet::new((0..3).map(NodeId)));
    storage
}

/// Elect `nodes[0]` through a matchmaking round, with `deliver` choosing
/// the messages that arrive.
pub(super) fn elect_first(
    nodes: &mut [ColocatedNode],
    mms: &mut [Matchmaker],
    deliver: impl Fn(NodeId, &Message) -> bool,
) {
    campaign(&mut nodes[0]);
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_filtered(nodes, q, deliver);
    assert!(nodes[0].is_leader());
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
}

/// The `Roll`s in the open rounds of `n`, by slot.
fn open_rolls(n: &ColocatedNode) -> Vec<(Slot, Roll)> {
    n.proposer
        .rounds()
        .iter()
        .filter_map(|(slot, round)| match round.command() {
            Command::Roll(roll) => Some((*slot, roll.clone())),
            _ => None,
        })
        .collect()
}

/// The cut of a move (M2 of §4.7.5): the leader of the round that a
/// reconfiguration to other machines opened proposes the `Roll` of its set
/// before any new command, and a beat proposes no second one. A leader whose
/// members keep the tail segment cuts nothing, and the caller names no
/// replicas on such a deployment.
#[test]
fn the_leader_of_a_new_set_cuts_before_its_first_new_command() {
    let mut nodes: Vec<ColocatedNode> = (0..5)
        .map(|id| ColocatedNode::new(&moving_storage(id), Limits::DEFAULT))
        .collect();
    let mut mms = registries(1);
    elect_first(&mut nodes, &mut mms, |_, _| true);
    assert!(
        open_rolls(&nodes[0]).is_empty(),
        "the members of the first round keep the first segment"
    );
    nodes[0].tick();
    assert!(open_rolls(&nodes[0]).is_empty(), "a beat cuts nothing");
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    assert_eq!(
        nodes[0].roll(Some(ReplicaSet::new([NodeId(3), NodeId(4)]))),
        RollResult::Refused(RollRefusal::NamesReplicas)
    );
    let _ = nodes[0].propose(entry(1, 1, 1));
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    assert_eq!(nodes[0].hard_state().chosen_index, Some(Slot(0)));

    // The move: {0, 1, 2} -> {0, 1, 3}.
    let new = cfg(&[0, 1, 3]);
    assert!(matches!(
        nodes[0].reconfigure(&new),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    // The leader wins, and its Accepts wait.
    deliver_filtered(&mut nodes, q, |_, m| !matches!(m, Message::Accept { .. }));
    assert!(nodes[0].is_leader(), "the round of the new set is won");
    let set = ReplicaSet::new([NodeId(0), NodeId(1), NodeId(3)]);
    let cut = Roll {
        next: SegmentId(1),
        replicas: Some(Keepers {
            set: set.clone(),
            round: nodes[0].ballot,
        }),
    };
    assert_eq!(
        open_rolls(&nodes[0]),
        vec![(Slot(1), cut)],
        "the win proposes the Roll of the new set at the first free slot"
    );
    let ProposeResult::Accepted(slot) = nodes[0].propose(entry(1, 2, 2)) else {
        panic!("the leader admits a write");
    };
    assert_eq!(slot, Slot(2), "a new command lies above the cut");
    nodes[0].tick();
    assert_eq!(open_rolls(&nodes[0]).len(), 1, "a beat cuts once");
    nodes[0].resend_pending();
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    let tail = Segment {
        id: SegmentId(1),
        start: Slot(2),
    };
    for n in [&nodes[0], &nodes[1], &nodes[3]] {
        assert_eq!(n.replica().journal().segment, tail);
        assert_eq!(n.replica().journal().replicas, Some(set.clone()));
    }
    nodes[0].tick();
    assert!(open_rolls(&nodes[0]).is_empty(), "the cut is chosen once");
    // A roll of the caller keeps the set.
    let RollResult::Accepted { next, .. } = nodes[0].roll(None) else {
        panic!("the leader admits a roll that names nothing");
    };
    assert_eq!(next, SegmentId(2));
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    assert_eq!(nodes[0].replica().journal().replicas, Some(set));
    nodes[0].tick();
    assert!(open_rolls(&nodes[0]).is_empty(), "the set did not change");
}

/// The same reconfiguration on a deployment that names no machines for its
/// first segment cuts nothing: the plain arm.
#[test]
fn a_reconfiguration_cuts_nothing_when_no_set_keeps_the_first_segment() {
    let (mut nodes, mut mms) = deployed_cluster();
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    assert!(nodes[0].is_leader());
    nodes[0].tick();
    assert_eq!(open_rolls(&nodes[0]), vec![]);
    assert_eq!(nodes[0].proposer.next_slot(), Slot(0), "no slot is spent");
    assert_eq!(nodes[0].replica().journal().segment, Segment::default());
}

/// The cut is a standing duty. A leader of a new set wins while the repair
/// probe owns the slot of a `Roll`, so the tail that it knows does not count
/// that `Roll`, and the fold ignores the cut that its win proposes. Once the
/// probe recovers the `Roll`, the old set still keeps the tail, and the next
/// beat cuts again.
#[test]
fn a_beat_cuts_again_when_the_fold_ignored_the_cut_of_the_win() {
    let (mut nodes, set) = led_past_a_roll_that_the_probe_owns();

    // Node 0 answers the probe with the roll: slot 1 opens segment 1, which
    // the old set keeps, and the fold ignores the cut of slot 2.
    nodes[1].set_election_timeout(NO_CHECK_QUORUM);
    nodes[1].tick();
    let q = drain(&mut nodes[1]);
    deliver_all(&mut nodes, q);
    assert_eq!(nodes[1].blocked_repairs(), 0);
    let tail = Segment {
        id: SegmentId(1),
        start: Slot(2),
    };
    assert_eq!(
        nodes[1].replica().outcome_at(Slot(2)),
        Some(&Outcome::RollIgnored(tail))
    );
    assert_eq!(nodes[1].replica().journal().replicas, None);
    assert_eq!(open_rolls(&nodes[1]), vec![]);

    // The beat sees a tail that the old set keeps, and cuts.
    nodes[1].tick();
    assert_eq!(
        open_rolls(&nodes[1]),
        vec![(
            Slot(3),
            Roll {
                next: SegmentId(2),
                replicas: Some(Keepers {
                    set: set.clone(),
                    round: nodes[1].ballot
                }),
            }
        )]
    );
    nodes[1].tick();
    assert_eq!(
        open_rolls(&nodes[1]).len(),
        1,
        "an open cut is not repeated"
    );
    let q = drain(&mut nodes[1]);
    deliver_all(&mut nodes, q);
    for n in [&nodes[0], &nodes[1], &nodes[3]] {
        assert_eq!(n.replica().journal().segment.id, SegmentId(2));
        assert_eq!(n.replica().journal().replicas, Some(set.clone()));
    }
    nodes[1].tick();
    assert!(
        open_rolls(&nodes[1]).is_empty(),
        "a chosen cut is not repeated"
    );
}

/// The move {0, 1, 2} -> {0, 1, 3} with node 1 as the leader of the new set
/// while the repair probe owns slot 1: slot 1 holds a roll of the operator,
/// which keeps the old set, and node 0 alone has a readable copy of it.
/// Node 1 won without node 0, and its cut is at slot 2.
fn led_past_a_roll_that_the_probe_owns() -> (Vec<ColocatedNode>, ReplicaSet) {
    let mut nodes: Vec<ColocatedNode> = (0..5)
        .map(|id| ColocatedNode::new(&moving_storage(id), Limits::DEFAULT))
        .collect();
    let mut mms = registries(1);
    elect_first(&mut nodes, &mut mms, |_, _| true);
    nodes[0].tick();
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    let _ = nodes[0].propose(entry(1, 1, 1));
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);

    // The operator rolls, and the `Roll` reaches node 1 alone.
    let kept = Roll {
        next: SegmentId(1),
        replicas: None,
    };
    assert!(matches!(
        nodes[0].roll(None),
        RollResult::Accepted { slot: Slot(1), .. }
    ));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, m| {
        matches!(m, Message::Accept { .. }) && to == NodeId(1)
    });
    // The move {0, 1, 2} -> {0, 1, 3}: node 0 wins the round of the new set
    // and cuts above its own roll. None of its Accepts arrives.
    let set = ReplicaSet::new([NodeId(0), NodeId(1), NodeId(3)]);
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |_, m| {
        matches!(m, Message::Prepare { .. } | Message::Promise { .. })
    });
    assert!(nodes[0].is_leader());
    assert_eq!(
        open_rolls(&nodes[0]),
        vec![
            (Slot(1), kept.clone()),
            (
                Slot(2),
                Roll {
                    next: SegmentId(2),
                    replicas: Some(Keepers {
                        set: set.clone(),
                        round: nodes[0].ballot
                    }),
                }
            ),
        ]
    );
    let _ = drain(&mut nodes[0]);

    // Node 1 loses the value of its copy of the roll and boots again. It
    // hears of the new set from the matchmakers and campaigns. Node 0, the
    // only node with a readable copy, does not answer.
    let mut disk = MemStorage::from_node(&nodes[1]);
    disk.rot(Slot(1));
    nodes[1] = ColocatedNode::new(&disk, Limits::DEFAULT);
    for _ in 0..2 {
        fire_election(&mut nodes[1]);
        let requests = drain_match_requests(&mut nodes[1]);
        for reply in matchmake(&mut mms, requests) {
            nodes[1].on_match_reply(reply);
        }
    }
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    assert!(nodes[1].is_leader(), "nodes 2 and 3 elect node 1");
    assert_eq!(*nodes[1].acceptors(), cfg(&[0, 1, 3]));
    assert_eq!(nodes[1].blocked_repairs(), 1, "the probe owns slot 1");
    let ignored = Roll {
        next: SegmentId(1),
        replicas: Some(Keepers {
            set: set.clone(),
            round: nodes[1].ballot,
        }),
    };
    assert_eq!(
        nodes[1].acceptor().records().get(&Slot(2)).map(|r| &r.1),
        Some(&Command::Roll(ignored)),
        "the win cuts from a tail that does not count the roll of slot 1"
    );
    (nodes, set)
}

/// A move to a set of one machine: the leader's own vote chooses the cut
/// inside the proposal, and the walk folds it at once.
#[test]
fn a_cut_that_one_vote_chooses_is_folded_at_once() {
    let mut nodes: Vec<ColocatedNode> = (0..5)
        .map(|id| ColocatedNode::new(&moving_storage(id), Limits::DEFAULT))
        .collect();
    let mut mms = registries(1);
    elect_first(&mut nodes, &mut mms, |_, _| true);
    nodes[0].tick();
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    let asked = nodes[0].reconfigure(&cfg(&[0]));
    assert!(matches!(asked, ReconfigureResult::Started(_)), "{asked:?}");
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    assert!(nodes[0].is_leader());
    assert_eq!(nodes[0].tail_segment(), SegmentId(1));
    assert_eq!(
        nodes[0].replica.journal().replicas,
        Some(ReplicaSet::new([NodeId(0)])),
        "the fold names the set of one machine for the tail"
    );
    assert!(open_rolls(&nodes[0]).is_empty(), "the cut is not open");
    nodes[0].tick();
    assert!(open_rolls(&nodes[0]).is_empty(), "a beat cuts nothing more");
}

#[test]
#[should_panic(
    expected = "Config::segment_replicas names a set on a deployment with no matchmakers"
)]
fn a_first_set_with_no_matchmakers_is_refused_at_boot() {
    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    storage.config.segment_replicas = Some(ReplicaSet::new((0..3).map(NodeId)));
    let _ = ColocatedNode::new(&storage, Limits::DEFAULT);
}

/// A leader of an older set that a trim-point jump teaches a tail of a newer
/// set (the answer to a catch-up request of its campaign, which came late)
/// proposes no `Roll`: the round that named the machines of the tail is
/// above its own.
#[test]
fn a_leader_of_an_older_set_does_not_cut_after_a_jump() {
    let mut nodes: Vec<ColocatedNode> = (0..5)
        .map(|id| ColocatedNode::new(&moving_storage(id), Limits::DEFAULT))
        .collect();
    let mut mms = registries(1);
    elect_first(&mut nodes, &mut mms, |_, m| {
        matches!(m, Message::Prepare { .. } | Message::Promise { .. })
    });
    let _ = drain(&mut nodes[0]);
    let newer = Ballot {
        round: nodes[0].ballot.round + 1,
        node: NodeId(1),
    };
    nodes[0].step(Message::TrimmedTo {
        from: NodeId(1),
        point: Slot(4),
        state: crate::journal::JournalState {
            segment: Segment {
                id: SegmentId(1),
                start: Slot(2),
            },
            replicas: Some(ReplicaSet::new([NodeId(0), NodeId(1), NodeId(3)])),
            named_at: newer,
            ..Default::default()
        },
    });
    assert!(nodes[0].is_leader(), "still the leader of its ballot");
    assert_eq!(
        nodes[0].acceptor().promised(),
        nodes[0].ballot,
        "the jump moves no promise"
    );
    assert_eq!(nodes[0].tail_segment(), SegmentId(1));
    nodes[0].tick();
    assert_eq!(
        open_rolls(&nodes[0]),
        vec![],
        "a leader of an older set names no machines"
    );
}

/// On a deployment that names no first set, a caller's roll that names
/// machines is answered `NotLeader` by a leader that learned, by a jump, a
/// naming round above its ballot: the fold would ignore its `Roll`.
#[test]
fn a_caller_roll_that_names_machines_is_not_admitted_below_the_naming_round() {
    let storage = |id: u64| {
        let mut storage = moving_storage(id);
        storage.config.segment_replicas = None;
        storage
    };
    let mut nodes: Vec<ColocatedNode> = (0..5)
        .map(|id| ColocatedNode::new(&storage(id), Limits::DEFAULT))
        .collect();
    let mut mms = registries(1);
    elect_first(&mut nodes, &mut mms, |_, m| {
        matches!(m, Message::Prepare { .. } | Message::Promise { .. })
    });
    let _ = drain(&mut nodes[0]);
    let newer = Ballot {
        round: nodes[0].ballot.round + 1,
        node: NodeId(1),
    };
    nodes[0].step(Message::TrimmedTo {
        from: NodeId(1),
        point: Slot(4),
        state: crate::journal::JournalState {
            segment: Segment {
                id: SegmentId(1),
                start: Slot(2),
            },
            replicas: Some(ReplicaSet::new([NodeId(0), NodeId(1), NodeId(3)])),
            named_at: newer,
            ..Default::default()
        },
    });
    assert!(nodes[0].is_leader(), "still the leader of its ballot");
    assert_eq!(
        nodes[0].roll(Some(ReplicaSet::new([NodeId(3), NodeId(4)]))),
        RollResult::NotLeader(None),
        "a round above this leader named the machines of the tail"
    );
    assert_eq!(open_rolls(&nodes[0]), vec![]);
    // A roll that names no machines is judged by its number alone.
    assert!(matches!(
        nodes[0].roll(None),
        RollResult::Accepted {
            next: SegmentId(2),
            ..
        }
    ));
}

/// A leader of a new set that a higher ballot passed proposes no cut: a
/// `Commit` of that ballot raised its promise, and the slots that it chose
/// can lie above the frontier of this leader.
#[test]
fn a_leader_that_a_higher_ballot_passed_does_not_cut() {
    let mut nodes: Vec<ColocatedNode> = (0..5)
        .map(|id| ColocatedNode::new(&moving_storage(id), Limits::DEFAULT))
        .collect();
    let mut mms = registries(1);
    elect_first(&mut nodes, &mut mms, |_, _| true);
    nodes[0].tick();
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    let _ = nodes[0].propose(entry(1, 1, 1));
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    let new = cfg(&[0, 1, 3]);
    assert!(matches!(
        nodes[0].reconfigure(&new),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |_, m| !matches!(m, Message::Accept { .. }));
    assert!(nodes[0].is_leader(), "the round of the new set is won");
    let cuts = open_rolls(&nodes[0]);
    assert_eq!(cuts.len(), 1, "the win proposes the cut");
    let higher = Ballot {
        round: nodes[0].ballot.round + 1,
        node: NodeId(3),
    };
    // The higher ballot chose a `Noop` at the slot of the cut and a command
    // above the frontier of this leader.
    for slot in [cuts[0].0, Slot(cuts[0].0.0 + 4)] {
        nodes[0].step(Message::Commit {
            from: Party::Node(NodeId(3)),
            ballot: higher,
            slot,
            command: Command::Control(Control::Noop),
        });
    }
    assert_eq!(nodes[0].acceptor().promised(), higher);
    nodes[0].tick();
    assert_eq!(
        open_rolls(&nodes[0]),
        vec![],
        "a passed leader cuts nothing"
    );
}
