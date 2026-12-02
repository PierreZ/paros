//! The join of a new member of a new set of machines (M3 of §4.7.5, D14 of
//! §4.7.2; `node/join.rs`).

use super::roll::{elect_first, moving_storage};
use super::*;
use crate::contract::limits::Limits;
use crate::contract::write::WriteOp;
use crate::journal::state::JournalState;
use crate::journal::{Control, LeaderUuid, Outcome, ReplicaSet, Segment, SegmentId};

/// Five nodes over the first set {0, 1, 2}, moved to `new` with the leader
/// node 0: a `SetLeader` at slot 0, a write at slot 1, the cut at slot 2
/// and a write at slot 3.
/// `reach` says which nodes the messages of the move reach.
fn moved(new: &[u64], reach: impl Fn(NodeId, &Message) -> bool) -> Vec<ColocatedNode> {
    let mut nodes: Vec<ColocatedNode> = (0..5)
        .map(|id| ColocatedNode::new(&moving_storage(id), Limits::DEFAULT))
        .collect();
    let mut mms = registries(1);
    elect_first(&mut nodes, &mut mms, |_, _| true);
    let _ = nodes[0].propose_control(Control::SetLeader {
        new: LeaderUuid(1),
        old: None,
    });
    let _ = nodes[0].propose(entry(1, 0, 1));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, &reach);
    assert!(matches!(
        nodes[0].reconfigure(&cfg(new)),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, &reach);
    assert!(nodes[0].is_leader(), "the round of the new set is won");
    let _ = nodes[0].propose(entry(1, 1, 2));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, &reach);
    assert_eq!(nodes[0].hard_state().chosen_index, Some(Slot(3)));
    assert_eq!(
        nodes[0].replica().journal().segment,
        Segment {
            id: SegmentId(1),
            start: Slot(3),
        },
        "the cut is at slot 2"
    );
    nodes
}

/// Node `asker` asks node `server` for the slots from `from_slot`, and the
/// answers of `server` come back.
fn ask(nodes: &mut [ColocatedNode], asker: u64, server: u64, from_slot: u64) -> Vec<Message> {
    let request = node_at(nodes, NodeId(asker)).catch_up_request(Slot(from_slot));
    let _ = drain(node_at(nodes, NodeId(asker)));
    let server = node_at(nodes, NodeId(server));
    server.step(request);
    drain(server)
        .into_iter()
        .map(|(to, msg)| {
            assert_eq!(to, NodeId(asker), "a server answers the asker");
            msg
        })
        .collect()
}

fn start_of(answers: &[Message]) -> (Slot, JournalState, ReplicaSet) {
    match answers {
        [
            Message::SegmentStart {
                start,
                state,
                keepers,
                ..
            },
        ] => (*start, state.clone(), keepers.clone()),
        other => panic!("one SegmentStart is expected: {other:?}"),
    }
}

fn first_set() -> ReplicaSet {
    ReplicaSet::new((0..3).map(NodeId))
}

/// A new member that asks for the old segment gets the first slot of its
/// own. It asks each machine that kept the old segment, and it takes its
/// floor on the answers of a majority of them: one answer is not enough.
/// It never holds a slot of the old segment.
#[test]
fn a_new_member_joins_one_slot_past_the_cut_on_a_majority_of_the_old_set() {
    let mut nodes = moved(&[0, 1, 3], |to, _| to != NodeId(3));
    let answers = ask(&mut nodes, 3, 0, 0);
    let (start, state, keepers) = start_of(&answers);
    assert_eq!(start, Slot(3), "one past the cut");
    assert_eq!(state, nodes[0].replica().journal_at(Slot(3)));
    assert_eq!(keepers, first_set());

    nodes[3].step(answers[0].clone());
    assert_eq!(nodes[3].acceptor.first_slot(), Slot(0), "one answer");
    let asked = drain(&mut nodes[3]);
    let targets: Vec<NodeId> = asked.iter().map(|(to, _)| *to).collect();
    assert_eq!(
        targets,
        vec![NodeId(1), NodeId(2)],
        "the machines that have not answered are asked"
    );
    assert!(asked.iter().all(|(_, m)| matches!(
        m,
        Message::CatchUpRequest { from, from_slot } if *from == NodeId(3) && *from_slot == Slot(0)
    )));

    // The same machine again does not count twice.
    nodes[3].step(answers[0].clone());
    assert_eq!(nodes[3].acceptor.first_slot(), Slot(0), "one machine");
    let again: Vec<NodeId> = drain(&mut nodes[3]).iter().map(|(to, _)| *to).collect();
    assert_eq!(
        again,
        vec![NodeId(1), NodeId(2)],
        "an answer to a later pull asks the missing machines again"
    );

    // Node 2 kept the old segment and is not of the new set: it answers
    // too, and its answer makes the majority.
    let (to, request) = asked[1].clone();
    assert_eq!(to, NodeId(2));
    nodes[2].step(request);
    let second = drain(&mut nodes[2]);
    assert_eq!(
        start_of(&[second[0].1.clone()]),
        (start, state.clone(), keepers)
    );
    nodes[3].step(second[0].1.clone());
    assert_eq!(nodes[3].acceptor.first_slot(), Slot(3), "the join");
    assert_eq!(nodes[3].hard_state().chosen_index, Some(Slot(2)));
    assert_eq!(nodes[3].replica().journal_base(), state);
    assert!(nodes[3].join.is_none());
    let (_, writes) = drain_with(&mut nodes[3], |ready| ready.writes().to_vec());
    assert!(
        writes.iter().any(|w| matches!(
            w,
            WriteOp::TrimmedTo { point, state: sealed } if *point == Slot(3) && *sealed == state
        )),
        "the floor of the join is durable as a trim point is: {writes:?}"
    );
    assert!(nodes[3].chosen_at(Slot(1)).is_none());

    // After the join it catches up from its floor, as a node that lags.
    let answers = ask(&mut nodes, 3, 0, 3);
    assert!(
        matches!(answers.as_slice(), [Message::CatchUpResponse { entries, .. }] if entries.contains_key(&Slot(3))),
        "{answers:?}"
    );
    nodes[3].step(answers[0].clone());
    assert_eq!(nodes[3].hard_state().chosen_index, Some(Slot(3)));
    assert!(
        !nodes[3].floor_released(),
        "an older set keeps the slots below"
    );
    let _ = drain(&mut nodes[3]);

    // A retry of the write of the old segment: the member that joined
    // holds no record of it, and each node gives the same answer (D15).
    let ProposeResult::Accepted(retry) = nodes[0].propose(entry(1, 0, 1)) else {
        panic!("the leader admits a retry");
    };
    let q = drain(&mut nodes[0]);
    deliver_all(&mut nodes, q);
    for n in &nodes[..4] {
        assert!(
            matches!(n.replica().outcome_at(retry), Some(Outcome::Moved(_))),
            "node {}: {:?}",
            n.config().id.0,
            n.replica().outcome_at(retry)
        );
    }
}

/// A machine that stays in the next set, and a machine of the old set
/// alone, are not named anew: they get the slots, as before.
#[test]
fn a_machine_that_the_cut_did_not_name_anew_gets_the_slots() {
    let mut nodes = moved(&[0, 1, 3], |_, _| true);
    for asker in [1, 2, 4] {
        let answers = ask(&mut nodes, asker, 0, 0);
        assert!(
            matches!(answers.as_slice(), [Message::CatchUpResponse { entries, .. }] if entries.len() == 4),
            "node {asker}: {answers:?}"
        );
    }
}

/// A machine that has not applied the cut answers with the slots that it
/// holds, and a member of the new set that did not keep the old segment
/// answers with the slots too: only a keeper of the old segment says where
/// the next one starts.
#[test]
fn only_a_keeper_that_applied_the_cut_answers_with_the_start() {
    // Node 2 holds slot 0 alone.
    let mut nodes = moved(&[0, 1, 3], |to, _| to == NodeId(0) || to == NodeId(1));
    let q = vec![(
        NodeId(2),
        Message::Commit {
            from: Party::Node(NodeId(0)),
            ballot: nodes[0].acceptor.record(Slot(0)).expect("a record").0,
            slot: Slot(0),
            command: nodes[0].chosen_at(Slot(0)).expect("chosen").clone(),
        },
    )];
    deliver_filtered(&mut nodes, q, |to, _| to == NodeId(2));
    let answers = ask(&mut nodes, 3, 2, 0);
    assert!(
        matches!(answers.as_slice(), [Message::CatchUpResponse { entries, .. }] if entries.len() == 1),
        "{answers:?}"
    );

    // {0, 1, 2} -> {0, 3, 4}: node 3 holds the whole log and kept nothing.
    let mut nodes = moved(&[0, 3, 4], |to, _| to != NodeId(4));
    let answers = ask(&mut nodes, 4, 3, 0);
    assert!(
        matches!(answers.as_slice(), [Message::CatchUpResponse { entries, .. }] if entries.len() == 4),
        "{answers:?}"
    );
    let _ = start_of(&ask(&mut nodes, 4, 0, 0));
}

/// The floor of a join is not a trim point: a member that joined does not
/// answer `TrimmedTo` below it, since an older set keeps those slots.
#[test]
fn a_member_that_joined_answers_no_trim_point_below_its_floor() {
    let mut nodes = moved(&[0, 1, 3], |to, _| to != NodeId(3));
    for server in [0, 1] {
        let answers = ask(&mut nodes, 3, server, 0);
        nodes[3].step(answers[0].clone());
        let _ = drain(&mut nodes[3]);
    }
    assert_eq!(nodes[3].acceptor.first_slot(), Slot(3));
    for asker in [2, 4] {
        assert_eq!(ask(&mut nodes, asker, 3, 0), vec![], "node {asker}");
    }
}

/// What a new member does not count: an answer of a stranger, of a machine
/// that is not among the keepers that it names, an answer that names the
/// node itself among the keepers, a state that is not at the start, and an
/// answer that differs from the one it counts. An answer that it did not
/// ask for makes it ask.
#[test]
fn a_new_member_counts_only_the_agreeing_answers_of_the_keepers() {
    let mut nodes = moved(&[0, 1, 3], |to, _| to != NodeId(3));
    let (start, state, keepers) = start_of(&ask(&mut nodes, 3, 0, 0));
    let answer = |from: u64, start: Slot, state: &JournalState, keepers: &ReplicaSet| {
        Message::SegmentStart {
            from: NodeId(from),
            start,
            state: state.clone(),
            keepers: keepers.clone(),
        }
    };
    // Unasked: a new node 3 asks the sender, and counts nothing.
    let mut fresh = ColocatedNode::new(&moving_storage(3), Limits::DEFAULT);
    fresh.step(answer(0, start, &state, &keepers));
    assert!(fresh.join.is_none());
    assert!(matches!(
        drain(&mut fresh).as_slice(),
        [(NodeId(0), Message::CatchUpRequest { .. })]
    ));

    let n = &mut nodes[3];
    let with_three = ReplicaSet::new([NodeId(0), NodeId(1), NodeId(3)]);
    let mut elsewhere = state.clone();
    elsewhere.segment.start = Slot(2);
    for refused in [
        answer(9, start, &state, &keepers),
        answer(4, start, &state, &keepers),
        answer(0, start, &state, &with_three),
        answer(0, start, &elsewhere, &keepers),
    ] {
        n.step(refused.clone());
        assert!(n.join.is_none(), "{refused:?}");
        assert_eq!(drain(n), vec![]);
    }
    n.step(answer(0, start, &state, &keepers));
    let _ = drain(n);
    // Another answer starts the count again: two answers that differ never
    // make a majority.
    let mut other = state.clone();
    other.next_seq = crate::journal::Seq(other.next_seq.0 + 1);
    n.step(answer(1, start, &other, &keepers));
    assert_eq!(n.acceptor.first_slot(), Slot(0), "the answers differ");
    n.step(answer(2, start, &other, &keepers));
    assert_eq!(n.acceptor.first_slot(), Slot(3));
    assert_eq!(n.replica().journal_base(), other);
}

/// A machine that keeps an older segment and holds a slot of it refuses a
/// join that would drop it: a machine that left a set and comes back.
#[test]
fn a_machine_that_keeps_an_older_segment_refuses_the_join() {
    let mut nodes = moved(&[0, 1, 3], |_, _| true);
    // Node 2 kept the first segment and holds it. An answer says that a
    // later cut named it anew.
    let state = JournalState {
        segment: Segment {
            id: SegmentId(2),
            start: Slot(9),
        },
        ..nodes[0].replica().journal()
    };
    let keepers = ReplicaSet::new([NodeId(0), NodeId(1), NodeId(3)]);
    let n = &mut nodes[2];
    let _ = n.catch_up_request(Slot(4));
    for from in [0, 1, 3] {
        n.step(Message::SegmentStart {
            from: NodeId(from),
            start: Slot(9),
            state: state.clone(),
            keepers: keepers.clone(),
        });
    }
    assert_eq!(n.acceptor.first_slot(), Slot(0));
    assert!(n.join.is_none());
    assert!(n.chosen_at(Slot(0)).is_some(), "it keeps its segment");
    // It asks each machine that answered for the slots, and a machine
    // that would answer a new member with the start of its segment sends
    // it slots.
    let need = n.catch_up_need();
    let asks = drain(n);
    for to in [0, 1, 3] {
        assert!(asks.iter().any(|(at, m)| *at == NodeId(to)
            && matches!(m, Message::CatchUpKept { from: NodeId(2), from_slot } if *from_slot == need)));
    }
    let server = &mut nodes[0];
    assert!(server.segment_start_for(NodeId(3), Slot(0)).is_some());
    let _ = drain(server);
    server.step(Message::CatchUpKept {
        from: NodeId(3),
        from_slot: Slot(0),
    });
    let answers = drain(server);
    assert!(
        matches!(
            answers.as_slice(),
            [(NodeId(3), Message::CatchUpResponse { .. })]
        ),
        "{answers:?}"
    );
}

/// A deployment that names no machines for its first segment sends no
/// such answer and takes none: the plain arm.
#[test]
fn a_deployment_with_no_move_never_joins() {
    let (mut nodes, mut mms) = super::reconfigure::deployed_cluster();
    let _ = nodes[0].propose(entry(1, 1, 1));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(3));
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Started(_)
    ));
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(3));
    let answers = ask(&mut nodes[..], 3, 0, 0);
    assert!(
        matches!(answers.as_slice(), [Message::CatchUpResponse { .. }]),
        "{answers:?}"
    );
    let n = &mut nodes[3];
    for from in [0, 1, 2] {
        n.step(Message::SegmentStart {
            from: NodeId(from),
            start: Slot(1),
            state: JournalState {
                segment: Segment {
                    id: SegmentId(1),
                    start: Slot(1),
                },
                ..JournalState::default()
            },
            keepers: first_set(),
        });
    }
    assert_eq!(n.acceptor.first_slot(), Slot(0));
    assert!(n.join.is_none());
    // It serves no request of a machine that refused a join.
    let server = &mut nodes[0];
    let _ = drain(server);
    server.step(Message::CatchUpKept {
        from: NodeId(1),
        from_slot: Slot(0),
    });
    assert_eq!(drain(server).len(), 0);
}

/// Node 3 takes the slots from `from_slot` from node 0 as a machine that
/// refused a join does.
fn copy_slots(nodes: &mut [ColocatedNode], from_slot: u64) {
    nodes[0].step(Message::CatchUpKept {
        from: NodeId(3),
        from_slot: Slot(from_slot),
    });
    for (to, answer) in drain(&mut nodes[0]) {
        assert_eq!(to, NodeId(3));
        assert!(matches!(answer, Message::CatchUpResponse { .. }));
        nodes[3].step(answer);
    }
    let _ = drain(&mut nodes[3]);
}

/// A request of a machine that refused a join is served only to a node of
/// the pool.
#[test]
fn a_request_for_the_slots_from_outside_the_pool_is_ignored() {
    let mut nodes = moved(&[0, 1, 3], |_, _| true);
    let _ = drain(&mut nodes[0]);
    nodes[0].step(Message::CatchUpKept {
        from: NodeId(99),
        from_slot: Slot(0),
    });
    assert_eq!(drain(&mut nodes[0]).len(), 0);
}

/// A member that got the slots while its join was open drops the join: an
/// answer for a start that it holds counts for nothing.
#[test]
fn a_member_that_holds_the_start_of_its_segment_drops_its_open_join() {
    let mut nodes = moved(&[0, 1, 3], |to, _| to != NodeId(3));
    let answers = ask(&mut nodes, 3, 0, 0);
    nodes[3].step(answers[0].clone());
    let _ = drain(&mut nodes[3]);
    assert!(nodes[3].join.is_some(), "one answer opens the join");
    copy_slots(&mut nodes, 0);
    assert!(nodes[3].catch_up_need() >= Slot(3));
    nodes[3].step(answers[0].clone());
    assert!(nodes[3].join.is_none());
    assert_eq!(nodes[3].acceptor.first_slot(), Slot(0));
}

/// A machine keeps an older record below a start when a set that names it
/// keeps a segment that starts below the start, or when its fold has not
/// reached the record. A copy of a slot that another set keeps, and a
/// record of the round of the join, are not such records.
#[test]
fn a_machine_keeps_an_older_record_below_the_start() {
    let later = Ballot {
        round: u64::MAX,
        node: NodeId(0),
    };
    let mut nodes = moved(&[0, 1, 3], |to, _| to != NodeId(3));
    assert!(!nodes[3].keeps_below(Slot(9), later), "an empty store");
    copy_slots(&mut nodes, 0);
    let n = &nodes[3];
    assert!(n.replica.folded() >= Slot(3), "its fold applied the cut");
    let first = n.acceptor.record(Slot(0)).expect("slot 0 is copied").0;
    // The first set does not name node 3: the slots below the cut are
    // copies. The cut at slot 2 names it for the segment from slot 3.
    assert!(!n.keeps_below(Slot(3), later), "copies of another set");
    assert!(n.keeps_below(Slot(9), later), "its own segment");
    assert!(
        !n.keeps_below(Slot(9), first),
        "no record of a round before the first one"
    );
    // The same copies above a hole: the fold has not reached them.
    let mut nodes = moved(&[0, 1, 3], |to, _| to != NodeId(3));
    copy_slots(&mut nodes, 1);
    let n = &nodes[3];
    assert_eq!(n.replica.folded(), Slot(0));
    assert!(n.acceptor.record(Slot(1)).is_some());
    assert!(
        n.keeps_below(Slot(3), later),
        "the fold has not judged them"
    );
    assert!(!n.keeps_below(Slot(1), later), "no record below slot 1");
}

/// A machine of the first set voted and never learned a slot chosen. A
/// later cut names it again. It refuses the join and keeps its votes: a
/// chosen value can rest on them.
#[test]
fn a_machine_that_voted_and_learned_nothing_refuses_the_join() {
    let mut nodes = moved(&[0, 1, 3], |to, msg| {
        to != NodeId(3) && (to != NodeId(2) || matches!(msg, Message::Accept { .. }))
    });
    let n = &nodes[2];
    assert!(n.replica.chosen().is_empty(), "it learned nothing");
    assert!(n.acceptor.record(Slot(0)).is_some(), "it voted");
    let state = JournalState {
        segment: Segment {
            id: SegmentId(2),
            start: Slot(9),
        },
        named_at: Ballot {
            round: u64::MAX,
            node: NodeId(0),
        },
        ..nodes[0].replica().journal()
    };
    let keepers = ReplicaSet::new([NodeId(0), NodeId(1), NodeId(3)]);
    let n = &mut nodes[2];
    let _ = n.catch_up_request(Slot(0));
    let _ = drain(n);
    for from in [0, 1, 3] {
        n.step(Message::SegmentStart {
            from: NodeId(from),
            start: Slot(9),
            state: state.clone(),
            keepers: keepers.clone(),
        });
    }
    assert_eq!(n.acceptor.first_slot(), Slot(0));
    assert!(n.acceptor.record(Slot(0)).is_some(), "it keeps its vote");
    let asks = drain(n);
    assert!(
        asks.iter()
            .any(|(_, m)| matches!(m, Message::CatchUpKept { .. })),
        "{asks:?}"
    );
}
