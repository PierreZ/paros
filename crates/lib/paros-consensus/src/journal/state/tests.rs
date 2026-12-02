use super::{JournalState, Outcome, WriterMode};
use crate::journal::Keepers;
use crate::journal::{
    Command, Control, Entry, LeaderUuid, ReplicaSet, Roll, Segment, SegmentId, Seq,
};
use crate::types::{Ballot, NodeId, Slot, Value};

fn write(leader: u128, seq: u64, records: &[&[u8]]) -> Command {
    Command::Write(Entry {
        leader: LeaderUuid(leader),
        seq: Seq(seq),
        records: records.iter().map(|r| Value::from(r.to_vec())).collect(),
    })
}

fn truncate(leader: u128, up_to: u64) -> Command {
    Command::Control(Control::Truncate {
        leader: LeaderUuid(leader),
        up_to: Seq(up_to),
    })
}

fn set_leader(new: u128, old: Option<u128>) -> Command {
    Command::Control(Control::SetLeader {
        new: LeaderUuid(new),
        old: old.map(LeaderUuid),
    })
}

/// Apply `commands` in order against a log that remembers each accepted
/// write, as the replica's positions index does.
fn fold(commands: &[Command]) -> (JournalState, Vec<Outcome>) {
    fold_in(WriterMode::Single, commands)
}

fn fold_in(mode: WriterMode, commands: &[Command]) -> (JournalState, Vec<Outcome>) {
    let mut state = JournalState::default();
    let mut accepted: Vec<Entry> = Vec::new();
    let mut outcomes = Vec::new();
    for (slot, command) in commands.iter().enumerate() {
        let slot = Slot(u64::try_from(slot).expect("a test log fits in u64"));
        let outcome = state.apply(mode, slot, command, |seq| {
            accepted.iter().find(|e| e.seq == seq)
        });
        if let (Outcome::Accepted { .. }, Command::Write(entry)) = (&outcome, command) {
            accepted.push(entry.clone());
        }
        outcomes.push(outcome);
    }
    (state, outcomes)
}

#[test]
fn nobody_writes_before_the_first_set_leader() {
    let (state, outcomes) = fold(&[write(1, 0, &[b"a"])]);
    assert!(matches!(outcomes[0], Outcome::Refused(_)));
    assert_eq!(state.next_seq, Seq(0));
}

#[test]
fn a_leader_writes_dense_positions_and_a_batch_takes_one_per_record() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a", b"b"]),
        write(1, 2, &[b"c"]),
    ]);
    assert_eq!(
        outcomes[1],
        Outcome::Accepted {
            seq: Seq(0),
            count: 2
        }
    );
    assert_eq!(
        outcomes[2],
        Outcome::Accepted {
            seq: Seq(2),
            count: 1
        }
    );
    assert_eq!(state.next_seq, Seq(3));
}

#[test]
fn a_gap_a_superseded_leader_and_a_foreign_uuid_are_refused() {
    let (_, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 1, &[b"gap"]),
        write(2, 0, &[b"foreign"]),
        set_leader(2, Some(1)),
        write(1, 0, &[b"stale"]),
    ]);
    assert!(matches!(outcomes[1], Outcome::Refused(_)));
    assert!(matches!(outcomes[2], Outcome::Refused(_)));
    assert!(matches!(outcomes[4], Outcome::Refused(v) if v.leader == Some(LeaderUuid(2))));
}

#[test]
fn a_retry_is_acked_only_with_the_same_bytes() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a"]),
        write(1, 0, &[b"a"]),
        write(1, 0, &[b"other"]),
    ]);
    assert_eq!(
        outcomes[2],
        Outcome::Duplicate {
            seq: Seq(0),
            count: 1
        }
    );
    assert!(matches!(outcomes[3], Outcome::Refused(_)));
    assert_eq!(state.next_seq, Seq(1));
}

#[test]
fn a_retry_survives_a_leadership_change_but_not_a_truncation() {
    let (_, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a"]),
        set_leader(2, Some(1)),
        write(1, 0, &[b"a"]),
        truncate(2, 1),
        write(1, 0, &[b"a"]),
    ]);
    assert!(matches!(outcomes[3], Outcome::Duplicate { .. }));
    assert!(matches!(outcomes[5], Outcome::Truncated(v) if v.first_seq == Seq(1)));
}

#[test]
fn set_leader_is_a_compare_and_set_and_raises_the_term() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        set_leader(2, None),
        set_leader(2, Some(1)),
    ]);
    assert!(matches!(outcomes[0], Outcome::Leader(v) if v.leader == Some(LeaderUuid(1))));
    assert!(matches!(outcomes[1], Outcome::LeaderRefused(v) if v.leader == Some(LeaderUuid(1))));
    assert!(matches!(outcomes[2], Outcome::Leader(_)));
    assert_eq!(state.leader, Some(LeaderUuid(2)));
    assert_eq!(state.term, 2);
}

#[test]
fn the_unset_uuid_and_the_current_leader_never_win() {
    let (state, outcomes) = fold(&[
        set_leader(0, None),
        set_leader(1, None),
        set_leader(1, Some(1)),
    ]);
    assert!(matches!(outcomes[0], Outcome::LeaderRefused(v) if v.leader.is_none()));
    assert!(matches!(outcomes[2], Outcome::LeaderRefused(_)));
    assert_eq!(state.term, 1);
}

#[test]
fn truncate_is_monotone_and_clamped_to_the_next_position() {
    let (state, _) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a", b"b"]),
        truncate(1, 9),
        truncate(1, 1),
    ]);
    assert_eq!(state.first_seq, Seq(2));
}

#[test]
fn truncate_is_fenced_like_a_write() {
    let (state, outcomes) = fold(&[
        truncate(1, 0),
        set_leader(1, None),
        write(1, 0, &[b"a", b"b"]),
        truncate(2, 1),
        set_leader(2, Some(1)),
        truncate(1, 2),
        truncate(2, 1),
    ]);
    assert!(matches!(outcomes[0], Outcome::TruncateRefused(v) if v.leader.is_none()));
    assert!(matches!(outcomes[3], Outcome::TruncateRefused(v) if v.first_seq == Seq(0)));
    assert!(matches!(outcomes[5], Outcome::TruncateRefused(v) if v.leader == Some(LeaderUuid(2))));
    assert!(matches!(outcomes[6], Outcome::Trimmed(v) if v.first_seq == Seq(1)));
    assert_eq!(state.first_seq, Seq(1));
}

#[test]
fn a_multi_writer_journal_takes_any_write_at_the_next_position() {
    let (state, outcomes) = fold_in(
        WriterMode::Multi,
        &[
            write(0, 7, &[b"a", b"b"]),
            write(0, 0, &[b"a", b"b"]),
            write(0, 0, &[]),
        ],
    );
    assert_eq!(
        outcomes[0],
        Outcome::Accepted {
            seq: Seq(0),
            count: 2
        }
    );
    // No deduplication: the same bytes land again.
    assert_eq!(
        outcomes[1],
        Outcome::Accepted {
            seq: Seq(2),
            count: 2
        }
    );
    assert!(matches!(outcomes[2], Outcome::Refused(_)));
    assert_eq!(state.next_seq, Seq(4));
    assert_eq!(state.leader, None);
}

#[test]
fn a_multi_writer_journal_lets_anyone_truncate_and_refuses_a_leader() {
    let (state, outcomes) = fold_in(
        WriterMode::Multi,
        &[
            write(0, 0, &[b"a", b"b", b"c"]),
            truncate(0, 2),
            truncate(0, 1),
            set_leader(1, None),
            write(1, 3, &[b"d"]),
            truncate(1, 3),
        ],
    );
    assert!(matches!(outcomes[1], Outcome::Trimmed(v) if v.first_seq == Seq(2)));
    assert!(matches!(outcomes[2], Outcome::Trimmed(v) if v.first_seq == Seq(2)));
    assert!(matches!(outcomes[3], Outcome::WrongMode(v) if v.leader.is_none()));
    assert!(matches!(outcomes[4], Outcome::WrongMode(_)));
    assert!(matches!(outcomes[5], Outcome::WrongMode(_)));
    assert_eq!(state.first_seq, Seq(2));
    assert_eq!(state.next_seq, Seq(3));
    assert_eq!(state.term, 0);
}

#[test]
fn a_single_writer_journal_refuses_a_multi_writer_call() {
    let (state, outcomes) = fold(&[set_leader(1, None), write(0, 0, &[b"a"]), truncate(0, 0)]);
    assert!(matches!(outcomes[1], Outcome::WrongMode(v) if v.leader == Some(LeaderUuid(1))));
    assert!(matches!(outcomes[2], Outcome::WrongMode(_)));
    assert_eq!(state.next_seq, Seq(0));
}

#[test]
#[should_panic(expected = "a journal's first position never passes its next one")]
fn a_first_position_past_the_next_fails_the_invariants() {
    let state = JournalState {
        first_seq: Seq(3),
        next_seq: Seq(2),
        ..JournalState::default()
    };
    state.assert_invariants();
}

#[test]
#[should_panic(expected = "a multi-writer journal never gains a leader")]
fn a_multi_writer_journal_with_a_leader_fails_its_mode() {
    let state = JournalState {
        leader: Some(LeaderUuid(1)),
        term: 1,
        ..JournalState::default()
    };
    state.assert_mode(WriterMode::Multi, &Outcome::Noop);
}

fn roll(next: u64) -> Command {
    Command::Roll(Roll {
        next: SegmentId(next),
        replicas: None,
    })
}

#[test]
fn a_roll_to_the_next_segment_ends_the_tail_at_its_slot() {
    let (state, outcomes) = fold(&[set_leader(1, None), write(1, 0, &[b"a"]), roll(1)]);
    let tail = Segment {
        id: SegmentId(1),
        start: Slot(3),
    };
    assert_eq!(outcomes[2], Outcome::Rolled(tail));
    assert_eq!(state.segment, tail);
    // A Roll moves no position and no leader.
    assert_eq!(state.next_seq, Seq(1));
    assert_eq!(state.term, 1);
}

#[test]
fn a_roll_that_skips_or_repeats_a_segment_changes_nothing() {
    let (state, outcomes) = fold(&[roll(2), roll(0), roll(1), roll(1), roll(2)]);
    assert_eq!(outcomes[0], Outcome::RollIgnored(Segment::default()));
    assert_eq!(outcomes[1], Outcome::RollIgnored(Segment::default()));
    let first_roll = Segment {
        id: SegmentId(1),
        start: Slot(3),
    };
    assert_eq!(outcomes[2], Outcome::Rolled(first_roll));
    assert_eq!(outcomes[3], Outcome::RollIgnored(first_roll));
    assert_eq!(
        outcomes[4],
        Outcome::Rolled(Segment {
            id: SegmentId(2),
            start: Slot(5),
        })
    );
    assert_eq!(state.segment.id, SegmentId(2));
}

#[test]
fn a_roll_is_judged_alike_under_both_writer_modes_and_with_new_replicas() {
    let named = Command::Roll(Roll {
        next: SegmentId(1),
        replicas: Some(Keepers {
            set: ReplicaSet::new([NodeId(4), NodeId(5)]),
            round: Ballot {
                round: 1,
                node: NodeId(4),
            },
        }),
    });
    for mode in [WriterMode::Single, WriterMode::Multi] {
        let (state, outcomes) = fold_in(mode, std::slice::from_ref(&named));
        assert!(matches!(outcomes[0], Outcome::Rolled(_)));
        assert_eq!(state.segment.start, Slot(1));
    }
}

/// A state from outside the core is judged by `is_well_formed`, one check
/// for each ordering that `assert_invariants` asserts.
#[test]
fn a_state_out_of_order_is_not_well_formed() {
    use crate::journal::segment::{Segment, SegmentId};
    let good = JournalState::default();
    assert!(good.is_well_formed());
    let tail = JournalState {
        segment: Segment {
            id: SegmentId(2),
            start: Slot(5),
        },
        ..good.clone()
    };
    assert!(tail.is_well_formed());
    let bad = [
        JournalState {
            first_seq: Seq(1),
            ..good.clone()
        },
        JournalState {
            term: 1,
            ..good.clone()
        },
        JournalState {
            leader: Some(LeaderUuid(1)),
            ..good.clone()
        },
        JournalState {
            leader: Some(LeaderUuid::UNSET),
            term: 1,
            ..good.clone()
        },
        JournalState {
            segment: Segment {
                id: SegmentId(1),
                start: Slot(0),
            },
            ..good.clone()
        },
        JournalState {
            segment: Segment {
                id: SegmentId(0),
                start: Slot(3),
            },
            ..good.clone()
        },
        JournalState {
            segment: Segment {
                id: SegmentId(4),
                start: Slot(3),
            },
            ..good.clone()
        },
    ];
    for state in bad {
        assert!(!state.is_well_formed(), "{state:?}");
    }
}

/// A valid `Roll` that names replicas gives them to the segment it opens; a
/// valid `Roll` with none keeps the set before it (D4); a `Roll` that is not
/// valid changes no set.
#[test]
fn a_roll_names_or_keeps_the_replicas_of_the_tail() {
    use crate::journal::segment::{Keepers, ReplicaSet, Roll, SegmentId};
    let roll = |next: u64, replicas: Option<(ReplicaSet, u64)>| {
        Command::Roll(Roll {
            next: SegmentId(next),
            replicas: replicas.map(|(set, round)| Keepers {
                set,
                round: Ballot {
                    round,
                    node: NodeId(0),
                },
            }),
        })
    };
    let named = ReplicaSet::new([NodeId(3), NodeId(4)]);
    let other = ReplicaSet::new([NodeId(5)]);
    let mut state = JournalState::default();
    assert_eq!(state.replicas, None);
    let _ = state.apply(
        WriterMode::Multi,
        Slot(0),
        &roll(1, Some((named.clone(), 2))),
        |_| None,
    );
    assert_eq!(state.replicas.as_ref(), Some(&named));
    let _ = state.apply(WriterMode::Multi, Slot(1), &roll(2, None), |_| None);
    assert_eq!(
        state.replicas.as_ref(),
        Some(&named),
        "a Roll with no set keeps it"
    );
    let wrong_number = roll(2, Some((other.clone(), 3)));
    let _ = state.apply(WriterMode::Multi, Slot(2), &wrong_number, |_| None);
    assert_eq!(
        state.replicas.as_ref(),
        Some(&named),
        "an ignored Roll names nothing"
    );
    assert_eq!(state.segment.id, SegmentId(2));
    // The order of the rounds (D13): a `Roll` with the right number that
    // names machines from a round below the one that named the tail opens
    // nothing.
    let old = roll(3, Some((other.clone(), 1)));
    let outcome = state.apply(WriterMode::Multi, Slot(3), &old, |_| None);
    assert_eq!(outcome, Outcome::RollIgnored(state.segment));
    assert_eq!(state.segment.id, SegmentId(2));
    assert_eq!(state.replicas.as_ref(), Some(&named));
    // The same round keeps the order of its slots, and a newer round opens.
    let same = roll(3, Some((other.clone(), 2)));
    let _ = state.apply(WriterMode::Multi, Slot(4), &same, |_| None);
    assert_eq!(state.segment.id, SegmentId(3));
    assert_eq!(state.replicas.as_ref(), Some(&other));
    assert_eq!(state.named_at.round, 2);
    let newer = roll(4, Some((named.clone(), 3)));
    let _ = state.apply(WriterMode::Multi, Slot(5), &newer, |_| None);
    assert_eq!(state.segment.id, SegmentId(4));
    assert_eq!(state.replicas.as_ref(), Some(&named));
    assert_eq!(state.named_at.round, 3);
}

/// The postconditions of `apply` hold against a state they did not come
/// from: a term that went back is a bug.
#[test]
#[should_panic(expected = "a journal's term never decreases")]
fn a_term_that_goes_back_is_a_bug() {
    let before = JournalState {
        term: 1,
        leader: Some(LeaderUuid(1)),
        ..JournalState::default()
    };
    JournalState::default().assert_transition(&before, Slot(0), &Outcome::Noop);
}

/// The tail segment's postconditions hold against a state they did not
/// come from: a tail that went back is a bug.
#[test]
#[should_panic(expected = "a journal's tail segment never goes back")]
fn a_tail_segment_that_goes_back_is_a_bug() {
    let before = JournalState {
        segment: Segment::default().rolled_at(Slot(2)),
        ..JournalState::default()
    };
    JournalState::default().assert_segment(&before, Slot(3), &Outcome::Noop);
}

/// A `Roll` that reports another tail than the one after it is a bug.
#[test]
#[should_panic(expected = "a Roll reports the tail after it")]
fn a_roll_that_reports_another_tail_is_a_bug() {
    let after = JournalState {
        segment: Segment::default().rolled_at(Slot(2)),
        ..JournalState::default()
    };
    let other = Segment::default().rolled_at(Slot(4));
    after.assert_segment(&JournalState::default(), Slot(2), &Outcome::Rolled(other));
}

/// An ignored `Roll` that names another tail than the one it was judged
/// against is a bug.
#[test]
#[should_panic(expected = "an ignored Roll names the tail it was judged against")]
fn an_ignored_roll_that_names_another_tail_is_a_bug() {
    let other = Segment::default().rolled_at(Slot(4));
    JournalState::default().assert_segment(
        &JournalState::default(),
        Slot(5),
        &Outcome::RollIgnored(other),
    );
}

fn cut(next: u64, round: u64) -> Command {
    Command::Roll(Roll {
        next: SegmentId(next),
        replicas: Some(Keepers {
            set: ReplicaSet::new([NodeId(7)]),
            round: Ballot {
                round,
                node: NodeId(7),
            },
        }),
    })
}

/// D15 of §4.7.2: a fold that holds no record below the last move gives
/// the outcomes of a fold that holds each record (`OneAnswer` of
/// `specs/tla/segment-retry/`).
#[test]
fn a_retry_below_the_last_move_gets_one_answer_with_or_without_the_record() {
    let before = [set_leader(1, None), write(1, 0, &[b"a"]), cut(1, 1)];
    let after = [
        write(1, 1, &[b"b"]),
        write(1, 0, &[b"a"]),
        write(1, 0, &[b"x"]),
        write(1, 1, &[b"b"]),
        write(1, 1, &[b"y"]),
    ];
    let whole: Vec<Command> = before.iter().chain(&after).cloned().collect();
    let (state, outcomes) = fold(&whole);
    assert_eq!(state.moved_at, Seq(1));
    assert!(matches!(outcomes[3], Outcome::Accepted { .. }));
    let judged = state.view();
    assert_eq!(outcomes[4], Outcome::Moved(judged), "the same write");
    assert_eq!(outcomes[5], Outcome::Moved(judged), "another write");
    assert!(
        matches!(outcomes[6], Outcome::Duplicate { .. }),
        "a retry at the move reads a record of the new segment"
    );
    assert!(matches!(outcomes[7], Outcome::Refused(_)));

    // A member that joined one slot past the cut: the journal state there,
    // and no record below it.
    let (mut joined, _) = fold(&before);
    let mut held: Vec<Entry> = Vec::new();
    for (i, command) in after.iter().enumerate() {
        let slot = Slot(3 + u64::try_from(i).expect("a small index"));
        let outcome = joined.apply(WriterMode::Single, slot, command, |seq| {
            held.iter().find(|e| e.seq == seq)
        });
        if let (Outcome::Accepted { .. }, Command::Write(entry)) = (&outcome, command) {
            held.push(entry.clone());
        }
        assert_eq!(outcome, outcomes[3 + i], "slot {}", slot.0);
    }
    assert_eq!(joined, state);
}

#[test]
fn only_a_roll_that_names_machines_moves_the_position_of_the_last_move() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a"]),
        roll(1),
        write(1, 0, &[b"a"]),
        cut(3, 1),
        cut(2, 1),
        truncate(1, 1),
        write(1, 0, &[b"a"]),
    ]);
    assert!(
        matches!(outcomes[3], Outcome::Duplicate { .. }),
        "a Roll that names no machines moves nothing"
    );
    assert!(
        matches!(outcomes[4], Outcome::RollIgnored(_)),
        "an ignored Roll moves nothing"
    );
    assert_eq!(state.moved_at, Seq(1));
    assert_eq!(state.compared_from(), Seq(1));
    assert!(
        matches!(outcomes[7], Outcome::Truncated(_)),
        "a release wins over a move"
    );
}

#[test]
#[should_panic(expected = "the position of the last move never passes the next one")]
fn a_move_past_the_next_position_fails_the_invariants() {
    let state = JournalState {
        moved_at: Seq(1),
        replicas: Some(ReplicaSet::new([NodeId(7)])),
        ..JournalState::default()
    };
    state.assert_invariants();
}

#[test]
#[should_panic(expected = "a move is recorded only when a Roll named machines")]
fn a_move_with_no_named_machines_fails_the_invariants() {
    let state = JournalState {
        next_seq: Seq(1),
        moved_at: Seq(1),
        ..JournalState::default()
    };
    state.assert_invariants();
}

/// Only a valid `Roll` moves the position of the last move.
#[test]
#[should_panic(expected = "only a valid Roll moves the position of the last move")]
fn a_move_with_no_roll_is_a_bug() {
    let after = JournalState {
        next_seq: Seq(1),
        moved_at: Seq(1),
        replicas: Some(ReplicaSet::new([NodeId(7)])),
        ..JournalState::default()
    };
    let before = JournalState {
        moved_at: Seq(0),
        ..after.clone()
    };
    after.assert_moved(&before, &Outcome::Noop);
}
