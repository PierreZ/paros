use super::{AcceptorWrite, MustSync, WriteOp, assert_learns_before_chosen_index};
use crate::journal::{Command, Entry, LeaderUuid, Seq};
use crate::types::{Ballot, NodeId, Slot, Value};

fn ballot() -> Ballot {
    Ballot {
        round: 1,
        node: NodeId(0),
        step: 0,
    }
}

fn append(slot: u64) -> WriteOp {
    WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
        slot: Slot(slot),
        ballot: ballot(),
        value: crate::test_support::write_command(Entry {
            leader: LeaderUuid(1),
            seq: Seq(1),
            records: vec![Value::from(vec![7])],
        }),
    })
}

fn promise() -> WriteOp {
    WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot()))
}

#[test]
fn promise_and_accept_need_fsync_learning_does_not() {
    assert!(promise().needs_sync());
    assert!(append(0).needs_sync());
    assert!(WriteOp::AcceptorFloor(Slot(1)).needs_sync());
    assert!(WriteOp::Report(Slot(1)).needs_sync());
    assert!(!WriteOp::SetChosenIndex(Slot(0)).needs_sync());
    assert!(!learned(0).needs_sync());
    assert!(
        WriteOp::Truncate {
            first: Slot(1),
            sealed: crate::journal::state::JournalState::default()
        }
        .needs_sync()
    );
}

fn learned(slot: u64) -> WriteOp {
    WriteOp::Learned {
        slot: Slot(slot),
        ballot: ballot(),
        command: Command::Noop,
    }
}

fn trimmed_to(point: u64) -> WriteOp {
    WriteOp::TrimmedTo {
        point: Slot(point),
        state: crate::journal::state::JournalState::default(),
    }
}

/// A batch that only learns and moves the chosen index, or that writes
/// nothing, carries no promise and no vote. It can use a relaxed write.
#[test]
fn a_batch_without_a_vote_or_a_floor_is_relaxed() {
    assert_eq!(MustSync::for_batch(&[]), MustSync::Relaxed);
    assert_eq!(
        MustSync::for_batch(&[
            learned(1),
            WriteOp::SetChosenIndex(Slot(1)),
            learned(2),
            WriteOp::SetChosenIndex(Slot(2)),
        ]),
        MustSync::Relaxed
    );
}

/// One op that needs an fsync makes the full batch need an fsync, at any
/// position in the batch.
#[test]
fn one_synced_op_makes_the_batch_synced() {
    for op in [promise(), append(3), trimmed_to(4)] {
        let first = [op.clone(), WriteOp::SetChosenIndex(Slot(3))];
        let last = [WriteOp::SetChosenIndex(Slot(3)), op];
        assert_eq!(MustSync::for_batch(&first), MustSync::Sync);
        assert_eq!(MustSync::for_batch(&last), MustSync::Sync);
    }
}

#[test]
fn a_learn_before_its_chosen_index_passes_the_order_check() {
    assert_learns_before_chosen_index(&[
        learned(3),
        WriteOp::SetChosenIndex(Slot(3)),
        learned(5),
        WriteOp::SetChosenIndex(Slot(4)),
    ]);
}

#[test]
#[should_panic(expected = "a learned record comes before the chosen index that covers it")]
fn a_learn_after_the_chosen_index_that_covers_it_fails_the_order_check() {
    assert_learns_before_chosen_index(&[WriteOp::SetChosenIndex(Slot(3)), learned(3)]);
}
