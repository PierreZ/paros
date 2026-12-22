use paros_consensus::journal::Seq;

use super::{Fold, FoldError, Folded};
use crate::machine::StateMachine;
use crate::record::{Record, crc32c, run};

/// A sum of the numbers that the commands add.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Sum(u64);

impl StateMachine for Sum {
    type Command = u8;
    type Outcome = u64;

    fn encode(command: &u8) -> Vec<u8> {
        vec![*command]
    }

    fn decode(bytes: &[u8]) -> Option<u8> {
        match bytes {
            [n] => Some(*n),
            _ => None,
        }
    }

    fn apply(&mut self, _at: Seq, command: u8) -> u64 {
        self.0 += u64::from(command);
        self.0
    }

    fn checkpoint(&self) -> Vec<u8> {
        self.0.to_le_bytes().to_vec()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        Some(Self(u64::from_le_bytes(bytes.try_into().ok()?)))
    }
}

fn add(n: u8) -> Vec<u8> {
    Record::Command(vec![n]).encode().to_vec()
}

/// Folds `records` from the next position of `fold`, and returns the
/// outcome of each.
fn fold_all(fold: &mut Fold<Sum>, records: &[Vec<u8>]) -> Vec<Result<Folded<u64>, FoldError>> {
    records
        .iter()
        .map(|record| fold.apply(fold.next(), record))
        .collect()
}

fn run_of(covers_up_to: u64, sum: u64) -> Vec<Vec<u8>> {
    run(Seq(covers_up_to), &sum.to_le_bytes(), 3)
        .iter()
        .map(|r| r.encode().to_vec())
        .collect()
}

#[test]
fn commands_apply_in_order_and_a_record_of_no_format_is_void() {
    let mut fold = Fold::new(Sum::default());
    let folded = fold_all(
        &mut fold,
        &[
            add(2),
            b"junk".to_vec(),
            Record::Command(vec![1, 2]).encode().to_vec(),
            add(3),
        ],
    );
    assert_eq!(
        folded,
        vec![
            Ok(Folded::Applied(2)),
            Ok(Folded::Void),
            Ok(Folded::Void),
            Ok(Folded::Applied(5))
        ]
    );
    assert_eq!((fold.next(), fold.state()), (Seq(4), Some(&Sum(5))));
}

#[test]
fn a_fold_restored_from_a_checkpoint_equals_the_whole_fold() {
    let mut whole = Fold::new(Sum::default());
    let mut records = vec![add(4), add(6)];
    records.extend(run_of(2, 10));
    records.push(add(1));
    fold_all(&mut whole, &records);
    assert_eq!(whole.checkpoint(), Some(Seq(2)));

    let mut late = Fold::from_floor(Seq(2), Seq(100));
    assert_eq!(late.state(), None);
    fold_all(&mut late, &records[2..]);
    assert_eq!((late.next(), late.state()), (whole.next(), whole.state()));
    assert_eq!(late.checkpoint(), Some(Seq(2)));
}

#[test]
fn a_run_behind_other_records_is_not_taken() {
    let mut fold = Fold::new(Sum::default());
    let mut records = vec![add(4), add(6)];
    // The run says it covers below 1, but it lands at 2: position 1 would
    // be skipped.
    records.extend(run_of(1, 4));
    fold_all(&mut fold, &records);
    assert_eq!((fold.state(), fold.checkpoint()), (Some(&Sum(10)), None));
}

#[test]
fn a_command_inside_a_run_applies_and_stays_in_its_state() {
    // The run at 1 covers the command at 0. A command and a record of no
    // format land inside it, in a journal with many writers.
    let mut records = vec![add(7)];
    records.extend(run_of(1, 7));
    records.insert(3, add(1));
    records.insert(4, vec![9]);
    records.push(add(2));
    let mut whole = Fold::new(Sum::default());
    let folded = fold_all(&mut whole, &records);
    assert_eq!(folded[3], Ok(Folded::Applied(8)));
    assert_eq!(whole.state(), Some(&Sum(10)));
    assert_eq!(whole.checkpoint(), Some(Seq(1)));
    // A fold from the floor at 1 gets the same state.
    let mut late = Fold::<Sum>::from_floor(Seq(1), Seq(records.len() as u64));
    let folded = fold_all(&mut late, &records[1..]);
    assert!(folded.iter().all(Result::is_ok));
    assert_eq!(folded[2], Ok(Folded::InRun));
    assert_eq!(
        (late.state(), late.checkpoint()),
        (whole.state(), whole.checkpoint())
    );
}

#[test]
fn a_run_with_no_end_or_a_wrong_end_is_never_taken() {
    let mut fold = Fold::new(Sum::default());
    let mut records = run_of(0, 7);
    let end = records.pop().expect("a run ends");
    fold_all(&mut fold, &records);
    assert_eq!(fold.checkpoint(), None);

    let mut fold = Fold::new(Sum::default());
    let mut wrong = run_of(0, 7);
    wrong.pop();
    wrong.push(
        Record::End {
            covers_up_to: Seq(0),
            chunks: 99,
            checksum: crc32c(0, &7_u64.to_le_bytes()),
        }
        .encode()
        .to_vec(),
    );
    fold_all(&mut fold, &wrong);
    assert_eq!(fold.checkpoint(), None);

    let mut fold = Fold::new(Sum::default());
    let mut wrong = run_of(0, 7);
    wrong.pop();
    wrong.push(
        Record::End {
            covers_up_to: Seq(0),
            chunks: 3,
            checksum: 1,
        }
        .encode()
        .to_vec(),
    );
    fold_all(&mut fold, &wrong);
    assert_eq!(fold.checkpoint(), None);
    assert_ne!(end, wrong[wrong.len() - 1]);
}

#[test]
fn the_records_of_another_run_do_not_complete_the_open_one() {
    // Two writers, each with its run cut into several writes: the run of B
    // begins at 1, a command lands at 2, the run of A begins at 3, and
    // the chunks and the end of the run of B land after it. Taken by the
    // run of A, they would give a state that misses the command at 2.
    let mut records = vec![add(5)];
    let b = run_of(1, 5);
    records.push(b[0].clone());
    records.push(add(7));
    let a = run_of(3, 12);
    records.push(a[0].clone());
    records.extend(b[1..].iter().cloned());
    let mut fold = Fold::new(Sum::default());
    fold_all(&mut fold, &records);
    assert_eq!((fold.state(), fold.checkpoint()), (Some(&Sum(12)), None));
    // A new member from the floor at 3 takes nothing either.
    let mut late = Fold::<Sum>::from_floor(Seq(3), Seq(records.len() as u64));
    let folded = fold_all(&mut late, &records[3..]);
    assert!(folded.iter().any(Result::is_err));
    assert_eq!(late.state(), None);
}

#[test]
fn a_fold_from_a_floor_with_no_run_there_refuses_and_stays() {
    let mut fold = Fold::<Sum>::from_floor(Seq(3), Seq(9));
    assert_eq!(
        fold.apply(Seq(3), &add(1)),
        Err(FoldError::NoCheckpointAtFloor { at: Seq(3) })
    );
    assert_eq!(fold.next(), Seq(3));
    let records = run_of(3, 5);
    let mut wrong_end = Fold::<Sum>::from_floor(Seq(3), Seq(9));
    fold_all(&mut wrong_end, &records[..records.len() - 1]);
    let end = Record::End {
        covers_up_to: Seq(3),
        chunks: 99,
        checksum: 0,
    };
    assert_eq!(
        wrong_end.apply(wrong_end.next(), &end.encode()),
        Err(FoldError::NoCheckpointAtFloor { at: Seq(7) })
    );
}

#[test]
fn a_run_at_the_floor_that_does_not_end_before_the_truncate_is_refused() {
    // The journal ended at 9 when it was truncated to 3. The run at 3 has no
    // end below 9, and commands go on after it.
    let run = run_of(3, 5);
    let mut fold = Fold::<Sum>::from_floor(Seq(3), Seq(9));
    fold_all(&mut fold, &run[..run.len() - 1]);
    assert_eq!(fold.next(), Seq(7));
    assert_eq!(fold.apply(Seq(7), &add(1)), Ok(Folded::InRun));
    let refused = Err(FoldError::NoCheckpointAtFloor { at: Seq(8) });
    assert_eq!(fold.apply(Seq(8), &add(1)), refused);
    // The fold stays there, also for the end of the run.
    assert_eq!(fold.apply(Seq(8), &run[run.len() - 1]), refused);
    assert_eq!((fold.next(), fold.state()), (Seq(8), None));
}

#[test]
fn two_runs_that_cover_up_to_the_same_position_spoil_each_other() {
    let mut records = vec![add(5)];
    let (a, b) = (run_of(1, 5), run_of(1, 5));
    records.push(a[0].clone());
    records.push(b[0].clone());
    records.extend(a[1..].iter().cloned());
    records.extend(b[1..].iter().cloned());
    records.insert(4, b[1].clone());
    let mut fold = Fold::new(Sum::default());
    fold_all(&mut fold, &records);
    assert_eq!((fold.state(), fold.checkpoint()), (Some(&Sum(5)), None));
}

#[test]
#[should_panic(expected = "once, in order")]
fn a_record_out_of_order_is_a_programmer_error() {
    let mut fold = Fold::new(Sum::default());
    let _ = fold.apply(Seq(1), &add(1));
}
