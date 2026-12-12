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

    let mut late = Fold::from_floor(Seq(2));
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
fn a_record_inside_a_run_drops_it() {
    let mut fold = Fold::new(Sum::default());
    let mut records = run_of(0, 7);
    records.insert(2, add(1));
    fold_all(&mut fold, &records);
    assert_eq!((fold.state(), fold.checkpoint()), (Some(&Sum(1)), None));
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
fn a_fold_from_a_floor_with_no_run_there_refuses_and_stays() {
    let mut fold = Fold::<Sum>::from_floor(Seq(3));
    assert_eq!(
        fold.apply(Seq(3), &add(1)),
        Err(FoldError::NoCheckpointAtFloor { at: Seq(3) })
    );
    assert_eq!(fold.next(), Seq(3));
    let records = run_of(3, 5);
    let mut no_end = Fold::<Sum>::from_floor(Seq(3));
    fold_all(&mut no_end, &records[..records.len() - 1]);
    assert_eq!(
        no_end.apply(no_end.next(), &add(1)),
        Err(FoldError::NoCheckpointAtFloor { at: Seq(7) })
    );
}

#[test]
#[should_panic(expected = "once, in order")]
fn a_record_out_of_order_is_a_programmer_error() {
    let mut fold = Fold::new(Sum::default());
    let _ = fold.apply(Seq(1), &add(1));
}
