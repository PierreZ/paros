use std::iter::once;

use paros_consensus::journal::Seq;

use super::{Fold, FoldError, Folded, OPEN_RUNS};
use crate::machine::StateMachine;
use crate::record::{MAGIC, Record, VERSION, crc32c, rest, run};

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
fn a_run_behind_other_records_is_taken_and_skips_none() {
    // The run covers the command at 0, and it lands at 3: the commands at 1
    // and 2 stand between.
    let mut records = vec![add(4), add(6), add(1)];
    records.extend(run_of(1, 4));
    records.push(add(2));
    let mut whole = Fold::new(Sum::default());
    fold_all(&mut whole, &records);
    // A fold that holds a state applies nothing again.
    assert_eq!(
        (whole.state(), whole.checkpoint()),
        (Some(&Sum(13)), Some(Seq(1)))
    );
    // A truncate to 1 keeps the two commands, and a new fold applies them.
    let mut late = Fold::<Sum>::from_floor(Seq(1), Seq(records.len() as u64));
    let folded = fold_all(&mut late, &records[1..]);
    assert!(folded.iter().all(Result::is_ok));
    assert_eq!(
        (late.state(), late.checkpoint()),
        (whole.state(), whole.checkpoint())
    );
}

#[test]
fn a_run_that_names_records_that_did_not_land_is_void() {
    let mut records = vec![add(4)];
    records.extend(run_of(3, 9));
    let mut fold = Fold::new(Sum::default());
    let folded = fold_all(&mut fold, &records);
    assert!(folded[1..].iter().all(|f| *f == Ok(Folded::Void)));
    assert_eq!((fold.state(), fold.checkpoint()), (Some(&Sum(4)), None));
}

#[test]
fn a_run_for_an_older_position_never_takes_the_checkpoint_back() {
    // The run for 1 begins, the run for 2 is whole, and then the one for 1
    // ends. A whole copy of the run for 1 comes last.
    let old = run_of(1, 5);
    let mut records = vec![add(5), add(7), old[0].clone()];
    records.extend(run_of(2, 12));
    records.extend(old[1..].iter().cloned());
    records.extend(old.iter().cloned());
    let mut whole = Fold::new(Sum::default());
    fold_all(&mut whole, &records);
    assert_eq!(
        (whole.state(), whole.checkpoint()),
        (Some(&Sum(12)), Some(Seq(2)))
    );
    // A fold from the floor at 2 misses the command at 1: the run for 1 is
    // not for it, before the run for 2 and after it.
    records.splice(2..2, old.iter().cloned());
    let mut late = Fold::<Sum>::from_floor(Seq(2), Seq(records.len() as u64));
    let folded = fold_all(&mut late, &records[2..]);
    assert!(folded.iter().all(Result::is_ok));
    assert_eq!(
        (late.state(), late.checkpoint()),
        (Some(&Sum(12)), Some(Seq(2)))
    );
}

#[test]
fn the_open_runs_have_a_bound_and_every_fold_drops_the_same_one() {
    // One run more than the bound begins, each one behind one command more.
    let first = run_of(1, 1);
    let mut records = vec![add(1), first[0].clone()];
    let mut runs = Vec::new();
    for sum in 2_u8.. {
        records.push(add(1));
        let run = run_of(records.len() as u64, u64::from(sum));
        records.push(run[0].clone());
        runs.push(run);
        if runs.len() == OPEN_RUNS {
            break;
        }
    }
    let mut whole = Fold::new(Sum::default());
    fold_all(&mut whole, &records);
    assert_eq!(whole.runs.len(), OPEN_RUNS);
    // The run for 1 is gone: its end does nothing, in an old fold and in one
    // from the floor at 1. The next run is still whole.
    records.extend(first[1..].iter().cloned());
    let ended = records.len();
    records.extend(runs[0][1..].iter().cloned());
    fold_all(&mut whole, &records[ended - first.len() + 1..ended]);
    assert_eq!(whole.checkpoint(), None);
    fold_all(&mut whole, &records[ended..]);
    assert_eq!(whole.checkpoint(), Some(Seq(3)));
    let mut late = Fold::<Sum>::from_floor(Seq(1), Seq(records.len() as u64));
    fold_all(&mut late, &records[1..ended]);
    assert_eq!((late.state(), late.checkpoint()), (None, None));
    fold_all(&mut late, &records[ended..]);
    assert_eq!(
        (late.state(), late.checkpoint()),
        (whole.state(), whole.checkpoint())
    );
}

#[test]
fn a_new_fold_takes_the_first_whole_run_above_the_floor() {
    // The run for the floor at 1 never ends, and the one for 3 is whole: its
    // state holds the command at 2.
    let mut records = vec![add(5), run_of(1, 5)[0].clone(), add(7)];
    records.extend(run_of(3, 12));
    let mut late = Fold::<Sum>::from_floor(Seq(1), Seq(records.len() as u64));
    fold_all(&mut late, &records[1..]);
    assert_eq!(
        (late.state(), late.checkpoint()),
        (Some(&Sum(12)), Some(Seq(3)))
    );
}

#[test]
fn a_run_that_never_ends_goes_away_with_the_next_one() {
    let mut records = vec![add(5)];
    records.extend(run_of(1, 5).into_iter().take(2));
    records.push(add(7));
    let covers = records.len() as u64;
    let mut fold = Fold::new(Sum::default());
    fold_all(&mut fold, &records);
    assert_eq!(fold.runs.len(), 1);
    fold_all(&mut fold, &run_of(covers, 12));
    assert_eq!((fold.runs.len(), fold.checkpoint()), (0, Some(Seq(covers))));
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
            length: 99,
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
            length: 8,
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
fn two_runs_that_overlap_are_both_whole() {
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
    assert_eq!(
        (fold.state(), fold.checkpoint()),
        (Some(&Sum(12)), Some(Seq(1)))
    );
    records.extend(a[1..].iter().cloned());
    fold_all(&mut fold, &records[records.len() - a.len() + 1..]);
    assert_eq!(
        (fold.state(), fold.checkpoint()),
        (Some(&Sum(12)), Some(Seq(3)))
    );
    // A new member gets the same state from each floor.
    for floor in [1, 3] {
        let end = Seq(records.len() as u64);
        let mut late = Fold::<Sum>::from_floor(Seq(floor), end);
        let from = usize::try_from(floor).expect("a small position");
        fold_all(&mut late, &records[from..]);
        assert_eq!(
            (late.state(), late.checkpoint()),
            (Some(&Sum(12)), Some(Seq(3)))
        );
    }
}

#[test]
fn a_fold_from_a_floor_with_no_run_there_refuses_and_stays() {
    let mut fold = Fold::<Sum>::from_floor(Seq(3), Seq(5));
    assert_eq!(fold.apply(Seq(3), &add(1)), Ok(Folded::InRun));
    assert_eq!(
        fold.apply(Seq(4), &add(1)),
        Err(FoldError::NoCheckpointAtFloor { at: Seq(4) })
    );
    assert_eq!(fold.next(), Seq(4));
    let records = run_of(3, 5);
    let mut wrong_end = Fold::<Sum>::from_floor(Seq(3), Seq(8));
    fold_all(&mut wrong_end, &records[..records.len() - 1]);
    let end = Record::End {
        covers_up_to: Seq(3),
        length: 99,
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

/// The records of a run that a member cut into chunks of `chunk` bytes.
fn cut_run(covers_up_to: u64, sum: u64, chunk: usize) -> Vec<Vec<u8>> {
    run(Seq(covers_up_to), &sum.to_le_bytes(), chunk)
        .iter()
        .map(|r| r.encode().to_vec())
        .collect()
}

#[test]
fn a_copy_of_a_record_of_a_run_changes_nothing() {
    // Each prefix of the run goes again after each record, as when a write
    // with no answer lands late.
    let run = run_of(1, 5);
    let mut records = vec![add(5)];
    for ends in 1..=run.len() {
        records.push(run[ends - 1].clone());
        if ends < run.len() {
            records.extend(run[..ends].iter().cloned());
        }
    }
    records.extend(run.iter().cloned());
    let mut fold = Fold::new(Sum::default());
    let folded = fold_all(&mut fold, &records);
    let taken = Ok(Folded::Taken {
        covers_up_to: Seq(1),
    });
    assert_eq!(folded.iter().filter(|f| **f == taken).count(), 1);
    assert_eq!(
        (fold.state(), fold.checkpoint()),
        (Some(&Sum(5)), Some(Seq(1)))
    );
}

#[test]
fn a_run_goes_on_from_the_bytes_that_landed() {
    let run = run_of(1, 5);
    let mut fold = Fold::new(Sum::default());
    fold_all(&mut fold, &[add(5)]);
    assert_eq!(fold.landed(Seq(1)), None);
    // The second chunk is lost: the others count, and the end does not.
    fold_all(&mut fold, &[run[0].clone(), run[1].clone()]);
    fold_all(&mut fold, &run[3..]);
    assert_eq!(
        (
            fold.landed(Seq(1)).map(|run| run.gaps(8)),
            fold.checkpoint()
        ),
        (Some(once(3..6).collect()), None)
    );
    let rest = rest(Seq(1), &5_u64.to_le_bytes(), once(3..6), 2);
    let rest: Vec<_> = rest.iter().map(|r| r.encode().to_vec()).collect();
    fold_all(&mut fold, &rest);
    assert_eq!(
        (fold.landed(Seq(1)), fold.checkpoint()),
        (None, Some(Seq(1)))
    );
}

#[test]
fn two_members_that_write_the_same_run_end_it_together() {
    // The two cut the state in other sizes, and their records alternate.
    for (first, second) in [(3, 3), (3, 2), (2, 3), (1, 8), (8, 1)] {
        let (a, b) = (cut_run(1, 5, first), cut_run(1, 5, second));
        let mut records = vec![add(5)];
        for index in 0..a.len().max(b.len()) {
            records.extend(a.get(index).cloned());
            records.extend(b.get(index).cloned());
        }
        let mut fold = Fold::new(Sum::default());
        fold_all(&mut fold, &records);
        assert_eq!(fold.checkpoint(), Some(Seq(1)), "{first} and {second}");
    }
}

#[test]
fn a_run_with_the_bytes_of_another_program_is_not_taken() {
    // Each of the two runs is whole, and the bytes of the wrong one landed
    // first. The next run is not touched.
    let (wrong, right) = (run_of(1, 9), run_of(1, 5));
    let mut records = vec![add(5), wrong[0].clone(), wrong[1].clone()];
    records.extend(right);
    let mut fold = Fold::new(Sum::default());
    fold_all(&mut fold, &records);
    assert_eq!((fold.landed(Seq(1)), fold.checkpoint()), (None, None));
    let covers = records.len() as u64;
    fold_all(&mut fold, &run_of(covers, 5));
    assert_eq!(fold.checkpoint(), Some(Seq(covers)));
}

#[test]
#[should_panic(expected = "once, in order")]
fn a_record_out_of_order_is_a_programmer_error() {
    let mut fold = Fold::new(Sum::default());
    let _ = fold.apply(Seq(1), &add(1));
}

/// Numbers that look random, from a seed.
struct Draws(u64);

impl Draws {
    fn below(&mut self, end: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        usize::try_from((self.0 >> 33) % end as u64).unwrap_or(0)
    }
}

/// A record of a run for one of three positions, 16 records apart: a `Begin`, an `End`, or a
/// piece of any size at any place. At times it holds other bytes, or stands
/// past the end. `states` holds the state at each position.
fn piece_of_a_run(draws: &mut Draws, states: &[u64]) -> Record {
    let last = (states.len() - 1) / 16;
    let covers = 16 * last.saturating_sub(draws.below(3));
    let (covers_up_to, state) = (Seq(covers as u64), states[covers].to_le_bytes());
    match draws.below(8) {
        0 | 1 => Record::Begin { covers_up_to },
        2 | 3 => Record::End {
            covers_up_to,
            length: 8,
            checksum: crc32c(0, &state),
        },
        _ => {
            let (from, foreign) = (draws.below(8), draws.below(40) == 0);
            let to = from + 1 + draws.below(8 - from);
            Record::Chunk {
                covers_up_to,
                offset: if foreign { from + 4 } else { from } as u64,
                bytes: state[from..to].to_vec(),
            }
        }
    }
}

/// Each run that a fold from the start takes, a fold from its floor takes too,
/// and both hold the same state from there on: with pieces of any size, copies
/// and foreign pieces, in any order.
#[test]
fn folds_from_the_start_and_from_a_floor_take_the_same_runs() {
    let mut taken = 0;
    for seed in 0..2_000 {
        let mut draws = Draws(seed);
        let (mut fold, mut states) = (Fold::new(Sum::default()), vec![0]);
        let mut records = Vec::new();
        let mut runs = Vec::new();
        for at in 0..120_u64 {
            let record = if draws.below(12) == 0 {
                add(1 + u8::try_from(draws.below(200)).unwrap())
            } else {
                piece_of_a_run(&mut draws, &states).encode().to_vec()
            };
            if let Ok(Folded::Taken { covers_up_to }) = fold.apply(Seq(at), &record) {
                runs.push((covers_up_to, Seq(at + 1)));
            }
            records.push(record);
            states.push(fold.state().unwrap().0);
        }
        taken += runs.len();
        for (floor, end) in runs {
            let mut late = Fold::from_floor(floor, end);
            let from = usize::try_from(floor.0).unwrap();
            for folded in fold_all(&mut late, &records[from..]) {
                folded.unwrap();
            }
            assert_eq!(late.state(), fold.state(), "seed {seed}, floor {floor:?}");
            assert_eq!(late.checkpoint(), fold.checkpoint(), "seed {seed}");
        }
    }
    assert!(taken > 1_000, "only {taken} runs");
}

/// A [`Sum`] that counts only when it holds every record.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Whole(Sum);

impl StateMachine for Whole {
    type Command = u8;
    type Outcome = u64;

    const READS_ALL: bool = true;

    fn encode(command: &u8) -> Vec<u8> {
        Sum::encode(command)
    }

    fn decode(bytes: &[u8]) -> Option<u8> {
        Sum::decode(bytes)
    }

    fn apply(&mut self, at: Seq, command: u8) -> u64 {
        self.0.apply(at, command)
    }

    fn checkpoint(&self) -> Vec<u8> {
        self.0.checkpoint()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        Sum::restore(bytes).map(Self)
    }
}

/// Folds `records` from `fold` on: the last one stops it, each time.
fn stops_at_the_last(mut fold: Fold<Whole>, records: &[Vec<u8>]) {
    let (last, before) = records.split_last().expect("a record");
    for record in before {
        let folded = fold.apply(fold.next(), record);
        assert!(folded.is_ok(), "{folded:?}");
    }
    let (at, state) = (fold.next(), fold.state().cloned());
    for _ in 0..2 {
        assert_eq!(fold.apply(at, last), Err(FoldError::Unreadable { at }));
        assert_eq!((fold.next(), fold.state()), (at, state.as_ref()));
    }
}

#[test]
fn a_fold_that_reads_all_stops_at_a_record_that_it_cannot_read() {
    let mut newer = add(1);
    newer[MAGIC.len()] = VERSION + 1;
    let unknown = Record::Command(vec![1, 2]).encode().to_vec();
    for record in [b"junk".to_vec(), newer, unknown] {
        let records = [add(2), record];
        stops_at_the_last(Fold::new(Whole::default()), &records);
        // A fold with no state yet stops there too.
        stops_at_the_last(Fold::from_floor(Seq(1), Seq(100)), &records);
    }
}

#[test]
fn a_fold_that_reads_all_stops_at_a_whole_checkpoint_of_no_state() {
    let checkpoint = run(Seq(1), b"a newer state", 4);
    let mut records = vec![add(2)];
    records.extend(checkpoint.iter().map(|one| one.encode().to_vec()));
    stops_at_the_last(Fold::new(Whole::default()), &records);
    stops_at_the_last(Fold::from_floor(Seq(1), Seq(100)), &records[1..]);
}

#[test]
fn a_fold_that_reads_all_passes_over_a_run_with_a_wrong_checksum() {
    let mut records = vec![add(2)];
    records.extend(run_of(1, 2));
    let end = Record::End {
        covers_up_to: Seq(1),
        length: 8,
        checksum: 0,
    };
    *records.last_mut().expect("an end") = end.encode().to_vec();
    records.push(add(3));
    let mut fold = Fold::new(Whole::default());
    for record in &records {
        assert!(fold.apply(fold.next(), record).is_ok());
    }
    assert_eq!(
        (fold.state(), fold.checkpoint()),
        (Some(&Whole(Sum(5))), None)
    );
}
