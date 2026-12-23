//! The orders that [`Reading`] names, against small journals.

use paros_consensus::Value;
use paros_consensus::journal::JournalView;
use paros_replicated_state_machine::StateMachine;
use paros_replicated_state_machine::fold::{Fold, Folded};
use paros_replicated_state_machine::record::run;

use super::*;

const COMMAND: Record = Record::Command(Vec::new());

fn whole(covers: u64) -> Vec<Record> {
    run(Seq(covers), b"a state", 8)
}

fn read(reading: &mut Reading, from: u64, records: &[Record]) -> Seen {
    let records: Vec<Value> = records.iter().map(Record::encode).collect();
    let view = JournalView {
        leader: None,
        next_seq: Seq(from + records.len() as u64),
        first_seq: Seq(from),
    };
    reading.page(&Page {
        from: Seq(from),
        records,
        view,
    })
}

#[test]
fn a_second_run_for_a_taken_position_names_nothing() {
    let records = [vec![COMMAND], whole(1), whole(1)].concat();
    let seen = read(&mut Reading::default(), 0, &records);
    assert_eq!(seen.taken, [(Seq(1), BTreeSet::new())]);
    assert!(seen.voided.is_empty());
}

#[test]
fn a_run_that_never_ends_is_passed_by_a_higher_one() {
    let dead = Record::Begin {
        covers_up_to: Seq(1),
    };
    let records = [
        vec![COMMAND, dead],
        whole(2),
        vec![COMMAND, COMMAND],
        whole(7),
    ]
    .concat();
    let seen = read(&mut Reading::default(), 0, &records);
    let across = BTreeSet::from([ACROSS]);
    assert_eq!(seen.taken, [(Seq(2), across), (Seq(7), BTreeSet::new())]);
    assert_eq!(seen.inside, [0; 0]);
}

#[test]
fn a_run_that_ends_after_a_higher_one_is_an_older_one() {
    let mut old = whole(1);
    let end = old.split_off(2);
    let records = [vec![COMMAND], old, whole(3), end].concat();
    let seen = read(&mut Reading::default(), 0, &records);
    assert_eq!(seen.taken, [(Seq(3), BTreeSet::from([ACROSS]))]);
    assert_eq!(seen.voided, BTreeSet::from([OLDER]));
}

#[test]
fn a_reader_from_a_floor_names_the_commands_before_its_run() {
    let mut reading = Reading::default();
    let first = read(&mut reading, 5, &[COMMAND]);
    assert_eq!(first.before, [0]);
    // The run for a position below the floor is void.
    let records = [whole(4), whole(5)].concat();
    let seen = read(&mut reading, 6, &records);
    let orders = BTreeSet::from([BEHIND, LATE_START]);
    assert_eq!(seen.taken, [(Seq(5), orders)]);
}

#[test]
fn one_run_too_many_drops_the_lowest() {
    let begins: Vec<Record> = (0..=OPEN_RUNS as u64)
        .map(|covers| Record::Begin {
            covers_up_to: Seq(covers),
        })
        .collect();
    let mut reading = Reading::default();
    let seen = read(&mut reading, 0, &begins);
    assert_eq!(seen.voided, BTreeSet::from([CROWDED]));
    assert!(!reading.open.contains_key(&Seq(0)));
    assert_eq!(reading.open.len(), OPEN_RUNS);
    // No member wrote a part of these runs.
    assert_eq!(read(&mut reading, 5, &[COMMAND]).inside, [0; 0]);
}

#[test]
fn a_command_after_a_chunk_of_a_member_is_inside() {
    let mut start = whole(0);
    let end = start.split_off(2);
    let records = [start, vec![COMMAND], end].concat();
    let seen = read(&mut Reading::default(), 0, &records);
    assert_eq!(seen.inside, [2]);
    assert_eq!(seen.taken, [(Seq(0), BTreeSet::from([INSIDE]))]);
}

#[test]
fn a_run_that_holds_no_state_is_not_taken() {
    let records = run(Seq(0), NO_STATE, 8);
    let seen = read(&mut Reading::default(), 0, &records);
    assert_eq!(seen.taken, []);
}

#[test]
fn a_new_floor_forgets_the_runs_below_it() {
    let mut reading = Reading::default();
    let begin = Record::Begin {
        covers_up_to: Seq(1),
    };
    read(&mut reading, 0, &[vec![COMMAND, begin], whole(2)].concat());
    assert_eq!(reading.last, Some(Seq(2)));
    let seen = read(&mut reading, 9, &whole(9));
    assert_eq!(seen.taken, [(Seq(9), BTreeSet::new())]);
    assert_eq!(seen.voided, BTreeSet::new());
}

/// A state machine whose checkpoint is always the same bytes.
struct Same;

impl StateMachine for Same {
    type Command = ();
    type Outcome = ();

    fn encode((): &()) -> Vec<u8> {
        Vec::new()
    }

    fn decode(_: &[u8]) -> Option<()> {
        Some(())
    }

    fn apply(&mut self, _: Seq, (): ()) {}

    fn checkpoint(&self) -> Vec<u8> {
        b"a state".to_vec()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        (bytes == b"a state").then_some(Self)
    }
}

/// A log of `length` records: commands and the parts of runs for the last
/// few positions, cut in several sizes, in an order that `next` draws.
fn mixed_log(length: u64, next: &mut impl FnMut(u64) -> u64) -> Vec<Record> {
    let mut log = Vec::new();
    while (log.len() as u64) < length {
        let at = log.len() as u64;
        let covers = at.saturating_sub(next(8));
        let bytes = if next(8) == 0 { NO_STATE } else { b"a state" };
        let parts = run(Seq(covers), bytes, usize::try_from(next(4) + 2).unwrap());
        match next(6) {
            0 => log.push(COMMAND),
            1 => log.extend(parts),
            // A part of a run, from any record on.
            _ => {
                let from = usize::try_from(next(parts.len() as u64)).unwrap();
                let count = usize::try_from(next(3) + 1).unwrap();
                log.extend(parts.into_iter().skip(from).take(count));
            }
        }
    }
    log
}

#[test]
fn the_reading_takes_the_runs_that_the_fold_takes() {
    let mut state = 1_u64;
    let mut next = |below: u64| {
        // A linear congruential generator: the test needs no more.
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % below
    };
    let mut taken = 0;
    for _ in 0..2_000 {
        let log = mixed_log(60, &mut next);
        let mut fold = Fold::new(Same);
        let by_fold: Vec<Seq> = (0..)
            .zip(&log)
            .filter_map(|(at, record)| {
                match fold.apply(Seq(at), record.encode().as_bytes()).unwrap() {
                    Folded::Taken { covers_up_to } => Some(covers_up_to),
                    _ => None,
                }
            })
            .collect();
        let seen = read(&mut Reading::default(), 0, &log);
        let by_reading: Vec<Seq> = seen.taken.iter().map(|(covers, _)| *covers).collect();
        assert_eq!(by_reading, by_fold, "{log:?}");
        taken += by_fold.len();
    }
    assert!(taken > 2_000, "the logs hold runs to take: {taken}");
}
