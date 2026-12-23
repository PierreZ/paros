//! The orders that [`Reading`] names, against small journals.

use paros_consensus::Value;
use paros_consensus::journal::JournalView;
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
