//! Each judge on histories written by hand: the correct one is green, and
//! each broken one is red in the judge of its rule, and in no other.

use std::collections::BTreeMap;

use election_sim::event::{Act, Event, Life, Turn};
use election_sim::judge::{Run, may_end, reds};
use election_sim::truth::Truth;

fn join(life: Life) -> Act {
    Act::Join {
        candidate: life.into(),
        life,
    }
}

fn renew(session: u64, number: u64) -> Act {
    Act::Renew { session, number }
}

/// Life 1 leads in term 0, life 2 waits, life 3 comes later. The session of
/// life 1 ends at 4, so life 2 leads in term 4 and stays.
fn records() -> Vec<Act> {
    let mut records = vec![
        join(1),
        renew(0, 1),
        join(2),
        renew(2, 1),
        Act::Expire {
            session: 0,
            last: 1,
        },
        join(3),
    ];
    // Two checkpoints of the quiet tail.
    for covers in [6, 16] {
        records.extend([Act::Begin { covers }, Act::Other, Act::End { covers }]);
        records.extend((0..7).map(|_| Act::Other));
    }
    records
}

fn leader(at: u64, member: usize, since: usize, turn: Option<Turn>, position: u64) -> Event {
    Event::Leader {
        at,
        member,
        since,
        turn,
        position,
    }
}

fn journal(at: u64, first: u64, next: u64) -> Event {
    Event::Journal { at, first, next }
}

const FIRST: Turn = (0, 1);
const SECOND: Turn = (4, 2);

/// Two members, and the new candidate is member 2. The lease takes 1 s, the
/// timeout 2 s, and a checkpoint 10 records.
fn good() -> Vec<Event> {
    let mut events = vec![
        Event::Election {
            count: 2,
            lease: 1_000,
            timeout: 2_000,
            checkpoint_every: 10,
        },
        Event::Boot(0),
        Event::Won {
            at: 100,
            since: 2,
            turn: FIRST,
            position: 1,
        },
        Event::Believes {
            at: 200,
            turn: FIRST,
        },
        Event::State {
            member: 0,
            position: 3,
            digest: 7,
        },
        Event::State {
            member: 1,
            position: 3,
            digest: 7,
        },
        leader(2_500, 1, 6, Some(SECOND), 5),
        Event::Won {
            at: 2_600,
            since: 6,
            turn: SECOND,
            position: 5,
        },
        journal(2_700, 0, 6),
        Event::Quiet,
        journal(2_900, 0, 8),
        journal(3_000, 6, 16),
        Event::NewCandidate { first: 6 },
        journal(4_000, 16, 26),
    ];
    for at in (3_000..=9_000).step_by(500) {
        let since = events.len();
        events.push(Event::Believes { at, turn: SECOND });
        for member in 0..3 {
            events.push(leader(at, member, since, Some(SECOND), 26));
        }
    }
    events
}

fn judged(events: &[Event], records: &[Act]) -> Vec<String> {
    judged_at(events, records, 2_400)
}

/// The judges when the record 4, which ends the first session, was first
/// seen at `end`.
fn judged_at(events: &[Event], records: &[Act], end: u64) -> Vec<String> {
    let records: BTreeMap<u64, Act> = (0..).zip(records.iter().copied()).collect();
    let seen = records
        .keys()
        .map(|at| (*at, if *at < 4 { 100 } else { end }));
    reds(Run {
        events,
        records: &records,
        seen: &seen.collect(),
    })
}

/// Fails unless `judge` alone is red, for the reason `why`.
#[track_caller]
fn red(events: &[Event], records: &[Act], judge: &str, why: &str) {
    let reds = judged(events, records);
    assert!(
        reds.len() == 1 && reds[0].starts_with(&format!("judge {judge}: ")),
        "{reds:?}"
    );
    assert!(reds[0].contains(why), "{reds:?}");
}

/// The correct history, with `event` before the quiet tail.
fn before_the_tail(event: Event) -> Vec<Event> {
    let mut events = good();
    let quiet = events.iter().position(|e| *e == Event::Quiet);
    events.insert(quiet.expect("the tail starts"), event);
    events
}

/// The correct history without the events that `drops` names.
fn without(drops: impl Fn(&Event) -> bool) -> Vec<Event> {
    good().into_iter().filter(|event| !drops(event)).collect()
}

#[test]
fn a_correct_history_is_green() {
    assert_eq!(judged(&good(), &records()), Vec::<String>::new());
}

#[test]
fn two_states_at_one_position_turn_agreement_red() {
    let events = before_the_tail(Event::State {
        member: 1,
        position: 3,
        digest: 8,
    });
    red(&events, &records(), "agreement", "two states at position 3");
}

#[test]
fn a_leader_that_the_records_do_not_give_turns_truth_red() {
    // Position 3 is below the end of the first session.
    let events = before_the_tail(leader(2_700, 0, 8, Some(SECOND), 3));
    red(&events, &records(), "truth", "the records give");
    let events = before_the_tail(leader(2_700, 0, 8, Some(SECOND), 99));
    red(&events, &records(), "truth", "nobody read the records");
}

#[test]
fn a_term_with_two_holders_turns_terms_red() {
    let events = before_the_tail(leader(2_700, 0, 8, Some((4, 3)), 5));
    let reds = judged(&events, &records());
    assert!(
        reds.iter().any(|red| red.contains("two holders")),
        "{reds:?}"
    );
}

#[test]
fn a_call_that_names_an_old_term_turns_terms_red() {
    // The answer was true at position 3, and the call started after term 4
    // was known.
    let events = before_the_tail(leader(2_700, 0, 8, Some(FIRST), 3));
    red(&events, &records(), "terms", "was known before it started");
    // A call that started before is allowed to be late.
    let events = before_the_tail(leader(2_700, 0, 3, Some(FIRST), 3));
    assert_eq!(judged(&events, &records()), Vec::<String>::new());
}

#[test]
fn a_term_that_its_holder_gave_up_turns_terms_red() {
    let mut events = good();
    events.insert(
        4,
        Event::Resigned {
            life: 1,
            turn: Some(FIRST),
            known: 0,
            position: 1,
        },
    );
    events.insert(5, leader(300, 1, 5, Some(FIRST), 1));
    red(&events, &records(), "terms", "had given it up");
}

#[test]
fn a_leader_that_believes_for_too_long_turns_learns_red() {
    // Term 4 is known at 2,500 ms, and the lease takes 1,000 ms.
    let late = |at| before_the_tail(Event::Believes { at, turn: FIRST });
    assert_eq!(judged(&late(3_500), &records()), Vec::<String>::new());
    red(
        &late(3_800),
        &records(),
        "learns",
        "still believes in term 0",
    );
}

#[test]
fn a_renewal_of_a_member_that_cannot_read_turns_reads_red() {
    // The lease takes 1,000 ms.
    let renews = |read| {
        before_the_tail(Event::Renews {
            at: 2_600,
            member: 0,
            read,
        })
    };
    let good = judged(&renews(Some(1_600)), &records());
    assert_eq!(good, Vec::<String>::new());
    red(&renews(Some(1_300)), &records(), "reads", "member 0 renews");
    red(&renews(None), &records(), "reads", "member 0 renews");
}

#[test]
fn a_candidate_that_resigned_with_an_open_session_turns_truth_red() {
    // The join of life 2 is at 2, and its session never ends.
    let resigned = |known| {
        before_the_tail(Event::Resigned {
            life: 2,
            turn: None,
            known,
            position: 6,
        })
    };
    red(&resigned(3), &records(), "truth", "its session 2 is open");
    // A join that was not known when the call started can land after it.
    assert_eq!(judged(&resigned(2), &records()), Vec::<String>::new());
}

#[test]
fn a_session_that_is_ended_too_early_turns_patient_red() {
    // The timeout is 2,000 ms, and the last record was seen at 100 ms.
    let reds = judged_at(&good(), &records(), 1_600);
    assert_eq!(reds.len(), 1, "{reds:?}");
    assert!(reds[0].starts_with("judge patient: a candidate ended session 0 1500 ms"));
    // The nemesis writes what a candidate with a fast clock writes.
    let forged = before_the_tail(Event::Forged {
        session: 0,
        last: 1,
    });
    assert_eq!(judged_at(&forged, &records(), 1_600), Vec::<String>::new());
}

#[test]
fn a_broken_contract_is_red() {
    let events = before_the_tail(Event::Broken(1, "a lead ended".into()));
    red(&events, &records(), "contract", "member 1: a lead ended");
}

#[test]
fn a_leader_that_changes_in_the_tail_turns_stays_red() {
    let late =
        |event: &Event| matches!(event, Event::Leader { at, .. } if (3_000..6_000).contains(at));
    red(&without(late), &records(), "stays", "with no change");
}

#[test]
fn no_leader_at_the_end_turns_stays_red() {
    let mut records = records();
    records.extend([Act::Resign { session: 2 }, Act::Resign { session: 5 }]);
    let mut events = good();
    events.push(leader(9_100, 0, 20, None, 28));
    red(&events, &records, "stays", "nobody leads at the end");
}

#[test]
fn a_member_that_learns_nothing_turns_stays_red() {
    let deaf = |event: &Event| matches!(event, Event::Leader { at, member: 0, .. } if *at > 3_000);
    red(
        &without(deaf),
        &records(),
        "stays",
        "member 0 does not learn",
    );
    // A member that stopped for good learns nothing.
    let mut events = without(deaf);
    events.insert(1, Event::Gone(0));
    assert_eq!(judged(&events, &records()), Vec::<String>::new());
    // Nor does the new candidate when it is silent.
    let new = |event: &Event| matches!(event, Event::Leader { member: 2, .. });
    red(
        &without(new),
        &records(),
        "stays",
        "member 2 does not learn",
    );
}

#[test]
fn a_dead_leader_turns_stays_red() {
    let dead = |event: &Event| matches!(event, Event::Believes { at, .. } if *at > 3_000);
    red(
        &without(dead),
        &records(),
        "stays",
        "believe that they lead",
    );
}

#[test]
fn a_journal_that_does_not_get_shorter_turns_short_red() {
    let cut = |event: &Event| matches!(event, Event::Journal { first: 16, .. });
    red(&without(cut), &records(), "short", "let records go");
    let mut events = good();
    events.push(journal(9_000, 16, 47));
    red(&events, &records(), "short", "ends with 31 records");
}

#[test]
fn a_new_candidate_with_no_checkpoint_turns_short_red() {
    let new = |event: &Event| matches!(event, Event::NewCandidate { .. });
    red(&without(new), &records(), "short", "no new candidate");
    let mut events = without(new);
    events.push(Event::NewCandidate { first: 0 });
    red(
        &events,
        &records(),
        "short",
        "did not start from a checkpoint",
    );
}

#[test]
fn too_many_checkpoints_turn_short_red() {
    // 26 records in two terms: at most 2 + 2 + 1 checkpoints.
    let mut records = records();
    for covers in (26..).step_by(2).take(4) {
        records.extend([Act::Begin { covers }, Act::End { covers }]);
    }
    records.truncate(34);
    let mut events = good();
    events.push(journal(9_000, 16, 34));
    // 34 records: at most 3 + 2 + 1.
    assert_eq!(judged(&events, &records), Vec::<String>::new());
    let mut more = records[..6].to_vec();
    for covers in (6..26).step_by(2) {
        more.extend([Act::Begin { covers }, Act::End { covers }]);
    }
    red(&good(), &more, "short", "10 checkpoints for 26 records");
}

#[test]
fn a_run_that_never_got_quiet_is_red() {
    let events = without(|event| *event == Event::Quiet);
    let reds = judged(&events, &records());
    assert_eq!(reds.len(), 2, "{reds:?}");
    assert!(
        reds.iter()
            .all(|red| red.contains("the faults never stopped"))
    );
}

/// The turn after each record of `records`.
fn turns(records: &[Act]) -> Vec<Option<Turn>> {
    let records = (0..).zip(records.iter().copied()).collect();
    Truth::of(&records).expect("every record is there").turns
}

#[test]
fn the_truth_follows_the_rules_of_the_election() {
    let expire = |session, last| Act::Expire { session, last };
    // Nobody waits: the next join takes the turn, in the term of its own.
    let resigned = [join(1), Act::Resign { session: 0 }, join(2)];
    assert_eq!(turns(&resigned), [None, Some((0, 1)), None, Some((2, 2))]);
    // A second join of an open session changes nothing.
    assert_eq!(
        turns(&[join(1), join(1), Act::Resign { session: 0 }])[3],
        None
    );
    // A renewal after the record that the other one saw saves the session.
    let saved = [join(1), join(2), renew(0, 1), expire(0, 0)];
    assert_eq!(turns(&saved)[4], Some((0, 1)));
    // An old renewal does not.
    let old = [join(1), renew(0, 2), renew(0, 1), join(2), expire(0, 1)];
    assert_eq!(turns(&old)[5], Some((4, 2)));
    // The end of a session that waits moves no turn.
    assert_eq!(turns(&[join(1), join(2), expire(1, 1)])[3], Some((0, 1)));
    // A record of a session that ended does nothing.
    let late = [join(1), Act::Resign { session: 0 }, join(1), expire(0, 0)];
    assert_eq!(turns(&late)[4], Some((2, 1)));
}

#[test]
fn the_tail_goes_on_while_a_record_is_missing() {
    let events = good();
    let mut records: BTreeMap<u64, Act> = (0..).zip(records()).collect();
    let ends = |records: &BTreeMap<u64, Act>| {
        may_end(Run {
            events: &events,
            records,
            seen: &BTreeMap::new(),
        })
    };
    assert!(ends(&records));
    // The last record showed, and the read of the one below it is under way.
    let last = records.len() as u64 - 1;
    let below = records.remove(&(last - 1)).expect("a record");
    assert!(!ends(&records));
    records.insert(last - 1, below);
    assert!(ends(&records));
}

#[test]
fn a_record_that_nobody_read_is_red() {
    let mut events = good();
    events.push(Event::Boot(1));
    let mut holes: BTreeMap<u64, Act> = (0..).zip(records()).collect();
    holes.remove(&3);
    let reds = reds(Run {
        events: &events,
        records: &holes,
        seen: &BTreeMap::new(),
    });
    assert!(
        reds.iter()
            .any(|red| red.contains("nobody read the record at position 3"))
    );
}
