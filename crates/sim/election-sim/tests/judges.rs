//! Each judge on histories written by hand: the correct one is green, and
//! each broken one is red in the judge of its rule, and in no other.

use std::collections::BTreeMap;
use std::time::Duration;

use election_sim::event::{Act, Event, Life, NEMESIS, Registry, Turn};
use election_sim::judge::{Run, reds, unsettled};
use election_sim::line::act;
use election_sim::truth::Truth;
use moonpool_sim::ClockError;
use paros_client::election::State;
use paros_client::election::command::{CandidateId, Command, RegisterSet, Session};
use paros_consensus::journal::Seq;
use paros_replicated_state_machine::StateMachine;
use paros_replicated_state_machine::record::Record;

fn join(life: Life) -> Act {
    Act::Join {
        candidate: life.into(),
        life,
    }
}

/// Life 1 leads in term 0, life 2 waits, life 3 comes later. The session of
/// life 1 ends at 4, so life 2 leads in term 4 and stays.
fn records() -> Vec<Act> {
    let mut records = vec![
        join(1),
        Act::Other,
        join(2),
        Act::Other,
        Act::Expire { session: 0, by: 9 },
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
/// timeout 2 s, and a checkpoint 10 records. The clocks are exact.
fn good() -> Vec<Event> {
    let mut events = vec![
        Event::Election {
            count: 2,
            registers: 3,
            lease: 1_000,
            timeout: 2_000,
            checkpoint_every: 10,
            clock: ClockError::default(),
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

/// The largest error that a seed of moonpool draws: with it 1,000 ms of a process take up
/// to 1,201.6 ms, and 2,000 ms take 1,755.8 ms or more.
const LARGEST: ClockError = ClockError {
    max_drift: Duration::from_millis(149),
    max_rate_error_ppm: 50_000,
};

/// `events` in a run whose clocks have the largest error.
fn with_wrong_clocks(mut events: Vec<Event>) -> Vec<Event> {
    for event in &mut events {
        if let Event::Election { clock, .. } = event {
            *clock = LARGEST;
        }
    }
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
    let why = "still believes in term 0";
    assert_eq!(judged(&late(3_500), &records()), Vec::<String>::new());
    red(&late(3_501), &records(), "learns", why);
    // Clocks that are wrong make the limit longer, and only as much as they are wrong.
    let late = |at| with_wrong_clocks(late(at));
    assert_eq!(judged(&late(3_702), &records()), Vec::<String>::new());
    red(&late(3_703), &records(), "learns", why);
}

/// Term 4 is known at 2,500 ms, and then at 2,450 ms: the first process had a busy CPU.
#[test]
fn the_earliest_time_of_a_term_counts() {
    let knows = leader(2_450, 0, 8, Some(SECOND), 5);
    let late = |at| {
        let mut events = before_the_tail(knows.clone());
        let quiet = events.iter().position(|event| *event == Event::Quiet);
        let believes = Event::Believes { at, turn: FIRST };
        events.insert(quiet.expect("the tail starts"), believes);
        events
    };
    assert_eq!(judged(&late(3_450), &records()), Vec::<String>::new());
    red(&late(3_451), &records(), "learns", "known at 2450 ms");
}

#[test]
fn a_beat_of_a_member_that_cannot_read_turns_reads_red() {
    // The lease takes 1,000 ms.
    let beats = |read| {
        before_the_tail(Event::Beats {
            at: 2_600,
            member: 0,
            session: 2,
            register: 0,
            read,
        })
    };
    let good = judged(&beats(Some(1_600)), &records());
    assert_eq!(good, Vec::<String>::new());
    red(&beats(Some(1_599)), &records(), "reads", "member 0 sends");
    red(&beats(None), &records(), "reads", "member 0 sends");
    let beats = |read| with_wrong_clocks(beats(Some(read)));
    assert_eq!(judged(&beats(1_398), &records()), Vec::<String>::new());
    red(&beats(1_397), &records(), "reads", "member 0 sends");
}

#[test]
fn two_leaders_at_once_turn_alone_red() {
    let mut events = good();
    let quiet = events.iter().position(|event| *event == Event::Quiet);
    let quiet = quiet.expect("the tail starts");
    let believes = |at, turn| Event::Believes { at, turn };
    events.splice(
        quiet..quiet,
        [believes(2_650, SECOND), believes(2_660, FIRST)],
    );
    red(
        &events,
        &records(),
        "alone",
        "believes in term 0 at 2660 ms",
    );
    // The nemesis ended the session of the first one, which does not know it.
    let mut records = records();
    records[4] = Act::Expire {
        session: 0,
        by: NEMESIS,
    };
    assert_eq!(judged(&events, &records), Vec::<String>::new());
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
    // The timeout is 2,000 ms, and the join was first seen at 100 ms.
    let ended = |events: &[Event], end, silent| {
        let green = judged_at(events, &records(), end + 1);
        assert_eq!(green, Vec::<String>::new());
        let reds = judged_at(events, &records(), end);
        assert_eq!(reds.len(), 1, "{reds:?}");
        let why = format!("judge patient: a candidate ended session 0 {silent} ms");
        assert!(reds[0].starts_with(&why), "{reds:?}");
    };
    ended(&good(), 2_099, 1_999);
    ended(&with_wrong_clocks(good()), 1_854, 1_754);
    // The nemesis writes what a candidate with a fast clock writes.
    let mut forged = records();
    forged[4] = Act::Expire {
        session: 0,
        by: NEMESIS,
    };
    assert_eq!(judged_at(&good(), &forged, 1_600), Vec::<String>::new());
}

/// A process with a busy CPU reads the record first, and its time is ahead.
#[test]
fn the_earliest_time_of_a_record_counts() {
    let registry = Registry::default();
    for at in [1_100, 1_000, 1_200] {
        assert!(registry.saw(at, 0, Act::Other));
    }
    assert_eq!(registry.seen(), BTreeMap::from([(0, 1_000)]));
}

/// The correct history, where `registers` answer a beat of session 0 that was sent
/// at 800 ms. With `next`, the candidate sends one more beat then.
fn beats(registers: std::ops::Range<usize>, next: bool) -> Vec<Event> {
    let mut events = good();
    let sends = |at| Event::Beats {
        at,
        member: 0,
        session: 0,
        register: 0,
        read: Some(at),
    };
    let mut more = vec![sends(800)];
    more.extend(registers.map(|register| Event::Answered {
        at: 900,
        session: 0,
        register,
        sent: 800,
    }));
    more.extend(next.then(|| sends(1_000)));
    events.splice(4..4, more);
    events
}

#[test]
fn a_beat_that_a_majority_answered_starts_the_timeout_again() {
    // The session ends at 2,400 ms: 1,600 ms after the beat.
    let reds = judged(&beats(0..2, true), &records());
    assert_eq!(reds.len(), 1, "{reds:?}");
    assert!(reds[0].starts_with("judge patient: a candidate ended session 0 1600 ms"));
    // One register of three is no majority.
    assert_eq!(judged(&beats(0..1, true), &records()), Vec::<String>::new());
    // No beat came after the answers: they were too late for their candidate.
    assert_eq!(
        judged(&beats(0..2, false), &records()),
        Vec::<String>::new()
    );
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
fn a_register_that_stays_out_of_force_turns_whole_red() {
    // The leader takes register 2 out, and then life 2 joins again and leads.
    let mut records = records();
    records[3] = Act::Hand {
        session: 0,
        set: 0b011,
    };
    records[4] = join(2);
    let mut events = good();
    red(&events, &records, "whole", "register 2 answers");
    // One that went for good can stay out.
    events.insert(
        1,
        Event::RegisterAway {
            register: 2,
            is_gone: true,
        },
    );
    assert_eq!(judged(&events, &records), Vec::<String>::new());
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
    let expire = |session| Act::Expire { session, by: 9 };
    // Nobody waits: the next join takes the turn, in the term of its own.
    let resigned = [join(1), Act::Resign { session: 0 }, join(2)];
    assert_eq!(turns(&resigned), [None, Some((0, 1)), None, Some((2, 2))]);
    // A second join of an open session changes nothing.
    assert_eq!(
        turns(&[join(1), join(1), Act::Resign { session: 0 }])[3],
        None
    );
    // The end of a session that waits moves no turn.
    assert_eq!(turns(&[join(1), join(2), expire(1)])[3], Some((0, 1)));
    // A record of a session that ended does nothing.
    let late = [join(1), Act::Resign { session: 0 }, join(1), expire(0)];
    assert_eq!(turns(&late)[4], Some((2, 1)));
}

#[test]
fn the_tail_goes_on_while_a_record_is_missing() {
    let events = good();
    let mut records: BTreeMap<u64, Act> = (0..).zip(records()).collect();
    let ends = |records: &BTreeMap<u64, Act>| {
        let open = unsettled(Run {
            events: &events,
            records,
            seen: &BTreeMap::new(),
        });
        open.is_empty()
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

/// Two garbage records that decode as a join name one life. The term moves with the
/// session, as in the fold.
#[test]
fn the_truth_and_the_fold_give_the_same_terms() {
    let named = |candidate| Command::Join {
        candidate: CandidateId(candidate),
        sent: 0,
        data: Vec::new(),
    };
    let session = |at| Session(Seq(at));
    let by = CandidateId(9);
    let set = |places: [u32; 3]| RegisterSet::new(places).expect("three places");
    let commands = [
        named(1),
        named(2),
        Command::Expire {
            session: session(0),
            by,
        },
        named(3),
        Command::Hand {
            session: session(3),
            set: set([0, 1, 2]),
        },
        Command::Hand {
            session: session(1),
            set: set([1, 2, 5]),
        },
        Command::Expire {
            session: session(3),
            by,
        },
        named(1),
    ];
    let mut state = State::default();
    let mut terms = vec![None];
    let mut records = Vec::new();
    for (at, command) in (0..).zip(commands) {
        let record = Record::Command(command.encode()).encode();
        records.push(act(&record, |_, _| 0));
        state.apply(Seq(at), command);
        terms.push(state.leader().map(|leader| (leader.term.0.0, 0)));
    }
    assert_eq!(turns(&records), terms);
    assert_eq!(terms[3], Some((2, 0)));
    let records = (0..).zip(records).collect();
    let truth = Truth::of(&records).expect("every record is there");
    assert_eq!(truth.set, Some(0b10_0110));
    let sets: Vec<_> = truth.sessions.iter().map(|one| one.set).collect();
    assert_eq!(sets, [None, None, None, Some(0b10_0110)]);
}

/// A register that is out of the set of a session counts for nothing.
#[test]
fn a_beat_counts_at_the_registers_in_force() {
    // Life 7 names the registers, and then the history goes on two records later.
    let red_with = |set| {
        let mut all = vec![join(7), Act::Hand { session: 0, set }];
        all.extend(records().into_iter().map(|act| match act {
            Act::Expire { session, by } => Act::Expire {
                session: session + 2,
                by,
            },
            act => act,
        }));
        let mut events = beats(0..2, true);
        for event in &mut events {
            if let Event::Beats { session, .. } | Event::Answered { session, .. } = event {
                *session += 2;
            }
        }
        let records: BTreeMap<u64, Act> = (0..).zip(all).collect();
        let seen = records
            .keys()
            .map(|at| (*at, if *at < 6 { 100 } else { 2_400 }));
        let reds = reds(Run {
            events: &events,
            records: &records,
            seen: &seen.collect(),
        });
        reds.iter().any(|red| red.starts_with("judge patient"))
    };
    assert!(red_with(0b011), "registers 0 and 1 answered a beat");
    assert!(!red_with(0b110), "register 1 alone is no majority");
}

/// A forge of the nemesis excuses its own record only.
#[test]
fn a_forge_after_the_end_of_a_session_does_not_excuse_an_early_end() {
    let mut records = records();
    records.push(Act::Expire {
        session: 0,
        by: NEMESIS,
    });
    let reds = judged_at(&good(), &records, 1_600);
    assert_eq!(reds.len(), 1, "{reds:?}");
    assert!(reds[0].starts_with("judge patient: a candidate ended session 0"));
}
