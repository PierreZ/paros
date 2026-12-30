use paros_consensus::journal::Seq;

use super::*;

mod walk;

const LEASE: Duration = Duration::from_secs(2);
const TIMEOUT: Duration = Duration::from_millis(2_500);

const MINE: Session = Session(Seq(1));
const OTHER: Session = Session(Seq(2));

fn ms(time: u64) -> Duration {
    Duration::from_millis(time)
}

/// An answer of the register that started as `birth`, to a call of `sent`. It shows
/// the first beat of the candidate too.
fn shown(sent: u64, birth: u64, beats: &[(Session, u64)]) -> Shown {
    Shown {
        sent: ms(sent),
        beat: Some(MINE),
        birth,
        beats: beats.iter().copied().chain([(MINE, 1)]).collect(),
    }
}

/// A candidate that joined at time zero, with `registers`.
fn joined(registers: usize) -> Pulse {
    let mut pulse = Pulse::new(registers, LEASE, TIMEOUT);
    pulse.follow([MINE, OTHER], Some((MINE, Duration::ZERO)), None);
    assert_eq!(pulse.beat(Duration::ZERO), Some((MINE, 1)));
    pulse
}

#[test]
fn a_beat_counts_from_the_time_that_a_majority_answered() {
    let mut pulse = joined(5);
    assert_eq!(pulse.counts_from(), Some(Duration::ZERO));
    for (register, sent) in [(0, 900), (1, 700)] {
        pulse.answers(ms(1_000), register, &shown(sent, 1, &[]));
    }
    assert_eq!(pulse.counts_from(), Some(Duration::ZERO));
    pulse.answers(ms(1_000), 2, &shown(500, 1, &[]));
    assert_eq!(pulse.counts_from(), Some(ms(500)));
    // The answer to an older call takes nothing back.
    pulse.answers(ms(1_000), 0, &shown(100, 1, &[]));
    assert_eq!(pulse.counts_from(), Some(ms(500)));
}

#[test]
fn a_late_miss_says_less_than_a_later_answer() {
    let mut pulse = joined(3);
    pulse.misses(0, ms(300));
    pulse.misses(0, ms(100));
    let missed = pulse.seen[0].missed.expect("no answer yet");
    assert_eq!((missed.first, missed.last), (ms(100), ms(300)));
    pulse.answers(ms(600), 0, &shown(500, 1, &[]));
    pulse.misses(0, ms(400));
    assert!(pulse.seen[0].missed.is_none());
}

#[test]
fn an_answer_after_the_lapse_brings_no_session_back() {
    let mut pulse = joined(3);
    for register in 0..3 {
        pulse.answers(LEASE, register, &shown(1_900, 1, &[]));
    }
    assert!(pulse.is_over(LEASE));
    assert_eq!(pulse.beat(LEASE), None);
    // The answers say that the registers are there: a new session can start.
    assert!(pulse.is_heard(LEASE));
    pulse.follow(
        [OTHER, Session(Seq(9))],
        Some((Session(Seq(9)), LEASE)),
        None,
    );
    assert_eq!(pulse.beat(LEASE), Some((Session(Seq(9)), 1)));
}

#[test]
fn a_session_that_its_candidate_gave_up_gets_no_beat() {
    let mut pulse = joined(3);
    assert_eq!(pulse.beat(ms(1)), Some((MINE, 2)));
    assert_eq!(pulse.beat(ms(2)), Some((MINE, 3)));
    pulse.give_up();
    assert_eq!(pulse.beat(ms(3)), None);
}

/// Shows beat `number` of the other session at each register of `registers`, from
/// `since` to a call at `last`.
fn silent_at(pulse: &mut Pulse, registers: &[usize], since: u64, last: u64) {
    for &register in registers {
        for sent in [since, last] {
            pulse.answers(ms(sent), register, &shown(sent, 1, &[(OTHER, 4)]));
        }
    }
}

#[test]
fn a_session_is_silent_when_a_majority_shows_it_for_the_timeout() {
    let timeout = 2_500;
    let mut pulse = joined(3);
    silent_at(&mut pulse, &[0], 10, 10 + timeout);
    assert_eq!(pulse.silent(), None);
    // The common window of the two is shorter than the timeout.
    silent_at(&mut pulse, &[1], 11, 10 + timeout);
    assert_eq!(pulse.silent(), None);
    silent_at(&mut pulse, &[1], 11, 11 + timeout);
    assert_eq!(pulse.silent(), None);
    silent_at(&mut pulse, &[0], 10, 11 + timeout);
    assert_eq!(pulse.silent(), Some(OTHER));
}

#[test]
fn a_new_beat_starts_the_wait_again() {
    let mut pulse = joined(3);
    silent_at(&mut pulse, &[0, 1], 0, 2_000);
    pulse.answers(ms(2_100), 1, &shown(2_100, 1, &[(OTHER, 5)]));
    silent_at(&mut pulse, &[0], 0, 3_000);
    pulse.answers(ms(3_000), 1, &shown(3_000, 1, &[(OTHER, 5)]));
    assert_eq!(pulse.silent(), None);
}

/// The other candidate sends a beat to each register just before the register
/// starts again. So each answer shows no beat of it, before and after.
/// `birth` gives the birth that the candidate reads from the real one.
fn sees_only_empty_registers(birth: fn(u64) -> u64) -> Option<Session> {
    let mut pulse = joined(3);
    for round in 0..4 {
        for register in 0..3 {
            let sent = round * 1_000;
            pulse.answers(ms(sent), register, &shown(sent, birth(round), &[]));
        }
    }
    pulse.silent()
}

#[test]
fn a_register_that_started_again_starts_the_wait_again() {
    assert_eq!(sees_only_empty_registers(|birth| birth), None);
}

/// The control: a candidate that does not read the birth ends a live session.
#[test]
fn a_candidate_that_ignores_the_birth_ends_a_live_session() {
    assert_eq!(sees_only_empty_registers(|_| 0), Some(OTHER));
}

/// It joined and stopped before its first beat.
#[test]
fn a_session_with_no_beat_at_all_ends_too() {
    let mut pulse = joined(3);
    for sent in [0, 2_500] {
        for register in [0, 2] {
            pulse.answers(ms(sent), register, &shown(sent, 1, &[]));
        }
    }
    assert_eq!(pulse.silent(), Some(OTHER));
}

/// Somebody sent beats in the name of the candidate. They hide each next beat of it
/// from the others, so they keep its session for nobody.
#[test]
fn a_number_that_the_candidate_did_not_send_does_not_count() {
    let mut pulse = joined(3);
    for register in 0..3 {
        let mut forged = shown(1_000, 1, &[]);
        forged.beats.insert(MINE, u64::MAX);
        pulse.answers(ms(1_000), register, &forged);
    }
    assert_eq!(pulse.counts_from(), Some(Duration::ZERO));
    assert!(pulse.is_over(LEASE));
}

/// A pulse with `count` registers after `rounds` rounds of a call each half timeout,
/// where the ones of `gone` answer none. The registers at `places` are in force.
fn calls(count: usize, places: &[u32], rounds: u64, gone: &[usize]) -> Pulse {
    let mut pulse = Pulse::new(count, LEASE, TIMEOUT);
    let in_force = RegisterSet::new(places.iter().copied());
    pulse.follow([MINE], Some((MINE, Duration::ZERO)), in_force.as_ref());
    for round in 0..rounds {
        let sent = round * 1_250;
        for register in 0..count {
            if gone.contains(&register) {
                pulse.misses(register, ms(sent));
            } else {
                pulse.answers(ms(sent), register, &shown(sent, 1, &[]));
            }
        }
    }
    pulse
}

fn next(pulse: &Pulse) -> Option<Vec<u32>> {
    next_since(pulse, Duration::ZERO)
}

fn next_since(pulse: &Pulse, leads_from: Duration) -> Option<Vec<u32>> {
    let set = pulse.better_set(leads_from)?;
    let places = set.into_iter().map(u32::try_from);
    Some(places.map(|place| place.expect("a small number")).collect())
}

#[test]
fn a_leader_takes_the_lost_registers_out_when_a_majority_is_left() {
    let all = [0, 1, 2, 3, 4, 5];
    assert_eq!(next(&calls(6, &all, 9, &[])), None);
    assert_eq!(next(&calls(6, &all, 9, &[4])), None, "one more can go");
    assert_eq!(next(&calls(6, &all, 9, &[1, 4])), Some(vec![0, 2, 3, 5]));
    assert_eq!(
        next(&calls(6, &all, 2, &[1, 4])),
        None,
        "not for the timeout"
    );
    assert_eq!(next(&calls(6, &all, 3, &[1, 4])), Some(vec![0, 2, 3, 5]));
    assert_eq!(
        next(&calls(6, &[0, 2, 3, 5], 9, &[1, 4, 5])),
        Some(vec![0, 2, 3])
    );
    assert_eq!(
        next(&calls(5, &[0, 1, 2, 3, 4], 9, &[0, 1])),
        Some(vec![2, 3, 4])
    );
    assert_eq!(next(&calls(4, &[0, 1, 2, 3], 9, &[3])), Some(vec![0, 1, 2]));
    assert_eq!(
        next(&calls(3, &[0, 1, 2], 9, &[2])),
        None,
        "two are too few"
    );
}

#[test]
fn a_leader_takes_a_register_in_that_is_back_for_long() {
    let rounds = 2 * u64::from(BACK);
    assert_eq!(next(&calls(4, &[0, 1, 2], rounds, &[])), None);
    assert_eq!(
        next(&calls(4, &[0, 1, 2], rounds + 1, &[])),
        Some(vec![0, 1, 2, 3])
    );
    // One lost call changes nothing, and a timeout with no answer starts the wait again.
    for (end, set) in [(rounds, Some(vec![0, 1, 2, 3])), (rounds + 1, None)] {
        let mut pulse = calls(4, &[0, 1, 2], rounds, &[]);
        pulse.misses(3, ms(rounds * 1_250));
        pulse.answers(ms(end * 1_250), 3, &shown(end * 1_250, 1, &[]));
        assert_eq!(next(&pulse), set);
    }
}

/// The leader found a better set and asks it at `ASKED`: 1 and 4 of six are gone.
fn asks() -> Pulse {
    let mut pulse = calls(6, &[0, 1, 2, 3, 4, 5], 9, &[1, 4]);
    assert_eq!(ask(&mut pulse, ASKED), None, "no answer came since it asks");
    pulse
}

const ASKED: u64 = 9 * 1_250;

fn ask(pulse: &mut Pulse, now: u64) -> Option<Vec<u32>> {
    let set = pulse.next_set(ms(now), Duration::ZERO);
    set.map(|set| set.places().collect())
}

/// Each register of `registers` answers a call of `sent`.
fn answer(pulse: &mut Pulse, registers: &[usize], sent: u64) {
    for &register in registers {
        pulse.answers(ms(sent), register, &shown(sent, 1, &[]));
    }
}

#[test]
fn a_new_set_waits_for_a_call_with_no_answer_yet() {
    let mut pulse = asks();
    answer(&mut pulse, &[0, 2, 5], ASKED);
    // The register 3 can be lost just now. Its last answer is to an older call.
    answer(&mut pulse, &[3], ASKED - 1);
    assert_eq!(ask(&mut pulse, ASKED + 10), None);
    answer(&mut pulse, &[3], ASKED + 1);
    assert_eq!(ask(&mut pulse, ASKED + 20), Some(vec![0, 2, 3, 5]));
}

#[test]
fn a_register_that_does_not_answer_goes_in_no_new_set() {
    let mut pulse = asks();
    answer(&mut pulse, &[2, 3, 5], ASKED);
    pulse.misses(0, ms(ASKED));
    assert_eq!(ask(&mut pulse, ASKED + 10), Some(vec![2, 3, 5]));
}

/// The ones that stopped just now are too many, so the ones that seem gone can run.
#[test]
fn a_leader_asks_again_when_too_few_answer() {
    let mut pulse = asks();
    answer(&mut pulse, &[3, 5], ASKED);
    for register in [0, 2] {
        pulse.misses(register, ms(ASKED));
    }
    assert_eq!(ask(&mut pulse, ASKED + 10), None);
    // The answers of before count no more.
    answer(&mut pulse, &[0, 2], ASKED + 20);
    assert_eq!(ask(&mut pulse, ASKED + 30), None);
    answer(&mut pulse, &[3, 5], ASKED + 20);
    assert_eq!(ask(&mut pulse, ASKED + 40), Some(vec![0, 2, 3, 5]));
}

/// A larger set leaves no register out for one lost call.
#[test]
fn a_larger_set_waits_for_every_answer() {
    let mut pulse = calls(4, &[0, 1, 2], 2 * u64::from(BACK) + 1, &[]);
    assert_eq!(ask(&mut pulse, ASKED), None);
    answer(&mut pulse, &[0, 1, 3], ASKED);
    pulse.misses(2, ms(ASKED));
    assert_eq!(ask(&mut pulse, ASKED + 10), None);
    answer(&mut pulse, &[0, 1, 2, 3], ASKED + 10);
    assert_eq!(ask(&mut pulse, ASKED + 20), Some(vec![0, 1, 2, 3]));
}

/// A candidate that heard a register for long, and then gets the turn, waits as long
/// as any other leader. Else a register that only some candidates reach goes in and out
/// with each new leader.
#[test]
fn a_new_leader_does_not_take_a_register_in_at_once() {
    let rounds = 2 * u64::from(BACK);
    let pulse = calls(4, &[0, 1, 2], 2 * rounds + 1, &[]);
    let begins = |round: u64| ms(round * 1_250);
    assert_eq!(next_since(&pulse, begins(2 * rounds)), None);
    assert_eq!(next_since(&pulse, begins(rounds + 1)), None);
    assert_eq!(next_since(&pulse, begins(rounds)), Some(vec![0, 1, 2, 3]));
    // A lost one goes out as soon as before.
    let pulse = calls(4, &[0, 1, 2, 3], 9, &[3]);
    assert_eq!(next_since(&pulse, begins(9)), Some(vec![0, 1, 2]));
}

/// Each new set changes the leader, so the leader waits for the second one.
#[test]
fn two_registers_that_come_back_make_one_new_set() {
    let rounds = 2 * u64::from(BACK);
    let mut pulse = calls(5, &[0, 1, 2], rounds + 1, &[4]);
    assert_eq!(next(&pulse), Some(vec![0, 1, 2, 3]));
    for round in rounds + 1..=2 * rounds + 1 {
        assert!(round == rounds + 1 || next(&pulse).is_none());
        for register in 0..5 {
            let sent = round * 1_250;
            pulse.answers(ms(sent), register, &shown(sent, 1, &[]));
        }
    }
    assert_eq!(next(&pulse), Some(vec![0, 1, 2, 3, 4]));
}

/// A program that polls nothing for a while sends no call: nobody is gone.
#[test]
fn a_pause_of_the_candidate_takes_no_register_out() {
    let mut pulse = calls(6, &[0, 1, 2, 3, 4, 5], 2, &[]);
    for register in 0..4 {
        pulse.answers(ms(60_000), register, &shown(60_000, 1, &[]));
    }
    assert_eq!(next(&pulse), None);
}

/// Only the registers in force count, for the own beats and for the others.
#[test]
fn a_register_out_of_the_set_counts_for_nothing() {
    let mut pulse = Pulse::new(5, LEASE, TIMEOUT);
    let set = RegisterSet::new([0, 1, 2]);
    pulse.follow([MINE, OTHER], Some((MINE, Duration::ZERO)), set.as_ref());
    pulse.beat(Duration::ZERO);
    silent_at(&mut pulse, &[0, 3, 4], 10, 3_000);
    assert_eq!(pulse.counts_from(), Some(Duration::ZERO));
    assert_eq!(pulse.silent(), None);
    assert!(!pulse.is_heard(ms(3_000)));
    silent_at(&mut pulse, &[1], 10, 3_000);
    assert_eq!(pulse.silent(), Some(OTHER));
    assert!(pulse.is_heard(ms(3_000)));
}
