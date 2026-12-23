use paros_replicated_state_machine::StateMachine;

use super::*;
use crate::election::command::{CandidateId, Command};

fn at(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// Two candidates, whose sessions are 0 and 1.
fn two() -> State {
    let mut state = State::default();
    for n in 0..2 {
        let join = Command::Join {
            candidate: CandidateId(n),
            data: Vec::new(),
        };
        state.apply(Seq(u64::try_from(n).expect("small")), join);
    }
    state
}

#[test]
fn a_session_is_over_when_no_record_of_it_came_for_the_timeout() {
    let mut state = two();
    let mut silence = Silence::default();
    silence.look(&state, at(100));
    silence.look(&state, at(109));
    assert_eq!(silence.over(None, at(109), at(10)), None);
    let first = Some((Session(Seq(0)), Seq(0)));
    assert_eq!(silence.over(None, at(110), at(10)), first);
    // A renewal starts the time again.
    let session = Session(Seq(0));
    state.apply(Seq(2), Command::Renew { session, number: 1 });
    silence.look(&state, at(110));
    let second = Some((Session(Seq(1)), Seq(1)));
    assert_eq!(silence.over(None, at(110), at(10)), second);
}

#[test]
fn a_candidate_never_ends_its_own_session() {
    let mut silence = Silence::default();
    silence.look(&two(), at(0));
    let own = Some(Session(Seq(0)));
    let other = Some((Session(Seq(1)), Seq(1)));
    assert_eq!(silence.over(own, at(50), at(10)), other);
}

#[test]
fn a_lease_runs_from_the_time_that_the_renewal_was_sent() {
    let mut renewals = Renewals::of_join(Some(at(1)));
    assert_eq!(renewals.until(at(8)), Some(at(9)));
    assert_eq!(renewals.send(0, at(2), at(8)), 1);
    assert_eq!(renewals.send(0, at(5), at(8)), 2);
    assert_eq!(renewals.until(at(8)), Some(at(9)), "no answer yet");
    renewals.land(1);
    assert_eq!(renewals.until(at(8)), Some(at(10)), "the first one landed");
    renewals.land(2);
    assert_eq!(renewals.until(at(8)), Some(at(13)));
}

#[test]
fn a_session_of_an_unknown_join_has_no_lease_before_its_first_renewal() {
    let mut renewals = Renewals::of_join(None);
    assert_eq!(renewals.until(at(8)), None);
    assert!(renewals.due(at(1), at(1)));
    let number = renewals.send(4, at(1), at(8));
    assert_eq!(number, 5, "above the last number that landed");
    assert!(!renewals.due(at(1), at(1)));
    renewals.land(number);
    assert_eq!(renewals.until(at(8)), Some(at(9)));
}

#[test]
fn renewals_with_no_answer_do_not_pile_up() {
    let mut renewals = Renewals::of_join(Some(at(0)));
    for second in 1..=100 {
        assert_eq!(renewals.send(0, at(second), at(8)), second);
        assert!(!renewals.due(at(second), at(1)));
    }
    assert_eq!(renewals.sent.len(), 8, "those of the last lease");
    // One that lands late says nothing about now.
    renewals.land(50);
    assert_eq!(renewals.until(at(8)), Some(at(8)));
    renewals.land(100);
    assert_eq!(renewals.until(at(8)), Some(at(108)));
}

#[test]
fn a_candidate_that_waits_renews_less_often_than_the_leader() {
    let config = Config::DEFAULT;
    assert_eq!(heartbeat(&config, true), config.lease / 2);
    assert_eq!(heartbeat(&config, false), config.heartbeat);
    // It never renews more often than the leader.
    let heartbeat_above = Config {
        heartbeat: config.lease * 3 / 4,
        ..config
    };
    assert_eq!(heartbeat(&heartbeat_above, true), heartbeat_above.heartbeat);
}
