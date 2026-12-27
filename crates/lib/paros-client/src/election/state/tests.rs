use super::*;

/// The state after `commands`, the first one at position 0, and what each
/// one did.
fn fold(commands: impl IntoIterator<Item = Command>) -> (State, Vec<Outcome>) {
    let mut state = State::default();
    let outcomes = (0..)
        .zip(commands)
        .map(|(at, command)| {
            let outcome = state.apply(Seq(at), command);
            // Every state of a test also goes through a checkpoint.
            assert_eq!(State::restore(&state.checkpoint()).as_ref(), Some(&state));
            outcome
        })
        .collect();
    (state, outcomes)
}

fn join(candidate: u128) -> Command {
    Command::Join {
        candidate: CandidateId(candidate),
        sent: 5,
        data: vec![7; usize::try_from(candidate).expect("a small number")],
    }
}

fn resign(session: u64) -> Command {
    Command::Resign {
        session: Session(Seq(session)),
    }
}

fn expire(session: u64) -> Command {
    Command::Expire {
        session: Session(Seq(session)),
        by: CandidateId(9),
    }
}

fn set(places: &[u32]) -> RegisterSet {
    RegisterSet::new(places.iter().copied()).expect("a set has a place")
}

fn hand(session: u64, places: &[u32]) -> Command {
    Command::Hand {
        session: Session(Seq(session)),
        set: set(places),
    }
}

/// The term and the candidate that lead.
fn leads(state: &State) -> Option<(u64, u128)> {
    let leader = state.leader()?;
    Some((leader.term.0.0, leader.candidate.0))
}

use Outcome::{Done, Void};

#[test]
fn the_first_candidate_leads_and_the_next_ones_wait_in_order() {
    let (state, _) = fold([join(1), join(2), join(3)]);
    assert_eq!(leads(&state), Some((0, 1)));
    let (state, _) = fold([join(1), join(2), join(3), resign(0)]);
    assert_eq!(leads(&state), Some((3, 2)));
}

#[test]
fn a_candidate_that_waits_leaves_and_the_term_stays() {
    let (state, outcomes) = fold([join(1), join(2), resign(1)]);
    assert_eq!(outcomes, [Done; 3]);
    assert_eq!(leads(&state), Some((0, 1)));
}

#[test]
fn nobody_leads_when_every_session_ended() {
    let (state, _) = fold([join(1), resign(0)]);
    assert_eq!(leads(&state), None);
    let (state, _) = fold([join(1), resign(0), join(1)]);
    assert_eq!(leads(&state), Some((2, 1)), "a new session is a new term");
}

#[test]
fn a_second_join_of_a_candidate_is_void() {
    let (state, outcomes) = fold([join(1), join(1)]);
    assert_eq!(outcomes, [Done, Void]);
    assert_eq!(state.sessions().count(), 1);
}

#[test]
fn an_expire_ends_the_session_that_it_names() {
    let (state, outcomes) = fold([join(1), join(2), expire(0)]);
    assert_eq!(outcomes, [Done; 3]);
    assert_eq!(leads(&state), Some((2, 2)));
}

#[test]
fn a_record_of_an_ended_session_does_nothing() {
    let late = [resign(0), expire(0)];
    let (state, outcomes) = fold([join(1), join(2), resign(0)].into_iter().chain(late));
    assert_eq!(outcomes[3..], [Void; 2]);
    assert_eq!(leads(&state), Some((2, 2)));
}

#[test]
fn bytes_that_hold_no_state_are_refused() {
    let (state, _) = fold([join(1), join(2)]);
    let bytes = state.checkpoint();
    for end in 1..bytes.len() {
        // A cut after the registers is a state with no session, and one between two
        // sessions a state of one.
        if let Some(cut) = State::restore(&bytes[..end]) {
            assert_eq!(cut.sessions().count(), usize::from(end > 8));
        }
    }
    assert_eq!(State::restore(&bytes[..16]), None, "a term with no session");
    let twice = [&bytes[..], &bytes[16..]].concat();
    assert_eq!(State::restore(&twice), None, "sessions out of order");
}

#[test]
fn a_new_set_of_registers_ends_every_session() {
    let (state, outcomes) = fold([join(1), join(2), hand(0, &[1, 2, 4])]);
    assert_eq!(outcomes, [Done; 3]);
    assert_eq!(state.sessions().count(), 0);
    // `fold` also takes this state, with a set and no session, from a checkpoint.
    assert_eq!(state.registers(), Some(&set(&[1, 2, 4])));
    let late = [expire(0), expire(1), hand(0, &[0, 1, 2]), join(2), join(1)];
    let before = [join(1), join(2), hand(0, &[1, 2, 4])];
    let (state, outcomes) = fold(before.into_iter().chain(late));
    assert_eq!(outcomes[3..], [Void, Void, Void, Done, Done]);
    assert_eq!(state.registers(), Some(&set(&[1, 2, 4])));
    assert_eq!(leads(&state), Some((6, 2)));
}

#[test]
fn only_the_leader_names_the_registers() {
    let (state, outcomes) = fold([join(1), join(2), hand(1, &[0, 1, 2])]);
    assert_eq!(outcomes, [Done, Done, Void]);
    assert_eq!(state.registers(), None);
    assert_eq!(leads(&state), Some((0, 1)));
}
