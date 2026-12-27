use paros_protocol::OpenSessions;

use super::*;

const CELL: CellId = CellId(0xCE);

fn beat(session: u64, number: u64) -> BeatRequest {
    BeatRequest {
        cell: CELL.0,
        beat: Some(SessionBeat { session, number }),
        ..BeatRequest::default()
    }
}

fn read(position: u64, sessions: &[u64]) -> BeatRequest {
    BeatRequest {
        cell: CELL.0,
        open: Some(OpenSessions {
            position,
            sessions: sessions.to_vec(),
        }),
        ..BeatRequest::default()
    }
}

/// The numbers that the register answers to a candidate with nothing to say.
fn held(register: &mut Register) -> Vec<(u64, u64)> {
    let nothing = BeatRequest {
        cell: CELL.0,
        ..BeatRequest::default()
    };
    let reply = register.answer(Some(CELL), &nothing);
    assert_eq!(reply.status(), Status::Done);
    let beats = reply.beats.iter();
    beats.map(|beat| (beat.session, beat.number)).collect()
}

#[test]
fn a_beat_that_comes_late_lowers_no_number() {
    let mut register = Register::new(1);
    for number in [2, 5, 3] {
        register.answer(Some(CELL), &beat(7, number));
    }
    assert_eq!(held(&mut register), [(7, 5)]);
}

#[test]
fn an_answer_holds_the_beat_that_it_answers() {
    let mut register = Register::new(9);
    let reply = register.answer(Some(CELL), &beat(7, 1));
    assert_eq!(reply.birth, 9);
    let mine = SessionBeat {
        session: 7,
        number: 1,
    };
    assert_eq!(reply.beats, [mine]);
}

/// The candidate that read less knows nothing of the newer session.
#[test]
fn a_register_forgets_only_the_sessions_that_a_candidate_read_the_end_of() {
    let mut register = Register::new(1);
    for session in [3, 5, 8] {
        register.answer(Some(CELL), &beat(session, 1));
    }
    register.answer(Some(CELL), &read(8, &[5]));
    assert_eq!(held(&mut register), [(5, 1), (8, 1)]);
}

#[test]
fn a_register_takes_nothing_from_another_cell_or_before_it_has_one() {
    let mut register = Register::new(1);
    let reply = register.answer(None, &beat(7, 1));
    assert_eq!((reply.status(), reply.birth), (Status::NotReady, 0));
    let reply = register.answer(Some(CellId(0xCF)), &beat(7, 1));
    assert_eq!((reply.status(), reply.birth), (Status::OtherCell, 0));
    assert_eq!(held(&mut register), []);
}

/// A session is a position of one journal, so two elections use the same numbers.
#[test]
fn a_register_keeps_two_elections_apart() {
    let mut register = Register::new(1);
    let of = |election, request| BeatRequest {
        election,
        ..request
    };
    register.answer(Some(CELL), &of(1, beat(7, 5)));
    register.answer(Some(CELL), &of(2, read(9, &[])));
    let mine = |number| SessionBeat { session: 7, number };
    let reply = register.answer(Some(CELL), &of(2, beat(7, 1)));
    assert_eq!(reply.beats, [mine(1)]);
    let reply = register.answer(Some(CELL), &of(1, beat(7, 1)));
    assert_eq!(reply.beats, [mine(5)]);
    // Every session of both ended.
    for election in [1, 2, 3] {
        register.answer(Some(CELL), &of(election, read(9, &[])));
    }
    assert_eq!(register, Register::new(1));
}
