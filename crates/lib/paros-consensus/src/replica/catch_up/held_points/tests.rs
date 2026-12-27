use super::{HELD_LEARNERS, HOLD_TICKS, HeldPoints};
use crate::journal::state::JournalState;
use crate::journal::{ClientId, Seq};
use crate::types::{NodeId, Slot};

/// The journal state at the trim point `point`.
fn at(point: u64) -> JournalState {
    JournalState {
        next_seq: Seq(point),
        ..JournalState::default()
    }
}

/// The point below the floor that `learner` gets for a request from slot 0.
fn point_of(held: &HeldPoints, learner: u64) -> Option<Slot> {
    let (point, state) = held.below_floor(NodeId(learner), Slot(0))?;
    assert_eq!(*state, at(point.0), "the state at the point");
    Some(point)
}

/// Each learner keeps its own point. A state that no learner gathers goes.
#[test]
fn a_point_stays_while_a_learner_gathers_it() {
    let mut held = HeldPoints::default();
    held.floor_moves(Slot(3), at(3));
    assert!(held.states.is_empty(), "nobody gathers the first point");
    held.hold(NodeId(1), Slot(5), None);
    held.floor_moves(Slot(5), at(5));
    held.hold(NodeId(2), Slot(7), None);
    held.floor_moves(Slot(7), at(7));
    held.floor_moves(Slot(8), at(8));
    assert_eq!(point_of(&held, 1), Some(Slot(5)));
    assert_eq!(point_of(&held, 2), Some(Slot(7)));
    assert_eq!(point_of(&held, 3), None);
    assert_eq!(held.states.len(), 2);

    // Learner 1 jumped to its point, and gathers a later one.
    assert!(held.below_floor(NodeId(1), Slot(5)).is_none());
    held.hold(NodeId(1), Slot(9), None);
    assert_eq!(held.states.len(), 1, "the state of the first point goes");
    assert_eq!(point_of(&held, 2), Some(Slot(7)));
}

/// Whether `learner` still has its point after `ticks` ticks.
fn stays(held: &mut HeldPoints, learner: u64, ticks: u32) -> bool {
    for _ in 0..ticks {
        held.tick();
    }
    point_of(held, learner).is_some()
}

/// A learner keeps its point while it asks for later pages. One that asks for
/// nothing, or for a page that it asked for already, loses it after
/// [`HOLD_TICKS`] ticks.
#[test]
fn a_learner_that_does_not_advance_loses_its_point() {
    let mut held = HeldPoints::default();
    let ask = |held: &mut HeldPoints, learner, client: Option<u64>| {
        held.hold(NodeId(learner), Slot(5), client.map(ClientId));
    };
    for learner in 1..=3 {
        ask(&mut held, learner, None);
    }
    held.floor_moves(Slot(5), at(5));
    assert!(stays(&mut held, 1, HOLD_TICKS - 1));
    ask(&mut held, 1, Some(4));
    ask(&mut held, 2, None);
    held.tick();
    assert_eq!(point_of(&held, 1), Some(Slot(5)), "it asked a later page");
    assert_eq!(point_of(&held, 2), None, "it asked the first page again");
    assert_eq!(point_of(&held, 3), None, "it asked nothing");

    assert!(stays(&mut held, 1, HOLD_TICKS - 2));
    ask(&mut held, 1, Some(4));
    ask(&mut held, 1, Some(3));
    assert!(!stays(&mut held, 1, 1), "no page was a later one");
    assert!(held.states.is_empty(), "no client table stays in memory");
}

/// A server holds a point for [`HELD_LEARNERS`] learners at most. The others
/// get its floor, and the ones that have a point still move on.
#[test]
fn a_server_holds_a_bounded_number_of_points() {
    let mut held = HeldPoints::default();
    let most = HELD_LEARNERS as u64;
    for learner in 0..=most {
        held.hold(NodeId(learner), Slot(5), None);
    }
    held.floor_moves(Slot(5), at(5));
    assert_eq!(point_of(&held, most - 1), Some(Slot(5)));
    assert_eq!(point_of(&held, most), None);
    held.hold(NodeId(0), Slot(7), None);
    held.floor_moves(Slot(7), at(7));
    assert_eq!(point_of(&held, 0), Some(Slot(7)));
}
