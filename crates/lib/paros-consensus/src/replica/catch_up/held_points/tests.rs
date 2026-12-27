use super::{HOLD_TICKS, HeldPoints};
use crate::journal::Seq;
use crate::journal::state::JournalState;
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
    held.hold(NodeId(1), Slot(5));
    held.floor_moves(Slot(5), at(5));
    held.hold(NodeId(2), Slot(7));
    held.floor_moves(Slot(7), at(7));
    held.floor_moves(Slot(8), at(8));
    assert_eq!(point_of(&held, 1), Some(Slot(5)));
    assert_eq!(point_of(&held, 2), Some(Slot(7)));
    assert_eq!(point_of(&held, 3), None);
    assert_eq!(held.states.len(), 2);

    // Learner 1 jumped to its point, and gathers a later one.
    assert!(held.below_floor(NodeId(1), Slot(5)).is_none());
    held.hold(NodeId(1), Slot(9));
    assert_eq!(held.states.len(), 1, "the state of the first point goes");
    assert_eq!(point_of(&held, 2), Some(Slot(7)));
}

/// A learner that asks nothing for [`HOLD_TICKS`] ticks loses its point. One
/// that still asks keeps it.
#[test]
fn a_learner_that_stops_loses_its_point() {
    let mut held = HeldPoints::default();
    held.hold(NodeId(1), Slot(5));
    held.hold(NodeId(2), Slot(5));
    held.floor_moves(Slot(5), at(5));
    for _ in 1..HOLD_TICKS {
        held.tick();
    }
    held.hold(NodeId(1), Slot(5));
    held.tick();
    assert_eq!(point_of(&held, 1), Some(Slot(5)));
    assert_eq!(point_of(&held, 2), None);
    for _ in 1..HOLD_TICKS {
        held.tick();
    }
    assert_eq!(point_of(&held, 1), None);
    assert!(held.states.is_empty(), "no client table stays in memory");
}
