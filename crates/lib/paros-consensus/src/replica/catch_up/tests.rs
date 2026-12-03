use super::CatchUp;
use crate::types::Slot;

/// A trim point is taken only below an open request.
#[test]
fn a_trim_point_answers_only_an_open_request_below_it() {
    let mut pull = CatchUp::default();
    assert!(!pull.takes_trim(Slot(0), Slot(5)), "nothing asked");
    pull.ask(Slot(0), Slot(3));
    assert!(!pull.takes_trim(Slot(0), Slot(3)), "asked at the point");
    assert!(pull.takes_trim(Slot(0), Slot(4)), "asked below the point");
    pull.answered();
    assert_eq!(pull.open(Slot(0)), None, "the jump answered it");
}

/// The open request keeps the lowest slot asked, and closes once the
/// learner holds that slot.
#[test]
fn a_request_keeps_its_lowest_slot_until_the_learner_holds_it() {
    let mut pull = CatchUp::default();
    pull.ask(Slot(0), Slot(6));
    pull.ask(Slot(0), Slot(2));
    pull.ask(Slot(0), Slot(4));
    assert_eq!(pull.open(Slot(0)), Some(Slot(2)));
    assert_eq!(pull.open(Slot(2)), Some(Slot(2)), "slot 2 is still missed");
    assert_eq!(pull.open(Slot(3)), None, "slot 2 is held now");
}
