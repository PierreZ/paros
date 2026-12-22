use super::serve::page_of_table;
use super::{CatchUp, Page};
use crate::journal::state::{Executed, JournalState, Outcome};
use crate::journal::{ClientId, RequestId, Seq};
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

/// A state with the client rows `1..=rows` at `next_seq` 7.
fn table(rows: u64) -> JournalState {
    let mut state = JournalState {
        next_seq: Seq(7),
        ..JournalState::default()
    };
    for client in 1..=rows {
        state.clients.insert(
            ClientId(client),
            Executed {
                id: RequestId(client),
                outcome: Outcome::Accepted {
                    seq: Seq(client),
                    count: 1,
                },
            },
        );
    }
    state
}

/// A table cut in pages of two rows: each page starts at its cursor, holds
/// at most two rows, and names the first client of the next page.
#[test]
fn a_table_is_cut_in_pages_at_its_cursor() {
    let (first, next) = page_of_table(table(5), None, 2);
    assert_eq!(
        first.clients.keys().copied().collect::<Vec<_>>(),
        [ClientId(1), ClientId(2)]
    );
    assert_eq!(next, Some(ClientId(3)));
    assert_eq!(
        first.scalars(),
        table(5).scalars(),
        "every page keeps the scalars"
    );
    let (last, next) = page_of_table(table(5), Some(ClientId(5)), 2);
    assert_eq!(
        last.clients.keys().copied().collect::<Vec<_>>(),
        [ClientId(5)]
    );
    assert_eq!(next, None, "the last page names no next one");
    let (whole, next) = page_of_table(table(2), None, 2);
    assert_eq!((whole, next), (table(2), None), "a small table is one page");
}

/// The pages of one point, in order, gather to the whole table.
#[test]
fn the_pages_of_one_point_gather_to_the_whole_table() {
    let mut pull = CatchUp::default();
    let mut from = None;
    let gathered = loop {
        let (page, next) = page_of_table(table(5), from, 2);
        match pull.take_page(Slot(9), page, from, next) {
            Page::More(at) => {
                assert_eq!(
                    pull.table_from(),
                    Some(at),
                    "the next request asks from the cursor"
                );
                from = Some(at);
            }
            Page::Whole(state) => break state,
            Page::Restart => panic!("pages in order never restart"),
        }
    };
    assert_eq!(gathered, table(5));
    assert_eq!(
        pull.table_from(),
        None,
        "nothing is held after the last page"
    );
}

/// A page that does not follow the held ones (another point, another
/// cursor or other scalars) drops what the learner held: it asks again
/// from the first page.
#[test]
fn a_page_that_does_not_follow_restarts_the_table() {
    let first = |pull: &mut CatchUp| {
        let (page, next) = page_of_table(table(5), None, 2);
        assert_eq!(
            pull.take_page(Slot(9), page, None, next),
            Page::More(ClientId(3))
        );
    };
    let mut pull = CatchUp::default();
    first(&mut pull);
    let (page, next) = page_of_table(table(5), Some(ClientId(3)), 2);
    assert_eq!(
        pull.take_page(Slot(10), page, Some(ClientId(3)), next),
        Page::Restart,
        "another point"
    );
    assert_eq!(pull.table_from(), None);

    first(&mut pull);
    let (page, next) = page_of_table(table(5), Some(ClientId(5)), 2);
    assert_eq!(
        pull.take_page(Slot(9), page, Some(ClientId(5)), next),
        Page::Restart,
        "a skipped page"
    );

    first(&mut pull);
    let (mut page, next) = page_of_table(table(5), Some(ClientId(3)), 2);
    page.next_seq = Seq(8);
    assert_eq!(
        pull.take_page(Slot(9), page, Some(ClientId(3)), next),
        Page::Restart,
        "other scalars"
    );
}

/// A page whose rows leave its range, or whose cursor does not move, is
/// refused whole.
#[test]
fn a_page_outside_its_range_is_refused() {
    let mut pull = CatchUp::default();
    assert_eq!(
        pull.take_page(Slot(9), table(3), None, Some(ClientId(2))),
        Page::Restart,
        "a row past next"
    );
    assert_eq!(
        pull.take_page(Slot(9), table(0), Some(ClientId(4)), Some(ClientId(4))),
        Page::Restart,
        "a cursor that does not move"
    );
}
