use super::serve::{answer_pages, pages_of_table};
use super::{CatchUp, Page};
use crate::contract::limits::{TABLE_ANSWER, TABLE_PAGE};
use crate::journal::state::{Executed, JournalState, Outcome};
use crate::journal::{ClientId, RequestId, Seq};
use crate::types::Slot;

/// The pages of lower points before a learner gives its point up.
const PATIENCE: u32 = 4;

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

/// The first page of the answer to a request from `from`, and the first
/// client of the next one.
fn page_of_table(
    state: JournalState,
    from: Option<ClientId>,
    rows: usize,
) -> (JournalState, Option<ClientId>) {
    let page = pages_of_table(state, from, rows).swap_remove(0);
    assert_eq!(page.start, from, "an answer starts at the cursor asked");
    (page.state, page.next)
}

/// Small pages go many to an answer, and a page at the ceiling goes alone.
#[test]
fn an_answer_holds_many_small_pages_or_one_full_page() {
    assert_eq!(answer_pages(1), TABLE_ANSWER);
    assert_eq!(answer_pages(TABLE_PAGE / 2), 2);
    assert_eq!(answer_pages(TABLE_PAGE / 2 + 1), 1);
    assert_eq!(answer_pages(TABLE_PAGE), 1);
}

/// A learner asks again once for each answer, not for each page, and the
/// answers that it asks for give the whole table.
#[test]
fn a_learner_asks_once_for_each_answer() {
    let rows = 3 * TABLE_ANSWER as u64 + 5;
    let mut pull = CatchUp::default();
    let mut asked = 1;
    let mut answer = pages_of_table(table(rows), None, 1).into_iter();
    let gathered = loop {
        let page = answer.next().expect("the answer goes on to its end");
        match pull.take_page(Slot(9), page.state, page.start, page.next, PATIENCE) {
            Page::Whole(state) => break state,
            Page::More(_) if pull.answer_ended() => {
                assert_eq!(answer.next(), None, "it asks after the last page");
                let from = pull.table_from(Slot(0));
                asked += 1;
                answer = pages_of_table(table(rows), from, 1).into_iter();
            }
            Page::More(_) => {}
            other => panic!("pages in order give {other:?}"),
        }
    };
    assert_eq!(gathered, table(rows));
    assert_eq!(asked, 4, "three full answers and the rest");
}

/// A pull of the beat in the middle of an answer starts the count again:
/// its own answer starts at the cursor of that time. The copies that the two
/// answers share are ignored, and the learner asks after the last page of
/// the second one.
#[test]
fn a_pull_inside_an_answer_moves_its_end() {
    let state = table(3 * TABLE_ANSWER as u64);
    let mut pull = CatchUp::default();
    let mut first = pages_of_table(state.clone(), None, 1).into_iter();
    for page in first.by_ref().take(10) {
        let took = pull.take_page(Slot(9), page.state, page.start, page.next, PATIENCE);
        assert!(matches!(took, Page::More(_)));
    }
    let second = pages_of_table(state, pull.table_from(Slot(0)), 1);
    let last = second.len() - 1;
    for page in first {
        let took = pull.take_page(Slot(9), page.state, page.start, page.next, PATIENCE);
        assert!(matches!(took, Page::More(_)));
        assert!(!pull.answer_ended(), "the second answer goes on");
    }
    for (place, page) in second.into_iter().enumerate() {
        let took = pull.take_page(Slot(9), page.state, page.start, page.next, PATIENCE);
        if matches!(took, Page::More(_)) {
            assert_eq!(pull.answer_ended(), place == last, "page {place}");
        }
    }
}

/// The later pages of one answer of a lower point are not more answers: they
/// do not make the learner give up the point that it gathers.
#[test]
fn one_answer_of_a_lower_point_counts_once() {
    let mut pull = CatchUp::default();
    assert_eq!(page(&mut pull, 9, None), Page::More(ClientId(3)));
    for page in pages_of_table(table(40), Some(ClientId(3)), 1) {
        let took = pull.take_page(Slot(7), page.state, page.start, page.next, 2);
        assert_eq!(took, Page::Ignore);
    }
    assert_eq!(
        pull.table_from(Slot(0)),
        Some(ClientId(3)),
        "the point stays"
    );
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
        match pull.take_page(Slot(9), page, from, next, PATIENCE) {
            Page::More(at) => {
                assert_eq!(
                    pull.table_from(Slot(0)),
                    Some(at),
                    "the next request asks from the cursor"
                );
                from = Some(at);
            }
            Page::Whole(state) => break state,
            other => panic!("pages in order give {other:?}"),
        }
    };
    assert_eq!(gathered, table(5));
    assert_eq!(
        pull.table_from(Slot(0)),
        None,
        "nothing is held after the last page"
    );
}

/// The page of `table(5)` at the trim point `point` from the cursor `from`,
/// in pages of two rows.
fn page(pull: &mut CatchUp, point: u64, from: Option<u64>) -> Page {
    let from = from.map(ClientId);
    let (state, next) = page_of_table(table(5), from, 2);
    pull.take_page(Slot(point), state, from, next, PATIENCE)
}

/// Two request chains answered in lockstep (the beat pull beside the
/// answer chain) bring each page twice: the copies are ignored, and the
/// learner still gathers the whole table.
#[test]
fn a_page_that_comes_twice_is_ignored() {
    let mut pull = CatchUp::default();
    assert_eq!(page(&mut pull, 9, None), Page::More(ClientId(3)));
    assert_eq!(page(&mut pull, 9, None), Page::Ignore, "a first page again");
    assert_eq!(page(&mut pull, 9, Some(3)), Page::More(ClientId(5)));
    assert_eq!(
        page(&mut pull, 9, Some(3)),
        Page::Ignore,
        "a taken page again"
    );
    assert!(matches!(page(&mut pull, 9, Some(5)), Page::Whole(state) if state == table(5)));
    assert_eq!(
        page(&mut pull, 9, Some(5)),
        Page::Ignore,
        "after the jump, nothing is held"
    );
}

/// Two peers at different floors: the pages of the lower point are
/// ignored once the learner gathers a higher one, and a later page of a
/// higher point asks for its first page.
#[test]
fn a_higher_point_replaces_a_lower_one() {
    let mut pull = CatchUp::default();
    assert_eq!(page(&mut pull, 9, None), Page::More(ClientId(3)));
    assert_eq!(
        page(&mut pull, 12, None),
        Page::More(ClientId(3)),
        "a higher first page"
    );
    assert_eq!(
        page(&mut pull, 9, Some(3)),
        Page::Ignore,
        "a page of the lower point"
    );
    assert_eq!(
        page(&mut pull, 9, None),
        Page::Ignore,
        "a first page of the lower point"
    );
    assert_eq!(
        page(&mut pull, 14, Some(3)),
        Page::Restart,
        "a later page of a higher point"
    );
    assert_eq!(
        pull.table_from(Slot(0)),
        None,
        "it asks from the first page"
    );
    assert_eq!(page(&mut pull, 14, None), Page::More(ClientId(3)));
    assert_eq!(page(&mut pull, 14, Some(3)), Page::More(ClientId(5)));
    assert!(matches!(page(&mut pull, 14, Some(5)), Page::Whole(_)));
}

/// The peer at the held point is lost, and the others serve a lower one: the
/// learner gives the held point up after [`PATIENCE`] of their answers, and
/// gathers the lower point. One page of the held point starts the count
/// again: a peer still serves it.
#[test]
fn a_point_that_no_peer_serves_is_given_up() {
    let mut pull = CatchUp::default();
    assert_eq!(page(&mut pull, 9, None), Page::More(ClientId(3)));
    for _ in 1..PATIENCE {
        assert_eq!(page(&mut pull, 7, Some(3)), Page::Ignore);
    }
    assert_eq!(page(&mut pull, 9, None), Page::Ignore, "a peer serves it");
    for _ in 1..PATIENCE {
        assert_eq!(page(&mut pull, 7, Some(3)), Page::Ignore);
        assert_eq!(pull.table_from(Slot(0)), Some(ClientId(3)));
    }
    assert_eq!(page(&mut pull, 7, Some(3)), Page::Restart);
    assert_eq!(pull.table_from(Slot(0)), None, "it asks for the first page");
    assert_eq!(page(&mut pull, 7, None), Page::More(ClientId(3)));
    assert_eq!(page(&mut pull, 7, Some(3)), Page::More(ClientId(5)));
    assert_eq!(page(&mut pull, 7, Some(5)), Page::Whole(table(5)));
}

/// A page that skips a page, or carries other scalars than the held
/// pages, is ignored: the learner keeps what it holds.
#[test]
fn a_page_that_does_not_follow_is_ignored() {
    let mut pull = CatchUp::default();
    assert_eq!(page(&mut pull, 9, None), Page::More(ClientId(3)));
    assert_eq!(page(&mut pull, 9, Some(5)), Page::Ignore, "a skipped page");
    let (mut state, next) = page_of_table(table(5), Some(ClientId(3)), 2);
    state.next_seq = Seq(8);
    assert_eq!(
        pull.take_page(Slot(9), state, Some(ClientId(3)), next, PATIENCE),
        Page::Ignore,
        "other scalars"
    );
    assert_eq!(
        pull.table_from(Slot(0)),
        Some(ClientId(3)),
        "the held pages stay"
    );
}

/// Pages of a point at or below the slot that the learner needs are of no
/// use: they are dropped, and the next request asks for no page.
#[test]
fn pages_below_the_need_are_dropped() {
    let mut pull = CatchUp::default();
    assert_eq!(page(&mut pull, 9, None), Page::More(ClientId(3)));
    assert_eq!(pull.table_from(Slot(8)), Some(ClientId(3)));
    assert_eq!(pull.table_from(Slot(9)), None);
}

/// A page whose rows leave its range, or whose cursor does not move, is
/// ignored.
#[test]
fn a_page_outside_its_range_is_ignored() {
    let mut pull = CatchUp::default();
    assert_eq!(
        pull.take_page(Slot(9), table(3), None, Some(ClientId(2)), PATIENCE),
        Page::Ignore,
        "a row past next"
    );
    assert_eq!(
        pull.take_page(
            Slot(9),
            table(0),
            Some(ClientId(4)),
            Some(ClientId(4)),
            PATIENCE
        ),
        Page::Ignore,
        "a cursor that does not move"
    );
    assert_eq!(
        pull.take_page(Slot(9), table(2), None, Some(ClientId(2)), PATIENCE),
        Page::Ignore,
        "a row at next belongs to the next page"
    );
}
