use super::serve::{self, TablePage};
use super::{CatchUp, Page};
use crate::contract::limits::{Limits, TABLE_ANSWER, TABLE_PAGE};
use crate::journal::state::{Executed, JournalState, Outcome};
use crate::journal::{ClientId, RequestId, Seq};
use crate::types::Slot;

/// The answers of lower points before a learner gives its point up.
const PATIENCE: u32 = 4;
/// The limits of the learner of these tests.
const LIMITS: Limits = Limits {
    table_patience: PATIENCE,
    ..Limits::DEFAULT
};

/// The pages that answer one request, at the ceiling of their number.
fn pages_of_table(state: JournalState, from: Option<ClientId>, rows: usize) -> Vec<TablePage> {
    serve::pages_of_table(state, from, rows, TABLE_ANSWER)
}

/// How many pages of `rows` rows answer one request, at that ceiling.
fn answer_pages(rows: usize) -> usize {
    serve::answer_pages(rows, TABLE_ANSWER)
}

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

/// A deployment may cut its answers shorter: the server and the learner then
/// both count by that limit.
#[test]
fn an_answer_ends_at_the_limit_of_its_deployment() {
    let limits = Limits {
        table_answer: 2,
        ..LIMITS
    };
    let mut pull = CatchUp::default();
    let mut answers = 0;
    let state = loop {
        let from = pull.table_from(Slot(0));
        let answer = serve::pages_of_table(table(5), from, 1, limits.table_answer);
        assert!(answer.len() <= 2, "an answer holds two pages at most");
        answers += 1;
        let mut took = Page::Ignore;
        for page in answer {
            took = pull.take_page(Slot(9), page.state, page.start, page.next, &limits);
        }
        match took {
            Page::Whole(state) => break state,
            took => assert!(matches!(took, Page::Ended(_)), "the answer ended"),
        }
    };
    assert_eq!((state, answers), (table(5), 3));
}

/// Gathers a table of `rows` one-row pages at one point. Each answer comes
/// in the order that `order` gives it. Returns how many requests it took.
fn gather(rows: u64, mut order: impl FnMut(&mut Vec<TablePage>)) -> usize {
    let mut pull = CatchUp::default();
    let mut asked = 0;
    loop {
        let from = pull.table_from(Slot(0));
        let mut answer = pages_of_table(table(rows), from, 1);
        asked += 1;
        order(&mut answer);
        let last = answer.len() - 1;
        for (place, page) in answer.into_iter().enumerate() {
            match pull.take_page(Slot(9), page.state, page.start, page.next, &LIMITS) {
                Page::Whole(state) => {
                    assert_eq!(state, table(rows));
                    return asked;
                }
                Page::Ended(_) => assert_eq!(place, last, "it asks after the last page"),
                Page::More(_) | Page::Ignore => {
                    assert!(place < last, "the last page ends the answer");
                }
                Page::Restart => panic!("one point never starts again"),
            }
        }
    }
}

/// A learner asks again once for each answer, not for each page, and the
/// answers give the whole table, in every order of the pages of an answer.
#[test]
fn a_learner_asks_once_for_each_answer() {
    let rows = 3 * TABLE_ANSWER as u64 + 5;
    assert_eq!(gather(rows, |_| {}), 4, "three full answers and the rest");
    assert_eq!(gather(rows, |answer| answer.reverse()), 4);
    assert_eq!(gather(rows, |answer| answer.rotate_left(5)), 4);
}

/// The pages that a learner kept of an older answer, far from its cursor,
/// give way to the nearer ones of the answer that comes now, in every order
/// of its pages.
#[test]
fn far_early_pages_give_way_to_near_ones() {
    let state = table(3 * TABLE_ANSWER as u64);
    let mut pull = CatchUp::default();
    for page in pages_of_table(state.clone(), Some(ClientId(50)), 1) {
        let took = pull.take_page(Slot(9), page.state, page.start, page.next, &LIMITS);
        assert_eq!(took, Page::Ignore, "a page before its turn");
    }
    let mut answer = pages_of_table(state, None, 1);
    answer.reverse();
    let first = answer.pop().expect("an answer holds a page");
    for page in answer {
        let took = pull.take_page(Slot(9), page.state, page.start, page.next, &LIMITS);
        assert_eq!(took, Page::Ignore, "a page before its turn");
    }
    assert_eq!(
        pull.take_page(Slot(9), first.state, first.start, first.next, &LIMITS),
        Page::Ended(ClientId(TABLE_ANSWER as u64 + 1)),
        "the whole answer is taken"
    );
}

/// A learner has room for every page of one answer that starts far from its
/// cursor: they follow at once when the pages before them came.
#[test]
fn a_whole_answer_of_early_pages_has_room() {
    let state = table(3 * TABLE_ANSWER as u64);
    let answer = TABLE_ANSWER as u64;
    let mut pull = CatchUp::default();
    let far = pages_of_table(state.clone(), Some(ClientId(answer + 1)), 1);
    let mut took = Page::Ignore;
    for page in far.into_iter().chain(pages_of_table(state, None, 1)) {
        took = pull.take_page(Slot(9), page.state, page.start, page.next, &LIMITS);
    }
    assert_eq!(took, Page::Ended(ClientId(2 * answer + 1)));
}

/// The end of an answer follows the size of its pages.
#[test]
fn an_answer_of_larger_pages_ends_after_fewer_of_them() {
    let rows = TABLE_PAGE / 3;
    let state = table(7 * rows as u64);
    let mut pull = CatchUp::default();
    let mut ended = Vec::new();
    for place in 1..=7 {
        let from = pull.table_from(Slot(0));
        let page = pages_of_table(state.clone(), from, rows).swap_remove(0);
        let took = pull.take_page(Slot(9), page.state, page.start, page.next, &LIMITS);
        if matches!(took, Page::Ended(_)) {
            ended.push(place);
        }
    }
    assert_eq!(ended, [3, 6]);
}

/// A lost page leaves the later ones waiting: the answer to the next pull
/// brings it, and the learner then asks for what it does not hold.
#[test]
fn the_pages_after_a_lost_one_are_kept() {
    let state = table(2 * TABLE_ANSWER as u64);
    let mut pull = CatchUp::default();
    let mut answer = pages_of_table(state.clone(), None, 1);
    answer.remove(3);
    for page in answer {
        let took = pull.take_page(Slot(9), page.state, page.start, page.next, &LIMITS);
        assert!(matches!(took, Page::More(_) | Page::Ignore));
    }
    let from = pull.table_from(Slot(0));
    assert_eq!(from, Some(ClientId(4)), "it waits for the lost page");
    let page = pages_of_table(state, from, 1).swap_remove(0);
    let after = ClientId(TABLE_ANSWER as u64 + 1);
    assert_eq!(
        pull.take_page(Slot(9), page.state, page.start, page.next, &LIMITS),
        Page::Ended(after)
    );
}

/// The pull of a beat in the middle of an answer, to this peer or to another
/// one, does not move the end of the answer: the learner still asks after
/// its last page.
#[test]
fn a_pull_inside_an_answer_does_not_move_its_end() {
    let mut pull = CatchUp::default();
    let answer = pages_of_table(table(3 * TABLE_ANSWER as u64), None, 1);
    let last = answer.len() - 1;
    for (place, page) in answer.into_iter().enumerate() {
        let next = page.next.expect("the table goes on");
        let took = pull.take_page(Slot(9), page.state, page.start, page.next, &LIMITS);
        let expected = if place == last {
            Page::Ended(next)
        } else {
            Page::More(next)
        };
        assert_eq!(took, expected, "page {place}");
        assert_eq!(pull.table_from(Slot(0)), Some(next), "a pull of the beat");
    }
}

/// A late page of a point whose peer is lost does not hold the learner: it
/// takes the first page of the lower point that a live peer serves.
#[test]
fn a_learner_with_no_first_page_takes_a_lower_point() {
    let mut pull = CatchUp::default();
    assert_eq!(page(&mut pull, 9, Some(3)), Page::Ignore, "a late page");
    assert_eq!(pull.table_from(Slot(0)), None, "it asks for a first page");
    assert_eq!(page(&mut pull, 7, None), Page::More(ClientId(3)));
}

/// The later pages of one answer of a lower point are not more answers: they
/// do not make the learner give up the point that it gathers.
#[test]
fn one_answer_of_a_lower_point_counts_once() {
    let mut pull = CatchUp::default();
    assert_eq!(page(&mut pull, 9, None), Page::More(ClientId(3)));
    let limits = Limits {
        table_patience: 2,
        ..LIMITS
    };
    for page in pages_of_table(table(40), Some(ClientId(3)), 1) {
        let took = pull.take_page(Slot(7), page.state, page.start, page.next, &limits);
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
        match pull.take_page(Slot(9), page, from, next, &LIMITS) {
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
    pull.take_page(Slot(point), state, from, next, &LIMITS)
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
    assert_eq!(
        page(&mut pull, 14, None),
        Page::More(ClientId(5)),
        "the later page waited for the first one"
    );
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
        pull.take_page(Slot(9), state, Some(ClientId(3)), next, &LIMITS),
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
        pull.take_page(Slot(9), table(3), None, Some(ClientId(2)), &LIMITS),
        Page::Ignore,
        "a row past next"
    );
    assert_eq!(
        pull.take_page(
            Slot(9),
            table(0),
            Some(ClientId(4)),
            Some(ClientId(4)),
            &LIMITS
        ),
        Page::Ignore,
        "a cursor that does not move"
    );
    assert_eq!(
        pull.take_page(Slot(9), table(2), None, Some(ClientId(2)), &LIMITS),
        Page::Ignore,
        "a row at next belongs to the next page"
    );
}
