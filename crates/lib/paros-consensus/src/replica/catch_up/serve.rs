//! The answer of a learner to a `CatchUpRequest` ([`serve`]): a page of its
//! learned log, or its trim point. A node and a replica of the tier answer
//! by the same rule (Compartmentalized Paxos §3.3: a replica heals from a
//! peer replica below the leader's floor point).

use std::collections::BTreeMap;

use crate::contract::limits::{CATCHUP_BATCH, TABLE_ANSWER, TABLE_PAGE};
use crate::journal::state::JournalState;
use crate::journal::{ClientId, Command};
use crate::replica::learned::LearnedLog;
use crate::replica::{ChosenLog, Replica};
use crate::types::{Ballot, Slot, Weigh};

/// One page of the client table of a trim point, as a `TrimmedTo` carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TablePage {
    /// The journal state that the log folded to below the point, with only
    /// the client rows from `start` up to `next`.
    pub(crate) state: JournalState,
    /// The client that the page was asked from, `None` for the first page.
    pub(crate) start: Option<ClientId>,
    /// The first client of the next page, `None` on the last.
    pub(crate) next: Option<ClientId>,
}

/// How many pages of `rows` rows answer one request: as many as hold
/// [`TABLE_PAGE`] rows together, and at most [`TABLE_ANSWER`]. A page is
/// small when a frame is small, and a learner that got one small page for
/// each round trip would take a time that grows with the clients of the
/// journal, while no replica far behind answers a client. The learner
/// counts the pages of an answer by the same rule
/// ([`CatchUp::answer_ended`](super::CatchUp::answer_ended)).
pub(crate) fn answer_pages(rows: usize) -> usize {
    (TABLE_PAGE / rows.max(1)).clamp(1, TABLE_ANSWER)
}

/// What a learner answers to a request from a slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Served {
    /// The slot is below the learner's floor: everything below `point` is
    /// chosen and folded to `state`.
    Trimmed {
        /// The learner's floor.
        point: Slot,
        /// The pages of the client table that answer this request, in cursor
        /// order from the client that it asked from. Each goes in its own
        /// `TrimmedTo`.
        pages: Vec<TablePage>,
    },
    /// The decided `(ballot, command)` of each slot from the request's.
    Page(BTreeMap<Slot, (Ballot, Command)>),
}

/// The answer of a learner with `replica` over `log` to a request from
/// `from_slot`: its trim point when the slot is below its floor, with the
/// pages of its client table from `table_from` that answer one request
/// ([`pages_of_table`]), of at most `table_page` rows each, else a
/// page of its chosen prefix from the slot, bounded by
/// [`CATCHUP_BATCH`] and `page_bytes` (a page always holds its first
/// entry), and cut at the learner's own faulty record. `None` when it holds
/// nothing at or above the slot.
///
/// # Panics
///
/// If a slot the replica knows chosen has no learned record: the
/// deployment writes the record before `Replica::learn`.
pub(crate) fn serve(
    replica: &Replica,
    log: &LearnedLog,
    from_slot: Slot,
    table_from: Option<ClientId>,
    page_bytes: u64,
    table_page: usize,
) -> Option<Served> {
    let ci = replica.chosen_index()?;
    // Below the floor the decided entries were trimmed away, so no page can
    // replay them: the requester jumps to the trim point (#186) and takes
    // the journal state the log folded to below it (#204). No bytes and no
    // ballot: the requester's promise does not move (#180).
    let point = log.floor();
    if from_slot < point {
        return Some(Served::Trimmed {
            point,
            pages: pages_of_table(replica.journal_base(), table_from, table_page),
        });
    }
    if from_slot > ci {
        return None;
    }
    let mut entries: BTreeMap<Slot, (Ballot, Command)> = BTreeMap::new();
    let mut expected = from_slot;
    let mut bytes = 0_u64;
    let mut cut = false;
    for slot in replica.chosen().range(from_slot..=ci) {
        if entries.len() >= CATCHUP_BATCH {
            break;
        }
        // The learner serves only what it can read. Its own faulty record
        // leaves a hole in `chosen`; the page stops *at* the hole rather
        // than skipping it: a page with a silent gap would let the
        // requester's contiguous walk stall on a range this page claimed
        // to cover. Another learner (or its trim point) serves past it.
        if *slot != expected {
            probe!(
                reachable,
                "catch-up: a replay stops at the server's own faulty chosen record"
            );
            break;
        }
        expected = Slot(slot.0 + 1);
        let (ballot, command) = log
            .record(*slot)
            .expect("a chosen slot holds its learned record");
        let weight = command.weight();
        if !entries.is_empty() && bytes.saturating_add(weight) > page_bytes {
            probe!(
                reachable,
                "catch-up: a replay page stops at its byte budget"
            );
            cut = true;
            break;
        }
        bytes = bytes.saturating_add(weight);
        entries.insert(*slot, (ballot, command.clone()));
    }
    if entries.is_empty() {
        return None;
    }
    // A page is bounded, contiguous from the requested slot, and decided
    // end to end.
    assert!(entries.len() <= CATCHUP_BATCH, "a catch-up page is bounded");
    assert!(
        entries.len() == 1 || bytes <= page_bytes,
        "a catch-up page honours its byte budget"
    );
    assert!(
        entries.keys().next() == Some(&from_slot),
        "a catch-up page starts at the requested slot"
    );
    assert!(
        entries
            .keys()
            .zip(entries.keys().skip(1))
            .all(|(a, b)| b.0 == a.0 + 1),
        "a catch-up page is contiguous"
    );
    // A page stops only at its bound, at its byte budget, at the end of the
    // prefix, or at the learner's own hole: never short of a chosen slot it
    // could serve (#269: a mutant that cut every page after one entry
    // survived).
    let last = *entries.keys().next_back().expect("a non-empty page");
    assert!(last <= ci, "a catch-up page ends inside the chosen prefix");
    assert!(
        entries.len() == CATCHUP_BATCH
            || cut
            || last == ci
            || !replica.chosen().contains(&Slot(last.0 + 1)),
        "a catch-up page stops only at its bound, its byte budget, the prefix's end or a hole"
    );
    Some(Served::Page(entries))
}

/// The pages of the client table of `state` that answer one request from
/// `from` (the first row when `None`): [`answer_pages`] pages in cursor
/// order, or fewer when the table ends. Each holds `rows` rows, the last
/// page of the table at most as many, and the scalars of `state`.
///
/// # Panics
///
/// If `rows` is zero: a page with no row never moves its cursor.
pub(crate) fn pages_of_table(
    mut state: JournalState,
    from: Option<ClientId>,
    rows: usize,
) -> Vec<TablePage> {
    assert!(rows > 0, "a table page carries at least one row");
    let mut rest = state.clients.split_off(&from.unwrap_or(ClientId(0)));
    state.clients.clear();
    let mut pages = Vec::new();
    let mut start = from;
    while pages.len() < answer_pages(rows) {
        let next = rest.keys().nth(rows).copied();
        let after = next.map_or_else(BTreeMap::new, |next| rest.split_off(&next));
        let page = std::mem::replace(&mut rest, after);
        assert!(page.len() <= rows, "a table page holds at most its rows");
        assert!(
            page.keys()
                .all(|client| start.is_none_or(|start| *client >= start)),
            "a table page starts at its cursor"
        );
        pages.push(TablePage {
            state: JournalState {
                clients: page,
                ..state.clone()
            },
            start,
            next,
        });
        if next.is_none() {
            break;
        }
        start = next;
    }
    assert!(!pages.is_empty(), "an answer holds at least one page");
    pages
}
