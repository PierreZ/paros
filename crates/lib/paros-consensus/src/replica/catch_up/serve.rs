//! The answer of a learner to a `CatchUpRequest` ([`serve`]): a page of its
//! learned log, or its trim point. A node and a replica of the tier answer
//! by the same rule (Compartmentalized Paxos §3.3: a replica heals from a
//! peer replica below the leader's floor point).

use std::collections::BTreeMap;

use crate::contract::limits::CATCHUP_BATCH;
use crate::journal::state::JournalState;
use crate::journal::{ClientId, Command};
use crate::replica::learned::LearnedLog;
use crate::replica::{ChosenLog, Replica};
use crate::types::{Ballot, Slot, Weigh};

/// What a learner answers to a request from a slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Served {
    /// The slot is below the learner's floor: everything below `point` is
    /// chosen and folded to `state`.
    Trimmed {
        /// The learner's floor.
        point: Slot,
        /// The journal state its log folded to below `point`, with one page
        /// of its client table: the rows from `start` on.
        state: JournalState,
        /// The first client of the page, as the request asked.
        start: Option<ClientId>,
        /// The first client of the next page, `None` on the last.
        next: Option<ClientId>,
    },
    /// The decided `(ballot, command)` of each slot from the request's.
    Page(BTreeMap<Slot, (Ballot, Command)>),
}

/// The answer of a learner with `replica` over `log` to a request from
/// `from_slot`: its trim point when the slot is below its floor, with the
/// page of its client table from `table_from`, of at most `table_page`
/// rows ([`page_of_table`]), else a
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
        let (state, next) = page_of_table(replica.journal_base(), table_from, table_page);
        return Some(Served::Trimmed {
            point,
            state,
            start: table_from,
            next,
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

/// The page of the client table of `state` from `from` (the first row when
/// `None`), of at most `rows` rows: `state` with only those rows, and the
/// first client of the next page, `None` when the page holds the last row.
///
/// # Panics
///
/// If `rows` is zero: a page with no row never moves its cursor.
pub(crate) fn page_of_table(
    mut state: JournalState,
    from: Option<ClientId>,
    rows: usize,
) -> (JournalState, Option<ClientId>) {
    assert!(rows > 0, "a table page carries at least one row");
    let mut page = state.clients.split_off(&from.unwrap_or(ClientId(0)));
    let next = page.keys().nth(rows).copied();
    if let Some(next) = next {
        page.split_off(&next);
    }
    assert!(page.len() <= rows, "a table page holds at most its rows");
    assert!(
        page.keys()
            .all(|client| from.is_none_or(|from| *client >= from)),
        "a table page starts at its cursor"
    );
    state.clients = page;
    (state, next)
}
