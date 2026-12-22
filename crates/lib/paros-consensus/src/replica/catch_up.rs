//! The learner's **open pull** ([`CatchUp`]): what a `CatchUpRequest` of
//! a learner asked for, and the gate that lets a `TrimmedTo` in only as the
//! answer to such a request. A node and a replica learn the same way, so
//! both hold one; each computes its own need (the lowest slot it misses)
//! and hands it in. It also gathers the pages of the client table of one
//! trim point ([`CatchUp::take_page`]): a learner jumps only once it holds
//! all of them.

pub(crate) mod serve;

use crate::journal::ClientId;
use crate::journal::state::JournalState;
use crate::types::Slot;

/// The lowest slot a `CatchUpRequest` of this learner asked from since its
/// last trim-point jump. Volatile.
///
/// A trim point (`Message::TrimmedTo`) drops every record below it, so a
/// learner takes one only as the answer to an open request below the point
/// ([`CatchUp::takes_trim`]). A request is open while it asks for a slot
/// the learner still misses: one below the need is answered, and closed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CatchUp {
    asked: Option<Slot>,
    /// The pages of one trim point that this learner holds so far, boxed:
    /// a learner seldom holds any, and every node carries a `CatchUp`.
    table: Option<Box<Pages>>,
}

/// The pages of the client table of one trim point that a learner holds:
/// the point, the state with the rows so far, and the first client of the
/// page it waits for.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Pages {
    point: Slot,
    state: JournalState,
    next: ClientId,
}

/// What a page of a trim point does ([`CatchUp::take_page`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Page {
    /// The last page came: the whole state at the point.
    Whole(JournalState),
    /// The learner waits for the page from this client.
    More(ClientId),
    /// The page does not follow the pages held (another point, another
    /// cursor, other scalars, or rows outside its range): the learner
    /// drops what it held and asks from the first page again.
    Restart,
}

impl CatchUp {
    /// The open request, if it still asks for a slot at or above `need`
    /// (the lowest slot the learner misses); a request below `need` is
    /// answered and dropped here.
    pub(crate) fn open(&mut self, need: Slot) -> Option<Slot> {
        if self.asked.is_some_and(|asked| asked < need) {
            self.asked = None;
        }
        assert!(
            self.asked.is_none_or(|asked| asked >= need),
            "an open request asks for a slot the learner misses"
        );
        self.asked
    }

    /// Record a request from `from_slot`: the open request now asks from
    /// the lower of the two.
    pub(crate) fn ask(&mut self, need: Slot, from_slot: Slot) {
        let open = self.open(need);
        self.asked = Some(open.map_or(from_slot, |asked| asked.min(from_slot)));
    }

    /// Whether a trim point at `point` answers an open request: one that
    /// asked below the point.
    pub(crate) fn takes_trim(&mut self, need: Slot, point: Slot) -> bool {
        self.open(need).is_some_and(|asked| asked < point)
    }

    /// The trim-point jump answered every request open below its point.
    pub(crate) fn answered(&mut self) {
        self.asked = None;
        self.table = None;
    }

    /// The first client of the page of a trim point that the learner waits
    /// for, if it holds pages of one: the cursor of its next request.
    pub(crate) fn table_from(&self) -> Option<ClientId> {
        self.table.as_ref().map(|pages| pages.next)
    }

    /// A page of the client table of the trim point `point`: `state` holds
    /// the rows from `start` on, and `next` is the first client of the next
    /// page. Every page of one point carries the same scalars (one fold
    /// below one point gives one state), so a page whose scalars differ is
    /// not of the pages held.
    pub(crate) fn take_page(
        &mut self,
        point: Slot,
        state: JournalState,
        start: Option<ClientId>,
        next: Option<ClientId>,
    ) -> Page {
        let in_range = state.clients.keys().all(|client| {
            start.is_none_or(|start| *client >= start) && next.is_none_or(|next| *client < next)
        });
        let moves = next.is_none_or(|next| start.is_none_or(|start| next > start));
        if !in_range || !moves {
            self.table = None;
            return Page::Restart;
        }
        let mut gathered = match (start, self.table.take()) {
            (None, _) => state,
            (Some(start), Some(mut pages))
                if pages.point == point
                    && pages.next == start
                    && pages.state.scalars() == state.scalars() =>
            {
                pages.state.clients.extend(state.clients);
                pages.state
            }
            (Some(_), _) => return Page::Restart,
        };
        match next {
            Some(next) => {
                self.table = Some(Box::new(Pages {
                    point,
                    state: std::mem::take(&mut gathered),
                    next,
                }));
                Page::More(next)
            }
            None => Page::Whole(gathered),
        }
    }
}

#[cfg(test)]
mod tests;
