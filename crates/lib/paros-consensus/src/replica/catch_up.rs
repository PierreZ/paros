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
use crate::replica::catch_up::serve::answer_pages;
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
/// the point, the state with the rows so far, the first client of the page
/// it waits for, how many pages it took since its last request and the rows
/// of the last one, and the answers of lower points that came since the
/// last page of this point.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Pages {
    point: Slot,
    state: JournalState,
    next: ClientId,
    taken: usize,
    rows: usize,
    lower: u32,
}

/// What a page of a trim point does ([`CatchUp::take_page`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Page {
    /// The last page came: the whole state at the point.
    Whole(JournalState),
    /// The learner waits for the page from this client. It asks for it once
    /// the answer that brought this page ended ([`CatchUp::answer_ended`]).
    More(ClientId),
    /// A later page of a point that the learner holds no first page of
    /// (a higher point), or one more answer of a lower point when no peer
    /// serves the held one: the learner holds nothing now, and asks for the
    /// first page.
    Restart,
    /// A duplicate, a page of a lower point while a peer may still serve the
    /// held one, a later page while the learner holds nothing (the rest of
    /// an answer whose first page made it ask again, or came not), or a page
    /// no correct peer sends: the learner keeps what it holds and sends
    /// nothing. Its next pull asks for the page it waits for.
    Ignore,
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
    /// for, if it holds pages of a point above `need`: the cursor of the
    /// request that it sends now, whose answer starts there. Pages of a point at or below `need` are of no use any
    /// more (the learner holds that slot by other means), and are dropped.
    pub(crate) fn table_from(&mut self, need: Slot) -> Option<ClientId> {
        if self.table.as_ref().is_some_and(|pages| pages.point <= need) {
            self.table = None;
        }
        self.table.as_mut().map(|pages| {
            pages.taken = 0;
            pages.next
        })
    }

    /// Whether the page that the learner just took ([`Page::More`]) is the
    /// last one of the answer to its request, so that it asks for the next
    /// ones. A request for each page would bring every later page of the
    /// answer once more. A page lost on the way leaves the count short: the
    /// pull of the next beat asks then.
    pub(crate) fn answer_ended(&self) -> bool {
        self.table
            .as_ref()
            .is_some_and(|pages| pages.taken >= answer_pages(pages.rows))
    }

    /// A page of the client table of the trim point `point`: `state` holds
    /// the rows from `start` on, and `next` is the first client of the next
    /// page.
    ///
    /// Every page of one point carries the same state (one fold below one
    /// point gives one state), whichever peer serves it, so the learner
    /// gathers the pages of one point in cursor order from any peer. A
    /// learner can have several requests in flight (the beat pull, the
    /// stall broadcast), so the same page can come more than once: a page
    /// that does not continue the held ones is a duplicate, and the learner
    /// ignores it and sends nothing ([`Page::Ignore`]). A higher point
    /// replaces a lower one (a floor only moves up): its first page starts
    /// the gathering again, and a later page of it asks for its first page
    /// ([`Page::Restart`]). A lower point is ignored while a peer serves the
    /// held one. The only peer at the held point can be lost for good, so
    /// after `patience` answers of lower points with no page of the held
    /// point the learner drops what it holds and takes the point that its
    /// peers serve ([`Page::Restart`]). A page that breaks its own range, or carries
    /// other scalars than the held pages, comes from no correct peer and is
    /// ignored.
    pub(crate) fn take_page(
        &mut self,
        point: Slot,
        state: JournalState,
        start: Option<ClientId>,
        next: Option<ClientId>,
        patience: u32,
    ) -> Page {
        let in_range = state.clients.keys().all(|client| {
            start.is_none_or(|start| *client >= start) && next.is_none_or(|next| *client < next)
        });
        let moves = next.is_none_or(|next| start.is_none_or(|start| next > start));
        if !in_range || !moves {
            return Page::Ignore;
        }
        let held = self.table.as_ref().map(|pages| (pages.point, pages.next));
        if let Some(pages) = self.table.as_mut() {
            if point < pages.point {
                // One request brings many pages: only the first of them
                // counts as the answer of a peer at a lower point.
                if start.is_some_and(|start| start != pages.next) {
                    return Page::Ignore;
                }
                pages.lower += 1;
                if pages.lower < patience {
                    return Page::Ignore;
                }
                probe!(
                    reachable,
                    "catch-up: a learner gives up a trim point that no peer serves"
                );
                self.table = None;
                return Page::Restart;
            }
            pages.lower = 0;
        }
        let rows = state.clients.len();
        let mut taken = 0;
        let gathered = match (held, start) {
            // A first page of the held point again, or a page of the held
            // point that does not follow the held ones: a duplicate.
            (Some((at, _)), None) if point == at => return Page::Ignore,
            (Some((at, cursor)), Some(start)) if point == at && start != cursor => {
                return Page::Ignore;
            }
            // A later page while the learner holds nothing: the beat pull
            // asks for the first one.
            (None, Some(_)) => return Page::Ignore,
            (Some((at, _)), Some(_)) if point > at => {
                self.table = None;
                return Page::Restart;
            }
            // A first page, of no held point or of a higher one.
            (_, None) => state,
            // The page that follows the held ones.
            (Some(_), Some(_)) => {
                let mut pages = self.table.take().expect("the held pages");
                if pages.state.scalars() != state.scalars() {
                    self.table = Some(pages);
                    return Page::Ignore;
                }
                taken = pages.taken;
                pages.state.clients.extend(state.clients);
                pages.state
            }
        };
        if let Some(next) = next {
            self.table = Some(Box::new(Pages {
                point,
                state: gathered,
                next,
                taken: taken + 1,
                rows,
                lower: 0,
            }));
            Page::More(next)
        } else {
            self.table = None;
            Page::Whole(gathered)
        }
    }
}

#[cfg(test)]
mod tests;
