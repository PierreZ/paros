//! The learner's **open pull** ([`CatchUp`]): what a `CatchUpRequest` of
//! a learner asked for, and the gate that lets a `TrimmedTo` in only as the
//! answer to such a request. A node and a replica learn the same way, so
//! both hold one; each computes its own need (the lowest slot it misses)
//! and hands it in. It also gathers the pages of the client table of one
//! trim point ([`CatchUp::take_page`]): a learner jumps only once it holds
//! all of them.
//!
//! It also sets the pace of the pages ([`CatchUp::next_page`]): a learner
//! that a beat told of a higher chosen index asks for the next pages as soon
//! as the last page of an answer moves its prefix, with at most one such request in flight, and
//! the next beat is the retry.

pub(crate) mod serve;

use std::collections::BTreeMap;

use crate::contract::limits::TABLE_ANSWER;
use crate::journal::ClientId;
use crate::journal::state::JournalState;
use crate::replica::catch_up::serve::answer_pages;
use crate::types::{Ballot, Slot};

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
    /// The beat that this learner compared its chosen prefix with last.
    beat: Option<(Ballot, u64)>,
    /// The highest chosen index that a beat told this learner of.
    heard: Option<Slot>,
    /// The first slot of the page that the learner waits for, while an
    /// answer is on its way: the next page of an answer that has not ended,
    /// or the first page of the answer to a request for more
    /// ([`CatchUp::next_page`]).
    chained: Option<Slot>,
}

/// The pages of the client table of one trim point that a learner holds.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Pages {
    point: Slot,
    /// The state at the point with the rows so far.
    state: JournalState,
    /// The first client of the page that the learner waits for, `None`
    /// while it waits for the first page.
    next: Option<ClientId>,
    /// How many pages `state` holds.
    taken: usize,
    /// The pages that came before their turn, by their first client: at most
    /// [`TABLE_ANSWER`].
    early: BTreeMap<ClientId, EarlyPage>,
    /// The answers of lower points since the last page of this point.
    lower: u32,
}

/// The state of a page that came before its turn, and the first client of
/// the page after it.
type EarlyPage = (JournalState, Option<ClientId>);

impl Pages {
    /// No page yet of the trim point `point`.
    fn at(point: Slot) -> Self {
        Self {
            point,
            state: JournalState::default(),
            next: None,
            taken: 0,
            early: BTreeMap::new(),
            lower: 0,
        }
    }

    /// Keeps a page that came before its turn, and drops a copy of a page
    /// taken before. Of more than [`TABLE_ANSWER`] pages it keeps the nearest
    /// ones: the far ones of an older answer must not keep out those of the
    /// answer that comes now.
    fn keep(&mut self, start: ClientId, page: EarlyPage) {
        self.early.insert(start, page);
        if let Some(cursor) = self.next {
            self.early = self.early.split_off(&cursor);
        }
        if self.early.len() > TABLE_ANSWER {
            self.early.pop_last();
        }
        assert!(
            self.early.len() <= TABLE_ANSWER,
            "a learner keeps at most one answer of early pages"
        );
    }

    /// Takes the page that the learner waits for, and every early page that
    /// follows it. The learner asks for more each time it took as many pages
    /// as one answer holds ([`answer_pages`]). The count is of the pages
    /// taken, not of the pages since a request: a pull of the beat, to this
    /// peer or to another one, then moves no end.
    fn take(mut self: Box<Self>, page: EarlyPage) -> (Option<Box<Self>>, Page) {
        let (mut page, mut next) = page;
        let mut ended = false;
        loop {
            let rows = page.clients.len();
            if self.taken == 0 {
                self.state = page;
            } else if self.state.scalars() == page.scalars() {
                self.state.clients.append(&mut page.clients);
            } else {
                break;
            }
            self.taken += 1;
            ended |= self.taken.is_multiple_of(answer_pages(rows));
            self.next = next;
            let Some(cursor) = next else {
                return (None, Page::Whole(self.state));
            };
            self.early = self.early.split_off(&cursor);
            let Some(early) = self.early.remove(&cursor) else {
                break;
            };
            (page, next) = early;
        }
        let cursor = self.next.expect("a page before the last names the next");
        let took = if ended {
            Page::Ended(cursor)
        } else {
            Page::More(cursor)
        };
        (Some(self), took)
    }
}

/// What a page of a trim point does ([`CatchUp::take_page`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Page {
    /// The last page came: the whole state at the point.
    Whole(JournalState),
    /// The learner waits for the page from this client, which the answer to
    /// its request still brings.
    More(ClientId),
    /// The learner waits for the page from this client, and asks for it: the
    /// answer to its request ended.
    Ended(ClientId),
    /// A later page of a higher point than the held one, or one more answer
    /// of a lower point when no peer serves the held one: the learner drops
    /// the pages that it held, and asks for the first page.
    Restart,
    /// A duplicate, a page of a lower point while a peer may still serve the
    /// held one, a page before its turn (the learner keeps it), or a page
    /// that no correct peer sends: the learner sends nothing. Its next pull
    /// asks for the page that it waits for.
    Ignore,
}

impl CatchUp {
    /// Whether the beat `number` at `ballot` is no copy of the last one. A
    /// driver may send copies of its last beat while its disk holds it: a
    /// learner that compared its chosen prefix with each of them would ask for
    /// the same page, or push it, one time for each copy, and the sender would
    /// find them all at once. The next beat asks again for what was lost. Zero
    /// is a beat with no number: it is never a copy.
    pub(crate) fn first_of(&mut self, ballot: Ballot, number: u64) -> bool {
        let copy = number > 0 && self.beat == Some((ballot, number));
        if copy {
            probe!(reachable, "catch-up: a copy of a beat asks for nothing");
        }
        self.beat = Some((ballot, number));
        !copy
    }

    /// A beat told this learner that its sender has chosen up to `commit`.
    /// The beat is the retry of every pull, so it also ends the wait for
    /// the answer of a request for the next page: a lost answer stops the
    /// chain of pages until the next beat. A leader gets no beat: a chain
    /// it left open stays closed while it leads, and it learns one page for
    /// each push of a peer, as without the chain.
    pub(crate) fn heard_beat(&mut self, commit: Option<Slot>) {
        self.heard = self.heard.max(commit);
        self.chained = None;
    }

    /// Whether the learner asks for the next page at once, after a page of
    /// the slots `page` (its first and its last one) moved its chosen index
    /// from `before` to `after`. It does when the page ends its answer
    /// (`last`), it moved the index, a beat told of a higher one, and it is
    /// the page that the learner waits for (or the learner waits for none).
    /// A page that does not end its answer asks nothing: the page after it
    /// is on its way, and the learner waits for that one. So each answer
    /// brings at most one request, a copy of a page moves nothing and asks
    /// nothing, and at most one request for a next page is in flight between
    /// two beats.
    pub(crate) fn next_page(
        &mut self,
        page: Option<(Slot, Slot)>,
        last: bool,
        before: Option<Slot>,
        after: Option<Slot>,
    ) -> bool {
        let awaited = self
            .chained
            .is_none_or(|asked| page.is_some_and(|(first, _)| first == asked));
        if !awaited {
            return false;
        }
        let moved = after > before;
        if last {
            let next = moved && self.heard > after;
            if !next {
                self.chained = None;
            }
            return next;
        }
        if let Some((_, end)) = page
            && (moved || self.chained.is_some())
        {
            self.chained = Some(Slot(end.0 + 1));
        }
        false
    }

    /// The learner asked for the next page from `from_slot`.
    pub(crate) fn chained(&mut self, from_slot: Slot) {
        self.chained = Some(from_slot);
    }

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

    /// The first client of the page that the learner waits for, if it holds
    /// pages of a trim point above `need`: the cursor of its next request.
    /// Pages of a point at or below `need` are of no use any more (the
    /// learner holds that slot by other means), and are dropped.
    pub(crate) fn table_from(&mut self, need: Slot) -> Option<ClientId> {
        if self.table.as_ref().is_some_and(|pages| pages.point <= need) {
            self.table = None;
        }
        self.table.as_ref().and_then(|pages| pages.next)
    }

    /// A page of the client table of the trim point `point`: `state` holds
    /// the rows from `start` on, and `next` is the first client of the next
    /// page.
    ///
    /// Every page of one point carries the same state (one fold below one
    /// point gives one state), whichever peer serves it, so the learner
    /// gathers the pages of one point in cursor order from any peer. One
    /// request brings many pages, and the network can change their order: the
    /// learner keeps a page that comes before its turn. A learner can have
    /// several requests in flight (the beat pull, the stall broadcast), so
    /// the same page can come more than once: a copy does nothing
    /// ([`Page::Ignore`]). A higher point replaces a lower one (a floor only
    /// moves up): its first page starts the gathering again, and a later page
    /// of it asks for its first page ([`Page::Restart`]). A lower point is
    /// ignored while a peer serves the held one. The only peer at the held
    /// point can be lost for good, so after `patience` answers of lower
    /// points with no page of the held point the learner drops what it holds
    /// and takes the point that its peers serve ([`Page::Restart`]). A
    /// learner that holds no first page takes the first page of any point.
    /// A page that breaks its own range, or carries other scalars than the
    /// held pages, comes from no correct peer and is ignored.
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
        let replaces = self.table.as_ref().is_none_or(|pages| {
            point > pages.point || (point < pages.point && pages.next.is_none() && start.is_none())
        });
        if replaces {
            let held = self.table.replace(Box::new(Pages::at(point)));
            if let Some(start) = start {
                self.table
                    .as_mut()
                    .expect("the pages of the point")
                    .keep(start, (state, next));
                return if held.is_some() {
                    Page::Restart
                } else {
                    Page::Ignore
                };
            }
        }
        let mut pages = self.table.take().expect("the pages of a point");
        if point < pages.point {
            // One request brings many pages: only the first of them counts
            // as the answer of a peer at a lower point.
            if start.is_none() || start == pages.next {
                pages.lower += 1;
                if pages.lower >= patience {
                    probe!(
                        reachable,
                        "catch-up: a learner gives up a trim point that no peer serves"
                    );
                    return Page::Restart;
                }
            }
            self.table = Some(pages);
            return Page::Ignore;
        }
        pages.lower = 0;
        let is_next = match start {
            None => pages.taken == 0,
            Some(_) => start == pages.next,
        };
        if is_next && (pages.taken == 0 || pages.state.scalars() == state.scalars()) {
            let (held, took) = pages.take((state, next));
            self.table = held;
            return took;
        }
        if let Some(start) = start {
            pages.keep(start, (state, next));
        }
        self.table = Some(pages);
        Page::Ignore
    }
}

#[cfg(test)]
mod tests;
