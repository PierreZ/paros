//! The learner's **open pull** ([`CatchUp`]): what a `CatchUpRequest` of
//! a learner asked for, and the gate that lets a `TrimmedTo` in only as the
//! answer to such a request. A node and a replica learn the same way, so
//! both hold one; each computes its own need (the lowest slot it misses)
//! and hands it in. It also gathers the pages of the client table of one
//! trim point ([`CatchUp::take_page`]): a learner jumps only once it holds
//! all of them.
//!
//! It also sets the pace of the pages ([`CatchUp::asks_more`]): a learner
//! that a beat told of a higher chosen index asks for the next slots as soon
//! as an answer ends, with at most one such request in flight, and a beat
//! that finds no answer on its way is the retry.

pub(crate) mod held_points;
pub(crate) mod serve;

use std::collections::BTreeMap;

use crate::contract::limits::{Limits, TABLE_ANSWER};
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
    /// The highest slot that the learner ever asked from: the end of an answer
    /// to an older request asks for nothing ([`CatchUp::asks_more`]).
    newest: Option<Slot>,
    /// Whether a page came since the last beat that says that more is on its
    /// way: another page of its answer, or the answer to the request that its
    /// end sent.
    coming: bool,
    /// Whether the learner asked in the batch that runs ([`CatchUp::end_batch`]).
    asked_in_batch: bool,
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
    fn take(mut self: Box<Self>, page: EarlyPage, most: usize) -> (Option<Box<Self>>, Page) {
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
            ended |= self.taken.is_multiple_of(answer_pages(rows, most));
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
    /// find them all at once. A later beat asks again for what was lost. Zero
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
    /// Whether the learner, when it is behind, pulls for this beat: not while
    /// an answer still comes. On a slow link the pages of one answer outlast a
    /// beat, and a pull inside it would bring all the pages in flight again.
    /// When the rest is lost, no page comes, and the second beat after the last
    /// page pulls. A link that takes longer than a beat for one page still
    /// gets a pull for each beat with no page.
    ///
    /// A learner pulls at most once in one batch. Beats that queued while its
    /// disk was slow all reach it in one batch, and each pull would bring the
    /// same page again: the sender serves each copy, and on a slow disk the
    /// copies hold the catch-up back. The first beat of the next batch is the
    /// retry.
    pub(crate) fn heard_beat(&mut self, commit: Option<Slot>) -> bool {
        self.heard = self.heard.max(commit);
        if std::mem::take(&mut self.coming) {
            return false;
        }
        if self.asked_in_batch {
            probe!(
                reachable,
                "catch-up: a beat of the batch that asked pulls nothing"
            );
            return false;
        }
        true
    }

    /// The batch of the learner ended: its next beat may pull again.
    pub(crate) fn end_batch(&mut self) {
        self.asked_in_batch = false;
    }

    /// Whether the learner asks for the next slots at once, after a page
    /// that ends the answer to a request from `ends` (`None`: another page of
    /// that answer follows, and it asks nothing). `chosen` is the chosen
    /// index of the learner, with that page in it. The learner asks when it
    /// holds the slot that the request asked for, a beat told of more, and it
    /// asked from no higher slot since.
    ///
    /// So at most one request for the next slots is in flight between two
    /// beats. Each request asks from the first slot that the learner misses,
    /// which only rises: once one answer asked for more, the end of every
    /// other answer in flight names a lower slot, and asks nothing. A later
    /// beat is the retry of a lost page ([`CatchUp::heard_beat`]).
    pub(crate) fn asks_more(&mut self, ends: Option<Slot>, chosen: Option<Slot>) -> bool {
        if ends.is_none() {
            self.coming = true;
            return false;
        }
        if ends < self.newest {
            return false;
        }
        self.coming = chosen >= ends && self.heard > chosen;
        self.coming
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
    /// the lower of the two, and the newest one from the higher.
    pub(crate) fn ask(&mut self, need: Slot, from_slot: Slot) {
        self.asked_in_batch = true;
        let open = self.open(need);
        self.asked = Some(open.map_or(from_slot, |asked| asked.min(from_slot)));
        self.newest = self.newest.max(Some(from_slot));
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

    /// Whether a page of `rows` rows of the trim point `point`, which starts at
    /// `start`, begins a push that ends before the page that this learner waits
    /// for. A push always starts at the first page, so it cannot bring that page
    /// however often it comes: the learner asks for it. Not twice in one batch.
    /// Every node of one deployment cuts its table in pages of the same rows
    /// ([`Limits`]), so the taken pages count
    /// as the pages of the push.
    pub(crate) fn push_falls_short(
        &self,
        point: Slot,
        start: Option<ClientId>,
        rows: usize,
        limits: &Limits,
    ) -> bool {
        !self.asked_in_batch
            && start.is_none()
            && self.table.as_ref().is_some_and(|pages| {
                pages.point == point
                    && pages.next.is_some()
                    && pages.taken >= answer_pages(rows, limits.table_answer)
            })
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
    /// point can be lost for good, so after [`Limits::table_patience`] answers of lower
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
        limits: &Limits,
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
                if pages.lower >= limits.table_patience {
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
            let (held, took) = pages.take((state, next), limits.table_answer);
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
