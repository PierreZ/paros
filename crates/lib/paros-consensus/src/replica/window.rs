//! The **window** of a replica: the line below which its records are only on
//! disk (#2208 (memory of a journal)).
//!
//! `floor <= window <= folded`, except after a restart: the boot reads only the
//! newest records into memory, and the fold goes from the floor through the
//! older ones, a part at a time, until it passes the window. A record at or above the window is in memory.
//! One below it is in the durable learned log alone, and a step that needs it
//! waits: the deployment names the slots to its driver
//! ([`ColocatedNode::recalls`](crate::ColocatedNode::recalls)), and the driver
//! steps the records in
//! ([`ColocatedNode::recalled`](crate::ColocatedNode::recalled)). Three things
//! can wait:
//!
//! - the **fold**, at a slot whose own record is on disk (after a restart), or
//!   at a slot with a retry, which it compares with the record at the same
//!   position;
//! - a **cut**: a truncation whose floor is below the window, because the
//!   client table there comes from the slots that it drops;
//! - an answer to a learner that is behind ([`OldPulls`]).
//!
//! A wait moves the time of a verdict and never the verdict, which depends on
//! the log alone.

use std::collections::{BTreeMap, BTreeSet};

use super::learned::LearnedLog;
use super::{ChosenLog, Replica, chosen_command, lowest_retry};
use crate::contract::limits::CATCHUP_BATCH;
use crate::journal::state::{Executed, Outcome};
use crate::journal::{ClientId, Command, Request};
use crate::types::{Ballot, NodeId, Slot};

/// A truncation that waits for records below the window: the client table
/// after each slot below `rolled`, on its way to the new floor `first`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Cut {
    first: Slot,
    rolled: Slot,
    clients: BTreeMap<ClientId, Executed>,
}

/// Move `clients`, the client table before a slot, past the slot's `command`
/// with its verdicts `outcomes`.
///
/// # Panics
///
/// If the slot has not one verdict for each request.
pub(super) fn roll_clients(
    clients: &mut BTreeMap<ClientId, Executed>,
    command: &Command,
    outcomes: Vec<Outcome>,
) {
    let requests = command.requests();
    assert!(
        outcomes.len() == requests.len(),
        "each request of a folded slot has one verdict"
    );
    for (request, outcome) in requests.iter().zip(outcomes) {
        // The table answered a copy or dropped an old request: it kept its
        // row (`JournalState::apply`).
        let ran = !matches!(outcome, Outcome::Repeat(_) | Outcome::Stale);
        if ran && request.client.is_set() {
            let row = Executed {
                id: request.id,
                outcome,
            };
            clients.insert(request.client, row);
        }
    }
}

/// The chosen slots whose records are in memory: the ends and the number.
pub(crate) struct InMemory<'a> {
    pub(crate) first: Option<&'a Slot>,
    pub(crate) last: Option<&'a Slot>,
    pub(crate) count: usize,
}

impl Replica {
    /// The chosen slots at or above the window. Every slot from the floor up
    /// to the window is chosen, and held unless it is one of `faulty`.
    pub(crate) fn chosen_in_memory(&self, faulty: &BTreeSet<Slot>) -> InMemory<'_> {
        let below = usize::try_from(self.window.0 - self.floor.0).unwrap_or(usize::MAX);
        let below = below.saturating_sub(faulty.range(..self.window).count());
        let mut slots = self.chosen.range(self.window..);
        InMemory {
            first: slots.next(),
            last: self.chosen.last().filter(|slot| **slot >= self.window),
            count: self.chosen.len().saturating_sub(below),
        }
    }

    /// The first slot whose record is in memory. The records from the floor up
    /// to it are only on disk.
    #[must_use]
    pub fn window(&self) -> Slot {
        self.window
    }

    /// Whether the fold waits for records below the window. Its slot is
    /// chosen and held, so it is no hole: no round and no peer can help it.
    #[must_use]
    pub(crate) fn fold_waits(&self) -> bool {
        !self.fold_reads.is_empty()
    }

    /// The slots below the window whose records the fold of `command`, at the
    /// fold's head, compares with. An append names no position, and a write
    /// below the first position is answered with no record
    /// ([`JournalState::apply`](crate::journal::JournalState::apply)): neither
    /// waits, because a truncation can drop what it would wait for.
    pub(super) fn reads_of(&self, command: &Command) -> BTreeSet<Slot> {
        let held = self.state.first_seq..self.state.next_seq;
        let writes = command.requests().iter().filter_map(Request::write);
        writes
            .filter(|entry| entry.leader.is_set() && held.contains(&entry.seq))
            .filter_map(|entry| {
                let row = self.accepted.binary_search_by_key(&entry.seq, |w| w.seq);
                row.ok().map(|at| self.accepted[at].slot)
            })
            .filter(|slot| *slot < self.window)
            .collect()
    }

    /// The record at the fold's head, when `log` holds it and every record
    /// that its fold reads. When it does not, the fold waits.
    ///
    /// # Panics
    ///
    /// If the head is not chosen, or its record is in memory and missing.
    pub(super) fn may_fold<'a, L: ChosenLog + ?Sized>(
        &mut self,
        log: &'a L,
    ) -> Option<(Ballot, &'a Command)> {
        let head = self.folded;
        assert!(
            self.chosen.contains(&head),
            "the fold reads only a chosen slot"
        );
        if log.record(head).is_none() {
            assert!(
                head < self.window,
                "a chosen slot from the window on has its record in memory"
            );
            probe!(reachable, "window: a fold reads its own slots from disk");
            // The slots up to a hole: the fold stops there.
            let next = old_slots(head, self.window.min(self.held_to));
            self.fold_reads = next.into_iter().collect();
            return None;
        }
        let record = chosen_command(log, head);
        let mut reads = self.reads_of(record.1);
        if reads.iter().all(|slot| log.record(*slot).is_some()) {
            self.fold_reads.clear();
            return Some(record);
        }
        probe!(reachable, "window: a fold waits for an old record");
        // The records that came back with the head's own stay for it.
        let next = old_slots(head, self.window).into_iter();
        reads.extend(next.take_while(|slot| log.record(*slot).is_some()));
        self.fold_reads = reads;
        None
    }

    /// The fold reached the window from below, after a restart: its client
    /// table is the one after every slot below the window.
    pub(super) fn note_window_table(&mut self) {
        if self.folded == self.window {
            assert!(
                self.window > self.floor,
                "a slot was folded, so its end is above the floor"
            );
            assert!(
                self.aged.is_none(),
                "a fold passes the window from below once"
            );
            self.aged = Some(self.state.clients.clone());
        }
    }

    /// The slots that the fold reads below the window while it waits.
    pub(crate) fn fold_reads(&self) -> &BTreeSet<Slot> {
        &self.fold_reads
    }

    /// The slots that this replica waits for, a bounded part of them: those of
    /// the fold first, then those of a cut. Empty when neither waits.
    pub(crate) fn waits_for<L: ChosenLog + ?Sized>(&self, log: &L) -> Vec<Slot> {
        let missing = |slot: &Slot| log.record(*slot).is_none();
        let fold: Vec<Slot> = self.fold_reads.iter().copied().filter(missing).collect();
        if !fold.is_empty() {
            return fold;
        }
        let cut = self.cut.as_ref();
        cut.map_or_else(Vec::new, |cut| {
            slots_on_disk(log, cut.rolled, cut.first, CATCHUP_BATCH)
        })
    }

    /// Raise the window to `to`, whose records below the caller then drops
    /// from memory. While the fold waits, the window stays: the records that
    /// it waits for do not change.
    ///
    /// The commands leave here, so this is the last place that reads them:
    /// it checks the notes of the fold about their retries, and rolls the
    /// client table past them.
    ///
    /// # Panics
    ///
    /// If `to` is outside `[window, folded]`, or the fold noted a wrong retry.
    pub(crate) fn raise_window<L: ChosenLog + ?Sized>(&mut self, log: &L, to: Slot) {
        assert!(to >= self.window, "the window never moves backward");
        if to == self.window || self.fold_waits() {
            return;
        }
        assert!(to <= self.folded, "only a folded slot leaves the window");
        let aged = self.aged.take();
        let mut clients = aged.unwrap_or_else(|| self.base.clients.clone());
        for slot in (self.window.0..to.0).map(Slot) {
            let command = chosen_command(log, slot).1;
            self.assert_retry_noted(slot, command);
            let outcomes = self.outcomes_at(slot).unwrap_or_default();
            roll_clients(&mut clients, command, outcomes);
        }
        self.window = to;
        self.aged = Some(clients);
        probe!(reachable, "window: old records leave the memory");
    }

    /// Let the oldest records of `log` go until it takes at most `limit`
    /// bytes, or the next one is not folded or not below `durable`. A record that
    /// healed an old slot goes when an fsync covers it.
    pub(crate) fn shrink(&mut self, log: &mut LearnedLog, limit: u64, durable: Slot) {
        let to = log.window_for(limit, self.window, durable.min(self.folded));
        self.raise_window(log, to);
        log.let_go(self.window);
        log.forget_recalled(&self.fold_reads);
    }

    /// The client table after every slot below the window.
    pub(super) fn clients_at_window(&self) -> &BTreeMap<ClientId, Executed> {
        assert!(
            self.aged.is_some() || self.window == self.floor,
            "a window above the floor has its own client table"
        );
        self.aged.as_ref().unwrap_or(&self.base.clients)
    }

    /// The client table after every slot below `slot`: from the table at the
    /// window and the commands in memory, or from a cut that is done.
    ///
    /// # Panics
    ///
    /// If `slot` is below the window and no cut rolled the table to it.
    pub(super) fn clients_at<L: ChosenLog + ?Sized>(
        &self,
        log: &L,
        slot: Slot,
    ) -> BTreeMap<ClientId, Executed> {
        if slot == self.floor {
            return self.base.clients.clone();
        }
        assert!(slot > self.floor, "a table is asked for a retained slot");
        if slot < self.window {
            let cut = self.cut.as_ref().filter(|cut| cut.rolled == slot);
            return cut
                .expect("a floor below the window has its table rolled")
                .clients
                .clone();
        }
        let mut clients = self.clients_at_window().clone();
        for at in self.chosen.range(self.window..slot) {
            let outcomes = self.outcomes_at(*at).unwrap_or_default();
            roll_clients(&mut clients, chosen_command(log, *at).1, outcomes);
        }
        clients
    }

    /// Whether the log can be cut at `first` now. A floor below the window
    /// needs the client table there: this rolls it past each record that `log`
    /// holds, and the cut waits for the rest.
    pub(crate) fn may_cut<L: ChosenLog + ?Sized>(&mut self, log: &L, first: Slot) -> bool {
        assert!(first <= self.folded, "a cut lies at or below the fold");
        if first >= self.window {
            self.cut = None;
            return true;
        }
        let begun = self.cut.take().filter(|cut| cut.rolled <= first);
        let mut cut = begun.unwrap_or_else(|| Cut {
            first,
            rolled: self.floor,
            clients: self.base.clients.clone(),
        });
        cut.first = first;
        for slot in (cut.rolled.0..first.0).map(Slot) {
            let Some((_, command)) = log.record(slot) else {
                break;
            };
            let outcomes = self.outcomes_at(slot).unwrap_or_default();
            roll_clients(&mut cut.clients, command, outcomes);
            cut.rolled = Slot(slot.0 + 1);
        }
        let done = cut.rolled == first;
        probe!(
            sometimes,
            !done,
            "window: a truncation waits for old records"
        );
        self.cut = Some(cut);
        done
    }

    /// Whether a truncation waits for records below the window.
    pub(super) fn cut_waits(&self) -> bool {
        // The caller cuts the log as soon as the table is rolled
        // ([`Replica::may_cut`]), and the drop ends the cut.
        self.cut.is_some()
    }

    /// Check the note of the fold on the retries of `slot` against its
    /// `command`.
    pub(super) fn assert_retry_noted(&self, slot: Slot, command: &Command) {
        assert!(
            self.retries.get(&slot).copied() == lowest_retry(command, &self.state_at(slot)),
            "the fold noted every retry that a truncation keeps"
        );
    }

    /// The invariants of the window.
    pub(super) fn assert_window_invariants(&self) {
        assert!(
            self.floor <= self.window && self.window <= self.first_unchosen(),
            "the window lies between the floor and the first unchosen slot"
        );
        assert!(
            self.folded >= self.window || self.aged.is_none(),
            "a fold below the window did not reach its client table"
        );
        assert!(
            self.folded < self.window || self.aged.is_some() || self.window == self.floor,
            "a window above the floor has its own client table"
        );
        assert!(
            self.folded <= self.held_to && !self.chosen.contains(&self.held_to),
            "the held slots from the fold on end at the first one not held"
        );
        assert!(
            self.fold_reads.last().is_none_or(|s| *s < self.window),
            "a fold waits only for records below the window"
        );
        assert!(
            !self.fold_waits() || self.chosen.contains(&self.folded),
            "a fold that waits holds its slot"
        );
        assert!(
            self.cut
                .as_ref()
                .is_none_or(|cut| self.floor <= cut.rolled && cut.rolled <= cut.first),
            "a cut rolls the client table from the floor to its new one"
        );
    }
}

/// The most learners whose requests for old slots wait at once. One more is
/// not kept: its next request asks again.
const OLD_PULLS: usize = 64;

/// A learner's request for decided slots: who asks, from which slot, and the
/// row of the client table that it is at.
pub(crate) type Pull = (NodeId, Slot, Option<ClientId>);

/// The requests of learners for slots below the window, the oldest first and
/// at most one for each learner: its newest.
#[derive(Clone, Debug, Default)]
pub(crate) struct OldPulls(Vec<Pull>);

impl OldPulls {
    /// A new request of learner `from` came: the one before it is over.
    pub(crate) fn forget(&mut self, from: NodeId) {
        self.0.retain(|(kept, ..)| *kept != from);
    }

    /// Whether the answer to `pull` waits for a record below the window. It is
    /// then kept until [`OldPulls::take_ready`], unless one of the same learner
    /// waits already: a push that a beat starts never replaces a request.
    pub(crate) fn defer(&mut self, replica: &Replica, log: &LearnedLog, pull: Pull) -> bool {
        if !waits(replica, log, pull.1) {
            return false;
        }
        probe!(reachable, "window: a catch-up answer waits for old records");
        let known = self.0.iter().any(|(from, ..)| *from == pull.0);
        if !known && self.0.len() < OLD_PULLS {
            self.0.push(pull);
        }
        assert!(self.0.len() <= OLD_PULLS, "the waiting pulls are bounded");
        true
    }

    /// Take the requests that no longer wait: their first record came back, or
    /// the floor passed it, and the answer is the trim point.
    pub(crate) fn take_ready(&mut self, replica: &Replica, log: &LearnedLog) -> Vec<Pull> {
        let pulls = std::mem::take(&mut self.0);
        let (kept, ready) = pulls
            .into_iter()
            .partition(|(_, from, _)| waits(replica, log, *from));
        self.0 = kept;
        ready
    }

    /// Check that each kept request names a slot at or above `floor`: the disk
    /// holds no record below it.
    pub(crate) fn assert_invariants(&self, floor: Slot) {
        assert!(
            self.0.iter().all(|(_, from, _)| *from >= floor),
            "a request that waits names a retained slot"
        );
    }

    /// What `replica` over `log` waits for, a bounded part of it: its fold and
    /// its cut first, then the oldest request here.
    pub(crate) fn recalls(&self, replica: &Replica, log: &LearnedLog) -> Vec<Slot> {
        let own = replica.waits_for(log);
        let oldest = || self.0.first().map(|(_, from, _)| *from);
        if own.is_empty()
            && let Some(from) = oldest()
        {
            return slots_on_disk(log, from, replica.window(), CATCHUP_BATCH);
        }
        own
    }
}

/// Whether the record of `slot` is retained, and only on disk. A damaged one
/// waits for a peer, and not for the disk: the answer stops at it.
fn waits(replica: &Replica, log: &LearnedLog, slot: Slot) -> bool {
    (log.floor()..replica.window()).contains(&slot) && log.on_disk(slot)
}

/// The slots from `from` up to `end`, `most` at most, whose records a driver can
/// read from its disk, up to one that it can not ([`ChosenLog::on_disk`]).
pub(super) fn slots_on_disk<L: ChosenLog + ?Sized>(
    log: &L,
    from: Slot,
    end: Slot,
    most: usize,
) -> Vec<Slot> {
    let slots = (from.0..end.0).take(most).map(Slot);
    slots.take_while(|slot| log.on_disk(*slot)).collect()
}

/// The slots from `from` up to `end`, at most one catch-up answer of them.
pub(crate) fn old_slots(from: Slot, end: Slot) -> Vec<Slot> {
    (from.0..end.0).take(CATCHUP_BATCH).map(Slot).collect()
}
