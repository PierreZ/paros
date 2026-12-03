//! The **bounded recovery** a fresh leadership drains: the slots its Phase 1
//! recovered, the holes its promise quorum's silence licenses it to fill, and
//! the cursor that hands them out one page at a time. A recovery always comes
//! out of a won Phase 1: quorum intersection guarantees that a value already
//! chosen at an unreported slot would have been reported, so an unreported
//! slot is free and is filled with a
//! [`Control::Noop`](crate::journal::Control::Noop) (the election gap fill).

use std::collections::{BTreeMap, BTreeSet};

use super::Proposer;
use crate::types::Slot;

/// Bounded continuation for a leadership's recovered suffix.
#[derive(Clone, Debug)]
pub struct Recovery<V> {
    /// Highest-ballot command reported for each retained slot.
    pub(super) recovered: BTreeMap<Slot, V>,
    /// Slots the Phase-1 tally could not decide (Case 3: wait): neither
    /// re-proposed nor no-op-filled by the pump; the open [`RepairProbe`]
    /// resolves them as stragglers answer.
    pub(super) blocked: BTreeSet<Slot>,
    /// Next slot to recover or fill.
    pub(super) cursor: Slot,
    /// One past the highest slot covered by the recovery.
    pub(super) end: Slot,
}

impl<V> Recovery<V> {
    /// Whether `slot` is blocked on the repair probe (Case 3: wait).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn is_blocked(&self, slot: Slot) -> bool {
        let blocked = self.blocked.contains(&slot);
        if blocked {
            assert!(
                slot < self.end,
                "a blocked slot lies below the recovery end"
            );
        }
        blocked
    }

    /// How many slots the cursor has still to sweep.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn remaining(&self) -> usize {
        assert!(
            self.cursor <= self.end,
            "a recovery's cursor never passes its end"
        );
        let remaining = usize::try_from(self.end.0 - self.cursor.0).unwrap_or(usize::MAX);
        if self.cursor == self.end {
            assert!(remaining == 0, "a drained recovery has nothing left");
        }
        remaining
    }

    /// The next slot the cursor hands out.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn cursor(&self) -> Slot {
        assert!(
            self.cursor <= self.end,
            "a recovery's cursor never passes its end"
        );
        self.cursor
    }

    /// One past the highest slot the recovery covers.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn end(&self) -> Slot {
        assert!(
            self.end >= self.cursor,
            "a recovery's end lies at or past its cursor"
        );
        self.end
    }
}

/// One step of a recovery pump ([`Proposer::recovery_next`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryStep<V> {
    /// The recovery names a command for this slot: re-propose it (P2c).
    Recovered(V),
    /// Nobody reported the slot: fill it with a
    /// [`Control::Noop`](crate::journal::Control::Noop).
    Fill,
    /// The Phase-1 tally could not decide the slot (Case 3: wait): the open
    /// repair probe resolves it, so the pump neither re-proposes nor fills
    /// it.
    Blocked,
}

impl<Id: Copy + Ord, V> Proposer<Id, V> {
    // ---- recovery -----------------------------------------------------------

    /// The open recovery continuation, if any.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn recovery(&self) -> Option<&Recovery<V>> {
        if let Some(recovery) = &self.recovery {
            assert!(
                self.election.is_none(),
                "a recovery follows its campaign, never overlaps it"
            );
            assert!(
                recovery.cursor <= recovery.end,
                "a recovery's cursor never passes its end"
            );
        }
        self.recovery.as_ref()
    }

    /// Open the bounded recovery of `[cursor, end)`: `recovered` names the
    /// command per slot, and `blocked` the slots the repair probe owns.
    ///
    /// # Panics
    ///
    /// If a recovery is already open.
    pub fn open_recovery(
        &mut self,
        recovered: BTreeMap<Slot, V>,
        blocked: BTreeSet<Slot>,
        cursor: Slot,
        end: Slot,
    ) {
        assert!(
            self.recovery.is_none(),
            "one recovery continuation per leadership"
        );
        assert!(cursor <= end, "a recovery range is never inverted");
        // A blocked slot may lie *below* the cursor: a faulty record inside
        // the chosen prefix pulls the campaign range under it, and such a
        // slot is not chosen here, so the tally can block it (the main hunt
        // found it on seed 323116061516131908). What bounds it is the
        // other end: every report named a slot below the frontier.
        assert!(
            blocked.last().is_none_or(|s| *s < end),
            "a blocked slot lies below the recovery end"
        );
        self.recovery = Some(Recovery {
            recovered,
            blocked,
            cursor,
            end,
        });
    }

    /// Advance the recovery cursor one slot and say what the pump does with
    /// it. `None` when no recovery is open or its range is drained.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn recovery_next(&mut self) -> Option<(Slot, RecoveryStep<V>)> {
        let recovery = self.recovery.as_mut()?;
        if recovery.cursor >= recovery.end {
            return None;
        }
        let slot = recovery.cursor;
        assert!(
            slot < recovery.end,
            "the pump hands out only slots inside the range"
        );
        recovery.cursor = Slot(recovery.cursor.0.saturating_add(1));
        assert!(recovery.cursor > slot, "the recovery cursor only advances");
        let reported = recovery.recovered.remove(&slot);
        let step = if recovery.is_blocked(slot) {
            // A blocked slot (Case 3: wait) is the open repair probe's to
            // resolve: the pump neither re-proposes nor fills it.
            RecoveryStep::Blocked
        } else {
            match reported {
                Some(command) => RecoveryStep::Recovered(command),
                // The promise quorum's silence licenses a fill.
                None => RecoveryStep::Fill,
            }
        };
        // Negative space: a fill is never handed out for a blocked slot.
        assert!(
            !matches!(step, RecoveryStep::Fill) || !recovery.blocked.contains(&slot),
            "the pump never fills a blocked slot"
        );
        Some((slot, step))
    }

    /// How many slots the open recovery has still to sweep (0 when none).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn recovery_remaining(&self) -> usize {
        let remaining = self.recovery.as_ref().map_or(0, Recovery::<V>::remaining);
        if self.recovery.is_none() {
            assert!(remaining == 0, "no recovery has nothing left");
        }
        remaining
    }

    /// Close the recovery once its cursor swept the whole range.
    ///
    /// # Panics
    ///
    /// If a drained recovery left a recovered slot at or past its cursor
    /// unvisited (consumed entries are removed as the cursor passes them;
    /// what survives is only the below-range residue the caller's prefix
    /// heal already handled).
    pub fn close_drained_recovery(&mut self) {
        if self.recovery_remaining() != 0 {
            return;
        }
        if let Some(recovery) = self.recovery.take() {
            assert!(
                recovery.cursor >= recovery.end,
                "a closed recovery drained its range"
            );
            assert!(
                recovery.recovered.range(recovery.cursor..).next().is_none(),
                "a closed recovery leaves no recovered slot unvisited"
            );
        }
    }
}
