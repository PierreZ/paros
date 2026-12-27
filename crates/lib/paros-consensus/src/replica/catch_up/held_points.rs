//! The trim points that a server **holds** for the learners that gather them
//! ([`HeldPoints`]).
//!
//! A client table of many pages crosses in many round trips, and each
//! truncation moves the floor of the server. A learner that got its first page
//! at one floor and its next page at a higher one starts again from the first
//! page. When the clients truncate faster than the table crosses, it never
//! ends, and what waits for this learner (the floor point, and the garbage
//! collection of a configuration) waits for ever.
//!
//! So a server answers one learner at one trim point until the learner needs a
//! slot at or past that point. It keeps the journal state there when its floor
//! moves on. The learner jumps, and asks again from the point: the next one is
//! the floor of that moment. So its watermark rises, also while the clients
//! truncate faster than it follows. The state at a point never changes, so an old point is
//! as safe as the floor.
//!
//! The cost is one more journal state (its scalars and its client table) for
//! each held point below the floor: at most one for each learner, for
//! [`HELD_LEARNERS`] learners at most.
//!
//! A hold ends when the learner does not advance through the table for
//! [`HOLD_TICKS`] ticks: it stopped, it jumped, or it gathers the point of
//! another server. The last case needs this end even while the learner asks:
//! servers that each hold another point for one learner, for ever, can send it
//! from point to point with no table whole. Their floors can be equal by then,
//! and without the holds they answer alike.

use std::collections::BTreeMap;

use crate::journal::ClientId;
use crate::journal::state::JournalState;
use crate::types::{NodeId, Slot};

/// The ticks that a server holds a trim point for a learner that asks for no
/// later page of it. A learner that is behind asks at each beat, so this is far
/// above the time that a slow disk holds it back, and a learner that stopped
/// does not keep a client table in memory for long. It must be more than one
/// round trip: a learner whose next request comes later than this finds the
/// point gone, and starts again when the floor moved.
pub(crate) const HOLD_TICKS: u32 = 200;

/// The most learners that a server holds a trim point for at once. It answers
/// one more at its floor.
pub(crate) const HELD_LEARNERS: usize = 64;

/// The trim point that one learner gathers.
#[derive(Clone, Copy, Debug)]
struct Hold {
    point: Slot,
    /// The furthest page that the learner asked for: its first client, `None`
    /// for the first page.
    cursor: Option<ClientId>,
    /// The ticks since the learner asked for a page further than all before.
    idle: u32,
}

/// The trim points that a server holds, volatile: after a restart, a learner
/// starts again from the first page.
#[derive(Clone, Debug, Default)]
pub(crate) struct HeldPoints {
    /// The point of each learner.
    learners: BTreeMap<NodeId, Hold>,
    /// The journal state at each held point below the floor. The replica has
    /// the one at its floor.
    states: BTreeMap<Slot, JournalState>,
}

impl HeldPoints {
    /// The trim point below the floor, with its journal state, that `learner`
    /// gathers, when it still brings the slot `from_slot`.
    pub(crate) fn below_floor(
        &self,
        learner: NodeId,
        from_slot: Slot,
    ) -> Option<(Slot, &JournalState)> {
        let point = self.learners.get(&learner)?.point;
        let state = self.states.get(&point).filter(|_| from_slot < point)?;
        Some((point, state))
    }

    /// `learner` was answered at `point` with the pages from `cursor`, and
    /// needs more than one answer for the table: the point stays for it.
    pub(crate) fn hold(&mut self, learner: NodeId, point: Slot, cursor: Option<ClientId>) {
        let kept = self.learners.get(&learner);
        if kept.is_none() && self.learners.len() >= HELD_LEARNERS {
            return;
        }
        if kept.is_some_and(|hold| hold.point == point && cursor <= hold.cursor) {
            return;
        }
        let hold = Hold {
            point,
            cursor,
            idle: 0,
        };
        self.learners.insert(learner, hold);
        self.drop_unused();
        assert!(
            self.learners.len() <= HELD_LEARNERS,
            "the held trim points are bounded"
        );
    }

    /// The floor moves from `floor`, where the journal state is `base`. A cut
    /// that leaves the floor in place keeps the same state.
    pub(crate) fn floor_moves(&mut self, floor: Slot, base: JournalState) {
        if self.learners.values().any(|hold| hold.point == floor) {
            self.states.insert(floor, base);
        }
        assert!(
            self.states.len() <= self.learners.len(),
            "each held state has a learner that gathers it"
        );
    }

    /// One tick of the server.
    pub(crate) fn tick(&mut self) {
        for hold in self.learners.values_mut() {
            hold.idle += 1;
        }
        self.learners.retain(|_, hold| hold.idle < HOLD_TICKS);
        self.drop_unused();
    }

    /// Drop the states that no learner gathers.
    fn drop_unused(&mut self) {
        let learners = &self.learners;
        self.states
            .retain(|point, _| learners.values().any(|hold| hold.point == *point));
    }
}

#[cfg(test)]
mod tests;
