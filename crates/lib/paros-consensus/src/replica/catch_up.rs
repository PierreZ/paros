//! The learner's **open pull** ([`CatchUp`]): what a `CatchUpRequest` of
//! a learner asked for, and the gate that lets a `TrimmedTo` in only as the
//! answer to such a request. A node and a replica learn the same way, so
//! both hold one; each computes its own need (the lowest slot it misses)
//! and hands it in.

pub(crate) mod serve;

use crate::types::Slot;

/// The lowest slot a `CatchUpRequest` of this learner asked from since its
/// last trim-point jump. Volatile.
///
/// A trim point (`Message::TrimmedTo`) drops every record below it, so a
/// learner takes one only as the answer to an open request below the point
/// ([`CatchUp::takes_trim`]). A request is open while it asks for a slot
/// the learner still misses: one below the need is answered, and closed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CatchUp {
    asked: Option<Slot>,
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
    }
}

#[cfg(test)]
mod tests;
