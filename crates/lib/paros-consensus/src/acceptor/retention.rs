//! Log retention — the one op that moves the acceptor's compaction floor.
//!
//! A module, not a role. The floor belongs to the acceptor's windows (the
//! records and the faulty set both raise it), and the role that moves
//! durable state emits the write that makes it durable, so the op stays a
//! method of [`Acceptor`]. The caller hands it a slot below which every
//! slot is chosen and held by the learned logs of f+1 learners (the floor
//! point), and the acceptor drops its votes there
//! (`hand-tla-final:specs/tla/replica-watermark/`, `RaiseFloor`).

use super::Acceptor;
use crate::contract::write::WriteOp;
use crate::journal::Command;
use crate::types::{Slot, Weigh};

impl Acceptor<Command> {
    /// Drop every record and faulty entry below `first`, raise the floor to
    /// it, and emit the durable [`WriteOp::AcceptorFloor`]. The promise
    /// does not move: a floor carries no ballot, and a raise that took one
    /// could lower the promise below a ballot this acceptor already promised
    /// (control `trim_promise` of `hand-tla-final:specs/tla/truncation/`).
    ///
    /// # Panics
    ///
    /// If `first` is not above the floor held.
    pub(crate) fn raise_floor(&mut self, first: Slot, writes: &mut Vec<WriteOp>) {
        assert!(
            first > self.first_slot(),
            "a floor raise moves the floor up"
        );
        let promised = self.promised();
        self.drop_prefix(first);
        writes.push(WriteOp::AcceptorFloor(first));
        assert!(
            self.first_slot() == first,
            "a floor raise lands the floor on its slot"
        );
        assert!(
            self.promised() == promised,
            "a floor raise never moves the promise"
        );
    }

    /// Drop every record and faulty entry below `first` and raise the floor
    /// to it. The floor never moves backward.
    fn drop_prefix(&mut self, first: Slot) {
        assert!(
            first >= self.first_slot(),
            "the compaction floor never moves backward"
        );
        let watermark_before = self.vote_watermark();
        let dropped: u64 = self
            .records
            .range(..first)
            .map(|(_, (_, command))| command.weight())
            .sum();
        assert!(
            dropped <= self.retained_bytes,
            "the retained bytes hold the weight of every record a prefix drops"
        );
        self.retained_bytes -= dropped;
        self.records.raise_floor(first);
        self.faulty.raise_floor(first);
        self.assert_invariants();
        assert!(
            self.records.first_key().is_none_or(|s| s >= first),
            "no record survives below a dropped prefix"
        );
        // Postcondition: the slots a truncation drops were voted, and the
        // floor now stands in for them — the watermark never regresses.
        assert!(
            self.vote_watermark() >= watermark_before,
            "the vote watermark never decreases across a truncation"
        );
    }
}
