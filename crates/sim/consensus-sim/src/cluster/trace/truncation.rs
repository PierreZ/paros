//! The floor events of a cluster walk, for
//! `hand-tla-final:specs/tla/node/TruncationTrace.tla`: the log of `MultiPaxosTrace` and
//! the compaction floor of `hand-tla-final:specs/tla/node/Node.tla` (#1231 (traced walks
//! reach the rules)).
//!
//! The floor is recorded at two seams: a batch reached the disk with a
//! `WriteOp::Truncate` (`Compact`) or a `WriteOp::TrimmedTo` (`Trim`), and
//! the first party that applied a slot folded it (`Fold`): the end of its
//! records and `first_seq` after it. The fold is a function of the chosen
//! log, so every party folds a slot the same way; the tracer asserts it.

use paros_consensus::journal::Outcome;
use paros_consensus::{NodeId, Slot, WriteOp};

use super::{Batch, ClusterEvent, Tracer};
use crate::oracle::journal::JOURNAL_FOLD;

/// The floor steps of `TruncationTrace`.
pub(super) fn keeps(event: &ClusterEvent) -> bool {
    matches!(
        event,
        ClusterEvent::Fold { .. }
            | ClusterEvent::Compact { .. }
            | ClusterEvent::Trim { .. }
            | ClusterEvent::FloorRaise { .. }
            | ClusterEvent::FloorTaught { .. }
            | ClusterEvent::Report { .. }
            | ClusterEvent::ReplicaReport { .. }
    )
}

impl Tracer {
    /// Node `id` stepped a `Nack` of `from` that carried `floor`: a raise
    /// of its next batch to that floor is a `taught` step.
    pub(in crate::cluster) fn taught(&mut self, id: NodeId, from: NodeId, floor: Slot) {
        self.taught.entry(id).or_default().push((from, floor));
    }

    /// `report`, `afloor` and `taught`: the watermark that the batch
    /// reported, then each raise of the acceptor floor that is not the
    /// floor of a compaction or of a jump of the batch (those raise it
    /// themselves): `taught` when a `Nack` of the batch carried that floor,
    /// `afloor` otherwise. A raise comes before the floors and the learns
    /// of its batch: the floor point arrives on a beat, before the commits
    /// it carries.
    pub(super) fn reports(
        batch: &Batch<'_>,
        taught: &[(NodeId, Slot)],
        events: &mut Vec<ClusterEvent>,
    ) {
        for op in batch.writes {
            if let WriteOp::Report(watermark) = op {
                events.push(ClusterEvent::Report {
                    node: batch.id,
                    watermark: *watermark,
                });
            }
        }
        let own = |floor: Slot| {
            batch.writes.iter().any(|op| match op {
                WriteOp::Truncate { first, .. } => *first == floor,
                WriteOp::TrimmedTo { point, .. } => *point == floor,
                _ => false,
            })
        };
        for op in batch.writes {
            if let WriteOp::AcceptorFloor(floor) = op
                && !own(*floor)
            {
                let event = match taught.iter().find(|(_, f)| f == floor) {
                    Some((from, _)) => ClusterEvent::FloorTaught {
                        node: batch.id,
                        from: *from,
                        floor: *floor,
                    },
                    None => ClusterEvent::FloorRaise {
                        node: batch.id,
                        floor: *floor,
                    },
                };
                events.push(event);
            }
        }
    }

    /// `trim`: each trim point that the batch jumped to. A jump comes
    /// before the learns of its batch: the node learns from the point on.
    pub(super) fn trims(batch: &Batch<'_>, events: &mut Vec<ClusterEvent>) {
        for op in batch.writes {
            if let WriteOp::TrimmedTo { point, .. } = op {
                events.push(ClusterEvent::Trim {
                    node: batch.id,
                    floor: *point,
                });
            }
        }
    }

    /// `compact`: each compaction that the batch wrote. A compaction comes
    /// after the learns of its batch: it drops what the node learned below
    /// it.
    pub(super) fn compactions(batch: &Batch<'_>, events: &mut Vec<ClusterEvent>) {
        for op in batch.writes {
            if let WriteOp::Truncate { first, .. } = op {
                events.push(ClusterEvent::Compact {
                    node: batch.id,
                    floor: *first,
                });
            }
        }
    }

    /// `fold`: a party applied `slot` with `outcomes`, one for each request
    /// of its batch. The first party to apply a slot records its fold; a
    /// later one must fold it the same. A slot's high mark is the end of
    /// the last write that ran in it, and its first position the one its
    /// last truncate that ran left: a repeat of a request runs nothing.
    ///
    /// # Panics
    ///
    /// When a party applies a slot above the next one no party folded, or
    /// folds a slot otherwise than the first party did.
    pub(in crate::cluster) fn fold(
        &mut self,
        slot: Slot,
        outcomes: &[Outcome],
    ) -> Option<ClusterEvent> {
        let index = usize::try_from(slot.0).expect("a slot");
        let before = self.folds.last().map_or(0, |(_, first)| *first);
        let (mut high, mut first) = (0, before);
        for outcome in outcomes {
            match outcome {
                Outcome::Accepted { seq, count } => high = high.max(seq.0 + count),
                Outcome::Trimmed(view) => first = first.max(view.first_seq.0),
                _ => {}
            }
        }
        if let Some(folded) = self.folds.get(index) {
            // Two parties that fold one slot two ways break the journal
            // rules: the tracer sees it before the ledger when the second
            // fold rides a batch, so it names the same oracle.
            assert_eq!(
                folded.0, high,
                "{JOURNAL_FOLD}: every party folds the records of slot {slot:?} the same"
            );
            return None;
        }
        assert_eq!(index, self.folds.len(), "the slots are folded in order");
        assert!(first >= before, "first_seq never goes down");
        self.folds.push((high, first));
        Some(ClusterEvent::Fold { slot, high, first })
    }
}
