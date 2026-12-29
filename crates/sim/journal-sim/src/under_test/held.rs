//! The judge of a learner that reports its watermark: every slot below it is
//! on the disk of the learner before the report leaves.
//!
//! The garbage collection counts on such a report: the acceptors drop their
//! votes below the floor point, and a node of an old configuration retires. A
//! learned slot needs no sync of its own (paros-journal keeps it in memory
//! until the next batch that needs one), so a report that leaves first would
//! name slots that a crash takes back, and no other copy may be left.
//!
//! The judge follows the store of a node or of a replica, not its memory: what
//! the boot read back with no damage, then each batch that the store returned
//! for. It says nothing of damage that strikes later: the engine keeps the
//! copies that the journal needs.
//!
//! [`HeldBack`] plants its two breaks ([`Late`]).

use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use moonpool_sim::{assert_always, assert_sometimes};
use paros_consensus::{Slot, WriteOp};
use paros_journal::ports::{DiskProgress, LearnedStorage, Records, Scrub, Storage};

use super::translate;

/// The learned slots on one disk.
#[derive(Debug, Default)]
struct Held {
    /// The store holds, or folded into its state, each slot below this one.
    end: u64,
    /// The learned slots above a hole.
    above: BTreeSet<u64>,
    /// The learner said in a message that it applied each slot below this one:
    /// it holds them in memory.
    applied: u64,
    /// The boot read damaged learned slots back: the learner can name a slot
    /// that it does not hold.
    damaged: bool,
}

impl Held {
    /// What a boot read back.
    fn read(image: &impl paros_consensus::Storage) -> Self {
        let mut held = Self {
            damaged: !image.learned_faulty().is_empty(),
            ..Self::default()
        };
        let first = image.learned_first();
        held.raise(first.0);
        let end = image.learned_last().map_or(first.0, |last| last.0 + 1);
        for slot in (first.0..end).filter(|slot| translate::holds(image, Slot(*slot))) {
            held.learn(slot);
        }
        held
    }

    /// The state of the store covers each slot below `floor`.
    fn raise(&mut self, floor: u64) {
        self.end = self.end.max(floor);
        self.above = self.above.split_off(&self.end);
        self.close();
    }

    fn learn(&mut self, slot: u64) {
        if slot >= self.end {
            self.above.insert(slot);
            self.close();
        }
    }

    /// Moves the end over the slots that follow it.
    fn close(&mut self) {
        while self.above.remove(&self.end) {
            self.end += 1;
        }
    }

    /// The store made `write` durable.
    fn wrote(&mut self, write: &WriteOp) {
        match write {
            WriteOp::Learned { slot, .. } => self.learn(slot.0),
            WriteOp::Truncate { first: floor, .. } | WriteOp::TrimmedTo { point: floor, .. } => {
                self.raise(floor.0);
            }
            _ => {}
        }
    }
}

/// The judge of the watermarks of one learner, over all its boots. The wrapper
/// of its store and the wrapper of its network share it.
#[derive(Clone, Default)]
pub struct HeldSlots {
    held: Arc<Mutex<Held>>,
}

impl HeldSlots {
    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The store opened and read `image` back.
    pub fn opened(&self, image: &impl paros_consensus::Storage) {
        let now = Held::read(image);
        let mut held = self.held();
        // The store can hold more than the judge knew: a crash can come after a
        // batch is durable and before the store returns.
        assert_sometimes!(
            held.applied > held.end.max(now.end) && !held.damaged && !now.damaged,
            "journal-sim: a crash takes learned slots that waited"
        );
        *held = now;
    }

    /// A message of the learner says that it applied `slot`.
    pub fn applied(&self, slot: Slot) {
        let mut held = self.held();
        held.applied = held.applied.max(slot.0 + 1);
    }

    /// The store made `writes` durable. A report among them names slots that
    /// the store holds now: a leader counts its own report with no message.
    pub fn persisted(&self, writes: &[WriteOp]) {
        let mut held = self.held();
        for write in writes {
            held.wrote(write);
        }
        for write in writes {
            if let WriteOp::Report(watermark) = write {
                assert_always!(
                    watermark.0 <= held.end,
                    "journal-sim: a store holds a report above its learned slots",
                    { "watermark" => watermark.0, "held" => held.end }
                );
            }
        }
    }

    /// The store holds each slot below this one, or the state that it folded
    /// to.
    #[must_use]
    pub fn end(&self) -> u64 {
        self.held().end
    }

    /// The report `watermark` of the learner leaves.
    pub fn reports(&self, watermark: Slot) {
        let end = self.held().end;
        assert_always!(
            watermark.0 <= end,
            "journal-sim: a learner reports a slot that its disk does not hold",
            { "watermark" => watermark.0, "held" => end }
        );
    }
}

/// What a store with a planted break writes one batch late, when the batch
/// holds a report. It says that the whole batch is durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Late {
    /// The learned slots: the store holds the report without them.
    Learned,
    /// The learned slots and the report: the report leaves first.
    Report,
}

/// The planted break of a learner that reports before its slots are durable. A
/// batch that folds slots into the state is written whole, so that the order
/// of the store stays right.
pub struct HeldBack<S> {
    inner: S,
    /// The break, if it is on.
    breaks: Option<Late>,
    late: Vec<WriteOp>,
}

impl<S> HeldBack<S> {
    /// The store `inner`, with the planted break `breaks`, if any.
    pub fn new(inner: S, breaks: Option<Late>) -> Self {
        Self {
            inner,
            breaks,
            late: Vec::new(),
        }
    }
}

impl<S: Storage<Write = WriteOp>> Storage for HeldBack<S> {
    type Image = S::Image;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<S::Image> {
        self.inner.load().await
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        let Some(breaks) = self.breaks else {
            return self.inner.persist(writes).await;
        };
        let mut now = std::mem::take(&mut self.late);
        now.extend_from_slice(writes);
        let has = |found: fn(&WriteOp) -> bool| now.iter().any(found);
        let reports = has(|write| matches!(write, WriteOp::Report(_)));
        let folds =
            has(|write| matches!(write, WriteOp::Truncate { .. } | WriteOp::TrimmedTo { .. }));
        if reports && !folds {
            (self.late, now) = now.into_iter().partition(|write| match write {
                WriteOp::Learned { .. } | WriteOp::SetChosenIndex(_) => true,
                WriteOp::Report(_) => breaks == Late::Report,
                _ => false,
            });
        }
        self.inner.persist(&now).await
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        self.inner.scrub(soon).await
    }
}

impl<S: LearnedStorage> LearnedStorage for HeldBack<S> {
    fn progress(&self) -> DiskProgress {
        self.inner.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.inner.keep_recent(bytes);
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        // The task does not know that a slot it learned is late.
        let late = |slot: &Slot| {
            self.late.iter().find_map(|write| match write {
                WriteOp::Learned {
                    slot: at,
                    ballot,
                    command,
                } if at == slot => Some((*slot, (*ballot, command.clone()))),
                _ => None,
            })
        };
        let late: Records = slots.iter().map_while(late).collect();
        if !late.is_empty() {
            return Ok(late);
        }
        self.inner.recall(slots, max_bytes).await
    }
}

#[cfg(test)]
mod tests {
    use super::Held;

    /// The end stops at a hole, and passes over it once the hole closes.
    #[test]
    fn a_hole_ends_what_a_disk_holds() {
        let mut held = Held::default();
        held.raise(3);
        held.learn(3);
        held.learn(5);
        held.learn(1);
        assert_eq!(held.end, 4);
        held.learn(4);
        assert_eq!(held.end, 6);
        assert!(held.above.is_empty());
    }

    /// A state that covers a hole takes the slots above it too.
    #[test]
    fn a_state_covers_a_hole() {
        let mut held = Held::default();
        held.learn(2);
        held.learn(7);
        held.raise(2);
        assert_eq!(held.end, 3);
        assert_eq!(held.above.len(), 1);
    }
}
