//! The learned log that a load leaves in memory: its newest records.
//!
//! A load reads every learned record, because it is the one place that finds
//! damage for the core: a scrub that finds it stops the task, and the next
//! load reports the slot. It reads them a part at a time and lets the oldest
//! ones go once they take too much, so a restart needs no more memory than
//! the run before it. The core asks for a record that left
//! ([`LearnedStorage::recall`](paros_journal::ports::LearnedStorage::recall)).

use std::collections::BTreeMap;
use std::io;

use moonpool_core::LocalStorageProvider;
use moonpool_journal::{Journal, ReadError};
use paros_consensus::journal::Command;
use paros_consensus::{Ballot, Slot};

use super::super::files::{device_failed, read_failed};
use super::{INTERIM, LEARNED, learned_key, record_of};

/// The bytes on the disk that a load reads at once, one entry at least.
pub(super) const PART_BYTES: u64 = 1024 * 1024;

/// What a load keeps of the learned log.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Recent {
    /// The records in memory: every readable one from `window` on.
    pub(super) records: BTreeMap<Slot, (Ballot, Command)>,
    /// Every damaged slot, in order, also below `window`.
    pub(super) faulty: Vec<Slot>,
    /// The first slot whose record is in memory
    /// ([`Storage::learned_window`](paros_consensus::Storage::learned_window)).
    pub(super) window: Slot,
    /// The memory that `records` take ([`Command::footprint`]).
    footprint: u64,
}

impl Recent {
    /// Reads the learned log of `journal` from `floor` on, at most `part` bytes
    /// of the disk at once ([`PART_BYTES`]). The oldest records
    /// leave the memory while all of them take more than `limit` bytes, but
    /// none at or above `end`.
    pub(super) async fn load<P: LocalStorageProvider>(
        journal: &mut Journal<P>,
        (floor, end): (Slot, Slot),
        limit: u64,
        part: u64,
    ) -> io::Result<Self> {
        let mut recent = Self {
            window: floor,
            ..Self::default()
        };
        let mut next = Some(learned_key(floor));
        while let Some(from) = next {
            let read = journal
                .replay(from..INTERIM, part)
                .await
                .map_err(|e| device_failed("the learned log of a node does not read", &e, &e))?;
            for (key, read) in read.entries {
                let slot = Slot(key - LEARNED);
                match read {
                    Ok(entry) => recent.hold(slot, record_of(&entry)?),
                    // The replica pulls the record again.
                    Err(ReadError::Damaged { .. }) => recent.faulty.push(slot),
                    Err(failed) => {
                        let what = "a learned record of a node does not read";
                        return Err(read_failed(what, failed));
                    }
                }
            }
            recent.let_go(end, limit);
            next = read.next;
        }
        Ok(recent)
    }

    fn hold(&mut self, slot: Slot, record: (Ballot, Command)) {
        self.footprint += record.1.footprint();
        self.records.insert(slot, record);
    }

    /// Lets the oldest records go. The window stays at a slot that the log
    /// does not hold: the core judges such a hole, and it sees only the slots
    /// from the window on.
    fn let_go(&mut self, end: Slot, limit: u64) {
        while self.footprint > limit && self.window < end {
            if let Some((_, command)) = self.records.remove(&self.window) {
                self.footprint -= command.footprint();
            } else if self.faulty.binary_search(&self.window).is_err() {
                break;
            }
            self.window = Slot(self.window.0 + 1);
        }
    }
}
