//! The replica's **learned log** ([`LearnedLog`]): the records of the slots a
//! replica learned chosen, apart from any acceptor's votes (Compartmentalized
//! Paxos §3.3: a replica learns). A
//! [`ReplicaNode`](crate::ReplicaNode) keeps one, and so does the replica half
//! of a [`ColocatedNode`](crate::ColocatedNode); no rule of the acceptor half
//! reads it.

use std::collections::{BTreeMap, BTreeSet};

use super::ChosenLog;
use crate::contract::storage::Storage;
use crate::contract::write::WriteOp;
use crate::journal::Command;
use crate::types::{Ballot, Slot, Weigh};

/// The learned records a replica retains, their weight, the records a boot
/// read faulty, and the floor below which the log was compacted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct LearnedLog {
    /// Each retained learned record, with the ballot it was learned at.
    records: BTreeMap<Slot, (Ballot, Command)>,
    /// Records below the window of the replica that a driver read back from
    /// disk, for the work that waits for them. They leave after that step,
    /// except those of a fold that waits for more.
    recalled: BTreeMap<Slot, (Ballot, Command)>,
    /// The old slots learned again whose record no fsync covers yet: their
    /// records stay in `recalled`.
    healed: BTreeSet<Slot>,
    /// The sum of the weights of `records` ([`Weigh`], #1153 (retained log
    /// memory)).
    retained_bytes: u64,
    /// The sum of the footprints of `records` ([`Command::footprint`]).
    footprint: u64,
    /// Retained slots whose durable record a boot read faulty: the replica
    /// pulls them again until a learn heals them.
    faulty: BTreeSet<Slot>,
    /// The first slot still retained.
    floor: Slot,
}

/// What a boot read back: the learned log, and the records at or above the
/// durable first unchosen slot, which the replica learns again in slot order
/// once its prefix is rebuilt.
pub(crate) struct LearnedBoot {
    /// The log with the records from the window up to the first unchosen
    /// slot.
    pub(crate) log: LearnedLog,
    /// The first slot whose record the boot read into memory
    /// ([`Storage::learned_window`]).
    pub(crate) window: Slot,
    /// The records at or above it.
    pub(crate) above: BTreeMap<Slot, (Ballot, Command)>,
}

/// What `records` weigh, and the memory that they take.
fn sizes(records: &BTreeMap<Slot, (Ballot, Command)>) -> (u64, u64) {
    let commands = records.values().map(|(_, command)| command);
    commands.fold((0, 0), |(weight, footprint), command| {
        (weight + command.weight(), footprint + command.footprint())
    })
}

impl ChosenLog for LearnedLog {
    fn record(&self, slot: Slot) -> Option<(Ballot, &Command)> {
        let held = self.records.record(slot);
        held.or_else(|| self.recalled.record(slot))
    }

    fn on_disk(&self, slot: Slot) -> bool {
        self.record(slot).is_none() && !self.faulty.contains(&slot)
    }
}

impl LearnedLog {
    /// Read the learned log back from `storage`, split at `first_unchosen`.
    ///
    /// # Panics
    ///
    /// If a retained slot below `first_unchosen` has no durable record,
    /// readable or faulty: the prefix a restart resumes from would have a
    /// silent hole. Or if the floor or the window of the image is above
    /// `first_unchosen`.
    pub(crate) fn boot<S: Storage>(
        storage: &S,
        owner: impl core::fmt::Display,
        first_unchosen: Slot,
    ) -> LearnedBoot {
        let floor = storage.learned_first();
        assert!(
            floor <= first_unchosen,
            "{owner}: the durable floor never outruns the durable chosen index \
             (learned floor {floor}, first unchosen slot {first_unchosen})"
        );
        let window = storage.learned_window();
        assert!(
            floor <= window && window <= first_unchosen,
            "{owner}: only chosen records stay on the disk at a boot \
             (learned floor {floor}, window {window}, first unchosen slot {first_unchosen})"
        );
        let mut below = BTreeMap::new();
        let mut above = BTreeMap::new();
        let scan = storage
            .learned_last()
            .into_iter()
            .flat_map(|last| window.0..=last.0);
        for s in scan {
            if let Some(record) = storage.learned(Slot(s)) {
                if Slot(s) < first_unchosen {
                    below.insert(Slot(s), record);
                } else {
                    above.insert(Slot(s), record);
                }
            }
        }
        let faulty: BTreeSet<Slot> = storage
            .learned_faulty()
            .into_iter()
            .filter(|slot| *slot >= floor && *slot < first_unchosen)
            .collect();
        for s in window.0..first_unchosen.0 {
            assert!(
                below.contains_key(&Slot(s)) || faulty.contains(&Slot(s)),
                "{owner}: every retained slot below the chosen prefix has a durable \
                 learned record (slot {s}, learned floor {floor}, first unchosen slot \
                 {first_unchosen})"
            );
        }
        let (retained_bytes, footprint) = sizes(&below);
        LearnedBoot {
            log: Self {
                records: below,
                recalled: BTreeMap::new(),
                healed: BTreeSet::new(),
                retained_bytes,
                footprint,
                faulty,
                floor,
            },
            window,
            above,
        }
    }

    /// The records in memory: every retained one, or those from the window
    /// of the replica up.
    pub(crate) fn records(&self) -> &BTreeMap<Slot, (Ballot, Command)> {
        &self.records
    }

    /// The first slot still retained.
    pub(crate) fn floor(&self) -> Slot {
        self.floor
    }

    /// The log of `records` from `floor` on.
    #[cfg(test)]
    pub(crate) fn of(records: &BTreeMap<Slot, (Ballot, Command)>, floor: Slot) -> Self {
        let mut log = Self {
            floor,
            ..Self::default()
        };
        for (slot, record) in records {
            log.hold(*slot, record.clone());
        }
        log
    }

    /// Move the floor by hand, to test the checks that catch a wrong one.
    #[cfg(test)]
    pub(crate) fn set_floor(&mut self, floor: Slot) {
        self.floor = floor;
    }

    /// The retained slots a boot read faulty and no learn healed yet.
    pub(crate) fn faulty(&self) -> &BTreeSet<Slot> {
        &self.faulty
    }

    /// The bytes of the retained records.
    pub(crate) fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }

    /// The memory that the records take, which `Limits::window_bytes` limits.
    #[cfg(test)]
    pub(crate) fn footprint(&self) -> u64 {
        self.footprint
    }

    /// Whether the records at and above `durable` alone take more than `limit`
    /// bytes. The ones below leave the memory when the next batch is durable,
    /// so they fill nothing.
    pub(crate) fn is_full(&self, limit: u64, durable: Slot) -> bool {
        let mut left = self.footprint;
        for (_, command) in self.records.range(..durable).map(|(_, record)| record) {
            if left <= limit {
                break;
            }
            left -= command.footprint();
        }
        left > limit
    }

    /// Hold the record of `slot`, learned chosen at `ballot`, and emit its
    /// durable [`WriteOp::Learned`]. The slot is no longer faulty. A record
    /// that heals a slot below `window` stays until an fsync covers it
    /// ([`LearnedLog::note_synced`]).
    ///
    /// # Panics
    ///
    /// If `slot` is below the floor or already held: a replica holds a slot
    /// once.
    pub(crate) fn learn(
        &mut self,
        window: Slot,
        slot: Slot,
        ballot: Ballot,
        command: &Command,
        writes: &mut Vec<WriteOp>,
    ) {
        assert!(
            slot >= self.floor,
            "a learned slot lies at or above the floor"
        );
        writes.push(WriteOp::Learned {
            slot,
            ballot,
            command: command.clone(),
        });
        if slot < window {
            assert!(
                self.faulty.contains(&slot),
                "a slot below the window is learned again only to heal it"
            );
            probe!(reachable, "window: a learn heals an old record");
            self.recalled.insert(slot, (ballot, command.clone()));
            self.healed.insert(slot);
        } else {
            self.hold(slot, (ballot, command.clone()));
        }
        if self.faulty.remove(&slot) {
            probe!(reachable, "learn: a learn heals a faulty learned record");
        }
        assert!(
            !self.faulty.contains(&slot),
            "a learned slot is no longer faulty"
        );
    }

    /// Hold a record read back at boot (its write is already durable).
    pub(crate) fn hold(&mut self, slot: Slot, record: (Ballot, Command)) {
        let (weight, footprint) = (record.1.weight(), record.1.footprint());
        let replaced = self.records.insert(slot, record);
        assert!(replaced.is_none(), "a replica never holds a slot twice");
        self.retained_bytes += weight;
        self.footprint += footprint;
    }

    /// How far up the window of the replica goes, from `window` to at most
    /// `end`, so that the records in memory take at most `limit` bytes.
    pub(crate) fn window_for(&self, limit: u64, window: Slot, end: Slot) -> Slot {
        let mut left = self.footprint;
        let mut to = window;
        for (slot, (_, command)) in &self.records {
            if left <= limit || *slot >= end {
                break;
            }
            left -= command.footprint();
            to = Slot(slot.0 + 1);
        }
        to
    }

    /// Let go of the records below `window`, which are only on disk from now
    /// on.
    pub(crate) fn let_go(&mut self, window: Slot) {
        if self.records.keys().next().is_none_or(|s| *s >= window) {
            return;
        }
        let kept = self.records.split_off(&window);
        let gone = std::mem::replace(&mut self.records, kept);
        self.discount(&gone);
    }

    /// Count the records `gone` no more: they left `records`.
    fn discount(&mut self, gone: &BTreeMap<Slot, (Ballot, Command)>) {
        let (weight, footprint) = sizes(gone);
        assert!(
            weight <= self.retained_bytes && footprint <= self.footprint,
            "the counts hold every record that leaves"
        );
        self.retained_bytes -= weight;
        self.footprint -= footprint;
    }

    /// Take `records`, which a driver read from disk, for the work that waits.
    /// One outside `[floor, window)` came too late and is ignored.
    pub(crate) fn recall(&mut self, window: Slot, records: BTreeMap<Slot, (Ballot, Command)>) {
        let old = self.floor..window;
        let useful = records.into_iter().filter(|(slot, _)| old.contains(slot));
        self.recalled.extend(useful);
    }

    /// The batch that goes out now is synced, and with it every relaxed write
    /// before it (not so for the batch of a win, [`WriteOp::is_win`]): the old records learned again can leave the memory with it.
    pub(crate) fn note_synced(&mut self) {
        self.healed.clear();
    }

    /// The old slots learned again whose record no fsync covers yet.
    pub(crate) fn healed(&self) -> &BTreeSet<Slot> {
        &self.healed
    }

    /// Forget each recalled record that the fold does not wait for and that is
    /// durable.
    pub(crate) fn forget_recalled(&mut self, fold: &BTreeSet<Slot>) {
        let healed = &self.healed;
        self.recalled
            .retain(|slot, _| fold.contains(slot) || healed.contains(slot));
    }

    /// Drop every record and faulty slot below `first`, and raise the floor
    /// to it. The floor never moves backward.
    ///
    /// # Panics
    ///
    /// If `first` is below the floor.
    pub(crate) fn drop_below(&mut self, first: Slot) {
        assert!(
            first >= self.floor,
            "the learned floor never moves backward"
        );
        let kept = self.records.split_off(&first);
        let gone = std::mem::replace(&mut self.records, kept);
        self.discount(&gone);
        self.recalled = self.recalled.split_off(&first);
        self.healed = self.healed.split_off(&first);
        self.faulty = self.faulty.split_off(&first);
        self.floor = first;
        assert!(
            self.records
                .first_key_value()
                .is_none_or(|(s, _)| *s >= first),
            "no record survives below a dropped prefix"
        );
    }
}
