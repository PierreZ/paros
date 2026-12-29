//! The disk of a node or of a replica: a [`MemStorage`], what an fsync covers of
//! it, and what a crash leaves of it.
//!
//! A crash leaves one of three images of the batch that it hits
//! ([`WriteOp`]'s contract):
//!
//! - the whole batch: it was durable;
//! - nothing of it;
//! - its records without its scalars ([`Disk::tear`]).
//!
//! It may also lose some of the relaxed writes that no fsync covers yet
//! ([`Kept`]).

use std::collections::BTreeSet;
use std::ops::Deref;

use paros_consensus::contract::mem_storage::MemStorage;
use paros_consensus::contract::write::AcceptorWrite;
use paros_consensus::{Config, Slot, Storage, WriteOp};

use super::Mutant;

/// See the [module documentation](self). It reads as its [`MemStorage`].
#[derive(Clone)]
pub(super) struct Disk {
    config: Config,
    store: MemStorage,
    /// Everything that changed the store, in order: what a crash or a
    /// mutant rebuilds the store from.
    history: Vec<DiskStep>,
    /// The steps of `history` that an fsync covers: a crash keeps them.
    synced: usize,
}

/// What a crash keeps of the relaxed writes that no fsync covers yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kept {
    /// All of them.
    All,
    /// The first ones: the writes apply in order, so the loss is a suffix.
    First(usize),
    /// Their records, without the chosen index: the crash came inside the write
    /// that commits them all.
    Records,
}

/// One change of a disk.
#[derive(Clone, Debug)]
enum DiskStep {
    /// The disk took a write.
    Write(WriteOp),
    /// The disk lost the value of the vote at this slot.
    Rot(Slot),
    /// The disk lost the value of the learned record at this slot.
    RotLearned(Slot),
}

impl Deref for Disk {
    type Target = MemStorage;

    fn deref(&self) -> &MemStorage {
        &self.store
    }
}

impl Disk {
    pub(super) fn new(config: Config) -> Self {
        Self {
            store: MemStorage::new(config.clone()),
            config,
            history: Vec::new(),
            synced: 0,
        }
    }

    /// The disk takes one write. It is volatile until the next
    /// [`sync`](Self::sync).
    pub(super) fn persist(&mut self, op: &WriteOp) {
        self.store.apply(std::slice::from_ref(op));
        self.history.push(DiskStep::Write(op.clone()));
    }

    /// An fsync: every step so far survives a crash.
    pub(super) fn sync(&mut self) {
        self.synced = self.history.len();
    }

    /// An fsync of the batch of a win ([`WriteOp::is_win`]): it covers the won ballot
    /// and the votes, and the relaxed writes before them stay behind.
    pub(super) fn sync_win(&mut self) {
        let tail = self.history.split_off(self.synced);
        let (relaxed, first): (Vec<_>, Vec<_>) = tail.into_iter().partition(|step| match step {
            DiskStep::Write(op) => !op.needs_sync(),
            DiskStep::Rot(_) => false,
            DiskStep::RotLearned(_) => true,
        });
        self.history.extend(first);
        self.sync();
        self.history.extend(relaxed);
    }

    /// The next boot reads only the newest learned records into memory, about
    /// `bytes` of them. A boot that leaves older ones on the disk leaves only
    /// durable ones there (`Storage::learned_window`): it syncs the disk
    /// first, as the open of the real store does.
    pub(super) fn keep_recent(&mut self, bytes: u64) {
        self.store.keep_recent(bytes);
        if self.learned_window() > self.learned_first() {
            self.sync();
        }
    }

    /// How many writes no fsync covers yet.
    pub(super) fn unsynced(&self) -> usize {
        self.history.len() - self.synced
    }

    /// The disk loses the value of the record at `slot` and keeps its
    /// identity. A rot is damage, not a write: a crash never undoes it,
    /// and a rebuild rots the record again.
    pub(super) fn rot(&mut self, slot: Slot) {
        let _ = self.store.rot(slot);
        self.history.push(DiskStep::Rot(slot));
    }

    /// The disk loses the value of the learned record at `slot`: the
    /// replica pulls it again. Damage like [`rot`](Self::rot).
    pub(super) fn rot_learned(&mut self, slot: Slot) {
        self.store.rot_learned(slot);
        self.history.push(DiskStep::RotLearned(slot));
    }

    /// A crash between two batches. The disk keeps every step an fsync covers,
    /// and `kept` of the writes after them.
    pub(super) fn crash(&mut self, kept: Kept) {
        match kept {
            Kept::All => {}
            Kept::First(first) => {
                let mut writes = 0;
                self.keep_unsynced(|_| {
                    writes += 1;
                    writes <= first
                });
            }
            Kept::Records => self.keep_records(self.learned_first()),
        }
    }

    /// Keep of the writes that no fsync covers the learned records from `floor`
    /// on, and lose their chosen index.
    fn keep_records(&mut self, floor: Slot) {
        self.keep_unsynced(|op| match op {
            WriteOp::Learned { slot, .. } => *slot >= floor,
            WriteOp::SetChosenIndex(_) => false,
            op => panic!("a write that needs an fsync does not wait for one: {op:?}"),
        });
    }

    /// A crash inside the write of `batch` that keeps its records and loses
    /// its scalars ([`records_alone`]). The relaxed writes that no fsync covers
    /// yet share the fate of the batch, as in a store that commits them in one
    /// write with it: they lose their chosen index.
    ///
    /// Returns the disk without the batch, and the writes that the crash keeps
    /// of it. `None` when the crash cannot tear this batch: what it would leave
    /// is the whole batch, or nothing of it. With [`Mutant::BareVote`] or
    /// [`Mutant::BareWin`], a vote does not prove one of its two scalars.
    pub(super) fn tear(
        &self,
        batch: &[WriteOp],
        mutant: Option<Mutant>,
    ) -> Option<(Self, Vec<WriteOp>)> {
        let mut whole = self.store.clone();
        whole.apply(batch);
        let mut before = self.clone();
        let wins = WriteOp::is_win(batch);
        if wins {
            // The store writes the batch of a win alone: the relaxed writes are
            // still in memory.
            before.crash(Kept::First(0));
        } else {
            before.keep_records(whole.learned_first());
        }
        let mut kept = records_alone(&before, &whole, batch);
        if wins {
            kept.retain(WriteOp::needs_sync);
        }
        kept.retain(|op| match op {
            WriteOp::Acceptor(AcceptorWrite::SetPromise(_)) => mutant != Some(Mutant::BareVote),
            WriteOp::Phase2Opened(_) => mutant != Some(Mutant::BareWin),
            _ => true,
        });
        let mut torn = before.store.clone();
        torn.apply(&kept);
        (torn != whole && !kept.is_empty()).then_some((before, kept))
    }

    /// Keep of the writes that no fsync covers those that `keep` names, and
    /// every damage.
    fn keep_unsynced(&mut self, mut keep: impl FnMut(&WriteOp) -> bool) {
        let before = self.history.len();
        let tail = self.history.split_off(self.synced);
        self.history
            .extend(tail.into_iter().filter(|step| match step {
                DiskStep::Rot(_) | DiskStep::RotLearned(_) => true,
                DiskStep::Write(op) => keep(op),
            }));
        if self.history.len() < before {
            self.rebuild();
        }
    }

    /// Whether the learned record at `slot` survives any crash: the disk
    /// holds it readable, and an fsync covers its last write.
    pub(super) fn durable_learned(&self, slot: Slot) -> bool {
        self.learned(slot).is_some()
            && self
                .history
                .iter()
                .rposition(|step| {
                    matches!(step, DiskStep::Write(WriteOp::Learned { slot: s, .. }) if *s == slot)
                })
                .is_some_and(|last| last < self.synced)
    }

    /// The slots of the learned log, readable or faulty.
    pub(super) fn learned_slots(&self) -> BTreeSet<Slot> {
        let mut slots: BTreeSet<Slot> = self.learned_faulty().into_iter().collect();
        if let Some(last) = self.learned_last() {
            slots.extend(
                (self.learned_first().0..=last.0)
                    .map(Slot)
                    .filter(|slot| self.learned(*slot).is_some()),
            );
        }
        slots
    }

    /// [`Mutant::LoseChosenIndex`](super::Mutant::LoseChosenIndex): the disk
    /// loses its last chosen-index write, even one an fsync covers, and keeps
    /// every other write.
    pub(super) fn lose_chosen_index(&mut self) {
        let Some(last) = self
            .history
            .iter()
            .rposition(|step| matches!(step, DiskStep::Write(WriteOp::SetChosenIndex(_))))
        else {
            return;
        };
        self.history.remove(last);
        if last < self.synced {
            self.synced -= 1;
        }
        self.rebuild();
    }

    /// [`Mutant::ForgetVotes`](super::Mutant::ForgetVotes): the disk keeps its
    /// promise and its chosen prefix, and loses every vote above that prefix.
    /// Returns whether it lost a vote.
    pub(super) fn forget_votes(&mut self) -> bool {
        let chosen = self.hard_state().chosen_index;
        let before = self.history.len();
        self.history.retain(|step| match step {
            DiskStep::Write(WriteOp::Acceptor(AcceptorWrite::AppendAccepted { slot, .. })) => {
                chosen.is_some_and(|c| *slot <= c)
            }
            _ => true,
        });
        self.sync();
        self.rebuild();
        self.history.len() < before
    }

    /// The store again, from its history.
    fn rebuild(&mut self) {
        let mut store = MemStorage::new(self.config.clone());
        for step in &self.history {
            match step {
                DiskStep::Write(op) => store.apply(std::slice::from_ref(op)),
                DiskStep::Rot(slot) => {
                    let _ = store.rot(*slot);
                }
                // A crash may have lost the relaxed write of the record the
                // damage hit: nothing is left to damage.
                DiskStep::RotLearned(slot) => {
                    if store.learned(*slot).is_some() {
                        store.rot_learned(*slot);
                    }
                }
            }
        }
        self.store = store;
    }
}

/// What a crash inside the write of `batch` keeps of it when it loses the
/// scalars: the third image that `paros_journal::ports::Storage::load`
/// permits. `base` is the disk before the write, and `whole` is the disk had
/// the write landed.
///
/// The records are the votes, the learned records and the sealed state. The
/// scalars are the promise, the chosen index, the floors, the registration
/// fence, the owner testimony, the retire mark and the stored configuration.
/// A record that a later floor of the same batch drops is gone. Two kinds of
/// record prove a scalar, so the boot holds it:
///
/// - a vote at a ballot is a promise of it, and a vote of a node at a ballot of
///   its own says that the node won it (its owner testimony, which only a
///   deployment with matchmakers has);
/// - a sealed state proves its floor, the chosen index below that floor, and
///   the acceptor floor and the promise of its batch.
fn records_alone(base: &MemStorage, whole: &MemStorage, batch: &[WriteOp]) -> Vec<WriteOp> {
    let sealed = batch.iter().rfind(|op| super::seals(op));
    let records: Vec<WriteOp> = batch
        .iter()
        .filter(|op| match op {
            WriteOp::Acceptor(AcceptorWrite::AppendAccepted { slot, .. }) => {
                *slot >= whole.first_slot()
            }
            WriteOp::Learned { slot, .. } => *slot >= whole.learned_first(),
            _ => false,
        })
        .cloned()
        .collect();
    let before = base.hard_state();
    let votes = records.iter().filter_map(|op| match op {
        WriteOp::Acceptor(AcceptorWrite::AppendAccepted { ballot, .. }) => Some(*ballot),
        _ => None,
    });
    let promise = votes
        .clone()
        .chain(sealed.map(|_| whole.hard_state().max_promised_ballot))
        .max();
    let mut kept = Vec::new();
    if let Some(promise) = promise.filter(|promise| *promise > before.max_promised_ballot) {
        kept.push(WriteOp::Acceptor(AcceptorWrite::SetPromise(promise)));
    }
    let (_, config) = base.initial_state();
    let won = votes.filter(|ballot| ballot.node == config.id).max();
    if let Some(won) = won.filter(|won| config.has_matchmakers() && *won > base.phase2_opened()) {
        kept.push(WriteOp::Phase2Opened(won));
    }
    if sealed.is_some() && whole.first_slot() > base.first_slot() {
        kept.push(WriteOp::AcceptorFloor(whole.first_slot()));
    }
    kept.extend(records);
    if let Some(sealed) = sealed {
        let below = whole.learned_first().0.checked_sub(1);
        let below = below.map(Slot);
        if let Some(below) = below.filter(|below| Some(*below) > before.chosen_index) {
            kept.push(WriteOp::SetChosenIndex(below));
        }
        kept.push(sealed.clone());
    }
    kept
}
