//! [`MemStorage`]: an in-memory [`Storage`] that a driver writes through
//! [`MemStorage::apply`], for tests, examples and the browser game.

use std::collections::BTreeMap;

use crate::contract::config::Config;
use crate::contract::hard_state::HardState;
use crate::contract::storage::Storage;
use crate::contract::write::{AcceptorWrite, RetireMark, StoredConfig, WriteOp};
use crate::journal::Command;
use crate::journal::state::JournalState;
use crate::types::{Ballot, Slot};

/// An in-memory store: the durable scalars, the accepted log, the
/// compaction floor and the sealed journal state of one deployment, as a
/// [`Storage`] the core boots from. A driver persists each `Ready`'s writes
/// with [`MemStorage::apply`], in order, before it sends the batch's
/// messages; a restart is a new deployment built from the same store. A
/// store must make the writes of one batch atomic (a crash keeps all of them
/// or none of them); `MemStorage` loses no write, so a crash model above it
/// (a test or a simulation) decides what a crash keeps.
/// Nothing here is lost unless the caller rots a record
/// ([`MemStorage::rot`]): the disk faults of a test or a simulation.
///
/// ```
/// use paros_consensus::contract::{AcceptorWrite, MemStorage};
/// use paros_consensus::journal::JournalId;
/// use paros_consensus::{Ballot, Config, NodeId, WriteOp};
///
/// let config = Config::new(NodeId(1), JournalId::UNSET).with_peers([NodeId(1)]);
/// let mut disk = MemStorage::new(config);
/// let ballot = Ballot { round: 3, node: NodeId(1), step: 0 };
/// // A driver passes `ready.writes()` here; this is one write by hand.
/// disk.apply(&[WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot))]);
/// assert_eq!(disk.hard_state().max_promised_ballot, ballot);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemStorage {
    pub(crate) config: Config,
    pub(crate) hard_state: HardState,
    /// The acceptor's records, its floor and its faulty entries (Stage 8).
    pub(crate) accepted: BTreeMap<Slot, (Ballot, Command)>,
    pub(crate) first_slot: Slot,
    pub(crate) faulty: Vec<(Slot, Ballot)>,
    /// The replica's learned log, its floor and its faulty records.
    pub(crate) learned: BTreeMap<Slot, (Ballot, Command)>,
    pub(crate) learned_first: Slot,
    pub(crate) learned_faulty: Vec<Slot>,
    /// The journal state sealed at the learned log's floor (#204).
    pub(crate) sealed: JournalState,
    /// The registration fence (#1002 (retire fence gaps)).
    pub(crate) registration_fence: Ballot,
    /// The owner testimony (the gone-node gap, PR #1064).
    pub(crate) phase2_opened: Ballot,
    /// The retire mark (#1002 (retire fence gaps)).
    pub(crate) retire_mark: RetireMark,
    /// The stored configuration (#1777 (campaign with the stored
    /// configuration)).
    pub(crate) stored_config: Option<StoredConfig>,
    /// The bytes of learned records that a boot reads into memory
    /// ([`MemStorage::keep_recent`]).
    pub(crate) recent_bytes: u64,
}

impl MemStorage {
    /// A fresh store for a deployment under `config`: nothing promised,
    /// nothing accepted, nothing chosen.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self {
            config,
            hard_state: HardState::default(),
            accepted: BTreeMap::new(),
            first_slot: Slot(0),
            faulty: Vec::new(),
            learned: BTreeMap::new(),
            learned_first: Slot(0),
            learned_faulty: Vec::new(),
            sealed: JournalState::default(),
            registration_fence: Ballot::zero(),
            phase2_opened: Ballot::zero(),
            retire_mark: RetireMark::default(),
            stored_config: None,
            recent_bytes: u64::MAX,
        }
    }

    /// From now on a boot from this store reads only the newest learned
    /// records into memory, about `bytes` of them, and the core asks its driver
    /// for the older ones ([`Storage::learned_window`]).
    pub fn keep_recent(&mut self, bytes: u64) {
        self.recent_bytes = bytes;
    }

    /// Persists one `Ready`'s writes, in order.
    ///
    /// # Panics
    ///
    /// If a write lowers the promise, the floor or the registration fence:
    /// the core never asks for that.
    pub fn apply(&mut self, writes: &[WriteOp]) {
        for write in writes {
            self.apply_one(write);
        }
    }

    fn apply_one(&mut self, write: &WriteOp) {
        match write {
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot)) => {
                assert!(
                    *ballot >= self.hard_state.max_promised_ballot,
                    "a persisted promise never falls"
                );
                self.hard_state.max_promised_ballot = *ballot;
            }
            WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
                slot,
                ballot,
                value: command,
            }) => {
                // A write at a slot replaces a damaged copy there: the
                // record is whole again.
                self.faulty.retain(|(at, _)| at != slot);
                self.accepted.insert(*slot, (*ballot, command.clone()));
            }
            WriteOp::AcceptorFloor(first) => self.raise_floor(*first),
            WriteOp::Learned {
                slot,
                ballot,
                command,
            } => {
                self.learned_faulty.retain(|at| at != slot);
                self.learned.insert(*slot, (*ballot, command.clone()));
            }
            WriteOp::SetChosenIndex(slot) => self.hard_state.chosen_index = Some(*slot),
            // A marker for the fsync: no state of its own.
            WriteOp::Report(_) => {}
            WriteOp::Truncate { first, sealed } => {
                self.sealed = sealed.clone();
                self.raise_learned_floor(*first);
            }
            WriteOp::TrimmedTo { point, state } => {
                self.sealed = state.clone();
                let boundary = Slot(point.0 - 1);
                self.hard_state.chosen_index = self.hard_state.chosen_index.max(Some(boundary));
                self.raise_learned_floor(*point);
            }
            WriteOp::RegistrationFence(ballot) => {
                // Write half of the fence pair: the core only ever raises it.
                assert!(
                    *ballot > self.registration_fence,
                    "a persisted registration fence only rises"
                );
                self.registration_fence = *ballot;
            }
            WriteOp::Phase2Opened(ballot) => {
                // Write half of the testimony pair: the core only ever raises it.
                assert!(
                    *ballot > self.phase2_opened,
                    "a persisted won ballot only rises"
                );
                self.phase2_opened = *ballot;
            }
            WriteOp::RetireMark(mark) => {
                // Write half of the mark pair: a check is final.
                assert!(mark.checked, "only a completed check writes the mark");
                self.retire_mark = *mark;
            }
            WriteOp::StoredConfig(stored) => {
                // Write half of the stored-configuration pair: a write is a
                // change, never a repeat of what the store holds.
                assert!(
                    self.stored_config.as_ref() != Some(stored),
                    "a stored configuration is written only when it changes"
                );
                self.stored_config = Some(stored.clone());
            }
        }
    }

    fn raise_floor(&mut self, first: Slot) {
        let floor = self.first_slot.max(first);
        self.accepted = self.accepted.split_off(&floor);
        self.faulty.retain(|(slot, _)| *slot >= floor);
        self.first_slot = floor;
        assert!(
            self.accepted
                .keys()
                .next()
                .is_none_or(|slot| *slot >= floor),
            "a raised floor drops every record below it"
        );
    }

    fn raise_learned_floor(&mut self, first: Slot) {
        let floor = self.learned_first.max(first);
        self.learned = self.learned.split_off(&floor);
        self.learned_faulty.retain(|slot| *slot >= floor);
        self.learned_first = floor;
    }

    /// Rot the learned record at `slot`: its value is lost, and the replica
    /// pulls it again ([`Storage::learned_faulty`]). A later learn at `slot`
    /// makes it whole.
    ///
    /// # Panics
    ///
    /// If the store holds no learned record at `slot`.
    pub fn rot_learned(&mut self, slot: Slot) {
        self.learned
            .remove(&slot)
            .expect("rot targets a learned record");
        self.learned_faulty.push(slot);
    }

    /// Rot the accepted record at `slot`: its value is lost and its
    /// identity `(slot, ballot)` survives, the record a boot scan classifies
    /// as recoverable faulty ([`Storage::faulty_entries`]). Returns the
    /// ballot of the rotted record. A later write at `slot` makes it whole.
    ///
    /// # Panics
    ///
    /// If the store holds no readable record at `slot`.
    pub fn rot(&mut self, slot: Slot) -> Ballot {
        let (ballot, _) = self
            .accepted
            .remove(&slot)
            .expect("rot targets a persisted record");
        assert!(
            self.faulty.iter().all(|(at, _)| *at != slot),
            "a readable record is not also faulty"
        );
        self.faulty.push((slot, ballot));
        ballot
    }

    /// The configuration this store boots its deployment under.
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The durable scalars persisted so far.
    #[must_use]
    pub fn hard_state(&self) -> HardState {
        self.hard_state
    }
}

impl Storage for MemStorage {
    fn initial_state(&self) -> (HardState, Config) {
        (self.hard_state, self.config.clone())
    }
    fn accepted(&self, slot: Slot) -> Option<(Ballot, Command)> {
        self.accepted.get(&slot).cloned()
    }
    fn first_slot(&self) -> Slot {
        self.first_slot
    }
    fn last_slot(&self) -> Option<Slot> {
        self.accepted.keys().next_back().copied()
    }
    fn learned(&self, slot: Slot) -> Option<(Ballot, Command)> {
        self.learned.get(&slot).cloned()
    }
    fn learned_first(&self) -> Slot {
        self.learned_first
    }
    fn learned_last(&self) -> Option<Slot> {
        let readable = self.learned.keys().next_back().copied();
        readable.max(self.learned_faulty.iter().max().copied())
    }
    fn learned_window(&self) -> Slot {
        let mut end = self
            .hard_state
            .chosen_index
            .map_or(Slot(0), |ci| Slot(ci.0 + 1));
        if self.config.pool().contains(&self.config.id) {
            end = end.min(self.first_slot);
        }
        let commands = self.learned.values().map(|(_, command)| command);
        let mut held: u64 = commands.map(Command::footprint).sum();
        let mut window = self.learned_first;
        while held > self.recent_bytes && window < end {
            if let Some((_, command)) = self.learned.get(&window) {
                held -= command.footprint();
            } else if !self.learned_faulty.contains(&window) {
                // A hole that no damage explains: the core judges it.
                break;
            }
            window = Slot(window.0 + 1);
        }
        window
    }

    fn learned_faulty(&self) -> Vec<Slot> {
        self.learned_faulty.clone()
    }
    fn sealed_state(&self) -> JournalState {
        self.sealed.clone()
    }
    fn faulty_entries(&self) -> Vec<(Slot, Ballot)> {
        self.faulty.clone()
    }
    fn registration_fence(&self) -> Ballot {
        self.registration_fence
    }
    fn phase2_opened(&self) -> Ballot {
        self.phase2_opened
    }
    fn retire_mark(&self) -> RetireMark {
        self.retire_mark
    }
    fn stored_config(&self) -> Option<StoredConfig> {
        self.stored_config.clone()
    }
}

#[cfg(test)]
mod tests;
