//! The store of a node: [`NodeStore`], and the image it boots from,
//! [`NodeImage`].

use std::collections::BTreeMap;
use std::io;

use moonpool_core::LocalStorageProvider;
use moonpool_journal::{Batch, ID_SIZE, Id, Journal, JournalConfig, JournalId, ReadError};
use paros_consensus::contract::{AcceptorWrite, RetireMark, StoredConfig};
use paros_consensus::journal::Command;
use paros_consensus::journal::state::JournalState;
use paros_consensus::{Ballot, Config, HardState, NodeId, Slot, Storage as CoreStorage, WriteOp};
use paros_journal::ports::Storage;
use serde::{Deserialize, Serialize};

use super::files;
use super::files::{
    clear, commit_failed, device_failed, merge, open_failed, read_failed, refused, scrub,
};
use super::{SCRUB_BUDGET, SCRUB_EVERY};

/// The metainfo of a node store: its identity mark and its scalars.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct NodeMeta {
    /// The identity mark: the configuration the program formatted the
    /// store with. It names the node and its journal.
    config: Config,
    /// The promise and the chosen index.
    hard: HardState,
    /// The acceptor's floor: the first slot whose vote is still kept.
    first: Slot,
    /// The replica's floor: the first slot the learned log still keeps.
    learned_first: Slot,
    /// What the slots below the replica's floor folded to.
    sealed: JournalState,
    /// The registration fence.
    fence: Ballot,
    /// The owner testimony: the highest ballot the node won.
    won: Ballot,
    /// The retire mark.
    retire: RetireMark,
    /// The stored configuration.
    stored: Option<StoredConfig>,
}

impl NodeMeta {
    /// The metainfo of a store that the program just formatted.
    fn formatted(config: Config) -> Self {
        Self {
            config,
            hard: HardState::default(),
            first: Slot(0),
            learned_first: Slot(0),
            sealed: JournalState::default(),
            fence: Ballot::zero(),
            won: Ballot::zero(),
            retire: RetireMark::default(),
            stored: None,
        }
    }

    fn encode(&self) -> io::Result<Vec<u8>> {
        postcard::to_allocvec(self)
            .map_err(|e| refused("the metainfo of a node does not encode", e))
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        postcard::from_bytes(bytes)
            .map_err(|e| refused("the metainfo of a node does not decode", e))
    }
}

/// The first key of the learned log. The votes sit at their slot, below
/// it; the record the replica learned at slot `s` sits at `LEARNED + s`. The
/// acceptor's floor is the journal's floor, and a durable floor of the
/// replica clears its own range (`NodeStore::cleared`).
const LEARNED: u64 = 1 << 63;

/// The key of the learned record at `slot`.
fn learned_key(slot: Slot) -> u64 {
    assert!(slot.0 < LEARNED, "a slot fits below the learned log's keys");
    LEARNED + slot.0
}

/// What one record of the shard of the nodes holds, by its identifier
/// (the key of its put): a simulation reads it to aim a fault at a vote or
/// at a learned record of one slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeRecord {
    /// The vote of the acceptor at a slot.
    Vote(Slot),
    /// The record that the replica learned at a slot.
    Learned(Slot),
}

impl NodeRecord {
    /// The record whose identifier is `id`.
    #[must_use]
    pub fn of(id: u64) -> Self {
        if id >= LEARNED {
            Self::Learned(Slot(id - LEARNED))
        } else {
            Self::Vote(Slot(id))
        }
    }

    /// The identifier of the record: the inverse of [`NodeRecord::of`].
    #[must_use]
    pub fn id(self) -> u64 {
        match self {
            Self::Vote(slot) => slot.0,
            Self::Learned(slot) => learned_key(slot),
        }
    }
}

/// The id of an entry: the ballot of the record, its round, its node and
/// its step (MMP §3.6), each little-endian. The three words fill the id.
pub(super) fn ballot_id(ballot: Ballot) -> Id {
    const _: () = assert!(
        ID_SIZE == 24,
        "an entry id holds the three words of a ballot"
    );
    let mut id = [0; ID_SIZE];
    id[..8].copy_from_slice(&ballot.round.to_le_bytes());
    id[8..16].copy_from_slice(&ballot.node.0.to_le_bytes());
    id[16..24].copy_from_slice(&ballot.step.to_le_bytes());
    id
}

/// The ballot of an entry id, the inverse of [`ballot_id`].
pub(super) fn id_ballot(id: &Id) -> Ballot {
    let word = |at: usize| {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&id[at..at + 8]);
        u64::from_le_bytes(bytes)
    };
    Ballot {
        round: word(0),
        node: NodeId(word(8)),
        step: word(16),
    }
}

/// What a node boots from: the scalars of the metainfo, the votes and the
/// learned log, read back from the journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeImage {
    meta: NodeMeta,
    log: BTreeMap<Slot, (Ballot, Command)>,
    faulty: Vec<(Slot, Ballot)>,
    learned: BTreeMap<Slot, (Ballot, Command)>,
    learned_faulty: Vec<Slot>,
}

impl NodeImage {
    /// The promise the image boots with: the promise of the metainfo, raised
    /// to the ballot of each record (a damaged one too). The metainfo lands
    /// after the records of its batch, so a crash can keep a vote and lose
    /// the promise that came with it; a vote at a ballot is a promise of it.
    fn raise_promise(&mut self) {
        let votes = self
            .log
            .values()
            .map(|(ballot, _)| *ballot)
            .chain(self.faulty.iter().map(|(_, ballot)| *ballot));
        let promise = &mut self.meta.hard.max_promised_ballot;
        *promise = votes.fold(*promise, Ord::max);
    }
}

impl CoreStorage for NodeImage {
    fn initial_state(&self) -> (HardState, Config) {
        (self.meta.hard, self.meta.config.clone())
    }

    fn accepted(&self, slot: Slot) -> Option<(Ballot, Command)> {
        self.log.get(&slot).cloned()
    }

    fn first_slot(&self) -> Slot {
        self.meta.first
    }

    fn last_slot(&self) -> Option<Slot> {
        // A faulty record is a record of the log too.
        let readable = self.log.keys().next_back().copied();
        let faulty = self.faulty.iter().map(|(slot, _)| *slot).max();
        readable.max(faulty)
    }

    fn learned(&self, slot: Slot) -> Option<(Ballot, Command)> {
        self.learned.get(&slot).cloned()
    }

    fn learned_first(&self) -> Slot {
        self.meta.learned_first
    }

    fn learned_last(&self) -> Option<Slot> {
        let readable = self.learned.keys().next_back().copied();
        readable.max(self.learned_faulty.iter().max().copied())
    }

    fn learned_faulty(&self) -> Vec<Slot> {
        self.learned_faulty.clone()
    }

    fn sealed_state(&self) -> JournalState {
        self.meta.sealed.clone()
    }

    fn faulty_entries(&self) -> Vec<(Slot, Ballot)> {
        self.faulty.clone()
    }

    fn registration_fence(&self) -> Ballot {
        self.meta.fence
    }

    fn phase2_opened(&self) -> Ballot {
        self.meta.won
    }

    fn retire_mark(&self) -> RetireMark {
        self.meta.retire
    }

    fn stored_config(&self) -> Option<StoredConfig> {
        self.meta.stored.clone()
    }
}

/// The store of a node on a moonpool journal in directory `dir`.
///
/// Each vote is an entry at its slot, whose id is its ballot (`ballot_id`)
/// and whose stamp (moonpool-journal keeps a `u64` with every put) is the
/// round of that ballot: the Paxos time of the vote. Each learned record is
/// an entry at `LEARNED` plus its slot, with the same id and stamp.
pub struct NodeStore<P: LocalStorageProvider> {
    provider: P,
    dir: String,
    id: JournalId,
    config: JournalConfig,
    /// The open journal and the metainfo it holds, from the last load.
    open: Option<(Journal<P>, NodeMeta)>,
    /// The learned slot below which this store cleared the learned log's
    /// keys. A clear may land without the metainfo of its batch, so the
    /// store clears a range only once a metainfo that raised the replica's
    /// floor above it is durable: a load reads the learned log from that
    /// floor and never sees the keys left below it.
    cleared: Slot,
    /// The beats since the store was created ([`Storage::scrub`]).
    beats: u64,
}

impl<P: LocalStorageProvider> NodeStore<P> {
    /// The store in `dir`, with the moonpool journal `id`. It reads nothing
    /// before [`Storage::load`]. The store puts no time limit on an I/O:
    /// give it a provider in [`Bounded`](crate::Bounded), else a hung device
    /// hangs the task ([`Storage`]'s time limit).
    #[must_use]
    pub fn new(provider: P, dir: &str, id: JournalId, config: JournalConfig) -> Self {
        Self {
            provider,
            dir: dir.to_string(),
            id,
            config,
            open: None,
            cleared: Slot(0),
            beats: 0,
        }
    }

    /// Formats the store of a new node: it deletes what `dir` holds, then
    /// creates the journal with the identity mark `node` (the node's
    /// configuration) and no record. The store is formatted when this
    /// returns.
    ///
    /// # Errors
    ///
    /// The provider failed, or the mark does not fit in the metainfo.
    pub async fn format(
        provider: P,
        dir: &str,
        id: JournalId,
        config: JournalConfig,
        node: Config,
    ) -> io::Result<()> {
        clear(&provider, dir).await?;
        let meta = NodeMeta::formatted(node).encode()?;
        files::create(provider, dir, id, config, &meta)
            .await
            .map_err(|e| open_failed("the store of a node cannot be formatted", e))?;
        Ok(())
    }
}

impl<P: LocalStorageProvider> Storage for NodeStore<P> {
    type Image = Option<NodeImage>;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<Option<NodeImage>> {
        self.open = None;
        let opened = files::open(
            self.provider.clone(),
            &self.dir,
            self.id,
            self.config.clone(),
        )
        .await
        .map_err(|e| open_failed("the store of a node does not open", e))?;
        // No journal: the store holds no identity mark.
        let Some((mut journal, _recovery)) = opened else {
            return Ok(None);
        };
        let meta = NodeMeta::decode(journal.meta())?;
        let mut log = BTreeMap::new();
        let mut faulty = Vec::new();
        let mut learned = BTreeMap::new();
        let mut learned_faulty = Vec::new();
        let votes = journal
            .replay(meta.first.0..LEARNED)
            .await
            .map_err(|e| device_failed("the log of a node does not read", &e, &e))?;
        let records = journal
            .replay(learned_key(meta.learned_first)..)
            .await
            .map_err(|e| device_failed("the learned log of a node does not read", &e, &e))?;
        for (position, read) in votes.into_iter().chain(records) {
            let record = NodeRecord::of(position);
            match (read, record) {
                (Ok(entry), _) => {
                    let command: Command = postcard::from_bytes(&entry.payload)
                        .map_err(|e| refused("a record of a node does not decode", e))?;
                    let value = (id_ballot(&entry.id), command);
                    match record {
                        NodeRecord::Learned(slot) => learned.insert(slot, value),
                        NodeRecord::Vote(slot) => log.insert(slot, value),
                    };
                }
                // The value is lost and the ballot is not: a faulty vote,
                // or a learned record the replica pulls again.
                (Err(ReadError::Damaged { .. }), NodeRecord::Learned(slot)) => {
                    learned_faulty.push(slot);
                }
                (Err(ReadError::Damaged { id, .. }), NodeRecord::Vote(slot)) => {
                    faulty.push((slot, id_ballot(&id)));
                }
                (Err(failed), _) => {
                    return Err(read_failed("a record of a node does not read", failed));
                }
            }
        }
        let mut image = NodeImage {
            meta: meta.clone(),
            log,
            faulty,
            learned,
            learned_faulty,
        };
        image.raise_promise();
        self.open = Some((journal, image.meta.clone()));
        self.cleared = Slot(0);
        Ok(Some(image))
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        let Some((journal, meta)) = &mut self.open else {
            return Err(refused("a node store", "it persists before a load"));
        };
        let before = meta.clone();
        let mut next = meta.clone();
        let mut puts: BTreeMap<Slot, (Ballot, &Command)> = BTreeMap::new();
        let mut learned: BTreeMap<Slot, (Ballot, &Command)> = BTreeMap::new();
        for write in writes {
            match write {
                WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot)) => {
                    next.hard.max_promised_ballot = *ballot;
                }
                WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
                    slot,
                    ballot,
                    value: command,
                }) => {
                    // The core keeps no record below its floor, so it never
                    // writes one: a record there would vanish at the next
                    // load, where the reference store keeps it.
                    assert!(*slot >= next.first, "no vote is written below the floor");
                    puts.insert(*slot, (*ballot, command));
                }
                WriteOp::Learned {
                    slot,
                    ballot,
                    command,
                } => {
                    assert!(
                        *slot >= next.learned_first,
                        "no learned record is written below the replica's floor"
                    );
                    learned.insert(*slot, (*ballot, command));
                }
                WriteOp::AcceptorFloor(first) => {
                    next.first = next.first.max(*first);
                    puts = puts.split_off(&next.first);
                }
                WriteOp::SetChosenIndex(slot) => next.hard.chosen_index = Some(*slot),
                // A marker for the fsync: every batch commits durably here.
                WriteOp::Report(_) => {}
                WriteOp::Truncate { first, sealed } => {
                    next.sealed = sealed.clone();
                    next.learned_first = next.learned_first.max(*first);
                    learned = learned.split_off(&next.learned_first);
                }
                WriteOp::TrimmedTo { point, state } => {
                    next.sealed = state.clone();
                    let boundary = Slot(point.0 - 1);
                    next.hard.chosen_index = next.hard.chosen_index.max(Some(boundary));
                    next.learned_first = next.learned_first.max(*point);
                    learned = learned.split_off(&next.learned_first);
                }
                WriteOp::RegistrationFence(ballot) => next.fence = *ballot,
                WriteOp::Phase2Opened(ballot) => next.won = *ballot,
                WriteOp::RetireMark(mark) => next.retire = *mark,
                WriteOp::StoredConfig(stored) => next.stored = Some(stored.clone()),
            }
        }
        let mut batch = Batch::new();
        let cleared = before.learned_first;
        if cleared > self.cleared {
            // A durable floor of the replica clears its range; the stamp is
            // the round of the promise, the Paxos time of the batch.
            batch.clear(
                learned_key(self.cleared)..learned_key(cleared),
                next.hard.max_promised_ballot.round,
            );
        }
        // A record that a later floor of the batch drops is already gone.
        let keyed = puts.iter().map(|(slot, record)| (slot.0, record)).chain(
            learned
                .iter()
                .map(|(slot, record)| (learned_key(*slot), record)),
        );
        for (key, (ballot, command)) in keyed {
            let payload = postcard::to_allocvec(command)
                .map_err(|e| refused("a record of a node does not encode", e))?;
            batch.put(key, ballot.round, ballot_id(*ballot), payload);
        }
        if next.first > before.first {
            batch.truncate_prefix(next.first.0);
        }
        // The metainfo witnesses every batch that writes (its high-water
        // mark): a last batch that no metainfo names reads as torn when its
        // hints are damaged, and a vote that `persist` returned for would be
        // lost in silence. Witnessed, a double fault of it is a refusal at
        // every load.
        if next != before || !puts.is_empty() || !learned.is_empty() {
            batch.set_meta(next.encode()?);
        }
        if batch.is_empty() {
            return Ok(());
        }
        let committed = match journal.commit(batch).await {
            Ok(()) => merge(journal).await,
            Err(failed) => Err(commit_failed("a batch of a node did not commit", failed)),
        };
        match committed {
            Ok(()) => {
                *meta = next;
                self.cleared = cleared;
                Ok(())
            }
            Err(failed) => {
                // The journal can be poisoned: the next load opens it again.
                self.open = None;
                Err(failed)
            }
        }
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<bool> {
        self.beats += 1;
        if !spare && !self.beats.is_multiple_of(SCRUB_EVERY) {
            return Ok(false);
        }
        let budget = if spare {
            SCRUB_BUDGET * SCRUB_EVERY
        } else {
            SCRUB_BUDGET
        };
        let Some((journal, meta)) = &mut self.open else {
            return Ok(false);
        };
        // The learned keys below the durable floor are dead before the scrub
        // reads the journal: a load never reads them, so their damage is
        // none of the store's (an idle store writes no batch that clears
        // them).
        let floor = meta.learned_first;
        let mut cleared = Ok(());
        if floor > self.cleared {
            let mut batch = Batch::new();
            batch.clear(
                learned_key(self.cleared)..learned_key(floor),
                meta.hard.max_promised_ballot.round,
            );
            // The metainfo witnesses the batch, as in `persist`.
            batch.set_meta(meta.encode()?);
            cleared = journal
                .commit(batch)
                .await
                .map_err(|failed| commit_failed("a clear of a node did not commit", failed));
            if cleared.is_ok() {
                self.cleared = floor;
            }
        }
        // A merge removes the damage that the scrub cannot repair.
        let scrubbed = match cleared {
            Ok(()) => scrub(journal, budget).await,
            Err(failed) => Err(failed),
        };
        let scrubbed = match scrubbed {
            Ok(pass_done) => merge(journal).await.map(|()| pass_done),
            Err(failed) => Err(failed),
        };
        if scrubbed.is_err() {
            // The journal can be poisoned: the next load opens it again.
            self.open = None;
        }
        scrubbed
    }
}

#[cfg(test)]
mod tests;
