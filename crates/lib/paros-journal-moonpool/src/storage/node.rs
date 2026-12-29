//! The store of a node: [`NodeStore`], and the image it boots from,
//! [`NodeImage`].

use std::collections::BTreeMap;
use std::io;

use moonpool_core::LocalStorageProvider;
use moonpool_journal::{
    Batch, Entry, ID_SIZE, Id, Journal, JournalConfig, JournalId, ReadError, State,
};
use paros_consensus::contract::{AcceptorWrite, RetireMark, StoredConfig};
use paros_consensus::journal::Command;
use paros_consensus::journal::state::JournalState;
use paros_consensus::types::Weigh;
use paros_consensus::{Ballot, Config, HardState, NodeId, Slot, Storage as CoreStorage, WriteOp};
use paros_journal::ports::{
    DiskProgress, LearnedStorage, Records, ReplicaImage, Scrub, Scrubbed, Storage,
};
use serde::{Deserialize, Serialize};

use super::files;
use super::files::{
    PART_BYTES, clear, commit, commit_failed, damaged_keys, device_failed, merge, open_failed,
    read_failed, refused, scrub,
};
use super::pieces::Pieces;
use super::shared_disk::{OnDisk, SharedDisk};
use super::{MERGE_BUDGET, SCRUB_BUDGET, SCRUB_EVERY};
use recent::Recent;

mod recent;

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
    /// What the slots below the replica's floor folded to, in a store that
    /// holds no entry at [`SEALED`] yet: the metainfo of a store written
    /// before that entry existed keeps it here, and the first batch moves it.
    /// Empty in every other store.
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

    /// The first slot whose learned record a load always leaves in memory: the
    /// first one that is not chosen, and on a node of the pool the first one
    /// whose vote is kept, because the core compares the two.
    fn window_end(&self) -> Slot {
        let end = self.hard.chosen_index.map_or(Slot(0), |ci| Slot(ci.0 + 1));
        if self.config.pool().contains(&self.config.id) {
            end.min(self.first)
        } else {
            end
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

/// The key of the sealed state, above every learned record: one entry with
/// the two floors and what the slots below the replica's folded to. The client
/// table is in it and has no bound, so it does not fit in the metainfo.
const SEALED: u64 = u64::MAX;

/// The key of the interim sealed state. A node whose entry at [`SEALED`] is
/// damaged learns its base again from a peer, and that peer can lag: the
/// state that it serves can be below the floor that the node lost. A write of
/// such a state at `SEALED` would end the damage on the disk while the slots
/// between the two floors have one copy less. So the store keeps the
/// damaged entry, and writes each state below the lost floor here. The first
/// state at or above the lost floor goes to `SEALED`, and this key is
/// cleared. So does the state here, once the learned log holds every slot
/// from it up to the lost floor ([`rebase`]).
const INTERIM: u64 = SEALED - 1;

/// The key of the learned record at `slot`.
fn learned_key(slot: Slot) -> u64 {
    let key = LEARNED.checked_add(slot.0).filter(|key| *key < INTERIM);
    key.expect("a slot fits between the first key of the learned log and the sealed state")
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
    /// The replica's floor, with the state that the slots below it folded
    /// to.
    Sealed,
    /// The same below a floor that the replica lost, until it holds every
    /// slot below that floor again.
    Interim,
}

impl NodeRecord {
    /// The record whose identifier is `id`.
    #[must_use]
    pub fn of(id: u64) -> Self {
        if id == SEALED {
            Self::Sealed
        } else if id == INTERIM {
            Self::Interim
        } else if id >= LEARNED {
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
            Self::Sealed => SEALED,
            Self::Interim => INTERIM,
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

/// The ballot and the command of a vote or of a learned record.
fn record_of(entry: &Entry) -> io::Result<(Ballot, Command)> {
    let command = postcard::from_bytes(&entry.payload)
        .map_err(|e| refused("a record of a node does not decode", e))?;
    Ok((id_ballot(&entry.id), command))
}

/// How the state that a load took stands against the metainfo.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Found {
    /// The metainfo covers the floors of the state, and none of the other
    /// cases holds. This is also the case of a store with no state.
    #[default]
    Named,
    /// The entry holds a floor that the metainfo does not.
    Ahead,
    /// A scrub wrote the base again, and the metainfo still names the higher
    /// floor of the state that was damaged ([`rebase`]).
    Rebased,
    /// The entry reads damaged: the node has no state.
    Damaged,
}

/// The sealed state that a load read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Sealed {
    /// What the slots below the replica's floor folded to: the interim state
    /// while the entry at [`SEALED`] is damaged or an old base, and empty with
    /// no state that reads.
    state: JournalState,
    /// The promise of the batch that wrote the entry, which its id holds.
    promise: Ballot,
    found: Found,
    /// The floor that the entry at [`SEALED`] held before its damage, until
    /// the replica holds every slot below it again.
    lost: Option<Slot>,
    /// The journal holds an entry at [`INTERIM`].
    interim: bool,
    /// The floor of the entry at [`SEALED`], which reads and is older than the
    /// interim state.
    outrun: Option<Slot>,
    /// The entries at [`SEALED`] and [`INTERIM`] that read damaged.
    unread: Vec<NodeRecord>,
}

/// Reads the sealed state of `journal`, and sets the replica's floor of
/// `meta` to the floor that it holds.
///
/// The entry and the metainfo of a batch are not one write: a crash keeps
/// the entries and can lose the metainfo. So the entry carries the two
/// floors of its batch. The acceptor's floor and the chosen index of `meta`
/// are raised to what it proves: the acceptor's floor as the batch had it,
/// and every slot below the replica's floor is chosen. Its id
/// holds the promise of its batch: a vote below the floor that proved the
/// promise is no longer read ([`NodeImage::raise_to_the_votes`]).
///
/// A damaged entry loses the base of the replica and nothing of the
/// acceptor. The node boots from the interim state ([`INTERIM`]), if there is
/// one. Else it boots with no floor and no chosen index, keeps its votes
/// and its learned records, and learns the state again from the trim point
/// of a peer, as a node that was down for long does.
///
/// Damage can go away, and the entry at [`SEALED`] can then be an old base: a
/// scrub wrote it ([`rebase`]), a crash lost the metainfo of its batch, and
/// it read damaged. The node went on from an interim state, and it cleared
/// the slots below each floor that it had. So an entry at [`SEALED`] below
/// the floor of the metainfo, with an entry at [`INTERIM`], counts as
/// damaged: the node goes on from the interim state, as before the crash.
/// With no interim state the node cleared nothing, and the old base is good.
async fn load_sealed<P: LocalStorageProvider>(
    journal: &mut Journal<P>,
    meta: &mut NodeMeta,
) -> io::Result<Sealed> {
    let replay = journal
        .replay(INTERIM.., u64::MAX)
        .await
        .map_err(|e| device_failed("the sealed state of a node does not read", &e, &e))?;
    let (mut sealed, mut interim) = (None, None);
    let mut unread = Vec::new();
    // The promise of the later of the two batches, also when a load does not
    // take the state of its entry.
    let mut promise = Ballot::zero();
    for (key, read) in replay.entries {
        match &read {
            Ok(entry) => promise = promise.max(id_ballot(&entry.id)),
            Err(ReadError::Damaged { id, .. }) => {
                promise = promise.max(id_ballot(id));
                unread.push(NodeRecord::of(key));
            }
            Err(_) => {}
        }
        // Both copies of an entry lost: the store is lost, also when the other
        // entry gives a base.
        if let Err(error @ ReadError::DoubleFault { .. }) = read {
            return Err(read_failed(
                "the sealed state of a node does not read",
                error,
            ));
        }
        if key == SEALED {
            sealed = Some(read);
        } else {
            interim = Some(read);
        }
    }
    let held = interim.is_some();
    let Some(read) = sealed else {
        return Ok(Sealed {
            state: meta.sealed.clone(),
            promise,
            interim: held,
            unread,
            ..Sealed::default()
        });
    };
    // The floor of an entry that an interim state and a later metainfo make old.
    let kept = match &read {
        Ok(entry) if held => {
            Some(decode_sealed(entry)?.1).filter(|floor| *floor < meta.learned_first)
        }
        _ => None,
    };
    let old = kept.is_some();
    let lost = match &read {
        // The metainfo keeps the lost floor while the entry is damaged. It can
        // be older than the entry: then the learned log still holds every slot
        // from that floor on that the node reported, since no clear of
        // that log lands before the metainfo with its floor (`restate`).
        Err(ReadError::Damaged { .. }) => Some(meta.learned_first),
        _ => old.then_some(meta.learned_first),
    };
    let base = match (lost, interim) {
        (Some(_), Some(interim)) => interim,
        _ => read,
    };
    let mut loaded = match base {
        Ok(entry) => {
            let (first, floor, state) = decode_sealed(&entry)?;
            let found = if first > meta.first || floor > meta.learned_first {
                Found::Ahead
            } else if lost.is_none() && floor < meta.learned_first {
                Found::Rebased
            } else {
                Found::Named
            };
            meta.first = meta.first.max(first);
            meta.learned_first = floor;
            meta.sealed = JournalState::default();
            let below = floor.0.checked_sub(1).map(Slot);
            meta.hard.chosen_index = meta.hard.chosen_index.max(below);
            Sealed {
                state,
                found,
                ..Sealed::default()
            }
        }
        Err(ReadError::Damaged { .. }) => {
            meta.learned_first = Slot(0);
            meta.sealed = JournalState::default();
            meta.hard.chosen_index = None;
            Sealed {
                found: Found::Damaged,
                ..Sealed::default()
            }
        }
        Err(failed) => {
            return Err(read_failed(
                "the sealed state of a node does not read",
                failed,
            ));
        }
    };
    loaded.promise = promise;
    loaded.outrun = kept.filter(|kept| *kept < meta.learned_first);
    loaded.lost = lost;
    loaded.interim = held;
    loaded.unread = unread;
    Ok(loaded)
}

/// What the entry of a sealed state holds: the floor of the acceptor, the
/// floor of the replica, and the state below it.
fn decode_sealed(entry: &Entry) -> io::Result<(Slot, Slot, JournalState)> {
    postcard::from_bytes(&entry.payload)
        .map_err(|e| refused("the sealed state of a node does not decode", e))
}

/// The metainfo that a batch stores: `meta`, with the floor `lost` that the
/// replica does not have again ([`INTERIM`]).
fn encode_meta(meta: &NodeMeta, lost: Option<Slot>) -> io::Result<Vec<u8>> {
    let mut stored = meta.clone();
    stored.learned_first = stored.learned_first.max(lost.unwrap_or_default());
    stored.encode()
}

/// What a node boots from: the scalars of the metainfo, the votes and the
/// learned log, read back from the journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeImage {
    meta: NodeMeta,
    /// What the slots below the replica's floor folded to.
    sealed: Sealed,
    log: BTreeMap<Slot, (Ballot, Command)>,
    faulty: Vec<(Slot, Ballot)>,
    learned: Recent,
    /// A vote is above the promise of the metainfo.
    vote_ahead: bool,
    /// Slots above an old sealed state are gone ([`Self::sealed_outrun`]).
    outrun: bool,
}

impl NodeImage {
    /// Whether the entry of the sealed state held a floor that the metainfo
    /// did not: a crash kept the entry of a batch and lost its metainfo.
    #[must_use]
    pub fn sealed_ahead(&self) -> bool {
        self.sealed.found == Found::Ahead
    }

    /// Whether the crash before this load kept a vote of the last batch and
    /// lost its metainfo: the vote raised the promise of the image.
    #[must_use]
    pub fn vote_ahead(&self) -> bool {
        self.vote_ahead
    }

    /// Whether the node has no sealed state that reads: it boots with an
    /// empty one and no floor, and learns it again from a peer.
    #[must_use]
    pub fn sealed_damaged(&self) -> bool {
        self.sealed.found == Found::Damaged
    }

    /// Whether the node boots from a base that a scrub wrote again, while the
    /// metainfo still names the higher floor of the state that was damaged: a
    /// crash lost the metainfo of that batch.
    #[must_use]
    pub fn sealed_rebased(&self) -> bool {
        self.sealed.found == Found::Rebased
    }

    /// Whether the entry of the sealed state reads well and is older than the
    /// interim state, and a batch cleared slots between the two: the node
    /// boots from the interim state, because the old entry misses them.
    #[must_use]
    pub fn sealed_outrun(&self) -> bool {
        self.outrun
    }

    /// The entries of the sealed state that read damaged. The node can boot
    /// from the interim one while the other one is in this list.
    #[must_use]
    pub fn sealed_unread(&self) -> &[NodeRecord] {
        &self.sealed.unread
    }

    /// The floor that the sealed state held before its damage, while the
    /// store waits until it holds every slot below that floor again.
    #[must_use]
    pub fn lost_floor(&self) -> Option<Slot> {
        self.sealed.lost
    }

    /// The promise the image boots with: the promise of the metainfo, raised
    /// to the ballot of each vote and to the promise of the sealed state (a
    /// damaged one too). The metainfo lands after the records of its batch,
    /// so a crash can keep a vote and lose the promise that came with it; a
    /// vote at a ballot is a promise of it. The sealed state takes over from
    /// the votes that its floor drops.
    ///
    /// The owner testimony too: a node votes at a ballot of its own only after it
    /// won it, so a deployment with matchmakers raises the testimony to the
    /// highest such vote.
    fn raise_to_the_votes(&mut self) {
        let votes = self.log.values().map(|(ballot, _)| *ballot);
        let votes = votes.chain(self.faulty.iter().map(|(_, ballot)| *ballot));
        let highest = votes.clone().max().unwrap_or_default();
        if self.meta.config.has_matchmakers() {
            let own = votes.filter(|ballot| ballot.node == self.meta.config.id);
            self.meta.won = own.max().unwrap_or_default().max(self.meta.won);
        }
        let promise = &mut self.meta.hard.max_promised_ballot;
        self.vote_ahead = highest > *promise;
        *promise = highest.max(*promise).max(self.sealed.promise);
    }
}

impl ReplicaImage for NodeImage {
    fn base_damaged(&self) -> bool {
        self.sealed_damaged()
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
        self.learned.records.get(&slot).cloned()
    }

    fn learned_first(&self) -> Slot {
        self.meta.learned_first
    }

    fn learned_last(&self) -> Option<Slot> {
        let Recent {
            records,
            faulty,
            window,
            ..
        } = &self.learned;
        // The slot before the window is a record too, on the disk.
        let old = (*window > self.meta.learned_first).then(|| Slot(window.0 - 1));
        let readable = records.keys().next_back().copied();
        readable.max(faulty.last().copied()).max(old)
    }

    fn learned_window(&self) -> Slot {
        self.learned.window
    }

    fn learned_faulty(&self) -> Vec<Slot> {
        self.learned.faulty.clone()
    }

    fn sealed_state(&self) -> JournalState {
        self.sealed.state.clone()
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

/// What a batch of writes leaves to store: the metainfo after it, and the
/// entries that it puts.
struct Folded<'a> {
    meta: NodeMeta,
    /// The sealed state to write, if any, under the floor of `meta`.
    sealed: Option<&'a JournalState>,
    votes: BTreeMap<Slot, (Ballot, &'a Command)>,
    learned: BTreeMap<Slot, (Ballot, &'a Command)>,
}

impl<'a> Folded<'a> {
    /// Folds one write, after the writes before it in the batch.
    fn apply(&mut self, write: &'a WriteOp) {
        match write {
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot)) => {
                self.meta.hard.max_promised_ballot = *ballot;
            }
            WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
                slot,
                ballot,
                value: command,
            }) => {
                // The core keeps no record below its floor, so it never
                // writes one: a record there would vanish at the next
                // load, where the reference store keeps it.
                assert!(
                    *slot >= self.meta.first,
                    "no vote is written below the floor"
                );
                self.votes.insert(*slot, (*ballot, command));
            }
            WriteOp::Learned {
                slot,
                ballot,
                command,
            } => {
                assert!(
                    *slot >= self.meta.learned_first,
                    "no learned record is written below the replica's floor"
                );
                self.learned.insert(*slot, (*ballot, command));
            }
            WriteOp::AcceptorFloor(first) => {
                self.meta.first = self.meta.first.max(*first);
                self.votes = self.votes.split_off(&self.meta.first);
            }
            WriteOp::SetChosenIndex(slot) => self.meta.hard.chosen_index = Some(*slot),
            // A marker for the fsync: every batch commits durably here.
            WriteOp::Report(_) => {}
            WriteOp::Truncate {
                first,
                sealed: state,
            } => {
                self.sealed = Some(state);
                self.meta.learned_first = self.meta.learned_first.max(*first);
                self.learned = self.learned.split_off(&self.meta.learned_first);
            }
            WriteOp::TrimmedTo { point, state } => {
                self.sealed = Some(state);
                let boundary = Slot(point.0 - 1);
                self.meta.hard.chosen_index = self.meta.hard.chosen_index.max(Some(boundary));
                self.meta.learned_first = self.meta.learned_first.max(*point);
                self.learned = self.learned.split_off(&self.meta.learned_first);
            }
            WriteOp::RegistrationFence(ballot) => self.meta.fence = *ballot,
            WriteOp::Phase2Opened(ballot) => self.meta.won = *ballot,
            WriteOp::RetireMark(mark) => self.meta.retire = *mark,
            WriteOp::StoredConfig(stored) => self.meta.stored = Some(stored.clone()),
        }
    }
}

/// The store of a node on a moonpool journal in directory `dir`.
///
/// Each vote is an entry at its slot, whose id is its ballot (`ballot_id`)
/// and whose stamp (moonpool-journal keeps a `u64` with every put) is the
/// round of that ballot: the Paxos time of the vote. Each learned record is
/// an entry at `LEARNED` plus its slot, with the same id and stamp. The
/// sealed state, with the two floors, is one entry at `SEALED`, or at
/// `INTERIM` while it is below a floor that a damaged entry held.
pub struct NodeStore<P: LocalStorageProvider> {
    provider: Pieces<P>,
    dir: String,
    id: JournalId,
    config: JournalConfig,
    /// The bytes of learned records that a load leaves in memory
    /// ([`LearnedStorage::keep_recent`]).
    recent_bytes: u64,
    /// The open journal and the metainfo it holds, from the last load.
    open: Option<(Journal<Pieces<P>>, NodeMeta)>,
    /// The learned slot below which this store cleared the learned log's
    /// keys. A clear may land without the metainfo of its batch, so the
    /// store clears a range only once a metainfo or a sealed state that
    /// raised the replica's floor above it is durable: a load reads the
    /// learned log from that floor and never sees the keys left below it.
    cleared: Slot,
    /// The floor that the entry at [`SEALED`] held before its damage, while
    /// the replica does not hold every slot below it again.
    lost: Option<Slot>,
    /// The journal holds an entry at [`INTERIM`].
    interim: bool,
    /// The metainfo on the disk is not what the last load concluded: it is
    /// older than the entries (a crash lost the metainfo of a batch), or the
    /// sealed state is damaged. The next
    /// [`Storage::persist`] or [`Storage::scrub`] first makes the
    /// conclusion durable, alone. Without this, a crash that keeps the next
    /// batch and loses its metainfo pairs the new entries with scalars that the
    /// node did not run on: a chosen index above slots that only the damaged
    /// state held, or a lost floor below learned records that are cleared.
    restates: bool,
    scrubbing: Scrubbing,
    /// The disk that this store shares with others.
    disk: OnDisk,
}

/// Where the scrub of a [`NodeStore`] is.
struct Scrubbing {
    /// No call of the pass under way ended with damage that it knew of
    /// ([`Scrubbed::Pass`]).
    clean: bool,
    /// The last call left a damaged record that waits for its write
    /// ([`damaged_keys`]), or a lost floor ([`NodeStore::lost`]).
    waits: bool,
    /// The calls since the store was created ([`Storage::scrub`]).
    calls: u64,
}

impl<P: LocalStorageProvider> NodeStore<P> {
    /// The store in `dir`, with the moonpool journal `id`. It reads nothing
    /// before [`Storage::load`]. The store puts no time limit on an I/O:
    /// give it a provider in [`Bounded`](crate::Bounded), else a hung device
    /// hangs the task ([`Storage`]'s time limit). `disk` is the disk that holds
    /// `dir`: the task of the store rests from a scrub for every store there.
    #[must_use]
    pub fn new(
        provider: P,
        dir: &str,
        id: JournalId,
        config: JournalConfig,
        disk: &SharedDisk,
    ) -> Self {
        Self {
            provider: Pieces::new(provider),
            dir: dir.to_string(),
            id,
            config,
            recent_bytes: u64::MAX,
            open: None,
            cleared: Slot(0),
            lost: None,
            interim: false,
            restates: false,
            scrubbing: Scrubbing {
                clean: true,
                waits: false,
                calls: 0,
            },
            disk: disk.place(),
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

/// Commits the scalars that a load concluded, alone
/// ([`NodeStore::restates`]). Without a lost floor they come from the entry at
/// [`SEALED`], and `interim` says that a state at [`INTERIM`] is left: it goes
/// with this batch. Else a node whose entry reads damaged again would boot
/// from that state with a chosen index above slots that it does not hold.
async fn restate<P: LocalStorageProvider>(
    journal: &mut Journal<P>,
    meta: &NodeMeta,
    lost: Option<Slot>,
    interim: bool,
) -> io::Result<()> {
    let mut batch = Batch::new();
    if interim && lost.is_none() {
        batch.clear(INTERIM..SEALED, meta.hard.max_promised_ballot.round);
    }
    batch.set_meta(encode_meta(meta, lost)?);
    let committed = journal.commit(batch).await;
    committed.map_err(|failed| commit_failed("a node did not restate its scalars", failed))
}

/// Puts the sealed state `payload` at `key`, stamped with `promise`. It is the
/// copy of each slot below `floor`, whose learned records the store clears: a
/// simulation that damages it takes all of them from this store.
fn put_sealed(batch: &mut Batch, key: u64, (floor, promise): (Slot, Ballot), payload: Vec<u8>) {
    let folded = LEARNED..learned_key(floor);
    batch.put_for(key, promise.round, ballot_id(promise), payload, folded);
}

/// Writes the base of the replica at [`SEALED`] when the replica holds again
/// every slot below the floor `lost`, which a damaged entry held: the slots
/// below its floor in its base, and the others as learned records. Returns
/// whether it did.
///
/// Without this, a node that learned the slots from a peer with a lower
/// floor keeps the damaged entry until the journal truncates again, and a
/// journal with no truncate would never have a whole store there.
///
/// The base is the state at [`INTERIM`], or no state when the learned log
/// starts at slot 0.
///
/// # Errors
///
/// - The interim state is damaged: an operating failure ([`files::failed`]).
/// - The read or the commit failed.
async fn rebase<P: LocalStorageProvider>(
    journal: &mut Journal<P>,
    meta: &NodeMeta,
    lost: Slot,
) -> io::Result<bool> {
    let floor = meta.learned_first;
    let held = |slot| {
        let state = journal.state(learned_key(Slot(slot)));
        matches!(state, State::Live)
    };
    if !(floor.0..lost.0).all(held) {
        return Ok(false);
    }
    let promise = meta.hard.max_promised_ballot;
    let payload = if floor == Slot(0) {
        postcard::to_allocvec(&(meta.first, floor, JournalState::default()))
            .map_err(|e| refused("an empty sealed state does not encode", e))?
    } else {
        match journal.read(INTERIM).await {
            Ok(entry) => entry.payload,
            // The running task holds this state, so the damage is new. No
            // later scrub reports the entry again, so the task stops here,
            // and its next load learns the base from slot 0 or from a peer.
            Err(error @ ReadError::Damaged { .. }) => {
                return Err(files::failed("an interim state is damaged", error));
            }
            Err(error) => return Err(read_failed("an interim state does not read", error)),
        }
    };
    let mut batch = Batch::new();
    put_sealed(&mut batch, SEALED, (floor, promise), payload);
    batch.clear(INTERIM..SEALED, promise.round);
    batch.set_meta(encode_meta(meta, None)?);
    let committed = journal.commit(batch).await;
    committed.map_err(|failed| commit_failed("a node did not write its base again", failed))?;
    Ok(true)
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
        let mut meta = NodeMeta::decode(journal.meta())?;
        let sealed = load_sealed(&mut journal, &mut meta).await?;
        let mut log = BTreeMap::new();
        let mut faulty = Vec::new();
        let gone = |slot| journal.state(learned_key(Slot(slot))) == State::Empty;
        let floor = meta.learned_first;
        let outrun = sealed.outrun.unwrap_or(floor).0..floor.0;
        let outrun = outrun.into_iter().any(gone);
        let kept = (floor, meta.window_end());
        let learned = Recent::load(&mut journal, kept, self.recent_bytes, PART_BYTES).await?;
        let mut next = Some(meta.first.0);
        while let Some(from) = next {
            let votes = journal
                .replay(from..LEARNED, PART_BYTES)
                .await
                .map_err(|e| device_failed("the log of a node does not read", &e, &e))?;
            for (position, read) in votes.entries {
                let slot = Slot(position);
                match read {
                    Ok(entry) => {
                        log.insert(slot, record_of(&entry)?);
                    }
                    // The value is lost and the ballot is not: a faulty vote.
                    Err(ReadError::Damaged { id, .. }) => faulty.push((slot, id_ballot(&id))),
                    Err(failed) => {
                        return Err(read_failed("a vote of a node does not read", failed));
                    }
                }
            }
            next = votes.next;
        }
        let mut image = NodeImage {
            meta,
            sealed,
            log,
            faulty,
            learned,
            vote_ahead: false,
            outrun,
        };
        image.raise_to_the_votes();
        self.restates = encode_meta(&image.meta, image.sealed.lost)? != journal.meta();
        self.open = Some((journal, image.meta.clone()));
        self.cleared = Slot(0);
        self.lost = image.sealed.lost;
        self.interim = image.sealed.interim;
        self.scrubbing.clean = true;
        Ok(Some(image))
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        let Some((journal, meta)) = &mut self.open else {
            return Err(refused("a node store", "it persists before a load"));
        };
        if self.restates {
            if let Err(failed) = restate(journal, meta, self.lost, self.interim).await {
                self.open = None;
                return Err(failed);
            }
            self.restates = false;
            self.interim &= self.lost.is_some();
        }
        let before = meta.clone();
        // A sealed state that is still in the metainfo moves to its entry in
        // this batch, unless the batch writes a newer one.
        let mut next = meta.clone();
        let moved = std::mem::take(&mut next.sealed);
        let mut folded = Folded {
            meta: next,
            sealed: (moved != JournalState::default()).then_some(&moved),
            votes: BTreeMap::new(),
            learned: BTreeMap::new(),
        };
        for write in writes {
            folded.apply(write);
        }
        let Folded {
            meta: next,
            sealed,
            votes,
            learned,
        } = folded;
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
        let keyed = votes.iter().map(|(slot, record)| (slot.0, record)).chain(
            learned
                .iter()
                .map(|(slot, record)| (learned_key(*slot), record)),
        );
        for (key, (ballot, command)) in keyed {
            let payload = postcard::to_allocvec(command)
                .map_err(|e| refused("a record of a node does not encode", e))?;
            batch.put(key, ballot.round, ballot_id(*ballot), payload);
        }
        // A state below the floor that a damaged entry held does not end the
        // damage: it goes beside it.
        let lost = self
            .lost
            .filter(|lost| next.learned_first < *lost || sealed.is_none());
        let interim = lost.is_some() && (self.interim || sealed.is_some());
        if self.interim && !interim {
            batch.clear(INTERIM..SEALED, next.hard.max_promised_ballot.round);
        }
        if let Some(sealed) = sealed {
            let payload = postcard::to_allocvec(&(next.first, next.learned_first, sealed))
                .map_err(|e| refused("the sealed state of a node does not encode", e))?;
            // No ballot chose it: its Paxos time is the promise of the batch,
            // which a load reads back from the id.
            let promise = next.hard.max_promised_ballot;
            let key = if lost.is_some() { INTERIM } else { SEALED };
            put_sealed(&mut batch, key, (next.learned_first, promise), payload);
        }
        // The floor of the journal, not the one of `before`: a load can raise
        // the acceptor's floor above it (`load_sealed`).
        let raised = next.first.0 > *journal.floor();
        if raised {
            batch.truncate_prefix(next.first.0);
        }
        // The metainfo witnesses every batch that writes (its high-water
        // mark): a last batch that no metainfo names reads as torn when its
        // hints are damaged, and a vote that `persist` returned for would be
        // lost in silence. Witnessed, a double fault of it is a refusal at
        // every load.
        let puts = !votes.is_empty() || !learned.is_empty() || sealed.is_some();
        if next != before || puts || raised || interim != self.interim {
            batch.set_meta(encode_meta(&next, lost)?);
        }
        if batch.is_empty() {
            return Ok(());
        }
        match commit(journal, batch, "a batch of a node did not commit").await {
            Ok(()) => {
                *meta = next;
                self.cleared = cleared;
                self.lost = lost;
                self.interim = interim;
                Ok(())
            }
            Err(failed) => {
                // The journal can be poisoned: the next load opens it again.
                self.open = None;
                Err(failed)
            }
        }
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        self.scrubbing.calls += 1;
        // No pass counts while a damaged record waits for its write, and the
        // journal can be idle for ever: the store then keeps the pace of a
        // member, and says at each beat that it is not whole.
        // So it does while it waits for the slots below a lost floor, also
        // when the entry that held it reads well again.
        let open = self.open.as_ref();
        let damaged = open.is_some_and(|(journal, _)| !damaged_keys(journal).is_empty());
        let waits = self.scrubbing.waits && (damaged || self.lost.is_some());
        let soon = soon && !waits;
        if !soon && !self.scrubbing.calls.is_multiple_of(SCRUB_EVERY) {
            let found = if waits {
                Scrubbed::Damage
            } else {
                Scrubbed::Part
            };
            return Ok(Scrub {
                read: false,
                found,
                stores: self.disk.stores(),
            });
        }
        // The merge that removes repaired damage keeps the pace of the scrub: a
        // move waits for both.
        let pace = if soon { SCRUB_EVERY } else { 1 };
        let Some((journal, meta)) = &mut self.open else {
            return Ok(Scrub {
                read: false,
                found: Scrubbed::Part,
                stores: self.disk.stores(),
            });
        };
        // The keys below the durable floors are dead before the scrub reads
        // the journal: a load never reads them, so their damage is none of
        // the store's (an idle store writes no batch that drops them).
        let floor = meta.learned_first;
        let mut cleared = Ok(());
        if self.restates {
            cleared = restate(journal, meta, self.lost, self.interim).await;
            self.restates = cleared.is_err();
            self.interim &= self.lost.is_some() || self.restates;
        }
        if let (Ok(()), Some(lost)) = (&cleared, self.lost) {
            match rebase(journal, meta, lost).await {
                Ok(true) => (self.lost, self.interim) = (None, false),
                Ok(false) => {}
                Err(failed) => cleared = Err(failed),
            }
        }
        // The interim state too, once a load took the entry at `SEALED`.
        let left = self.interim && self.lost.is_none();
        let drops = floor > self.cleared || meta.first.0 > *journal.floor() || left;
        if cleared.is_ok() && drops {
            let mut batch = Batch::new();
            batch.truncate_prefix(meta.first.0);
            batch.clear(
                learned_key(self.cleared)..learned_key(floor),
                meta.hard.max_promised_ballot.round,
            );
            if left {
                batch.clear(INTERIM..SEALED, meta.hard.max_promised_ballot.round);
            }
            // The metainfo witnesses the batch, as in `persist`.
            batch.set_meta(encode_meta(meta, self.lost)?);
            cleared = journal
                .commit(batch)
                .await
                .map_err(|failed| commit_failed("a clear of a node did not commit", failed));
            if cleared.is_ok() {
                self.cleared = floor;
                self.interim &= !left;
            }
        }
        // A merge removes the damage that the scrub cannot repair.
        let scrubbed = match cleared {
            Ok(()) => scrub(journal, SCRUB_BUDGET * pace).await,
            Err(failed) => Err(failed),
        };
        let scrubbed = match scrubbed {
            // A pass reports no damaged key twice, and it skips the hints
            // and the paddings of a batch with a damaged entry: so a pass
            // counts only when no call of it left damage behind, a key that
            // waits for its write, or a pair that waits for a merge. The
            // hints that a scrub leaves as they are belong to such damage,
            // so that count is only a guard. A full disk can refuse to write
            // a file header again: the file has one good copy until a later
            // pass writes the other one.
            Ok(found) => merge(journal, MERGE_BUDGET * pace).await.map(|()| {
                self.scrubbing.waits = !damaged_keys(journal).is_empty() || self.lost.is_some();
                let known = self.scrubbing.waits
                    || journal.holds_stale_damage()
                    || found.hints_unrepaired > 0
                    || found.headers_unrepaired > 0;
                let clean = self.scrubbing.clean && !known;
                self.scrubbing.clean = clean || found.pass_done;
                let found = match (known, clean && found.pass_done) {
                    (true, _) => Scrubbed::Damage,
                    (false, true) => Scrubbed::Pass,
                    (false, false) => Scrubbed::Part,
                };
                Scrub {
                    read: true,
                    found,
                    stores: self.disk.stores(),
                }
            }),
            Err(failed) => Err(failed),
        };
        if scrubbed.is_err() {
            // The journal can be poisoned: the next load opens it again.
            self.open = None;
        }
        scrubbed
    }
}

impl<P: LocalStorageProvider> LearnedStorage for NodeStore<P> {
    fn progress(&self) -> DiskProgress {
        self.provider.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.recent_bytes = bytes;
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        let Some((journal, _)) = &mut self.open else {
            return Err(refused("a node store", "it reads a record before a load"));
        };
        let records = recalled(journal, slots, max_bytes).await;
        if records.is_err() {
            // No later scrub reports a damaged record again. The next load does,
            // and the core learns the slot from a peer.
            self.open = None;
        }
        records
    }
}

/// What [`LearnedStorage::recall`] reads from `journal`.
///
/// The records of consecutive slots lie close together on the disk, so one read
/// takes many of them. With one read for each record, an answer of old records
/// takes seconds on a disk that is slow on each call: the reader no longer waits
/// for it then, and the next readers wait behind it.
async fn recalled<P: LocalStorageProvider>(
    journal: &mut Journal<P>,
    slots: &[Slot],
    max_bytes: u64,
) -> io::Result<Records> {
    let what = "an old learned record of a node does not read";
    let mut records = Records::new();
    let mut weight = 0;
    let mut left = slots;
    while let Some(run) = left.chunk_by(|slot, next| slot.0 + 1 == next.0).next() {
        let keys = learned_key(run[0])..=learned_key(run[run.len() - 1]);
        let read = journal
            .replay(keys, max_bytes.min(PART_BYTES))
            .await
            .map_err(|e| device_failed(what, &e, &e))?;
        let missing = |slot: Slot| {
            let key = learned_key(slot);
            read_failed(what, ReadError::Empty { key })
        };
        if read.entries.is_empty() {
            return Err(missing(run[0]));
        }
        left = &left[read.entries.len()..];
        let mut full = false;
        for (slot, (key, entry)) in run.iter().zip(read.entries) {
            if key != learned_key(*slot) {
                return Err(missing(*slot));
            }
            // A damaged record past `max_bytes` is an error too: the journal
            // reports it once. With both copies of a record lost, the store is
            // lost.
            let record = match entry {
                Ok(entry) => record_of(&entry)?,
                Err(error @ ReadError::Damaged { .. }) => return Err(files::failed(what, error)),
                Err(error) => return Err(read_failed(what, error)),
            };
            weight += record.1.weight();
            full |= !records.is_empty() && weight > max_bytes;
            if !full {
                records.insert(*slot, record);
            }
        }
        if full {
            break;
        }
    }
    Ok(records)
}

#[cfg(test)]
mod tests;
