//! The planted break of a stale accept: a node takes an accept below its
//! durable promise, writes the vote and answers it.
//!
//! The core refuses such an accept, so the break sits in two wrappers of
//! the node, outside the core. [`SharedStorage`] lets the network wrapper
//! write to the storage of the node, and follows the durable promise, the
//! floor and the ballot of each record. [`StaleAccepts`] holds back one
//! accept in [`HELD_BACK`] from the core, as a lost packet, and keeps the
//! last [`KEPT`] of them. It holds back one accept of a slot at most: a slot
//! whose accepts never reached the core would stop the journal for good, and
//! that is not the rule that this break plants. At each send of the node, a kept accept whose
//! ballot is now below the durable promise, at a slot that holds no record
//! at its ballot or above, is taken late: the wrapper writes its vote
//! through the storage (so the recorder sees a `Vote`), sends the answer
//! to the leader of the ballot (so the recorder sees a `VoteSent`), and
//! forgets it. The answer to an accept that a proxy leader fans out is
//! lost, so that the break stays in its own journal.
//! The work waits for a send because a receive must be cancel safe: the
//! loop of the node drops it when its clock fires, and a write cut there
//! would poison the storage.
//! The judge of votes must turn red at the write of the vote.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use futures::lock::Mutex as AsyncMutex;
use paros_consensus::contract::{AcceptorWrite, Party};
use paros_consensus::journal::command_fingerprint;
use paros_consensus::{Ballot, Message, NodeId, Slot, WriteOp};
use paros_journal::config::{Address, JournalConfig, Role};
use paros_journal::ports::{DiskProgress, LearnedStorage, Network, Records, Scrub, Storage};
use paros_journal::wire::Packet;

/// How many accepts [`StaleAccepts`] keeps: the oldest goes first.
pub const KEPT: usize = 64;

/// [`StaleAccepts`] holds back one accept in this many from the core.
pub const HELD_BACK: u64 = 2;

/// What the wrappers know of the disk of the node.
#[derive(Debug, Default)]
struct Durable {
    /// The durable promise.
    promise: Ballot,
    /// The acceptor's floor: the first slot whose vote the node keeps.
    first: Slot,
    /// The ballot of each vote.
    records: BTreeMap<Slot, Ballot>,
}

impl Durable {
    /// Follows one write that is durable now.
    fn apply(&mut self, write: &WriteOp) {
        match write {
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot)) => {
                self.promise = self.promise.max(*ballot);
            }
            WriteOp::Acceptor(AcceptorWrite::AppendAccepted { slot, ballot, .. }) => {
                self.records.insert(*slot, *ballot);
            }
            WriteOp::AcceptorFloor(first) => self.first = self.first.max(*first),
            _ => {}
        }
        self.records = self.records.split_off(&self.first);
    }
}

/// The storage of a node, shared with [`StaleAccepts`].
pub struct SharedStorage<S> {
    store: Arc<AsyncMutex<S>>,
    durable: Arc<Mutex<Durable>>,
    /// What the next load leaves in memory.
    recent_bytes: u64,
    /// What the disk of `store` moved.
    progress: DiskProgress,
}

impl<S> Clone for SharedStorage<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            durable: Arc::clone(&self.durable),
            recent_bytes: self.recent_bytes,
            progress: self.progress.clone(),
        }
    }
}

impl<S> SharedStorage<S> {
    /// Shares `store`.
    pub fn new(store: S) -> Self
    where
        S: LearnedStorage,
    {
        Self {
            progress: store.progress(),
            store: Arc::new(AsyncMutex::new(store)),
            durable: Arc::default(),
            recent_bytes: u64::MAX,
        }
    }

    fn durable(&self) -> std::sync::MutexGuard<'_, Durable> {
        self.durable.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<S, I> Storage for SharedStorage<S>
where
    S: LearnedStorage<Image = Option<I>>,
    I: paros_consensus::Storage,
{
    type Image = Option<I>;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<Option<I>> {
        let image = {
            let mut store = self.store.lock().await;
            store.keep_recent(self.recent_bytes);
            store.load().await?
        };
        let mut durable = Durable::default();
        if let Some(image) = &image {
            durable.promise = image.initial_state().0.max_promised_ballot;
            durable.first = image.first_slot();
            if let Some(last) = image.last_slot() {
                for slot in image.first_slot().0..=last.0 {
                    if let Some((at, _)) = image.accepted(Slot(slot)) {
                        durable.records.insert(Slot(slot), at);
                    }
                }
            }
            for (slot, at) in image.faulty_entries() {
                durable.records.insert(slot, at);
            }
        }
        *self.durable() = durable;
        Ok(image)
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        self.store.lock().await.persist(writes).await?;
        let mut durable = self.durable();
        for write in writes {
            durable.apply(write);
        }
        Ok(())
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        self.store.lock().await.scrub(soon).await
    }
}

impl<S, I> LearnedStorage for SharedStorage<S>
where
    S: LearnedStorage<Image = Option<I>>,
    I: paros_consensus::Storage,
{
    fn progress(&self) -> DiskProgress {
        self.progress.clone()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.recent_bytes = bytes;
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        self.store.lock().await.recall(slots, max_bytes).await
    }
}

/// The network of a node that takes each accept below its durable promise
/// and answers it: the planted break.
pub struct StaleAccepts<N, S> {
    /// The network of the node.
    inner: N,
    /// The storage of the node.
    storage: SharedStorage<S>,
    /// The node.
    me: NodeId,
    /// The journal, for the address of the proposer.
    config: JournalConfig,
    /// The last accepts held back from the core, at most [`KEPT`].
    kept: Mutex<Vec<Message>>,
    /// The slots of every accept held back.
    held_back: Mutex<BTreeSet<Slot>>,
    /// How many accepts reached the node.
    accepts: AtomicU64,
}

impl<N, S> StaleAccepts<N, S> {
    /// Breaks `inner`, the network of node `me` of `config` on `storage`.
    pub fn new(inner: N, storage: SharedStorage<S>, me: NodeId, config: &JournalConfig) -> Self {
        Self {
            inner,
            storage,
            me,
            config: config.clone(),
            kept: Mutex::default(),
            held_back: Mutex::default(),
            accepts: AtomicU64::new(0),
        }
    }
}

impl<N, S, I> StaleAccepts<N, S>
where
    N: Network,
    S: LearnedStorage<Image = Option<I>>,
    I: paros_consensus::Storage,
{
    /// Writes and answers `message` when it is an accept below the durable
    /// promise, above the floor, above the record of its slot, from a node
    /// of the journal. Returns whether the accept is spent: taken,
    /// or never to be taken.
    async fn take_stale(&self, message: &Message) -> io::Result<bool> {
        let Message::Accept {
            reply_to,
            ballot,
            slot,
            command,
            ..
        } = message
        else {
            return Ok(true);
        };
        // The answer goes back to the leader that asked for the vote. An
        // accept that a proxy leader fans out gets its vote written and its
        // answer lost: a proxy leader keeps the round of an old ballot open
        // and counts the answer, so the slot gets a second chosen value, a
        // fresh leader of this journal asserts, and the panic takes down a
        // process that runs the tasks of the other journals too. The judge
        // of votes turns red at the write.
        let to = match reply_to {
            Party::Node(proposer) => match self.config.address(Role::Node(*proposer)) {
                Some(address) => Some(address.clone()),
                None => return Ok(true),
            },
            Party::Proxy(_) => None,
            Party::Reader(_) => return Ok(true),
        };
        let (stale, spent) = {
            let durable = self.storage.durable();
            // A record at the ballot or above means the core took this
            // accept, or a later one: a write of it adds no vote.
            let spent = *slot < durable.first
                || durable.records.get(slot).is_some_and(|held| held >= ballot);
            (*ballot < durable.promise, spent)
        };
        if spent || !stale {
            return Ok(spent);
        }
        let write = WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
            slot: *slot,
            ballot: *ballot,
            value: command.clone(),
        });
        self.storage.clone().persist(&[write]).await?;
        let answer = Packet::Peer {
            from: self.me,
            message: Message::Accepted {
                from: self.me,
                ballot: *ballot,
                slot: *slot,
                vhash: command_fingerprint(command),
            },
        };
        // A lost answer is a lost packet: the core sees nothing of it.
        if let Some(to) = to {
            let _ = self.inner.send(&to, answer).await;
        }
        Ok(true)
    }
}

impl<N, S, I> Network for StaleAccepts<N, S>
where
    N: Network,
    S: LearnedStorage<Image = Option<I>>,
    I: paros_consensus::Storage,
{
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        let kept = std::mem::take(&mut *self.kept.lock().unwrap_or_else(PoisonError::into_inner));
        let mut left = Vec::with_capacity(kept.len());
        for message in kept {
            if !self.take_stale(&message).await? {
                left.push(message);
            }
        }
        {
            let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
            left.append(&mut kept);
            *kept = left;
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        loop {
            let packet = self.inner.receive().await?;
            if let Packet::Peer {
                message: message @ Message::Accept { slot, .. },
                ..
            }
            | Packet::FromProxy {
                message: message @ Message::Accept { slot, .. },
                ..
            } = &packet
                && (self.accepts.fetch_add(1, Ordering::Relaxed) + 1).is_multiple_of(HELD_BACK)
                && self
                    .held_back
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(*slot)
            {
                // Held back: the core never sees it, as a lost packet. A
                // cancel of the next receive keeps it.
                let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
                if kept.len() == KEPT {
                    kept.remove(0);
                }
                kept.push(message.clone());
                continue;
            }
            return Ok(packet);
        }
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}
