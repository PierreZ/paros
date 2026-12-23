//! The loop of a replica of the replica tier (Compartmentalized Paxos
//! §3.3): a `ReplicaNode` of paros-consensus, its store and its network.
//! It learns the chosen log from the `Commit`s of the leader or of a proxy
//! leader and from catch-up, keeps it on a store of its own, reports its
//! watermark to the leader, serves the reads of the handles, and answers
//! the clients of its slots. It votes in no configuration and never leads.
//!
//! A replica whose store is lost starts again empty under the same index:
//! the program formats a new store with
//! [`JournalConfig::replica_config`], and the replica catches up from the
//! other replicas and the nodes. It holds no promise and no vote, so a new
//! store breaks no rule of the protocol; its first report is its true
//! watermark.

use paros_consensus::membership::{ReaderId, ReplicaId};
use paros_consensus::{Message, ReplicaNode, WriteOp};

use crate::config::{AddressBook, JournalConfig, Role, replica_node_id};
use crate::ports::{Clock, Network, Storage};
use crate::race::{First, first};
use crate::task::counted::Counted;
use crate::task::reads::{Reads, page};
use crate::task::{TaskError, next_beat_after, send_results};
use crate::wire::{ClientAnswer, Packet};

/// Runs replica `index` of the journal ([`JournalConfig::replicas`]) on
/// `storage` until its network or its storage fails.
///
/// The storage holds the configuration of [`JournalConfig::replica_config`]
/// from its creation; a blank storage is refused
/// ([`TaskError::Blank`] with the id of the replica): the program formats
/// it, and the replica starts empty.
///
/// # Errors
///
/// The storage or the network failed, the storage is blank or holds another
/// task, or the journal has no replica `index`.
pub async fn run_replica<S, I, N, C>(
    config: &JournalConfig,
    index: usize,
    mut storage: S,
    network: N,
    clock: C,
) -> Result<(), TaskError>
where
    S: Storage<Image = Option<I>, Write = WriteOp>,
    I: paros_consensus::Storage,
    N: Network,
    C: Clock,
{
    let Some(rank) = u64::try_from(index)
        .ok()
        .filter(|_| index < config.replicas.len())
        .map(ReplicaId)
    else {
        return Err(TaskError::NotInJournal(Role::Replica(index)));
    };
    config.tunables.assert_valid();
    let id = replica_node_id(index);
    let Some(image) = storage.load().await.map_err(TaskError::Storage)? else {
        return Err(TaskError::Blank(id));
    };
    let (holds, of) = {
        let mark = image.initial_state().1;
        (mark.id, mark.journal)
    };
    if holds != id || of != config.journal {
        return Err(TaskError::NotItsStorage {
            id,
            journal: config.journal,
            holds,
            of,
        });
    }
    // The format marker records no count: the core boots with the counts
    // of the journal now.
    let counted = Counted {
        image: &image,
        proxy_count: config.proxy_leaders.len(),
        replica_count: config.replicas.len(),
    };
    let core = ReplicaNode::new(rank, &counted, config.core_limits());
    drop(image);
    let mut replica = Replica {
        config,
        book: AddressBook::new(config),
        core,
        storage,
        network,
        reads: Reads::default(),
        ticks: 0,
    };
    replica.run(clock).await
}

/// A replica and what it holds for the readers.
struct Replica<'a, S, N> {
    config: &'a JournalConfig,
    /// Where each node and each replica is.
    book: AddressBook,
    core: ReplicaNode,
    storage: S,
    network: N,
    /// The readers that sent a `PreRead` or a `Read`, and the reads that
    /// the core holds.
    reads: Reads,
    /// The beats since the task started.
    ticks: u64,
}

impl<S, N> Replica<'_, S, N>
where
    S: Storage<Write = WriteOp>,
    N: Network,
{
    /// The loop: drain the core, then a beat when one is due, or the next
    /// packet.
    async fn run(&mut self, clock: impl Clock) -> Result<(), TaskError> {
        let tick = self.config.tunables.tick;
        let mut next_beat = clock.now() + tick;
        loop {
            let more = self.drain().await?;
            let wait = next_beat.saturating_sub(clock.now());
            if wait.is_zero() {
                self.beat().await?;
                next_beat = next_beat_after(next_beat, tick, clock.now());
                continue;
            }
            // A long apply walk runs over many pages: between two of them
            // the replica takes the packets that already wait.
            let woken = if more {
                first(self.network.receive(), std::future::ready(())).await
            } else {
                first(self.network.receive(), clock.sleep(wait)).await
            };
            match woken {
                First::Left(packet) => self.take(packet.map_err(TaskError::Network)?),
                First::Right(()) if more => self.core.advance_recovery(),
                First::Right(()) => {
                    self.beat().await?;
                    next_beat = next_beat_after(next_beat, tick, clock.now());
                }
            }
        }
    }

    /// One beat: a tick of the core, the end of the reads that waited one
    /// read window, and a check of a part of the store.
    async fn beat(&mut self) -> Result<(), TaskError> {
        self.core.tick();
        self.ticks = self.ticks.saturating_add(1);
        let window = self
            .config
            .tunables
            .pending_ticks
            .max(paros_consensus::contract::limits::READ_TTL_TICKS);
        self.reads.expire(self.core_ticks(), window);
        self.storage
            .scrub(false)
            .await
            .map_err(TaskError::Storage)?;
        Ok(())
    }

    /// The beats of this replica, the clock of the reads.
    fn core_ticks(&self) -> u64 {
        self.ticks
    }

    /// Steps one packet into the replica: a message of the core from a
    /// node, a proxy leader or another replica, or a read of a handle.
    /// Anything else is not for a replica: a correct peer does not send it
    /// here.
    fn take(&mut self, packet: Packet) {
        match packet {
            Packet::Peer { message, .. } | Packet::FromProxy { message, .. } => {
                if let Some(config) = message.config() {
                    self.book.learn(config);
                }
                self.core.step(message);
            }
            Packet::Read {
                reply_to,
                message,
                pages,
            } => {
                let now = self.core_ticks();
                if let Some(message) = self.reads.take(reply_to, message, pages, now) {
                    self.core.step(message);
                }
            }
            _ => {}
        }
    }

    /// Drains one batch of the core: persist, then send, answer the clients
    /// of its slots and the reads that it served. Returns whether a page of
    /// an apply walk waits.
    async fn drain(&mut self) -> Result<bool, TaskError> {
        let ready = self.core.ready();
        if ready.is_empty() {
            ready.advance();
            return Ok(false);
        }
        let writes = ready.writes().to_vec();
        let messages = ready.messages().to_vec();
        let results = ready.results().to_vec();
        let applied = !ready.committed().is_empty();
        let served: Vec<(ReaderId, u64)> = ready
            .read_states()
            .iter()
            .map(|read| (read.reader, read.ctx))
            .collect();
        ready.advance();
        // 1. Persist. From here the batch survives a crash.
        if !writes.is_empty() {
            self.storage
                .persist(&writes)
                .await
                .map_err(TaskError::Storage)?;
        }
        // 2. Send.
        for (audience, message) in messages {
            self.send(&audience, message).await;
        }
        // 3. Answer the clients of its slots, and the reads it served.
        if !results.is_empty() {
            probe!(reachable, "paros-journal: a replica answers a write");
        }
        for batch in results {
            send_results(&self.network, self.config, batch).await;
        }
        for read in served {
            if let Some((reply_to, ask)) = self.reads.served(read) {
                let answer = page(&self.config.tunables, ask, |max, bytes| {
                    self.core.read_log(ask.from, max, bytes)
                });
                if matches!(answer, ClientAnswer::Records { .. }) {
                    probe!(reachable, "paros-journal: a replica serves a read");
                }
                let packet = Packet::Answer { id: read.1, answer };
                let _ = self.network.send(&reply_to, packet).await;
            }
        }
        Ok(applied)
    }

    /// Sends `message` of the core to `audience`: a reader at the address
    /// that it last sent from, and a node or a replica by its id. A replica
    /// sends to no other audience.
    async fn send(&self, audience: &paros_consensus::contract::Audience, message: Message) {
        let address = match audience.reader() {
            Some(reader) => self.reads.address(reader),
            None => match audience {
                paros_consensus::contract::Audience::Node(to) => self.book.get(*to),
                _ => None,
            },
        };
        if let Some(address) = address {
            let packet = Packet::Peer {
                from: replica_node_id_of(&self.core),
                message,
            };
            let _ = self.network.send(address, packet).await;
        }
    }
}

/// The id of `core` in the messages of the core.
fn replica_node_id_of(core: &ReplicaNode) -> paros_consensus::NodeId {
    core.config().id
}
