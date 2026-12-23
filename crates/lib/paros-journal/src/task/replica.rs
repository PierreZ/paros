//! The loop of a replica of the replica tier (Compartmentalized Paxos
//! §3.3): a `ReplicaNode` of paros-consensus, its store and its network.
//! It learns the chosen log from the `Commit`s of the leader or of a proxy
//! leader and from catch-up, keeps it on a store of its own, reports its
//! watermark to the leader, serves the `Read`s that reach it, and answers
//! the clients of its slots. It votes in no configuration and never leads.
//! No handle sends a read to a replica yet: a handle reads from the nodes.
//!
//! A replica whose store is lost starts again empty under the same index:
//! the program formats a new store with
//! [`JournalConfig::replica_config`], and the replica catches up from the
//! nodes of its pool. It holds no promise and no vote. The program says
//! that the store is lost before it formats the new one
//! ([`crate::shard::lose_replica`]), and the shard of the tier
//! ([`crate::shard::replicas`]) counts the replica as a copy only once it
//! holds again all that it reported: the acceptors dropped their votes on
//! those reports (D15 of `docs/design/paper-departures.md`).

use moonpool_buggify::hint;
use paros_consensus::membership::{ReaderId, ReplicaId};
use paros_consensus::{Message, ReplicaNode, WriteOp};

use crate::config::{AddressBook, JournalConfig, Role, replica_node_id};
use crate::ports::{Clock, Network, Storage};
use crate::race::{First, first};
use crate::task::counted::Counted;
use crate::task::reads::{Reads, Taken, page};
use crate::task::{TAKE_AT_ONCE, TaskError, next_beat_after, send_results};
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
///
/// # Panics
///
/// In a simulation, when the program formatted a new store for a replica
/// that reported and did not call [`crate::shard::lose_replica`].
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
    // A new store holds no record, not even a damaged one, and no floor.
    let empty = image.learned_last().is_none() && image.learned_first() == paros_consensus::Slot(0);
    drop(image);
    assert!(
        !crate::shard::replica_lost_unsaid(config, index, empty),
        "a program says that the store of a replica is lost before it formats a new one"
    );
    let mut replica = Replica {
        index,
        config,
        book: AddressBook::new(config),
        core,
        storage,
        network,
        reads: Reads::default(),
        ticks: 0,
        id,
    };
    replica.run(clock).await
}

/// A replica and what it holds for the readers.
struct Replica<'a, S, N> {
    /// Its index in the tier.
    index: usize,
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
    /// The id of this replica in the messages of the core
    /// ([`replica_node_id`]).
    id: paros_consensus::NodeId,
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
            // One page of an apply walk after each batch, as a node opens
            // one page of its recovery: packets that keep coming never
            // hold the walk back, and the replica beats between two pages.
            let more = self.drain().await?;
            if more {
                self.core.advance_recovery();
            }
            let wait = next_beat.saturating_sub(clock.now());
            if wait.is_zero() {
                self.beat().await?;
                next_beat = next_beat_after(next_beat, tick, clock.now());
                continue;
            }
            let woken = if more {
                first(self.network.receive(), std::future::ready(())).await
            } else {
                first(self.network.receive(), clock.sleep(wait)).await
            };
            match woken {
                First::Left(packet) => {
                    self.take(packet.map_err(TaskError::Network)?).await;
                    self.take_waiting().await?;
                }
                First::Right(()) if more => {}
                First::Right(()) => {
                    self.beat().await?;
                    next_beat = next_beat_after(next_beat, tick, clock.now());
                }
            }
        }
    }

    /// Takes the packets that already wait, up to [`TAKE_AT_ONCE`] with
    /// the packet that woke the replica, so that one persist covers them.
    /// A read needs no drain first: the core answers it through a batch,
    /// and `drain` sends that answer after the persist.
    async fn take_waiting(&mut self) -> Result<(), TaskError> {
        for _ in 1..TAKE_AT_ONCE {
            let First::Left(packet) = first(self.network.receive(), std::future::ready(())).await
            else {
                break;
            };
            let packet = packet.map_err(TaskError::Network)?;
            probe!(
                reachable,
                "paros-journal: a replica persists the packets that wait at once"
            );
            self.take(packet).await;
        }
        Ok(())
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
    async fn take(&mut self, packet: Packet) {
        match packet {
            Packet::Peer { message, .. } | Packet::FromProxy { message, .. } => {
                if let Some(config) = message.config() {
                    self.learn_members(config);
                }
                self.core.step(message);
            }
            Packet::Read {
                reply_to,
                message,
                pages,
            } => {
                let now = self.core_ticks();
                let held = self.config.tunables.held_calls;
                match self.reads.take(reply_to.clone(), message, pages, now, held) {
                    Taken::Step(message) => self.core.step(message),
                    Taken::Busy(pages) => {
                        for page in pages {
                            let packet = Packet::Answer {
                                id: page.ctx,
                                answer: ClientAnswer::Busy,
                            };
                            let _ = self.network.send(&reply_to, packet).await;
                        }
                    }
                    Taken::Drop => {}
                }
            }
            _ => {}
        }
    }

    /// Learns where the members of `config` are. A node that joined the
    /// journal under a new id is in no `JournalConfig`: the replica adds it
    /// to its pool, and takes its `Commit`s and its catch-up from now on
    /// (#1869 (pool refills)).
    fn learn_members(&mut self, config: &paros_consensus::membership::AcceptorConfig) {
        let joined = self.book.learn(config);
        if !joined.is_empty() {
            self.core.extend_pool(&joined);
        }
    }

    /// The batch `writes` is durable: the shard of the tier learns the
    /// report that it holds ([`crate::shard::replicas`]), before the report
    /// leaves.
    fn reported(&self, writes: &[WriteOp]) {
        for write in writes {
            if let WriteOp::Report(watermark) = write
                && crate::shard::replica_reported(self.config, self.index, *watermark)
            {
                probe!(
                    reachable,
                    "paros-journal: a lost replica holds again what it reported"
                );
            }
        }
    }

    /// Drains one batch of the core: persist, then send, answer the clients
    /// of its slots and the reads that it served. Returns whether the batch
    /// held anything: then the next page of an apply walk may open.
    async fn drain(&mut self) -> Result<bool, TaskError> {
        let ready = self.core.ready();
        if ready.is_empty() {
            ready.advance();
            return Ok(false);
        }
        let writes = ready.writes().to_vec();
        let messages = ready.messages().to_vec();
        let results = ready.results().to_vec();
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
            self.reported(&writes);
            hint!("paros-journal: a replica batch is durable, not sent").await;
        }
        // 2. Send.
        for (audience, message) in messages {
            self.send(&audience, message).await;
        }
        // 3. Answer the clients of its slots, and the reads it served.
        for batch in results {
            send_results(&self.network, self.config, batch).await;
        }
        for read in served {
            if let Some((reply_to, ask)) = self.reads.served(read) {
                let answer = page(&self.config.tunables, ask, |max, bytes| {
                    self.core.read_log(ask.from, max, bytes)
                });
                let packet = Packet::Answer { id: read.1, answer };
                let _ = self.network.send(&reply_to, packet).await;
            }
        }
        Ok(true)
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
                from: self.id,
                message,
            };
            let _ = self.network.send(address, packet).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::io;

    use paros_consensus::contract::MemStorage;
    use paros_consensus::journal::JournalId;
    use paros_consensus::membership::MatchmakerId;
    use paros_consensus::{NodeId, ReplicaNode, WriteOp};

    use super::Replica;
    use crate::config::{Address, AddressBook, JournalConfig, endpoint_of, replica_node_id};
    use crate::ports::{Network, Scrub, Storage};
    use crate::task::counted::Counted;
    use crate::task::reads::Reads;
    use crate::wire::Packet;

    /// A store that takes every batch and holds nothing.
    struct Taken;

    impl Storage for Taken {
        type Image = ();
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            std::future::ready(Ok(Scrub::UNCHECKED))
        }
    }

    /// A network that sends nothing and receives nothing.
    struct Idle;

    impl Network for Idle {
        fn send(&self, _to: &Address, _packet: Packet) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }
    }

    /// A configuration that names node 9, which joined the journal under a
    /// new id, teaches the replica where it is and adds it to its pool.
    #[test]
    fn a_replica_takes_a_node_that_joined_into_its_pool() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_replicas([Address::from("replica-0"), Address::from("replica-1")]);
        let storage = MemStorage::new(config.replica_config(0));
        let counted = Counted {
            image: &storage,
            proxy_count: 0,
            replica_count: 2,
        };
        let core = ReplicaNode::new(
            paros_consensus::membership::ReplicaId(0),
            &counted,
            config.core_limits(),
        );
        let mut replica = Replica {
            index: 0,
            config: &config,
            book: AddressBook::new(&config),
            core,
            storage: Taken,
            network: Idle,
            reads: Reads::default(),
            ticks: 0,
            id: replica_node_id(0),
        };
        assert!(!replica.core.config().pool().contains(&NodeId(9)));
        let members = [1, 2, 9].map(NodeId);
        let endpoints: BTreeMap<NodeId, _> = members
            .iter()
            .map(|n| (*n, endpoint_of(&Address(format!("node-{}", n.0)))))
            .collect();
        let moved = config
            .configuration(members.to_vec())
            .expect("three nodes carry two replicas")
            .with_endpoints(endpoints);
        replica.learn_members(&moved);
        assert!(replica.core.config().pool().contains(&NodeId(9)));
        assert_eq!(replica.book.get(NodeId(9)), Some(&Address::from("node-9")));
    }
}
