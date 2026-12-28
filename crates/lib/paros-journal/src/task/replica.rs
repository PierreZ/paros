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
use paros_consensus::contract::limits::READ_TTL_TICKS;
use paros_consensus::links::{Links, Moving};
use paros_consensus::membership::{ReaderId, ReplicaId};
use paros_consensus::{Message, ReplicaNode, WriteOp};

use crate::config::{Address, AddressBook, JournalConfig, Role, replica_node_id};
use crate::ports::{Clock, LearnedStorage, Network, Records, ReplicaImage};
use crate::race::{First, first};
use crate::task::counted::Counted;
use crate::task::pages::Pages;
use crate::task::reads::{Reads, Taken, page, page_in_memory};
use crate::task::relaxed::Relaxed;
use crate::task::rests::Rests;
use crate::task::underway::{self, Underway};
use crate::task::{TAKE_AT_ONCE, TaskError, next_beat_after, send_alive, send_results};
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
    S: LearnedStorage<Image = Option<I>>,
    I: ReplicaImage,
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
    storage.keep_recent(config.core_limits().window_bytes);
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
    let core = boot(config, rank, &image);
    let new = image.is_new();
    drop(image);
    assert!(
        !crate::shard::replica_lost_unsaid(config, index, new),
        "a program says that the store of a replica is lost before it formats a new one"
    );
    let mut replica = Replica {
        index,
        config,
        book: AddressBook::new(config),
        core,
        storage,
        relaxed: Relaxed::default(),
        network,
        reads: Reads::default(),
        ticks: 0,
        links: Links::default(),
        pages: Pages::default(),
        underway: Underway::default(),
        rests: Rests::default(),
        id,
    };
    replica.run(clock).await
}

/// The core of replica `rank` of the journal, from what its store holds.
///
/// The format marker records no count, so the core boots with the counts of the
/// journal now. The caller can give a configuration that is newer than the
/// store: its new nodes are in the book already, so no message of them admits
/// them to the pool ([`Replica::learn_members`]), and the replica would refuse
/// such a node when it leads.
fn boot<I: paros_consensus::Storage>(
    config: &JournalConfig,
    rank: ReplicaId,
    image: &I,
) -> ReplicaNode {
    let counted = Counted {
        image,
        proxy_count: config.proxy_leaders.len(),
        replica_count: config.replicas.len(),
    };
    let mut core = ReplicaNode::new(rank, &counted, config.core_limits());
    let nodes: Vec<_> = config.nodes.keys().copied().collect();
    core.extend_pool(&nodes);
    core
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
    /// The learned slots that wait for the next sync.
    relaxed: Relaxed,
    network: N,
    /// The readers that sent a `PreRead` or a `Read`, and the reads that wait,
    /// for the core or for the disk.
    reads: Reads,
    /// The beats that counted since the task started.
    ticks: u64,
    /// The links that carry the slots that the replica waits for.
    links: Links<Address>,
    /// The pages of the chosen log on their way to each peer.
    pages: Pages,
    /// The word to the readers while those slots move.
    underway: Underway,
    /// The rests of the scrub.
    rests: Rests,
    /// The id of this replica in the messages of the core
    /// ([`replica_node_id`]).
    id: paros_consensus::NodeId,
}

impl<S, N> Replica<'_, S, N>
where
    S: LearnedStorage,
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
            let mut more = self.drain(&clock).await?;
            if more {
                self.core.advance_recovery();
            }
            more |= self.recall().await?;
            more |= self.answer_from_disk().await?;
            let wait = next_beat.saturating_sub(clock.now());
            if wait.is_zero() {
                self.beat(&clock).await?;
                next_beat = next_beat_after(next_beat, tick, clock.now());
                // The packets that wait go before the next beat, also when each
                // page takes longer than a beat.
                self.take_waiting().await?;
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
                    self.beat(&clock).await?;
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

    /// Whether the clocks of the replica go on by this beat: they stand while
    /// the slots that it waits for still move, from the nodes and the proxy
    /// leaders ([`paros_consensus::links`]).
    fn tick_counts(&mut self) -> bool {
        let proxies = (0..self.config.proxy_leaders.len())
            .filter_map(|index| self.config.place(Role::ProxyLeader(index)))
            .map(|place| place.address);
        let nodes = self.book.nodes().values().cloned();
        let moving: Vec<(Address, Moving)> = nodes
            .chain(proxies)
            .filter_map(|address| Some((address.clone(), self.network.moving(&address)?)))
            .collect();
        let pace = self.links.pace(moving, READ_TTL_TICKS);
        pace.counts()
    }

    /// One beat: a tick of the core, the end of the reads that waited one
    /// read window, and a check of a part of the store.
    async fn beat(&mut self, clock: &impl Clock) -> Result<(), TaskError> {
        if self.tick_counts() {
            self.core.tick();
            self.ticks = self.ticks.saturating_add(1);
        } else if self.underway.is_due(clock.now(), &self.config.tunables) {
            let held: Vec<_> = self.reads.waiting().collect();
            underway::tell(&self.network, held).await;
        }
        let window = self.config.tunables.pending_ticks.max(READ_TTL_TICKS);
        self.reads.expire(self.core_ticks(), window);
        let wait = self.config.tunables.learned_wait;
        let waited = self.relaxed.beat(clock.now(), wait);
        self.persist(&waited).await?;
        self.scrub(clock).await
    }

    /// Checks a part of the store ([`Storage::scrub`]), with the rests of a
    /// member of the journal
    /// ([`Tunables::scrub_rest`](crate::config::Tunables::scrub_rest),
    /// [`Tunables::scrub_pass_rest`](crate::config::Tunables::scrub_pass_rest)):
    /// the nodes and the replicas of many journals share one disk.
    async fn scrub(&mut self, clock: &impl Clock) -> Result<(), TaskError> {
        let start = clock.now();
        if self.rests.scrub_rest_at(start) {
            probe!(reachable, "paros-journal: a replica rests from its scrub");
            return Ok(());
        }
        if self.rests.pass_rest_at(start) {
            probe!(
                reachable,
                "paros-journal: a replica rests after a whole scrub"
            );
            return Ok(());
        }
        let scrub = self.storage.scrub(false).await;
        let scrub = scrub.map_err(TaskError::Storage)?;
        let tunables = &self.config.tunables;
        self.rests.end((start, clock.now()), scrub, tunables);
        Ok(())
    }

    /// Writes `writes` as one batch. Whether there was something to write.
    async fn persist(&mut self, writes: &[WriteOp]) -> Result<bool, TaskError> {
        if writes.is_empty() {
            return Ok(false);
        }
        let durable = self.storage.persist(writes).await;
        durable.map_err(TaskError::Storage)?;
        Ok(true)
    }

    /// Reads from the disk the old learned records that the core waits for, a
    /// bounded part of them, and steps them in. Whether it waited for some.
    async fn recall(&mut self) -> Result<bool, TaskError> {
        let slots = self.core.recalls();
        if slots.is_empty() {
            return Ok(false);
        }
        let budget = self.config.core_limits().page_bytes;
        let records = self.storage.recall(&slots, budget).await;
        probe!(
            reachable,
            "paros-journal: a replica reads old records from its disk"
        );
        self.core.recalled(records.map_err(TaskError::Storage)?);
        Ok(true)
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
            Packet::AskFeedback { reply_to, ask } => {
                let role = Role::Replica(self.index);
                if let Some(place) = self.config.place(role) {
                    send_alive(&self.network, &reply_to, ask, (role, place.generation)).await;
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

    /// Reads one page from the disk for the readers that wait for it, and answers
    /// them: as on a node, the packets that wait go before the next page. Returns
    /// whether another page waits.
    async fn answer_from_disk(&mut self) -> Result<bool, TaskError> {
        let Some(due) = self.reads.next_page() else {
            return Ok(false);
        };
        let core = &self.core;
        let from_core = |old: &Records, max, bytes| core.read_log_with(old, due.from, max, bytes);
        let page = page(&self.config.tunables, &due, &mut self.storage, from_core).await;
        let answer = page.map_err(TaskError::Storage)?;
        for (reply_to, id) in due.to {
            let answer = answer.clone();
            let packet = Packet::Answer { id, answer };
            let _ = self.network.send(&reply_to, packet).await;
        }
        Ok(self.reads.has_page())
    }

    /// Drains one batch of the core: persist, then send, then answer the
    /// clients of its slots and the reads that it served. Returns whether the
    /// batch held anything: then the next page of an apply walk may open.
    async fn drain(&mut self, clock: &impl Clock) -> Result<bool, TaskError> {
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
        // 1. Persist. From here the batch survives a crash.
        //    Learned slots alone wait for the next sync ([`Relaxed`]).
        if !writes.is_empty() {
            let writes = self.relaxed.join(writes, clock.now());
            if self.persist(&writes).await? {
                self.reported(&writes);
                hint!("paros-journal: a replica batch is durable, not sent").await;
            } else {
                hint!("paros-journal: the learned slots of a replica wait for a sync").await;
            }
        }
        // The core kept the batch. It lets go of old records here, which its
        // report on disk must cover.
        self.core.ready().advance();
        // 2. Send.
        for (audience, message) in messages {
            self.send(&audience, message).await;
        }
        // 3. Answer the clients of its slots, and the reads it served. A page
        //    that is not in memory waits for [`Self::answer_from_disk`].
        for batch in results {
            send_results(&self.network, self.config, batch).await;
        }
        for read in served {
            let (core, tunables) = (&self.core, &self.config.tunables);
            let in_memory = |from, max| {
                page_in_memory(tunables, (from, max), |old, max, bytes| {
                    core.read_log_with(old, from, max, bytes)
                })
            };
            if let Some((reply_to, answer)) = self.reads.serve(read, in_memory) {
                let packet = Packet::Answer { id: read.1, answer };
                let _ = self.network.send(&reply_to, packet).await;
            }
        }
        Ok(true)
    }

    /// Sends `message` of the core to `audience`: a reader at the address
    /// that it last sent from, and a node or a replica by its id. A replica
    /// sends to no other audience.
    async fn send(&mut self, audience: &paros_consensus::contract::Audience, message: Message) {
        let address = match audience.reader() {
            Some(reader) => self.reads.address(reader),
            None => match audience {
                paros_consensus::contract::Audience::Node(to) => self.book.get(*to),
                _ => None,
            },
        };
        if let Some(address) = address {
            let moving = self.network.moving(address);
            if !self.pages.goes(address, &message, moving) {
                return;
            }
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
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::io;
    use std::pin::pin;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use paros_consensus::contract::message::ReadAt;
    use paros_consensus::contract::{MemStorage, Party};
    use paros_consensus::journal::{
        Command, Control, Entry, JournalId, LeaderUuid, Op, Request, Seq,
    };
    use paros_consensus::membership::{MatchmakerId, ReaderId, ReplicaId};
    use paros_consensus::{Ballot, Message, NodeId, Slot, Storage as _, Value, WriteOp};

    use super::{Replica, boot};
    use crate::config::{Address, AddressBook, JournalConfig, Role, endpoint_of, replica_node_id};
    use crate::ports::{Clock, LearnedStorage, Network, Records, Scrub, Scrubbed, Storage};
    use crate::task::reads::Reads;
    use crate::task::relaxed::Relaxed;
    use crate::task::rests::Rests;
    use crate::wire::{ClientAnswer, Feedback, Packet, PageAsk};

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

    impl LearnedStorage for Taken {
        fn keep_recent(&mut self, _bytes: u64) {}

        fn recall(
            &mut self,
            _slots: &[Slot],
            _max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            std::future::ready(Err(io::Error::other("this test reads no old record")))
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

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// A journal whose nodes are `nodes`: the first three are its members.
    fn journal<const N: usize>(nodes: [u64; N]) -> JournalConfig {
        let nodes = nodes.map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let mut config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_replicas([Address::from("replica-0"), Address::from("replica-1")]);
        config.members.truncate(3);
        config
    }

    /// Replica 0 of `config`, which starts from `image`.
    fn booted<'a, S, N>(
        config: &'a JournalConfig,
        image: &MemStorage,
        (storage, network): (S, N),
    ) -> Replica<'a, S, N> {
        Replica {
            index: 0,
            config,
            book: AddressBook::new(config),
            core: boot(config, ReplicaId(0), image),
            storage,
            relaxed: Relaxed::default(),
            network,
            reads: Reads::default(),
            ticks: 0,
            links: super::Links::default(),
            pages: super::Pages::default(),
            underway: super::Underway::default(),
            rests: Rests::default(),
            id: replica_node_id(0),
        }
    }

    /// The replica starts again from its store with a configuration that names
    /// node 9, which joined the journal after the store was formatted.
    #[test]
    fn a_replica_starts_with_the_nodes_of_a_newer_configuration() {
        let storage = MemStorage::new(journal([1, 2, 3]).replica_config(0));
        let core = boot(&journal([1, 2, 3, 9]), ReplicaId(0), &storage);
        assert!(core.config().pool().contains(&NodeId(9)));
    }

    /// A configuration that names node 9, which joined the journal under a
    /// new id, teaches the replica where it is and adds it to its pool.
    #[test]
    fn a_replica_takes_a_node_that_joined_into_its_pool() {
        let config = journal([1, 2, 3]);
        let storage = MemStorage::new(config.replica_config(0));
        let mut replica = booted(&config, &storage, (Taken, Idle));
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

    /// A disk that outlives the task: what a crash leaves.
    #[derive(Clone)]
    struct Disk(Rc<RefCell<MemStorage>>);

    impl Storage for Disk {
        type Image = ();
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn persist(&mut self, writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            self.0.borrow_mut().apply(writes);
            std::future::ready(Ok(()))
        }

        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            std::future::ready(Ok(Scrub::UNCHECKED))
        }
    }

    impl LearnedStorage for Disk {
        fn keep_recent(&mut self, bytes: u64) {
            self.0.borrow_mut().keep_recent(bytes);
        }

        fn recall(
            &mut self,
            slots: &[Slot],
            _max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            let disk = self.0.borrow();
            let read = slots.iter().map(|slot| Some((*slot, disk.learned(*slot)?)));
            let read: Option<Records> = read.collect();
            std::future::ready(read.ok_or_else(|| io::Error::other("a damaged record")))
        }
    }

    /// A network that keeps each watermark that leaves, with the first slot
    /// that the disk lacks at that time.
    struct Reports {
        disk: Disk,
        sent: RefCell<Vec<(Slot, Slot)>>,
    }

    impl Network for &Reports {
        fn send(&self, _to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            if let Packet::Peer {
                message: Message::ChosenWatermark { watermark, .. },
                ..
            } = packet
            {
                let held = first_missing(&self.disk);
                self.sent.borrow_mut().push((watermark, held));
            }
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    fn first_missing(disk: &Disk) -> Slot {
        let disk = disk.0.borrow();
        (0..64)
            .map(Slot)
            .find(|slot| disk.learned(*slot).is_none())
            .expect("a disk ends")
    }

    /// A clock that shows one time.
    struct Stopped(Duration);

    const START: Duration = Duration::from_secs(5);

    impl Clock for Stopped {
        fn now(&self) -> Duration {
            self.0
        }

        fn sleep(&self, _duration: Duration) -> impl Future<Output = ()> {
            std::future::pending()
        }
    }

    /// Runs `work`, which waits for nothing, to its end.
    fn ended<T>(work: impl Future<Output = T>) -> T {
        match pin!(work).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("a replica waits for nothing here"),
        }
    }

    const BALLOT: Ballot = Ballot {
        round: 1,
        node: NodeId(1),
        step: 0,
    };

    fn commit(slot: u64) -> Message {
        Message::Commit {
            from: Party::Node(NodeId(1)),
            ballot: BALLOT,
            slot: Slot(slot),
            command: Command::Noop,
        }
    }

    fn heartbeat(commit: u64, beat: u64) -> Message {
        Message::Heartbeat {
            from: NodeId(1),
            ballot: BALLOT,
            commit: Some(Slot(commit)),
            config: None,
            fence: None,
            gc_floor: None,
            floor: Slot(0),
            beat,
        }
    }

    /// A crash between a learn and the next sync takes the learned slots. No
    /// report named them, so no other copy left for them, and the replica
    /// learns them again. The report that names them leaves after their sync.
    #[test]
    fn a_crash_takes_only_learned_slots_that_no_report_named() {
        let config = journal([1, 2, 3]);
        let disk = Disk(Rc::new(RefCell::new(MemStorage::new(
            config.replica_config(0),
        ))));
        let network = Reports {
            disk: disk.clone(),
            sent: RefCell::default(),
        };
        let image = disk.0.borrow().clone();
        let mut replica = booted(&config, &image, (disk.clone(), &network));
        for slot in 0..2 {
            replica.core.step(commit(slot));
            assert!(ended(replica.drain(&Stopped(START))).is_ok());
        }
        assert_eq!(replica.core.chosen_commands().count(), 2);
        assert_eq!(first_missing(&disk), Slot(0), "the learned slots wait");

        // The crash.
        drop(replica);
        let image = disk.0.borrow().clone();
        let mut replica = booted(&config, &image, (disk.clone(), &network));
        assert_eq!(replica.core.chosen_commands().count(), 0, "both are lost");
        assert!(network.sent.borrow().is_empty(), "no report named them");

        for slot in 0..2 {
            replica.core.step(commit(slot));
            assert!(ended(replica.drain(&Stopped(START))).is_ok());
        }
        replica.core.step(heartbeat(1, 1));
        assert!(ended(replica.drain(&Stopped(START))).is_ok());
        assert_eq!(*network.sent.borrow(), [(Slot(2), Slot(2))]);

        // A quiet journal: the slot of the last commit waits for no vote.
        replica.core.step(commit(2));
        assert!(ended(replica.drain(&Stopped(START))).is_ok());
        assert_eq!(first_missing(&disk), Slot(2));
        let wait = config.tunables.learned_wait;
        assert!(ended(replica.beat(&Stopped(START + wait / 2))).is_ok());
        assert_eq!(first_missing(&disk), Slot(2));
        assert!(ended(replica.beat(&Stopped(START + wait))).is_ok());
        assert_eq!(first_missing(&disk), Slot(3));
    }

    /// A network that keeps every packet that leaves.
    struct Sent(RefCell<Vec<Packet>>);

    impl Network for &Sent {
        fn send(&self, _to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.0.borrow_mut().push(packet);
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// The command of `slot`: a leader takes the journal, then each slot writes
    /// one record.
    fn command(slot: u64) -> Command {
        let leader = LeaderUuid(7);
        Command::single(Request::anonymous(match slot.checked_sub(1) {
            None => Op::Control(Control::SetLeader {
                new: Some(leader),
                old: None,
            }),
            Some(seq) => Op::Write(Entry {
                leader,
                seq: Seq(seq),
                records: vec![Value::from(seq.to_be_bytes().to_vec())],
            }),
        }))
    }

    /// A replica with no room in memory serves a reader and a peer that is
    /// behind from its disk.
    #[test]
    fn a_replica_serves_old_records_from_its_disk() {
        let mut config = journal([1, 2, 3]);
        config.limits.window_bytes = 0;
        let disk = Disk(Rc::new(RefCell::new(MemStorage::new(
            config.replica_config(0),
        ))));
        let network = Sent(RefCell::default());
        let image = disk.0.borrow().clone();
        let mut replica = booted(&config, &image, (disk.clone(), &network));
        for slot in 0..4 {
            replica.core.step(Message::Commit {
                from: Party::Node(NodeId(1)),
                ballot: BALLOT,
                slot: Slot(slot),
                command: command(slot),
            });
        }
        replica.core.step(heartbeat(3, 1));
        let settle = |replica: &mut Replica<'_, Disk, &Sent>| {
            while ended(replica.drain(&Stopped(START))).expect("the disk works")
                || ended(replica.recall()).expect("the disk works")
                || ended(replica.answer_from_disk()).expect("the disk works")
            {}
        };
        settle(&mut replica);
        assert_eq!(replica.core.replica().window(), Slot(4), "all is on disk");

        network.0.borrow_mut().clear();
        let ask = PageAsk {
            ctx: 9,
            from: Seq(1),
            max: 2,
        };
        ended(replica.take(Packet::Read {
            reply_to: Address::from("handle"),
            message: Message::Read {
                reply_to: ReaderId(5),
                ctxs: vec![9],
                at: ReadAt::AtLeast(None),
            },
            pages: vec![ask],
        }));
        settle(&mut replica);
        let sent = network.0.borrow_mut().drain(..).collect::<Vec<_>>();
        let page = sent.iter().find_map(|packet| match packet {
            Packet::Answer {
                id: 9,
                answer: ClientAnswer::Records { from, records, .. },
            } => Some((*from, records.clone())),
            _ => None,
        });
        let record = |seq: u64| Value::from(seq.to_be_bytes().to_vec());
        assert_eq!(page, Some((Seq(1), vec![record(1), record(2)])));

        replica.core.step(Message::CatchUpRequest {
            from: NodeId(2),
            from_slot: Slot(0),
            table_from: None,
        });
        settle(&mut replica);
        let sent = network.0.borrow();
        let served = sent.iter().find_map(|packet| match packet {
            Packet::Peer {
                message: Message::CatchUpResponse { entries, .. },
                ..
            } => Some(entries.iter().map(|(slot, ..)| *slot).collect::<Vec<_>>()),
            _ => None,
        });
        assert_eq!(served, Some((0..4).map(Slot).collect()));
    }

    /// The controller counts a replica that answers none of its asks as silent.
    #[test]
    fn a_replica_answers_a_controller() {
        let config = journal([1, 2, 3]);
        let image = MemStorage::new(config.replica_config(0));
        let disk = Disk(Rc::new(RefCell::new(image.clone())));
        let network = Sent(RefCell::default());
        let mut replica = booted(&config, &image, (disk, &network));
        ended(replica.take(Packet::AskFeedback {
            reply_to: Address::from("controller"),
            ask: 7,
        }));
        let answer = Packet::Feedback {
            ask: 7,
            feedback: Feedback::Alive {
                role: Role::Replica(0),
                generation: 1,
            },
        };
        assert_eq!(network.0.take(), [answer]);
    }

    /// A time that each scrub of [`Whole`] moves by 10 ms.
    struct Time<'a>(&'a Cell<Duration>);

    impl Clock for Time<'_> {
        fn now(&self) -> Duration {
            self.0.get()
        }

        fn sleep(&self, _duration: Duration) -> impl Future<Output = ()> {
            std::future::pending()
        }
    }

    /// A store whose every scrub takes 10 ms and ends a pass with no damage.
    struct Whole<'a> {
        now: &'a Cell<Duration>,
        scrubs: &'a Cell<usize>,
        stores: u32,
    }

    impl Storage for Whole<'_> {
        type Image = ();
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            self.now.set(self.now.get() + Duration::from_millis(10));
            self.scrubs.set(self.scrubs.get() + 1);
            let found = Scrubbed::Pass;
            std::future::ready(Ok(Scrub {
                read: true,
                found,
                stores: self.stores,
            }))
        }
    }

    impl LearnedStorage for Whole<'_> {
        fn keep_recent(&mut self, _bytes: u64) {}

        fn recall(
            &mut self,
            _slots: &[Slot],
            _max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            std::future::ready(Err(io::Error::other("this test reads no old record")))
        }
    }

    /// A disk whose every read of old records takes a second.
    struct Slow<'a> {
        disk: Disk,
        now: &'a Cell<Duration>,
    }

    impl Storage for Slow<'_> {
        type Image = ();
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<()>> {
            self.disk.load()
        }

        fn persist(&mut self, writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            self.disk.persist(writes)
        }

        fn scrub(&mut self, soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            self.disk.scrub(soon)
        }
    }

    impl LearnedStorage for Slow<'_> {
        fn keep_recent(&mut self, bytes: u64) {
            self.disk.keep_recent(bytes);
        }

        fn recall(
            &mut self,
            slots: &[Slot],
            max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            self.now.set(self.now.get() + Duration::from_secs(1));
            self.disk.recall(slots, max_bytes)
        }
    }

    /// A network that gives `asks` at once, and `late` after the first page of
    /// a reader left. It keeps every packet that leaves.
    struct Inbox {
        asks: RefCell<Vec<Packet>>,
        late: RefCell<Option<Packet>>,
        sent: RefCell<Vec<Packet>>,
    }

    impl Network for &Inbox {
        fn send(&self, _to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.sent.borrow_mut().push(packet);
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            let ask = self.asks.borrow_mut().pop();
            let answered = self.sent.borrow().iter().any(is_page);
            match ask.or_else(|| self.late.borrow_mut().take_if(|_| answered)) {
                Some(packet) => Ok(packet),
                None => std::future::pending().await,
            }
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    fn is_page(packet: &Packet) -> bool {
        matches!(
            packet,
            Packet::Answer {
                answer: ClientAnswer::Records { .. },
                ..
            }
        )
    }

    /// Each page of a reader takes longer than a beat here: a packet that waits
    /// still goes before the next page.
    #[test]
    fn a_packet_goes_between_two_slow_pages_of_readers() {
        let mut config = journal([1, 2, 3]);
        config.limits.window_bytes = 0;
        let disk = Disk(Rc::new(RefCell::new(MemStorage::new(
            config.replica_config(0),
        ))));
        let read = |ctx: u64| Packet::Read {
            reply_to: Address::from("handle"),
            message: Message::Read {
                reply_to: ReaderId(ctx),
                ctxs: vec![ctx],
                at: ReadAt::AtLeast(None),
            },
            pages: vec![PageAsk {
                ctx,
                from: Seq(ctx),
                max: 1,
            }],
        };
        let network = Inbox {
            asks: RefCell::new([0, 1, 2].map(read).into()),
            late: RefCell::new(Some(Packet::AskFeedback {
                reply_to: Address::from("controller"),
                ask: 7,
            })),
            sent: RefCell::default(),
        };
        let now = Cell::new(START);
        let image = disk.0.borrow().clone();
        let storage = Slow { disk, now: &now };
        let mut replica = booted(&config, &image, (storage, &network));
        for slot in 0..4 {
            replica.core.step(Message::Commit {
                from: Party::Node(NodeId(1)),
                ballot: BALLOT,
                slot: Slot(slot),
                command: command(slot),
            });
        }
        replica.core.step(heartbeat(3, 1));
        let mut run = pin!(replica.run(Time(&now)));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(run.as_mut().poll(&mut cx).is_pending(), "the replica runs");
        let sent = network.sent.borrow();
        assert_eq!(sent.iter().filter(|packet| is_page(packet)).count(), 3);
        let is_feedback = |packet: &Packet| matches!(packet, Packet::Feedback { .. });
        let told = sent.iter().position(is_feedback).expect("it answers");
        let pages = sent.iter().take(told).filter(|packet| is_page(packet));
        assert_eq!(pages.count(), 1, "the packet went after the first page");
    }

    /// A replica rests as a node does: after a scrub for `scrub_rest` times
    /// the time that it took and for each store on its disk, and after a whole
    /// pass for `scrub_pass_rest`.
    #[test]
    fn a_replica_rests_between_two_scrubs() {
        for (rest, pass_rest, stores, wait) in
            [(15, 0, 1, 150), (15, 0, 4, 600), (0, 2000, 4, 2000)]
        {
            let mut config = journal([1, 2, 3]);
            config.tunables.scrub_rest = rest;
            config.tunables.scrub_pass_rest = Duration::from_millis(pass_rest);
            let formatted = MemStorage::new(config.replica_config(0));
            let (now, scrubs) = (Cell::new(Duration::ZERO), Cell::new(0));
            let store = Whole {
                now: &now,
                scrubs: &scrubs,
                stores,
            };
            let mut replica = booted(&config, &formatted, (store, Idle));
            let mut beat_at = |at: Duration| {
                now.set(at);
                let beat =
                    pin!(replica.beat(&Time(&now))).poll(&mut Context::from_waker(Waker::noop()));
                assert!(matches!(beat, Poll::Ready(Ok(()))));
                scrubs.get()
            };
            assert_eq!(beat_at(Duration::ZERO), 1);
            // The first scrub ended at 10 ms.
            let due = 10 + wait;
            assert_eq!(beat_at(Duration::from_millis(due - 1)), 1, "it rests");
            assert_eq!(beat_at(Duration::from_millis(due)), 2, "the rest is over");
        }
    }
}
