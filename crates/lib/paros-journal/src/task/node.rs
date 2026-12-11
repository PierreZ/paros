//! The loop of a node: a `ColocatedNode` of paros-consensus, its storage,
//! its network and its clock.

use std::collections::BTreeMap;

use moonpool_buggify::hint;
use paros_consensus::journal::{Command, Control, Entry};
use paros_consensus::node::ProposeResult;
use paros_consensus::quorum_read::ReadOpen;
use paros_consensus::replica::LogRead;
use paros_consensus::{ColocatedNode, NodeId, Slot, WriteOp};

use crate::config::{Address, JournalConfig, Role};
use crate::ports::{Clock, Network, Random, Storage};
use crate::race::{First, first};
use crate::task::TaskError;
use crate::wire::{ClientAnswer, ClientCall, Packet};

/// The re-sends of a slot that a proxy leader did not answer, before the
/// leader runs the slot itself. A journal of this version has no proxy
/// leader, so the call takes back nothing; the beat still makes it.
const TAKE_BACK_AFTER: u64 = 3;

/// A call that waits for its slot or for its read.
struct Waiting {
    reply_to: Address,
    id: u64,
    /// The tick of the node when the call came.
    since: u64,
}

/// A write, a set leader or a truncate that waits for its slot.
struct Proposed {
    call: Waiting,
    command: Command,
}

/// A read that waits for its linearizable point.
struct Reading {
    call: Waiting,
    from: paros_consensus::journal::Seq,
    max: usize,
}

/// The node, and the calls that wait on it.
struct Node<'a, S, N> {
    id: NodeId,
    config: &'a JournalConfig,
    core: ColocatedNode,
    storage: S,
    network: N,
    /// The calls proposed in a slot, by slot.
    proposed: BTreeMap<Slot, Proposed>,
    /// The reads open in the core, by their token.
    reading: BTreeMap<u64, Reading>,
    /// The token of the next read.
    next_read: u64,
}

/// Runs node `id` of the journal until its storage or its network fails.
///
/// The node boots from `storage`: a fresh storage is a new member, a
/// storage that a crash left is the same node again. It then takes one
/// input at a time and beats every [`Tunables::tick`](crate::config::Tunables::tick).
///
/// # Errors
///
/// The storage or the network failed ([`TaskError`]), or the journal has
/// no node `id`.
///
/// # Panics
///
/// When a tunable is below its floor
/// ([`Tunables::assert_valid`](crate::config::Tunables::assert_valid)).
pub async fn run_node<S, N, C, R>(
    config: &JournalConfig,
    id: NodeId,
    mut storage: S,
    network: N,
    clock: C,
    random: R,
) -> Result<(), TaskError>
where
    S: Storage<Write = WriteOp>,
    S::Image: paros_consensus::Storage,
    N: Network,
    C: Clock,
    R: Random,
{
    if !config.nodes.contains_key(&id) {
        return Err(TaskError::NotInJournal(Role::Node(id)));
    }
    config.tunables.assert_valid();
    let image = storage.load().await.map_err(TaskError::Storage)?;
    let core = ColocatedNode::new(&image, config.limits);
    drop(image);
    let mut node = Node {
        id,
        config,
        core,
        storage,
        network,
        proposed: BTreeMap::new(),
        reading: BTreeMap::new(),
        next_read: 0,
    };
    let tick = config.tunables.tick;
    let mut next_beat = clock.now() + tick;
    loop {
        if node.core.needs_election_timeout() {
            let (low, high) = config.tunables.election_ticks;
            node.core
                .set_election_timeout(random.between(low, high.max(low + 1)));
        }
        node.drain().await?;
        let wait = next_beat.saturating_sub(clock.now());
        // A due beat goes first: `first` polls the network before the clock,
        // so steady traffic would otherwise starve the beats (heartbeats,
        // resends, election timeouts, the expiry of calls).
        if wait.is_zero() {
            node.beat();
            next_beat += tick;
            continue;
        }
        match first(node.network.receive(), clock.sleep(wait)).await {
            First::Left(packet) => {
                let packet = packet.map_err(TaskError::Network)?;
                node.take(packet).await;
            }
            First::Right(()) => {
                node.beat();
                next_beat += tick;
            }
        }
    }
}

impl<S, N> Node<'_, S, N>
where
    S: Storage<Write = WriteOp>,
    N: Network,
{
    /// Steps one packet into the node.
    async fn take(&mut self, packet: Packet) {
        match packet {
            Packet::Peer { message, .. } => self.core.step(message),
            Packet::FromMatchmaker(reply) => {
                let _ = self.core.step_matchmaker(reply);
            }
            Packet::Call { reply_to, id, call } => self.call(reply_to, id, call).await,
            // A matchmaker request or an answer to a handle has no business
            // at a node: a correct peer does not send it here.
            Packet::ToMatchmaker(_) | Packet::Answer { .. } => {}
        }
    }

    /// The beat: one tick of the core, with the re-sends around it (the
    /// contract of a driver in paros-consensus), and the end of the calls
    /// that waited too long.
    fn beat(&mut self) {
        self.core.resend_matchmaking();
        self.core.resend_gc();
        self.core.tick();
        self.core.resend_pending();
        let _ = self.core.take_back_delegated(TAKE_BACK_AFTER);
        let now = self.core.ticks();
        let keep = self.config.tunables.pending_ticks;
        let fresh = |call: &Waiting| now.saturating_sub(call.since) <= keep;
        self.proposed.retain(|_, proposed| fresh(&proposed.call));
        self.reading.retain(|_, reading| fresh(&reading.call));
    }

    /// One call of a handle.
    async fn call(&mut self, reply_to: Address, id: u64, call: ClientCall) {
        let command = match call {
            ClientCall::Read { from, max } => {
                let token = self.next_read;
                self.next_read += 1;
                match self.core.quorum_read(token) {
                    ReadOpen::Opened => {
                        let call = self.waiting(reply_to, id);
                        self.reading.insert(token, Reading { call, from, max });
                    }
                    ReadOpen::NoBasis | ReadOpen::TokenInUse => {
                        self.answer(&reply_to, id, ClientAnswer::NotServed).await;
                    }
                }
                return;
            }
            ClientCall::Write {
                leader,
                seq,
                records,
            } => Command::Write(Entry {
                leader,
                seq,
                records,
            }),
            ClientCall::SetLeader { new, old } => Command::Control(Control::SetLeader { new, old }),
            ClientCall::Truncate { leader, up_to } => {
                Command::Control(Control::Truncate { leader, up_to })
            }
        };
        let proposed = match &command {
            Command::Write(entry) => self.core.propose(entry.clone()),
            Command::Control(control) => self.core.propose_control(control.clone()),
        };
        match proposed {
            ProposeResult::Accepted(slot) => {
                let call = self.waiting(reply_to, id);
                self.proposed.insert(slot, Proposed { call, command });
            }
            ProposeResult::NotLeader(hint) => {
                self.answer(&reply_to, id, ClientAnswer::NotLeader(hint))
                    .await;
            }
        }
    }

    fn waiting(&self, reply_to: Address, id: u64) -> Waiting {
        Waiting {
            reply_to,
            id,
            since: self.core.ticks(),
        }
    }

    /// Drains the batches of the core until it has nothing more to do: for
    /// each batch, persist, then send, then answer.
    ///
    /// The batch is copied out of the core and released before the first
    /// await, as the contract of `Ready` asks of an async driver ("Async
    /// drivers"). The core then holds the flight rule itself: it panics on
    /// any input until [`ColocatedNode::durable`] gives the flight back,
    /// and the loop gives it back only after the persist.
    async fn drain(&mut self) -> Result<(), TaskError> {
        loop {
            let pool = self.core.pool().to_vec();
            let ready = self.core.ready();
            if ready.is_empty() {
                ready.advance();
                return Ok(());
            }
            let writes = ready.writes().to_vec();
            let messages = ready.messages().to_vec();
            let to_matchmakers = ready.to_matchmakers();
            let committed = ready.committed().to_vec();
            let served: Vec<u64> = ready.read_states().iter().map(|read| read.ctx).collect();
            let flight = ready.release();
            // 1. Persist. From here the batch survives a crash.
            if !writes.is_empty() {
                self.storage
                    .persist(&writes)
                    .await
                    .map_err(TaskError::Storage)?;
                hint!("paros-journal: a node batch is durable, not sent").await;
            }
            self.core.durable(flight);
            // 2. Send.
            for (audience, message) in messages {
                for to in audience.resolve(&pool, self.id) {
                    if let Some(address) = self.config.nodes.get(&to) {
                        let packet = Packet::Peer {
                            from: self.id,
                            message: message.clone(),
                        };
                        let _ = self.network.send(address, packet).await;
                    }
                }
            }
            for (to, request) in to_matchmakers {
                if let Some(address) = self.config.matchmakers.get(&to) {
                    let packet = Packet::ToMatchmaker(request);
                    let _ = self.network.send(address, packet).await;
                }
            }
            // 3. Learn: the slots that this batch decided, and the reads
            //    that it served.
            let mut answers = Vec::new();
            for committed in committed {
                if let Some(proposed) = self.proposed.remove(&committed.slot) {
                    let answer = if committed.command == proposed.command {
                        ClientAnswer::Applied(committed.outcome)
                    } else {
                        ClientAnswer::Lost
                    };
                    answers.push((proposed.call, answer));
                }
            }
            self.core.advance_recovery();
            for token in served {
                if let Some(reading) = self.reading.remove(&token) {
                    let answer = self.page(&reading);
                    answers.push((reading.call, answer));
                }
            }
            for (call, answer) in answers {
                self.answer(&call.reply_to, call.id, answer).await;
            }
        }
    }

    /// The page of a read whose linearizable point this node reached.
    fn page(&self, reading: &Reading) -> ClientAnswer {
        match self.core.read_log(reading.from, reading.max, usize::MAX) {
            LogRead::Page(page) => ClientAnswer::Records {
                from: reading.from,
                records: page.records,
                view: page.state,
            },
            LogRead::Truncated(view) => ClientAnswer::Truncated(view),
            LogRead::NotHeld => ClientAnswer::NotServed,
        }
    }

    async fn answer(&self, reply_to: &Address, id: u64, answer: ClientAnswer) {
        let _ = self
            .network
            .send(reply_to, Packet::Answer { id, answer })
            .await;
    }
}
