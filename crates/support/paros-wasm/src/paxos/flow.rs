//! The flow page (`/playground/flow/`): one journal in the shape that
//! `parosd` gives it, and every message of its roles, moved by hand.
//!
//! This is the toy cluster of `paros-consensus`
//! (`crates/lib/paros-consensus/examples/common/cluster.rs`) with the parts
//! that the example drives by itself turned into the visitor's choices:
//! which message lands next, which one is lost, which role crashes. The
//! deployment is the one of a journal of a cell (`Shape::CELL` of
//! `paros-control`): a 2 × 2 grid of acceptors and one spare, three
//! matchmakers, three proxy leaders, three replicas, three batchers and three
//! unbatchers. One acceptor leads.
//!
//! The driver holds no protocol rule. Each message, each vote count and each
//! answer comes from the roles of `paros-consensus`. The driver only carries:
//! a client's request to a batcher, a batch to the leader, a result batch to
//! an unbatcher, and the answers to the client. These four are the driver's
//! own wire, as they are in `parosd`.
//!
//! The persist-before-send order of each role is the one of the cluster:
//! a role's writes reach its disk before its messages reach the wire.

mod parts;
mod view;
mod wire;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::paxos::view::value_text;
use paros_consensus::batcher::{BatchLimits, Batcher};
use paros_consensus::contract::{Audience, MemStorage, Storage};
use paros_consensus::journal::{
    ClientAddress, ClientId, Entry, JournalId, Op, Request, RequestId, Seq,
};
use paros_consensus::matchmaker::{MatchmakerConfig, MemRegistry};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerId, ProxyId, QuorumSystem, ReaderId, ReplicaId,
};
use paros_consensus::node::{Delegation, ProposeResult, ReconfigureResult};
use paros_consensus::quorum_read::ReadOpen;
use paros_consensus::reader::Reader;
use paros_consensus::{
    ColocatedNode, Config, Limits, Matchmaker, NodeId, ProxyLeader, ReplicaNode, Slot, Value,
};
use serde::Deserialize;

pub use parts::Who;
pub use view::FlowView;
use wire::{Carried, Fate, Packet};

/// The acceptors of the grid, row by row: `{1, 2}` and `{3, 4}`.
const MEMBERS: [u64; 4] = [1, 2, 3, 4];
/// The shortest election clock, in ticks (see [`election_ticks`]).
const ELECTION_TICKS: u64 = 8;

/// The spare acceptor: in the pool, outside the configuration.
const SPARE: u64 = 5;
/// The grid of a journal of a cell.
const GRID: QuorumSystem = QuorumSystem::Grid {
    rows: GRID_COLS,
    cols: GRID_COLS,
};
/// The columns (and the rows) of [`GRID`].
pub(super) const GRID_COLS: usize = 2;
/// The matchmakers.
const MATCHMAKERS: u64 = 3;
/// The proxy leaders, the replicas, the batchers and the unbatchers: the
/// stateless roles of a cell come by three, and so do its replicas.
const THREE: u64 = 3;
/// [`THREE`] as a count.
const COUNT: usize = 3;
/// A replica's node id is this plus its rank: replicas and acceptors share
/// one id space on the wire.
const REPLICA_BASE: u64 = 10;
/// The most steps of one role's drain, and the most messages that one
/// settle carries.
const BUDGET: usize = 4_096;
/// The first leader.
const FIRST_LEADER: u64 = 1;

const _: () = assert!(REPLICA_BASE > SPARE);
const _: () = assert!(COUNT as u64 == THREE);

/// One move of the visitor.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Move {
    /// The message `id` lands.
    Deliver { id: u64 },
    /// The network loses the message `id`.
    Drop { id: u64 },
    /// The oldest message lands.
    Next,
    /// Every message lands, and every message that they cause, until the
    /// journal is quiet.
    Settle,
    /// The client writes `value`, through the batcher of its turn.
    Write { value: String },
    /// The client reads, through the reader beside replica `replica`.
    Read { replica: u64 },
    /// One beat of the clock on every role that runs.
    Tick,
    /// The role crashes. Its memory is gone; its disk, if it has one, stays.
    Crash { who: String },
    /// The role starts again, from its disk if it has one.
    Restart { who: String },
    /// The acceptor `who` campaigns to lead.
    Campaign { who: String },
    /// The leader moves the journal to a grid where the spare takes the
    /// place of the acceptor `dead`.
    Replace { dead: String },
    /// The network cuts the role `who` from every other: each message to or
    /// from it is lost. The role runs on.
    Partition { who: String },
    /// The cut of `who` ends.
    Heal { who: String },
}

/// Why a move cannot run. The page offers only the moves that can, so this
/// says what the page did wrong, or what the visitor typed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused(pub String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// One matchmaker and its registry on disk.
struct Registry {
    matchmaker: Option<Matchmaker>,
    disk: MemRegistry,
    config: MatchmakerConfig,
}

/// The journal, its roles and its wire. See the module doc.
pub struct Flow {
    deployment: Config,
    /// One disk for each acceptor and each replica. A disk outlives a crash.
    disks: BTreeMap<NodeId, MemStorage>,
    /// The acceptors that run, the spare among them. A crashed one is absent.
    nodes: BTreeMap<NodeId, ColocatedNode>,
    replicas: BTreeMap<NodeId, Option<ReplicaNode>>,
    proxies: BTreeMap<ProxyId, Option<ProxyLeader>>,
    registries: BTreeMap<MatchmakerId, Registry>,
    batchers: Vec<Option<Batcher>>,
    /// Whether each unbatcher runs. An unbatcher holds nothing.
    unbatchers: Vec<bool>,
    /// The client readers, one beside each replica, by its address.
    readers: BTreeMap<NodeId, Reader>,
    wire: VecDeque<Packet>,
    next_id: u64,
    /// The count of writes and reads so far: the client of the last write,
    /// and the token of the last read.
    next_request: u64,
    /// The batcher that takes the next write.
    turn: usize,
    /// What the client heard back, newest last.
    heard: Vec<String>,
    /// What the last move did, one sentence for each thing that happened.
    said: Vec<String>,
    /// The value chosen at each slot, as each role learned it: the safety
    /// line of the page checks that each slot has one value.
    chosen: BTreeMap<Slot, BTreeMap<String, String>>,
    /// The lanes that the network cuts from the others. A reader shares the
    /// lane of its replica, so it is cut with it.
    partitioned: BTreeSet<String>,
}

impl Default for Flow {
    fn default() -> Self {
        Self::new()
    }
}

impl Flow {
    /// The journal, with acceptor 1 elected through the matchmakers and its
    /// first beat delivered. The election is not on the wire: a scene shows
    /// one with the campaign move.
    ///
    /// # Panics
    ///
    /// If acceptor 1 does not win its first election: the setup is wrong.
    #[must_use]
    pub fn new() -> Self {
        let deployment = deployment(NodeId(FIRST_LEADER));
        let mut flow = Self {
            deployment: deployment.clone(),
            disks: BTreeMap::new(),
            nodes: BTreeMap::new(),
            replicas: BTreeMap::new(),
            proxies: BTreeMap::new(),
            registries: BTreeMap::new(),
            batchers: (0..THREE).map(|_| Some(new_batcher())).collect(),
            unbatchers: vec![true; COUNT],
            readers: BTreeMap::new(),
            wire: VecDeque::new(),
            next_id: 0,
            next_request: 0,
            turn: 0,
            heard: Vec::new(),
            said: Vec::new(),
            chosen: BTreeMap::new(),
            partitioned: BTreeSet::new(),
        };
        for id in MEMBERS.iter().copied().chain([SPARE]) {
            let id = NodeId(id);
            flow.disks
                .insert(id, MemStorage::new(deployment_of(&deployment, id)));
            flow.boot(id);
        }
        for rank in 0..THREE {
            let id = NodeId(REPLICA_BASE + rank);
            let disk = MemStorage::new(deployment_of(&deployment, id));
            let replica = ReplicaNode::new(ReplicaId(rank), &disk, Limits::DEFAULT);
            flow.disks.insert(id, disk);
            flow.replicas.insert(id, Some(replica));
        }
        for id in deployment.matchmaker_pool().iter().copied() {
            let disk = MemRegistry::formatted();
            let config = MatchmakerConfig {
                id,
                bootstrap: deployment.matchmakers.clone(),
            };
            let matchmaker = Matchmaker::new(&config, &disk, Limits::DEFAULT);
            flow.registries.insert(
                id,
                Registry {
                    matchmaker: Some(matchmaker),
                    disk,
                    config,
                },
            );
        }
        for p in 0..THREE {
            let id = ProxyId(p);
            flow.proxies
                .insert(id, Some(ProxyLeader::new(id, &deployment)));
        }
        flow.node(NodeId(FIRST_LEADER)).campaign();
        flow.pump_node(NodeId(FIRST_LEADER));
        flow.settle_quietly();
        assert!(
            flow.nodes[&NodeId(FIRST_LEADER)].is_leader(),
            "acceptor 1 wins its first election"
        );
        flow.tick();
        flow.settle_quietly();
        flow.said.clear();
        flow
    }

    /// Run one move of the visitor.
    ///
    /// # Errors
    ///
    /// When the move names no message on the wire, no role, or a role in a
    /// state that cannot take the move.
    pub fn act(&mut self, action: Move) -> Result<(), Refused> {
        // A refused move changes nothing, and what the last move said stays.
        let before = std::mem::take(&mut self.said);
        let done = self.apply(action);
        if done.is_err() {
            self.said = before;
        }
        done
    }

    fn apply(&mut self, action: Move) -> Result<(), Refused> {
        match action {
            Move::Deliver { id } => self.carry_id(id, Fate::Deliver),
            Move::Drop { id } => self.carry_id(id, Fate::Lose),
            Move::Next => {
                let Some(id) = self.wire.front().map(|packet| packet.id) else {
                    return Err(Refused("nothing is on the wire".to_string()));
                };
                self.carry_id(id, Fate::Deliver)
            }
            Move::Settle => {
                if self.wire.is_empty() {
                    return Err(Refused("nothing is on the wire".to_string()));
                }
                self.settle();
                Ok(())
            }
            Move::Write { value } => self.write(&value),
            Move::Read { replica } => self.read(replica),
            Move::Tick => {
                self.tick();
                self.say("One beat of the clock on each role that runs.".to_string());
                Ok(())
            }
            Move::Crash { who } => self.crash(Who::parse(&who)?),
            Move::Restart { who } => self.restart(Who::parse(&who)?),
            Move::Campaign { who } => self.campaign(Who::parse(&who)?),
            Move::Replace { dead } => self.replace(Who::parse(&dead)?),
            Move::Partition { who } => self.partition(Who::parse(&who)?, true),
            Move::Heal { who } => self.partition(Who::parse(&who)?, false),
        }
    }

    /// What the page draws.
    #[must_use]
    pub fn view(&self) -> FlowView {
        view::of(self)
    }

    // ---- the roles ------------------------------------------------------------

    fn boot(&mut self, id: NodeId) {
        let mut node = ColocatedNode::new(&self.disks[&id], Limits::DEFAULT);
        node.set_election_timeout(election_ticks(id));
        assert!(
            self.nodes.insert(id, node).is_none(),
            "the acceptor was down"
        );
    }

    fn node(&mut self, id: NodeId) -> &mut ColocatedNode {
        self.nodes.get_mut(&id).expect("the acceptor runs")
    }

    /// The acceptor that leads at the highest ballot, if one leads. Two
    /// acceptors can believe that they lead while the older one has not
    /// heard of the newer ballot.
    fn leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .filter(|(_, node)| node.is_leader())
            .max_by_key(|(_, node)| node.ballot())
            .map(|(id, _)| *id)
    }

    /// The pool of the acceptors, the spare in it.
    fn pool() -> Vec<NodeId> {
        MEMBERS.iter().copied().chain([SPARE]).map(NodeId).collect()
    }

    fn replica_ids() -> impl Iterator<Item = NodeId> {
        (0..THREE).map(|rank| NodeId(REPLICA_BASE + rank))
    }

    // ---- the driver loops (cluster.rs) ----------------------------------------

    /// Drain acceptor `id`: persist, then send, then learn, as the contract asks.
    fn pump_node(&mut self, id: NodeId) {
        for _ in 0..BUDGET {
            let Some(node) = self.nodes.get_mut(&id) else {
                return;
            };
            let disk = self.disks.get_mut(&id).expect("each acceptor has a disk");
            let pool = node.pool().to_vec();
            let ready = node.ready();
            if ready.is_empty() {
                ready.advance();
                // Old records come back from the disk.
                let records: BTreeMap<_, _> = node
                    .recalls()
                    .iter()
                    .map(|slot| (*slot, disk.learned(*slot).expect("a disk in memory")))
                    .collect();
                if records.is_empty() {
                    return;
                }
                node.recalled(records);
                continue;
            }
            disk.apply(ready.writes());
            let mut out = Vec::new();
            for (audience, message) in ready.messages() {
                let mut to: Vec<Who> = audience
                    .resolve(&pool, id)
                    .into_iter()
                    .map(Who::of)
                    .collect();
                to.extend(audience.proxy().map(|proxy| Who::Proxy(proxy.0)));
                to.extend(audience.reader().map(|reader| Who::Reader(reader.0)));
                if *audience == Audience::Learners {
                    to.extend(Self::replica_ids().map(Who::of));
                }
                out.push((to, message.clone()));
            }
            let asks: Vec<_> = ready.to_matchmakers();
            let learned: Vec<(Slot, String)> = ready
                .committed()
                .iter()
                .map(|c| (c.slot, value_text(&c.command)))
                .collect();
            ready.advance();
            node.advance_recovery();
            for (to, message) in out {
                self.send(Who::of(id), to, &Carried::Peer(message));
            }
            for (to, request) in asks {
                self.send(
                    Who::of(id),
                    vec![Who::Matchmaker(to.0)],
                    &Carried::ToMatchmaker(request),
                );
            }
            for (slot, text) in learned {
                self.learn(slot, Who::of(id), text);
            }
        }
        panic!("acceptor {id} did not become quiet");
    }

    fn pump_replica(&mut self, id: NodeId) {
        for _ in 0..BUDGET {
            let Some(Some(replica)) = self.replicas.get_mut(&id) else {
                return;
            };
            let disk = self.disks.get_mut(&id).expect("each replica has a disk");
            let pool = replica.config().pool().to_vec();
            let ready = replica.ready();
            if ready.is_empty() {
                ready.advance();
                return;
            }
            disk.apply(ready.writes());
            let mut out = Vec::new();
            for (audience, message) in ready.messages() {
                let mut to: Vec<Who> = audience
                    .resolve(&pool, id)
                    .into_iter()
                    .map(Who::of)
                    .collect();
                to.extend(audience.reader().map(|reader| Who::Reader(reader.0)));
                out.push((to, message.clone()));
            }
            let results = ready.results().to_vec();
            let served: Vec<Option<Slot>> =
                ready.read_states().iter().map(|read| read.index).collect();
            let learned: Vec<(Slot, String)> = ready
                .committed()
                .iter()
                .map(|c| (c.slot, value_text(&c.command)))
                .collect();
            ready.advance();
            replica.advance_recovery();
            for (to, message) in out {
                self.send(Who::of(id), to, &Carried::Peer(message));
            }
            for batch in results {
                // A result batch names the unbatcher of its turn.
                let to = Who::Unbatcher(
                    batch
                        .unbatcher
                        .expect("the deployment has unbatchers: each result batch names one")
                        .0,
                );
                self.send(Who::of(id), vec![to], &Carried::Results(batch));
            }
            for slot in served {
                let text = match slot {
                    Some(slot) => format!(
                        "The client hears from {}: the read is served at slot {}.",
                        parts::name(Who::of(id)),
                        slot.0
                    ),
                    None => format!(
                        "The client hears from {}: the read is served, the log is empty.",
                        parts::name(Who::of(id))
                    ),
                };
                self.heard.push(text.clone());
                self.say(text);
            }
            for (slot, text) in learned {
                self.learn(slot, Who::of(id), text);
            }
        }
        panic!("replica {id} did not become quiet");
    }

    fn pump_proxy(&mut self, id: ProxyId) {
        let pool = Self::pool();
        for _ in 0..BUDGET {
            let Some(Some(proxy)) = self.proxies.get_mut(&id) else {
                return;
            };
            let ready = proxy.ready();
            if ready.is_empty() {
                ready.advance();
                return;
            }
            let mut out = Vec::new();
            for (audience, message) in ready.messages() {
                let mut to: Vec<Who> = audience
                    .resolve_from_proxy(&pool)
                    .into_iter()
                    .map(Who::of)
                    .collect();
                if *audience == Audience::Learners {
                    to.extend(Self::replica_ids().map(Who::of));
                }
                out.push((to, message.clone()));
            }
            ready.advance();
            for (to, message) in out {
                self.send(Who::Proxy(id.0), to, &Carried::Peer(message));
            }
        }
        panic!("proxy leader {} did not become quiet", id.0);
    }

    fn pump_matchmaker(&mut self, id: MatchmakerId) {
        let registry = self.registries.get_mut(&id).expect("a matchmaker");
        let Some(matchmaker) = registry.matchmaker.as_mut() else {
            return;
        };
        let ready = matchmaker.ready();
        for write in ready.writes() {
            registry.disk.apply(write);
        }
        let mut out = Vec::new();
        for (to, reply) in ready.replies() {
            out.push((to, reply));
        }
        ready.advance();
        for (to, reply) in out {
            self.send(
                Who::Matchmaker(id.0),
                vec![Who::of(to)],
                &Carried::FromMatchmaker(reply),
            );
        }
    }

    fn pump_reader(&mut self, at: NodeId) {
        let Some(reader) = self.readers.get_mut(&at) else {
            return;
        };
        let sent = reader.take_messages();
        for (to, message) in sent {
            self.send(
                Who::Reader(at.0),
                vec![Who::of(to)],
                &Carried::Peer(message),
            );
        }
    }

    /// Put one message on the wire for each receiver.
    fn send(&mut self, from: Who, to: Vec<Who>, carried: &Carried) {
        for to in to {
            self.wire.push_back(Packet {
                id: self.next_id,
                from,
                to,
                carried: carried.clone(),
            });
            self.next_id += 1;
        }
    }

    fn learn(&mut self, slot: Slot, who: Who, text: String) {
        self.chosen
            .entry(slot)
            .or_default()
            .insert(parts::lane(who), text);
    }

    fn say(&mut self, text: String) {
        self.said.push(text);
    }

    // ---- the network ----------------------------------------------------------

    fn carry_id(&mut self, id: u64, fate: Fate) -> Result<(), Refused> {
        let Some(at) = self.wire.iter().position(|packet| packet.id == id) else {
            return Err(Refused(format!("no message {id} is on the wire")));
        };
        let packet = self.wire.remove(at).expect("found above");
        self.carry(packet, fate);
        Ok(())
    }

    /// Whether the network loses the packet: by `fate`, or by a cut.
    fn lost(&mut self, from: Who, to: Who, what: &str, fate: Fate) -> bool {
        if fate == Fate::Lose {
            self.say(format!(
                "The network loses the {what} from {} to {}.",
                parts::name(from),
                parts::name(to)
            ));
            return true;
        }
        if let Some(cut) = [from, to]
            .into_iter()
            .find(|who| self.partitioned.contains(&parts::lane(*who)))
        {
            self.say(format!(
                "The {what} from {} to {} is lost: the network cuts {}.",
                parts::name(from),
                parts::name(to),
                parts::name(cut)
            ));
            return true;
        }
        false
    }

    /// One packet at its receiver: step it, then drain the receiver.
    fn carry(&mut self, packet: Packet, fate: Fate) {
        let Packet {
            from, to, carried, ..
        } = packet;
        let what = carried.kind();
        if self.lost(from, to, &what, fate) {
            return;
        }
        if !self.runs(to) {
            self.say(format!(
                "The {what} from {} reaches {}, which is down: it is lost.",
                parts::name(from),
                parts::name(to)
            ));
            return;
        }
        self.say(format!(
            "{} gets the {what} from {}.",
            cap(&parts::name(to)),
            parts::name(from)
        ));
        match (to, carried) {
            (Who::Node(id), Carried::Peer(message)) => {
                self.node(NodeId(id)).step(message);
                self.pump_node(NodeId(id));
            }
            (Who::Replica(rank), Carried::Peer(message)) => {
                let id = NodeId(REPLICA_BASE + rank);
                self.replicas
                    .get_mut(&id)
                    .and_then(Option::as_mut)
                    .expect("it runs")
                    .step(message);
                self.pump_replica(id);
            }
            (Who::Proxy(p), Carried::Peer(message)) => {
                self.proxies
                    .get_mut(&ProxyId(p))
                    .and_then(Option::as_mut)
                    .expect("it runs")
                    .step(message);
                self.pump_proxy(ProxyId(p));
            }
            (Who::Reader(at), Carried::Peer(message)) => {
                self.readers
                    .get_mut(&NodeId(at))
                    .expect("it runs")
                    .step(message);
                self.pump_reader(NodeId(at));
            }
            (Who::Matchmaker(m), Carried::ToMatchmaker(request)) => {
                let id = MatchmakerId(m);
                self.registries
                    .get_mut(&id)
                    .and_then(|registry| registry.matchmaker.as_mut())
                    .expect("it runs")
                    .step(request);
                self.pump_matchmaker(id);
            }
            (Who::Node(id), Carried::FromMatchmaker(reply)) => {
                let _ = self.node(NodeId(id)).step_matchmaker(reply);
                self.pump_node(NodeId(id));
            }
            (Who::Batcher(b), Carried::Request(request)) => {
                let batcher = self.batchers[index(b)].as_mut().expect("it runs");
                let flushed = batcher.push(JournalId::UNSET, *request);
                if flushed.is_empty() {
                    self.say(format!(
                        "Batcher {b} holds the write. It sends a batch when it is full, or at the next beat."
                    ));
                }
                for batch in flushed {
                    self.send_batch(b, batch);
                }
            }
            (Who::Node(id), Carried::Batch(batch)) => self.propose(NodeId(id), &batch),
            (Who::Unbatcher(_), Carried::Results(batch)) => {
                for reply in paros_consensus::batcher::Unbatcher::scatter(batch) {
                    self.send(to, vec![Who::Client], &Carried::Reply(reply));
                }
            }
            (Who::Client, Carried::Reply(reply)) => {
                let text = view::reply_text(&reply);
                self.heard.push(text.clone());
                self.say(text);
            }
            (to, carried) => unreachable!("{} does not take a {}", parts::name(to), carried.kind()),
        }
    }

    /// The batch of batcher `b` goes to the acceptor that leads at the
    /// highest ballot, or to the first leader when none leads.
    fn send_batch(&mut self, b: u64, batch: paros_consensus::batcher::Batch) {
        let to = self.leader().map_or(Who::Node(FIRST_LEADER), Who::of);
        self.say(format!(
            "Batcher {b} sends a batch of {} write{} to {}.",
            batch.requests.len(),
            if batch.requests.len() == 1 { "" } else { "s" },
            parts::name(to)
        ));
        self.send(Who::Batcher(b), vec![to], &Carried::Batch(batch));
    }

    /// A batch reaches acceptor `id`: the leader gives it one slot and hands
    /// the slot to the proxy leader of its turn.
    fn propose(&mut self, id: NodeId, batch: &paros_consensus::batcher::Batch) {
        let count = batch.requests.len();
        let result = self
            .node(id)
            .propose_in(batch.requests.clone(), None, Delegation::Auto);
        match result {
            ProposeResult::Accepted(slot) => {
                let first = self.next_id;
                self.pump_node(id);
                let proxies: Vec<String> = self
                    .wire
                    .iter()
                    .filter(|packet| packet.id >= first && packet.from == Who::Node(id.0))
                    .filter_map(|packet| match packet.to {
                        Who::Proxy(p) => Some(format!("proxy leader {p}")),
                        _ => None,
                    })
                    .collect();
                let to = proxies
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "no proxy leader: it sends the Accepts itself".to_string());
                self.say(format!(
                    "Acceptor {} leads: it gives the batch of {count} slot {} and hands the slot to {to}.",
                    id.0, slot.0
                ));
            }
            other @ ProposeResult::NotLeader(_) => {
                self.say(format!(
                    "Acceptor {} does not take the batch ({}). Its writes get no answer.",
                    id.0,
                    view::refusal_text(&other)
                ));
            }
        }
    }

    fn runs(&self, who: Who) -> bool {
        match who {
            Who::Client => true,
            Who::Node(id) => self.nodes.contains_key(&NodeId(id)),
            Who::Replica(rank) => matches!(
                self.replicas.get(&NodeId(REPLICA_BASE + rank)),
                Some(Some(_))
            ),
            Who::Proxy(p) => matches!(self.proxies.get(&ProxyId(p)), Some(Some(_))),
            Who::Matchmaker(m) => self
                .registries
                .get(&MatchmakerId(m))
                .is_some_and(|registry| registry.matchmaker.is_some()),
            Who::Batcher(b) => self.batchers.get(index(b)).is_some_and(Option::is_some),
            Who::Unbatcher(u) => self.unbatchers.get(index(u)).copied().unwrap_or(false),
            Who::Reader(at) => self.readers.contains_key(&NodeId(at)),
        }
    }

    /// Every message lands, in order, until the journal is quiet or the
    /// settle has carried [`BUDGET`] messages.
    fn settle(&mut self) {
        for _ in 0..BUDGET {
            let Some(packet) = self.wire.pop_front() else {
                return;
            };
            self.carry(packet, Fate::Deliver);
        }
        self.say(format!(
            "{} messages are still on the wire: settle again to carry them.",
            self.wire.len()
        ));
    }

    /// [`Flow::settle`] with nothing said: the setup of the page.
    fn settle_quietly(&mut self) {
        self.settle();
        self.said.clear();
    }

    // ---- the moves --------------------------------------------------------------

    fn write(&mut self, value: &str) -> Result<(), Refused> {
        if value.is_empty() || value.len() > 32 {
            return Err(Refused("a record has 1 to 32 bytes".to_string()));
        }
        let b = self.turn as u64;
        if !self.runs(Who::Batcher(b)) {
            return Err(Refused(format!("batcher {b} is down: start it again")));
        }
        self.turn = (self.turn + 1) % COUNT;
        self.next_request += 1;
        // Each write comes from a client of its own. One client with many
        // writes in flight would see the journal drop an older one that a
        // newer one passed (a stale request): the visitor delivers in any order.
        let request = Request {
            client: ClientId(self.next_request),
            id: RequestId(1),
            reply_to: ClientAddress::default(),
            op: Op::Write(Entry {
                // No writer holds the journal: the journal gives each write the
                // next position.
                leader: paros_consensus::journal::LeaderUuid::UNSET,
                seq: Seq(0),
                records: vec![Value::from(value.as_bytes().to_vec())],
            }),
        };
        self.say(format!("The client writes {value}, through batcher {b}."));
        self.send(
            Who::Client,
            vec![Who::Batcher(b)],
            &Carried::Request(Box::new(request)),
        );
        Ok(())
    }

    fn read(&mut self, rank: u64) -> Result<(), Refused> {
        if rank >= THREE {
            return Err(Refused(format!("there is no replica {rank}")));
        }
        let at = NodeId(REPLICA_BASE + rank);
        let Some(Some(replica)) = self.replicas.get(&at) else {
            return Err(Refused(format!("replica {rank} is down")));
        };
        let basis = replica.read_basis();
        let reader = self
            .readers
            .entry(at)
            .or_insert_with(|| Reader::new(ReaderId(at.0), 1));
        if let Some(basis) = basis {
            reader.learn_basis(basis);
        }
        self.next_request += 1;
        if matches!(
            reader.read(self.next_request, at, None),
            ReadOpen::TokenInUse
        ) {
            unreachable!("each read has a new token");
        }
        let messages = reader.take_messages();
        let asks_grid = messages
            .iter()
            .any(|(to, _)| !Self::replica_ids().any(|replica| replica == *to));
        self.say(if asks_grid {
            format!(
                "The client reads at replica {rank}. The reader beside it asks a row of the grid how far each acceptor voted."
            )
        } else if messages.is_empty() {
            format!("The client reads at replica {rank}. The reader waits for its next beat.")
        } else {
            format!(
                "The client reads at replica {rank}. The reader beside it first asks the replica for its basis."
            )
        });
        for (to, message) in messages {
            self.send(
                Who::Reader(at.0),
                vec![Who::of(to)],
                &Carried::Peer(message),
            );
        }
        Ok(())
    }

    fn tick(&mut self) {
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in &ids {
            let node = self.node(*id);
            node.resend_matchmaking();
            node.resend_gc();
            node.tick();
            if node.needs_election_timeout() {
                node.set_election_timeout(election_ticks(*id));
            }
        }
        for id in ids {
            self.pump_node(id);
        }
        for id in Self::replica_ids() {
            if let Some(Some(replica)) = self.replicas.get_mut(&id) {
                replica.tick();
            }
            self.pump_replica(id);
        }
        let readers: Vec<NodeId> = self.readers.keys().copied().collect();
        for at in readers {
            let reader = self.readers.get_mut(&at).expect("a reader");
            let before = reader.counters().expired;
            reader.tick();
            let expired = reader.counters().expired - before;
            if expired > 0 {
                let text = format!(
                    "The client hears from the reader of {}: {expired} read(s) got no answer in \
                     time and are dropped. The client must read again.",
                    parts::name(Who::Replica(at.0 - REPLICA_BASE))
                );
                self.heard.push(text.clone());
                self.say(text);
            }
            self.pump_reader(at);
        }
        for b in 0..THREE {
            let flushed = self.batchers[index(b)]
                .as_mut()
                .map_or_else(Vec::new, Batcher::tick);
            for batch in flushed {
                self.send_batch(b, batch);
            }
        }
    }

    fn crash(&mut self, who: Who) -> Result<(), Refused> {
        if !self.runs(who) {
            return Err(Refused(format!("{} does not run", parts::name(who))));
        }
        match who {
            Who::Node(id) => {
                self.nodes.remove(&NodeId(id));
            }
            Who::Replica(rank) => {
                self.replicas.insert(NodeId(REPLICA_BASE + rank), None);
            }
            Who::Proxy(p) => {
                self.proxies.insert(ProxyId(p), None);
            }
            Who::Matchmaker(m) => {
                self.registries
                    .get_mut(&MatchmakerId(m))
                    .expect("a matchmaker")
                    .matchmaker = None;
            }
            Who::Batcher(b) => self.batchers[index(b)] = None,
            Who::Unbatcher(u) => self.unbatchers[index(u)] = false,
            Who::Client | Who::Reader(_) => {
                unreachable!("no name parses to the client or a reader")
            }
        }
        let disk = match who {
            Who::Node(_) | Who::Replica(_) | Who::Matchmaker(_) => " Its disk stays.",
            _ => " It holds nothing on disk.",
        };
        self.say(format!("{} crashes.{disk}", cap(&parts::name(who))));
        Ok(())
    }

    fn restart(&mut self, who: Who) -> Result<(), Refused> {
        if self.runs(who) {
            return Err(Refused(format!("{} runs", parts::name(who))));
        }
        match who {
            Who::Node(id) => self.boot(NodeId(id)),
            Who::Replica(rank) => {
                let id = NodeId(REPLICA_BASE + rank);
                let replica = ReplicaNode::new(ReplicaId(rank), &self.disks[&id], Limits::DEFAULT);
                self.replicas.insert(id, Some(replica));
            }
            Who::Proxy(p) => {
                self.proxies.insert(
                    ProxyId(p),
                    Some(ProxyLeader::new(ProxyId(p), &self.deployment)),
                );
            }
            Who::Matchmaker(m) => {
                let registry = self
                    .registries
                    .get_mut(&MatchmakerId(m))
                    .expect("a matchmaker");
                registry.matchmaker = Some(Matchmaker::new(
                    &registry.config,
                    &registry.disk,
                    Limits::DEFAULT,
                ));
            }
            Who::Batcher(b) => self.batchers[index(b)] = Some(new_batcher()),
            Who::Unbatcher(u) => self.unbatchers[index(u)] = true,
            Who::Client | Who::Reader(_) => {
                unreachable!("no name parses to the client or a reader")
            }
        }
        let from = match who {
            Who::Node(_) | Who::Replica(_) | Who::Matchmaker(_) => "from its disk",
            _ => "empty",
        };
        self.say(format!("{} starts again, {from}.", cap(&parts::name(who))));
        Ok(())
    }

    fn campaign(&mut self, who: Who) -> Result<(), Refused> {
        let Who::Node(id) = who else {
            return Err(Refused("only an acceptor campaigns".to_string()));
        };
        if !self.runs(who) {
            return Err(Refused(format!("acceptor {id} is down")));
        }
        let node = &self.nodes[&NodeId(id)];
        if node.is_leader() {
            return Err(Refused(format!("acceptor {id} leads already")));
        }
        if node.matchmaking_pending() {
            return Err(Refused(format!(
                "acceptor {id} campaigns already: it waits for the matchmakers"
            )));
        }
        self.node(NodeId(id)).campaign();
        self.say(format!(
            "Acceptor {id} campaigns with a higher ballot. It asks the matchmakers first: they \
             answer with the configurations of older ballots, so it knows whom Phase 1 must reach."
        ));
        self.pump_node(NodeId(id));
        Ok(())
    }

    /// The network cuts `who` from the others (`cut`), or ends its cut.
    fn partition(&mut self, who: Who, cut: bool) -> Result<(), Refused> {
        let lane = parts::lane(who);
        if cut == self.partitioned.contains(&lane) {
            let state = if cut { "is cut already" } else { "is not cut" };
            return Err(Refused(format!("{} {state}", parts::name(who))));
        }
        if cut {
            self.partitioned.insert(lane);
            self.say(format!(
                "The network cuts {} from every other role. It runs on, but each message to or from it is lost.",
                parts::name(who)
            ));
        } else {
            self.partitioned.remove(&lane);
            self.say(format!("The cut of {} ends.", parts::name(who)));
        }
        Ok(())
    }

    fn replace(&mut self, dead: Who) -> Result<(), Refused> {
        let Who::Node(dead) = dead else {
            return Err(Refused("only an acceptor is replaced".to_string()));
        };
        let Some(leader) = self.leader() else {
            return Err(Refused("no acceptor leads: elect one first".to_string()));
        };
        let members: Vec<NodeId> = self.nodes[&leader].acceptors().members().to_vec();
        if !members.contains(&NodeId(dead)) {
            return Err(Refused(format!("acceptor {dead} is not in the grid")));
        }
        let Some(spare) = Self::pool().into_iter().find(|id| !members.contains(id)) else {
            return Err(Refused("no spare is left".to_string()));
        };
        let next: Vec<NodeId> = members
            .iter()
            .copied()
            .filter(|id| *id != NodeId(dead))
            .chain([spare])
            .collect();
        let config = AcceptorConfig::new(next, GRID).with_counts(COUNT, COUNT);
        match self.node(leader).reconfigure(&config) {
            ReconfigureResult::Started(ballot) => {
                self.say(format!(
                    "Acceptor {} moves the journal to a new grid at ballot {ballot}: acceptor {} \
                     comes in and acceptor {dead} goes out. The grid lays out its members in \
                     the order of their ids. The leader registers the new grid at the \
                     matchmakers, then fences the old one with a Phase 1.",
                    leader.0, spare.0
                ));
                self.pump_node(leader);
                Ok(())
            }
            ReconfigureResult::NotLeader(_) => {
                Err(Refused(format!("acceptor {} does not lead", leader.0)))
            }
            ReconfigureResult::Refused(why) => Err(Refused(format!("the leader refuses: {why:?}"))),
        }
    }
}

/// The deployment of the journal, as acceptor `id` holds it.
fn deployment(id: NodeId) -> Config {
    let mut config = Config::new(id, JournalId::UNSET);
    config.peers = MEMBERS.iter().copied().map(NodeId).collect();
    config.quorum_system = GRID;
    config.nodes = Flow::pool();
    config.matchmakers = (0..MATCHMAKERS).map(MatchmakerId).collect();
    config.proxy_count = COUNT;
    config.replica_count = COUNT;
    config.unbatcher_count = COUNT;
    config
}

/// The deployment under another id.
fn deployment_of(deployment: &Config, id: NodeId) -> Config {
    Config {
        id,
        ..deployment.clone()
    }
}

/// The election clock of acceptor `id`, in ticks. parosd draws it at random;
/// here each acceptor has its own fixed value, so that a scene plays the same
/// each time and two acceptors never campaign at the same tick. The same clock
/// tells the leader when a round that does not end needs a new one.
fn election_ticks(id: NodeId) -> u64 {
    ELECTION_TICKS + 2 * id.0
}

fn new_batcher() -> Batcher {
    Batcher::new(BatchLimits {
        max_records: 8,
        max_bytes: 1024,
        flush_requests: 2,
    })
}

fn index(n: u64) -> usize {
    usize::try_from(n).expect("a small number")
}

/// `text` with its first letter in capitals.
fn cap(text: &str) -> String {
    let mut chars = text.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

#[cfg(test)]
mod tests;
