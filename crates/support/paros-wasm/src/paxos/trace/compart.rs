//! The compartmentalized page (#943 (compartmentalized diagram)): the roles
//! of Compartmentalized Paxos, each on its own lane.
//!
//! The game's worlds colocate every role in one node, so this page has its
//! own small driver: three [`ColocatedNode`]s (the leader and the
//! acceptors), two [`ProxyLeader`]s, two [`ReplicaNode`]s and one
//! [`Batcher`]. The driver only moves messages: every message, every state
//! line and every quorum answer is read off those roles. The same write runs
//! on the colocated deployment too, so a reader sees which work left the
//! leader.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;

use paros_consensus::batcher::{Batch, BatchLimits, Batcher, Unbatcher};
use paros_consensus::contract::{Audience, MemStorage, ResultBatch};
use paros_consensus::journal::{
    ClientId, Command, Entry, JournalId, Op, Outcome, Request, RequestId, Seq,
};
use paros_consensus::membership::{ProxyId, ReaderId, ReplicaId, UnbatcherId};
use paros_consensus::node::{Delegation, ProposeResult};
use paros_consensus::reader::Reader;
use paros_consensus::replica::{Committed, replies_of};
use paros_consensus::{
    ColocatedNode, Config, Limits, Message, NodeId, ProxyLeader, ReplicaNode, Slot, Value,
};

use super::content;
use super::story::{self, Beats, Durable, Flight, NodeState};
use super::words;
use super::{Chapter, Lane, LogCell, Scenario, Step, Tally, Trace, message_label};
use crate::steps::Field;
use crate::steps::Stage;

pub(crate) mod desk;
use crate::paxos::view::{RoleView, message_view, show_ballot, show_role, value_text};

/// The acceptors. Node 0 leads.
const NODES: [u64; 3] = [0, 1, 2];
/// The proxy leaders: a slot goes to proxy `(slot + round) % 2`.
const PROXIES: usize = 2;
/// The replicas.
const REPLICAS: usize = 2;
/// A replica's node id is this plus its rank: replicas and acceptors share
/// one id space on the wire.
const REPLICA_BASE: u64 = 10;
/// A large `CheckQuorum` window: the driver delivers by hand.
const NO_CHECK_QUORUM: u64 = 1_000_000;
/// The most messages one run may move before it is called a loop.
const BUDGET: usize = 512;
/// The beat of the base run that lists the other runs.
const TURN: usize = 5;
/// The most slots a lane's state looks at.
const SLOTS: u64 = 16;

const _: () = assert!(REPLICA_BASE > NODES.len() as u64);

/// One party of the page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Who {
    Node(u64),
    Proxy(u64),
    Replica(u64),
    Batcher,
}

impl Who {
    /// The party behind a node id on the wire.
    fn of(id: NodeId) -> Self {
        if id.0 >= REPLICA_BASE {
            Who::Replica(id.0 - REPLICA_BASE)
        } else {
            Who::Node(id.0)
        }
    }

    fn lane(self) -> String {
        match self {
            Who::Node(id) => format!("n{id}"),
            Who::Proxy(id) => format!("p{id}"),
            Who::Replica(id) => format!("r{id}"),
            Who::Batcher => "b0".to_string(),
        }
    }

    fn name(self) -> String {
        match self {
            Who::Node(id) => format!("node {id}"),
            Who::Proxy(id) => format!("proxy leader {id}"),
            Who::Replica(id) => format!("replica {id}"),
            Who::Batcher => "the batcher".to_string(),
        }
    }

    fn number(self) -> u64 {
        match self {
            Who::Node(id) | Who::Proxy(id) | Who::Replica(id) => id,
            Who::Batcher => 0,
        }
    }
}

/// The parties in lane order: the batcher, the leader, the proxy leaders,
/// the other acceptors, the replicas.
fn parties() -> Vec<Who> {
    let mut parties = vec![Who::Batcher, Who::Node(NODES[0])];
    parties.extend((0..PROXIES as u64).map(Who::Proxy));
    parties.extend(NODES[1..].iter().map(|id| Who::Node(*id)));
    parties.extend((0..REPLICAS as u64).map(Who::Replica));
    parties
}

/// The lanes of the page.
fn lanes() -> Vec<Lane> {
    parties()
        .into_iter()
        .map(|who| {
            let role = match who {
                Who::Node(_) => "node",
                Who::Proxy(_) => "proxy",
                Who::Replica(_) => "replica",
                Who::Batcher => "batcher",
            };
            let label = match who {
                Who::Batcher => "batcher".to_string(),
                other => other.name(),
            };
            Lane {
                id: who.lane(),
                label,
                role: role.to_string(),
                cell: None,
            }
        })
        .collect()
}

/// Which deployment a run uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    /// The leader sends every Accept and counts every vote; the acceptors
    /// learn the log.
    Colocated,
    /// Two proxy leaders send the Accepts and count the votes; two replicas
    /// learn the log and serve reads.
    Compartmentalized,
}

fn config(id: u64, layout: Layout) -> Config {
    let split = layout == Layout::Compartmentalized;
    Config {
        peers: NODES.iter().copied().map(NodeId).collect(),
        proxy_count: if split { PROXIES } else { 0 },
        replica_count: if split { REPLICAS } else { 0 },
        ..Config::new(NodeId(id), JournalId::UNSET)
    }
}

/// One message on the wire.
struct Wired {
    id: u64,
    /// The id of the first message of its broadcast.
    fan: u64,
    from: Who,
    to: Who,
    message: Message,
}

/// The deployment of one run and the steps it recorded.
struct Run {
    layout: Layout,
    nodes: Vec<ColocatedNode>,
    proxies: Vec<Option<ProxyLeader>>,
    replicas: Vec<ReplicaNode>,
    batcher: Batcher,
    /// The messages in flight, oldest first, each with its id and the id of
    /// its broadcast.
    wire: VecDeque<Wired>,
    /// The id of the next message put on the wire.
    next_id: u64,
    steps: Vec<Step>,
    start: Vec<Vec<String>>,
    start_logs: Vec<Vec<LogCell>>,
    start_nodes: Vec<NodeState>,
    /// The durable facts of each lane after the last step, in lane order.
    durable: Vec<Durable>,
    /// The story of the run, once its script opens beats (#1151 (the
    /// compartmentalized chapter)).
    beats: Beats,
    /// The votes each counter heard, by (counter, ballot, slot).
    heard: BTreeMap<(String, String, Slot), BTreeSet<NodeId>>,
    /// The reads each replica served, as lines of its state.
    reads: Vec<Vec<String>>,
    /// The client reader beside each replica that a client read at, by
    /// the replica's address.
    readers: BTreeMap<NodeId, Reader>,
    /// The read indexes a replica served on the message just delivered.
    served: Vec<Option<Slot>>,
    /// The (counter, slot) pairs whose votes already made a quorum.
    decided: BTreeSet<(String, Slot)>,
    /// The batch on its way to the leader, and its slot once proposed.
    batch: Option<(Batch, Option<Slot>)>,
    recording: bool,
    /// The chapter of the tour that plays the run, if it is a tour run.
    tour: Option<story::Tour>,
    /// Whether the replicas run. A replica that does not run yet has no
    /// address on the wire: no message goes to it.
    replicas_started: bool,
}

impl Run {
    /// A deployment whose node 0 already leads: the election is the Multi-
    /// Paxos page's, so it is not recorded here.
    fn new(layout: Layout) -> Self {
        let split = layout == Layout::Compartmentalized;
        // A proxy leader reads the deployment's bootstrap configuration and
        // pool. It runs no proxy and no replica of its own, so its
        // configuration counts none.
        let proxy_deployment = Config {
            proxy_count: 0,
            replica_count: 0,
            ..config(NODES[0], layout)
        };
        let mut run = Self {
            layout,
            nodes: NODES
                .iter()
                .map(|id| {
                    ColocatedNode::new(&MemStorage::new(config(*id, layout)), Limits::DEFAULT)
                })
                .collect(),
            proxies: if split {
                (0..PROXIES as u64)
                    .map(|p| Some(ProxyLeader::new(ProxyId(p), &proxy_deployment)))
                    .collect()
            } else {
                Vec::new()
            },
            replicas: if split {
                (0..REPLICAS as u64)
                    .map(|r| {
                        ReplicaNode::new(
                            ReplicaId(r),
                            &MemStorage::new(config(REPLICA_BASE + r, layout)),
                            Limits::DEFAULT,
                        )
                    })
                    .collect()
            } else {
                Vec::new()
            },
            batcher: Batcher::new(BatchLimits {
                max_records: 8,
                max_bytes: 1024,
                flush_requests: 2,
            }),
            wire: VecDeque::new(),
            next_id: 0,
            steps: Vec::new(),
            start: Vec::new(),
            start_logs: Vec::new(),
            start_nodes: Vec::new(),
            durable: Vec::new(),
            beats: Beats::default(),
            heard: BTreeMap::new(),
            reads: vec![Vec::new(); REPLICAS],
            served: Vec::new(),
            readers: BTreeMap::new(),
            decided: BTreeSet::new(),
            batch: None,
            recording: false,
            tour: None,
            replicas_started: true,
        };
        let leader = &mut run.nodes[0];
        leader.set_election_timeout(1);
        leader.tick();
        run.drain(Who::Node(0));
        run.settle(|_, _, _| false);
        assert!(run.nodes[0].is_leader(), "node 0 wins its election");
        run.nodes[0].set_election_timeout(NO_CHECK_QUORUM);
        run.nodes[0].tick();
        run.drain(Who::Node(0));
        run.settle(|_, _, _| false);
        assert!(run.wire.is_empty(), "the election settles");
        run.start = run.state();
        run.start_logs = run.logs();
        run.durable = run.durable();
        run.start_nodes = run.lane_nodes(&run.durable.clone());
        run.recording = true;
        run
    }

    fn pool() -> Vec<NodeId> {
        NODES.iter().copied().map(NodeId).collect()
    }

    fn split(&self) -> bool {
        self.layout == Layout::Compartmentalized
    }

    /// Where a message to `audience` goes. A learner is every acceptor and,
    /// in the compartmentalized deployment, every replica.
    fn learners(&self, audience: &Audience, out: &mut Vec<Who>) {
        if *audience == Audience::Learners && self.split() && self.replicas_started {
            out.extend((0..REPLICAS as u64).map(Who::Replica));
        }
    }

    /// Put `who`'s batch on the wire, honouring the `Ready` contract.
    fn drain(&mut self, who: Who) {
        let pool = Self::pool();
        // Each message of the batch with every party it goes to: one
        // broadcast each.
        let mut out: Vec<(Vec<Who>, Message)> = Vec::new();
        match who {
            Who::Node(id) => {
                let index = usize::try_from(id).expect("a small id");
                // A new leader has more than one batch: its beat goes first.
                let mut sent = Vec::new();
                for batch in 0.. {
                    assert!(batch < BUDGET, "a node runs out of batches");
                    let ready = self.nodes[index].ready();
                    let done = ready.is_empty();
                    for (audience, message) in ready.messages() {
                        let mut to: Vec<Who> = Vec::new();
                        if let Some(proxy) = audience.proxy() {
                            to.push(Who::Proxy(proxy.0));
                        }
                        to.extend(audience.resolve(&pool, NodeId(id)).into_iter().map(Who::of));
                        // A reader sits beside its replica, at its address.
                        to.extend(audience.reader().map(|r| Who::of(NodeId(r.0))));
                        sent.push((audience.clone(), message.clone(), to));
                    }
                    ready.advance();
                    self.nodes[index].advance_recovery();
                    if done {
                        break;
                    }
                }
                for (audience, message, mut to) in sent {
                    self.learners(&audience, &mut to);
                    out.push((to, message));
                }
            }
            Who::Proxy(id) => {
                let index = usize::try_from(id).expect("a small id");
                let Some(proxy) = self.proxies[index].as_mut() else {
                    return;
                };
                let ready = proxy.ready();
                let sent: Vec<(Audience, Message)> = ready.messages().to_vec();
                ready.advance();
                for (audience, message) in sent {
                    let mut to: Vec<Who> = audience
                        .resolve_from_proxy(&pool)
                        .into_iter()
                        .map(Who::of)
                        .collect();
                    self.learners(&audience, &mut to);
                    out.push((to, message));
                }
            }
            Who::Replica(rank) => {
                let index = usize::try_from(rank).expect("a small rank");
                let ready = self.replicas[index].ready();
                let served: Vec<Option<Slot>> =
                    ready.read_states().iter().map(|read| read.index).collect();
                for (audience, message) in ready.messages() {
                    match audience {
                        Audience::Node(to) => out.push((vec![Who::of(*to)], message.clone())),
                        // A reader sits beside its replica, at its address.
                        Audience::Reader(r) => {
                            out.push((vec![Who::of(NodeId(r.0))], message.clone()));
                        }
                        _ => {}
                    }
                }
                ready.advance();
                self.replicas[index].advance_recovery();
                self.reads[index].extend(served.iter().map(|index| match index {
                    Some(slot) => format!("read served at slot {}", slot.0),
                    None => "read served: empty log".to_string(),
                }));
                self.served.extend(served);
            }
            Who::Batcher => {}
        }
        for (to, message) in out {
            let fan = self.next_id;
            for to in to {
                self.wire.push_back(Wired {
                    id: self.next_id,
                    fan,
                    from: who,
                    to,
                    message: message.clone(),
                });
                self.next_id += 1;
            }
        }
    }

    /// A client reads at replica `rank`: the client reader beside it
    /// learns the replica's read basis and asks a row of its configuration
    /// for their watermarks (Compartmentalized Paxos §3.4).
    fn client_read(&mut self, rank: u64, ctx: u64) {
        let index = usize::try_from(rank).expect("a small rank");
        let at = NodeId(REPLICA_BASE + rank);
        let basis = self.replicas[index].read_basis();
        let reader = self
            .readers
            .entry(at)
            .or_insert_with(|| Reader::new(ReaderId(at.0), 1));
        if let Some(basis) = basis {
            reader.learn_basis(basis);
        }
        let _ = reader.read(ctx, at, None);
        self.pump_reader(at);
    }

    /// Put what the reader at `at` released on the wire, from its replica.
    fn pump_reader(&mut self, at: NodeId) {
        let Some(reader) = self.readers.get_mut(&at) else {
            return;
        };
        for (to, message) in reader.take_messages() {
            self.wire.push_back(Wired {
                id: self.next_id,
                fan: self.next_id,
                from: Who::of(at),
                to: Who::of(to),
                message,
            });
            self.next_id += 1;
        }
    }

    /// Whether `who` is up to take a message. A proxy leader of the
    /// colocated deployment does not run.
    fn up(&self, who: Who) -> bool {
        match who {
            Who::Proxy(id) => self
                .proxies
                .get(usize::try_from(id).expect("a small id"))
                .is_some_and(Option::is_some),
            _ => true,
        }
    }

    /// Move every message in flight, in order, to quiescence. `lose` names
    /// the messages the network loses.
    fn settle(&mut self, loses: impl Fn(Who, Who, &Message) -> bool) {
        self.settle_before(loses, |_| false);
    }

    /// Move the messages in flight, in order, until the next one is one
    /// `stop` names: a screen of the story can end before it.
    fn settle_before(
        &mut self,
        loses: impl Fn(Who, Who, &Message) -> bool,
        stop: impl Fn(&Message) -> bool,
    ) {
        let mut moved = 0;
        while self.wire.front().is_some_and(|next| !stop(&next.message)) {
            let Some(wired) = self.wire.pop_front() else {
                break;
            };
            moved += 1;
            assert!(moved <= BUDGET, "a run settles");
            let lose = loses(wired.from, wired.to, &wired.message);
            self.carry(wired, lose);
        }
    }

    /// Hand one message, taken off the wire, to its receiver, or lose it:
    /// when `dropped` says so, or when the receiver is down.
    fn carry(&mut self, wired: Wired, dropped: bool) {
        let Wired {
            id,
            from,
            to,
            message,
            ..
        } = wired;
        let lost = dropped || !self.up(to);
        let address = match to {
            Who::Node(id) => Some(NodeId(id)),
            Who::Replica(rank) => Some(NodeId(REPLICA_BASE + rank)),
            Who::Proxy(_) | Who::Batcher => None,
        };
        let to_reader = matches!(
            message,
            Message::PreReadAck { .. } | Message::ReadRefused { .. }
        ) && address.is_some_and(|at| self.readers.contains_key(&at));
        if !lost && to_reader {
            let at = address.expect("checked above");
            self.readers
                .get_mut(&at)
                .expect("checked above")
                .step(message.clone());
            self.pump_reader(at);
        } else if !lost {
            match to {
                Who::Node(id) => {
                    self.nodes[usize::try_from(id).expect("a small id")].step(message.clone());
                }
                Who::Proxy(id) => {
                    if let Some(proxy) = &mut self.proxies[usize::try_from(id).expect("small")] {
                        proxy.step(message.clone());
                    }
                }
                Who::Replica(rank) => {
                    self.replicas[usize::try_from(rank).expect("a small rank")]
                        .step(message.clone());
                }
                Who::Batcher => unreachable!("nobody sends to the batcher on the wire"),
            }
            self.drain(to);
        }
        if self.recording {
            self.record(id, from, to, &message, lost);
        }
    }

    /// One message step.
    fn record(&mut self, id: u64, from: Who, to: Who, message: &Message, lost: bool) {
        let view = message_view(0, from.number(), to.number(), 0, message, None);
        let carried = content::node_message(message, true);
        let mut says = says(from, to, message);
        if lost {
            if self.up(to) {
                says.push_str(" The network loses it.");
            } else {
                let _ = write!(
                    says,
                    " {} is down, so the message is lost.",
                    cap(&to.name())
                );
            }
        }
        let tally = if lost {
            None
        } else {
            self.count(from, to, message)
        };
        if let Some(tally) = &tally
            && let Some(slot) = tally.slot
            && tally.quorum
            && self.decided.insert((tally.at.clone(), Slot(slot)))
        {
            let _ = write!(
                says,
                " {} has votes from a majority, so slot {slot} is chosen.",
                cap(&to.name())
            );
        }
        for index in std::mem::take(&mut self.served) {
            let _ = match index {
                Some(slot) => write!(
                    says,
                    " {} has answers from a majority. It has learned slot {}, so it serves the \
                     read now.",
                    cap(&to.name()),
                    slot.0
                ),
                None => write!(
                    says,
                    " {} has answers from a majority, and no slot was voted, so it serves the \
                     read now.",
                    cap(&to.name())
                ),
            };
        }
        let (wire, nodes) = self.story_state();
        self.push(Step {
            message: Some(id),
            wire,
            nodes,
            kind: if lost { "drop" } else { "deliver" }.to_string(),
            from: Some(from.lane()),
            to: Some(to.lane()),
            label: message_label(&view, true),
            phase: Some(view.phase.clone()),
            reply: view.reply,
            stage: words::stage_of(&view, true),
            says,
            notes: Vec::new(),
            fields: carried.fields,
            voice: carried.voice,
            state: self.state(),
            chosen: self.chosen(),
            tally,
            logs: self.logs(),
            broken: None,
        });
    }

    /// Keep a step. A step on which a replica and an acceptor hold two values
    /// for one slot is broken, and the first such step says so.
    fn push(&mut self, mut step: Step) {
        step.broken = self.broken();
        let was_broken = self.steps.last().is_some_and(|last| last.broken.is_some());
        if let Some(broken) = &step.broken
            && !was_broken
        {
            step.says.push(' ');
            step.says.push_str(broken);
        }
        self.steps.push(step);
    }

    /// Two values chosen for one slot: one that a node learned and one that
    /// a replica learned. Only the "Break the rule" run gets there, with a
    /// `Commit` that the driver writes.
    fn broken(&self) -> Option<String> {
        (0..SLOTS).map(Slot).find_map(|slot| {
            let mut values: Vec<String> = Vec::new();
            let learned = self
                .nodes
                .iter()
                .map(|node| node.chosen_at(slot))
                .chain(self.replicas.iter().map(|replica| replica.chosen_at(slot)));
            for command in learned.flatten() {
                let text = cell(slot, command, true).value;
                if !values.contains(&text) {
                    values.push(text);
                }
            }
            (values.len() > 1).then(|| {
                format!(
                    "Two values are chosen for slot {}: {}. Paxos says this never happens.",
                    slot.0,
                    values.join(" and ")
                )
            })
        })
    }

    /// An event step: something a party does on its own.
    fn event(&mut self, label: &str, says: String) {
        let (wire, nodes) = self.story_state();
        self.push(Step {
            message: None,
            wire,
            nodes,
            kind: "event".to_string(),
            from: None,
            to: None,
            label: label.to_string(),
            phase: None,
            reply: false,
            stage: None,
            says,
            notes: Vec::new(),
            fields: Vec::new(),
            voice: String::new(),
            state: self.state(),
            chosen: self.chosen(),
            tally: None,
            logs: self.logs(),
            broken: None,
        });
    }

    /// The wire and the typed state of each lane after a step; the durable
    /// facts move on to this step's.
    fn story_state(&mut self) -> (Vec<Flight>, Vec<NodeState>) {
        let durable = self.durable();
        let was = std::mem::replace(&mut self.durable, durable.clone());
        let mut nodes = self.lane_nodes(&durable);
        for ((node, was), now) in nodes.iter_mut().zip(&was).zip(&durable) {
            node.writes = was.writes(now, true);
        }
        let wire = self
            .wire
            .iter()
            .map(|wired| {
                let view = message_view(
                    wired.id,
                    wired.from.number(),
                    wired.to.number(),
                    0,
                    &wired.message,
                    None,
                );
                Flight {
                    id: wired.id,
                    from: wired.from.lane(),
                    to: wired.to.lane(),
                    phase: view.phase.clone(),
                    label: message_label(&view, true),
                    fan: wired.fan,
                }
            })
            .collect();
        (wire, nodes)
    }

    /// What each lane holds on disk, in lane order: an acceptor's promise
    /// and votes. The other roles hold nothing on disk in this driver.
    pub(crate) fn durable(&self) -> Vec<Durable> {
        parties()
            .into_iter()
            .map(|who| match who {
                Who::Node(id) => {
                    let acceptor = self.nodes[usize::try_from(id).expect("small")].acceptor();
                    Durable {
                        alive: true,
                        promise: Some(show_ballot(acceptor.promised()))
                            .filter(|promised| promised != words::NO_BALLOT),
                        votes: acceptor
                            .records()
                            .iter()
                            .map(|(slot, (ballot, command))| {
                                (slot.0, (show_ballot(*ballot), value_text(command)))
                            })
                            .collect(),
                        chosen: std::collections::BTreeSet::new(),
                        registrations: BTreeMap::new(),
                    }
                }
                other => Durable {
                    alive: self.up(other),
                    ..Durable::default()
                },
            })
            .collect()
    }

    /// The typed state of each lane, in lane order, from its durable facts.
    pub(crate) fn lane_nodes(&self, durable: &[Durable]) -> Vec<NodeState> {
        parties()
            .into_iter()
            .zip(durable)
            .map(|(who, facts)| match who {
                Who::Node(id) => {
                    let node = &self.nodes[usize::try_from(id).expect("small")];
                    let role = match show_role(node.role()) {
                        RoleView::Leader => "leader",
                        RoleView::Candidate => "candidate",
                        RoleView::Follower => "follower",
                    };
                    NodeState {
                        alive: true,
                        role: Some(role.to_string()),
                        ballot: Some(show_ballot(node.ballot())),
                        promise: facts.promise.clone(),
                        holes: story::holes(0, facts.votes.keys().copied()),
                        ..NodeState::default()
                    }
                }
                other => NodeState {
                    alive: self.up(other),
                    ..NodeState::default()
                },
            })
            .collect()
    }

    /// The votes the receiver of an `Accepted` holds for its slot.
    fn count(&mut self, from: Who, to: Who, message: &Message) -> Option<Tally> {
        let Message::Accepted { ballot, slot, .. } = message else {
            return None;
        };
        let Who::Node(acceptor) = from else {
            return None;
        };
        let ballot_text = show_ballot(*ballot);
        let key = (to.lane(), ballot_text.clone(), *slot);
        let heard = self.heard.entry(key).or_default();
        heard.insert(NodeId(acceptor));
        // A colocated leader votes for its own round without a message.
        if let Who::Node(leader) = to {
            heard.insert(NodeId(leader));
        }
        let votes = heard.clone();
        let acceptors = self.nodes[0].acceptors().clone();
        let members: Vec<String> = parties()
            .into_iter()
            .filter(|who| matches!(who, Who::Node(id) if votes.contains(&NodeId(*id))))
            .map(Who::lane)
            .collect();
        Some(Tally {
            what: "votes".to_string(),
            at: to.lane(),
            ballot: ballot_text,
            slot: Some(slot.0),
            members,
            need: format!("{} of {}", NODES.len() / 2 + 1, NODES.len()),
            quorum: acceptors.has_phase2_quorum(&votes),
            line: None,
        })
    }

    /// A few short lines per lane, in lane order.
    fn state(&self) -> Vec<Vec<String>> {
        parties()
            .into_iter()
            .map(|who| match who {
                Who::Node(id) => self.node_lines(id),
                Who::Proxy(id) => self.proxy_lines(id),
                Who::Replica(rank) => {
                    let index = usize::try_from(rank).expect("small");
                    let replica = self.replicas.get(index);
                    let mut lines = vec![learned(
                        replica.and_then(|replica| replica.replica().chosen_index()),
                    )];
                    lines.extend(replica.map_or_default(|replica| {
                        waiting(replica)
                            .into_iter()
                            .map(|slot| format!("holds slot {}, waits", slot.0))
                            .collect::<Vec<_>>()
                    }));
                    lines.extend(self.reads[index].iter().cloned());
                    lines
                }
                Who::Batcher => match self.batcher.pending() {
                    0 => vec!["empty".to_string()],
                    1 => vec!["1 write".to_string()],
                    n => vec![format!("{n} writes")],
                },
            })
            .collect()
    }

    fn node_lines(&self, id: u64) -> Vec<String> {
        let node = &self.nodes[usize::try_from(id).expect("small")];
        // Short lines: on a phone eight cards share the width.
        let mut lines = Vec::new();
        if node.is_leader() {
            lines.push(format!("leader {}", show_ballot(node.ballot())));
        }
        lines.push(match node.replica().chosen_index() {
            Some(slot) => format!("chosen to slot {}", slot.0),
            None => "nothing chosen".to_string(),
        });
        for (slot, _) in node.delegated_rounds() {
            lines.push(format!("slot {} out", slot.0));
        }
        lines
    }

    fn proxy_lines(&self, id: u64) -> Vec<String> {
        let Some(proxy) = &self
            .proxies
            .get(usize::try_from(id).expect("small"))
            .and_then(Option::as_ref)
        else {
            return vec![if self.split() { "down" } else { "" }.to_string()];
        };
        let pending = proxy.pending_rounds();
        let mut lines: Vec<String> = (0..SLOTS)
            .map(Slot)
            .filter(|slot| pending.iter().any(|(held, _)| held == slot))
            .map(|slot| format!("counts slot {}", slot.0))
            .collect();
        if lines.is_empty() {
            lines.push("idle".to_string());
        }
        let decided = proxy.counters().decided;
        if decided > 0 {
            lines.push(format!("decided {decided}"));
        }
        lines
    }

    /// The log of each lane, in lane order.
    pub(crate) fn logs(&self) -> Vec<Vec<LogCell>> {
        parties()
            .into_iter()
            .map(|who| match who {
                Who::Node(id) => {
                    let node = &self.nodes[usize::try_from(id).expect("small")];
                    node.acceptor()
                        .records()
                        .iter()
                        .map(|(slot, (_, command))| {
                            cell(*slot, command, node.chosen_at(*slot).is_some())
                        })
                        .collect()
                }
                Who::Replica(rank) => self
                    .replicas
                    .get(usize::try_from(rank).expect("small"))
                    .map_or_default(|replica| {
                        (0..SLOTS)
                            .map(Slot)
                            .filter_map(|slot| {
                                replica
                                    .chosen_at(slot)
                                    .map(|command| cell(slot, command, true))
                            })
                            .collect()
                    }),
                Who::Proxy(_) | Who::Batcher => Vec::new(),
            })
            .collect()
    }

    /// What the acceptors hold chosen: `slot 0 = alpha`.
    fn chosen(&self) -> Vec<String> {
        let mut chosen: BTreeMap<Slot, String> = BTreeMap::new();
        for node in &self.nodes {
            for slot in (0..SLOTS).map(Slot) {
                if let Some(command) = node.chosen_at(slot) {
                    chosen.insert(slot, value_text(command));
                }
            }
        }
        chosen
            .into_iter()
            .map(|(slot, value)| format!("slot {} = {value}", slot.0))
            .collect()
    }

    /// The client (or the batcher) hands node 0 a write.
    fn write(&mut self, records: &[&str], delegation: Delegation) -> Slot {
        self.try_write(records, delegation)
            .unwrap_or_else(|result| panic!("the leader admits the write: {result:?}"))
    }

    /// Hand node 0 a write; the core's answer when it does not admit it.
    fn try_write(
        &mut self,
        records: &[&str],
        delegation: Delegation,
    ) -> Result<Slot, ProposeResult> {
        let request = Request::anonymous(Op::Write(write_of(records)));
        self.try_propose(vec![request], delegation)
    }

    /// Hand node 0 a batch of requests; the core's answer when it does not
    /// admit it.
    fn try_propose(
        &mut self,
        requests: Vec<Request>,
        delegation: Delegation,
    ) -> Result<Slot, ProposeResult> {
        let result = self.nodes[0].propose_in(requests, None, delegation);
        let ProposeResult::Accepted(slot) = result else {
            return Err(result);
        };
        self.drain(Who::Node(0));
        Ok(slot)
    }

    /// A client writes `value` to node 0.
    fn client_writes(&mut self, value: &str) -> Slot {
        self.try_client_writes(value)
            .unwrap_or_else(|result| panic!("the leader admits the write: {result:?}"))
    }

    /// A client writes `value` to node 0; the core's answer when node 0 does
    /// not admit it.
    fn try_client_writes(&mut self, value: &str) -> Result<Slot, ProposeResult> {
        let delegation = if self.split() {
            Delegation::Auto
        } else {
            Delegation::Colocated
        };
        let slot = self.try_write(&[value], delegation)?;
        let says = if self.split() {
            let proxy = self.proxy_of(slot);
            format!(
                "A client writes {value}. Node 0 gives it slot {}. Slot {} goes to proxy leader {} \
                 (slot plus the ballot's round, mod {PROXIES}).",
                slot.0, slot.0, proxy.0
            )
        } else {
            format!(
                "A client writes {value}. Node 0 gives it slot {} and sends the Accepts itself.",
                slot.0
            )
        };
        self.event(&format!("the client writes {value}"), says);
        Ok(slot)
    }

    /// Two writers send to the batcher, which sends one write to node 0.
    fn batch(&mut self, writes: &[(u64, &str)]) {
        for (writer, value) in writes {
            let request = Request {
                client: ClientId(*writer),
                id: RequestId(1),
                reply_to: paros_consensus::journal::ClientAddress::default(),
                op: Op::Write(write_of(&[value])),
            };
            let flushed = self.batcher.push(JournalId::UNSET, request);
            let says = if flushed.is_empty() {
                format!(
                    "Writer {writer} sends {value} to the batcher. The batcher waits for more writes."
                )
            } else {
                format!(
                    "Writer {writer} sends {value} to the batcher. The batcher now holds enough \
                     writes, so it sends them as one write."
                )
            };
            self.event(&format!("writer {writer} writes {value}"), says);
            for batch in flushed {
                self.send_batch(batch);
            }
        }
    }

    /// The batcher's batch reaches the leader, which proposes it in one
    /// slot.
    fn send_batch(&mut self, batch: Batch) {
        let mut records = Vec::new();
        let mut writers = Vec::new();
        for request in &batch.requests {
            let text = value_text(&Command::single(request.clone()));
            writers.push(format!("writer {}: {text}", request.client.0));
            records.push(text);
        }
        let slot = self
            .try_propose(batch.requests.clone(), Delegation::Auto)
            .unwrap_or_else(|result| panic!("the leader admits the batch: {result:?}"));
        let proxy = self.proxy_of(slot);
        let (wire, nodes) = self.story_state();
        self.push(Step {
            message: None,
            wire,
            nodes,
            kind: "deliver".to_string(),
            from: Some(Who::Batcher.lane()),
            to: Some(Who::Node(0).lane()),
            label: format!("Batch · {} writes", batch.requests.len()),
            phase: Some("other".to_string()),
            reply: false,
            stage: Some(Stage {
                title: "Batch".to_string(),
                about: "The batcher puts the writes of many writers in one batch. The leader \
                        gives the whole batch one slot, so one round of Phase 2 chooses all \
                        of them. The replicas then run each write alone."
                    .to_string(),
            }),
            says: format!(
                "The batcher sends {} as one batch. Node 0 gives it one slot, slot {}, and \
                 hands it to proxy leader {}.",
                records.join(" and "),
                slot.0,
                proxy.0
            ),
            notes: Vec::new(),
            fields: vec![
                Field {
                    name: "records".to_string(),
                    value: records.join(", "),
                },
                Field {
                    name: "write of each writer".to_string(),
                    value: writers.join("; "),
                },
            ],
            voice: format!("Please write {} in one slot.", records.join(" and ")),
            state: self.state(),
            chosen: self.chosen(),
            tally: None,
            logs: self.logs(),
            broken: None,
        });
        self.batch = Some((batch, Some(slot)));
    }

    /// The replica of the batch's slot runs each write alone and sends the
    /// results to an unbatcher, which answers each writer.
    fn unbatch(&mut self) {
        let (batch, slot) = self.batch.take().expect("a batch was sent");
        let slot = slot.expect("the batch has a slot");
        let outcomes = self.nodes[0]
            .replica()
            .outcomes_at(slot)
            .expect("the leader applied the batch");
        let committed = Committed {
            slot,
            ballot: self.nodes[0].ballot(),
            command: Command::Batch(batch.requests),
            outcomes,
        };
        let results = ResultBatch {
            unbatcher: Some(UnbatcherId(0)),
            slot,
            replies: replies_of(&committed),
        };
        let answers: Vec<String> = Unbatcher::scatter(results)
            .into_iter()
            .map(|reply| {
                let Outcome::Accepted { seq, count } = reply.outcome else {
                    panic!("the journal accepts each write of the batch");
                };
                let writer = reply.client.0;
                if count == 1 {
                    format!("writer {writer} gets position {}", seq.0)
                } else {
                    format!(
                        "writer {writer} gets positions {} to {}",
                        seq.0,
                        seq.0 + count - 1
                    )
                }
            })
            .collect();
        let replier = ReplicaId::replier_of(slot, REPLICAS).expect("the run has replicas");
        self.event(
            "the unbatcher answers each writer",
            format!(
                "Slot {} is chosen. Replica {} (slot mod {REPLICAS}) runs each write of the \
                 batch alone and sends the results to the unbatcher, which answers each \
                 writer: {}.",
                slot.0,
                replier.0,
                answers.join(", ")
            ),
        );
    }

    /// Proxy leader `proxy` has a bug: it sends a `Commit` for `slot` with
    /// `value` to the replicas before a majority voted. `ProxyLeader` sends a
    /// `Commit` only on a Phase-2 quorum, so the driver writes this one; the
    /// replicas that learn it are the shipped code.
    fn forge_commit(&mut self, proxy: u64, slot: Slot, value: &str) {
        let message = Message::Commit {
            from: paros_consensus::contract::Party::Proxy(ProxyId(proxy)),
            ballot: self.nodes[0].ballot(),
            slot,
            command: Command::single(Request::anonymous(Op::Write(write_of(&[value])))),
        };
        let fan = self.next_id;
        for rank in 0..REPLICAS as u64 {
            self.wire.push_back(Wired {
                id: self.next_id,
                fan,
                from: Who::Proxy(proxy),
                to: Who::Replica(rank),
                message: message.clone(),
            });
            self.next_id += 1;
        }
        self.event(
            &format!("proxy leader {proxy} commits after one vote"),
            format!(
                "Proxy leader {proxy} has one vote of three for slot {}, and it sends a Commit \
                 to the replicas anyway. paros has no such path: the driver writes this \
                 Commit, as a proxy leader with this bug would.",
                slot.0
            ),
        );
    }

    /// Open a beat of the story at the next step.
    fn story(&mut self, says: &str) -> &mut Self {
        self.beats.open(self.steps.len(), says);
        self
    }

    /// End the open beat with a choice.
    fn choice(&mut self, label: &str, run: &str, beat: usize) -> &mut Self {
        self.beats.choice(label, run, beat);
        self
    }

    /// Ask a question before the open beat plays.
    fn ask(&mut self, asks: &str, answers: &[&str], right: usize, why: &str) -> &mut Self {
        self.beats.ask(asks, answers, right, why);
        self
    }

    /// Ask what went wrong in the open beat, after it played: the "find the
    /// bug" question of the "Break the rule" run.
    fn find(&mut self, asks: &str, answers: &[&str], right: usize, why: &str) -> &mut Self {
        self.beats.find(asks, answers, right, why);
        self
    }

    /// Pin the right answer of a question to the run: the trace stops when
    /// the core no longer does what the answer says.
    ///
    /// # Panics
    ///
    /// When `fact` does not hold.
    fn holds(&mut self, fact: impl Fn(&Self) -> bool, says: &str) -> &mut Self {
        assert!(fact(self), "the run no longer shows that {says}");
        self
    }

    /// Mark the run as a tour run: chapter `chapter` of the tour plays it,
    /// under `title` (`tests/paxos_tour.rs` holds it to the rules of the
    /// tour).
    fn tour(&mut self, chapter: &str, title: &str) -> &mut Self {
        assert!(self.tour.is_none(), "a run is in one chapter");
        self.tour = Some(story::Tour {
            chapter: chapter.to_string(),
            title: title.to_string(),
        });
        self
    }

    /// Link the open beat to `run`, the run of the page that goes deeper.
    fn more(&mut self, run: &str) -> &mut Self {
        self.beats.more(run);
        self
    }

    /// Make the lanes of `who` appear at the open beat.
    fn enter(&mut self, who: &[Who]) -> &mut Self {
        let lanes: Vec<String> = who.iter().map(|who| who.lane()).collect();
        let lanes: Vec<&str> = lanes.iter().map(String::as_str).collect();
        self.beats.enter(&lanes);
        self
    }

    /// End a run: a screen that goes back to the list of runs.
    fn back(&mut self, says: &str) {
        self.story(says).choice("Choose another case", "base", TURN);
    }

    /// The leader's beat: one tick. A leader sends no `Accept` again.
    fn leader_beats(&mut self) {
        self.nodes[0].tick();
        self.drain(Who::Node(0));
    }

    /// Replica 0's log stalled: its `Recover` reaches node 0 at node 0's
    /// ballot and first unchosen slot, and node 0 opens a new round.
    fn recover(&mut self) -> Slot {
        let leader = &mut self.nodes[0];
        let ballot = leader.ballot();
        let slot = leader
            .hard_state()
            .chosen_index
            .map_or(Slot(0), |chosen| Slot(chosen.0 + 1));
        leader.step(Message::Recover {
            from: NodeId(REPLICA_BASE),
            ballot,
            slot,
        });
        self.drain(Who::Node(0));
        slot
    }

    /// Node 0 campaigns again at a new ballot: its election timer fired
    /// while its round still waited for promises.
    fn campaign_again(&mut self) {
        self.nodes[0].campaign();
        self.drain(Who::Node(0));
    }

    /// The proxy leader to which node 0 handed the open round of `slot`.
    fn proxy_of(&self, slot: Slot) -> ProxyId {
        let rounds = self.nodes[0].delegated_rounds();
        let round = rounds.into_iter().find(|(at, _)| *at == slot);
        round.expect("node 0 handed the slot to a proxy leader").1
    }

    fn finish(mut self, id: &str, label: &str) -> Scenario {
        let mut stages: Vec<Option<Stage>> =
            self.steps.iter().map(|step| step.stage.clone()).collect();
        crate::steps::fill_stages(&mut stages);
        for (step, stage) in self.steps.iter_mut().zip(stages) {
            step.stage = stage;
        }
        let chapters = self
            .steps
            .iter()
            .enumerate()
            .filter(|(_, step)| step.kind == "event")
            .map(|(at, step)| Chapter {
                title: step.label.clone(),
                at: at + 1,
            })
            .collect();
        let mut outcome = self.chosen().join(", ");
        if outcome.is_empty() {
            outcome = "no chosen slot".to_string();
        }
        let outcome = if self.split() {
            let learned: Vec<String> = self
                .replicas
                .iter()
                .enumerate()
                .map(|(rank, replica)| {
                    format!(
                        "replica {rank} {}",
                        learned(replica.replica().chosen_index())
                    )
                })
                .collect();
            format!("Chosen: {outcome}. {}.", cap(&learned.join(", ")))
        } else {
            format!("Chosen: {outcome}.")
        };
        let outcome = match self.broken() {
            Some(broken) => format!("{broken} {outcome}"),
            None => outcome,
        };
        Scenario {
            chapters,
            id: id.to_string(),
            label: label.to_string(),
            fork: 0,
            outcome,
            start: self.start,
            start_logs: self.start_logs,
            start_nodes: self.start_nodes,
            start_wire: Vec::new(),
            beats: self.beats.finish(self.steps.len()),
            lanes: None,
            grid: None,
            steps: self.steps,
            tour: self.tour,
        }
    }
}

/// The chosen slots a replica holds above its chosen prefix: it learned
/// them out of order, and it applies them only once the slots below are
/// chosen too.
fn waiting(replica: &ReplicaNode) -> Vec<Slot> {
    let prefix = replica.replica().chosen_index();
    replica
        .replica()
        .chosen()
        .iter()
        .copied()
        .filter(|slot| prefix.is_none_or(|prefix| *slot > prefix))
        .collect()
}

/// An unfenced write of `records`.
fn write_of(records: &[&str]) -> Entry {
    Entry {
        leader: paros_consensus::journal::LeaderUuid::UNSET,
        seq: Seq(0),
        records: records
            .iter()
            .map(|record| Value::from(record.as_bytes().to_vec()))
            .collect(),
    }
}

fn learned(index: Option<Slot>) -> String {
    match index {
        Some(slot) => format!("learned to slot {}", slot.0),
        None => "learned nothing".to_string(),
    }
}

fn cell(slot: Slot, command: &Command, chosen: bool) -> LogCell {
    let control = crate::paxos::view::control_kind(command).is_some();
    LogCell {
        slot: slot.0,
        value: if matches!(command, Command::Noop) {
            "no-op".to_string()
        } else {
            value_text(command)
        },
        state: if chosen { "chosen" } else { "accepted" }.to_string(),
        control,
    }
}

/// `node 0` → `Node 0`.
fn cap(text: &str) -> String {
    let mut chars = text.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

/// One plain sentence on what a message does, from its variant and its two
/// parties.
fn says(from: Who, to: Who, message: &Message) -> String {
    let (sender, receiver) = (cap(&from.name()), to.name());
    match message {
        Message::Accept { slot, command, .. } if matches!(to, Who::Proxy(_)) => format!(
            "{sender} gives slot {} ({}) to {receiver}. The proxy leader sends the Accepts and \
             counts the votes, so {} does not.",
            slot.0,
            value_text(command),
            from.name()
        ),
        Message::Accept { slot, command, .. } => format!(
            "{sender} asks {receiver} to vote for {} in slot {}.",
            value_text(command),
            slot.0
        ),
        Message::Accepted { slot, .. } => {
            format!("{sender} votes for slot {} and tells {receiver}.", slot.0)
        }
        Message::Nack { .. } => format!("{sender} refuses: it promised a higher ballot."),
        Message::Prepare { ballot, .. } => format!(
            "{sender} asks {receiver} to promise ballot {}.",
            show_ballot(*ballot)
        ),
        Message::Promise { ballot, .. } => format!(
            "{sender} promises ballot {} to {receiver}.",
            show_ballot(*ballot)
        ),
        Message::Commit { slot, command, .. } if matches!(to, Who::Replica(_)) => format!(
            "{sender} tells {receiver} that slot {} is chosen. The replica learns {}, and it \
             votes on nothing.",
            slot.0,
            value_text(command)
        ),
        Message::Commit { slot, .. } => {
            format!("{sender} tells {receiver} that slot {} is chosen.", slot.0)
        }
        Message::Heartbeat { .. } => {
            format!("{sender} tells {receiver} that it leads and how far the log is chosen.")
        }
        Message::HeartbeatAck { .. } | Message::ProxyHeartbeatAck { .. } => {
            format!("{sender} answers the beat.")
        }
        Message::ChosenWatermark { watermark, .. } => format!(
            "{sender} tells {receiver} that it holds every slot below slot {}.",
            watermark.0
        ),
        Message::PreRead { .. } => {
            format!("{sender} asks {receiver} for the highest slot that it voted in.")
        }
        Message::Read { .. } => {
            format!("{sender} asks {receiver} to serve the read once it executed that slot.")
        }
        Message::ReadRefused { .. } => {
            format!("{sender} refuses the read: it reads on a newer basis.")
        }
        Message::PreReadAck { watermark, .. } => match watermark {
            Some(slot) => format!("{sender} answers: slot {}.", slot.0),
            None => format!("{sender} answers: no slot yet."),
        },
        Message::CatchUpRequest { .. } => {
            format!("{sender} asks {receiver} for the chosen slots that it does not have.")
        }
        Message::CatchUpResponse { .. } => {
            format!("{sender} sends {receiver} the chosen slots that it asked for.")
        }
        _ => content::node_message(message, true).voice,
    }
}

/// The base run: two writes, one through each proxy leader, then the
/// screen of choices.
fn base() -> Scenario {
    let mut run = Run::new(Layout::Compartmentalized);
    run.story(
        "Node 0 leads three acceptors. Beside them run two proxy leaders, two replicas and a \
         batcher. Each one is its own process.",
    );
    run.story(
        "The client writes alpha. Node 0 only gives it a slot and hands it to a proxy leader: \
         slot 0 goes to proxy leader 1.",
    );
    run.client_writes("alpha");
    run.settle(|_, _, _| false);
    run.story(
        "Proxy leader 0 takes slot 1. It sends the Accepts to the whole majority, counts the \
         votes and tells every learner. The replicas learn the log and vote on nothing.",
    );
    run.client_writes("bravo");
    run.settle(|_, _, _| false);
    run.story("Node 0 sent one message for each write. The proxies did the rest.");
    run.story("A proxy leader casts no vote, and a replica runs no command: they move work.");
    run.story("Now choose a case.")
        .choice("Before: the leader does all the work", "colocated", 0)
        .choice("Two writers, one slot", "batcher", 0)
        .choice("A read with no leader", "read", 0)
        .choice("A proxy leader crashes", "proxy-crash", 0)
        .choice("A vote to a proxy is lost", "lost-vote", 0)
        .choice("A proxy meets a newer ballot", "proxy-nack", 0)
        .choice("Break the rule: commit after one vote", "break-the-rule", 0);
    run.finish("base", "Proxy leaders and replicas")
}

/// The same two writes on the colocated deployment.
fn colocated() -> Scenario {
    let mut run = Run::new(Layout::Colocated);
    run.story("The same two writes, with no proxy leader and no replica.");
    run.story("Node 0 sends every Accept and counts every vote for alpha.");
    run.client_writes("alpha");
    run.settle(|_, _, _| false);
    run.story("The same again for bravo. Every message of every write passes node 0.");
    run.client_writes("bravo");
    run.settle(|_, _, _| false);
    run.back("One machine sets the throughput of the journal. The split moves that work off it.");
    run.finish("colocated", "Before: the leader does all the work")
}

/// Two writers through the batcher: one slot for both.
fn batched() -> Scenario {
    let mut run = Run::new(Layout::Compartmentalized);
    run.story("Two writers send to the batcher. It holds the writes until it has enough.");
    run.batch(&[(1, "alpha"), (2, "bravo")]);
    run.story("One slot and one round of Phase 2 choose both writes.")
        .ask(
            "The batcher holds two writes. How many slots of the log do they take?",
            &[
                "One slot",
                "Two slots, one for each write",
                "No slot until a third write comes",
            ],
            0,
            "The batcher sends the two writes as one command, so node 0 gives them one slot.",
        );
    run.settle(|_, _, _| false);
    run.holds(|run| run.chosen().len() == 1, "two writes take one slot");
    run.story("The batcher cuts the answer: each writer gets its own positions.");
    run.unbatch();
    run.back("A batch costs the leader one slot for many writes.");
    run.finish("batcher", "Two writers, one slot (batcher)")
}

/// A replica reads with no leader.
fn read() -> Scenario {
    let mut run = Run::new(Layout::Compartmentalized);
    run.story("alpha is chosen at slot 0, as in the first story.");
    run.client_writes("alpha");
    run.settle(|_, _, _| false);
    run.story(
        "A client reads from replica 1. The client's reader asks each acceptor for the \
         highest slot that it voted in, then sends the read to replica 1.",
    )
    .ask(
        "A client reads from replica 1. Who must confirm the read?",
        &[
            "Node 0, because it leads",
            "A majority of acceptors, with no leader",
            "Replica 0, the other replica",
        ],
        1,
        "A leaderless read asks a majority of acceptors. Node 0 answers as one acceptor only.",
    );
    run.client_read(1, 1);
    run.event(
        "replica 1 reads",
        "A client reads from replica 1. Its reader asks the acceptors for the highest slot \
         that each one voted in. Node 0 answers as an acceptor only: no leader confirms \
         the read."
            .to_string(),
    );
    run.settle(|_, _, _| false);
    run.back(
        "The reader sends the read to replica 1 at the highest slot a majority names. The \
         replica serves it once it executed that slot. No leader helps.",
    );
    run.finish("read", "A read with no leader")
}

/// A proxy leader crashes holding a slot; a new round of the leader heals
/// it.
fn proxy_crash() -> Scenario {
    let mut run = Run::new(Layout::Compartmentalized);
    run.story("alpha is chosen at slot 0, as in the first story.");
    run.client_writes("alpha");
    run.settle(|_, _, _| false);
    run.story(
        "Proxy leader 0 crashes. It holds nothing on disk, so nothing is lost with it. Slot 1 \
         goes to it, and the write is lost.",
    );
    run.proxies[0] = None;
    run.event(
        "proxy leader 0 crashes",
        "Proxy leader 0 crashes. It holds nothing on disk, so nothing is lost with it.".to_string(),
    );
    let slot = run.client_writes("bravo");
    run.settle(|_, _, _| false);
    run.story(&format!(
        "Node 0 sends slot {} to no proxy leader again. A replica sees the slot stall and asks \
         node 0 for a new round.",
        slot.0
    ))
    .ask(
        "Proxy leader 0 is dead and held slot 1. What happens to bravo?",
        &[
            "bravo is lost for good",
            "A new round of node 0 proposes slot 1 again",
            "An acceptor sends the Accepts in place of the proxy",
        ],
        1,
        "A stalled log asks the leader for a new round. Its Phase 1 finds the slot, and the \
         new round proposes it again. An acceptor only votes.",
    );
    let stalled = run.recover();
    run.event(
        "replica 0 asks for a new round",
        format!(
            "Replica 0's log stalled at slot {}. It sends Recover to node 0, which campaigns at a \
             new ballot.",
            stalled.0
        ),
    );
    run.settle(|_, _, _| false);
    run.holds(
        |run| run.chosen().iter().any(|line| line == "slot 1 = bravo"),
        "bravo is chosen at slot 1 after the new round",
    );
    run.back("A dead proxy costs one new round, never a value.");
    run.finish("proxy-crash", "What if a proxy leader crashes?")
}

/// The votes for slot 0 are lost on their way to proxy leader 1. The proxy
/// has no timer and sends nothing again: a replica sees the slot stall, and
/// a new round of the leader heals it.
fn lost_vote() -> Scenario {
    let mut run = Run::new(Layout::Compartmentalized);
    run.story(
        "The client writes alpha, and proxy leader 1 sends the Accepts. Every vote is lost on \
         its way back.",
    );
    run.client_writes("alpha");
    run.settle(|_, to, message| matches!(message, Message::Accepted { .. }) && to == Who::Proxy(1));
    run.story(
        "Proxy leader 1 has no timer, so it sends nothing again. Replica 0 sees slot 0 stall \
         and asks node 0 for a new round.",
    )
    .ask(
        "No vote reached proxy leader 1. What heals slot 0?",
        &[
            "Proxy leader 1 sends the same Accepts again",
            "A new round of node 0 proposes slot 0 again",
            "The acceptors send their votes to the replicas",
        ],
        1,
        "A proxy leader keeps no timer. A stalled log asks the leader for a new round, and its \
         Phase 1 finds the votes.",
    );
    let stalled = run.recover();
    run.event(
        "replica 0 asks for a new round",
        format!(
            "Replica 0's log stalled at slot {}. It sends Recover to node 0, which campaigns at a \
             new ballot.",
            stalled.0
        ),
    );
    run.settle(|_, _, _| false);
    run.holds(
        |run| run.chosen().iter().any(|line| line == "slot 0 = alpha"),
        "the new round chooses alpha",
    );
    run.back("A lost vote costs one new round. Phase 1 finds the votes, so alpha stays.");
    run.finish("lost-vote", "What if a vote to a proxy is lost?")
}

/// Node 1 wins a newer ballot behind the back of node 0 and of the proxy
/// leaders (one that hears a newer leader drops an older Accept). The proxy's
/// Accepts at the old ballot are refused: each acceptor sends its Nack to
/// node 0, and node 0 stops leading.
fn proxy_nack() -> Scenario {
    let mut run = Run::new(Layout::Compartmentalized);
    run.story(
        "Node 1 starts an election, and node 0 and the proxy leaders do not hear of it. Nodes 1 \
         and 2 promise the newer ballot.",
    );
    run.nodes[1].set_election_timeout(1);
    run.nodes[1].tick();
    run.drain(Who::Node(1));
    run.event(
        "node 1 starts an election",
        "Node 1 starts an election with a newer ballot.".to_string(),
    );
    run.settle(|from, to, _| {
        from == Who::Node(0) || to == Who::Node(0) || matches!(to, Who::Proxy(_))
    });
    run.story(
        "Node 0 still thinks it leads. The client writes alpha, and proxy leader 1 sends the \
         Accepts at the old ballot.",
    );
    run.client_writes("alpha");
    run.settle_before(
        |_, _, _| false,
        |message| matches!(message, Message::Nack { .. }),
    );
    run.story(
        "Nodes 1 and 2 promised the newer ballot, so they refuse with a Nack. Each Nack goes \
         to node 0, the leader that the Accept names, and node 0 stops leading.",
    )
    .ask(
        "Nodes 1 and 2 promised a newer ballot. What happens to the Accepts at the old ballot?",
        &[
            "Nodes 1 and 2 vote for alpha anyway",
            "They refuse, and node 0 stops leading",
            "The proxy sends the Accepts again at the newer ballot",
        ],
        1,
        "A promise forbids a vote at a lower ballot. The Nack goes to the leader, never to the \
         proxy.",
    );
    run.settle(|_, _, _| false);
    run.holds(
        |run| !run.nodes[0].is_leader(),
        "the acceptors' Nack demotes node 0",
    );
    run.back(
        "The proxy votes on nothing. Its round never decides, and the leader learns from the \
         acceptors that it lost.",
    );
    run.finish("proxy-nack", "What if a proxy meets a newer ballot?")
}

/// Break the rule: proxy leader 1 sends a `Commit` after one vote of three.
/// The replicas learn alpha, and the acceptors later choose bravo for the
/// same slot.
fn break_the_rule() -> Scenario {
    let mut run = Run::new(Layout::Compartmentalized);
    run.story(
        "The rule: a proxy leader sends a Commit only when a majority of the acceptors voted. \
         Here proxy leader 1 breaks it.",
    );
    run.story(
        "The client writes alpha at slot 0. Proxy leader 1 sends the Accepts, and only node 0 \
         gets one.",
    );
    run.client_writes("alpha");
    run.settle(|_, to, message| {
        matches!(message, Message::Accept { .. }) && matches!(to, Who::Node(id) if id != 0)
    });
    run.holds(
        |run| run.chosen().is_empty(),
        "one vote of three chooses nothing",
    );
    run.story("Proxy leader 1 sends a Commit for alpha to the replicas after one vote.");
    run.forge_commit(0, Slot(0), "alpha");
    run.settle(|_, _, _| false);
    run.holds(
        |run| {
            run.replicas
                .iter()
                .all(|replica| replica.replica().chosen_index() == Some(Slot(0)))
        },
        "both replicas learn alpha at slot 0",
    );
    run.story(
        "Node 2 starts an election. Node 0 and the replicas are cut off. Nodes 1 and 2 never \
         voted for alpha, so node 2 never hears of it.",
    );
    run.nodes[2].set_election_timeout(1);
    run.nodes[2].tick();
    run.drain(Who::Node(2));
    run.event(
        "node 2 starts an election",
        "Node 2 starts an election with a newer ballot.".to_string(),
    );
    let cut_off = |from: Who, to: Who, _: &Message| {
        [from, to]
            .iter()
            .any(|who| *who == Who::Node(0) || matches!(who, Who::Replica(_)))
    };
    run.settle(cut_off);
    run.holds(|run| run.nodes[2].is_leader(), "node 2 leads");
    run.story("The client writes bravo to node 2. It goes to slot 0, and nodes 1 and 2 choose it.")
        .find(
            "The replicas hold alpha at slot 0, and the acceptors chose bravo there. What broke \
             Paxos?",
            &[
                "Node 2 did not wait for node 0",
                "Proxy leader 1 sent a Commit after one vote of three",
                "Node 2 gave bravo a slot that alpha held",
            ],
            1,
            "Only node 0 voted for alpha, so alpha was not chosen, and slot 0 was free. The \
             bug is the Commit: a replica trusts it, because it counts no vote of its own.",
        );
    let result = run.nodes[2].propose_in(
        vec![Request::anonymous(Op::Write(write_of(&["bravo"])))],
        None,
        Delegation::Colocated,
    );
    assert_eq!(
        result,
        ProposeResult::Accepted(Slot(0)),
        "node 2 gives bravo slot 0"
    );
    run.drain(Who::Node(2));
    run.event(
        "the client writes bravo",
        "A client writes bravo to node 2. Node 2 gives it slot 0 and sends the Accepts itself."
            .to_string(),
    );
    run.settle(cut_off);
    run.holds(
        |run| run.chosen().iter().any(|line| line == "slot 0 = bravo"),
        "the acceptors choose bravo at slot 0",
    );
    run.holds(
        |run| run.broken().is_some(),
        "two values are chosen for slot 0",
    );
    run.back(
        "A proxy leader is safe only because it counts a majority before it commits. A \
         replica learns what it is told and votes on nothing.",
    );
    run.finish("break-the-rule", "Break the rule: commit after one vote")
}

/// The tour run of chapter "Split the leader": one world, no restart. The
/// leader first does all the work; then the replicas, the proxy leaders and
/// the batcher enter one by one and take work off it; then a proxy leader
/// crashes and the leader takes its slot back; then a replica reads with
/// no leader.
fn tour() -> Scenario {
    let mut run = Run::new(Layout::Compartmentalized);
    tour_split(&mut run);
    tour_faults(&mut run);
    run.finish("tour", "Split the leader")
}

/// The first half of the tour run: the leader alone, then each role enters
/// and takes its work.
fn tour_split(run: &mut Run) {
    let replicas = [Who::Replica(0), Who::Replica(1)];
    let proxies = [Who::Proxy(1), Who::Proxy(0)];
    run.tour("compartments", "Split the leader");
    run.replicas_started = false;
    run.story("Node 0 leads three acceptors. It won its election, as in Multi-Paxos.");
    run.story("A client writes alpha. Node 0 sends every Accept itself and counts every vote.");
    let slot = run.write(&["alpha"], Delegation::Colocated);
    run.event(
        "the client writes alpha",
        format!(
            "A client writes alpha. Node 0 gives it slot {} and sends the Accepts itself.",
            slot.0
        ),
    );
    run.settle(|_, _, _| false);
    run.holds(
        |run| run.chosen().iter().any(|line| line == "slot 0 = alpha"),
        "the leader alone chooses alpha",
    );
    run.story("Every message of the write passed node 0. One machine sets the pace of the log.")
        .more("colocated");
    run.story("Two replicas start. On node 0's beat, they ask it for the chosen slots they lack.")
        .enter(&replicas);
    run.replicas_started = true;
    run.leader_beats();
    run.event(
        "node 0 beats",
        "Node 0 beats. It tells every learner that it leads and how far the log is chosen."
            .to_string(),
    );
    run.settle(|_, _, _| false);
    run.holds(
        |run| {
            run.replicas
                .iter()
                .all(|replica| replica.replica().chosen_index() == Some(Slot(0)))
        },
        "both replicas learn alpha",
    );
    run.story("The replicas learn the log and vote on nothing. Reads can go to them.");
    run.story(
        "Two proxy leaders enter. At node 0's ballot 1.0, slot s goes to proxy leader (s + 1) \
         mod 2: the slot plus the ballot's round.",
    )
    .enter(&proxies);
    run.story("A client writes bravo. Node 0 gives it slot 1 and hands it to proxy leader 0.");
    run.client_writes("bravo");
    run.settle_before(
        |_, _, _| false,
        |message| matches!(message, Message::Accepted { .. }),
    );
    run.story("Proxy leader 0 counts the votes. A majority voted, so it tells every learner.")
        .more("base");
    run.settle(|_, _, _| false);
    run.holds(
        |run| run.chosen().iter().any(|line| line == "slot 1 = bravo"),
        "the proxy leader chooses bravo",
    );
    run.story(
        "As the leader, node 0 sent one message for this write. The proxy leader did the rest.",
    );
    run.story("A batcher enters. Two writers send charlie and delta to it.")
        .enter(&[Who::Batcher]);
    run.batch(&[(1, "charlie"), (2, "delta")]);
    run.story("Node 0 gives both writes one slot. One round of Phase 2 chooses both.")
        .more("batcher");
    run.settle(|_, _, _| false);
    run.holds(|run| run.chosen().len() == 3, "two writes take one slot");
    run.story("The batcher cuts the answer, so each writer gets its own position.");
    run.unbatch();
}

/// The second half of the tour run: a proxy leader crashes, and a replica
/// reads with no leader.
fn tour_faults(run: &mut Run) {
    run.story("Now proxy leader 0 crashes. It holds nothing on disk, so nothing is lost.")
        .more("proxy-crash");
    run.proxies[0] = None;
    run.event(
        "proxy leader 0 crashes",
        "Proxy leader 0 crashes. It holds nothing on disk, so nothing is lost with it.".to_string(),
    );
    run.story("A client writes echo. Slot 3 goes to proxy leader 0, and the hand-off is lost.");
    let slot = run.client_writes("echo");
    assert_eq!(slot, Slot(3), "echo takes slot 3, proxy leader 0's");
    run.settle(|_, _, _| false);
    run.story("A replica sees slot 3 stall and asks node 0 for a new round.");
    let stalled = run.recover();
    run.event(
        "replica 0 asks for a new round",
        format!(
            "Replica 0's log stalled at slot {}. It sends Recover to node 0, which campaigns at a \
             new ballot.",
            stalled.0
        ),
    );
    run.story("Node 0's Phase 1 finds slot 3, and the new round proposes echo again.");
    run.settle(|_, _, _| false);
    run.holds(
        |run| run.chosen().iter().any(|line| line == "slot 3 = echo"),
        "echo is chosen after the new round",
    );
    run.story("A dead proxy leader costs one new round, never a value.");
    run.story(
        "A client reads from replica 1. Its reader asks each acceptor for the highest slot it \
         voted in.",
    )
    .more("read");
    run.client_read(1, 1);
    run.event(
        "replica 1 reads",
        "A client reads from replica 1. Its reader asks each acceptor for the highest slot \
         that it voted in."
            .to_string(),
    );
    run.settle_before(
        |_, _, _| false,
        |message| matches!(message, Message::PreReadAck { .. }),
    );
    run.story(
        "A majority answers, and the reader sends the read to replica 1. Replica 1 has \
         learned that far, so it serves the read with no leader.",
    );
    run.settle(|_, _, _| false);
    run.holds(|run| !run.reads[1].is_empty(), "replica 1 serves the read");
    run.story(
        "As the leader, node 0 now only orders the writes. The rest runs on machines that can be added.",
    );
}

/// The page: the compartmentalized deployment and its cases.
pub(super) fn trace() -> Trace {
    super::assemble(
        "compartmentalized",
        lanes(),
        None,
        vec![
            base(),
            colocated(),
            batched(),
            read(),
            proxy_crash(),
            lost_vote(),
            proxy_nack(),
            break_the_rule(),
            tour(),
        ],
    )
}
