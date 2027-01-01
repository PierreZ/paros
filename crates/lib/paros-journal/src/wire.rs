//! The protocol of one journal: the packets between its tasks, and between
//! a handle and a node.
//!
//! The protocol has these calls:
//!
//! - one between nodes: [`Packet::Peer`], a consensus [`Message`], and
//!   the same from a proxy leader to a node (Compartmentalized Paxos
//!   §3.1): [`Packet::FromProxy`];
//! - three to a matchmaker: match, clean up and reconfigure, the three
//!   kinds of [`ToMatchmaker`] in [`Packet::ToMatchmaker`], answered by
//!   [`Packet::FromMatchmaker`]. A node sends the first two; a journal
//!   controller, the one owner of the matchmaker set, runs the handover
//!   and sends the third;
//! - the read of a handle (Compartmentalized Paxos §3.4): the reader of
//!   the handle sends its `PreRead`s and `Read`s in [`Packet::Read`], the
//!   nodes answer the reader in [`Packet::Peer`], and the node that serves
//!   a read answers its page in [`Packet::Answer`];
//! - the calls of an operator that changes the members, [`ClientCall`]
//!   too: read the members, reconfigure, retire, and, to a journal
//!   controller, hand the matchmakers over; and the act of a controller
//!   that tells a node the matchmaker set in force. A network may carry
//!   them as one call;
//! - the feedback of each other task to a journal
//!   controller, and of a matchmaker, or of a controller that passes it on,
//!   to a handle, a batcher or a node that looks for the members:
//!   [`Packet::AskFeedback`], answered by [`Packet::Feedback`];
//! - the request path of Compartmentalized Paxos (§3.3, §4.1, §4.2), for
//!   a write, a set leader and a truncate of a handle: the handle sends a
//!   [`Request`] to a batcher ([`Packet::Submit`]), a
//!   batcher sends a batch to the leader ([`Packet::Propose`]), a node
//!   that does not lead sends it back ([`Packet::NotLeader`]), the leader
//!   sends the results of a slot to an unbatcher ([`Packet::Results`]),
//!   and the unbatcher sends each result to its client
//!   ([`Packet::Reply`]). With no batcher, a handle proposes its request
//!   to a node itself; with no unbatcher, the leader replies to each
//!   client itself.
//!
//! A packet carries the types of paros-consensus as they are. How a packet
//! becomes bytes is the network's choice: the moonpool crate puts it in
//! protobuf messages whose bodies are the consensus types with their
//! `serde` derives. One journal, no tenant, no token.

use std::collections::BTreeMap;

use paros_consensus::contract::feedback::{MatchmakerFeedback, NodeFeedback, ProxyFeedback};
use paros_consensus::contract::reply::{Reply, ResultBatch};
use paros_consensus::contract::write::Bound;
use paros_consensus::journal::{ClientId, JournalView, Request, RequestId, Seq};
use paros_consensus::matchmaker::{FromMatchmaker, ToMatchmaker};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet, ProxyId,
};
use paros_consensus::types::Weigh;
use paros_consensus::{Ballot, Message, NodeId, Slot, Value};

use crate::config::{Address, Place};

/// One packet of the protocol.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Packet {
    /// Call 1: a message from node `from` to a node, or to the reader of a
    /// handle.
    Peer {
        /// The sender.
        from: NodeId,
        /// The message of the core.
        message: Message,
    },
    /// A request from a node or a controller to a matchmaker. The request
    /// names its sender.
    ToMatchmaker {
        /// The request.
        request: ToMatchmaker,
        /// Where the answer goes: the sender. A node that joined the
        /// journal later is in no `JournalConfig` of the matchmaker, and a
        /// node that checks its retirement may be in no configuration that
        /// the matchmaker keeps (#1869 (pool refills)).
        reply_to: Address,
    },
    /// The answer of a matchmaker to a node.
    FromMatchmaker(FromMatchmaker),
    /// A `PreRead` or a `Read` of the reader of a handle
    /// (Compartmentalized Paxos §3.4). The node answers the reader at
    /// `reply_to` with [`Packet::Peer`], and answers a served read with the
    /// page it asks in [`Packet::Answer`], under the read's token.
    Read {
        /// Where the answers go: the handle.
        reply_to: Address,
        /// The `PreRead` or the `Read`.
        message: Message,
        /// For a `Read`, the page that each of its reads asks for, at most
        /// `READ_BATCH` of them.
        pages: Vec<PageAsk>,
    },
    /// A call of an operator or a controller.
    Call {
        /// Where the answer goes.
        reply_to: Address,
        /// The id of the call, unique for its handle.
        id: u64,
        /// The call.
        call: ClientCall,
    },
    /// The answer to a call of a handle, or the page of a read it served.
    Answer {
        /// The id of the call, or the token of the read.
        id: u64,
        /// The answer.
        answer: ClientAnswer,
    },
    /// A journal controller asks each other task of the journal for
    /// its feedback. A handle, a batcher or a node that looks for the members
    /// asks a matchmaker, and a controller, which passes on the newest
    /// feedback of the matchmakers.
    AskFeedback {
        /// Where the feedback goes.
        reply_to: Address,
        /// The number of the ask, which the feedback names: a controller
        /// tells an answer to this ask from a late answer to an earlier one.
        ask: u64,
    },
    /// The feedback of a task, to the task
    /// that asked.
    Feedback {
        /// The number of the ask that this feedback answers.
        ask: u64,
        /// The feedback.
        feedback: Feedback,
    },
    /// A handle's request to a batcher.
    Submit {
        /// The request.
        request: Request,
        /// The number of this copy of the request at its handle, from 1,
        /// or from 2 for the one request that asks every node after a
        /// request that ended with no reply:
        /// the batcher tells a copy that the handle sent again from one
        /// that the network brought late.
        copy: u32,
    },
    /// A batch of requests to the node believed to lead, from a batcher or
    /// (with no batcher) from a handle: the leader proposes it as one slot.
    Propose {
        /// Where a refusal goes: the batcher or the handle that sent it.
        reply_to: Address,
        /// The requests, at most [`Tunables::batch_requests`] of them,
        /// with at most one write's worth of records and bytes together.
        ///
        /// [`Tunables::batch_requests`]: crate::config::Tunables::batch_requests
        requests: Vec<Request>,
    },
    /// A node that does not lead gives a batch back, with the leader it
    /// believes in.
    NotLeader {
        /// The node that gives the batch back: a sender counts a refusal
        /// only from the node it sent the batch to, as a refusal of
        /// an earlier copy may come late.
        from: NodeId,
        /// The node it believes leads.
        hint: Option<NodeId>,
        /// The address of the node of `hint`, if the sender knows it: a
        /// node that joined later is in no `JournalConfig` of the sender
        /// of the batch (#1869 (pool refills)).
        #[cfg_attr(feature = "serde", serde(default))]
        at: Option<Address>,
        /// The requests of the batch, as they came.
        requests: Vec<Request>,
    },
    /// The results of one slot, from the leader to an unbatcher.
    Results(ResultBatch),
    /// The result of one request, to its client.
    Reply(Reply),
    /// A message from proxy leader `from` to a node (Compartmentalized
    /// Paxos §3.1): an `Accept` it fans out, the `Commit` of a round it
    /// decided, or its answer to a beat of the leader. A node steps it as it steps [`Packet::Peer`].
    FromProxy {
        /// The sender.
        from: ProxyId,
        /// The message of the core.
        message: Message,
        /// Where the sender runs. An acceptor answers there, as the
        /// acceptor of the paper answers the sender of its message: its own
        /// list may still name the machine that this proxy leader replaced
        /// (#2286 (replace dead roles)). The last field: a reader that does
        /// not know it decodes the message all the same.
        at: Place,
    },
    /// The replica at a former place of an index of the tier tells the one that
    /// has the place now what its store holds (#2286 (replace dead roles)). The
    /// new one answers with [`Packet::ReplicaHolds`], and when it misses a slot
    /// it pulls from the sender (`ReplicaNode::hear_former`).
    FormerHolds {
        /// Where the sender runs.
        reply_to: Address,
        /// The generation of the place that the packet goes to: a replica at
        /// another place does not answer.
        generation: u64,
        /// The store of the sender holds the log below this slot.
        holds: Slot,
    },
    /// The replica that has a place answers a [`Packet::FormerHolds`]: the
    /// former store has no use once this one holds as much.
    ReplicaHolds {
        /// The generation of its place.
        generation: u64,
        /// Its store durably holds the log below this slot.
        holds: Slot,
    },
    /// A task tells a handle that it still works on these: it holds them, and
    /// the data that they wait for moves ([`paros_consensus::links`]). The
    /// handle does not see those links, and its calls end after a time with
    /// no progress. It promises nothing: a lost one costs the handle a copy
    /// of its request.
    Underway {
        /// Requests of the handle, at most [`UNDERWAY_IDS`] with `calls` and
        /// `rounds`.
        requests: Vec<(ClientId, RequestId)>,
        /// Calls and reads of the handle, by the id of their answer.
        calls: Vec<u64>,
        /// Rounds of `PreRead`s of the handle's reader, by their token: only the
        /// reader knows which reads a round carries.
        rounds: Vec<u64>,
        /// The task holds an ask for its basis, which the reads with no round
        /// wait for.
        basis: bool,
    },
}

impl Packet {
    /// The bytes of the records that it carries: what makes a packet large, in memory
    /// and on a disk.
    #[must_use]
    pub fn record_bytes(&self) -> u64 {
        match self {
            Self::Propose {
                requests: batch, ..
            }
            | Self::NotLeader {
                requests: batch, ..
            } => batch.iter().map(Weigh::weight).sum(),
            Self::Submit { request, .. } => request.weight(),
            Self::Peer { message, .. } | Self::FromProxy { message, .. } => match message {
                Message::Accept { command, .. } | Message::Commit { command, .. } => {
                    command.weight()
                }
                Message::Promise {
                    accepted: entries, ..
                }
                | Message::CatchUpResponse { entries, .. } => {
                    entries.values().map(|(_, command)| command.weight()).sum()
                }
                _ => 0,
            },
            _ => 0,
        }
    }
}

/// The most requests, calls and rounds that one [`Packet::Underway`] names.
pub const UNDERWAY_IDS: usize = 32;

/// What a task reports to a journal controller: the feedback of its role,
/// as paros-consensus gives it, and for a node whether its store is whole.
/// It is not durable and has no order with the
/// other packets: a controller keeps the last one it received of each
/// sender, which reordering can make an older one. The node fences each
/// order on the configuration in force, so an order from old feedback is
/// refused.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Feedback {
    /// The feedback of a node.
    Node {
        /// The feedback of its core (boxed: it carries two configurations).
        node: Box<NodeFeedback>,
        /// Its store is whole: a scrub read all of it since the store opened
        /// and since the node last joined or left its configuration, and the
        /// store knows of no damage since that pass began
        /// ([`Scrubbed`](crate::ports::Scrubbed)). A controller offers only a
        /// node that says so from outside its configuration as a spare: a
        /// member that left and did not hear it yet owes a new pass.
        whole: bool,
    },
    /// The feedback of a matchmaker (boxed: it carries five configurations).
    Matchmaker(Box<MatchmakerFeedback>),
    /// A node that no controller asked for feedback for
    /// [`Tunables::announce_ticks`](crate::config::Tunables::announce_ticks) ticks tells each
    /// controller where it is: a node that joined the journal after the
    /// `JournalConfig` of a controller is not one it asks (#1869 (pool
    /// refills)). A node that knows no leader, or that is a spare, tells
    /// each node it knows too, at the same pace. A node that receives it
    /// admits the node to its pool, and a node that does not lead passes an
    /// announcement from the node itself on once to each leadership it
    /// knows: the new node may not know the leader's address, and a leader
    /// sends a node outside its pool nothing. It answers no ask.
    Announce {
        /// The node.
        node: NodeId,
        /// Its address.
        at: Address,
        /// A node passed it on: it goes no further.
        #[cfg_attr(feature = "serde", serde(default))]
        relayed: bool,
    },
    /// The answer of a node whose store is lost: it holds no identity mark
    /// (a wiped disk, or a store that refused on damage), so it never runs
    /// under its id again ([`crate::task::run_lost`]).
    Lost(NodeId),
    /// A matchmaker that no controller asked for feedback for
    /// [`Tunables::announce_ticks`](crate::config::Tunables::announce_ticks)
    /// ticks tells each controller where it is: a matchmaker that joined
    /// the journal under a new id is in no `JournalConfig` of a controller
    /// (#1869 (pool refills)). A controller that receives it asks it from
    /// then on, and offers it as a spare matchmaker. It answers no ask.
    MatchmakerAnnounce {
        /// The matchmaker.
        matchmaker: MatchmakerId,
        /// Its address.
        at: Address,
    },
    /// A replica that moved, and that hears no leader for
    /// [`Tunables::announce_ticks`](crate::config::Tunables::announce_ticks)
    /// ticks, tells each node where it is: the program of a node can be late to
    /// learn of the move ([`JournalConfig::move_task`](crate::config::JournalConfig::move_task)),
    /// and a leader there beats to the machine before. It answers no ask.
    ReplicaAnnounce {
        /// The index of the replica.
        index: usize,
        /// Its place.
        place: Place,
    },
    /// The feedback of a proxy leader: the highest ballot it heard. A controller
    /// reads it in rule 2 (a proxy that works above the leader).
    Proxy(ProxyFeedback),
}

/// The page that one read of a handle asks for: at most `max` records from
/// `from`, at the read's linearizable point.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PageAsk {
    /// The token of the read, as its `Read` names it.
    pub ctx: u64,
    /// The first position to read.
    pub from: Seq,
    /// The most records to return.
    pub max: usize,
}

/// The calls of a handle that are not requests or reads: the calls of an
/// operator or a controller.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ClientCall {
    /// An operator call: the configuration in force, as the leader knows
    /// it.
    Members,
    /// An operator or controller call, the owner's order: the leader stores
    /// `members` and moves the journal onto them, if the configuration in
    /// force is still the one bound to `since`.
    Reconfigure {
        /// The ballot of the configuration that the caller replaces: a
        /// compare-and-set on the configuration that the node that answers
        /// knows, so a repeated call is refused.
        since: Ballot,
        /// The nodes of the new configuration, which runs on a majority of
        /// them.
        members: Vec<NodeId>,
        /// The address of each member that the caller knows (#1869 (pool
        /// refills)): the node learns a member that it does not know from
        /// it, and the new configuration carries the address of each
        /// member as its endpoint.
        #[cfg_attr(feature = "serde", serde(default))]
        addresses: BTreeMap<NodeId, Address>,
    },
    /// An operator call to the node that receives it: stop for good, if no
    /// configuration in force names it and the matchmakers agree.
    Retire,
    /// An operator call to a journal controller
    /// ([`crate::task::run_controller`]), the one owner of the matchmaker
    /// set: replace the matchmaker set of generation `generation` with a
    /// new set of `matchmakers`, if the controller sees that generation in
    /// force. A node answers nothing to it.
    HandOver {
        /// The generation of the set that the caller replaces: a
        /// compare-and-set on the set that the controller sees in force, so
        /// a repeated call is refused once the handover is done.
        generation: MatchmakerGeneration,
        /// The matchmakers of the new set, which runs on a majority of
        /// them.
        matchmakers: Vec<MatchmakerId>,
    },
    /// An operator call to the node that receives it: stop leading, if it
    /// leads at `ballot`. The next election opens a higher round.
    StepDown {
        /// The ballot that the caller saw the node lead at: a
        /// compare-and-set, so a call for an earlier leadership changes
        /// nothing.
        ballot: Ballot,
        /// A registration above `ballot` that no node campaigns for: the
        /// node campaigns above it once it stepped down
        /// (`paros_controller::Order::StepDown`).
        above: Option<Ballot>,
    },
    /// An act of a journal controller (item M3 of
    /// `paros_controller::rules`) to the node that receives it: learn that
    /// `set` was chosen (`ColocatedNode::learn_matchmakers`). The controller
    /// read `set` active at a matchmaker, so it was chosen; the node takes
    /// it only when it is later than the set it believes. A steady leader
    /// meets no refusal that names a later set, so without it a leader
    /// could believe an older set for ever (#1762 (a leader never learns
    /// the set another node finished)). With no leader, a node asks the set
    /// it believes, whose members may know no later one.
    Publish {
        /// The set in force.
        set: MatchmakerSet,
    },
    /// An act of a journal controller (rule 1b of `paros_controller::rules`)
    /// to the node that receives it, while no leader stands: take `config`,
    /// which a matchmaker keeps registered at `at`, as the configuration of
    /// the next campaign, bound to `at`
    /// (`ColocatedNode::adopt_registered`). The node first learns the
    /// endpoint of each member of `config`. It answers
    /// [`ClientAnswer::Adopted`], or a refusal: `Stale` when what binds its
    /// next campaign is no longer `bound` (it heard a leader, or took
    /// another order), when it leads, or when it retired.
    Adopt {
        /// What bound the node's next campaign in the controller's view: a
        /// compare-and-set.
        bound: Bound,
        /// The ballot of the registration.
        at: Ballot,
        /// The registered configuration, with the endpoint of each member
        /// (boxed: a configuration is far larger than the other calls).
        config: Box<AcceptorConfig>,
    },
    /// An act of a journal controller (item M5 of `paros_controller::rules`) to a
    /// matchmaker that the program wants out
    /// ([`JournalConfig::leave_matchmaker`](crate::config::JournalConfig::leave_matchmaker)):
    /// end, because every member of `set`, the set in force, serves it. The
    /// matchmaker ends only when it serves no set, is outside `set`, and knows no set
    /// above `set`. It sends no answer: the controller orders again at each beat,
    /// while the matchmaker reports. A node drops it.
    Release {
        /// The set in force, whole.
        set: MatchmakerSet,
    },
}

/// The configuration in force, as a leader reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Members {
    /// The ballot that the configuration is bound to.
    pub since: Ballot,
    /// Its nodes, sorted.
    pub members: Vec<NodeId>,
    /// The pool: every node that a configuration may name.
    pub pool: Vec<NodeId>,
    /// A move is not done: a configuration before it is still in force,
    /// because its garbage collection is not effective yet.
    pub moving: bool,
    /// The matchmaker set that the leader believes in force.
    pub matchmakers: MatchmakerSet,
    /// The address of each node of the pool that the leader knows, so that
    /// a caller can name a node that joined after its `JournalConfig` in a
    /// move.
    #[cfg_attr(feature = "serde", serde(default))]
    pub addresses: BTreeMap<NodeId, Address>,
}

/// Why a node refused a reconfiguration, or a journal controller a handover
/// of the matchmaker set. Nothing changed; the operator
/// reads the members again and decides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ChangeRefusal {
    /// The configuration in force is not bound to the `since` of the call,
    /// or the matchmaker set that the controller sees in force is not of
    /// the `generation` of the call.
    Stale,
    /// The last move is not done: a configuration before it is still in
    /// force. One move runs at a time.
    Moving,
    /// The new configuration is the one in force.
    Unchanged,
    /// The new configuration names a node that is not in the pool, no
    /// node, or more nodes than the pool holds; or the new matchmaker set
    /// names a matchmaker that is not in the matchmaker pool, no
    /// matchmaker, or more matchmakers than the matchmaker pool holds.
    UnknownMember,
    /// The matchmakers hold a node of the new configuration retired.
    Retired,
    /// The controller has no fresh feedback that shows the matchmaker set
    /// in force: ask again after a beat.
    Unproven,
    /// The round space is exhausted.
    RoundExhausted,
    /// The controller runs a handover of the matchmaker set: one runs at a
    /// time.
    HandingOver,
    /// The move breaks the replication of the journal
    /// ([`Replication`](crate::config::Replication)): a replicated journal
    /// never moves to fewer than three nodes, and a single journal never
    /// moves.
    Replication,
}

/// Why a node does not retire yet. Nothing changed but, for
/// [`RetireWait::Checking`], a question to the matchmakers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RetireWait {
    /// The node is a member of the configuration that it believes in
    /// force.
    Member,
    /// The node leads.
    Leader,
    /// The node heard no garbage-collection floor at which it may retire:
    /// a configuration that names it may still be needed.
    NoFloor,
    /// The node asked the matchmakers whether a registration names it.
    /// Ask again once they answered.
    Checking,
}

/// What a node answers to a call.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ClientAnswer {
    /// A page of records from `from`, read at a linearizable point. A page
    /// carries at most the write limits of the journal, so it is never
    /// larger than one write.
    Records {
        /// The position of the first record.
        from: Seq,
        /// The records.
        records: Vec<Value>,
        /// The journal at the point of the read.
        view: JournalView,
    },
    /// The read started below `first_seq`: those records are gone.
    Truncated(JournalView),
    /// This node does not lead: the call was not proposed. The hint names
    /// the node that leads, if this node knows one, and its address, if
    /// this node knows it (#1869 (pool refills)).
    NotLeader(Option<NodeId>, Option<Address>),
    /// This node served the read, but its log no longer holds the records
    /// it asks for: nothing happened. Read again at another node.
    NotServed,
    /// The configuration in force.
    Members(Box<Members>),
    /// The reconfiguration started at this ballot. It is done when the
    /// leader reports the new configuration bound to this ballot or a later
    /// one, and no move.
    Reconfiguring(Ballot),
    /// The handover of the matchmaker set of this generation started at a
    /// controller. It is done when the leader reports a matchmaker set of a
    /// later generation.
    HandingOver(MatchmakerGeneration),
    /// The reconfiguration or the handover was refused.
    ChangeRefused(ChangeRefusal),
    /// The node retired: it stopped for good.
    Retired,
    /// The node does not retire yet.
    RetireWaits(RetireWait),
    /// The node stopped leading at the ballot of the call.
    SteppedDown,
    /// The node holds as many calls or reads as it keeps
    /// ([`Tunables::held_calls`](crate::config::Tunables::held_calls)): it
    /// did not take this one, and nothing happened. Call again later, or
    /// at another node.
    Busy,
    /// The node took the registered configuration of an
    /// [`ClientCall::Adopt`] for its next campaign.
    Adopted,
}
