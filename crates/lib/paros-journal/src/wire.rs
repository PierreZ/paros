//! The protocol of one journal: the packets between its tasks, and between
//! a handle and a node.
//!
//! The protocol has ten calls:
//!
//! - one between nodes: [`Packet::Peer`], a consensus [`Message`];
//! - three to a matchmaker: match, clean up and reconfigure, the three
//!   kinds of [`ToMatchmaker`] in [`Packet::ToMatchmaker`], answered by
//!   [`Packet::FromMatchmaker`];
//! - the four calls of the handle, [`ClientCall`] in [`Packet::Call`],
//!   answered by [`Packet::Answer`];
//! - the calls of an operator that changes the members, [`ClientCall`]
//!   too: read the members, reconfigure, retire, hand the matchmakers
//!   over. A network may carry them as one call;
//! - the feedback of a node or a matchmaker to a journal controller:
//!   [`Packet::AskFeedback`], answered by [`Packet::Feedback`].
//!
//! A packet carries the types of paros-consensus as they are. How a packet
//! becomes bytes is the network's choice: the moonpool crate puts it in
//! protobuf messages whose bodies are the consensus types with their
//! `serde` derives. One journal, no tenant, no token.

use paros_consensus::contract::feedback::{MatchmakerFeedback, NodeFeedback};
use paros_consensus::journal::{JournalView, LeaderUuid, Outcome, Seq};
use paros_consensus::matchmaker::{FromMatchmaker, ToMatchmaker};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_consensus::{Ballot, Message, NodeId, Value};

use crate::config::Address;

/// One packet of the protocol.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Packet {
    /// Call 1: a message from node `from` to a node.
    Peer {
        /// The sender.
        from: NodeId,
        /// The message of the core.
        message: Message,
    },
    /// Calls 2 to 4: a request from a node to a matchmaker. The request
    /// names its sender.
    ToMatchmaker(ToMatchmaker),
    /// The answer of a matchmaker to a node.
    FromMatchmaker(FromMatchmaker),
    /// Calls 5 to 8: a call of a handle.
    Call {
        /// Where the answer goes.
        reply_to: Address,
        /// The id of the call, unique for its handle.
        id: u64,
        /// The call.
        call: ClientCall,
    },
    /// The answer to a call of a handle.
    Answer {
        /// The id of the call.
        id: u64,
        /// The answer.
        answer: ClientAnswer,
    },
    /// A journal controller asks a node or a matchmaker for its feedback.
    AskFeedback {
        /// Where the feedback goes.
        reply_to: Address,
    },
    /// The feedback of a node or a matchmaker, to the controller that
    /// asked.
    Feedback(Feedback),
}

/// What a task reports to a journal controller: the feedback of its role,
/// as paros-consensus gives it. It is not durable and has no order with the
/// other packets: a controller keeps the last one it received of each
/// sender, which reordering can make an older one. The node fences each
/// order on the configuration in force, so an order from old feedback is
/// refused.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Feedback {
    /// The feedback of a node.
    Node(NodeFeedback),
    /// The feedback of a matchmaker.
    Matchmaker(MatchmakerFeedback),
}

/// The four calls of a handle.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ClientCall {
    /// Append `records` at `seq`, under the writer `leader`.
    Write {
        /// The writer fence.
        leader: LeaderUuid,
        /// The position of the first record.
        seq: Seq,
        /// The records, in order.
        records: Vec<Value>,
    },
    /// Read at most `max` records from `from`.
    Read {
        /// The first position to read.
        from: Seq,
        /// The most records to return.
        max: usize,
    },
    /// Make `new` the writer, if `old` is the current one.
    SetLeader {
        /// The writer from now.
        new: LeaderUuid,
        /// The writer the caller believes current.
        old: Option<LeaderUuid>,
    },
    /// Let every record below `up_to` go, under the writer `leader`, but
    /// none at or above `seen`.
    Truncate {
        /// The writer fence.
        leader: LeaderUuid,
        /// The first position the caller still needs.
        up_to: Seq,
        /// The `next_seq` of the latest view the caller saw. A copy of the
        /// call that the network delivers after more writes trims no record
        /// written after that view.
        seen: Seq,
    },
    /// An operator call: the configuration in force, as the leader knows
    /// it.
    Members,
    /// An operator call: move the journal onto `members`, if the
    /// configuration in force is still the one bound to `since`.
    Reconfigure {
        /// The ballot of the configuration that the caller replaces: a
        /// compare-and-set on the configuration that the node that answers
        /// knows, so a repeated call is refused.
        since: Ballot,
        /// The nodes of the new configuration, which runs on a majority of
        /// them.
        members: Vec<NodeId>,
    },
    /// An operator call to the node that receives it: stop for good, if no
    /// configuration in force names it and the matchmakers agree.
    Retire,
    /// An operator call: replace the matchmaker set of generation
    /// `generation` with a new set of `matchmakers`, if the leader still
    /// believes that generation in force.
    HandOver {
        /// The generation of the set that the caller replaces: a
        /// compare-and-set on the set that the node that answers believes,
        /// so a repeated call is refused once the handover is done.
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
    },
    /// An operator call to the node that receives it: finish the handover
    /// that stopped the matchmaker set of `generation` toward `target`, as
    /// the node does when a matchmaker answers it that the set is stopped.
    /// Refused `UnknownMember` when the target is empty or names a
    /// matchmaker outside the pool, and `Stale` when the node does not
    /// believe that set or runs a handover.
    FinishHandover {
        /// The generation of the stopped set.
        generation: MatchmakerGeneration,
        /// The target that the stop named, or that target with its silent
        /// members replaced.
        target: Vec<MatchmakerId>,
        /// The silent members of the kept target that `target` replaces;
        /// empty when `target` is the kept target.
        replaced: Vec<MatchmakerId>,
    },
    /// An operator call to the node that receives it: tell `matchmaker`
    /// that the set of `generation` was chosen, if the node believes that
    /// set, as the node does when a matchmaker answers it as inactive or as
    /// a member of an older set.
    Republish {
        /// The generation of the set in force.
        generation: MatchmakerGeneration,
        /// The matchmaker that missed the publication.
        matchmaker: MatchmakerId,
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
    /// The leader runs a handover of the matchmaker set.
    pub handing_over: bool,
}

/// Why a node refused a reconfiguration or a handover of the matchmaker
/// set. Nothing changed; the operator
/// reads the members again and decides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ChangeRefusal {
    /// The configuration in force is not bound to the `since` of the call,
    /// or the matchmaker set believed in force is not of the `generation`
    /// of the call.
    Stale,
    /// The last move is not done: a configuration before it is still in
    /// force. One move runs at a time.
    Moving,
    /// The new configuration, or the new matchmaker set, is the one in
    /// force.
    Unchanged,
    /// The new configuration names a node that is not in the pool, no
    /// node, or more nodes than the pool holds; or the new matchmaker set
    /// names a matchmaker that is not in the matchmaker pool, no
    /// matchmaker, or more matchmakers than the matchmaker pool holds.
    UnknownMember,
    /// The matchmakers hold a node of the new configuration retired.
    Retired,
    /// Nothing proves that the configuration in force still answers the
    /// leader: ask again after a beat.
    Unproven,
    /// The round space is exhausted.
    RoundExhausted,
    /// A handover of the matchmaker set runs at this node: one runs at a
    /// time.
    HandingOver,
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
    /// The verdict of the journal on a write, a set leader or a truncate,
    /// from the slot that holds the call.
    Applied(#[cfg_attr(feature = "serde", serde(with = "outcome"))] Outcome),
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
    /// the node that leads, if this node knows one.
    NotLeader(Option<NodeId>),
    /// This node cannot serve the call now (a read with no won leadership
    /// known yet, or records that this node does not hold): nothing
    /// happened. Ask again, here or elsewhere.
    NotServed,
    /// The slot of the call holds another command: the call was not
    /// applied there, and its leadership was lost.
    Lost,
    /// The configuration in force.
    Members(Members),
    /// The reconfiguration started at this ballot. It is done when the
    /// leader reports the new configuration bound to this ballot or a later
    /// one, and no move.
    Reconfiguring(Ballot),
    /// The handover of the matchmaker set of this generation started. It
    /// is done when the leader reports a matchmaker set of a later
    /// generation.
    HandingOver(MatchmakerGeneration),
    /// The reconfiguration or the handover was refused.
    ChangeRefused(ChangeRefusal),
    /// The node retired: it stopped for good.
    Retired,
    /// The node does not retire yet.
    RetireWaits(RetireWait),
    /// The node stopped leading at the ballot of the call.
    SteppedDown,
    /// The write carries more records or more bytes than the write limits
    /// of the journal (`Tunables::write_records`, `Tunables::write_bytes`):
    /// nothing happened. The same write is refused each time; split it.
    TooLarge,
}

/// The `serde` form of [`Outcome`], which paros-consensus gives without
/// one: the same variants and fields, so the bytes follow the core type.
#[cfg(feature = "serde")]
mod outcome {
    use paros_consensus::journal::{JournalView, Outcome, Seq};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    #[serde(remote = "Outcome")]
    enum OutcomeDef {
        Accepted { seq: Seq, count: u64 },
        Duplicate { seq: Seq, count: u64 },
        Refused(JournalView),
        Truncated(JournalView),
        Leader(JournalView),
        LeaderRefused(JournalView),
        Trimmed(JournalView),
        TruncateRefused(JournalView),
        WrongMode(JournalView),
        Noop,
    }

    pub(super) fn serialize<S: Serializer>(
        outcome: &Outcome,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        OutcomeDef::serialize(outcome, serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Outcome, D::Error> {
        OutcomeDef::deserialize(deserializer)
    }
}
