//! The protocol of one journal: the packets between its tasks, and between
//! a handle and a node.
//!
//! The protocol has eight calls:
//!
//! - one between nodes: [`Packet::Peer`], a consensus [`Message`];
//! - three to a matchmaker: match, clean up and reconfigure, the three
//!   kinds of [`ToMatchmaker`] in [`Packet::ToMatchmaker`], answered by
//!   [`Packet::FromMatchmaker`];
//! - the four calls of the handle, [`ClientCall`] in [`Packet::Call`],
//!   answered by [`Packet::Answer`].
//!
//! A packet carries the types of paros-consensus as they are. How a packet
//! becomes bytes is the network's choice: the moonpool crate puts it in
//! protobuf messages whose bodies are the consensus types with their
//! `serde` derives. One journal, no tenant, no token.

use paros_consensus::journal::{JournalView, LeaderUuid, Outcome, Seq};
use paros_consensus::matchmaker::{FromMatchmaker, ToMatchmaker};
use paros_consensus::{Message, NodeId, Value};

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
    /// Let every record below `up_to` go, under the writer `leader`.
    Truncate {
        /// The writer fence.
        leader: LeaderUuid,
        /// The first position the caller still needs.
        up_to: Seq,
    },
}

/// What a node answers to a call.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ClientAnswer {
    /// The verdict of the journal on a write, a set leader or a truncate,
    /// from the slot that holds the call.
    Applied(#[cfg_attr(feature = "serde", serde(with = "outcome"))] Outcome),
    /// A page of records from `from`, read at a linearizable point.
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
