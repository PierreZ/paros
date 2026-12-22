//! The **reply path** (Compartmentalized Paxos §3.3, §4.2): what a replica
//! sends once it executed a slot, and the unbatcher that hands each result
//! to its client.
//!
//! Every replica executes every slot, and one of them answers the slot's
//! clients: the replica `slot % replica_count` of the replica tier
//! ([`ReplicaId::replier_of`]), or, on a deployment with no replica tier,
//! the leader's own colocated replica. The answering replica puts the
//! results of the slot's batch into one [`ResultBatch`] and sends it to an
//! unbatcher, in turn over the deployment's
//! [`Config::unbatcher_count`](crate::Config::unbatcher_count); the
//! unbatcher ([`crate::batcher::Unbatcher`]) sends each result to its
//! client. With no unbatcher
//! deployed, the driver sends each [`Reply`] of the batch to its client
//! itself.
//!
//! The path is best effort. A reply can be lost, and a reply replica can
//! be down; two replicas can answer the same slot while they disagree on
//! the replica count. The client sends its request again, and the client
//! table answers the copy from the first execution
//! ([`Outcome::Repeat`]), so a request runs once and its client gets the
//! same answer each time. **Every** replica of the tier answers a copy, not
//! only the replier of its slot (frankenpaxos `Replica.executeCommand`), so
//! one re-send is enough while one replica of the tier applies its slot and
//! no message is lost. A replica that jumps past the slot
//! ([`TrimmedTo`](crate::contract::message::Message::TrimmedTo)) answers
//! nothing for it. The client can get the same answer from several
//! replicas and keeps the first one.

use crate::journal::state::Outcome;
use crate::journal::{ClientAddress, ClientId, RequestId};
#[cfg(doc)]
use crate::membership::ReplicaId;
use crate::membership::UnbatcherId;
use crate::types::Slot;

/// One request's result: the answer to its client.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Reply {
    /// The client that sent the request.
    pub client: ClientId,
    /// The client's id for the request.
    pub id: RequestId,
    /// Where the client listens: the request's own
    /// [`Request::reply_to`](crate::journal::Request::reply_to).
    pub reply_to: ClientAddress,
    /// The slot the request was chosen in.
    pub slot: Slot,
    /// What the journal did with it. Never a [`Outcome::Repeat`] or an
    /// [`Outcome::Stale`]: a copy of a request gets the first execution's
    /// outcome, and a stale one gets no reply.
    pub outcome: Outcome,
}

/// The results of one slot, from one replica: a [`Reply`] for each request of
/// a client in the slot's batch that the replica answers, in batch order (all
/// of them from the slot's replier, the copies from any other replica).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ResultBatch {
    /// The unbatcher the batch goes to, or `None` when the deployment has no
    /// unbatcher: then the driver sends each reply to its client.
    pub unbatcher: Option<UnbatcherId>,
    /// The slot the results belong to.
    pub slot: Slot,
    /// The results, at least one.
    pub replies: Vec<Reply>,
}
