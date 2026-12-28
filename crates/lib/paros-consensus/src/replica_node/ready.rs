//! The replica's [`ReplicaReady`] batch.

use super::ReplicaNode;
use crate::contract::message::{Audience, Message};
use crate::contract::reply::ResultBatch;
use crate::contract::write::WriteOp;
use crate::quorum_read::ReadState;
use crate::replica::Committed;

/// One batch of a replica's work, and the compile-time gate that enforces
/// one batch in flight — the replica's [`crate::Ready`]. Process it in the
/// node's order: persist [`ReplicaReady::writes`], send
/// [`ReplicaReady::messages`], report [`ReplicaReady::committed`], then
/// [`ReplicaReady::advance`].
#[must_use = "a ReplicaReady must be processed and then advanced; a dropped one keeps its batch, which the next ready() returns again"]
pub struct ReplicaReady<'a> {
    pub(super) node: &'a mut ReplicaNode,
}

impl ReplicaReady<'_> {
    /// The durable writes to persist first, in order: [`WriteOp::Learned`],
    /// [`WriteOp::SetChosenIndex`], [`WriteOp::Truncate`],
    /// [`WriteOp::TrimmedTo`] — never an acceptor op.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn writes(&self) -> &[WriteOp] {
        let writes = &self.node.pending_writes;
        assert!(
            !writes.iter().any(|w| matches!(w, WriteOp::Acceptor(_))),
            "a replica persists no acceptor op"
        );
        crate::contract::write::assert_learns_before_chosen_index(writes);
        writes
    }

    /// Outbound messages: catch-up requests, each to one pooled node or to the
    /// former store of its place, which its own id names
    /// ([`ReplicaNode::hear_former`](super::ReplicaNode::hear_former)), the
    /// answers to a peer's catch-up request, the report to the leader whose
    /// beat it heard, and read refusals, each to one reader.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn messages(&self) -> &[(Audience, Message)] {
        let me = self.node.config.id;
        let messages = &self.node.pending_messages;
        // A replica speaks only in its own name and never fans out; a
        // catch-up request asks one peer.
        for (audience, message) in messages {
            assert!(
                match message {
                    Message::CatchUpRequest { from, .. }
                    | Message::CatchUpResponse { from, .. }
                    | Message::TrimmedTo { from, .. }
                    | Message::ChosenWatermark { from, .. }
                    | Message::ReadRefused { from, .. } => *from == me,
                    _ => false,
                },
                "a replica sends only its own catch-up, its report and read refusals"
            );
            // A read refusal goes to its reader, everything else to a node.
            assert!(
                if matches!(message, Message::ReadRefused { .. }) {
                    matches!(audience, Audience::Reader(_))
                } else {
                    matches!(audience, Audience::Node(_))
                },
                "a replica's message goes to one party"
            );
            if matches!(message, Message::CatchUpRequest { .. }) {
                assert!(
                    matches!(audience, Audience::Node(to) if self.node.gives_history(*to)),
                    "a replica's catch-up request asks one peer that gives history"
                );
            }
        }
        messages
    }

    /// The reads this replica can now answer from its own state: it
    /// applied at or past each read's index. The
    /// node's [`crate::Ready::read_states`] contract — answer each one once
    /// the batch's `committed` is applied.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn read_states(&self) -> &[ReadState] {
        let reads = self.node.held_reads.served();
        assert!(
            reads.iter().all(|r| self.node.replica.covers(r.index)),
            "a surfaced read is covered by this replica's fold"
        );
        reads
    }

    /// The result batches this replica answers clients with
    /// (Compartmentalized Paxos §3.3, [`crate::contract::reply`]): one for
    /// each applied slot whose replier it is, and one with the answers of
    /// the copies for each other slot that holds a copy of a request, after
    /// the writes are durable.
    /// Each goes to its unbatcher, or each reply to its client when the
    /// batch names no unbatcher.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn results(&self) -> &[ResultBatch] {
        let results = &self.node.pending_results;
        assert!(
            results.iter().all(|batch| !batch.replies.is_empty()),
            "a result batch answers a client"
        );
        results
    }

    /// The `(slot, ballot, command, outcomes)` entries the prefix just
    /// walked over, in contiguous slot order, after the writes are durable —
    /// the node's [`crate::Ready::committed`] contract. `ballot` is the one
    /// this replica's learned record holds.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn committed(&self) -> &[Committed] {
        let committed = self.node.replica.committed();
        assert!(
            committed.windows(2).all(|w| w[1].slot.0 == w[0].slot.0 + 1),
            "the committed entries are in contiguous slot order"
        );
        committed
    }

    /// Whether the batch holds no work: nothing to persist, send, answer or
    /// report. The replica's [`crate::Ready::is_empty`].
    ///
    /// # Panics
    ///
    /// If an assertion of a bucket fails: a programmer error, never an
    /// operating condition.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.writes().is_empty()
            && self.messages().is_empty()
            && self.read_states().is_empty()
            && self.committed().is_empty()
            && self.results().is_empty()
    }

    /// Acknowledge the batch, once its writes are durable: clears every bucket,
    /// lets go of old records that the last report covers
    /// ([`Limits::window_bytes`](crate::contract::limits::Limits::window_bytes)),
    /// and releases the borrow.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(replica = self.node.config.id.0)))]
    pub fn advance(self) {
        self.node.clear_pending();
        self.node.shrink_window();
    }
}
