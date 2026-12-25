//! The node's **read wiring** (#143, Compartmentalized Paxos §3.4): how a
//! `PreRead` on the wire reaches the [`Acceptor`]'s vote watermark, and how
//! a `Read<x, i>` waits on the [`Replica`]'s "executed at or past this
//! index" before it surfaces through [`Ready::read_states`]. The reader is
//! a client ([`crate::reader::Reader`]): a node only answers it, as an
//! acceptor and as a replica.
//!
//! Every node runs it (leader, follower, spare), and no path here touches
//! the leader's authority, its beats or its acks, except the leader's fill
//! of an orphan vote that a held read waits on.
//!
//! [`Acceptor`]: crate::acceptor::Acceptor
//! [`Replica`]: crate::replica::Replica
//! [`Ready::read_states`]: crate::Ready::read_states

use super::{ColocatedNode, Message, NodeRole, Slot};
use crate::contract::limits::{FILL_PAGE, READ_BATCH, READ_TTL_TICKS};
use crate::contract::message::Audience;
use crate::contract::message::ReadAt;
use crate::journal::Command;
use crate::membership::ReaderId;
use crate::node::{Delegation, ProposeResult};

impl ColocatedNode {
    /// Acceptor: answer a `PreRead` with this node's vote watermark
    /// (Compartmentalized Paxos §3.4: every acceptor of the read quorum
    /// answers). No durable write and no promise moves — the ack claims
    /// only "I have voted this high", which the durable log already holds.
    /// Answered by every pooled node, member of the reader's configuration
    /// or not (the reader's tally counts only its row; acceptor guards are
    /// pool-based). The answer goes to the reader's own namespace
    /// ([`Audience::Reader`]): the driver routes it to the client.
    ///
    /// A rebooted node answers too, before it hears a leadership: the fence of its answer is its durable promise when that is
    /// above its belief (`wire_read_fence`), so no read counts the
    /// answer on a basis below a campaign it promised before the crash
    /// (`301b57d:specs/tla/reads/`, `reboot_promise_open`).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = reply_to.0, ctx)))]
    pub(super) fn on_pre_read(&mut self, reply_to: ReaderId, ctx: u64) {
        // A leader's own vote may be the orphan the reader waits on: the
        // reader cannot fill it, so the leader fills it before it answers.
        // The answer itself stays a pure reply.
        self.fill_to_watermark(self.acceptor.vote_watermark());
        let writes_at_entry = self.pending_writes.len();
        let config_since = self.wire_read_fence();
        self.pending_messages.push((
            Audience::Reader(reply_to),
            Message::PreReadAck {
                from: self.config.id,
                ctx,
                watermark: self.acceptor.vote_watermark(),
                config_since,
            },
        ));
        // Negative space: a watermark answer is a pure reply.
        assert!(
            self.pending_writes.len() == writes_at_entry,
            "a pre-read answer queues no durable write"
        );
    }

    /// Replica: a reader's `Read<x, i>` for the reads `ctxs`
    /// (Compartmentalized Paxos §3.4). A linearizable read on a basis older
    /// than this node's, and a basis ask, get this node's basis
    /// ([`Message::ReadRefused`]); any other read waits in the held reads
    /// until the chosen prefix covers its index. A node with no basis
    /// answers a basis ask with nothing: the reader asks again on its tick.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = reply_to.0)))]
    pub(super) fn on_read(&mut self, reply_to: ReaderId, ctxs: &[u64], at: ReadAt) {
        // Wire hygiene: a read batch is bounded.
        if ctxs.len() > READ_BATCH {
            return;
        }
        let writes_at_entry = self.pending_writes.len();
        let fills_at_entry = self.counters.watermark_fills;
        let basis = self.read_basis();
        let index = match at {
            ReadAt::Basis => None,
            ReadAt::Linearizable { since, .. }
                if basis.as_ref().is_some_and(|b| b.since > since) =>
            {
                None
            }
            ReadAt::Linearizable { index, .. } | ReadAt::AtLeast(index) => Some(index),
        };
        match index {
            Some(index) => {
                self.held_reads.hold(
                    reply_to,
                    ctxs,
                    index,
                    matches!(at, ReadAt::Linearizable { .. }),
                    self.tick_count,
                );
                // A leader's own vote may be the orphan a linearizable read
                // waits on: the reader cannot fill it, so the leader does. A
                // sequential read asks for an index its client saw served.
                if matches!(at, ReadAt::Linearizable { .. }) {
                    self.fill_to_watermark(index);
                }
                self.serve_held_reads();
            }
            None => {
                if let Some(basis) = basis {
                    probe!(
                        sometimes,
                        !ctxs.is_empty(),
                        "read: a replica refuses a read on an older basis"
                    );
                    self.pending_messages.push((
                        Audience::Reader(reply_to),
                        Message::ReadRefused {
                            from: self.config.id,
                            ctxs: ctxs.to_vec(),
                            config: basis.config().clone(),
                            since: basis.since,
                            fence: basis.fence,
                        },
                    ));
                }
            }
        }
        // Negative space: a read touches no durable state but through the
        // leader's fill, an ordinary proposal.
        assert!(
            self.pending_writes.len() == writes_at_entry
                || self.counters.watermark_fills > fills_at_entry,
            "a read queues no durable write but a fill's"
        );
    }

    /// Leader: an acceptor voted at `watermark`, at or past this leader's
    /// allocator frontier — a vote from an earlier ballot its Phase-1 quorum
    /// did not include. Every quorum read that meets that acceptor waits for
    /// the slot to be chosen (#204: every `Read` is a quorum read), and on an
    /// idle log nothing else ever proposes there: the clients' claims start
    /// with a read, so reads and writes would wait on each other forever.
    /// A settled leader therefore proposes a [`Command::Noop`] into every
    /// slot up to the watermark. That is an ordinary proposal at the
    /// frontier — exactly what [`ColocatedNode::propose`] opens, and
    /// safe for the same reason: the Phase 1 this ballot completed covered
    /// every slot past the frontier and reported nothing chosen there. An
    /// unsettled leader leaves it to its recovery; the read retries.
    ///
    /// The leader hears a watermark three ways: a member's
    /// [`Message::HeartbeatAck`] reports it within one beat (#1709 (orphan
    /// vote blocks reads): the reader itself may be the only node that
    /// counts it, and its own count never leaves it), a `PreReadAck` of a
    /// read at the leader reports it, and the leader's own acceptor holds it.
    /// `301b57d:specs/tla/reads-live/` checks the rule: `live` passes with the fill
    /// fed by the beat acks, and its control `live_no_fill` finds the read
    /// that waits for ever on an orphan vote of an earlier ballot.
    ///
    /// The leader's own vote is filled too, when it reads or answers a
    /// `PreRead`: the leader's own acceptor need not sit in the promise
    /// quorum that elected it (a leader outside the configuration it leads),
    /// so it can hold the orphan, and no peer ever reports it to the leader.
    /// Without the fill, that orphan sits at the leader's frontier and every read at every
    /// member waits on it for ever.
    ///
    /// One call opens at most [`FILL_PAGE`] rounds, as every other bulk path
    /// of the node is paged: a far watermark is filled over several calls,
    /// and [`ColocatedNode::tick_held_reads`] calls again on each tick for
    /// the highest index a held read waits on. The page does not follow
    /// `limits.recovery_page`, so that a small recovery page does not make a
    /// read wait past its call.
    ///
    /// [`Command::Noop`]: crate::journal::Command::Noop
    pub(super) fn fill_to_watermark(&mut self, watermark: Option<Slot>) {
        let Some(watermark) = watermark else {
            return;
        };
        // A watermark below the frontier needs no guard: the loop below
        // opens nothing there.
        if self.role != NodeRole::Leader || !self.leadership_settled() {
            return;
        }
        let page = FILL_PAGE;
        let mut filled = 0_usize;
        while filled < page && self.proposer.next_slot() <= watermark {
            let opened = self.propose_command(Command::Noop, None, Delegation::Auto);
            assert!(
                matches!(opened, ProposeResult::Accepted(_)),
                "a leader's fill opens a proposal"
            );
            filled += 1;
            self.counters.watermark_fills += 1;
        }
        // One page, and it stops short of the watermark only when full.
        assert!(filled <= page, "a watermark fill is paged");
        assert!(
            filled == page || self.proposer.next_slot() > watermark,
            "a watermark fill stops short only at its page"
        );
    }

    /// Serve every held read whose index the chosen prefix covers. Called
    /// wherever the answer can change: a read held, the chosen prefix
    /// advanced, a tick.
    pub(super) fn serve_held_reads(&mut self) {
        let replica = &self.replica;
        self.held_reads.serve(|index| replica.covers(index));
    }

    /// Per-tick upkeep: drop the held reads that outlived the read window
    /// ([`READ_TTL_TICKS`]), fill one more page toward the highest index a
    /// held read waits on (a leader only), and serve what the prefix
    /// covers.
    pub(super) fn tick_held_reads(&mut self) {
        let now = self.tick_count;
        self.held_reads.expire(now, READ_TTL_TICKS);
        // A fill stopped at its page goes on, one page a tick, while a read
        // still waits on the index it asked.
        self.fill_to_watermark(self.held_reads.highest());
        self.serve_held_reads();
    }
}
