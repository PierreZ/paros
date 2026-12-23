//! The leaderless read events of a cluster walk, for
//! `301b57d:specs/tla/node/ReadsTrace.tla`: the events of `MatchmakerTrace` and
//! the client reads of `301b57d:specs/tla/node/Node.tla` (#1231 (traced walks
//! reach the rules)).
//!
//! A node learned a read basis (`Basis`, after a batch, from
//! `ColocatedNode::read_basis`). A reader of the walk (a
//! `paros_consensus::reader::Reader` beside a node or a replica) opened a
//! round of `PreRead`s on its basis (`ReadStart`), an acceptor sent its
//! answer (`ReadAck`, after the votes of its batch: the watermark covers
//! them), the reader folded an answer (`ReadFold`, before its step), and a
//! node or a replica served the round's reads (`ReadServe`). A round's
//! token is the walk's own: each reader numbers its rounds from 0, so the
//! tracer gives each round of each reader one token. `Applied` is the
//! highest slot a party applied: a write up to it completed, so a later
//! read must see it.

use paros_consensus::contract::message::{Audience, ReadAt};
use paros_consensus::{Ballot, Message, NodeId, Slot};

use super::{Batch, ClusterEvent, Tracer};

/// The read steps of `ReadsTrace`.
pub(super) fn keeps(event: &ClusterEvent) -> bool {
    matches!(
        event,
        ClusterEvent::Basis { .. }
            | ClusterEvent::ReadStart { .. }
            | ClusterEvent::ReadAck { .. }
            | ClusterEvent::ReadFold { .. }
            | ClusterEvent::ReadServe { .. }
            | ClusterEvent::Applied { .. }
    )
}

impl Tracer {
    /// `basis`: the node holds a read basis it did not hold before.
    pub(super) fn basis(&mut self, batch: &Batch<'_>, events: &mut Vec<ClusterEvent>) {
        let Some(basis) = batch.basis else {
            return;
        };
        if self.basis.insert(batch.id, basis) == Some(basis) {
            return;
        }
        events.push(ClusterEvent::Basis {
            node: batch.id,
            ballot: basis.0,
            fence: basis.1,
        });
    }

    /// `readack`: the first answer of an acceptor to a round, and each later
    /// one that names another fence.
    pub(super) fn read_ack(
        &mut self,
        audience: &Audience,
        message: &Message,
        events: &mut Vec<ClusterEvent>,
    ) {
        let (
            Audience::Reader(reader),
            Message::PreReadAck {
                from,
                ctx,
                watermark,
                config_since,
            },
        ) = (audience, message)
        else {
            return;
        };
        let host = super::super::readers::host_of(*reader);
        let Some(&token) = self.read_rounds.get(&(host, *ctx)) else {
            return;
        };
        if self.read_acks.insert((*from, token, *config_since)) {
            events.push(ClusterEvent::ReadAck {
                acceptor: *from,
                ctx: token,
                watermark: *watermark,
                fence: *config_since,
            });
        }
    }

    /// `readstart`: `reader` opened its round `round` on the basis of
    /// `ballot` with `fence`, carrying the reads `ctxs`.
    pub(in crate::cluster) fn read_start(
        &mut self,
        reader: NodeId,
        round: u64,
        ctxs: &[u64],
        (ballot, fence): (Ballot, Option<Slot>),
    ) -> ClusterEvent {
        let token = self.next_read;
        self.next_read += 1;
        assert!(
            self.read_rounds.insert((reader, round), token).is_none(),
            "a reader opens each round once"
        );
        self.read_basis.insert(token, ballot);
        for ctx in ctxs {
            self.read_open.insert((reader, *ctx), token);
        }
        ClusterEvent::ReadStart {
            ctx: token,
            ballot,
            fence,
        }
    }

    /// The token of the round `round` of `reader`, when the tracer saw it
    /// open, and the ballot of its basis.
    pub(in crate::cluster) fn read_round(
        &self,
        reader: NodeId,
        round: u64,
    ) -> Option<(u64, Ballot)> {
        let token = *self.read_rounds.get(&(reader, round))?;
        Some((token, self.read_basis[&token]))
    }

    /// `reader` sent `message`: a linearizable `Read` names the round that
    /// just went whole, by the reads it carries and its index.
    pub(in crate::cluster) fn read_sent(&mut self, reader: NodeId, message: &Message) {
        let Message::Read {
            ctxs,
            at: ReadAt::Linearizable { index, .. },
            ..
        } = message
        else {
            return;
        };
        let Some(&token) = ctxs
            .first()
            .and_then(|ctx| self.read_open.get(&(reader, *ctx)))
        else {
            return;
        };
        for ctx in ctxs {
            self.read_whole.insert((reader, *ctx, *index), token);
        }
    }

    /// `readserve`: `at` served the read `ctx` of `reader` at `index`. The
    /// step of a round is its first read served; a read of no round that
    /// went whole (a sequential or eventual read) is no step.
    pub(in crate::cluster) fn read_serve(
        &mut self,
        at: NodeId,
        reader: NodeId,
        ctx: u64,
        index: Option<Slot>,
    ) -> Option<ClusterEvent> {
        let token = *self.read_whole.get(&(reader, ctx, index))?;
        self.read_served
            .insert(token)
            .then_some(ClusterEvent::ReadServe {
                at,
                ctx: token,
                index,
            })
    }

    /// The steps of a read that `at` served from its own prefix at `index`,
    /// on the basis of `ballot` with `fence`, with no round of `PreRead`s:
    /// the bug of `Mutant::LocalRead`.
    pub(in crate::cluster) fn read_local(
        &mut self,
        at: NodeId,
        (ballot, fence): (Ballot, Option<Slot>),
        index: Option<Slot>,
    ) -> [ClusterEvent; 2] {
        let token = self.next_read;
        self.next_read += 1;
        self.read_basis.insert(token, ballot);
        self.read_served.insert(token);
        [
            ClusterEvent::ReadStart {
                ctx: token,
                ballot,
                fence,
            },
            ClusterEvent::ReadServe {
                at,
                ctx: token,
                index,
            },
        ]
    }

    /// `applied`: a party applied `slot`, above every slot applied so far.
    pub(in crate::cluster) fn applied(&mut self, slot: Slot) -> Option<ClusterEvent> {
        (self.applied < Some(slot)).then(|| {
            self.applied = Some(slot);
            ClusterEvent::Applied { slot }
        })
    }
}
