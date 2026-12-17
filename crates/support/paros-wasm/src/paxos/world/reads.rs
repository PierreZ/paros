//! The read a client may ask for — the leaderless read of Compartmentalized
//! Paxos §3.4, the only read paros serves — and the one place it is
//! answered. A client reads through a client reader
//! ([`paros_consensus::reader::Reader`]) beside the node it asks: the
//! reader asks a row of acceptors, then sends the read to the node.

use paros_consensus::membership::ReaderId;
use paros_consensus::quorum_read::ReadState;
use paros_consensus::reader::Reader;
use paros_consensus::{Message, NodeId, Slot};

use crate::paxos::action::ActionError;
use crate::paxos::narration::{NarrationKind, prefix_at, who};
use crate::paxos::world::history::PendingRead;
use crate::paxos::world::{Envelope, Party, World};

impl World {
    /// A client asks `id` for a **leaderless** read (Compartmentalized Paxos
    /// §3.4).
    ///
    /// The client's reader beside `id` asks a Phase-1 quorum — one row of a
    /// grid, the whole membership under a majority — for the highest slot
    /// each of them has voted in, takes the maximum, and sends the read to
    /// `id` at that index. `id` answers once its own applied prefix covers
    /// it. No leader is asked, no beat is sent, and no clock is read. Any
    /// node may serve one: a leader, a follower, a node that is not even an
    /// acceptor.
    ///
    /// # Errors
    ///
    /// An [`ActionError`] naming why the move was not available; see
    /// [`ActionErrorCode`](crate::paxos::action::ActionErrorCode).
    pub fn quorum_read(&mut self, id: NodeId, client: u64) -> Result<(), ActionError> {
        let index = self.require_live(id)?;
        let position = self.require_client(client)?;
        let ctx = self.next_read_ctx;
        self.next_read_ctx += 1;
        let issued = self.take_event();
        let basis = self.nodes[index]
            .as_ref()
            .and_then(paros_consensus::ColocatedNode::read_basis);
        let row = basis
            .as_ref()
            .and_then(|basis| basis.config().row_of(0))
            .map_or("every acceptor", |_| "one row of acceptors");
        self.clients[position].reads.push(PendingRead {
            ctx,
            node: id,
            // A quorum read captures nothing when it opens: the index is the
            // maximum watermark the row reports, and the row has not answered
            // yet. `serve_read` fills it in.
            index: None,
            served: false,
            issued,
            served_at: None,
        });
        // The reader beside `id` is named after it, and the world routes
        // its answers to `id`'s address.
        let reader = self
            .readers
            .entry(id)
            .or_insert_with(|| Reader::new(ReaderId(id.0), 1));
        if let Some(basis) = basis {
            reader.learn_basis(basis);
        }
        let _ = reader.read(ctx, id, None);
        self.narrate(
            NarrationKind::Read,
            format!(
                "Client {client} reads at {}, and does not ask the leader. Its reader asks {row} \
                 one question: what is the highest slot you have voted in? The largest of those \
                 answers is the index this read must reach before {} answers it.",
                who(id),
                who(id)
            ),
        );
        self.pump_reader(id);
        Ok(())
    }

    /// Whether `message`, addressed to `id`, is for the reader beside it.
    pub(super) fn reader_takes(&self, id: NodeId, message: &Message) -> bool {
        matches!(
            message,
            Message::PreReadAck { .. } | Message::ReadRefused { .. }
        ) && self.readers.contains_key(&id)
    }

    /// Hand an answer to the reader beside `id`.
    pub(super) fn reader_step(&mut self, id: NodeId, message: Message) {
        if let Some(reader) = self.readers.get_mut(&id) {
            reader.step(message);
        }
        self.pump_reader(id);
    }

    /// One tick of the reader beside `id`, if it has one.
    pub(super) fn tick_reader(&mut self, id: NodeId) {
        if let Some(reader) = self.readers.get_mut(&id) {
            reader.tick();
        }
        self.pump_reader(id);
    }

    /// Put what the reader beside `id` released on the wire, from `id`.
    fn pump_reader(&mut self, id: NodeId) {
        let Some(reader) = self.readers.get_mut(&id) else {
            return;
        };
        for (to, message) in reader.take_messages() {
            self.send(Party::Node(id), Party::Node(to), Envelope::Node(message));
        }
    }

    pub(super) fn serve_read(&mut self, state: ReadState) {
        let mut served = false;
        let stamp = self.next_event;
        for client in &mut self.clients {
            for read in &mut client.reads {
                if read.ctx == state.ctx {
                    read.served = true;
                    read.index = state.index;
                    read.served_at = Some(stamp);
                    served = true;
                }
            }
        }
        if !served {
            return;
        }
        self.next_event += 1;
        let at = prefix_at(state.index);
        let text = format!(
            "The read at ctx {} is served at {at}, and no leader was asked. A Phase-1 quorum \
             reported the highest slot each member had voted in. A Phase-2 quorum chose every \
             write acknowledged before this read began. A Phase-1 quorum and a Phase-2 quorum \
             always share an acceptor, so the maximum they reported is at or above that write. \
             This node has now applied that far.",
            state.ctx
        );
        self.narrate(NarrationKind::Read, text);
    }

    /// Every read a client asked for that has been served, as
    /// `(ctx, index)`.
    #[must_use]
    pub fn served_reads(&self) -> Vec<(u64, Option<Slot>)> {
        self.clients
            .iter()
            .flat_map(|c| c.reads.iter())
            .filter(|r| r.served)
            .map(|r| (r.ctx, r.index))
            .collect()
    }

    /// Every read a client asked for, as `(node, index, served)`.
    #[must_use]
    pub fn reads(&self) -> Vec<(NodeId, Option<Slot>, bool)> {
        self.clients
            .iter()
            .flat_map(|client| client.reads.iter())
            .map(|read| (read.node, read.index, read.served))
            .collect()
    }

    /// The reads a client asked for that have not been served.
    #[must_use]
    pub fn unserved_reads(&self) -> usize {
        self.clients
            .iter()
            .flat_map(|c| c.reads.iter())
            .filter(|r| !r.served)
            .count()
    }

    /// How many beats any leader has broadcast since the level began.
    #[must_use]
    pub fn beats_broadcast(&self) -> u64 {
        self.beats_broadcast
    }
}
