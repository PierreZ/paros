use super::{BTreeMap, Ballot, ColocatedNode, Command, Message, NodeId, Slot};
use crate::contract::write::WriteOp;
use crate::journal::state::JournalState;
use crate::replica::catch_up::serve::{Served, serve};

use crate::contract::limits::CATCHUP_BATCH;

impl ColocatedNode {
    /// Serve a lagging peer's catch-up request by replaying the decided range.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = from.0, from_slot = from_slot.0)))]
    pub(super) fn on_catchup_request(&mut self, from: NodeId, from_slot: Slot) {
        // Wire hygiene: history is served to a node of the pool, or, on a
        // deployment with a replica tier, to a replica (its id is outside the
        // pool by construction), never to an arbitrary id.
        if !self.is_reply_addressable(from) {
            return;
        }
        let writes = self.pending_writes.len();
        let promised = self.acceptor.promised();
        self.serve_catchup(from, from_slot);
        // Negative space: serving history is a pure reply.
        assert!(
            self.pending_writes.len() == writes,
            "serving catch-up writes nothing"
        );
        assert!(
            self.acceptor.promised() == promised,
            "serving catch-up moves no promise"
        );
    }

    /// Send `to` the decided `(ballot, entry)` per slot for a bounded range at or
    /// after `from_slot`, up to our own contiguous chosen prefix. A node with
    /// nothing chosen at or above `from_slot` sends nothing. Every entry is chosen —
    /// durable and quorum-decided — so the recipient may learn it directly (the
    /// same safety a `Commit` relies on). Used both to answer a pull
    /// ([`Message::CatchUpRequest`]) and to push a decided prefix to a peer whose
    /// heartbeat `commit` shows it is behind us.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, to = to.0, from_slot = from_slot.0)))]
    pub(super) fn serve_catchup(&mut self, to: NodeId, from_slot: Slot) {
        let me = self.config.id;
        match serve(
            &self.replica,
            &self.learned,
            from_slot,
            self.limits.page_bytes,
        ) {
            Some(Served::Trimmed { point, state }) => {
                self.send(
                    to,
                    Message::TrimmedTo {
                        from: me,
                        point,
                        state,
                    },
                );
            }
            Some(Served::Page(entries)) => {
                self.send(to, Message::CatchUpResponse { from: me, entries });
            }
            None => {}
        }
    }

    /// Learn every decided entry a peer replayed to us. Each is chosen (durable,
    /// quorum-decided), so `mark_chosen` writes its learned record and advances
    /// the contiguous prefix — filling the hole a missed `Accept`+`Commit` left.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, entries = entries.len())))]
    pub(super) fn on_catchup_response(
        &mut self,
        from: NodeId,
        entries: BTreeMap<Slot, (Ballot, Command)>,
    ) {
        // Wire hygiene: each learned entry is written to the learned log and
        // ends the campaigns below its ballot, so only a pooled peer, or a
        // replica of the tier (it
        // holds the slots below the floor point that the acceptors
        // dropped), teaches history. A correct peer
        // cuts each page at `CATCHUP_BATCH`, so a longer page is ignored
        // whole: no handler takes an input of unbounded size.
        if !self.is_reply_addressable(from) || entries.len() > CATCHUP_BATCH {
            return;
        }
        let chosen = self.replica.chosen_index();
        let floor = self.learned.floor();
        for (slot, (ballot, command)) in entries {
            self.mark_chosen(slot, &command, ballot);
        }
        // Learning history only ever extends it.
        assert!(
            self.replica.chosen_index() >= chosen,
            "a replay never rewinds the prefix"
        );
        assert!(
            self.learned.floor() >= floor,
            "a replay never lowers the floor"
        );
    }

    /// Jump below a peer's trim point (#186): the peer trimmed the prefix
    /// this node asked for, so everything below `point` is chosen and gone
    /// cluster-wide. Drop what this node still holds below it, move the
    /// chosen index to at least `point - 1`, raise the floor to `point`,
    /// take the journal state the peer's log folded to below it (#204) when
    /// this node's own fold has not reached the point, and let the walk and the
    /// next catch-up continue from there. A point at or below our floor
    /// teaches nothing and is ignored.
    ///
    /// The promise does not move (#180): nothing a trim point says is about
    /// a ballot (`Agreement` with the control `trim_promise` of
    /// `301b57d:specs/tla/truncation/`). A node that jumps keeps the promise it made, and a
    /// candidate campaigning here still collects promises by Phase 1.
    ///
    /// A jump past the acceptor floor ends the campaign or the leadership of
    /// this node (`end_past_floor`), and the node campaigns again at once, as
    /// if its election clock had run out. No higher ballot ended its work, so
    /// no other node leads, and the followers still believe in this node: they
    /// wait their whole timeout before they campaign. With the timeouts that
    /// grow after lost campaigns, that wait can last longer than the leader
    /// takes to win again.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, point = point.0)))]
    pub(super) fn on_trimmed_to(&mut self, from: NodeId, point: Slot, state: JournalState) {
        // Wire hygiene: a jump drops every record below `point`, so only a
        // pooled peer's or a tier replica's trim point moves the floor.
        if !self.is_reply_addressable(from) || point <= self.learned.floor() {
            return;
        }
        // A jump is taken only as the answer to an open request of this node
        // that asked below the point (`CatchUp::takes_trim`): a request whose range
        // the node already holds is answered and closed. A peer also sends a
        // trim point unasked, when it pushes a decided prefix to a node whose
        // beat is behind; such a node asks the peer from the first slot it
        // misses, and takes the answer.
        if !self.catch_up.takes_trim(self.catch_up_need(), point) {
            let request = self.catch_up_request(self.catch_up_need());
            self.send(from, request);
            return;
        }
        let ended = self.end_past_floor(point);
        let promised = self.acceptor.promised();
        let old_floor = self.learned.floor();
        let old_chosen_index = self.replica.chosen_index();
        let sealed = self.replica.trim_to(&self.learned, point, state);
        self.learned.drop_below(point);
        self.pending_writes.push(WriteOp::TrimmedTo {
            point,
            state: sealed,
        });
        // A probe blocked below the point is resolved by the jump as well:
        // the slot is chosen and gone cluster-wide (#409, the split-floor
        // outage reaches it).
        probe!(
            sometimes,
            self.proposer
                .probe()
                .is_some_and(|probe| probe.blocked().first().is_some_and(|s| *s < point)),
            "catch-up: a trim-point jump resolves a repair probe's blocked slot"
        );
        // The acceptor floor stays, as at a compaction: only a floor point
        // moves it.
        self.drop_work_below(point);
        // The jump answers every request open below the point.
        self.catch_up.answered();
        // Postconditions: the floor lands exactly on the point and never
        // regresses, the chosen index covers everything below it and never
        // rewinds, and the promise did not move.
        assert!(
            self.learned.floor() == point,
            "a trim-point jump raises the floor to the point"
        );
        assert!(
            point > old_floor,
            "a trim-point jump never lowers the floor"
        );
        assert!(
            self.first_unchosen() >= point,
            "a trim-point jump chooses everything below the point"
        );
        assert!(
            Some(Slot(point.0 - 1)) <= self.replica.chosen_index(),
            "a trim-point jump's chosen index covers the point"
        );
        assert!(
            self.replica.chosen_index() >= old_chosen_index,
            "a trim-point jump never rewinds the chosen index"
        );
        assert!(
            self.acceptor.promised() == promised,
            "a trim-point jump never moves the promise"
        );
        assert!(
            self.proposer.next_slot() >= point,
            "a trim-point jump carries the allocator past the dropped prefix"
        );
        assert!(
            self.proposer
                .probe()
                .is_none_or(|probe| probe.blocked().first().is_none_or(|s| *s >= point)),
            "a repair probe surviving a trim-point jump keeps only retained slots"
        );
        // Re-drive the contiguous walk: a `Commit` learned out of order may
        // already sit in `chosen` just above the point, and without the walk
        // this node would freeze there — catch-up loops (`mark_chosen`
        // returns early for a slot already in `chosen`).
        self.advance_chosen_index();
        if ended {
            self.campaign_now(Ballot::zero());
        }
    }
}
