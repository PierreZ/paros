use super::{BTreeMap, Ballot, ColocatedNode, Command, Message, NodeId, Slot};
use crate::contract::write::WriteOp;
use crate::journal::state::JournalState;
use crate::replica::ChosenLog;

use crate::contract::limits::CATCHUP_BATCH;
use crate::types::Weigh;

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
        let Some(ci) = self.replica.chosen_index() else {
            return;
        };
        // Below our floor the decided entries have been trimmed away, so no
        // contiguous `CatchUpResponse` can replay them. Tell the peer where
        // the retained log starts (#186): it jumps to our trim point, takes
        // the journal state our log folded to below it (#204), and asks again
        // from there. No bytes (paros runs no application) and no ballot (the
        // peer's promise does not move, #180).
        let point = self.learned.floor();
        if from_slot < point {
            self.send(
                to,
                Message::TrimmedTo {
                    from: me,
                    point,
                    state: self.replica.journal_base(),
                },
            );
            return;
        }
        if from_slot > ci {
            return;
        }
        // Both early exits above bound the served range: it starts at or above
        // our floor (entries below it are truncated) and reaches at most our
        // contiguous chosen prefix (everything served is decided).
        assert!(
            from_slot >= self.learned.floor(),
            "catch-up is served from at or above the floor"
        );
        assert!(
            from_slot <= ci,
            "catch-up is served from inside the chosen prefix"
        );
        let mut entries: BTreeMap<Slot, (Ballot, Command)> = BTreeMap::new();
        let mut expected = from_slot;
        let mut bytes = 0_u64;
        let mut cut = false;
        for slot in self.replica.chosen().range(from_slot..=ci) {
            if entries.len() >= CATCHUP_BATCH {
                break;
            }
            // Per-slot attribution (Stage 8): this node serves only what it can
            // read. Its own faulty chosen record leaves a hole in `chosen`; the
            // replay stops *at* the hole rather than skipping it — a response
            // with a silent gap would let the requester's contiguous walk stall
            // on a range this reply claimed to cover. Another peer (or its
            // trim point) serves past the hole; faulty means silence, not
            // garbage.
            if *slot != expected {
                probe!(
                    reachable,
                    "catch-up: a replay stops at the server's own faulty chosen record"
                );
                break;
            }
            expected = Slot(slot.0 + 1);
            // The command and the ballot it was learned at are the record
            // of this slot in the replica's learned log: a slot known chosen
            // holds its learned record.
            let (ballot, command) = self
                .learned
                .record(*slot)
                .expect("a chosen slot holds its learned record");
            // The byte budget (`Limits::page_bytes`): a page always holds
            // its first entry, so a command above the budget still crosses.
            let weight = command.weight();
            if !entries.is_empty() && bytes.saturating_add(weight) > self.limits.page_bytes {
                probe!(
                    reachable,
                    "catch-up: a replay page stops at its byte budget"
                );
                cut = true;
                break;
            }
            bytes = bytes.saturating_add(weight);
            entries.insert(*slot, (ballot, command.clone()));
        }
        if entries.is_empty() {
            return;
        }
        // A replay page is bounded, contiguous from the requested slot, and
        // decided end to end.
        assert!(entries.len() <= CATCHUP_BATCH, "a catch-up page is bounded");
        assert!(
            entries.len() == 1 || bytes <= self.limits.page_bytes,
            "a catch-up page honours its byte budget"
        );
        assert!(
            entries.keys().next() == Some(&from_slot),
            "a catch-up page starts at the requested slot"
        );
        assert!(
            entries.keys().next_back().is_some_and(|last| *last <= ci),
            "a catch-up page ends inside the chosen prefix"
        );
        assert!(
            entries
                .keys()
                .zip(entries.keys().skip(1))
                .all(|(a, b)| b.0 == a.0 + 1),
            "a catch-up page is contiguous"
        );
        // A page stops only at its bound, at its byte budget, at the end of
        // the prefix, or at the server's own hole: never short of a chosen
        // slot it could serve (#269: a mutant that cut every page after one
        // entry survived).
        let last = *entries.keys().next_back().expect("a non-empty page");
        assert!(
            entries.len() == CATCHUP_BATCH
                || cut
                || last == ci
                || !self.replica.chosen().contains(&Slot(last.0 + 1)),
            "a catch-up page stops only at its bound, its byte budget, the prefix's end or a hole"
        );
        self.send(to, Message::CatchUpResponse { from: me, entries });
    }

    /// Learn every decided entry a peer replayed to us. Each is chosen (durable,
    /// quorum-decided), so `mark_chosen` records it authoritatively and advances
    /// the contiguous prefix — filling the hole a missed `Accept`+`Commit` left.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, entries = entries.len())))]
    pub(super) fn on_catchup_response(
        &mut self,
        from: NodeId,
        entries: BTreeMap<Slot, (Ballot, Command)>,
    ) {
        // Wire hygiene: each learned entry raises the durable promise to
        // its ballot, so only a pooled peer teaches history. A correct peer
        // cuts each page at `CATCHUP_BATCH`, so a longer page is ignored
        // whole: no handler takes an input of unbounded size.
        if !self.in_pool(from) || entries.len() > CATCHUP_BATCH {
            return;
        }
        let chosen = self.replica.chosen_index();
        let floor = self.acceptor.first_slot();
        for (slot, (ballot, command)) in entries {
            self.mark_chosen(slot, &command, ballot);
        }
        // Learning history only ever extends it.
        assert!(
            self.replica.chosen_index() >= chosen,
            "a replay never rewinds the prefix"
        );
        assert!(
            self.acceptor.first_slot() >= floor,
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
    /// `specs/tla/truncation/`). A node that jumps keeps the promise it made, and a
    /// candidate campaigning here still collects promises by Phase 1.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, point = point.0)))]
    pub(super) fn on_trimmed_to(&mut self, from: NodeId, point: Slot, state: JournalState) {
        // Wire hygiene: a jump drops every record below `point`, so only a
        // pooled peer's trim point moves the floor.
        if !self.in_pool(from) || point <= self.learned.floor() {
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
        let promised = self.acceptor.promised();
        let old_floor = self.learned.floor();
        let old_chosen_index = self.replica.chosen_index();
        self.learned.drop_below(point);
        let sealed = self.replica.trim_to(&self.learned, point, state);
        self.pending_writes.push(WriteOp::TrimmedTo {
            point,
            state: sealed,
        });
        // The acceptor floor follows the fold of this node's replica (#1791
        // part 2 moves it to the floor point of `f + 1` replicas).
        if point > self.acceptor.first_slot() {
            self.acceptor.raise_floor(point, &mut self.pending_writes);
        }
        // The jump answers every request open below the point.
        self.catch_up.answered();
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
        self.proposer.probe_retain_from(point);
        self.proposer.rounds_mut().retain_from(point);
        self.proposer.raise_next_slot(point);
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
            self.proposer.next_slot() >= self.acceptor.first_slot(),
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
    }
}
