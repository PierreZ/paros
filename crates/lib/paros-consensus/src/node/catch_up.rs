use super::{BTreeMap, Ballot, ColocatedNode, Command, Message, NodeId, NodeRole, Slot};
use crate::contract::write::WriteOp;
use crate::journal::ClientId;
use crate::journal::state::JournalState;
use crate::replica::catch_up::Page;
use crate::replica::catch_up::serve::{Served, SlotPage, TablePage, serve};
use std::collections::BTreeSet;

use crate::contract::limits::{CATCHUP_BATCH, TABLE_PAGE};

impl ColocatedNode {
    /// Route one catch-up message: a request, a page of decided slots or
    /// a trim point.
    pub(super) fn step_catch_up(&mut self, msg: Message) {
        match msg {
            Message::CatchUpRequest {
                from,
                from_slot,
                table_from,
            } => self.on_catchup_request(from, from_slot, table_from),
            Message::CatchUpResponse {
                from,
                entries,
                ends,
            } => self.on_catchup_response(from, entries, ends),
            Message::TrimmedTo {
                from,
                point,
                state,
                start,
                next,
            } => self.on_trimmed_to(from, point, TablePage { state, start, next }),
            _ => unreachable!("step routes only catch-up messages here"),
        }
    }

    /// Serve a lagging peer's catch-up request by replaying the decided range.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = from.0, from_slot = from_slot.0)))]
    pub(super) fn on_catchup_request(
        &mut self,
        from: NodeId,
        from_slot: Slot,
        table_from: Option<ClientId>,
    ) {
        // Wire hygiene: history is served to a node of the pool, or, on a
        // deployment with a replica tier, to a replica (its id is outside the
        // pool by construction), never to an arbitrary id.
        if !self.is_reply_addressable(from) {
            return;
        }
        let writes = self.pending_writes.len();
        let promised = self.acceptor.promised();
        self.old_pulls.forget(from);
        self.serve_catchup(from, from_slot, table_from);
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
    pub(super) fn serve_catchup(
        &mut self,
        to: NodeId,
        from_slot: Slot,
        table_from: Option<ClientId>,
    ) {
        if (self.old_pulls).defer(&self.replica, &self.learned, (to, from_slot, table_from)) {
            return;
        }
        let me = self.config.id;
        match serve(
            &mut self.replica,
            &self.learned,
            (to, from_slot, table_from),
            &self.limits,
        ) {
            Some(Served::Trimmed { point, pages }) => {
                for TablePage { state, start, next } in pages {
                    self.send(
                        to,
                        Message::TrimmedTo {
                            from: me,
                            point,
                            state,
                            start,
                            next,
                        },
                    );
                }
            }
            Some(Served::Slots(pages)) => {
                for SlotPage { entries, last } in pages {
                    self.send(
                        to,
                        Message::CatchUpResponse {
                            from: me,
                            entries,
                            ends: last.then_some(from_slot),
                        },
                    );
                }
            }
            None => {}
        }
    }

    /// The slots whose records this node waits for: it holds them only on
    /// disk ([`Replica::window`](crate::replica::Replica::window)). The driver
    /// reads their learned records after each batch that it gave back, and
    /// steps them in with [`ColocatedNode::recalled`]. A bounded part of the
    /// need, in the order to read them; empty when nothing waits.
    #[must_use]
    pub fn recalls(&self) -> Vec<Slot> {
        self.old_pulls.recalls(&self.replica, &self.learned)
    }

    /// The slots below the window learned again whose record no fsync covers
    /// yet: memory holds these records too.
    #[must_use]
    pub fn healed(&self) -> &BTreeSet<Slot> {
        self.learned.healed()
    }

    /// Take the learned `records` that the driver read for
    /// [`ColocatedNode::recalls`]: the first of the named slots, one at least,
    /// each as its [`WriteOp::Learned`] wrote it. The fold, the truncation or
    /// the catch-up answer that waited goes on, and its writes and messages
    /// join the next [`ColocatedNode::ready`] batch. A record that no step
    /// needs any more is ignored.
    ///
    /// ```
    /// use paros_consensus::ColocatedNode;
    /// use paros_consensus::contract::{MemStorage, Storage};
    ///
    /// /// The end of a driver's loop, when `ready()` is empty: whether the node
    /// /// got records, so that the loop goes on. `None`: the disk lost a record
    /// /// since the node started. The process stops, and the next start finds
    /// /// the damage ([`Storage::learned_faulty`]).
    /// fn give_back(node: &mut ColocatedNode, disk: &MemStorage) -> Option<bool> {
    ///     let slots = node.recalls();
    ///     if slots.is_empty() {
    ///         return Some(false);
    ///     }
    ///     let read = slots.iter().map(|slot| Some((*slot, disk.learned(*slot)?)));
    ///     node.recalled(read.collect::<Option<_>>()?);
    ///     Some(true)
    /// }
    /// # use paros_consensus::journal::JournalId;
    /// # use paros_consensus::{Config, Limits, NodeId};
    /// # let disk = MemStorage::new(Config::new(NodeId(1), JournalId::UNSET).with_peers([NodeId(1)]));
    /// # let mut node = ColocatedNode::new(&disk, Limits::DEFAULT);
    /// assert_eq!(give_back(&mut node, &disk), Some(false), "a new node waits for nothing");
    /// ```
    ///
    /// # Panics
    ///
    /// If a batch is in flight, or an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, records = records.len())))]
    pub fn recalled(&mut self, records: BTreeMap<Slot, (Ballot, Command)>) {
        self.assert_landed();
        let marks = self.durable_marks();
        self.learned.recall(self.replica.window(), records);
        self.advance_chosen_index();
        self.answer_old_pulls();
        self.learned.forget_recalled(self.replica.fold_reads());
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// Answer the requests that waited for old records and no longer do. Each
    /// place that brings records back or raises the learned floor calls it.
    pub(super) fn answer_old_pulls(&mut self) {
        for (to, from_slot, table_from) in (self.old_pulls).take_ready(&self.replica, &self.learned)
        {
            self.serve_catchup(to, from_slot, table_from);
        }
    }

    /// The slot below which a learned record may leave the memory.
    pub(super) fn durable_mark(&self) -> Slot {
        self.reported.min(self.acceptor.first_slot())
    }

    /// Let go of the oldest learned records past the memory limit
    /// ([`Limits::window_bytes`](crate::contract::limits::Limits::window_bytes)).
    /// Called when a batch is durable: the last report covers every slot below
    /// it. A slot at or above the acceptor floor stays, because the vote
    /// paths compare a vote with its learned record.
    pub(crate) fn shrink_window(&mut self) {
        let durable = self.durable_mark();
        self.replica
            .shrink(&mut self.learned, self.limits.window_bytes, durable);
    }

    /// Learn every decided entry a peer replayed to us. Each is chosen (durable,
    /// quorum-decided), so `mark_chosen` writes its learned record and advances
    /// the contiguous prefix — filling the hole a missed `Accept`+`Commit` left.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, entries = entries.len())))]
    pub(super) fn on_catchup_response(
        &mut self,
        from: NodeId,
        entries: BTreeMap<Slot, (Ballot, Command)>,
        ends: Option<Slot>,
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
        // The end of an answer asks the same peer for the next slots at
        // once while a beat told of more: a long backlog drains at the pace
        // of the answers, not one per beat.
        if self.catch_up.asks_more(ends, self.replica.chosen_index()) {
            probe!(
                reachable,
                "catch-up: a page asks for the next one before the beat"
            );
            let request = self.catch_up_request(self.first_unchosen());
            self.send(from, request);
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

    /// Gather `page` of the client table of the trim point `point`: the whole
    /// journal state at the point once every page came. Until then `None`,
    /// and the node asks `from` for the page that it waits for when no
    /// request of its own still brings it.
    ///
    /// A beat makes a leader pull nothing, so with no replica tier and no
    /// stall a push is its only retry of a lost request
    /// ([`CatchUp::push_falls_short`]).
    ///
    /// [`CatchUp::push_falls_short`]: crate::replica::catch_up::CatchUp::push_falls_short
    fn gather_table(&mut self, from: NodeId, point: Slot, page: TablePage) -> Option<JournalState> {
        let rows = page.state.clients.len();
        let retry = self.role == NodeRole::Leader
            && self
                .catch_up
                .push_falls_short(point, page.start, rows, &self.limits);
        let took =
            (self.catch_up).take_page(point, page.state, page.start, page.next, &self.limits);
        if matches!(took, Page::More(_) | Page::Ended(_)) {
            probe!(
                reachable,
                "catch-up: a trim point crosses in several pages of the client table"
            );
        }
        let asks = match took {
            Page::Whole(state) => return Some(state),
            Page::More(_) => false,
            Page::Ended(_) | Page::Restart => true,
            Page::Ignore => {
                if retry {
                    probe!(
                        reachable,
                        "catch-up: a push of taken pages asks for the page after them"
                    );
                }
                retry
            }
        };
        if asks {
            let request = self.catch_up_request(self.catch_up_need());
            self.send(from, request);
        }
        None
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
    /// A client table larger than one page crosses in several `TrimmedTo`
    /// of one point ([`TablePage`]), several for one request: the node
    /// gathers them, asks the same peer for the next ones when an answer
    /// ends ([`Page::Ended`]), and jumps only with the last one.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, point = point.0)))]
    fn on_trimmed_to(&mut self, from: NodeId, point: Slot, page: TablePage) {
        // Wire hygiene: a jump drops every record below `point`, so only a
        // pooled peer's or a tier replica's trim point moves the floor. A
        // correct peer cuts each page at `TABLE_PAGE` rows, so a longer
        // page is ignored whole.
        if !self.is_reply_addressable(from)
            || point <= self.learned.floor()
            || page.state.clients.len() > TABLE_PAGE
        {
            return;
        }
        // A jump is taken only as the answer to an open request of this node
        // that asked below the point (`CatchUp::takes_trim`): a request whose range
        // the node already holds is answered and closed. A peer also sends a
        // trim point unasked, when it pushes a decided prefix to a node whose
        // beat is behind; such a node asks the peer from the first slot it
        // misses, and takes the answer.
        // For a point at or below that slot, only the first page of the table
        // asks for the slots that follow. The later pages ask nothing, and the
        // next pull does.
        let need = self.catch_up_need();
        if !self.catch_up.takes_trim(need, point) {
            if point > need || page.start.is_none() {
                let request = self.catch_up_request(need);
                self.send(from, request);
            }
            return;
        }
        let Some(state) = self.gather_table(from, point, page) else {
            return;
        };
        self.end_past_floor(point);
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
        self.answer_old_pulls();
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
    }
}
