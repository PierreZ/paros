//! The node's **acceptor wiring**: how a `Prepare` and an `Accept` on the wire
//! reach the [`Acceptor`](crate::acceptor::Acceptor) component, and the role
//! couplings a deployment adds around pure voting — a `Prepare` that deposes
//! a stale leadership, an `Accept` whose named leader is adopted as the leader hint, the
//! configuration a ballot carries. The component decides; this module builds
//! the reply and keeps the node's volatile leadership consistent with it.

use super::{
    Ballot, ColocatedNode, Command, Message, NextCampaign, NodeId, NodeRole, Party, Slot, WriteOp,
    command_fingerprint,
};
use crate::acceptor::{AcceptOutcome, PrepareOutcome};
use crate::contract::write::AcceptorWrite;
use crate::membership::AcceptorConfig;

impl ColocatedNode {
    // ---- acceptor ---------------------------------------------------------

    /// Acceptor: a candidate prepares `ballot` for every slot `>= from_slot`.
    /// Promote the promise if `ballot` is strictly higher, re-affirm it at the
    /// same ballot (a paged campaign's continuation, no write), and reply
    /// `Promise` with the accepted suffix in both cases; below the promise, or
    /// below the floor, reply `Nack`.
    ///
    /// The membership guard is **not** "the sender is in my current
    /// configuration" (#121): a leader of a newer configuration must be able
    /// to prepare the acceptors of every *older* one — the members that keep
    /// answering Phase 1 for the ballots they took part in until GC retires
    /// them — and it need not be a member of that older configuration itself.
    /// The guard is "the ballot's owner — the campaigning candidate, which is
    /// always [`Ballot::node`] since Phase 1 is never proxied — and the
    /// `reply_to` address are both pooled nodes".
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = reply_to.0, round = ballot.round, from_slot = from_slot.0)))]
    pub(super) fn on_prepare(
        &mut self,
        reply_to: NodeId,
        ballot: Ballot,
        from_slot: Slot,
        config: Option<AcceptorConfig>,
    ) {
        let me = self.config.id;
        let writes_at_entry = self.pending_writes.len();
        // A Promise continuation is valid only for the pooled proposer named
        // by the ballot. The reply address is checked against the pool too,
        // so a promise never answers an arbitrary wire id.
        if !self.in_pool(reply_to) || !self.in_pool(ballot.node) {
            return;
        }
        match self
            .acceptor
            .prepare(ballot, from_slot, &mut self.pending_writes)
        {
            // Floor guard: a Prepare whose `from_slot` is below our compaction
            // floor cannot be promised. We truncated the accepted entries for
            // `[from_slot, first_slot)`, so our Promise could not report them,
            // and the candidate would treat those already-chosen slots as free
            // and re-propose a different value: two values chosen for one
            // slot. Nack *without* raising our promise (so a blind laggard
            // cannot ratchet our promise up and depose a healthy leader);
            // those slots are chosen, and the candidate must recover them out
            // of band (`TrimmedTo`). The TLA+ model `301b57d:specs/tla/truncation/`
            // checks this guard as `NoFillChosen` and `Recoverable`: with
            // it off, a split floor lets a new leader fill a chosen slot
            // with a `Noop`.
            PrepareOutcome::BelowFloor => {
                // Negative space: a below-floor Nack is a pure reply — nothing
                // durable moved.
                assert!(
                    self.pending_writes.len() == writes_at_entry,
                    "a nacked prepare queues no durable write"
                );
                self.push_nack(Party::Node(reply_to), ballot, from_slot);
            }
            PrepareOutcome::Refused => {
                // Negative space: a Nack means the prepare lost — the promise
                // was already at or above it and must not have moved.
                assert!(
                    ballot <= self.acceptor.promised(),
                    "a nacked prepare never raises the promise"
                );
                assert!(
                    self.pending_writes.len() == writes_at_entry,
                    "a nacked prepare queues no durable write"
                );
                self.push_nack(Party::Node(reply_to), ballot, from_slot);
            }
            PrepareOutcome::Promised { raised } => {
                // Another proposer's Prepare closes this node's campaign or
                // leadership: a leader's or a candidate's promise sits at its
                // own ballot, so another proposer's ballot here is higher.
                if ballot.node != me && self.role != NodeRole::Follower {
                    probe!(
                        reachable,
                        "acceptor: another proposer's Prepare closes a live campaign"
                    );
                    self.become_follower(None);
                }
                if self.prepare_restarts_clock(ballot, config.as_ref()) {
                    self.election_elapsed = 0;
                    self.next_campaign = NextCampaign::OnTimeout;
                }
                // The configuration this ballot was registered with: what this
                // node's own next campaign registers (a matchmaker deployment).
                self.follow_ballot(ballot, config);
                // A `Promise` claims exactly this: the promise now sits at the
                // prepared ballot, and the operating ballot followed it up.
                assert!(
                    self.acceptor.promised() == ballot,
                    "a promise reply carries the exact promised ballot"
                );
                assert!(
                    self.ballot >= ballot,
                    "the operating ballot follows a raised promise"
                );
                let page = self.acceptor.promise_page(
                    from_slot,
                    self.limits.promise_page,
                    self.limits.page_bytes,
                );
                // A small byte budget (`Limits::page_bytes`) cuts a page
                // before its count is full.
                probe!(
                    sometimes,
                    page.next_from_slot.is_some()
                        && page.accepted.len() + page.faulty.len() < self.limits.promise_page,
                    "phase1: a promise page stops at its byte budget"
                );
                // The paging paths a small promise page makes run (#338): a
                // suffix over several pages, and a full page that mixes
                // readable and faulty entries (the merge order decides it).
                probe!(
                    sometimes,
                    page.next_from_slot.is_some(),
                    "phase1: a promise page carries a continuation cursor"
                );
                probe!(
                    sometimes,
                    page.next_from_slot.is_some()
                        && !page.accepted.is_empty()
                        && !page.faulty.is_empty(),
                    "phase1: a full promise page mixes readable and faulty entries"
                );
                // The durability claim behind a promise raised by this very
                // message, paired with its write: the batch flushed before
                // this send carries the matching raise. Scoped to the raise —
                // a same-ballot page continuation re-sends no write, because
                // the raise's own earlier batch already persisted it. O(N)
                // scan of the batch, always-on by choice.
                if raised {
                    assert!(
                        self.pending_writes.iter().any(|op| matches!(
                            op,
                            WriteOp::Acceptor(AcceptorWrite::SetPromise(b)) if *b == ballot
                        )),
                        "a promise reply ships with its durable raise in the batch"
                    );
                }
                self.send(
                    reply_to,
                    Message::Promise {
                        from: me,
                        ballot,
                        from_slot,
                        accepted: page.accepted,
                        faulty: page.faulty,
                        next_from_slot: page.next_from_slot,
                        // The plain path sends no testimony (no matchmaker
                        // registration exists to skip).
                        won: self.matchmakers.is_some().then_some(self.phase2_opened),
                    },
                );
            }
        }
    }

    /// Acceptor: a leader — or the proxy leader it delegated the round to
    /// (#142) — asks us to accept `entry` for `slot` at `ballot`. Accept
    /// (and persist) if we have not promised a higher ballot; else `Nack`.
    /// The `Accepted` goes to `reply_to`, the party that folds it; the
    /// `Nack` goes to `leader`, the node this acceptor adopts as its leader
    /// hint, which steps down on it (frankenpaxos: a proxy never sees a
    /// refusal).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = %reply_to, round = ballot.round, slot = slot.0)))]
    pub(super) fn on_accept(
        &mut self,
        reply_to: Party,
        leader: NodeId,
        ballot: Ballot,
        slot: Slot,
        command: Command,
        config: Option<AcceptorConfig>,
    ) {
        // Wire hygiene: this handler adopts `leader` as the leader hint,
        // answers `reply_to`, and promises the ballot, so none of the three
        // ids may sit outside what this deployment knows — a node of the
        // pool, or a proxy of the deployment for the reply party — the same
        // refusal every quorum-counting handler
        // (`on_promise`/`on_accepted`/`on_nack`/`on_heartbeat_ack`) already
        // applies to its sender. Membership of the ballot's configuration is
        // the leader's tally's business: an acceptor accepts any ballot at or
        // above its promise.
        if !self.is_party_addressable(reply_to)
            || !self.in_pool(leader)
            || !self.in_pool(ballot.node)
        {
            return;
        }
        let me = self.config.id;
        let promise_at_entry = self.acceptor.promised();
        let writes_at_entry = self.pending_writes.len();
        match self.acceptor.admit(ballot, slot) {
            // Floor guard: a slot below our floor is already chosen (only
            // chosen slots are ever truncated). Ignore the Accept rather than
            // Nack: the slot is decided, so re-accepting a different value
            // there would break agreement, and a Nack would needlessly depose
            // a leader that can still assemble a quorum on live slots.
            // Heartbeat commit reconciliation heals any real gap.
            AcceptOutcome::BelowFloor => {
                probe!(
                    reachable,
                    "acceptor: an Accept below the compaction floor is ignored, not nacked"
                );
            }
            AcceptOutcome::Admitted => {
                // A leader at this very ballot steps its own round: a proxy
                // leader fanned the leader's `Accept` out to every acceptor,
                // this node among them (#313). One ballot has one proposer,
                // so the vote stands and the leader keeps its role, its hint
                // and its `CheckQuorum` clock.
                let own_round = self.role == NodeRole::Leader && ballot == self.ballot;
                if own_round {
                    // Keep the role, the hint and the CheckQuorum clock.
                } else if leader != me && self.role != NodeRole::Follower {
                    self.become_follower(Some(leader));
                } else {
                    self.leader = Some(leader);
                    self.election_elapsed = 0;
                    self.next_campaign = NextCampaign::OnTimeout;
                }
                // A delegation carries the configuration for its proxy; an
                // acceptor-bound `Accept` carries none, and a plain node
                // ignores the field either way (`learn_config`).
                self.follow_ballot(ballot, config);
                self.acceptor.set_promise(ballot, &mut self.pending_writes);
                let vhash = command_fingerprint(&command);
                // Agreement (P2c): once a value is chosen at a slot, every
                // later ballot proposes it there, so an `Accept` at or above
                // the ballot this node learned the slot chosen at carries the
                // chosen command. A correct leader cannot send another one
                // (decision 30, the trust rule): its Phase 1 met a quorum
                // that holds the chosen value. Another command is a detected
                // safety violation. An `Accept` below that ballot is a
                // deposed leader's round still in flight: a learn raises no
                // promise, so the vote lands, whatever its command.
                if let Some((at, known)) = self.replica.chosen_record_at(&self.learned, slot) {
                    assert!(
                        ballot < at || *known == command,
                        "an Accept for a chosen slot carries the chosen command"
                    );
                }
                // A leader with proxy leaders voted when it opened the round, and
                // then gets the `Accept` of its proxy leader. A link can also
                // deliver an `Accept` twice.
                let held = self.holds_vote(slot, ballot, &command);
                if held {
                    probe!(
                        reachable,
                        "acceptor: an Accept for a vote it holds is answered with no write"
                    );
                } else {
                    self.record_accepted(slot, ballot, command);
                }
                // The `Accepted` reply's durability claim: the promise sits
                // exactly at the accepted ballot, and the matching
                // `AppendAccepted` write is in this same batch
                // (persist-before-send seals it), or in an earlier one.
                assert!(
                    self.acceptor.promised() == ballot,
                    "an accept lands with the promise at its ballot"
                );
                assert!(
                    held || self.pending_writes.iter().any(|op| matches!(
                        op,
                        WriteOp::Acceptor(AcceptorWrite::AppendAccepted { slot: s, .. })
                            if *s == slot
                    )),
                    "an accepted reply ships with its durable append in the batch or an earlier one"
                );
                self.pending_messages.push((
                    reply_to.audience(),
                    Message::Accepted {
                        from: me,
                        ballot,
                        slot,
                        vhash,
                    },
                ));
            }
            AcceptOutcome::Refused => {
                // Negative space, pairing the accept-path promise claim above:
                // the refusal must not have moved the promise — the accept
                // lost precisely because the promise already sat above its
                // ballot.
                assert!(
                    self.acceptor.promised() == promise_at_entry,
                    "a nacked accept never moves the promise"
                );
                // ...and the accepted log is untouched: a refusal is a pure
                // reply, so nothing was staged for the disk (the append is the
                // only way the working log changes on this path).
                assert!(
                    self.pending_writes.len() == writes_at_entry,
                    "a nacked accept queues no durable write"
                );
                // `leader` can be this node: a proxy fans out the round of a
                // leader that has since promised a higher ballot, and the
                // fan-out reaches that leader as one of the acceptors. The
                // `Nack` then comes back to this node, which ignores it as
                // the stale answer of a ballot it no longer leads.
                self.push_nack(Party::Node(leader), ballot, slot);
            }
        }
    }

    /// Queue a `Nack` for `ballot` at `slot` to `to`.
    fn push_nack(&mut self, to: Party, ballot: Ballot, slot: Slot) {
        // A Nack is honest: the slot lies below the floor (a below-floor
        // prepare), or the promise already dominates the refused ballot.
        if slot >= self.acceptor.first_slot() {
            assert!(
                ballot < self.acceptor.promised(),
                "a Nack refuses a ballot below the promise"
            );
        }
        let queued = self.pending_messages.len();
        self.pending_messages.push((
            to.audience(),
            Message::Nack {
                from: self.config.id,
                ballot,
                slot,
                floor: self.acceptor.first_slot(),
            },
        ));
        assert!(
            self.pending_messages.len() == queued + 1,
            "a Nack queues one message"
        );
    }

    /// Whether a Prepare at `ballot`, carrying `config`, that this node
    /// promised restarts its election clock. A node outside the
    /// configuration waits two election timeouts, so that a member
    /// campaigns first (`election_window`). On a matchmaker deployment a
    /// Prepare of its campaign does not restart the clock of a member,
    /// its keep-alive (#428 (paging livelock)) and its re-sends included:
    /// the campaigns of several spares in turn would keep every member from
    /// campaigning for good. The candidate is judged on the configuration
    /// its Prepare carries (a member's campaign may register a newer one).
    fn prepare_restarts_clock(&self, ballot: Ballot, config: Option<&AcceptorConfig>) -> bool {
        if !self.config.has_matchmakers() {
            return true;
        }
        let own = self.campaign_config();
        let candidate_is_member =
            config.map_or_else(|| own.contains(ballot.node), |c| c.contains(ballot.node));
        candidate_is_member || !own.contains(self.config.id)
    }
}
