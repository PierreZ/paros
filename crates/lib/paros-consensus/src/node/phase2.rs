//! The node's **Phase-2 wiring**: how a leader opens a per-slot round,
//! fans its `Accept` out (or **delegates** it to a proxy leader, #142),
//! folds the `Accepted`s that come back to it, decides on the
//! [`Proposer`](crate::proposer::Proposer)'s quorum. The component
//! tallies; this module builds the messages and keeps the node's probe, allocator and read
//! rounds consistent with what it decided. The learner half — a chosen
//! value reaching the acceptor's record and the replica's prefix — is
//! `node/learn.rs`.
//!
//! **Delegation, in one place.** A proxy leader
//! ([`crate::proxy_leader::ProxyLeader`]) is this module's fan-out and
//! fold running on another process: the leader hands it the very
//! `Accept` it would have broadcast, with `reply_to` naming the proxy, and
//! learns the decision from the proxy's `Commit` like any learner. On a
//! proxy deployment every Phase 2 goes through the proxy of the pair rule,
//! settled leadership or not: a proposal, an election's recovery
//! re-proposal or gap fill, a repair probe's decision (Compartmentalized
//! Paxos §3.1). The one round that runs colocated is a round inside the
//! leader's own chosen prefix (a CTRL repair of its own rotted copy): a
//! delegation would carry a watermark above its slot, and a proxy that
//! holds that watermark ignores it (`proxy_for`). Liveness
//! under a dead proxy is the leader's: a stalled log opens a new round
//! (`node/recover.rs`), and its ballot gives each slot the next proxy
//! leader and the next column (`AcceptorConfig::proxy_of`,
//! `AcceptorConfig::column_of`). Safety never rests on a proxy: a new
//! round's Phase 1 finds every vote.

use super::{
    Audience, Ballot, ColocatedNode, Command, Delegation, Message, NodeId, NodeRole, Party, Slot,
};
use crate::membership::{ProxyId, QuorumSystem};

impl ColocatedNode {
    /// Leader: collect an `Accepted` for a streamed slot; decide on a quorum.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = from.0, round = ballot.round, slot = slot.0)))]
    pub(super) fn on_accepted(&mut self, from: NodeId, ballot: Ballot, slot: Slot, vhash: u64) {
        // Quorum sets are keyed by NodeId, over the **active configuration**
        // and the round's column: an acceptor outside the ballot's
        // registered configuration must never inflate an accept quorum (wire
        // hygiene, and #122's "a joining acceptor never inflates a quorum it
        // is not in"), and under a grid an acceptor outside the round's
        // column — one a duplicate or a misroute reached — may well have
        // accepted, but its vote is not the column's and does not count.
        // No open round at the slot: nothing to count toward. And a
        // delegated round's votes are the proxy's: the fold refuses them
        // here, so nothing below runs for one (`Rounds::fold_accepted_in`).
        if !self.proposer.rounds_mut().fold_accepted_in(
            self.belief.config(),
            from,
            ballot,
            slot,
            vhash,
        ) {
            return;
        }
        // CheckQuorum: an `Accepted` at our current ballot is leader contact,
        // exactly like a beat ack — a busy leader must not need idle beats to
        // keep its window full. Only a **colocated** round's votes reach this
        // line (the fold above refused a delegated round's), so a leader whose
        // rounds all run through proxies keeps its standing authority on
        // `HeartbeatAck` alone.
        // The fold's addressee guard, restated: a counted vote is a member's.
        assert!(
            self.belief.config().contains(from),
            "a counted Accepted comes from a member"
        );
        // A counted vote is one of this leader's own open rounds: rounds
        // live only while the node leads (`clear_leadership_state`), all at
        // its ballot (`assert_invariants`).
        assert!(
            self.role == NodeRole::Leader,
            "a counted Accepted reaches a leader"
        );
        assert!(
            ballot == self.ballot,
            "a counted Accepted is at the leader's own ballot"
        );
        self.proposer.authority_mut().credit(from);
        self.try_decide(slot);
    }

    /// The proxy `slot`'s round goes to under `delegation`: the driver's
    /// explicit choice, or the core's own pick for this ballot
    /// ([`AcceptorConfig::proxy_of`](crate::membership::AcceptorConfig::proxy_of));
    /// `None` runs the round colocated (always the answer on a deployment
    /// without proxies — the `None` arm — and, whatever proxy of the
    /// deployment the driver named, for a round under an open fence and for
    /// a round below the leader's first unchosen slot).
    ///
    /// # Panics
    ///
    /// If an explicit proxy is not one of the deployment's `proxy_count`.
    fn proxy_for(&self, slot: Slot, delegation: Delegation) -> Option<ProxyId> {
        let count = self.belief.config().proxy_count();
        if let Delegation::To(proxy) = delegation {
            assert!(
                proxy.is_in(count),
                "a delegated round names a proxy of the deployment"
            );
        }
        if count == 0 {
            // A deployment without proxies runs every round colocated (#269).
            return None;
        }
        if delegation != Delegation::Colocated && self.proposer.fence().is_some() {
            // A move's fence Phase 1 is open: the leader holds the decision
            // of each round until the fence is covered (`try_decide`). A
            // proxy would decide the round on its own tally and pass the
            // hold, so the round runs colocated.
            probe!(
                reachable,
                "phase2: a round under an open fence runs colocated"
            );
            return None;
        }
        if delegation != Delegation::Colocated && slot < self.first_unchosen() {
            // A round inside the leader's own chosen prefix: the repair of a
            // copy that a disk lost (CTRL), by the election's recovery or by
            // the repair probe. The delegation would carry a watermark above
            // its slot, and a proxy that holds that watermark at this ballot
            // ignores the round, while the leader's log does not stall and
            // asks for no new round. So the leader runs it colocated: the one
            // Phase 2 that does not go through a proxy.
            probe!(
                reachable,
                "phase2: a round inside the leader's chosen prefix runs colocated"
            );
            return None;
        }
        match delegation {
            Delegation::Colocated => None,
            Delegation::Auto => {
                let proxy = self.belief.config().proxy_of(slot, self.ballot.round);
                assert!(
                    proxy.is_some(),
                    "a proxy deployment delegates every automatic round"
                );
                proxy
            }
            Delegation::To(proxy) => Some(proxy),
        }
    }

    /// Self-accept (if our promise allows) and broadcast `Accept` for `slot`,
    /// addressed to the column the active configuration derives for it, run
    /// colocated or delegated per `delegation`.
    pub(super) fn start_accept_round(
        &mut self,
        slot: Slot,
        command: Command,
        delegation: Delegation,
    ) {
        // The column this slot's Phase 2 is addressed to: a pure function of
        // the slot and the ballot under the active configuration (nothing
        // under a majority), so a proxy derives the same column without
        // carrying it, and a new round moves the slot to another pair of
        // proxy and column.
        let column = self.belief.config().column_of(slot, self.ballot.round);
        // A grid addresses every slot to one column; a majority to the whole membership (#269).
        assert!(
            column.is_some()
                == matches!(
                    self.belief.config().quorum_system(),
                    QuorumSystem::Grid { .. }
                ),
            "a slot names a column exactly under a grid"
        );
        self.start_accept_round_in(slot, command, column, delegation);
    }

    /// Self-accept (if our promise allows) and broadcast `Accept` for `slot`
    /// to `column` — the configuration's own column for the slot, or the
    /// one the driver named ([`ColocatedNode::propose_in`]) — or hand the
    /// round to the proxy `delegation` resolves to.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, slot = slot.0, column = ?column)))]
    pub(super) fn start_accept_round_in(
        &mut self,
        slot: Slot,
        command: Command,
        column: Option<usize>,
        delegation: Delegation,
    ) {
        // Precondition stack (every caller is leader-gated and floor-guarded):
        // only a leader opens a Phase-2 round, and never below the compaction
        // floor — a below-floor slot is already chosen and truncated.
        assert!(
            self.role == NodeRole::Leader,
            "only a leader starts an accept round"
        );
        assert!(
            slot >= self.acceptor.first_slot(),
            "an accept round never starts below the compaction floor"
        );
        // Every slot a round opens at was handed out by the allocator, or
        // recovered below its frontier.
        assert!(
            slot < self.proposer.next_slot(),
            "an accept round opens below the allocator frontier"
        );
        // P2c: a round at a slot this node learned chosen proposes the chosen
        // command. Recovery may re-open such a slot (Phase 1 runs from the
        // floor point, not from the replica), and a straggler's promise can
        // resolve a repair there; both carry the chosen command. The propose
        // path can only break it in the acknowledged still-Leader window after
        // a higher-ballot `Commit` passed the allocator (see the role-couplings
        // note in `assert_invariants`), so the check carries the same promise
        // gate.
        assert!(
            self.ballot < self.acceptor.promised()
                || self
                    .replica
                    .chosen_at(&self.learned, slot)
                    .is_none_or(|chosen| chosen == &command),
            "an accept round at a chosen slot proposes the chosen command"
        );
        // A named column is one the active grid has; a majority names none. The core derives its own through the
        // membership boundary, and a driver's override is checked against
        // the same boundary — a stray column is a programmer error.
        assert!(
            match self.belief.config().quorum_system() {
                QuorumSystem::Grid { cols, .. } => column.is_none_or(|c| c < cols),
                QuorumSystem::Majority => column.is_none(),
            },
            "an accept round's column is a column of the active configuration"
        );
        let ballot = self.ballot;
        // The allocator is durable by construction: the round is recorded
        // in this node's own log before its `Accept` leaves, whoever folds
        // it and whether or not this node's vote counts (see
        // [`ColocatedNode::record_own_round`]).
        self.record_own_round(slot, ballot, &command);
        if let Some(proxy) = self.proxy_for(slot, delegation) {
            // Delegated: the proxy fans out and folds, and this node casts
            // its vote as one acceptor among the proxy's addressees — it
            // tallies nothing here, and the proxy's fan-out reaches it like
            // any other member of the column.
            self.proposer
                .rounds_mut()
                .open_delegated(slot, ballot, command.clone(), column, proxy);
            // The opener tracks the delegated round until its slot is
            // chosen (#269).
            assert!(
                self.proposer.rounds().is_open_at(slot, ballot),
                "a delegated round is tracked by its opener"
            );
            self.send_accept(slot, ballot, command, column, Some(proxy));
            return;
        }
        let own_vote = self.own_vote(column);
        // One round per slot per leadership (asserted by the component).
        self.proposer
            .rounds_mut()
            .open(slot, ballot, command.clone(), own_vote, column);
        // Accepts reach the active configuration's addressees only: a
        // removed node is never contacted for a new ballot's Phase 2, and a
        // grid's other columns never see this slot.
        self.send_accept(slot, ballot, command, column, None);
        self.try_decide(slot);
        // The round is in flight, or it decided at once (and possibly
        // compacted away with its prefix).
        assert!(
            self.proposer.rounds().is_open_at(slot, ballot)
                || slot < self.acceptor.first_slot()
                || self.replica.is_chosen(slot),
            "a closed fresh round decided its slot"
        );
    }

    /// Record the round this leader opens at `slot` in its **own** log,
    /// durably.
    ///
    /// **The allocator frontier is durable by construction.** A leader's
    /// `next_slot` is rederived from its accepted log at every boot, so every
    /// round a leader opens leaves a record at the leader — a colocated one,
    /// a delegated one whose votes a proxy folds, one in a grid column this
    /// node is not in, one under a configuration that removed this node —
    /// before its `Accept` leaves: the record rides the same batch, and
    /// persist-before-send seals it. The record outside the round's column
    /// is the "stray copy" the grid already admits: a member's vote that does
    /// not count, and an honest answer to the next Phase 1 (only this
    /// ballot's proposer proposed there).
    ///
    /// The promise never moves below the ballot: a leadership that a higher
    /// ballot passed opens no round (`propose_command`,
    /// `pump_leader_recovery` and `resolve_blocked_repairs` refuse first),
    /// so every round a leader opens is recorded.
    fn record_own_round(&mut self, slot: Slot, ballot: Ballot, command: &Command) {
        assert!(
            ballot >= self.acceptor.promised(),
            "a leadership that a higher ballot passed opens no round"
        );
        self.acceptor.set_promise(ballot, &mut self.pending_writes);
        // A slot that recovery re-proposes may hold this very record
        // already: the same record is not written again (each write is a
        // `MustSync` the driver would fsync for nothing).
        let held = self
            .acceptor
            .record(slot)
            .is_some_and(|(b, c)| *b == ballot && c == command);
        if !held {
            self.record_accepted(slot, ballot, command.clone());
        }
        // The allocator's durable trace: the promise covers the round exactly
        // and the record carries its command.
        assert!(
            self.acceptor.promised() == ballot,
            "an own round's promise sits at its ballot"
        );
        assert!(
            self.acceptor
                .record(slot)
                .is_some_and(|(_, c)| c == command),
            "an own round is recorded with its command"
        );
    }

    /// This node's own vote on a colocated round it recorded: counted
    /// only when it is an addressee of `column`. A leader that is not —
    /// outside its own configuration (a reconfiguration that removed it,
    /// #122), or under a grid outside the slot's column — is a proposer
    /// and a learner but not one of the round's acceptors: its record is a
    /// stray copy and its vote does not count.
    fn own_vote(&self, column: Option<usize>) -> Option<NodeId> {
        let me = self.config.id;
        let vote = self
            .belief
            .config()
            .is_phase2_addressee(me, column)
            .then_some(me);
        if vote.is_some() {
            assert!(self.is_acceptor(), "an own vote is a member's");
            // Read from the addressee list, apart from the predicate above.
            assert!(
                self.belief.config().phase2_addressees(column).contains(&me),
                "an own vote is in the round's column"
            );
        }
        vote
    }

    /// Queue an `Accept` for `slot`: to every Phase-2 addressee of the
    /// active configuration in `column` except this node — the Phase-2
    /// fan-out, whose addressee list comes from the membership boundary
    /// ([`AcceptorConfig::phase2_addressees`](crate::membership::AcceptorConfig::phase2_addressees)),
    /// never from iterating the membership here — or, with `proxy`, to that
    /// proxy alone as the **delegation** (#142): the same message, with
    /// `reply_to` naming the proxy that will fold the `Accepted`s and, on a
    /// matchmaker deployment, the configuration the proxy fans out to. The
    /// first send ([`ColocatedNode::start_accept_round`]) and the
    /// re-proposals of an election come through here with the column the
    /// round recorded.
    pub(super) fn send_accept(
        &mut self,
        slot: Slot,
        ballot: Ballot,
        command: Command,
        column: Option<usize>,
        proxy: Option<ProxyId>,
    ) {
        let me = self.config.id;
        // An `Accept` leaves only a leader, at its own ballot, to a deployed
        // proxy when delegated.
        assert!(
            self.role == NodeRole::Leader,
            "only a leader sends an Accept"
        );
        assert!(
            ballot == self.ballot,
            "an Accept runs at the leadership ballot"
        );
        if let Some(proxy) = proxy {
            assert!(
                proxy.is_in(self.belief.config().proxy_count()),
                "a delegated Accept names a deployed proxy"
            );
        }
        // A delegation carries the leader's chosen watermark, so the proxy
        // forgets its rounds below it; an acceptor-bound `Accept` carries
        // none.
        let (audience, reply_to, config, chosen) = match proxy {
            Some(proxy) => (
                Audience::Proxy(proxy),
                Party::Proxy(proxy),
                self.wire_config(),
                self.first_unchosen(),
            ),
            None => (
                Audience::AcceptorsOf {
                    config: self.belief.config().clone(),
                    column,
                },
                Party::Node(me),
                None,
                Slot(0),
            ),
        };
        // Every slot below the watermark is chosen, and a round opens only
        // at a slot not chosen.
        assert!(
            chosen <= slot,
            "a delegation's watermark lies at or below its slot"
        );
        self.pending_messages.push((
            audience,
            Message::Accept {
                reply_to,
                leader: me,
                ballot,
                slot,
                command,
                config,
                chosen,
            },
        ));
    }

    /// If an accept quorum holds for `slot`, the entry is chosen: record it and
    /// `Commit` to the peers.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, slot = slot.0)))]
    pub(super) fn try_decide(&mut self, slot: Slot) {
        let me = self.config.id;
        // The decision is the proposer's, judged over the active
        // configuration's quorum system; every vote in it came from a
        // configured acceptor (`on_accepted` refuses any other sender, and
        // the component restates it). A delegated round never decides here.
        let Some((ballot, command)) = self.proposer.rounds().decided(slot, self.belief.config())
        else {
            return;
        };
        // The decision hold of a move: no slot is decided at the new step
        // before its fence Phase 1 is covered (`proposer/fence.rs`). The
        // round stays open with its votes, and the fence decides it.
        if self.proposer.fence().is_some() {
            probe!(
                reachable,
                "reconfigure: a move holds a decided slot for its fence"
            );
            return;
        }
        // Decision provenance: only this leadership's own tally decides, at
        // its own ballot.
        assert!(
            self.role == NodeRole::Leader,
            "only a leader decides from its own accept tally"
        );
        assert!(
            ballot == self.ballot,
            "a decision is counted at the leadership ballot"
        );
        self.mark_chosen(slot, &command, ballot);
        // Post-decision: the slot now carries exactly the decided command
        // (unless the decision arrived after the slot was chosen elsewhere
        // and compacted away — then `mark_chosen` is a no-op below the floor).
        if slot >= self.learned.floor() {
            assert!(
                self.replica.chosen_at(&self.learned, slot) == Some(&command),
                "a decided slot is chosen with the decided command"
            );
        }
        self.broadcast(Message::Commit {
            from: Party::Node(me),
            ballot,
            slot,
            command,
        });
        assert!(
            !self.proposer.rounds().by_slot().contains_key(&slot),
            "a decided round is closed by the learn"
        );
    }
}
