use super::{
    Audience, Ballot, BeliefSource, ColocatedNode, Command, Message, NodeId, NodeRole, Party, Slot,
};
use crate::belief::Judgement;
use crate::contract::write::Bound;
use crate::contract::write::{StoredConfig, WriteOp};
use crate::membership::{AcceptorConfig, MAX_ROLE_COUNT};

impl ColocatedNode {
    // ---- helpers ----------------------------------------------------------

    /// Record `(ballot, command)` in the acceptor's log. The one path the
    /// wiring takes to [`crate::acceptor::Acceptor::record_accepted`] (which
    /// tallies an in-place repair of a faulty entry itself).
    pub(super) fn record_accepted(&mut self, slot: Slot, ballot: Ballot, command: Command) {
        // Agreement on every write path (P2c): the record of a chosen slot is
        // the node's one copy of the chosen command, which the replica reads
        // back through its `ChosenLog` port, so no write may replace it with
        // another command. A wire `Accept` is judged before it gets here; a
        // re-proposal, a column move or a recovery of this node's own is
        // judged here.
        if self.replica.is_chosen(slot) {
            assert!(
                self.acceptor
                    .record(slot)
                    .is_none_or(|(_, held)| *held == command),
                "a write at a chosen slot carries the chosen command"
            );
        }
        let writes = self.pending_writes.len();
        self.acceptor
            .record_accepted(slot, ballot, command, &mut self.pending_writes);
        // The record and its durable op land in this node's one batch.
        assert!(
            self.pending_writes.len() == writes + 1,
            "a record emits one write"
        );
        assert!(
            self.acceptor
                .record(slot)
                .is_some_and(|(b, _)| *b == ballot),
            "a record lands at its ballot"
        );
    }

    /// Whether `node` is in the addressable pool — the wire-hygiene boundary
    /// every handler draws around a sender: a misrouted or misconfigured id
    /// is never followed, counted, or replied to. Membership of a
    /// *configuration* is a separate, per-configuration question.
    pub(super) fn in_pool(&self, node: NodeId) -> bool {
        let pooled = self.pool.binary_search(&node).is_ok();
        // Every configuration this node runs is drawn from the pool.
        if self.belief.config().contains(node) {
            assert!(pooled, "a member of the configuration in force is pooled");
        }
        pooled
    }

    // ---- the wire-configuration coin ----------------------------------------
    //
    // **A plain deployment carries no configuration on the wire.** Every
    // message that can carry one (`Prepare`, a delegated `Accept`,
    // `Heartbeat`, the read fence of a `PreReadAck`) carries
    // it only on a matchmaker deployment (a colocated `Accept` never does), where a peer must learn the configuration in
    // force off the wire; plain Multi-Paxos exchanges byte-for-byte today's
    // messages and never moves its static membership. The three helpers
    // below are that one coin, minted once.

    /// `config` on the wire: itself on a matchmaker deployment, nothing on
    /// plain Multi-Paxos (see the note above).
    pub(super) fn wire_config_of(&self, config: &AcceptorConfig) -> Option<AcceptorConfig> {
        self.config.has_matchmakers().then(|| config.clone())
    }

    /// The configuration in force on the wire — what a beat and a colocated
    /// leader's delegated `Accept` carry
    /// ([`ColocatedNode::wire_config_of`] over `acceptors`).
    pub(super) fn wire_config(&self) -> Option<AcceptorConfig> {
        self.wire_config_of(self.belief.config())
    }

    /// The read fence on the wire: what a `PreReadAck` carries on a
    /// matchmaker deployment, nothing on plain Multi-Paxos (see the note
    /// above). It is the higher of this node's durable promise and the
    /// ballot its belief is bound to. The promise is the rule of the reads
    /// model (`specs/tla/reads/Reads.tla`, `Fence`): a node that promised
    /// a ballot above a read's basis may have helped a newer leadership win,
    /// whether or not it adopted that campaign's configuration. A node whose
    /// pool lags ignores a configuration that names nodes outside it
    /// ([`ColocatedNode::learn_config`]) but still raises its promise, so the
    /// belief ballot alone let a read complete below a write the newer
    /// configuration chose (finding 1 of the paros-consensus review of
    /// 2026-11-16).
    pub(super) fn wire_read_fence(&self) -> Option<Ballot> {
        self.config
            .has_matchmakers()
            .then(|| self.acceptor.promised().max(self.belief.since()))
    }

    /// Whether this node's promise is its own campaign that sent no
    /// `Prepare` and is no longer open (#890 (learner above the leader)):
    /// the matchmakers refused it, so no acceptor ever heard of its ballot.
    pub(super) fn promise_is_own_unprepared(&self) -> bool {
        let own = self.matchmaking.is_none()
            && self.unprepared_campaign == Some(self.acceptor.promised());
        if own {
            assert!(
                self.acceptor.promised().node == self.config.id,
                "an unprepared campaign is this node's own ballot"
            );
            assert!(
                self.proposer.election().is_none(),
                "an unprepared campaign opened no Phase 1"
            );
        }
        own
    }

    /// The fence that gates this node's **own** reads over `config`: to
    /// take a basis, to open a read on it and to keep it open. It is
    /// [`ColocatedNode::wire_read_fence`], with one exception, option (b) of
    /// #890 (learner above the leader): a node outside `config` whose only
    /// promise above the belief ballot is its own campaign that sent no
    /// `Prepare` is gated on the belief ballot alone. That campaign chose
    /// nothing, and the node does not answer its own read, so the quorum of
    /// `config` that answers carries every fence. Rule `Below` with
    /// `Learner = "own"` in `specs/tla/reads/` (checks `learner_own`, and
    /// the control `learner_own_serves` of `learner_strict`). The fence that
    /// a `PreReadAck` carries to other readers never takes the exception.
    pub(super) fn reader_fence(&self, config: &AcceptorConfig) -> Option<Ballot> {
        let fence = self.wire_read_fence()?;
        if self.promise_is_own_unprepared() && !config.contains(self.config.id) {
            return Some(self.belief.since());
        }
        Some(fence)
    }

    /// The configuration a `Prepare` at this node's ballot carries: the
    /// registered `C_b` on a matchmaker deployment (so every acceptor it
    /// reaches learns it), nothing on plain Multi-Paxos (whose `Prepare` is
    /// byte-for-byte today's). Differs from [`ColocatedNode::wire_config`]
    /// in what it carries — the open election's `C_b` when there is one —
    /// not in when.
    pub(super) fn phase1_wire_config(&self) -> Option<AcceptorConfig> {
        let config = self
            .proposer
            .election()
            .map_or_else(|| self.belief.config(), |e| e.config());
        self.wire_config_of(config)
    }

    /// Adopt `config` as the latest known configuration when the follower
    /// rule of the [`Belief`] holds: a matchmaker deployment, a ballot above
    /// the one the belief is bound to, and a configuration drawn from the
    /// pool. A plain node ignores the field (a mixed deployment is a
    /// misconfiguration, never a reason to move a static membership).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, round = ballot.round)))]
    pub(super) fn learn_config(&mut self, ballot: Ballot, config: Option<AcceptorConfig>) {
        if self.belief.judge(ballot, config.as_ref(), &self.pool) != Judgement::Learn {
            return;
        }
        let since = self.belief.since();
        self.adopt_configuration(config.expect("a learned configuration is present"), ballot);
        // A learned configuration is strictly newer than the belief it
        // replaces: the binding only moves forward off the wire.
        assert!(
            self.belief.since() > since,
            "a learned configuration is newer"
        );
    }

    /// Learn the read basis `(config, since, fence)` of a leadership that
    /// **won** `since` (#260): this node's own election, or a beat at or above its promise. The rule is the [`Belief`]'s: a
    /// matchmaker deployment only, forward only, and a configuration
    /// drawn from the pool.
    pub(super) fn learn_read_basis(
        &mut self,
        config: &AcceptorConfig,
        since: Ballot,
        fence: Option<Slot>,
    ) {
        let before = self.belief.stored_basis().map(|b| b.since);
        let moved = self
            .belief
            .learn_read_basis(config, since, fence, &self.pool);
        let after = self.belief.stored_basis().map(|b| b.since);
        assert!(
            !moved || after == Some(since),
            "a learned read basis binds the won ballot"
        );
        assert!(
            moved || after == before,
            "a refused read basis leaves the stored one"
        );
    }

    /// Follow a ballot this node accepted leader contact under — a
    /// `Prepare` it promised, an `Accept` it admitted, a beat at or above
    /// its promise: the operating ballot rises to it (never falls), and the
    /// configuration it carries is learned ([`ColocatedNode::learn_config`]).
    pub(super) fn follow_ballot(&mut self, ballot: Ballot, config: Option<AcceptorConfig>) {
        self.ballot = self.ballot.max(ballot);
        self.learn_config(ballot, config);
    }

    /// **The one way the configuration in force moves**: bind `config` to
    /// `since` and record what that does to this node's membership. Every
    /// site that moves it — [`ColocatedNode::learn_config`], a won election,
    /// an owner's order — comes
    /// through here, so none can forget the membership record that
    /// [`ColocatedNode::may_retire`] and the quorum reads depend on.
    ///
    /// Whatever moved it, the belief is now one this incarnation **heard**
    /// ([`BeliefSource::Heard`]), and a retirement check still open ends: it
    /// ran under the belief bound to its floor.
    pub(super) fn adopt_configuration(&mut self, config: AcceptorConfig, since: Ballot) {
        // Plain Multi-Paxos never moves its static membership.
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment adopts a configuration"
        );
        self.belief.bind(config, since);
        self.belief_source = BeliefSource::Heard;
        self.query.forget();
        self.record_membership();
        self.store_config(StoredConfig {
            bound: Bound::Heard(since),
            config: self.belief.config().clone(),
        });
        assert!(
            self.belief.since() == since,
            "the configuration binds its ballot"
        );
    }

    /// **The write half of the stored configuration** (#1777 (campaign with
    /// the stored configuration)): keep `stored` as the configuration of
    /// this node's next campaign, durably, in this batch. A repeat writes
    /// nothing. Only a matchmaker deployment stores a configuration.
    pub(super) fn store_config(&mut self, stored: StoredConfig) {
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment stores a configuration"
        );
        if self.stored.as_ref() == Some(&stored) {
            return;
        }
        self.pending_writes
            .push(WriteOp::StoredConfig(stored.clone()));
        self.stored = Some(stored);
    }

    /// **The read half of the stored configuration**, at boot: the
    /// configuration this node stored before the restart becomes its belief,
    /// a heard one, so the node campaigns with it and does not probe the
    /// matchmakers (#1777 (campaign with the stored configuration)). Nothing
    /// is written: the store already holds it.
    pub(super) fn restore_stored(&mut self, stored: StoredConfig) {
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment reads a stored configuration"
        );
        assert!(
            self.stored.is_none() && self.belief_source == BeliefSource::Bootstrap,
            "a stored configuration is restored once, at boot"
        );
        // The driver's admission is not durable: the members of the stored
        // configuration join the pool again, a node the matchmakers hold
        // retired too (`retired_heard` starts empty at boot). That node never
        // leads again: the matchmakers refuse each registration that names it.
        let before = self.pool.len();
        self.pool.extend_from_slice(stored.config.members());
        self.pool.sort_unstable();
        self.pool.dedup();
        probe!(
            sometimes,
            self.pool.len() > before,
            "boot: a stored configuration admits a late node to the pool"
        );
        // An owner's order is bound to no ballot: a leader that restarts in
        // the middle of the move it was ordered campaigns with the order.
        probe!(
            sometimes,
            stored.bound == Bound::Order,
            "boot: a node campaigns with an order of the owner"
        );
        self.belief.bind(stored.config.clone(), stored.since());
        self.belief_source = BeliefSource::Heard;
        self.record_membership();
        self.stored = Some(stored);
        assert!(
            self.pending_writes.is_empty(),
            "a boot that restores its stored configuration writes nothing"
        );
    }

    /// The configuration the next campaign of this node registers: the one
    /// it stores, else its belief (#1777 (campaign with the stored
    /// configuration)).
    pub(super) fn campaign_config(&self) -> AcceptorConfig {
        self.stored
            .as_ref()
            .map_or_else(|| self.belief.config().clone(), |s| s.config.clone())
    }

    /// What binds the configuration of the next belief campaign
    /// ([`Bound`]): an owner's order (stored bound to no ballot), the
    /// ballot of the leadership whose configuration this node stores, or the
    /// bootstrap at ballot zero when it stores nothing.
    pub(super) fn campaign_bound(&self) -> Bound {
        if let Some(stored) = &self.stored {
            return stored.bound;
        }
        assert!(
            self.belief.since() == Ballot::zero(),
            "a node that stores nothing believes the bootstrap"
        );
        Bound::Heard(Ballot::zero())
    }

    /// Bind a stored owner's order of `config` to the ballot of the
    /// campaign that registers it now (see [`ColocatedNode::open_campaign`]).
    /// A stored configuration that is no order, or another configuration,
    /// stays.
    pub(super) fn bind_order(&mut self, config: &AcceptorConfig) {
        let Some(stored) = self.stored.as_ref() else {
            return;
        };
        if stored.bound != Bound::Order || stored.config != *config {
            return;
        }
        probe!(
            reachable,
            "matchmaking: an order is bound to the first campaign that registers it"
        );
        self.store_config(StoredConfig {
            bound: Bound::Heard(self.ballot),
            config: config.clone(),
        });
        assert!(
            self.campaign_bound() == Bound::Heard(self.ballot),
            "a campaign binds the order it registers"
        );
    }

    /// A matchmaker refused the belief of this node as released
    /// ([`MatchRefusal::Released`](crate::matchmaker::MatchRefusal::Released)) and named `config`, the configuration
    /// of its highest kept registration, at `ballot`: store it, so the next
    /// campaign registers a configuration that is in use above the floor.
    /// An order, a stored configuration bound at or above `ballot`, a
    /// configuration outside the pool and one that no matchmaker quorum can
    /// take (`quorum_refuses`) leave the store as it is.
    pub(super) fn store_released(&mut self, ballot: Ballot, config: AcceptorConfig) {
        let Bound::Heard(since) = self.campaign_bound() else {
            return;
        };
        // A configuration outside the pool is no campaign of this node: the
        // pool is the driver's admission, as for an owner's order.
        if since >= ballot || !config.is_drawn_from(&self.pool) || self.quorum_refuses(&config) {
            return;
        }
        probe!(
            reachable,
            "matchmaking: a released belief stores the configuration a matchmaker keeps"
        );
        self.store_config(StoredConfig {
            bound: Bound::Heard(ballot),
            config,
        });
        assert!(
            self.campaign_bound() == Bound::Heard(ballot),
            "the next campaign is bound to the kept registration"
        );
    }

    /// A matchmaker refused a campaign because its configuration names
    /// `retired`, a node it holds retired for good
    /// ([`MatchRefusal::Retired`](crate::matchmaker::MatchRefusal::Retired)),
    /// and named `config`, the configuration of its highest kept
    /// registration, at `ballot`. A campaign configuration that no
    /// matchmaker quorum can take, by the refusals heard, never registers
    /// again, so the node stores `config` bound to `ballot` for its next
    /// campaign, in place of an owner's order too. A campaign configuration
    /// that does not name `retired` or that a quorum may still take, and a
    /// `config` that names `retired`, that no quorum can take or that lies
    /// outside the pool, leave the store as it is. This is a choice of which
    /// earlier configuration a campaign takes, which MMP leaves free
    /// (`Belief` of `specs/tla/owner-config/`): safety comes from `H_b`.
    pub(super) fn store_replacing_retired(
        &mut self,
        retired: NodeId,
        ballot: Ballot,
        config: AcceptorConfig,
    ) {
        // One refusal proves nothing: the other matchmakers may still take
        // the configuration. The store moves once no matchmaker quorum can
        // take it, by the refusals heard (`retired_heard`), and never to a
        // configuration that no quorum can take either.
        let current = self.campaign_config();
        if !current.contains(retired)
            || !self.quorum_refuses(&current)
            || config.contains(retired)
            || self.quorum_refuses(&config)
            || !config.is_drawn_from(&self.pool)
        {
            return;
        }
        probe!(
            reachable,
            "matchmaking: a refusal naming a retired node stores the configuration a matchmaker keeps"
        );
        self.store_config(StoredConfig {
            bound: Bound::Heard(ballot),
            config,
        });
        assert!(
            !self.campaign_config().contains(retired),
            "the next campaign names no node a matchmaker holds retired"
        );
    }

    /// Record that `acceptors`/`acceptors_since` just moved: if the new
    /// configuration names this node, the ballot it is bound to is the newest
    /// at which this node was a member. Called from every assignment to
    /// `acceptors_since` ([`ColocatedNode::adopt_configuration`]), so
    /// [`ColocatedNode::may_retire`] never under-reports the membership it must
    /// outlive. The reads opened against the superseded configuration end
    /// at the next serve, by the abandon rule
    /// ([`ColocatedNode::fence_quorum_reads`]).
    fn record_membership(&mut self) {
        if self.is_acceptor() {
            self.last_member_ballot = self.last_member_ballot.max(self.belief.since());
        }
    }

    /// Queue `msg` to every node of the pool except this one — the learner
    /// fan-out (commits, beats, catch-up), which reaches spares and removed
    /// members so every replica keeps the chosen log.
    pub(super) fn broadcast(&mut self, msg: Message) {
        self.pending_messages.push((Audience::Learners, msg));
    }

    /// Queue `msg` to the one node `to`.
    pub(super) fn send(&mut self, to: NodeId, msg: Message) {
        self.pending_messages.push((Audience::Node(to), msg));
    }

    /// Queue one `Prepare` at `ballot` from `from_slot`, carrying `config`,
    /// to each of `targets` — the opening fan-out of a campaign, a Promise
    /// page request and a repair probe's straggler re-query alike.
    pub(super) fn send_prepare(
        &mut self,
        targets: impl IntoIterator<Item = NodeId>,
        ballot: Ballot,
        from_slot: Slot,
        config: Option<AcceptorConfig>,
    ) {
        // A Prepare runs this node's own campaign or probe, at a ballot its
        // own promise covers (it promised the ballot when it minted it).
        assert!(
            ballot <= self.acceptor.promised(),
            "a Prepare's ballot is one this node promised"
        );
        let prepare = Message::Prepare {
            reply_to: self.config.id,
            ballot,
            from_slot,
            config,
        };
        for to in targets {
            assert!(
                to != self.config.id,
                "a node never prepares itself over the wire"
            );
            self.send(to, prepare.clone());
        }
    }

    /// The lowest slot this node still misses: the first faulty slot of the
    /// fold's hole, or else the first unchosen slot. A catch-up request asked
    /// below it is answered (the node holds that range now) and no longer
    /// opens the trim-point gate.
    pub(super) fn catch_up_need(&self) -> Slot {
        let first_unchosen = self.first_unchosen();
        let need = self
            .replica
            .fold_hole()
            .map_or(first_unchosen, |hole| hole.min(first_unchosen));
        assert!(
            need <= first_unchosen,
            "the need is at or below the first unchosen slot"
        );
        assert!(
            need >= self.acceptor.first_slot(),
            "a node never misses a slot below its floor"
        );
        need
    }

    /// A `CatchUpRequest` from this node for the decided range from
    /// `from_slot`. It records the lowest open slot asked ([`CatchUp`]): a
    /// `TrimmedTo` is taken only as an answer to an open request.
    ///
    /// [`CatchUp`]: crate::replica::catch_up::CatchUp
    pub(super) fn catch_up_request(&mut self, from_slot: Slot) -> Message {
        let need = self.catch_up_need();
        self.catch_up.ask(need, from_slot);
        Message::CatchUpRequest {
            from: self.config.id,
            from_slot,
        }
    }

    /// Whether `msg` is in this node's own name: a transport echo. The core
    /// never addresses itself ([`Audience::resolve`] leaves the sender
    /// out), so following one would let a node depose its own leadership
    /// with its own beat; `step` drops it, for every driver.
    ///
    /// [`Audience::resolve`]: crate::contract::message::Audience::resolve
    pub(super) fn is_own_echo(&self, msg: &Message) -> bool {
        msg.sender() == Party::Node(self.config.id)
    }

    /// Whether this node answers a request whose reply goes to `node`: a
    /// node of the pool, or, on a deployment with a replica tier, a replica
    /// (its id is outside the pool by construction; the driver routes it
    /// through the deployment map and drops an address it does not know).
    pub(super) fn is_reply_addressable(&self, node: NodeId) -> bool {
        let addressable = self.in_pool(node) || self.belief.config().has_replicas();
        if !self.belief.config().has_replicas() {
            assert!(
                addressable == self.in_pool(node),
                "without a replica tier only the pool is answered"
            );
        }
        addressable
    }

    /// Whether `party` is one this deployment can answer: a node of the
    /// pool ([`ColocatedNode::in_pool`]) or a proxy rank under the cap
    /// (`ProxyId(0..MAX_ROLE_COUNT)`) — the wire-hygiene boundary an
    /// `Accept`'s reply address is checked against (#142). The cap, not the
    /// count: the count is the configuration's, bound to the ballot (#754
    /// (counts off the format marker)), and an acceptor may not know the
    /// configuration of the ballot it votes in yet.
    pub(super) fn is_party_addressable(&self, party: Party) -> bool {
        match party {
            Party::Node(node) => self.in_pool(node),
            Party::Proxy(proxy) => proxy.is_in(MAX_ROLE_COUNT),
        }
    }

    /// Drop every volatile leadership and campaign state: the open campaign
    /// phases, the in-flight rounds, recovery, repair, the standing authority
    /// and the inherited origin. Shared by [`ColocatedNode::become_follower`] and a fresh
    /// campaign, so a leader that reconfigures abandons exactly what a
    /// deposed one does.
    ///
    /// The fence and the ack window die with the leadership (inside
    /// [`Proposer::abandon`]); open and served quorum reads stay — a quorum read touches no leader state,
    /// and the driver drains the served ones this same batch.
    pub(super) fn clear_leadership_state(&mut self) {
        self.proposer.abandon();
        self.matchmaking = None;
        self.gc = None;
        assert!(
            self.proposer.election().is_none(),
            "no campaign survives the clear"
        );
        assert!(
            self.proposer.rounds().by_slot().is_empty(),
            "no round survives the clear"
        );
        assert!(
            self.proposer.recovery().is_none(),
            "no recovery survives the clear"
        );
    }

    /// Step down to Follower, abandoning any campaign or in-flight rounds, and
    /// ask the driver for a fresh randomized election timeout.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, leader = ?leader)))]
    pub(super) fn become_follower(&mut self, leader: Option<NodeId>) {
        self.role = NodeRole::Follower;
        self.leader = leader;
        self.clear_leadership_state();
        self.election_elapsed = 0;
        self.needs_election_timeout = true;
        assert!(
            self.proposer.probe().is_none(),
            "a follower holds no repair probe"
        );
        assert!(self.gc.is_none(), "a follower holds no GC campaign");
    }

    /// First slot not in the contiguous chosen prefix.
    pub(super) fn first_unchosen(&self) -> Slot {
        let first = self.replica.first_unchosen();
        assert!(
            self.acceptor.first_slot() <= first,
            "the compaction floor never passes the first unchosen slot"
        );
        first
    }

    /// Whether the leadership is **settled**: no Phase-1-shaped work is
    /// open on the proposer, neither an election recovery nor a CTRL repair
    /// probe, nor the fence Phase 1 of a move. The first two tallies were
    /// reported by a Phase-1 quorum and re-propose or decide on its
    /// strength, so only a settled leadership sets a GC floor and fills up
    /// to a vote watermark, and a
    /// removed leader resigns only once settled. Always true on a node that
    /// does not lead: Phase-1-shaped work dies with the leadership
    /// (`assert_leadership_state_invariants`).
    pub(super) fn leadership_settled(&self) -> bool {
        self.proposer.recovery().is_none()
            && self.proposer.probe().is_none()
            && self.proposer.fence().is_none()
    }
}
