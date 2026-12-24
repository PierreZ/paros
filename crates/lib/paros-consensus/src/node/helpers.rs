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
    ///
    /// A record that the log holds already is not written again: each write
    /// is a `MustSync` that the driver would fsync for nothing. The held one
    /// is durable before this batch's messages leave: an earlier batch
    /// persisted it, the boot read it from the storage, or this batch
    /// carries it. A leader whose proxy
    /// sends its own round back to it is one case, and an `Accept` that the
    /// network delivers again is another. A faulty entry holds no record, so
    /// its repair is always written.
    pub(super) fn record_accepted(&mut self, slot: Slot, ballot: Ballot, command: Command) {
        // Agreement on every write path (P2c): every ballot at or above the
        // choosing one proposes the chosen command, so a vote at a slot
        // this node learned chosen, at or above the learned ballot, carries
        // it. A vote below that ballot is a deposed leader's round: a learn
        // raises no promise, so it may land, and it may carry another
        // command. A wire `Accept` is judged before it gets here; a
        // re-proposal, a column move or a recovery of this node's own is
        // judged here.
        assert!(
            self.replica
                .chosen_record_at(&self.learned, slot)
                .is_none_or(|(at, chosen)| ballot < at || *chosen == command),
            "a write at a chosen slot carries the chosen command"
        );
        if self.holds_record(slot, ballot, &command) {
            return;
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

    /// Whether the acceptor's log holds exactly this record.
    pub(super) fn holds_record(&self, slot: Slot, ballot: Ballot, command: &Command) -> bool {
        self.acceptor
            .record(slot)
            .is_some_and(|(held, recorded)| *held == ballot && recorded == command)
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
    /// model (`301b57d:specs/tla/reads/Reads.tla`, `Fence`): a node that promised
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
        // An order that no campaign and no move registered yet: the next
        // campaign of this node is its first.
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
    /// (`Belief` of `301b57d:specs/tla/owner-config/`): safety comes from `H_b`.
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
    /// outlive.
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
            need >= self.learned.floor(),
            "a node never misses a slot below its floor"
        );
        need
    }

    /// A `CatchUpRequest` from this node for the decided range from
    /// `from_slot`. It records the lowest open slot asked ([`CatchUp`]): a
    /// `TrimmedTo` is taken only as an answer to an open request. While the
    /// node gathers the pages of a trim point, it asks for the next one.
    ///
    /// [`CatchUp`]: crate::replica::catch_up::CatchUp
    pub(super) fn catch_up_request(&mut self, from_slot: Slot) -> Message {
        let need = self.catch_up_need();
        self.catch_up.ask(need, from_slot);
        Message::CatchUpRequest {
            from: self.config.id,
            from_slot,
            table_from: self.catch_up.table_from(need),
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
    /// The node does not know the ids of the tier, so on a tier deployment
    /// any id outside the pool passes: a replica that teaches history
    /// (`on_catchup_response`, `on_trimmed_to`) is trusted as any correct
    /// peer is under crash faults. A reader has its own namespace
    /// ([`crate::membership::ReaderId`]) and needs no check here.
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
            Party::Reader(_) => false,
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
        self.campaign_soon = false;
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
            self.learned.floor() <= first,
            "the learned floor never passes the first unchosen slot"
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

    /// Whether this node leads from outside its configuration, the
    /// leadership is settled and no move of it is open: only its open
    /// rounds are left to decide. Its own reconfiguration removed it, or it
    /// won an election with a configuration that does not name it (any node
    /// of the pool may campaign): a member must lead in both cases. It admits no batch, so no new write holds
    /// it (a read may still make it fill a slot), and it resigns on the tick
    /// that finds no open round. A round that never decides ends the
    /// leadership at the election timeout (`recover_by_new_round`).
    pub(super) fn leaves_once_drained(&self) -> bool {
        self.role == NodeRole::Leader
            && !self.is_acceptor()
            && self.leadership_settled()
            && self.matchmaking.is_none()
    }
}
