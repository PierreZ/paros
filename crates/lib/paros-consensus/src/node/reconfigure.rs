//! **Online acceptor-set reconfiguration** (#122, Matchmaker Paxos §4.2–§4.4):
//! change the acceptor set of a running cluster, safely, without stopping it.
//!
//! A configuration is **bound to a ballot and never edited**: the acceptor set
//! is not mutated underneath a live ballot (that would break every quorum
//! tally in flight and make the registry's `ballot -> configuration` map a
//! lie). A reconfiguration *is* a round change — a new ballot and a new
//! configuration, registered together.
//!
//! # The move: Phase 1 bypassing (MMP §3.6, §4.4)
//!
//! A ballot is the paper's round `(r, id, s)`. A settled leader at `b`
//! ([`ColocatedNode::may_bypass_phase1`]) moves to `b.next_step()`:
//!
//! ```text
//! Leading(b, C_old), proposing at b
//!     | reconfigure(C_new)
//!     v
//! matchmaking(b.next_step(), C_new), still proposing at b on C_old
//!     v  (a matchmaker quorum)
//! Leading(b.next_step(), C_new): the open rounds of b carried there, no
//! Phase 1 on C_new; a fence Phase 1 on each other configuration of H
//!     v  (each fenced configuration promised)
//! the held decisions at b.next_step() land, the GC of H opens
//! ```
//!
//! No ballot lies between `b` and its next step, and this leader's Phase 1
//! at `b` already read every value below `b`, so a Phase 1 of the step on
//! `C_new` would read only values of `b`, which the leader holds: the
//! leader skips it, and commands never stop.
//!
//! The paper stops there. paros adds the **fence** (`proposer::Fence`):
//! a leaderless quorum read (Compartmentalized Paxos §3.4) on `C_old` asks
//! `C_old` for the highest vote, and the votes of the step go to `C_new`
//! only, so a row of `C_old` that never heard of the step would serve a
//! stale read. The leader sends `Prepare` of the step to each other
//! configuration of `H`, and it **holds every decision** at the step until a
//! Phase-1 quorum of each promised (`ReadHold` of `301b57d:specs/tla/zero-stall/`;
//! `Cover` and `Hold` of `301b57d:specs/tla/node/`). The GC of `H` and a second move
//! wait for the fence too. A move whose matchmaking or fence stays open for
//! an election timeout ends the leadership (`tick_move`), and a later
//! campaign runs the full Phase 1.
//!
//! A leader that may not move (its recovery is open, its log has a gap, or a
//! promise passed its ballot) campaigns at a fresh ballot instead, as the
//! matchmaking of any candidate: `matchmaking(b', C_new)`, then a Phase 1
//! over `H_b'` (`C_old` in it), then the recovery, then `Leading(b', C_new)`.
//!
//! # Joining and leaving
//!
//! A node in `C_new` but not `C_old` takes part from the new ballot's Phase 2
//! (§4.3: new acceptors need no warm-up; after a move its first message of
//! the step is an `Accept`, and the leader's heartbeat names the
//! configuration) and heals its log as a replica through ordinary heartbeat-driven catch-up and
//! `TrimmedTo`. A node in `C_old` but not `C_new` stops being addressed
//! for the new ballot's accepts but keeps answering Phase 1 for the ballots it
//! took part in (its `on_prepare` guard is pool-based, never
//! configuration-based) until GC retires those configurations (#123) —
//! "removed" is not "shut down". A leader its own reconfiguration removed
//! drives the change to completion, then refuses each new batch, waits for its
//! open rounds and resigns (`ColocatedNode::tick`), so an ordinary election
//! lands leadership inside `C_new`. Until then it may start another move, and
//! it stays as long as that move is open.
//!
//! # Refusal, never quiet queuing
//!
//! Every refusal below is an operating condition the caller retries, exactly
//! like `Compact`'s `accepted: false`. In particular a cluster deployed
//! **without matchmakers refuses every reconfiguration**: plain Multi-Paxos
//! is a permanent configuration, not a transitional one.

use super::{ColocatedNode, NodeId, NodeRole, Slot};
use crate::contract::write::{Bound, StoredConfig};
use crate::links::Pace;
use crate::matchmaker::RegistrationKind;
use crate::matchmaking::Matchmaking;
use crate::membership::AcceptorConfig;
use crate::types::Ballot;

/// Why [`ColocatedNode::reconfigure`] refused a request. Each is an operating
/// condition (the caller retries or gives up), never a panic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconfigureRefusal {
    /// This deployment names no matchmakers: plain Multi-Paxos has a fixed
    /// membership, and a reconfiguration is refused rather than honored.
    NoMatchmakers,
    /// The requested configuration is the one already in force.
    Unchanged,
    /// The matchmakers that this node heard hold a node of the requested
    /// configuration retired leave no matchmaker quorum to register it
    /// (#1692 (no leader after a check of a named node)): its campaign
    /// could not end while that matchmaker set is in force.
    Retired,
    /// The requested configuration names a node outside the addressable
    /// pool, which this deployment can neither reach nor prepare.
    UnknownMember,
    /// The requested membership does not admit the requested quorum system
    /// ([`crate::membership::QuorumSystem::admits`]). Decided at the boundary that
    /// decodes the request — `ColocatedNode::reconfigure` takes an
    /// [`AcceptorConfig`], which cannot exist malformed — and carried here so
    /// a refusal is one type wherever it is judged.
    Malformed,
    /// The round space is exhausted: no strictly higher ballot exists.
    RoundExhausted,
    /// This leader is already moving to a configuration (MMP §4.4): the
    /// matchmaking of its next step is open. The caller asks again once
    /// the move ended.
    Moving,
    /// The requested configuration changes the size of a replica tier that
    /// the configuration this node believes in force has (L35 in
    /// `docs/design/known-limits.md`, #1976 (a learner that leaves the
    /// replica tier)). The core has no rule for a learner that leaves the
    /// tier, so no move or order changes the size of a tier the node knows
    /// of. A first tier on a configuration with none is allowed. A node that
    /// missed the move to a first tier still campaigns with its older
    /// configuration, which L35 names.
    TierChange,
}

/// The outcome of [`ColocatedNode::reconfigure`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconfigureResult {
    /// This node is not the leader; the caller should retry the hinted node
    /// (`None` if leadership is currently unknown). A leader mid-reconfiguration
    /// answers this too: it is a candidate, and the caller's retry lands once
    /// the change completes.
    NotLeader(Option<NodeId>),
    /// Refused; nothing changed.
    Refused(ReconfigureRefusal),
    /// The reconfiguration is under way at `ballot`: matchmaking has opened
    /// for `(ballot, C_new)`, and this node leads again — under `C_new` — once
    /// the cross-configuration Phase 1 completes.
    Started(Ballot),
}

/// The outcome of [`ColocatedNode::order_configuration`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderResult {
    /// The node stores the configuration; its next campaign registers it,
    /// unless the node hears a configuration first (a leadership's beat, a
    /// probe, a reconfiguration it leads), which replaces the order. A
    /// leader answers this when the configuration is already in force. A
    /// stored copy of the same configuration keeps the ballot it is bound
    /// to.
    Stored,
    /// The node stores the configuration, and leads: its reconfiguration
    /// is under way at this ballot ([`ReconfigureResult::Started`]).
    Started(Ballot),
    /// Refused; nothing changed. With a refusal other than
    /// [`ReconfigureRefusal::NoMatchmakers`],
    /// [`ReconfigureRefusal::UnknownMember`], [`ReconfigureRefusal::Retired`]
    /// or [`ReconfigureRefusal::TierChange`] the node is a leader that could not
    /// move to the configuration now ([`ColocatedNode::reconfigure`]), and
    /// it stores nothing: the owner orders again while it still wants the
    /// configuration.
    Refused(ReconfigureRefusal),
}

/// The outcome of [`ColocatedNode::adopt_registered`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdoptResult {
    /// The node stores the registered configuration, bound to the ballot of
    /// its registration: its next campaign registers it above that ballot.
    /// A node whose campaign configuration is that configuration already
    /// stores nothing and answers this too.
    Stored,
    /// The order comes from a view that the node left: it leads, its
    /// retirement was checked, or what binds its next campaign is not what
    /// the owner saw. Nothing changed.
    Stale,
    /// Refused; nothing changed: [`ReconfigureRefusal::NoMatchmakers`],
    /// [`ReconfigureRefusal::UnknownMember`], [`ReconfigureRefusal::Retired`]
    /// or [`ReconfigureRefusal::TierChange`].
    Refused(ReconfigureRefusal),
}

impl ColocatedNode {
    /// **The owner's order** (#1777 (campaign with the stored
    /// configuration)): the configuration owner (the journal controller, the
    /// "admin or external service" of MMP §4.2) gives this node the
    /// acceptor configuration of its next round. The node stores it
    /// durably, so every later campaign of this node registers it, after a
    /// restart too, until the node hears another configuration, or until a
    /// matchmaker quorum refuses it for a retired node and names a
    /// configuration it keeps ([`OrderResult::Stored`]). A stored order is
    /// bound to no ballot (`Ballot::zero()`) until a round runs it: a ballot
    /// binds the one configuration its round ran, so a restart on an order
    /// takes the first leadership it hears as newer. A leader also moves to
    /// it now, as frankenpaxos's `ForceReconfiguration` does: a
    /// reconfiguration ([`ColocatedNode::reconfigure`]); it stores the order
    /// only once the move starts, bound to the ballot of the move, so a move
    /// it refuses leaves nothing behind. The node need not be a member of the
    /// configuration.
    ///
    /// Refused on a deployment without matchmakers, for a configuration
    /// outside the pool, for one that the matchmakers this node heard
    /// hold a node of retired leave with no quorum, and for one that changes
    /// the size of the replica tier this node believes in force.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition — every refusal is a result value).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, members = config.members().len())))]
    pub fn order_configuration(&mut self, config: &AcceptorConfig) -> OrderResult {
        self.assert_landed();
        if !self.config.has_matchmakers() {
            return OrderResult::Refused(ReconfigureRefusal::NoMatchmakers);
        }
        if !config.is_drawn_from(&self.pool) {
            return OrderResult::Refused(ReconfigureRefusal::UnknownMember);
        }
        if self.quorum_refuses(config) {
            return OrderResult::Refused(ReconfigureRefusal::Retired);
        }
        if self.changes_the_tier(config) {
            return OrderResult::Refused(ReconfigureRefusal::TierChange);
        }
        let leads_elsewhere = self.role == NodeRole::Leader && config != self.belief.config();
        let result = if leads_elsewhere {
            // A leader stores the order only once its move starts: a move
            // it refuses changes nothing, so no configuration that the
            // owner may no longer want waits for its next campaign.
            match self.reconfigure(config) {
                ReconfigureResult::Started(ballot) => OrderResult::Started(ballot),
                ReconfigureResult::Refused(refusal) => {
                    self.assert_invariants();
                    return OrderResult::Refused(refusal);
                }
                ReconfigureResult::NotLeader(_) => {
                    unreachable!("a leader's reconfiguration never answers NotLeader")
                }
            }
        } else {
            OrderResult::Stored
        };
        // A stored copy of the same configuration keeps its binding: an
        // order of it changes nothing.
        if self
            .stored
            .as_ref()
            .is_none_or(|stored| stored.config != *config)
        {
            // A move that started registers the order at its own ballot. That
            // is the one registration an order is exempt for, as in
            // `bind_order`, so a restart takes the order for a belief that a
            // GC floor can release.
            let bound = match result {
                OrderResult::Started(ballot) => Bound::Heard(ballot),
                OrderResult::Stored | OrderResult::Refused(_) => Bound::Order,
            };
            self.store_config(StoredConfig {
                bound,
                config: config.clone(),
            });
        }
        // Postcondition: the order is what the next campaign registers.
        assert!(
            self.campaign_config() == *config,
            "an ordered configuration is the next campaign's"
        );
        self.assert_invariants();
        result
    }

    /// **The owner's adoption** (rule 1b of `paros-controller`): with no
    /// leader, the owner points this node to `config`, a configuration that
    /// a matchmaker keeps registered at `at`, because the matchmakers refuse
    /// the configuration of this node's next campaign. `seen` is what bound
    /// that campaign in the owner's view ([`NodeFeedback::campaign_bound`]).
    ///
    /// An adoption is not an order: an order is a new configuration of the
    /// owner, bound to no ballot; an adoption is bound to the ballot of the
    /// registration it names (`Bound::Heard(at)`), so a matchmaker whose GC
    /// floor passed `at` refuses it as released unless it keeps a
    /// registration of the same configuration. The node raises its round
    /// floor to `at`, so its next campaign opens above the registration. An
    /// open campaign is not touched.
    ///
    /// [`NodeFeedback::campaign_bound`]: crate::contract::feedback::NodeFeedback::campaign_bound
    ///
    /// ```
    /// use paros_consensus::contract::{Bound, MemStorage};
    /// use paros_consensus::journal::JournalId;
    /// use paros_consensus::membership::{AcceptorConfig, MatchmakerId, QuorumSystem};
    /// use paros_consensus::node::AdoptResult;
    /// use paros_consensus::{Ballot, ColocatedNode, Config, Limits, NodeId};
    ///
    /// // Node 0 of a deployment with matchmakers and a pool of six nodes.
    /// let mut config = Config::new(NodeId(0), JournalId::UNSET)
    ///     .with_peers([NodeId(0), NodeId(1), NodeId(2)]);
    /// config.nodes = (0..6).map(NodeId).collect();
    /// config.matchmakers = (0..3).map(MatchmakerId).collect();
    /// let mut node = ColocatedNode::new(&MemStorage::new(config), Limits::DEFAULT);
    ///
    /// // The owner points it to {0, 4, 5}, registered at round 7.
    /// let registered = AcceptorConfig::new(
    ///     vec![NodeId(0), NodeId(4), NodeId(5)],
    ///     QuorumSystem::Majority,
    /// );
    /// let at = Ballot { round: 7, node: NodeId(3), step: 0 };
    /// let seen = node.feedback().campaign_bound;
    /// assert_eq!(node.adopt_registered(seen, at, &registered), AdoptResult::Stored);
    /// assert_eq!(node.feedback().campaign, registered);
    /// assert_eq!(node.feedback().campaign_bound, Bound::Heard(at));
    ///
    /// // An order from a view the node left (another binding) is stale.
    /// assert_eq!(node.adopt_registered(seen, at, &registered), AdoptResult::Stale);
    /// ```
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition — every refusal is a result value).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, round = at.round, members = config.members().len())))]
    pub fn adopt_registered(
        &mut self,
        seen: Bound,
        at: Ballot,
        config: &AcceptorConfig,
    ) -> AdoptResult {
        self.assert_landed();
        if !self.config.has_matchmakers() {
            return AdoptResult::Refused(ReconfigureRefusal::NoMatchmakers);
        }
        if !config.is_drawn_from(&self.pool) {
            return AdoptResult::Refused(ReconfigureRefusal::UnknownMember);
        }
        if self.quorum_refuses(config) {
            return AdoptResult::Refused(ReconfigureRefusal::Retired);
        }
        if self.changes_the_tier(config) {
            return AdoptResult::Refused(ReconfigureRefusal::TierChange);
        }
        if self.role == NodeRole::Leader
            || self.retire_mark.checked
            || self.campaign_bound() != seen
        {
            return AdoptResult::Stale;
        }
        let replaces = self.campaign_config() != *config;
        if replaces {
            probe!(
                reachable,
                "node: the owner's adoption replaces a campaign configuration"
            );
            self.store_config(StoredConfig {
                bound: Bound::Heard(at),
                config: config.clone(),
            });
            // The round floor is not durable: after a restart, the first
            // campaign may open at or below `at`, until a matchmaker's
            // `Stale` refusal raises it again.
            self.round_floor = self.round_floor.max(at.round);
        }
        // Postconditions: the next campaign registers the adopted
        // configuration; a replacement binds it to its registration and
        // opens above it.
        assert!(
            self.campaign_config() == *config,
            "an adopted configuration is the next campaign's"
        );
        if replaces {
            assert!(
                self.campaign_bound() == Bound::Heard(at),
                "an adoption is bound to the ballot of its registration"
            );
            assert!(
                self.round_floor >= at.round,
                "an adoption opens the next campaign above its registration"
            );
        }
        self.assert_invariants();
        AdoptResult::Stored
    }

    /// Whether `config` changes the size of the replica tier that the
    /// configuration this node believes in force has
    /// ([`ReconfigureRefusal::TierChange`]). A move that drops a tier
    /// strands the slots that only its replicas hold below the acceptor
    /// floor, and a shrink leaves the leader counting a learner that left
    /// (#1976 (a learner that leaves the replica tier)).
    fn changes_the_tier(&self, config: &AcceptorConfig) -> bool {
        let tier = self.belief.config().replica_count();
        tier > 0 && config.replica_count() != tier
    }

    /// Leader entry point for an **online reconfiguration**: move this
    /// leadership to the next step of its ballot registered with `config` as
    /// its acceptor set (Phase 1 bypassing), or to a fresh ballot when it
    /// may not move. See the module doc for the flow, the fence, and what
    /// joining and leaving nodes do.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition — every refusal is a result value).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, members = config.members().len())))]
    pub fn reconfigure(&mut self, config: &AcceptorConfig) -> ReconfigureResult {
        self.assert_landed();
        if self.role != NodeRole::Leader {
            return ReconfigureResult::NotLeader(self.leader);
        }
        if !self.config.has_matchmakers() {
            return ReconfigureResult::Refused(ReconfigureRefusal::NoMatchmakers);
        }
        if !config.is_drawn_from(&self.pool) {
            return ReconfigureResult::Refused(ReconfigureRefusal::UnknownMember);
        }
        if config == self.belief.config() {
            return ReconfigureResult::Refused(ReconfigureRefusal::Unchanged);
        }
        if self.quorum_refuses(config) {
            return ReconfigureResult::Refused(ReconfigureRefusal::Retired);
        }
        if self.changes_the_tier(config) {
            return ReconfigureResult::Refused(ReconfigureRefusal::TierChange);
        }
        // The leader simply advances to a fresh ballot (MMP §4.3), settled or
        // not: an open recovery or repair probe dies with the old ballot, and
        // the new ballot's Phase 1 over H_b' reports the same slots again
        // (`301b57d:specs/tla/reconfig-guards/`, `no_settled`). Safety never rests on
        // a refusal here: `node/` checks `Agreement` with campaigns at any
        // time.
        if self.next_campaign_round().is_none() {
            return ReconfigureResult::Refused(ReconfigureRefusal::RoundExhausted);
        }
        if self.matchmaking.is_some() {
            // A move is already open: its registration at the next step
            // left, and a second one at the same ballot would be refused.
            return ReconfigureResult::Refused(ReconfigureRefusal::Moving);
        }
        if self.may_bypass_phase1() {
            return self.open_move(config);
        }
        let previous = self.ballot;
        self.open_campaign(RegistrationKind::Reconfiguration, config.clone());
        // Postconditions: a fresh ballot above the one this leadership held,
        // matchmaking open for it with `C_new`, and no Phase-1 or Phase-2
        // state left over from the old ballot.
        assert!(
            self.role == NodeRole::Candidate,
            "a reconfiguration reopens the campaign at a fresh ballot"
        );
        assert!(
            self.ballot > previous,
            "a reconfiguration campaigns strictly above the leadership it moves"
        );
        assert!(
            self.matchmaking
                .as_ref()
                .is_some_and(|m| *m.config() == *config),
            "a reconfiguration registers the requested configuration"
        );
        assert!(
            self.matchmaking
                .as_ref()
                .is_some_and(|m| m.kind().is_reconfiguration()),
            "a reconfiguration registers as a reconfiguration, never a belief"
        );
        assert!(
            self.proposer.rounds().by_slot().is_empty(),
            "a reconfiguring leader abandons its old ballot's rounds"
        );
        assert!(
            self.proposer.election().is_none(),
            "a reconfiguring leader opens no Phase 1 before its matchmakers"
        );
        self.assert_invariants();
        ReconfigureResult::Started(self.ballot)
    }

    /// Whether this leadership may move to a new configuration by a Phase 1
    /// bypass (MMP §3.6, §4.4): its Phase 1 is won and its recovery is
    /// done, so every slot it may propose above its allocator is empty below
    /// its ballot, and nothing it still recovers needs a promise of the next
    /// step. A leader with an open recovery or repair probe moves by a full
    /// campaign instead.
    pub(super) fn may_bypass_phase1(&self) -> bool {
        // A leader holds one fence at a time: a second move waits for the
        // fence Phase 1 of the first (settled covers it), and a request
        // before then campaigns at a fresh ballot.
        if self.role != NodeRole::Leader
            || !self.leadership_settled()
            || self.ballot.step == u64::MAX
        {
            return false;
        }
        // Every slot this leadership allocated is chosen here or still
        // open, so the switch proposes each open one again and fills none:
        // a slot it dropped unchosen might hold a value chosen at `b`.
        self.allocated_slots_held()
    }

    /// Whether every slot this leadership allocated is chosen here or still
    /// has its open round. Below the acceptor floor every slot is chosen
    /// (`f + 1` learners hold it) and the raise dropped its round, so the
    /// range starts there when the floor is above the chosen prefix.
    pub(super) fn allocated_slots_held(&self) -> bool {
        let rounds = self.proposer.rounds().by_slot();
        let start = self.first_unchosen().max(self.acceptor.first_slot());
        probe!(
            sometimes,
            start > self.first_unchosen(),
            "reconfigure: a move checks its slots from an acceptor floor above its chosen prefix"
        );
        (start.0..self.proposer.next_slot().0)
            .map(Slot)
            .all(|slot| self.replica.is_chosen(slot) || rounds.contains_key(&slot))
    }

    /// A leader's clock of its open move: a move whose matchmaking or
    /// fence Phase 1 stays open for an election timeout ends the
    /// leadership (a quorum of matchmakers or of an old configuration is
    /// gone for now), and a fresh campaign covers every configuration
    /// with a full Phase 1. Without a clock (`election_timeout` 0) a move
    /// waits.
    pub(super) fn tick_move(&mut self) {
        if self.role != NodeRole::Leader
            || (self.matchmaking.is_none() && self.proposer.fence().is_none())
        {
            self.move_elapsed = 0;
            return;
        }
        self.move_elapsed = self.move_elapsed.saturating_add(1);
        if self.election_timeout == 0 || self.move_elapsed < self.election_timeout {
            if self.pace == Pace::Silent {
                self.send_fence_prepare();
            }
            return;
        }
        probe!(
            reachable,
            "reconfigure: a move open for an election timeout ends the leadership"
        );
        self.counters.membership.step_downs = self.counters.membership.step_downs.saturating_add(1);
        self.become_follower(None);
        assert!(
            self.matchmaking.is_none() && self.proposer.fence().is_none(),
            "a leadership that ends closes its move"
        );
    }

    /// Open the move of this leadership to `config` at the next step of its
    /// ballot (MMP §4.4): register `(b + 1, C_new)` at the matchmakers while
    /// the leadership keeps proposing at `b` on `C_old`. No ballot lies
    /// between `b` and its next step, so once a matchmaker quorum has
    /// registered it the leader runs Phase 2 of `C_new` at once
    /// ([`ColocatedNode::bypass_phase1`]).
    fn open_move(&mut self, config: &AcceptorConfig) -> ReconfigureResult {
        self.move_elapsed = 0;
        let from = self.ballot;
        let to = from.next_step();
        if config.contains(self.config.id) {
            // As a campaign does: the registration stays in the histories,
            // so the membership fence moves to it before it leaves.
            self.fence_registration(to);
        }
        self.matchmaking = Some(
            Matchmaking::new(to, config.clone(), RegistrationKind::Reconfiguration)
                .bound_at(Bound::Order),
        );
        self.queue_match_requests(false);
        probe!(
            reachable,
            "reconfigure: a leader registers its next step to bypass Phase 1"
        );
        // The leadership goes on: same role, same ballot, its rounds open.
        assert!(
            self.role == NodeRole::Leader && self.ballot == from,
            "a move keeps the leadership at its ballot until the switch"
        );
        assert!(
            self.matchmaking.as_ref().is_some_and(|m| m.ballot() == to),
            "a move registers the next step of the leadership's ballot"
        );
        self.assert_invariants();
        ReconfigureResult::Started(to)
    }
}
