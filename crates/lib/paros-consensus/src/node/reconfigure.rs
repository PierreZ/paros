//! **Online acceptor-set reconfiguration** (#122, Matchmaker Paxos §4.2–§4.4):
//! change the acceptor set of a running cluster, safely, without stopping it
//! for long.
//!
//! A configuration is **bound to a ballot and never edited**: the acceptor set
//! is not mutated underneath a live ballot (that would break every quorum
//! tally in flight and make the registry's `ballot -> configuration` map a
//! lie). A reconfiguration *is* a round change — a fresh ballot and a fresh
//! configuration, registered together:
//!
//! ```text
//! Leading(b, C_old)
//!     | reconfigure(C_new)
//!     v
//! Candidate at b' > b — matchmaking(b', C_new)     -> H_b'   (#120)
//!     v
//! cross-configuration Phase 1 over H_b' (C_old ∈ H_b')      (#121)
//!     v
//! recover / fill the required Paxos state (P2c re-proposal + Noop gap fill)
//!     v
//! Leading(b', C_new)
//! ```
//!
//! # The stall is the accepted trade
//!
//! Command issuance **stops** while the reconfiguration is in progress: the
//! leader abandons its in-flight rounds when it opens the new ballot (they
//! are recovered by the new ballot's Phase 1, like any deposed leader's) and
//! admits no proposal until it leads at `b'`. The window is bounded by one
//! matchmaking round trip plus one cross-configuration Phase 1, and it costs
//! availability only, never safety. `FrankenPaxos`'s zero-stall `i`/`i+1`
//! overlap (`Phase2Matchmaking` / `Phase212` / `Phase22`) is deliberately not
//! implemented here: it needs a leader state that represents two live rounds
//! at once plus Phase-1 bypassing, and it would entangle the first
//! correctness proof with an optimization.
//!
//! # Joining and leaving
//!
//! A node in `C_new` but not `C_old` takes part from the new ballot's Phase 2
//! (§4.3: new acceptors need no warm-up — the `Prepare` fans out to `C_new`
//! too, so they promise the ballot and learn the configuration first) and
//! heals its log as a replica through ordinary heartbeat-driven catch-up and
//! `TrimmedTo`. A node in `C_old` but not `C_new` stops being addressed
//! for the new ballot's accepts but keeps answering Phase 1 for the ballots it
//! took part in (its `on_prepare` guard is pool-based, never
//! configuration-based) until GC retires those configurations (#123) —
//! "removed" is not "shut down". A leader its own reconfiguration removed
//! drives the change to completion and then resigns (`ColocatedNode::tick`), so an
//! ordinary election lands leadership inside `C_new`.
//!
//! # Refusal, never quiet queuing
//!
//! Every refusal below is an operating condition the caller retries, exactly
//! like `Compact`'s `accepted: false`. In particular a cluster deployed
//! **without matchmakers refuses every reconfiguration**: plain Multi-Paxos
//! is a permanent configuration, not a transitional one.

use super::{ColocatedNode, NodeId, NodeRole};
use crate::contract::write::{Bound, StoredConfig};
use crate::matchmaker::RegistrationKind;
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
    /// could never end.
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
    /// Nothing proves that each configuration in force still answers this
    /// leader with a Phase-1 seal (`AcceptorConfig::has_phase1_seal`): a
    /// Phase-1 quorum and, on a full-column grid, a member of each row.
    /// The proof is the acks of the open `CheckQuorum` window, the acks of
    /// the last window that closed, or the promises of the election that
    /// the leadership won. A reconfiguration leaves the ballot for a
    /// campaign in which each configuration in force is a prior
    /// configuration other than its own, so that campaign asks each for a
    /// seal (`Election::covered`); without the proof the journal could
    /// stall. The guard sees only the configurations in force: a campaign
    /// also needs the configurations that other campaigns registered above
    /// the watermark, which only matchmaking reads. Only a member of the
    /// current configuration credits a window, so while the GC of a prior
    /// configuration is not effective, the members that both share are its
    /// proof. The caller retries after the next window closes.
    ///
    /// Within the fault bound of the paper every configuration in force
    /// still has a live seal, so the guard does not refuse for lack of live
    /// members there (a slow member can still miss a window). It refuses when
    /// more fail, for example a whole column of a full-column grid: Phase 2
    /// still runs on the other columns, and a campaign would stop the
    /// journal for good (`specs/tla/reconfig-guards/`, `no_proven`).
    Unproven,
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
    /// [`ReconfigureRefusal::UnknownMember`] or
    /// [`ReconfigureRefusal::Retired`] the node is a leader that could not
    /// move to the configuration now ([`ColocatedNode::reconfigure`]), and
    /// it stores nothing: the owner orders again while it still wants the
    /// configuration.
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
    /// configuration it keeps ([`OrderResult::Stored`]). The order is bound to no ballot
    /// (`Ballot::zero()`): no round ran it yet, and a ballot binds the one
    /// configuration its round ran, so a restart on an order takes the
    /// first leadership it hears as newer. A leader also moves to it now, as frankenpaxos's
    /// `ForceReconfiguration` does: a reconfiguration
    /// ([`ColocatedNode::reconfigure`]); it stores the order only once the
    /// move starts, so a move it refuses leaves nothing behind. The node
    /// need not be a member of the configuration.
    ///
    /// Refused on a deployment without matchmakers, for a configuration
    /// outside the pool, and for one that the matchmakers this node heard
    /// hold a node of retired leave with no quorum.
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
            self.store_config(StoredConfig {
                bound: Bound::Order,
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

    /// Whether a recent proof of this leadership is a Phase-1 seal of each
    /// configuration in force (`ReconfigureRefusal::Unproven`): the acks of its open `CheckQuorum` window, or
    /// the last proof before it (the acks of the last window that closed, or
    /// the promises of the election it won).
    fn leadership_proven(&self) -> bool {
        let Some((prior, current)) = self.configs_in_force() else {
            return false;
        };
        assert!(
            !current.members().is_empty(),
            "a configuration in force has members"
        );
        assert!(
            prior.iter().all(|c| !c.members().is_empty()),
            "a prior configuration in force has members"
        );
        let authority = self.proposer.authority();
        let proves = |by: &std::collections::BTreeSet<NodeId>| {
            current.has_phase1_seal(by) && prior.iter().all(|c| c.has_phase1_seal(by))
        };
        let open = proves(authority.acked());
        let last = authority.proven().is_some_and(proves);
        // A seal only adds to a Phase-1 quorum.
        if open {
            assert!(
                current.has_phase1_quorum(authority.acked()),
                "a seal of the open window holds a Phase-1 quorum"
            );
        }
        if let Some(by) = authority.proven().filter(|_| last) {
            assert!(
                current.has_phase1_quorum(by),
                "a seal of the last proof holds a Phase-1 quorum"
            );
        }
        open || last
    }

    /// Leader entry point for an **online reconfiguration**: move this
    /// leadership to a fresh ballot registered with `config` as its acceptor
    /// set. See the module doc for the flow, the accepted stall window, and
    /// what joining and leaving nodes do.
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
        // The leader simply advances to a fresh ballot (MMP §4.3), settled or
        // not: an open recovery or repair probe dies with the old ballot, and
        // the new ballot's Phase 1 over H_b' reports the same slots again
        // (`specs/tla/reconfig-guards/`, `no_settled`). Safety never rests on
        // a refusal here: `node/` checks `Agreement` with campaigns at any
        // time.
        if !self.leadership_proven() {
            return ReconfigureResult::Refused(ReconfigureRefusal::Unproven);
        }
        if self.next_campaign_round().is_none() {
            return ReconfigureResult::Refused(ReconfigureRefusal::RoundExhausted);
        }
        let previous = self.ballot;
        self.open_campaign(RegistrationKind::Reconfiguration, config.clone());
        // Postconditions: a fresh ballot above the one this leadership held,
        // matchmaking open for it with `C_new`, and no Phase-1 or Phase-2
        // state left over from the old ballot (the stall is real).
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
}
