//! **Feedback**: what each deployment reports about itself, as plain data
//! (#1564 (journal controller, version 1)).
//!
//! Three deployments have one method, `feedback(&self)`, beside their
//! `counters()`: [`crate::node::ColocatedNode::feedback`],
//! [`crate::proxy_leader::ProxyLeader::feedback`] and
//! [`crate::matchmaker::Matchmaker::feedback`]. A feedback is not a field of
//! a `Ready`: a `Ready` is the batch to persist before the send, and a
//! feedback is not durable and has no order with the messages. A driver
//! reads it at its own pace and gives it to whoever holds the view, for
//! example the journal controller of the `paros-controller` crate.
//!
//! A feedback holds only what a rule of that controller reads. Each role
//! reports only what it does itself: the leader its `CheckQuorum` window, a
//! proxy leader the leadership it works for, a matchmaker its registry.
//! Reading a feedback changes nothing: every field comes from a read-only
//! accessor of the deployment. A count that no rule reads stays in the
//! `counters()` of its deployment.

use crate::contract::write::{Bound, RetireMark};
use crate::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet, ProxyId,
};
use crate::types::{Ballot, NodeId};

/// What a [`crate::node::ColocatedNode`] reports.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NodeFeedback {
    /// The node.
    pub id: NodeId,
    /// The ballot of the node: its own while it leads or campaigns, else
    /// the highest it follows.
    pub ballot: Ballot,
    /// The configuration it believes in force.
    pub acceptors: AcceptorConfig,
    /// The ballot that configuration is bound to.
    pub since: Ballot,
    /// Whether the configuration of its next campaign names the node: the
    /// one it stores, else the one it believes. A refused campaign stores
    /// the configuration that the matchmakers keep, and leaves the belief
    /// as it is.
    pub next_member: bool,
    /// The node pool it may draw a configuration from.
    pub pool: Vec<NodeId>,
    /// The configuration its next campaign registers: the one it stores,
    /// else the one it believes. The owner judges it against the retired
    /// nodes that the matchmakers report (rule 1b of `paros-controller`).
    pub campaign: AcceptorConfig,
    /// What binds [`campaign`](Self::campaign) ([`Bound`]). The owner
    /// echoes it in an adoption, so a node that left the owner's view
    /// answers stale.
    pub campaign_bound: Bound,
    /// Its durable retire mark.
    pub retire_mark: RetireMark,
    /// The floor that the node heard in a leader's beat, when it may retire
    /// at that floor on its local conditions and the matchmakers have not
    /// checked its registrations there yet (`check_retirement`). `None`
    /// when it heard no floor, when it may retire already (`may_retire`),
    /// or when a local condition keeps it.
    pub retirement_unchecked: Option<Ballot>,
    /// The generation of the matchmaker set the node believes, `None` on a
    /// deployment without matchmakers. The owner of the set publishes a
    /// chosen set until every node reports it (#1766 (matchmaker failure:
    /// one owner), rule 7).
    pub matchmakers: Option<MatchmakerGeneration>,
    /// What only a leader reports: `Some` exactly when the node leads.
    pub leading: Option<LeaderFeedback>,
}

/// What a leader reports beside [`NodeFeedback`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct LeaderFeedback {
    /// Whether the leadership is settled: no election recovery and no
    /// repair probe open.
    pub settled: bool,
    /// The configurations other than its own that are still in force: the
    /// other configurations of `H_b` until the GC floor is effective, in
    /// the order of their first registration. At most [`crate::contract::limits::Limits::registry_page`]
    /// of them, the ones registered last, so that no feedback grows with the registry; a
    /// driver that needs every one reads `ColocatedNode::configs_in_force`.
    pub prior: Vec<AcceptorConfig>,
    /// The count of older configurations in force that `prior` leaves out.
    /// Zero whenever `prior` is empty.
    pub prior_cut: usize,
    /// The floor this leadership made effective at a matchmaker quorum.
    pub gc_effective: Option<Ballot>,
    /// For each member that missed the last `CheckQuorum` window: the
    /// windows in a row it missed. A member with no entry acked the last
    /// window. The leader concludes no threshold: a reader sets its own
    /// bound (the controller's `Policy::silent_windows`).
    pub missed: Vec<(NodeId, u64)>,
}

/// What a [`crate::proxy_leader::ProxyLeader`] reports.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProxyFeedback {
    /// The proxy.
    pub id: ProxyId,
    /// The highest ballot it heard: from a delegation or a leader's beat.
    pub ballot: Ballot,
}

/// What a [`crate::matchmaker::Matchmaker`] reports about the journal it serves.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MatchmakerFeedback {
    /// The matchmaker.
    pub id: MatchmakerId,
    /// The matchmaker set it serves or last served.
    pub set: MatchmakerSet,
    /// Whether it serves matchmaking for its generation now.
    pub active: bool,
    /// Whether it is frozen and knows no successor: a handover stopped this
    /// set and did not finish yet (MMP §5). The stop names no target, so
    /// the owner of the set brings its own (#1766 (matchmaker failure: one
    /// owner), rule 5).
    pub stopped: bool,
    /// The successor of its set that a decree chose, once it recorded it
    /// (the `Chosen` of its generation reached it; MMP §5). A member of a
    /// set that froze it knows the set in force even when no member of
    /// that set serves it yet, so the owner of the set publishes the
    /// successor from this report (item M3 of `paros-controller`).
    pub successor: Option<MatchmakerSet>,
    /// Whether its store holds no identity mark: the store was lost, so it
    /// refuses every bootstrap and never serves again under its id
    /// (#1766, rule 1). A controller counts it as silent: no handover of
    /// the set to itself brings it in, only a spare in its place.
    pub lost: bool,
    /// The highest-ballot reconfiguration registration this matchmaker
    /// keeps for the journal, and its ballot; `None` once its GC floor rose
    /// above every one. One answer can be stale, so a reader takes the
    /// maximum over the answers it holds.
    pub reconfigured: Option<(Ballot, AcceptorConfig)>,
    /// The highest registration of any kind this matchmaker keeps for the
    /// journal, a campaign's or a reconfiguration's, and its ballot; `None`
    /// before the first one. A GC floor keeps the registration at the
    /// floor. A task that knows no live node learns addresses from its
    /// configuration ([`AcceptorConfig::endpoints`]). It proves nothing on
    /// the configuration in force: a campaign can register an old one above
    /// a reconfiguration, so such a task reads
    /// [`reconfigured`](Self::reconfigured) too.
    pub registered: Option<(Ballot, AcceptorConfig)>,
    /// The highest registration this matchmaker keeps for the journal whose
    /// configuration names no node it holds retired, and its ballot; `None`
    /// when it keeps none. The owner gives it to a node whose campaign
    /// configuration no matchmaker quorum takes (rule 1b of
    /// `paros-controller`).
    pub unretired: Option<(Ballot, AcceptorConfig)>,
    /// The nodes this matchmaker holds retired: it refuses every
    /// registration that names one. A node that one matchmaker holds
    /// retired is no spare, whatever the node itself remembers.
    pub retired: Vec<NodeId>,
}
