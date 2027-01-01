//! The **journal controller** of version 1 (#1564 (journal controller,
//! version 1), `docs/design/journal-controller.md`): a
//! pure function that reads the feedback of the deployments of one journal
//! of `paros-consensus` and decides at most one order.
//!
//! - [`View`] holds the last feedback of each node, proxy leader and
//!   matchmaker of the journal, and its age in ticks of the holder of the
//!   view ([`View::tick`]). No clock crosses two processes.
//! - [`evaluate`] reads a view, the spares that the caller gives and a
//!   [`Policy`], and returns a [`Decision`]: [`Decision::Steady`], an
//!   [`Order`], or a [`Decision::Hold`] with its [`HoldReason`]. The first
//!   rule of [`rules`] that applies gives the decision.
//!
//! The controller adds nothing to the protocol: no term, no fence, no
//! message. Each order is a call that a driver already makes:
//! [`Order::Retire`] is `ColocatedNode::check_retirement` and
//! `may_retire`, [`Order::Configure`] is `ColocatedNode::order_configuration`,
//! [`Order::StepDown`] is `ColocatedNode::step_down`. Two orders are acts
//! of the controller itself, the one owner of the matchmaker set (#1766
//! (matchmaker failure: one owner)): [`Order::RunHandover`] runs a
//! `MatchmakerReconfigurer` of the core, and [`Order::Publish`] sends the
//! `Chosen` request of the core to a matchmaker that missed the set in
//! force, or tells a node the set (`ColocatedNode::learn_matchmakers`).
//!
//! Two controllers at the same time are safe; they only waste work
//! (`301b57d:specs/tla/retire-fence/`, the `two_controllers` checks; two owners of
//! the matchmaker set run one decree, `301b57d:specs/tla/handover/`). The
//! controller persists nothing: a controller that restarts has an empty
//! view, and rule 1 holds until feedback arrives.
//!
//! It is a crate of its own so that a change of a rule does not change the
//! consensus core. It reads only the foundations of `paros-consensus`: the
//! feedback types of [`paros_consensus::contract::feedback`], which each
//! deployment writes, and the quorum predicates of
//! [`paros_consensus::membership`]. The caller gives the spares: the nodes
//! it offers to replace a silent member. The controller does not choose
//! machines.
//!
//! ```
//! use paros_controller::{Decision, HoldReason, Policy, Spares, View, evaluate};
//!
//! let policy = Policy { max_age: 4, silent_windows: 2, install_ticks: 8 };
//! // A controller that starts knows nothing, so it holds.
//! let view = View::new();
//! assert_eq!(
//!     evaluate(&view, &Spares::default(), &policy),
//!     Decision::Hold(HoldReason::NoLeader)
//! );
//! ```

mod kind;
pub mod rules;
pub mod view;

pub use self::kind::Kind;
pub use self::rules::{evaluate, matchmakers_in_force};
pub use self::view::View;

use std::collections::BTreeSet;

use paros_consensus::contract::Bound;
use paros_consensus::membership::{AcceptorConfig, MatchmakerId, MatchmakerSet};
use paros_consensus::{Ballot, NodeId};

/// The thresholds of the rules. Both are counts of the controller's
/// inputs, never of time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Policy {
    /// A feedback is **fresh** while its age is at most this many ticks of
    /// the holder of the view.
    pub max_age: u64,
    /// A member is **silent for the leader** once it missed at least this
    /// many `CheckQuorum` windows in a row. At least one.
    pub silent_windows: u64,
    /// A member of the matchmaker set in force is **stuck** once the set
    /// served for at least this many ticks of the holder of the view
    /// ([`View::serving_for`]) and the member still reports that it does
    /// not serve it, or sent no feedback for more than this many ticks
    /// (the matchmaker rule, item 2). A new member serves only once a
    /// `Chosen` reaches it, so this bound leaves item 3 a few beats to send
    /// it the `Chosen` again:
    /// a member stuck too early costs one handover, never safety
    /// (`301b57d:specs/tla/handover-heal/`, the control `eager`). Floor: at least
    /// [`Policy::max_age`], so a member is silent only once its feedback is
    /// not fresh.
    pub install_ticks: u64,
}

/// What the caller offers to replace a member: the controller does not
/// choose machines.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Spares {
    /// The nodes that may replace a silent member of the configuration
    /// (rules 10 to 14), in the caller's order.
    pub nodes: Vec<NodeId>,
    /// The other spares of the caller: nodes that may not replace a member
    /// yet: a node whose store a scrub has not read whole
    /// (departure M12), or one whose machine holds a member. Rule 6 never retires them, as it never retires a
    /// node of `nodes`, except a node of `leaving`.
    pub waiting: Vec<NodeId>,
    /// The nodes that the caller wants out of the journal, members or spares,
    /// although they work. Rule 15 replaces such a member with a spare that
    /// stays, and rule 6 retires such a node once it is outside the
    /// configuration. Until then a leaving node of `nodes` still replaces a
    /// silent member, after every other spare: a repair goes before a leave.
    pub leaving: BTreeSet<NodeId>,
    /// The matchmakers that may replace a stuck member of the matchmaker
    /// set in force (the matchmaker rule), in the caller's order. The rule takes the
    /// first one outside the set that answers and whose store is not lost
    /// (such a matchmaker refuses every bootstrap). A matchmaker that left an
    /// earlier set may come back: a handover gives it the state of the set
    /// it joins whole, as it gives a fresh one.
    pub matchmakers: Vec<MatchmakerId>,
    /// The matchmakers that the caller wants out of the journal, members or spares,
    /// although they work. Item M4 hands the set in force over to the set with a
    /// spare in place of such a member, and item M5 releases such a matchmaker
    /// once it serves no set and the set in force is whole. Such a matchmaker is
    /// never a spare: a set that took it back could need it after its release.
    pub matchmakers_leaving: BTreeSet<MatchmakerId>,
}

impl Spares {
    /// The nodes of [`Spares::nodes`] that leave, and those that stay.
    fn leave_and_stay(&self) -> (Vec<NodeId>, Vec<NodeId>) {
        let nodes = self.nodes.iter().copied();
        nodes.partition(|id| self.leaving.contains(id))
    }
}

/// What [`evaluate`] decides.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Decision {
    /// Nothing to do: the journal is whole.
    Steady,
    /// Carry this order.
    Order(Order),
    /// Do nothing, for this reason.
    Hold(HoldReason),
}

/// An order. The driver of the named node carries it, or the controller
/// itself for [`Order::RunHandover`] and [`Order::Publish`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Order {
    /// **The owner's order** (#1778 (the controller orders acceptor
    /// configurations)): the leader `leader`, at `ballot` and with its
    /// configuration bound to `since`, takes `config` as the configuration
    /// of its next rounds (`ColocatedNode::order_configuration`, MMP §4.2:
    /// the configuration comes from "an admin or external service"). The
    /// leader stores the order durably and moves to it now, as
    /// frankenpaxos's `ForceReconfiguration` does, so a leader that restarts
    /// in the middle of the move campaigns with it; a leader that refuses
    /// the move stores nothing. The controller keeps nothing on disk: it
    /// derives the order again from its view in each round, so it orders
    /// again while the rules still want a move, and a controller that
    /// restarts orders from the feedback alone. The driver first compares
    /// the three with the node: an order for another leadership is dropped,
    /// so a late order never moves a leadership that the view did not see.
    Configure {
        /// The leader that the view saw.
        leader: NodeId,
        /// Its ballot.
        ballot: Ballot,
        /// The ballot its configuration is bound to.
        since: Ballot,
        /// The new configuration.
        config: AcceptorConfig,
    },
    /// The node `node`, outside each configuration in force, retires at
    /// the effective floor `watermark`. The driver calls
    /// `ColocatedNode::check_retirement` on it. Once the node reports its
    /// retire mark checked, the rules give this order no more: the node's
    /// own `may_retire` then decides, at the node.
    Retire {
        /// The node.
        node: NodeId,
        /// The effective GC floor.
        watermark: Ballot,
    },
    /// The leader `leader` at `ballot` steps down
    /// (`ColocatedNode::step_down`), so that the next election opens a
    /// round above every ballot that a node outside the configuration
    /// holds (rule 2). The driver first compares the leader and the ballot
    /// with the node: an order for another leadership is dropped.
    StepDown {
        /// The leader that the view saw.
        leader: NodeId,
        /// Its ballot.
        ballot: Ballot,
        /// The highest registration above `ballot` that a matchmaker of the
        /// set in force keeps and that no node above `ballot` campaigns
        /// for. The node campaigns above it at once
        /// (`ColocatedNode::campaign_above`), so the next leadership is above
        /// it and its GC floor collects it.
        above: Option<Ballot>,
    },
    /// The controller runs a handover of the matchmaker set `set` toward
    /// `target` itself (the matchmaker rule, items 1 and 2): it is the one
    /// owner of the set (#1766 (matchmaker failure: one owner), rule 3), as
    /// the `Reconfigurer` role of frankenpaxos. `set` is the set in force,
    /// or a set that a handover stopped and did not finish; a `Stop` names
    /// no target, so each owner brings its own (rule 5). The size never
    /// changes. A controller that runs a handover already drops the order;
    /// two controllers that run one at a time run one decree, and choose
    /// one successor (`301b57d:specs/tla/handover/`).
    RunHandover {
        /// The set to stop, or that a stop froze.
        set: MatchmakerSet,
        /// The new members, sorted.
        target: Vec<MatchmakerId>,
    },
    /// The controller tells `to` that `set` was chosen (the matchmaker
    /// rule, item 3): a matchmaker gets the `Chosen` request of the core,
    /// a node learns the set (`ColocatedNode::learn_matchmakers`). `set` is
    /// a set that a fresh matchmaker reports active, and only a chosen set
    /// is ever active; a matchmaker or a node records it only when it fits
    /// what it holds.
    Publish {
        /// The set in force.
        set: MatchmakerSet,
        /// Who missed it.
        to: Learner,
    },
    /// **The owner's adoption** (rule 1b): with no leader, or while rule 2
    /// holds on [`HoldReason::LeadershipMoves`], the node `node`
    /// takes `config`, which a matchmaker of the set in force keeps
    /// registered at `at`, as the configuration of its next campaign, bound
    /// to `at` (`ColocatedNode::adopt_registered`). The matchmakers refuse
    /// the configuration of its next campaign: each one names a node that
    /// enough of them hold retired. `bound` is what bound that campaign in
    /// the view; a node that left the view (it heard a leader, it took
    /// another order or adoption) answers stale. An adoption is not an
    /// order: it points a node to a registration that the matchmakers keep,
    /// bound to its ballot, so a matchmaker whose GC floor passed `at`
    /// refuses it as released unless it keeps the same configuration.
    Adopt {
        /// The node whose campaign configuration is blocked.
        node: NodeId,
        /// What bound its next campaign in the view
        /// (`NodeFeedback::campaign_bound`).
        bound: Bound,
        /// The ballot of the registration.
        at: Ballot,
        /// The registered configuration.
        config: AcceptorConfig,
    },
    /// The controller tells the matchmaker `matchmaker`, which the caller wants out
    /// ([`Spares::matchmakers_leaving`]), that it may end (item M5): it serves neither
    /// `set` nor a later set, and every member of the set in force `set` serves `set`.
    /// No handover needs an older set again, because each member of `set` holds its
    /// bootstrap (MMP §5: the old matchmakers shut down once the new set is chosen). The
    /// matchmaker ends only when it is outside `set` and serves neither `set` nor a
    /// later set; else it drops the call.
    Release {
        /// The matchmaker that ends.
        matchmaker: MatchmakerId,
        /// The set in force, whole.
        set: MatchmakerSet,
    },
}

/// Who an [`Order::Publish`] goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Learner {
    /// A member of the set in force that reports an older set, or that is
    /// inactive and not stopped, or a member of the set before it that froze
    /// and knows no successor.
    Matchmaker(MatchmakerId),
    /// A node that believes an older set (`NodeFeedback::matchmakers`).
    Node(NodeId),
}

/// Why [`evaluate`] holds.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum HoldReason {
    /// Rule 1: no fresh feedback of a leader.
    NoLeader,
    /// Rule 2: a fresh proxy, a fresh member or a fresh node that could
    /// still campaign reports a ballot above the leader's.
    LeadershipMoves,
    /// Rule 3: the fresh, active matchmakers are not a majority of their
    /// set, or one reports a configuration in force above the leader's. A
    /// journal of plain Multi-Paxos has no matchmaker, so it always holds
    /// here: such a journal refuses every reconfiguration, and its
    /// controller has no order to give.
    Matchmakers {
        /// The set of the latest generation that a fresh, active matchmaker
        /// reports. When none is fresh, the latest one that a matchmaker ever
        /// reported, or `None`.
        set: Option<MatchmakerSet>,
        /// Its members that do not serve it with a fresh feedback, lowest
        /// first: a silent one, and one that answers and is not active, or lost
        /// its store. It is empty when `set` is `None`.
        missing: Vec<MatchmakerId>,
    },
    /// Rule 3: a set is in force, and one of its members reports a configuration
    /// above the one that the leader believes: the leader does not know the newest
    /// one yet.
    LeaderBehind {
        /// The set in force.
        set: MatchmakerSet,
    },
    /// Rule 4: the fresh members of the configuration are not a Phase-1
    /// quorum of it.
    Phase1Lost {
        /// The configuration of the leader.
        config: AcceptorConfig,
        /// Its members with no fresh feedback, in its order.
        missing: Vec<NodeId>,
    },
    /// Rule 8: the leadership is not settled (an election recovery or a
    /// repair probe is open). The core would start the reconfiguration, and
    /// its new ballot would recover the same slots again; the controller
    /// waits, so that an order does not throw away recovery work.
    Unsettled,
    /// Rule 9: a configuration other than the leader's is still in force:
    /// the GC floor is not effective, and a new configuration would add a
    /// third one to each Phase 1.
    GcNotEffective {
        /// The older configurations that the leader reports in force.
        prior: Vec<AcceptorConfig>,
        /// Their members with no fresh feedback, lowest first. It can be empty:
        /// the floor also needs work of the leader and of the matchmakers.
        missing: Vec<NodeId>,
    },
    /// Rule 10: no spare can replace the silent member `node`: none is
    /// fresh, outside the configuration and not retired, or the silent
    /// members before it take them all in the one move that replaces every
    /// silent member (rule 12). This hold counts the spares before rule 11:
    /// a spare that rule 11 refuses may be missing too.
    NoSpare {
        /// The silent member.
        node: NodeId,
    },
    /// Rule 11: no spare of rule 10 is in the pool of the leader and of each
    /// fresh member, with the leader and each member in its own pool, so a
    /// role could not address it or it would not vote. For the move that
    /// replaces every silent member (rule 12), also when no choice of spares
    /// has each one in the pool of the others.
    SpareNotAdmitted {
        /// The silent member.
        node: NodeId,
    },
    /// Rule 13: for no admitted spare, and for no choice of one admitted
    /// spare for each silent member, are the fresh nodes a Phase-1 quorum
    /// of the new configuration that holds a Phase-2 quorum of each of its
    /// columns: no new configuration would be live at once.
    NewConfigurationLost {
        /// The silent member.
        node: NodeId,
    },
    /// The matchmaker rule, item 2: no spare matchmaker outside the set in
    /// force answers, and
    /// every stuck member, `matchmaker` the lowest, is silent or lost its
    /// store, so nothing can replace it and a handover of the set to itself
    /// cannot give it the set. Until one does, a
    /// retirement check, which needs every member of the set, cannot end.
    NoSpareMatchmaker {
        /// The stuck member.
        matchmaker: MatchmakerId,
    },
}

impl HoldReason {
    /// The silent member that the hold names: rules 10 to 13 hold for one
    /// member; every other rule holds for the journal.
    #[must_use]
    pub fn node(&self) -> Option<NodeId> {
        match self {
            HoldReason::NoSpare { node }
            | HoldReason::SpareNotAdmitted { node }
            | HoldReason::NewConfigurationLost { node } => Some(*node),
            HoldReason::NoLeader
            | HoldReason::LeadershipMoves
            | HoldReason::Matchmakers { .. }
            | HoldReason::LeaderBehind { .. }
            | HoldReason::Phase1Lost { .. }
            | HoldReason::Unsettled
            | HoldReason::GcNotEffective { .. }
            | HoldReason::NoSpareMatchmaker { .. } => None,
        }
    }
}
