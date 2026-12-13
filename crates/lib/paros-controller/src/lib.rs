//! The **journal controller** of version 1 (#1564 (journal controller,
//! version 1), `docs/architecture/04-8-journal-controller.md` §4.8): a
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
//! `may_retire`, [`Order::Reconfigure`] is `ColocatedNode::reconfigure`,
//! [`Order::StepDown`] is `ColocatedNode::step_down`, and
//! [`Order::FinishHandover`] is the finish of a stopped matchmaker set that
//! a driver runs on a `Stopped` answer (`MatchmakerReconfigurer::start`),
//! [`Order::HandOver`] is the start of a matchmaker set handover
//! (`MatchmakerReconfigurer::start` at the leader), and [`Order::Republish`]
//! is the `Chosen` request that a driver sends to a matchmaker that missed
//! the publication of the set in force.
//!
//! Two controllers at the same time are safe; they only waste work
//! (`specs/tla/retire-fence/`, the `two_controllers` checks). The
//! controller sends nothing and persists nothing: a controller that
//! restarts has an empty view, and rule 1 holds until feedback arrives.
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
//! let policy = Policy { max_age: 4, silent_windows: 2, install_ticks: 8, matchmakers: 3 };
//! // A controller that starts knows nothing, so it holds.
//! let view = View::new();
//! assert_eq!(
//!     evaluate(&view, &Spares::default(), &policy),
//!     Decision::Hold(HoldReason::NoLeader)
//! );
//! ```

pub mod rules;
pub mod view;

pub use self::rules::evaluate;
pub use self::view::View;

use paros_consensus::membership::{AcceptorConfig, MatchmakerGeneration, MatchmakerId};
use paros_consensus::{Ballot, NodeId};

/// The thresholds of the rules: counts of the controller's inputs, never
/// of time, and the size of the matchmaker set that the caller chose.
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
    /// (rule 3b). A new member serves only once a `Chosen` reaches it, so
    /// this bound leaves rule 15 a few beats to send it the `Chosen` again:
    /// a member stuck too early costs one handover, never safety
    /// (`specs/tla/handover-heal/`, the control `eager`). Floor: at least
    /// [`Policy::max_age`], so a member is silent only once its feedback is
    /// not fresh.
    pub install_ticks: u64,
    /// The size of the matchmaker set that the operator chose last: the
    /// size of the set that its last handover named, or of the first set.
    /// A shrink (rules 3a and 3b, with no spare that answers) leaves the
    /// set smaller; rule 3b grows it back by one spare at a time, up to
    /// this size, once a spare answers (`Grow` of
    /// `specs/tla/handover-heal/`). A set at or above it never grows, so a
    /// smaller set that the operator chose stays as it is (`KeepsChoice`).
    /// The caller updates it when the operator hands the set over. At least
    /// one.
    pub matchmakers: usize,
}

/// What the caller offers to replace a member: the controller does not
/// choose machines.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Spares {
    /// The nodes that may replace a silent member of the configuration
    /// (rules 10 to 14), in the caller's order.
    pub nodes: Vec<NodeId>,
    /// The matchmakers that may replace a stuck member of the matchmaker
    /// set in force (rule 3b), in the caller's order. The rule takes the
    /// first one outside the set that answers. A matchmaker that left an
    /// earlier set may come back: a handover gives it the state of the set
    /// it joins whole, as it gives a fresh one.
    pub matchmakers: Vec<MatchmakerId>,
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

/// An order. The driver of the named node carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Order {
    /// The leader `leader`, at `ballot` and with its configuration bound to
    /// `since`, reconfigures to `config` (`ColocatedNode::reconfigure`). The
    /// driver first compares the three with the node: an order for another
    /// leadership is dropped.
    Reconfigure {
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
    },
    /// The node `node` finishes the handover that stopped the matchmaker
    /// set of `generation` toward `target` (rule 3a). A driver does the
    /// same, toward the kept target, when a matchmaker answers it `Stopped`
    /// with no successor; a steady leader sends no matchmaking request, so
    /// the controller asks, and a silent member of the kept target needs a
    /// new target, which only the controller names. The
    /// driver drops the order when the node believes another generation or
    /// runs a handover already.
    FinishHandover {
        /// The node that runs the finish: the leader that the view saw, or,
        /// with no leader, the fresh node with the highest ballot.
        node: NodeId,
        /// The generation of the stopped set.
        generation: MatchmakerGeneration,
        /// The target that the stop named, as the stopped matchmakers keep
        /// it, or that target with its silent members replaced.
        target: Vec<MatchmakerId>,
        /// The silent members of the kept target that `target` replaces;
        /// empty when `target` is the kept target.
        replaced: Vec<MatchmakerId>,
    },
    /// The leader `leader` tells the matchmaker `matchmaker` that the set
    /// of `generation` it believes was chosen (rule 15): the `Chosen`
    /// request that a driver sends to a matchmaker that answers it as
    /// inactive or as a member of an older set. The driver drops the order
    /// when the node believes another generation.
    Republish {
        /// The leader that the view saw.
        leader: NodeId,
        /// The generation of the set in force.
        generation: MatchmakerGeneration,
        /// The member of that set that does not serve it.
        matchmaker: MatchmakerId,
    },
    /// The leader `leader` hands the matchmaker set of `generation` over to
    /// `target` (rule 3b): the set with a spare matchmaker in place of a
    /// member that stays stuck. The driver drops the order when the node
    /// believes another generation or runs a handover already.
    HandOver {
        /// The leader that the view saw.
        leader: NodeId,
        /// The generation of the set in force.
        generation: MatchmakerGeneration,
        /// The new members, sorted.
        target: Vec<MatchmakerId>,
    },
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
    Matchmakers,
    /// Rule 4: the fresh members of the configuration are not a Phase-1
    /// quorum of it.
    Phase1Lost,
    /// Rule 8: the leadership is not settled (an election recovery or a
    /// repair probe is open). The core would start the reconfiguration, and
    /// its new ballot would recover the same slots again; the controller
    /// waits, so that an order does not throw away recovery work.
    Unsettled,
    /// Rule 9: a configuration other than the leader's is still in force:
    /// the GC floor is not effective, and a new configuration would add a
    /// third one to each Phase 1.
    GcNotEffective,
    /// Rule 10: no spare can replace the silent member `node`: none is
    /// fresh, outside the configuration and not retired.
    NoSpare {
        /// The silent member.
        node: NodeId,
    },
    /// Rule 11: no spare of rule 10 is in the pool of the leader, of each
    /// fresh member and of each fresh proxy leader, with the leader and each
    /// member in its own pool, so a role could not address it or it would
    /// not vote.
    SpareNotAdmitted {
        /// The silent member.
        node: NodeId,
    },
    /// Rule 13: for no admitted spare are the fresh nodes a Phase-1 quorum
    /// of the new configuration that holds a Phase-2 quorum of each of its
    /// columns: no new configuration would be live at once.
    NewConfigurationLost {
        /// The silent member.
        node: NodeId,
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
            | HoldReason::Matchmakers
            | HoldReason::Phase1Lost
            | HoldReason::Unsettled
            | HoldReason::GcNotEffective => None,
        }
    }
}
