//! The [`Kind`] of a [`Decision`]: its stable name, for a metric, a report or a
//! person. The names of the members stay in the decision
//! ([`Decision::nodes`], [`Decision::matchmakers`]).

use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;

use super::{Decision, HoldReason, Learner, Order};

/// Writes [`Kind`], its list and its names from one table.
macro_rules! kinds {
    ($($(#[$doc:meta])* $kind:ident = $name:literal,)*) => {
        /// What a [`Decision`] is, with no detail.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[cfg_attr(
            feature = "serde",
            derive(serde::Serialize, serde::Deserialize),
            serde(rename_all = "snake_case")
        )]
        pub enum Kind {
            $($(#[$doc])* $kind,)*
        }

        impl Kind {
            /// Every kind.
            pub const ALL: &'static [Kind] = &[$(Kind::$kind,)*];

            /// Its name. It never changes: metrics, reports and the JSON of the
            /// tools show it.
            #[must_use]
            pub fn name(self) -> &'static str {
                match self {
                    $(Kind::$kind => $name,)*
                }
            }
        }
    };
}

kinds! {
    /// [`Decision::Steady`]
    Steady = "steady",
    /// [`Order::Configure`]
    Configure = "configure",
    /// [`Order::Retire`]
    Retire = "retire",
    /// [`Order::StepDown`]
    StepDown = "step_down",
    /// [`Order::RunHandover`]
    RunHandover = "run_handover",
    /// [`Order::Publish`]
    Publish = "publish",
    /// [`Order::Adopt`]
    Adopt = "adopt",
    /// [`Order::Release`]
    Release = "release",
    /// [`HoldReason::NoLeader`]
    NoLeader = "no_leader",
    /// [`HoldReason::LeadershipMoves`]
    LeadershipMoves = "leadership_moves",
    /// [`HoldReason::Matchmakers`]
    Matchmakers = "matchmakers",
    /// [`HoldReason::LeaderBehind`]
    LeaderBehind = "leader_behind",
    /// [`HoldReason::Phase1Lost`]
    Phase1Lost = "phase1_lost",
    /// [`HoldReason::Unsettled`]
    Unsettled = "unsettled",
    /// [`HoldReason::GcNotEffective`]
    GcNotEffective = "gc_not_effective",
    /// [`HoldReason::NoSpare`]
    NoSpare = "no_spare",
    /// [`HoldReason::SpareNotAdmitted`]
    SpareNotAdmitted = "spare_not_admitted",
    /// [`HoldReason::NewConfigurationLost`]
    NewConfigurationLost = "new_configuration_lost",
    /// [`HoldReason::NoSpareMatchmaker`]
    NoSpareMatchmaker = "no_spare_matchmaker",
}

impl Kind {
    /// The kind with this [`Kind::name`], or `None` when there is none.
    #[must_use]
    pub fn of_name(name: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|kind| kind.name() == name)
    }

    /// Whether the controller waits: the kind of a [`Decision::Hold`].
    #[must_use]
    pub fn waits(self) -> bool {
        match self {
            Kind::Steady
            | Kind::Configure
            | Kind::Retire
            | Kind::StepDown
            | Kind::RunHandover
            | Kind::Publish
            | Kind::Adopt
            | Kind::Release => false,
            Kind::NoLeader
            | Kind::LeadershipMoves
            | Kind::Matchmakers
            | Kind::LeaderBehind
            | Kind::Phase1Lost
            | Kind::Unsettled
            | Kind::GcNotEffective
            | Kind::NoSpare
            | Kind::SpareNotAdmitted
            | Kind::NewConfigurationLost
            | Kind::NoSpareMatchmaker => true,
        }
    }
}

impl HoldReason {
    /// Its kind.
    #[must_use]
    pub fn kind(&self) -> Kind {
        match self {
            HoldReason::NoLeader => Kind::NoLeader,
            HoldReason::LeadershipMoves => Kind::LeadershipMoves,
            HoldReason::Matchmakers { .. } => Kind::Matchmakers,
            HoldReason::LeaderBehind { .. } => Kind::LeaderBehind,
            HoldReason::Phase1Lost { .. } => Kind::Phase1Lost,
            HoldReason::Unsettled => Kind::Unsettled,
            HoldReason::GcNotEffective { .. } => Kind::GcNotEffective,
            HoldReason::NoSpare { .. } => Kind::NoSpare,
            HoldReason::SpareNotAdmitted { .. } => Kind::SpareNotAdmitted,
            HoldReason::NewConfigurationLost { .. } => Kind::NewConfigurationLost,
            HoldReason::NoSpareMatchmaker { .. } => Kind::NoSpareMatchmaker,
        }
    }
}

impl Decision {
    /// Its kind.
    #[must_use]
    pub fn kind(&self) -> Kind {
        match self {
            Decision::Steady => Kind::Steady,
            Decision::Order(Order::Configure { .. }) => Kind::Configure,
            Decision::Order(Order::Retire { .. }) => Kind::Retire,
            Decision::Order(Order::StepDown { .. }) => Kind::StepDown,
            Decision::Order(Order::RunHandover { .. }) => Kind::RunHandover,
            Decision::Order(Order::Publish { .. }) => Kind::Publish,
            Decision::Order(Order::Adopt { .. }) => Kind::Adopt,
            Decision::Order(Order::Release { .. }) => Kind::Release,
            Decision::Hold(reason) => reason.kind(),
        }
    }

    /// The nodes that it names: those that a hold waits for, or the one that
    /// gets the order.
    #[must_use]
    pub fn nodes(&self) -> Vec<NodeId> {
        match self {
            Decision::Order(
                Order::Configure { leader: node, .. }
                | Order::StepDown { leader: node, .. }
                | Order::Retire { node, .. }
                | Order::Adopt { node, .. }
                | Order::Publish {
                    to: Learner::Node(node),
                    ..
                },
            )
            | Decision::Hold(
                HoldReason::NoSpare { node }
                | HoldReason::SpareNotAdmitted { node }
                | HoldReason::NewConfigurationLost { node },
            ) => vec![*node],
            Decision::Hold(
                HoldReason::Phase1Lost { missing, .. } | HoldReason::GcNotEffective { missing, .. },
            ) => missing.clone(),
            Decision::Steady
            | Decision::Order(
                Order::RunHandover { .. } | Order::Publish { .. } | Order::Release { .. },
            )
            | Decision::Hold(
                HoldReason::NoLeader
                | HoldReason::LeadershipMoves
                | HoldReason::Matchmakers { .. }
                | HoldReason::LeaderBehind { .. }
                | HoldReason::Unsettled
                | HoldReason::NoSpareMatchmaker { .. },
            ) => Vec::new(),
        }
    }

    /// As [`Decision::nodes`], for the matchmakers. A handover names its new
    /// members.
    #[must_use]
    pub fn matchmakers(&self) -> Vec<MatchmakerId> {
        match self {
            Decision::Order(Order::RunHandover { target, .. }) => target.clone(),
            Decision::Order(
                Order::Publish {
                    to: Learner::Matchmaker(matchmaker),
                    ..
                }
                | Order::Release { matchmaker, .. },
            )
            | Decision::Hold(HoldReason::NoSpareMatchmaker { matchmaker }) => vec![*matchmaker],
            Decision::Hold(HoldReason::Matchmakers { missing, .. }) => missing.clone(),
            Decision::Steady | Decision::Order(_) | Decision::Hold(_) => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A name leads back to its kind, so no two kinds share one.
    #[test]
    fn each_kind_has_its_own_name() {
        for kind in Kind::ALL {
            assert_eq!(Kind::of_name(kind.name()), Some(*kind));
        }
        assert_eq!(Kind::of_name("another"), None);
    }
}
