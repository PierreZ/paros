//! Why a membership was refused: the result of the fallible constructors
//! ([`AcceptorConfig::try_new`], [`AcceptorConfig::try_with_counts`],
//! [`AcceptorConfig::try_with_failures`],
//! [`MatchmakerSet::try_new`]).
//!
//! A configuration can come from a peer's message or from an operator. Both
//! are inputs that a correct caller can get wrong, so the core answers them
//! with a result and never panics on them (decision 30 of the rework). The
//! panicking constructors stay for the values that a program builds itself.

use core::fmt;

#[cfg(doc)]
use super::{AcceptorConfig, MatchmakerSet};

/// Why a membership cannot be built. The text of each variant is the text
/// of the panic of the matching panicking constructor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShapeError {
    /// The membership names no member: no quorum can form.
    NoMember,
    /// The quorum system does not admit the membership: a grid that does not
    /// tile it, or a grid with fewer than two rows or two columns.
    QuorumNotAdmitted,
    /// A proxy or replica count is above [`super::MAX_ROLE_COUNT`].
    RoleCountOverCap,
    /// A proxy or replica count is one: one proxy leader or one replica
    /// survives no failure (Compartmentalized Paxos §3.1, §2.3: at least
    /// `f + 1` of each).
    RoleCountOfOne,
    /// A proxy or replica tier has `f` members or fewer: it does not
    /// survive `f` failures (Compartmentalized Paxos §3.1, §2.3).
    RoleCountBelowFailures,
    /// The quorum system does not survive `f` failures: a grid needs
    /// `rows, cols >= f + 1` (§3.2), a majority `2f + 1` members.
    FailuresNotTolerated,
    /// A configuration names endpoints, but not exactly one for each member.
    EndpointsNotOnePerMember,
}

impl ShapeError {
    /// The rule that the refused membership breaks, as one sentence.
    #[must_use]
    pub(crate) const fn rule(self) -> &'static str {
        match self {
            Self::NoMember => "a membership names at least one member",
            Self::QuorumNotAdmitted => "an acceptor configuration admits its quorum system",
            Self::RoleCountOverCap => "a configuration's role counts are at most the cap",
            Self::RoleCountOfOne => "a configuration deploys no role alone: zero, or two or more",
            Self::RoleCountBelowFailures => {
                "a proxy or replica tier has zero or f + 1 members or more"
            }
            Self::FailuresNotTolerated => "an acceptor configuration survives its f failures",
            Self::EndpointsNotOnePerMember => {
                "a configuration names one endpoint for each member, or none"
            }
        }
    }
}

impl fmt::Display for ShapeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.rule())
    }
}

impl core::error::Error for ShapeError {}

#[cfg(test)]
mod tests {
    use super::ShapeError;

    /// Each refusal names a distinct rule, so a log line tells them apart.
    #[test]
    fn each_refusal_names_its_own_rule() {
        let all = [
            ShapeError::NoMember,
            ShapeError::QuorumNotAdmitted,
            ShapeError::RoleCountOverCap,
            ShapeError::RoleCountOfOne,
            ShapeError::RoleCountBelowFailures,
            ShapeError::FailuresNotTolerated,
            ShapeError::EndpointsNotOnePerMember,
        ];
        for (i, a) in all.iter().enumerate() {
            assert_eq!(a.to_string(), a.rule());
            assert_ne!(a.rule(), "");
            for b in &all[i + 1..] {
                assert_ne!(a.rule(), b.rule());
            }
        }
    }
}
