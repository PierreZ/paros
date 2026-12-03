//! The [`AgreementCheck`]: a node asks every matchmaker of the set to agree
//! to one thing about it, that it may retire ([`CheckPurpose::Retire`]) or
//! that it is back ([`CheckPurpose::Rejoin`]).

use std::collections::BTreeSet;

use crate::matchmaker::MatchRequest;
use crate::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use crate::types::Ballot;

/// What an [`AgreementCheck`] asks every matchmaker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckPurpose {
    /// A **retirement check** (#1002 (retire fence gaps), decided on
    /// 2026-11-12): the node is outside the configuration in force and asks
    /// whether a registration at or above the GC floor `watermark` still
    /// names it.
    ///
    /// Each matchmaker that finds none records the node as retired, durably,
    /// before it answers, and refuses every later registration naming it
    /// ([`MatchRefusal::Retired`](crate::matchmaker::MatchRefusal::Retired)).
    /// The node retires only once **every** matchmaker agreed. A quorum is
    /// not enough: a slow campaign's registration may reach a matchmaker
    /// outside the quorum that answered, after the answers, and every later
    /// matchmaker quorum would then hold a configuration whose Phase 1 needs
    /// this node. The TLA+ model of PR #1021 (retire fence) found that
    /// trace; with every matchmaker agreeing, no matchmaker can take such a
    /// registration any more. The cost: a retirement waits until every
    /// matchmaker of the set answers (a lost matchmaker is first replaced by
    /// a handover).
    Retire {
        /// The GC floor the node retires on.
        watermark: Ballot,
    },
    /// A **rejoin** (#1037 (rejoin)): the node comes back to the journal
    /// with its store after it retired, a later booking having started the
    /// journal on it again. It asks every matchmaker of the set to drop its
    /// retirement record of every earlier incarnation
    /// ([`MatchPurpose::Rejoin`](crate::matchmaker::MatchPurpose::Rejoin)),
    /// so a reconfiguration that names the node registers again. Until every
    /// matchmaker answered, the node asks again.
    Rejoin,
}

/// The tally of a node that asks every matchmaker of one generation to
/// agree to its [`CheckPurpose`], on the requests of one probe tag.
///
/// Agreements never add up across matchmaker generations: a check that
/// meets a later generation restarts with no agreement
/// (`AgreementCheck::agree`), so every matchmaker of one set agreed.
#[derive(Clone, Debug)]
pub struct AgreementCheck {
    /// What the check asks.
    purpose: CheckPurpose,
    /// The node's incarnation the check asks for.
    incarnation: u64,
    /// The tag of the probe the requests ride on; zero until a probe
    /// carries a rejoin that a boot opened.
    tag: Ballot,
    /// The matchmaker generation every agreement in `agreed` came from.
    generation: MatchmakerGeneration,
    /// The matchmakers that agreed.
    agreed: BTreeSet<MatchmakerId>,
}

impl AgreementCheck {
    /// Open a retirement check on the probe tagged `tag`, for the floor
    /// `watermark`, in the node's incarnation `incarnation`, under
    /// matchmaker generation `generation`.
    #[must_use]
    pub(crate) fn retire(
        tag: Ballot,
        watermark: Ballot,
        incarnation: u64,
        generation: MatchmakerGeneration,
    ) -> Self {
        Self::open(
            CheckPurpose::Retire { watermark },
            incarnation,
            tag,
            generation,
        )
    }

    /// Open a rejoin on the probe tagged `tag`, at `incarnation`, under
    /// matchmaker generation `generation`.
    ///
    /// # Panics
    ///
    /// If `incarnation` is zero: a rejoin follows a retirement.
    #[must_use]
    pub(crate) fn rejoin(tag: Ballot, incarnation: u64, generation: MatchmakerGeneration) -> Self {
        assert!(incarnation > 0, "a rejoin follows a retirement");
        Self::open(CheckPurpose::Rejoin, incarnation, tag, generation)
    }

    fn open(
        purpose: CheckPurpose,
        incarnation: u64,
        tag: Ballot,
        generation: MatchmakerGeneration,
    ) -> Self {
        Self {
            purpose,
            incarnation,
            tag,
            generation,
            agreed: BTreeSet::new(),
        }
    }

    /// The same check on the probe tagged `tag`, with no agreement yet: a
    /// fresh probe carries it, and the matchmakers that agreed on the old
    /// tag agree again.
    #[must_use]
    pub(crate) fn retagged(&self, tag: Ballot) -> Self {
        Self::open(self.purpose, self.incarnation, tag, self.generation)
    }

    /// What the check asks.
    #[must_use]
    pub(crate) fn purpose(&self) -> CheckPurpose {
        self.purpose
    }

    /// The GC floor of a retirement check; `None` for a rejoin.
    #[must_use]
    pub(crate) fn watermark(&self) -> Option<Ballot> {
        match self.purpose {
            CheckPurpose::Retire { watermark } => Some(watermark),
            CheckPurpose::Rejoin => None,
        }
    }

    /// Whether the check is a rejoin.
    #[must_use]
    pub(crate) fn is_rejoin(&self) -> bool {
        self.purpose == CheckPurpose::Rejoin
    }

    /// The node's incarnation the check asks for.
    #[must_use]
    pub(crate) fn incarnation(&self) -> u64 {
        self.incarnation
    }

    /// The tag of the probe the check rides on.
    #[must_use]
    pub(crate) fn tag(&self) -> Ballot {
        self.tag
    }

    /// The matchmaker generation the agreements came from.
    #[must_use]
    pub fn generation(&self) -> MatchmakerGeneration {
        self.generation
    }

    /// `request`, a probe's request, turned into this check's question.
    #[must_use]
    pub(crate) fn ask(&self, request: MatchRequest) -> MatchRequest {
        match self.purpose {
            CheckPurpose::Retire { watermark } => request.retiring(watermark, self.incarnation),
            CheckPurpose::Rejoin => request.rejoining(self.incarnation),
        }
    }

    /// Fold `matchmaker`'s agreement, given under matchmaker generation
    /// `generation`. Returns whether it counted: a second one from the same
    /// matchmaker is ignored (wire input). An agreement from a later
    /// generation restarts the check: the earlier generation's agreements
    /// are dropped. One from an earlier generation is ignored.
    pub(crate) fn agree(
        &mut self,
        matchmaker: MatchmakerId,
        generation: MatchmakerGeneration,
    ) -> bool {
        if generation < self.generation {
            return false;
        }
        if generation > self.generation {
            self.generation = generation;
            self.agreed.clear();
        }
        self.agreed.insert(matchmaker)
    }

    /// Whether every matchmaker of `matchmakers` agreed — asked at the
    /// membership boundary, never as a count.
    ///
    /// # Panics
    ///
    /// If the membership answers "all agreed" and still lists a matchmaker
    /// to ask (a programmer error).
    #[must_use]
    pub(crate) fn all_agreed(&self, matchmakers: &MatchmakerSet) -> bool {
        let all = matchmakers.has_all(&self.agreed);
        // The negative space: all agreed exactly when no one is left to ask.
        assert_eq!(
            all,
            matchmakers.unanswered(&self.agreed).next().is_none(),
            "all agreed exactly when no matchmaker is left to ask"
        );
        all
    }

    /// The matchmakers of `matchmakers` that have not agreed yet: whom a
    /// re-ask addresses.
    #[must_use]
    pub(crate) fn unanswered(&self, matchmakers: &MatchmakerSet) -> Vec<MatchmakerId> {
        matchmakers.unanswered(&self.agreed).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(generation: u64, ids: &[u64]) -> MatchmakerSet {
        MatchmakerSet::new(
            g(generation),
            ids.iter().map(|&i| MatchmakerId(i)).collect(),
        )
    }

    fn g(generation: u64) -> MatchmakerGeneration {
        MatchmakerGeneration(generation)
    }

    #[test]
    fn agreements_do_not_add_up_across_generations() {
        let tag = Ballot {
            round: 4,
            node: crate::types::NodeId(1),
        };
        let mut check = AgreementCheck::retire(tag, Ballot::zero(), 0, g(1));
        assert!(check.agree(MatchmakerId(1), g(1)));
        assert!(check.agree(MatchmakerId(2), g(1)));
        // Generation 2 keeps matchmakers 1 and 2 and adds 3. Matchmaker 3
        // agrees under it: the check restarts, so 1 and 2 must agree again.
        assert!(check.agree(MatchmakerId(3), g(2)));
        assert_eq!(check.generation(), g(2));
        assert!(!check.all_agreed(&set(2, &[1, 2, 3])));
        assert_eq!(
            check.unanswered(&set(2, &[1, 2, 3])),
            vec![MatchmakerId(1), MatchmakerId(2)]
        );
        // A late agreement from generation 1 is ignored.
        assert!(!check.agree(MatchmakerId(1), g(1)));
        assert!(!check.all_agreed(&set(2, &[1, 2, 3])));
        assert!(check.agree(MatchmakerId(1), g(2)));
        assert!(check.agree(MatchmakerId(2), g(2)));
        assert!(check.all_agreed(&set(2, &[1, 2, 3])));
    }

    #[test]
    fn a_repeated_agreement_counts_once() {
        let tag = Ballot {
            round: 1,
            node: crate::types::NodeId(1),
        };
        let mut check = AgreementCheck::retire(tag, Ballot::zero(), 0, g(0));
        assert!(check.agree(MatchmakerId(1), g(0)));
        assert!(!check.agree(MatchmakerId(1), g(0)));
        assert!(!check.all_agreed(&set(0, &[1, 2])));
    }

    #[test]
    fn a_rejoin_tallies_every_matchmaker_of_its_generation() {
        let tag = Ballot {
            round: 2,
            node: crate::types::NodeId(1),
        };
        let mut rejoin = AgreementCheck::rejoin(tag, 3, g(4));
        assert!(rejoin.is_rejoin());
        assert_eq!(rejoin.watermark(), None);
        assert_eq!(rejoin.generation(), g(4));
        assert_eq!(rejoin.incarnation(), 3);
        assert_eq!(rejoin.tag(), tag);
        let matchmakers = set(4, &[1, 2]);
        assert!(!rejoin.all_agreed(&matchmakers));
        assert!(rejoin.agree(MatchmakerId(1), g(4)));
        assert!(!rejoin.all_agreed(&matchmakers), "one answer of two");
        assert_eq!(rejoin.unanswered(&matchmakers), vec![MatchmakerId(2)]);
        assert!(rejoin.agree(MatchmakerId(2), g(4)));
        assert!(rejoin.all_agreed(&matchmakers));
    }

    #[test]
    fn a_retagged_check_keeps_its_question_and_drops_its_agreements() {
        let tag = |round| Ballot {
            round,
            node: crate::types::NodeId(1),
        };
        let watermark = tag(3);
        let mut check = AgreementCheck::retire(tag(5), watermark, 2, g(1));
        assert!(check.agree(MatchmakerId(1), g(1)));
        let fresh = check.retagged(tag(7));
        assert_eq!(fresh.tag(), tag(7));
        assert_eq!(fresh.purpose(), CheckPurpose::Retire { watermark });
        assert_eq!(fresh.incarnation(), 2);
        assert_eq!(fresh.generation(), g(1));
        assert_eq!(fresh.unanswered(&set(1, &[1, 2])).len(), 2);
    }

    #[test]
    fn a_check_asks_its_own_question() {
        let tag = Ballot {
            round: 9,
            node: crate::types::NodeId(1),
        };
        let probe = MatchRequest::probe(
            crate::types::NodeId(1),
            tag,
            crate::membership::AcceptorConfig::new(
                vec![crate::types::NodeId(1)],
                crate::membership::QuorumSystem::Majority,
            ),
            g(0),
        );
        let retire = AgreementCheck::retire(tag, Ballot::zero(), 1, g(0)).ask(probe.clone());
        assert_eq!(retire.purpose.retire_watermark(), Some(Ballot::zero()));
        let rejoin = AgreementCheck::rejoin(tag, 2, g(0)).ask(probe);
        assert_eq!(
            rejoin.purpose,
            crate::matchmaker::MatchPurpose::Rejoin { incarnation: 2 }
        );
    }
}
