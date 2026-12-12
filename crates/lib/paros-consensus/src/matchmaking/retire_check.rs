//! The [`RetireCheck`]: a node asks every matchmaker of the set to agree
//! that it may retire.
//!
//! A **retirement check** (#1002 (retire fence gaps), decided on
//! 2026-11-12): the node is outside the configuration in force and asks
//! whether a registration at or above the GC floor still names it.
//!
//! Each matchmaker that finds none records the node as retired, durably,
//! before it answers, and refuses every later registration naming it
//! ([`MatchRefusal::Retired`](crate::matchmaker::MatchRefusal::Retired)).
//! The node retires only once **every** matchmaker agreed. A quorum is not
//! enough: a slow campaign's registration may reach a matchmaker outside the
//! quorum that answered, after the answers, and every later matchmaker
//! quorum would then hold a configuration whose Phase 1 needs this node. The
//! TLA+ model of PR #1021 (retire fence) found that trace; with every
//! matchmaker agreeing, no matchmaker can take such a registration any more.
//! The cost: a retirement waits until every matchmaker of the set answers (a
//! lost matchmaker is first replaced by a handover). So the check's re-ask
//! also asks the rest of the matchmaker pool: once a handover replaced the
//! set, a matchmaker of the pool names the later set, the node learns it, and
//! the check ends with the old set (#1734 (retire check stalls on an inactive
//! matchmaker), `ColocatedNode::queue_check_requests`).
//!
//! A retirement is final: a removed node id is never booked again, so no
//! later reconfiguration names it (`specs/tla/retire-fence`,
//! `Rebook = FALSE`).

use std::collections::BTreeSet;

use crate::matchmaker::MatchRequest;
use crate::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use crate::types::Ballot;

/// The tally of a node that asks every matchmaker of one generation to
/// agree that it may retire at one GC floor, on the requests of one probe
/// tag.
///
/// Agreements never add up across matchmaker generations: a check that
/// meets a later generation restarts with no agreement
/// (`RetireCheck::agree`), so every matchmaker of one set agreed.
#[derive(Clone, Debug)]
pub struct RetireCheck {
    /// The GC floor the node retires on.
    watermark: Ballot,
    /// The tag of the probe the requests ride on.
    tag: Ballot,
    /// The matchmaker generation every agreement in `agreed` came from.
    generation: MatchmakerGeneration,
    /// The matchmakers that agreed.
    agreed: BTreeSet<MatchmakerId>,
}

impl RetireCheck {
    /// Open a retirement check on the probe tagged `tag`, for the floor
    /// `watermark`, under matchmaker generation `generation`.
    #[must_use]
    pub(crate) fn retire(tag: Ballot, watermark: Ballot, generation: MatchmakerGeneration) -> Self {
        Self {
            watermark,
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
        Self::retire(tag, self.watermark, self.generation)
    }

    /// The GC floor the check asks about.
    #[must_use]
    pub(crate) fn watermark(&self) -> Ballot {
        self.watermark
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
        request.retiring(self.watermark)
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
        let mut check = RetireCheck::retire(tag, Ballot::zero(), g(1));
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
        let mut check = RetireCheck::retire(tag, Ballot::zero(), g(0));
        assert!(check.agree(MatchmakerId(1), g(0)));
        assert!(!check.agree(MatchmakerId(1), g(0)));
        assert!(!check.all_agreed(&set(0, &[1, 2])));
    }

    #[test]
    fn a_retagged_check_keeps_its_question_and_drops_its_agreements() {
        let tag = |round| Ballot {
            round,
            node: crate::types::NodeId(1),
        };
        let watermark = tag(3);
        let mut check = RetireCheck::retire(tag(5), watermark, g(1));
        assert!(check.agree(MatchmakerId(1), g(1)));
        let fresh = check.retagged(tag(7));
        assert_eq!(fresh.tag(), tag(7));
        assert_eq!(fresh.watermark(), watermark);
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
        let retire = RetireCheck::retire(tag, Ballot::zero(), g(0)).ask(probe);
        assert_eq!(retire.purpose.retire_watermark(), Some(Ballot::zero()));
    }
}
