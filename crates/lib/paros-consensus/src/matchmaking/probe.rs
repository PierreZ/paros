//! The [`MembershipProbe`]: a node asks the matchmakers whether it is in the configuration in force.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use crate::membership::{AcceptorConfig, MatchmakerId, MatchmakerSet};
use crate::types::Ballot;

/// A **membership probe** (#173): the tally of a node that asks the
/// matchmakers which acceptor configuration is in force, without
/// campaigning and without registering anything.
///
/// Who probes: a node on a matchmaker deployment that stores no
/// configuration and whose belief is only the bootstrap default (it has
/// heard nothing since it booted, `WriteOp::StoredConfig`), at its first
/// election timeout, before it campaigns; and a node whose stored
/// configuration no matchmaker quorum can take (#1692). A node with a stored
/// configuration campaigns with it, a member or not (#1777 (campaign with
/// the stored configuration)). The wedges below came from acting on a belief
/// unasked, when a node outside its belief never campaigned:
///
/// - **Outside it**, a node never campaigns (leadership belongs inside the
///   acceptor set), so it could never learn that a reconfiguration moved it
///   *in*: a rotation whose every new member rebooted is a cluster where
///   every member believes itself outside, every non-member knows better
///   but does not lead, and nobody ever registers anything.
/// - **Inside it**, a node campaigned and *registered* the default before
///   `StaleConfiguration` corrected it — a record every later `H_b` then
///   covered (below). A Phase 1 that needed all five nodes of a five-node
///   bootstrap, one member retired and the rest of the successor rebooted,
///   asked every later campaign for a promise nobody could give.
/// - **Outside a heard belief** (#270), a node once never asked again: a
///   reconfiguration that reached one matchmaker of three raised that
///   matchmaker's effective scalar alone, so the old members' probes
///   adopted it and left them outside, the new members' probes missed it
///   and left them outside the bootstrap, and nobody campaigned. So a node
///   outside its heard belief re-probes on its election clock, and a probe
///   adopts only a strictly newer configuration: a quorum that misses the
///   one holder never moves a belief backwards. The sweep went red on
///   "cluster converged after chaos" without the re-probe and green with it.
/// - **Still outside after the re-probe** (#278), two ways. A node that
///   promised an ordinary campaign learned its `C_b` bound to the
///   campaign's ballot, and "strictly newer" compared the reconfiguration
///   fact naming it against that ballot, so an older fact never won; and
///   with fixed per-pair latencies the one holder of a minority-registered
///   rotation answered after the quorum on every re-probe, and the answer
///   was dropped. So a probe compares a reconfiguration against what this
///   node knows to be in force, never a campaign it only promised: the fact
///   its belief matches (kept while the wire confirms the same
///   configuration) or a leadership it knows won, whichever is higher; and
///   a probe that closed with its node outside still folds its late
///   answers. Two hunt seeds went red on "every node
///   converges to the cluster's chosen prefix" without both and green with
///   them.
///
/// Why a quorum of effective configurations suffices: a reconfiguration is
/// honored once its registration landed at a matchmaker quorum, which raised
/// the durable effective scalar at every matchmaker of that quorum; any
/// quorum of answers intersects it, so the maximum effective configuration
/// they report is at least that one. A reconfiguration registered at a
/// minority may be missed, exactly as a campaign may miss it, or adopted
/// from its one holder; a later wire message, campaign or re-probe corrects
/// the belief then.
///
/// Why a probe and not a campaign: a campaign registers its belief, and a
/// registered belief is a configuration every later campaign's `H_b` must
/// cover with a Phase-1 quorum until GC collects it. A rebooted node's
/// belief is the bootstrap, whose members the floor may have long since
/// released and the operator retired; registering it would ask every later
/// leader for promises nobody can give. A probe leaves no record, so a node
/// only ever registers a belief it heard — on a cluster that never
/// reconfigured, the probe's empty answer is what it heard. The cost is one
/// matchmaker round trip before an incarnation's first campaign.
#[derive(Clone, Debug)]
pub struct MembershipProbe {
    /// The ballot naming this probe's requests and answers. Never promised,
    /// never registered: only a tag the wiring keeps campaigns above.
    ballot: Ballot,
    /// The configuration the prober believed when it opened.
    believed: AcceptorConfig,
    /// Matchmakers whose answer has been folded.
    answered: BTreeSet<MatchmakerId>,
    /// Matchmakers that refused the probe without naming a later set: a
    /// refusal is no answer (MMP §3.2, as for a campaign, #1677 (wait for
    /// f + 1 `MatchB`)).
    refused: BTreeSet<MatchmakerId>,
    /// The highest-ballot effective configuration any answer reported.
    effective: Option<(Ballot, AcceptorConfig)>,
    /// The highest registration of either kind the answers named.
    latest: Option<(Ballot, AcceptorConfig)>,
    /// Every effective configuration and every highest registration the
    /// answers named, so that a close can skip one that a later answer of
    /// the same probe showed no matchmaker quorum takes
    /// ([`MembershipProbe::highest_open`]).
    named: Vec<Named>,
}

/// One configuration an answer named, as the effective one or as the
/// highest registration.
#[derive(Clone, Debug)]
struct Named {
    effective: bool,
    ballot: Ballot,
    config: AcceptorConfig,
}

impl MembershipProbe {
    /// Open a probe tagged `ballot`, from a node that believes `believed`.
    #[must_use]
    pub(crate) fn new(ballot: Ballot, believed: AcceptorConfig) -> Self {
        Self {
            ballot,
            believed,
            answered: BTreeSet::new(),
            refused: BTreeSet::new(),
            effective: None,
            latest: None,
            named: Vec::new(),
        }
    }

    /// The tag of this probe's requests.
    #[must_use]
    pub(crate) fn ballot(&self) -> Ballot {
        self.ballot
    }

    /// The configuration the prober believed when it opened.
    #[must_use]
    pub(crate) fn believed(&self) -> &AcceptorConfig {
        &self.believed
    }

    /// Fold one matchmaker's answer. Returns whether it counted: a second
    /// answer from the same matchmaker is ignored whole (wire input).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn fold(
        &mut self,
        matchmaker: MatchmakerId,
        effective: Option<(Ballot, AcceptorConfig)>,
        latest: Option<(Ballot, AcceptorConfig)>,
    ) -> bool {
        if self.refused.contains(&matchmaker) || !self.answered.insert(matchmaker) {
            return false;
        }
        let held = self.effective.as_ref().map(|(b, _)| *b);
        for (is_effective, answer) in [(true, &effective), (false, &latest)] {
            if let Some((ballot, config)) = answer {
                self.named.push(Named {
                    effective: is_effective,
                    ballot: *ballot,
                    config: config.clone(),
                });
            }
        }
        if let Some((ballot, config)) = effective {
            crate::matchmaker::raise_effective(&mut self.effective, ballot, &config);
        }
        // A higher registration replaces the held one. At the same ballot
        // the held one stays: an `Ordering`, not `>`, so that no `>=` edit
        // of this guard is a mutant that changes nothing.
        if let Some((ballot, config)) = latest {
            match self.latest.as_ref().map(|(held, _)| ballot.cmp(held)) {
                None | Some(Ordering::Greater) => self.latest = Some((ballot, config)),
                Some(Ordering::Equal | Ordering::Less) => {}
            }
        }
        assert!(
            self.effective.as_ref().map(|(b, _)| *b) >= held,
            "the probed effective configuration only moves forward"
        );
        true
    }

    /// Whether a matchmaker quorum has answered — asked at the membership
    /// boundary, never as a count.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn quorum_held(&self, matchmakers: &MatchmakerSet) -> bool {
        let held = matchmakers.has_quorum(&self.answered);
        if held {
            assert!(!self.answered.is_empty(), "an answered quorum is someone");
        }
        held
    }

    /// Record that `matchmaker` refused the probe. A matchmaker that
    /// already answered cannot also refuse it; such a reply is ignored.
    pub(crate) fn refuse(&mut self, matchmaker: MatchmakerId) {
        if self.answered.contains(&matchmaker) {
            return;
        }
        self.refused.insert(matchmaker);
        assert!(
            self.answered.is_disjoint(&self.refused),
            "a matchmaker answers or refuses, never both"
        );
    }

    /// Whether the matchmakers that did not refuse can still make a quorum
    /// of `matchmakers`. While they can, a refusal is only a missing
    /// answer, and the probe waits.
    #[must_use]
    pub(crate) fn quorum_reachable(&self, matchmakers: &MatchmakerSet) -> bool {
        let open: BTreeSet<MatchmakerId> = matchmakers
            .members()
            .iter()
            .copied()
            .filter(|m| !self.refused.contains(m))
            .collect();
        matchmakers.has_quorum(&open)
    }

    /// How many distinct matchmakers have answered: the count a closed
    /// probe reports, so an observer can judge the quorum on its own.
    #[must_use]
    pub(crate) fn answered_by(&self) -> usize {
        self.answered.len()
    }

    /// The matchmakers that have not answered — whom a re-send addresses.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn unanswered(&self, matchmakers: &MatchmakerSet) -> Vec<MatchmakerId> {
        let unanswered: Vec<MatchmakerId> = matchmakers.unanswered(&self.answered).collect();
        assert!(
            unanswered.iter().all(|m| !self.answered.contains(m)),
            "an answered matchmaker is never re-asked"
        );
        unanswered
    }

    /// The highest effective configuration (`effective` true) or the highest
    /// registration (false) that the answers named, among those `open`
    /// keeps: a close skips a configuration that no matchmaker quorum takes,
    /// by what all the answers taught, and falls to the next one an answer
    /// named, never to nothing (#1692 (no leader after a check of a named
    /// node)). With an `open` that keeps all, it is
    /// [`MembershipProbe::effective`] or [`MembershipProbe::latest`].
    #[must_use]
    pub(crate) fn highest_open(
        &self,
        effective: bool,
        open: impl Fn(&AcceptorConfig) -> bool,
    ) -> Option<(Ballot, AcceptorConfig)> {
        self.named
            .iter()
            .filter(|named| named.effective == effective && open(&named.config))
            .max_by_key(|named| named.ballot)
            .map(|named| (named.ballot, named.config.clone()))
    }

    /// The highest-ballot effective configuration the answers named, `None`
    /// when none named one (the bootstrap is then the only configuration
    /// ever in force, as far as a quorum knows).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn effective(&self) -> Option<&(Ballot, AcceptorConfig)> {
        // Only an answer names an effective configuration.
        if self.effective.is_some() {
            assert!(
                !self.answered.is_empty(),
                "a probed configuration was reported"
            );
        }
        self.effective.as_ref()
    }

    /// The highest registration of either kind the answers named.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn latest(&self) -> Option<&(Ballot, AcceptorConfig)> {
        self.latest.as_ref()
    }
}
