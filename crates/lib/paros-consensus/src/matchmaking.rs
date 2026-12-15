//! The **matchmaking phase**: what a candidate learns from the matchmakers
//! before it may send a single `Prepare` (Matchmaker Paxos §3.1–§3.2).
//!
//! The role holds one ballot's registration tally: which matchmakers have
//! answered completely, the union of the histories they returned, the
//! maximum GC watermark they reported, and the effective configuration
//! they hold. It decides three things and nothing else:
//!
//! - **the phase is complete** when a matchmaker quorum has answered
//!   (`Matchmaking::quorum_held` — asked at the membership boundary,
//!   never as a count);
//! - **`H_b`**, the prior configurations Phase 1 must obtain a quorum of
//!   *each* of (`Matchmaking::prior`): every distinct configuration
//!   registered at or above the maximum watermark, in ballot order. The
//!   union is filtered once, at closure, by the *maximum* watermark (§3.2)
//!   — never per reply, never by the minimum;
//! - whether an ordinary campaign's **belief is stale**
//!   (`Matchmaking::stale_belief`): the histories name a reconfiguration
//!   to a configuration other than the one registered, so the campaign
//!   must be abandoned and the effective configuration adopted.
//!
//! Why a quorum suffices: every earlier ballot registered with a matchmaker
//! quorum before it sent its own `Prepare` (the node's invariant 1), and any
//! two matchmaker quorums intersect, so at least one answerer holds its
//! record. Under-reporting is impossible; over-reporting (a configuration
//! that never got anywhere) only costs Phase 1 a few extra promises.
//!
//! What it deliberately does *not* know: the node's role, the wire (it
//! builds no request and reads no reply — the caller decodes a
//! [`MatchReply`] into a [`RegisteredPage`] or a refusal), the matchmaker
//! set it is asked over (handed in as data to every quorum question), and
//! what to do about a stale belief or a refusal. That is the wiring's
//! ([`crate::ColocatedNode::step_matchmaker`]), exactly as
//! [`crate::proposer::Proposer`] tallies promises and the node turns the
//! outcome into a leadership. Paging follows the log's own `Promise` paging:
//! a matchmaker mid-answer is re-asked from the cursor its last page named,
//! and only a complete answer counts toward the quorum.
//!
//! # The effective configuration is a registration fact, not a chosen value
//!
//! A configuration becomes authoritative the moment a leader's
//! *reconfiguration* registration ([`RegistrationKind::Reconfiguration`])
//! has landed at a matchmaker quorum — before, and independently of, any
//! Phase 1 or Phase 2 under the new acceptor set. From then on quorum
//! intersection puts that record in every later campaign's histories, and
//! the effective configuration every ordinary campaign must register is the
//! **highest-ballot reconfiguration registration** those histories name.
//! Beliefs never count: the ledger also records every candidate's belief,
//! and "adopt the newest registration" made two candidates re-adopt each
//! other's abandoned beliefs and flip-flop forever. GC collects the flagged
//! *record* like any other, so every matchmaker also reports the effective
//! configuration as a durable scalar beside its history
//! (`crate::matchmaker::MatchmakerHardState::effective`) and the fold takes the
//! maximum of the two.
//!
//! # The membership probe
//!
//! [`MembershipProbe`] is the phase's registration-free sibling (#173): the
//! tally of a node that is *not* campaigning — one whose belief is only the
//! bootstrap default and who stores no configuration, or whose stored
//! configuration no matchmaker quorum can take (#1692) — and
//! asks a matchmaker quorum for nothing but
//! the effective configuration. It shares the phase's intersection argument
//! and none of its registrations.

pub mod probe;
pub use probe::MembershipProbe;
pub mod retire_check;
pub use retire_check::RetireCheck;

use std::collections::{BTreeMap, BTreeSet};

use crate::contract::limits::REGISTRY_PAGE;
use crate::matchmaker::{Bound, MatchOutcome, MatchRefusal, MatchReply, Registration};
use crate::membership::{AcceptorConfig, MatchmakerId, MatchmakerSet};
use crate::types::{Ballot, NodeId};

use crate::matchmaker::RegistrationKind;

/// One `MatchB` page as the phase folds it: the `Registered` half of a
/// [`MatchOutcome`], decoded ([`RegisteredPage::from_outcome`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisteredPage {
    /// Where this page starts (echoed by the matchmaker).
    pub from_ballot: Ballot,
    /// `ballot -> registration` for the page's window, in ballot order.
    pub history: BTreeMap<Ballot, Registration>,
    /// Where the next page starts, when this one was cut short.
    pub next_from_ballot: Option<Ballot>,
    /// The matchmaker's watermark when the page was computed.
    pub gc_watermark: Ballot,
    /// The effective configuration the matchmaker durably holds.
    pub effective: Option<(Ballot, AcceptorConfig)>,
}

impl RegisteredPage {
    /// Decode one matchmaker's answer to a registration: the page it
    /// registered, or its refusal. `None` for a probe's answer
    /// ([`MatchOutcome::Probed`]), which no registration folds.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn from_outcome(outcome: MatchOutcome) -> Option<Result<Self, MatchRefusal>> {
        let probed = matches!(outcome, MatchOutcome::Probed { .. });
        let decoded = Self::decode(outcome);
        // Negative space: only a probe's answer decodes to nothing.
        assert!(
            decoded.is_none() == probed,
            "only a probe's answer is not a page"
        );
        decoded
    }

    /// [`Self::from_outcome`] before its postcondition.
    fn decode(outcome: MatchOutcome) -> Option<Result<Self, MatchRefusal>> {
        match outcome {
            MatchOutcome::Registered {
                from_ballot,
                history,
                next_from_ballot,
                gc_watermark,
                effective,
            } => Some(Ok(Self {
                from_ballot,
                history,
                next_from_ballot,
                gc_watermark,
                effective,
            })),
            MatchOutcome::Refused(refusal) => Some(Err(refusal)),
            MatchOutcome::Probed { .. } => None,
        }
    }

    /// Decode a whole reply: the answering matchmaker, and its page or
    /// refusal (`None` for a probe's answer). The caller checks the reply's
    /// addressee, ballot and generation first — those are its guards, not
    /// the phase's.
    #[must_use]
    pub fn from_reply(reply: MatchReply) -> (MatchmakerId, Option<Result<Self, MatchRefusal>>) {
        (reply.matchmaker, Self::from_outcome(reply.outcome))
    }
}

/// What one page did to the phase — the twin of the log's
/// [`PromiseFold`](crate::proposer::PromiseFold).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MatchFold {
    /// Not merged: a matchmaker already counted, or a page whose cursor or
    /// shape is not what that matchmaker owed next.
    Ignored,
    /// Merged; the matchmaker's answer is paged and its next page starts
    /// here. The registration does not count until the last page lands.
    Paged(Ballot),
    /// Merged; the matchmaker's complete answer is now counted.
    Registered,
}

/// Volatile per-ballot matchmaking state while a candidate registers its
/// configuration and collects the prior ones (see the module doc).
#[derive(Clone, Debug)]
pub struct Matchmaking {
    /// The ballot being registered.
    ballot: Ballot,
    /// `C_b`: the configuration this ballot will run with once registered.
    config: AcceptorConfig,
    /// What this campaign registers: an operator's deliberate change or
    /// this node's belief about the configuration in force. Only a
    /// [`RegistrationKind::Belief`] campaign is subject to the
    /// stale-configuration abort.
    kind: RegistrationKind,
    /// What binds `config`: an order, or the ballot of the leadership that
    /// ran a belief. A matchmaker refuses a belief bound below its floor.
    bound: Bound,
    /// Matchmakers whose **complete** answer has been folded — a paged one
    /// counts only once its last page arrived.
    registered_by: BTreeSet<MatchmakerId>,
    /// Next history-page cursor expected from each matchmaker still
    /// mid-answer, exactly as the log's Phase 1 tracks its promise pages.
    page_next: BTreeMap<MatchmakerId, Ballot>,
    /// The union of every reported history so far, ballot by ballot. A ballot
    /// normally maps to one configuration (one proposer per ballot, write-once
    /// per matchmaker); two matchmakers disagreeing would be a registry bug,
    /// and rather than assert on wire input the union keeps *both* — Phase 1
    /// then needs a quorum of each, which is always safe.
    history: BTreeMap<Ballot, Vec<AcceptorConfig>>,
    /// The highest-ballot **reconfiguration** registration any reply named:
    /// the effective configuration below this ballot. `None` when no reply
    /// named one — the bootstrap configuration is then the only one ever in
    /// force.
    effective: Option<(Ballot, AcceptorConfig)>,
    /// The **maximum** reported GC watermark (§3.2's `w = max(w, ...)`):
    /// entries below it are excluded from `H_b`.
    watermark: Ballot,
    /// Distinct disagreements seen while unioning (two configurations at one
    /// ballot) — observability for the driver's audit report.
    disagreements: u64,
    /// Matchmakers that refused this campaign. A refusal counts as no
    /// answer (MMP §3.2, Algorithm 1: a matchmaker ignores a stale `MatchA`,
    /// and the proposer waits for f + 1 `MatchB`). The campaign ends only
    /// once the others cannot make a quorum.
    refused: BTreeSet<MatchmakerId>,
    /// The matchmakers the candidate heard hold a node retired, and the set
    /// they belong to (#1692 (no leader after a check of a named node)). A
    /// reconfiguration that no quorum of that set can take is never
    /// effective here. Its registration stays in the history, and Phase 1
    /// covers it.
    retired: Option<(RetiredHeard, MatchmakerSet)>,
}

impl Matchmaking {
    /// Open the phase for `ballot` with `config` as `C_b`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn new(ballot: Ballot, config: AcceptorConfig, kind: RegistrationKind) -> Self {
        let matchmaking = Self {
            ballot,
            config,
            kind,
            bound: Bound::Order,
            registered_by: BTreeSet::new(),
            page_next: BTreeMap::new(),
            history: BTreeMap::new(),
            effective: None,
            watermark: Ballot::zero(),
            disagreements: 0,
            refused: BTreeSet::new(),
            retired: None,
        };
        matchmaking.assert_invariants();
        matchmaking
    }

    /// The same phase, with what the candidate heard of the nodes that the
    /// matchmakers of `matchmakers` hold retired: no reconfiguration that no
    /// quorum of them can take becomes effective.
    #[must_use]
    pub(crate) fn skipping(mut self, retired: RetiredHeard, matchmakers: MatchmakerSet) -> Self {
        assert!(
            self.effective.is_none(),
            "the retired nodes are set before any answer"
        );
        self.retired = Some((retired, matchmakers));
        self
    }

    /// `matchmaker` refused the campaign as naming `node`, which it holds
    /// retired for good: the refusal counts as no answer
    /// ([`Self::refuse`]), and the phase learns it. An effective
    /// configuration taken before stays.
    pub(crate) fn refuse_retired(&mut self, matchmaker: MatchmakerId, node: NodeId) {
        self.refuse(matchmaker);
        if let Some((retired, _)) = self.retired.as_mut() {
            retired.hear(matchmaker, node);
        }
    }

    /// The phase's own invariants: a matchmaker is mid-answer or done, never
    /// both; every unioned slot of the history holds distinct, non-empty
    /// configurations.
    ///
    /// # Panics
    ///
    /// If a registered matchmaker still owes a page, or the history holds an
    /// empty or duplicated entry.
    pub(crate) fn assert_invariants(&self) {
        assert!(
            self.page_next
                .keys()
                .all(|m| !self.registered_by.contains(m)),
            "a registered matchmaker owes no further page"
        );
        assert!(
            self.history.values().all(|configs| !configs.is_empty()),
            "every unioned ballot holds a configuration"
        );
        // Every extra configuration at a ballot is one disagreement, and
        // nothing else is (#269: the bound alone let a fold count every
        // fresh ballot).
        let extra: u64 = self
            .history
            .values()
            .map(|configs| u64::try_from(configs.len()).unwrap_or(u64::MAX) - 1)
            .sum();
        assert!(
            self.disagreements == extra,
            "every extra configuration at a ballot was counted as a disagreement"
        );
        assert!(
            self.refused
                .iter()
                .all(|m| !self.registered_by.contains(m) && !self.page_next.contains_key(m)),
            "a matchmaker that refused the campaign registered nothing"
        );
    }

    /// The ballot being registered.
    #[must_use]
    pub fn ballot(&self) -> Ballot {
        self.ballot
    }

    /// `C_b`: the configuration this ballot runs with once registered.
    #[must_use]
    pub fn config(&self) -> &AcceptorConfig {
        &self.config
    }

    /// What this campaign registers: a belief, or a reconfiguration.
    #[must_use]
    pub fn kind(&self) -> RegistrationKind {
        self.kind
    }

    /// The same phase, its belief bound as `bound` says ([`Bound`]).
    ///
    /// # Panics
    ///
    /// If a reconfiguration is bound to an earlier ballot.
    #[must_use]
    pub(crate) fn bound_at(mut self, bound: Bound) -> Self {
        // A reconfiguration names a configuration that is in force now.
        assert!(
            !self.kind.is_reconfiguration() || bound == Bound::Order,
            "a reconfiguration is bound to no earlier ballot"
        );
        self.bound = bound;
        self
    }

    /// What binds `C_b`: an order, or the ballot that ran a belief.
    #[must_use]
    pub fn bound(&self) -> Bound {
        self.bound
    }

    /// The maximum GC watermark any reply reported so far.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn watermark(&self) -> Ballot {
        // A raised watermark was reported by someone.
        if self.watermark > Ballot::zero() {
            assert!(self.heard_anyone(), "a raised watermark was reported");
        }
        self.watermark
    }

    /// Whether any matchmaker's page has been folded, complete or not.
    fn heard_anyone(&self) -> bool {
        !self.registered_by.is_empty() || !self.page_next.is_empty()
    }

    /// The highest-ballot reconfiguration registration any reply named, with
    /// the ballot it was registered under.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn effective(&self) -> Option<&(Ballot, AcceptorConfig)> {
        // Nothing is effective that no answer named.
        if self.effective.is_some() {
            assert!(
                self.heard_anyone(),
                "an effective configuration was reported"
            );
        }
        self.effective.as_ref()
    }

    /// Distinct ballots two matchmakers reported with different
    /// configurations. Observability only: the union keeps both.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn disagreements(&self) -> u64 {
        // A disagreement is two configurations at one unioned ballot.
        if self.disagreements > 0 {
            assert!(!self.history.is_empty(), "a disagreement lies in the union");
        }
        self.disagreements
    }

    /// The union of every history folded so far, ballot by ballot and
    /// unfiltered — the read view a checker compares against what the
    /// matchmakers durably hold. `Self::prior` is the filtered, deduplicated
    /// form Phase 1 runs over; nothing in the core reads this.
    #[must_use]
    pub fn history(&self) -> &BTreeMap<Ballot, Vec<AcceptorConfig>> {
        &self.history
    }

    /// Whether this page counts at all: a matchmaker not already done, and
    /// a page whose shape and cursor are what that matchmaker owes next.
    /// Wire input, so a refusal is a `false`, never an assert — the twin of
    /// the log's own `PromiseTally::accepts`.
    fn accepts(&self, matchmaker: MatchmakerId, page: &RegisteredPage) -> bool {
        if self.registered_by.contains(&matchmaker) {
            return false;
        }
        // The first page starts wherever the matchmaker's own watermark is,
        // which the candidate cannot know; every later one must start at the
        // cursor that page named — or *above* it, at the sender's own
        // watermark, when a GC raise collected the cursor itself between two
        // pages (`Matchmaker::page` starts every page at `max(cursor,
        // watermark)`). What such a page skips sits below a floor `fold`
        // maxes into the closing watermark, so the union filtered at closure
        // loses nothing it would have kept. Refusing it instead wedged the
        // campaign at that matchmaker for good: the candidate re-asked from
        // the collected cursor on every election timeout, the matchmaker
        // answered from its floor every time, and `ColocatedNode::tick`
        // never abandons a pending matchmaking — the handover model's
        // claim 4 found the wedge on seed 8 once its tail raised floors
        // between pages.
        if let Some(expected) = self.page_next.get(&matchmaker) {
            match page.from_ballot.cmp(expected) {
                std::cmp::Ordering::Equal => {}
                std::cmp::Ordering::Greater if page.from_ballot == page.gc_watermark => {}
                _ => return false,
            }
            // Either way a later page never starts below the cursor owed.
            assert!(
                page.from_ballot >= *expected,
                "a later page starts at or above its cursor"
            );
        }
        // Only the lower bound, exactly as `promise_page_shape_valid` checks
        // its page: an entry above the request's ballot would merely add a
        // configuration to `H_b`, which Phase 1 covering more than it must
        // is always safe. A page with a cursor carries at least one
        // registration, and its cursor lies above the last one (so above
        // `from_ballot` too): the sender's page size is its own tunable
        // under `REGISTRY_PAGE` (#338), so a full page is not a size to
        // check.
        page.history.len() <= REGISTRY_PAGE
            && page.history.keys().all(|b| *b >= page.from_ballot)
            && page.next_from_ballot.is_none_or(|next| {
                page.history
                    .keys()
                    .next_back()
                    .is_some_and(|last| next > *last)
            })
    }

    /// Fold one `Registered` page from `matchmaker`: its history is unioned,
    /// its watermark maxed, and its effective configuration taken if newer.
    /// A page is counted only at the exact cursor expected from its sender;
    /// a matchmaker whose complete answer is already merged is ignored.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn fold(&mut self, matchmaker: MatchmakerId, page: RegisteredPage) -> MatchFold {
        if !self.accepts(matchmaker, &page) {
            return MatchFold::Ignored;
        }
        // A matchmaker whose page lands after its refusal answered the
        // registration: the latest answer counts.
        self.refused.remove(&matchmaker);
        let watermark = self.watermark;
        let disagreements = self.disagreements;
        let RegisteredPage {
            history,
            next_from_ballot,
            gc_watermark,
            effective,
            ..
        } = page;
        for (ballot, registration) in history {
            let Registration { config, kind } = registration;
            if kind.is_reconfiguration() {
                self.raise_effective(ballot, &config);
            }
            let entry = self.history.entry(ballot).or_default();
            if !entry.contains(&config) {
                if !entry.is_empty() {
                    self.disagreements = self.disagreements.saturating_add(1);
                }
                entry.push(config);
            }
        }
        // The effective configuration is the maximum of what the histories
        // *show* and what the matchmakers *hold*: GC drops the record but
        // never the scalar, so a floor raised over the last reconfiguration
        // leaves the reported scalar as the only witness of the acceptor set
        // in force (see `MatchmakerHardState::effective`).
        if let Some((ballot, config)) = effective {
            self.raise_effective(ballot, &config);
        }
        // The watermark is the maximum reported, never the minimum and never
        // a per-reply filter (§3.2): the union is filtered once, at closure.
        self.watermark = self.watermark.max(gc_watermark);
        let fold = if let Some(next) = next_from_ballot {
            self.page_next.insert(matchmaker, next);
            MatchFold::Paged(next)
        } else {
            self.page_next.remove(&matchmaker);
            self.registered_by.insert(matchmaker);
            MatchFold::Registered
        };
        // The union is monotone: the watermark is the maximum reported and
        // the disagreement count only grows.
        assert!(
            self.watermark >= watermark,
            "the unioned watermark never falls"
        );
        assert!(
            self.disagreements >= disagreements,
            "disagreements are never forgotten"
        );
        self.assert_invariants();
        fold
    }

    /// Raise the effective configuration to `(ballot, config)` when it is
    /// newer than the one held (monotone in the ballot).
    fn raise_effective(&mut self, ballot: Ballot, config: &AcceptorConfig) {
        if self
            .retired
            .as_ref()
            .is_some_and(|(retired, matchmakers)| retired.blocks(config, matchmakers))
        {
            probe!(
                reachable,
                "matchmaking: a campaign skips a config naming a retired node"
            );
            return;
        }
        let held = self.effective.as_ref().map(|(b, _)| *b);
        crate::matchmaker::raise_effective(&mut self.effective, ballot, config);
        let now = self.effective.as_ref().map(|(b, _)| *b);
        // Monotone in the ballot, and never below what was offered.
        assert!(
            now >= held,
            "the effective configuration only moves forward"
        );
        assert!(
            now >= Some(ballot),
            "a raise lands at or above the offered ballot"
        );
    }

    /// Whether a matchmaker quorum of `matchmakers` has answered completely
    /// — the phase's own completion predicate, asked at the membership
    /// boundary and never as a count.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn quorum_held(&self, matchmakers: &MatchmakerSet) -> bool {
        let held = matchmakers.has_quorum(&self.registered_by);
        if held {
            assert!(
                !self.registered_by.is_empty(),
                "a registered quorum is someone"
            );
        }
        held
    }

    /// How many more complete answers the phase still waits for
    /// (`MatchmakerSet::remaining`).
    ///
    /// # Panics
    ///
    /// If `matchmakers` is not well formed.
    #[must_use]
    pub fn remaining(&self, matchmakers: &MatchmakerSet) -> usize {
        // The phase counts only the set it registers with.
        assert!(
            self.registered_by.iter().all(|m| matchmakers.contains(*m)),
            "a registration is counted only from a member"
        );
        let remaining = matchmakers.remaining(&self.registered_by);
        // Pair of `quorum_held`: nothing remains exactly when a quorum holds.
        assert!(
            (remaining == 0) == self.quorum_held(matchmakers),
            "nothing remains exactly when the quorum holds"
        );
        remaining
    }

    /// The matchmakers that have not answered completely, with the page
    /// cursor each owes next — whom a re-send addresses, and from where.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn unanswered(
        &self,
        matchmakers: &MatchmakerSet,
    ) -> Vec<(MatchmakerId, Option<Ballot>)> {
        let unanswered: Vec<(MatchmakerId, Option<Ballot>)> = matchmakers
            .unanswered(&self.registered_by)
            .map(|mm| (mm, self.page_next.get(&mm).copied()))
            .collect();
        assert!(
            unanswered
                .iter()
                .all(|(mm, _)| !self.registered_by.contains(mm)),
            "a registered matchmaker is never re-asked"
        );
        unanswered
    }

    /// Record that `matchmaker` refused this campaign: from now on it counts
    /// as a matchmaker that will not answer (#1677 (wait for f + 1 `MatchB`)).
    /// A matchmaker that already registered the campaign, or sent part of an
    /// answer, cannot also refuse it; such a reply is ignored. A later
    /// registration of the same matchmaker ends its refusal
    /// ([`Self::fold`]).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    pub(crate) fn refuse(&mut self, matchmaker: MatchmakerId) {
        if self.registered_by.contains(&matchmaker) || self.page_next.contains_key(&matchmaker) {
            return;
        }
        self.refused.insert(matchmaker);
        assert!(
            self.refused.contains(&matchmaker),
            "the refusal is recorded"
        );
        self.assert_invariants();
    }

    /// Whether the matchmakers that did not refuse can still make a quorum
    /// of `matchmakers`. While they can, a refusal is only a missing answer,
    /// and the campaign waits (MMP §3.2).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub(crate) fn quorum_reachable(&self, matchmakers: &MatchmakerSet) -> bool {
        let open: BTreeSet<MatchmakerId> = matchmakers
            .members()
            .iter()
            .copied()
            .filter(|m| !self.refused.contains(m))
            .collect();
        let reachable = matchmakers.has_quorum(&open);
        if self.refused.is_empty() {
            assert!(reachable, "with no refusal, every member is open");
        }
        reachable
    }

    /// How many matchmakers have answered completely.
    #[must_use]
    pub(crate) fn registered(&self) -> usize {
        self.registered_by.len()
    }

    /// `H_b`: every distinct configuration reported at a ballot at or above
    /// the maximum watermark, in ballot order.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn prior(&self) -> Vec<AcceptorConfig> {
        let mut prior: Vec<AcceptorConfig> = Vec::new();
        for configs in self.history.range(self.watermark..).map(|(_, c)| c) {
            for config in configs {
                if !prior.contains(config) {
                    prior.push(config.clone());
                }
            }
        }
        // `H_b` names each configuration once, and only what survived the
        // maximum watermark.
        assert!(
            prior
                .iter()
                .enumerate()
                .all(|(i, c)| !prior[..i].contains(c)),
            "H_b names each configuration once"
        );
        assert!(
            prior.len() <= self.history.values().map(Vec::len).sum::<usize>(),
            "H_b holds nothing the histories did not report"
        );
        prior
    }

    /// The prior configurations whose every registration sits strictly
    /// between the watermark and this ballot, each with the ballots that
    /// registered it (the gone-node gap, PR #1064). A configuration also
    /// named at the watermark itself (the leader that raised the floor led,
    /// so its registration is in the history of every later campaign) or
    /// at or above this ballot is not listed: Phase 1 always covers it.
    /// Phase 1 may drop a listed configuration once the owner of each of its
    /// ballots testifies it never won Phase 1 there
    /// (`Proposer::note_testimony`).
    ///
    /// Every reported ballot naming the configuration counts, those below
    /// the maximum watermark too: a matchmaker pages a belief only as its
    /// owner's lowest and its configuration's highest record
    /// ([`crate::matchmaker::Matchmaker`]'s `history_page`), and a
    /// matchmaker with a lower watermark may report an owner's lowest below
    /// the maximum. Such a record keeps the configuration (conservative):
    /// the owner's later records above the watermark are not known.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn abandonable(&self) -> Vec<(AcceptorConfig, Vec<Ballot>)> {
        let prior = self.prior();
        let mut out = Vec::new();
        for config in prior {
            // Every registration the matchmakers reported, below the
            // maximum watermark too: a page keeps each owner's lowest
            // registration of a configuration, so one below the watermark
            // can stand for a registration of the same owner at or above
            // it, the watermark's own ballot included, which the page left
            // out. Such a registration keeps the configuration out of the
            // skip.
            let named: Vec<Ballot> = self
                .history
                .iter()
                .filter(|(_, configs)| configs.contains(&config))
                .map(|(b, _)| *b)
                .collect();
            assert!(
                !named.is_empty(),
                "a prior configuration is named above the watermark"
            );
            if named
                .iter()
                .all(|b| *b > self.watermark && *b < self.ballot)
            {
                out.push((config, named));
            }
        }
        // Postcondition: each listed ballot lies strictly inside the window.
        assert!(
            out.iter()
                .flat_map(|(_, b)| b)
                .all(|b| *b > self.watermark && *b < self.ballot),
            "an abandonable registration lies between the watermark and the ballot"
        );
        out
    }

    /// The stale-belief signal: the effective configuration the quorum's
    /// histories name, when this is an ordinary campaign that registered
    /// something else. A reconfiguration campaign is exempt — it *is* the
    /// next effective configuration. `None` when no reconfiguration was ever
    /// registered below this ballot, or the belief already matches it.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn stale_belief(&self) -> Option<(Ballot, AcceptorConfig)> {
        if self.kind.is_reconfiguration() {
            return None;
        }
        let (newest, config) = self.effective.as_ref()?;
        if *config == self.config {
            return None;
        }
        // Only an ordinary campaign can be stale, against a configuration
        // other than its own.
        assert!(
            !self.kind.is_reconfiguration(),
            "a reconfiguration is never stale"
        );
        Some((*newest, config.clone()))
    }
}

/// What a node heard of the nodes that the matchmakers hold retired
/// (`MatchRefusal::Retired`, #1692 (no leader after a check of a named
/// node)): for each node, the matchmakers that refused a campaign of this
/// node as naming it. A matchmaker never drops a node it holds retired, so
/// each entry stays true. One refusal proves little: the others may still
/// take the configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RetiredHeard {
    by: BTreeMap<NodeId, BTreeSet<MatchmakerId>>,
}

impl RetiredHeard {
    /// `matchmaker` refused a campaign as naming `node`, which it holds
    /// retired.
    pub(crate) fn hear(&mut self, matchmaker: MatchmakerId, node: NodeId) {
        self.by.entry(node).or_default().insert(matchmaker);
    }

    /// Whether no campaign on `config` can register at a quorum of
    /// `matchmakers`: the matchmakers heard to hold a node of `config`
    /// retired leave no quorum.
    #[must_use]
    pub fn blocks(&self, config: &AcceptorConfig, matchmakers: &MatchmakerSet) -> bool {
        let refusers: BTreeSet<MatchmakerId> = config
            .members()
            .iter()
            .filter_map(|node| self.by.get(node))
            .flatten()
            .copied()
            .collect();
        if refusers.is_empty() {
            return false;
        }
        let open: BTreeSet<MatchmakerId> = matchmakers
            .members()
            .iter()
            .copied()
            .filter(|m| !refusers.contains(m))
            .collect();
        !matchmakers.has_quorum(&open)
    }
}

#[cfg(test)]
mod tests;
