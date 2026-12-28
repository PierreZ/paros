//! The leader-side **matchmaking phase** (Matchmaker Paxos §3.1–§3.2, §4.2):
//! the round trip a campaign runs *before* Phase 1 on a deployment that names
//! matchmakers.
//!
//! A candidate's round no longer begins with `Prepare`. It picks the acceptor
//! configuration it intends to run its ballot with (`C_b`), registers
//! `(b, C_b)` with a **quorum of matchmakers**, and collects the histories they
//! return — every configuration each of them holds at a ballot below `b`. The
//! **union** of those histories, filtered by the **maximum** reported GC
//! watermark, is `H_b`: the set of prior configurations whose Phase-1 quorums
//! the candidate must each obtain before it may propose anything
//! ([`super::election`]). That is the whole safety argument of §3.3: the set
//! came from an intersecting matchmaker quorum, so no configuration that could
//! still hold a chosen-but-unlearned value is missing from it.
//!
//! The phase is its own **role** ([`crate::matchmaking::Matchmaking`] — the
//! tally, the union, `H_b` and the stale-belief signal), held beside
//! [`crate::proposer::Election`] and never folded into it: a reader must be
//! able to point at the matchmaking state, the Phase-1 state, and the
//! boundary between them (`ColocatedNode::start_phase1`). A candidate holds
//! exactly one of the two, and `ColocatedNode::assert_invariants` says so.
//! This module is the wiring: it builds the requests, guards the replies,
//! and turns the role's answers into role transitions.
//!
//! # Plain Multi-Paxos never comes here
//!
//! A deployment with no matchmakers ([`crate::Config::matchmakers`] empty)
//! skips this module entirely: `on_check_leader` goes straight from the ballot
//! bump to `Prepare` against its one static configuration, `H_b` is
//! implicitly `{C}`, and no matchmaker message or extra round trip exists
//! (the crate's `AGENTS.md`, *Plain Multi-Paxos is the `None` arm*). Only a configuration that
//! names matchmakers ever constructs a [`Matchmaking`].
//!
//! # The configuration a campaign registers comes from outside
//!
//! The matchmakers decide no configuration: a campaign registers the
//! configuration this node stores (an owner's order, or the configuration
//! of a leadership it heard), and the matchmakers only record it and answer
//! with the earlier registrations (MMP §4.2). A leader's move to a new
//! acceptor set registers a *reconfiguration*
//! ([`crate::matchmaker::Registration::reconfiguration`]): the next
//! campaign's histories name it, and its Phase 1 covers it like every other
//! configuration of `H_b` (MMP §3.3). Two consequences a reader must not
//! miss:
//!
//! - **Durability is the matchmaker quorum's**, not the acceptors'. A
//!   `Reconfigure` acked `accepted: true` has *started*; every later Phase 1
//!   covers it once its matchmaking completed at a quorum, and it may be
//!   lost before that like any proposal short of a quorum.
//! - **Two reconfigurations may overlap.** With `R1 -> C1` and `R2 -> C2`
//!   both registered, `R1` may still finish its Phase 1 and lead briefly
//!   under `C1`; `R2`'s Phase 1 covers `C1` (it is in `H_b`), so nothing
//!   chosen under `C1` is lost. Paxos safety is the acceptors' quorums.
//!
//! # Where the promise sits
//!
//! The candidate promises its own ballot **before** matchmaking, exactly where
//! the plain path promises it. Promising first is always safe — a promise only
//! refuses lower ballots — and it keeps the durable-write shape of a campaign
//! identical in both deployments; a refused registration then simply leaves a
//! follower with a slightly higher promise, which is the same state a lost
//! election leaves.
//!
//! # Refusals, staleness, and re-sends
//!
//! - A **refusal** from any matchmaker (`Stale`, or `BelowWatermark`) aborts
//!   the campaign: the candidate becomes a follower and re-campaigns, at a
//!   strictly higher round, when its randomized election timeout next fires —
//!   the same shape as a `Nack` on a `Prepare`, and the same dueling-proposer
//!   livelock fix. The refusal's payload (`highest`, the watermark) is a
//!   diagnostic, never adopted as a campaign hint, exactly like
//!   [`crate::Message::Nack`]'s `promised`.
//! - A **stale configuration**: an ordinary campaign registers the
//!   configuration this node stores, and a node that was down or
//!   partitioned through a reconfiguration stores an old one. A campaign
//!   does not abandon on it: in Matchmaker Paxos any configuration is safe,
//!   since Phase 1 covers every configuration of `H_b` (MMP §3.3), and the
//!   configuration of a campaign comes from outside (MMP §4.2: the stored
//!   configuration, which an owner orders). Every registration stays in the
//!   registry and is honored by every later leader's Phase 1 until GC
//!   retires it (#123).
//! - **A retirement check** is the one matchmaker round trip that is not a
//!   campaign: a node outside the configuration in force asks every
//!   matchmaker of the set whether a registration at or above a GC floor
//!   names it, and registers nothing ([`crate::matchmaking::RetireCheck`]).
//!   Its requests and answers share this wire, tagged by a round every
//!   later campaign opens above.
//! - **Lost replies** are the driver's business: [`super::ColocatedNode::resend_matchmaking`]
//!   re-queues the request for every matchmaker that has not answered, and
//!   skipping the call is always safe — the matchmaker answers a repeated
//!   request idempotently from its retained history, and the election
//!   timeout asks every matchmaker that has not answered again. The clock
//!   never abandons a campaign: only a refusal or a higher ballot does.

use super::{Ballot, ColocatedNode, NextCampaign, NodeId, NodeRole};
use crate::collector::GcStep;
use crate::contract::WriteOp;
use crate::matchmaker::{
    FromMatchmaker, MatchOutcome, MatchRefusal, MatchReply, MatchRequest, ReconfigureReply,
};
use crate::matchmaking::{MatchFold, Matchmaking, RegisteredPage, RetireCheck, RetiredHeard};
use crate::membership::{AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet};

/// What one matchmaker answer did to the node, returned by
/// [`super::ColocatedNode::step_matchmaker`] so the driver can report the
/// transition it caused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MatchmakerStep {
    /// What a matchmaking reply did to the campaign or the retirement check.
    Match(MatchStep),
    /// What a garbage-collection ack did to the leader's floor.
    Gc(GcStep),
    /// A handover answer: the node does not fold it, and runs no handover
    /// (#1766 (matchmaker failure: one owner), rule 3). The driver hands it
    /// to the [`MatchmakerReconfigurer`](crate::MatchmakerReconfigurer) of
    /// the owner that sent the request, if it hosts one.
    Handover(ReconfigureReply),
}

/// What one matchmaker reply did to an open campaign: the
/// [`MatchmakerStep::Match`] of [`super::ColocatedNode::step_matchmaker`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MatchStep {
    /// Not for this campaign (no campaign open, a different ballot, a
    /// duplicate answer, or addressed to another node): nothing changed.
    Ignored,
    /// One more matchmaker registered the ballot; `remaining` more are needed
    /// for the matchmaker quorum.
    Registered {
        /// Registrations still missing before the quorum holds.
        remaining: usize,
    },
    /// A matchmaker's answer is paged and this was not its last page: the
    /// registration does not count yet, and the candidate has queued the
    /// request for the page starting at `next`.
    Paged {
        /// The cursor the next page starts at.
        next: Ballot,
    },
    /// The matchmaker quorum holds and Phase 1 has started: `prior` is `H_b`
    /// (the distinct prior configurations, in ballot order) and `watermark`
    /// the maximum GC watermark it was filtered by.
    Completed {
        /// `H_b` — every distinct prior configuration Phase 1 must cover.
        prior: Vec<AcceptorConfig>,
        /// The maximum watermark any replying matchmaker reported.
        watermark: Ballot,
        /// How many matchmakers answered before the quorum closed.
        registered_by: usize,
        /// Ballots two matchmakers reported with different configurations
        /// (the union keeps both). Carried here because the phase is closed
        /// by the time the driver reports it (#269).
        disagreements: u64,
    },
    /// The matchmakers that did not refuse the registration can no longer
    /// make a quorum: the campaign is abandoned and this node is a follower
    /// again. The refusal carried is the one that ended it.
    Refused(MatchRefusal),
    /// The matchmaker set this campaign addressed has a chosen successor
    /// (#125): the campaign is abandoned, the successor adopted as this
    /// node's matchmaker set, and the next campaign asks it.
    Superseded {
        /// The adopted set.
        set: MatchmakerSet,
    },
    /// One matchmaker answered the open retirement check (#1002 (retire
    /// fence gaps)): the registration fence rose to what it named, and the
    /// check counted its agreement.
    CheckAnswered,
}

/// What one reply answers: a registration's page, a retirement check's
/// answer, or a refusal of either.
enum Answer {
    Page(RegisteredPage),
    /// The highest registration that names the asker (#1002 (retire fence
    /// gaps)), and the floor of the retirement check it answers, echoed.
    Probed(Option<Ballot>, Ballot),
    Refused(MatchRefusal),
}

/// Decode one reply into the answer the campaign or the check folds.
fn split_reply(reply: MatchReply) -> (MatchmakerId, NodeId, Ballot, Answer) {
    let to = reply.to;
    let ballot = reply.ballot;
    let answer = match reply.outcome {
        MatchOutcome::Probed { named, retiring } => Answer::Probed(named, retiring),
        outcome => match RegisteredPage::from_outcome(outcome) {
            Some(Ok(page)) => Answer::Page(page),
            Some(Err(refusal)) => Answer::Refused(refusal),
            None => unreachable!("only a check's answer decodes to no page"),
        },
    };
    (reply.matchmaker, to, ballot, answer)
}

/// The open phase's `MatchRequest` from `me`: its kind, ballot and
/// configuration, fenced by `generation`, asked from the start of the
/// history (a paged answer continues it with `MatchRequest::paged_from`).
fn phase_request(me: NodeId, m: &Matchmaking, generation: MatchmakerGeneration) -> MatchRequest {
    MatchRequest::for_kind(
        m.kind(),
        me,
        m.ballot(),
        m.config().clone(),
        m.bound(),
        generation,
    )
}

impl ColocatedNode {
    /// The ballot a matchmaking of this node registers: the operating
    /// ballot of a candidate, or the next step of a leader's ballot when the
    /// leader moves to a new configuration (MMP §4.4).
    pub(super) fn matchmaking_ballot(&self) -> Ballot {
        if self.role == NodeRole::Leader {
            self.ballot.next_step()
        } else {
            self.ballot
        }
    }

    /// Re-queue the open matchmaking request toward every matchmaker that has
    /// not answered yet. A no-op on a node with no open matchmaking phase.
    ///
    /// **The driver is expected to call this on a steady cadence** while
    /// [`ColocatedNode::matchmaking_pending`] reports an open phase, so a request
    /// or reply the transport lost does not stall the campaign until the
    /// election timeout asks again (the timeout never abandons it).
    ///
    /// **Skipping a call is always safe.** Re-sending is pure optimization:
    /// the matchmaker answers a
    /// repeated request idempotently from its retained history (it registers
    /// nothing twice), and a campaign that never completes its matchmaking is
    /// simply abandoned at the next election timeout and retried at a higher
    /// round. The deterministic simulation skips calls to reach exactly those
    /// abandoned campaigns; production never skips.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0)))]
    pub fn resend_matchmaking(&mut self) {
        self.assert_landed();
        let marks = self.durable_marks();
        let ballot = self.ballot;
        self.queue_match_requests(false);
        // A re-ask moves nothing but the queue: same ballot, nothing durable.
        assert!(
            self.ballot == ballot,
            "a matchmaking re-send never moves the ballot"
        );
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// Queue the open phase's request toward every matchmaker that has not
    /// answered completely, each from the page cursor it owes next. A no-op
    /// with no open phase. A freshly opened phase has answers from nobody,
    /// so this addresses every member from the start — how a campaign sends
    /// its first round.
    ///
    /// With `discover` (a re-ask on an election timeout: the believed
    /// generation gave no quorum over a whole election timeout) the
    /// registration also goes to every matchmaker of the pool outside the
    /// believed set, as a retirement check's re-ask does (#858 (boot from the cached
    /// registry)). A node that heard a configuration naming it before it
    /// ever checked campaigns on the generation it booted with, and every
    /// machine of that generation may be gone for good: only a matchmaker
    /// of a later generation can then name the set in force, by its
    /// `Generation` refusal. An outsider serves no other generation than
    /// its own, so it registers nothing.
    pub(super) fn queue_match_requests(&mut self, discover: bool) {
        let Some(m) = self.matchmaking.as_ref() else {
            return;
        };
        let matchmakers = self.deployment_matchmakers();
        assert!(
            m.ballot() == self.matchmaking_ballot(),
            "a registration runs at the operating ballot, or a leader's next step"
        );
        let queued = self.pending_match_requests.len();
        let request = phase_request(self.config.id, m, matchmakers.generation);
        let unanswered = m.unanswered(matchmakers);
        for (matchmaker, cursor) in unanswered {
            // A matchmaker mid-answer is re-asked from where its last page
            // stopped, never from the start: the pages already folded stay
            // folded, and an answer restarted at the watermark would be
            // refused by `Matchmaking::accepts` anyway.
            let request = match cursor {
                Some(from) => request.clone().paged_from(from),
                None => request.clone(),
            };
            self.pending_match_requests.push((matchmaker, request));
        }
        if discover {
            let matchmakers = self.deployment_matchmakers();
            let outside: Vec<MatchmakerId> = self
                .matchmaker_pool
                .iter()
                .copied()
                .filter(|m| !matchmakers.contains(*m))
                .collect();
            probe!(
                sometimes,
                !outside.is_empty(),
                "node: a campaign asks the pool outside its set"
            );
            for matchmaker in outside {
                self.pending_match_requests
                    .push((matchmaker, request.clone()));
            }
        }
        let matchmakers = self.deployment_matchmakers();
        assert!(
            self.pending_match_requests[queued..]
                .iter()
                .all(|(m, _)| matchmakers.contains(*m)
                    || discover && self.matchmaker_pool.binary_search(m).is_ok()),
            "a registration addresses its generation's matchmakers, or the pool on a re-ask"
        );
    }

    /// Ask an open retirement check again once an election timeout passed
    /// since it was last asked (#1002 (retire fence gaps)): a follower's
    /// election clock opens no campaign while it follows a leader, so a
    /// check whose answers were lost would never be asked again.
    pub(super) fn tick_check(&mut self) {
        if self.query.retire().is_none() {
            self.query.reset_clock();
            return;
        }
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment checks a retirement"
        );
        // With no leader, the election clock asks the check again
        // (`on_check_leader`).
        if self.leader.is_none() {
            return;
        }
        if self.query.tick_clock(self.election_timeout) {
            probe!(
                reachable,
                "matchmaking: a probe under a followed leader is asked again"
            );
            self.queue_check_requests(true);
        }
    }

    /// Queue the open check's request toward the members of the set in
    /// force that did not agree (#1002 (retire fence gaps)): the check needs
    /// every one of them.
    ///
    /// With `discover` (a re-ask on the check's clock) every other
    /// matchmaker of the pool gets the question too, as a campaign's re-ask
    /// asks the pool outside its set (#858 (boot from the cached
    /// registry)): a member that never installs (`Inactive` for good) can
    /// hold the check forever, and only a matchmaker that a handover moved
    /// on can then name the set in force. A member that agreed answers with
    /// the refusal of a stopped or later generation, an outsider with a
    /// `Generation` refusal (`fold_check_answer`); a member that still
    /// serves agrees again, which counts once (#1734 (retire check stalls
    /// on an inactive matchmaker)). While a check stays stuck, each re-ask
    /// costs one message per matchmaker of the pool.
    pub(super) fn queue_check_requests(&mut self, discover: bool) {
        let Some(check) = self.query.retire() else {
            return;
        };
        assert!(
            check.tag() != Ballot::zero(),
            "a check is asked on a tag of its own"
        );
        let matchmakers = self.deployment_matchmakers();
        let request = check.ask(
            self.config.id,
            self.belief.config().clone(),
            matchmakers.generation,
        );
        let mut asked = check.unanswered(matchmakers);
        if discover {
            probe!(
                reachable,
                "gc: a retirement check asks the matchmakers that did not agree"
            );
            let members = asked.len();
            let rest: Vec<MatchmakerId> = self
                .matchmaker_pool
                .iter()
                .copied()
                .filter(|m| !asked.contains(m))
                .collect();
            asked.extend(rest);
            probe!(
                sometimes,
                asked.len() > members,
                "gc: a retirement check asks the rest of the pool"
            );
        }
        let queued = self.pending_match_requests.len();
        for matchmaker in asked {
            self.pending_match_requests
                .push((matchmaker, request.clone()));
        }
        assert!(
            self.pending_match_requests[queued..]
                .iter()
                .all(|(m, _)| self.matchmaker_pool.binary_search(m).is_ok()),
            "a check addresses the matchmaker pool"
        );
    }

    /// Whether a matchmaking phase or a retirement check is open — the
    /// driver's cue to pace [`ColocatedNode::resend_matchmaking`], consulted
    /// only where a re-send can have an effect.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn matchmaking_pending(&self) -> bool {
        let pending = self.matchmaking.is_some() || self.query.retire().is_some();
        // The matchmaker plane is the opt-in: plain Multi-Paxos never waits on it.
        if pending {
            assert!(
                self.config.has_matchmakers(),
                "only a matchmaker deployment matchmakes"
            );
        }
        pending
    }

    /// The open matchmaking phase, if any — the node's own [`Matchmaking`]
    /// role, read-only: its ballot, the configuration it registers and what
    /// kind of registration that is, and the tally so far (how many
    /// matchmakers registered, how many more a quorum needs, the union of
    /// histories above the maximum watermark). A caller that wants to ask it
    /// a question — what would one more reply do? — clones it; the node's
    /// own copy moves only through [`ColocatedNode::step_matchmaker`].
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn matchmaking_role(&self) -> Option<&Matchmaking> {
        if let Some(m) = &self.matchmaking {
            assert!(
                self.role != NodeRole::Follower,
                "only a candidate or a moving leader matchmakes"
            );
            assert!(
                m.ballot() == self.matchmaking_ballot(),
                "a matchmaking runs at the operating ballot, or a leader's next step"
            );
        }
        self.matchmaking.as_ref()
    }

    /// Step one matchmaker answer into the node: a matchmaking reply
    /// ([`FromMatchmaker::Match`]) or a garbage-collection ack
    /// ([`FromMatchmaker::Gc`]). It is the one entry point for what
    /// [`crate::Matchmaker`]s send back to the requests of
    /// [`Ready::to_matchmakers`](crate::Ready::to_matchmakers). A handover
    /// answer ([`FromMatchmaker::Reconfigure`]) comes back unchanged in
    /// [`MatchmakerStep::Handover`], for the owner's
    /// [`MatchmakerReconfigurer`](crate::MatchmakerReconfigurer). A node without matchmakers ignores every answer.
    ///
    /// ```
    /// use paros_consensus::contract::MemStorage;
    /// use paros_consensus::journal::JournalId;
    /// use paros_consensus::matchmaker::{FromMatchmaker, GcAck};
    /// use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId};
    /// use paros_consensus::node::MatchmakerStep;
    /// use paros_consensus::{Ballot, ColocatedNode, Config, Limits, NodeId};
    ///
    /// // A plain deployment has no matchmakers: it ignores their answers.
    /// let ids = [NodeId(1), NodeId(2), NodeId(3)];
    /// let disk = MemStorage::new(Config::new(ids[0], JournalId::UNSET).with_peers(ids));
    /// let mut node = ColocatedNode::new(&disk, Limits::DEFAULT);
    /// let ack = GcAck {
    ///     matchmaker: MatchmakerId(0),
    ///     generation: MatchmakerGeneration(0),
    ///     applied: true,
    ///     watermark: Ballot::zero(),
    ///     newer: None,
    ///     stopped: false,
    /// };
    /// let step = node.step_matchmaker(FromMatchmaker::Gc(ack));
    /// assert_eq!(step, MatchmakerStep::Gc(paros_consensus::collector::GcStep::Ignored));
    /// ```
    ///
    /// # Panics
    ///
    /// If a batch is in flight, or an internal invariant is broken: a
    /// programmer error, never an operating condition.
    pub fn step_matchmaker(&mut self, answer: impl Into<FromMatchmaker>) -> MatchmakerStep {
        match answer.into() {
            FromMatchmaker::Match(reply) => MatchmakerStep::Match(self.on_match_reply(reply)),
            FromMatchmaker::Gc(ack) => MatchmakerStep::Gc(self.on_gc_ack(&ack)),
            FromMatchmaker::Reconfigure(reply) => {
                self.assert_landed();
                MatchmakerStep::Handover(reply)
            }
        }
    }

    /// Fold one matchmaker's answer into the open matchmaking phase — the
    /// leader-side half of the matchmaker contract (#120). A reply for another
    /// ballot, another node, another generation, or a matchmaker that already
    /// answered (or is outside the believed set) is ignored whole (wire
    /// input, never asserted). Returns what the reply did, so the driver can
    /// report the transition it caused.
    ///
    /// - `Registered`: the history is unioned and the watermark maxed; once a
    ///   **quorum of matchmakers** has registered the ballot, `H_b` is
    ///   computed (the union, filtered by the maximum watermark) and handed to
    ///   Phase 1 through `ColocatedNode::start_phase1` — no `Prepare` ever leaves
    ///   before that instant (invariant 1).
    /// - A refusal counts as no answer (#1677 (wait for f + 1 `MatchB`)): the
    ///   campaign waits while the matchmakers that did not refuse can still
    ///   make a quorum (`Ignored`), and is abandoned once they cannot
    ///   (`Refused`); this node then steps back to follower. A `Stale` or
    ///   `BelowWatermark` refusal raises the round floor the next campaign
    ///   opens above at once. A refusal naming a **chosen successor set** (#125:
    ///   `Stopped { successor }`, or `Generation` from a later generation) is
    ///   adopted through [`ColocatedNode::learn_matchmakers`] and reported as
    ///   `Superseded`; the next campaign asks the new set. So is such a
    ///   refusal that arrives after the campaign was abandoned, while the
    ///   node is still an idle follower. A refused registration
    ///   never becomes a leadership (invariant 4).
    /// - An answer at the tag of the open retirement check is folded into
    ///   the check (`CheckAnswered`); a refusal there that names a later set
    ///   moves the check to that set (`Superseded`).
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, matchmaker = reply.matchmaker.0, round = reply.ballot.round)))]
    pub(crate) fn on_match_reply(&mut self, reply: MatchReply) -> MatchStep {
        self.assert_landed();
        let generation = reply.generation;
        let (matchmaker, to, ballot, answer) = split_reply(reply);
        if self.matchmakers.is_none() {
            return MatchStep::Ignored;
        }
        if to != self.config.id {
            return MatchStep::Ignored;
        }
        self.hear_retired(matchmaker, generation, &answer);
        if self
            .query
            .retire()
            .is_some_and(|check| check.tag() == ballot)
        {
            let step = self.fold_check_answer(matchmaker, generation, ballot, answer);
            self.assert_invariants();
            return step;
        }
        let Some(matchmakers) = self.matchmakers.as_ref() else {
            unreachable!("a matchmaker deployment was checked above");
        };
        if !matchmakers.contains(matchmaker) {
            let step = self.fold_late_successor(matchmaker, ballot, answer);
            self.assert_invariants();
            return step;
        }
        if generation != matchmakers.generation {
            return MatchStep::Ignored;
        }
        if self
            .matchmaking
            .as_ref()
            .is_none_or(|m| m.ballot() != ballot)
        {
            let step = self.fold_late_successor(matchmaker, ballot, answer);
            self.assert_invariants();
            return step;
        }
        let step = match answer {
            Answer::Page(page) => self.fold_registration(matchmaker, page),
            Answer::Refused(refusal) => self.fold_campaign_refusal(matchmaker, refusal),
            // A check's answer at a campaign's ballot: never asked for.
            Answer::Probed(..) => MatchStep::Ignored,
        };
        // Post-step restatements of invariants 1 and 4: a refused campaign
        // left nothing Phase-1-shaped behind, and a completed one
        // closed the matchmaking phase before opening Phase 1.
        match &step {
            MatchStep::Refused(_) | MatchStep::Superseded { .. } => {
                assert!(
                    self.role == NodeRole::Follower,
                    "a refused registration never becomes a leadership"
                );
                assert!(
                    self.proposer.election().is_none(),
                    "an abandoned campaign leaves no Phase 1 open"
                );
                assert!(
                    self.matchmaking.is_none(),
                    "an abandoned campaign leaves no matchmaking open"
                );
            }
            MatchStep::Completed { .. } => {
                assert!(
                    self.matchmaking.is_none(),
                    "a completed matchmaking phase is closed"
                );
            }
            MatchStep::Registered { .. }
            | MatchStep::Paged { .. }
            | MatchStep::Ignored
            | MatchStep::CheckAnswered => {}
        }
        self.assert_invariants();
        step
    }

    /// An answer at the tag of the open retirement check (#1002 (retire
    /// fence gaps), #1734 (retire check stalls on an inactive matchmaker)).
    ///
    /// A member's answer of the set in force raises the registration fence
    /// to what it names and counts toward the check. A refusal that names a
    /// later set teaches it, which ends the check, and the next
    /// [`ColocatedNode::check_retirement`] asks the new set: a member that a
    /// handover moved on names its chosen successor, and a matchmaker of the
    /// pool outside the set names the set in force by its `Generation`
    /// refusal (#858 (boot from the cached registry)). It serves no other
    /// generation than its own, so nothing else it answers counts. Any other
    /// refusal leaves the check open: the next re-ask asks again.
    fn fold_check_answer(
        &mut self,
        matchmaker: MatchmakerId,
        generation: MatchmakerGeneration,
        tag: Ballot,
        answer: Answer,
    ) -> MatchStep {
        let matchmakers = self.deployment_matchmakers();
        let member = matchmakers.contains(matchmaker) && generation == matchmakers.generation;
        match answer {
            Answer::Probed(named, retiring) if member => {
                self.hear_named(named);
                self.fold_retire_answer(matchmaker, tag, named, retiring);
                MatchStep::CheckAnswered
            }
            Answer::Refused(refusal) => {
                // Wire input: a matchmaker outside the pool is not one this
                // deployment asked.
                if self.matchmaker_pool.binary_search(&matchmaker).is_err() {
                    return MatchStep::Ignored;
                }
                let inside = self.deployment_matchmakers().contains(matchmaker);
                let successor = match &refusal {
                    MatchRefusal::Generation { current } => Some(current),
                    other if inside => other.successor(),
                    _ => None,
                };
                let Some(set) = successor.cloned() else {
                    return MatchStep::Ignored;
                };
                let believed = self.deployment_matchmakers().generation;
                if !self.learn_matchmakers(&set) {
                    return MatchStep::Ignored;
                }
                probe!(
                    reachable,
                    "gc: a check learns a later set from a Generation refusal"
                );
                assert!(
                    self.deployment_matchmakers().generation > believed,
                    "a check's refusal moves the belief forward"
                );
                assert!(
                    self.query
                        .retire()
                        .is_none_or(|check| check.generation() == set.generation),
                    "a later set ends the check of the old set"
                );
                MatchStep::Superseded { set }
            }
            Answer::Probed(..) | Answer::Page(_) => MatchStep::Ignored,
        }
    }

    /// Learn from a refusal that a matchmaker holds a node retired
    /// (`retired_heard`, #1692 (no leader after a check of a named node)).
    /// A refusal of the generation in force is learned whatever it answers,
    /// late too: a matchmaker drops no such record while its set is in
    /// force. A refusal of another generation says nothing about this one: a
    /// handover drops the record of a check that did not complete (M2 of
    /// `docs/design/paper-departures.md`).
    fn hear_retired(
        &mut self,
        matchmaker: MatchmakerId,
        generation: MatchmakerGeneration,
        answer: &Answer,
    ) {
        let Answer::Refused(MatchRefusal::Retired { node }) = answer else {
            return;
        };
        if generation == self.deployment_matchmakers().generation {
            self.retired_heard.hear(matchmaker, *node);
        } else {
            probe!(
                reachable,
                "matchmaking: a node ignores a retired refusal of another generation"
            );
        }
    }

    /// Whether no matchmaker quorum can take a campaign on `config`, by the
    /// nodes the matchmakers were heard to hold retired (`retired_heard`).
    pub(super) fn quorum_refuses(&self, config: &AcceptorConfig) -> bool {
        self.matchmakers
            .as_ref()
            .is_some_and(|matchmakers| self.retired_heard.blocks(config, matchmakers))
    }

    /// The `Registered` half of [`ColocatedNode::on_match_reply`]: union this
    /// matchmaker's history, and once a quorum has registered the ballot,
    /// hand `H_b` to Phase 1.
    ///
    /// # Panics
    ///
    /// If Phase 1 would open without the quorum, or on a prior configuration
    /// naming a node outside the pool.
    fn fold_registration(&mut self, matchmaker: MatchmakerId, page: RegisteredPage) -> MatchStep {
        let Some(matchmakers) = self.matchmakers.as_ref() else {
            return MatchStep::Ignored;
        };
        let Some(m) = self.matchmaking.as_mut() else {
            return MatchStep::Ignored;
        };
        let next = match m.fold(matchmaker, page) {
            MatchFold::Ignored => return MatchStep::Ignored,
            MatchFold::Paged(next) => Some(next),
            MatchFold::Registered => None,
        };
        if let Some(next) = next {
            // The answer is still paged: ask this matchmaker for the rest.
            // Nothing counts toward the quorum until its last page lands.
            let request = phase_request(self.config.id, m, matchmakers.generation);
            self.pending_match_requests
                .push((matchmaker, request.paged_from(next)));
            return MatchStep::Paged { next };
        }
        let m = self.matchmaking.as_mut().expect("the phase is still open");
        let registered = m.registered();
        if !m.quorum_held(matchmakers) {
            return MatchStep::Registered {
                remaining: m.remaining(matchmakers),
            };
        }
        let quorum = m.quorum_held(matchmakers);
        let (prior, abandonable) = (m.prior(), m.abandonable());
        let watermark = m.watermark();
        let behind: Vec<MatchmakerId> = m.behind().collect();
        let disagreements = m.disagreements();
        let config = m.config().clone();
        // The matchmaking → Phase 1 boundary. The registered quorum is
        // restated here, at the one place Phase 1 can open on a matchmaker
        // deployment.
        assert!(
            quorum,
            "Phase 1 opens only once a matchmaker quorum registered the ballot"
        );
        // `H_b` is the paper's: every configuration that a matchmaker quorum
        // registered above the watermark, whoever registered it (MMP §3.2).
        // Phase 1 runs on a quorum of each, so a member that this node's
        // driver did not admit yet joins the pool: the campaign must
        // address it. A node that the matchmakers hold retired is never in
        // `H_b` above the floor (the retirement check, tombstones).
        let before = self.pool.len();
        self.pool
            .extend(prior.iter().flat_map(|c| c.members().iter().copied()));
        self.pool.sort_unstable();
        self.pool.dedup();
        probe!(
            sometimes,
            self.pool.len() > before,
            "matchmaking: a campaign's prior configuration grows the pool"
        );
        assert!(
            prior.iter().all(|c| self.pooled_all(c)),
            "every prior configuration is drawn from the node pool"
        );
        self.matchmaking = None;
        self.pass_floor_on(watermark, &behind);
        if self.role == NodeRole::Leader {
            // A leader's move (MMP §4.4): the next step of its ballot is
            // registered, and no ballot lies between them. Its promise still
            // sits at its ballot (`assert_leader_invariants`): a later
            // ballot ends the move before it gets here.
            assert!(
                self.acceptor.promised() == self.ballot,
                "a move completes with the leader's promise at its ballot"
            );
            self.bypass_phase1(config, &prior);
        } else {
            self.start_phase1(config, prior.clone(), abandonable);
            // The boundary crossed: Phase 1 is open, or already won.
            assert!(
                self.role != NodeRole::Follower,
                "a completed matchmaking campaigns on"
            );
        }
        MatchStep::Completed {
            prior,
            watermark,
            registered_by: registered,
            disagreements,
        }
    }

    /// One matchmaker's answer to an open retirement check (#1002 (retire
    /// fence gaps)): no registration at or above the floor names this node
    /// (`named` is `None`), and the matchmaker recorded it as retired. Once
    /// every matchmaker of the set agreed, under a belief bound to the floor
    /// that leaves this node outside, the check is done
    /// (`registrations_checked`, leg 6 of [`ColocatedNode::may_retire`]). A
    /// registration named instead ends the check: the fence rose to it, so
    /// the node may not retire on this floor.
    ///
    /// Only an answer that echoes the check's floor (`retiring`) answers
    /// the check. The tag alone does not tell: a check raises no durable
    /// scalar, so after a restart the node can draw the tag of a check of
    /// its earlier life on another floor, whose late answer agreed on that
    /// floor only (#1686 (stale probe answer as a retirement agreement)).
    fn fold_retire_answer(
        &mut self,
        matchmaker: MatchmakerId,
        tag: Ballot,
        named: Option<Ballot>,
        retiring: Ballot,
    ) {
        let me = self.config.id;
        let matchmakers = self.deployment_matchmakers().clone();
        let Some(check) = self.query.check_mut() else {
            return;
        };
        // `fold_check_answer` drops the answer of a matchmaker outside the
        // set in force: only a member of the set reaches here.
        assert!(
            matchmakers.contains(matchmaker),
            "a retirement check folds only a member's answer"
        );
        if check.tag() != tag || retiring != check.watermark() {
            return;
        }
        if named.is_some() {
            self.query.set_check(None);
            return;
        }
        check.agree(matchmaker, matchmakers.generation);
        let watermark = check.watermark();
        if !check.all_agreed(&matchmakers) {
            return;
        }
        // A check opens under a belief bound to its floor that leaves this
        // node outside, and every belief adopted since drops it
        // (`adopt_configuration`): the node is still outside on that floor.
        assert!(
            self.belief.since() == watermark,
            "an open check runs under the belief bound to its floor"
        );
        assert!(
            !self.belief.config().contains(me),
            "an open check runs with the node outside"
        );
        probe!(reachable, "gc: every matchmaker agreed the node may retire");
        self.registrations_checked = Some(watermark);
        // Durable: the driver may shut the node down on it, and a boot
        // reads it back.
        if !self.retire_mark.checked {
            self.retire_mark.checked = true;
            self.pending_writes
                .push(WriteOp::RetireMark(self.retire_mark));
        }
        self.query.set_check(None);
        assert!(
            self.registrations_checked
                .is_none_or(|checked| checked <= self.belief.since()),
            "a retirement is checked under a belief the node holds"
        );
    }

    /// A retirement check's answer named `named`, the highest registration at that
    /// matchmaker, at or above its watermark, whose configuration names this
    /// node (#1002 (retire fence gaps)): every later Phase 1 needs this
    /// node's promise until a floor above it is effective, so the
    /// registration fence rises to it. A late answer counts as well: a
    /// fence only ever gets stricter.
    fn hear_named(&mut self, named: Option<Ballot>) {
        let Some(named) = named else {
            return;
        };
        probe!(
            sometimes,
            named > self.registration_fence,
            "matchmaking: a probe answer names a registration that names the node"
        );
        self.fence_registration(named);
        assert!(
            self.registration_fence >= named,
            "a named registration is under the fence"
        );
    }

    /// A refusal that names a later matchmaker set, heard where no open
    /// tally counts it ([`ColocatedNode::on_match_reply`]). Only that naming
    /// counts; anything else is ignored. Two senders reach here:
    ///
    /// - A matchmaker of the pool **outside** the believed set, which a
    ///   campaign's re-ask asked (#858 (boot from the cached registry)). Its
    ///   `Generation` refusal counts while the campaign it answers is open,
    ///   as a member's refusal would: the campaign ends, and the node adopts
    ///   the set. A later set that names a
    ///   matchmaker outside this node's pool is one it cannot reach yet: its
    ///   pool grows from the registry fold, and a later re-ask counts it
    ///   then.
    /// - A **member** of the believed set, after the campaign it answers
    ///   was abandoned: the refusal that leaves no quorum ends the campaign,
    ///   so a later one that names a chosen successor (`Stopped` or
    ///   `Generation`) would otherwise be lost. It counts while the node is
    ///   a follower (so no campaign is open). Without it, a member of the believed
    ///   set that is not yet active (`Inactive`) or stopped with no
    ///   successor known (`Stopped { successor: None }`) can answer first on
    ///   every campaign, and the one member that moved on is never heard:
    ///   the node campaigns at a frozen set forever.
    fn fold_late_successor(
        &mut self,
        matchmaker: MatchmakerId,
        ballot: Ballot,
        answer: Answer,
    ) -> MatchStep {
        let Answer::Refused(refusal) = answer else {
            return MatchStep::Ignored;
        };
        let Some(successor) = refusal.successor().cloned() else {
            return MatchStep::Ignored;
        };
        let believed = self.deployment_matchmakers().generation;
        if self.deployment_matchmakers().contains(matchmaker) {
            // A follower holds no matchmaking phase and no election
            // (`assert_role_invariants`).
            if self.role != NodeRole::Follower {
                return MatchStep::Ignored;
            }
            if !self.learn_matchmakers(&successor) {
                return MatchStep::Ignored;
            }
            probe!(
                reachable,
                "node: a late refusal moves the matchmaker belief"
            );
            assert!(
                self.deployment_matchmakers().generation > believed,
                "a late refusal moves the belief forward"
            );
            assert!(
                self.role == NodeRole::Follower,
                "a late refusal leaves a follower"
            );
            assert!(
                self.matchmaking.is_none(),
                "a late refusal opens no campaign"
            );
            return MatchStep::Superseded { set: successor };
        }
        let later = matches!(refusal, MatchRefusal::Generation { .. })
            && successor.generation > believed
            && successor
                .members()
                .iter()
                .all(|m| self.matchmaker_pool.binary_search(m).is_ok());
        let campaigning = self
            .matchmaking
            .as_ref()
            .is_some_and(|m| m.ballot() == ballot);
        let pooled = self.matchmaker_pool.binary_search(&matchmaker).is_ok();
        if !(later && campaigning && pooled) {
            return MatchStep::Ignored;
        }
        probe!(
            reachable,
            "node: a campaign learns a later set from outside its set"
        );
        let step = self.fold_refusal(refusal);
        assert!(
            matches!(step, MatchStep::Superseded { .. }),
            "a later generation from the pool moves the belief"
        );
        step
    }

    /// A member's refusal of the open campaign (#1677 (wait for f + 1
    /// `MatchB`)).
    ///
    /// MMP §3.2, Algorithm 1: a matchmaker ignores a stale `MatchA`, and the
    /// proposer waits for f + 1 `MatchB`. So a refusal counts as no answer:
    /// the campaign goes on while the matchmakers that did not refuse can
    /// still make a quorum, and ends only once they cannot. A refusal still
    /// raises the round floor at once, so the next campaign opens above it.
    ///
    /// A refusal that names a later matchmaker set ends the campaign at once:
    /// the set it addresses was replaced, and a frozen generation never
    /// completes it (`learn_matchmakers`).
    ///
    /// A refusal that names a retired node, this one included, is no
    /// answer like any other: a retirement is final, and a removed node id
    /// is never booked again (`301b57d:specs/tla/retire-fence`, `Rebook = FALSE`).
    /// A belief that still names a retired node is stale, and the campaign
    /// on it ends once no quorum of the matchmakers can take it. The node
    /// picks no other configuration itself: the journal controller gives it
    /// a registered one (`adopt_registered`, rule 1b of `paros-controller`).
    fn fold_campaign_refusal(
        &mut self,
        matchmaker: MatchmakerId,
        refusal: MatchRefusal,
    ) -> MatchStep {
        self.raise_round_floor(&refusal);
        if refusal
            .successor()
            .is_some_and(|set| self.accepts_matchmakers(set))
        {
            return self.fold_refusal(refusal);
        }
        if self.matchmaking.is_none() {
            return MatchStep::Ignored;
        }
        if let MatchRefusal::Released {
            newest: Some((ballot, config)),
            ..
        } = &refusal
        {
            // The refusal teaches the configuration in use above the floor
            // (Pierre, 2026-12-15): the next campaign registers it.
            self.store_released(*ballot, config.clone());
        }
        let Some(matchmakers) = self.matchmakers.as_ref() else {
            return MatchStep::Ignored;
        };
        let Some(matchmaking) = self.matchmaking.as_mut() else {
            return MatchStep::Ignored;
        };
        matchmaking.refuse(matchmaker);
        if matchmaking.quorum_reachable(matchmakers) {
            probe!(
                reachable,
                "matchmaking: a refusal counts as no answer while a quorum can still answer"
            );
            return MatchStep::Ignored;
        }
        probe!(
            reachable,
            "matchmaking: a campaign ends once the matchmakers that did not refuse cannot make a quorum"
        );
        self.fold_refusal(refusal)
    }

    /// Raise the round floor that the next campaign opens above, from what a
    /// refusal reports.
    fn raise_round_floor(&mut self, refusal: &MatchRefusal) {
        match refusal {
            MatchRefusal::Stale { highest } => {
                // The next campaign opens above the round that
                // refused this one (see `round_floor`).
                self.round_floor = self.round_floor.max(highest.round);
            }
            MatchRefusal::BelowWatermark { watermark } => {
                // A collected round is never campaigned again: the
                // next one opens above the floor (#123 — a
                // partitioned leader that outlived a GC recovers by
                // campaigning higher).
                self.round_floor = self.round_floor.max(watermark.round);
            }
            MatchRefusal::Released { watermark, newest } => {
                // The next campaign registers the kept configuration, so
                // it opens above its registration and above the floor.
                let newest = newest
                    .as_ref()
                    .map_or(Ballot::zero(), |(ballot, _)| *ballot);
                self.round_floor = self.round_floor.max(watermark.round).max(newest.round);
            }
            MatchRefusal::Stopped { .. }
            | MatchRefusal::Generation { .. }
            | MatchRefusal::Inactive
            | MatchRefusal::Retired { .. } => {}
        }
    }

    /// The refusal half of [`ColocatedNode::on_match_reply`]: raise the round floor
    /// the next campaign opens above, adopt a chosen successor set when the
    /// refusal names one, and abandon the campaign either way.
    fn fold_refusal(&mut self, refusal: MatchRefusal) -> MatchStep {
        self.raise_round_floor(&refusal);
        // `learn_matchmakers` takes only a set later than the believed one.
        let successor = refusal.successor().cloned();
        self.become_follower(None);
        if matches!(
            refusal,
            MatchRefusal::Stopped { .. } | MatchRefusal::Generation { .. } | MatchRefusal::Inactive
        ) {
            self.next_campaign = NextCampaign::OnNewSet;
        }
        // The campaign is abandoned whole.
        assert!(
            self.matchmaking.is_none(),
            "a refused campaign leaves no matchmaking"
        );
        assert!(
            self.role == NodeRole::Follower,
            "a refused campaign steps down"
        );
        match successor {
            Some(set) if self.learn_matchmakers(&set) => MatchStep::Superseded { set },
            _ => MatchStep::Refused(refusal),
        }
    }
    /// The matchmaker set this node believes authoritative (#125): the
    /// bootstrap set at generation 0 until a later one is learned. `None` on
    /// plain Multi-Paxos, which names no matchmakers at all.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn matchmaker_set(&self) -> Option<&MatchmakerSet> {
        // The `None` arm: exactly the plain deployment names no set.
        assert!(
            self.matchmakers.is_some() == self.config.has_matchmakers(),
            "a matchmaker set is believed exactly on a matchmaker deployment"
        );
        self.matchmakers.as_ref()
    }

    /// The matchmaker set of a matchmaker deployment, for the matchmaker-plane
    /// paths — a campaign's registration, a GC campaign, a match reply — that
    /// only ever open where [`Config::has_matchmakers`] holds
    /// (`assert_deployment_invariants` couples the two).
    ///
    /// # Panics
    ///
    /// On a plain deployment: reaching a matchmaker-plane path there is a
    /// programmer error.
    pub(super) fn deployment_matchmakers(&self) -> &MatchmakerSet {
        assert!(
            self.config.has_matchmakers(),
            "the matchmaker plane runs only on a matchmaker deployment"
        );
        self.matchmakers
            .as_ref()
            .expect("the matchmaker plane runs only on a matchmaker deployment")
    }

    /// Whether `set` is a matchmaker set that [`Self::learn_matchmakers`]
    /// would take: later than the believed one, and inside the pool.
    fn accepts_matchmakers(&self, set: &MatchmakerSet) -> bool {
        let Some(believed) = self.matchmakers.as_ref() else {
            return false;
        };
        // Wire hygiene: a set naming a matchmaker outside the pool is not one
        // this deployment can reach; ignore it whole.
        set.generation > believed.generation
            && set
                .members()
                .iter()
                .all(|m| self.matchmaker_pool.binary_search(m).is_ok())
    }

    /// Adopt `set` as the authoritative matchmaker set if it is a strictly
    /// later generation than the one believed (#125): a refusal naming a
    /// successor, a reconfiguration this node's driver completed, or a reply
    /// from a later generation. An open matchmaking against the superseded
    /// set is abandoned, the retired nodes heard from the superseded set are
    /// forgotten, a pending GC tally starts over, an open retirement check
    /// asks the new set its floor again on a fresh tag (while legs 1 to 5
    /// of [`ColocatedNode::may_retire`] still hold),
    /// and a plain deployment never moves (it has no generation to move).
    /// Returns whether the belief moved.
    ///
    /// A campaign that a handover of the matchmakers stopped, before this
    /// call or in it, opens again at the new set after `SOON_TICKS`
    /// (`NextCampaign`): a stopped set registers no ballot, so the campaign
    /// could not win, whoever else campaigns. If the members of the new set
    /// do not serve it yet, that campaign ends too, and the next one waits
    /// the election timeout.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, generation = set.generation.0)))]
    pub fn learn_matchmakers(&mut self, set: &MatchmakerSet) -> bool {
        self.assert_landed();
        if !self.accepts_matchmakers(set) {
            return false;
        }
        self.matchmakers = Some(set.clone());
        // The new set holds only the completed retirements (M2): a record
        // that a member of the old set reported may be gone. The next
        // refusals teach the records that crossed.
        self.retired_heard = RetiredHeard::default();
        // A retirement check needs every matchmaker of one set to agree, so
        // the check of the old set ends, and the same floor is asked of the
        // new set on a fresh tag, as a driver's next call would ask it.
        // Without it, a set that moves faster than the operator comes back
        // ends every check before the last matchmaker agrees.
        let checking = self.query.retire().map(RetireCheck::watermark);
        self.query.forget();
        let stopped = self.next_campaign == NextCampaign::OnNewSet || self.matchmaking.is_some();
        if self.matchmaking.is_some() {
            // The registrations collected so far were for a replaced
            // generation; a stopped quorum will never complete them.
            self.become_follower(None);
        }
        if stopped {
            probe!(
                reachable,
                "matchmaking: a campaign that a handover stopped opens again soon"
            );
            self.next_campaign = NextCampaign::Soon;
            self.election_elapsed = 0;
        }
        self.reset_gc_for_generation();
        // The belief moved forward to exactly the set handed in.
        assert!(
            self.matchmakers
                .as_ref()
                .is_some_and(|m| m.generation == set.generation),
            "a learned set is the believed generation"
        );
        assert!(
            self.matchmaking.is_none(),
            "no registration survives a generation change"
        );
        self.assert_invariants();
        if let Some(watermark) = checking
            && self.check_retirement(watermark)
        {
            probe!(
                reachable,
                "gc: a retirement check moves to a later matchmaker set"
            );
        }
        true
    }
}
