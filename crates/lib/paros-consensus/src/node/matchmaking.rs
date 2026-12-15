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
//! # The effective configuration is a registration fact, not a chosen value
//!
//! This is the one place the protocol's notion of "the configuration in
//! force" is decided, and it is **not** a value chosen by Paxos. A
//! configuration becomes authoritative the moment a leader's
//! *reconfiguration* registration ([`crate::matchmaker::Registration::reconfiguration`])
//! has landed at a **matchmaker quorum** — before, and independently of,
//! any Phase 1 or Phase 2 the new acceptor set ever completes. From then on,
//! quorum intersection puts that record in every later campaign's histories,
//! and the effective configuration every ordinary campaign must register is
//! the **highest-ballot reconfiguration registration** those histories name
//! (`Matchmaking::effective`, `Matchmaking::stale_belief`). Three
//! consequences a reader must not miss:
//!
//! - **Durability is the matchmaker quorum's**, not the acceptors'. A
//!   `Reconfigure` acked `accepted: true` has *started*; it is guaranteed to
//!   be honored once its matchmaking completed at a quorum, and may be lost
//!   before that like any proposal short of a quorum.
//! - **Two reconfigurations may overlap.** With `R1 -> C1` and `R2 -> C2`
//!   both registered, `R1` may still finish its Phase 1 and lead briefly
//!   under `C1` while `C2` is already the highest registration; `R2`'s
//!   Phase 1 covers `C1` (it is in `H_b`), so nothing chosen under `C1` is
//!   lost, and every later ordinary campaign registers `C2`. Paxos safety is
//!   the acceptors' quorums; configuration monotonicity is the matchmakers'.
//! - **Beliefs never count.** An ordinary campaign's registration is what
//!   the candidate believed, possibly stale, possibly abandoned; only the
//!   flagged records decide, which is what keeps two stale candidates from
//!   re-adopting each other's beliefs forever.
//!
//! GC (#123) collects the flagged *record* like any other: the floor is a
//! leader's own ballot and rises over it as soon as an ordinary leader
//! campaigns above it. What it must never forget is the **fact**, which is
//! why every matchmaker also holds the effective configuration as a durable
//! monotone scalar the watermark does not touch
//! ([`crate::matchmaker::MatchmakerHardState::effective`]) and reports it beside every
//! history. `Matchmaking::fold` takes the maximum of the two, so a campaign
//! whose replies show an empty history still learns the configuration in
//! force (review finding P1: without the scalar, an ordinary leader's GC
//! erased it and a rebooted candidate was elected under the superseded
//! configuration).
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
//!   configuration this node believes is in force, and a node that was down
//!   or partitioned through a reconfiguration believes an old one. The ledger
//!   distinguishes a **reconfiguration** registration (a leader's explicit
//!   change, [`crate::matchmaker::Registration::reconfiguration`]) from a candidate's
//!   belief, and the highest-ballot reconfiguration the quorum's histories
//!   name is the **effective configuration**. When it differs from the one an
//!   ordinary campaign just registered, the candidate abandons the campaign,
//!   adopts it, and re-campaigns — so a leader change can never quietly
//!   reinstate a superseded configuration. Beliefs never trigger this:
//!   "adopt the newest *registration*" made two candidates re-adopt each
//!   other's abandoned beliefs and flip-flop forever, while reconfiguration
//!   requests are monotone by ballot and never manufactured by a campaign.
//!   Its abandoned registration stays in the registry and is honored by every
//!   later leader's Phase 1 (nothing was ever accepted at it, but the registry
//!   cannot know that); GC retires it later (#123), the flagged one
//!   included — the effective configuration outlives its record as the
//!   durable scalar every `Registered` reply reports
//!   ([`crate::matchmaker::MatchmakerHardState::effective`]).
//! - **A membership probe** (#173) is the one matchmaker round trip that is
//!   not a campaign: a node whose belief is only the bootstrap default asks
//!   a quorum for the effective configuration and registers nothing
//!   ([`crate::matchmaking::MembershipProbe`], `probe_membership`). Its
//!   requests and answers share this wire, tagged by a round every later
//!   campaign opens above; its refusals fold like a campaign's.
//! - **Lost replies** are the driver's business: [`super::ColocatedNode::resend_matchmaking`]
//!   re-queues the request for every matchmaker that has not answered, and
//!   skipping the call is always safe — the matchmaker answers a repeated
//!   request idempotently from its retained history, and the election
//!   timeout asks every matchmaker that has not answered again. The clock
//!   never abandons a campaign: only a refusal or a higher ballot does.

use super::{Ballot, BeliefSource, ColocatedNode, NodeId, NodeRole};
use crate::collector::GcStep;
use crate::contract::WriteOp;
use crate::contract::write::{Bound, StoredConfig};
use crate::matchmaker::{
    FromMatchmaker, MatchOutcome, MatchRefusal, MatchReply, MatchRequest, ReconfigureReply,
    RegistrationKind,
};
use crate::matchmaking::{MatchFold, Matchmaking, MembershipProbe, RegisteredPage};
use crate::membership::{AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet};

/// What one matchmaker answer did to the node, returned by
/// [`super::ColocatedNode::step_matchmaker`] so the driver can report the
/// transition it caused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MatchmakerStep {
    /// What a matchmaking reply did to the campaign or the probe.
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
    /// The quorum's histories named a reconfiguration to a configuration
    /// other than the one this ordinary campaign registered: the belief was
    /// stale. The campaign is abandoned, the effective configuration adopted
    /// as this node's belief, and the next campaign registers it.
    StaleConfiguration {
        /// The ballot the effective configuration was registered under.
        newest: Ballot,
    },
    /// One more matchmaker answered the open membership probe (#173), and
    /// the probe still waits for a quorum.
    ProbeAnswered,
    /// The quorum's answers name a configuration with a node outside this
    /// node's pool (#189: a node the deployment's registry admitted that this
    /// node has not heard of yet): the campaign (or the membership probe) is
    /// abandoned and this node is a follower again. The next one, once the
    /// pool has caught up, completes — a liveness cost, never a safety one.
    UnknownMember,
    /// A matchmaker quorum answered the membership probe and it closed: the
    /// node's belief is now heard — the effective configuration they named,
    /// or the bootstrap confirmed when they named none — and a node the
    /// belief names opened a campaign in the same call.
    ProbeClosed {
        /// The ballot the node's belief is bound to once the probe closed:
        /// the effective configuration adopted, or the newer one it already
        /// held; `None` while the belief is the bootstrap.
        effective: Option<Ballot>,
        /// Whether the belief now names this node (and a campaign opened).
        member: bool,
        /// How many distinct matchmakers answered the probe: a quorum of
        /// its set, which an observer judges apart from the probe's own
        /// predicate (#343).
        answered_by: usize,
    },
    /// A matchmaker answered a probe that had already closed with this node
    /// outside, naming a reconfiguration newer than the one the belief
    /// matches (#278): the node adopted it, and a node it names opened a
    /// campaign in the same call.
    ProbeLate {
        /// The ballot the node's belief is bound to after the answer.
        effective: Option<Ballot>,
        /// Whether the belief now names this node (and a campaign opened).
        member: bool,
    },
}

/// What one reply answers: a registration's page, a probe's effective
/// configuration, or a refusal of either.
enum Answer {
    Page(RegisteredPage),
    /// The effective configuration, the highest registration of either
    /// kind, the highest registration that names the asker (#1002 (retire
    /// fence gaps)), and the floor of the retirement check the probe asked,
    /// if any. The nodes the matchmaker holds retired are learned at
    /// arrival (`screen_retired`) and go no further.
    Probed(
        Option<(Ballot, AcceptorConfig)>,
        Option<(Ballot, AcceptorConfig)>,
        Option<Ballot>,
        Option<Ballot>,
    ),
    Refused(MatchRefusal),
}

/// Decode one reply into the answer the campaign or the probe folds.
fn split_reply(reply: MatchReply) -> (MatchmakerId, NodeId, Ballot, Answer, Vec<NodeId>) {
    let to = reply.to;
    let ballot = reply.ballot;
    let mut held = Vec::new();
    let answer = match reply.outcome {
        MatchOutcome::Probed {
            effective,
            latest,
            named,
            retiring,
            retired,
        } => {
            held = retired;
            Answer::Probed(effective, latest, named, retiring)
        }
        outcome => match RegisteredPage::from_outcome(outcome) {
            Some(Ok(page)) => Answer::Page(page),
            Some(Err(refusal)) => Answer::Refused(refusal),
            None => unreachable!("only a probe's answer decodes to no page"),
        },
    };
    (reply.matchmaker, to, ballot, answer, held)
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
    /// Re-queue the open matchmaking request toward every matchmaker that has
    /// not answered yet. A no-op on a node with no open matchmaking phase.
    ///
    /// **The driver is expected to call this on a steady cadence** while
    /// [`ColocatedNode::matchmaking_pending`] reports an open phase, so a request
    /// or reply the transport lost does not stall the campaign until the
    /// election timeout asks again (the timeout never abandons it).
    ///
    /// **Skipping a call is always safe.** Re-sending is pure optimization,
    /// exactly like [`ColocatedNode::resend_pending`]: the matchmaker answers a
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
        self.queue_probe_requests(false);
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
    /// believed set, as a probe's re-ask does (#858 (boot from the cached
    /// registry)). A node that heard a configuration naming it before it
    /// ever probed campaigns on the generation it booted with, and every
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
            m.ballot() == self.ballot,
            "a registration runs at the operating ballot"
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

    /// Queue the open membership probe's request toward every matchmaker
    /// that has not answered it. A no-op with no probe open.
    ///
    /// With `discover` (a re-ask: the believed generation gave no quorum
    /// over a whole election timeout) the probe also asks every matchmaker
    /// of the pool outside the believed set (#858 (boot from the cached
    /// registry)). A fresh incarnation believes the bootstrap generation,
    /// and every machine of it may be gone for good: only a matchmaker of
    /// a later generation can then name the set in force, by its
    /// `Generation` refusal ([`ColocatedNode::on_match_reply`]). Nothing
    /// else such a matchmaker answers counts.
    pub(super) fn queue_probe_requests(&mut self, discover: bool) {
        let Some(probe) = self.query.open() else {
            return;
        };
        let matchmakers = self.deployment_matchmakers();
        assert!(
            self.role == NodeRole::Follower,
            "only a follower probes its membership"
        );
        let queued = self.pending_match_requests.len();
        let mut request = MatchRequest::probe(
            self.config.id,
            probe.ballot(),
            probe.believed().clone(),
            matchmakers.generation,
        );
        // A probe a retirement check rides on asks whether this node may
        // retire (#1002 (retire fence gaps)).
        if let Some(check) = self
            .query
            .retire()
            .filter(|check| check.tag() == probe.ballot())
        {
            request = check.ask(request);
        }
        let mut asked: Vec<MatchmakerId> = probe.unanswered(matchmakers);
        let members = asked.len();
        if discover {
            asked.extend(
                self.matchmaker_pool
                    .iter()
                    .copied()
                    .filter(|m| !matchmakers.contains(*m)),
            );
            probe!(
                sometimes,
                asked.len() > members,
                "node: a probe asks the pool outside its set"
            );
        }
        for matchmaker in asked {
            self.pending_match_requests
                .push((matchmaker, request.clone()));
        }
        let matchmakers = self.deployment_matchmakers();
        assert!(
            self.pending_match_requests[queued..]
                .iter()
                .all(|(m, _)| matchmakers.contains(*m)
                    || discover && self.matchmaker_pool.binary_search(m).is_ok()),
            "a probe addresses its generation's matchmakers, or the pool on a re-ask"
        );
    }

    /// Open a membership probe (#173), or re-ask an open one: the election
    /// clock of a node whose belief is only the bootstrap default and that
    /// stores no configuration, or whose stored configuration no
    /// matchmaker quorum can take (#1692; see `on_check_leader`). The probe's tag is a round this node never
    /// campaigns at: it sits at the next campaign round and raises the round
    /// floor over it, so a late answer can never be mistaken for a later
    /// campaign's. Nothing is promised and nothing registered.
    pub(super) fn probe_membership(&mut self) {
        let me = self.config.id;
        // Preconditions: a follower on a matchmaker deployment, on a
        // belief it never heard or one that leaves it outside, with no
        // campaign open.
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment probes its membership"
        );
        if self.belief_source == BeliefSource::Heard {
            assert!(
                !self.belief.config().contains(me)
                    || self.quorum_refuses(self.belief.config())
                    || self.quorum_refuses(&self.campaign_config()),
                "a node re-probes a heard belief only from outside it, or when no matchmaker quorum can take it or the configuration it stores"
            );
        }
        assert!(
            self.role != NodeRole::Leader,
            "a probe never overlaps a leadership"
        );
        assert!(
            self.matchmaking.is_none(),
            "a probe never overlaps a campaign"
        );
        assert!(
            self.role == NodeRole::Follower,
            "a probe opens only on a follower"
        );
        if self.query.is_open() {
            // The clock is the probe's retry cadence, as it is a
            // matchmaking's: re-ask whoever has not answered, and the pool
            // outside the set (#858 (boot from the cached registry)).
            self.queue_probe_requests(true);
            return;
        }
        let Some(round) = self.next_campaign_round() else {
            return;
        };
        self.round_floor = self.round_floor.max(round);
        let tag = Ballot { round, node: me };
        // A fresh probe supersedes the closed one's late answers (#278).
        self.query
            .start(MembershipProbe::new(tag, self.belief.config().clone()));
        // An open check moves to the fresh tag: the matchmakers that agreed
        // to a retirement hold the node as retired already and agree again.
        if let Some(check) = self.query.retire().map(|check| check.retagged(tag)) {
            self.query.set_check(Some(check));
        }
        // The tag that fences the probe's answers is its own fresh round
        // (#269): an earlier probe's late answers never count toward it.
        assert!(
            self.query.open_tag() == Some(tag),
            "a probe is tagged by its own fresh round"
        );
        self.queue_probe_requests(false);
        // Every later campaign opens strictly above the probe's tag.
        assert!(
            self.round_floor >= round,
            "the round floor covers the probe's tag"
        );
        assert!(
            self.next_campaign_round().is_none_or(|next| next > round),
            "the next campaign opens above the probe's tag"
        );
    }

    /// Ask an open membership probe again once an election timeout passed
    /// since it was last asked, while this node follows a leader (#1002
    /// (retire fence gaps)): the leader's beats hold the election clock, so
    /// a retirement check whose answers were lost would never be asked
    /// again. With no leader the election clock re-asks it
    /// (`probe_membership`).
    pub(super) fn tick_probe(&mut self) {
        let open = self.query.is_open();
        if !open && self.query.retire().is_none() {
            self.query.reset_clock();
            return;
        }
        if self.leader.is_none() {
            return;
        }
        if self.query.tick_clock(self.election_timeout) {
            probe!(
                reachable,
                "matchmaking: a probe under a followed leader is asked again"
            );
            if open {
                self.queue_probe_requests(true);
            } else {
                self.queue_check_requests();
            }
        }
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment probes"
        );
    }

    /// Ask the open check whose probe closed again: the probe needed a
    /// quorum, the check needs every matchmaker (#1002 (retire fence gaps)).
    ///
    /// The members that did not agree get the check's question again. Every
    /// other matchmaker of the pool gets it too, as a probe's re-ask asks the
    /// pool outside its set (#858 (boot from the cached registry)): a member
    /// that never installs (`Inactive` for good) can hold the check forever,
    /// and only a matchmaker that a handover moved on can then name the set
    /// in force. A member that agreed answers with the refusal of a stopped
    /// or later generation, an outsider with a `Generation` refusal
    /// (`fold_check_successor`); a member that still serves agrees again,
    /// which counts once (#1734 (retire check stalls on an inactive
    /// matchmaker)). While a check stays stuck, each re-ask costs one message
    /// per matchmaker of the pool.
    fn queue_check_requests(&mut self) {
        let Some(check) = self.query.retire() else {
            return;
        };
        assert!(
            check.tag() != Ballot::zero(),
            "a check is asked again only on a probe's tag"
        );
        probe!(
            reachable,
            "gc: a retirement check asks the matchmakers that did not agree"
        );
        let matchmakers = self.deployment_matchmakers();
        let request = check.ask(MatchRequest::probe(
            self.config.id,
            check.tag(),
            self.belief.config().clone(),
            matchmakers.generation,
        ));
        let mut asked = check.unanswered(matchmakers);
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
        let queued = self.pending_match_requests.len();
        for matchmaker in asked {
            self.pending_match_requests
                .push((matchmaker, request.clone()));
        }
        assert!(
            self.pending_match_requests[queued..]
                .iter()
                .all(|(m, _)| self.matchmaker_pool.binary_search(m).is_ok()),
            "a check's re-ask addresses the matchmaker pool"
        );
    }

    /// Whether a matchmaking phase or a membership probe is open — the
    /// driver's cue to pace [`ColocatedNode::resend_matchmaking`], consulted
    /// only where a re-send can have an effect.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn matchmaking_pending(&self) -> bool {
        let pending = self.matchmaking.is_some() || self.query.is_open();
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
                self.role == NodeRole::Candidate,
                "only a candidate matchmakes"
            );
            assert!(
                m.ballot() == self.ballot,
                "a matchmaking runs at the operating ballot"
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
    ///   before that instant (invariant 1). An ordinary campaign whose
    ///   histories name a **reconfiguration** to a configuration other than
    ///   the one it registered abandons the campaign and adopts that
    ///   configuration instead — `StaleConfiguration`, the rule that keeps a
    ///   superseded configuration from being reinstated by a candidate that
    ///   missed the change (see [`crate::matchmaker::Registration`]).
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
    /// - A membership probe's answer (#173) is folded into the open probe
    ///   (`ProbeAnswered`, `ProbeClosed`); one that arrives after the probe
    ///   closed with this node outside is folded on its own (`ProbeLate`,
    ///   #278).
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, matchmaker = reply.matchmaker.0, round = reply.ballot.round)))]
    pub(crate) fn on_match_reply(&mut self, reply: MatchReply) -> MatchStep {
        self.assert_landed();
        let generation = reply.generation;
        let (matchmaker, to, ballot, answer, held) = split_reply(reply);
        if self.matchmakers.is_none() {
            return MatchStep::Ignored;
        }
        if to != self.config.id {
            return MatchStep::Ignored;
        }
        let answer = self.screen_retired(matchmaker, answer, &held);
        if let Some(step) = self.fold_check_successor(matchmaker, ballot, &answer) {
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
        if self.query.closed_tag() == Some(ballot) {
            let step = self.fold_closed_probe_answer(matchmaker, ballot, answer);
            self.assert_invariants();
            return step;
        }
        if self.query.open_tag() == Some(ballot) {
            let step = self.fold_open_probe_answer(matchmaker, ballot, answer);
            self.assert_invariants();
            return step;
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
            // A probe's answer at a campaign's ballot: never asked for.
            Answer::Probed(..) => MatchStep::Ignored,
        };
        // Post-step restatements of invariants 1 and 4: a refused campaign
        // left nothing Phase-1-shaped behind, and a completed one
        // closed the matchmaking phase before opening Phase 1.
        match &step {
            MatchStep::Refused(_)
            | MatchStep::StaleConfiguration { .. }
            | MatchStep::Superseded { .. } => {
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
            MatchStep::UnknownMember => {
                assert!(
                    self.matchmaking.is_none(),
                    "a campaign that met an unknown member is closed"
                );
                assert!(
                    !self.query.is_open(),
                    "a probe that met an unknown member is closed"
                );
            }
            MatchStep::Registered { .. }
            | MatchStep::Paged { .. }
            | MatchStep::Ignored
            | MatchStep::ProbeAnswered
            | MatchStep::ProbeClosed { .. } => {}
            MatchStep::ProbeLate { .. } => {
                unreachable!("a late probe answer is folded before any campaign");
            }
        }
        self.assert_invariants();
        step
    }

    /// A `Generation` refusal at the tag of an open retirement check whose
    /// probe closed, from a matchmaker of the pool, that names a later set:
    /// the node learns the set, which ends the check, and the next
    /// [`ColocatedNode::check_retirement`] asks the new set (#1734 (retire
    /// check stalls on an inactive matchmaker)). This is how an outsider
    /// names the set in force, as for a probe (#858 (boot from the cached
    /// registry)): it serves no other generation than its own, so nothing
    /// else it answers counts. A member that a handover moved on answers the
    /// same refusal. Every other refusal of a member goes to the closed
    /// probe's fold. `None` leaves the answer to the other folds.
    fn fold_check_successor(
        &mut self,
        matchmaker: MatchmakerId,
        ballot: Ballot,
        answer: &Answer,
    ) -> Option<MatchStep> {
        if self.query.open_tag() == Some(ballot) {
            return None;
        }
        self.query.retire().filter(|check| check.tag() == ballot)?;
        let Answer::Refused(MatchRefusal::Generation { current: set }) = answer else {
            return None;
        };
        // Wire input: a matchmaker outside the pool is not one this
        // deployment asked.
        if self.matchmaker_pool.binary_search(&matchmaker).is_err() {
            return None;
        }
        let believed = self.deployment_matchmakers().generation;
        let set = set.clone();
        if !self.learn_matchmakers(&set) {
            return None;
        }
        probe!(
            reachable,
            "gc: a check learns a later set from a Generation refusal"
        );
        assert!(
            self.deployment_matchmakers().generation > believed,
            "a check's refusal moves the belief forward"
        );
        assert!(self.query.retire().is_none(), "a later set ends the check");
        Some(MatchStep::Superseded { set })
    }

    /// Learn from a refusal that a matchmaker holds a node retired, and drop
    /// from a probe's answer an effective configuration that no matchmaker
    /// quorum can take by what was heard (#1692 (no leader after a check of
    /// a named node), `retired_heard`). A refusal is learned whatever it
    /// answers, late or from outside the set: a matchmaker never drops a
    /// node it holds retired, so the fact stays true. The answer counts as before: only its
    /// effective configuration is gone, as from a matchmaker that holds no
    /// reconfiguration.
    ///
    /// A probe answer names the nodes it holds retired among those of the
    /// belief, `effective` and `latest` (`held`): they are learned first,
    /// so that the answer is screened by what it taught. A node outside
    /// its belief never campaigns on it and hears no refusal; without
    /// these, it would keep a belief that no matchmaker quorum takes while
    /// the members of that belief fall back to a configuration that leaves
    /// them outside, and no node would campaign again.
    fn screen_retired(
        &mut self,
        matchmaker: MatchmakerId,
        answer: Answer,
        held: &[NodeId],
    ) -> Answer {
        probe!(
            sometimes,
            !held.is_empty() && !self.belief.config().contains(self.config.id),
            "matchmaking: an outsider's probe answer names a retired node"
        );
        for node in held {
            self.retired_heard.hear(matchmaker, *node);
        }
        match answer {
            Answer::Refused(MatchRefusal::Retired { node }) => {
                self.retired_heard.hear(matchmaker, node);
                Answer::Refused(MatchRefusal::Retired { node })
            }
            Answer::Probed(effective, latest, named, retiring) => Answer::Probed(
                self.unretired(effective),
                // Wire input: a registration that names a node outside
                // this pool is never a fallback (the #189 guard).
                latest.filter(|(_, config)| {
                    config.is_drawn_from(&self.pool) && !self.quorum_refuses(config)
                }),
                named,
                retiring,
            ),
            // A campaign's phase skips such a configuration itself
            // (`Matchmaking::skipping`), in the history and the scalar.
            answer @ (Answer::Page(_) | Answer::Refused(_)) => answer,
        }
    }

    /// `effective`, unless it names a node this node heard held retired.
    fn unretired(
        &self,
        effective: Option<(Ballot, AcceptorConfig)>,
    ) -> Option<(Ballot, AcceptorConfig)> {
        let named_retired = effective
            .as_ref()
            .is_some_and(|(_, config)| self.quorum_refuses(config));
        probe!(
            sometimes,
            named_retired,
            "matchmaking: a probe skips a config naming a retired node"
        );
        effective.filter(|_| !named_retired)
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
    /// either adopt an effective configuration this campaign is stale against
    /// or hand `H_b` to Phase 1.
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
        // Wire hygiene at the matchmaking → Phase 1 boundary (#189): a
        // configuration the histories name — the effective one or any prior
        // one — must be one this node can run. One naming a node outside the
        // pool (admitted by the registry, not yet by this node) abandons the
        // campaign rather than acting on it.
        let unknown = |c: &AcceptorConfig, pool: &[NodeId]| !c.is_drawn_from(pool);
        if m.quorum_held(matchmakers)
            && (m
                .stale_belief()
                .is_some_and(|(_, c)| unknown(&c, &self.pool))
                || m.prior().iter().any(|c| unknown(c, &self.pool)))
        {
            probe!(
                reachable,
                "matchmaking: a campaign meets a configuration outside the pool"
            );
            self.matchmaking = None;
            self.become_follower(None);
            return MatchStep::UnknownMember;
        }
        // The campaign's twin of the probe floor (#278): a reconfiguration
        // at or below a leadership this node knows won is one that
        // leadership's matchmaking quorum missed (a registration refused as
        // stale by every matchmaker that registered the leadership, so held
        // by a minority), never in effect. Adopting it bound the members of
        // the configuration in force to a dead rotation that left them
        // outside, probing forever, while the rotation's members knew
        // better and did not lead: no leader for a 190 s tail (replay-main
        // 9491883622406273044 on 832b116, red on "cluster converged after
        // chaos"). Phase 1 still covers it: it stays in `prior`.
        // A reconfiguration the won leadership itself ran is no missed one:
        // that leadership honored it, so a belief other than its
        // configuration is the stale one, and keeping it would roll the
        // configuration back (replay-recipe 15215472214835945028
        // 214785:9323787021693807484 on f75260d: node 3 led round 44 under
        // the reconfiguration of round 37, then heard a round-45 campaign's
        // older belief and ran round 46 under it).
        let floor = self.probe_floor();
        let honored = self.belief.stored_basis().map(|basis| basis.config.clone());
        let m = self.matchmaking.as_mut().expect("the phase is still open");
        if !m.quorum_held(matchmakers) {
            MatchStep::Registered {
                remaining: m.remaining(matchmakers),
            }
        } else if let Some((newest, config)) = m.stale_belief().filter(|(newest, config)| {
            // At the floor itself the fact is the one the belief
            // matched or the won leadership's own: never a missed
            // reconfiguration, and only the honored one is kept.
            newest.cmp(&floor).is_gt() || honored.as_ref() == Some(config)
        }) {
            if newest <= floor {
                probe!(
                    reachable,
                    "matchmaking: a campaign adopts a reconfiguration its won leadership ran"
                );
            }
            // Stale belief: the quorum's histories name a
            // reconfiguration to a configuration other than the
            // one this ordinary campaign registered. Adopt the
            // effective configuration and abandon the campaign;
            // the next one registers it. Only *reconfiguration*
            // registrations count as facts here: the ledger also
            // records every candidate's belief, and "adopt the
            // newest registration" made two candidates re-adopt
            // each other's abandoned beliefs and flip-flop one
            // round per election timeout (seed
            // 7519660681720567139: 182 aborts, no leader for a
            // 50 s tail). A reconfiguration request is monotone
            // by ballot and never manufactured by a campaign, so
            // adopting the highest one cannot flip-flop — and
            // without it a candidate that missed a completed
            // reconfiguration could be elected under the
            // superseded configuration, rolling the cluster back
            // without anyone asking (review of #132).
            // The adoption binds this node to the reconfiguration's own
            // ballot, which may be *older* than the one it holds: a
            // reconfiguration campaign at 8 can complete its registration
            // after an ordinary leader at 10 was elected, and it is honored
            // by every later campaign regardless (intersection hands its
            // record to them). `acceptors_since` is therefore not monotone
            // here, unlike `learn_config`, and the membership fence keeps
            // the higher ballot it already recorded.
            self.adopt_configuration(config, newest);
            self.bind_fact(newest);
            self.become_follower(None);
            MatchStep::StaleConfiguration { newest }
        } else {
            // The history is `H_b`, the prior set Phase 1 must
            // cover. A belief that matches the effective
            // configuration (or predates any reconfiguration)
            // runs the leadership under what it registered.
            if m.stale_belief().is_some() {
                probe!(
                    reachable,
                    "matchmaking: a campaign keeps its belief over a reconfiguration below a won leadership"
                );
            }
            let (prior, abandonable) = (m.prior(), m.abandonable());
            let watermark = m.watermark();
            let disagreements = m.disagreements();
            let config = m.config().clone();
            // The matchmaking → Phase 1 boundary. The registered
            // quorum is restated here, at the one place Phase 1
            // can open on a matchmaker deployment.
            assert!(
                m.quorum_held(matchmakers),
                "Phase 1 opens only once a matchmaker quorum registered the ballot"
            );
            assert!(
                prior.iter().all(|c| self.pooled_all(c)),
                "every prior configuration is drawn from the node pool"
            );
            self.matchmaking = None;
            self.start_phase1(config, prior.clone(), abandonable);
            // The boundary crossed: Phase 1 is open, or already won.
            assert!(
                self.role != NodeRole::Follower,
                "a completed matchmaking campaigns on"
            );
            MatchStep::Completed {
                prior,
                watermark,
                registered_by: registered,
                disagreements,
            }
        }
    }

    /// The probe half of [`ColocatedNode::on_match_reply`] (#173): fold one
    /// matchmaker's effective configuration, and once a quorum answered,
    /// close the probe — adopt what they named when it is newer than the
    /// belief (or keep the belief, now confirmed) as a belief this node
    /// **heard**, and campaign at once if that belief names it.
    ///
    /// # Panics
    ///
    /// If the probe closes on a belief this node heard since it opened (a
    /// heard belief closes the probe itself).
    fn fold_probe_answer(
        &mut self,
        matchmaker: MatchmakerId,
        effective: Option<(Ballot, AcceptorConfig)>,
        latest: Option<(Ballot, AcceptorConfig)>,
    ) -> MatchStep {
        let me = self.config.id;
        let matchmakers = self.deployment_matchmakers().clone();
        let Some(probe) = self.query.open_mut() else {
            return MatchStep::Ignored;
        };
        if !probe.fold(matchmaker, effective, latest) {
            return MatchStep::Ignored;
        }
        if !probe.quorum_held(&matchmakers) {
            return MatchStep::ProbeAnswered;
        }
        let probe = probe.clone();
        let tag = probe.ballot();
        let answered_by = probe.answered_by();
        assert!(answered_by > 0, "a closed probe was answered by someone");
        self.query.end_open();
        // Each answer was screened at its arrival; a later answer of the
        // same probe may have taught more (`screen_retired`): the highest
        // configuration still open stands in for a dead one.
        let open = |config: &AcceptorConfig| !self.quorum_refuses(config);
        let effective = probe.highest_open(true, open);
        let latest = probe.highest_open(false, open);
        // The probe's twin of the campaign's guard (#189): an effective
        // configuration naming a node outside the pool is not adopted; the
        // belief stays the bootstrap default and the next election timeout
        // probes again, once the pool has caught up.
        if effective
            .as_ref()
            .is_some_and(|(_, c)| !c.is_drawn_from(&self.pool))
        {
            probe!(
                reachable,
                "matchmaking: a membership probe meets a configuration outside the pool"
            );
            // The probe ended with nothing kept: a retirement check that
            // rode on it ends too, and the next call asks again.
            self.query.drop_retire();
            return MatchStep::UnknownMember;
        }
        // A belief heard since the probe opened would have closed it
        // (`adopt_configuration`): what closes here is the belief it opened
        // on, the bootstrap default or a heard one leaving this node outside.
        if self.belief_source == BeliefSource::Heard {
            assert!(
                !self.belief.config().contains(me)
                    || self.quorum_refuses(self.belief.config())
                    || self.quorum_refuses(&self.campaign_config()),
                "a probe closes on a heard belief only from outside it, or when no matchmaker quorum can take it or the configuration it stores"
            );
        } else {
            assert!(
                self.belief.since() == Ballot::zero(),
                "a probe closes on a bootstrap belief bound to no ballot"
            );
        }
        let (adopted, member) = self.adopt_probed(effective, latest);
        // Postconditions: the probe is spent, the belief is heard, and a
        // campaign opened exactly when the belief names this node; one that
        // closed outside keeps its tag for the late answers (#278).
        assert!(!self.query.is_open(), "a closed probe leaves nothing open");
        assert!(
            self.belief_source == BeliefSource::Heard,
            "a closed probe's belief is heard"
        );
        if member {
            // A node the probe found inside retires from nothing.
            self.query.drop_retire();
        } else {
            self.query.close_outside(tag);
        }
        assert!(
            self.query.closed_tag().is_some() != member,
            "a probe keeps its tag exactly when it closed outside"
        );
        MatchStep::ProbeClosed {
            effective: adopted,
            member,
            answered_by,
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
    /// the check. The tag alone does not tell: a probe raises no durable
    /// scalar, so after a restart the node can draw the tag of a plain probe
    /// of its earlier life, whose late answer recorded nothing at the
    /// matchmaker (#1686 (stale probe answer as a retirement agreement)).
    fn fold_retire_answer(
        &mut self,
        matchmaker: MatchmakerId,
        tag: Ballot,
        named: Option<Ballot>,
        retiring: Option<Ballot>,
    ) {
        let me = self.config.id;
        let matchmakers = self.deployment_matchmakers().clone();
        let Some(check) = self.query.check_mut() else {
            return;
        };
        // `on_match_reply` hands an outsider's answer to
        // `fold_late_successor`: only a member of the set reaches here.
        assert!(
            matchmakers.contains(matchmaker),
            "a retirement check folds only a member's answer"
        );
        if check.tag() != tag || retiring != Some(check.watermark()) {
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

    /// A probe answer named `named`, the highest registration at that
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

    /// An answer at the tag of a probe that already closed: a late probe
    /// answer is folded (#278), a retirement check's agreement too;
    /// anything else at its tag answers nothing this node still asks.
    fn fold_closed_probe_answer(
        &mut self,
        matchmaker: MatchmakerId,
        tag: Ballot,
        answer: Answer,
    ) -> MatchStep {
        assert!(!self.query.is_open(), "a closed probe is no longer open");
        match answer {
            Answer::Probed(effective, _, named, retiring) => {
                self.hear_named(named);
                self.fold_retire_answer(matchmaker, tag, named, retiring);
                self.fold_late_probe_answer(effective)
            }
            // A matchmaker that a handover stopped names the later set: the
            // node learns it, and a retirement check asks that set.
            Answer::Refused(refusal) => match refusal.successor() {
                Some(set) if self.learn_matchmakers(set) => {
                    MatchStep::Superseded { set: set.clone() }
                }
                _ => MatchStep::Ignored,
            },
            Answer::Page(_) => MatchStep::Ignored,
        }
    }

    /// An answer at the tag of the open probe: its answer and the
    /// retirement check riding on it, or a refusal that ends it.
    fn fold_open_probe_answer(
        &mut self,
        matchmaker: MatchmakerId,
        tag: Ballot,
        answer: Answer,
    ) -> MatchStep {
        assert!(
            self.query.open_tag() == Some(tag),
            "the answer is at the open probe's tag"
        );
        match answer {
            Answer::Probed(effective, latest, named, retiring) => {
                self.hear_named(named);
                let step = self.fold_probe_answer(matchmaker, effective, latest);
                self.fold_retire_answer(matchmaker, tag, named, retiring);
                step
            }
            // A refusal is no answer (MMP §3.2, as for a campaign, #1677
            // (wait for f + 1 `MatchB`)): the probe waits while the
            // matchmakers that did not refuse can still make a quorum, so a
            // member that lags behind the set never holds a probe back. A
            // retirement check that rides on the probe needs every member,
            // so it ends at once, and the next `check_retirement` asks on a
            // fresh probe. A refusal that names a later set, or one that
            // leaves no quorum, ends the probe with nothing kept.
            Answer::Refused(refusal) => {
                self.query.drop_retire();
                let later = refusal
                    .successor()
                    .is_some_and(|set| self.accepts_matchmakers(set));
                let matchmakers = self.deployment_matchmakers().clone();
                if !later && let Some(probe) = self.query.open_mut() {
                    probe.refuse(matchmaker);
                    if probe.quorum_reachable(&matchmakers) {
                        self.raise_round_floor(&refusal);
                        probe!(
                            reachable,
                            "matchmaking: a refusal of a probe counts as no answer while a quorum can still answer"
                        );
                        return MatchStep::Ignored;
                    }
                }
                self.query.end_open();
                self.fold_refusal(refusal)
            }
            // A registration's page at a probe's tag: not an answer to
            // anything this node asked.
            Answer::Page(_) => MatchStep::Ignored,
        }
    }

    /// A matchmaker's answer to a probe that already **closed with this node
    /// outside** (#278): fold it as the probe would have, had it arrived
    /// before the quorum. A quorum is a minimum, not a maximum, and with
    /// fixed per-pair latencies the one matchmaker that holds a
    /// reconfiguration registered at a minority may answer last on every
    /// re-probe: a leader that died with its rotation at one matchmaker
    /// left the old members adopting it and the new members' quorums
    /// missing it, everyone outside, and nobody campaigned again. The hunt
    /// went red on "every node converges to the cluster's chosen prefix" and
    /// "cluster converged after chaos" without this fold.
    ///
    /// # Panics
    ///
    /// If the fold moves the belief backwards or leaves a member without a
    /// campaign (a programmer error, never an operating condition).
    fn fold_late_probe_answer(&mut self, effective: Option<(Ballot, AcceptorConfig)>) -> MatchStep {
        // A closed probe's tag is kept only while its node is an idle
        // follower outside the belief it heard: a campaign, a fresh probe
        // and an adopted belief each drop it (`assert_fact_invariants`). So
        // only the answer itself decides here.
        assert!(
            self.query.closed_tag().is_some() && self.role == NodeRole::Follower,
            "a late probe answer reaches an idle follower"
        );
        let floor = self.probe_floor();
        let newer = effective
            .as_ref()
            .is_some_and(|(ballot, _)| *ballot > floor);
        // The closing probe's #189 guard: a configuration naming a node this
        // pool has not admitted yet is not adopted.
        let drawn = effective
            .as_ref()
            .is_some_and(|(_, config)| config.is_drawn_from(&self.pool));
        // Wire input: an answer that cannot move the belief is ignored
        // whole.
        if !newer || !drawn {
            return MatchStep::Ignored;
        }
        let since = self.belief.since();
        let (adopted, member) = self.adopt_probed(effective, None);
        assert!(
            self.belief.since() >= since,
            "a late probe answer never moves a belief backwards"
        );
        if !member {
            assert!(
                self.role == NodeRole::Follower,
                "a late probe answer that leaves its node outside opens nothing"
            );
        }
        MatchStep::ProbeLate {
            effective: adopted,
            member,
        }
    }

    /// Adopt what a probe heard (#173, #278) and campaign when it names this
    /// node: the shared tail of a closing probe and a late answer. Only a
    /// reconfiguration above the [probe floor](ColocatedNode::probe_floor)
    /// moves the belief — never a comparison against `acceptors_since`,
    /// which may be the ballot of a campaign that never won and left this
    /// node outside (#278) — and the belief stays bound at least as high as
    /// it was, so no `Prepare` at or below the campaign it heard can flip it
    /// back. A re-probe whose quorum misses the one holder of the fact this
    /// node already matches moves nothing (#270). Returns the ballot the
    /// belief is bound to (`None`: the bootstrap) and whether it names this
    /// node.
    ///
    /// The belief is then `C_fact` bound to `max(fact, since)`, a pair no
    /// campaign ever registered when `since` was higher. What depends on the
    /// binding still holds: a probe runs from outside the belief it
    /// replaces, so this node was outside `C_since` too (`may_retire`'s
    /// legs 2 and 5), or from inside a belief that names a node held
    /// retired, and then the fence is at `since` already and no retirement
    /// runs on a floor bound to it. The membership fence only rises, and the
    /// read basis is judged against `since`, which never falls.
    ///
    /// A belief that no matchmaker quorum can take (#1692 (no leader
    /// after a check of a named node), `retired_heard`) falls back to what
    /// the probe found, below the matched fact too, but never below a
    /// leadership this node knows won: that leadership's configuration is
    /// in force at its ballot. When no answer names an effective one, it
    /// falls back to the configuration of the leadership it knows won;
    /// with none known (a node that restarted), to the highest
    /// registration of either kind that an answer names (`latest`: a
    /// campaign on a belief that won is one); else to the bootstrap. A
    /// fallback binds at the belief's ballot, so it never moves the belief
    /// backwards, and it matches no reconfiguration fact. When the
    /// fallback is dead too, the belief stays, and the next election
    /// timeout probes again.
    fn adopt_probed(
        &mut self,
        effective: Option<(Ballot, AcceptorConfig)>,
        latest: Option<(Ballot, AcceptorConfig)>,
    ) -> (Option<Ballot>, bool) {
        let me = self.config.id;
        let since = self.belief.since();
        let fact = self.belief_fact;
        let floor = self.probe_floor();
        assert!(floor >= fact, "the probe floor covers the matched fact");
        // A belief that no matchmaker quorum can take falls back to what
        // the probe found, below the matched fact too, never below a won
        // leadership (#1692 (no leader after a check of a named node)). The
        // answers dropped each configuration that names such a node
        // (`screen_retired`).
        let refused = self.quorum_refuses(self.belief.config());
        let dead = refused.then(|| self.belief.config().clone());
        let won = self
            .belief
            .stored_basis()
            .map_or(Ballot::zero(), |basis| basis.since);
        if let Some((ballot, config)) =
            effective.filter(|(ballot, _)| *ballot > floor || refused && *ballot >= won)
        {
            assert!(
                config.is_drawn_from(&self.pool),
                "a probe adopts only a configuration drawn from the pool"
            );
            self.adopt_configuration(config, ballot.max(since));
            self.bind_fact(ballot);
        } else if refused {
            // No effective configuration to fall back to: the
            // configuration of the leadership this node knows won, in force
            // at its ballot. With none known (a restart forgets it), the
            // highest registration a matchmaker holds: a campaign on a
            // belief that won is one. Else the bootstrap. A belief
            // registration may be a campaign that never won, so it never
            // comes before a leadership this node knows won.
            let fallback = self
                .belief
                .stored_basis()
                .map(|basis| basis.config.clone())
                .or_else(|| latest.map(|(_, config)| config))
                .unwrap_or_else(|| self.config.bootstrap());
            if !self.quorum_refuses(&fallback) {
                assert!(
                    fallback.is_drawn_from(&self.pool),
                    "a fallback is drawn from the pool"
                );
                self.adopt_configuration(fallback, since);
            }
        }
        probe!(
            sometimes,
            dead.as_ref()
                .is_some_and(|dead| dead != self.belief.config()),
            "matchmaking: a belief naming a retired node falls back"
        );
        // No newer fact: the belief stands — the bootstrap is the
        // configuration in force as far as any campaign could learn — and
        // this node heard so, and stores it (#1777 (campaign with the
        // stored configuration)): a restart campaigns with it.
        self.belief_source = BeliefSource::Heard;
        self.store_config(StoredConfig {
            bound: Bound::Heard(self.belief.since()),
            config: self.belief.config().clone(),
        });
        assert!(
            self.belief.since() >= since,
            "a probe never moves a belief backwards"
        );
        assert!(
            self.belief_fact >= fact || refused,
            "a probe never moves the matched fact backwards, but from a belief no matchmaker quorum can take"
        );
        let adopted = (self.belief.since() != Ballot::zero()).then_some(self.belief.since());
        let member = self.belief.config().contains(me);
        if member {
            self.open_campaign(RegistrationKind::Belief, self.belief.config().clone());
        }
        if self.next_campaign_round().is_some() {
            assert!(
                member == (self.role != NodeRole::Follower),
                "a probe that finds its node inside campaigns, and only then"
            );
        }
        (adopted, member)
    }

    /// The ballot a probe's reconfiguration must exceed to move this node's
    /// belief (#278): the fact the belief already matches, or the ballot of
    /// a leadership this node knows **won** (its read basis), whichever is
    /// higher. A won leadership's configuration is in force at its ballot,
    /// so a reconfiguration below it is either honored by it or one its
    /// matchmaking quorum missed, never in effect, and reviving it would
    /// finish a rotation nobody was told of. A campaign this node only
    /// promised counts for nothing here: it may never have won.
    pub(super) fn probe_floor(&self) -> Ballot {
        let won = self
            .belief
            .stored_basis()
            .map_or(Ballot::zero(), |b| b.since);
        let floor = self.belief_fact.max(won);
        assert!(
            floor >= self.belief_fact,
            "the probe floor covers the matched fact"
        );
        assert!(floor >= won, "the probe floor covers a won leadership");
        floor
    }

    /// A refusal that names a later matchmaker set, heard where no open
    /// tally counts it ([`ColocatedNode::on_match_reply`]). Only that naming
    /// counts; anything else is ignored. Two senders reach here:
    ///
    /// - A matchmaker of the pool **outside** the believed set, which a
    ///   probe's or a campaign's re-ask asked (#858 (boot from the cached
    ///   registry)). Its `Generation` refusal counts while the probe or the
    ///   campaign it answers is open, as a member's refusal would: the open
    ///   query ends, and the node adopts the set. A later set that names a
    ///   matchmaker outside this node's pool is one it cannot reach yet: its
    ///   pool grows from the registry fold, and a later re-ask counts it
    ///   then.
    /// - A **member** of the believed set, after the campaign it answers
    ///   was abandoned: the refusal that leaves no quorum ends the campaign,
    ///   so a later one that names a chosen successor (`Stopped` or
    ///   `Generation`) would otherwise be lost. It counts while the node is
    ///   a follower (so no campaign is open) with no probe open. Without it, a member of the believed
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
            if self.role != NodeRole::Follower || self.query.is_open() {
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
        let probing = self.query.open_tag() == Some(ballot);
        let campaigning = self
            .matchmaking
            .as_ref()
            .is_some_and(|m| m.ballot() == ballot);
        let pooled = self.matchmaker_pool.binary_search(&matchmaker).is_ok();
        if !(later && (probing || campaigning) && pooled) {
            return MatchStep::Ignored;
        }
        if probing {
            probe!(
                reachable,
                "node: a probe learns a later set from outside its set"
            );
        } else {
            probe!(
                reachable,
                "node: a campaign learns a later set from outside its set"
            );
        }
        self.query.end_open();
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
    /// is never booked again (`specs/tla/retire-fence`, `Rebook = FALSE`).
    /// A belief that still names a retired node is stale, and the campaign
    /// on it ends once no quorum of the matchmakers can take it.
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
        if let MatchRefusal::Retired { node } = refusal {
            matchmaking.refuse_retired(matchmaker, node);
        } else {
            matchmaking.refuse(matchmaker);
        }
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
    /// set is abandoned (the next election timeout re-campaigns against the
    /// new one), a pending GC tally starts over, an open retirement check
    /// ends (the next [`ColocatedNode::check_retirement`] asks the new set),
    /// and a plain deployment never moves (it has no generation to move).
    /// Returns whether the belief moved.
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
        // A membership probe tallies one generation's answers: the next
        // election timeout asks the new set afresh. A retirement check
        // needs every matchmaker of one set to agree, so it ends too, and
        // the next call asks the new set.
        self.query.end_open();
        self.query.drop_retire();
        if self.matchmaking.is_some() {
            // The registrations collected so far were for a replaced
            // generation; a stopped quorum will never complete them.
            self.become_follower(None);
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
        true
    }
}
