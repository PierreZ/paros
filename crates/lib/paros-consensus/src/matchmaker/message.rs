//! The matchmaker's **wire contract**: the matchmaking round trip
//! (`MatchRequest` / `MatchReply` and its refusals), the garbage-collection
//! pair (`GcRequest` / `GcAck`), and the five-step generation handover
//! (`ReconfigureRequest` / `ReconfigureReply`, each one outer struct
//! around the step it carries: `ReconfigurePurpose` / `ReconfigureOutcome`).
//!
//! [`ToMatchmaker`] and [`FromMatchmaker`] wrap them: one type for all that
//! reaches a matchmaker, and one for all that it answers.
//!
//! Types only. What a matchmaker *does* with them is
//! [`Matchmaker::step`](super::Matchmaker::step) and the generation machine
//! in [`super::generation`].

use std::collections::BTreeMap;

use super::{JournalRegistry, MatchmakerPhase, PendingBootstrap, Registration, RegistrationKind};
pub use crate::contract::write::Bound;
use crate::membership::{AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use crate::types::{Ballot, NodeId};

/// A proposer's matchmaking request: "register `config` for `ballot`, and tell
/// me every configuration registered below it" (the paper's `MatchA`), fenced
/// by the matchmaker generation the proposer believes authoritative.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MatchRequest {
    /// The requesting proposer.
    pub from: NodeId,
    /// The ballot to register under. One ballot has exactly one proposer, so
    /// `ballot.node` is the identity that keeps matchmakers from disagreeing.
    pub ballot: Ballot,
    /// The acceptor configuration the proposer intends to run `ballot` with
    /// (for a probe: the configuration it believes in force, which the
    /// matchmaker never records).
    pub config: AcceptorConfig,
    /// What the request asks for: a registration of a belief or of an
    /// operator's reconfiguration (see [`Registration`]), or a membership
    /// probe that registers nothing.
    pub purpose: MatchPurpose,
    /// The matchmaker generation the proposer addresses. A matchmaker not
    /// active for exactly this generation refuses with what it knows.
    pub generation: MatchmakerGeneration,
    /// The **history cursor**: where the answer's page should start.
    /// `None` asks for the first page, which begins at the matchmaker's own
    /// watermark; `Some(b)` continues a paged answer at `b`
    /// ([`MatchOutcome::Registered::next_from_ballot`]). A registry with
    /// more than [`REGISTRY_PAGE`](super::REGISTRY_PAGE) retained
    /// registrations would otherwise put its whole ledger in one message,
    /// exactly the unbounded reply the log's own `Promise` is paged to
    /// avoid.
    pub from_ballot: Option<Ballot>,
    /// What binds the configuration: the ballot of the leadership that ran
    /// a belief, or an owner's order. A matchmaker refuses a belief bound
    /// below its GC floor ([`MatchRefusal::Released`]).
    pub bound: Bound,
}

impl MatchRequest {
    /// A candidate's request to register its belief `config` under `ballot`
    /// at `generation`, as an owner's order ([`Bound::Order`]);
    /// [`MatchRequest::bound_at`] binds it to the ballot that ran it.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn new(
        from: NodeId,
        ballot: Ballot,
        config: AcceptorConfig,
        generation: MatchmakerGeneration,
    ) -> Self {
        let request = Self {
            from,
            ballot,
            config,
            purpose: MatchPurpose::Register(RegistrationKind::Belief),
            generation,
            from_ballot: None,
            bound: Bound::Order,
        };
        assert!(
            !request.purpose.is_reconfiguration(),
            "a belief is no reconfiguration"
        );
        assert!(
            request.from_ballot.is_none(),
            "a fresh request starts at the watermark"
        );
        request
    }

    /// A leader's request to register the reconfiguration to `config` under
    /// `ballot` at `generation` (see [`Registration`]).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn reconfigure(
        from: NodeId,
        ballot: Ballot,
        config: AcceptorConfig,
        generation: MatchmakerGeneration,
    ) -> Self {
        let request = Self {
            from,
            ballot,
            config,
            purpose: MatchPurpose::Register(RegistrationKind::Reconfiguration),
            generation,
            from_ballot: None,
            bound: Bound::Order,
        };
        assert!(
            request.purpose.is_reconfiguration(),
            "a reconfiguration is flagged"
        );
        assert!(
            request.from_ballot.is_none(),
            "a fresh request starts at the watermark"
        );
        request
    }

    /// The request that registers `config` under `ballot` at `generation`
    /// as `kind` says: [`MatchRequest::new`] for a belief,
    /// [`MatchRequest::reconfigure`] for a reconfiguration — the one place
    /// the node's wiring turns a campaign's [`RegistrationKind`] into its
    /// wire request, whether opening the campaign or re-asking a page.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn for_kind(
        kind: RegistrationKind,
        from: NodeId,
        ballot: Ballot,
        config: AcceptorConfig,
        bound: Bound,
        generation: MatchmakerGeneration,
    ) -> Self {
        let request = match kind {
            RegistrationKind::Belief => Self::new(from, ballot, config, generation).bound_at(bound),
            RegistrationKind::Reconfiguration => {
                Self::reconfigure(from, ballot, config, generation)
            }
        };
        assert!(
            request.purpose == MatchPurpose::Register(kind),
            "a request registers its kind"
        );
        request
    }

    /// A **membership probe** from `from` (#173): "which configuration is in
    /// force?", answered with the matchmaker's effective configuration and
    /// nothing else ([`MatchOutcome::Probed`]). It registers nothing, so it
    /// leaves no record a later campaign's `H_b` must cover; `ballot` only
    /// names the probe so its answers can be told apart, and `believed` is
    /// the configuration the prober holds, carried for observability.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn probe(
        from: NodeId,
        ballot: Ballot,
        believed: AcceptorConfig,
        generation: MatchmakerGeneration,
    ) -> Self {
        let request = Self {
            from,
            ballot,
            config: believed,
            purpose: MatchPurpose::Probe,
            generation,
            from_ballot: None,
            bound: Bound::Order,
        };
        assert!(request.purpose.is_probe(), "a probe registers nothing");
        request
    }

    /// The same probe, asking whether the prober may retire at the GC floor
    /// `watermark` ([`MatchPurpose::Retire`]).
    ///
    /// # Panics
    ///
    /// If the request is not a probe: only a probe is turned into a
    /// retirement check.
    #[must_use]
    pub(crate) fn retiring(mut self, watermark: Ballot) -> Self {
        assert!(
            self.purpose == MatchPurpose::Probe,
            "only a probe is turned into a retirement check"
        );
        self.purpose = MatchPurpose::Retire { watermark };
        assert!(
            self.purpose.is_probe(),
            "a retirement check registers nothing"
        );
        self
    }

    /// The same belief, bound as `bound` says ([`Bound`]).
    ///
    /// # Panics
    ///
    /// If the request registers no belief: only a belief is bound to an
    /// earlier ballot.
    #[must_use]
    pub(crate) fn bound_at(mut self, bound: Bound) -> Self {
        assert!(
            self.purpose == MatchPurpose::Register(RegistrationKind::Belief),
            "only a belief is bound to an earlier ballot"
        );
        self.bound = bound;
        self
    }

    /// The same request, asking for the page that starts at `from`: what a
    /// candidate re-asks with while a matchmaker's answer is still paged.
    #[must_use]
    pub(crate) fn paged_from(mut self, from: Ballot) -> Self {
        self.from_ballot = Some(from);
        self
    }
}

/// What a [`MatchRequest`] asks a matchmaker for.
///
/// A registration is the matchmaking phase proper; a probe is how a node
/// whose belief about the configuration in force is only the bootstrap
/// default (a reboot erased what it heard) learns what is in force before
/// it campaigns or skips on it (#173). The probe is its own purpose,
/// never a third [`RegistrationKind`]: nothing about it is ever registered,
/// and a ledger entry that could say "probe" would be a state no matchmaker
/// may hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum MatchPurpose {
    /// Register the configuration as the kind says, and answer with the
    /// history below the ballot ([`MatchOutcome::Registered`]).
    Register(RegistrationKind),
    /// Register nothing; answer with the effective configuration
    /// ([`MatchOutcome::Probed`]).
    Probe,
    /// A probe that asks whether the prober may retire at the GC floor
    /// `watermark` (#1002 (retire fence gaps), decided on 2026-11-12: every
    /// matchmaker of the set must agree). Answered as a probe. When no
    /// retained registration at or above `watermark` names the prober, the
    /// matchmaker first records it as **retired** for the journal,
    /// durably, and from then on refuses every registration that names it
    /// ([`MatchRefusal::Retired`]). Nothing is registered.
    Retire {
        /// The GC floor the prober retires on.
        watermark: Ballot,
    },
}

impl MatchPurpose {
    /// Whether this registers an operator's explicit change.
    #[must_use]
    pub fn is_reconfiguration(self) -> bool {
        matches!(self, Self::Register(kind) if kind.is_reconfiguration())
    }

    /// Whether this is a membership probe, a retirement check included:
    /// nothing is registered either way.
    #[must_use]
    pub(crate) fn is_probe(self) -> bool {
        matches!(self, Self::Probe | Self::Retire { .. })
    }

    /// The GC floor a retirement check asks about, `None` for anything
    /// else.
    #[must_use]
    pub fn retire_watermark(self) -> Option<Ballot> {
        match self {
            Self::Retire { watermark } => Some(watermark),
            Self::Register(_) | Self::Probe => None,
        }
    }
}

/// Why a matchmaker refused a request. Each variant carries enough for the
/// requester to make progress — the highest registered ballot, the watermark,
/// the set that superseded the one it addressed — exactly as
/// [`crate::Message::Nack`] carries `promised`. A ballot in a refusal is a
/// **diagnostic**, never trusted future-ballot input; a matchmaker set in a
/// refusal is a **chosen** one (a matchmaker only ever names a set it
/// activated or learned chosen), which is why a proposer may adopt it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum MatchRefusal {
    /// The requested ballot is not strictly above every registered ballot
    /// (frankenpaxos: `round <= acceptorGroups.lastKey`), or it names a ballot
    /// already registered with a *different* configuration.
    Stale {
        /// The highest ballot this matchmaker has registered.
        highest: Ballot,
    },
    /// The requested ballot sits below the GC watermark: its configuration was
    /// (or may have been) collected, so nothing below the floor may register.
    BelowWatermark {
        /// The matchmaker's current watermark.
        watermark: Ballot,
    },
    /// The addressed generation is frozen at this matchmaker: a successor is
    /// being chosen, or was chosen (`successor`), and nothing registers for
    /// it again. The proposer adopts the successor if named; else it asks
    /// again later. A node never finishes the handover: the owner of the
    /// matchmaker set does (#1766 (matchmaker failure: one owner), rule 3).
    Stopped {
        /// The chosen successor, if this matchmaker has learned it.
        successor: Option<MatchmakerSet>,
    },
    /// This matchmaker is active for a generation other than the addressed
    /// one: the proposer is stale (adopt `current` if it is higher) or ahead
    /// of a matchmaker that has not activated yet (never adopt a lower one).
    Generation {
        /// The set this matchmaker is active for.
        current: MatchmakerSet,
    },
    /// This matchmaker is not authoritative for any generation: a spare, or
    /// a proposed successor's member whose decree it has not learned.
    Inactive,
    /// The configuration names `node`, which this matchmaker allowed to
    /// retire from the journal (#1002 (retire fence gaps)): a later Phase 1
    /// could never have its promise. A candidate drops its campaign and
    /// learns the configuration in force elsewhere.
    Retired {
        /// The retired node the configuration names.
        node: NodeId,
    },
    /// The belief is bound below this matchmaker's GC floor, and the
    /// matchmaker keeps no registration of the same configuration
    /// ([`Bound`]). The candidate stores `newest`, the configuration of the
    /// highest registration the matchmaker keeps, and campaigns with it
    /// next.
    Released {
        /// The matchmaker's GC watermark.
        watermark: Ballot,
        /// The highest registration the matchmaker keeps, if any.
        newest: Option<(Ballot, AcceptorConfig)>,
    },
}

impl MatchRefusal {
    /// The later matchmaker set this refusal names, if any: the chosen
    /// successor of a stopped generation, or the generation in force. A
    /// node adopts it only when it is later than the set it believes.
    #[must_use]
    pub(crate) fn successor(&self) -> Option<&MatchmakerSet> {
        match self {
            Self::Stopped {
                successor: Some(set),
                ..
            }
            | Self::Generation { current: set } => Some(set),
            _ => None,
        }
    }
}

/// What a matchmaker answered a request with.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum MatchOutcome {
    /// The configuration is registered (durably, once the driver has flushed
    /// the batch this reply travels in — see [`MatchmakerReady`](crate::matchmaker::MatchmakerReady)) and this is
    /// the paper's `MatchB`: every configuration registered at a ballot
    /// **strictly below** the request's and at or above the watermark.
    Registered {
        /// Where this page starts: the maximum of the request's cursor and
        /// the watermark. Echoed so the candidate can check the page is the
        /// one it asked for, exactly as [`crate::Message::Promise`] echoes
        /// `from_slot`.
        from_ballot: Ballot,
        /// `ballot -> registration` for every registration in
        /// `[from_ballot, request.ballot)`, in ballot order, at most
        /// [`REGISTRY_PAGE`](super::REGISTRY_PAGE) of them.
        history: BTreeMap<Ballot, Registration>,
        /// Where the next page starts, when this one was cut short.
        /// `None` means the history is complete: only then does the
        /// registration count toward the candidate's matchmaker quorum.
        next_from_ballot: Option<Ballot>,
        /// The watermark in force when the history was computed.
        gc_watermark: Ballot,
        /// The **effective configuration** this matchmaker durably holds
        /// (see `super::JournalScalars::effective`), whether or not
        /// its record is still in `history`: GC drops the record, never the
        /// scalar, so this is what tells a candidate which acceptor set is
        /// in force after a floor rose over the last reconfiguration.
        effective: Option<(Ballot, AcceptorConfig)>,
    },
    /// The answer to a membership probe ([`MatchPurpose::Probe`]): the
    /// effective configuration this matchmaker durably holds, and nothing
    /// registered. A probe is served only by the active generation, like a
    /// registration, since a stopped generation's scalar may lag a
    /// reconfiguration its successor registered.
    Probed {
        /// The effective configuration (see
        /// `super::JournalScalars::effective`), `None` when no
        /// reconfiguration was ever registered here.
        effective: Option<(Ballot, AcceptorConfig)>,
        /// The highest registration this matchmaker holds, of either kind:
        /// a campaign on a belief that won is registered at a quorum, but
        /// it never moves `effective`. A node whose belief no matchmaker
        /// quorum can take falls back to it (#1692 (no leader after a check
        /// of a named node)). `None` when GC left no registration here.
        latest: Option<(Ballot, AcceptorConfig)>,
        /// The highest ballot of a registration this matchmaker holds, at
        /// or above its watermark, whose configuration names the prober
        /// (#1002 (retire fence gaps)); `None` when no such registration is
        /// held. Every later Phase 1 needs the prober's promise until a GC
        /// floor above it is effective, so a node raises its registration
        /// fence to it and never retires below it.
        named: Option<Ballot>,
        /// The GC floor of the retirement check this probe asked
        /// ([`MatchPurpose::Retire`]), echoed: `None` for a plain probe.
        /// With `named` at `None`, the matchmaker recorded the prober as
        /// retired on this floor before it answered. A node counts an
        /// agreement only on the echo of its own floor: a probe raises no
        /// durable scalar, so a node that restarts can draw the tag of a
        /// plain probe of its earlier life, and that probe's late answer
        /// recorded nothing (#1686 (stale probe answer as a retirement
        /// agreement)).
        retiring: Option<Ballot>,
        /// The nodes this matchmaker holds retired that the probe's
        /// configuration (the prober's belief), `effective` or `latest`
        /// names, in order. A node that only probes registers nothing, so no
        /// `MatchRefusal::Retired` teaches it that no matchmaker quorum can
        /// take that belief: this list does (#1692
        /// (no leader after a check of a named node)). A matchmaker never
        /// drops a node it holds retired, so each entry stays true.
        retired: Vec<NodeId>,
    },
    /// The request was refused; nothing was registered.
    Refused(MatchRefusal),
}

/// A matchmaker's answer to one [`MatchRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MatchReply {
    /// The answering matchmaker.
    pub matchmaker: MatchmakerId,
    /// The requester the reply is addressed to.
    pub to: NodeId,
    /// The request's ballot, echoed.
    pub ballot: Ballot,
    /// The request's generation, echoed.
    pub generation: MatchmakerGeneration,
    /// The answer.
    pub outcome: MatchOutcome,
}

/// A leader's garbage-collection request (the paper's `GarbageA`): raise the
/// watermark of `generation`'s registry to `watermark`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GcRequest {
    /// The requesting leader.
    pub from: NodeId,
    /// The generation addressed.
    pub generation: MatchmakerGeneration,
    /// The floor to raise to — the leader's own ballot.
    pub watermark: Ballot,
}

/// A matchmaker's answer to a [`GcRequest`] (the paper's `GarbageB`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GcAck {
    /// The answering matchmaker.
    pub matchmaker: MatchmakerId,
    /// The request's generation, echoed.
    pub generation: MatchmakerGeneration,
    /// Whether the request was applied at that generation (a matchmaker not
    /// active for it refuses, and `watermark` then names its own floor).
    pub applied: bool,
    /// The journal's durable watermark after the request.
    pub watermark: Ballot,
    /// On a refusal, the later set the leader should address instead: the
    /// successor of the stopped generation, or the generation in force
    /// here, as a matchmaking refusal names it. A stable leader learns a
    /// handover only from here: it re-campaigns for none (#475 (re-place
    /// after the Down bound)).
    pub newer: Option<MatchmakerSet>,
    /// On a refusal, whether the matchmaker froze exactly the request's
    /// generation and knows no successor (`MatchRefusal::Stopped { successor:
    /// None }`). The leader keeps asking; the owner of the matchmaker set
    /// finishes the handover (#1766 (matchmaker failure: one owner)).
    pub stopped: bool,
}

/// A reconfigurer's message to a matchmaker (#125): one step of the
/// stop / bootstrap / decree / publish handover, from one node.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ReconfigureRequest {
    /// The requesting node.
    pub from: NodeId,
    /// The step asked for.
    pub purpose: ReconfigurePurpose,
}

/// The step of the handover a [`ReconfigureRequest`] asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ReconfigurePurpose {
    /// Freeze `generation` and report its registry (`StopA`).
    Stop {
        /// The generation to freeze. A `Stop` names no target (#1766
        /// (matchmaker failure: one owner), rule 5): each owner brings its
        /// own target to the decree, and the decree picks one (MMP §5).
        generation: MatchmakerGeneration,
    },
    /// Hand a proposed successor's initial state to one of its members.
    Bootstrap {
        /// The proposed set and the reconstructed registry.
        bootstrap: PendingBootstrap,
    },
    /// Phase 1a of the successor decree over `generation`'s matchmakers.
    DecreePrepare {
        /// The generation whose successor is being decided.
        generation: MatchmakerGeneration,
        /// The decree ballot.
        ballot: Ballot,
    },
    /// Phase 2a of the successor decree: accept `members` as the successor.
    DecreeAccept {
        /// The generation whose successor is being decided.
        generation: MatchmakerGeneration,
        /// The decree ballot.
        ballot: Ballot,
        /// The proposed successor membership.
        members: Vec<MatchmakerId>,
    },
    /// The successor of `generation` was chosen: a member of `generation`
    /// records it (and freezes, if it had not), a member of the successor
    /// activates its pending bootstrap.
    ///
    /// **A learner notification, not an acceptor decision.** The matchmaker
    /// that receives it does *not* verify that `successor` is what the
    /// decree over `generation` chose — exactly as a Paxos acceptor learning
    /// a `Commit` trusts the proposer that assembled the quorum. The
    /// protocol precondition, on the sender: `Chosen` is emitted only by a
    /// reconfigurer in its `Publishing` phase (entered only on a Phase-2
    /// quorum of `M_generation`), or relayed verbatim by a node that
    /// learned the set from such a publication (a `Stopped { successor }`
    /// or `Generation { current }` refusal, or a `Chosen` step of its own).
    /// Under crash faults with a correct driver that is exactly what
    /// happens; a driver that fabricates a `Chosen` is outside the fault
    /// model, and the core does not defend against it. Every *other* wire
    /// check a learner can make is made: the generation chain
    /// (`successor.generation == generation + 1`), a set that admits the
    /// quorum system, and agreement with the successor already recorded for
    /// that generation — a `Chosen` naming a different one is refused, never
    /// applied and never answered as if it had been learned.
    Chosen {
        /// The generation succeeded.
        generation: MatchmakerGeneration,
        /// The chosen successor.
        successor: MatchmakerSet,
    },
}

/// A matchmaker's answer to one [`ReconfigureRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ReconfigureReply {
    /// The answering matchmaker.
    pub matchmaker: MatchmakerId,
    /// The answer.
    pub outcome: ReconfigureOutcome,
}

/// What a matchmaker answers to one step of the handover.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ReconfigureOutcome {
    /// `generation` is frozen here (`StopB`): the journal's durable
    /// registry, and the successor if already learned.
    Stopped {
        /// The frozen generation.
        generation: MatchmakerGeneration,
        /// The journal's durable registry: its watermark, its registrations
        /// at or above it, and its **effective configuration** (see
        /// `super::JournalScalars::effective`). The reconstruction takes
        /// the maximum watermark, the union above it and the maximum
        /// effective configuration over its stop quorum, so a successor
        /// generation inherits the acceptor set in force even when the
        /// record it came from was collected long ago.
        registry: JournalRegistry,
        /// The chosen successor, if learned.
        successor: Option<MatchmakerSet>,
        /// The highest decree ballot this matchmaker has promised for the
        /// frozen generation: the floor a reconfigurer opens its decree
        /// above, so its first ballot is not one the stop quorum refuses.
        /// The floor is a liveness hint, not what keeps a ballot to one
        /// value: a reply carries no incarnation, so a reply sent to an
        /// earlier incarnation of a node can reach a later one. The run id
        /// in each decree ballot keeps the ballots of two incarnations
        /// apart ([`super::MatchmakerReconfigurer::new`]).
        decree_promised: Ballot,
    },
    /// The bootstrap for `set` is durably pending here: only then may the
    /// set be chosen.
    Bootstrapped {
        /// The proposed set the bootstrap was for.
        set: MatchmakerSet,
    },
    /// Phase 1b: promised `ballot`, reporting the vote held.
    Promised {
        /// The generation decided over.
        generation: MatchmakerGeneration,
        /// The promised ballot.
        ballot: Ballot,
        /// The highest-ballot vote held, if any.
        vote: Option<(Ballot, Vec<MatchmakerId>)>,
    },
    /// Phase 2b: accepted `ballot`'s proposal.
    Accepted {
        /// The generation decided over.
        generation: MatchmakerGeneration,
        /// The accepted ballot.
        ballot: Ballot,
    },
    /// A decree message at a ballot a higher promise refuses.
    Nacked {
        /// The generation decided over.
        generation: MatchmakerGeneration,
        /// The refused ballot.
        ballot: Ballot,
        /// The promise that refused it.
        promised: Ballot,
    },
    /// The chosen successor was learned (recorded, or activated).
    Learned {
        /// The generation succeeded.
        generation: MatchmakerGeneration,
        /// Whether this matchmaker activated the successor (it is a member
        /// holding the pending bootstrap) rather than only recording it.
        activated: bool,
        /// The generation this matchmaker now serves or is frozen for. A
        /// publisher counts a successor's member toward the successor's own
        /// quorum only once this reaches it: recording the chain link is
        /// not serving the new generation, and a publication that finished
        /// on the recordings alone left a cluster whose new set had no
        /// quorum answering for it.
        at: MatchmakerGeneration,
    },
    /// The request addressed a generation this matchmaker is not at, or
    /// asked something its phase cannot do: what it knows instead.
    Refused {
        /// The set this matchmaker is active or frozen for.
        current: MatchmakerSet,
        /// Where this matchmaker stands.
        phase: MatchmakerPhase,
        /// The successor of `current`, if learned.
        successor: Option<MatchmakerSet>,
    },
}

/// Everything that reaches a [`Matchmaker`](super::Matchmaker): one wire type
/// for its one entry point, [`Matchmaker::step`](super::Matchmaker::step).
/// A node sends `Match` and `Gc` (from
/// [`Ready::to_matchmakers`](crate::Ready::to_matchmakers)), and a
/// [`MatchmakerReconfigurer`](super::MatchmakerReconfigurer) sends
/// `Reconfigure`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ToMatchmaker {
    /// A matchmaking request (the paper's `MatchA`).
    Match(MatchRequest),
    /// A garbage-collection request (the paper's `GarbageA`).
    Gc(GcRequest),
    /// One step of a handover of the matchmaker set.
    Reconfigure(ReconfigureRequest),
}

impl From<MatchRequest> for ToMatchmaker {
    fn from(request: MatchRequest) -> Self {
        Self::Match(request)
    }
}

impl From<GcRequest> for ToMatchmaker {
    fn from(request: GcRequest) -> Self {
        Self::Gc(request)
    }
}

impl From<ReconfigureRequest> for ToMatchmaker {
    fn from(request: ReconfigureRequest) -> Self {
        Self::Reconfigure(request)
    }
}

/// Everything a [`Matchmaker`](super::Matchmaker) answers, from
/// [`MatchmakerReady::replies`](super::MatchmakerReady::replies), each with
/// the node it is addressed to. `Match` and `Gc` go to that node's
/// [`ColocatedNode::step_matchmaker`](crate::ColocatedNode::step_matchmaker);
/// `Reconfigure` goes to the
/// [`MatchmakerReconfigurer`](super::MatchmakerReconfigurer) of that node
/// ([`MatchmakerReconfigurer::on_reply`](super::MatchmakerReconfigurer::on_reply)).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum FromMatchmaker {
    /// The answer to a matchmaking request (the paper's `MatchB`).
    Match(MatchReply),
    /// The answer to a garbage-collection request (the paper's `GarbageB`).
    Gc(GcAck),
    /// The answer to one step of a handover.
    Reconfigure(ReconfigureReply),
}

impl FromMatchmaker {
    /// The matchmaker that answered.
    #[must_use]
    pub fn matchmaker(&self) -> MatchmakerId {
        match self {
            Self::Match(reply) => reply.matchmaker,
            Self::Gc(ack) => ack.matchmaker,
            Self::Reconfigure(reply) => reply.matchmaker,
        }
    }
}

impl From<MatchReply> for FromMatchmaker {
    fn from(reply: MatchReply) -> Self {
        Self::Match(reply)
    }
}

impl From<GcAck> for FromMatchmaker {
    fn from(ack: GcAck) -> Self {
        Self::Gc(ack)
    }
}

impl From<ReconfigureReply> for FromMatchmaker {
    fn from(reply: ReconfigureReply) -> Self {
        Self::Reconfigure(reply)
    }
}
