//! The matchmaker's **wire contract**: the matchmaking round trip
//! (`MatchRequest` / `MatchReply` and its refusals), the garbage-collection
//! pair (`GcRequest` / `GcAck`), the publish of a segment's end
//! (`SegmentPublish` / `SegmentAck`), the decree and the publish of the heals
//! of a sealed segment (`HealRequest` / `HealReply`), and the five-step
//! generation handover
//! (`ReconfigureRequest` / `ReconfigureReply`).
//!
//! Types only. What a matchmaker *does* with them is
//! [`Matchmaker::step`](super::Matchmaker::step),
//! [`Matchmaker::advance_gc_watermark`](super::Matchmaker::advance_gc_watermark),
//! [`Matchmaker::publish_segment`](super::Matchmaker::publish_segment),
//! [`Matchmaker::step_heal`](super::Matchmaker::step_heal)
//! and the generation machine in [`super::generation`].

use std::collections::BTreeMap;

use super::{JournalRegistry, MatchmakerPhase, PendingBootstrap, Registration, RegistrationKind};
use crate::journal::{Chain, Heal, HealNumber, Opening, SegmentId, SegmentRecord};
use crate::membership::{AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use crate::types::Slot;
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
}

impl MatchRequest {
    /// A candidate's request to register its belief `config` under `ballot`
    /// at `generation`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn new(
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
    pub fn reconfigure(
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
    pub fn for_kind(
        kind: RegistrationKind,
        from: NodeId,
        ballot: Ballot,
        config: AcceptorConfig,
        generation: MatchmakerGeneration,
    ) -> Self {
        let request = match kind {
            RegistrationKind::Belief => Self::new(from, ballot, config, generation),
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
    pub fn probe(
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
    pub fn retiring(mut self, watermark: Ballot, incarnation: u64) -> Self {
        assert!(
            self.purpose == MatchPurpose::Probe,
            "only a probe is turned into a retirement check"
        );
        self.purpose = MatchPurpose::Retire {
            watermark,
            incarnation,
        };
        assert!(
            self.purpose.is_probe(),
            "a retirement check registers nothing"
        );
        self
    }

    /// The same probe, asking every matchmaker to drop its retirement record
    /// of the prober from incarnations below `incarnation`
    /// ([`MatchPurpose::Rejoin`]).
    ///
    /// # Panics
    ///
    /// If the request is not a probe: only a probe is turned into a rejoin.
    #[must_use]
    pub fn rejoining(mut self, incarnation: u64) -> Self {
        assert!(
            self.purpose == MatchPurpose::Probe,
            "only a probe is turned into a rejoin"
        );
        assert!(incarnation > 0, "a rejoin follows a retirement");
        self.purpose = MatchPurpose::Rejoin { incarnation };
        assert!(self.purpose.is_probe(), "a rejoin registers nothing");
        self
    }

    /// The same request, asking for the page that starts at `from`: what a
    /// candidate re-asks with while a matchmaker's answer is still paged.
    #[must_use]
    pub fn from_page(mut self, from: Ballot) -> Self {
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
        /// The prober's incarnation in the journal (its durable
        /// [`RetireMark`](crate::contract::RetireMark)): a matchmaker ignores
        /// the check of an incarnation older than the last rejoin it took.
        incarnation: u64,
    },
    /// A probe from a node that comes back to the journal with its store
    /// after it retired (#1002 (retire fence gaps), #1037 (rejoin)): a later
    /// booking started the journal again on it. Answered as a probe. The
    /// matchmaker first drops, durably, its retirement record of the prober
    /// from every earlier incarnation, so a registration naming the node is
    /// taken again. The node answers Phase 1 with its kept promise, so a
    /// Phase 1 that needs it can complete.
    Rejoin {
        /// The prober's new incarnation, strictly above every incarnation
        /// of its earlier retirement checks.
        incarnation: u64,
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
    pub fn is_probe(self) -> bool {
        matches!(
            self,
            Self::Probe | Self::Retire { .. } | Self::Rejoin { .. }
        )
    }

    /// The GC floor a retirement check asks about, `None` for anything
    /// else.
    #[must_use]
    pub fn retire_watermark(self) -> Option<Ballot> {
        match self {
            Self::Retire { watermark, .. } => Some(watermark),
            Self::Register(_) | Self::Probe | Self::Rejoin { .. } => None,
        }
    }

    /// The incarnation a retirement check retires, `None` for anything
    /// else.
    #[must_use]
    pub fn retire_incarnation(self) -> Option<u64> {
        match self {
            Self::Retire { incarnation, .. } => Some(incarnation),
            Self::Register(_) | Self::Probe | Self::Rejoin { .. } => None,
        }
    }

    /// The incarnation a rejoin announces, `None` for anything else.
    #[must_use]
    pub fn rejoin_incarnation(self) -> Option<u64> {
        match self {
            Self::Rejoin { incarnation } => Some(incarnation),
            Self::Register(_) | Self::Probe | Self::Retire { .. } => None,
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
    /// it again. The proposer adopts the successor if named, else retries
    /// later.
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
    /// A retirement check of an incarnation older than the last one this
    /// matchmaker heard of the prober (#1037 (rejoin)): the node rejoined since,
    /// so the check of its earlier incarnation records nothing.
    Rejoined {
        /// The latest incarnation of the prober this matchmaker holds.
        incarnation: u64,
    },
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
        /// (see [`super::JournalScalars::effective`]), whether or not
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
        /// [`super::JournalScalars::effective`]), `None` when no
        /// reconfiguration was ever registered here.
        effective: Option<(Ballot, AcceptorConfig)>,
        /// The highest ballot of a registration this matchmaker holds, at
        /// or above its watermark, whose configuration names the prober
        /// (#1002 (retire fence gaps)); `None` when no such registration is
        /// held. Every later Phase 1 needs the prober's promise until a GC
        /// floor above it is effective, so a node raises its registration
        /// fence to it and never retires below it.
        named: Option<Ballot>,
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
    /// None }`). A stable leader meets an abandoned handover only here: it
    /// finishes it, as a refused campaign does.
    pub stopped: bool,
}

/// A node's publish of the end of one segment (R5 of §4.7): its walk applied
/// the chosen `Roll` that ends segment `sealed`, so the chain may hold
/// `sealed` from `start` to `end` and the next segment open from `end`, with
/// the replicas that the `Roll` named. Every field is a function of the chosen
/// log (R3), so every node that publishes one segment sends the same values.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SegmentPublish {
    /// The publishing node.
    pub from: NodeId,
    /// The generation addressed.
    pub generation: MatchmakerGeneration,
    /// The segment that the `Roll` ended.
    pub sealed: SegmentId,
    /// The first slot of `sealed`.
    pub start: Slot,
    /// The slot after the `Roll`: the end of `sealed` and the start of the
    /// next segment.
    pub end: Slot,
    /// How the next segment opened: what the `Roll` says of its replicas.
    pub opening: Opening,
}

impl SegmentPublish {
    /// The two records the publish writes: `sealed` from its start to its
    /// end, and the next segment open from that end.
    ///
    /// # Panics
    ///
    /// If the publish does not describe a sealed segment (an end at or below
    /// its start) or the next id overflows: a node builds a publish from its
    /// own walk, so this is a programmer error.
    #[must_use]
    pub fn records(&self) -> Chain {
        assert!(self.end > self.start, "a sealed segment holds its Roll");
        let sealed = SegmentRecord {
            start: self.start,
            opening: None,
            end: Some(self.end),
            heals: BTreeMap::new(),
        };
        let next = SegmentRecord {
            start: self.end,
            opening: Some(self.opening.clone()),
            end: None,
            heals: BTreeMap::new(),
        };
        let chain: Chain = [(self.sealed, sealed), (self.sealed.successor(), next)]
            .into_iter()
            .collect();
        assert!(chain.len() == 2, "a publish writes two records");
        chain
    }
}

/// A matchmaker's answer to a [`SegmentPublish`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SegmentAck {
    /// The answering matchmaker.
    pub matchmaker: MatchmakerId,
    /// The request's generation, echoed.
    pub generation: MatchmakerGeneration,
    /// The request's sealed segment, echoed.
    pub sealed: SegmentId,
    /// Whether the chain of that generation holds the publish now, durably
    /// (a matchmaker not active for it refuses).
    pub applied: bool,
    /// On a refusal, the later set the node should address instead, as a
    /// [`GcAck`] names it.
    pub newer: Option<MatchmakerSet>,
}

/// A node's message to a matchmaker about the heals of a sealed segment (R8
/// of §4.7, [`crate::journal::heal`]): the two phases of the decree of one
/// heal, and the publish of the heals it saw chosen into the chain. Every
/// arm is fenced by generation: only an active member of the addressed
/// generation promises, votes or takes a publish.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum HealRequest {
    /// Phase 1a of the decree of heal `heal` of `segment`.
    Prepare {
        /// The requesting node.
        from: NodeId,
        /// The generation addressed.
        generation: MatchmakerGeneration,
        /// The sealed segment.
        segment: SegmentId,
        /// The heal whose decree runs.
        heal: HealNumber,
        /// The decree ballot.
        ballot: Ballot,
    },
    /// Phase 2a of the decree of heal `heal` of `segment`.
    Accept {
        /// The requesting node.
        from: NodeId,
        /// The generation addressed.
        generation: MatchmakerGeneration,
        /// The sealed segment.
        segment: SegmentId,
        /// The heal whose decree runs.
        heal: HealNumber,
        /// The decree ballot.
        ballot: Ballot,
        /// The value proposed at `ballot`.
        value: Heal,
    },
    /// Write the chosen heals of `segment` into the chain: every heal from the
    /// first to the last one the node saw chosen, so the record has no gap.
    Publish {
        /// The publishing node.
        from: NodeId,
        /// The generation addressed.
        generation: MatchmakerGeneration,
        /// The sealed segment.
        segment: SegmentId,
        /// The first slot of `segment`.
        start: Slot,
        /// The slot after the `Roll` that ended `segment`.
        end: Slot,
        /// The chosen heals, from the first with no gap.
        heals: BTreeMap<HealNumber, Heal>,
    },
    /// Read the chosen heals that the chain holds, for the segments from
    /// `segment` on: what a leader's held tally learns on each beat (the
    /// rule `beat` of `specs/tla/heal-learn/`). Every member answers,
    /// whatever generation it serves: every record of the chain is chosen,
    /// so a member that lags answers a part of the truth.
    Read {
        /// The reading node.
        from: NodeId,
        /// The generation the node believes in force.
        generation: MatchmakerGeneration,
        /// The first segment asked.
        segment: SegmentId,
    },
}

impl HealRequest {
    /// The requesting node.
    #[must_use]
    pub fn from(&self) -> NodeId {
        match self {
            Self::Prepare { from, .. }
            | Self::Accept { from, .. }
            | Self::Publish { from, .. }
            | Self::Read { from, .. } => *from,
        }
    }

    /// The generation addressed.
    #[must_use]
    pub fn generation(&self) -> MatchmakerGeneration {
        match self {
            Self::Prepare { generation, .. }
            | Self::Accept { generation, .. }
            | Self::Publish { generation, .. }
            | Self::Read { generation, .. } => *generation,
        }
    }

    /// The sealed segment (the first segment asked, for a read).
    #[must_use]
    pub fn segment(&self) -> SegmentId {
        match self {
            Self::Prepare { segment, .. }
            | Self::Accept { segment, .. }
            | Self::Publish { segment, .. }
            | Self::Read { segment, .. } => *segment,
        }
    }
}

/// A matchmaker's answer to a [`HealRequest`], sent once its write is
/// durable.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum HealReply {
    /// Phase 1b: the promise of `ballot` holds, with the vote cast so far.
    /// It names its generation: a proposer counts only the promises of the
    /// generation in force (the fence of `specs/tla/heal-chain/`).
    Promised {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The generation it serves.
        generation: MatchmakerGeneration,
        /// The sealed segment.
        segment: SegmentId,
        /// The heal.
        heal: HealNumber,
        /// The promised ballot.
        ballot: Ballot,
        /// The highest-ballot vote of the heal, if any.
        vote: Option<(Ballot, Heal)>,
    },
    /// Phase 2b: the vote at `ballot` is cast.
    Accepted {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The generation it serves.
        generation: MatchmakerGeneration,
        /// The sealed segment.
        segment: SegmentId,
        /// The heal.
        heal: HealNumber,
        /// The ballot voted.
        ballot: Ballot,
    },
    /// A higher promise refused the step at `ballot`.
    Nacked {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The generation it serves.
        generation: MatchmakerGeneration,
        /// The sealed segment.
        segment: SegmentId,
        /// The heal.
        heal: HealNumber,
        /// The refused ballot.
        ballot: Ballot,
        /// The promise that refused it.
        promised: Ballot,
    },
    /// The chain holds the published heals now, durably.
    Published {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The generation it serves.
        generation: MatchmakerGeneration,
        /// The sealed segment.
        segment: SegmentId,
        /// The last heal the chain holds for `segment`, `None` when a publish
        /// of no heal only sealed the record.
        last: Option<HealNumber>,
    },
    /// The answer to a [`HealRequest::Read`]: the chosen heals that the
    /// chain held here, for each segment from the asked one on that has
    /// any, at most a registry page of segments.
    Heals {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The request's generation, echoed.
        generation: MatchmakerGeneration,
        /// The first segment asked, echoed.
        segment: SegmentId,
        /// The heals of each segment, from the first with no gap.
        heals: BTreeMap<SegmentId, BTreeMap<HealNumber, Heal>>,
        /// The first segment of the next page, when this one was cut short.
        next: Option<SegmentId>,
    },
    /// Not active for the addressed generation: refused, with the later set
    /// to ask instead, as a [`SegmentAck`] names it.
    Refused {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The request's generation, echoed.
        generation: MatchmakerGeneration,
        /// The sealed segment.
        segment: SegmentId,
        /// The later set, if this matchmaker knows one.
        newer: Option<MatchmakerSet>,
    },
}

impl HealReply {
    /// The answering matchmaker.
    #[must_use]
    pub fn matchmaker(&self) -> MatchmakerId {
        match self {
            Self::Promised { matchmaker, .. }
            | Self::Accepted { matchmaker, .. }
            | Self::Nacked { matchmaker, .. }
            | Self::Published { matchmaker, .. }
            | Self::Heals { matchmaker, .. }
            | Self::Refused { matchmaker, .. } => *matchmaker,
        }
    }

    /// The generation the reply names.
    #[must_use]
    pub fn generation(&self) -> MatchmakerGeneration {
        match self {
            Self::Promised { generation, .. }
            | Self::Accepted { generation, .. }
            | Self::Nacked { generation, .. }
            | Self::Published { generation, .. }
            | Self::Heals { generation, .. }
            | Self::Refused { generation, .. } => *generation,
        }
    }
}

/// A reconfigurer's message to a matchmaker (#125): one step of the
/// stop / bootstrap / decree / publish handover.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[expect(
    clippy::large_enum_variant,
    reason = "a handover step is rare and moved once; the registry it carries is its payload, and a box would only move it to the heap"
)]
pub enum ReconfigureRequest {
    /// Freeze `generation` and report its registry (`StopA`).
    Stop {
        /// The requesting node.
        from: NodeId,
        /// The generation to freeze.
        generation: MatchmakerGeneration,
    },
    /// Hand a proposed successor's initial state to one of its members.
    Bootstrap {
        /// The requesting node.
        from: NodeId,
        /// The proposed set and the reconstructed registry.
        bootstrap: PendingBootstrap,
    },
    /// Phase 1a of the successor decree over `generation`'s matchmakers.
    DecreePrepare {
        /// The requesting node.
        from: NodeId,
        /// The generation whose successor is being decided.
        generation: MatchmakerGeneration,
        /// The decree ballot.
        ballot: Ballot,
    },
    /// Phase 2a of the successor decree: accept `members` as the successor.
    DecreeAccept {
        /// The requesting node.
        from: NodeId,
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
        /// The requesting node.
        from: NodeId,
        /// The generation succeeded.
        generation: MatchmakerGeneration,
        /// The chosen successor.
        successor: MatchmakerSet,
    },
}

impl ReconfigureRequest {
    /// The requesting node.
    #[must_use]
    pub fn from(&self) -> NodeId {
        match self {
            Self::Stop { from, .. }
            | Self::Bootstrap { from, .. }
            | Self::DecreePrepare { from, .. }
            | Self::DecreeAccept { from, .. }
            | Self::Chosen { from, .. } => *from,
        }
    }
}

/// A matchmaker's answer to one [`ReconfigureRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[expect(
    clippy::large_enum_variant,
    reason = "a handover reply is rare and moved once; the frozen registry it carries is its payload, and a box would only move it to the heap"
)]
pub enum ReconfigureReply {
    /// `generation` is frozen here (`StopB`): the journal's durable
    /// registry, and the successor if already learned.
    Stopped {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The frozen generation.
        generation: MatchmakerGeneration,
        /// The journal's durable registry: its watermark, its registrations
        /// at or above it, and its **effective configuration** (see
        /// [`super::JournalScalars::effective`]). The reconstruction takes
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
        /// earlier incarnation of a node can reach a later one. The round
        /// on the node's disk keeps the ballots of two incarnations apart
        /// ([`super::ReconfigurerReady::round`]).
        decree_promised: Ballot,
    },
    /// The bootstrap for `set` is durably pending here: only then may the
    /// set be chosen.
    Bootstrapped {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The proposed set the bootstrap was for.
        set: MatchmakerSet,
    },
    /// Phase 1b: promised `ballot`, reporting the vote held.
    Promised {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The generation decided over.
        generation: MatchmakerGeneration,
        /// The promised ballot.
        ballot: Ballot,
        /// The highest-ballot vote held, if any.
        vote: Option<(Ballot, Vec<MatchmakerId>)>,
    },
    /// Phase 2b: accepted `ballot`'s proposal.
    Accepted {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The generation decided over.
        generation: MatchmakerGeneration,
        /// The accepted ballot.
        ballot: Ballot,
    },
    /// A decree message at a ballot a higher promise refuses.
    Nacked {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The generation decided over.
        generation: MatchmakerGeneration,
        /// The refused ballot.
        ballot: Ballot,
        /// The promise that refused it.
        promised: Ballot,
    },
    /// The chosen successor was learned (recorded, or activated).
    Learned {
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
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
        /// The answering matchmaker.
        matchmaker: MatchmakerId,
        /// The set this matchmaker is active or frozen for.
        current: MatchmakerSet,
        /// Where this matchmaker stands.
        phase: MatchmakerPhase,
        /// The successor of `current`, if learned.
        successor: Option<MatchmakerSet>,
    },
}

impl ReconfigureReply {
    /// The answering matchmaker.
    #[must_use]
    pub fn matchmaker(&self) -> MatchmakerId {
        match self {
            Self::Stopped { matchmaker, .. }
            | Self::Bootstrapped { matchmaker, .. }
            | Self::Promised { matchmaker, .. }
            | Self::Accepted { matchmaker, .. }
            | Self::Nacked { matchmaker, .. }
            | Self::Learned { matchmaker, .. }
            | Self::Refused { matchmaker, .. } => *matchmaker,
        }
    }
}
