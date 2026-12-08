//! The matchmaker's **durable state**: its generation phase, the pending
//! bootstraps of a proposed successor, the scalars persisted whole, its static
//! configuration, and the ledger record a registration writes.
//!
//! Everything here is what a reboot reads back through
//! [`RegistryStorage`](super::RegistryStorage); nothing here decides anything.

use std::collections::BTreeMap;

use crate::membership::{AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use crate::types::{Ballot, NodeId};

/// This matchmaker's durable **acceptor record** in the successor decree: the
/// promise it made and the vote it cast, the two scalars of Paxos's acceptor
/// half over a one-value log.
///
/// It is the persisted shape only. The decisions are the shared
/// [`Acceptor`](crate::acceptor::Acceptor)'s
/// ([`Matchmaker::decree_acceptor`](super::Matchmaker)), reconstructed over
/// this record for each decree message: a matchmaker is an acceptor of
/// exactly one value, at slot zero, with no compaction floor and no
/// tri-state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DecreeRecord {
    /// The highest ballot promised. Monotone.
    pub(crate) promised: Ballot,
    /// The highest-ballot value accepted, if any.
    pub vote: Option<(Ballot, Vec<MatchmakerId>)>,
}

/// The phase of a matchmaker's current generation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum MatchmakerPhase {
    /// A fresh store: nothing was ever written. Resolved at boot from the
    /// deployment's bootstrap set and the format marker
    /// ([`MatchmakerHardState::formatted`]) — a bootstrap member whose store
    /// has the marker is active for generation 0; any other matchmaker is
    /// inactive (a spare, or a store that lost its contents, until a
    /// bootstrap and a decree bring it into a later generation).
    #[default]
    Fresh,
    /// Not authoritative for any generation: a spare, or a member of a
    /// proposed successor whose decree has not been learned yet.
    Inactive,
    /// Serving matchmaking for its generation.
    Active,
    /// Frozen for its generation: registers nothing, keeps voting in the
    /// successor decree, and points late proposers at the successor.
    Stopped,
}

/// One matchmaker's record of a node's retirement from a journal (#1002
/// (retire fence gaps), #1037 (rejoin)): the latest incarnation of the node it
/// heard of, and whether the node retired in it. A retirement check of the
/// node records `retired`; a rejoin at a later incarnation clears it. The
/// TLA+ model `specs/tla/retire-fence` (`Rejoin = "tagged"`) checks this
/// rule, and its controls show that a rejoin with no incarnation, or one
/// taken before the node is back, breaks it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Retirement {
    /// The latest incarnation of the node this record heard of.
    pub(crate) incarnation: u64,
    /// Whether the node retired in `incarnation`.
    pub(crate) retired: bool,
}

impl Retirement {
    /// The merge of two records of one node: the later incarnation wins,
    /// and at one incarnation a retirement wins (a rejoin clears only the
    /// retirements of earlier incarnations).
    ///
    /// # Panics
    ///
    /// If the merge loses the later incarnation: a programmer error.
    #[must_use]
    pub(crate) fn merge(self, other: Self) -> Self {
        let merged = match self.incarnation.cmp(&other.incarnation) {
            core::cmp::Ordering::Less => other,
            core::cmp::Ordering::Greater => self,
            core::cmp::Ordering::Equal => Self {
                incarnation: self.incarnation,
                retired: self.retired || other.retired,
            },
        };
        assert!(
            merged.incarnation >= self.incarnation && merged.incarnation >= other.incarnation,
            "a merge keeps the later incarnation"
        );
        merged
    }

    /// Merge every record of `from` into `into`, node by node.
    pub(crate) fn merge_all(
        into: &mut BTreeMap<NodeId, Retirement>,
        from: &BTreeMap<NodeId, Retirement>,
    ) {
        for (node, record) in from {
            let merged = into.get(node).map_or(*record, |held| held.merge(*record));
            into.insert(*node, merged);
        }
    }
}

/// The journal's registry as a handover carries it: the watermark, every
/// registration at or above it, the effective configuration, the retirement
/// records. A matchmaker serves one journal
/// (Pierre, 2026-11-22, #1430 (tenant catalog in the cell)), so a frozen
/// member reports one registry and a successor is bootstrapped from one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JournalRegistry {
    /// The journal's GC watermark (for a reconstruction: the maximum over
    /// the frozen quorum).
    pub gc_watermark: Ballot,
    /// The journal's registrations at or above `gc_watermark` (for a
    /// reconstruction: the union over the frozen quorum).
    pub history: BTreeMap<Ballot, Registration>,
    /// The journal's **effective configuration** (for a reconstruction: the
    /// maximum over the frozen quorum, see [`JournalScalars::effective`]).
    /// Carried separately from `history` because it is a monotone scalar the
    /// GC watermark never collects, while the record it was derived from may
    /// already be below `gc_watermark` and therefore absent here.
    pub(crate) effective: Option<(Ballot, AcceptorConfig)>,
    /// The retirement records of the journal (for a reconstruction: the
    /// merge over the frozen quorum, see `JournalScalars::retired`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub retired: BTreeMap<NodeId, Retirement>,
}

impl JournalRegistry {
    /// Whether this registry says nothing: no floor, no record, no
    /// effective configuration and no retirement. A fresh
    /// matchmaker reads exactly so.
    #[must_use]
    pub fn is_blank(&self) -> bool {
        self.gc_watermark == Ballot::zero()
            && self.history.is_empty()
            && self.effective.is_none()
            && self.retired.is_empty()
    }

    /// Whether every registration sits at or above the watermark: what a
    /// frozen report, a reconstruction and a bootstrap all keep.
    #[must_use]
    pub(crate) fn holds_nothing_below(&self) -> bool {
        self.history
            .keys()
            .next()
            .is_none_or(|lowest| *lowest >= self.gc_watermark)
    }
}

/// A successor generation's initial state, handed to each of its members by
/// the reconfigurer and held **pending** until the decree chooses that set.
/// It becomes the per-record registry only at activation.
///
/// **Why two reconstructions may meet.** Two reconfigurers may bootstrap
/// one proposed set from two frozen quorums. Each reconstruction is valid:
/// every completed registration, effective configuration and effective
/// floor reached a quorum of the frozen generation, so every frozen quorum's
/// reconstruction carries it. A member holds the first bootstrap it gets
/// for a set and never replaces it, so a set chosen on held bootstraps
/// activates on them.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PendingBootstrap {
    /// The proposed successor set.
    pub set: MatchmakerSet,
    /// The reconstructed registry: the maximum watermark, the union at or
    /// above it, the maximum effective configuration, and the merge of the
    /// retirement records over the frozen quorum.
    pub registry: JournalRegistry,
}

/// The journal's durable scalars at a matchmaker: its GC watermark, its
/// effective configuration and the retirement records. Persisted whole with the matchmaker's other scalars; a fresh
/// matchmaker holds the defaults (nothing collected, no reconfiguration).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JournalScalars {
    /// The GC watermark (§3.4): a monotone floor below which no request may
    /// register and below which registrations have been dropped. Raised only
    /// by [`Matchmaker::advance_gc_watermark`](crate::Matchmaker::advance_gc_watermark) — the journal leader's GC
    /// protocol (`node/gc.rs`) owns the §3.5 preconditions — and carried
    /// forward into every successor generation. [`Ballot::zero`] is the
    /// "nothing collected" floor.
    pub(crate) gc_watermark: Ballot,
    /// The **effective configuration** and the ballot its reconfiguration
    /// registration was made under: the highest-ballot flagged registration
    /// ([`RegistrationKind::Reconfiguration`]) this matchmaker has ever
    /// accepted for the journal. Monotone in the ballot, durable before the
    /// reply that reports it, carried into every successor generation — and,
    /// unlike the record it is derived from, **never collected**.
    ///
    /// It exists because the GC watermark and the effective configuration
    /// answer different questions. The watermark says "no future Phase 1
    /// needs a configuration registered below here"; the effective
    /// configuration says "this is the acceptor set in force". A leader's
    /// GC raises the floor to its own ballot, and an *ordinary* leader
    /// registers only a belief, so the floor routinely rises above the last
    /// reconfiguration record and [`Matchmaker::advance_gc_watermark`](crate::Matchmaker::advance_gc_watermark)
    /// dropped it — after which no campaign's histories named a
    /// reconfiguration at all, `Matchmaking::stale_belief` could never fire
    /// again, and a node that rebooted to its bootstrap belief was elected
    /// under a superseded configuration, rolling the whole cluster back.
    /// Keeping the *record* would mean bounding GC by it; keeping this
    /// scalar keeps GC unconditional and costs one configuration.
    pub(crate) effective: Option<(Ballot, AcceptorConfig)>,
    /// This matchmaker's retirement record of each node of the journal
    /// (#1002 (retire fence gaps), decided on 2026-11-12): a node is
    /// **retired** once it asked a retirement check
    /// ([`MatchPurpose::Retire`](super::MatchPurpose::Retire)) and no
    /// retained registration at or above the floor named it, and no longer
    /// once it rejoined at a later incarnation
    /// ([`MatchPurpose::Rejoin`](super::MatchPurpose::Rejoin), #1037 (rejoin)).
    /// Written before the answer leaves, carried into every successor
    /// generation ([`Retirement::merge`] over the frozen quorum). Every
    /// registration naming a retired node is refused
    /// ([`MatchRefusal::Retired`](super::MatchRefusal::Retired)): a node
    /// retires only once every matchmaker of the set holds it here, so no
    /// later registration can make a Phase 1 need its promise.
    #[cfg_attr(feature = "serde", serde(default))]
    pub(crate) retired: BTreeMap<NodeId, Retirement>,
}

/// The small, persisted-whole durable scalars of a matchmaker set — the
/// registry's [`crate::HardState`]: the generation state, the successor
/// decree's acceptor record, and the journal's scalars. `#[non_exhaustive]` and built
/// through [`Default`] so a field can land without breaking every store.
///
/// The per-ballot registrations are deliberately **not** here: they are
/// persisted one record at a time and read back one record at a time through
/// [`RegistryStorage`](crate::matchmaker::RegistryStorage), exactly as the accepted log is split from
/// [`crate::HardState`]. See [`RegistryStorage`](crate::matchmaker::RegistryStorage) for why.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub struct MatchmakerHardState {
    /// The generation `members` and `phase` describe. Generation 0's members
    /// are the deployment's bootstrap set (configuration, never written).
    pub generation: MatchmakerGeneration,
    /// The members of `generation` for a generation this matchmaker
    /// activated (empty at generation 0, whose set is configuration).
    pub(crate) members: Vec<MatchmakerId>,
    /// Where this matchmaker stands in `generation`.
    pub phase: MatchmakerPhase,
    /// The format marker: the deployment's init wrote it on a new, empty
    /// store. A store with no marker and nothing written lost its contents
    /// (a wiped or replaced disk, MMP §2.1: a matchmaker that loses its
    /// state is not the crash-recovery machine the protocol assumes), so it
    /// boots [`MatchmakerPhase::Inactive`] and waits for a handover to
    /// replace it. Only a marked fresh store of a bootstrap member boots
    /// active at generation 0. Every write keeps the marker.
    #[cfg_attr(feature = "serde", serde(default))]
    pub formatted: bool,
    /// The chosen successor of `generation`, once learned: what a frozen
    /// matchmaker answers a late proposer with (the discovery chain).
    pub successor: Option<MatchmakerSet>,
    /// The target that the `Stop` which froze `generation` named (MMP §5:
    /// the proposer chooses `M_new` before it stops `M_old`). The first
    /// `Stop` writes it with the freeze; a later `Stop` does not change it.
    /// A node that meets the frozen generation with no successor proposes
    /// this target again, so a finish keeps the size and the members that
    /// the reconfiguration chose. `None` before a freeze, and after a freeze
    /// that a learned successor made (the successor then answers).
    #[cfg_attr(feature = "serde", serde(default))]
    pub target: Option<Vec<MatchmakerId>>,
    /// This matchmaker's acceptor record in the decree that chooses
    /// `generation`'s successor. Reset at every activation.
    pub decree: DecreeRecord,
    /// Bootstraps for proposed later generations this matchmaker is a member
    /// of, keyed by the proposed set, inactive until one is chosen.
    pub pending: Vec<PendingBootstrap>,
    /// The scalars of the journal this matchmaker serves: one matchmaker,
    /// one journal (Pierre, 2026-11-22, #1430 (tenant catalog in the cell)).
    #[cfg_attr(feature = "serde", serde(default))]
    pub journal: JournalScalars,
}

impl MatchmakerHardState {
    /// The scalars of a new, empty store that the deployment's init
    /// formatted: nothing written yet, and the format marker on. A bootstrap
    /// member boots active for generation 0 from it; [`Default`] is a store
    /// with no marker, which boots inactive.
    #[must_use]
    pub fn formatted() -> Self {
        // Each field by name: cargo-mutants cannot select a mutant of a
        // struct update (`..Self::default()`).
        Self {
            generation: MatchmakerGeneration::default(),
            members: Vec::new(),
            phase: MatchmakerPhase::default(),
            formatted: true,
            successor: None,
            target: None,
            decree: DecreeRecord::default(),
            pending: Vec::new(),
            journal: JournalScalars::default(),
        }
    }

    /// The journal's GC watermark: [`Ballot::zero`] when nothing was
    /// collected.
    #[must_use]
    pub fn gc_watermark(&self) -> Ballot {
        self.journal.gc_watermark
    }

    /// The journal's effective configuration, `None` when no
    /// reconfiguration was ever registered here.
    #[must_use]
    pub(crate) fn effective(&self) -> Option<&(Ballot, AcceptorConfig)> {
        self.journal.effective.as_ref()
    }

    /// The retired node that `config` names, if any: what refuses a
    /// registration of `config` ([`JournalScalars::retired`]).
    #[must_use]
    pub(crate) fn retired_in(&self, config: &AcceptorConfig) -> Option<NodeId> {
        self.journal
            .retired
            .iter()
            .find(|(n, record)| record.retired && config.contains(**n))
            .map(|(n, _)| *n)
    }

    /// Whether this matchmaker holds `node` as retired.
    #[must_use]
    pub(crate) fn retired_in_record(&self, node: NodeId) -> bool {
        self.journal
            .retired
            .get(&node)
            .is_some_and(|record| record.retired)
    }
}

/// The set `scalars` describes, resolved against the deployment's
/// `bootstrap` membership: generation 0's bootstrap set until a generation
/// is durably activated or frozen.
///
/// Shared, rather than re-derived: [`Matchmaker`] reads it from its own
/// scalars and the handover model checker reads it from a *disk* the
/// matchmaker is not booted from, and two copies of this rule would let a
/// checker agree with a resolution the core does not make.
pub(crate) fn resolved_set(
    scalars: &MatchmakerHardState,
    bootstrap: &[MatchmakerId],
) -> MatchmakerSet {
    let set = if scalars.generation == MatchmakerGeneration(0) && scalars.members.is_empty() {
        MatchmakerSet::new(MatchmakerGeneration(0), bootstrap.to_vec())
    } else {
        MatchmakerSet::new(scalars.generation, scalars.members.clone())
    };
    assert!(
        set.generation == scalars.generation,
        "the resolved set is the durable generation"
    );
    assert!(
        !set.members().is_empty(),
        "a resolved set names a matchmaker"
    );
    set
}

/// Where `scalars` stand, resolved the same way: a fresh store with the
/// format marker makes a bootstrap member active for generation 0; any other
/// fresh store (a spare, or a store that lost its contents) is inactive.
///
/// `bootstrap` must be sorted (both callers keep it so).
pub(crate) fn resolved_phase(
    scalars: &MatchmakerHardState,
    id: MatchmakerId,
    bootstrap: &[MatchmakerId],
) -> MatchmakerPhase {
    let phase = match scalars.phase {
        MatchmakerPhase::Fresh => {
            if scalars.formatted && bootstrap.binary_search(&id).is_ok() {
                MatchmakerPhase::Active
            } else {
                MatchmakerPhase::Inactive
            }
        }
        phase => phase,
    };
    // A resolved phase is never `Fresh`: a fresh store is a bootstrap member
    // or a spare, nothing in between.
    assert!(
        phase != MatchmakerPhase::Fresh,
        "a resolved phase is never fresh"
    );
    if scalars.phase != MatchmakerPhase::Fresh {
        assert!(phase == scalars.phase, "a durable phase resolves to itself");
    }
    phase
}

/// Raise a held effective configuration to `(ballot, config)` only when
/// `ballot` is **strictly** higher than the one held (a tie keeps the held
/// value). Returns whether it moved.
///
/// The one monotone rule every holder of an effective configuration folds
/// through: the candidate's matchmaking phase, a matchmaker's registration,
/// the handover's reconstruction and a generation's activation.
pub(crate) fn raise_effective(
    held: &mut Option<(Ballot, AcceptorConfig)>,
    ballot: Ballot,
    config: &AcceptorConfig,
) -> bool {
    let raised = if held.as_ref().is_none_or(|(newest, _)| ballot > *newest) {
        *held = Some((ballot, config.clone()));
        true
    } else {
        false
    };
    // Monotone in its ballot: whatever was offered, the held scalar is at
    // least as new.
    assert!(
        held.as_ref().is_some_and(|(newest, _)| *newest >= ballot),
        "the effective configuration covers every ballot offered"
    );
    if raised {
        assert!(
            held.as_ref().is_some_and(|(_, c)| c == config),
            "a raised effective configuration is the one offered"
        );
    }
    raised
}

/// A matchmaker's static configuration: its identity and the deployment's
/// bootstrap matchmaker set (generation 0).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MatchmakerConfig {
    /// This matchmaker's identity.
    pub id: MatchmakerId,
    /// The bootstrap set: the members of generation 0.
    pub bootstrap: Vec<MatchmakerId>,
}

/// One ledger record: the configuration registered under a ballot, and
/// what [kind](RegistrationKind) it was: an **operator's reconfiguration**
/// (a leader moving the cluster to a new acceptor set,
/// `ColocatedNode::reconfigure`) or a candidate restating the configuration it
/// believed in force.
///
/// **The effective configuration is a registration fact, not a Paxos-chosen
/// value.** A reconfiguration is in force once its record reached a
/// matchmaker quorum — before any Phase 1 or Phase 2 under the new set
/// completes — and stays in force until a higher-ballot flagged record
/// lands. The full contract, with its consequences (what `accepted: true`
/// promises, overlapping reconfigurations, why beliefs never count), is the
/// *effective configuration* section of the leader-side matchmaking module
/// (`node/matchmaking.rs`).
///
/// The kind is what makes the ledger answer "which configuration is in
/// force?" without treating every registration as a fact: an ordinary
/// campaign registers a *belief* (possibly stale, possibly abandoned), and a
/// ledger full of beliefs made "adopt the newest registration" flip-flop
/// between two candidates' beliefs forever. A reconfiguration registration is
/// an explicit request, and requests are monotone by ballot: the
/// highest-ballot one a matchmaker quorum holds is the **effective
/// configuration** — the one every ordinary campaign must register (see
/// `ColocatedNode::on_match_reply`). Once a reconfiguration's matchmaking has
/// completed at a matchmaker quorum, quorum intersection hands that record
/// to every later campaign's matchmaking, so no later ordinary election can
/// reinstate a superseded configuration; before that it may be lost like any
/// proposal that never reached a quorum.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Registration {
    /// The acceptor configuration registered.
    pub config: AcceptorConfig,
    /// What kind of registration this is.
    pub kind: RegistrationKind,
}

/// Why a configuration was registered — the ledger's distinction between a
/// *belief* and a *fact*, and the one thing that decides whether a record
/// can move the effective configuration.
///
/// It is an enum rather than a `bool` because both values are meaningful and
/// neither is the "off" state: a campaign is always one or the other, and
/// `reconfiguration: false` read at a call site says nothing about which
/// (review finding F7 of the core-roles report).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RegistrationKind {
    /// A candidate restating the configuration it *believes* is in force —
    /// possibly stale, possibly abandoned. Never a fact.
    #[default]
    Belief,
    /// An operator's explicit change, through
    /// [`ColocatedNode::reconfigure`](crate::ColocatedNode::reconfigure). Monotone by
    /// ballot, and the only kind the effective configuration is read from.
    Reconfiguration,
}

impl RegistrationKind {
    /// Whether this is an operator's explicit change.
    #[must_use]
    pub fn is_reconfiguration(self) -> bool {
        matches!(self, Self::Reconfiguration)
    }
}

impl Registration {
    /// A candidate's belief: the configuration it intends to run with.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn belief(config: AcceptorConfig) -> Self {
        let registration = Self {
            config,
            kind: RegistrationKind::Belief,
        };
        assert!(
            !registration.kind.is_reconfiguration(),
            "a belief is no reconfiguration"
        );
        registration
    }

    /// A reconfiguration request: the configuration a leader moves to.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn reconfiguration(config: AcceptorConfig) -> Self {
        let registration = Self {
            config,
            kind: RegistrationKind::Reconfiguration,
        };
        assert!(
            registration.kind.is_reconfiguration(),
            "a reconfiguration is flagged"
        );
        registration
    }
}
