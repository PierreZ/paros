//! The matchmaker's **durable state**: its generation phase, the pending
//! bootstraps of a proposed successor, the scalars persisted whole, its static
//! configuration, and the ledger record a registration writes.
//!
//! Everything here is what a reboot reads back through
//! [`RegistryStorage`](super::RegistryStorage); nothing here decides anything.

use std::collections::{BTreeMap, BTreeSet};

use crate::contract::limits::REGISTRY_PAGE;
use crate::membership::{
    AcceptorConfig, Endpoint, MatchmakerGeneration, MatchmakerId, MatchmakerSet,
};
use crate::types::{Ballot, FNV_OFFSET, NodeId, fnv1a};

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
    pub vote: Option<(Ballot, MatchmakerSet)>,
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

/// The journal's registry as a handover carries it: the watermark, every
/// registration at or above it, the retirement records. A matchmaker serves one journal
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
    /// The retired nodes of the journal (for a reconstruction: the nodes
    /// that every member of the frozen quorum holds, see
    /// `JournalScalars::retired`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub retired: BTreeSet<NodeId>,
}

impl JournalRegistry {
    /// Whether this registry says nothing: no floor, no record and no
    /// retirement. A fresh
    /// matchmaker reads exactly so.
    #[must_use]
    pub fn is_blank(&self) -> bool {
        self.gc_watermark == Ballot::zero() && self.history.is_empty() && self.retired.is_empty()
    }

    /// The digest of the whole registry: an FNV-1a fold over the watermark,
    /// each ballot with its registration in ballot order, and each retired
    /// node. It reads every field that `PartialEq` reads, so two equal
    /// registries digest the same; a registry rebuilt from pages is checked
    /// against the digest each page carries ([`RegistryPage`]).
    ///
    /// # Panics
    ///
    /// If a count does not fit in `u64`: it always does.
    #[must_use]
    pub fn digest(&self) -> u64 {
        let ballot = |hash: u64, b: Ballot| {
            let hash = fnv1a(hash, &b.round.to_le_bytes());
            let hash = fnv1a(hash, &b.node.0.to_le_bytes());
            fnv1a(hash, &b.step.to_le_bytes())
        };
        let count = |hash: u64, n: usize| {
            fnv1a(
                hash,
                &u64::try_from(n).expect("a count fits in u64").to_le_bytes(),
            )
        };
        let mut hash = ballot(FNV_OFFSET, self.gc_watermark);
        hash = count(hash, self.history.len());
        for (b, registration) in &self.history {
            hash = ballot(hash, *b);
            hash = fnv1a(hash, &[u8::from(registration.kind.is_reconfiguration())]);
            hash = registration.config.fold_digest(hash);
        }
        hash = count(hash, self.retired.len());
        for node in &self.retired {
            hash = fnv1a(hash, &node.0.to_le_bytes());
        }
        hash
    }

    /// The page of this registry that starts at `from` (`None`: the start)
    /// and holds at most `max` registrations, in ballot order. Every page
    /// carries the digest, the watermark and the retired nodes of the whole
    /// registry; `next_from_ballot` names where the next page starts, and is
    /// `None` on the last.
    ///
    /// # Panics
    ///
    /// If `max` is zero: a page carries at least one registration.
    #[must_use]
    pub fn page(&self, from: Option<Ballot>, max: usize) -> RegistryPage {
        assert!(max > 0, "a registry page carries at least one registration");
        let mut rest = match from {
            None => self.history.range(..),
            Some(from) => self.history.range(from..),
        };
        let history: BTreeMap<Ballot, Registration> = rest
            .by_ref()
            .take(max)
            .map(|(b, r)| (*b, r.clone()))
            .collect();
        let next_from_ballot = rest.next().map(|(b, _)| *b);
        let page = RegistryPage {
            digest: self.digest(),
            gc_watermark: self.gc_watermark,
            retired: self.retired.clone(),
            from_ballot: from,
            history,
            next_from_ballot,
        };
        assert!(page.history.len() <= max, "a page holds at most max");
        assert!(
            page.next_from_ballot.is_none() || page.history.len() == max,
            "only a full page has a next one"
        );
        page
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

/// One page of a [`JournalRegistry`] as a handover carries it (M16 in
/// `docs/design/paper-departures.md`, #1873 (page the handover registry)):
/// a stop answer and a bootstrap come in pages, so no packet grows with
/// the registry. The cursor is a ballot, as for a matchmaking page (M10).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RegistryPage {
    /// The digest of the whole registry ([`JournalRegistry::digest`]).
    pub digest: u64,
    /// The watermark of the whole registry.
    pub gc_watermark: Ballot,
    /// The retired nodes of the whole registry.
    pub retired: BTreeSet<NodeId>,
    /// Where this page starts (`None`: the start).
    pub from_ballot: Option<Ballot>,
    /// The registrations of this page, in ballot order.
    pub history: BTreeMap<Ballot, Registration>,
    /// Where the next page starts; `None` on the last page.
    pub next_from_ballot: Option<Ballot>,
}

/// A registry rebuilt from its pages, one page at a time and in cursor
/// order: what a reconfigurer holds for a frozen member whose last page has
/// not come yet. A page is taken only at the cursor this holds, and only
/// when its digest, watermark and retired nodes are those of the first
/// page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PagedRegistry {
    /// The pages taken so far, folded.
    registry: JournalRegistry,
    /// The digest every page names.
    digest: u64,
    /// Where the next page starts.
    next: Option<Ballot>,
}

/// What [`PagedRegistry::take`] made of a page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PageTaken {
    /// The page is not the one asked for, names another registry, or
    /// holds more than [`REGISTRY_PAGE`] registrations: nothing changed.
    Ignored,
    /// The page is taken; the next one starts at this ballot.
    More(Ballot),
    /// The last page is taken and the registry matches its digest.
    Whole(JournalRegistry),
    /// The last page is taken, but the rebuilt registry does not match its
    /// digest or holds a registration below its watermark: the walk starts
    /// again.
    Broken,
}

impl PagedRegistry {
    /// Take `page` into the walk `held` (`None`: no page taken yet).
    #[must_use]
    pub fn take(held: Option<&Self>, page: RegistryPage) -> (PageTaken, Option<Self>) {
        let cursor = held.and_then(|h| h.next);
        if page.from_ballot != cursor
            || page.history.len() > REGISTRY_PAGE
            || held.is_some_and(|h| {
                h.digest != page.digest
                    || h.registry.gc_watermark != page.gc_watermark
                    || h.registry.retired != page.retired
            })
            || page.history.keys().any(|b| cursor.is_some_and(|c| *b < c))
        {
            return (PageTaken::Ignored, held.cloned());
        }
        let mut walk = held.cloned().unwrap_or_else(|| Self {
            registry: JournalRegistry {
                gc_watermark: page.gc_watermark,
                history: BTreeMap::new(),
                retired: page.retired.clone(),
            },
            digest: page.digest,
            next: None,
        });
        walk.registry.history.extend(page.history);
        match page.next_from_ballot {
            Some(next)
                if walk
                    .registry
                    .history
                    .keys()
                    .next_back()
                    .is_none_or(|last| next > *last) =>
            {
                walk.next = Some(next);
                (PageTaken::More(next), Some(walk))
            }
            Some(_) => (PageTaken::Broken, None),
            None => {
                let whole = walk.registry;
                if whole.digest() == walk.digest && whole.holds_nothing_below() {
                    (PageTaken::Whole(whole), None)
                } else {
                    (PageTaken::Broken, None)
                }
            }
        }
    }

    /// Where the next page starts.
    #[must_use]
    pub fn next(&self) -> Option<Ballot> {
        self.next
    }

    /// The digest of the whole registry that the walk rebuilds.
    #[must_use]
    pub fn digest(&self) -> u64 {
        self.digest
    }
}

/// A successor generation's initial state, handed to each of its members by
/// the reconfigurer and held **pending** until the decree chooses that set.
/// It becomes the per-record registry only at activation.
///
/// **Why two reconstructions may meet.** Two reconfigurers may bootstrap
/// one proposed set from two frozen quorums. Each reconstruction is valid:
/// every completed registration and effective floor reached a quorum of
/// the frozen generation, so every frozen quorum's
/// reconstruction carries it. A member holds the first bootstrap it gets
/// for a set and never replaces it, so a set chosen on held bootstraps
/// activates on them.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PendingBootstrap {
    /// The proposed successor set.
    pub set: MatchmakerSet,
    /// The reconstructed registry: the maximum watermark, the union at or
    /// above it, and the merge of the retirement records over the frozen
    /// quorum.
    pub registry: JournalRegistry,
}

/// The journal's durable scalars at a matchmaker: its GC watermark and the
/// retirement records. Persisted whole with the matchmaker's other scalars; a fresh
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
    /// The nodes this matchmaker holds **retired** from the journal (#1002
    /// (retire fence gaps), decided on 2026-11-12): a node is retired once it
    /// asked a retirement check
    /// ([`MatchPurpose::Retire`](super::MatchPurpose::Retire)) and no
    /// retained registration at or above the floor named it. A completed
    /// retirement (every matchmaker of one generation holds the node) is
    /// final: a removed node id is never booked again
    /// (`301b57d:specs/tla/retire-fence`, `Rebook = FALSE`). One matchmaker's
    /// record is final only in its generation. Written before the
    /// answer leaves, carried into every successor generation when every
    /// member of the frozen quorum holds it (a completed retirement always
    /// is; the record of a check that did not complete stays behind,
    /// `301b57d:specs/tla/handover-scalars/`). Every
    /// registration naming a retired node is refused
    /// ([`MatchRefusal::Retired`](super::MatchRefusal::Retired)): a node
    /// retires only once every matchmaker of the set holds it here, so no
    /// later registration can make a Phase 1 need its promise.
    #[cfg_attr(feature = "serde", serde(default))]
    pub(crate) retired: BTreeSet<NodeId>,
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
    /// are the deployment's bootstrap set (configuration, written at the
    /// freeze).
    pub generation: MatchmakerGeneration,
    /// The members of `generation`, once this matchmaker froze or activated
    /// it (empty at generation 0 before that: its set is configuration).
    pub(crate) members: Vec<MatchmakerId>,
    /// The endpoint of each of `members`, in their order, or none: the
    /// endpoints the chosen set named (#1869 (pool refills)). Empty when
    /// `members` is, and when the set named no endpoint.
    pub(crate) endpoints: Vec<Endpoint>,
    /// Where this matchmaker stands in `generation`.
    pub phase: MatchmakerPhase,
    /// The identity mark: the deployment's init wrote it on a new, empty
    /// store, when it gave the matchmaker its id. A store with no mark lost
    /// its contents (a wiped or replaced disk, MMP §2.1: a matchmaker that
    /// loses its state is not the crash-recovery machine the protocol
    /// assumes). It never serves, votes or takes a bootstrap under its id,
    /// at any generation (#1766 (matchmaker failure: one owner), rule 1):
    /// it boots [`MatchmakerPhase::Inactive`] and refuses every
    /// `Bootstrap`, so a late copy of an old handover cannot bring it back
    /// with a stale registry. The process comes back as a new matchmaker,
    /// with a new id and a new mark. Only a marked fresh store of a
    /// bootstrap member boots active at generation 0. Every write keeps the
    /// mark.
    #[cfg_attr(feature = "serde", serde(default))]
    pub formatted: bool,
    /// The chosen successor of `generation`, once learned: what a frozen
    /// matchmaker answers a late proposer with (the discovery chain).
    pub successor: Option<MatchmakerSet>,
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
    /// The members of `generation`, once this matchmaker froze or activated
    /// it. Empty at generation 0 before that: its set is configuration.
    #[must_use]
    pub fn members(&self) -> &[MatchmakerId] {
        &self.members
    }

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
            endpoints: Vec::new(),
            phase: MatchmakerPhase::default(),
            formatted: true,
            successor: None,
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

    /// The retired node that `config` names, if any: what refuses a
    /// registration of `config` ([`JournalScalars::retired`]).
    #[must_use]
    pub(crate) fn retired_in(&self, config: &AcceptorConfig) -> Option<NodeId> {
        self.journal
            .retired
            .iter()
            .copied()
            .find(|n| config.contains(*n))
    }

    /// Whether this matchmaker holds `node` as retired.
    #[must_use]
    pub(crate) fn retired_in_record(&self, node: NodeId) -> bool {
        self.journal.retired.contains(&node)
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
        let endpoints = scalars
            .members
            .iter()
            .copied()
            .zip(scalars.endpoints.iter().cloned())
            .collect();
        MatchmakerSet::new(scalars.generation, scalars.members.clone()).with_endpoints(endpoints)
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
/// stores. Both are records like any other: every later Phase 1 covers the
/// configuration until a GC floor rises above it (MMP §3.3), and no record
/// decides which configuration a node campaigns with (MMP §4.2).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Registration {
    /// The acceptor configuration registered.
    pub config: AcceptorConfig,
    /// What kind of registration this is.
    pub kind: RegistrationKind,
}

/// Why a configuration was registered: a candidate's stored
/// configuration, or a leader's move to a new acceptor set. A node sends a
/// reconfiguration bound to the order that started it
/// ([`Bound::Order`](super::Bound::Order)), never to a ballot, so a
/// matchmaker never refuses one as released.
///
/// It is an enum rather than a `bool` because both values are meaningful and
/// neither is the "off" state: a campaign is always one or the other, and
/// `reconfiguration: false` read at a call site says nothing about which
/// (review finding F7 of the core-roles report).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RegistrationKind {
    /// A candidate restating the configuration it stores — possibly stale,
    /// possibly abandoned.
    #[default]
    Belief,
    /// An operator's explicit change, through
    /// [`ColocatedNode::reconfigure`](crate::ColocatedNode::reconfigure).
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
