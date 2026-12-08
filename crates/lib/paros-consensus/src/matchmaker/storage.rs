//! The matchmaker's **read-only recovery port**: how a boot reads the durable
//! registry back, one record at a time.

use std::collections::BTreeMap;

use super::{MatchmakerHardState, MatchmakerWriteOp, Registration};
use crate::types::Ballot;

/// The read-only recovery port of a matchmaker — the registry's
/// [`crate::Storage`]: the scalars, then the records one by one. The **application**
/// implements it and owns *all* writes; the core only ever *reads back*, once
/// at construction, what the driver has already persisted from the
/// [`MatchmakerWriteOp`]s of each batch. [`MemRegistry`] is the reference
/// implementation: it holds both halves in memory.
///
/// # Why a per-record port and not a state blob
///
/// A matchmaker could be booted from one `(registry map, watermark)` value —
/// the registry is small. It is not, on purpose, because the registry is
/// durable state that **will rot**, and the CTRL recovery story built for the
/// accepted log (Stages 7–8: `docs/analysis/storage/ctrl-multipaxos-restatement.md`)
/// only applies to state the core reads *record by record* through a port the
/// storage layer can classify at its seam:
///
/// - **Detection lives in the write layer's `boot_scan`, per record.** Each
///   registration is one checksummed record with its identity — the ballot —
///   in the checksummed region, so a torn, misdirected or bit-flipped
///   registration is classified *before* any byte reaches this port, exactly
///   as an accepted entry is. A blob would have one checksum for the whole
///   registry and one verdict: crash.
/// - **The tri-state lands here.** CTRL's insight for the log — a record whose
///   *value* is lost but whose *identity* survived must be reported as
///   `faulty`, never as "nothing here" — holds for the registry with the same
///   force: a lost registration answered as "no configuration below `b`"
///   under-reports a history, which is precisely the bug class matchmakers
///   exist to prevent. The repair is not a local one: a matchmaker whose
///   durable state is unusable is **replaced** through a matchmaker-set
///   reconfiguration (the module doc's *Generations*), reconstructed from the
///   surviving quorum — never repaired in place.
/// - **Per-record writes are what make the seams honest.** The driver applies
///   one [`MatchmakerWriteOp`](crate::matchmaker::MatchmakerWriteOp) per record and fsyncs the batch before the
///   reply leaves; a boot that reads records back one by one is the read-side
///   pair of that write ordering, and the audit compares the two.
///
/// Bootstrap and restart are the same path: a fresh matchmaker is an empty
/// port. The format marker in the scalars
/// ([`MatchmakerHardState::formatted`]) tells a new store from a store that
/// lost its contents: only the first boots a bootstrap member active. All methods are infallible: a record that fails its integrity check
/// never reaches the core (the scan withholds it, and crashes or classifies).
pub trait RegistryStorage {
    /// The durable scalars to initialize the matchmaker with. Called once, at
    /// construction.
    fn initial_state(&self) -> MatchmakerHardState;

    /// Every registration record with its ballot, in ascending ballot
    /// order, each ballot once — the per-record walk, the twin of
    /// [`crate::Storage::accepted`] over `first_slot..=last_slot`. Called
    /// once, at construction.
    fn registrations(&self) -> Vec<(Ballot, Registration)>;
}

/// The reference in-memory registry: the durable scalars and the per-ballot
/// registration records, stored separately (never one blob), with the
/// library's semantics for each [`MatchmakerWriteOp`] — what a driver's
/// storage must do, written once so tests, model checkers and examples reboot
/// a [`Matchmaker`](super::Matchmaker) from the writes it actually staged
/// rather than from a snapshot of its live state.
///
/// It is the read port ([`RegistryStorage`]) plus [`MemRegistry::apply`], the
/// write side. It is *not* a storage engine: nothing rots, nothing tears, and
/// [`MemRegistry::apply`] never fails.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemRegistry {
    hard_state: MatchmakerHardState,
    registry: BTreeMap<Ballot, Registration>,
}

impl MemRegistry {
    /// A registry holding `hard_state` and `registrations` — a boot image.
    #[must_use]
    pub fn new(
        hard_state: MatchmakerHardState,
        registrations: BTreeMap<Ballot, Registration>,
    ) -> Self {
        Self {
            hard_state,
            registry: registrations,
        }
    }

    /// A new, empty store that the deployment's init formatted: the store of
    /// a bootstrap member at its first boot. [`Default`] is a store with no
    /// format marker: what a wiped or replaced disk reads as.
    #[must_use]
    pub fn formatted() -> Self {
        Self::new(MatchmakerHardState::formatted(), BTreeMap::new())
    }

    /// The durable scalars as they stand.
    #[must_use]
    pub fn hard_state(&self) -> &MatchmakerHardState {
        &self.hard_state
    }

    /// The registration records as they stand, in ballot order.
    #[must_use]
    pub fn registrations(&self) -> &BTreeMap<Ballot, Registration> {
        &self.registry
    }

    /// Drop the records below the durable watermark.
    fn collect(&mut self) {
        self.registry = self.registry.split_off(&self.hard_state.gc_watermark());
    }

    /// Apply one staged write, with the semantics the op documents:
    /// [`Register`](MatchmakerWriteOp::Register) appends the record;
    /// [`SetGcWatermark`](MatchmakerWriteOp::SetGcWatermark) raises the
    /// watermark (never lowers it) and drops every record below it;
    /// [`SetScalars`](MatchmakerWriteOp::SetScalars) replaces the scalars,
    /// keeping the higher of the two watermarks and dropping below it;
    /// [`InstallRegistry`](MatchmakerWriteOp::InstallRegistry) replaces both,
    /// the records filtered at the installed watermark.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn apply(&mut self, op: &MatchmakerWriteOp) {
        match op {
            MatchmakerWriteOp::Register {
                ballot,
                registration,
            } => {
                // The persist half of the pair `Matchmaker::new` reads back:
                // a registration lands at or above the floor.
                assert!(
                    *ballot >= self.hard_state.gc_watermark(),
                    "a registration is persisted at or above the watermark"
                );
                self.registry.insert(*ballot, registration.clone());
            }
            MatchmakerWriteOp::SetGcWatermark { watermark } => {
                // The read half of the pair at the end of `apply`: the
                // store already holds nothing below its watermark, so a
                // lower or equal watermark changes nothing, and a bad boot
                // image fails here and is not trimmed in silence.
                assert!(
                    self.registry
                        .keys()
                        .next()
                        .is_none_or(|first| *first >= self.hard_state.gc_watermark()),
                    "a persisted registry holds nothing below its watermark"
                );
                // The store keeps the higher of the two watermarks.
                let raised = (*watermark).max(self.hard_state.gc_watermark());
                self.hard_state.journal.gc_watermark = raised;
                self.collect();
                assert!(
                    self.hard_state.gc_watermark() >= *watermark,
                    "a persisted watermark covers the raise"
                );
            }
            MatchmakerWriteOp::SetScalars(scalars) => {
                let kept = self.hard_state.gc_watermark();
                self.hard_state = scalars.clone();
                // The store keeps the higher of the two watermarks.
                let watermark = self.hard_state.gc_watermark().max(kept);
                self.hard_state.journal.gc_watermark = watermark;
                self.collect();
            }
            MatchmakerWriteOp::InstallRegistry {
                scalars,
                registrations,
            } => {
                self.hard_state = scalars.clone();
                self.registry = registrations
                    .range(scalars.gc_watermark()..)
                    .map(|(b, r)| (*b, r.clone()))
                    .collect();
            }
        }
        // Whatever the op, the store holds nothing below the floor.
        assert!(
            self.registry
                .keys()
                .next()
                .is_none_or(|b| *b >= self.hard_state.gc_watermark()),
            "a persisted registry holds nothing below its watermark"
        );
    }
}

impl RegistryStorage for MemRegistry {
    fn initial_state(&self) -> MatchmakerHardState {
        self.hard_state.clone()
    }

    fn registrations(&self) -> Vec<(Ballot, Registration)> {
        self.registry
            .iter()
            .map(|(ballot, registration)| (*ballot, registration.clone()))
            .collect()
    }
}
