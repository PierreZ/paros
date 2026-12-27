//! The store of a matchmaker: [`MatchmakerStore`].

use std::collections::BTreeMap;
use std::io;

use moonpool_core::LocalStorageProvider;
use moonpool_journal::{Batch, ID_SIZE, Journal, JournalConfig, JournalId};
use paros_consensus::Ballot;
use paros_consensus::matchmaker::{
    MatchmakerHardState, MatchmakerWriteOp, MemRegistry, Registration,
};
use paros_journal::ports::{Scrub, Storage};

use super::files;
use super::files::{
    PART_BYTES, clear, commit, commit_failed, device_failed, gone, open_failed, read_failed,
    refused,
};
use super::node::{ballot_id, id_ballot};

/// The position of the scalars of a matchmaker. Each registration takes
/// the next position below it, so the two never meet.
pub const SCALARS: u64 = u64::MAX;

/// The stamp of the scalars `state` and of the clear of an install: the
/// generation of the matchmaker set they describe.
fn generation_stamp(state: &MatchmakerHardState) -> u64 {
    state.generation.0
}

/// The metainfo of a matchmaker store: a marker that tells it from a store
/// of another kind. The scalars are an entry, at [`SCALARS`].
const MARK: &[u8] = b"paros-journal matchmaker";

/// The store of a matchmaker on a moonpool journal in directory `dir`.
///
/// Each batch is one commit: a `Register` puts the registration at the
/// next position, a `SetGcWatermark` clears the positions of the
/// registrations below the new watermark, an `InstallRegistry` clears every
/// registration and puts the new ones, and each batch that changes the
/// scalars puts them at [`SCALARS`]. So the registrations and the scalars of
/// a batch are kept whole or absent together.
///
/// The stamp of each write (moonpool-journal keeps a `u64` with every put
/// and clear) is the Paxos time it belongs to: a registration carries the
/// round of its ballot, the scalars and the clear of an install carry the
/// generation of the matchmaker set, and the clear of the registrations
/// below a raised watermark carries the round of that watermark.
///
/// A store with no journal (never formatted, a wiped disk, or a [`clear`] that
/// a stop cut) refuses to load ([`is_gone`](super::is_gone)): the task stops,
/// and its matchmaker never serves under its id again (#1766 (matchmaker failure: one owner), rule 1). Only
/// [`MatchmakerStore::format`] writes the identity mark, once, when the
/// program creates the task.
pub struct MatchmakerStore<P: LocalStorageProvider> {
    provider: P,
    dir: String,
    id: JournalId,
    config: JournalConfig,
    /// The open journal and what it holds, from the last load.
    open: Option<Open<P>>,
}

/// What a loaded store holds.
struct Open<P: LocalStorageProvider> {
    journal: Journal<P>,
    /// The registry as it stands.
    registry: MemRegistry,
    /// The position of each registration of the registry.
    positions: BTreeMap<Ballot, u64>,
    /// The position of the next registration.
    next: u64,
}

impl<P: LocalStorageProvider> MatchmakerStore<P> {
    /// The store in `dir`, with the moonpool journal `id`. It reads nothing
    /// before [`Storage::load`]. The store puts no time limit on an I/O:
    /// give it a provider in [`Bounded`](crate::Bounded), else a hung device
    /// hangs the task ([`Storage`]'s time limit).
    #[must_use]
    pub fn new(provider: P, dir: &str, id: JournalId, config: JournalConfig) -> Self {
        Self {
            provider,
            dir: dir.to_string(),
            id,
            config,
            open: None,
        }
    }

    /// Formats the store of a new matchmaker: it deletes what `dir` holds,
    /// then creates the journal with the identity mark
    /// ([`MatchmakerHardState::formatted`]), for a member of the bootstrap
    /// set and for a spare alike. A store that holds no mark lost its
    /// contents, and its matchmaker never serves under its id again (#1766
    /// (matchmaker failure: one owner), rule 1). The store is formatted when
    /// this returns.
    ///
    /// # Errors
    ///
    /// The provider failed.
    pub async fn format(
        provider: P,
        dir: &str,
        id: JournalId,
        config: JournalConfig,
    ) -> io::Result<()> {
        clear(&provider, dir).await?;
        let mut journal = files::create(provider, dir, id, config, MARK)
            .await
            .map_err(|e| open_failed("the store of a matchmaker cannot be formatted", e))?;
        let mut batch = Batch::new();
        let scalars = MatchmakerHardState::formatted();
        batch.put(
            SCALARS,
            generation_stamp(&scalars),
            [0; ID_SIZE],
            encode(&scalars)?,
        );
        batch.set_meta(MARK.to_vec());
        journal
            .commit(batch)
            .await
            .map_err(|e| commit_failed("the store of a matchmaker cannot be formatted", e))?;
        Ok(())
    }
}

fn encode<T: serde::Serialize>(value: &T) -> io::Result<Vec<u8>> {
    postcard::to_allocvec(value).map_err(|e| refused("a matchmaker record does not encode", e))
}

fn decode<T: for<'a> serde::Deserialize<'a>>(bytes: &[u8]) -> io::Result<T> {
    postcard::from_bytes(bytes).map_err(|e| refused("a matchmaker record does not decode", e))
}

impl<P: LocalStorageProvider> Storage for MatchmakerStore<P> {
    type Image = MemRegistry;
    type Write = MatchmakerWriteOp;

    async fn load(&mut self) -> io::Result<MemRegistry> {
        self.open = None;
        let opened = files::open(
            self.provider.clone(),
            &self.dir,
            self.id,
            self.config.clone(),
        )
        .await
        .map_err(|e| open_failed("the store of a matchmaker does not open", e))?;
        let Some((mut journal, _recovery)) = opened else {
            return Err(gone("the store of a matchmaker"));
        };
        if journal.meta() != MARK {
            return Err(refused(
                "the store of a matchmaker",
                "it holds another store",
            ));
        }
        let mut scalars = MatchmakerHardState::default();
        let mut registrations = BTreeMap::new();
        let mut positions = BTreeMap::new();
        let mut next = 0;
        let mut part = Some(0);
        while let Some(from) = part {
            let replayed = journal
                .replay(from.., PART_BYTES)
                .await
                .map_err(|e| device_failed("the store of a matchmaker does not read", &e, &e))?;
            for (position, read) in replayed.entries {
                // A damaged record of a matchmaker loses its state: the store
                // refuses, and never repairs the record in place.
                let entry =
                    read.map_err(|e| read_failed("a record of a matchmaker does not read", e))?;
                if position == SCALARS {
                    scalars = decode(&entry.payload)?;
                } else {
                    let ballot = id_ballot(&entry.id);
                    let registration: Registration = decode(&entry.payload)?;
                    registrations.insert(ballot, registration);
                    positions.insert(ballot, position);
                    next = position + 1;
                }
            }
            part = replayed.next;
        }
        let registry = MemRegistry::new(scalars, registrations);
        self.open = Some(Open {
            journal,
            registry: registry.clone(),
            positions,
            next,
        });
        Ok(registry)
    }

    async fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> io::Result<()> {
        let Some(open) = &mut self.open else {
            return Err(refused("a matchmaker store", "it persists before a load"));
        };
        let mut registry = open.registry.clone();
        for write in writes {
            registry.apply(write);
        }
        let install = writes
            .iter()
            .any(|write| matches!(write, MatchmakerWriteOp::InstallRegistry { .. }));
        let mut batch = Batch::new();
        let mut positions = open.positions.clone();
        let mut next = open.next;
        if install {
            batch.clear(0..next, generation_stamp(registry.hard_state()));
            positions.clear();
        } else {
            // The registrations that the batch dropped (below a raised
            // watermark) leave the journal too.
            let kept = registry.registrations();
            let dropped: Vec<Ballot> = positions
                .keys()
                .filter(|ballot| !kept.contains_key(ballot))
                .copied()
                .collect();
            for ballot in dropped {
                if let Some(position) = positions.remove(&ballot) {
                    batch.clear(
                        position..=position,
                        registry.hard_state().gc_watermark().round,
                    );
                }
            }
        }
        for (ballot, registration) in registry.registrations() {
            // A registration is never written again at a ballot held: the
            // core registers strictly above every ballot it holds, and a
            // held one keeps its value. An install replaces them all.
            assert!(
                install
                    || open
                        .registry
                        .registrations()
                        .get(ballot)
                        .is_none_or(|held| held == registration),
                "a held registration keeps its value"
            );
            if !positions.contains_key(ballot) {
                batch.put(
                    next,
                    ballot.round,
                    ballot_id(*ballot),
                    encode(registration)?,
                );
                positions.insert(*ballot, next);
                next += 1;
            }
        }
        if registry.hard_state() != open.registry.hard_state() || install {
            batch.put(
                SCALARS,
                generation_stamp(registry.hard_state()),
                [0; ID_SIZE],
                encode(registry.hard_state())?,
            );
        }
        if batch.is_empty() {
            return Ok(());
        }
        // The metainfo witnesses the batch (its high-water mark): a last
        // batch that no metainfo names reads as torn when its hints are
        // damaged, and its loss would be silent. Witnessed, a double fault
        // of it is a refusal at every load.
        batch.set_meta(MARK.to_vec());
        let what = "a batch of a matchmaker did not commit";
        match commit(&mut open.journal, batch, what).await {
            Ok(()) => {
                open.registry = registry;
                open.positions = positions;
                open.next = next;
                Ok(())
            }
            Err(failed) => {
                // The journal can be poisoned: the next load opens it again.
                self.open = None;
                Err(failed)
            }
        }
    }
    /// A matchmaker store scrubs nothing while it runs: no peer gives it a
    /// damaged entry back, so the damage loses the whole store, and the next
    /// load refuses on it (a merge that meets a damaged entry stops the
    /// task, see `files::merge`). Each call so ends a pass.
    fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
        std::future::ready(Ok(Scrub::UNCHECKED))
    }
}

#[cfg(test)]
mod tests;
