//! What a replica of the replica tier runs on in the simulation, outside
//! paros-journal: one network that each store of the replica reuses
//! ([`Borrowed`]), and the mark of a replica that learns again on a new
//! store ([`Relearned`]).
//!
//! A replica holds no promise and no vote. When its store refuses on damage,
//! the program formats a new store under the same index and runs the replica
//! again on the same runtime: it starts empty and catches up from the nodes.

use std::io;

use moonpool_sim::assert_sometimes;
use paros_consensus::{Slot, WriteOp};
use paros_journal::config::Address;
use paros_journal::ports::{DiskProgress, LearnedStorage, Network, Records, Scrub, Storage};
use paros_journal::wire::Packet;
use paros_journal_moonpool::storage::NodeImage;

use super::held::HeldSlots;
use crate::runner::Recorder;

/// The network of a runtime, lent to one run of the replica: the next run,
/// on a new store, takes the same network.
pub struct Borrowed<'a, N>(pub &'a N);

impl<N: Network> Network for Borrowed<'_, N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        self.0.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        self.0.receive().await
    }

    fn host(&self, address: &Address) -> String {
        self.0.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.0.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.0.is_dead(address)
    }
}

/// The store of a replica. When it is a new store in place of a lost one
/// (`again`), the first batch that holds a learned slot marks that the
/// replica learned again from the nodes.
pub struct Relearned<'a, S> {
    /// The store.
    pub inner: S,
    /// Is the store new, in place of a store that a wipe or damage took?
    pub again: bool,
    /// The judge of the watermarks, which the network of the replica shares.
    pub held: HeldSlots,
    /// Records what the store holds, for the judge of the quiet tail.
    pub recorder: Recorder,
    /// Whether the replica runs at its newest place: the judge reads that store.
    pub newest: &'a (dyn Fn() -> bool + Sync),
    /// Says that the store is open.
    pub opened: &'a (dyn Fn() + Sync),
}

impl<S> Relearned<'_, S> {
    /// Records what the store holds.
    fn holds(&self) {
        if (self.newest)() {
            self.recorder.replica_holds(self.held.end());
        }
    }
}

impl<S> Storage for Relearned<'_, S>
where
    S: LearnedStorage<Image = Option<NodeImage>>,
{
    type Image = S::Image;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<Self::Image> {
        let image = self.inner.load().await?;
        if let Some(image) = &image {
            (self.opened)();
            self.held.opened(image);
            self.holds();
        }
        Ok(image)
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        self.inner.persist(writes).await?;
        let before = self.held.end();
        self.held.persisted(writes);
        if self.held.end() != before {
            self.holds();
        }
        if self.again
            && writes
                .iter()
                .any(|write| matches!(write, WriteOp::Learned { .. }))
        {
            assert_sometimes!(
                true,
                "journal-sim: a replica with a lost store learned again"
            );
            self.again = false;
        }
        Ok(())
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        self.inner.scrub(soon).await
    }
}

impl<S> LearnedStorage for Relearned<'_, S>
where
    S: LearnedStorage<Image = Option<NodeImage>>,
{
    fn progress(&self) -> DiskProgress {
        self.inner.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.inner.keep_recent(bytes);
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        self.inner.recall(slots, max_bytes).await
    }
}
