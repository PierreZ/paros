//! The planted breaks of the stores: a store that loses one kind of write
//! in silence, and says that its batch is durable.
//!
//! A break is a thin wrapper between the recorder and the store
//! ([`Lossy`]): it takes the writes of its kind out of each batch. The task
//! does not know it until it boots and reads less than it wrote. The judge
//! of the stores ([`crate::judge::stores`]) must turn red at that boot, also
//! when nothing that a client sees goes wrong.
//!
//! One break loses reads: the scrub of [`Loss::Scrub`] checks nothing. The
//! judge of the reports of a whole store ([`super::whole`]) must turn red.

use std::io;

use paros_consensus::WriteOp;
use paros_consensus::contract::AcceptorWrite;
use paros_consensus::matchmaker::MatchmakerWriteOp;
use paros_journal::ports::{Scrubbed, Storage};

/// What a broken store loses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Loss {
    /// The promise of a node.
    Promise,
    /// Each vote of a node.
    Votes,
    /// The floor of an acceptor.
    AcceptorFloor,
    /// The trimmed state of a node, with the floor of its replica.
    Trimmed,
    /// The registration fence of a node.
    Fence,
    /// The configuration that a node stores.
    Config,
    /// Each learned record of a node.
    Learned,
    /// The chosen index of a node.
    ChosenIndex,
    /// The highest ballot that a node won.
    Won,
    /// Each registration of a matchmaker.
    Registrations,
    /// No write, but each read of a scrub of a node: each call says that it
    /// ended a pass over the whole store, and it read nothing.
    Scrub,
    /// The scalars of a matchmaker: its phase, its successor and its decree.
    Scalars,
    /// The GC watermark of a matchmaker, when it is written alone.
    Watermark,
}

/// A write that a broken store may lose.
pub trait Losable: Clone {
    /// Is the write of the kind `loss`?
    fn is_of(&self, loss: Loss) -> bool;
}

impl Losable for WriteOp {
    fn is_of(&self, loss: Loss) -> bool {
        match self {
            WriteOp::Acceptor(AcceptorWrite::AppendAccepted { .. }) => loss == Loss::Votes,
            WriteOp::Acceptor(AcceptorWrite::SetPromise(_)) => loss == Loss::Promise,
            WriteOp::AcceptorFloor(_) => loss == Loss::AcceptorFloor,
            WriteOp::Truncate { .. } | WriteOp::TrimmedTo { .. } => loss == Loss::Trimmed,
            WriteOp::RegistrationFence(_) => loss == Loss::Fence,
            WriteOp::StoredConfig(_) => loss == Loss::Config,
            WriteOp::Learned { .. } => loss == Loss::Learned,
            WriteOp::SetChosenIndex(_) => loss == Loss::ChosenIndex,
            WriteOp::Phase2Opened(_) => loss == Loss::Won,
            _ => false,
        }
    }
}

impl Losable for MatchmakerWriteOp {
    fn is_of(&self, loss: Loss) -> bool {
        match self {
            MatchmakerWriteOp::Register { .. } => loss == Loss::Registrations,
            MatchmakerWriteOp::SetScalars(_) => loss == Loss::Scalars,
            MatchmakerWriteOp::SetGcWatermark { .. } => loss == Loss::Watermark,
            MatchmakerWriteOp::InstallRegistry { .. } => false,
        }
    }
}

/// A store that loses each write of one kind.
pub struct Lossy<S> {
    /// The store.
    pub inner: S,
    /// What it loses, `None` for the store as it is.
    pub loss: Option<Loss>,
}

impl<S: Storage<Write: Losable>> Storage for Lossy<S> {
    type Image = S::Image;
    type Write = S::Write;

    async fn load(&mut self) -> io::Result<S::Image> {
        self.inner.load().await
    }

    async fn persist(&mut self, writes: &[S::Write]) -> io::Result<()> {
        let Some(loss) = self.loss else {
            return self.inner.persist(writes).await;
        };
        let kept: Vec<S::Write> = writes
            .iter()
            .filter(|write| !write.is_of(loss))
            .cloned()
            .collect();
        self.inner.persist(&kept).await
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrubbed> {
        if self.loss == Some(Loss::Scrub) {
            return Ok(Scrubbed::Pass);
        }
        self.inner.scrub(soon).await
    }
}
