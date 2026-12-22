//! What a program sees of the tasks of its machine.

use paros_consensus::WriteOp;
use paros_consensus::matchmaker::{MatchmakerWriteOp, RegistryStorage};
use paros_control::cell::Task;
use paros_journal::ports::{Network, Storage};

/// Stands between each task of a machine and its ports, to count, to log or
/// to judge what passes. It changes nothing.
///
/// Each port has a type of its own, so the caller of a machine sees whether
/// its futures can move between threads.
pub trait Watch {
    /// The store of a node.
    type Node<S, I>: Storage<Image = Option<I>, Write = WriteOp>
    where
        S: Storage<Image = Option<I>, Write = WriteOp>,
        I: paros_consensus::Storage;

    /// The store of a matchmaker.
    type Matchmaker<S>: Storage<Image = S::Image, Write = MatchmakerWriteOp>
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    /// The network of a task.
    type Network<N: Network>: Network;

    /// `task` runs from its `store`. The machine calls it before
    /// [`Watch::network`].
    fn node<S, I>(&self, task: Task, store: S) -> Self::Node<S, I>
    where
        S: Storage<Image = Option<I>, Write = WriteOp>,
        I: paros_consensus::Storage;

    /// `task` runs from its `store`. The machine calls it before
    /// [`Watch::network`].
    fn matchmaker<S>(&self, task: Task, store: S) -> Self::Matchmaker<S>
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    /// `task` runs on `network`. A node with no call of [`Watch::node`]
    /// before it only answers that its store is lost.
    fn network<N: Network>(&self, task: Task, network: N) -> Self::Network<N>;
}

/// Watches nothing.
#[derive(Clone, Copy, Debug, Default)]
pub struct Unwatched;

impl Watch for Unwatched {
    type Node<S, I>
        = S
    where
        S: Storage<Image = Option<I>, Write = WriteOp>,
        I: paros_consensus::Storage;

    type Matchmaker<S>
        = S
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    type Network<N: Network> = N;

    fn node<S, I>(&self, _: Task, store: S) -> S
    where
        S: Storage<Image = Option<I>, Write = WriteOp>,
        I: paros_consensus::Storage,
    {
        store
    }

    fn matchmaker<S>(&self, _: Task, store: S) -> S
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage,
    {
        store
    }

    fn network<N: Network>(&self, _: Task, network: N) -> N {
        network
    }
}
