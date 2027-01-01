//! What a program sees of the disk and of the tasks of its machine.

use paros_client::election::Registers;
use paros_consensus::matchmaker::{MatchmakerWriteOp, RegistryStorage};
use paros_control::cell::health::Heard;
use paros_control::cell::{Description, MachineId, Step, Task, View};
use paros_journal::ports::{LearnedStorage, Network, Storage};
use paros_journal_moonpool::storage::NodeImage;
use paros_metrics::Metrics;
use paros_replicated_state_machine::journal::Journal;

/// A handle that a machine opens on one of the two journals that a cell keeps
/// for itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CellHandle {
    /// Reads the control journal, which holds the state of the cell. Every
    /// machine has one.
    Reader,
    /// The one of the controller on the control journal. It leads that journal.
    Controller,
    /// The one of the candidate on the journal that elects the controller. Nobody
    /// leads that journal.
    Candidate,
}

impl CellHandle {
    /// Its name in the address of the handle.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Reader => "reader",
            Self::Controller => "controller",
            Self::Candidate => "candidate",
        }
    }
}

/// What a machine found on its disk when it started.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Found {
    /// Its manifest: it is the machine that it was before.
    Manifest,
    /// No manifest, or a damaged one: it is a new machine, and it deletes
    /// what the machine before it left.
    New {
        /// The disk held a manifest, and it is damaged.
        damaged: bool,
        /// The stores that the machine deletes next.
        stores: usize,
    },
}

/// Stands between each task of a machine and its ports, and between the
/// machine and the journals of its cell, to count, to log or to judge what
/// passes. It changes nothing.
///
/// Each port has a type of its own, so the caller of a machine sees whether
/// its futures can move between threads.
pub trait Watch {
    /// The machine starts as `machine`, from what it `found` on its disk.
    /// It calls this before it deletes a store and before it runs a task.
    fn opened(&self, machine: MachineId, found: Found);

    /// The store of a node.
    type Node<S>: LearnedStorage<Image = Option<NodeImage>>
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    /// The store of a replica.
    type Replica<S>: LearnedStorage<Image = Option<NodeImage>>
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    /// The store of a matchmaker.
    type Matchmaker<S>: Storage<Image = S::Image, Write = MatchmakerWriteOp>
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    /// The network of a task.
    type Network<N: Network>: Network;

    /// A journal of the cell that the machine itself calls.
    type Journal<J: Journal>: Journal;

    /// The registers of the election, as the candidate of the machine calls them.
    type Registers<R: Registers>: Registers;

    /// Where the numbers of the machine go.
    type Metrics: Metrics;

    /// Where the numbers of the machine go. The machine records and never reads
    /// them.
    fn metrics(&self) -> &Self::Metrics;

    /// `task` runs from its `store`. The machine calls it before
    /// [`Watch::network`].
    fn node<S>(&self, task: Task, store: S) -> Self::Node<S>
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    /// `task`, a replica, runs from its `store`. It has the type of the store of
    /// a node, and it holds the chosen records and no vote. The machine calls it
    /// before [`Watch::network`].
    fn replica<S>(&self, task: Task, store: S) -> Self::Replica<S>
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    /// `task` runs from its `store`. The machine calls it before
    /// [`Watch::network`].
    fn matchmaker<S>(&self, task: Task, store: S) -> Self::Matchmaker<S>
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    /// `task` runs on `network`. A node with no call of [`Watch::node`]
    /// before it only answers that its store is lost.
    fn network<N: Network>(&self, task: Task, network: N) -> Self::Network<N>;

    /// The machine calls the journal that `description` describes through
    /// `handle`, for the part `who`.
    fn journal<J: Journal>(
        &self,
        who: CellHandle,
        description: &Description,
        handle: J,
    ) -> Self::Journal<J>;

    /// The candidate of this machine sends its beats to `registers`.
    fn registers<R: Registers>(&self, registers: R) -> Self::Registers<R>;

    /// The controller of this machine is about to do `step`.
    fn step(&self, step: Step);

    /// The controller of this machine does not register `machine`: its
    /// address answers with another id.
    fn late(&self, machine: MachineId);

    /// The machine is about to delete its store of `task`, a replica that another
    /// machine has now.
    fn leaves(&self, task: Task);

    /// The matchmaker `task` ended on a release: no set needs its store.
    fn released(&self, task: Task);

    /// An ask of `machine` by the controller of this machine `heard` this, and `view` is
    /// what the controller says of each machine now.
    fn hears(&self, machine: MachineId, heard: &Heard, view: &View);
}

/// Calls a function with what the machine found on its disk, gives the numbers of
/// the machine to `M`, and watches nothing else.
#[derive(Clone, Copy, Debug)]
pub struct Reports<F: Fn(MachineId, Found), M: Metrics>(pub F, pub M);

impl<F: Fn(MachineId, Found), M: Metrics> Watch for Reports<F, M> {
    type Metrics = M;

    type Node<S>
        = S
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    type Replica<S>
        = S
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    type Matchmaker<S>
        = S
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    type Network<N: Network> = N;

    type Journal<J: Journal> = J;

    type Registers<R: Registers> = R;

    fn metrics(&self) -> &M {
        &self.1
    }

    fn opened(&self, machine: MachineId, found: Found) {
        (self.0)(machine, found);
    }

    fn node<S>(&self, _: Task, store: S) -> S
    where
        S: LearnedStorage<Image = Option<NodeImage>>,
    {
        store
    }

    fn replica<S>(&self, _: Task, store: S) -> S
    where
        S: LearnedStorage<Image = Option<NodeImage>>,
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

    fn journal<J: Journal>(&self, _: CellHandle, _: &Description, handle: J) -> J {
        handle
    }

    fn registers<R: Registers>(&self, registers: R) -> R {
        registers
    }

    fn step(&self, _: Step) {}

    fn late(&self, _: MachineId) {}

    fn leaves(&self, _: Task) {}

    fn released(&self, _: Task) {}

    fn hears(&self, _: MachineId, _: &Heard, _: &View) {}
}
