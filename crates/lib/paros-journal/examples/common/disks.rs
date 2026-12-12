//! The four traits of `paros_journal::ports`, in memory: the disks of the
//! nodes and the matchmakers.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::rc::Rc;

use paros_consensus::WriteOp;
use paros_consensus::contract::MemStorage;
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_journal::ports::Storage;
use paros_journal::task::HandoverRound;

/// The disk of a node: the reference store of paros-consensus, formatted
/// with the node's identity (its `Config`) when the program creates the
/// node. A wiped disk holds nothing, not even the identity. A persist is
/// durable when it returns.
#[derive(Clone)]
pub struct NodeDisk {
    store: Rc<RefCell<Option<MemStorage>>>,
    /// The machine of the disk stopped: the task that ran on it is gone.
    pub lost: Rc<Cell<bool>>,
}

impl NodeDisk {
    /// A disk formatted for the node of `config`.
    pub fn formatted(config: paros_consensus::Config) -> Self {
        Self {
            store: Rc::new(RefCell::new(Some(MemStorage::new(config)))),
            lost: Rc::default(),
        }
    }

    /// A disk that no node was given yet: it holds no identity mark.
    pub fn blank() -> Self {
        Self {
            store: Rc::default(),
            lost: Rc::default(),
        }
    }

    /// The program formats the disk for the node of `config`.
    pub fn format(&self, config: paros_consensus::Config) {
        let mut store = self.store.borrow_mut();
        assert!(store.is_none(), "the program formats only a blank disk");
        *store = Some(MemStorage::new(config));
    }

    /// The machine stops and its disk is lost: it comes back with an empty
    /// one.
    pub fn wipe(&self) {
        self.lost.set(true);
        *self.store.borrow_mut() = None;
    }
}

impl Storage for NodeDisk {
    type Image = Option<MemStorage>;
    type Write = WriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
        std::future::ready(Ok(self.store.borrow().clone()))
    }

    fn persist(&mut self, writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
        let written = match self.store.borrow_mut().as_mut() {
            Some(disk) => {
                disk.apply(writes);
                Ok(())
            }
            None => Err(io::Error::other("the disk was wiped")),
        };
        std::future::ready(written)
    }
}

/// The disk of a node's handover of the matchmakers: the round of its
/// decree.
#[derive(Default)]
pub struct RoundDisk(Rc<Cell<u64>>);

impl Storage for RoundDisk {
    type Image = HandoverRound;
    type Write = HandoverRound;

    fn load(&mut self) -> impl Future<Output = io::Result<HandoverRound>> {
        std::future::ready(Ok(HandoverRound(self.0.get())))
    }

    fn persist(&mut self, writes: &[HandoverRound]) -> impl Future<Output = io::Result<()>> {
        if let Some(HandoverRound(round)) = writes.last() {
            self.0.set(*round);
        }
        std::future::ready(Ok(()))
    }
}

/// The disk of a matchmaker: formatted at its creation for a member of the
/// first set, fresh for a spare.
pub struct MatchmakerDisk(pub Rc<RefCell<MemRegistry>>);

impl Storage for MatchmakerDisk {
    type Image = MemRegistry;
    type Write = MatchmakerWriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<MemRegistry>> {
        std::future::ready(Ok(self.0.borrow().clone()))
    }

    fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> impl Future<Output = io::Result<()>> {
        for write in writes {
            self.0.borrow_mut().apply(write);
        }
        std::future::ready(Ok(()))
    }
}
