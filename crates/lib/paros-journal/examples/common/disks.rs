//! The four traits of `paros_journal::ports`, in memory: the disks of the
//! nodes and the matchmakers.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::rc::Rc;

use paros_consensus::contract::MemStorage;
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_consensus::types::Weigh;
use paros_consensus::{Slot, Storage as _, WriteOp};
use paros_journal::ports::{DiskProgress, LearnedStorage, Records, Scrub, Storage};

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
    fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
        std::future::ready(Ok(Scrub::UNCHECKED))
    }
}

impl LearnedStorage for NodeDisk {
    fn progress(&self) -> DiskProgress {
        DiskProgress::default()
    }

    fn keep_recent(&mut self, bytes: u64) {
        if let Some(disk) = self.store.borrow_mut().as_mut() {
            disk.keep_recent(bytes);
        }
    }

    fn recall(
        &mut self,
        slots: &[Slot],
        max_bytes: u64,
    ) -> impl Future<Output = io::Result<Records>> {
        let store = self.store.borrow();
        let read = || {
            let mut records = Records::new();
            let mut weight = 0;
            for slot in slots {
                let record = store.as_ref().and_then(|disk| disk.learned(*slot));
                let record = record.ok_or_else(|| io::Error::other("a record is damaged"))?;
                weight += record.1.weight();
                if !records.is_empty() && weight > max_bytes {
                    break;
                }
                records.insert(*slot, record);
            }
            Ok(records)
        };
        std::future::ready(read())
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
    fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
        std::future::ready(Ok(Scrub::UNCHECKED))
    }
}
