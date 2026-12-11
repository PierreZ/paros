//! The stand-in of the storage of paros-journal, until the storage of
//! paros-journal-moonpool exists (the next step of the plan).
//!
//! [`Disks`]: the storage of each task, in memory, in the state of the
//! iteration. A persist is durable when it returns, and a disk survives
//! every reboot of its process. It never tears, rots or loses a write: it
//! is honest for the levels with no storage fault (up to [`Level::LongDown`]),
//! and for no level above them. It lives outside the simulated processes,
//! like the registry: a process that reboots finds its disk again.
//!
//! [`Level::LongDown`]: crate::level::Level::LongDown

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use moonpool_sim::StateHandle;
use paros_consensus::contract::MemStorage;
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_consensus::{Config, WriteOp};
use paros_journal::ports::Storage;

use crate::topology::TaskId;

/// The key of the disks in the state of the iteration.
const DISKS: &str = "journal-sim stand-in disks";

/// The disk of one task.
#[derive(Clone, Debug)]
enum Disk {
    Node(MemStorage),
    Matchmaker(MemRegistry),
}

/// The disks of the tasks of one iteration.
#[derive(Clone, Default)]
pub struct Disks(Arc<Mutex<BTreeMap<TaskId, Disk>>>);

impl Disks {
    /// The disks of this iteration.
    #[must_use]
    pub fn of(state: &StateHandle) -> Self {
        if let Some(disks) = state.get::<Disks>(DISKS) {
            return disks;
        }
        let disks = Self::default();
        state.publish(DISKS, disks.clone());
        disks
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<TaskId, Disk>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The storage of node `task`, created with `config` at its first boot.
    #[must_use]
    pub fn node(&self, task: TaskId, config: Config) -> NodeDisk {
        self.lock()
            .entry(task)
            .or_insert_with(|| Disk::Node(MemStorage::new(config)));
        NodeDisk {
            disks: self.clone(),
            task,
        }
    }

    /// The storage of matchmaker `task`, formatted at its first boot: a
    /// member of the bootstrap set.
    #[must_use]
    pub fn matchmaker(&self, task: TaskId) -> MatchmakerDisk {
        self.lock()
            .entry(task)
            .or_insert_with(|| Disk::Matchmaker(MemRegistry::formatted()));
        MatchmakerDisk {
            disks: self.clone(),
            task,
        }
    }
}

/// The storage of a node.
pub struct NodeDisk {
    disks: Disks,
    task: TaskId,
}

impl Storage for NodeDisk {
    type Image = MemStorage;
    type Write = WriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<MemStorage>> {
        std::future::ready(match self.disks.lock().get(&self.task) {
            Some(Disk::Node(disk)) => Ok(disk.clone()),
            _ => Err(io::Error::other("the disk of a node is not a node's")),
        })
    }

    fn persist(&mut self, writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
        std::future::ready(match self.disks.lock().get_mut(&self.task) {
            Some(Disk::Node(disk)) => {
                disk.apply(writes);
                Ok(())
            }
            _ => Err(io::Error::other("the disk of a node is not a node's")),
        })
    }
}

/// The storage of a matchmaker.
pub struct MatchmakerDisk {
    disks: Disks,
    task: TaskId,
}

impl Storage for MatchmakerDisk {
    type Image = MemRegistry;
    type Write = MatchmakerWriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<MemRegistry>> {
        std::future::ready(match self.disks.lock().get(&self.task) {
            Some(Disk::Matchmaker(disk)) => Ok(disk.clone()),
            _ => Err(io::Error::other(
                "the disk of a matchmaker is not a matchmaker's",
            )),
        })
    }

    fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> impl Future<Output = io::Result<()>> {
        std::future::ready(match self.disks.lock().get_mut(&self.task) {
            Some(Disk::Matchmaker(disk)) => {
                for write in writes {
                    disk.apply(write);
                }
                Ok(())
            }
            _ => Err(io::Error::other(
                "the disk of a matchmaker is not a matchmaker's",
            )),
        })
    }
}
