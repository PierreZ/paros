//! The stand-in of the storage of paros-journal, until the storage of
//! paros-journal-moonpool exists (the next step of the plan).
//!
//! [`Disks`]: the storage of each task, in memory, in the state of the
//! iteration. A persist is durable when it returns, and a disk survives
//! every reboot of its process. It never tears, rots or loses a write: it
//! is honest for the levels with no storage fault (up to [`Level::Wipe`]),
//! and for no level above them. It lives outside the simulated processes,
//! like the registry: a process that reboots finds its disk again. When
//! moonpool wipes the disk of a process, the system under test wipes the
//! disks of its nodes here ([`Disks::wipe`]): a wiped node disk is blank,
//! with no identity mark, and stays blank.
//!
//! [`Level::Wipe`]: crate::level::Level::Wipe

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use moonpool_sim::StateHandle;
use paros_consensus::contract::MemStorage;
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_consensus::{Config, WriteOp};
use paros_journal::ports::Storage;
use paros_journal::task::HandoverRound;

use crate::topology::TaskId;

/// The key of the disks in the state of the iteration.
const DISKS: &str = "journal-sim stand-in disks";

/// The disk of one task.
#[derive(Clone, Debug)]
enum Disk {
    Node(MemStorage),
    /// The disk of a node after a wipe: no identity mark, nothing else.
    Blank,
    Matchmaker(MemRegistry),
}

/// The disks of the tasks of one iteration: one for each task, and one
/// more for each node, the round of its handover of the matchmakers.
#[derive(Clone, Default)]
pub struct Disks(Arc<Mutex<Stores>>);

/// What [`Disks`] holds.
#[derive(Default)]
struct Stores {
    tasks: BTreeMap<TaskId, Disk>,
    rounds: BTreeMap<TaskId, u64>,
}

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

    fn lock(&self) -> std::sync::MutexGuard<'_, Stores> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The storage of node `task`, created with `config` at its first boot.
    #[must_use]
    pub fn node(&self, task: TaskId, config: Config) -> NodeDisk {
        self.lock()
            .tasks
            .entry(task)
            .or_insert_with(|| Disk::Node(MemStorage::new(config)));
        NodeDisk {
            disks: self.clone(),
            task,
        }
    }

    /// Wipes the disk of node `task`, and the round of its handover. A
    /// disk that the node did not create yet is blank too: the machine
    /// lost it. Returns whether it held anything: `false` when it was
    /// blank already, or never created.
    ///
    /// # Panics
    ///
    /// When `task` is a matchmaker: no level wipes the disk of one.
    #[must_use]
    pub fn wipe(&self, task: TaskId) -> bool {
        let mut stores = self.lock();
        stores.rounds.remove(&task);
        let disk = stores.tasks.entry(task).or_insert(Disk::Blank);
        assert!(
            !matches!(disk, Disk::Matchmaker(_)),
            "the disk of a matchmaker is never wiped"
        );
        let held = matches!(disk, Disk::Node(_));
        *disk = Disk::Blank;
        held
    }

    /// Is the disk of node `task` blank: wiped?
    #[must_use]
    pub fn blank(&self, task: TaskId) -> bool {
        matches!(self.lock().tasks.get(&task), Some(Disk::Blank))
    }

    /// Formats the blank disk of node `task` again with `config`. Only a
    /// planted break does it: it gives the wiped node its old id back.
    ///
    /// # Panics
    ///
    /// When the disk is not blank.
    pub fn format_again(&self, task: TaskId, config: Config) {
        let mut stores = self.lock();
        let disk = stores.tasks.get_mut(&task);
        assert!(
            matches!(disk, Some(Disk::Blank)),
            "only a blank disk is formatted again"
        );
        if let Some(disk) = disk {
            *disk = Disk::Node(MemStorage::new(config));
        }
    }

    /// The storage of matchmaker `task`: at its first boot, formatted for
    /// a member of the bootstrap set (`member`), fresh for a spare.
    #[must_use]
    pub fn matchmaker(&self, task: TaskId, member: bool) -> MatchmakerDisk {
        self.lock().tasks.entry(task).or_insert_with(|| {
            Disk::Matchmaker(if member {
                MemRegistry::formatted()
            } else {
                MemRegistry::default()
            })
        });
        MatchmakerDisk {
            disks: self.clone(),
            task,
        }
    }

    /// The storage of the round of the handover of node `task`: round 0 at
    /// its first boot.
    #[must_use]
    pub fn rounds(&self, task: TaskId) -> RoundDisk {
        self.lock().rounds.entry(task).or_insert(0);
        RoundDisk {
            disks: self.clone(),
            task,
        }
    }
}

/// The storage of the round of a node's handover.
pub struct RoundDisk {
    disks: Disks,
    task: TaskId,
}

impl Storage for RoundDisk {
    type Image = HandoverRound;
    type Write = HandoverRound;

    fn load(&mut self) -> impl Future<Output = io::Result<HandoverRound>> {
        std::future::ready(match self.disks.lock().rounds.get(&self.task) {
            Some(round) => Ok(HandoverRound(*round)),
            None => Err(io::Error::other("a node has a round disk")),
        })
    }

    fn persist(&mut self, writes: &[HandoverRound]) -> impl Future<Output = io::Result<()>> {
        std::future::ready(match self.disks.lock().rounds.get_mut(&self.task) {
            Some(round) => {
                if let Some(HandoverRound(last)) = writes.last() {
                    *round = *last;
                }
                Ok(())
            }
            None => Err(io::Error::other("a node has a round disk")),
        })
    }
}

/// The storage of a node.
pub struct NodeDisk {
    disks: Disks,
    task: TaskId,
}

impl Storage for NodeDisk {
    type Image = Option<MemStorage>;
    type Write = WriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
        std::future::ready(match self.disks.lock().tasks.get(&self.task) {
            Some(Disk::Node(disk)) => Ok(Some(disk.clone())),
            Some(Disk::Blank) => Ok(None),
            _ => Err(io::Error::other("the disk of a node is not a node's")),
        })
    }

    fn persist(&mut self, writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
        std::future::ready(match self.disks.lock().tasks.get_mut(&self.task) {
            Some(Disk::Node(disk)) => {
                disk.apply(writes);
                Ok(())
            }
            Some(Disk::Blank) => Err(io::Error::other("the disk of the node was wiped")),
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
        std::future::ready(match self.disks.lock().tasks.get(&self.task) {
            Some(Disk::Matchmaker(disk)) => Ok(disk.clone()),
            _ => Err(io::Error::other(
                "the disk of a matchmaker is not a matchmaker's",
            )),
        })
    }

    fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> impl Future<Output = io::Result<()>> {
        std::future::ready(match self.disks.lock().tasks.get_mut(&self.task) {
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
