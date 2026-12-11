//! The stand-ins of the storage and the network of paros-journal, until
//! paros-journal-moonpool exists (the next step of the plan).
//!
//! - [`Disks`]: the storage of each task, in memory, in the state of the
//!   iteration. A persist is durable when it returns, and a disk survives
//!   every reboot of its process. It never tears, rots or loses a write:
//!   it is honest for the levels with no storage fault (the calm level and
//!   the clean reboot), and for no level above them.
//! - [`Wires`]: the network of each task and each handle, as queues in
//!   memory. A packet reaches a live address at once, in order, and a
//!   packet to an address with no live receiver (a process that is down) is
//!   lost. It has no latency and never cuts, repeats or reorders: it is
//!   honest for the calm level only. The moonpool network, with its
//!   faults, comes with paros-journal-moonpool.
//!
//! Both live outside the simulated processes, like the registry: a process
//! that reboots finds its disk again, and gets a new receiver at its
//! address.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;

use futures::StreamExt;
use futures::channel::mpsc;
use moonpool_sim::StateHandle;
use paros_consensus::contract::MemStorage;
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_consensus::{Config, WriteOp};
use paros_journal::config::Address;
use paros_journal::ports::{Network, Storage};
use paros_journal::wire::Packet;

use crate::topology::TaskId;

/// The key of the disks in the state of the iteration.
const DISKS: &str = "journal-sim stand-in disks";

/// The key of the wires in the state of the iteration.
const WIRES: &str = "journal-sim stand-in wires";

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

/// The queues of the addresses of one iteration.
#[derive(Clone, Default)]
pub struct Wires(Arc<Mutex<BTreeMap<Address, mpsc::UnboundedSender<Packet>>>>);

impl Wires {
    /// The wires of this iteration.
    #[must_use]
    pub fn of(state: &StateHandle) -> Self {
        if let Some(wires) = state.get::<Wires>(WIRES) {
            return wires;
        }
        let wires = Self::default();
        state.publish(WIRES, wires.clone());
        wires
    }

    /// The network of `address`. A new receiver at an address replaces the
    /// one before it: the process that held it is gone.
    #[must_use]
    pub fn bind(&self, address: Address) -> Wire {
        let (sender, receiver) = mpsc::unbounded();
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(address, sender);
        Wire {
            wires: self.clone(),
            receiver: Mutex::new(receiver),
        }
    }
}

/// The network of one address.
pub struct Wire {
    wires: Wires,
    receiver: Mutex<mpsc::UnboundedReceiver<Packet>>,
}

impl Network for Wire {
    fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
        let wires = self.wires.0.lock().unwrap_or_else(PoisonError::into_inner);
        // A packet to an address with no live receiver is lost.
        if let Some(sender) = wires.get(to) {
            let _ = sender.unbounded_send(packet);
        }
        std::future::ready(Ok(()))
    }

    async fn receive(&self) -> io::Result<Packet> {
        std::future::poll_fn(|cx| {
            let mut receiver = self.receiver.lock().unwrap_or_else(PoisonError::into_inner);
            match receiver.poll_next_unpin(cx) {
                Poll::Ready(Some(packet)) => Poll::Ready(Ok(packet)),
                Poll::Ready(None) => Poll::Ready(Err(io::Error::other("the wire closed"))),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    }
}
