//! What one machine must run.
//!
//! A machine takes no order. It keeps a [`Manifest`] on its disk, folds
//! the control journal, and starts what [`work`] names and it does not run
//! yet. A task that started once stays: nothing here stops a task.
//!
//! For each task of [`work`] that does not run, the machine does this, in
//! this order:
//!
//! 1. [`Start::First`]: format the store of the task, then write the task
//!    in the manifest ([`Manifest::formatted`]), then run it. A crash before
//!    the manifest is written starts again from the format: the task never
//!    ran, so it promised nothing.
//! 2. [`Start::Again`]: run the task from its store, never format it. When
//!    the store is empty or damaged, the disk lost it: a node runs as a
//!    lost node, which votes no more.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;

use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::{JournalConfig, Role};

use super::bytes::{Reader, Writer};
use super::description::Description;
use super::id::{MachineId, TenantId};
use super::plan::Plan;
use super::state::Cell;

/// One task of one journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Task {
    /// The tenant of the journal.
    pub tenant: TenantId,
    /// The journal.
    pub journal: JournalId,
    /// The role in the journal.
    pub role: Role,
}

impl Task {
    /// The name of the task, unique on its machine: the last part of its
    /// address, and the directory of its store.
    ///
    /// The ids are in hexadecimal, so the longest name has 61 bytes. The
    /// network of a journal takes 64. A role with an index gives the index in
    /// place of an id.
    #[must_use]
    pub fn name(&self) -> String {
        let id = match self.role {
            Role::Node(id) | Role::Controller(id) => id.0,
            Role::Matchmaker(id) => id.0,
            Role::Batcher(index)
            | Role::Unbatcher(index)
            | Role::ProxyLeader(index)
            | Role::Replica(index) => index as u64,
        };
        let (tenant, journal) = (self.tenant.0, self.journal.0);
        format!("{tenant:016x}-{journal:x}-{}-{id:x}", self.role.name())
    }
}

/// One change of a [`Manifest`], as the disk of the machine keeps it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Entry {
    /// The machine is new. Always the first entry, and only the first.
    New {
        /// The random id that the machine drew.
        machine: MachineId,
        /// The address of its one network runtime.
        socket: SocketAddr,
    },
    /// The machine took the plan of a cell.
    Plan(Plan),
    /// The store of a task is formatted.
    Formatted {
        /// The role of the task.
        role: Role,
        /// Its journal.
        journal: Description,
    },
}

impl Entry {
    /// The entry in bytes.
    ///
    /// # Panics
    ///
    /// When the entry names a replica: a cell books none.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        match self {
            Self::New { machine, socket } => {
                out.u8(0);
                out.u64(machine.0);
                out.socket(*socket);
            }
            Self::Plan(plan) => {
                out.u8(1);
                out.bytes(&plan.to_bytes());
            }
            Self::Formatted { role, journal } => {
                let (kind, id) = match role {
                    Role::Node(id) => (0, id.0),
                    Role::Matchmaker(id) => (1, id.0),
                    Role::Controller(id) => (2, id.0),
                    Role::ProxyLeader(index) => (4, *index as u64),
                    Role::Batcher(index) => (5, *index as u64),
                    Role::Unbatcher(index) => (6, *index as u64),
                    Role::Replica(_) => panic!("a cell books no replica"),
                };
                out.u8(2);
                out.u8(kind);
                out.u64(id);
                out.bytes(&journal.to_bytes());
            }
        }
        out.finish()
    }

    /// The entry in `bytes`, or `None` when they hold none.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let entry = match input.u8()? {
            0 => Self::New {
                machine: MachineId(input.u64()?),
                socket: input.socket()?,
            },
            1 => Self::Plan(Plan::from_bytes(input.bytes()?)?),
            2 => {
                let (kind, id) = (input.u8()?, input.u64()?);
                let role = match kind {
                    0 => Role::Node(NodeId(id)),
                    1 => Role::Matchmaker(MatchmakerId(id)),
                    2 => Role::Controller(NodeId(id)),
                    4 => Role::ProxyLeader(usize::try_from(id).ok()?),
                    5 => Role::Batcher(usize::try_from(id).ok()?),
                    6 => Role::Unbatcher(usize::try_from(id).ok()?),
                    _ => return None,
                };
                let journal = Description::from_bytes(input.bytes()?)?;
                Self::Formatted { role, journal }
            }
            _ => return None,
        };
        input.end()?;
        Some(entry)
    }
}

/// What a machine keeps on its disk, in the same place as its random id:
/// it loses both or none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    machine: MachineId,
    socket: SocketAddr,
    plan: Option<Plan>,
    tasks: BTreeMap<Task, Description>,
}

/// The machine already holds another plan: it belongs to another cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OtherPlan;

impl fmt::Display for OtherPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the machine belongs to another cell")
    }
}

impl std::error::Error for OtherPlan {}

impl Manifest {
    /// The manifest of a new machine, which belongs to no cell. Its one
    /// entry is [`Entry::New`].
    #[must_use]
    pub fn new(machine: MachineId, socket: SocketAddr) -> Self {
        Self {
            machine,
            socket,
            plan: None,
            tasks: BTreeMap::new(),
        }
    }

    /// The manifest that `entries` give, or `None` when they are not the
    /// entries of one machine in their order.
    #[must_use]
    pub fn replay(entries: impl IntoIterator<Item = Entry>) -> Option<Self> {
        let mut entries = entries.into_iter();
        let Some(Entry::New { machine, socket }) = entries.next() else {
            return None;
        };
        let mut manifest = Self::new(machine, socket);
        for entry in entries {
            match entry {
                Entry::New { .. } => return None,
                Entry::Plan(plan) => manifest.take(plan).ok()?,
                Entry::Formatted { role, journal } => {
                    let here = (role, machine);
                    if !journal.booking().tasks().any(|task| task == here) {
                        return None;
                    }
                    manifest.formatted(role, journal);
                }
            }
        }
        Some(manifest)
    }

    /// Takes the plan of a cell, for ever. The same plan again changes
    /// nothing. The caller writes [`Entry::Plan`] first.
    ///
    /// # Errors
    ///
    /// The machine holds another plan.
    pub fn take(&mut self, plan: Plan) -> Result<(), OtherPlan> {
        match &self.plan {
            Some(held) if *held != plan => Err(OtherPlan),
            _ => {
                self.plan = Some(plan);
                Ok(())
            }
        }
    }

    /// Records that the store of the task `role` of `journal` is formatted:
    /// from here on the task starts from its store, with this description.
    /// The first description stays. The caller writes [`Entry::Formatted`]
    /// first.
    pub fn formatted(&mut self, role: Role, journal: Description) {
        let booking = journal.booking();
        let task = Task {
            tenant: booking.tenant,
            journal: booking.journal,
            role,
        };
        self.tasks.entry(task).or_insert(journal);
    }

    /// The id of the machine.
    #[must_use]
    pub fn machine(&self) -> MachineId {
        self.machine
    }

    /// The address of its one network runtime.
    #[must_use]
    pub fn socket(&self) -> SocketAddr {
        self.socket
    }

    /// The plan of its cell.
    #[must_use]
    pub fn plan(&self) -> Option<&Plan> {
        self.plan.as_ref()
    }

    /// The journals that have every one of their tasks of this machine
    /// formatted.
    #[must_use]
    pub fn whole_journals(&self) -> BTreeSet<JournalId> {
        let whole = |journal: &&Description| {
            let booking = journal.booking();
            let mut here = booking.tasks().filter(|(_, on)| *on == self.machine);
            here.all(|(role, _)| {
                self.tasks.contains_key(&Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role,
                })
            })
        };
        let journals = self.tasks.values().filter(whole);
        journals.map(|one| one.booking().journal).collect()
    }

    /// The tasks whose stores are formatted, each with its journal.
    #[must_use]
    pub fn tasks(&self) -> &BTreeMap<Task, Description> {
        &self.tasks
    }
}

/// How a task starts: see the module.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    /// It never ran: format its store.
    First,
    /// It ran before: use its store as it is.
    Again,
}

/// A task that the machine must run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Work {
    /// The journal of the task.
    pub journal: Description,
    /// How it starts.
    pub start: Start,
}

impl Work {
    /// The configuration that the task runs with.
    #[must_use]
    pub fn config(&self) -> JournalConfig {
        self.journal.config()
    }
}

/// Every task that the machine of `manifest` must run.
///
/// `cell` is the fold of the control journal, or `None` when the machine
/// did not read it yet: the machine then runs what its own disk names, so
/// a cell that restarts as a whole comes back. A task that the manifest
/// names is always in the answer, with its stored description.
#[must_use]
pub fn work(manifest: &Manifest, cell: Option<&Cell>) -> BTreeMap<Task, Work> {
    let mut work: BTreeMap<Task, Work> = BTreeMap::new();
    for (task, journal) in &manifest.tasks {
        let again = Work {
            journal: journal.clone(),
            start: Start::Again,
        };
        work.insert(*task, again);
    }
    let formed = manifest.plan.as_ref().map(Cell::formed);
    for cell in formed.iter().chain(cell) {
        for booking in cell.bookings() {
            for (role, machine) in booking.tasks() {
                if machine != manifest.machine {
                    continue;
                }
                let task = Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role,
                };
                let first = || Work {
                    journal: cell.describe(booking),
                    start: Start::First,
                };
                work.entry(task).or_insert_with(first);
            }
        }
    }
    work
}

/// The nodes of the earlier lives of the machine of `manifest`: `cell`, or
/// the plan when `cell` is `None`, books them on another id at the address
/// of this machine. That id lost its disk, so its nodes vote no more. The
/// machine answers that they are lost, and their journals heal at once.
///
/// A matchmaker of an earlier life has no such answer: it stays silent.
#[must_use]
pub fn lost(manifest: &Manifest, cell: Option<&Cell>) -> BTreeMap<Task, Description> {
    let mut lost = BTreeMap::new();
    let formed = manifest.plan.as_ref().map(Cell::formed);
    for cell in formed.iter().chain(cell) {
        for booking in cell.bookings() {
            let nodes = booking.tasks();
            let nodes = nodes.filter(|(role, _)| matches!(role, Role::Node(_)));
            for (role, machine) in nodes {
                let here = cell.machines()[&machine].socket == manifest.socket;
                if here && machine != manifest.machine {
                    let task = Task {
                        tenant: booking.tenant,
                        journal: booking.journal,
                        role,
                    };
                    lost.insert(task, cell.describe(booking));
                }
            }
        }
    }
    lost
}
