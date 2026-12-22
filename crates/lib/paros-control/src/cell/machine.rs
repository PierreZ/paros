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
//!    in the manifest ([`Manifest::started`]), then run it. A crash before
//!    the manifest is written starts again from the format: the task never
//!    ran, so it promised nothing.
//! 2. [`Start::Again`]: run the task from its store, never format it. When
//!    the store is empty or damaged, the disk lost it: a node runs as a
//!    lost node, which votes no more.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;

use paros_consensus::journal::JournalId;
use paros_journal::config::{JournalConfig, Role};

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
    /// network of a journal takes 64.
    ///
    /// # Panics
    ///
    /// When a cell books no task of this role: a programmer error.
    #[must_use]
    pub fn name(&self) -> String {
        let id = match self.role {
            Role::Node(id) | Role::Controller(id) => id.0,
            Role::Matchmaker(id) => id.0,
            Role::Batcher(_) | Role::Unbatcher(_) | Role::ProxyLeader(_) => {
                panic!("a cell books no batcher, unbatcher or proxy leader")
            }
        };
        let (tenant, journal) = (self.tenant.0, self.journal.0);
        format!("{tenant:016x}-{journal:x}-{}-{id:x}", self.role.name())
    }
}

/// What a machine keeps on its disk, in the same place as its random id:
/// it loses both or none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    machine: MachineId,
    socket: SocketAddr,
    plan: Option<Plan>,
    tasks: BTreeMap<Task, JournalConfig>,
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
    /// The manifest of a new machine, which belongs to no cell.
    #[must_use]
    pub fn new(machine: MachineId, socket: SocketAddr) -> Self {
        Self {
            machine,
            socket,
            plan: None,
            tasks: BTreeMap::new(),
        }
    }

    /// Takes the plan of a cell, for ever. The same plan again changes
    /// nothing.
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

    /// Records that the store of `task` is formatted: from here on the
    /// task starts from its store, with this configuration. The first
    /// configuration stays.
    pub fn started(&mut self, task: Task, config: JournalConfig) {
        self.tasks.entry(task).or_insert(config);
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

    /// The tasks that started, with their configurations.
    #[must_use]
    pub fn tasks(&self) -> &BTreeMap<Task, JournalConfig> {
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
    /// The configuration that the task runs with.
    pub config: JournalConfig,
    /// How it starts.
    pub start: Start,
}

/// Every task that the machine of `manifest` must run.
///
/// `cell` is the fold of the control journal, or `None` when the machine
/// did not read it yet: the machine then runs what its own disk names, so
/// a cell that restarts as a whole comes back. A task that the manifest
/// names is always in the answer, with its stored configuration.
#[must_use]
pub fn work(manifest: &Manifest, cell: Option<&Cell>) -> BTreeMap<Task, Work> {
    let mut work: BTreeMap<Task, Work> = BTreeMap::new();
    for (task, config) in &manifest.tasks {
        let again = Work {
            config: config.clone(),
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
                    config: cell.describe(booking).config(),
                    start: Start::First,
                };
                work.entry(task).or_insert_with(first);
            }
        }
    }
    work
}
