//! What one machine must run.
//!
//! A machine takes no order. It keeps a [`Manifest`] on its disk, folds
//! the control journal, and starts what [`work`] names and it does not run
//! yet. A node or a matchmaker that started once stays, also when another machine has
//! its seat ([`Seats::left`](super::placement::Seats::left)): it can still be a member in
//! force. A node or a matchmaker goes only when the cell withdraws it
//! ([`Command::Withdraw`](super::Command::Withdraw)): the machine stops it, deletes its
//! store, then writes that in the manifest ([`Manifest::left`]). A crash between the two
//! deletes it again ([`Manifest::withdrawn`]). A helper or a controller of a
//! journal that `work` does not name any more has another machine now
//! ([`Command::Replace`](super::Command::Replace)): the machine stops it. A replica
//! that has another machine now ends by itself, once its store has no use any more
//! ([`paros_journal::task::run_replica`]).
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
//! 3. [`Start::Inherited`]: run the task, and write nothing. An earlier
//!    machine at the address of this one carried it, and the task keeps
//!    nothing on disk. When the cell gives its seat to this machine, the
//!    answer becomes [`Start::First`]: the machine then writes the task in the
//!    manifest, and runs it again with the new generation of its place.
//! 4. [`Start::Former`]: run the replica from its store, at the address of this
//!    machine. Another machine has its place. When the replica ends, delete the
//!    store, then write that in the manifest ([`Manifest::left`]). A crash between
//!    the two finds an empty store: nothing is left to give, and the machine
//!    deletes it again. It never formats this store.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;

use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::Role;

use super::bytes::{Reader, Writer};
use super::description::Description;
use super::health::TaskHealth;
use super::id::{MachineId, TenantId};
use super::placement::Booking;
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
        let id = self.role.number();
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
    Plan(Box<Plan>),
    /// The store of a task is formatted.
    Formatted {
        /// The role of the task.
        role: Role,
        /// Its journal.
        journal: Description,
    },
    /// The newest description of a journal: its booking grew.
    Seats(Description),
    /// The store of a task is deleted: another machine has the place of the replica, and
    /// holds as much, or the cell withdrew the node.
    Left(Task),
}

impl Entry {
    /// The entry in bytes.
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
                out.u8(2);
                write_role(&mut out, *role);
                out.bytes(&journal.to_bytes());
            }
            Self::Seats(journal) => {
                out.u8(3);
                out.bytes(&journal.to_bytes());
            }
            Self::Left(task) => {
                out.u8(4);
                out.u64(task.tenant.0);
                out.u64(task.journal.0);
                write_role(&mut out, task.role);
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
            1 => Self::Plan(Box::new(Plan::from_bytes(input.bytes()?)?)),
            2 => {
                let role = read_role(&mut input)?;
                let journal = Description::from_bytes(input.bytes()?)?;
                Self::Formatted { role, journal }
            }
            3 => Self::Seats(Description::from_bytes(input.bytes()?)?),
            4 => Self::Left(Task {
                tenant: TenantId(input.u64()?),
                journal: JournalId(input.u64()?),
                role: read_role(&mut input)?,
            }),
            _ => return None,
        };
        input.end()?;
        Some(entry)
    }
}

pub(super) fn write_role(out: &mut Writer, role: Role) {
    out.u8(match role {
        Role::Node(_) => 0,
        Role::Matchmaker(_) => 1,
        Role::Controller(_) => 2,
        Role::Replica(_) => 3,
        Role::ProxyLeader(_) => 4,
        Role::Batcher(_) => 5,
        Role::Unbatcher(_) => 6,
    });
    out.u64(role.number());
}

pub(super) fn read_role(input: &mut Reader<'_>) -> Option<Role> {
    let (kind, id) = (input.u8()?, input.u64()?);
    let index = usize::try_from(id).ok();
    Some(match kind {
        0 => Role::Node(NodeId(id)),
        1 => Role::Matchmaker(MatchmakerId(id)),
        2 => Role::Controller(NodeId(id)),
        3 => Role::Replica(index?),
        4 => Role::ProxyLeader(index?),
        5 => Role::Batcher(index?),
        6 => Role::Unbatcher(index?),
        _ => return None,
    })
}

/// What a machine keeps on its disk, in the same place as its random id:
/// it loses both or none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    machine: MachineId,
    socket: SocketAddr,
    plan: Option<Plan>,
    tasks: BTreeMap<Task, Description>,
    /// The newest description of each journal that grew.
    grown: BTreeMap<Key, Description>,
}

/// A journal of the cell.
type Key = (TenantId, JournalId);

fn key(booking: &Booking) -> Key {
    (booking.tenant, booking.journal)
}

/// Keeps the newest description of each journal.
fn keep(newest: &mut BTreeMap<Key, Description>, journal: Description) {
    let key = key(journal.booking());
    if newest.get(&key).is_none_or(|held| journal.is_newer(held)) {
        newest.insert(key, journal);
    }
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
            grown: BTreeMap::new(),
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
                Entry::Plan(plan) => manifest.take(*plan).ok()?,
                Entry::Formatted { role, journal } => {
                    let here = (role, machine);
                    if !journal.booking().tasks().any(|task| task == here) {
                        return None;
                    }
                    manifest.formatted(role, journal);
                }
                Entry::Seats(journal) => manifest.grew(journal),
                Entry::Left(task) => {
                    if !manifest.left(&task) {
                        return None;
                    }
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

    /// Records that the store of `task` is deleted: when this machine gets the place of
    /// a replica again, it formats a new one, and a new node has a new id. The caller writes
    /// [`Entry::Left`] first. `false` when the manifest does not name `task`.
    pub fn left(&mut self, task: &Task) -> bool {
        let Some(journal) = self.tasks.remove(task) else {
            return false;
        };
        // The machine still knows the journal, as after each task that moved.
        self.grew(journal);
        true
    }

    /// Records the newest description of a journal. The caller writes
    /// [`Entry::Seats`] first.
    pub fn grew(&mut self, journal: Description) {
        keep(&mut self.grown, journal);
    }

    /// The descriptions that the machine must write, [`Entry::Seats`], once it
    /// read `cell`: the newer ones of the journals that it carries, and of
    /// the two journals of the cell. Without them, a machine that restarts
    /// after each first machine was replaced knows only lost tasks.
    #[must_use]
    pub fn news(&self, cell: &Cell) -> Vec<News> {
        let known = self.newest(None);
        let grew = cell.bookings().filter_map(|booking| {
            let held = known.get(&key(booking))?;
            let journal = cell.describe(booking);
            journal.is_newer(held).then(|| News {
                before: held.clone(),
                now: journal,
            })
        });
        grew.collect()
    }

    /// The newest descriptions of the control journal and of the journal of the
    /// election. `None` for a machine with no plan.
    #[must_use]
    pub fn cell_journals(&self) -> Option<[Description; 2]> {
        let (plan, mut newest) = (self.plan.as_ref()?, self.newest(None));
        let mut of = |booking| newest.remove(&key(booking));
        Some([of(plan.control())?, of(plan.election())?])
    }

    /// The newest description of each journal that the disk of the machine or
    /// `cell` names.
    fn newest(&self, cell: Option<&Cell>) -> BTreeMap<Key, Description> {
        // A machine that stopped while it joined has descriptions and no plan:
        // it has no journal before it took the plan.
        if self.plan.is_none() {
            return BTreeMap::new();
        }
        let mut newest = self.grown.clone();
        for journal in self.tasks.values() {
            keep(&mut newest, journal.clone());
        }
        let formed = self.plan.as_ref().map(Cell::formed);
        for cell in formed.iter().chain(cell) {
            for booking in cell.bookings() {
                keep(&mut newest, cell.describe(booking));
            }
        }
        newest
    }

    /// The nodes and the matchmakers whose store this machine must delete, because the
    /// cell withdrew them: the newest description of the journal, from the disk or from
    /// `cell`, does not have them any more. The machine stops such a task first.
    #[must_use]
    pub fn withdrawn(&self, cell: Option<&Cell>) -> Vec<Task> {
        let newest = self.newest(cell);
        let nodes = self.tasks.keys();
        let nodes = nodes.filter(|task| matches!(task.role, Role::Node(_) | Role::Matchmaker(_)));
        let is_out = |task: &&Task| {
            let journal = newest.get(&(task.tenant, task.journal));
            journal.is_some_and(|journal| {
                let mut tasks = journal.booking().tasks();
                !tasks.any(|one| one == (task.role, self.machine))
            })
        };
        nodes.filter(is_out).copied().collect()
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

/// A journal that changed ([`Manifest::news`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct News {
    /// The description that the disk of the machine has.
    pub before: Description,
    /// The one of the cell.
    pub now: Description,
}

impl News {
    /// The controllers that the journal does not have any more: another machine has
    /// their place, under another id. They never run again.
    pub fn left(&self) -> impl Iterator<Item = Task> + '_ {
        let now = &self.now.booking().controllers;
        let before = self.before.booking().controllers.keys();
        let left = before.filter(|id| !now.contains_key(id));
        left.map(|id| task(&self.now, Role::Controller(*id)))
    }
}

/// How a task starts: see the module.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    /// It never ran: format its store.
    First,
    /// It ran before: use its store as it is.
    Again,
    /// It is a task with an index, which keeps nothing on disk, and it is
    /// booked on an earlier machine at the address of this one. Its journal
    /// calls it at this address, so it runs here before the cell gives the
    /// seat: the journal of the election can need it to elect the controller
    /// that gives seats.
    Inherited,
    /// It is a replica that ran here before, and another machine has its place
    /// now: its store waits here until the new one holds as much.
    Former,
}

/// A task that the machine must run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Work {
    /// The journal of the task.
    pub journal: Description,
    /// How it starts.
    pub start: Start,
}

/// Every task that the machine of `manifest` must run.
///
/// `cell` is the fold of the control journal, or `None` when the machine
/// did not read it yet: the machine then runs what its own disk names, so
/// a cell that restarts as a whole comes back. A task that the manifest
/// names is always in the answer, unless it keeps nothing on disk and the newest
/// description gives it to another machine, or the cell withdrew it
/// ([`Manifest::withdrawn`]). A replica with another machine is there as
/// [`Start::Former`]. Each task has the newest description of
/// its journal: a journal keeps its quorum system and its first members, so a task
/// that starts again runs the same journal.
#[must_use]
pub fn work(manifest: &Manifest, cell: Option<&Cell>) -> BTreeMap<Task, Work> {
    let newest = manifest.newest(cell);
    let mut work = BTreeMap::new();
    for journal in newest.values() {
        for (role, machine) in journal.booking().tasks() {
            if machine != manifest.machine {
                continue;
            }
            let task = task(journal, role);
            let start = if manifest.tasks.contains_key(&task) {
                Start::Again
            } else {
                Start::First
            };
            let journal = journal.clone();
            work.insert(task, Work { journal, start });
        }
        for (role, machine) in journal.booking().formers() {
            let task = task(journal, role);
            if machine == manifest.machine && manifest.tasks.contains_key(&task) {
                work.entry(task).or_insert(Work {
                    journal: journal.clone(),
                    start: Start::Former,
                });
            }
        }
        for (seat, machines) in &journal.booking().places {
            let here = |on: &MachineId| journal.machines()[on] == manifest.socket;
            if seat.role.keeps_nothing() && machines.last().is_some_and(here) {
                work.entry(task(journal, seat.task())).or_insert(Work {
                    journal: journal.clone(),
                    start: Start::Inherited,
                });
            }
        }
    }
    work
}

/// What a machine still has to do itself, from its own facts. A task that the cell
/// books on the machine and that does not run is open here, also when only the cell can
/// heal it, because only the machine knows it. A task that the cell books on another
/// machine, such as a lost node of an earlier disk at this address, is the work of the
/// cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Open {
    /// It has no plan: no cell took it yet.
    NoPlan,
    /// It did not read the control journal to its end yet.
    NotRead,
    /// The cell does not know this machine yet: it registers.
    NotTaken,
    /// Tasks that the cell books on the machine and that do not run: their store is
    /// not made yet, or it is lost.
    Stopped(Vec<Task>),
    /// Nodes and matchmakers that retired, until the cell withdrew them and their store is
    /// deleted.
    Leaves(Vec<Task>),
    /// Replicas that another machine took, and that this one still gives what they
    /// hold.
    HandsOver(Vec<Task>),
}

/// What the machine of `manifest` still has to do, in the order above, when `cell` is
/// the fold of the control journal that it read and `running` the tasks that run.
/// `None` is nothing.
#[must_use]
pub fn open(
    manifest: &Manifest,
    cell: Option<&Cell>,
    running: &BTreeMap<Task, TaskHealth>,
) -> Option<Open> {
    if manifest.plan().is_none() {
        return Some(Open::NoPlan);
    }
    let Some(cell) = cell else {
        return Some(Open::NotRead);
    };
    if matches!(cell.join(manifest.machine, manifest.socket), Ok(Some(_))) {
        return Some(Open::NotTaken);
    }
    let work = work(manifest, Some(cell));
    let retired = |task: &Task| running.get(task) == Some(&TaskHealth::Retired);
    let runs = |task: &Task| retired(task) || running.get(task) == Some(&TaskHealth::Runs);
    let stopped: Vec<Task> = work.keys().filter(|task| !runs(task)).copied().collect();
    if !stopped.is_empty() {
        return Some(Open::Stopped(stopped));
    }
    let booked = work.keys().filter(|task| retired(task)).copied();
    let leaves: Vec<Task> = booked.chain(manifest.withdrawn(Some(cell))).collect();
    if !leaves.is_empty() {
        return Some(Open::Leaves(leaves));
    }
    let formers = work.iter().filter(|(_, work)| work.start == Start::Former);
    let formers: Vec<Task> = formers.map(|(task, _)| *task).collect();
    (!formers.is_empty()).then_some(Open::HandsOver(formers))
}

/// Whether a machine that must run `work` now, and answers for the tasks `lost`
/// ([`lost`]), stops `task`, which it runs with `generation` of its place.
///
/// A node or a matchmaker stops when the cell withdrew it. Else only a task that
/// keeps nothing on disk stops. A replica that has another machine
/// goes on as a former one, and ends by itself. A task that keeps nothing stops when
/// it is not in `work`, or when its place has another generation. It reads its
/// generation at its start, so the machine then runs it again.
#[must_use]
pub fn stops(
    work: &BTreeMap<Task, Work>,
    lost: &BTreeMap<Task, Description>,
    task: &Task,
    generation: u64,
) -> bool {
    match task.role {
        Role::Node(_) | Role::Matchmaker(_) => !work.contains_key(task) && !lost.contains_key(task),
        Role::Replica(_) => false,
        Role::Controller(_) | Role::Batcher(_) | Role::Unbatcher(_) | Role::ProxyLeader(_) => {
            let now = work.get(task).map(|one| one.journal.generation(task.role));
            now != Some(generation)
        }
    }
}

fn task(journal: &Description, role: Role) -> Task {
    let (tenant, journal) = key(journal.booking());
    Task {
        tenant,
        journal,
        role,
    }
}

/// The nodes, the matchmakers and the journal controllers of the earlier lives
/// of the machine of `manifest`: `cell` or the
/// disk of the machine books them on another id at the address of this
/// machine. That id lost its disk, so they never run again. The machine
/// answers that the nodes and the matchmakers are lost, and their journals heal at once.
/// The others have no such answer: they stay silent.
///
/// The replicas of these earlier lives are there too, when this machine has no store of
/// them: a machine with one said already that the store before it is lost.
#[must_use]
pub fn lost(manifest: &Manifest, cell: Option<&Cell>) -> BTreeMap<Task, Description> {
    let mut lost = BTreeMap::new();
    for journal in manifest.newest(cell).values() {
        let booking = journal.booking();
        for (role, machine) in booking.tasks().chain(booking.formers()) {
            let task = task(journal, role);
            let is_lost = match role {
                Role::Node(_) | Role::Matchmaker(_) | Role::Controller(_) => true,
                Role::Replica(_) => !manifest.tasks.contains_key(&task),
                // They keep nothing: the machine runs the same one now.
                Role::Batcher(_) | Role::Unbatcher(_) | Role::ProxyLeader(_) => false,
            };
            // A description has no address for a former machine that lost its disk.
            let known = cell.and_then(|cell| cell.machines().get(&machine));
            let known = known.map(|one| one.socket);
            let at = journal.machines().get(&machine).copied().or(known);
            let is_here = at == Some(manifest.socket);
            if is_lost && is_here && machine != manifest.machine {
                lost.insert(task, journal.clone());
            }
        }
    }
    lost
}
