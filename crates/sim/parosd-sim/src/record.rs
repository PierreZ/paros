//! What a run did, in memory outside the machines, so it survives every
//! restart.
//!
//! Six rules are judged here, at the moment that a machine breaks one:
//!
//! - **One cell.** The machines that hold a plan hold the same one. Each
//!   plan has a random id for the tenant `paros`, and each task names it.
//! - **Only what is booked.** A machine runs a task of a tenant only when the
//!   control journal books that task at its address.
//! - **A store is formatted once.** A node or a matchmaker never finds its
//!   store gone, if no fault took it. A matchmaker reads the store that the
//!   format made, with all that it wrote since: the writes that its store
//!   answered, with or without the ones that a stop cut.
//! - **A lost task never runs again.** After a machine lost its disk, no
//!   task of its earlier life runs from a store.
//! - **One id for one disk.** A machine finds the manifest that it wrote. It
//!   is a new machine only when a fault took that manifest.
//! - **A machine with its disk is in service.** The cell replaces only a
//!   machine that lost its disk.
//!
//! [`Record::reigns`] holds what the controllers did, with its own judge.
//!
//! The events of each journal go to a [`Registry`] of journal-sim, for the
//! judge of votes and the judge of the quiet tail.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use journal_sim::event::{AcceptorId, Event, JournalRef, MatchmakerRef, Registry};
use journal_sim::longest::Longest;
use journal_sim::runner::{Recorder, disk_failed};
use journal_sim::topology::TaskId;
use journal_sim::under_test::{matchmaker_task, node_task};
use moonpool_sim::{
    RandomProvider, SimContext, SimFaultEvent, SimFaultRecord, SimTimeProvider, StateHandle,
    TimeProvider, current_sim_seed, in_chaos,
};
use paros_consensus::journal::{JournalId, Seq};
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_consensus::membership::QuorumSystem;
use paros_consensus::{Ballot, Slot, Value};
use paros_control::cell::balance::{self, Balancer, EvenHelpers, MachineLoad, Snapshot};
use paros_control::cell::health::Heard;
use paros_control::cell::{Booking, Cell, Description, IndexRole, MachineId, Plan, Task, TenantId};
use paros_journal::config::Role;
use parosd::Found;

use crate::calls::Calls;
use crate::creator::{Asks, journals};
use crate::ledger::Ledger;
use crate::load::{HeardLoads, Lives};
use crate::machine::Pace;
use crate::neighbour::{self, NEIGHBOUR};
use crate::newer::Newer;
use crate::numbers::Numbers;
use crate::program::waves;
use crate::reigns::Reigns;
use crate::{GROUP, seats, shape, socket};

const KEY: &str = "parosd-sim record";

/// The answers of one machine that can be on their way to a controller: it has one ask
/// at a time.
const ON_THEIR_WAY: u32 = 1;

/// The controller of the cell moved tasks between machines that answer.
pub(crate) const EVENS_OUT: &str = "record that evens out the machines";

/// The machine was away while another one got its task.
pub(crate) const MOVED: &str = "machine ran a task that another machine has now";

/// A machine deleted the store of a replica that moved, once the new one held as much.
pub(crate) const FORMER_STORE: &str = "former store of a replica deleted";

/// The count of the nodes that the cell took out.
pub(crate) const TAKEN_OUT: &str = "cell took a node out";

/// The count of the matchmakers that the cell took out.
pub(crate) const MATCHMAKER_TAKEN_OUT: &str = "cell took a matchmaker out";

/// The count of the stores of matchmakers that a machine deleted after the cell took
/// them out.
pub(crate) const FORMER_MATCHMAKER: &str = "store of a matchmaker taken out deleted";

/// The count of the stores of nodes that a machine deleted after the cell took them out.
pub(crate) const FORMER_NODE: &str = "store of a node taken out deleted";

/// The count of these stores that a machine deleted again, because it stopped before its
/// manifest named the delete.
pub(crate) const FORMER_NODE_AGAIN: &str = "store of a node taken out deleted again";

/// The machine of a replica of a journal was down until the cell moved the replica, and
/// came back.
pub(crate) const ONE_REPLICA: &str = "machine of a replica that moved came back";

/// The machine of a new replica stopped when the former one came back.
pub(crate) const NEW_STOPS: &str =
    "machine of a new replica stopped before the former one came back";

/// Two of the three replicas of a journal were down until the cell moved them, and their
/// machines came back.
pub(crate) const TWO_REPLICAS: &str = "machines of two replicas that moved came back";

/// The count of the calls `register` that a controller refused, because the
/// address of the machine answers with another id.
pub(crate) const LATE_REGISTER: &str = "late register of a lost machine";

/// The record of one run.
#[derive(Clone, Default)]
pub struct Record {
    inner: Arc<Mutex<Inner>>,
}

/// The phase of a run.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Phase {
    /// Before the run: the network and the harness already fail, and moonpool
    /// restarts no machine yet.
    Early,
    /// Every fault of the level can strike.
    #[default]
    Faults,
    /// The faults stopped for good.
    Quiet,
}

/// What a run does to the first machines of the cell.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum FirstMachines {
    /// Only what the level does.
    #[default]
    Any,
    /// Each one loses its disk in turn.
    InTurn,
    /// Each one lost its disk in turn, and the whole cell restarted after that.
    Gone,
}

#[derive(Default)]
struct Inner {
    ledgers: BTreeMap<JournalId, Ledger>,
    calls: BTreeMap<JournalId, Calls>,
    machines: BTreeMap<String, Machine>,
    /// The nodes and the matchmakers whose store is lost.
    lost: BTreeSet<Task>,
    /// The nodes that the cell took out, whose machine deletes the store.
    deleted: BTreeSet<Task>,
    /// The stores of each replica.
    replicas: BTreeMap<Task, Copies>,
    /// The tasks that a machine lost with its whole disk.
    disks: BTreeSet<Task>,
    /// What the store of each matchmaker holds.
    matchmakers: BTreeMap<Task, Written>,
    /// The machines that run now.
    up: BTreeSet<String>,
    lives: Lives,
    plan: Option<Plan>,
    reigns: Reigns,
    asks: Asks,
    pace: Option<Pace>,
    /// See [`Record::silent_windows`].
    silent_windows: u64,
    heard: HeardLoads,
    /// The clock of the program: it reads the time of the world.
    world: Option<SimTimeProvider>,
    phase: Phase,
    /// Do the faults come in waves?
    waves: bool,
    /// See [`Record::attacks_go_on`].
    attacks: bool,
    first_machines: FirstMachines,
    /// The machine that is gone for good ([`crate::departure`]).
    left: Option<String>,
    /// The clock of each machine whose parosd started, and its reading then. It can run up to 5 %
    /// faster or slower than the one of the harness.
    clocks: BTreeMap<String, (SimTimeProvider, Duration)>,
    /// The machines that the quiet tail holds down.
    held: BTreeSet<String>,
    /// The task whose store the disk of a machine loses before its next start.
    doomed: Option<(String, Task)>,
    /// The machines that lose their whole disk before their next start.
    doomed_disks: BTreeSet<String>,
    /// How many runs of a task began.
    runs: u64,
    /// The last move of each journal, by the ballot that ends it, with how
    /// many more of its garbage collections the network loses.
    moves: BTreeMap<JournalId, (Ballot, u32)>,
    /// A long move began, and nobody looked at it.
    long_move: bool,
    /// The machine that each call `open` of the program asks, and the place of
    /// the creation of the journal that it names, while it has no answer.
    opens: Vec<(IpAddr, Seq)>,
    counts: BTreeMap<&'static str, u64>,
    /// The longest time of each step of the quiet tail.
    longest: Longest,
    /// The last act of the quiet tail on a machine, a stop or a return, while the harness waits
    /// after it ([`Record::acts`]).
    act: Option<(&'static str, Duration)>,
    reds: Vec<String>,
    story: Vec<String>,
    /// The numbers of each machine that runs.
    numbers: BTreeMap<String, Arc<Numbers>>,
    newer: Newer,
    /// See [`Record::seal`].
    seal: Option<u64>,
}

/// Whether `cell` has one of `ids` in service.
fn has_one_in_service(cell: &Cell, ids: &[MachineId]) -> bool {
    let mut known = ids.iter().filter_map(|id| cell.machines().get(id));
    known.any(|one| one.in_service)
}

impl Inner {
    /// The address of the machine `id`, also of one that lost its disk.
    fn home_of(&self, id: MachineId) -> Option<&str> {
        let mut machines = self.machines.iter();
        let home = machines.find(|(_, one)| one.id == Some(id) || one.gone.contains(&id));
        home.map(|(ip, _)| ip.as_str())
    }

    /// Whether the store of `task` on the machine at `ip` is lost.
    fn is_lost(&self, task: &Task, ip: Option<&str>) -> bool {
        if !matches!(task.role, Role::Replica(_)) {
            return self.lost.contains(task);
        }
        let copies = self.replicas.get(task);
        ip.is_some_and(|ip| copies.is_some_and(|copies| copies.lost.contains(ip)))
    }

    /// Whether the machine at `ip` can run: one that is held down, or gone for
    /// good, runs nothing.
    fn can_run(&self, ip: &str) -> bool {
        !self.held.contains(ip) && self.left.as_deref() != Some(ip)
    }
}

/// The stores of one replica, on the machines that had its place.
#[derive(Default)]
struct Copies {
    /// The highest durable report: the acceptors dropped their votes below it.
    reported: Option<Slot>,
    /// The machines whose store holds all of it, by their ip.
    whole: BTreeSet<String>,
    /// What the store of each machine holds, by its ip.
    holds: BTreeMap<String, Slot>,
    /// The first slot that the store of each machine lacks, by its ip, as the store last
    /// told: it can hold more than it reported. A store that is lost while its machine has
    /// the place keeps its last word until the machine makes a new one, because the harness
    /// also counts a store as lost when it holds the machine down, with the disk whole.
    ends: BTreeMap<String, u64>,
    /// What each former replica heard, since it started, that the new one holds.
    heard: BTreeMap<String, Slot>,
    /// The last of these stores is lost, and no other one holds as much yet.
    behind: bool,
    /// The machines that lost the store, and did not make a new one.
    lost: BTreeSet<String>,
    /// The machines that delete the store, because another one has the place.
    left: BTreeSet<String>,
}

impl Copies {
    /// The store on the machine at `ip` is lost now. `false` when it was lost before.
    fn lose(&mut self, ip: &str) -> bool {
        self.holds.remove(ip);
        // Nobody counts on a replica that never reported.
        self.behind |= self.whole.remove(ip) && self.whole.is_empty();
        self.lost.insert(ip.to_owned())
    }

    /// The store on the machine at `ip` holds each slot below `watermark`. Whether
    /// a lost store has a whole copy again with it.
    fn report(&mut self, ip: &str, watermark: Slot) -> bool {
        self.holds.insert(ip.to_owned(), watermark);
        if self.reported > Some(watermark) {
            return false;
        }
        if self.reported < Some(watermark) {
            self.whole.clear();
        }
        self.reported = Some(watermark);
        self.whole.insert(ip.to_owned());
        std::mem::take(&mut self.behind)
    }

    /// Whether the store on the machine at `ip` holds all that the replica reported.
    fn is_whole(&self, ip: &str) -> bool {
        !self.behind && (self.whole.is_empty() || self.whole.contains(ip))
    }

    /// The machine at `ip` deletes its store. Whether it did not hear that another one
    /// holds as much.
    fn leave(&mut self, ip: &str) -> bool {
        self.left.insert(ip.to_owned());
        self.behind |= self.whole.remove(ip) && self.whole.is_empty();
        self.ends.remove(ip);
        let held = self.holds.remove(ip);
        held.is_some() && self.heard.get(ip).copied() < held
    }
}

/// What the store of a matchmaker holds, from the writes of its task.
struct Written {
    /// With each write that the store answered.
    kept: MemRegistry,
    /// Also with the writes that the store did not answer yet, or that a stop
    /// or an error cut: they are on the disk, all or none.
    cut: Option<MemRegistry>,
}

impl Default for Written {
    fn default() -> Self {
        Self {
            kept: MemRegistry::formatted(),
            cut: None,
        }
    }
}

/// The task `role` of the journal of `booking`.
fn task(booking: &Booking, role: Role) -> Task {
    Task {
        tenant: booking.tenant,
        journal: booking.journal,
        role,
    }
}

/// How often the network makes a move of a journal long.
const LONG_MOVE: f64 = 0.2;

/// Whether a machine runs, and as whom ([`Record::presence`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Presence {
    pub(crate) up: bool,
    /// How many times it started. With the same number at two moments, it had
    /// one life, or was down, all the time between.
    pub(crate) starts: usize,
    pub(crate) id: Option<MachineId>,
}

/// What a machine did, over all its starts.
#[derive(Default)]
struct Machine {
    /// How many times it started.
    starts: usize,
    /// How many times its disk was wiped, at its last start.
    wipes: usize,
    /// The id that it had at its last start on this disk.
    id: Option<MachineId>,
    /// The ids that it had on the disks that it lost.
    gone: Vec<MachineId>,
    /// The answers that it heard as the controller since its last start at the address
    /// of a lost id, and after which it did not say that this id is silent.
    fooled: BTreeMap<MachineId, u32>,
    /// Its manifest is on the disk: a task ran, from a store or for a lost
    /// node, or a start found it.
    kept: bool,
    /// The tasks that ran from a store of its disk.
    stores: BTreeSet<Task>,
    /// The tasks that it runs now, each with the number of its [`Run`].
    running: BTreeMap<Task, u64>,
    /// The tasks that ran on it since its disk was new.
    ran: BTreeSet<Task>,
    /// The cell of the tasks that it runs since its last start.
    cell: Option<TenantId>,
    /// The manifest that a planted break did not finish to write.
    planting: Option<Vec<Vec<u8>>>,
}

/// One run of a task, from [`Record::runs`] on. The task runs no more once this
/// drops, except when a later run of it began.
pub struct Run {
    record: Record,
    ip: String,
    task: Task,
    number: u64,
}

impl Drop for Run {
    fn drop(&mut self) {
        let mut inner = self.record.lock();
        if let Some(machine) = inner.machines.get_mut(&self.ip)
            && machine.running.get(&self.task) == Some(&self.number)
        {
            machine.running.remove(&self.task);
        }
    }
}

pub(crate) fn now_ms(ctx: &SimContext) -> u64 {
    u64::try_from(ctx.time().now().as_millis()).unwrap_or(u64::MAX)
}

/// Whether a fault damaged a file on the disk of the machine of `ctx`: a bad
/// read or write, or a power loss that hurt its manifest.
fn disk_struck(ctx: &SimContext) -> bool {
    let me = ctx.my_ip();
    let struck = |fault: &SimFaultRecord| match &fault.event {
        SimFaultEvent::StorageReadFault { ip, .. }
        | SimFaultEvent::StorageWriteFault { ip, .. } => ip == me,
        SimFaultEvent::StorageCrashSectors {
            ip,
            path,
            latent,
            shorn,
            lost_synced,
            ..
        } => {
            let hurt = [latent, shorn, lost_synced];
            ip == me && path.contains("/manifest/") && hurt.iter().any(|hurt| !hurt.is_empty())
        }
        _ => false,
    };
    ctx.faults().count(struck) > 0
}

/// How many faults struck a call of the machine of `ctx` to its disk, in the
/// whole run.
pub(crate) fn disk_faults(ctx: &SimContext) -> usize {
    let me = ctx.my_ip();
    ctx.faults()
        .count(|fault: &SimFaultRecord| match &fault.event {
            SimFaultEvent::StorageReadFault { ip, .. }
            | SimFaultEvent::StorageWriteFault { ip, .. }
            | SimFaultEvent::StorageSyncFault { ip, .. }
            | SimFaultEvent::StorageMutationDiscarded { ip, .. } => ip == me,
            _ => false,
        })
}

/// Whether a fault of its disk explains that the machine of `ctx` asks for a
/// restart: a fault struck a call to the disk since the start, when there were
/// `before` of them ([`disk_faults`]), or the disk shows damage now. It counts
/// the faults, because the clock of a machine is not the one of the faults.
///
/// It does not compare the error of the stop with the fault. So a stop for
/// another cause is explained too when the disk also had a fault in this life,
/// or keeps damage of an earlier one.
pub(crate) fn disk_explains_restart(ctx: &SimContext, before: usize) -> bool {
    if disk_failed(ctx, ctx.my_ip()) || disk_faults(ctx) > before {
        return true;
    }
    let damage = ctx.storage().record_damage();
    let damage = damage.expect("moonpool reads the disk of a machine that runs");
    // Damage on bytes with no key is in `whole` alone, and the program may
    // refuse the copy for it.
    let shards = [&damage.whole, &damage.ruined];
    damage.machine || !damage.damaged.is_empty() || shards.iter().any(|shards| !shards.is_empty())
}

/// The name of the task `role` in the event stream of its journal. A cell counts its
/// ids from one, and the tasks with an index count from the top.
pub(crate) fn task_id(role: Role) -> TaskId {
    match role {
        Role::Matchmaker(id) => matchmaker_task(id),
        Role::Node(id) | Role::Controller(id) => node_task(id),
        Role::Batcher(index) => from_the_top(4 * index),
        Role::Unbatcher(index) => from_the_top(4 * index + 1),
        Role::ProxyLeader(index) => from_the_top(4 * index + 2),
        Role::Replica(index) => from_the_top(4 * index + 3),
    }
}

fn from_the_top(n: usize) -> TaskId {
    TaskId(u16::MAX - u16::try_from(n).expect("a journal has few tasks of a role"))
}

impl Record {
    /// The record of the cell of `ctx` in this iteration, made on the first call.
    #[must_use]
    pub fn of(ctx: &SimContext) -> Self {
        Self::in_group(ctx.state(), neighbour::group(ctx))
    }

    /// The record of the cell whose machines are `group`, made on the first call.
    pub(crate) fn in_group(state: &StateHandle, group: &str) -> Self {
        if let Some(record) = Self::known(state, group) {
            return record;
        }
        let record = Self::default();
        state.publish(&format!("{KEY} {group}"), record.clone());
        record
    }

    /// The record of the cell whose machines are `group`, once there is one.
    pub(crate) fn known(state: &StateHandle, group: &str) -> Option<Self> {
        state.get::<Self>(&format!("{KEY} {group}"))
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts `what` once.
    pub fn count(&self, what: &'static str) {
        *self.lock().counts.entry(what).or_default() += 1;
    }

    /// Every count of the run.
    #[must_use]
    pub fn counts(&self) -> BTreeMap<&'static str, u64> {
        self.lock().counts.clone()
    }

    /// The step `what` of the quiet tail took `time`.
    pub(crate) fn took(&self, what: &'static str, time: Duration) {
        self.lock().longest.keep(what, time, current_sim_seed());
    }

    /// The quiet tail stopped machines, or brought them back, at `now`.
    /// [`Record::waits_ended`] keeps the time from now on as `what`. The act before this one
    /// ends here.
    pub(crate) fn acts(&self, what: &'static str, now: Duration) {
        self.waits_ended(now);
        self.lock().act = Some((what, now));
    }

    /// The checks that run now follow an act of the harness on a machine ([`Record::acts`]),
    /// and not the last fault.
    pub(crate) fn is_after_an_act(&self) -> bool {
        self.lock().act.is_some()
    }

    /// The waits that follow the last [`Record::acts`] ended at `now`.
    pub(crate) fn waits_ended(&self, now: Duration) {
        let act = self.lock().act.take();
        if let Some((what, since)) = act {
            self.took(what, now.saturating_sub(since));
        }
    }

    /// The longest time of each step of the quiet tail.
    pub(crate) fn longest(&self) -> Longest {
        self.lock().longest.clone()
    }

    /// Adds a line to the story of the run, which a replay prints.
    pub fn note(&self, ctx: &SimContext, what: impl std::fmt::Display) {
        let line = format!("{:>7} ms  {}  {what}", now_ms(ctx), ctx.my_ip());
        self.lock().story.push(line);
    }

    /// The manifest that a planted break writes on the disk of the machine
    /// of `ctx`, `None` once it is there.
    pub fn plants(&self, ctx: &SimContext, entries: Option<Vec<Vec<u8>>>) {
        let mut inner = self.lock();
        let machine = inner.machines.entry(ctx.my_ip().to_owned()).or_default();
        machine.planting = entries;
        // The break gives the machine the id that it wants.
        (machine.id, machine.kept) = (None, false);
    }

    /// The manifest of [`Record::plants`] that is not on the disk yet.
    #[must_use]
    pub fn planting(&self, ctx: &SimContext) -> Option<Vec<Vec<u8>>> {
        self.lock().machines.get(ctx.my_ip())?.planting.clone()
    }

    /// The machine of `ctx` runs and records `numbers`, or it stopped.
    pub(crate) fn records(&self, ctx: &SimContext, numbers: Option<Arc<Numbers>>) {
        let ip = ctx.my_ip().to_owned();
        let mut inner = self.lock();
        match numbers {
            Some(numbers) => inner.numbers.insert(ip, numbers),
            None => inner.numbers.remove(&ip),
        };
    }

    /// The numbers of each machine that runs.
    pub(crate) fn numbers(&self) -> BTreeMap<String, Arc<Numbers>> {
        self.lock().numbers.clone()
    }

    /// What the machines did with the record of a newer version.
    pub(crate) fn newer<T>(&self, look: impl FnOnce(&mut Newer) -> T) -> T {
        look(&mut self.lock().newer)
    }

    /// Seals all that happened up to now, with its times: two runs with one seal
    /// went the same way.
    pub(crate) fn seal(&self, ctx: &SimContext) {
        let mut inner = self.lock();
        let mut all = DefaultHasher::new();
        ctx.time().now().hash(&mut all);
        (&inner.story, &inner.counts).hash(&mut all);
        inner.seal = Some(all.finish());
    }

    /// The seal of the run, when it came so far.
    pub(crate) fn sealed(&self) -> Option<u64> {
        self.lock().seal
    }

    /// What happened, in order.
    #[must_use]
    pub fn story(&self) -> Vec<String> {
        self.lock().story.clone()
    }

    /// Notes that a rule is broken, one time for each `why`.
    pub fn red(&self, why: String) {
        let mut inner = self.lock();
        if !inner.reds.contains(&why) {
            inner.reds.push(why);
        }
    }

    /// The last line of the story of each cell of a run, for a run that never
    /// ends. Another thread asks, so it waits for no lock of the run.
    pub(crate) fn last_of_all(state: &StateHandle) -> String {
        let last = |group| {
            let record = Self::known(state, group)?;
            let last = match record.inner.try_lock() {
                Ok(inner) => inner
                    .story
                    .last()
                    .map_or("nothing", |line| line.trim_start())
                    .to_owned(),
                Err(_) => "a record that the run holds".to_owned(),
            };
            Some(format!("the last of {group:?} is {last}"))
        };
        let lines: Vec<_> = [GROUP, NEIGHBOUR].into_iter().filter_map(last).collect();
        if lines.is_empty() {
            return "it recorded nothing".to_owned();
        }
        lines.join("; ")
    }

    /// Every broken rule so far.
    #[must_use]
    pub fn reds(&self) -> Vec<String> {
        self.lock().reds.clone()
    }

    /// The event stream of `journal`.
    #[must_use]
    pub fn journal(&self, journal: JournalId, ctx: &SimContext) -> Registry {
        let registry = Registry::of(ctx.state(), JournalRef(journal.0));
        // A journal that starts after the faults stopped.
        if self.lock().phase == Phase::Quiet && !registry.quiet() {
            registry.record(now_ms(ctx), Event::Quiet);
        }
        registry
    }

    /// The faults stopped. With a second cell, the programs of both say so for the
    /// journals of both, because they end together, and only the first one counts.
    pub fn quiet(&self, ctx: &SimContext) {
        self.lock().phase = Phase::Quiet;
        Registry::faults_stopped(ctx.state(), now_ms(ctx));
    }

    /// What somebody wrote to `journal`.
    #[must_use]
    pub fn ledger(&self, journal: JournalId) -> Ledger {
        self.lock().ledgers.entry(journal).or_default().clone()
    }

    /// The calls of `journal`, as its machines see them.
    pub(crate) fn calls(&self, journal: JournalId) -> Calls {
        self.lock().calls.entry(journal).or_default().clone()
    }

    /// The calls of every journal.
    pub(crate) fn all_calls(&self) -> BTreeMap<JournalId, Calls> {
        self.lock().calls.clone()
    }

    /// The last position of each journal whose write had its answer.
    pub(crate) fn written(&self) -> BTreeMap<JournalId, Option<u64>> {
        let ledgers = self.lock().ledgers.clone();
        let last = |ledger: &Ledger| ledger.acknowledged().last_key_value().map(|last| *last.0);
        ledgers
            .iter()
            .map(|(id, ledger)| (*id, last(ledger)))
            .collect()
    }

    /// The plan of the cell, once `cell init` ended.
    #[must_use]
    pub fn plan(&self) -> Option<Plan> {
        self.lock().plan.clone()
    }

    /// `cell init` ended with `plan`.
    pub fn formed(&self, plan: Plan) {
        let mut inner = self.lock();
        inner.reigns.formed(&plan);
        inner.plan = Some(plan);
    }

    /// What the machines did with the journals of the cell.
    #[must_use]
    pub fn reigns(&self) -> Reigns {
        self.lock().reigns.clone()
    }

    /// What the program asked the controller.
    pub(crate) fn asks(&self) -> Asks {
        self.lock().asks.clone()
    }

    /// The times of this run: the first call draws them.
    pub(crate) fn pace(&self, ctx: &SimContext) -> Pace {
        let known = self.lock().pace;
        known.unwrap_or_else(|| *self.lock().pace.insert(Pace::draw(ctx)))
    }

    /// A machine starts, and its journal controllers call a member silent after
    /// `windows` windows of beats.
    pub(crate) fn calls_silent_after(&self, windows: u64) {
        self.lock().silent_windows = windows;
    }

    /// After how many windows of beats the journal controllers of the machines of this
    /// run call a member silent.
    pub(crate) fn silent_windows(&self) -> u64 {
        self.lock().silent_windows
    }

    /// Runs `open`, a call `open` with no position. `asked` is the machine that
    /// it asks, and where the control journal creates the journal that it names.
    /// With `None` the call does not count.
    pub(crate) async fn while_open_waits<T>(
        &self,
        asked: Option<(IpAddr, Seq)>,
        open: impl Future<Output = T>,
    ) -> T {
        self.lock().opens.extend(asked);
        let answered = open.await;
        let opens = &mut self.lock().opens;
        if let Some(ended) = opens.iter().position(|one| Some(*one) == asked) {
            opens.swap_remove(ended);
        }
        answered
    }

    /// Does the program ask `machine` to open a journal which a reader at
    /// `from` did not read yet?
    pub(crate) fn an_open_waits(&self, machine: IpAddr, from: Seq) -> bool {
        let opens = &self.lock().opens;
        opens
            .iter()
            .any(|(at, created)| *at == machine && *created >= from)
    }

    /// The faults of this run come in waves.
    pub fn comes_in_waves(&self) {
        self.lock().waves = true;
    }

    /// The attacks of this crate go on after the last fault of moonpool, or end.
    pub fn attacks_go_on(&self, on: bool) {
        self.lock().attacks = on;
    }

    /// The program works before moonpool restarts a machine.
    pub fn starts_early(&self) {
        self.lock().phase = Phase::Early;
    }

    /// From now on, moonpool restarts machines.
    pub fn ends_early(&self) {
        self.lock().phase = Phase::Faults;
    }

    /// Whether every fault of the level can strike now.
    #[must_use]
    pub fn has_faults(&self) -> bool {
        in_chaos() && self.lock().phase == Phase::Faults
    }

    /// Each first machine of this run loses its disk in turn.
    pub fn replaces(&self) {
        self.lock().first_machines = FirstMachines::InTurn;
    }

    /// Did each first machine lose its disk, and did the whole cell restart
    /// after that?
    #[must_use]
    pub fn was_replaced(&self) -> bool {
        self.lock().first_machines == FirstMachines::Gone
    }

    /// Does each first machine of this run lose its disk in turn?
    #[must_use]
    pub fn is_replacing(&self) -> bool {
        self.lock().first_machines != FirstMachines::Any
    }

    /// Whether the harness cuts, stalls and delays no controller now: in the
    /// quiet tail, and in a run that replaces every machine. Such a run needs a
    /// controller that serves after each loss.
    #[must_use]
    pub fn lets_reign(&self) -> bool {
        self.is_quiet() || self.is_replacing()
    }

    /// Does the run wait between two waves of faults, or after the last one?
    #[must_use]
    pub fn in_a_gap(&self) -> bool {
        self.lock().waves && !in_chaos()
    }

    /// Whether the network loses this garbage collection of `journal`, which
    /// ends a move. It loses the first ones of some moves, so that a `status`
    /// can run in the middle.
    pub(crate) fn loses_gc(&self, journal: JournalId, ends: Ballot, ctx: &SimContext) -> bool {
        if self.is_quiet() {
            return false;
        }
        let mut inner = self.lock();
        if inner
            .moves
            .get(&journal)
            .is_none_or(|(last, _)| *last < ends)
        {
            let long = ctx.random().random_bool(LONG_MOVE);
            let lost = if long {
                ctx.random().random_range(100..400)
            } else {
                0
            };
            inner.moves.insert(journal, (ends, lost));
            inner.long_move |= long;
        }
        let left = inner.moves.get_mut(&journal).map(|(_, left)| left);
        left.is_some_and(|left| {
            let loses = *left > 0;
            *left = left.saturating_sub(1);
            loses
        })
    }

    /// Whether a long move began since the last call.
    pub(crate) fn sees_long_move(&self) -> bool {
        std::mem::take(&mut self.lock().long_move)
    }

    /// Each machine that ever started, by its ip.
    pub(crate) fn presence(&self) -> BTreeMap<String, Presence> {
        let inner = self.lock();
        let machines = inner.machines.iter().map(|(ip, machine)| {
            let presence = Presence {
                up: inner.up.contains(ip),
                starts: machine.starts,
                id: machine.id,
            };
            (ip.clone(), presence)
        });
        machines.collect()
    }

    /// Must the machine at `ip` stay down?
    #[must_use]
    pub fn is_held(&self, ip: &str) -> bool {
        self.lock().held.contains(ip)
    }

    /// Whether the machine at `ip` runs now.
    #[must_use]
    pub fn is_up(&self, ip: &str) -> bool {
        self.lock().up.contains(ip)
    }

    /// Whether a machine is held down now.
    #[must_use]
    pub fn holds_one(&self) -> bool {
        !self.lock().held.is_empty()
    }

    /// The machine at `ip` stopped, and never starts again.
    pub fn leaves(&self, ip: &str) {
        self.lock().left = Some(ip.to_owned());
        self.count("machine gone for good");
    }

    /// Whether the machine at `ip` is gone for good.
    #[must_use]
    pub fn has_left(&self, ip: &str) -> bool {
        self.lock().left.as_deref() == Some(ip)
    }

    /// Whether the machine at `ip` runs with an empty disk, and the cell still has
    /// the id that it lost in service there.
    #[must_use]
    pub fn waits_for_its_new_id(&self, ip: &str) -> bool {
        let Some(cell) = self.reigns().cell() else {
            return false;
        };
        let inner = self.lock();
        let lost = inner.machines.get(ip).map(|one| one.gone.as_slice());
        inner.up.contains(ip) && has_one_in_service(&cell, lost.unwrap_or_default())
    }

    /// Whether a machine is gone for good.
    #[must_use]
    pub fn lost_one_for_good(&self) -> bool {
        self.lock().left.is_some()
    }

    /// The parosd of the machine of `ctx` starts, and it has this clock.
    pub(crate) fn has_clock(&self, ctx: &SimContext) {
        let clock = ctx.time().clone();
        let started = clock.timer();
        self.lock()
            .clocks
            .insert(ctx.my_ip().to_owned(), (clock, started));
    }

    /// How long the parosd of the machine at `ip` runs, on the clock of that machine. That
    /// clock does not start at zero, so its reading at the start is taken off. No time that a
    /// task of the machine measured is longer. The time in which the machine was held down
    /// does not count.
    pub(crate) fn runs_for(&self, ip: &str) -> Option<Duration> {
        let (clock, started) = self.lock().clocks.get(ip).cloned()?;
        Some(clock.timer().saturating_sub(started))
    }

    /// Stops the machine at `ip` until [`Record::give_back`].
    pub fn hold(&self, ip: &str) {
        self.lock().held.insert(ip.to_owned());
    }

    /// The machine at `ip` that is held down comes back.
    pub fn give_back(&self, ip: &str) {
        self.lock().held.remove(ip);
    }

    /// The disk of the machine at `ip` loses the store of `task` before the
    /// machine starts again.
    pub(crate) fn doom(&self, ip: &str, task: Task) {
        self.lock().doomed = Some((ip.to_owned(), task));
    }

    /// The task that the machine at `ip` must lose now ([`Record::doom`]).
    pub(crate) fn takes_doomed(&self, ip: &str) -> Option<Task> {
        let taken = self.lock().doomed.take_if(|(on, _)| on == ip);
        taken.map(|(_, task)| task)
    }

    /// The machine at `ip` loses its whole disk before it starts again.
    pub(crate) fn doom_disk(&self, ip: &str) {
        self.lock().doomed_disks.insert(ip.to_owned());
    }

    /// Whether the machine at `ip` must lose its disk now
    /// ([`Record::doom_disk`]).
    pub(crate) fn takes_doomed_disk(&self, ip: &str) -> bool {
        self.lock().doomed_disks.remove(ip)
    }

    /// Did the last fault of the run end? Between two waves it is `false`, and
    /// [`Self::is_quiet`] is `true`.
    #[must_use]
    pub fn is_over(&self) -> bool {
        let waves = self.lock().waves;
        self.is_quiet() && (!waves || waves::is_last())
    }

    /// Did the faults stop, for good or until the next wave? The faults that
    /// this crate makes itself count too ([`Self::attacks_go_on`]).
    #[must_use]
    pub fn is_quiet(&self) -> bool {
        let inner = self.lock();
        match inner.phase {
            Phase::Early => false,
            Phase::Faults => !in_chaos() && !inner.attacks,
            Phase::Quiet => true,
        }
    }

    /// The most time between two writes to a created journal. With no fault a
    /// write tests little, and each record makes the fault engine slower for
    /// the rest of the run, so the writer is slow between two windows. After the last
    /// one it ends the work of the run.
    #[must_use]
    pub fn between_writes(&self) -> Duration {
        if self.in_a_gap() && !waves::is_last() {
            Duration::from_secs(3)
        } else {
            Duration::from_millis(300)
        }
    }

    /// The journal of a tenant with this id, as the control journal books it.
    #[must_use]
    pub fn created(&self, journal: JournalId) -> Option<Description> {
        let cell = self.reigns().cell()?;
        let created = journals(&cell).find(|one| one.entry.booking.journal == journal)?;
        Some(cell.describe(&created.entry.booking))
    }

    /// Whether the newest booking that the record knows gives `task` to the machine at
    /// `ip`. Before the plan of the cell is known the record cannot tell, so each
    /// machine counts.
    pub(crate) fn has_place(&self, task: Task, ip: &str) -> bool {
        let now = self.reigns().booked(task.journal);
        now.is_none_or(|now| shape::is_on(&now, task.role, socket(ip)))
    }

    /// The store of the replica `task` on the machine at `ip` holds each slot below `end`.
    pub(crate) fn learns(&self, task: Task, ip: &str, end: u64) {
        let mut inner = self.lock();
        let copies = inner.replicas.entry(task).or_default();
        copies.ends.insert(ip.to_owned(), end);
    }

    /// The first slot that the replica `role` of `journal` lacks, in the store of the
    /// machine that has the place now. A place can come back to a machine that had it
    /// before, and whose store learns nothing new then. So no machine tells this: who asks
    /// reads it.
    pub(crate) fn learned(&self, journal: JournalId, role: Role) -> u64 {
        let known = |task: &Task| task.journal == journal && task.role == role;
        let copies = self
            .lock()
            .replicas
            .iter()
            .find(|(task, _)| known(task))
            .map(|(task, copies)| (*task, copies.ends.clone()));
        let Some((task, ends)) = copies else {
            return 0;
        };
        let mut in_force = ends.iter().filter(|(ip, _)| self.has_place(task, ip));
        in_force.next().map_or(0, |(_, end)| *end)
    }

    /// The recorder of `task`.
    #[must_use]
    pub fn recorder(&self, task: Task, ctx: &SimContext) -> Recorder {
        // It exists, and knows whether the faults stopped.
        let _ = self.journal(task.journal, ctx);
        Recorder::new(JournalRef(task.journal.0), task_id(task.role), ctx)
    }

    /// The machine of `ctx` starts. When its disk was wiped since its last
    /// start, every task that ran from it is lost.
    ///
    /// # Panics
    ///
    /// When `ctx` has no ip: moonpool gives each process one.
    pub fn starts(&self, ctx: &SimContext) {
        let ip = ctx.my_ip();
        let wipes = ctx
            .faults()
            .wipes(ip.parse().expect("moonpool gives each process an ip"));
        let cell = self.reigns().cell();
        let is_new = cell.zip(self.plan()).is_some_and(|(cell, plan)| {
            let machines = cell.machines();
            let mut first = plan.machines().keys();
            first.all(|id| machines.get(id).is_some_and(|one| !one.in_service))
        });
        let mut inner = self.lock();
        if inner.up.is_empty() && inner.ledgers.values().any(Ledger::wrote) {
            *inner.counts.entry("whole cell restarted").or_default() += 1;
            if is_new {
                // A run that did not ask for this keeps all its faults.
                if inner.first_machines == FirstMachines::InTurn {
                    inner.first_machines = FirstMachines::Gone;
                }
                let what = "whole cell restarted with no first machine";
                *inner.counts.entry(what).or_default() += 1;
            }
        }
        inner.up.insert(ip.to_owned());
        let machine = inner.machines.entry(ip.to_owned()).or_default();
        machine.starts += 1;
        machine.cell = None;
        machine.running.clear();
        machine.fooled.clear();
        let disk_gone = wipes > machine.wipes;
        machine.wipes = wipes;
        drop(inner);
        self.note(ctx, format_args!("starts, disk wiped: {disk_gone}"));
        if disk_gone {
            self.lose_disk(ctx);
        }
    }

    /// A fault took the whole disk of the machine of `ctx`.
    pub(crate) fn lose_disk(&self, ctx: &SimContext) {
        let mut inner = self.lock();
        let machine = inner.machines.entry(ctx.my_ip().to_owned()).or_default();
        machine.gone.extend(machine.id.take());
        machine.kept = false;
        drop(inner);
        self.lose_all(ctx);
    }

    /// The machine of `ctx` starts as `id`, from what it `found` on its
    /// disk.
    pub fn finds(&self, ctx: &SimContext, id: MachineId, found: Found) {
        let mut inner = self.lock();
        let me = ctx.my_ip();
        let machine = inner.machines.entry(me.to_owned()).or_default();
        let right = match found {
            Found::Manifest => machine.id.is_none_or(|last| last == id),
            Found::New { damaged, .. } => !machine.kept || (damaged && disk_struck(ctx)),
        };
        let last = machine.id.replace(id);
        let last = last.filter(|last| *last != id);
        machine.gone.extend(last);
        machine.kept = found == Found::Manifest;
        if !machine.kept {
            machine.ran.clear();
        }
        if !right {
            let why = format!("one id: {me} is {:x} now, and it found {found:?}", id.0);
            inner.reds.push(why);
        }
        if matches!(found, Found::New { damaged: true, .. }) {
            *inner.counts.entry("damaged manifest").or_default() += 1;
        }
    }

    /// The program of `ctx` starts: its clock reads the time of the world.
    pub(crate) fn has_world(&self, ctx: &SimContext) {
        self.lock().world = Some(ctx.time().clone());
    }

    /// The time of the world, which the clock of a machine does not read. It is zero until the
    /// program starts, with the first machines.
    pub(crate) fn world(&self) -> Duration {
        let world = self.lock().world.clone();
        world.map_or(Duration::ZERO, |clock| clock.now())
    }

    /// Runs `look` on the loads that the controllers heard.
    pub(crate) fn with_heard<T>(&self, look: impl FnOnce(&mut HeardLoads) -> T) -> T {
        look(&mut self.lock().heard)
    }

    /// Gives the lives of the machines to `look`.
    pub(crate) fn with_lives<T>(&self, look: impl FnOnce(&mut Lives) -> T) -> T {
        look(&mut self.lock().lives)
    }

    /// The address of the machine `id`, also of one that lost its disk.
    pub(crate) fn home_of(&self, id: MachineId) -> Option<String> {
        self.lock().home_of(id).map(str::to_owned)
    }

    /// An ask of the machine `id` by the controller on the machine at `ip` `heard` this,
    /// and the controller now says whether it `is_silent`.
    ///
    /// A machine that is dead for the failure detector is silent. The answer of a machine
    /// can be on its way when the machine loses its disk. Every later answer comes from another id, so then the controller must say that this one
    /// is silent.
    pub(crate) fn hears(&self, ip: &str, id: MachineId, heard: &Heard, is_silent: bool) {
        let mut inner = self.lock();
        if *heard == Heard::Dead && !is_silent {
            let why = format!(
                "health: {ip} heard that {:x} is dead, and does not say that it is silent",
                id.0
            );
            inner.reds.push(why);
        }
        let is_lost = inner.machines.values().any(|one| one.gone.contains(&id));
        let is_answer = matches!(heard, Heard::Report(_) | Heard::OtherCell);
        if !is_lost || !is_answer {
            return;
        }
        if is_silent {
            let what = "health of a machine that did not register";
            *inner.counts.entry(what).or_default() += 1;
            return;
        }
        let controller = inner.machines.entry(ip.to_owned()).or_default();
        let answers = controller.fooled.entry(id).or_default();
        *answers += 1;
        if *answers == ON_THEIR_WAY + 1 {
            let why = format!(
                "health: {ip} heard {answers} answers at the address of {:x}, whose disk is lost, and does not say that it is silent",
                id.0
            );
            inner.reds.push(why);
        }
    }

    /// The control journal showed `records` from `from`.
    ///
    /// # Errors
    ///
    /// It showed other ones before, it replaced a machine that still has
    /// its disk, or it names a new machine that does not run what the one before
    /// it had ([`seats::inherited`]).
    pub fn control(&self, from: Seq, records: &[Value]) -> Result<(), String> {
        let reigns = self.reigns();
        reigns.control(from, records)?;
        let Some(cell) = reigns.cell() else {
            return Ok(());
        };
        let inner = self.lock();
        let ids = inner
            .machines
            .iter()
            .filter_map(|(ip, one)| one.id.map(|id| (ip, id, &one.ran)));
        for (ip, id, ran) in ids {
            let Some(known) = cell.machines().get(&id) else {
                continue;
            };
            if !known.in_service {
                return Err(format!(
                    "service: {ip} is {:x}, and the cell replaced it",
                    id.0
                ));
            }
            if let Some(task) = seats::inherited(&cell, id, ip).difference(ran).next() {
                return Err(format!(
                    "seats: {ip} is in the cell with no seat: it never ran {}",
                    task.name()
                ));
            }
        }
        Ok(())
    }

    /// Whether each machine runs under an id that is in service in `cell`.
    #[must_use]
    pub fn all_registered(&self, cell: &Cell) -> bool {
        let inner = self.lock();
        let is_in = |id| cell.machines().get(&id).is_some_and(|one| one.in_service);
        let mut machines = inner.machines.values();
        machines.all(|one| one.id.is_some_and(is_in))
    }

    /// The ids that the machines had on the disks that they lost, also the one
    /// of a machine that did not start again since.
    ///
    /// # Panics
    ///
    /// When a machine has no ip: moonpool gives each one.
    #[must_use]
    pub fn all_gone(&self, ctx: &SimContext) -> BTreeSet<MachineId> {
        let faults = ctx.faults();
        let inner = self.lock();
        let gone = inner.machines.iter().flat_map(|(ip, one)| {
            let ip = ip.parse().expect("moonpool gives each process an ip");
            let now = one.id.filter(|_| faults.wipes(ip) > one.wipes);
            one.gone.iter().copied().chain(now)
        });
        gone.collect()
    }

    /// The ids that the machine at `ip` had on the disks that it lost.
    #[must_use]
    pub fn gone(&self, ip: &str) -> Vec<MachineId> {
        let inner = self.lock();
        inner
            .machines
            .get(ip)
            .map_or_default(|one| one.gone.clone())
    }

    /// The machine of `ctx` stopped.
    pub fn stops(&self, ip: &str) {
        let mut inner = self.lock();
        inner.up.remove(ip);
        if let Some(machine) = inner.machines.get_mut(ip) {
            machine.running.clear();
        }
    }

    /// The machine of `ctx` lost its disk: every task that ran from it is
    /// lost.
    pub fn lose_all(&self, ctx: &SimContext) {
        let stores = {
            let mut inner = self.lock();
            let machine = inner.machines.entry(ctx.my_ip().to_owned()).or_default();
            std::mem::take(&mut machine.stores)
        };
        if !stores.is_empty() {
            self.count("machine lost its disk");
        }
        for task in stores {
            self.lose_with_disk(task, ctx.my_ip(), ctx);
        }
    }

    /// Whether the disk that the machine at `ip` has now holds a store of `task`.
    #[must_use]
    pub fn has_store(&self, task: Task, ip: &str) -> bool {
        let inner = self.lock();
        let machine = inner.machines.get(ip);
        machine.is_some_and(|one| one.stores.contains(&task))
    }

    /// The store of `task` is lost with the whole disk of the machine at `ip`.
    pub fn lose_with_disk(&self, task: Task, ip: &str, ctx: &SimContext) {
        self.lock().disks.insert(task);
        self.lose(task, ip, ctx);
    }

    /// The store of `task` on the machine at `ip` is lost.
    ///
    /// # Panics
    ///
    /// When `task` keeps nothing on disk.
    pub fn lose(&self, task: Task, ip: &str, ctx: &SimContext) {
        if !self.takes(task, ip) {
            return;
        }
        self.note(ctx, format_args!("{ip} lost {}", task.name()));
        let recorder = self.recorder(task, ctx);
        match task.role {
            Role::Node(_) => recorder.wiped(),
            Role::Matchmaker(_) => recorder.matchmaker_lost(),
            // It holds no promise and no vote: no judge of a journal counts it.
            Role::Replica(_) => {}
            role => panic!("a {} keeps nothing to lose", role.name()),
        }
    }

    /// The store of `task` on the machine at `ip` is lost now. `false` when it was lost
    /// before.
    fn takes(&self, task: Task, ip: &str) -> bool {
        let is_replica = matches!(task.role, Role::Replica(_));
        let is_former = is_replica && !self.has_place(task, ip);
        let mut inner = self.lock();
        if is_replica {
            let copies = inner.replicas.entry(task).or_default();
            if is_former {
                copies.ends.remove(ip);
            }
            copies.lose(ip)
        } else {
            inner.lost.insert(task)
        }
    }

    /// The machine of `ctx` deletes its store of `task`: a replica whose place another
    /// machine has, or a node or a matchmaker that the cell took out.
    pub(crate) fn leaves_store(&self, task: Task, ctx: &SimContext) {
        self.note(ctx, format_args!("deletes the store of {}", task.name()));
        if matches!(task.role, Role::Node(_) | Role::Matchmaker(_)) {
            if self.reigns().books_voter(task) {
                self.red(format!(
                    "withdraw: the machine deletes the store of {}, and the cell did not take it out",
                    task.name()
                ));
            }
            let mut inner = self.lock();
            if let Some(machine) = inner.machines.get_mut(ctx.my_ip()) {
                machine.stores.remove(&task);
            }
            if !inner.deleted.insert(task) {
                // It stopped before its manifest named the delete.
                *inner.counts.entry(FORMER_NODE_AGAIN).or_default() += 1;
            }
            let former = match task.role {
                Role::Node(_) => FORMER_NODE,
                _ => FORMER_MATCHMAKER,
            };
            *inner.counts.entry(former).or_default() += 1;
        } else {
            self.deletes(task, ctx.my_ip());
        }
    }

    /// The journals of the nodes that the cell took out hear it, and of each matchmaker
    /// whose seat the cell gave to another machine: it must leave.
    pub(crate) fn hears_taken_out(&self, ctx: &SimContext) {
        for (journal, role) in self.reigns().taken_out() {
            match role {
                Role::Node(node) => {
                    let acceptor = AcceptorId(node_task(node).0.into());
                    let event = Event::TakenOut { acceptor };
                    self.journal(journal, ctx).record(now_ms(ctx), event);
                    self.count(TAKEN_OUT);
                }
                Role::Matchmaker(_) => self.count(MATCHMAKER_TAKEN_OUT),
                role => panic!("the cell takes out no {}", role.name()),
            }
        }
        for (journal, id) in self.reigns().matchmakers_left() {
            let matchmaker = MatchmakerRef(matchmaker_task(id).0.into());
            let event = Event::MatchmakerLeaves { matchmaker };
            self.journal(journal, ctx).record(now_ms(ctx), event);
        }
    }

    /// The matchmaker `task` of the machine of `ctx` ended on a release.
    pub(crate) fn released(&self, task: Task, ctx: &SimContext) {
        let Role::Matchmaker(id) = task.role else {
            panic!("only a matchmaker ends on a release");
        };
        let matchmaker = MatchmakerRef(matchmaker_task(id).0.into());
        let event = Event::MatchmakerReleased { matchmaker };
        self.journal(task.journal, ctx).record(now_ms(ctx), event);
    }

    /// The replica `task` on the machine at `ip` says to the former one that it holds
    /// every slot below `holds`. The rule: its store holds them.
    pub(crate) fn says_it_holds(&self, task: Task, ip: &str, holds: Slot) {
        let mut inner = self.lock();
        let copies = inner.replicas.entry(task).or_default();
        if holds > copies.holds.get(ip).copied().unwrap_or_default() {
            let why = format!(
                "former store: {} on {ip} says that it holds more than its store does",
                task.name()
            );
            inner.reds.push(why);
        }
    }

    /// The former replica `task` on the machine at `ip` heard that the new one holds
    /// every slot below `holds`.
    pub(crate) fn hears_it_holds(&self, task: Task, ip: &str, holds: Slot) {
        let mut inner = self.lock();
        let copies = inner.replicas.entry(task).or_default();
        let heard = copies.heard.entry(ip.to_owned()).or_default();
        *heard = holds.max(*heard);
    }

    /// The rule: a store stays until its machine hears that another one holds as much.
    fn deletes(&self, task: Task, ip: &str) {
        let mut inner = self.lock();
        if let Some(machine) = inner.machines.get_mut(ip) {
            machine.stores.remove(&task);
        }
        let copies = inner.replicas.entry(task).or_default();
        if copies.leave(ip) {
            let why = format!(
                "former store: {ip} deletes the store of {}, and heard of no other one that holds as much",
                task.name()
            );
            inner.reds.push(why);
        }
        *inner.counts.entry(FORMER_STORE).or_default() += 1;
    }

    /// The machine of `ctx` runs `task` now, until the caller drops the [`Run`].
    #[must_use]
    pub fn runs(&self, task: Task, ctx: &SimContext) -> Run {
        self.note(ctx, format_args!("runs {}", task.name()));
        let me = ctx.my_ip();
        let created = self.created(task.journal);
        let described = self.reigns().described(task.journal);
        let run = self.begin(task, me);
        let mut inner = self.lock();
        if let Some(journal) = created {
            // A machine that was away runs its old tasks until it reads that they
            // moved. `Record::left_over` asks that it stops them then.
            let booked = described
                .iter()
                .any(|(_, journal)| shape::was_on(journal, task.role, socket(me)));
            if booked && journal.booking().tenant == task.tenant {
                *inner.counts.entry("task of a created journal").or_default() += 1;
                let now = described.last().map(|(_, journal)| journal);
                if now.is_some_and(|now| !shape::is_on(now, task.role, socket(me))) {
                    *inner.counts.entry(MOVED).or_default() += 1;
                }
            } else {
                let why = format!("booked: {me} runs {}, which is not its task", task.name());
                inner.reds.push(why);
            }
            return run;
        }
        inner.machines.entry(me.to_owned()).or_default().cell = Some(task.tenant);
        let other = inner
            .machines
            .iter()
            .find(|(_, machine)| machine.cell.is_some_and(|cell| cell != task.tenant));
        let why = other.map(|(ip, _)| format!("one cell: {me} and {ip} hold two plans"));
        inner.reds.extend(why);
        run
    }

    /// A new run of `task` on the machine at `ip`.
    fn begin(&self, task: Task, ip: &str) -> Run {
        let mut inner = self.lock();
        inner.runs += 1;
        let number = inner.runs;
        let machine = inner.machines.entry(ip.to_owned()).or_default();
        machine.kept = true;
        machine.running.insert(task, number);
        machine.ran.insert(task);
        drop(inner);
        Run {
            record: self.clone(),
            ip: ip.to_owned(),
            task,
            number,
        }
    }

    /// Whether the machine of `ctx` has no seat for `task`, which an earlier
    /// machine at its address had.
    #[must_use]
    pub fn inherits(&self, task: Task, ctx: &SimContext) -> bool {
        let Some(cell) = self.reigns().cell() else {
            return false;
        };
        let inner = self.lock();
        let id = inner.machines.get(ctx.my_ip()).and_then(|one| one.id);
        id.is_some_and(|id| seats::inherited(&cell, id, ctx.my_ip()).contains(&task))
    }

    /// Each journal of `cell` that has one proxy leader on a machine that runs,
    /// and the index of this proxy leader.
    #[must_use]
    pub fn with_one_proxy_leader(&self, cell: &Cell) -> Vec<(JournalId, usize)> {
        let inner = self.lock();
        let runs = |on: MachineId, task: Task| {
            let ip = cell.machines()[&on].socket.ip().to_string();
            let machine = inner.machines.get(&ip);
            inner.up.contains(&ip) && machine.is_some_and(|one| one.running.contains_key(&task))
        };
        let only = |booking: &Booking| {
            let (tenant, journal) = (booking.tenant, booking.journal);
            let left = booking.tasks().filter_map(|(role, on)| match role {
                Role::ProxyLeader(index) => {
                    let task = Task {
                        tenant,
                        journal,
                        role,
                    };
                    runs(on, task).then_some(index)
                }
                _ => None,
            });
            // The machines that had one index are at one address.
            let left: BTreeSet<usize> = left.collect();
            let first = *left.first()?;
            (left.len() == 1).then_some((journal, first))
        };
        cell.bookings().filter_map(only).collect()
    }

    /// Whether the machine of `ctx` ran a task before on its disk.
    #[must_use]
    pub fn ran_before(&self, ctx: &SimContext) -> bool {
        let inner = self.lock();
        inner.machines.get(ctx.my_ip()).is_some_and(|one| one.kept)
    }

    /// Each task of `cell` that has no store, or is a replica, and that must run
    /// now and does not.
    #[must_use]
    pub fn stopped(&self, cell: &Cell) -> Vec<Task> {
        let inner = self.lock();
        let now = |at: SocketAddr, task: &Task| {
            let ip = at.ip().to_string();
            let machine = inner.machines.get(&ip).filter(|_| inner.can_run(&ip))?;
            Some((machine.id?, machine.running.contains_key(task)))
        };
        shape::stopped(cell, now).collect()
    }

    /// Each task of `cell` that keeps nothing on disk, or is a replica, and has its
    /// place on a machine that cannot run: the cell must give it to another one. A controller that a
    /// machine lost with its disk has another one in its place.
    #[must_use]
    pub fn homeless(&self, cell: &Cell) -> Vec<Task> {
        let inner = self.lock();
        let is_away = |on: MachineId| {
            let machine = &cell.machines()[&on];
            machine.in_service && !inner.can_run(&machine.socket.ip().to_string())
        };
        let all = cell.bookings().flat_map(|booking| {
            let tasks = booking.tasks();
            let tasks = tasks.filter(|(role, on)| shape::moves(*role) && is_away(*on));
            tasks.map(|(role, _)| task(booking, role))
        });
        all.collect()
    }

    /// The move that the balancer of the cell still owes, on the machines that can run:
    /// all of them answer for long, and no journal heals but the ones of `short`.
    #[must_use]
    pub fn uneven(&self, cell: &Cell, short: &BTreeSet<JournalId>) -> Option<String> {
        let inner = self.lock();
        let answers_since = Some(Duration::ZERO);
        let machines = cell.machines().iter().filter(|(_, one)| one.in_service);
        let machines = machines.filter(|(_, one)| inner.can_run(&one.socket.ip().to_string()));
        let machines = machines.map(|(id, _)| (*id, MachineLoad { answers_since }));
        let balancer = EvenHelpers::default();
        let whole = |booking: &Booking| !short.contains(&booking.journal);
        let snapshot = Snapshot::booked(balancer.steady, machines.collect(), cell, whole);
        let balance::Move::Task {
            journal,
            role,
            from,
            to,
        } = balancer.next(&snapshot)?
        else {
            return Some("uneven: a balancer of helpers moves a whole journal".to_owned());
        };
        let at = |on: MachineId| cell.machines()[&on].socket.ip();
        Some(format!(
            "uneven: the {} of journal {:x} must go from {} to {}",
            role.name(),
            journal.1.0,
            at(from),
            at(to)
        ))
    }

    /// Each journal of `cell` with too few nodes or matchmakers on machines that can run:
    /// the cell must give it new spares ([`seats::short`]).
    #[must_use]
    pub fn short(&self, cell: &Cell) -> Vec<String> {
        let inner = self.lock();
        seats::short(cell, |on| {
            let machine = &cell.machines()[&on];
            machine.in_service && inner.can_run(&machine.socket.ip().to_string())
        })
    }

    /// Each node or matchmaker of `cell` on a machine that can run, with its store,
    /// although another one has its seat. The journal must give it up, and the cell take it
    /// out. It can stay only when the other nodes, or the matchmakers, are fewer than the
    /// journal needs.
    #[must_use]
    pub fn overdue(&self, cell: &Cell) -> Vec<Task> {
        let away: BTreeSet<MachineId> = {
            let inner = self.lock();
            let machines = cell.machines().iter();
            let away = machines
                .filter(|(_, one)| !one.in_service || !inner.can_run(&one.socket.ip().to_string()));
            away.map(|(id, _)| *id).collect()
        };
        let away = &away;
        let all = cell.bookings().flat_map(|booking| {
            let may_go = self.keeps_nodes_without(booking, away)
                && self.keeps_matchmakers_without(booking, away);
            let nodes = booking
                .nodes
                .all()
                .filter(move |(id, _)| booking.nodes.left.contains(id));
            let nodes = nodes.map(|(id, on)| (Role::Node(id), on));
            let matchmakers = booking.matchmakers.all();
            let matchmakers =
                matchmakers.filter(move |(id, _)| booking.matchmakers.left.contains(id));
            let matchmakers = matchmakers.map(|(id, on)| (Role::Matchmaker(id), on));
            let left = nodes.chain(matchmakers);
            let left =
                left.filter(move |(role, on)| may_go && self.stays(booking, *role, *on, away));
            left.map(|(role, _)| task(booking, role))
        });
        all.collect()
    }

    /// Each task that keeps nothing on disk, or is a replica, that a machine runs, and
    /// that `cell` gives to another address.
    #[must_use]
    pub fn left_over(&self, cell: &Cell) -> Vec<Task> {
        let booked: BTreeSet<(Task, SocketAddr)> = (cell.bookings())
            .flat_map(|booking| {
                let tasks = booking.tasks();
                tasks.map(|(role, on)| (task(booking, role), cell.machines()[&on].socket))
            })
            .collect();
        let inner = self.lock();
        let up = inner
            .machines
            .iter()
            .filter(|(ip, _)| inner.up.contains(*ip));
        let runs = up.flat_map(|(ip, one)| one.running.keys().map(|task| (*task, socket(ip))));
        let left = runs
            .filter(|(task, _)| shape::moves(task.role))
            .filter(|one| !booked.contains(one));
        left.map(|(task, _)| task).collect()
    }

    /// Whether a journal of `plan` lost more of its first nodes, or of its first
    /// matchmakers, than its quorum system tolerates, with the disks of their
    /// machines. `cell init`
    /// sees only these: a machine that lost one store keeps its id.
    #[must_use]
    pub fn lost_quorum(&self, plan: &Plan) -> bool {
        let inner = self.lock();
        [plan.control(), plan.election()].iter().any(|booking| {
            let lost = |role: Role| {
                inner.disks.contains(&Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role,
                })
            };
            let nodes = booking.nodes.members.keys();
            let matchmakers = booking.matchmakers.members.keys();
            let nodes = nodes.map(|id| lost(Role::Node(*id)));
            let matchmakers = matchmakers.map(|id| lost(Role::Matchmaker(*id)));
            let more = |quorum: QuorumSystem, lost: Vec<bool>| {
                lost.iter().filter(|lost| **lost).count() > quorum.tolerated_failures(lost.len())
            };
            more(booking.shape.quorum, nodes.collect())
                || more(QuorumSystem::Majority, matchmakers.collect())
        })
    }

    /// The names of the nodes and the matchmakers whose store is lost.
    #[must_use]
    pub fn lost_tasks(&self) -> BTreeSet<String> {
        self.lock().lost.iter().map(Task::name).collect()
    }

    /// Whether the journal of `booking` can heal while the machines of `gone` are
    /// down: the other machines still have the stores of as many nodes and
    /// matchmakers as the journal has members. A lost store never comes back, and
    /// only a machine that lost its whole disk gets new seats. The pools of
    /// [`paros_journal::shard`] ask the same of the faults of the engine.
    #[must_use]
    pub fn heals_without(&self, booking: &Booking, gone: &BTreeSet<MachineId>) -> bool {
        self.keeps_nodes_without(booking, gone)
            && self.keeps_matchmakers_without(booking, gone)
            && self.keeps_replicas_without(booking, gone)
    }

    /// Whether the journal of `booking` keeps as many nodes as it has members on machines
    /// that are not in `gone`. A node that must leave does not count: it can retire at any
    /// time.
    fn keeps_nodes_without(&self, booking: &Booking, gone: &BTreeSet<MachineId>) -> bool {
        let nodes = booking.nodes.all();
        let nodes = nodes.filter(|(id, _)| !booking.nodes.left.contains(id));
        let nodes = nodes.filter(|(id, on)| self.stays(booking, Role::Node(*id), *on, gone));
        nodes.count() >= booking.nodes.members.len()
    }

    /// Whether a majority of the replicas of the journal of `booking` keep their
    /// stores on machines that are not in `gone`: a journal of `2f + 1`
    /// replicas lives through the loss of `f`.
    #[must_use]
    pub fn keeps_replicas_without(&self, booking: &Booking, gone: &BTreeSet<MachineId>) -> bool {
        let all = booking.shape.index_seats();
        let all = all.filter(|seat| seat.role == IndexRole::Replica).count();
        self.replicas_without(booking, gone) > all / 2
    }

    /// How many replicas of the journal of `booking` keep their stores on machines that
    /// are not in `gone`.
    pub(crate) fn replicas_without(&self, booking: &Booking, gone: &BTreeSet<MachineId>) -> usize {
        let left = shape::now(booking).filter(|(role, on)| {
            matches!(role, Role::Replica(_)) && self.stays(booking, *role, *on, gone)
        });
        left.count()
    }

    /// The tasks of `booking` whose store is on `on` and can be lost: the
    /// journal then still heals without the machines of `gone`.
    pub(crate) fn can_lose(
        &self,
        booking: &Booking,
        on: MachineId,
        gone: &BTreeSet<MachineId>,
    ) -> Vec<Task> {
        let left = |all: Vec<(Role, MachineId)>, needs: usize| {
            let stays = |(role, at): &(Role, MachineId)| self.stays(booking, *role, *at, gone);
            let left: Vec<_> = all.into_iter().filter(stays).collect();
            // A node that must leave can retire at any time.
            let goes = |role| matches!(role, Role::Node(_)) && booking.was_left(role);
            let kept = left.iter().filter(|(role, _)| !goes(*role));
            if kept.count() > needs {
                left
            } else {
                Vec::new()
            }
        };
        let nodes = booking.nodes.all().map(|(id, at)| (Role::Node(id), at));
        let nodes = left(nodes.collect(), booking.nodes.members.len());
        let matchmakers = booking.matchmakers.all();
        let matchmakers = matchmakers.map(|(id, at)| (Role::Matchmaker(id), at));
        let matchmakers = left(matchmakers.collect(), booking.matchmakers.members.len());
        let replicas = shape::now(booking);
        let replicas = replicas.filter(|(role, _)| matches!(role, Role::Replica(_)));
        let replicas: Vec<_> = replicas.collect();
        let most = replicas.len() / 2 + 1;
        let replicas = left(replicas, most);
        let here = nodes.into_iter().chain(matchmakers).chain(replicas);
        here.filter(|(_, at)| *at == on)
            .map(|(role, _)| task(booking, role))
            .collect()
    }

    /// Whether as many matchmakers of the journal of `booking` as its set has
    /// members keep their stores on machines that are not in `gone`.
    #[must_use]
    pub fn keeps_matchmakers_without(&self, booking: &Booking, gone: &BTreeSet<MachineId>) -> bool {
        let all = booking.matchmakers.all();
        let left = all.filter(|(id, on)| self.stays(booking, Role::Matchmaker(*id), *on, gone));
        left.count() >= booking.matchmakers.members.len()
    }

    /// Whether the task `role` of `booking` on the machine `on` keeps its store
    /// and is not on a machine of `gone`. The store of a replica is the one that holds
    /// all that it reported, as `paros_journal::shard` counts it: after a move, it is
    /// on the machine before `on` until the new one caught up.
    fn stays(
        &self,
        booking: &Booking,
        role: Role,
        on: MachineId,
        gone: &BTreeSet<MachineId>,
    ) -> bool {
        let task = task(booking, role);
        let inner = self.lock();
        if !matches!(role, Role::Replica(_)) {
            return !gone.contains(&on) && !inner.lost.contains(&task);
        }
        let copies = inner.replicas.get(&task);
        let gone: BTreeSet<_> = gone.iter().filter_map(|id| inner.home_of(*id)).collect();
        let stays =
            |at: Option<&str>| !inner.is_lost(&task, at) && at.is_none_or(|ip| !gone.contains(ip));
        match copies {
            Some(copies) if copies.behind => false,
            Some(copies) if !copies.whole.is_empty() => {
                copies.whole.iter().any(|ip| stays(Some(ip)))
            }
            _ => stays(inner.home_of(on)),
        }
    }

    /// The store of the replica `task` on the machine at `ip` holds every slot below
    /// `watermark`.
    pub(crate) fn reports(&self, task: Task, watermark: Slot, ip: &str) {
        let mut inner = self.lock();
        if (inner.replicas.entry(task).or_default()).report(ip, watermark) {
            let count = "lost replica holds again what it reported";
            *inner.counts.entry(count).or_default() += 1;
        }
    }

    /// Each replica of `cell` that lost its store or moved, is booked on a machine that
    /// has the id of the booking, and does not hold there what it reported. A
    /// machine that is held down holds nothing again before it is back, and one
    /// that is gone for good never does.
    pub(crate) fn behind(&self, cell: &Cell) -> Vec<Task> {
        let inner = self.lock();
        let at = |on: MachineId| {
            let mut machines = inner.machines.iter();
            let home = machines.find(|(ip, one)| one.id == Some(on) && inner.can_run(ip));
            home.map(|(ip, _)| ip)
        };
        let all = cell.bookings().flat_map(|booking| {
            let tasks = booking.tasks();
            tasks.filter_map(|(role, on)| Some((task(booking, role), at(on)?)))
        });
        let is_behind = |(task, ip): &(Task, &String)| {
            let copies = inner.replicas.get(task);
            copies.is_some_and(|copies| !copies.is_whole(ip))
        };
        all.filter(is_behind).map(|(task, _)| task).collect()
    }

    /// Whether the store of the task `role` of `booking`, on the machine `on`, is lost.
    #[must_use]
    pub fn is_lost(&self, booking: &Booking, role: Role, on: MachineId) -> bool {
        let inner = self.lock();
        inner.is_lost(&task(booking, role), inner.home_of(on))
    }

    /// The store of `task` is on the disk of the machine of `ctx`, and the
    /// task runs from it. A replica that lost its store runs again from an
    /// `empty` one.
    pub fn runs_from_store(&self, task: Task, empty: bool, ctx: &SimContext) {
        self.runs_at(task, empty, ctx.my_ip());
    }

    fn runs_at(&self, task: Task, empty: bool, ip: &str) {
        let mut inner = self.lock();
        let machine = inner.machines.entry(ip.to_owned()).or_default();
        machine.stores.insert(task);
        if let Some(copies) = inner.replicas.get_mut(&task) {
            copies.heard.remove(ip);
        }
        if empty && matches!(task.role, Role::Replica(_)) {
            let copies = inner.replicas.entry(task).or_default();
            copies.left.remove(ip);
            let is_known = copies.reported.is_none() || !copies.is_whole(ip);
            if copies.lost.remove(ip) {
                *inner.counts.entry("lost replica starts empty").or_default() += 1;
            } else if !is_known {
                let why = format!("format: the store of {} is new again", task.name());
                inner.reds.push(why);
            }
        }
        if inner.is_lost(&task, Some(ip)) {
            let why = format!("lost task: {} runs again after it was lost", task.name());
            inner.reds.push(why);
        }
    }

    /// The machine of `ctx` finds no store of `task`, which its manifest
    /// calls formatted. Only a store that is lost can be gone, or the one of a replica
    /// that moved, when the machine stopped between the delete and its manifest.
    pub fn finds_no_store(&self, task: Task, ctx: &SimContext) {
        let ip = ctx.my_ip();
        let mut inner = self.lock();
        let left = inner.replicas.get(&task);
        if left.is_some_and(|copies| copies.left.contains(ip)) {
            let what = "machine deleted a former store again";
            *inner.counts.entry(what).or_default() += 1;
        } else if inner.is_lost(&task, Some(ip)) {
            let what = match task.role {
                Role::Node(_) => "lost node found no store",
                Role::Replica(_) => "lost replica found no store",
                _ => "lost matchmaker found no store",
            };
            *inner.counts.entry(what).or_default() += 1;
        } else {
            let why = format!("format: the store of {} is gone", task.name());
            inner.reds.push(why);
        }
    }

    /// The matchmaker `task` begins to write `writes` to its store.
    pub fn writes(&self, task: Task, writes: &[MatchmakerWriteOp]) {
        let mut inner = self.lock();
        let store = inner.matchmakers.entry(task).or_default();
        let mut next = store.kept.clone();
        for write in writes {
            next.apply(write);
        }
        store.cut = Some(next);
    }

    /// The store of the matchmaker `task` answered: the writes are durable.
    pub fn wrote(&self, task: Task) {
        let mut inner = self.lock();
        let store = inner.matchmakers.entry(task).or_default();
        if let Some(next) = store.cut.take() {
            store.kept = next;
        }
    }

    /// The matchmaker `task` read `found` from its store.
    pub fn read(&self, task: Task, found: MemRegistry) {
        let mut inner = self.lock();
        let store = inner.matchmakers.entry(task).or_default();
        let kept = found == store.kept || store.cut.as_ref() == Some(&found);
        let new = found == MemRegistry::formatted();
        *store = Written {
            kept: found,
            cut: None,
        };
        if !kept {
            let what = if new { "is new again" } else { "lost a write" };
            let why = format!("format: the store of {} {what}", task.name());
            inner.reds.push(why);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::reigns::encoded;
    use paros_consensus::matchmaker::MatchmakerHardState;
    use paros_consensus::membership::MatchmakerId;
    use paros_consensus::{Ballot, NodeId};
    use paros_control::cell::{
        CellId, CellIds, Command, IndexRole, IndexSeat, MachineId, Move, Plan, UniverseId,
        WriteLimits,
    };

    use super::*;

    const TASK: Task = Task {
        tenant: TenantId(1),
        journal: JournalId(2),
        role: Role::Matchmaker(MatchmakerId(3)),
    };

    const REPLICA: Task = Task {
        role: Role::Replica(1),
        ..TASK
    };

    /// The ids of the cell of [`five_machines`].
    const IDS: CellIds = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: TenantId(1),
        control: JournalId(2),
        election: JournalId(3),
    };

    /// A cell of the machines 1 to 5, at 10.0.0.1 to 10.0.0.5.
    fn five_machines() -> Plan {
        let machine = |n: u8| {
            (
                MachineId(u64::from(n)),
                SocketAddr::from(([10, 0, 0, n], 4500)),
            )
        };
        Plan::new(IDS, (1..=5).map(machine), WriteLimits::DEFAULT).expect("a plan")
    }

    /// The control record `seq` moves the replica [`REPLICA`] of `journal` from the
    /// machine `gone` to the machine `to`.
    fn move_replica(record: &Record, journal: JournalId, seq: u64, (gone, to): (u64, u64)) {
        let seat = IndexSeat {
            role: IndexRole::Replica,
            index: 1,
        };
        let moves = Command::Replace {
            moves: vec![Move {
                tenant: IDS.tenant,
                journal,
                from: MachineId(gone),
                places: BTreeMap::from([(seat, MachineId(to))]),
                node: None,
                matchmaker: None,
                controller: None,
            }],
        };
        let moves = [Value::from(encoded(&moves))];
        assert_eq!(record.reigns().control(Seq(seq), &moves), Ok(()));
    }

    /// The machines 1 to 5 that have the place of `task`, and the others.
    fn with_and_without(record: &Record, task: Task) -> (Vec<u64>, Vec<u64>) {
        (1..=5).partition(|n| record.has_place(task, &format!("10.0.0.{n}")))
    }

    /// The reds of `record` so far.
    fn reds_of(record: &Record) -> Vec<String> {
        record.lock().reds.clone()
    }

    #[test]
    fn a_lost_replica_is_a_copy_again_once_it_holds_what_it_reported() {
        let record = Record::default();
        let behind = || record.lock().replicas[&REPLICA].behind;
        record.runs_at(REPLICA, true, "m");
        record.reports(REPLICA, Slot(5), "m");
        assert!(record.takes(REPLICA, "m"));
        assert!(!record.takes(REPLICA, "m"));
        assert!(behind());
        record.runs_at(REPLICA, true, "m");
        record.reports(REPLICA, Slot(4), "m");
        assert!(behind());
        // It starts again before it holds a slot.
        record.runs_at(REPLICA, true, "m");
        record.reports(REPLICA, Slot(5), "m");
        assert!(!behind());
        assert_eq!(reds_of(&record), Vec::<String>::new());
    }

    /// A replica of each journal of the cell itself moves: only the new machine has the
    /// place then.
    #[test]
    fn the_new_machine_has_the_place_of_a_replica_of_the_cell() {
        for journal in [IDS.control, IDS.election] {
            let record = Record::default();
            record.reigns().formed(&five_machines());
            let task = Task { journal, ..REPLICA };
            let (with, without) = with_and_without(&record, task);
            assert_eq!(with.len(), 1);
            move_replica(&record, journal, 0, (with[0], without[0]));
            assert_eq!(with_and_without(&record, task).0, [without[0]]);
        }
    }

    /// A replica of the control journal moves to a machine that learns a part of the log,
    /// and comes back to the first one, which learns nothing more.
    #[test]
    fn the_store_in_force_tells_what_a_replica_learned() {
        let journal = IDS.control;
        let record = Record::default();
        record.reigns().formed(&five_machines());
        let task = Task { journal, ..REPLICA };
        let ip = |n: u64| format!("10.0.0.{n}");
        let (with, without) = with_and_without(&record, task);
        let (first, second) = (with[0], without[0]);
        assert_eq!(record.learned(journal, task.role), 0);
        record.learns(task, &ip(first), 111);
        assert_eq!(record.learned(journal, task.role), 111);

        move_replica(&record, journal, 0, (first, second));
        assert_eq!(record.learned(journal, task.role), 0);
        record.learns(task, &ip(second), 5);
        // The former one hears nothing of it, and what it holds counts for nobody.
        record.learns(task, &ip(first), 112);
        assert_eq!(record.learned(journal, task.role), 5);

        move_replica(&record, journal, 1, (second, first));
        assert_eq!(record.learned(journal, task.role), 112);
        // The harness holds the machine down, and then its disk is new.
        assert!(record.takes(task, &ip(first)));
        assert_eq!(record.learned(journal, task.role), 112);
        record.learns(task, &ip(first), 0);
        assert_eq!(record.learned(journal, task.role), 0);

        // The second machine lost its store while the first one had the place.
        assert!(record.takes(task, &ip(second)));
        move_replica(&record, journal, 2, (first, second));
        assert_eq!(record.learned(journal, task.role), 0);
    }

    #[test]
    fn a_replica_that_a_machine_empties_with_no_fault_is_red() {
        let record = Record::default();
        record.runs_at(REPLICA, true, "m");
        record.reports(REPLICA, Slot(5), "m");
        record.runs_at(REPLICA, true, "m");
        assert_eq!(reds_of(&record).len(), 1, "{:?}", reds_of(&record));
        assert!(reds_of(&record)[0].contains("is new again"));
    }

    /// The replica moves from the machine `m` to the machine `n`.
    #[test]
    fn a_store_that_goes_before_the_new_one_holds_as_much_is_red() {
        let moved = |holds: u64| {
            let record = Record::default();
            record.runs_at(REPLICA, true, "m");
            record.reports(REPLICA, Slot(5), "m");
            record.runs_at(REPLICA, true, "n");
            record.reports(REPLICA, Slot(holds), "n");
            record.hears_it_holds(REPLICA, "m", Slot(holds));
            record.deletes(REPLICA, "m");
            // The place comes back: the store there is new.
            record.runs_at(REPLICA, true, "m");
            reds_of(&record)
        };
        assert_eq!(moved(5), Vec::<String>::new());
        assert!(moved(4)[0].starts_with("former store: m deletes"));
    }

    /// The machine `m` did not read yet that `n` has the place, and reports again.
    #[test]
    fn a_store_can_go_when_two_hold_as_much() {
        let record = Record::default();
        record.runs_at(REPLICA, true, "m");
        record.runs_at(REPLICA, true, "n");
        for ip in ["m", "n", "m"] {
            record.reports(REPLICA, Slot(5), ip);
        }
        record.hears_it_holds(REPLICA, "m", Slot(5));
        record.deletes(REPLICA, "m");
        assert_eq!(reds_of(&record), Vec::<String>::new());
        assert!(record.takes(REPLICA, "n"));
        assert!(record.lock().replicas[&REPLICA].behind);
    }

    /// The new store holds more, and is lost before the old one goes. The old one can
    /// go when it heard of the new one before, since it started.
    #[test]
    fn a_store_that_goes_with_no_word_of_the_new_one_is_red() {
        let goes = |hears: bool, starts_again: bool| {
            let record = Record::default();
            record.runs_at(REPLICA, true, "m");
            record.reports(REPLICA, Slot(5), "m");
            record.reports(REPLICA, Slot(6), "n");
            if hears {
                record.hears_it_holds(REPLICA, "m", Slot(6));
            }
            if starts_again {
                record.runs_at(REPLICA, false, "m");
            }
            assert!(record.takes(REPLICA, "n"));
            record.deletes(REPLICA, "m");
            reds_of(&record).len()
        };
        assert_eq!(goes(true, false), 0);
        assert_eq!(goes(false, false), 1);
        assert_eq!(goes(true, true), 1);
    }

    #[test]
    fn a_replica_that_says_more_than_it_holds_is_red() {
        let record = Record::default();
        record.reports(REPLICA, Slot(5), "n");
        record.says_it_holds(REPLICA, "n", Slot(5));
        assert_eq!(reds_of(&record), Vec::<String>::new());
        record.says_it_holds(REPLICA, "n", Slot(6));
        assert_eq!(reds_of(&record).len(), 1);
    }

    #[test]
    fn the_end_of_an_old_run_does_not_end_the_new_one() {
        let record = Record::default();
        let runs = || record.lock().machines["m"].running.contains_key(&TASK);
        let old = record.begin(TASK, "m");
        let new = record.begin(TASK, "m");
        drop(old);
        assert!(runs(), "the new run goes on");
        drop(new);
        assert!(!runs(), "no run is left");
    }

    #[test]
    fn a_machine_held_down_runs_nothing_and_must_run_again_after() {
        let machines = (1..=5).map(|n| (MachineId(n), socket(&format!("10.0.1.{n}"))));
        let ids = CellIds {
            universe: UniverseId(0x0A11),
            cell: CellId(0xCE),
            tenant: TenantId(7),
            control: JournalId(1),
            election: JournalId(2),
        };
        let plan = Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan");
        let cell = Cell::formed(&plan);
        let ids = [MachineId(1), MachineId(9)];
        let waits = has_one_in_service(&cell, &ids);
        assert!(
            waits,
            "its disk was wiped twice, and the id between is unknown"
        );
        assert!(!has_one_in_service(&cell, &ids[1..]));
        let record = Record::default();
        let mut inner = record.lock();
        inner.machines.entry("10.0.1.1".to_owned()).or_default().id = Some(MachineId(1));
        drop(inner);
        // The record knows no other machine, so it judges this one alone.
        let red = || !record.stopped(&cell).is_empty();
        assert!(red(), "it runs none of its tasks");
        record.hold("10.0.1.1");
        assert!(!red(), "it is down");
        record.give_back("10.0.1.1");
        assert!(red(), "it is back, and runs none yet");

        // The same for a replica that lost its store.
        let mut stores = cell.bookings().flat_map(|booking| {
            let tasks = shape::now(booking).map(|(role, on)| (task(booking, role), on));
            tasks.collect::<Vec<_>>()
        });
        let replica = stores.find(|(task, _)| matches!(task.role, Role::Replica(_)));
        let (replica, on) = replica.expect("a journal of the cell has replicas");
        let ip = format!("10.0.1.{}", on.0);
        let mut inner = record.lock();
        inner.machines.entry(ip.clone()).or_default().id = Some(on);
        inner.replicas.entry(replica).or_default().behind = true;
        drop(inner);
        let behind = || record.behind(&cell).contains(&replica);
        assert!(behind(), "it holds nothing again");
        record.hold(&ip);
        assert!(!behind(), "its machine is down");
        record.give_back(&ip);
        assert!(behind(), "its machine is back");
        record.leaves(&ip);
        assert!(!behind(), "its machine is gone for good");
    }

    #[test]
    fn an_act_ends_the_time_of_the_act_before() {
        let at = Duration::from_secs;
        let record = Record::default();
        record.waits_ended(at(1));
        assert_eq!(record.longest(), Longest::default(), "nothing stopped");
        record.acts("first", at(2));
        record.acts("second", at(5));
        record.waits_ended(at(12));
        record.waits_ended(at(30));
        let mut times = Longest::default();
        times.keep("first", at(3), current_sim_seed());
        times.keep("second", at(7), current_sim_seed());
        assert_eq!(record.longest(), times);
    }

    fn floor(round: u64) -> [MatchmakerWriteOp; 1] {
        let watermark = Ballot {
            round,
            node: NodeId(1),
            ..Ballot::zero()
        };
        [MatchmakerWriteOp::SetGcWatermark { watermark }]
    }

    /// The store after the writes of `floors`.
    fn store(floors: &[u64]) -> MemRegistry {
        let mut store = MemRegistry::formatted();
        for round in floors {
            store.apply(&floor(*round)[0]);
        }
        store
    }

    /// The reds of a matchmaker that wrote the floors 1 and 2, got the answer
    /// of the first write only, and then read each of `reads`.
    fn reds(reads: &[MemRegistry]) -> usize {
        let record = Record::default();
        record.read(TASK, store(&[]));
        record.writes(TASK, &floor(1));
        record.wrote(TASK);
        record.writes(TASK, &floor(2));
        for found in reads {
            record.read(TASK, found.clone());
        }
        record.lock().reds.len()
    }

    #[test]
    fn a_matchmaker_reads_back_what_it_wrote() {
        // The write that the stop cut is there, or not.
        assert_eq!(reds(&[store(&[1])]), 0);
        assert_eq!(reds(&[store(&[1, 2])]), 0);
        // What one start read, the next one reads too.
        assert_eq!(reds(&[store(&[1, 2]), store(&[1])]), 1);
        assert_eq!(reds(&[store(&[1]), store(&[1, 2])]), 1);
        // A lost write, and a store that is new again.
        assert_eq!(reds(&[store(&[2])]), 0, "floor 2 covers floor 1");
        assert_eq!(reds(&[store(&[])]), 1);
        assert_eq!(reds(&[store(&[1, 3])]), 1);
    }

    /// A matchmaker that drops the plan of a set that was not chosen has the
    /// store of the format again. That is what it wrote.
    #[test]
    fn a_store_can_be_as_new_by_its_own_writes() {
        let record = Record::default();
        let dropped = MatchmakerWriteOp::SetScalars(MatchmakerHardState::formatted());
        record.writes(TASK, &[dropped]);
        record.wrote(TASK);
        record.read(TASK, store(&[]));
        assert_eq!(record.lock().reds.len(), 0);
    }
}
