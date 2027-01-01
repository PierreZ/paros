//! The numbers of a machine: what each one is, and the small types that record
//! them.
//!
//! The machine records into [`Watch::metrics`](crate::Watch::metrics), and
//! does not know where the numbers go. No label names a tenant, a journal, a
//! machine or an id: a client creates tenants and journals, and must not create
//! series. `parosctl <thing> status` has the names.
//!
//! The stores and the networks of the tasks are in [`paros_journal::measured`].

use std::convert::Infallible;
use std::future::pending;
use std::time::Duration;

use moonpool_core::{LocalProviders, LocalTimeProvider, SystemProvider, SystemSample};
use moonpool_rpc::{IncomingRequest, ReplyHandle, RpcMethod};
use paros_control::cell::{Cell, Health, Owner, View};
use paros_journal::ports::Clock;
use paros_journal::{measured, numbers};
use paros_journal_moonpool::Traffic;
use paros_metrics::{Counter, Definition, Gauge, Held, Metrics, Unit, UpDown};
use paros_protocol::{
    BeatReply, CatalogRequest, CellControllerRequest, CreateReply, FormReply, FormationRequest,
    HealthReply, IdentifyReply, ListReply, MachinesReply, MapReply, OpenReply, PlanReply,
    RegisterReply, ReportReply, Status, WhereReply,
};

use crate::events::Ended;
use crate::load::Window;

/// `paros.cell.calls`
///
/// An outcome says who must act. `ok`: nobody. `refused`: the caller asked for
/// what cannot be. `again`: nobody yet, the machine could not serve the call now and
/// the caller asks again. `dropped`: the machine gave no answer.
pub static CALLS: Counter<2> = Counter::new(
    "paros.cell.calls",
    "Calls of the cell that this machine ended: ok, refused (the caller is wrong), again (not now) or dropped (no answer).",
    Unit::Count,
    &["call", "outcome"],
);

/// `paros.cell.call.time`
pub static CALL_TIME: Counter<1> = Counter::new(
    "paros.cell.call.time",
    "Time of the calls of the cell on this machine, from the request to the answer. An `open` can wait on purpose for a newer description.",
    Unit::Nanoseconds,
    &["call"],
);

/// `paros.cell.calls.active`
pub static CALLS_ACTIVE: UpDown = UpDown::new(
    "paros.cell.calls.active",
    "Calls of the cell that wait for their answer on this machine.",
    Unit::Count,
    &[],
);

/// `paros.cell.controller`
pub static CONTROLLER: UpDown = UpDown::new(
    "paros.cell.controller",
    "1 on the machine that is the controller of the cell, 0 on every other one. For some seconds two can say 1: an old one that is cut off does not know the new one.",
    Unit::Count,
    &[],
);

/// `paros.cell.machines`
pub static MACHINES: Gauge<1> = Gauge::new(
    "paros.cell.machines",
    "Machines in service as the controller sees them. Every other machine says 0.",
    Unit::Count,
    &["health"],
);

/// `paros.cell.tenants`
pub static TENANTS: Gauge = Gauge::new(
    "paros.cell.tenants",
    "Tenants of the cell without the one of Paros, in the copy of the control journal of this machine.",
    Unit::Count,
    &[],
);

/// `paros.cell.journals`
pub static JOURNALS: Gauge = Gauge::new(
    "paros.cell.journals",
    "Journals of these tenants, in the copy of the control journal of this machine. The control and election journals are not in it.",
    Unit::Count,
    &[],
);

/// `paros.cell.position`
pub static POSITION: Gauge = Gauge::new(
    "paros.cell.position",
    "The position up to which this machine read the control journal. A machine far below the others is behind.",
    Unit::Count,
    &[],
);

/// `paros.tasks`
pub static TASKS: UpDown<1> = UpDown::new(
    "paros.tasks",
    "Tasks that this machine runs. A node that only answers that its store is lost does not count.",
    Unit::Count,
    &["role"],
);

/// `paros.tasks.ended`
pub static TASKS_ENDED: Counter<2> = Counter::new(
    "paros.tasks.ended",
    "Tasks that ended while their machine went on: retired (its journal replaced it), moved (the cell gave it a new place), or its store is lost or damaged.",
    Unit::Count,
    &["role", "reason"],
);

/// `paros.machine.beats`
pub static BEATS: Counter = Counter::new(
    "paros.machine.beats",
    "Turns of the main loop of the machine, at least one for each check of its manifest. When it stands still, the machine follows its cell no more, and its tasks can still go on.",
    Unit::Count,
    &[],
);

/// `paros.machine.started`. The program sets it, because only it knows the date.
pub static STARTED: Gauge = Gauge::new(
    "paros.machine.started",
    "When this process started.",
    Unit::Nanoseconds,
    &[],
);

/// `paros.disk.size`
pub static DISK_SIZE: Gauge = Gauge::new(
    "paros.disk.size",
    "Size of the filesystem of the data directory.",
    Unit::Bytes,
    &[],
);

/// `paros.disk.free`
pub static DISK_FREE: Gauge = Gauge::new(
    "paros.disk.free",
    "Bytes that a write can still use on the filesystem of the data directory.",
    Unit::Bytes,
    &[],
);

/// `paros.disk.busy.time`
pub static DISK_BUSY: Counter = Counter::new(
    "paros.disk.busy.time",
    "Time that the disk had at least one request. A flash disk is near 100 % long before its limit.",
    Unit::Nanoseconds,
    &[],
);

/// `paros.disk.active`
pub static DISK_ACTIVE: Gauge = Gauge::new(
    "paros.disk.active",
    "Requests that the disk works on now.",
    Unit::Count,
    &[],
);

/// `paros.network.traffic`
pub static NETWORK_TRAFFIC: Counter<1> = Counter::new(
    "paros.network.traffic",
    "Bytes of the packets that the journals sent and got on this machine, also from one of its tasks to another.",
    Unit::Bytes,
    &["direction"],
);

/// `paros.process.memory`
pub static PROCESS_MEMORY: Gauge = Gauge::new(
    "paros.process.memory",
    "Memory of this process that is in RAM.",
    Unit::Bytes,
    &[],
);

/// `paros.machine.memory.size`
pub static MACHINE_MEMORY: Gauge = Gauge::new(
    "paros.machine.memory.size",
    "RAM of the host, also in a container with a limit of its own.",
    Unit::Bytes,
    &[],
);

/// `paros.machine.memory.available`
pub static MACHINE_MEMORY_AVAILABLE: Gauge = Gauge::new(
    "paros.machine.memory.available",
    "RAM that the programs of the host can still take.",
    Unit::Bytes,
    &[],
);

/// `paros.process.cpu.time`
pub static PROCESS_CPU: Counter = Counter::new(
    "paros.process.cpu.time",
    "CPU time of this process.",
    Unit::Nanoseconds,
    &[],
);

/// `paros.run_loop.busy.time`
pub static RUN_LOOP_BUSY: Counter = Counter::new(
    "paros.run_loop.busy.time",
    "CPU time of the one thread that does the work of the machine. Near one second for each second, the machine is at its limit.",
    Unit::Nanoseconds,
    &[],
);

/// `paros.machine.cpu.time`
pub static MACHINE_CPU: Counter = Counter::new(
    "paros.machine.cpu.time",
    "CPU time of all the programs of the host, on all its cores.",
    Unit::Nanoseconds,
    &[],
);

/// `paros.machine.cpu.capacity.time`
pub static MACHINE_CPU_CAPACITY: Counter = Counter::new(
    "paros.machine.cpu.capacity.time",
    "CPU time that the cores of the host could give.",
    Unit::Nanoseconds,
    &[],
);

/// Every number of a machine, with those of its journals.
pub fn definitions() -> impl Iterator<Item = &'static Definition> {
    let own = [
        CALLS.definition(),
        CALL_TIME.definition(),
        CALLS_ACTIVE.definition(),
        CONTROLLER.definition(),
        MACHINES.definition(),
        TENANTS.definition(),
        JOURNALS.definition(),
        POSITION.definition(),
        TASKS.definition(),
        TASKS_ENDED.definition(),
        BEATS.definition(),
        STARTED.definition(),
        DISK_SIZE.definition(),
        DISK_FREE.definition(),
        DISK_BUSY.definition(),
        DISK_ACTIVE.definition(),
        NETWORK_TRAFFIC.definition(),
        PROCESS_MEMORY.definition(),
        MACHINE_MEMORY.definition(),
        MACHINE_MEMORY_AVAILABLE.definition(),
        PROCESS_CPU.definition(),
        RUN_LOOP_BUSY.definition(),
        MACHINE_CPU.definition(),
        MACHINE_CPU_CAPACITY.definition(),
    ];
    own.into_iter()
        .chain(measured::DEFINITIONS)
        .chain(numbers::DEFINITIONS)
}

/// A write of a store that takes longer is a slow one. A healthy disk syncs in
/// some milliseconds, and a leader waits for the slowest acceptor that it needs.
pub(crate) const SLOW_WRITE: Duration = Duration::from_millis(100);

/// The exact clock, to measure with. The clock of the tasks can drift in a
/// simulation, and then it moves at each read.
#[derive(Clone, Debug)]
pub(crate) struct Exact<T>(pub(crate) T);

impl<T: LocalTimeProvider> Clock for Exact<T> {
    fn now(&self) -> Duration {
        self.0.now()
    }

    async fn sleep(&self, duration: Duration) {
        if self.0.sleep(duration).await.is_err() {
            pending::<()>().await;
        }
    }
}

const OK: &str = "ok";
const REFUSED: &str = "refused";
const AGAIN: &str = "again";
const DROPPED: &str = "dropped";

/// Who must act after an answer with `status`. See [`CALLS`].
fn outcome(status: Status) -> &'static str {
    match status {
        Status::Done => OK,
        Status::NotReady => AGAIN,
        Status::BadRequest
        | Status::NameTaken
        | Status::NotFound
        | Status::Moved
        | Status::Replaced
        | Status::UnknownTenant
        | Status::UnknownNamespace
        | Status::ReservedName
        | Status::OfParos
        | Status::OtherCell
        | Status::NotHere => REFUSED,
    }
}

/// An answer that says how its call ended.
pub(crate) trait Ends {
    fn ends(&self) -> Status;
}

macro_rules! ends_with_its_status {
    ($($reply:ty),* $(,)?) => {
        $(impl Ends for $reply {
            fn ends(&self) -> Status {
                self.status()
            }
        })*
    };
}

ends_with_its_status!(
    BeatReply,
    CreateReply,
    FormReply,
    HealthReply,
    ListReply,
    MachinesReply,
    MapReply,
    OpenReply,
    PlanReply,
    RegisterReply,
    ReportReply,
);

/// These two calls always have an answer.
macro_rules! always_ends_well {
    ($($reply:ty),* $(,)?) => {
        $(impl Ends for $reply {
            fn ends(&self) -> Status {
                Status::Done
            }
        })*
    };
}

always_ends_well!(IdentifyReply, WhereReply);

/// A request, or one of the requests of a service, that knows its call.
pub(crate) trait Called {
    /// The name of the call, for example `Catalog.open`.
    fn call(&self) -> &'static str;
}

impl<M: RpcMethod> Called for IncomingRequest<M> {
    fn call(&self) -> &'static str {
        M::NAME
    }
}

impl Called for CatalogRequest {
    fn call(&self) -> &'static str {
        match self {
            Self::Open(request) => request.call(),
            Self::List(request) => request.call(),
            Self::ListNamespaces(request) => request.call(),
            Self::ListTenants(request) => request.call(),
            Self::Plan(request) => request.call(),
            Self::Report(request) => request.call(),
            Self::Machines(request) => request.call(),
            Self::Map(request) => request.call(),
        }
    }
}

impl Called for FormationRequest {
    fn call(&self) -> &'static str {
        match self {
            Self::Identify(request) => request.call(),
            Self::Form(request) => request.call(),
        }
    }
}

impl Called for CellControllerRequest {
    fn call(&self) -> &'static str {
        match self {
            Self::Create(request) => request.call(),
            Self::CreateNamespace(request) => request.call(),
            Self::CreateTenant(request) => request.call(),
            Self::Register(request) => request.call(),
            Self::Health(request) => request.call(),
        }
    }
}

/// A caller that waits for its answer. It goes with its request to the place
/// that answers, and its end records the call: a request that is lost on the way
/// is a dropped one.
pub(crate) struct Caller<'a, T: LocalTimeProvider, M: Metrics> {
    call: &'static str,
    outcome: &'static str,
    began: Duration,
    time: &'a T,
    metrics: &'a M,
    _active: Held<&'a M>,
}

impl<'a, T: LocalTimeProvider, M: Metrics> Caller<'a, T, M> {
    /// The caller of `request`, which came now.
    pub(crate) fn of(request: &impl Called, time: &'a T, metrics: &'a M) -> Self {
        let call = request.call();
        for outcome in [OK, REFUSED, AGAIN, DROPPED] {
            CALLS.add(metrics, [call, outcome], 0);
        }
        Self {
            call,
            outcome: DROPPED,
            began: time.now(),
            time,
            metrics,
            _active: CALLS_ACTIVE.hold(metrics, [], 1),
        }
    }

    /// Gives the caller its `answer`. A caller that left does not read it.
    pub(crate) fn gets<R>(mut self, reply: ReplyHandle<R>, answer: &R::Reply)
    where
        R: RpcMethod<Reply: Ends>,
    {
        self.outcome = outcome(answer.ends());
        let _ = reply.send(answer);
    }
}

impl<T: LocalTimeProvider, M: Metrics> Drop for Caller<'_, T, M> {
    fn drop(&mut self) {
        let took = self.time.now().saturating_sub(self.began);
        CALLS.add(self.metrics, [self.call, self.outcome], 1);
        CALL_TIME.add(self.metrics, [self.call], nanoseconds(took));
    }
}

fn nanoseconds(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

/// The machine starts: the numbers that an alert compares with zero are there
/// from now on.
pub(crate) fn starts(metrics: &impl Metrics) {
    CONTROLLER.change(metrics, [], 0);
    CALLS_ACTIVE.change(metrics, [], 0);
    sees(metrics, |_| 0);
}

/// The reader of the control journal gave `cell`.
pub(crate) fn read(metrics: &impl Metrics, cell: &Cell) {
    let tenants = cell.tenants_of(Owner::Person).map(|(_, tenant)| tenant);
    let journals: usize = tenants.clone().map(|one| one.journals().count()).sum();
    TENANTS.set(metrics, [], tenants.count() as u64);
    JOURNALS.set(metrics, [], journals as u64);
    POSITION.set(metrics, [], cell.position().0);
}

/// A task of `role` starts: the ends that an alert looks for are there from now
/// on, because an alert does not see the first value of a series.
pub(crate) fn can_end(metrics: &impl Metrics, role: &'static str) {
    for reason in ["retired", "moved", "lost", "damaged"] {
        TASKS_ENDED.add(metrics, [role, reason], 0);
    }
}

/// A task of `role` ended, and its machine goes on.
pub(crate) fn ended(metrics: &impl Metrics, role: &'static str, why: Ended) {
    let reason = match why {
        Ended::Retired | Ended::Withdrawn => "retired",
        Ended::Moved | Ended::Left { lost: false } => "moved",
        Ended::Left { lost: true } | Ended::Lost | Ended::StartsEmpty { damaged: false } => "lost",
        Ended::Damaged | Ended::StartsEmpty { damaged: true } => "damaged",
    };
    TASKS_ENDED.add(metrics, [role, reason], 1);
}

/// What the health check of one reign says of the machines. A machine that is no
/// longer the controller sees none.
pub(crate) struct Seen<'a, M: Metrics>(pub(crate) &'a M);

impl<M: Metrics> Seen<'_, M> {
    /// The controller says this of the machines now.
    pub(crate) fn sees(&self, view: &View) {
        sees(self.0, |health| {
            let machines = view.machines().values();
            machines.filter(|one| one.health() == health).count() as u64
        });
    }
}

impl<M: Metrics> Drop for Seen<'_, M> {
    fn drop(&mut self) {
        sees(self.0, |_| 0);
    }
}

fn sees(metrics: &impl Metrics, machines: impl Fn(Health) -> u64) {
    for (label, health) in [
        ("answers", Health::Answers),
        ("silent", Health::Silent),
        ("unknown", Health::Unknown),
    ] {
        MACHINES.set(metrics, [label], machines(health));
    }
}

/// The time between two readings of the counters of the host.
const SAMPLE: Duration = Duration::from_secs(5);

/// Records what the host says of its disk and its CPU, and the traffic of the
/// journals, again and again. `load` takes each reading. `dir` is on the disk that counts.
///
/// The call blocks the thread, and it asks the filesystem for its size. A disk of
/// the host answers from memory. A dead network filesystem can never answer.
pub(crate) async fn sample<P: LocalProviders>(
    providers: &P,
    dir: &str,
    traffic: impl Fn() -> Traffic,
    metrics: &impl Metrics,
    load: &Window,
) -> Infallible {
    let mut host = Host::default();
    let mut warned = false;
    let mut last = Traffic::default();
    loop {
        carried(metrics, &mut last, traffic());
        let now = providers.system().sample(dir);
        load.read(now.as_ref().ok());
        match now {
            Ok(now) => host.says(metrics, &now),
            Err(error) if !warned => {
                warned = true;
                tracing::warn!("cannot read the counters of the host: {error}");
            }
            Err(_) => {}
        }
        if providers.time().sleep(SAMPLE).await.is_err() {
            pending::<()>().await;
        }
    }
}

/// Records what the journals carried between the readings `last` and `now`.
fn carried(metrics: &impl Metrics, last: &mut Traffic, now: Traffic) {
    NETWORK_TRAFFIC.add(metrics, ["sent"], now.sent - last.sent);
    NETWORK_TRAFFIC.add(metrics, ["received"], now.received - last.received);
    *last = now;
}

/// The counters of the last reading. The host gives sums, and a counter takes
/// what came since.
#[derive(Default)]
struct Host {
    process: Duration,
    run_loop: Duration,
    busy: Duration,
    capacity: Duration,
    disk: Duration,
}

impl Host {
    /// Records `now`. What the host does not know gets no series: a zero would
    /// be a lie.
    fn says(&mut self, metrics: &impl Metrics, now: &SystemSample) {
        let grows = |counter: &'static Counter, last: &mut Duration, sum: Duration| {
            counter.add(metrics, [], nanoseconds(sum.saturating_sub(*last)));
            *last = sum;
        };
        // Zero means that this system does not tell.
        if !now.process_cpu.is_zero() {
            grows(&PROCESS_CPU, &mut self.process, now.process_cpu);
        }
        if !now.machine_busy.is_zero() {
            grows(&MACHINE_CPU, &mut self.busy, now.machine_busy);
            grows(&MACHINE_CPU_CAPACITY, &mut self.capacity, now.machine_total);
        }
        if let Some(busy) = now.run_loop_busy {
            grows(&RUN_LOOP_BUSY, &mut self.run_loop, busy);
        }
        if let Some(disk) = &now.disk {
            grows(&DISK_BUSY, &mut self.disk, disk.io_ticks);
            DISK_ACTIVE.set(metrics, [], disk.in_flight);
        }
        if let Some(bytes) = now.process_resident_bytes {
            PROCESS_MEMORY.set(metrics, [], bytes);
        }
        if let Some(memory) = now.machine_memory {
            MACHINE_MEMORY.set(metrics, [], memory.total_bytes);
            MACHINE_MEMORY_AVAILABLE.set(metrics, [], memory.available_bytes);
        }
        if let Some(space) = now.space {
            DISK_SIZE.set(metrics, [], space.total_bytes);
            DISK_FREE.set(metrics, [], space.free_bytes);
        }
    }
}

#[cfg(test)]
mod tests;
