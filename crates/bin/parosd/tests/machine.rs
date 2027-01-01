//! Real machines on the simulated network and disks of moonpool-sim, with no
//! fault: what a machine and `cell init` refuse. `parosd-sim` runs the machine
//! under faults.

use std::collections::{BTreeMap, BTreeSet};
use std::future::{pending, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use clap::Parser;
use futures::future::{self, Either, select};
use moonpool_rpc::{
    AccessClass, BootstrapAddress, Execution, RpcConfig, RpcDriver, RpcHandle, WellKnownRef,
};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    StorageProvider, TimeProvider, Workload,
};
use paros_client::{
    CallError, Calls, Client, Formed, InitError, JournalHandle, Patience, Who, rpc_config,
};
use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_control::cell::health::TaskHealth;
use paros_control::cell::{Booking, CellId, CellIds, MachineId, Plan, Task, TenantId, WriteLimits};
use paros_journal::config::Role;
use paros_journal::shard;
use paros_journal::wire::Members;
use paros_journal_moonpool::JournalRpc;
use paros_metrics::MemoryMetrics;
use paros_protocol::{
    Beat, BeatReply, BeatRequest, CatalogClient, CellControllerClient, CreateNamespaceRequest,
    CreateRequest, CreateTenantRequest, FormRequest, FormationClient, HealthRequest,
    ListNamespacesRequest, ListRequest, ListTenantsRequest, MachinesRequest, OpenRequest,
    PartState, PlanRequest, REGISTER, RegisterRequest, ReportRequest, SessionBeat, StateReport,
    Status, WHERE_IS, WhereIs, WhereReply, WhereRequest,
};
use parosctl::Cli;
use parosctl::terminal::Terminal;
use parosd::join::JoinError;
use parosd::metrics::CALLS;
use parosd::{Found, MachineError, Reports, Settings, join};

/// The machines of the cell: the processes `10.0.1.1` to `10.0.1.5`.
const MACHINES: u8 = 5;

/// Limits that no cell of these tests has.
const OTHER: WriteLimits = WriteLimits {
    records: 512,
    ..WriteLimits::DEFAULT
};

/// More time than a machine needs to learn the plan, or to stop.
const LONG: Duration = Duration::from_secs(20);

/// A cell that did not come to a healthy state in this time never does. It is
/// far above any step of a cell, and no promise of parosd.
const NEVER: Duration = Duration::from_mins(2);

/// The time for an answer of a machine that can read the control journal: a
/// few calls that the network loses or that meet a slow read.
const READS_AGAIN: Duration = Duration::from_secs(10);

/// More time than a request waits for two reads that fail: the one that runs when it comes,
/// and its own. A journal gives a read up after 3 s of silence.
const READS_FAIL: Duration = Duration::from_secs(10);

/// How long the operator waits for one call: a call has no end of its own.
const PERSON: Duration = Duration::from_secs(30);

/// The time between two looks at [`Machines`].
const POLL: Duration = Duration::from_millis(50);

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// How the operator starts a machine.
#[derive(Clone, Copy)]
struct Life {
    /// The directory of its disk. Another one is a new disk.
    dir: &'static str,
    limits: WriteLimits,
    /// Whether it knows the other machines.
    others: bool,
    /// The one cell that it enters.
    cell: Option<CellId>,
    fault: Option<Fault>,
}

/// What is wrong with a start of a machine.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// A file of its manifest is gone, and the machine stops as soon as it
    /// says so.
    Damaged,
    /// A stop cut the deletion of each matchmaker store just before its last
    /// file.
    Cut,
    /// The machine does not run.
    Down,
}

const FIRST: Life = Life {
    dir: "first",
    limits: WriteLimits::DEFAULT,
    others: true,
    cell: None,
    fault: None,
};

/// What the operator asked of each machine, and how each machine ended.
#[derive(Clone, Default)]
struct Machines(Arc<Mutex<BTreeMap<String, Started>>>);

struct Started {
    life: Life,
    /// How many times the operator started the machine.
    times: usize,
    /// Which of these starts runs now.
    runs: usize,
    ended: Option<String>,
    /// The id of the machine at its last start, and what it found on the
    /// disk.
    found: Option<(MachineId, Found)>,
    /// How many stores held files just before the last start.
    stores: usize,
    /// What all its starts recorded.
    metrics: Arc<MemoryMetrics>,
}

impl Machines {
    fn with<T>(&self, machine: &str, with: impl FnOnce(&mut Started) -> T) -> T {
        let mut machines = self.0.lock().expect("no test thread panicked");
        with(machines.entry(machine.to_owned()).or_insert(Started {
            life: FIRST,
            times: 1,
            runs: 0,
            ended: None,
            found: None,
            stores: 0,
            metrics: Arc::default(),
        }))
    }

    /// Stops `machine` and starts it as `life`. Returns once it runs.
    async fn start(
        &self,
        ctx: &SimContext,
        machine: SocketAddr,
        life: Life,
    ) -> SimulationResult<()> {
        let machine = machine.ip().to_string();
        self.with(&machine, |started| {
            started.life = life;
            started.times += 1;
            started.ended = None;
            started.found = None;
        });
        while self.with(&machine, |started| started.runs < started.times) {
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    }

    /// What the last start of `machine` found on its disk.
    async fn found(
        &self,
        ctx: &SimContext,
        machine: SocketAddr,
    ) -> SimulationResult<(MachineId, Found)> {
        loop {
            let found = self.with(&machine.ip().to_string(), |started| started.found);
            if let Some(found) = found {
                return Ok(found);
            }
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
    }

    /// Why `machine` ended by itself, if it did within [`LONG`].
    async fn end(&self, ctx: &SimContext, machine: SocketAddr) -> SimulationResult<Option<String>> {
        let end = ctx.time().now() + LONG;
        while ctx.time().now() < end {
            let ended = self.with(&machine.ip().to_string(), |started| started.ended.clone());
            if ended.is_some() {
                return Ok(ended);
            }
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(None)
    }
}

/// Deletes a file of the manifest in `dir`, as a bad disk or an operator
/// would.
async fn damage(ctx: &SimContext, dir: &str) -> SimulationResult<()> {
    let manifest = format!("{dir}/manifest");
    let files = ctx.storage().list_dir(&manifest).await.map_err(failed)?;
    let hint = files
        .iter()
        .find(|file| Path::new(file).extension() == Some("hint".as_ref()));
    let hint = hint.expect("the manifest has a hint file");
    let hint = format!("{manifest}/{hint}");
    ctx.storage().delete(&hint).await.map_err(failed)
}

/// Deletes each file but the last one of each matchmaker store in `dir`, in
/// the order of a machine that clears a lost store.
async fn cut(ctx: &SimContext, dir: &str) -> SimulationResult<()> {
    let (storage, tasks) = (ctx.storage(), format!("{dir}/tasks"));
    for store in storage.list_dir(&tasks).await.map_err(failed)? {
        if !store.contains("-matchmaker-") {
            continue;
        }
        let store = format!("{tasks}/{store}");
        let mut files = storage.list_dir(&store).await.map_err(failed)?;
        files.sort_by_key(|file| file != "meta");
        assert!(files.len() > 1, "a whole store");
        files.pop();
        for file in files {
            let file = format!("{store}/{file}");
            storage.delete(&file).await.map_err(failed)?;
        }
    }
    Ok(())
}

/// How many stores in `dir` hold files.
async fn stores(ctx: &SimContext, dir: &str) -> SimulationResult<usize> {
    let (storage, tasks) = (ctx.storage(), format!("{dir}/tasks"));
    if !storage.exists(&tasks).await.map_err(failed)? {
        return Ok(0);
    }
    let mut count = 0;
    for store in storage.list_dir(&tasks).await.map_err(failed)? {
        let files = storage.list_dir(&format!("{tasks}/{store}")).await;
        count += usize::from(!files.map_err(failed)?.is_empty());
    }
    Ok(count)
}

/// One machine: [`parosd::run`], started as the operator says.
struct Machine(Machines);

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me = ctx.my_ip();
        let machines = &self.0;
        let lives = async {
            loop {
                let (life, times) = machines.with(me, |started| {
                    started.runs = started.times;
                    (started.life, started.times)
                });
                let at = format!("{me}:4500").parse().map_err(failed)?;
                let others = (1..=MACHINES).map(socket).filter(|other| *other != at);
                let others = others.filter(|_| life.others).collect();
                let settings = Settings::new(at, life.dir, others);
                let settings = Settings {
                    limits: life.limits,
                    cell: life.cell,
                    ..settings
                };
                if life.fault == Some(Fault::Damaged) {
                    damage(ctx, life.dir).await?;
                }
                if life.fault == Some(Fault::Cut) {
                    cut(ctx, life.dir).await?;
                }
                let held = stores(ctx, life.dir).await?;
                machines.with(me, |started| started.stores = held);
                let run = async {
                    if life.fault == Some(Fault::Down) {
                        return pending().await;
                    }
                    let metrics = machines.with(me, |started| Arc::clone(&started.metrics));
                    let finds = Reports(
                        |id, found| {
                            machines.with(me, |started| started.found = Some((id, found)));
                        },
                        metrics,
                    );
                    let error = {
                        let mut run = pin!(parosd::run(ctx.providers().clone(), &settings, &finds));
                        let cut = life.fault == Some(Fault::Damaged);
                        poll_fn(|cx| match run.as_mut().poll(cx) {
                            Poll::Ready(error) => Poll::Ready(Some(error)),
                            Poll::Pending => {
                                let said = machines.with(me, |started| started.found.is_some());
                                if cut && said {
                                    Poll::Ready(None)
                                } else {
                                    Poll::Pending
                                }
                            }
                        })
                        .await
                    };
                    let Some(error) = error else {
                        return pending().await;
                    };
                    let ended = match error {
                        MachineError::Broken(why) => why,
                        MachineError::Failed(error) => format!("failed: {error}"),
                    };
                    machines.with(me, |started| started.ended = Some(ended));
                    pending::<()>().await;
                };
                let again = async {
                    while machines.with(me, |started| started.times) == times {
                        ctx.time().sleep(POLL).await.map_err(failed)?;
                    }
                    Ok::<_, SimulationError>(())
                };
                match select(pin!(run), pin!(again)).await {
                    Either::Left(((), _)) => unreachable!("an ended machine waits"),
                    Either::Right((again, _)) => again?,
                }
            }
        };
        let stopped = ctx.shutdown().cancelled();
        match select(pin!(lives), pin!(stopped)).await {
            Either::Left((ended, _)) => ended,
            Either::Right(((), _)) => Ok(()),
        }
    }
}

/// What the operator does to a formed cell.
#[derive(Clone, Copy)]
enum Case {
    /// The first nodes of a journal get new disks, two of them at the same moment.
    LostDisks,
    /// Two first nodes of a journal get new disks, one long after the other.
    HealedCell,
    /// The same, but the second one before the journal has healed whole.
    HalfHealedCell(&'static AtomicU32),
    /// A machine that was silent for so long that a spare took its place, and
    /// then the machine of the spare and one more get new disks.
    LostSpare,
    /// A machine gets a new disk, then its old one again.
    OldDisk,
    /// A machine goes away, and no new one comes.
    NeverHeals,
    /// A machine starts with other write limits.
    OtherLimits,
    /// A machine starts after its manifest lost a file.
    DamagedManifest,
    /// A machine starts after a stop cut the deletion of a store.
    CutDeletion,
    /// A register of the election gets beats across the starts of its machine.
    Register,
    /// The control journal has no majority.
    NoMajority,
    /// Machines and calls name another cell.
    OtherCell,
    /// Each machine says in its health that it has nothing left to do, before the plan
    /// and after a new disk, and the balancer says that a move waits for the new machine.
    Settles,
}

struct Operator(Machines, Case);

#[async_trait]
impl Workload for Operator {
    fn name(&self) -> &'static str {
        "operator"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me: SocketAddr = format!("{}:6000", ctx.my_ip()).parse().map_err(failed)?;
        let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
        let providers = ctx.providers().clone();
        let (driver, rpc) = RpcDriver::listen(providers.clone(), &me.to_string(), config.clone())
            .await
            .map_err(failed)?;
        let machines: Vec<SocketAddr> = (1..=MACHINES).map(socket).collect();
        let patience = Patience {
            total: Some(PERSON),
            ..Patience::DEFAULT
        };
        let journals = JournalRpc::register(&rpc, &config).map_err(failed)?;
        let client = Client::new(
            providers.clone(),
            rpc.clone(),
            journals,
            me,
            machines.clone(),
            patience,
        );
        let calls = Calls::new(providers.clone(), rpc.clone(), machines.clone(), patience);
        // For a call that gets no answer to use.
        let hasty = Patience {
            total: Some(Duration::from_secs(1)),
            ..patience
        };
        let hasty = Calls::new(providers.clone(), rpc.clone(), machines, hasty);
        let case = async {
            if matches!(self.1, Case::Settles) {
                waits_for_a_plan(ctx, &rpc).await?;
            }
            self.init(ctx).await?;
            let plan = join::plan(&calls).await.map_err(failed)?;
            match self.1 {
                Case::LostDisks => lost_disks(ctx, &self.0, &client, &calls, &plan).await,
                Case::HealedCell => healed_cell(ctx, &self.0, &client, &calls, &plan).await,
                Case::LostSpare => lost_spare(ctx, &self.0, &client, &plan).await,
                Case::HalfHealedCell(halves) => {
                    half_healed_cell(ctx, &self.0, &client, &plan, halves).await
                }
                Case::OldDisk => old_disk(ctx, &self.0, &calls, &hasty, &plan).await,
                Case::NeverHeals => never_heals(ctx, &self.0, &calls, &plan).await,
                Case::OtherLimits => other_limits(ctx, &self.0).await,
                Case::DamagedManifest => damaged_manifest(ctx, &self.0, &calls, &plan).await,
                Case::CutDeletion => cut_deletion(ctx, &self.0, &plan).await,
                Case::OtherCell => {
                    other_cell(ctx, &self.0, &calls, &plan).await?;
                    wrong_calls(ctx, &rpc, &calls).await?;
                    waits_for(ctx, &self.0, &rpc, &calls, &plan).await
                }
                Case::Register => register(ctx, &self.0, &rpc, &plan).await,
                Case::NoMajority => no_majority(ctx, &self.0, &providers, &rpc, &plan).await,
                Case::Settles => settles(ctx, &self.0, &rpc, &plan).await,
            }
        };
        match select(pin!(case), pin!(driver.run())).await {
            Either::Left((done, _)) => done,
            Either::Right((error, _)) => Err(failed(error)),
        }
    }
}

/// What `parosctl` printed.
#[derive(Default)]
struct Person(Mutex<String>);

impl Terminal for Person {
    fn print(&self, text: &str) -> io::Result<()> {
        self.0.lock().expect("no panic").push_str(text);
        Ok(())
    }

    fn note(&self, _: &str) {}

    fn poll_record(&self, _: &mut Context<'_>) -> Poll<Option<io::Result<Vec<u8>>>> {
        Poll::Ready(None)
    }
}

/// Runs `parosctl cell init`, as a person does.
async fn parosctl_init(
    ctx: &SimContext,
    person: &Person,
    cell: Option<CellId>,
) -> Result<(), parosctl::program::Error> {
    let machines: Vec<String> = (1..=MACHINES).map(|n| socket(n).to_string()).collect();
    let (machines, listen) = (machines.join(","), format!("{}:6001", ctx.my_ip()));
    let id = cell.map(|cell| cell.to_string());
    let mut line = vec!["parosctl", "--listen", &listen];
    line.extend(["cell", "init", "--cell", &machines]);
    line.extend(id.iter().flat_map(|id| ["--cell-id", id]));
    let cli = Cli::try_parse_from(line).expect("a good command line");
    parosctl::program::run(ctx.providers().clone(), &cli, person).await
}

impl Operator {
    /// Forms the cell with the program `parosctl`.
    async fn init(&self, ctx: &SimContext) -> SimulationResult<()> {
        let person = Person::default();
        parosctl_init(ctx, &person, None).await.map_err(failed)?;
        let printed = person.0.into_inner().expect("no panic");
        let ready = (1..=MACHINES).map(|n| (socket(n), Formed::Ready));
        assert_eq!(printed, parosctl::formed(&ready.collect::<Vec<_>>()).text);
        Ok(())
    }
}

/// The names of the tasks that `plan` books on `machine`, with a role that
/// `wanted` takes.
fn tasks(
    plan: &Plan,
    machine: MachineId,
    wanted: fn(Role) -> bool,
) -> impl Iterator<Item = String> {
    let journals = [plan.control(), plan.election()].into_iter();
    journals.flat_map(move |booking| {
        let here = booking.tasks();
        let here = here.filter(move |(role, on)| *on == machine && wanted(*role));
        here.map(|(role, _)| {
            let (tenant, journal) = (booking.tenant, booking.journal);
            let task = Task {
                tenant,
                journal,
                role,
            };
            task.name()
        })
    })
}

/// Waits until `machine` reports the id `id`, a copy of the cell, and
/// `tasks`.
///
/// # Errors
///
/// With its last report, when it never reports them.
async fn reports(
    ctx: &SimContext,
    calls: &Calls<SimProviders>,
    machine: SocketAddr,
    id: MachineId,
    tasks: BTreeMap<String, TaskHealth>,
) -> SimulationResult<()> {
    let tasks = &tasks;
    let missing = async || {
        let report = calls.report(machine).await;
        let is_it = report
            .as_ref()
            .is_some_and(|one| one.machine == id && one.position.is_some() && one.tasks == *tasks);
        (!is_it).then(|| format!("{machine} reports {report:?}, not {tasks:?} of {id:?}"))
    };
    converges(ctx, missing).await
}

/// Whether the simulation counts `machine` as a copy of the shard `name`.
fn is_copy(ctx: &SimContext, name: &str, machine: SocketAddr) -> bool {
    let state = ctx.shards().get(name).expect("a declared shard");
    let machine = machine.to_string();
    let mut copies = state.sets.iter().flatten();
    copies.any(|copy| copy.address() == machine)
}

async fn lost_disks(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    calls: &Calls<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let mut members = plan.control().nodes.members.values();
    let mut next = || plan.machines()[members.next().expect("a first node")];
    let new_disk = Life {
        dir: "second",
        ..FIRST
    };

    let one = next();
    let old = plan.machines().iter().find(|(_, at)| **at == one);
    let old = *old.expect("a machine of the plan").0;
    let runs = tasks(plan, old, |_| true);
    let runs = runs.map(|task| (task, TaskHealth::Runs)).collect();
    reports(ctx, calls, one, old, runs).await?;

    let control = plan.control().journal;
    let shards = [shard::nodes(control), shard::node_pool(control)];
    for name in &shards {
        assert!(is_copy(ctx, name, one), "{one} has a copy of {name}");
    }

    machines.start(ctx, one, new_disk).await?;
    let (new, _) = machines.found(ctx, one).await?;
    // Before its seats: the nodes and the matchmakers are lost, and it runs what
    // keeps nothing on disk and has an index.
    let lost = tasks(plan, old, |role| {
        matches!(role, Role::Node(_) | Role::Matchmaker(_))
    });
    let lost = lost.map(|task| (task, TaskHealth::Lost));
    let index = tasks(plan, old, |role| {
        matches!(
            role,
            Role::ProxyLeader(_) | Role::Batcher(_) | Role::Unbatcher(_)
        )
    });
    let index = index.map(|task| (task, TaskHealth::Runs));
    reports(ctx, calls, one, new, lost.chain(index).collect()).await?;
    // The simulation does not take a new store at the address for the lost node.
    for name in &shards {
        assert!(!is_copy(ctx, name, one), "{one} lost its copy of {name}");
    }
    let formed = client.init(WriteLimits::DEFAULT).await.map_err(failed)?;
    for (machine, state) in formed {
        assert_eq!(state == Formed::LostItsDisk, machine == one, "{machine}");
    }

    // Two more at the same moment: the control journal has two of its four
    // nodes left, also when a new node took the place of the first one.
    machines.start(ctx, next(), new_disk).await?;
    machines.start(ctx, next(), new_disk).await?;
    let formed = client.init(WriteLimits::DEFAULT).await;
    assert_eq!(formed, Err(InitError::NotHealed));
    Ok(())
}

/// The members of `journal`, once they pass `wanted`.
async fn members_when(
    ctx: &SimContext,
    journal: &JournalHandle<SimProviders>,
    wanted: impl Fn(&Members) -> bool,
) -> Members {
    let end = ctx.time().now() + NEVER;
    loop {
        let said = journal.members().await;
        if let Ok(members) = &said
            && wanted(members)
        {
            return members.clone();
        }
        let more = ctx.time().now() < end;
        assert!(more, "the control journal never moves: {said:?}");
    }
}

/// Only one first member of the control journal lost its disk, so the plan
/// alone looks healthy. But two of the four nodes in force are gone.
async fn lost_spare(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let (down, new_disk) = (
        Life {
            fault: Some(Fault::Down),
            ..FIRST
        },
        Life {
            dir: "second",
            ..FIRST
        },
    );
    let nodes = &plan.control().nodes;
    let (spare, beside) = nodes.spares.iter().next().expect("a spare node");
    // The machine that has only a spare of the election, when it is another one.
    let other = plan.election().nodes.spares.values().next();
    let mut first = nodes.members.iter();
    let is_other = |on: &MachineId| other == Some(on);
    let (_, second) = first
        .clone()
        .find(|(_, on)| is_other(on))
        .or_else(|| first.next_back())
        .expect("a first node");
    let mut others = nodes.members.iter().filter(|(_, on)| *on != second);
    let (silent, on) = others.next().expect("a first node");
    let at = |machine: &MachineId| plan.machines()[machine];

    let known = join::known(client.calls()).await.map_err(failed)?;
    let (journal, receiver) = client.handle(known.journals[0].config()).map_err(failed)?;
    let case = async {
        machines.start(ctx, at(on), down).await?;
        members_when(ctx, &journal, |now| {
            now.members.contains(spare) && !now.members.contains(silent) && !now.moving
        })
        .await;
        machines.start(ctx, at(on), FIRST).await?;
        machines.start(ctx, at(beside), new_disk).await?;
        machines.start(ctx, at(second), new_disk).await?;
        let formed = client.init(WriteLimits::DEFAULT).await;
        assert_eq!(formed, Err(InitError::NotHealed));
        Ok(())
    };
    match select(pin!(case), pin!(receiver.run())).await {
        Either::Left((done, _)) => done,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

/// The second machine loses its disk as soon as a spare took the place of the
/// first node, when no spare took the place of the first matchmaker yet. The
/// control journal still answers for a time, and no other node can lead it any
/// more. `halves` counts the runs in which it answered after the loss. A run in
/// which the spare matchmaker was faster says nothing.
async fn half_healed_cell(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    plan: &Plan,
    halves: &AtomicU32,
) -> SimulationResult<()> {
    let new_disk = Life {
        dir: "second",
        ..FIRST
    };
    let booking = plan.control();
    let node_on = |node: &NodeId| booking.nodes.members.get(node);
    let known = join::known(client.calls()).await.map_err(failed)?;
    let (journal, receiver) = client.handle(known.journals[0].config()).map_err(failed)?;
    let case = async {
        let leader = members_when(ctx, &journal, |_| true).await.since.node;
        let members = booking.matchmakers.members.iter();
        let lost: Vec<_> = members
            .filter(|(_, on)| node_on(&leader) != Some(on))
            .collect();
        let [(first, one), (second, two), ..] = lost[..] else {
            panic!("two first matchmakers are not beside the leader");
        };
        machines.start(ctx, plan.machines()[one], new_disk).await?;
        let is_out = |now: &Members| !now.members.iter().any(|node| node_on(node) == Some(one));
        let is_half = |now: &Members| {
            let set = now.matchmakers.members();
            set.contains(first) && set.contains(second)
        };
        if !is_half(&members_when(ctx, &journal, is_out).await) {
            return Ok(());
        }
        machines.start(ctx, plan.machines()[two], new_disk).await?;
        // What the journal says, or `None` without a leader for so long.
        let says = async || {
            let end = ctx.time().now() + LONG;
            loop {
                if let Ok(members) = journal.members().await {
                    break Some(is_half(&members));
                }
                if ctx.time().now() > end {
                    break None;
                }
            }
        };
        let (formed, during) = future::join(client.init(WriteLimits::DEFAULT), says()).await;
        // The old matchmakers can have ended the handover before the loss, when
        // the leader did not know it yet.
        if during == Some(false) || says().await == Some(false) {
            return Ok(());
        }
        assert_eq!(formed, Err(InitError::NotHealed));
        if during == Some(true) {
            halves.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    };
    match select(pin!(case), pin!(receiver.run())).await {
        Either::Left((done, _)) => done,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

async fn healed_cell(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    calls: &Calls<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let new_disk = Life {
        dir: "second",
        ..FIRST
    };
    let known = join::known(client.calls()).await.map_err(failed)?;
    let handles = [plan.control(), plan.election()].map(|booking| {
        let journals = &mut known.journals.iter();
        let one = journals.find(|one| one.booking().journal == booking.journal);
        client.handle(one.expect("a journal of the cell").config())
    });
    let [control, election] = handles;
    let (control, control_receiver) = control.map_err(failed)?;
    let (election, election_receiver) = election.map_err(failed)?;
    let journals = [(plan.control(), control), (plan.election(), election)];
    let case = async {
        let mut lost = BTreeSet::new();
        for member in plan.control().nodes.members.values().take(2) {
            let one = plan.machines()[member];
            machines.start(ctx, one, new_disk).await?;
            lost.insert(one);
            converges(ctx, || replacement_misses(ctx, calls, plan, *member, one)).await?;
            // The next loss is a quorum lost while a journal still counts on the
            // first one.
            converges(ctx, || still_counts_on(&journals, *member)).await?;
            let formed = client.init(WriteLimits::DEFAULT).await.map_err(failed)?;
            for (machine, state) in formed {
                let is_lost = lost.contains(&machine);
                assert_eq!(state == Formed::LostItsDisk, is_lost, "{machine}");
            }
        }
        Ok(())
    };
    let (control, election) = (pin!(control_receiver.run()), pin!(election_receiver.run()));
    match select(pin!(case), select(control, election)).await {
        Either::Left((done, _)) => done,
        Either::Right((Either::Left((error, _)) | Either::Right((error, _)), _)) => {
            Err(failed(error))
        }
    }
}

/// The journal of the cell that still has a node or a matchmaker of the lost
/// machine `lost` in force.
async fn still_counts_on(
    journals: &[(&Booking, JournalHandle<SimProviders>)],
    lost: MachineId,
) -> Option<String> {
    for (booking, journal) in journals {
        let name = booking.journal;
        let now = match journal.members().await {
            Ok(now) => now,
            Err(error) => return Some(format!("{name:?} does not say its members: {error:?}")),
        };
        let mut nodes = booking.nodes.all().filter(|(_, on)| *on == lost);
        let node = nodes.any(|(one, _)| now.members.contains(&one));
        let mut matchmakers = booking.matchmakers.all().filter(|(_, on)| *on == lost);
        let matchmaker = matchmakers.any(|(one, _)| now.matchmakers.members().contains(&one));
        if node || matchmaker || now.moving {
            return Some(format!("{name:?} still counts on {lost:?}: {now:?}"));
        }
    }
    None
}

/// Waits until the cell came to a state: `missing` says what it still misses.
///
/// # Errors
///
/// With what it misses, when the cell never comes to that state.
async fn converges<F: Future<Output = Option<String>>>(
    ctx: &SimContext,
    missing: impl Fn() -> F,
) -> SimulationResult<()> {
    converges_by(ctx, ctx.time().now() + NEVER, missing).await
}

/// [`converges`], with `end` as its limit: several states in a row share one.
async fn converges_by<F: Future<Output = Option<String>>>(
    ctx: &SimContext,
    end: Duration,
    missing: impl Fn() -> F,
) -> SimulationResult<()> {
    while let Some(missing) = missing().await {
        wait_until(ctx, end, || format!("the cell never converges: {missing}")).await?;
    }
    Ok(())
}

/// Waits one [`POLL`] before the next try of a loop that ends at `end`.
///
/// # Errors
///
/// With `why`, once `end` is past.
async fn wait_until(
    ctx: &SimContext,
    end: Duration,
    why: impl FnOnce() -> String,
) -> SimulationResult<()> {
    if ctx.time().now() >= end {
        return Err(failed(why()));
    }
    ctx.time().sleep(POLL).await.map_err(failed)
}

/// What the cell still misses after another machine than `old` started at the
/// address `at`: the new one is registered in its place, and the simulation
/// counts its new nodes and matchmakers, once the controller gave it the seats
/// of the lost ones.
async fn replacement_misses(
    ctx: &SimContext,
    calls: &Calls<SimProviders>,
    plan: &Plan,
    old: MachineId,
    at: SocketAddr,
) -> Option<String> {
    let said = join::register(calls, old, at).await;
    if said != Err(JoinError::Replaced) {
        return Some(format!(
            "no new machine at {at} is registered, the old one got {said:?}"
        ));
    }
    let tasks = [plan.control(), plan.election()].into_iter();
    let tasks = tasks.flat_map(|booking| booking.tasks().map(|task| (booking.journal, task)));
    let pools = tasks.filter_map(|(journal, (role, on))| match role {
        Role::Node(_) if on == old => Some(shard::node_pool(journal)),
        Role::Matchmaker(_) if on == old => Some(shard::matchmaker_pool(journal)),
        _ => None,
    });
    let mut missed = pools.filter(|pool| !is_copy(ctx, pool, at));
    missed
        .next()
        .map(|pool| format!("{pool} does not count {at}"))
}

async fn old_disk(
    ctx: &SimContext,
    machines: &Machines,
    calls: &Calls<SimProviders>,
    hasty: &Calls<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let one = socket(1);
    let old = plan.machines().iter().find(|(_, at)| **at == one);
    let old = *old.expect("a machine of the plan").0;
    assert_eq!(join::register(calls, old, one).await, Ok(()));
    assert_eq!(
        join::register(calls, old, socket(2)).await,
        Err(JoinError::Moved)
    );

    // The new machine registers itself, and the old one is out of service.
    let new_disk = Life {
        dir: "second",
        ..FIRST
    };
    machines.start(ctx, one, new_disk).await?;
    let (new, _) = machines.found(ctx, one).await?;
    converges(ctx, || replacement_misses(ctx, calls, plan, old, one)).await?;

    // The late call of an id that nobody has does not replace the machine.
    let late = join::register(hasty, MachineId(new.0 ^ 1), one).await;
    assert!(matches!(late, Err(JoinError::Call(_))), "{late:?}");
    assert_eq!(join::register(calls, new, one).await, Ok(()));

    // The new disk goes away, and its replicas with it. They are the ones of the
    // old machine. The simulation hears that a store is lost before another one
    // is in its place.
    let down = Life {
        fault: Some(Fault::Down),
        ..new_disk
    };
    machines.start(ctx, one, down).await?;
    let known = join::known(calls).await.map_err(failed)?;
    for journal in &known.journals {
        for (role, on) in journal.booking().tasks() {
            if let Role::Replica(index) = role
                && journal.machines()[&on] == one
            {
                shard::lose_replica(&journal.config(), index, &one.to_string());
            }
        }
    }

    // The old disk comes back. Its machine stops for good.
    machines.start(ctx, one, FIRST).await?;
    assert_eq!(machines.found(ctx, one).await?, (old, Found::Manifest));
    let why = JoinError::Replaced.to_string();
    assert_eq!(machines.end(ctx, one).await?, Some(why));
    Ok(())
}

/// The new machine never runs, so the wait ends with what is missing.
async fn never_heals(
    ctx: &SimContext,
    machines: &Machines,
    calls: &Calls<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let (old, one) = plan.machines().iter().next().expect("a machine");
    let down = Life {
        fault: Some(Fault::Down),
        ..FIRST
    };
    machines.start(ctx, *one, down).await?;
    let ended = converges(ctx, || replacement_misses(ctx, calls, plan, *old, *one));
    let why = ended.await.expect_err("no new machine came").to_string();
    let missing =
        format!("never converges: no new machine at {one} is registered, the old one got Ok(())");
    assert!(why.contains(&missing), "{why}");
    Ok(())
}

async fn other_limits(ctx: &SimContext, machines: &Machines) -> SimulationResult<()> {
    let refused = Some("the machine runs with other write limits than its cell".to_owned());
    // It holds the plan already.
    let holds = Life {
        limits: OTHER,
        ..FIRST
    };
    machines.start(ctx, socket(1), holds).await?;
    assert_eq!(machines.end(ctx, socket(1)).await?, refused);

    // It learns the plan from another machine.
    let learns = Life {
        dir: "second",
        ..holds
    };
    machines.start(ctx, socket(2), learns).await?;
    assert_eq!(machines.end(ctx, socket(2)).await?, refused);

    // The plan did not reach its disk: alone, it has nothing to refuse.
    let alone = Life {
        others: false,
        ..learns
    };
    machines.start(ctx, socket(2), alone).await?;
    assert_eq!(machines.end(ctx, socket(2)).await?, None);
    Ok(())
}

async fn damaged_manifest(
    ctx: &SimContext,
    machines: &Machines,
    calls: &Calls<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let member = plan.control().nodes.members.values().next();
    let first = *member.expect("a first node");
    let machine = plan.machines()[&first];
    let blank = Found::New {
        damaged: false,
        stores: 0,
    };
    assert_eq!(machines.found(ctx, machine).await?, (first, blank));

    machines.start(ctx, machine, FIRST).await?;
    let kept = (first, Found::Manifest);
    assert_eq!(machines.found(ctx, machine).await?, kept);

    let held = || machines.with(&machine.ip().to_string(), |started| started.stores);
    let damaged = Life {
        fault: Some(Fault::Damaged),
        ..FIRST
    };
    machines.start(ctx, machine, damaged).await?;
    let (_, found) = machines.found(ctx, machine).await?;
    let stores = held();
    assert!(stores > 0, "the machine had stores");
    let deletes = Found::New {
        damaged: true,
        stores,
    };
    assert_eq!(found, deletes);

    // It stopped when it said so: every store is still there.
    machines.start(ctx, machine, FIRST).await?;
    let (new, found) = machines.found(ctx, machine).await?;
    assert_eq!((held(), found), (stores, deletes));
    assert_ne!(new, first);
    // It answers once the stores are gone.
    assert_eq!(calls.machine(machine).await, Some(new));
    machines.start(ctx, machine, FIRST).await?;
    assert_eq!(machines.found(ctx, machine).await?, (new, Found::Manifest));
    assert_eq!(held(), 0);
    // The journals replace the lost tasks. The fault engine fails the run
    // when a journal does not have all its copies at the end.
    converges(ctx, || replacement_misses(ctx, calls, plan, first, machine)).await
}

async fn cut_deletion(ctx: &SimContext, machines: &Machines, plan: &Plan) -> SimulationResult<()> {
    let member = plan.control().matchmakers.members.values().next();
    let machine = plan.machines()[member.expect("a first matchmaker")];
    let held = || machines.with(&machine.ip().to_string(), |started| started.stores);
    machines.start(ctx, machine, FIRST).await?;
    let whole = held();
    let left = Life {
        fault: Some(Fault::Cut),
        ..FIRST
    };
    machines.start(ctx, machine, left).await?;
    assert_eq!(held(), whole, "a part of each store is left");
    // Its lost matchmaker is no copy, while the machine runs.
    let pool = shard::matchmaker_pool(plan.control().journal);
    let counted =
        async || is_copy(ctx, &pool, machine).then(|| format!("{pool} counts a lost store"));
    converges(ctx, counted).await?;
    assert_eq!(machines.end(ctx, machine).await?, None, "the machine runs");
    // It deleted the rest of each lost store, and starts again without it.
    machines.start(ctx, machine, FIRST).await?;
    assert!(held() < whole, "the lost stores are gone");
    assert_eq!(machines.end(ctx, machine).await?, None, "the machine runs");
    Ok(())
}

/// The machines with a first node of the control journal, and one with none.
fn around_control(plan: &Plan) -> (Vec<SocketAddr>, SocketAddr) {
    let nodes = plan.control().nodes.members.values();
    let nodes: Vec<SocketAddr> = nodes.map(|id| plan.machines()[id]).collect();
    let mut sockets = plan.machines().values();
    let other = sockets.find(|at| !nodes.contains(at));
    let other = *other.expect("a machine with no first node of the control journal");
    (nodes, other)
}

/// Sends `$request` to `$service.$call()` until `$times` answers came, each with
/// `$status`. Gives how many answers the machine must count, and how many it can.
/// [`Calls`] cannot say it: it also says "not ready" when the network loses the call.
macro_rules! answers {
    ($ctx:ident, $service:ident . $call:ident, $request:expr, $status:expr, $times:expr) => {{
        let request = $request;
        let (mut heard, mut most) = (0, 0);
        while heard < $times {
            let service = $service.$call();
            let asked = service.try_get_reply(&request);
            match asked.await {
                Ok(reply) => {
                    assert_eq!(reply.status(), $status, stringify!($call));
                    heard += 1;
                    most += 1;
                }
                Err(error) => {
                    most += i128::from(error.execution() != Execution::NotAdmitted);
                    $ctx.time().sleep(POLL).await.map_err(failed)?;
                }
            }
        }
        heard..=most
    }};
}

/// `machine`, which cannot read the control journal, counts each answer that it gives,
/// with its outcome, and no other one. No other client makes the calls of its loop.
async fn counts_its_answers(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    machine: SocketAddr,
    metrics: &MemoryMetrics,
) -> SimulationResult<()> {
    let at = where_is(ctx, rpc, machine, |said| said.catalog.is_some()).await?;
    let cell = at.cell.expect("a formed machine");
    let catalog = at.catalog.expect("the loop waits for it");
    let catalog = CatalogClient::bind(&catalog, rpc).map_err(failed)?;
    let request = ListNamespacesRequest {
        cell,
        tenant: "acme".to_owned(),
        ..ListNamespacesRequest::default()
    };
    let again = answers!(ctx, catalog.list_namespaces, request, Status::NotReady, 10);
    let request = ListRequest {
        cell,
        ..ListRequest::default()
    };
    let listed = answers!(ctx, catalog.list, request, Status::BadRequest, 10);
    let request = OpenRequest {
        cell,
        ..OpenRequest::default()
    };
    let opened = answers!(ctx, catalog.open, request, Status::BadRequest, 10);
    let ended = |call, outcome| metrics.value(CALLS.definition(), &[call, outcome]);
    for (call, outcome, answers) in [
        ("Catalog.list_namespaces", "again", again),
        ("Catalog.list", "refused", listed),
        ("Catalog.open", "refused", opened),
    ] {
        for one in ["ok", "refused", "again", "dropped"] {
            let counted = ended(call, one).expect("a series");
            let right = if one == outcome {
                answers.contains(&counted)
            } else {
                counted == 0
            };
            assert!(right, "{call}: {counted} {one}, {answers:?} {outcome}");
        }
    }
    // The clients of before listed the tenants too, one of them from a whole read.
    let request = ListTenantsRequest {
        cell,
        ..ListTenantsRequest::default()
    };
    let again = answers!(ctx, catalog.list_tenants, request, Status::NotReady, 1);
    assert!(ended("Catalog.list_tenants", "again") >= Some(*again.start()));
    assert!(ended("Catalog.list_tenants", "ok") >= Some(1));
    assert_eq!(ended("Catalog.list_tenants", "refused"), Some(0));
    Ok(())
}

/// A machine whose reads of the control journal fail says "not ready" to the requests that
/// wait for them, and nothing from the state that it read before.
async fn no_majority(
    ctx: &SimContext,
    machines: &Machines,
    providers: &SimProviders,
    rpc: &RpcHandle<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let (nodes, up) = around_control(plan);
    let once = Patience {
        total: Some(Duration::ZERO),
        ..Patience::DEFAULT
    };
    let calls = |at, patience| Calls::new(providers.clone(), rpc.clone(), at, patience);
    let back = calls(nodes.clone(), once);
    let (one_try, calls) = (calls(vec![up], once), calls(vec![up], Patience::DEFAULT));
    let list = async |calls: &Calls<SimProviders>| {
        calls
            .catalog(|at| at.list_tenants(), &ListTenantsRequest::default())
            .await
    };
    // It read the control journal one time.
    while list(&calls).await.is_err() {
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
    let down = Life {
        fault: Some(Fault::Down),
        ..FIRST
    };
    for node in &nodes {
        machines.start(ctx, *node, down).await?;
    }
    for _ in 0..10 {
        let asked = ctx.time().now();
        // The network can refuse one try at once.
        let mut said = list(&one_try).await.err();
        while said == Some(CallError::NoAnswer) && ctx.time().now() < asked + READS_FAIL {
            ctx.time().sleep(POLL).await.map_err(failed)?;
            said = list(&one_try).await.err();
        }
        assert_eq!(said, Some(CallError::NotReady));
        let answered = ctx.time().now() < asked + READS_FAIL;
        assert!(answered, "the call ended with no answer");
    }
    let metrics = machines.with(&up.ip().to_string(), |one| Arc::clone(&one.metrics));
    counts_its_answers(ctx, rpc, up, &metrics).await?;
    // These answers need no read.
    let bad = calls.catalog(|at| at.open(), &OpenRequest::default()).await;
    assert_eq!(bad.err(), Some(CallError::Refused(Status::BadRequest)));
    let bad = calls.catalog(|at| at.list(), &ListRequest::default()).await;
    assert_eq!(bad.err(), Some(CallError::Refused(Status::BadRequest)));
    for node in &nodes {
        machines.start(ctx, *node, FIRST).await?;
    }
    // A machine that was down reads the control journal: it has its majority.
    let missing = async || {
        let said = list(&back).await.err();
        said.map(|error| format!("a machine that is back says: {error}"))
    };
    converges(ctx, missing).await?;
    let asked = ctx.time().now();
    assert!(list(&calls).await.is_ok(), "the machine reads again");
    let took = ctx.time().now().saturating_sub(asked);
    assert!(took < READS_AGAIN, "the machine reads again after {took:?}");
    Ok(())
}

/// The ids of the machines that the cell of `calls` knows.
async fn registered(calls: &Calls<SimProviders>) -> SimulationResult<Vec<u64>> {
    let request = MachinesRequest::default();
    let known = calls.catalog(|at| at.machines(), &request).await;
    let known = known.map_err(failed)?.machines;
    Ok(known.iter().map(|one| one.machine).collect())
}

/// A machine that is started for one cell enters no other one, and stops when it
/// finds only machines of another one.
async fn other_cell(
    ctx: &SimContext,
    machines: &Machines,
    calls: &Calls<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let (mine, other) = (plan.cell(), CellId(plan.cell().0 ^ 1));
    let refused = |finds| {
        Some(format!(
            "the machine is for the cell {other}, and {finds} the cell {mine}"
        ))
    };
    let life = |dir, cell| Life {
        dir,
        cell: Some(cell),
        ..FIRST
    };
    // It holds the plan already.
    machines.start(ctx, socket(1), life("first", other)).await?;
    let on_disk = refused("its disk is of");
    assert_eq!(machines.end(ctx, socket(1)).await?, on_disk);
    machines.start(ctx, socket(1), life("first", mine)).await?;

    // A new machine, with the addresses of the wrong cell.
    machines
        .start(ctx, socket(2), life("second", other))
        .await?;
    let found = refused("it finds");
    assert_eq!(machines.end(ctx, socket(2)).await?, found);
    let (new, _) = machines.found(ctx, socket(2)).await?;
    assert!(!registered(calls).await?.contains(&new.0));

    // The same disk, for the right cell.
    machines.start(ctx, socket(2), life("second", mine)).await?;
    assert_eq!(machines.end(ctx, socket(2)).await?, None);
    assert_eq!(calls.machine(socket(2)).await, Some(new));
    assert_eq!(calls.cell(), Some(mine));
    Ok(())
}

/// What the health of `machine` of `cell` says in its report.
async fn state(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    machine: SocketAddr,
    cell: u64,
) -> SimulationResult<Option<StateReport>> {
    let end = ctx.time().now() + NEVER;
    loop {
        let said = where_is(ctx, rpc, machine, |said| said.catalog.is_some()).await?;
        let at = said.catalog.expect("the loop waits for it");
        let catalog = CatalogClient::bind(&at, rpc).map_err(failed)?;
        let (service, request) = (catalog.report(), ReportRequest { cell });
        match service.try_get_reply(&request).await {
            Ok(reply) if reply.status() == Status::Done => return Ok(reply.state),
            said => {
                let why = || format!("{machine} never reports: {said:?}");
                wait_until(ctx, end, why).await?;
            }
        }
    }
}

/// A machine with no plan says that it waits for one: it has work left.
async fn waits_for_a_plan(ctx: &SimContext, rpc: &RpcHandle<SimProviders>) -> SimulationResult<()> {
    let said = state(ctx, rpc, socket(3), 0).await?;
    let said = said.expect("a machine says its state");
    assert_eq!(said.state(), PartState::Working, "{said:?}");
    let what: Vec<_> = said.open.iter().map(|open| open.what.as_str()).collect();
    assert_eq!(what, ["waits for a plan"], "{said:?}");
    Ok(())
}

/// Each machine of the cell of `plan` says that it is settled, and again after one
/// of them got a new disk.
async fn settles(
    ctx: &SimContext,
    machines: &Machines,
    rpc: &RpcHandle<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let cell = plan.cell().0;
    let all_settle = async || {
        for machine in (1..=MACHINES).map(socket) {
            let said = state(ctx, rpc, machine, cell).await;
            let said = match said {
                Ok(said) => said,
                Err(error) => return Some(format!("{error:?}")),
            };
            let is_settled = said
                .as_ref()
                .is_some_and(|one| one.state() == PartState::Settled);
            if !is_settled {
                return Some(format!("{machine} says {said:?}"));
            }
        }
        None
    };
    converges(ctx, all_settle).await?;
    let one = plan.machines()[plan
        .control()
        .nodes
        .members
        .values()
        .next()
        .expect("a node")];
    let new_disk = Life {
        dir: "second",
        ..FIRST
    };
    machines.start(ctx, one, new_disk).await?;
    machines.found(ctx, one).await?;
    let end = ctx.time().now() + NEVER;
    // The new machine is empty: the balancer of the cell waits until it answers for
    // long enough, and says so.
    let waits = async || {
        for machine in (1..=MACHINES).map(socket) {
            let said = state(ctx, rpc, machine, cell).await.ok().flatten();
            let open = said.iter().flat_map(|said| &said.open);
            let mut open = open.filter(|open| open.path.ends_with("/cell balancer"));
            if open.any(|open| open.what == "a move waits") {
                return None;
            }
        }
        Some("no balancer says that a move waits".to_owned())
    };
    converges_by(ctx, end, waits).await?;
    converges_by(ctx, end, all_settle).await
}

/// What `machine` says of its services, once that `is_enough`.
async fn where_is(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    machine: SocketAddr,
    is_enough: impl Fn(&WhereReply) -> bool,
) -> SimulationResult<WhereReply> {
    let at = BootstrapAddress::Resolved(machine);
    let target = WellKnownRef::<WhereIs>::new(at, WHERE_IS, AccessClass::Public);
    let calls = target.at(machine).bind(rpc);
    let end = ctx.time().now() + NEVER;
    loop {
        let said = calls.try_get_reply(&WhereRequest {});
        let said = said.await;
        if let Ok(said) = &said
            && is_enough(said)
        {
            return Ok(said.clone());
        }
        let why = || format!("{machine} never says enough of its services: {said:?}");
        wait_until(ctx, end, why).await?;
    }
}

/// What the register of `machine` answers to beat `number` of session 7 of
/// `cell`.
async fn beat(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    machine: SocketAddr,
    cell: u64,
    number: u64,
) -> SimulationResult<BeatReply> {
    let at = BootstrapAddress::Resolved(machine);
    let target = WellKnownRef::<Beat>::new(at, REGISTER, AccessClass::Public);
    let calls = target.at(machine).bind(rpc);
    let request = BeatRequest {
        cell,
        beat: Some(SessionBeat { session: 7, number }),
        ..BeatRequest::default()
    };
    let end = ctx.time().now() + NEVER;
    loop {
        let asked = calls.try_get_reply(&request);
        match asked.await {
            Ok(reply) => return Ok(reply),
            Err(error) => {
                let why = || format!("the register of {machine} never answers: {error:?}");
                wait_until(ctx, end, why).await?;
            }
        }
    }
}

/// A register keeps the highest beat, and says that it started again. One of a
/// machine with no plan takes nothing.
async fn register(
    ctx: &SimContext,
    machines: &Machines,
    rpc: &RpcHandle<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let (at, cell) = (socket(3), plan.cell().0);
    let held = |reply: &BeatReply| {
        let mut beats = reply.beats.iter();
        beats.find(|beat| beat.session == 7).map(|beat| beat.number)
    };
    for other in [0, cell ^ 1] {
        let reply = beat(ctx, rpc, at, other, 9).await?;
        assert_eq!(reply.status(), Status::OtherCell);
    }
    let first = beat(ctx, rpc, at, cell, 5).await?;
    assert_eq!((first.status(), held(&first)), (Status::Done, Some(5)));
    let late = beat(ctx, rpc, at, cell, 4).await?;
    assert_eq!((late.birth, held(&late)), (first.birth, Some(5)));
    machines.start(ctx, at, FIRST).await?;
    let end = ctx.time().now() + NEVER;
    let again = loop {
        // It reads its plan from the disk first.
        let reply = beat(ctx, rpc, at, cell, 1).await?;
        if reply.status() != Status::NotReady {
            break reply;
        }
        wait_until(ctx, end, || format!("the register of {at} is never ready")).await?;
    };
    assert_eq!((again.status(), held(&again)), (Status::Done, Some(1)));
    assert_ne!(again.birth, first.birth);
    let alone = Life {
        dir: "alone",
        others: false,
        ..FIRST
    };
    machines.start(ctx, at, alone).await?;
    let blank = beat(ctx, rpc, at, cell, 1).await?;
    assert_eq!((blank.status(), blank.birth), (Status::NotReady, 0));
    Ok(())
}

/// Sends the request to `$call` of the service that `$find` finds, until the
/// network carries it: a call for another cell gets [`Status::OtherCell`]. Each try
/// finds the service again, as a client does: a machine can still name the
/// controller of before a restart, and nobody answers at that address any more.
macro_rules! refused {
    ($ctx:ident, $find:expr => $call:ident, $request:expr) => {{
        let request = $request;
        let end = $ctx.time().now() + NEVER;
        let reply = loop {
            let service = $find.await?.$call();
            let asked = service.try_get_reply(&request);
            match asked.await {
                Ok(reply) => break reply,
                Err(error) => {
                    let why = || format!("{} is never answered: {error:?}", stringify!($call));
                    wait_until($ctx, end, why).await?;
                }
            }
        };
        assert_eq!(reply.status(), Status::OtherCell, stringify!($call));
    }};
}

/// The catalog that machine 3 serves.
async fn catalog(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
) -> SimulationResult<CatalogClient<SimProviders>> {
    let said = where_is(ctx, rpc, socket(3), |said| said.catalog.is_some()).await?;
    let at = said.catalog.expect("the loop waits for it");
    CatalogClient::bind(&at, rpc).map_err(failed)
}

/// The controller that machine 3 names.
async fn controller(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
) -> SimulationResult<CellControllerClient<SimProviders>> {
    let said = where_is(ctx, rpc, socket(3), |said| said.controller.is_some()).await?;
    let at = said.controller.expect("the loop waits for it");
    CellControllerClient::bind(&at, rpc).map_err(failed)
}

/// The controller refuses each call for `cell`, which is not its own.
async fn wrong_calls_of_the_controller(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    cell: u64,
) -> SimulationResult<()> {
    let tenant = || "intruder".to_owned();
    refused!(ctx, controller(ctx, rpc) => health, HealthRequest { cell });
    refused!(
        ctx,
        controller(ctx, rpc) => create_tenant,
        CreateTenantRequest {
            cell,
            name: tenant(),
            request: vec![7; 16]
        }
    );
    refused!(
        ctx,
        controller(ctx, rpc) => create_namespace,
        CreateNamespaceRequest {
            cell,
            name: tenant(),
            tenant: tenant(),
            request: vec![9; 16],
            position: None
        }
    );
    refused!(
        ctx,
        controller(ctx, rpc) => create,
        CreateRequest {
            cell,
            name: tenant(),
            tenant: tenant(),
            namespace: tenant(),
            request: vec![8; 16],
            position: None
        }
    );
    refused!(
        ctx,
        controller(ctx, rpc) => register,
        RegisterRequest {
            cell,
            machine: 9,
            socket: socket(9).to_string()
        }
    );
    Ok(())
}

/// Each call of a formed machine that carries another id, or none, gets
/// `OtherCell` and changes nothing. [`Calls`] sends no such call to a machine
/// that says its cell, so this one goes around it.
async fn wrong_calls(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    calls: &Calls<SimProviders>,
) -> SimulationResult<()> {
    let at = where_is(ctx, rpc, socket(3), |said| said.controller.is_some()).await?;
    let mine = at.cell.expect("a formed machine");
    assert_eq!(calls.cell(), Some(CellId(mine)));
    for cell in [0, mine ^ 1] {
        let tenant = || "intruder".to_owned();
        refused!(ctx, catalog(ctx, rpc) => plan, PlanRequest { cell });
        refused!(ctx, catalog(ctx, rpc) => report, ReportRequest { cell });
        refused!(ctx, catalog(ctx, rpc) => machines, MachinesRequest { cell });
        refused!(
            ctx,
            catalog(ctx, rpc) => open,
            OpenRequest {
                cell,
                tenant: tenant(),
                namespace: tenant(),
                name: tenant(),
                position: None,
                known: None
            }
        );
        refused!(
            ctx,
            catalog(ctx, rpc) => list,
            ListRequest {
                cell,
                tenant: tenant(),
                ..ListRequest::default()
            }
        );
        refused!(
            ctx,
            catalog(ctx, rpc) => list_namespaces,
            ListNamespacesRequest {
                cell,
                tenant: tenant(),
                ..ListNamespacesRequest::default()
            }
        );
        refused!(
            ctx,
            catalog(ctx, rpc) => list_tenants,
            ListTenantsRequest {
                cell,
                ..ListTenantsRequest::default()
            }
        );
        wrong_calls_of_the_controller(ctx, rpc, cell).await?;
    }
    let request = ListTenantsRequest::default();
    let tenants = calls.catalog(|at| at.list_tenants(), &request).await;
    let page = tenants.map_err(failed)?.page;
    assert!(page.iter().all(|one| one.of_paros), "{page:?}");
    assert!(!registered(calls).await?.contains(&9));
    Ok(())
}

/// What `machine` answers to a plan for the machines of `plan` in another cell.
async fn form(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    machine: SocketAddr,
    plan: &Plan,
) -> SimulationResult<Status> {
    let ids = CellIds {
        universe: plan.universe(),
        cell: CellId(plan.cell().0 ^ 1),
        tenant: TenantId(1),
        control: JournalId(1),
        election: JournalId(2),
    };
    let other = Plan::new(ids, plan.machines().clone(), plan.limits()).expect("a plan");
    let request = FormRequest {
        ticket: 1,
        plan: other.to_bytes(),
    };
    let end = ctx.time().now() + NEVER;
    loop {
        let said = where_is(ctx, rpc, machine, |_| true).await?;
        let at = said.formation.as_ref().expect("every machine has one");
        let service = FormationClient::bind(at, rpc).map_err(failed)?;
        let sent = service.form();
        let sent = sent.try_get_reply(&request);
        match sent.await {
            Ok(reply) => return Ok(reply.status()),
            Err(error) => {
                let why = || format!("{machine} never answers to a plan: {error:?}");
                wait_until(ctx, end, why).await?;
            }
        }
    }
}

/// `init` gives no plan to a machine that waits for a cell, nor to the machines
/// beside it.
async fn waits_for(
    ctx: &SimContext,
    machines: &Machines,
    rpc: &RpcHandle<SimProviders>,
    calls: &Calls<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let new = Life {
        dir: "third",
        ..FIRST
    };
    let waits = Life {
        cell: Some(plan.cell()),
        ..new
    };
    // No machine with a plan is left to learn it from.
    let down = Life {
        fault: Some(Fault::Down),
        ..FIRST
    };
    for n in 1..=MACHINES {
        machines.start(ctx, socket(n), down).await?;
    }
    for n in 1..=MACHINES {
        let life = if n == 3 { waits } else { new };
        machines.start(ctx, socket(n), life).await?;
    }
    let person = Person::default();
    // A new cell draws its own id.
    let formed = parosctl_init(ctx, &person, Some(plan.cell())).await;
    let why = InitError::NoSuchCell(plan.cell()).to_string();
    assert_eq!(formed.map_err(|error| error.to_string()), Err(why));
    let formed = parosctl_init(ctx, &person, None).await;
    let why = InitError::WaitsFor(socket(3), plan.cell()).to_string();
    assert_eq!(formed.map_err(|error| error.to_string()), Err(why));
    // `init` asked first. A machine also refuses the plan itself.
    assert_eq!(form(ctx, rpc, socket(3), plan).await?, Status::OtherCell);
    for n in 1..=MACHINES {
        let said = where_is(ctx, rpc, socket(n), |_| true).await?;
        assert_eq!(said.cell, None, "machine {n}");
    }
    // Its answer makes no fact of an id that only the caller said.
    let (providers, patience) = (calls.providers().clone(), calls.patience());
    let named = Calls::new(providers, rpc.clone(), vec![socket(1)], patience);
    named.keep_to(plan.cell()).expect("new calls have no cell");
    // The network can cut a connection, and then the caller asks again.
    let who = loop {
        match named.who(socket(1)).await {
            Who::Silent => {}
            who => break who,
        }
    };
    assert!(matches!(who, Who::Machine(_)), "{who:?}");
    assert!(calls.found_the_cell() && !named.found_the_cell());
    machines.start(ctx, socket(3), new).await?;
    parosctl_init(ctx, &person, None).await.map_err(failed)?;
    // The new cell is another one, and no id is wrong only a little.
    let formed = parosctl_init(ctx, &person, Some(plan.cell())).await;
    let said = formed
        .expect_err("the machines have another cell")
        .to_string();
    assert!(said.starts_with("the nodes are in the cell"), "{said}");
    assert!(!said.contains(&plan.cell().to_string()), "{said}");
    let said = calls
        .catalog(|at| at.machines(), &MachinesRequest::default())
        .await;
    assert!(matches!(said, Err(CallError::OtherCell(cell)) if cell != plan.cell()));
    Ok(())
}

fn run(case: Case) {
    let machines = Machines::default();
    let operated = machines.clone();
    let report = SimulationBuilder::new()
        .processes(usize::from(MACHINES), move || {
            Box::new(Machine(machines.clone()))
        })
        .workload(Operator(operated, case))
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty(),
        "a seed failed: {:?}",
        report.failure_causes
    );
}

#[test]
fn init_never_says_ready_for_a_cell_that_lost_a_quorum() {
    run(Case::LostDisks);
}

#[test]
fn init_says_ready_for_a_cell_that_healed() {
    run(Case::HealedCell);
}

#[test]
fn init_never_says_ready_for_a_cell_that_healed_by_half() {
    static HALVES: AtomicU32 = AtomicU32::new(0);
    // A race of the two moves decides it, and init is wrong in only some of the
    // cells that are half healed.
    for _ in 0..40 {
        run(Case::HalfHealedCell(&HALVES));
        if HALVES.load(Ordering::Relaxed) >= 8 {
            return;
        }
    }
    panic!("too few cells were half healed");
}

#[test]
fn init_never_says_ready_for_a_cell_that_lost_a_spare_in_force() {
    run(Case::LostSpare);
}

#[test]
fn a_machine_that_was_replaced_stops_when_its_old_disk_comes_back() {
    run(Case::OldDisk);
}

#[test]
fn a_wait_for_a_cell_that_never_heals_ends_with_what_it_misses() {
    run(Case::NeverHeals);
}

#[test]
fn a_machine_refuses_a_cell_with_other_write_limits() {
    run(Case::OtherLimits);
}

#[test]
fn a_machine_says_that_its_manifest_is_damaged_before_it_deletes_its_stores() {
    run(Case::DamagedManifest);
}

#[test]
fn a_machine_runs_after_a_stop_cut_the_deletion_of_a_store() {
    run(Case::CutDeletion);
}

#[test]
fn a_machine_says_not_ready_in_time_when_the_control_journal_has_no_majority() {
    run(Case::NoMajority);
}

#[test]
fn a_machine_and_a_call_for_another_cell_are_refused() {
    run(Case::OtherCell);
}

#[test]
fn a_register_says_that_it_started_again() {
    run(Case::Register);
}

#[test]
fn each_machine_says_that_it_is_settled_once_its_tasks_run() {
    run(Case::Settles);
}
