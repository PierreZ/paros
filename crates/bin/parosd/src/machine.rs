//! The machine: what one process of a cell does from its start to its end.
//!
//! ```text
//! open the manifest  -->  run the tasks that it names
//!                    -->  answer the calls of the cell
//!                    -->  no plan? ask the other machines for it
//!                    -->  read the control journal again and again, and run
//!                         the tasks that it books here
//! ```
//!
//! A machine starts what its own disk names, before it reads anything from
//! the cell. So a cell that restarts as a whole comes back.
//!
//! **Formatting.** The store of a task is formatted once in the life of a
//! machine: the machine formats it, writes that in its manifest, and only
//! then runs the task. After that it never formats it again. The stores of
//! the two journals of the cell are formatted when `cell init` gives the
//! plan, and only on a machine that the plan names by its id.
//!
//! **A machine that lost its disk** has a new id. It asks the other machines
//! for the plan, finds an older id at its own address, and answers that the
//! nodes of that id are lost. The controllers of the journals replace them
//! at once. The same holds for the journals that it finds booked on that id
//! in the control journal.
//!
//! It also runs the proxy leaders, the batchers and the unbatchers of that id
//! at once: they keep nothing on disk, and their journals call them at this
//! address. It does not wait for a controller, because the journal of the
//! election can be too slow without them to keep one. A node or a matchmaker
//! never runs so: the machine formats a store only for its own id.
//!
//! **One cell.** A machine is in the cell of its plan for ever. It serves only the
//! calls of the catalog and of the controller that carry the id of that cell
//! ([`answer::is_for`]), and each of its own calls to them carries it. A machine that was started with the id of a cell
//! ([`Settings::cell`]) takes no plan of another one.
//!
//! It then registers its new id with the controller of the cell, which gives
//! it new journals from there on. The old id is out of service for ever. When
//! the old disk comes back, its machine reads that and stops for good.
//!
//! **The controller.** Every machine that has the plan is a candidate for the
//! controller of the cell ([`crate::controller`]). The machine tells its
//! callers where the controller is, as its candidate read it in the journal
//! of the election. The candidate runs beside the loop that owns the manifest
//! (`candidate`), because that loop waits for the disk: a slow check of the
//! manifest or a slow new store must not cost the candidate its lease.
//!
//! **The register.** Every machine that has the plan answers the beats of the
//! candidates from its memory (`src/register.rs`), also beside that loop.
//!
//! **The report.** A machine says where its services are and what it does also beside that
//! loop (`src/shown.rs`): one that waits for its disk is not silent.
//!
//! **A replica that has another machine now** runs here from its old store until the new
//! one holds as much ([`paros_journal::task::run_replica`]). The machine then deletes that
//! store, and writes it in its manifest.
//!
//! **Nothing stops a task.** A read of the control journal that fails changes
//! nothing: the machine keeps the state that it has, and reads again
//! (`src/follow.rs`).

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt::{self, Write as _};
use std::io;
use std::mem;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures::FutureExt;
use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures::channel::oneshot;
use futures::future::{AbortHandle, Fuse, pending};
use futures::stream::{FuturesUnordered, StreamExt};
use moonpool_buggify::{buggify_named, hint};
use moonpool_core::{LocalStorageProvider, LocalTimeProvider, RandomProvider};
use moonpool_health::Health;
use moonpool_rpc::{IncomingRequest, RpcConfig, RpcDriver, RpcError, RpcHandle, RpcProviders};
use paros_client::election::{self, Leader};
use paros_client::{CallError, Calls, Patience, forming, rpc_config};
use paros_control::cell::health::TaskHealth;
use paros_control::cell::reign::Rules;
use paros_control::cell::{
    Cell, CellId, Description, IndexSeat, Manifest, News, Open, Plan, Start, Task, Work,
    WriteLimits, lost, open, stops, work,
};
use paros_journal::config::{Role, Tunables};
use paros_journal::task::{Policy, TaskError};
use paros_journal_moonpool::storage::{self, JournalConfig};
use paros_journal_moonpool::{Bounded, JournalRpc, SharedDisk};
use paros_metrics::Metrics;
use paros_protocol::{
    CatalogRequest, FormReply, FormRequest, FormationRequest, FormationServer, IdentifyReply,
    Status,
};
use paros_replicated_state_machine::FoldError;

use crate::controller::{Machinery, run_cell_controller};
use crate::copied::Copied;
use crate::decisions::Decisions;
use crate::disk::Disk;
use crate::events::{self, Ended};
use crate::follow::{Asked, follow};
use crate::helpers::Helpers;
use crate::join::{JoinError, Known};
use crate::load::Window;
use crate::metrics::{self, BEATS};
use crate::parked::Parked;
use crate::place::Maps;
use crate::shown::{self, Doors, Shown, Sources, State};
use crate::tasks::{Job, Runner};
use crate::watch::Watch;
use crate::{answer, copies, join, register};

/// How a machine runs.
#[derive(Clone, Debug)]
pub struct Settings {
    /// The address of its one network runtime. It never changes.
    pub socket: SocketAddr,
    /// The directory of its disk.
    pub dir: String,
    /// Other machines of the cell. A machine that lost its disk asks them
    /// for the plan.
    pub others: Vec<SocketAddr>,
    /// The one cell that the machine enters. With `None` it takes the plan of
    /// any cell.
    pub cell: Option<CellId>,
    /// The write limits of the cell: the network sizes its frames from
    /// them. The machine refuses a plan with other limits.
    pub limits: WriteLimits,
    /// The configuration of the network, apart from its frames.
    pub rpc: RpcConfig,
    /// How each store writes its files.
    pub store: JournalConfig,
    /// How a call to another machine is tried. It has a [`Patience::total`]: a machine with no
    /// plan then learns the cell again, and says when it waits for a cell that no machine
    /// is in.
    pub patience: Patience,
    /// The thresholds of the controllers of the journals.
    pub policy: Policy,
    /// The time between two checks of the manifest. On a slow disk it is longer:
    /// the machine rests from a check as a node rests from its scrub
    /// (`Tunables::rest_after`). Floor: above zero.
    pub scrub: Duration,
    /// The time between two reads of the control journal. Floor: above zero.
    pub follow: Duration,
    /// The times and the sizes of the election of the controller. Every
    /// machine of the cell uses the same ones. Floor of the lease: a term
    /// outlives one lost answer
    /// ([`election::Config::outlives`]).
    pub election: election::Config,
    /// The times of a reign of the controller.
    pub reign: Rules,
    /// The controller writes a checkpoint of the cell when this many records
    /// follow the end of the last one, and then truncates the control journal
    /// to the start of the new one.
    /// Floor: above zero.
    pub checkpoint_every: u64,
    /// After a checkpoint or a truncate that did not end well, the controller
    /// takes requests for this time before the next try. Floor: above two round
    /// trips to a machine, so a creation ends in it.
    pub truncate_again: Duration,
    /// The time between two asks of one machine by the health check of the
    /// controller. An ask that is open has no end.
    pub health: Duration,
    /// The cell gives the tasks of a silent machine to other machines
    /// ([`paros_control::cell::replace`]). `false`: the tasks wait for their machine.
    pub replaces: bool,
    /// The cell moves the tasks that keep nothing on disk, so that the machines carry the
    /// same ([`paros_control::cell::balance`]). `false`: only a heal moves a task.
    pub balances: bool,
    /// How long a request waits for a newer description of its journal before the
    /// machine answers with the one that it knows (`OpenRequest::known`). The machine
    /// does not hear that a client is gone, and one that is cut from the cell never has
    /// news, so no request waits for ever. `FoundationDB` does the same
    /// (`clusterOpenDatabase`). Floor: above zero, else each open journal asks without a
    /// rest.
    pub news: Duration,
    /// The newest map of the universe that the machine has. It starts with the one of its
    /// plan. Who learns a newer one in this process puts it here.
    pub maps: Maps,
}

impl Settings {
    /// A machine at `socket` with its disk in `dir`, and the default of
    /// everything else.
    #[must_use]
    pub fn new(socket: SocketAddr, dir: &str, others: Vec<SocketAddr>) -> Self {
        Self {
            socket,
            dir: dir.to_owned(),
            others,
            cell: None,
            limits: WriteLimits::DEFAULT,
            rpc: RpcConfig::default(),
            store: JournalConfig::default(),
            patience: Patience {
                total: Some(Duration::from_secs(30)),
                ..Patience::DEFAULT
            },
            policy: Policy {
                max_age: 8,
                silent_windows: 2,
                install_ticks: 20,
            },
            scrub: Duration::from_secs(10),
            follow: Duration::from_millis(500),
            election: election::Config::DEFAULT,
            reign: Rules::DEFAULT,
            checkpoint_every: 256,
            truncate_again: election::Config::DEFAULT.lease,
            health: Duration::from_secs(1),
            replaces: true,
            balances: true,
            news: Duration::from_secs(2),
            maps: Maps::default(),
        }
    }
}

/// With a fault point on, a new machine waits less than this number of times
/// [`Settings::follow`] before its first try to register.
const SLOW_REGISTER: u32 = 20;

/// Why a machine stopped.
#[derive(Debug)]
pub enum MachineError {
    /// The disk or the network failed, or the disk did not answer in time.
    /// The program ends the whole process and starts it again: a write that
    /// the disk still holds can land late, so nothing of this process may
    /// read the disk again.
    Failed(io::Error),
    /// A rule is broken: another start gives the same error.
    Broken(String),
}

impl fmt::Display for MachineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed(error) => write!(f, "the machine must restart: {error}"),
            Self::Broken(what) => f.write_str(what),
        }
    }
}

impl std::error::Error for MachineError {}

impl From<io::Error> for MachineError {
    fn from(error: io::Error) -> Self {
        if storage::refuses(&error) && !storage::is_damage(&error) {
            Self::Broken(error.to_string())
        } else {
            Self::Failed(error)
        }
    }
}

impl From<TaskError> for MachineError {
    fn from(error: TaskError) -> Self {
        match error {
            TaskError::Storage(error) => error.into(),
            TaskError::Network(error) => Self::Failed(error),
            other => Self::Broken(other.to_string()),
        }
    }
}

/// The fold of the control journal cannot go on: another start reads the same
/// records.
impl From<FoldError> for MachineError {
    fn from(error: FoldError) -> Self {
        let next = match error {
            FoldError::Unreadable { .. } => ". Start the version of parosd that wrote it",
            FoldError::NoCheckpointAtFloor { .. } => "",
        };
        Self::Broken(format!("the control journal: {error}{next}"))
    }
}

impl From<RpcError> for MachineError {
    fn from(error: RpcError) -> Self {
        Self::Failed(io::Error::other(error.to_string()))
    }
}

/// Runs the machine of `settings` until it must stop.
///
/// # Panics
///
/// The lease of [`Settings::election`] is below its floor.
pub async fn run<P: RpcProviders, W: Watch>(
    providers: P,
    settings: &Settings,
    watch: &W,
) -> MachineError {
    match Box::pin(life(providers, settings, watch)).await {
        Ok(never) => match never {},
        Err(error) => error,
    }
}

async fn life<P: RpcProviders, W: Watch>(
    providers: P,
    settings: &Settings,
    watch: &W,
) -> Result<Infallible, MachineError> {
    let tunables = settings.limits.tunables();
    assert!(
        settings.election.outlives(tunables.call_timeout),
        "the lease of the controller outlives a silent call of its journal"
    );
    let time = providers.time().clone();
    let storage = Bounded::new(providers.storage().clone(), time, tunables.storage_timeout);
    let opened = |machine, found| watch.opened(machine, found);
    let disk = Disk::open(storage.clone(), settings, providers.random(), opened).await?;
    let config = rpc_config(settings.limits, settings.rpc.clone());
    let at = settings.socket.to_string();
    let (driver, rpc) = RpcDriver::listen(providers.clone(), &at, config.clone()).await?;
    let journals = JournalRpc::register(&rpc, &config)?;
    let ((jobs, started), (tell_ended, ended_tasks)) = (unbounded(), unbounded());
    let (decisions, copied, helpers) = <(Decisions, Copied, Helpers)>::default();
    let (window, shown, health) = (Window::default(), Shown::default(), machine_health(&at));
    let runner = Runner {
        providers: providers.clone(),
        journals: journals.clone(),
        storage,
        dir: settings.dir.clone(),
        here: at,
        store: settings.store.clone(),
        disk: SharedDisk::default(),
        policy: settings.policy,
        watch,
        decisions: &decisions,
        copied: &copied,
        helpers: &helpers,
        ended: tell_ended,
    };
    let (calls, (lead, leaders)) = (calls(&providers, &rpc, settings), unbounded());
    let (doors, formation) = Doors::open(&rpc, leaders)?;
    let sources = Sources {
        machine: disk.manifest().machine(),
        shown: &shown,
        decisions: &decisions,
        copied: &copied,
        load: &window,
    };
    let machine = Machine {
        disk,
        shown: &shown,
        decisions: &decisions,
        copied: &copied,
        settings,
        health: &health,
        cell: None,
        jobs,
        running: BTreeMap::new(),
        unnamed: Vec::new(),
        ticket: None,
        tried: false,
    };
    let (driver, tasks) = (pin!(driver.run().fuse()), pin!(runner.run(started).fuse()));
    let on = Machinery {
        providers: &providers,
        rpc: &rpc,
        journals: &journals,
        calls: &calls,
        maps: &settings.maps,
        helpers: &helpers,
        settings,
        watch,
        health: &health,
    };
    let ((begin, formed), (others, catalog)) = (oneshot::channel(), unbounded());
    let inputs = Inputs {
        ended_tasks,
        begin,
        catalog,
        formation,
    };
    let answers = pin!(shown::run(&on, &sources, doors, others).fuse());
    let candidate = pin!(candidate(&on, formed, lead).fuse());
    let served = pin!(machine.serve(&on, inputs).fuse());
    let sampled = pin!(
        metrics::sample(
            &providers,
            &settings.dir,
            || journals.traffic(),
            watch.metrics(),
            &window,
        )
        .fuse()
    );
    let register = pin!(register::run(&on).fuse());
    let (mut driver, mut tasks, mut candidate) = (driver, tasks, candidate);
    let (mut register, mut served, mut sampled, mut answers) = (register, served, sampled, answers);
    futures::select_biased! {
        error = driver => Err(MachineError::Failed(error)),
        error = tasks => Err(error),
        error = register => Err(error),
        error = answers => Err(error),
        error = candidate => Err(error),
        ended = served => ended,
        never = sampled => match never {},
    }
}

/// What a candidate starts from: the plan, and the newest descriptions of the two journals of the cell.
type Formed = (Plan, [Description; 2]);

/// The candidate of the machine, from the moment that the machine has a plan and
/// started the tasks that it knew then. After that it awaits nothing of the disk of
/// the machine.
async fn candidate<P: RpcProviders, W: Watch>(
    on: &Machinery<'_, P, W>,
    formed: oneshot::Receiver<Formed>,
    leaders: UnboundedSender<Option<Leader>>,
) -> MachineError {
    let Ok((plan, journals)) = formed.await else {
        // The loop of the machine ended, and says why.
        return pending().await;
    };
    run_cell_controller(on, &plan, journals, leaders).await
}

/// How the loop of a machine meets what runs beside it.
struct Inputs<'a, P: RpcProviders, W: Watch> {
    /// The tasks that ended, and why.
    ended_tasks: UnboundedReceiver<(Task, Ended)>,
    /// Starts the candidate.
    begin: oneshot::Sender<Formed>,
    /// The requests of the catalog that wait for the loop.
    catalog: UnboundedReceiver<Asked<'a, P::Time, W::Metrics>>,
    formation: FormationServer,
}

/// New calls to the other machines of `settings`, which know no cell yet.
fn calls<P: RpcProviders>(providers: &P, rpc: &RpcHandle<P>, settings: &Settings) -> Calls<P> {
    let others = settings.others.clone();
    Calls::new(providers.clone(), rpc.clone(), others, settings.patience)
}

/// A task that runs.
struct Running {
    health: TaskHealth,
    /// The generation of its place, as the task knows it.
    generation: u64,
    stop: AbortHandle,
}

/// The part of a machine that owns its manifest.
struct Machine<'a, S: LocalStorageProvider> {
    disk: Disk<S>,
    /// What the calls that do not wait for the loop answer from.
    shown: &'a Shown,
    /// The controllers of the journals fill it.
    decisions: &'a Decisions,
    /// The replicas fill it.
    copied: &'a Copied,
    settings: &'a Settings,
    /// The top of the health of the machine: what the machine itself still has to do.
    health: &'a Health,
    /// The state of the cell at the last whole read of the control journal.
    cell: Option<Cell>,
    jobs: UnboundedSender<Job>,
    /// The tasks that run, and the lost nodes that this machine answers for.
    running: BTreeMap<Task, Running>,
    /// The tasks that run for a journal whose name the machine did not read
    /// yet: the log does not have them.
    unnamed: Vec<Task>,
    /// The ticket of the last answer to `identify`.
    ticket: Option<u64>,
    /// It tried to register since its start.
    tried: bool,
}

impl<S: LocalStorageProvider> Machine<'_, S> {
    /// Checks the manifest. Answers how long the machine rests before the next
    /// check.
    async fn check<P: RpcProviders>(&mut self, providers: &P) -> Result<Duration, MachineError> {
        let start = providers.time().now();
        self.disk.scrub().await?;
        let took = providers.time().now().saturating_sub(start);
        Ok(rest(self.settings.scrub, took))
    }

    async fn serve<'c, P: RpcProviders, W: Watch>(
        mut self,
        on: &Machinery<'c, P, W>,
        inputs: Inputs<'c, P, W>,
    ) -> Result<Infallible, MachineError> {
        let (providers, numbers) = (on.providers, on.watch.metrics());
        let Inputs {
            mut ended_tasks,
            begin,
            mut catalog,
            mut formation,
        } = inputs;
        metrics::starts(numbers);
        self.start(on).await?;
        let gone = || MachineError::Failed(io::Error::other("the network stopped"));
        let mut learning = FuturesUnordered::new();
        let mut registering = FuturesUnordered::new();
        let mut is_registered = false;
        let scrub = self.settings.scrub;
        let mut checked = pin!(providers.time().sleep(scrub).fuse());
        let (tell, mut read) = unbounded();
        // The requests that wait for a new read. The reader takes them.
        let (ask, requests) = unbounded();
        let mut waits_for_plan = Some((requests, begin));
        let mut following = Fuse::terminated();
        let mut parked = Parked::new();
        // The last turn only answered a request: the state of the machine is the same.
        let mut answered = false;
        loop {
            BEATS.add(numbers, [], 1);
            self.show(!mem::take(&mut answered));
            let manifest = self.disk.manifest();
            if waits_for_plan.is_some()
                && let (Some(plan), Some(journals)) = (manifest.plan(), manifest.cell_journals())
                && let Some((requests, begin)) = waits_for_plan.take()
            {
                on.maps.begin(plan);
                let follow = follow(
                    on,
                    Cell::formed(plan),
                    journals[0].clone(),
                    tell.clone(),
                    requests,
                );
                following = Box::pin(follow).fuse();
                // The candidate runs as long as the machine.
                let _ = begin.send((plan.clone(), journals));
            }
            if self.disk.manifest().plan().is_none() && learning.is_empty() {
                learning.push(learn(self.new_calls(on), self.ticket));
            }
            if self.is_new()? && !is_registered && registering.is_empty() {
                registering.push(self.register(on));
            }
            futures::select_biased! {
                request = formation.next().fuse() => {
                    self.formation(on, request.ok_or_else(gone)?).await?;
                }
                asked = catalog.select_next_some() => {
                    if answer::waits_for_news(self.cell.as_ref(), &asked.1) {
                        parked.hold(asked, providers.time().sleep(self.settings.news));
                    } else {
                        self.answer(asked, on.maps, &ask);
                    }
                    answered = true;
                }
                asked = parked.over().fuse() => {
                    self.answer(asked, on.maps, &ask);
                    answered = true;
                }
                (ticket, known) = learning.select_next_some() => match known {
                    Ok(known) => self.join(ticket, known, on).await?,
                    // It asks again.
                    Err(error) => self.finds(error)?,
                },
                done = registering.select_next_some() => is_registered = is_taken(done)?,
                cell = read.select_next_some() => {
                    metrics::read(numbers, &cell);
                    self.take(cell, on).await?;
                    for asked in parked.ready(self.cell.as_ref()) {
                        self.answer(asked, on.maps, &ask);
                    }
                }
                (task, why) = ended_tasks.select_next_some() => self.ended(task, why, on).await?,
                error = following => return Err(error),
                _ = checked => {
                    let next = self.check(providers).await?;
                    checked.set(providers.time().sleep(next).fuse());
                }
            }
        }
    }

    /// Shows the state of the machine to the calls that do not wait for this loop, and
    /// says in its health what it still has to do, when it `may_change`: [`open`] reads
    /// every journal of the cell, and an answer to a request changes nothing.
    fn show(&self, may_change: bool) {
        let tasks = self.running.iter();
        let tasks: BTreeMap<_, _> = tasks.map(|(task, one)| (*task, one.health)).collect();
        let manifest = self.disk.manifest();
        let cell = self.cell.as_ref();
        if may_change {
            self.tell(manifest, cell, &tasks);
        }
        self.shown.show(State {
            cell: self.cell_id(),
            position: cell.map(Cell::position),
            tasks,
        });
    }

    /// Says in the health of the machine what it still has to do, when it runs `tasks`.
    fn tell(&self, manifest: &Manifest, cell: Option<&Cell>, tasks: &BTreeMap<Task, TaskHealth>) {
        match open(manifest, cell, tasks) {
            None => self.health.settled(),
            Some(Open::NoPlan) => self
                .health
                .working("waits for a plan", "no cell took it yet"),
            Some(Open::NotRead) => {
                let detail = "its first whole read did not end yet";
                self.health.working("reads the control journal", detail);
            }
            Some(Open::NotTaken) => {
                let detail = "the controller did not take this machine yet";
                self.health.working("joins the cell", detail);
            }
            Some(Open::Stopped(stopped)) => {
                let detail = listed(manifest, cell, &stopped);
                self.health.working("a booked task does not run", detail);
            }
            Some(Open::Leaves(retired)) => {
                let detail = listed(manifest, cell, &retired);
                self.health.working("a retired task leaves", detail);
            }
            Some(Open::HandsOver(formers)) => {
                let detail = listed(manifest, cell, &formers);
                self.health
                    .working("a replica hands over its place", detail);
            }
        }
    }

    /// `task` of this machine ended, because of `why`.
    async fn ended<P: RpcProviders, W: Watch>(
        &mut self,
        task: Task,
        why: Ended,
        on: &Machinery<'_, P, W>,
    ) -> Result<(), MachineError> {
        events::ended(self.disk.manifest(), self.cell.as_ref(), task, why);
        if matches!(why, Ended::Lost | Ended::Damaged)
            && let Some(running) = self.running.get_mut(&task)
        {
            running.health = TaskHealth::Lost;
        }
        match why {
            Ended::Retired => {
                if let Some(running) = self.running.get_mut(&task) {
                    running.health = TaskHealth::Retired;
                }
            }
            Ended::Withdrawn => drop(self.running.remove(&task)),
            _ => {}
        }
        if matches!(why, Ended::Retired | Ended::Withdrawn) {
            // The cell can have withdrawn it before it ended.
            self.delete_withdrawn(on.watch).await?;
        }
        if matches!((why, task.role), (Ended::Left { .. }, Role::Replica(_))) {
            self.running.remove(&task);
            self.copied.forget(task);
            let work = work(self.disk.manifest(), self.cell.as_ref());
            // The place can be here again: the replica then goes on from its store.
            let is_former = |work: &Work| work.start == Start::Former;
            if work.get(&task).is_some_and(is_former) {
                on.watch.leaves(task);
                self.disk.leave(task).await?;
            }
            self.start(on).await?;
        }
        Ok(())
    }

    /// Answers `request`, or gives it to the reader of the control journal, which
    /// takes the requests of `ask`.
    fn answer<'c, T: LocalTimeProvider, M: Metrics>(
        &self,
        (caller, request): Asked<'c, T, M>,
        maps: &Maps,
        ask: &UnboundedSender<Asked<'c, T, M>>,
    ) {
        let newest = maps.newest();
        let served = answer::catalog_of(self.cell_id(), newest.as_deref(), request, caller);
        let Some((caller, request)) = served else {
            return;
        };
        match (self.cell.as_ref(), request) {
            (_, CatalogRequest::Map(IncomingRequest { reply, .. })) => {
                caller.gets(reply, &answer::map(newest.as_deref()));
            }
            // The reader runs as long as the machine.
            (Some(cell), request) if !answer::is_enough(cell, &request) => {
                let _ = ask.unbounded_send((caller, request));
            }
            (cell, request) => {
                answer::catalog(cell, Some(self.disk.manifest()), request, caller);
            }
        }
    }

    /// Answers a request of `cell init`, or of a machine that learns the plan.
    async fn formation<P: RpcProviders, W: Watch>(
        &mut self,
        on: &Machinery<'_, P, W>,
        request: FormationRequest,
    ) -> Result<(), MachineError> {
        let caller = on.caller_of(&request);
        match request {
            FormationRequest::Identify(asked) => {
                let ticket = on.providers.random().random();
                caller.gets(asked.reply, &self.identify(ticket));
            }
            FormationRequest::Form(asked) => {
                let status = self.form(&asked.request).await?.into();
                // The answer says that the stores are formatted.
                self.start(on).await?;
                caller.gets(asked.reply, &FormReply { status });
            }
        }
        Ok(())
    }

    /// Who the machine is. Its answer carries `ticket`, a new one.
    fn identify(&mut self, ticket: u64) -> IdentifyReply {
        self.ticket = Some(ticket);
        let manifest = self.disk.manifest();
        IdentifyReply {
            machine: manifest.machine().0,
            ticket,
            plan: manifest.plan().map(Plan::to_bytes),
            waits_for: self.settings.cell.map(|cell| cell.0),
        }
    }

    /// The plan of `request`, which `cell init` sent. The plan is on the disk
    /// before the answer leaves.
    async fn form(&mut self, request: &FormRequest) -> Result<Status, MachineError> {
        let plan = Plan::from_bytes(&request.plan);
        let Some(plan) = plan.filter(|plan| plan.limits() == self.settings.limits) else {
            return Ok(Status::BadRequest);
        };
        let manifest = self.disk.manifest();
        if let Some(held) = manifest.plan() {
            let same = *held == plan;
            return Ok(if same {
                Status::Done
            } else {
                Status::OtherCell
            });
        }
        if let Some(mine) = self.settings.cell.filter(|cell| *cell != plan.cell()) {
            tracing::warn!(
                "refused the plan of the new cell {} from `parosctl cell init`: \
                 this machine waits for the cell {mine}",
                plan.cell()
            );
            return Ok(Status::OtherCell);
        }
        if self.ticket != Some(request.ticket) || !self.is_named(&plan) {
            return Ok(Status::NotReady);
        }
        self.disk.take(plan).await?;
        let cell = self.cell_id().expect("the plan is on the disk");
        tracing::info!("took the plan of the new cell {cell} from `parosctl cell init`");
        Ok(Status::Done)
    }

    /// Takes the plan that another machine gave, after an ask that began
    /// when `ticket` was the last one.
    ///
    /// `cell init` may have asked this machine since, and found no plan. It
    /// can then give another plan to the cell, so the machine asks again. A
    /// plan that names this machine comes from `cell init` alone.
    ///
    /// The newest descriptions of the journals of the cell go on the disk
    /// first: with the plan alone, a machine never asks again.
    async fn join<P: RpcProviders, W: Watch>(
        &mut self,
        ticket: Option<u64>,
        known: Known,
        on: &Machinery<'_, P, W>,
    ) -> Result<(), MachineError> {
        let Known { plan, journals } = known;
        let held = self.disk.manifest().plan().is_some();
        if !held && ticket == self.ticket && !self.is_named(&plan) {
            self.fits(&plan)?;
            for journal in journals {
                self.disk.grew(journal).await?;
            }
            let cell = plan.cell();
            self.disk.take(plan).await?;
            tracing::info!("took the plan of the cell {cell} from another machine");
            self.start(on).await?;
        }
        Ok(())
    }

    /// The control journal says `cell`. A machine that was replaced starts
    /// nothing more.
    async fn take<P: RpcProviders, W: Watch>(
        &mut self,
        cell: Cell,
        on: &Machinery<'_, P, W>,
    ) -> Result<(), MachineError> {
        if let Some(id) = self.cell_id() {
            on.maps.moved(id, cell.machines());
        }
        let news = self.disk.manifest().news(&cell);
        self.cell = Some(cell);
        self.is_new()?;
        // Before anything that waits for the disk.
        self.moves(&news, on);
        for journal in news {
            self.disk.grew(journal.now).await?;
        }
        self.start(on).await
    }

    /// Tells everything that runs where the tasks with an index of the journals of the
    /// machine are, stops the helpers that have another place now, and starts those that have
    /// theirs here. A helper keeps nothing on disk, so it does not wait for the
    /// manifest. The journal of an inherited helper is not in `news`.
    fn moves<P: RpcProviders, W: Watch>(&mut self, news: &[News], on: &Machinery<'_, P, W>) {
        for journal in news {
            on.helpers.tell(&journal.now);
        }
        let manifest = self.disk.manifest();
        let work = work(manifest, self.cell.as_ref());
        let journals: BTreeMap<_, _> = work
            .iter()
            .map(|(task, work)| ((task.tenant, task.journal), &work.journal))
            .collect();
        for journal in journals.into_values() {
            on.helpers.tell(journal);
        }
        let lost = lost(manifest, self.cell.as_ref());
        let mut stopped = Vec::new();
        self.running.retain(|task, one| {
            if !stops(&work, &lost, task, one.generation) {
                return true;
            }
            one.stop.abort();
            // A node or a matchmaker stays until it ended: its store waits for that.
            let waits = matches!(task.role, Role::Node(_) | Role::Matchmaker(_));
            if !waits {
                stopped.push(*task);
            }
            waits
        });
        for task in stopped {
            self.decisions.forget(task);
            self.unnamed.retain(|one| *one != task);
            metrics::ended(on.watch.metrics(), task.role.name(), Ended::Moved);
            events::ended(manifest, self.cell.as_ref(), task, Ended::Moved);
        }
        let here = manifest.socket().to_string();
        for journal in news {
            for task in journal.left() {
                copies::lost(task, &journal.before, &here);
            }
        }
        let is_helper = |task: &Task| {
            let seat = IndexSeat::of(task.role);
            seat.is_some_and(|seat| seat.role.keeps_nothing())
        };
        for (task, work) in work.into_iter().filter(|(task, _)| is_helper(task)) {
            if !self.running.contains_key(&task) {
                self.run(task, work.journal, false);
                self.unnamed.push(task);
            }
        }
    }

    /// Whether the cell does not know this machine yet.
    ///
    /// # Errors
    ///
    /// Another machine took its address, or it runs at another address than
    /// the one that it registered: another start changes nothing.
    fn is_new(&self) -> Result<bool, MachineError> {
        let Some(cell) = &self.cell else {
            return Ok(false);
        };
        let manifest = self.disk.manifest();
        let joins = cell.join(manifest.machine(), manifest.socket());
        joins
            .map(|command| command.is_some())
            .map_err(|refusal| MachineError::Broken(refusal.to_string()))
    }

    /// Registers this machine with the controller. After a call with no
    /// answer to use, it waits before it ends: the machine then tries again.
    fn register<'c, P: RpcProviders, W>(
        &mut self,
        on: &'c Machinery<'_, P, W>,
    ) -> impl Future<Output = Result<(), JoinError>> + use<'c, P, W, S> {
        let manifest = self.disk.manifest();
        let (machine, socket) = (manifest.machine(), manifest.socket());
        let is_first = !mem::replace(&mut self.tried, true);
        if is_first {
            events::registers();
        }
        async move {
            if is_first && buggify_named!("parosd: a new machine is slow to register", 0.5) {
                let turns = on.providers.random().random_range(1..SLOW_REGISTER);
                let _ = on.providers.time().sleep(turns * on.settings.follow).await;
            }
            let done = join::register(on.calls, machine, socket).await;
            if matches!(done, Err(JoinError::Call(_))) {
                // It fails only when the network stopped, which ends the
                // machine.
                let _ = on.providers.time().sleep(on.settings.follow).await;
            }
            done
        }
    }

    /// The cell of the machine, once it has a plan.
    fn cell_id(&self) -> Option<CellId> {
        self.disk.manifest().plan().map(Plan::cell)
    }

    /// The calls of a machine with no plan. Each try learns the cell again,
    /// because `cell init` can give the machine to another cell meanwhile.
    fn new_calls<P: RpcProviders, W>(&self, on: &Machinery<'_, P, W>) -> Calls<P> {
        let calls = calls(on.providers, on.rpc, self.settings);
        if let Some(cell) = self.settings.cell {
            calls.keep_to(cell).expect("new calls have no cell");
        }
        calls
    }

    /// The other machines gave no plan. A machine for one cell stops when each of
    /// them is in another one: the flags are wrong. When some are silent, they can
    /// be the right ones, so it goes on.
    fn finds(&self, error: CallError) -> Result<(), MachineError> {
        let (Some(mine), None) = (self.settings.cell, self.cell_id()) else {
            return Ok(());
        };
        match error {
            CallError::OtherCell(other) => Err(MachineError::Broken(format!(
                "the machine is for the cell {mine}, and it finds the cell {other}"
            ))),
            CallError::NoneOfCell(other) => {
                tracing::warn!(
                    "waits for a machine of the cell {mine}. One that answers is in the cell {other}"
                );
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// The machine may be in the cell of `plan`: it was not started for another
    /// one, and its network carries the writes of the cell.
    fn fits(&self, plan: &Plan) -> Result<(), MachineError> {
        if let Some(mine) = self.settings.cell.filter(|cell| *cell != plan.cell()) {
            return Err(MachineError::Broken(format!(
                "the machine is for the cell {mine}, and its disk is of the cell {}",
                plan.cell()
            )));
        }
        if plan.limits() == self.settings.limits {
            return Ok(());
        }
        let what = "the machine runs with other write limits than its cell";
        Err(MachineError::Broken(what.to_owned()))
    }

    /// Whether `plan` names this life of the machine.
    fn is_named(&self, plan: &Plan) -> bool {
        let manifest = self.disk.manifest();
        plan.machines().get(&manifest.machine()) == Some(&manifest.socket())
    }

    /// Deletes the stores of the nodes and matchmakers that the cell withdrew. One that still runs stops
    /// first ([`Machine::moves`]), and [`Machine::ended`] comes back here.
    async fn delete_withdrawn(&mut self, watch: &impl Watch) -> Result<(), MachineError> {
        let here = self.settings.socket.to_string();
        for task in self.disk.manifest().withdrawn(self.cell.as_ref()) {
            let running = self.running.get(&task);
            if running.is_some_and(|one| one.health != TaskHealth::Retired) {
                continue;
            }
            self.running.remove(&task);
            // No copy of a shard is there any more.
            copies::lost(task, &self.disk.manifest().tasks()[&task], &here);
            watch.leaves(task);
            events::deletes(self.disk.manifest(), self.cell.as_ref(), task);
            self.disk.leave(task).await?;
            hint!("parosd: a machine deleted the store of a withdrawn task").await;
        }
        Ok(())
    }

    /// Starts every task that does not run yet. The calls of `on` are for the cell of the
    /// plan from here on: the register of the election answers before the stores are made.
    async fn start<P: RpcProviders, W: Watch>(
        &mut self,
        on: &Machinery<'_, P, W>,
    ) -> Result<(), MachineError> {
        self.delete_withdrawn(on.watch).await?;
        let manifest = self.disk.manifest();
        if let Some(plan) = manifest.plan() {
            self.fits(plan)?;
            on.calls
                .keep_to(plan.cell())
                .expect("a machine is in one cell for ever");
            forming::took(plan, manifest.socket());
        }
        // Before a new task runs at the address of a lost one.
        let lost = lost(self.disk.manifest(), self.cell.as_ref());
        let here = self.settings.socket.to_string();
        for (task, journal) in &lost {
            copies::lost(*task, journal, &here);
        }
        let mut started = std::mem::take(&mut self.unnamed);
        // A task that needs no new store does not wait for the disk.
        let work = work(self.disk.manifest(), self.cell.as_ref());
        let (first, ready): (Vec<_>, Vec<_>) = work
            .into_iter()
            .partition(|(_, work)| work.start == Start::First);
        for (task, work) in ready.into_iter().chain(first) {
            // A helper can run already when the manifest gets it.
            if work.start == Start::First {
                self.show(true);
                assert!(
                    !self.running.contains_key(&task) || !has_store(task.role),
                    "a store is formatted while its task runs"
                );
                self.disk.format(task, work.journal.clone()).await?;
            }
            if self.running.contains_key(&task) {
                continue;
            }
            copies::runs(task, &work.journal);
            self.run(task, work.journal, false);
            started.push(task);
        }
        self.unnamed = events::starts(self.disk.manifest(), self.cell.as_ref(), started, false);
        let manifest = self.disk.manifest();
        for journal in manifest.whole_journals() {
            forming::formatted(journal, manifest.socket());
        }
        let mut answered = Vec::new();
        let voters = lost.into_iter();
        let voters =
            voters.filter(|(task, _)| matches!(task.role, Role::Node(_) | Role::Matchmaker(_)));
        for (task, journal) in voters {
            if !self.running.contains_key(&task) {
                self.run(task, journal, true);
                answered.push(task);
            }
        }
        events::starts(self.disk.manifest(), self.cell.as_ref(), answered, true);
        Ok(())
    }

    fn run(&mut self, task: Task, journal: Description, lost: bool) {
        let health = if lost {
            TaskHealth::Lost
        } else {
            TaskHealth::Runs
        };
        let (stop, stopped) = AbortHandle::new_pair();
        let running = Running {
            health,
            generation: journal.generation(task.role),
            stop,
        };
        let on = self.disk.manifest().machine();
        self.running.insert(task, running);
        // The runner takes the jobs as long as the machine runs.
        let _ = self.jobs.unbounded_send(Job {
            task,
            journal,
            lost,
            on,
            stop: stopped,
        });
    }
}

/// `tasks` of the machine of `manifest`, each with the name of its journal in `cell`, for
/// a person: the first ones and how many more.
fn listed(manifest: &Manifest, cell: Option<&Cell>, tasks: &[Task]) -> String {
    let named = tasks.iter().take(LISTED).map(|task| {
        let journal = events::journal(manifest, cell, *task);
        let journal = journal.unwrap_or_else(|| "a journal whose name it did not read yet".into());
        format!("the {} of {journal}", task.role.name())
    });
    let mut text = named.collect::<Vec<_>>().join(", ");
    if tasks.len() > LISTED {
        let _ = write!(text, " and {} more", tasks.len() - LISTED);
    }
    text
}

/// How many tasks the health of a machine names in one detail.
const LISTED: usize = 3;

/// The top of the health of the machine at `socket`.
fn machine_health(socket: &str) -> Health {
    Health::new(format!("machine {socket}"))
}

/// Whether a task of `role` keeps a store on the disk of its machine.
fn has_store(role: Role) -> bool {
    match role {
        Role::Node(_) | Role::Matchmaker(_) | Role::Replica(_) => true,
        Role::Controller(_) | Role::Batcher(_) | Role::Unbatcher(_) | Role::ProxyLeader(_) => false,
    }
}

/// Whether the controller took a registration that ended so.
///
/// # Errors
///
/// It refused the machine for good.
fn is_taken(done: Result<(), JoinError>) -> Result<bool, MachineError> {
    match done {
        Ok(()) => {
            events::registered();
            Ok(true)
        }
        // The controller did not take it yet.
        Err(JoinError::Call(error)) => {
            if let CallError::OtherCell(_) | CallError::NoneOfCell(_) = error {
                tracing::warn!("cannot register in the cell: {error}");
            }
            Ok(false)
        }
        Err(error) => Err(MachineError::Broken(error.to_string())),
    }
}

/// Asks the other machines for what they know of the cell. Answers `ticket`
/// with it.
async fn learn<P: RpcProviders>(
    calls: Calls<P>,
    ticket: Option<u64>,
) -> (Option<u64>, Result<Known, CallError>) {
    (ticket, join::known(&calls).await)
}

/// The time to the next check of the manifest, after one that waited `took`
/// for the disk. The nodes and the replicas of every journal of the machine
/// write to the same disk.
fn rest(scrub: Duration, took: Duration) -> Duration {
    scrub.max(Tunables::DEFAULT.rest_after(took, 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A check of a fast disk keeps the pace of the settings. One that waited
    /// long for its disk leaves the disk to the journals for longer.
    #[test]
    fn the_machine_rests_from_a_slow_check_of_its_manifest() {
        let scrub = Duration::from_secs(2);
        assert_eq!(rest(scrub, Duration::from_millis(10)), scrub);
        let slow = Duration::from_millis(400);
        assert_eq!(rest(scrub, slow), Duration::from_secs(6));
        let most = Tunables::DEFAULT.scrub_rest_most;
        assert_eq!(rest(scrub, Duration::from_mins(1)), most);
    }
}
