//! The program of a run. It forms the cell, creates journals in it and writes
//! to all of them, then reads everything back once the faults stop.
//!
//! **`cell init`.** The program runs it until it ends. On a share of the
//! tries it stops the run at a random moment, or lets two runs go at the same
//! time. On half of the seeds it also tries before the first reboot, else a
//! seed whose machines are often down would write only in the quiet tail. It
//! then also creates a journal, which the run uses from its start. The disks already fail then, so this try has a time limit too.
//!
//! **While the faults run.** A [`Creator`] asks the controller of the cell for
//! tenants and journals. Late calls `register` arrive for machines that lost
//! their disk. The clients of a [`Chain`] open each created
//! journal by its name and use it. A reader reads each journal. A person runs
//! `status`, and `cell init` again. The seed draws how much work the cell does.
//! `run` tries each operation again until the cell did all of it. The faults run
//! beside it, up to a cap, so the cell can always end its work. A run that does
//! not end it is red, and names what is left.
//!
//! **The quiet tail.** The program waits until each journal settles (the judge of the quiet tail of
//! journal-sim). Every machine is then in service. It writes to each journal and
//! reads it whole. A client that has only the name of a created journal reads it
//! too. The program creates the second journal on the seeds where `run` asks for
//! one, and then a second client asks for the name of a journal. One
//! controller must then stay, and the control journal must get shorter. Each
//! machine must then give the same plan and the same journals. After these judges,
//! one machine stops and starts again, so it reads a control journal that starts at
//! a checkpoint, and the cell must come back to the same. The health check of the controller must then say which machines
//! answer, with one machine down on some seeds. When that machine stops, the
//! program runs `status` until it shows the stop.
//!
//! **In waves.** The faults of a run in [`waves`] come in two windows with a
//! gap between them. The program goes on with `cell init` in the gap, its
//! writers are slower there, and the quiet tail runs inside `run`, after the
//! last window.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::mem;
use std::net::SocketAddr;
use std::pin::pin;
use std::slice;
use std::time::Duration;

use async_trait::async_trait;
use futures::channel::mpsc::{UnboundedReceiver, unbounded};
use futures::future::{self, BoxFuture, Either};
use futures::lock::Mutex;
use futures::stream::{FuturesUnordered, StreamExt};
use journal_sim::event::{AcceptorId, Event, MatchmakerRef, Registry, Stamped};
use journal_sim::judge::{Judge, settle::Settle};
use journal_sim::level::Level;
use journal_sim::under_test::{matchmaker_task, node_task};
use moonpool_rpc::{RpcConfig, RpcDriver, RpcHandle};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationError, SimulationResult, TimeProvider,
    Workload, chaos_ended_at, in_chaos,
};
use paros_client::election::command::{Command::Resign, Session};
use paros_client::{
    CallError as CallsError, Calls, Client, ClientError, Formed, InitError, JournalHandle,
    ListedTenant, Patience, Universe, forming, rpc_config,
};
use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, JournalView, LeaderUuid, Seq};
use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
use paros_control::cell::{
    Booking, Cell, CellIds, Description, IndexRole, MachineId, NamespaceName, NamespacePath, Plan,
    Shape, Task,
};
use paros_journal::config::{JournalConfig, Role};
use paros_journal::handle::{CallError, Handle};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, address};
use paros_protocol::{Health, HealthRequest, OpenRequest};
use paros_replicated_state_machine::journal::Page;
use paros_replicated_state_machine::record::Record as LogRecord;
use parosctl::status::{MachineState, Report};
use parosd::join::{self, JoinError};

use crate::campaign::Tally;
use crate::chain::{self, Chain, Writer};
use crate::creator::{Created, Creator, JOURNALS, TENANT, asked_journals, journal_name, journals};
use crate::guest::Guest;
use crate::journals;
use crate::ledger::Ledger;
use crate::line;
use crate::load;
use crate::neighbour::{self, LostCaller, NEIGHBOUR_PROGRAM, PROGRAM};
use crate::newer;
use crate::numbers::{self, OF_A_CELL, OF_A_WAIT, OF_THE_JOURNALS};
use crate::one_universe::Traveller;
use crate::planted::Break;
use crate::record::{self, LATE_REGISTER, NEW_STOPS, ONE_REPLICA, Record, TWO_REPLICAS};
use crate::shape::{self, diskless};
use crate::status::{self, InForce, Looker, Positions, Seen};
use crate::wall::{self, Stranger};
use crate::whole::Part;
use crate::{LIMITS, MACHINES, failed, socket};
use crate::{replacements, seats};

/// The longest time that one late call of `register` goes on: a cell gives
/// itself a new controller in that time on most seeds. The others end the silent
/// session of a controller that died after 14 to 19 seconds.
const REGISTER_FOR: Duration = Duration::from_secs(22);

/// The longest time between two runs of `cell init` on the formed cell.
const INIT_AGAIN: Duration = Duration::from_secs(20);

/// The end of a call that a person waits for.
pub(crate) const PERSON: Duration = Duration::from_secs(30);

/// How long the program tries to form the cell before the machines restart. It
/// is a head start: `run` goes on until the cell is formed.
const FORM_FOR: Duration = Duration::from_secs(30);

/// The longest time for the first journal, before the machines restart: a head
/// start too. The first takeover can come late, and a tenant and a journal need
/// one each.
const CREATE_FOR: Duration = Duration::from_secs(120);

/// How long the clients use the first journal before the machines restart: later,
/// many of their calls find no machine that serves.
const USE_FIRST_FOR: Duration = Duration::from_secs(20);

/// The least time that a formed cell is in use while the faults run, also when the
/// work of the run ([`Work`]) is done: a short run meets few faults. With
/// no fault, the first controller of a cell serves after about 3 seconds. But
/// after a controller died, the others wait 14 to 19 seconds before they end
/// its session.
const USE_FOR: Duration = Duration::from_secs(60);

/// When the faults of a long run stop, if its work is not done before: the cell
/// then does the rest with no fault.
pub const FAULTS_FOR: Duration = Duration::from_secs(100);

/// When the attacks that this crate makes itself stop in such a run, if its work is
/// not done before. They go on for some time after the last restart: where machines
/// restart all the time, a controller to attack is rare.
const ATTACKS_FOR: Duration = Duration::from_secs(160);

/// The windows of faults of a run in waves. The cell forms in the first one.
/// Then it heals with no fault, and a controller serves: it needs a lease of
/// the election and a takeover for that. The next window strikes a controller
/// that works. In one long window a machine restarts every 2 to 3 seconds at
/// most levels, and a controller seldom lives long enough to serve.
pub mod waves {
    use std::time::Duration;

    /// How many windows there are.
    pub const COUNT: u32 = 2;
    /// How long each one is.
    pub const EACH: Duration = Duration::from_secs(45);
    /// The least and the most time with no fault between two.
    pub const GAP: [Duration; 2] = [Duration::from_secs(45), Duration::from_secs(60)];

    /// The most time from the start of a run to the end of its last window.
    /// moonpool can hold a window back, for one more gap at most, while the first
    /// records of a new journal are on their way.
    pub(super) fn most() -> Duration {
        EACH * COUNT + 2 * GAP[1] * (COUNT - 1)
    }

    /// Does the last window run, or did it end?
    pub(crate) fn is_last() -> bool {
        moonpool_sim::chaos_window() + 1 >= COUNT
    }
}

/// The most time from the last fault until the cell is healthy: it did the rest of
/// its work, and every judge of [`Runtime::is_healthy`] held.
const QUIET_FOR: Duration = Duration::from_secs(180);

/// The far limit of one wait after that, where the harness stops a healthy machine.
/// The health check has several of them in turn.
const STEP_FOR: Duration = Duration::from_secs(120);

/// The fault point of parosd between the write of a creation and its answer.
const DIES_BEFORE_ITS_ANSWER: &str =
    "parosd: the cell controller wrote a record and did not answer";

/// The point of parosd where the answer of a creation is lost.
const LOSES_ITS_ANSWER: &str = "parosd: the answer of the cell controller is lost";

/// How long the controller has to see which machines answer, and to create
/// while the control journal answers no truncate. A new controller can come
/// first.
const HEALTH_FOR: Duration = Duration::from_secs(60);

/// How long the controller must say the same truth about the machines: several asks
/// of each one, so that one good moment is not enough.
const SAME_FOR: Duration = Duration::from_secs(5);

/// More records than a checkpoint of the cell of a run has.
const CHECKPOINT: u64 = 6;

/// How long the harness looks at a journal of the cell that seems lost for
/// good.
const DEAD_FOR: Duration = Duration::from_secs(20);

/// The replicas of a journal, each on a machine of its own.
const REPLICAS: usize = 3;

/// The time between two looks of the quiet tail.
const POLL: Duration = Duration::from_millis(500);

/// The time between two looks that must see a change before the machines act on it.
const AT_ONCE: Duration = Duration::from_millis(5);

/// The count of a cell that did all of its work before the faults stopped.
pub const DONE_UNDER_FAULTS: &str = "all of the work done while the faults run";

/// The count of a window of faults that struck a controller at work.
pub const STRIKES: &str = "window of faults opens on a controller that serves";

/// The work of a run. `run` ends when all of it is done, so a cell that does not
/// heal cannot hide behind a run that did little. What `setup` did before the
/// machines restart does not count.
#[derive(Clone, Debug)]
struct Work {
    /// How many tenants the controller creates.
    tenants: u64,
    /// How many blocks the clients write to each journal, of [`asked_journals`].
    blocks: usize,
    /// How many tenants there were before.
    old_tenants: u64,
    /// How many blocks each journal had before.
    old_blocks: BTreeMap<JournalId, usize>,
}

/// The program.
pub struct Program {
    /// Is it the program of the second cell ([`crate::neighbour`])?
    pub(crate) neighbour: bool,
    pub(crate) tally: Tally,
    /// Do the faults come in [`waves`]? Else they come in one long window.
    pub(crate) waves: bool,
    pub(crate) level: Level,
    /// Does each first machine lose its disk in turn?
    pub(crate) replaces: bool,
    pub(crate) planted: Option<Break>,
    /// The error of the phases before `check`, whose judges still run.
    pub(crate) early: Option<SimulationError>,
    /// When the attacks of `src/line.rs` stop, in a run where they go on after
    /// the last fault of moonpool.
    pub(crate) last_attack: Option<Duration>,
    /// How long its `run` waited for the one of the other cell.
    pub(crate) waited: Duration,
}

/// One runtime of the program, with what it calls the cell through.
struct Runtime {
    ctx: SimContext,
    record: Record,
    me: SocketAddr,
    rpc: RpcHandle<SimProviders>,
    journals: JournalRpc<SimProviders>,
    client: Client<SimProviders>,
    looker: Looker,
    level: Level,
    planted: Option<Break>,
}

pub(crate) type SimHandle = JournalHandle<SimProviders>;

/// Who writes the records that the quiet tail adds to a journal.
#[derive(Clone, Copy)]
enum Pen<'a, 'c> {
    /// The controller of the cell: each record is a new tenant.
    Controller(&'a Creator),
    /// A candidate of the election that left: the others write nothing while a leader
    /// lives.
    Candidate,
    /// A client of a created journal.
    Client(&'a Mutex<Writer<'c>>),
}

/// The machines of `cell` that do not answer in `truth`: each one that is
/// held down, and each id that a new one replaced.
fn silent(cell: &Cell, truth: &BTreeMap<u64, Health>) -> BTreeSet<MachineId> {
    let ids = cell.machines().keys();
    ids.filter(|id| truth.get(&id.0) != Some(&Health::Answers))
        .copied()
        .collect()
}

/// Whether each of the `registers` of the election of `cell`, in their order, runs
/// while the machines of `gone` are down. A register is in memory and belongs to its
/// address: the machine that is in service there has it, also after it replaced one of `gone`.
fn registers_without(
    cell: &Cell,
    registers: &BTreeSet<SocketAddr>,
    gone: &BTreeSet<MachineId>,
) -> Vec<bool> {
    let up = (cell.machines().iter()).filter(|(id, one)| one.in_service && !gone.contains(id));
    let up: BTreeSet<SocketAddr> = up.map(|(_, one)| one.socket).collect();
    registers.iter().map(|at| up.contains(at)).collect()
}

/// The machines of the replicas of `booking`.
fn replicas(booking: &Booking) -> BTreeSet<MachineId> {
    let replicas = shape::now(booking).filter(|(role, _)| matches!(role, Role::Replica(_)));
    replicas.map(|(_, on)| on).collect()
}

/// Whether each role of `booking` that keeps nothing on disk has a task on a
/// machine that is not in `gone`.
fn keeps_diskless_without(booking: &Booking, gone: &BTreeSet<MachineId>) -> bool {
    let of = |all: &mut dyn Iterator<Item = (Role, MachineId)>| -> BTreeSet<&'static str> {
        let diskless = all.filter(|(role, _)| diskless(*role));
        diskless.map(|(role, _)| role.name()).collect()
    };
    let left = of(&mut booking.tasks().filter(|(_, on)| !gone.contains(on)));
    left == of(&mut booking.tasks())
}

/// What the judge of the quiet tail reads of the nodes of `booking` on the
/// machines of `down`: their stores are gone. The record of the run does not
/// hold it, because these machines come back. [`kept_off`] tells the
/// matchmakers.
fn away(booking: &Booking, down: &BTreeSet<MachineId>) -> Vec<Event> {
    let nodes = booking.nodes.all().filter(|(_, on)| down.contains(on));
    let events = nodes.map(|(id, _)| Event::Wiped {
        acceptor: AcceptorId(node_task(id).0.into()),
    });
    events.collect()
}

/// The state that `status` shows of each machine whose health is `health`.
fn states_of(health: &BTreeMap<u64, Health>) -> BTreeMap<MachineId, MachineState> {
    let states = health.iter().map(|(id, health)| {
        let state = if *health == Health::Answers {
            MachineState::Answers
        } else {
            MachineState::Silent
        };
        (MachineId(*id), state)
    });
    states.collect()
}

/// What the judge of the quiet tail reads of the tasks of `booking` on the
/// machines that the harness keeps off. The stores of a machine that `left` for
/// good are gone. The record of the run does not hold that, because `status` must
/// say that this machine is silent, and not that it lost a store. Nobody can tell
/// a set to a matchmaker of that machine, or of one that is `held` down, until it
/// is back. [`Runtime::matchmakers_leave`] judges that the set in force leaves
/// them.
fn kept_off(
    booking: &Booking,
    left: impl Fn(MachineId) -> bool,
    held: impl Fn(MachineId) -> bool,
) -> Vec<Event> {
    let events = booking.tasks().filter_map(|(role, on)| match role {
        Role::Node(id) if left(on) => Some(Event::Wiped {
            acceptor: AcceptorId(node_task(id).0.into()),
        }),
        Role::Matchmaker(id) if left(on) || held(on) => Some(Event::MatchmakerDown {
            matchmaker: MatchmakerRef(matchmaker_task(id).0.into()),
        }),
        _ => None,
    });
    events.collect()
}

/// The declared journals that wait for a machine that did not leave for good,
/// with the hosts of these machines.
fn still_declared(
    record: &Record,
    neighbours: &[SocketAddr],
) -> BTreeMap<JournalId, BTreeSet<String>> {
    let mut waiting = forming::waiting();
    for hosts in waiting.values_mut() {
        hosts.retain(|host| {
            let at: SocketAddr = host.parse().expect("the host of a machine is a socket");
            !neighbours.contains(&at) && !record.has_left(&at.ip().to_string())
        });
    }
    waiting.retain(|_, hosts| !hosts.is_empty());
    waiting
}

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        if self.neighbour {
            NEIGHBOUR_PROGRAM
        } else {
            PROGRAM
        }
    }

    async fn setup(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        // The controller dies between its write and its answer, or its answer is
        // lost. By chance alone, most campaigns miss these moments.
        for moment in [DIES_BEFORE_ITS_ANSWER, LOSES_ITS_ANSWER] {
            moonpool_sim::set_activation(moment, ctx.random().random_bool(0.7));
        }
        if self.waves {
            // Such a seed always creates before the quiet tail, so it is the
            // one that surely loses an answer.
            moonpool_sim::set_activation(LOSES_ITS_ANSWER, true);
        }
        // On the other seeds the cell forms while the machines restart. With long
        // downs these are more, so that `cell init` gives up on some.
        let forms_late = if self.level == Level::LongDown {
            0.5
        } else {
            0.25
        };
        if ctx.random().random_bool(forms_late) {
            return Ok(());
        }
        let record = Record::of(ctx);
        record.starts_early();
        if self.replaces {
            record.replaces();
        }
        let (driver, runtime) = Runtime::listen(ctx, self.level, 6000, None, self.planted).await?;
        let end = ctx.time().now() + FORM_FOR;
        let work = async {
            runtime.form(Some(end)).await?;
            if runtime.record.plan().is_none() {
                return Ok(());
            }
            runtime.record.count("cell formed before the reboots");
            // A journal to use from the first reboot on. Once the machines restart
            // again and again, a controller seldom serves long enough to create
            // one, so the program takes its time here.
            let creator = runtime.creator();
            let create_for = if self.waves { FORM_FOR } else { CREATE_FOR };
            let end = ctx.time().now() + create_for;
            if creator.create_tenant(end).await? && creator.create_journal(end).await?.is_some() {
                runtime.record.count("journal created before the reboots");
                if !self.waves {
                    let end = ctx.time().now() + USE_FIRST_FOR;
                    Box::pin(runtime.write_all(end)).await?;
                }
            }
            Ok(())
        };
        // The judges run in `check`, which a run that fails here does not reach.
        self.early = Box::pin(beside(work, driver)).await.err();
        record.ends_early();
        Ok(())
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        if self.planted == Some(Break::NeverEnds) {
            loop {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        let ended = self.run_alone(ctx).await;
        // While it waits for the other cell, nothing attacks it.
        Record::of(ctx).attacks_go_on(false);
        self.waited = neighbour::ends_together(ctx).await?;
        ended
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        if self.waves {
            return Ok(());
        }
        self.settle(ctx, self.early.is_some()).await
    }
}

impl Program {
    /// The run of its own cell.
    async fn run_alone(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        if self.early.is_some() && !self.waves {
            return Ok(());
        }
        if self.waves {
            Record::of(ctx).comes_in_waves();
        }
        let faults_for = if self.waves {
            waves::most()
        } else if self.replaces {
            Record::of(ctx).replaces();
            replacements::FAULTS_FOR
        } else {
            Record::of(ctx).attacks_go_on(true);
            ATTACKS_FOR
        };
        let last_attack = ctx.time().now() + faults_for;
        self.last_attack = (!self.waves && !self.replaces).then_some(last_attack);
        let limit = last_attack + QUIET_FOR;
        let (driver, runtime) = Runtime::listen(ctx, self.level, 6001, None, self.planted).await?;
        let work = async {
            // An operator does not leave a cell half formed: only `cell init`
            // heals a cell that a fault stopped in the middle. So the program
            // goes on with it between two windows.
            runtime.form(Some(limit)).await?;
            if runtime.record.plan().is_none() {
                return Err(failed("liveness: the machines did not form a cell"));
            }
            let faults = async {
                if self.waves {
                    runtime.sees_the_last_window().await?;
                    faults_end(ctx).await
                } else if self.replaces {
                    runtime.is_replaced().await
                } else {
                    let least = ctx.time().now() + USE_FOR;
                    while !runtime.over(least) && in_chaos() {
                        ctx.time().sleep(POLL).await.map_err(failed)?;
                    }
                    Ok(())
                }
            };
            // The clients go on until the faults did their part and the work
            // is done. A client that is stopped in a call is one that died.
            let done = future::try_join(faults, runtime.is_done(runtime.draws_work(), limit));
            let attacks = async {
                while !runtime.over(last_attack) {
                    ctx.time().sleep(POLL).await.map_err(failed)?;
                }
                runtime.record.attacks_go_on(false);
                Ok(())
            };
            let used = Box::pin(future::try_join(runtime.write_all(limit), attacks));
            match future::select(used, pin!(done)).await {
                // The clients stopped at the limit. It is still the work that
                // says whether the run did all of it.
                Either::Left((used, done)) => {
                    used?;
                    done.await.map(|_| ())
                }
                Either::Right((done, _)) => done.map(|_| ()),
            }
        };
        let worked = Box::pin(beside(work, driver)).await;
        if !self.waves {
            // The judges run in `check`, which a run that fails here does not
            // reach.
            self.early = worked.err();
            return Ok(());
        }
        // With waves the machines do not outlive `run`, so the quiet tail and
        // the judges run here. They run also after an error: a broken rule must
        // not hide behind it.
        faults_end(ctx).await?;
        let settled = self.settle(ctx, worked.is_err()).await;
        match (worked, settled) {
            (Err(work), Err(judged)) => Err(failed(format!("{work}; {judged}"))),
            (worked, judged) => worked.and(judged),
        }
    }
}

impl Program {
    /// The quiet tail, then the judges. The faults stopped for good. `is_red` when
    /// the run failed before.
    async fn settle(&self, ctx: &SimContext, is_red: bool) -> SimulationResult<()> {
        let record = Record::of(ctx);
        record.quiet(ctx);
        record.note(ctx, "the faults stopped");
        // All of them can strike only where machines restart, and `replaces` has
        // no late call and no silence.
        if self.level >= Level::Reboot && !self.replaces && line::has_every_attack() {
            record.count("seed with every attack on the controller");
        }
        // The judges say what is not true at their limit, so the calls have one.
        let listening = Runtime::listen(ctx, self.level, 6002, Some(PERSON), self.planted);
        let (driver, runtime) = listening.await?;
        // A cell that broke a rule is red already: it does not have to settle.
        // The end of a run ends its faults too.
        let now = ctx.time().now();
        let last_fault = chaos_ended_at().max(self.last_attack);
        // A run that failed is red already, and its time may be over. Its judges get
        // new time to name the cause.
        let last_fault = last_fault.filter(|_| !is_red);
        let last_fault = last_fault.map_or(now, |at| at.min(now));
        // The time that it waited for the other cell is not time that it needed.
        let ended = now.saturating_sub(self.waited).max(last_fault);
        let end = last_fault + QUIET_FOR + now.saturating_sub(ended);
        let tail = Box::pin(beside(runtime.quiet_tail(end), driver));
        let ended = match future::select(tail, pin!(runtime.broke_a_rule())).await {
            Either::Left((ended, _)) | Either::Right((ended, _)) => ended,
        };
        self.tally.add(&record);
        // The judges of safety run also when the cell did not settle: a
        // broken rule must not hide behind it.
        let mut reds = record.reds();
        reds.extend(self.early.iter().map(ToString::to_string));
        reds.extend(journals::reds(ctx, &record));
        let cell = record.reigns().cell();
        reds.extend(cell.and_then(|cell| neighbour::red(ctx, &cell)));
        reds.extend(ended.err().map(|error| {
            // Why a journal may have stopped: the reader of a red sees it, and
            // the control with two proxy leaders asks for it.
            let cell = record.reigns().cell();
            let few = cell.map(|cell| record.with_one_proxy_leader(&cell));
            let few = few.unwrap_or_default().into_iter();
            let few =
                few.map(|(id, index)| format!(", only proxy leader {index} of {:x} runs", id.0));
            format!("{error}{}", few.collect::<String>())
        }));
        if reds.is_empty() {
            Ok(())
        } else {
            Err(SimulationError::InvalidState(reds.join("; ")))
        }
    }
}

/// The machines that have the proxy leaders of `booking` now.
fn proxy_leaders(booking: &Booking) -> BTreeSet<MachineId> {
    let holders = booking.holders();
    let leaders = holders.filter(|(seat, _, _)| seat.role == IndexRole::ProxyLeader);
    leaders.map(|(_, on, _)| on).collect()
}

/// Waits until the last window of faults is over.
async fn faults_end(ctx: &SimContext) -> SimulationResult<()> {
    while !waves::is_last() || in_chaos() {
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
    Ok(())
}

/// Runs `work` on the runtime of `driver`.
async fn beside<T>(
    work: impl Future<Output = SimulationResult<T>>,
    driver: RpcDriver<SimProviders>,
) -> SimulationResult<T> {
    match future::select(pin!(work), pin!(driver.run())).await {
        Either::Left((ended, _)) => ended,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

/// Runs `work` while the receiver of its handle runs.
async fn receiving<T>(
    work: impl Future<Output = SimulationResult<T>>,
    receiver: impl Future<Output = io::Error>,
) -> SimulationResult<T> {
    match future::select(pin!(work), pin!(receiver)).await {
        Either::Left((ended, _)) => ended,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

/// What a machine answered, or `None` when it gives no answer now. A machine
/// that did not read what the cell holds says "not ready", so every other
/// refusal is an error.
pub(crate) fn seen<T>(answer: Result<T, ClientError>) -> SimulationResult<Option<T>> {
    match answer {
        Ok(answer) => Ok(Some(answer)),
        Err(ClientError::NoAnswer | ClientError::NotReady) => Ok(None),
        Err(error) => Err(failed(format!("one state: {error}"))),
    }
}

/// `plan` with the ids of its two journals exchanged ([`Break::InitChangesThePlan`]).
fn with_other_ids(plan: &Plan) -> Plan {
    let ids = CellIds {
        universe: plan.universe(),
        cell: plan.cell(),
        tenant: plan.control().tenant,
        control: plan.election().journal,
        election: plan.control().journal,
    };
    let machines = plan.machines().iter().map(|(id, at)| (*id, *at));
    Plan::new(ids, machines, LIMITS).expect("a plan with the same parts")
}

/// The two journals of `cell` itself, as they are now.
fn configs(cell: &Cell) -> [JournalConfig; 2] {
    let config = |booking: &Booking| cell.describe(booking).config();
    [config(cell.control()), config(cell.election())]
}

/// Did no machine of `cell` lose its disk?
fn is_whole(cell: &Cell) -> bool {
    cell.machines().values().all(|machine| machine.in_service)
}

/// No controller served the register.
fn is_unserved(answer: Result<(), JoinError>) -> bool {
    use CallsError::{NoAnswer, NotReady};
    matches!(answer, Err(JoinError::Call(NoAnswer | NotReady)))
}

impl Runtime {
    async fn listen(
        ctx: &SimContext,
        level: Level,
        port: u16,
        total: Option<Duration>,
        planted: Option<Break>,
    ) -> SimulationResult<(RpcDriver<SimProviders>, Self)> {
        let me = SocketAddr::new(ctx.my_ip().parse().map_err(failed)?, port);
        let config = rpc_config(LIMITS, RpcConfig::default());
        let providers = ctx.providers().clone();
        let at = me.to_string();
        let listening = RpcDriver::listen(providers.clone(), &at, config.clone());
        let (driver, rpc) = listening.await.map_err(failed)?;
        let journals = JournalRpc::register(&rpc, &config).map_err(failed)?;
        let pace = Record::of(ctx).pace(ctx).patience;
        let patience = Patience {
            total: total.or(pace.total),
            ..pace
        };
        let client = Client::new(
            providers,
            rpc.clone(),
            journals.clone(),
            me,
            neighbour::own(ctx),
            patience,
        );
        let runtime = Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            me,
            rpc,
            journals,
            client,
            looker: Looker::new(ctx, planted),
            level,
            planted,
        };
        Ok((driver, runtime))
    }

    async fn sleep_up_to(&self, most: Duration) -> SimulationResult<()> {
        let share = self.ctx.random().random_ratio();
        let slept = self.ctx.time().sleep(most.mul_f64(share)).await;
        slept.map_err(failed)
    }

    /// Runs `cell init` until the cell is formed, or until `end`.
    async fn form(&self, end: Option<Duration>) -> SimulationResult<()> {
        while self.record.plan().is_none() && end.is_none_or(|end| !self.over(end)) {
            self.try_init().await?;
            self.sleep_up_to(Duration::from_millis(500)).await?;
        }
        Ok(())
    }

    /// `cell init`, by a person who waits for its end: it has the limit of `parosctl`, also
    /// where the other calls have none.
    async fn init(&self) -> Result<Vec<(SocketAddr, Formed)>, InitError> {
        let patience = Patience {
            total: Some(PERSON),
            ..self.client.calls().patience()
        };
        let machines = self.client.calls().machines().to_vec();
        self.client.reaching(machines, patience).init(LIMITS).await
    }

    /// Runs `cell init` one time: to its end, or stopped in the middle, or
    /// beside another run.
    async fn try_init(&self) -> SimulationResult<()> {
        let random = self.ctx.random();
        match random.random_range(0..4_u32) {
            0 | 1 => {
                let stop = self.sleep_up_to(Duration::from_millis(400));
                match future::select(pin!(self.init()), pin!(stop)).await {
                    Either::Left((ended, _)) => self.formed(ended).await,
                    Either::Right((slept, _)) => {
                        self.record.count("init stopped in the middle");
                        slept
                    }
                }
            }
            2 => {
                let late = async {
                    self.sleep_up_to(Duration::from_millis(100)).await?;
                    Ok::<_, SimulationError>(self.init().await)
                };
                let (one, other) = future::join(self.init(), late).await;
                self.record.count("two inits at the same time");
                self.formed(one).await?;
                self.formed(other?).await
            }
            _ => self.formed(self.init().await).await,
        }
    }

    /// Judges the end of a run of `cell init`, and keeps the plan when the
    /// cell is formed.
    async fn formed(
        &self,
        ended: Result<Vec<(SocketAddr, Formed)>, InitError>,
    ) -> SimulationResult<()> {
        let lost = self.record.lost_tasks();
        self.record
            .note(&self.ctx, format_args!("cell init: {ended:?}"));
        match ended {
            // The quiet tail judges whether the journals go on without the
            // first machines.
            Err(InitError::NotHealed) => {
                self.record.count("init found no healed cell");
                self.learn_plan().await;
                Ok(())
            }
            Ok(machines) => {
                for (_, formed) in machines {
                    if formed == Formed::LostItsDisk {
                        self.record.count("init found a lost disk");
                    }
                }
                self.learn_plan().await;
                self.is_alive(&lost).await
            }
            Err(InitError::NoAnswer(_) | InitError::Busy) => {
                self.record.count("init gave up");
                Ok(())
            }
            Err(error) => Err(failed(format!("cell init: {error}"))),
        }
    }

    /// Asks for the plan of the cell that is formed. Any machine gives it.
    /// Without an answer now, the next run finds the cell formed again.
    async fn learn_plan(&self) {
        if let Ok(plan) = join::plan(&self.calls(self.machines())).await {
            self.record.count("cell formed");
            self.record.formed(plan);
        }
    }

    fn machines(&self) -> Vec<SocketAddr> {
        neighbour::own(&self.ctx)
    }

    /// The machines that are not gone for good.
    fn running(&self) -> Vec<SocketAddr> {
        let mut machines = self.machines();
        machines.retain(|at| !self.record.has_left(&at.ip().to_string()));
        machines
    }

    fn client(&self, machines: Vec<SocketAddr>) -> Client<SimProviders> {
        Client::new(
            self.ctx.providers().clone(),
            self.rpc.clone(),
            self.journals.clone(),
            self.me,
            machines,
            self.client.calls().patience(),
        )
    }

    fn calls(&self, machines: Vec<SocketAddr>) -> Calls<SimProviders> {
        self.calls_for(machines, Some(PERSON))
    }

    /// A handle on the journal of `config`, and its receiver. The program knows the
    /// journal from the control journal, not from a machine, so it tells the handle
    /// itself where the helpers of the journal go. A client that opens a journal by
    /// its name asks a machine.
    fn open<'a>(
        &'a self,
        config: &JournalConfig,
    ) -> SimulationResult<(SimHandle, impl Future<Output = io::Error> + 'a)> {
        let me = address(self.me, &format!("program-{:x}", config.journal.0));
        let network = self.journals.network(config, &me).map_err(failed)?;
        let clock = MoonpoolClock(self.ctx.time().clone());
        let random = MoonpoolRandom(self.ctx.random().clone());
        let (handle, receiver) = Handle::new(config.clone(), me, network, clock, &random);
        // The clone has the places of the handle.
        let config = config.clone();
        let tells = async move {
            loop {
                if let Some(cell) = self.record.reigns().cell()
                    && let Some(booking) = cell.bookings().find(|one| one.journal == config.journal)
                {
                    cell.describe(booking).tell(&config);
                }
                if let Err(error) = self.ctx.time().sleep(POLL).await {
                    return io::Error::other(error);
                }
            }
        };
        let receiver = async move {
            match future::select(pin!(receiver.run()), pin!(tells)).await {
                Either::Left((error, _)) | Either::Right((error, _)) => error,
            }
        };
        Ok((handle, receiver))
    }

    /// The calls that ask the controller through `machine` alone, one time.
    fn calls_once(&self, machine: SocketAddr) -> Calls<SimProviders> {
        self.calls_for(vec![machine], Some(Duration::ZERO))
    }

    /// The calls to `machines` that go on for `total`, or until an answer.
    fn calls_for(&self, machines: Vec<SocketAddr>, total: Option<Duration>) -> Calls<SimProviders> {
        let patience = Patience {
            total,
            ..self.client.calls().patience()
        };
        let providers = self.ctx.providers().clone();
        Calls::new(providers, self.rpc.clone(), machines, patience)
    }

    /// The client of the controller.
    fn creator(&self) -> Creator {
        let calls = self.machines().into_iter();
        let calls = calls.map(|machine| self.calls_once(machine));
        Creator::new(&self.ctx, calls.collect())
    }

    fn traveller(&self) -> Traveller {
        let machines = self.running().into_iter();
        let machines = machines.map(|machine| (machine, self.calls_once(machine)));
        let universe = Universe::new(
            self.ctx.providers().clone(),
            self.rpc.clone(),
            self.journals.clone(),
            self.me,
            self.machines(),
            self.client.calls().patience(),
        );
        Traveller::new(&self.ctx, machines.collect(), universe, self.planted)
    }

    fn stranger(&self) -> Stranger {
        let machines = self.running().into_iter();
        let machines = machines.map(|machine| (machine, self.calls_once(machine)));
        let mut machines: Vec<_> = machines.collect();
        // One client has the machines of two cells, and the id of its own one.
        let near = neighbour::others(&self.ctx);
        if let Some(plan) = self.record.plan().filter(|_| !near.is_empty()) {
            let own = self.running();
            let calls = self.calls_for([near, own.clone()].concat(), Some(Duration::ZERO));
            calls.keep_to(plan.cell()).expect("new calls have no cell");
            machines.push((own[0], calls));
        }
        Stranger::new(&self.ctx, machines, self.planted)
    }

    /// Creates journals, writes to them, and reads every journal, until
    /// `end`.
    async fn write_all(&self, end: Duration) -> SimulationResult<()> {
        let (created, tenants) = unbounded();
        let creator = self.creator();
        let create = creator.work(
            move |journal| {
                let _ = created.unbounded_send(journal);
            },
            end,
        );
        let read = configs(&self.cell()).map(|config| async move {
            let (journal, receiver) = self.open(&config)?;
            let read = self.read_often(&journal, config.journal, end);
            Box::pin(receiving(read, receiver)).await
        });
        let read = future::try_join_all(read);
        let users = self.use_all(tenants, end);
        let late = Box::pin(self.register_late(end));
        let stranger = self.stranger();
        let lost = LostCaller::new(&self.ctx, &self.rpc, self.planted);
        let traveller = self.traveller();
        let guest = Guest::new(&self.ctx, &self.client, self.planted);
        let look = Box::pin(future::try_join5(
            self.look_often(end),
            stranger.work(end),
            self.init_again(end),
            future::try_join(lost.work(end), traveller.work(end)),
            guest.work(end),
        ));
        future::try_join5(Box::pin(create), read, users, late, look)
            .await
            .map(|_| ())
    }

    /// A person runs `cell init` on the formed cell again until `end`. It changes
    /// no plan. While faults run it can say "ready" or not, but never "ready" for a
    /// dead cell.
    async fn init_again(&self, end: Duration) -> SimulationResult<()> {
        let can_lose = self.level >= Level::Wipe || self.record.is_replacing();
        // A run of init that asks the journals too takes long.
        let pause = if can_lose { 3 * INIT_AGAIN } else { INIT_AGAIN };
        loop {
            self.sleep_up_to(pause).await?;
            if self.over(end) {
                return Ok(());
            }
            let ended = self.init().await;
            let is_ready = ended.is_ok();
            match &ended {
                Ok(machines) => {
                    let lost = |(_, formed): &(SocketAddr, Formed)| *formed == Formed::LostItsDisk;
                    if machines.iter().any(lost) {
                        if !can_lose {
                            return Err(failed("cell init on a formed cell: no disk was lost"));
                        }
                        self.record.count("init said ready after a lost disk");
                    }
                    self.record.count("init on a formed cell");
                }
                Err(InitError::NoAnswer(_) | InitError::Busy) => {
                    self.record.count("init on a formed cell gave up");
                }
                Err(InitError::NotHealed) if !can_lose => {
                    return Err(failed("cell init: not healed, and no disk was lost"));
                }
                Err(_) => {}
            }
            // First, because it looks at the stores that are lost now.
            self.formed(ended).await?;
            if is_ready {
                self.is_one_plan().await?;
            }
        }
    }

    /// The machines still give the plan that the cell was formed with.
    async fn is_one_plan(&self) -> SimulationResult<()> {
        let Ok(mut plan) = join::plan(&self.calls(self.machines())).await else {
            return Ok(());
        };
        if self.planted == Some(Break::InitChangesThePlan) {
            plan = with_other_ids(&plan);
        }
        if self.record.plan() != Some(plan) {
            return Err(failed("one plan: cell init on a formed cell changed it"));
        }
        Ok(())
    }

    /// One `parosctl <thing> status`. With two cells in the run, the person names the machines
    /// of both, and the id of their own cell.
    async fn look(&self) -> (Report, status::Positions) {
        match self.person() {
            Some(client) => self.looker.look(&client).await,
            None => self.looker.look(&self.client).await,
        }
    }

    /// The client of a person who names the machines of both cells, in a run with two.
    fn person(&self) -> Option<Client<SimProviders>> {
        let near = neighbour::others(&self.ctx);
        let plan = self.record.plan().filter(|_| !near.is_empty())?;
        let machines = [near, neighbour::own(&self.ctx)].concat();
        let calls = self.client.calls();
        let client = self.client.reaching(machines, calls.patience());
        if let Err(cell) = client.calls().keep_to(plan.cell()) {
            let why = format!("cell: a client of {} is in the cell {cell}", plan.cell());
            self.record.red(why);
        }
        Some(client)
    }

    /// Runs `parosctl <thing> status` at random moments until `end`, and at the start
    /// of a long move.
    async fn look_often(&self, end: Duration) -> SimulationResult<()> {
        while !self.over(end) {
            let share = self.ctx.random().random_ratio();
            let next = self.ctx.time().now() + Duration::from_secs(6).mul_f64(share);
            while !self.over(next) && !self.record.sees_long_move() {
                self.sleep_up_to(POLL).await?;
            }
            self.look().await;
        }
        Ok(())
    }

    /// What the judge of the journal of `booking` knows of it now.
    fn settle(&self, cell: &Cell, booking: &Booking) -> Settle {
        let is_down = |acceptor: &AcceptorId| {
            let mut nodes = booking.nodes.all();
            let node = nodes.find(|(id, _)| u64::from(node_task(*id).0) == acceptor.0);
            let on = node.map(|(_, on)| cell.machines()[&on].socket);
            let ip = on.map(|at| at.ip().to_string());
            ip.is_some_and(|ip| self.record.is_held(&ip) || self.record.has_left(&ip))
        };
        let registry = self.record.journal(booking.journal, &self.ctx);
        let mut events = registry.since(0);
        // The judge takes every node for one that runs. The last report of
        // a node on a machine that is down is an old one: it can say that the
        // node leads.
        events.retain(|event| match &event.event {
            Event::NodeReport { acceptor, .. } => !is_down(acceptor),
            _ => true,
        });
        Settle::of(&events)
    }

    /// The members of each journal of `cell` in force now, and its spares. A node or a
    /// matchmaker whose seat another machine has is a spare only while its machine runs.
    fn in_force(&self, cell: &Cell) -> Vec<InForce> {
        let in_force = |name: String, booking: &Booking| {
            // The judge names a node by the number of its task.
            let nodes: BTreeMap<u64, MachineId> = (booking.nodes.all())
                .map(|(id, on)| (u64::from(node_task(id).0), on))
                .collect();
            let matchmakers: BTreeMap<u64, MachineId> = (booking.matchmakers.all())
                .map(|(id, on)| (u64::from(matchmaker_task(id).0), on))
                .collect();
            let settle = self.settle(cell, booking);
            let leader = settle.leads().and_then(|id| nodes.get(&id.0).copied());
            let now: BTreeSet<u64> = settle.members().iter().map(|id| id.0).collect();
            let set: BTreeSet<u64> = settle.matchmakers().iter().map(|id| id.0).collect();
            let is_gone = |role: Role, on: MachineId| {
                let runs = cell.machines()[&on].in_service
                    && !self.is_held(cell, on)
                    && !self.is_on_the_departed(cell, on);
                booking.was_left(role) && !runs
            };
            let gone_nodes: BTreeSet<u64> = (booking.nodes.all())
                .filter(|(id, on)| is_gone(Role::Node(*id), *on))
                .map(|(id, _)| u64::from(node_task(id).0))
                .collect();
            let gone_matchmakers: BTreeSet<u64> = (booking.matchmakers.all())
                .filter(|(id, on)| is_gone(Role::Matchmaker(*id), *on))
                .map(|(id, _)| u64::from(matchmaker_task(id).0))
                .collect();
            let split =
                |all: BTreeMap<u64, MachineId>, now: &BTreeSet<u64>, gone: &BTreeSet<u64>| {
                    let (now, mut spares): (Vec<_>, Vec<_>) =
                        all.into_iter().partition(|(id, _)| now.contains(id));
                    spares.retain(|(id, _)| !gone.contains(id));
                    let on = |some: Vec<(u64, MachineId)>| -> Vec<MachineId> {
                        some.into_iter().map(|(_, on)| on).collect()
                    };
                    (on(now), on(spares))
                };
            let (matchmakers, spare_matchmakers) = split(matchmakers, &set, &gone_matchmakers);
            let (nodes, spare_nodes) = split(nodes, &now, &gone_nodes);
            let lost = |tasks: &mut dyn Iterator<Item = (Role, MachineId)>| {
                let lost = tasks.filter(|(role, on)| self.record.is_lost(booking, *role, *on));
                lost.map(|(_, on)| on).collect()
            };
            let all = booking.nodes.all();
            let lost_nodes = lost(&mut all.map(|(id, on)| (Role::Node(id), on)));
            let all = booking.matchmakers.all();
            let lost_matchmakers = lost(&mut all.map(|(id, on)| (Role::Matchmaker(id), on)));
            let index = booking.places.iter().map(|(seat, on)| {
                let on = *on.last().expect("a machine");
                (seat.role, on, self.record.is_lost(booking, seat.task(), on))
            });
            InForce {
                name,
                index: index.collect(),
                nodes,
                matchmakers,
                spare_nodes,
                spare_matchmakers,
                lost_nodes,
                lost_matchmakers,
                controllers: booking.controllers.values().copied().collect(),
                leader,
            }
        };
        status::named(cell)
            .map(|(name, booking)| in_force(name, booking))
            .collect()
    }

    /// What `status` must say of `cell`, whose machines are in `states`.
    fn truth(&self, cell: &Cell, states: &BTreeMap<MachineId, MachineState>) -> Report {
        let holder = self.record.reigns().holder();
        let plan = self.record.plan();
        status::truth(
            plan.as_ref(),
            cell,
            states,
            &self.in_force(cell),
            holder.map(|ip| socket(&ip)),
        )
    }

    /// Whether a machine of `states` that answers lost the store of a task.
    fn knows_a_lost_store(&self, cell: &Cell, states: &BTreeMap<MachineId, MachineState>) -> bool {
        journals(cell).any(|one| {
            let booking = one.entry.booking;
            let answers = |on: &MachineId| states.get(on) == Some(&MachineState::Answers);
            let mut tasks = booking.tasks().filter(|(_, on)| answers(on));
            tasks.any(|(role, on)| self.record.is_lost(&booking, role, on))
        })
    }

    /// The positions of each journal of `cell` that answers a read now.
    async fn positions(&self, cell: &Cell) -> SimulationResult<Positions> {
        let mut all = Positions::new();
        for booking in cell.bookings() {
            let config = cell.describe(booking).config();
            let (journal, receiver) = self.client.handle(config).map_err(failed)?;
            let read = async { Ok(journal.read(Seq(0), 1).await) };
            let view = match receiving(read, receiver.run()).await? {
                Ok(page) => page.view,
                Err(CallError::Truncated(view)) => view,
                Err(CallError::Unknown) => continue,
                Err(error) => return Err(refused(&error)),
            };
            let seen = Seen {
                first: view.first_seq.0,
                next: view.next_seq.0,
                claimed: view.leader.is_some(),
            };
            all.insert(booking.journal, seen);
        }
        Ok(all)
    }

    /// `status` comes to the truth: `health` says of each machine of the cell in
    /// service whether it answers. One that does not is held down, or gone for good.
    async fn true_status(&self, health: &BTreeMap<u64, Health>) -> SimulationResult<()> {
        let states = states_of(health);
        let end = self.ctx.time().now() + HEALTH_FOR;
        loop {
            let before = self.positions(&self.cell()).await?;
            // A journal gives the tasks of a silent machine to other ones meanwhile, and
            // the positions take a while when a machine is down. So the truth is the cell
            // as it is when a look starts.
            let cell = &self.cell();
            let truth = self.truth(cell, &states);
            let (mut said, counted) = self.look().await;
            let after = self.positions(cell).await?;
            let no_load = load::take(said.machines.as_deref_mut().unwrap_or_default());
            let why = status::untrue(&said, &truth)
                .or(no_load)
                .or_else(|| status::miscounted(&counted, &before, &after))
                .or_else(|| {
                    let count = cell.bookings().count();
                    let every = before.len() == count && after.len() == count;
                    (!every).then(|| "a journal gives no positions".to_owned())
                });
            let why = match why {
                None => {
                    let person = self.person();
                    let client = person.as_ref().unwrap_or(&self.client);
                    let cell = &self.cell();
                    let truth = self.truth(cell, &states);
                    self.looker.parts(client, cell, &truth).await
                }
                why => why,
            };
            let Some(why) = why else {
                if self.knows_a_lost_store(cell, &states) {
                    self.record
                        .count("status with a lost store on a machine that answers");
                }
                for seen in counted.values() {
                    self.record.count(if seen.claimed {
                        "status of a claimed journal"
                    } else {
                        "status of a journal that everyone writes"
                    });
                }
                let down = states.values().any(|one| *one == MachineState::Silent);
                self.record.count(match (down, is_whole(cell)) {
                    (true, false) => "status showed a replaced machine and one that is down",
                    (true, true) => "status showed a machine that is down",
                    (false, false) => "status showed a replaced machine",
                    (false, true) => "status showed a whole cell",
                });
                return Ok(());
            };
            if self.over(end) {
                return Err(failed(format!("status: {why}")));
            }
            self.sleep_up_to(POLL).await?;
        }
    }

    /// The numbers come to the truth of the journals of the cell, whose machines are in
    /// `health`: one node leads each, and its controllers wait for what it misses. Then
    /// `journal status` says the same of a journal, with the member ([`Looker::waits`]).
    ///
    /// A controller moves its matchmakers before it waits for a node. So after the
    /// harness stops a machine, [`Self::go_on_without`] first waits for that move
    /// ([`Self::matchmakers_leave`]), and a controller that does not move them has
    /// the cause of its own judge.
    ///
    /// It takes time, so it is off in the two runs of a pair
    /// ([`Campaign::parts`](crate::campaign::Campaign::parts)).
    async fn true_waits(&self, health: &BTreeMap<u64, Health>) -> SimulationResult<()> {
        if !numbers::is_judged(&self.record.numbers()) {
            return Ok(());
        }
        let states = &states_of(health);
        let end = self.ctx.time().now() + HEALTH_FOR;
        loop {
            let cell = &self.cell();
            let journals = self.in_force(cell);
            let numbers = self.record.numbers();
            let why = numbers::false_wait(cell, states, &journals, &numbers);
            let why = match why.map(|why| format!("numbers: {why}")) {
                None => {
                    let person = self.person();
                    let client = person.as_ref().unwrap_or(&self.client);
                    let why = self.looker.waits(client, cell, &journals, states).await;
                    why.map(|why| format!("status: {why}"))
                }
                why => why,
            };
            let Some(why) = why else {
                self.record.count(OF_THE_JOURNALS);
                if journals.iter().any(|one| one.wait(states).is_some()) {
                    self.record.count(OF_A_WAIT);
                }
                return Ok(());
            };
            if self.over(end) {
                return Err(failed(why));
            }
            self.sleep_up_to(POLL).await?;
        }
    }

    /// Uses each journal of `created`, until `end`.
    async fn use_all(
        &self,
        mut created: UnboundedReceiver<Created>,
        end: Duration,
    ) -> SimulationResult<()> {
        let mut running = FuturesUnordered::new();
        loop {
            futures::select_biased! {
                journal = created.next() => match journal {
                    Some(journal) => running.push(self.use_journal(journal, end)),
                    None => break,
                },
                ended = running.select_next_some() => ended?,
            }
        }
        while let Some(ended) = running.next().await {
            ended?;
        }
        Ok(())
    }

    /// What one of `machines` answers to `open` of `created`. It must be what
    /// the control journal said of the journal at one position, not before
    /// the one that the request asks for ([`crate::reigns::Reigns::held`]).
    /// `None` without an answer before `end`.
    ///
    /// A machine that did not read the creation says "not ready", and never
    /// that there is no such journal: neither to the client that created it,
    /// nor to a new one, which names no position. On some seeds every machine is
    /// asked at the same time first: few of them are behind, and not for long.
    async fn knows(
        &self,
        machines: Vec<SocketAddr>,
        created: &Created,
        end: Duration,
    ) -> SimulationResult<Option<Description>> {
        let id = created.entry.booking.journal;
        // A new client names no position. The one that created the journal
        // names the creation, or a later record: the one that made the newest
        // description, which no older one may answer.
        let versions = self.record.reigns().described(id);
        let asks_all = !self.record.is_quiet() && line::fails_reads();
        let position = match (self.ctx.random().random_range(0..4), versions.last()) {
            _ if asks_all => None,
            (0 | 1, _) => None,
            (2, Some((newest, _))) => {
                if versions.len() > 1 {
                    self.record
                        .count("journal opened at its newest description");
                }
                Some(newest.0)
            }
            _ => Some(created.at.0),
        };
        let request = OpenRequest {
            tenant: created.path.tenant.to_string(),
            namespace: created.path.namespace.to_string(),
            name: journal_name().to_string(),
            position,
            ..OpenRequest::default()
        };
        let refused = |error: &CallsError| {
            failed(format!(
                "one state: open {id:?} after its creation: {error}"
            ))
        };
        let ask = |machine: SocketAddr| {
            let (calls, request) = (self.calls_once(machine), &request);
            // An `open` with a position gets "not ready" from an old state too.
            let asked = position.is_none().then_some((machine.ip(), created.at));
            async move {
                let open = calls.catalog(|at| at.open(), request);
                self.record.while_open_waits(asked, open).await
            }
        };
        if asks_all {
            for answer in future::join_all(machines.iter().copied().map(ask)).await {
                match answer {
                    Ok(_) | Err(CallsError::NoAnswer | CallsError::NotReady) => {}
                    Err(error) => return Err(refused(&error)),
                }
            }
        }
        let reply = loop {
            // One known machine at a time, so that its read can fail.
            let machine = machines[self.ctx.random().random_range(0..machines.len())];
            let asked = self.answer_by(end, ask(machine)).await;
            match asked.unwrap_or(Err(CallsError::NoAnswer)) {
                Ok(reply) => break reply,
                Err(CallsError::NoAnswer | CallsError::NotReady) if self.over(end) => {
                    return Ok(None);
                }
                Err(CallsError::NoAnswer | CallsError::NotReady) => {
                    self.ctx.time().sleep(POLL).await.map_err(failed)?;
                }
                Err(error) => return Err(refused(&error)),
            }
        };
        let mut known = Description::from_bytes(&reply.description);
        if self.planted == Some(Break::OpensOld) {
            known = versions.first().map(|(_, first)| first.clone());
        }
        let asked = request.position.map(Seq);
        let is_right = |known: &Description| {
            known.booking().journal == id && self.record.reigns().held(known, asked)
        };
        if !known.as_ref().is_some_and(is_right) {
            return Err(failed(format!("one state: {id:?} opens as {known:?}")));
        }
        Ok(known)
    }

    /// Opens `created` by its name, writes to it and reads it, until `end`.
    async fn use_journal(&self, created: Created, end: Duration) -> SimulationResult<()> {
        let known = self.knows(self.machines(), &created, end).await?;
        if known.is_none() {
            return Ok(());
        }
        let Created { path, entry, .. } = created;
        let id = entry.booking.journal;
        let chain = self.chain(id, path.clone());
        let of = self.client.namespace(path);
        // Between two windows, half of the clients wait for the next one, so
        // that faults strike the opening too.
        if self.ctx.random().random_bool(0.5) {
            while self.record.in_a_gap() && !waves::is_last() {
                self.ctx.time().sleep(POLL).await.map_err(failed)?;
            }
        }
        let has_faults = self.record.has_faults();
        let (journal, receiver) = loop {
            if let Some(opened) = seen(of.open(&journal_name()).await)? {
                break opened;
            }
            if self.over(end) {
                return Ok(());
            }
        };
        if has_faults && self.record.has_faults() {
            self.record.count("created journal opened by name");
        }
        let work = async {
            let write = chain.work(&self.client, end);
            future::try_join(write, self.read_often(&journal, id, end)).await
        };
        receiving(work, receiver.run()).await.map(|_| ())
    }

    /// Runs `judge`, a piece of `part`, as the step `what` of the quiet tail. The
    /// report gives the longest time of each step.
    fn step<'a, T>(
        &'a self,
        part: Part,
        what: &'static str,
        judge: impl Future<Output = SimulationResult<T>> + Send + 'a,
    ) -> BoxFuture<'a, SimulationResult<T>> {
        Box::pin(async move {
            let start = self.ctx.time().now();
            let ended = part.piece(judge).await;
            let took = self.ctx.time().now().saturating_sub(start);
            self.record.took(what, took);
            ended
        })
    }

    /// The harness stops healthy machines now. The report gives the longest time from
    /// here until the waits after the stop ended ([`Runtime::waits_ended`]), or until the
    /// next stop. The time that the harness keeps the machines away is a part of it.
    fn stops_healthy(&self, what: &'static str) {
        self.record.stops_healthy(what, self.ctx.time().now());
    }

    /// The waits after the last stop, if there was one, ended.
    fn waits_ended(&self) {
        self.record.waits_ended(self.ctx.time().now());
    }

    /// The far limit of a step that starts now, once the cell was healthy.
    fn far(&self) -> Duration {
        self.ctx.time().now() + STEP_FOR
    }

    /// The answer of `call`, or `None` when it has none at `end`, and after the time of a
    /// person. [`Patience::total`] ends no question that a live machine keeps for ever: the
    /// judge that waits for it must still say what is not true.
    async fn answer_by<T>(&self, end: Duration, call: impl Future<Output = T>) -> Option<T> {
        let time = self.ctx.time();
        let left = end.saturating_sub(time.now()).max(PERSON);
        moonpool_sim::LocalTimeProvider::timeout(time, left, call)
            .await
            .ok()
    }

    fn over(&self, end: Duration) -> bool {
        self.ctx.time().now() >= end
    }

    /// Waits until the record holds a broken rule.
    async fn broke_a_rule(&self) -> SimulationResult<()> {
        while self.record.reds().is_empty() {
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    }

    /// Reads the whole journal again and again.
    async fn read_often(
        &self,
        journal: &SimHandle,
        id: JournalId,
        end: Duration,
    ) -> SimulationResult<()> {
        while !self.over(end) {
            self.sleep_up_to(Duration::from_secs(4)).await?;
            self.read_whole(journal, id, end).await?;
        }
        Ok(())
    }

    /// Reads the whole journal one time and judges it. `false` when it did
    /// not answer before `end`.
    async fn read_whole(
        &self,
        journal: &SimHandle,
        id: JournalId,
        end: Duration,
    ) -> SimulationResult<bool> {
        let ledger = self.record.ledger(id);
        let before = ledger.acknowledged();
        let (mut first, mut read) = (0, Vec::new());
        loop {
            let from = Seq(first + read.len() as u64);
            match journal.read(from, 64).await {
                Ok(page) => {
                    self.saw(id, &page).map_err(failed)?;
                    let next = page.view.next_seq.0;
                    read.extend(page.records.iter().map(|record| record.as_bytes().to_vec()));
                    if first + read.len() as u64 >= next {
                        break;
                    }
                }
                Err(CallError::Truncated(view)) => {
                    first = view.first_seq.0;
                    read.clear();
                }
                Err(CallError::Unknown) if self.over(end) => return Ok(false),
                Err(CallError::Unknown) => {}
                Err(error) => return Err(refused(&error)),
            }
        }
        ledger.judge(&before, first, &read).map_err(failed)?;
        if self.is_the_election(id) {
            // The journal let go the records below `first`: a member read each one
            // before.
            let end = Seq(first + read.len() as u64);
            let shown = self.record.reigns().shows_every_record(end);
            shown.map_err(failed)?;
        }
        if !self.is_of_the_cell(id) && !ledger.is_open() {
            chain::judge(first, &read).map_err(failed)?;
        }
        self.record.count("whole read");
        Ok(true)
    }

    /// Is `id` one of the two journals of the cell itself?
    fn is_of_the_cell(&self, id: JournalId) -> bool {
        self.record.plan().is_some_and(|plan| {
            let own = [plan.control(), plan.election()];
            own.iter().any(|booking| booking.journal == id)
        })
    }

    /// Is `id` the journal of the election?
    fn is_the_election(&self, id: JournalId) -> bool {
        let plan = self.record.plan();
        plan.is_some_and(|plan| plan.election().journal == id)
    }

    /// Keeps `page` for the judge of the controller, when the journal `id` is one
    /// of the cell.
    fn saw(&self, id: JournalId, page: &Page) -> Result<(), String> {
        let Some(plan) = self.record.plan() else {
            return Ok(());
        };
        let reigns = self.record.reigns();
        if id == plan.control().journal {
            self.record.control(page.from, &page.records)
        } else if id == plan.election().journal {
            reigns.election(page.from, &page.records)
        } else {
            Ok(())
        }
    }

    /// Looks at the controller that serves when the last window of faults
    /// opens, and counts it when the faults of that window take its turn.
    async fn sees_the_last_window(&self) -> SimulationResult<()> {
        while !waves::is_last() {
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        let reigns = self.record.reigns();
        let Some(life) = reigns.serving().filter(|_| in_chaos()) else {
            return Ok(());
        };
        self.record.count(STRIKES);
        // A steer: where machines restart, the one of this controller stops now on
        // most seeds, while the other ones still run. Another machine takes the
        // turn only when it runs for a whole timeout of the election, and later in
        // the window few do.
        if self.ctx.random().random_bool(0.8) {
            reigns.strike(life);
        }
        while in_chaos() {
            if !reigns.has_turn(life) {
                if !reigns.resigned(life) {
                    self.record
                        .count("faults take the turn from a controller that served");
                }
                return Ok(());
            }
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    }

    /// Ends when each first machine lost its disk, the whole cell restarted, and
    /// then a machine that replaced another one lost its disk too: a longer run
    /// only costs more. The fault engine can refuse some of it, so it ends also
    /// when the faults stop.
    async fn is_replaced(&self) -> SimulationResult<()> {
        let again = || {
            let cell = self.record.reigns().cell();
            cell.is_some_and(|cell| seats::lost_again(&cell))
        };
        while in_chaos() && !(self.record.was_replaced() && again()) {
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    }

    /// `limit`, or [`QUIET_FOR`] after the last window of faults when that is
    /// earlier. The planned end of the waves is only their latest end: the last
    /// window can end before it, and the work and the quiet tail share one
    /// [`QUIET_FOR`] from the real last fault. A run with no waves keeps `limit`,
    /// which already counts from its last fault.
    fn work_ends(&self, limit: Duration) -> Duration {
        let last_window_ended = self.record.in_a_gap() && self.record.is_over();
        let ended = chaos_ended_at().filter(|_| last_window_ended);
        ended.map_or(limit, |ended| limit.min(ended + QUIET_FOR))
    }

    /// Waits until the cell did all of `work`. After [`Self::work_ends`] it names what is
    /// not done.
    async fn is_done(&self, work: Work, limit: Duration) -> SimulationResult<()> {
        loop {
            let left = self.left(&work);
            if left.is_empty() {
                // Else the cell did its work only after the last fault.
                if self.record.has_faults() {
                    self.record.count(DONE_UNDER_FAULTS);
                }
                return Ok(());
            }
            if self.over(self.work_ends(limit)) {
                let left = left.join(", ");
                return Err(failed(format!("liveness: the work did not end: {left}")));
            }
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
    }

    /// Draws the work of the run, on top of what the cell did before.
    fn draws_work(&self) -> Work {
        let cell = self.cell();
        let ids = journals(&cell).map(|one| one.entry.booking.journal);
        Work {
            tenants: self.ctx.random().random_range(3..13),
            blocks: self.ctx.random().random_range(20..61),
            old_tenants: self.tenants(),
            old_blocks: ids.map(|id| (id, self.blocks(id))).collect(),
        }
    }

    /// How many tenants the controller answered for.
    fn tenants(&self) -> u64 {
        self.record.counts().get(TENANT).copied().unwrap_or(0)
    }

    /// How many blocks of `journal` its clients got an answer for.
    fn blocks(&self, journal: JournalId) -> usize {
        self.record.ledger(journal).acknowledged().len()
    }

    /// What the cell did not do of `work`.
    fn left(&self, work: &Work) -> Vec<String> {
        let mut left = Vec::new();
        let tenants = self.tenants() - work.old_tenants;
        if tenants < work.tenants {
            left.push(format!("{tenants} of {} tenants", work.tenants));
        }
        let ids: Vec<_> = journals(&self.cell())
            .map(|one| one.entry.booking.journal)
            .collect();
        let wanted = asked_journals(&self.record);
        if ids.len() < wanted {
            left.push(format!("{} of {wanted} journals", ids.len()));
        }
        for id in ids {
            let old = work.old_blocks.get(&id).copied().unwrap_or(0);
            let blocks = self.blocks(id) - old;
            if blocks < work.blocks {
                left.push(format!("{blocks} of {} blocks in {:x}", work.blocks, id.0));
            }
        }
        left
    }

    /// The cell is healthy before `end`. Then one machine starts again, and the
    /// harness stops one for the health check: each wait of that has its own limit.
    async fn quiet_tail(&self, end: Duration) -> SimulationResult<()> {
        let Some(plan) = self.record.plan() else {
            return Err(failed("liveness: the machines did not form a cell"));
        };
        let creator = self.creator();
        Box::pin(self.is_healthy(&plan, &creator, end)).await?;
        // The last fault or attack, later by the wait for the other cell, or the start
        // of the tail when the run failed before (`Program::settle`).
        let since = end.saturating_sub(QUIET_FOR);
        let took = self.ctx.time().now().saturating_sub(since);
        self.record
            .took("from the last fault or attack to a healthy cell", took);
        if took > QUIET_FOR {
            let took = took.as_secs();
            return Err(failed(format!(
                "liveness: the cell was healthy only {took} s after the last fault"
            )));
        }
        if self.record.lost_one_for_good() {
            self.asks_init(&plan).await?;
        }
        // Only now: a machine that starts again loses what a judge above looks for.
        let cell = Box::pin(self.starts_again(&creator)).await?;
        self.waits_ended();
        // For `true_health`: the two journals of the cell settled before.
        for booking in [cell.control(), cell.election()] {
            let journal = cell.describe(booking);
            let old = self.lose_old_ids(&journal, self.far());
            self.step(Part::Journals, "a journal of the cell loses old ids", old)
                .await?;
        }
        let idle = self.stays_idle(&cell, &creator, self.far());
        self.step(Part::Controller, "an idle cell writes nothing", idle)
            .await?;
        let two = Box::pin(self.two_stop_at_one_time());
        self.step(Part::Journals, "two machines stop at one time", two)
            .await?;
        self.waits_ended();
        let moved = Box::pin(self.replicas_move());
        self.step(
            Part::Journals,
            "replicas move and their machines come back",
            moved,
        )
        .await?;
        self.waits_ended();
        let cell = self.cell();
        let health = self.true_health(&cell);
        self.step(Part::Health, "the health check says the truth", health)
            .await?;
        self.waits_ended();
        self.record.count(Part::Health.line());
        self.all_declared()?;
        self.record.seal(&self.ctx);
        let numbers = self.true_numbers(self.far());
        self.step(Part::Health, "the numbers say the truth", numbers)
            .await?;
        self.record.count(OF_A_CELL);
        // This ends the cell. The other cell of the run asks it nothing more once it is
        // sealed, and else the other one does it.
        let other = neighbour::other_record(&self.ctx);
        if other.is_none_or(|other| other.sealed().is_some()) {
            let stop = self.stops_at_a_newer_record(&creator, self.far());
            self.step(Part::State, "a machine stops at a newer record", stop)
                .await?;
        }
        let took = self.ctx.time().now().saturating_sub(since);
        self.record
            .took("from the last fault or attack to the end of the run", took);
        Ok(())
    }

    /// The judge [`newer`] on the control journal.
    async fn stops_at_a_newer_record(
        &self,
        creator: &Creator,
        end: Duration,
    ) -> SimulationResult<()> {
        // The tasks can have other places than at the start of the quiet tail.
        let cell = self.cell();
        let config = cell.describe(cell.control()).config();
        let ledger = self.record.ledger(config.journal);
        let (journal, receiver) = self.client.handle(config).map_err(failed)?;
        let is_read = || self.record.newer(|newer| newer.is_read());
        let writes = self.writes_a_newer_record(&journal, &ledger, end);
        receiving(writes, receiver.run()).await?;
        while !is_read() {
            if self.over(end) {
                return Err(failed("newer: no machine reads the control journal"));
            }
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        // In this time a cell that goes on gets a controller.
        let timeout = self.record.pace(&self.ctx).election.timeout;
        let until = self.ctx.time().now() + 2 * timeout;
        let created = creator.create_tenant(until).await?;
        let (written, go_on) = self
            .record
            .newer(|newer| (newer.written_after(), newer.go_on()));
        let mut wrong = Vec::new();
        if let Some(at) = written {
            wrong.push(format!(
                "a controller wrote position {at}, after a record of a newer version"
            ));
        }
        if !go_on.is_empty() {
            wrong.push(format!(
                "{go_on:?} read a record of a newer version, and go on"
            ));
        }
        if created {
            wrong.push("the cell created a tenant after a record of a newer version".to_owned());
        }
        if wrong.is_empty() {
            return Ok(());
        }
        Err(failed(format!("newer: {}", wrong.join(", "))))
    }

    /// Takes the control journal and writes the records of a newer version, before
    /// `end`. The controller can take the journal back first, and then this one takes
    /// it again. The machines that stop can take the answer with them, so a record that
    /// a machine read landed too.
    async fn writes_a_newer_record(
        &self,
        journal: &JournalHandle<SimProviders>,
        ledger: &Ledger,
        end: Duration,
    ) -> SimulationResult<()> {
        let random = self.ctx.random();
        let is_read = || self.record.newer(|newer| newer.is_read());
        while !self.over(end) && !is_read() {
            let view = match journal.read(Seq(0), 1).await {
                Ok(page) => page.view,
                Err(CallError::Truncated(view)) => view,
                Err(CallError::Unknown) => continue,
                Err(error) => return Err(refused(&error)),
            };
            let me = LeaderUuid(random.random::<u128>().max(1));
            let Ok(view) = journal.set_leader(Some(me), view.leader).await else {
                continue;
            };
            let records = newer::records(random, view.next_seq);
            for (at, record) in (view.next_seq.0..).zip(&records) {
                ledger.sends_to(at, record.as_bytes());
            }
            let last = records.last().expect("a record");
            self.record.newer(|newer| newer.sends(last));
            while !self.over(end) && !is_read() {
                match journal.write(me, view.next_seq, records.clone()).await {
                    Ok(written) => {
                        let last = Seq(written.seq.0 + records.len() as u64 - 1);
                        self.record.newer(|newer| newer.lands(last));
                        return Ok(());
                    }
                    // The same write again: the journal knows a copy.
                    Err(CallError::Unknown) => {}
                    Err(_) => break,
                }
            }
        }
        if is_read() {
            return Ok(());
        }
        Err(failed(
            "liveness: a newer version cannot write the control journal",
        ))
    }

    /// Nobody asks for anything, and the control journal stays as it is for
    /// [`load::IDLE_FOR`], before `end`. A record of an older request can still come,
    /// but a controller that writes in each round never stops.
    async fn stays_idle(
        &self,
        cell: &Cell,
        creator: &Creator,
        end: Duration,
    ) -> SimulationResult<()> {
        let control = cell.control().journal;
        let written = || self.record.written().get(&control).copied().flatten();
        loop {
            let (before, until) = (written(), self.ctx.time().now() + load::IDLE_FOR);
            while !self.over(until) {
                if self.planted == Some(Break::WritesTheLoad) {
                    creator.create_tenant(until).await?;
                }
                self.ctx.time().sleep(POLL).await.map_err(failed)?;
            }
            if written() == before {
                self.record.count(load::IDLE);
                return Ok(());
            }
            if self.over(end) {
                return Err(failed("load: the control journal grows in an idle cell"));
            }
        }
    }

    /// The numbers of the machines say what is there in the whole cell. A call
    /// comes and goes, and a new controller takes a round to see the machines, so
    /// this waits for a moment when all of it is true.
    async fn true_numbers(&self, end: Duration) -> SimulationResult<()> {
        while let Some(why) = numbers::false_number(&self.cell(), &self.record.numbers()) {
            if self.over(end) {
                return Err(failed(format!("numbers: {why}")));
            }
            let moment = Duration::from_millis(self.ctx.random().random_range(20..200));
            self.ctx.time().sleep(moment).await.map_err(failed)?;
        }
        Ok(())
    }

    /// The faults stopped: the cell does all that a healthy cell does, before `end`.
    async fn is_healthy(
        &self,
        plan: &Plan,
        creator: &Creator,
        end: Duration,
    ) -> SimulationResult<()> {
        use Part::{Controller, Journals, State};
        let served = self.all_in_service(end);
        self.step(Controller, "every machine is in service", served)
            .await?;
        self.step(Journals, "every task has its seat", self.all_seated(end))
            .await?;
        let [control, election] = configs(&self.cell());
        let settled = self.settles_alone(&election, Pen::Candidate, end, &[]);
        let settled = self.step(Journals, "the election journal settles", settled);
        let cell = Box::pin(self.controller_works(&control, creator, end));
        let (cell, ()) = future::try_join(cell, settled).await?;
        // Only after the created journals settled: a machine that gets a question
        // reads the control journal, and then starts their tasks.
        let same = self.one_state(&cell, end);
        self.step(State, "each machine has one state", same).await?;
        let stranger = self.stranger();
        self.step(State, "a stranger learns nothing", stranger.after(end))
            .await?;
        let guest = Guest::new(&self.ctx, &self.client, self.planted);
        self.step(State, "a person changes nothing of paros", guest.after(end))
            .await?;
        LostCaller::new(&self.ctx, &self.rpc, self.planted)
            .after()
            .await?;
        let traveller = self.traveller().with_the_first_map();
        self.step(
            State,
            "a client finds the cell of a namespace",
            traveller.after(end),
        )
        .await?;
        let shared = cell.bookings().filter_map(|one| shape::crowded(&cell, one));
        let shared: Vec<_> = shared.collect();
        if !shared.is_empty() {
            return Err(Journals.fails(&shared.join("; ")));
        }
        let whole = self.whole_again(end);
        self.step(Journals, "the journals are whole", whole).await?;
        self.record.count(Journals.line());
        self.step(State, "each machine has one plan", self.one_plan(plan, end))
            .await?;
        if !self.record.lost_one_for_good() {
            self.asks_init(plan).await?;
        }
        self.record.count(State.line());
        Ok(())
    }

    /// [`Runtime::init_is_true`], as a part of the judge.
    async fn asks_init(&self, plan: &Plan) -> SimulationResult<()> {
        let truth = self.init_is_true(plan);
        let what = "cell init says the truth";
        self.step(Part::State, what, truth).await
    }

    /// One controller serves, creates and truncates, and the created journals work.
    /// Gives the state of the cell.
    async fn controller_works(
        &self,
        control: &JournalConfig,
        creator: &Creator,
        end: Duration,
    ) -> SimulationResult<Cell> {
        use Part::{Controller, Creation, Journals};
        let settled = self.settles_alone(control, Pen::Controller(creator), end, &[]);
        self.step(Journals, "the control journal settles", settled)
            .await?;
        let refused = self.refuses_old_ids(end);
        self.step(Controller, "the cell refuses old ids", refused)
            .await?;
        let journal = self.has_journal(creator, end);
        self.step(Creation, "the cell creates a journal", journal)
            .await?;
        // Side by side, because a controller that stays takes a fixed time to see.
        // The first error in time names the cause, and at `end` the first in order.
        let stays = async {
            let stays = self.one_stays(creator, end);
            self.step(Controller, "one controller stays", stays).await?;
            self.record.count(Controller.line());
            Ok(())
        };
        let shorter = self.gets_shorter(control, creator, end);
        let shorter = self.step(Journals, "the control journal gets shorter", shorter);
        let created = self.created_work(end);
        future::try_join3(Box::pin(stays), Box::pin(shorter), Box::pin(created)).await?;
        self.step(Journals, "the state is read", self.reads_cell(control, end))
            .await
    }

    /// Each created journal loses the ids of machines that left, settles and is
    /// read by its name.
    async fn created_work(&self, end: Duration) -> SimulationResult<()> {
        use Part::{Creation, Journals};
        let cell = self.cell();
        let created = journals(&cell).map(|one| (cell.describe(&one.entry.booking), one));
        let created = created.map(|(journal, one)| async move {
            let old = self.lose_old_ids(&journal, end);
            self.step(Journals, "a created journal loses old ids", old)
                .await?;
            let config = journal.config();
            let chain = self.chain(config.journal, one.path.clone());
            let settled = self.settles_with(&chain, &config, end, false, &[]);
            self.step(Journals, "a created journal settles", settled)
                .await?;
            let read = self.reads_by_name(one, end);
            self.step(Creation, "a created journal is read by name", read)
                .await?;
            self.record.count(Creation.line());
            Ok::<(), SimulationError>(())
        });
        future::try_join_all(created).await?;
        Ok(())
    }

    /// No new journal waits for its machines any more: each one that a controller
    /// declared to the fault engine is in the cell, and its machines have its
    /// stores, or the controller took the declaration back. A machine that is gone
    /// for good can have left before it had them.
    fn all_declared(&self) -> SimulationResult<()> {
        if self.planted == Some(Break::LeavesDeclared) {
            let cell = self.cell();
            let mut config = cell.describe(cell.control()).config();
            config.journal = JournalId(u64::MAX);
            forming::book(&cell, &config, |_| true);
        }
        let waiting = still_declared(&self.record, &neighbour::others(&self.ctx));
        if waiting.is_empty() {
            return Ok(());
        }
        Err(failed(format!(
            "declared: these journals still wait for their machines: {waiting:x?}"
        )))
    }

    /// A client that has only the name of `created` reads the whole journal.
    async fn reads_by_name(&self, created: Created, end: Duration) -> SimulationResult<()> {
        let of = self.client.namespace(created.path);
        let (journal, receiver) = loop {
            if let Some(opened) = seen(of.open(&journal_name()).await)? {
                break opened;
            }
            if self.over(end) {
                return Err(failed("liveness: a created journal does not open by name"));
            }
        };
        let read = self.read_whole(&journal, created.entry.booking.journal, end);
        if !receiving(read, receiver.run()).await? {
            return Err(failed("liveness: a created journal does not answer"));
        }
        self.record
            .count("created journal read by name after the faults");
        Ok(())
    }

    /// The cell, and the journals of `bookings`, as they are now: machines take the
    /// tasks of silent ones, and the journals of the cell take records.
    fn as_now(&self, bookings: &[Booking]) -> (Cell, Vec<Booking>) {
        let cell = self.cell();
        let same = |one: &&Booking| bookings.iter().any(|old| old.journal == one.journal);
        let now = cell.bookings().filter(same).cloned().collect();
        (cell, now)
    }

    /// The state of the cell that is formed.
    fn cell(&self) -> Cell {
        let cell = self.record.reigns().cell();
        cell.expect("the cell is formed")
    }

    /// The cell has the most journals that a run creates, and refuses the name of
    /// one to a second client. On half of the seeds the last one is new: a cell that
    /// healed still creates a journal.
    async fn has_journal(&self, creator: &Creator, end: Duration) -> SimulationResult<()> {
        // An older request can still wait for its answer: that one ends too.
        while journals(&self.cell()).count() < JOURNALS || creator.waits_for_a_journal() {
            if self.over(end) || !creator.create_tenant(end).await? {
                return Err(failed("liveness: the cell takes no command"));
            }
            let some = self.ctx.time().now() + Duration::from_secs(5);
            let before = journals(&self.cell()).count();
            // The answer can be the one of a journal that the cell already had.
            creator.create_journal(some.min(end)).await?;
            if journals(&self.cell()).count() > before {
                self.record.count("journal created after the faults");
            }
        }
        let cell = self.cell();
        let created = journals(&cell).last().expect("a created journal");
        let same = self.planted == Some(Break::SharesNames);
        creator.name_is_taken(&created, same, end).await
    }

    /// While too few machines answer for a new journal, the controller says "not
    /// ready". It creates the journal when they are back ([`Runtime::places_again`]).
    /// One controller serves before and after, so the machines are the cause.
    async fn cannot_place(&self) -> SimulationResult<()> {
        let creator = self.creator();
        let reigns = self.record.reigns();
        let end = self.far();
        let tries_for = if self.planted == Some(Break::PlacesTooEarly) {
            STEP_FOR
        } else {
            Duration::from_secs(5)
        };
        while creator.create_tenant(end).await? {
            let wins = reigns.wins();
            let some = self.ctx.time().now() + tries_for;
            if let Some(created) = creator.create_journal(some).await? {
                let why = format!("create: a journal on too few machines: {created:?}");
                return Err(failed(why));
            }
            if creator.create_tenant(end).await? && reigns.wins() == wins {
                self.record.count("too few machines for a new journal");
                return Ok(());
            }
            if self.over(end) {
                return Err(failed("liveness: no controller stays"));
            }
        }
        Err(failed("liveness: the cell creates no tenant"))
    }

    /// Enough machines answer again: the cell creates the journal that
    /// [`Runtime::cannot_place`] asked for, and it takes a write.
    async fn places_again(&self) -> SimulationResult<()> {
        let end = self.far();
        let Some(created) = self.creator().create_journal(end).await? else {
            return Err(failed(
                "liveness: enough machines answer again, and the cell creates no journal",
            ));
        };
        let config = self.cell().describe(&created.entry.booking).config();
        let chain = self.chain(config.journal, created.path);
        Box::pin(self.settles_with(&chain, &config, end, false, &[])).await?;
        self.record.count("journal created when machines came back");
        Ok(())
    }

    /// One controller stays: the writer of the control journal does not change
    /// for more than two timeouts of the election, and it serves at the start
    /// and at the end. In a shorter time, one that is refused again and again
    /// could look like one that stays.
    async fn one_stays(&self, creator: &Creator, end: Duration) -> SimulationResult<()> {
        let reigns = self.record.reigns();
        let timeout = self.record.pace(&self.ctx).election.timeout;
        let stays_for = 2 * timeout + Duration::from_secs(1);
        loop {
            let wins = reigns.wins();
            let served = creator.create_tenant(end).await?;
            self.ctx.time().sleep(stays_for).await.map_err(failed)?;
            if !served || !creator.create_tenant(end).await? {
                return Err(failed("liveness: no controller creates a tenant"));
            }
            if reigns.wins() == wins {
                return Ok(());
            }
            if self.over(end) {
                return Err(failed("liveness: no controller stays"));
            }
        }
    }

    /// The control journal gets shorter while the controller creates: its
    /// floor moves, and it holds at most the records between two checkpoints,
    /// with these two checkpoints. On some seeds it answers no truncate at
    /// first, until a creation lands all the same.
    async fn gets_shorter(
        &self,
        control: &JournalConfig,
        creator: &Creator,
        end: Duration,
    ) -> SimulationResult<()> {
        let every = self.record.pace(&self.ctx).checkpoint_every;
        let (journal, receiver) = self.open(control)?;
        let shorter = async {
            let before = loop {
                if let Some(view) = view(&journal).await? {
                    break view.first_seq;
                }
                if self.over(end) {
                    return Err(failed("liveness: the control journal does not answer"));
                }
            };
            let reigns = self.record.reigns();
            reigns.hold_truncates(line::is_mute());
            // So many creations always make a checkpoint due.
            let mut creations = every + CHECKPOINT;
            loop {
                if creations > 0 || reigns.waits_for_a_creation() {
                    creations = creations.saturating_sub(1);
                    if !creator.create_tenant(end).await? {
                        return Err(failed("liveness: no controller creates a tenant"));
                    }
                } else {
                    self.ctx.time().sleep(POLL).await.map_err(failed)?;
                }
                let view = view(&journal).await?;
                if let Some(view) = &view
                    && !reigns.holds_truncates()
                    && view.first_seq > before
                    && view.next_seq.0 - view.first_seq.0 < every + 2 * CHECKPOINT
                {
                    return Ok(());
                }
                if self.over(end) {
                    let why = format!("liveness: the control journal stays long: {view:?}");
                    return Err(failed(why));
                }
            }
        };
        let shorter = async {
            match future::select(pin!(shorter), pin!(self.creates_all_the_same())).await {
                Either::Left((ended, _)) => ended,
                Either::Right((stuck, _)) => Err(stuck),
            }
        };
        receiving(shorter, receiver).await
    }

    /// The state of the cell, after the harness read the control journal to its
    /// end.
    async fn reads_cell(&self, control: &JournalConfig, end: Duration) -> SimulationResult<Cell> {
        let (journal, receiver) = self.open(control)?;
        let read = self.read_whole(&journal, control.journal, end);
        if !receiving(read, receiver).await? {
            return Err(failed("liveness: the control journal does not answer"));
        }
        Ok(self.cell())
    }

    /// One machine stops and starts again after the control journal got shorter:
    /// its state comes from a checkpoint. The two journals of the cell settle
    /// again, and every machine has the state of the cell and runs its tasks.
    async fn starts_again(&self, creator: &Creator) -> SimulationResult<Cell> {
        use Part::{Journals, State};
        let [control, election] = configs(&self.cell());
        let machines = self.running();
        let at = machines[self.ctx.random().random_range(0..machines.len())];
        let id = self.id_at(at, self.far());
        let id = self.step(State, "a machine gives its id", id).await?;
        self.stops_healthy("after a stop: one machine starts again");
        let again = self.stops_and_starts(at, id, self.far(), || {});
        self.step(State, "a machine stops and starts again", again)
            .await?;
        self.record.count("machine started again in the quiet tail");
        let settled = self.settles_alone(&control, Pen::Controller(creator), self.far(), &[]);
        let others = self.settles_alone(&election, Pen::Candidate, self.far(), &[]);
        let settled = future::try_join(Box::pin(settled), Box::pin(others));
        self.step(Journals, "the two journals settle again", settled)
            .await?;
        let read = self.reads_cell(&control, self.far());
        let cell = self.step(Journals, "the state is read again", read).await?;
        let same = self.one_state(&cell, self.far());
        self.step(State, "each machine has one state again", same)
            .await?;
        let whole = self.whole_again(self.far());
        self.step(Journals, "the journals are whole again", whole)
            .await?;
        Ok(cell)
    }

    /// Stops the machine `id` at `at` until `status` shows it, does `then`, and
    /// starts the machine again. It must keep its id.
    async fn stops_and_starts(
        &self,
        at: SocketAddr,
        id: MachineId,
        end: Duration,
        then: impl FnOnce(),
    ) -> SimulationResult<()> {
        let ip = at.ip().to_string();
        self.record.hold(&ip);
        self.look_until_silent(at, end).await?;
        then();
        self.record.give_back(&ip);
        if self.id_at(at, end).await? != id {
            return Err(failed(format!("one id: {ip} came back as a new machine")));
        }
        Ok(())
    }

    /// Ends when a truncate of the quiet tail has no answer, and no creation
    /// lands in [`HEALTH_FOR`] after it.
    async fn creates_all_the_same(&self) -> SimulationError {
        let mut ends_at = None;
        loop {
            let now = self.ctx.time().now();
            if !self.record.reigns().waits_for_a_creation() {
                ends_at = None;
            } else if now > *ends_at.get_or_insert(now + HEALTH_FOR) {
                return failed("liveness: no creation lands while the truncate has no answer");
            }
            if let Err(error) = self.ctx.time().sleep(POLL).await {
                return failed(error);
            }
        }
    }

    /// Every machine registered the id that it has.
    async fn all_in_service(&self, end: Duration) -> SimulationResult<()> {
        for machine in self.running() {
            let id = self.id_at(machine, end).await?;
            let is_in = |cell: &Cell| cell.machines().get(&id).is_some_and(|one| one.in_service);
            while !is_in(&self.cell()) {
                if self.over(end) {
                    let why = format!("liveness: {machine} is not in service as {:x}", id.0);
                    return Err(failed(why));
                }
                self.ctx.time().sleep(POLL).await.map_err(failed)?;
            }
        }
        Ok(())
    }

    /// The judge **seats** ([`seats`]): the machines that came take the seats of
    /// the ones that are lost.
    async fn all_seated(&self, end: Duration) -> SimulationResult<()> {
        loop {
            let cell = self.cell();
            let missed = [seats::missed(&cell), self.record.short(&cell)].concat();
            if missed.is_empty() {
                for what in seats::seen(&cell) {
                    self.record.count(what);
                }
                return Ok(());
            }
            if self.over(end) {
                return Err(failed(format!("seats: {}", missed.join("; "))));
            }
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
    }

    /// The controller refuses each id that lost its disk: the ones that the
    /// cell knows, and one whose first call is late. A machine that lost its disk
    /// and left for good before its new id registered was replaced by nobody: its
    /// old id is in service, and the controller must say so.
    async fn refuses_old_ids(&self, end: Duration) -> SimulationResult<()> {
        let running = self.running();
        for at in &self.machines() {
            for id in self.record.gone(&at.ip().to_string()) {
                let Some(serves) = self.cell().machines().get(&id).map(|one| one.in_service) else {
                    continue;
                };
                let right = if serves && !running.contains(at) {
                    Ok(())
                } else {
                    Err(JoinError::Replaced)
                };
                let calls = self.calls(self.machines());
                let answer = loop {
                    match join::register(&calls, id, *at).await {
                        answer if is_unserved(answer) && !self.over(end) => {}
                        answer => break answer,
                    }
                };
                if answer != right {
                    let id = id.0;
                    let why =
                        format!("service: register of the old {id:x}: {answer:?}, not {right:?}");
                    return Err(failed(why));
                }
                self.record.count(if right.is_ok() {
                    "register of a machine that left before its new id"
                } else {
                    "register of a replaced machine in the quiet tail"
                });
            }
        }
        let refused = || self.record.counts().get(LATE_REGISTER).copied();
        let before = refused();
        for via in running.iter().cycle() {
            let late = MachineId(self.ctx.random().random());
            let answer = join::register(&self.calls_once(*via), late, running[0]).await;
            if !is_unserved(answer) {
                let why = format!("service: late register of {:x}: {answer:?}", late.0);
                return Err(failed(why));
            }
            if refused() != before {
                break;
            }
            if self.over(end) {
                return Err(failed("liveness: no controller looks at a register"));
            }
            self.sleep_up_to(POLL).await?;
        }
        Ok(())
    }

    /// Calls `register` again and again, until `end`, for ids that no machine
    /// has any more: the late first call of a machine that lost its disk.
    async fn register_late(&self, end: Duration) -> SimulationResult<()> {
        let random = self.ctx.random();
        while !self.over(end) {
            self.sleep_up_to(Duration::from_secs(1)).await?;
            let machines = self.machines();
            let at = machines[random.random_range(0..machines.len())];
            // One that the cell may know, or one whose first call is late.
            let gone = self.record.gone(&at.ip().to_string());
            let known = gone.last().filter(|_| random.random_bool(0.5));
            let known = known.map(|id| (*id, at));
            // A steer: one that the cell replaced, when there is one. Few
            // machines register before the faults stop.
            let replaced = self.record.reigns().cell().and_then(|cell| {
                let mut machines = cell.machines().iter();
                let (id, one) = machines.find(|(_, one)| !one.in_service)?;
                Some((*id, one.socket))
            });
            let known = replaced.filter(|_| random.random_bool(0.5)).or(known);
            let (id, at) = known.unwrap_or_else(|| (MachineId(random.random()), at));
            let via = machines[random.random_range(0..machines.len())];
            // A machine that is no controller answers "not ready". So half of
            // the calls ask every machine again, until a controller looks.
            let calls = if random.random_bool(0.5) {
                self.calls_once(via)
            } else {
                let left = end.saturating_sub(self.ctx.time().now());
                self.calls_for(machines, Some(left.min(REGISTER_FOR)))
            };
            match join::register(&calls, id, at).await {
                Err(JoinError::Replaced) => self.record.count("register of a replaced machine"),
                answer if is_unserved(answer) => {}
                // The machine did not register its new id yet. The cell knows
                // better about an id that it replaced before the call.
                Ok(()) if known.is_some() && known != replaced => {}
                answer => {
                    let why = format!("service: register of {:x} at {at}: {answer:?}", id.0);
                    return Err(failed(why));
                }
            }
        }
        Ok(())
    }

    /// The id of the machine at `socket`.
    async fn id_at(&self, socket: SocketAddr, end: Duration) -> SimulationResult<MachineId> {
        let calls = self.calls(Vec::new());
        loop {
            if let Some(id) = calls.machine(socket).await {
                return Ok(id);
            }
            if self.over(end) {
                return Err(failed(format!("liveness: {socket} does not answer")));
            }
        }
    }

    /// Records as lost each task of `journal` with a store that is booked on an
    /// id whose machine lost its disk, maybe before it read the booking. The new
    /// machine can hold the index of a lost replica already: `journal` can be
    /// older than its seat.
    async fn lose_old_ids(&self, journal: &Description, end: Duration) -> SimulationResult<()> {
        for (role, machine) in shape::now(journal.booking()) {
            let socket = journal.machines()[&machine];
            // For the machine that is gone for good, see `Runtime::departed`.
            let runs = !self.record.has_left(&socket.ip().to_string());
            if runs && !diskless(role) && self.id_at(socket, end).await? != machine {
                let booking = journal.booking();
                let (tenant, journal) = (booking.tenant, booking.journal);
                let task = Task {
                    tenant,
                    journal,
                    role,
                };
                let ip = socket.ip().to_string();
                if !self.record.has_store(task, &ip) {
                    self.record.lose_with_disk(task, &ip, &self.ctx);
                }
            }
        }
        Ok(())
    }

    /// Every machine gives the tenants and the journals of `cell`.
    async fn one_state(&self, cell: &Cell, end: Duration) -> SimulationResult<()> {
        let used: Vec<_> = journals(cell).map(|one| one.path).collect();
        let tenants: BTreeSet<_> = used.iter().map(|path| &path.tenant).collect();
        if tenants.len() > 1 {
            self.record.count("two tenants use one name");
        }
        if tenants.len() < used.len() {
            self.record
                .count("two namespaces of one tenant use one name");
        }
        let tenants = cell.tenants().iter().map(|(name, one)| ListedTenant {
            name: name.clone(),
            id: one.id,
            owner: one.owner,
        });
        let tenants: Vec<_> = tenants.collect();
        for machine in self.running() {
            let client = self.client(vec![machine]);
            // Before the tenants: a machine reads the control journal again
            // to list them.
            for created in journals(cell) {
                // A machine may be behind, and reads the rest.
                let last = cell.describe(&created.entry.booking);
                loop {
                    let known = self.knows(vec![machine], &created, end).await?;
                    if known.as_ref() == Some(&last) {
                        break;
                    }
                    if self.over(end) {
                        let why = format!("liveness: {machine} opens a journal as {known:?}");
                        return Err(failed(why));
                    }
                    self.sleep_up_to(POLL).await?;
                }
            }
            loop {
                let asked = self.answer_by(end, client.tenants()).await;
                if let Some(mut listed) = seen(asked.unwrap_or(Err(ClientError::NoAnswer)))? {
                    if self.planted == Some(Break::ListsAnOldState) {
                        listed.pop();
                        self.record.count("planted break");
                    }
                    if listed != tenants {
                        let why = format!("one state: {machine} lists the tenants {listed:?}");
                        return Err(failed(why));
                    }
                    break;
                }
                if self.over(end) {
                    let why = format!("liveness: {machine} does not read the control journal");
                    return Err(failed(why));
                }
            }
            for created in journals(cell) {
                // The namespace has this journal and no other one.
                let id = created.entry.booking.journal;
                let mut path = created.path;
                // On the other seeds the judge "wall" sees the break.
                if self.planted == Some(Break::ForgetsTheNamespace) && !wall::asks_often() {
                    path.namespace = NamespaceName::default();
                }
                let of = client.namespace(path);
                let listed = loop {
                    let asked = self.answer_by(end, of.list()).await;
                    match asked.unwrap_or(Err(ClientError::NoAnswer)) {
                        Err(ClientError::NoAnswer | ClientError::NotReady) if !self.over(end) => {}
                        listed => break listed,
                    }
                };
                if !matches!(&listed, Ok(listed) if *listed == [(journal_name(), id)]) {
                    return Err(failed(format!("one state: {machine} lists {listed:?}")));
                }
            }
        }
        Ok(())
    }

    /// Every machine runs each task of the cell that keeps nothing on disk, or is a
    /// replica, and that is booked on its id. Each task that keeps nothing on disk is
    /// booked on a machine that runs, and on no other machine it still runs. A replica
    /// that lost its store holds again what it reported. Each journal has its spares again,
    /// and gave up each node that the cell replaced and that works.
    /// A journal also answers
    /// without some of them, so no other judge sees one that never ran again.
    async fn whole_again(&self, end: Duration) -> SimulationResult<()> {
        loop {
            // Tasks move while this waits.
            let cell = &self.cell();
            // In this control no task gets a new place, and a journal that lost both
            // proxy leaders must turn red.
            let (homeless, short) = match self.planted {
                Some(Break::TwoProxyLeaders) => (Vec::new(), Vec::new()),
                _ => (self.record.homeless(cell), self.record.short(cell)),
            };
            let wrong = [
                ("has no machine that runs", homeless),
                ("does not run", self.record.stopped(cell)),
                (
                    "runs on, and another machine has its place",
                    self.record.left_over(cell),
                ),
                (
                    "keeps its store, and another node has its seat",
                    self.record.overdue(cell),
                ),
                (
                    "does not hold again what it reported",
                    self.record.behind(cell),
                ),
            ];
            let wrong = wrong.iter().find_map(|(what, tasks)| {
                let name = tasks.first()?.name();
                Some(format!("{name} {what}, {} in all", tasks.len()))
            });
            let Some(why) = short.into_iter().next().or(wrong) else {
                let has_new = |one: &Booking| one.withdrawals > 0 || !one.nodes.left.is_empty();
                if cell.bookings().any(has_new) {
                    self.record.count(seats::NEW_SPARE);
                }
                return Ok(());
            };
            if self.over(end) {
                return Err(failed(format!("whole again: {why}")));
            }
            self.sleep_up_to(Duration::from_secs(1)).await?;
        }
    }

    /// Every machine gives `plan`.
    async fn one_plan(&self, plan: &Plan, end: Duration) -> SimulationResult<()> {
        for machine in self.running() {
            let calls = self.calls(vec![machine]);
            loop {
                match join::plan(&calls).await {
                    Ok(held) if held == *plan => break,
                    Ok(_) => return Err(failed(format!("one cell: {machine} has another plan"))),
                    Err(error) if self.over(end) => {
                        return Err(failed(format!("liveness: the plan of {machine}: {error}")));
                    }
                    Err(_) => {}
                }
            }
        }
        Ok(())
    }

    /// `cell init` says that the healthy cell of `plan` is formed. It does not say
    /// it of a cell that lost a machine for good, and there it waits for that
    /// machine for all of its own time. So only that wait is no part of the time to
    /// heal.
    async fn init_is_true(&self, plan: &Plan) -> SimulationResult<()> {
        // The journals of the cell answer now, also when they lost more
        // first machines than a quorum can.
        let mut formed = self.init().await;
        if self.record.lost_one_for_good() {
            // It cannot tell a machine that is gone from one that is late.
            return match formed {
                Err(InitError::NoAnswer(at)) if self.record.has_left(&at.ip().to_string()) => {
                    Ok(())
                }
                formed => Err(failed(format!(
                    "cell init: {formed:?}, and a machine of it is gone for good"
                ))),
            };
        }
        let lost = self.record.lost_tasks();
        if self.record.lost_quorum(plan) {
            self.record.count("init found a cell that healed");
            if self.planted == Some(Break::InitTrustsPlan) && formed.is_ok() {
                self.record.count("planted break");
                formed = Err(InitError::NotHealed);
            }
        }
        let formed = formed.map_err(|error| {
            failed(format!(
                "ready: cell init refuses a cell that runs: {error}"
            ))
        })?;
        self.is_alive(&lost).await?;
        let sockets: Vec<SocketAddr> = formed.iter().map(|(at, _)| *at).collect();
        let mut machines = self.machines();
        machines.sort_unstable();
        if sockets != machines {
            return Err(failed(format!("cell init answers for {sockets:?}")));
        }
        if self.planted == Some(Break::InitTrustsMachines) {
            return self.outlives_its_cell(self.far()).await;
        }
        Ok(())
    }

    /// `cell init` said "ready" when the tasks of `lost` had lost their stores.
    /// Then no journal of the cell is lost for good.
    ///
    /// What the harness knows of a move can be some seconds old, and a lost
    /// journal never comes back, so it looks for some time.
    async fn is_alive(&self, lost: &BTreeSet<String>) -> SimulationResult<()> {
        let end = self.ctx.time().now() + DEAD_FOR;
        while let Some(why) = self.lost_for_good(lost) {
            if self.over(end) {
                return Err(failed(format!(
                    "ready: cell init says that the cell is ready, but {why}"
                )));
            }
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    }

    /// Why a journal of the cell can never have a new leader without the tasks
    /// of `lost`, if one cannot: too many of its nodes or matchmakers in force
    /// are among them. `None` also while the harness does not know the cell.
    fn lost_for_good(&self, lost: &BTreeSet<String>) -> Option<String> {
        let cell = self.record.reigns().cell()?;
        let bookings = [cell.control(), cell.election()];
        bookings.into_iter().find_map(|booking| {
            let settle = self.settle(&cell, booking);
            let gone = |role: Role| {
                let task = Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role,
                };
                lost.contains(&task.name())
            };
            let nodes: BTreeSet<u64> = settle.last_members().iter().map(|id| id.0).collect();
            let set: BTreeSet<u64> = settle.matchmakers().iter().map(|id| id.0).collect();
            let lost_nodes = (booking.nodes.all().map(|(id, _)| id))
                .filter(|id| nodes.contains(&u64::from(node_task(*id).0)))
                .filter(|id| gone(Role::Node(*id)));
            let lost_matchmakers = (booking.matchmakers.all().map(|(id, _)| id))
                .filter(|id| set.contains(&u64::from(matchmaker_task(*id).0)))
                .filter(|id| gone(Role::Matchmaker(*id)));
            let kinds = [
                (
                    lost_nodes.count(),
                    nodes.len(),
                    booking.shape.quorum,
                    "nodes",
                ),
                (
                    lost_matchmakers.count(),
                    set.len(),
                    QuorumSystem::Majority,
                    "matchmakers",
                ),
            ];
            let dead = kinds
                .into_iter()
                .filter(|(lost, all, quorum, _)| *lost > quorum.tolerated_failures(*all));
            let dead: Vec<String> = dead
                .map(|(lost, all, _, kind)| format!("lost {lost} of its {all} {kind} in force"))
                .collect();
            let journal = booking.journal.0;
            (!dead.is_empty()).then(|| format!("journal {journal:x} {}", dead.join(" and ")))
        })
    }

    /// Takes the disks of two nodes or two matchmakers in force of one journal of
    /// the cell at the same time, and reads the refusal of `cell init` as "ready"
    /// ([`Break::InitTrustsMachines`]).
    async fn outlives_its_cell(&self, end: Duration) -> SimulationResult<()> {
        let cell = self.cell();
        let bookings = [cell.control(), cell.election()];
        let booking = bookings[self.ctx.random().random_range(0..bookings.len())];
        let on: Vec<MachineId> = if self.ctx.random().random_bool(0.5) {
            self.matchmakers_on(&cell, booking).into_iter().collect()
        } else {
            let members = self.settle(&cell, booking).last_members();
            let nodes = booking.nodes.all();
            let nodes = nodes.filter(|(id, _)| {
                let id = u64::from(node_task(*id).0);
                members.iter().any(|member| member.0 == id)
            });
            nodes.map(|(_, on)| on).collect()
        };
        let lost = on.iter().take(2);
        let lost: Vec<_> = lost.map(|id| (*id, cell.machines()[id].socket)).collect();
        for (_, at) in &lost {
            let ip = at.ip().to_string();
            self.record.doom_disk(&ip);
            self.record.hold(&ip);
        }
        self.ctx.time().sleep(POLL).await.map_err(failed)?;
        for (_, at) in &lost {
            self.record.give_back(&at.ip().to_string());
        }
        for (id, at) in lost {
            while self.id_at(at, end).await? == id {
                if self.over(end) {
                    return Err(failed(format!("the machine at {at} kept its disk")));
                }
                self.ctx.time().sleep(POLL).await.map_err(failed)?;
            }
        }
        self.record.count("planted break");
        let ended = self.init().await;
        let lost = self.record.lost_tasks();
        match ended {
            Err(InitError::NotHealed) => self.is_alive(&lost).await,
            other => Err(failed(format!(
                "planted break: a dead cell gives {other:?}"
            ))),
        }
    }

    /// A person runs `status` again and again after the machine at `at`
    /// stopped, until it shows that the machine does not answer, before `end`.
    /// Its journals often heal at that moment.
    async fn look_until_silent(&self, at: SocketAddr, end: Duration) -> SimulationResult<()> {
        loop {
            let (said, _) = self.look().await;
            if said.asked.get(&at).is_some_and(|asked| asked.is_silent()) {
                return Ok(());
            }
            if self.over(end) {
                return Err(failed(format!("status: {at} stopped, and it answers")));
            }
            self.sleep_up_to(POLL).await?;
        }
    }

    /// The controller says the health of each machine ([`Runtime::says_health`]).
    /// Then one machine that answers stops, if every journal can go on without it
    /// ([`Runtime::hold_one`]), and the controller says the health of that cell too.
    async fn true_health(&self, cell: &Cell) -> SimulationResult<()> {
        // Every machine that is not gone runs under the id that is in service.
        let in_service = cell.machines().iter().filter(|(_, one)| one.in_service);
        let health = |id: MachineId| {
            if self.is_on_the_departed(cell, id) {
                Health::Silent
            } else {
                Health::Answers
            }
        };
        let mut truth: BTreeMap<u64, Health> =
            in_service.map(|(id, _)| (id.0, health(*id))).collect();
        // Before a machine stops, `status` knows the cell as it is.
        self.true_status(&truth).await?;
        self.true_waits(&truth).await?;
        let bookings: Vec<Booking> = cell.bookings().cloned().collect();
        // Apart, so that the replicas take nothing from the members.
        for replicas in [false, true] {
            if (self.lose_one_store(cell, &bookings, &truth, replicas)).await? {
                self.true_status(&truth).await?;
                self.true_waits(&truth).await?;
                self.waits_ended();
            }
        }
        let end = self.ctx.time().now() + HEALTH_FOR;
        self.says_health(&truth, end).await?;
        let (cell, bookings) = self.as_now(&bookings);
        if let Some(at) = self.hold_one(&cell, &bookings, &mut truth) {
            self.stops_healthy("after a stop: one machine stays away");
            let end = self.ctx.time().now() + HEALTH_FOR;
            self.look_until_silent(at, end).await?;
            self.says_health(&truth, end).await?;
        }
        self.true_status(&truth).await?;
        let (cell, bookings) = self.as_now(&bookings);
        Box::pin(self.without_the_silent(&cell, &bookings, truth)).await
    }

    /// The controller says of each machine in service whether it answers, as in
    /// `truth`, and of each one that answers every task that the cell books on it.
    /// It says so before `end`.
    async fn says_health(
        &self,
        truth: &BTreeMap<u64, Health>,
        end: Duration,
    ) -> SimulationResult<()> {
        let whole = is_whole(&self.cell());
        let booked = |cell: &Cell, id: u64, lost: &BTreeSet<String>| -> BTreeMap<String, bool> {
            let name = |booking: &Booking, role| {
                let task = Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role,
                };
                (task.name(), lost.contains(&task.name()))
            };
            let tasks = cell.bookings();
            let tasks = tasks.flat_map(|one| one.tasks().map(move |task| (one, task)));
            // The nodes and the matchmakers of the earlier lives of a machine are at its address, and
            // it says that they are lost.
            let at = |id: MachineId| cell.machines()[&id].socket;
            let here = tasks.filter(|(_, (role, on))| {
                let votes = matches!(role, Role::Node(_) | Role::Matchmaker(_));
                on.0 == id || (votes && at(*on) == at(MachineId(id)))
            });
            here.map(|(one, (role, _))| name(one, role)).collect()
        };
        // It answers so, and goes on: a view that changes for no reason is wrong.
        let calls = self.calls(self.machines());
        let mut since = None;
        let request = HealthRequest::default();
        loop {
            let asked = calls.controller(|at| at.health(), &request);
            let asked = self.answer_by(end, asked).await;
            let mut said = match asked.unwrap_or(Err(CallsError::NotReady)) {
                Ok(reply) => reply.machines,
                Err(CallsError::NotReady) => Vec::new(),
                Err(error) => return Err(failed(format!("health: {error}"))),
            };
            self.looker.change_health(&mut said);
            let seen: BTreeMap<u64, Health> =
                said.iter().map(|one| (one.machine, one.health())).collect();
            let lost = self.record.lost_tasks();
            // The tasks of a silent machine go to other ones meanwhile.
            let cell = &self.cell();
            let up = said.iter().filter(|one| one.health() == Health::Answers);
            let mut up = up.map(|one| {
                one.position >= Some(cell.position().0)
                    && (one.tasks.iter())
                        .map(|task| (task.name.clone(), task.lost))
                        .collect::<BTreeMap<_, _>>()
                        == booked(cell, one.machine, &lost)
            });
            let now = self.ctx.time().now();
            since = if seen == *truth && up.all(|fresh| fresh) {
                since.or(Some(now))
            } else {
                None
            };
            if since.is_some_and(|since| now.saturating_sub(since) >= SAME_FOR) {
                let down = truth.values().any(|one| *one == Health::Silent);
                self.record.count(match (down, whole) {
                    (true, true) => "health showed a machine that is down",
                    (true, false) => "health showed a replaced machine and one that is down",
                    (false, true) => "health showed a whole cell",
                    (false, false) => "health showed a replaced machine",
                });
                return Ok(());
            }
            if self.over(end) {
                let why = format!(
                    "health: the controller says {said:?}, the truth is {truth:?}, and {lost:?} are lost"
                );
                return Err(failed(why));
            }
            self.sleep_up_to(POLL).await?;
        }
    }

    /// At the levels with rot, on half of the seeds, one machine that answers
    /// stops, and comes back without the store of one task that its journal can
    /// lose: a replica, or a node or a matchmaker. The faults seldom leave a machine so: they take the whole disk more
    /// often, and then a new machine answers. It gives whether a store is lost.
    async fn lose_one_store(
        &self,
        cell: &Cell,
        bookings: &[Booking],
        truth: &BTreeMap<u64, Health>,
        replicas: bool,
    ) -> SimulationResult<bool> {
        if self.level < Level::Rot || !self.ctx.random().random_bool(0.5) {
            return Ok(false);
        }
        let gone = silent(cell, truth);
        let up = truth.keys().map(|id| MachineId(*id));
        let tasks: Vec<(MachineId, Task)> = up
            .filter(|on| !gone.contains(on))
            .flat_map(|on| {
                let of = bookings.iter();
                let tasks =
                    of.flat_map(move |one| self.record.can_lose(one, on, &silent(cell, truth)));
                tasks.map(move |task| (on, task))
            })
            .filter(|(_, task)| matches!(task.role, Role::Replica(_)) == replicas)
            .collect();
        if tasks.is_empty() {
            return Ok(false);
        }
        // Each role alike: a journal has the most matchmakers.
        let roles: BTreeSet<_> = tasks.iter().map(|(_, task)| task.role.name()).collect();
        let nth = self.ctx.random().random_range(0..roles.len());
        let of = roles.into_iter().nth(nth);
        let tasks = tasks
            .iter()
            .filter(|(_, task)| Some(task.role.name()) == of);
        let tasks: Vec<_> = tasks.collect();
        let (on, task) = *tasks[self.ctx.random().random_range(0..tasks.len())];
        let at = cell.machines()[&on].socket;
        let ip = at.ip().to_string();
        let end = self.ctx.time().now() + HEALTH_FOR;
        self.stops_healthy("after a stop: one machine comes back without a store");
        self.stops_and_starts(at, on, end, || self.record.doom(&ip, task))
            .await?;
        // Before another machine stops: a replica is a copy again only then.
        self.whole_again(end).await?;
        self.record.count(match task.role {
            Role::Node(_) => "machine came back without the store of a node",
            Role::Replica(_) => "machine came back without the store of a replica",
            _ => "machine came back without the store of a matchmaker",
        });
        Ok(true)
    }

    /// The journals go on without the machines that are silent in `truth`.
    /// Under [`Break::PastTheEdge`], one of them loses two members more.
    async fn without_the_silent(
        &self,
        cell: &Cell,
        bookings: &[Booking],
        truth: BTreeMap<u64, Health>,
    ) -> SimulationResult<()> {
        let never = BTreeSet::new();
        if self.planted != Some(Break::PastTheEdge) {
            return Box::pin(self.go_on_without(cell, bookings, truth, &never)).await;
        }
        let mut truth = truth;
        let booking = &bookings[self.ctx.random().random_range(0..bookings.len())];
        let cause = self.stop_two_members(cell, booking, &mut truth)?;
        let ended = self.go_on_without(cell, slice::from_ref(booking), truth, &never);
        Box::pin(ended).await.map_err(|error| {
            let error = error.to_string();
            if error.contains("did not settle") {
                failed(format!("{error}: {cause}"))
            } else {
                failed(error)
            }
        })
    }

    /// Stops two machines at the same time that carry nodes in force of the
    /// journal of `booking`, and one of its matchmakers in force at most
    /// ([`Break::PastTheEdge`]). It gives what the nodes that still run can do:
    /// they are no quorum, and only that stops the heal, because spare nodes run.
    fn stop_two_members(
        &self,
        cell: &Cell,
        booking: &Booking,
        truth: &mut BTreeMap<u64, Health>,
    ) -> SimulationResult<String> {
        let settle = self.settle(cell, booking);
        let in_force: Vec<u64> = settle.members().iter().map(|id| id.0).collect();
        let on: BTreeMap<u64, MachineId> = (booking.nodes.all())
            .map(|(id, on)| (u64::from(node_task(id).0), on))
            .collect();
        let members: Vec<MachineId> = in_force.iter().map(|id| on[id]).collect();
        let matchmakers = self.matchmakers_on(cell, booking);
        let pairs = members.iter().enumerate().flat_map(|(at, one)| {
            let after = members[at + 1..].iter();
            after.map(move |other| [*one, *other])
        });
        let pairs: Vec<[MachineId; 2]> = pairs
            .filter(|pair| !pair.iter().all(|on| matchmakers.contains(on)))
            .collect();
        if pairs.is_empty() {
            return Err(failed("planted break: no two members to stop"));
        }
        for on in pairs[self.ctx.random().random_range(0..pairs.len())] {
            let at = cell.machines()[&on].socket;
            self.record.hold(&at.ip().to_string());
            truth.insert(on.0, Health::Silent);
        }
        self.record.count("planted break");
        let up = |id: &u64| truth.get(&on[id].0) == Some(&Health::Answers);
        let voters: BTreeSet<NodeId> = in_force
            .iter()
            .filter(|id| up(id))
            .copied()
            .map(NodeId)
            .collect();
        let grid = in_force.iter().copied().map(NodeId).collect();
        let grid = AcceptorConfig::new(grid, booking.shape.quorum);
        let phases = match (
            grid.has_phase1_quorum(&voters),
            grid.has_phase2_quorum(&voters),
        ) {
            (true, true) => return Err(failed("planted break: the nodes left are a quorum")),
            (true, false) => "Phase 2",
            (false, true) => "Phase 1",
            (false, false) => "Phase 1 and Phase 2",
        };
        let spares = on.keys().filter(|id| !in_force.contains(id) && up(id));
        Ok(format!(
            "the {} nodes in force that run are no quorum for {phases}, and {} spare nodes run",
            voters.len(),
            spares.count()
        ))
    }

    /// The machines of the matchmakers in force of the journal of `booking`.
    fn matchmakers_on(&self, cell: &Cell, booking: &Booking) -> BTreeSet<MachineId> {
        let settle = self.settle(cell, booking);
        let set: BTreeSet<u64> = settle.matchmakers().iter().map(|id| id.0).collect();
        let all = booking.matchmakers.all();
        all.filter(|(id, _)| set.contains(&u64::from(matchmaker_task(*id).0)))
            .map(|(_, on)| on)
            .collect()
    }

    /// Whether most matchmakers in force of the journal of `booking` have their
    /// store on a machine that is not in `gone`. With fewer, the set can neither
    /// answer nor move.
    fn keeps_set_without(
        &self,
        cell: &Cell,
        booking: &Booking,
        gone: &BTreeSet<MachineId>,
    ) -> bool {
        let settle = self.settle(cell, booking);
        let set = settle.matchmakers();
        let left = booking.matchmakers.all().filter(|(id, on)| {
            let in_force = set
                .iter()
                .any(|one| one.0 == u64::from(matchmaker_task(*id).0));
            let lost = self.record.is_lost(booking, Role::Matchmaker(*id), *on);
            in_force && !gone.contains(on) && !lost
        });
        2 * left.count() > set.len()
    }

    /// In a cell of more than five machines, two machines that have a proxy leader of
    /// one created journal stop at one time, and stay away until a client wrote to it.
    /// The journal takes that write with the proxy leader that is left, or with the new
    /// ones that the cell gives it when the write comes late: journal-sim proves that one
    /// proxy leader is enough. The two start again, and the cell is
    /// whole again. The control journal goes on too: a client needs it to open a journal.
    async fn two_stop_at_one_time(&self) -> SimulationResult<()> {
        let cell = self.cell();
        let in_service = cell.machines().values().filter(|one| one.in_service);
        if self.level < Level::Reboot || in_service.count() <= MACHINES {
            return Ok(());
        }
        let is_away = |on: &MachineId| self.is_on_the_departed(&cell, *on);
        let mut can_stop = Vec::new();
        for one in journals(&cell) {
            let booking = &one.entry.booking;
            let on = proxy_leaders(booking);
            // With two of them on one machine, no pair leaves one.
            if on.len() != 3 || on.iter().any(is_away) {
                continue;
            }
            for stays in &on {
                let two: Vec<MachineId> = on.iter().copied().filter(|on| on != stays).collect();
                let departed = cell.machines().keys().copied().filter(is_away);
                let gone = departed.chain(two.iter().copied()).collect();
                let goes_on = |booking| {
                    self.goes_on_without(&cell, booking, &gone)
                        && self.keeps_set_without(&cell, booking, &gone)
                };
                if goes_on(booking) && goes_on(cell.control()) {
                    can_stop.push((one.clone(), two));
                }
            }
        }
        if can_stop.is_empty() {
            return Ok(());
        }
        let any = self.ctx.random().random_range(0..can_stop.len());
        let (one, two) = can_stop.swap_remove(any);
        let two = two
            .iter()
            .map(|on| cell.machines()[on].socket.ip().to_string());
        let two: Vec<String> = two.collect();
        let id = one.entry.booking.journal;
        let chain = self.chain(id, one.path);
        self.stops_healthy("after a stop: two machines of proxy leaders");
        for ip in &two {
            self.record.hold(ip);
        }
        let end = self.far();
        while two.iter().any(|ip| self.record.is_up(ip)) {
            if self.over(end) {
                return Err(failed("whole: two machines stopped, and they run"));
            }
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        let client = chain::without_patience(&self.client);
        loop {
            let wrote = chain.on_journal(&client, async |mut writer| writer.write_one(end).await);
            if wrote.await? == Some(true) {
                break;
            }
            if self.over(end) {
                let why = format!(
                    "liveness: journal {:x} takes no write while two of its proxy leaders are away",
                    id.0
                );
                return Err(failed(why));
            }
        }
        self.record
            .count("journal took a write while two machines with its proxy leaders were away");
        for ip in &two {
            self.record.give_back(ip);
        }
        let bookings: Vec<Booking> = self.cell().bookings().cloned().collect();
        let none = (BTreeSet::new(), BTreeSet::new());
        self.each_journal(&self.cell(), &bookings, &none.0, &none.1)
            .await?;
        self.whole_again(self.far()).await
    }

    /// On half of the seeds, the machines of two replicas of one journal stop at one
    /// time, or the machine of one when the cell is too small. They stay away until the
    /// cell gave each of these replicas to another machine, and come back with their
    /// disks. On half of these seeds they come back at once, and the machines of the new
    /// replicas, or one of them, stop then for a time, so that few of them copied the log.
    async fn replicas_move(&self) -> SimulationResult<()> {
        // This controller tries its record of the first journal again and again, so no
        // replica of another one moves. The judge must see the spares.
        if self.planted == Some(Break::GivesNoSpare) {
            return Ok(());
        }
        let always = self.planted == Some(Break::DeletesFormerStores);
        if !always && !self.ctx.random().random_bool(0.5) {
            return Ok(());
        }
        let cell = self.cell();
        let Some((journal, on)) = self.replicas_to_move(&cell) else {
            return Ok(());
        };
        let mut of = cell.bookings().filter(|one| one.journal == journal);
        let before = replicas(of.next().expect("a journal of the cell"));
        let ips = on.iter();
        let ips = ips.map(|on| cell.machines()[on].socket.ip().to_string());
        let ips: Vec<String> = ips.collect();
        self.stops_healthy("after a stop: the machines of replicas");
        for ip in &ips {
            self.record.hold(ip);
        }
        let end = self.far();
        let moved = loop {
            let cell = self.cell();
            let mut booking = cell.bookings().filter(|one| one.journal == journal);
            let now = replicas(booking.next().expect("a journal of the cell"));
            if now.is_disjoint(&on) {
                break now;
            }
            if self.over(end) {
                let why = format!(
                    "liveness: journal {:x} keeps its replicas on machines that are down",
                    journal.0
                );
                return Err(failed(why));
            }
            self.ctx.time().sleep(AT_ONCE).await.map_err(failed)?;
        };
        let cell = self.cell();
        let new: BTreeSet<MachineId> = moved.difference(&before).copied().collect();
        // Both, or one of them when the journals need the other one.
        let one = new.iter().map(|on| BTreeSet::from([*on]));
        let new = std::iter::once(new.clone())
            .chain(one)
            .find(|new| self.can_stop(&cell, new));
        let at_once = always || self.ctx.random().random_bool(0.5);
        if !at_once {
            self.whole_again(self.far()).await?;
        } else if let Some(new) = new {
            let new = new.iter();
            let new = new.map(|on| cell.machines()[on].socket.ip().to_string());
            let new: Vec<String> = new.collect();
            self.stops_healthy("after a stop: the machines of the new replicas");
            for ip in &new {
                self.record.hold(ip);
            }
            for ip in &ips {
                self.record.give_back(ip);
            }
            // Shorter or longer than the silence after which the replicas move again.
            let away = Duration::from_secs(self.ctx.random().random_range(5..90));
            self.ctx.time().sleep(away).await.map_err(failed)?;
            for ip in &new {
                self.record.give_back(ip);
            }
            self.record.count(NEW_STOPS);
        }
        for ip in &ips {
            self.record.give_back(ip);
        }
        self.record.count(match on.len() {
            1 => ONE_REPLICA,
            _ => TWO_REPLICAS,
        });
        let bookings: Vec<Booking> = self.cell().bookings().cloned().collect();
        let none = (BTreeSet::new(), BTreeSet::new());
        self.each_journal(&self.cell(), &bookings, &none.0, &none.1)
            .await?;
        self.whole_again(self.far()).await
    }

    /// Whether the machines of `on` can stop at one time: every journal of `cell` goes on
    /// without them, maybe with one replica, three machines are left for its
    /// replicas, and the election keeps most of its registers in force.
    fn can_stop(&self, cell: &Cell, on: &BTreeSet<MachineId>) -> bool {
        let is_away = |on: &MachineId| self.is_on_the_departed(cell, *on);
        let in_service = cell.machines().iter().filter(|(_, one)| one.in_service);
        let up = in_service.filter(|(on, _)| !is_away(on)).count();
        let departed: BTreeSet<_> = cell.machines().keys().copied().filter(is_away).collect();
        let gone: BTreeSet<MachineId> = departed.union(on).copied().collect();
        let goes_on = |booking: &Booking| {
            self.quorums_go_on_without(cell, booking, &gone)
                && self.record.replicas_without(booking, &gone) > 0
                && self.keeps_set_without(cell, booking, &gone)
        };
        up >= on.len() + REPLICAS
            && cell.bookings().all(goes_on)
            && self.keeps_registers_without(cell, &gone)
    }

    /// Whether the election keeps most of its registers in force while the machines of
    /// `gone` are down. With fewer, the cell gets no new controller.
    fn keeps_registers_without(&self, cell: &Cell, gone: &BTreeSet<MachineId>) -> bool {
        let plan = self.record.plan().expect("the cell is formed");
        let runs = registers_without(cell, &plan.registers(), gone);
        self.record.reigns().keeps_registers(&runs)
    }

    /// A journal of `cell`, and two machines of its replicas that can stop at one time,
    /// or one when no two can ([`Self::can_stop`]).
    fn replicas_to_move(&self, cell: &Cell) -> Option<(JournalId, BTreeSet<MachineId>)> {
        let sets = |size: usize| -> Vec<_> {
            let of = |booking: &Booking| {
                let on: Vec<MachineId> = replicas(booking).into_iter().collect();
                let sets: Vec<BTreeSet<MachineId>> = match size {
                    1 => on.iter().map(|on| BTreeSet::from([*on])).collect(),
                    // All but one of the three.
                    _ => (on.iter())
                        .map(|stays| on.iter().copied().filter(|on| on != stays).collect())
                        .collect(),
                };
                let journal = booking.journal;
                sets.into_iter().map(move |on| (journal, on))
            };
            let sets = cell.bookings().flat_map(of);
            sets.filter(|(_, on)| on.len() == size && self.can_stop(cell, on))
                .collect()
        };
        let mut can = sets(2);
        if can.is_empty() {
            can = sets(1);
        }
        if can.is_empty() {
            return None;
        }
        Some(can.swap_remove(self.ctx.random().random_range(0..can.len())))
    }

    /// Stops one machine that every journal can heal without, or, short of a
    /// spare node, go on without, and that leaves the election most of its registers
    /// in force. It stops one on half of the calls while no
    /// machine was replaced, and always when one was, or when some journals heal
    /// without a machine and others do not. Half of the time it is the machine
    /// that leaves some journal with the fewest proxy leaders or replicas. Else it
    /// is one that some journals heal without and others do not, when there is
    /// one. It gives the address of the machine.
    fn hold_one(
        &self,
        cell: &Cell,
        bookings: &[Booking],
        truth: &mut BTreeMap<u64, Health>,
    ) -> Option<SocketAddr> {
        let whole = is_whole(cell);
        let silent = silent(cell, truth);
        let can_stop: Vec<u64> = (truth.iter())
            .filter(|(id, health)| {
                let mut gone = silent.clone();
                gone.insert(MachineId(**id));
                let heals = |booking: &Booking| {
                    let heals = self.record.heals_without(booking, &gone)
                        || self.goes_on_without(cell, booking, &gone);
                    heals && self.keeps_set_without(cell, booking, &gone)
                };
                **health == Health::Answers
                    && bookings.iter().all(heals)
                    && self.keeps_registers_without(cell, &gone)
            })
            .map(|(id, _)| *id)
            .collect();
        // One that leaves some journal short of a spare node, and not each one.
        let mixed = |id: &&u64| {
            let mut gone = silent.clone();
            gone.insert(MachineId(**id));
            let heals = |booking: &Booking| self.record.heals_without(booking, &gone);
            let heal = bookings.iter().filter(|booking| heals(booking)).count();
            (1..bookings.len()).contains(&heal)
        };
        let mixed: Vec<u64> = can_stop.iter().filter(mixed).copied().collect();
        // This break stops its two machines later, from a cell that is whole.
        let held = self.planted != Some(Break::PastTheEdge)
            && !can_stop.is_empty()
            && (!whole
                || !mixed.is_empty()
                || matches!(
                    self.planted,
                    Some(
                        Break::NeverReplaces
                            | Break::KeepsMovedTasks
                            | Break::HidesAWait
                            | Break::StatusMistakesTheWait
                            | Break::StatusForgetsTheTime
                    )
                )
                || self.ctx.random().random_bool(0.5));
        if held {
            let among = if mixed.is_empty() { &can_stop } else { &mixed };
            let mut id = among[self.ctx.random().random_range(0..among.len())];
            if self.ctx.random().random_bool(0.5) {
                id = self.fewest_left(bookings, truth, &can_stop);
            }
            truth.insert(id, Health::Silent);
            let carries = |booking| self.matchmakers_on(cell, booking).contains(&MachineId(id));
            if bookings.iter().any(carries) {
                self.record
                    .count("machine with a matchmaker in force held down");
            }
            let at = cell.machines()[&MachineId(id)].socket;
            self.record.hold(&at.ip().to_string());
            return Some(at);
        }
        None
    }

    /// The machine of `can_stop` that leaves some journal of `bookings` with the
    /// fewest tasks of one role that has no spare, a proxy leader or a replica.
    /// On a tie, it leaves the task `kept`: a control with one task less stops
    /// the journals that are left with the first one.
    fn fewest_left(
        &self,
        bookings: &[Booking],
        truth: &BTreeMap<u64, Health>,
        can_stop: &[u64],
    ) -> u64 {
        let (of, fixed) = match self.planted {
            Some(Break::TwoProxyLeaders) => (IndexRole::ProxyLeader, true),
            Some(Break::TwoReplicas) => (IndexRole::Replica, true),
            _ if self.ctx.random().random_bool(0.5) => (IndexRole::ProxyLeader, false),
            _ => (IndexRole::Replica, false),
        };
        let seats = Shape::CELL.index_seats().filter(|seat| seat.role == of);
        let kept = if fixed {
            0
        } else {
            self.ctx.random().random_range(0..seats.count())
        };
        let left = |without: u64, booking: &Booking| {
            let runs =
                |on: MachineId| on.0 != without && truth.get(&on.0) == Some(&Health::Answers);
            let left: Vec<usize> = (booking.tasks())
                .filter_map(|(role, on)| match (of, role) {
                    (IndexRole::ProxyLeader, Role::ProxyLeader(index))
                    | (IndexRole::Replica, Role::Replica(index))
                        if runs(on) =>
                    {
                        Some(index)
                    }
                    _ => None,
                })
                .collect();
            (left.len(), !left.contains(&kept))
        };
        let fewest = (can_stop.iter())
            .min_by_key(|one| bookings.iter().map(|booking| left(**one, booking)).min());
        *fewest.expect("a machine can stop")
    }

    /// Whether the journal of `booking` goes on while the machines of `gone` are
    /// down: its quorums do, the matchmakers that are left fill its set, and a majority
    /// of the replicas is left.
    fn goes_on_without(&self, cell: &Cell, booking: &Booking, gone: &BTreeSet<MachineId>) -> bool {
        self.quorums_go_on_without(cell, booking, gone)
            && self.record.keeps_matchmakers_without(booking, gone)
            && self.record.keeps_replicas_without(booking, gone)
    }

    /// Whether the nodes in force that are left without the machines of `gone` are
    /// quorums of the journal of `booking`, and each role with no disk has a task left.
    fn quorums_go_on_without(
        &self,
        cell: &Cell,
        booking: &Booking,
        gone: &BTreeSet<MachineId>,
    ) -> bool {
        let settle = self.settle(cell, booking);
        let in_force: BTreeSet<u64> = settle.members().iter().map(|id| id.0).collect();
        let down = (booking.nodes.all())
            .filter(|(id, on)| in_force.contains(&u64::from(node_task(*id).0)) && gone.contains(on))
            .count();
        !in_force.is_empty()
            && down <= booking.shape.quorum.tolerated_failures(in_force.len())
            && keeps_diskless_without(booking, gone)
    }

    /// Each journal of `bookings` goes on while the machines that are silent in
    /// `truth` stay away. A journal that can heal without them settles, and takes
    /// a write. A journal that is short of a spare node takes a write. Each one
    /// moves its matchmakers off these machines. When every journal can heal, the
    /// machines stay away to the end, a machine with a new id runs no task of the
    /// old one, and one more machine may stop ([`Runtime::hold_one`]): the journals
    /// then go on without that one too. The machines of `away` stopped before it.
    /// When a journal is short, the machine that stopped last comes back with its
    /// disk, and the whole cell settles: the pool of the nodes
    /// ([`paros_journal::shard`]) wants a copy on each of its machines again.
    ///
    /// The numbers of the machines are judged here, once the matchmakers left the
    /// machines that are silent ([`Self::true_waits`]).
    async fn go_on_without(
        &self,
        cell: &Cell,
        bookings: &[Booking],
        mut truth: BTreeMap<u64, Health>,
        away: &BTreeSet<MachineId>,
    ) -> SimulationResult<()> {
        let gone = silent(cell, &truth);
        if gone.is_empty() {
            return self.true_waits(&truth).await;
        }
        let short: BTreeSet<JournalId> = (bookings.iter())
            .filter(|booking| !self.record.heals_without(booking, &gone))
            .map(|booking| booking.journal)
            .collect();
        let is_held = |on: &MachineId| self.is_held(cell, *on);
        let back: BTreeSet<MachineId> = (gone.iter().copied())
            .filter(|on| !short.is_empty() && is_held(on) && !away.contains(on))
            .collect();
        for booking in bookings {
            let stores = shape::now(booking).filter(|(role, _)| !diskless(*role));
            let stay = stores.filter(|(_, on)| gone.contains(on) && !back.contains(on));
            for (role, on) in stay.filter(|(_, on)| !self.is_on_the_departed(cell, *on)) {
                let task = Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role,
                };
                let ip = cell.machines()[&on].socket.ip().to_string();
                self.record.lose_with_disk(task, &ip, &self.ctx);
            }
        }
        if !short.is_empty() && short.len() < bookings.len() {
            self.record
                .count("journal healed while another one was short of a node");
        }
        let each = self.each_journal(cell, bookings, &short, &back);
        Part::Journals.piece(each).await?;
        // Only then can the next machine stop: the journals lost a task of a role.
        Part::Journals.piece(self.whole_again(self.far())).await?;
        let (cell, bookings) = &self.as_now(bookings);
        let is_down = |on: &&MachineId| {
            is_held(on) || cell.machines()[on].in_service && self.is_on_the_departed(cell, **on)
        };
        self.record
            .count(match gone.iter().filter(is_down).count() {
                0 => "journals went on after a machine was replaced",
                1 => "journals went on without one machine",
                2 => "journals went on without two machines",
                _ => "journals went on without three machines",
            });
        let leave = self.matchmakers_leave(cell, bookings, &gone);
        Part::Journals.piece(leave).await?;
        self.true_waits(&truth).await?;
        if short.is_empty() {
            // Each journal healed, so its quorums can lose one more member.
            if let Some(at) = self.hold_one(cell, bookings, &mut truth) {
                self.stops_healthy("after a stop: one more machine stays away");
                let end = self.ctx.time().now() + HEALTH_FOR;
                self.look_until_silent(at, end).await?;
                self.true_status(&truth).await?;
                self.record
                    .count("one more machine held down after the journals healed");
                return Box::pin(self.go_on_without(cell, bookings, truth, &gone)).await;
            }
        }
        if !short.is_empty() {
            let enough = |truth: &BTreeMap<u64, Health>| {
                let answer = truth.values().filter(|one| **one == Health::Answers);
                answer.count() >= Shape::CELL.members()
            };
            let cannot = !enough(&truth);
            if cannot {
                if self.planted == Some(Break::PlacesTooEarly) {
                    self.record.count("planted break");
                    for on in &back {
                        let at = cell.machines()[on].socket;
                        self.record.give_back(&at.ip().to_string());
                    }
                }
                self.cannot_place().await?;
            }
            for on in &back {
                let at = cell.machines()[on].socket;
                self.record.give_back(&at.ip().to_string());
                truth.insert(on.0, Health::Answers);
            }
            let none = (BTreeSet::new(), BTreeSet::new());
            let each = self.each_journal(cell, bookings, &none.0, &none.1);
            Part::Journals.piece(each).await?;
            let end = self.far();
            Part::Journals.piece(self.whole_again(end)).await?;
            self.true_status(&truth).await?;
            self.true_waits(&truth).await?;
            self.record.count("cell settled with its machine back");
            // A machine that is gone for good does not come back.
            if cannot && enough(&truth) {
                Box::pin(self.places_again()).await?;
            }
        }
        Ok(())
    }

    /// The set in force of the matchmakers of each journal of `bookings` moves off
    /// the machines of `gone`: a spare takes the place of each one, and every
    /// member of the new set serves it.
    async fn matchmakers_leave(
        &self,
        cell: &Cell,
        bookings: &[Booking],
        gone: &BTreeSet<MachineId>,
    ) -> SimulationResult<()> {
        let end = self.far();
        for booking in bookings {
            loop {
                let on = self.matchmakers_on(cell, booking);
                let open = self.settle(cell, booking).matchmakers_not_serving();
                if !on.is_empty() && on.is_disjoint(gone) && open.is_empty() {
                    break;
                }
                if self.over(end) {
                    let why = if !on.is_empty() && on.is_disjoint(gone) {
                        format!("has matchmakers that do not serve: {open:?}")
                    } else {
                        format!(
                            "does not move its matchmakers off the machines that are down: \
                             they are on {on:?}, and down are {gone:?}"
                        )
                    };
                    let id = booking.journal.0;
                    return Err(failed(format!("liveness: journal {id:x} {why}")));
                }
                self.sleep_up_to(POLL).await?;
            }
        }
        Ok(())
    }

    /// Each journal of `bookings` settles, or only goes on when it is one of
    /// `short`, at the same time. The machines of `back` are down now and come
    /// back later: a journal settles as if their nodes were lost.
    async fn each_journal(
        &self,
        cell: &Cell,
        bookings: &[Booking],
        short: &BTreeSet<JournalId>,
        back: &BTreeSet<MachineId>,
    ) -> SimulationResult<()> {
        let end = self.far();
        let plan = self.record.plan().expect("the cell is formed");
        let creator = self.creator();
        let each = bookings.iter().map(|booking| {
            let config = cell.describe(booking).config();
            let (creator, plan) = (&creator, &plan);
            async move {
                let pen = if booking.journal == plan.control().journal {
                    Pen::Controller(creator)
                } else if booking.journal == plan.election().journal {
                    Pen::Candidate
                } else {
                    let created = journals(cell)
                        .find(|one| one.entry.booking.journal == booking.journal)
                        .expect("a person created each other journal");
                    let chain = self.chain(booking.journal, created.path);
                    let is_short = short.contains(&booking.journal);
                    let away = away(booking, back);
                    return Box::pin(self.settles_with(&chain, &config, end, is_short, &away))
                        .await;
                };
                if short.contains(&booking.journal) {
                    self.goes_on_alone(&config, pen, end).await
                } else {
                    let away = away(booking, back);
                    self.settles_alone(&config, pen, end, &away).await
                }
            }
        });
        future::try_join_all(each).await?;
        Ok(())
    }

    /// The journal of `config` is short of a node. It takes a write with the
    /// members that are left, and holds every acknowledged one.
    async fn goes_on_alone(
        &self,
        config: &JournalConfig,
        pen: Pen<'_, '_>,
        end: Duration,
    ) -> SimulationResult<()> {
        let id = config.journal;
        let (journal, receiver) = self.open(config)?;
        let work = async {
            if !self.write_one(pen, &journal, end).await? {
                let why = format!(
                    "liveness: journal {:x} takes no write short of a node",
                    id.0
                );
                return Err(failed(why));
            }
            if !self.read_whole(&journal, id, end).await? {
                let why = format!("liveness: journal {:x} gives no read short of a node", id.0);
                return Err(failed(why));
            }
            self.record.count("journal went on short of a node");
            Ok(())
        };
        receiving(work, receiver).await
    }

    /// The clients of the created journal `id` of the namespace `path`.
    fn chain(&self, id: JournalId, path: NamespacePath) -> Chain {
        Chain::new(&self.ctx, id, path, self.planted)
    }

    /// [`Runtime::settles`], or [`Runtime::goes_on_alone`] when the journal is
    /// `short` of a node, while a client of `chain` writes.
    async fn settles_with(
        &self,
        chain: &Chain,
        config: &JournalConfig,
        end: Duration,
        short: bool,
        away: &[Event],
    ) -> SimulationResult<()> {
        let client = chain::without_patience(&self.client);
        while !self.over(end) {
            let settled = chain.on_journal(&client, async |writer| {
                let writer = Mutex::new(writer);
                let pen = Pen::Client(&writer);
                if short {
                    self.goes_on_alone(config, pen, end).await
                } else {
                    self.settles_alone(config, pen, end, away).await
                }
            });
            if settled.await?.is_some() {
                return Ok(());
            }
        }
        Err(failed("liveness: a created journal does not open by name"))
    }

    /// [`Runtime::settles`], through a handle of its own.
    async fn settles_alone(
        &self,
        config: &JournalConfig,
        pen: Pen<'_, '_>,
        end: Duration,
        away: &[Event],
    ) -> SimulationResult<()> {
        let (journal, receiver) = self.open(config)?;
        receiving(self.settles(config, &journal, pen, end, away), receiver).await
    }

    /// The journal of `config` settles, takes a write, and holds every
    /// acknowledged one. The judge takes `away` for a part of the story, and the
    /// record of the run does not hold it.
    async fn settles(
        &self,
        config: &JournalConfig,
        journal: &SimHandle,
        pen: Pen<'_, '_>,
        end: Duration,
        away: &[Event],
    ) -> SimulationResult<()> {
        let registry = self.record.journal(config.journal, &self.ctx);
        self.declare(config, &registry);
        self.wait_settled(config, &registry, journal, pen, end, away)
            .await?;
        if !self.write_one(pen, journal, end).await? {
            let why = "liveness: a settled journal did not take a write";
            // The program does not write there: it asks the controller.
            return Err(match pen {
                Pen::Controller(_) => Part::Controller.fails(why),
                _ => failed(why),
            });
        }
        self.wait_settled(config, &registry, journal, pen, end, away)
            .await?;
        let read = async {
            if self.read_whole(journal, config.journal, end).await? {
                Ok(())
            } else {
                Err(failed("liveness: a journal did not answer the last read"))
            }
        };
        Part::Records.of(&self.record, read).await
    }

    /// Tells the judge of the quiet tail the shape of the journal.
    fn declare(&self, config: &JournalConfig, registry: &Registry) {
        let window = config.tunables.tick
            * u32::try_from(config.tunables.election_ticks.1).unwrap_or(u32::MAX);
        // A machine that came back still runs a node or a matchmaker whose seat another
        // one has, and the journal can have it in force. The configuration does not
        // name it.
        let cell = self.cell();
        let mut bookings = cell.bookings();
        let booking = bookings.find(|one| one.journal == config.journal);
        let left = booking.into_iter().flat_map(|booking| {
            let left = booking.tasks().filter(|(role, _)| booking.was_left(*role));
            left.filter(|(_, on)| cell.machines()[on].in_service)
        });
        let left: Vec<Role> = left.map(|(role, _)| role).collect();
        let left_nodes = left.iter().filter_map(|role| match role {
            Role::Node(id) => Some(id),
            _ => None,
        });
        let left_matchmakers = left.iter().filter_map(|role| match role {
            Role::Matchmaker(id) => Some(id),
            _ => None,
        });
        let nodes = config.nodes.keys().chain(left_nodes);
        let pool = nodes.map(|id| node_task(*id)).collect();
        let replicas = 0..config.replicas.len();
        let replicas = replicas.map(|index| record::task_id(Role::Replica(index)));
        let matchmakers = config.matchmakers.keys().chain(left_matchmakers);
        let matchmakers = matchmakers.map(|id| matchmaker_task(*id)).collect();
        let now = self.now_ms();
        registry.record(now, Event::Pool(pool));
        registry.record(now, Event::MatchmakerPool(matchmakers));
        registry.record(now, Event::Replicas(replicas.collect()));
        let window_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
        registry.record(now, Event::Pace { window_ms });
    }

    /// Tells the judge of the quiet tail what each replica of the journal learned.
    fn tell_learned(&self, config: &JournalConfig, registry: &Registry) {
        for index in 0..config.replicas.len() {
            let role = Role::Replica(index);
            let end = self.record.learned(config.journal, role);
            let replica = record::task_id(role);
            registry.record(self.now_ms(), Event::ReplicaHolds { replica, end });
        }
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.ctx.time().now().as_millis()).unwrap_or(u64::MAX)
    }

    /// Waits until the journal settled and stayed so. While a spare is not
    /// whole, it writes one record at each look: a spare can wait for the
    /// journal to choose more slots.
    async fn wait_settled(
        &self,
        config: &JournalConfig,
        registry: &Registry,
        journal: &SimHandle,
        pen: Pen<'_, '_>,
        end: Duration,
        away: &[Event],
    ) -> SimulationResult<()> {
        let mut judge = Settle::default();
        let mut read = 0;
        let mut away = [away, &self.kept_off(config.journal)].concat();
        loop {
            self.tell_learned(config, registry);
            registry.record(self.now_ms(), Event::Poll);
            for event in registry.since(read) {
                judge.observe(&event);
                read += 1;
            }
            // After the story so far, once: these machines run nothing now.
            for event in mem::take(&mut away) {
                judge.observe(&Stamped {
                    seq: u64::try_from(read).unwrap_or(u64::MAX),
                    time_ms: self.now_ms(),
                    event,
                });
            }
            let open = judge.unsettled();
            if open.is_empty() && judge.steady() {
                return Ok(());
            }
            if self.over(end) {
                let journal = config.journal.0;
                let open = if open.is_empty() {
                    judge.unsteady().unwrap_or_default()
                } else {
                    open.join("; ")
                };
                return Err(failed(format!(
                    "liveness: journal {journal:x} did not settle: {open}"
                )));
            }
            if !judge.spares_not_whole().is_empty() {
                let soon = self.ctx.time().now() + POLL;
                // The next look names what is still open when the write did
                // not end.
                self.write_one(pen, journal, soon.min(end)).await?;
            }
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
    }

    /// What [`kept_off`] says of `journal` now.
    fn kept_off(&self, journal: JournalId) -> Vec<Event> {
        let cell = self.cell();
        let mut bookings = cell.bookings();
        let booking = bookings.find(|one| one.journal == journal);
        let booking = booking.expect("a journal of the cell");
        let left = |on| self.is_on_the_departed(&cell, on);
        kept_off(booking, left, |on| self.is_held(&cell, on))
    }

    /// Whether the harness holds `machine` down now.
    fn is_held(&self, cell: &Cell, machine: MachineId) -> bool {
        let one = &cell.machines()[&machine];
        one.in_service && self.record.is_held(&one.socket.ip().to_string())
    }

    /// Whether `machine` had the address of the machine that is gone for good.
    fn is_on_the_departed(&self, cell: &Cell, machine: MachineId) -> bool {
        let at = cell.machines()[&machine].socket;
        self.record.has_left(&at.ip().to_string())
    }

    /// Waits until `pen` wrote one record more. `false` when the journal did
    /// not take it before `end`.
    async fn write_one(
        &self,
        pen: Pen<'_, '_>,
        journal: &SimHandle,
        end: Duration,
    ) -> SimulationResult<bool> {
        match pen {
            Pen::Controller(creator) => creator.create_tenant(end).await,
            Pen::Candidate => self.resigns_late(journal, end).await,
            Pen::Client(writer) => writer.lock().await.write_one(end).await,
        }
    }

    /// Writes one record to `journal`, the one of the election: a resignation that
    /// lands late, for a session that is not there. It ends nothing. `false` when the
    /// journal did not take it before `end`.
    async fn resigns_late(&self, journal: &SimHandle, end: Duration) -> SimulationResult<bool> {
        let session = Session(Seq(u64::MAX));
        let record = LogRecord::Command(Resign { session }.encode()).encode();
        let ledger = self.record.ledger(self.cell().election().journal);
        while !self.over(end) {
            if let Some(view) = view(journal).await? {
                ledger.sends_one_more(record.as_bytes());
                let records = vec![record.clone()];
                match journal
                    .write(LeaderUuid::UNSET, view.next_seq, records)
                    .await
                {
                    Ok(written) => {
                        let took = ledger.acknowledge(written.seq.0, record.as_bytes());
                        took.map_err(failed)?;
                        return Ok(true);
                    }
                    Err(CallError::Unknown) => {}
                    Err(error) => return Err(refused(&error)),
                }
            }
            self.sleep_up_to(POLL).await?;
        }
        Ok(false)
    }
}

/// The view of `journal`, or `None` without an answer.
async fn view(journal: &SimHandle) -> SimulationResult<Option<JournalView>> {
    match journal.read(Seq(0), 1).await {
        Ok(page) => Ok(Some(page.view)),
        Err(CallError::Truncated(view)) => Ok(Some(view)),
        Err(CallError::Unknown) => Ok(None),
        Err(error) => Err(refused(&error)),
    }
}

/// A refusal that a correct journal never gives to this program.
fn refused(error: &CallError) -> SimulationError {
    failed(format!("a journal refused a correct call: {error:?}"))
}

#[cfg(test)]
mod tests {
    use moonpool_sim::{buggify_init, buggify_reset};
    use paros_control::cell::{CellId, Command, TenantId, UniverseId, WriteLimits};
    use paros_replicated_state_machine::StateMachine;

    use super::*;

    #[test]
    fn a_journal_waits_for_no_machine_that_left_before_its_format() {
        buggify_init(0.0);
        let (_, cell) = five_machines();
        let config = cell.describe(cell.control()).config();
        let journal = config.journal;
        let record = Record::default();
        forming::book(&cell, &config, |_| true);
        let mut hosts = still_declared(&record, &[])[&journal].clone();
        assert!(hosts.len() > 1);
        record.leaves("10.0.0.1");
        assert!(hosts.remove("10.0.0.1:4500"));
        assert_eq!(still_declared(&record, &[])[&journal], hosts);

        // The program of the other cell judges the machines of that cell.
        let near = "10.0.0.2:4500";
        let mut others = hosts.clone();
        assert!(others.remove(near));
        let near = [near.parse().expect("a socket")];
        assert_eq!(still_declared(&record, &near)[&journal], others);

        // Only the machine that left did not format its stores.
        for host in hosts {
            forming::formatted(journal, host.parse().expect("a socket"));
        }
        assert_eq!(forming::waiting().len(), 1);
        assert_eq!(still_declared(&record, &[]), BTreeMap::new());
        buggify_reset();
    }

    /// A cell of five machines, at 10.0.0.1 to 10.0.0.5.
    fn five_machines() -> (Plan, Cell) {
        let ids = CellIds {
            universe: UniverseId(0x0A11),
            cell: CellId(0xCE),
            tenant: TenantId(1),
            control: JournalId(2),
            election: JournalId(3),
        };
        let machines = (1..=5).map(|n| {
            let ip = [10, 0, 0, u8::try_from(n).expect("small")];
            (MachineId(n), SocketAddr::from((ip, 4500)))
        });
        let plan = Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan");
        let cell = Cell::formed(&plan);
        (plan, cell)
    }

    #[test]
    fn a_machine_that_replaced_another_one_has_its_register() {
        let (plan, mut cell) = five_machines();
        let registers = plan.registers();
        let gone = BTreeSet::from([MachineId(1), MachineId(3)]);
        let without = [false, true, false, true, true];
        assert_eq!(registers_without(&cell, &registers, &gone), without);

        // Another machine is now at the address of the first one, and the third is held.
        let socket = cell.machines()[&MachineId(1)].socket;
        let replaces = Some(MachineId(1));
        let register = Command::Register {
            machine: MachineId(6),
            socket,
            replaces,
        };
        cell.apply(Seq(0), register).expect("registered");
        let without = [true, true, false, true, true];
        assert_eq!(registers_without(&cell, &registers, &gone), without);
        let gone = BTreeSet::from([MachineId(1), MachineId(6)]);
        let without = [false, true, true, true, true];
        assert_eq!(registers_without(&cell, &registers, &gone), without);
    }

    #[test]
    fn a_matchmaker_is_down_while_its_machine_is_kept_off() {
        let (_, cell) = five_machines();
        let booking = cell.control();
        let none = |_| false;
        assert_eq!(kept_off(booking, none, none), Vec::new());

        for machine in (1..=5).map(MachineId) {
            let is_it = |on| on == machine;
            let nodes = booking.nodes.all().filter(|(_, on)| *on == machine);
            let nodes = nodes.map(|(id, _)| Event::Wiped {
                acceptor: AcceptorId(node_task(id).0.into()),
            });
            let nodes: Vec<Event> = nodes.collect();
            let matchmakers = booking.matchmakers.all();
            let matchmakers = matchmakers.filter(|(_, on)| *on == machine);
            let matchmakers = matchmakers.map(|(id, _)| Event::MatchmakerDown {
                matchmaker: MatchmakerRef(matchmaker_task(id).0.into()),
            });
            let matchmakers: Vec<Event> = matchmakers.collect();
            assert_eq!(kept_off(booking, none, is_it), matchmakers);
            let left = kept_off(booking, is_it, none);
            assert_eq!(left.len(), nodes.len() + matchmakers.len());
            assert!(
                nodes
                    .iter()
                    .chain(&matchmakers)
                    .all(|one| left.contains(one))
            );
            assert_eq!(away(booking, &BTreeSet::from([machine])), nodes);
        }
    }
}
