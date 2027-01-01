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
//! **The quiet tail.** Every machine comes in service, and a controller serves. The program
//! creates the second journal on the seeds where `run` asks for one, and the control journal
//! must get shorter. The program writes to each journal, and waits until the whole cell is settled
//! ([`settled`]), with the check of the end of a run that all the simulations share
//! ([`journal_sim::end`]). It then writes to each journal once more and reads it whole. A client
//! that has only the name of a created journal reads it too. After these judges, machines stop: one
//! starts again, so it reads a control journal that starts at a checkpoint, and others come back
//! without a store or stay away. After each stop the cell must settle in the same way.
//! One [`Budget`] covers all from the last fault to the first stop, and one more goes from each
//! act of the test on a machine: a stop, or a return.
//!
//! **In waves.** The faults of a run in [`waves`] come in two windows with a
//! gap between them. The program goes on with `cell init` in the gap, its
//! writers are slower there, and the quiet tail runs inside `run`, after the
//! last window.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::slice;
use std::time::Duration;

use async_trait::async_trait;
use futures::channel::mpsc::{UnboundedReceiver, unbounded};
use futures::future::{self, BoxFuture, Either};
use futures::stream::{FuturesUnordered, StreamExt};
use journal_sim::end::{Budget, End, LOOKS, Left};
use journal_sim::event::{AcceptorId, CallId, ClientId, Event, MatchmakerRef, Registry};
use journal_sim::judge::settle::Settle;
use journal_sim::level::Level;
use journal_sim::operation::{self, Answer, Operation};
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
use paros_protocol::{Health, HealthReply, HealthRequest, MachineHealth, OpenRequest};
use paros_replicated_state_machine::journal::Page;
use paros_replicated_state_machine::record::Record as LogRecord;
use parosctl::status::{MachineState, Report};
use parosd::join::{self, JoinError};

use crate::campaign::Tally;
use crate::chain::{self, Chain};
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

mod settled;

use settled::{Kept, Whole};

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

/// How long the cell may be not settled or silent, from the last fault
/// ([`journal_sim::end::Budget`]): it does the rest of its work in it, and becomes healthy.
/// The time starts again at each act of the test on a machine, a stop or a return
/// ([`Runtime::acts`]), and at nothing else.
const QUIET_FOR: Duration = Duration::from_secs(180);

/// No end of its own: the [`Budget`] of the run ends the work.
const NEVER: Duration = Duration::MAX;

/// The fault point of parosd between the write of a creation and its answer.
const DIES_BEFORE_ITS_ANSWER: &str =
    "parosd: the cell controller wrote a record and did not answer";

/// The point of parosd where the answer of a creation is lost.
const LOSES_ITS_ANSWER: &str = "parosd: the answer of the cell controller is lost";

/// How long a client asks for a journal that has too few machines.
const TOO_FEW_FOR: Duration = Duration::from_secs(5);

/// More records than a checkpoint of the cell of a run has.
const CHECKPOINT: u64 = 6;

/// The journals of the cell that can never have a new leader, and why
/// ([`Runtime::lost_for_good`]).
type LostForGood = BTreeMap<JournalId, String>;

/// Why a journal that was lost for good `before` a call is lost after it, if one is: no answer
/// of that call can say that the cell is ready.
fn still_lost<'a>(before: &LostForGood, after: &'a LostForGood) -> Option<&'a str> {
    let mut lost = after.iter().filter(|(id, _)| before.contains_key(id));
    lost.next().map(|(_, why)| why.as_str())
}

/// How a run of `cell init` ended, and the journals that were lost for good when it
/// began.
struct Init {
    lost: LostForGood,
    ended: Result<Vec<(SocketAddr, Formed)>, InitError>,
}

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

/// The task `role` of the journal of `booking`.
fn task(booking: &Booking, role: Role) -> Task {
    Task {
        tenant: booking.tenant,
        journal: booking.journal,
        role,
    }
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
/// is back. [`Runtime::matchmakers_that_stay`] judges that the set in force leaves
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
        Record::of(ctx).has_world(ctx);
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
        let since = last_fault + now.saturating_sub(ended);
        let tail = Box::pin(beside(runtime.quiet_tail(since), driver));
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

/// What the wait before the last work asks of the cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Start {
    /// It is settled at three looks in a row: the faults stopped.
    Stays,
    /// It is settled at one look: the harness stopped a machine, or brought one back. The three
    /// looks that decide come after the last write.
    Once,
}

impl Start {
    /// The one of the checks that `record` runs now.
    fn of(record: &Record) -> Self {
        if record.is_after_an_act() {
            Self::Once
        } else {
            Self::Stays
        }
    }
}

/// Runs the last work of a cell: `writes`, then `reads`. It waits first until the cell is
/// settled as `start` asks, and gives the time at which it was. After the work the cell must be
/// settled at three looks in a row, and this decides. When `wins`, the number of controllers so
/// far, changed since the writes began, the controller did not stay, and the work comes again.
/// The time of a new round is spent for good, so the controller can not change for ever.
async fn last_work<W, R>(
    (ctx, looks): (&SimContext, &mut End<'_>),
    start: Start,
    left: &Left<'_>,
    wins: impl Fn() -> usize,
    writes: impl Fn() -> W,
    reads: impl Fn() -> R,
) -> SimulationResult<Duration>
where
    W: Future<Output = SimulationResult<()>>,
    R: Future<Output = SimulationResult<()>>,
{
    match start {
        Start::Stays => looks.settle().await?,
        Start::Once => looks.reaches().await?,
    }
    let settled = ctx.time().now();
    loop {
        let before = wins();
        looks.writes(left, writes()).await?;
        looks.reads(left, reads()).await?;
        looks.settle().await?;
        if wins() == before {
            return Ok(settled);
        }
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

/// Asks with `ask` until one answer is true: `None`. An answer that no time heals is an error,
/// and makes the run red. The run goes on to its real end, so it asks again. It fails when the
/// budget is spent (`is_spent`).
async fn until_true<A, S>(
    record: &Record,
    ask: impl Fn() -> A,
    is_spent: impl Fn() -> bool,
    rest: impl Fn() -> S,
) -> SimulationResult<()>
where
    A: Future<Output = SimulationResult<Option<String>>>,
    S: Future<Output = SimulationResult<()>>,
{
    loop {
        let why = match Part::Health.piece(ask()).await {
            Ok(None) => return Ok(()),
            Ok(Some(why)) => why,
            Err(SimulationError::InvalidState(why)) => {
                record.red(why.clone());
                why
            }
            Err(error) => return Err(error),
        };
        if is_spent() {
            return Err(failed(why));
        }
        rest().await?;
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

/// What the controller says of the health of each machine: nothing while it is not ready, or
/// while the call has no end.
///
/// # Errors
///
/// Every other end of the call, and also one with no answer in the time of a person. The run
/// is red then, whatever a later look finds.
fn said_of_health(
    asked: Option<Result<HealthReply, CallsError>>,
) -> SimulationResult<Vec<MachineHealth>> {
    match asked.unwrap_or(Err(CallsError::NotReady)) {
        Ok(reply) => Ok(reply.machines),
        Err(CallsError::NotReady) => Ok(Vec::new()),
        Err(error) => Err(failed(format!("health: {error}"))),
    }
}

/// The `error` of a cell in which `journal` lost too many members ([`Break::PastTheEdge`]).
/// It names the `cause` only when that journal did not heal: another error has another cause.
fn past_the_edge(error: &SimulationError, journal: JournalId, cause: &str) -> SimulationError {
    let error = error.to_string();
    let shows = ["settle", "take a write"];
    let shows = shows.map(|what| format!("journal {:x} did not {what}", journal.0));
    if shows.iter().any(|one| error.contains(one)) {
        failed(format!("{error}: {cause}"))
    } else {
        failed(error)
    }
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
    async fn init(&self) -> Init {
        let lost = self.lost_for_good();
        let patience = Patience {
            total: Some(PERSON),
            ..self.client.calls().patience()
        };
        let machines = self.client.calls().machines().to_vec();
        let ended = self.client.reaching(machines, patience).init(LIMITS).await;
        Init { lost, ended }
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
    async fn formed(&self, Init { lost, ended }: Init) -> SimulationResult<()> {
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
                self.is_alive(lost).await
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

    /// The machines that run: the harness holds the others down.
    fn up(&self) -> Vec<SocketAddr> {
        let mut machines = self.running();
        machines.retain(|at| !self.record.is_held(&at.ip().to_string()));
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
            let init = self.init().await;
            let is_ready = init.ended.is_ok();
            match &init.ended {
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
            self.formed(init).await?;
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
        // Side by side: with a machine down, each read can wait for it.
        let reads = cell.bookings().map(|booking| async {
            let config = cell.describe(booking).config();
            let (journal, receiver) = self.client.handle(config).map_err(failed)?;
            let view = receiving(view(&journal), receiver.run()).await?;
            let seen = view.map(|view| Seen {
                first: view.first_seq.0,
                next: view.next_seq.0,
                claimed: view.leader.is_some(),
            });
            Ok::<_, SimulationError>(seen.map(|seen| (booking.journal, seen)))
        });
        let all = future::try_join_all(reads.map(Box::pin)).await?;
        Ok(all.into_iter().flatten().collect())
    }

    /// Why one `status` does not say the truth of the cell, whose machines are in `states`.
    async fn untrue_status(
        &self,
        states: &BTreeMap<MachineId, MachineState>,
    ) -> SimulationResult<Option<String>> {
        // The positions take a while when a machine is down. The truth is the cell as it is
        // when the look starts.
        let cell = &self.cell();
        let before = self.positions(cell).await?;
        let truth = self.truth(cell, states);
        let person = self.person();
        let client = person.as_ref().unwrap_or(&self.client);
        let parts = Box::pin(self.looker.parts(client, cell, &truth));
        let ((mut said, counted), parts) = future::join(Box::pin(self.look()), parts).await;
        let after = self.positions(cell).await?;
        let no_load = load::take(said.machines.as_deref_mut().unwrap_or_default());
        let why = status::untrue(&said, &truth)
            .or(no_load)
            .or_else(|| status::miscounted(&counted, &before, &after))
            .or_else(|| {
                let count = cell.bookings().count();
                let every = before.len() == count && after.len() == count;
                (!every).then(|| "a journal gives no positions".to_owned())
            })
            .or(parts);
        if let Some(why) = why {
            return Ok(Some(format!("status: {why}")));
        }
        if self.knows_a_lost_store(cell, states) {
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
        Ok(None)
    }

    /// Why the numbers do not say the truth of the journals of the cell, whose machines are
    /// in `states`: one node leads each, and its controllers wait for what it misses. Then
    /// `journal status` must say the same of a journal, with the member ([`Looker::waits`]).
    ///
    /// It takes time, so it is off in the two runs of a pair
    /// ([`Campaign::parts`](crate::campaign::Campaign::parts)).
    async fn untrue_waits(&self, states: &BTreeMap<MachineId, MachineState>) -> Option<String> {
        let numbers = self.record.numbers();
        if !numbers::is_judged(&numbers) {
            return None;
        }
        let cell = &self.cell();
        let journals = self.in_force(cell);
        if let Some(why) = numbers::false_wait(cell, states, &journals, &numbers) {
            return Some(format!("numbers: {why}"));
        }
        let person = self.person();
        let client = person.as_ref().unwrap_or(&self.client);
        let why = self.looker.waits(client, cell, &journals, states).await;
        if why.is_none() {
            self.record.count(OF_THE_JOURNALS);
            if journals.iter().any(|one| one.wait(states).is_some()) {
                self.record.count(OF_A_WAIT);
            }
        }
        why.map(|why| format!("status: {why}"))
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

    /// The test does `what` to a machine: it stops it, or it brings it back. The time of
    /// `before` ends here, and a new [`Budget`] starts. A return changes the cell as a stop
    /// does: the election takes the register of the machine back, and that ends the term. A
    /// step in which the test does nothing to a machine gets no new budget. The report gives
    /// the longest time from here until the checks after it ended
    /// ([`Runtime::checks_ended`]), or until the next act.
    fn acts(&self, what: &'static str, before: &Budget) -> Budget {
        self.checks_ended(before);
        let now = self.ctx.time().now();
        self.record.acts(what, now);
        Budget::new(QUIET_FOR, now)
    }

    /// Stops the healthy machines at `ips`, and waits until they are down
    /// ([`Runtime::acts`]).
    async fn stops(
        &self,
        what: &'static str,
        ips: &[String],
        before: &Budget,
    ) -> SimulationResult<Budget> {
        let budget = self.strikes(what, ips, before);
        while ips.iter().any(|ip| self.record.is_up(ip)) {
            if budget.is_spent(&self.ctx) {
                return Err(Part::Journals.fails("a machine stopped, and it runs"));
            }
            self.ctx.time().sleep(AT_ONCE).await.map_err(failed)?;
        }
        Ok(budget)
    }

    /// [`Runtime::stops`], and does not wait until the machines are down.
    fn strikes(&self, what: &'static str, ips: &[String], before: &Budget) -> Budget {
        let budget = self.acts(what, before);
        for ip in ips {
            self.record.hold(ip);
        }
        budget
    }

    /// Brings the machines at `ips` back ([`Runtime::acts`]).
    fn returns(&self, what: &'static str, ips: &[String], before: &Budget) -> Budget {
        let budget = self.acts(what, before);
        for ip in ips {
            self.record.give_back(ip);
        }
        budget
    }

    /// The checks after the last fault or act ended. `budget` is the one of it.
    fn checks_ended(&self, budget: &Budget) {
        let spent = budget.used(&self.ctx);
        self.record
            .took("not settled or silent after one fault", spent);
        self.record.waits_ended(self.ctx.time().now());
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

    /// The cell is healthy, within one [`Budget`] from the last fault, which was at `since`.
    /// Then the harness stops machines, and after each stop the cell is healthy again.
    async fn quiet_tail(&self, since: Duration) -> SimulationResult<()> {
        let Some(plan) = self.record.plan() else {
            return Err(failed("liveness: the machines did not form a cell"));
        };
        let creator = self.creator();
        let budget = Budget::new(QUIET_FOR, since);
        let settled = Box::pin(self.is_healthy(&plan, &creator, &budget)).await?;
        // The last fault or attack, later by the wait for the other cell, or the start
        // of the tail when the run failed before (`Program::settle`).
        self.record.took(
            "from the last fault or attack to a settled cell",
            settled.saturating_sub(since),
        );
        if self.record.lost_one_for_good() {
            self.asks_init(&plan, budget.end()).await?;
        }
        // Only now: a machine that starts again loses what a judge above looks for.
        let again = Box::pin(self.starts_again(budget));
        let budget = self
            .step(Part::State, "a machine stops and starts again", again)
            .await?;
        let two = Box::pin(self.two_stop_at_one_time(budget));
        let budget = self
            .step(Part::Journals, "two machines stop at one time", two)
            .await?;
        let moved = Box::pin(self.replicas_move(budget));
        let what = "replicas move and their machines come back";
        let budget = self.step(Part::Journals, what, moved).await?;
        let lost = Box::pin(self.lose_stores(budget));
        let budget = self
            .step(Part::Journals, "a machine comes back without a store", lost)
            .await?;
        let away = Box::pin(self.stay_away(budget));
        let budget = self
            .step(Part::Journals, "machines stop and stay away", away)
            .await?;
        self.record.count(Part::Health.line());
        self.all_declared()?;
        self.record.seal(&self.ctx);
        // The last records of the harness changed the numbers. A run that is compared with
        // another one is judged only here.
        let numbers = self.true_numbers(budget.end());
        self.step(Part::Health, "the numbers say the truth", numbers)
            .await?;
        self.record.count(OF_A_CELL);
        self.checks_ended(&budget);
        // This ends the cell. The other cell of the run asks it nothing more once it is
        // sealed, and else the other one does it.
        let other = neighbour::other_record(&self.ctx);
        if other.is_none_or(|other| other.sealed().is_some()) {
            let stop = self.stops_at_a_newer_record(&creator, budget.end());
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
        // A proof, and no wait for a state: nothing may happen for as long as the looks that
        // prove a settled cell span. In this time a cell that goes on gets a controller.
        let timeout = self.record.pace(&self.ctx).election.timeout;
        let until = self.ctx.time().now() + (LOOKS - 1) * timeout;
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

    /// The numbers of the machines say what is there in the whole cell, before `end`. A call
    /// comes and goes, and a new controller takes a round to see the machines, so
    /// this waits for a moment when all of it is true.
    async fn true_numbers(&self, end: Duration) -> SimulationResult<()> {
        match self.false_number(end).await? {
            None => Ok(()),
            Some(why) => Err(failed(why)),
        }
    }

    /// Why no moment before `end` had true numbers.
    async fn false_number(&self, end: Duration) -> SimulationResult<Option<String>> {
        while let Some(why) = numbers::false_number(&self.cell(), &self.record.numbers()) {
            if self.over(end) {
                return Ok(Some(format!("numbers: {why}")));
            }
            let moment = Duration::from_millis(self.ctx.random().random_range(20..200));
            self.ctx.time().sleep(moment).await.map_err(failed)?;
        }
        Ok(None)
    }

    /// Why the numbers of the machines are false now. In the two runs of a pair, the numbers
    /// are judged only after the seal ([`Runtime::true_numbers`]).
    async fn untrue_numbers(&self) -> SimulationResult<Option<String>> {
        if !numbers::is_judged(&self.record.numbers()) {
            return Ok(None);
        }
        self.false_number(self.ctx.time().now() + POLL).await
    }

    /// The faults stopped: the cell does all that a healthy cell does, within `budget`. It
    /// gives the time at which the cell was settled.
    ///
    /// The acts of the harness come first, on the clock of a cell that is not settled. So the
    /// looks that prove it settled ([`Runtime::holds`]) see also what the acts made, as the
    /// journal that the cell creates here.
    async fn is_healthy(
        &self,
        plan: &Plan,
        creator: &Creator,
        budget: &Budget,
    ) -> SimulationResult<Duration> {
        use Part::{Controller, Creation, Journals, State};
        let end = budget.end();
        let in_service = self.all_in_service(end);
        self.step(Controller, "every machine is in service", in_service)
            .await?;
        self.step(Journals, "every task has its seat", self.all_seated(end))
            .await?;
        let serves = async {
            if creator.create_tenant(end).await? {
                return Ok(());
            }
            Err(failed("liveness: no controller creates a tenant"))
        };
        self.step(Controller, "a controller serves", serves).await?;
        let refused = self.refuses_old_ids(end);
        self.step(Controller, "the cell refuses old ids", refused)
            .await?;
        let journal = self.has_journal(creator, end);
        self.step(Creation, "the cell creates a journal", journal)
            .await?;
        let old = self.lose_old_ids(end);
        self.step(Journals, "the journals lose old ids", old)
            .await?;
        let [control, _] = configs(&self.cell());
        let shorter = Box::pin(self.gets_shorter(&control, creator, end));
        self.step(Journals, "the control journal gets shorter", shorter)
            .await?;
        let settled = Box::pin(self.holds(budget, Kept::default(), false)).await?;
        self.record.count(load::IDLE);
        for part in [Controller, Journals, Creation] {
            self.record.count(part.line());
        }
        let stranger = self.stranger();
        let end = budget.end();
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
        let cell = self.cell();
        let shared = cell.bookings().filter_map(|one| shape::crowded(&cell, one));
        let shared: Vec<_> = shared.collect();
        if !shared.is_empty() {
            return Err(Journals.fails(&shared.join("; ")));
        }
        self.counts_the_names(&cell);
        if !self.record.lost_one_for_good() {
            self.asks_init(plan, end).await?;
        }
        self.record.count(State.line());
        if budget.is_spent(&self.ctx) {
            return Err(failed(format!(
                "liveness: the cell was healthy only after more than {QUIET_FOR:?}"
            )));
        }
        Ok(settled)
    }

    /// The cell without the machines that are down is settled, and works, within `budget`:
    ///
    /// 1. Each journal takes a write. The cell can still heal, and the clock runs.
    /// 2. The cell is settled ([`Whole`]), also after that write: at three looks in a row after
    ///    the faults, and at one look after an act of the harness ([`Start`]).
    /// 3. Each settled journal takes one more write. With `too_few`, too few machines
    ///    answer for a new journal, and the cell creates none.
    /// 4. Each journal gives every record that a client got an answer for.
    /// 5. The cell is settled at three looks in a row, and the controller is the one from
    ///    before step 3. Else steps 3 to 5 come again.
    ///
    /// It gives the time at which step 2 ended.
    async fn holds(
        &self,
        budget: &Budget,
        kept: Kept,
        too_few: bool,
    ) -> SimulationResult<Duration> {
        let short = kept.short.clone();
        let cell = self.cell();
        let end = budget.end();
        // Each one gets its time, so that the error names every journal that takes no write.
        let on = &cell;
        let writes = cell.bookings().map(|booking| async move {
            let took = self.writes_to(on, booking, end).await?;
            Ok::<_, SimulationError>((!took).then_some(booking))
        });
        let wrote = future::join_all(writes.map(Box::pin)).await;
        let wrote: Vec<_> = wrote.into_iter().collect::<Result<_, _>>()?;
        let silent: Vec<&Booking> = wrote.into_iter().flatten().collect();
        if let Some(first) = silent.first() {
            let why = silent.iter().map(|booking| {
                let id = booking.journal.0;
                format!("journal {id:x} did not take a write")
            });
            let why = why.collect::<Vec<_>>().join("; ");
            return Err(self.writer_of(first).fails(&format!("liveness: {why}")));
        }
        let mut whole = Whole::new(self, budget, kept);
        let mut looks = End::new(&self.ctx, &mut whole, budget);
        let left = &Left::new(&self.ctx, budget);
        let name = |booking: &Booking| format!("journal {:x}", booking.journal.0);
        let reigns = self.record.reigns();
        // Tasks move while the cell settles, so each round reads the cell.
        let writes = || async {
            let cell = &self.cell();
            let writes = cell.bookings().map(|booking| async move {
                let part = self.writer_of(booking).line();
                let what = format!("{part}: liveness: a settled journal did not take a write");
                left.says(name(booking), what);
                while !self.writes_to(cell, booking, NEVER).await? {}
                left.advances(name(booking));
                left.done(name(booking));
                Ok(())
            });
            let writes = future::try_join_all(writes.map(Box::pin));
            let too_few = async {
                if too_few {
                    left.says("a client", "it asks for a journal on too few machines");
                    self.cannot_place(budget).await?;
                    left.done("a client");
                }
                Ok(())
            };
            let writes = future::try_join(writes, Box::pin(too_few));
            writes.await.map(|_| ())
        };
        let reads = || async {
            let cell = &self.cell();
            let reads = cell.bookings().map(|booking| async move {
                let what = "whole: every record: liveness: it did not answer the last read";
                left.says(name(booking), what);
                let read = Box::pin(self.reads_all_of(cell, booking));
                Part::Records.of(&self.record, read).await?;
                left.advances(name(booking));
                left.done(name(booking));
                Ok(())
            });
            future::try_join_all(reads.map(Box::pin)).await.map(|_| ())
        };
        let looks = (&self.ctx, &mut looks);
        let start = Start::of(&self.record);
        let settled = last_work(looks, start, left, || reigns.wins(), writes, reads).await?;
        for _ in &short {
            self.record.count("journal went on short of a node");
        }
        let has_new = |one: &Booking| one.withdrawals > 0 || !one.nodes.left.is_empty();
        if self.cell().bookings().any(has_new) {
            self.record.count(seats::NEW_SPARE);
        }
        Ok(settled)
    }

    /// The part of the judge that fails when the journal of `booking` takes no write. The
    /// program does not write to the control journal: it asks the controller.
    fn writer_of(&self, booking: &Booking) -> Part {
        let plan = self.record.plan().expect("the cell is formed");
        if booking.journal == plan.control().journal {
            Part::Controller
        } else {
            Part::Journals
        }
    }

    /// Writes one record more to the journal of `booking`, one of `cell`. `false` when the
    /// journal did not take it before `end`.
    ///
    /// The judge of the quiet tail hears of the write: each member and each replica must then
    /// learn the journal up to it, also in a journal that was born after the last fault.
    async fn writes_to(
        &self,
        cell: &Cell,
        booking: &Booking,
        end: Duration,
    ) -> SimulationResult<bool> {
        let registry = self.record.journal(booking.journal, &self.ctx);
        let (client, id) = (ClientId(u32::MAX), CallId(self.ctx.random().random()));
        // The journal judges the records, and this judge only when they landed.
        let op = Operation::Write {
            leader: operation::LeaderUuid(0),
            seq: operation::Seq(0),
            blocks: Vec::new(),
        };
        registry.record(
            self.now_ms(),
            Event::Call {
                client,
                call: id,
                op,
            },
        );
        let took = if booking.journal == cell.control().journal {
            self.creator().create_tenant(end).await?
        } else if booking.journal == cell.election().journal {
            let config = cell.describe(booking).config();
            let (journal, receiver) = self.open(&config)?;
            receiving(self.resigns_late(&journal, end), receiver).await?
        } else {
            let chain = self.chain(booking.journal, Self::path_of(cell, booking));
            let client = chain::without_patience(&self.client);
            loop {
                let wrote =
                    chain.on_journal(&client, async |mut writer| writer.write_one(end).await);
                match wrote.await? {
                    Some(true) => break true,
                    _ if self.over(end) => break false,
                    _ => {}
                }
            }
        };
        if took {
            let answer = Answer::Written {
                seq: operation::Seq(0),
                count: 1,
            };
            let answer = Event::Answer {
                client,
                call: id,
                answer,
            };
            registry.record(self.now_ms(), answer);
        }
        Ok(took)
    }

    /// The namespace of the created journal of `booking`.
    fn path_of(cell: &Cell, booking: &Booking) -> NamespacePath {
        let mut created = journals(cell);
        let one = created.find(|one| one.entry.booking.journal == booking.journal);
        one.expect("a person created each other journal").path
    }

    /// Reads the whole journal of `booking`. A client that has only the name of a created
    /// journal reads it.
    async fn reads_all_of(&self, cell: &Cell, booking: &Booking) -> SimulationResult<()> {
        let created = journals(cell).find(|one| one.entry.booking.journal == booking.journal);
        if let Some(created) = created {
            return self.reads_by_name(created).await;
        }
        let (journal, receiver) = self.open(&cell.describe(booking).config())?;
        let read = self.read_whole(&journal, booking.journal, NEVER);
        receiving(read, receiver).await.map(|_| ())
    }

    /// [`Runtime::init_is_true`], as a part of the judge.
    async fn asks_init(&self, plan: &Plan, end: Duration) -> SimulationResult<()> {
        let truth = self.init_is_true(plan, end);
        let what = "cell init says the truth";
        self.step(Part::State, what, truth).await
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
    async fn reads_by_name(&self, created: Created) -> SimulationResult<()> {
        let of = self.client.namespace(created.path);
        let (journal, receiver) = loop {
            if let Some(opened) = seen(of.open(&journal_name()).await)? {
                break opened;
            }
        };
        let read = self.read_whole(&journal, created.entry.booking.journal, NEVER);
        receiving(read, receiver.run()).await?;
        self.record
            .count("created journal read by name after the faults");
        Ok(())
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
    /// One controller serves before and after, so the machines are the cause. The caller
    /// ends it.
    async fn cannot_place(&self, budget: &Budget) -> SimulationResult<()> {
        let creator = self.creator();
        let reigns = self.record.reigns();
        let mut tries_for = TOO_FEW_FOR;
        if self.planted == Some(Break::PlacesTooEarly) {
            self.record.count("planted break");
            for ip in self.machines().iter().map(|at| at.ip().to_string()) {
                self.record.give_back(&ip);
            }
            tries_for = budget.end().saturating_sub(self.ctx.time().now());
        }
        loop {
            creator.create_tenant(NEVER).await?;
            let wins = reigns.wins();
            let some = self.ctx.time().now() + tries_for;
            if let Some(created) = creator.create_journal(some).await? {
                let why = format!("create: a journal on too few machines: {created:?}");
                return Err(failed(why));
            }
            creator.create_tenant(NEVER).await?;
            if reigns.wins() == wins {
                self.record.count("too few machines for a new journal");
                return Ok(());
            }
        }
    }

    /// Enough machines answer again: the cell creates the journal that
    /// [`Runtime::cannot_place`] asked for, before `end`.
    async fn places_again(&self, end: Duration) -> SimulationResult<()> {
        if self.creator().create_journal(end).await?.is_none() {
            return Err(failed(
                "liveness: enough machines answer again, and the cell creates no journal",
            ));
        }
        self.record.count("journal created when machines came back");
        Ok(())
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
                        return Err(failed(if reigns.waits_for_a_creation() {
                            "liveness: no creation lands while the truncate has no answer"
                        } else {
                            "liveness: no controller creates a tenant"
                        }));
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
        receiving(shorter, receiver).await
    }

    /// One machine stops and starts again after the control journal got shorter:
    /// its state comes from a checkpoint. It keeps its id, and the cell is healthy again.
    async fn starts_again(&self, budget: Budget) -> SimulationResult<Budget> {
        let machines = self.running();
        let at = machines[self.ctx.random().random_range(0..machines.len())];
        let id = self.id_at(at, budget.end()).await?;
        let what = [
            "after a stop: one machine starts again",
            "after a return: one machine starts again",
        ];
        let budget = self.stops_and_starts(what, at, id, &budget, || {}).await?;
        self.record.count("machine started again in the quiet tail");
        self.holds(&budget, Kept::default(), false).await?;
        Ok(budget)
    }

    /// Stops the machine `id` at `at` until `status` shows it, does `then`, and
    /// starts the machine again. It must keep its id. `what` names the stop and the return, and
    /// it gives the budget of the return.
    async fn stops_and_starts(
        &self,
        [stop, back]: [&'static str; 2],
        at: SocketAddr,
        id: MachineId,
        before: &Budget,
        then: impl FnOnce(),
    ) -> SimulationResult<Budget> {
        let ip = at.ip().to_string();
        let ips = slice::from_ref(&ip);
        let budget = self.stops(stop, ips, before).await?;
        self.look_until_silent(at, budget.end()).await?;
        then();
        let budget = self.returns(back, ips, &budget);
        if self.id_at(at, budget.end()).await? != id {
            return Err(failed(format!("one id: {ip} came back as a new machine")));
        }
        Ok(budget)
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

    /// Records as lost each task of the cell with a store that is booked on an
    /// id whose machine lost its disk, maybe before it read the booking.
    async fn lose_old_ids(&self, end: Duration) -> SimulationResult<()> {
        let mut now = BTreeMap::new();
        for at in self.running() {
            now.insert(at, self.id_at(at, end).await?);
        }
        let cell = self.cell();
        for booking in cell.bookings() {
            for (role, on) in shape::now(booking).filter(|(role, _)| !diskless(*role)) {
                let at = cell.machines()[&on].socket;
                // A machine that is gone for good is not in `now`: its stores are not lost.
                if now.get(&at).is_none_or(|id| *id == on) {
                    continue;
                }
                let task = task(booking, role);
                let ip = at.ip().to_string();
                if !self.record.has_store(task, &ip) {
                    self.record.lose_with_disk(task, &ip, &self.ctx);
                }
            }
        }
        Ok(())
    }

    /// Counts the names that two journals of `cell` have.
    fn counts_the_names(&self, cell: &Cell) {
        let used: Vec<_> = journals(cell).map(|one| one.path).collect();
        let tenants: BTreeSet<_> = used.iter().map(|path| &path.tenant).collect();
        if tenants.len() > 1 {
            self.record.count("two tenants use one name");
        }
        if tenants.len() < used.len() {
            self.record
                .count("two namespaces of one tenant use one name");
        }
    }

    /// Why the machine at `machine` does not give the tenants and the journals of `cell` now.
    ///
    /// # Errors
    ///
    /// It gives other ones. A machine reads the control journal again to list them, so no
    /// time excuses that.
    async fn no_state(&self, cell: &Cell, machine: SocketAddr) -> SimulationResult<Option<String>> {
        let client = self.client(vec![machine]);
        let once = self.ctx.time().now();
        // Before the tenants: a machine reads the control journal again
        // to list them.
        for created in journals(cell) {
            // A machine may be behind, and reads the rest.
            let last = cell.describe(&created.entry.booking);
            let known = self.knows(vec![machine], &created, once).await?;
            if known.as_ref() != Some(&last) {
                return Ok(Some(format!(
                    "liveness: {machine} opens a journal as {known:?}"
                )));
            }
        }
        let silent = || format!("liveness: {machine} does not read the control journal");
        let is_same = || self.cell().position() == cell.position();
        let tenants = cell.tenants().iter().map(|(name, one)| ListedTenant {
            name: name.clone(),
            id: one.id,
            owner: one.owner,
        });
        let tenants: Vec<_> = tenants.collect();
        let asked = self.answer_by(once, client.tenants()).await;
        let Some(mut listed) = seen(asked.unwrap_or(Err(ClientError::NoAnswer)))? else {
            return Ok(Some(silent()));
        };
        if self.planted == Some(Break::ListsAnOldState) {
            listed.pop();
            self.record.count("planted break");
        }
        if listed != tenants {
            let why = format!("one state: {machine} lists the tenants {listed:?}");
            // The cell took a record since the look began.
            return if is_same() {
                Err(failed(why))
            } else {
                Ok(Some(why))
            };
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
            let listed = self.answer_by(once, of.list()).await;
            match listed.unwrap_or(Err(ClientError::NoAnswer)) {
                Err(ClientError::NoAnswer | ClientError::NotReady) => return Ok(Some(silent())),
                Ok(listed) if listed == [(journal_name(), id)] => {}
                listed => return Err(failed(format!("one state: {machine} lists {listed:?}"))),
            }
        }
        Ok(None)
    }

    /// Waits until nothing is open in [`Runtime::not_whole`], before `end`.
    async fn whole_again(&self, end: Duration) -> SimulationResult<()> {
        loop {
            let Some(why) = self.not_whole(&self.cell()).into_iter().next() else {
                return Ok(());
            };
            if self.over(end) {
                return Err(failed(why));
            }
            self.sleep_up_to(Duration::from_secs(1)).await?;
        }
    }

    /// Why the tasks of `cell` are not whole. The machines that came have the seats of the
    /// ones that are lost ([`seats`]). Every machine runs each task that keeps nothing on
    /// disk, or is a replica, and that is booked on its id. Each of these tasks is
    /// booked on a machine that runs, and on no other machine it still runs. A replica
    /// that lost its store holds again what it reported. Each journal has its spares again,
    /// and gave up each node that the cell replaced and that works. A journal also answers
    /// without some of them, so no other judge sees one that never ran again.
    fn not_whole(&self, cell: &Cell) -> Vec<String> {
        let missed = seats::missed(cell).into_iter();
        let mut why: Vec<_> = missed.map(|why| format!("seats: {why}")).collect();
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
                "keeps its store, and another task has its seat",
                self.record.overdue(cell),
            ),
            (
                "does not hold again what it reported",
                self.record.behind(cell),
            ),
        ];
        let wrong = wrong.iter().filter_map(|(what, tasks)| {
            let name = tasks.first()?.name();
            Some(format!("{name} {what}, {} in all", tasks.len()))
        });
        let open = short.into_iter().chain(wrong);
        why.extend(open.map(|why| format!("whole again: {why}")));
        why
    }

    /// Why the machine at `machine` does not give `plan` now.
    ///
    /// # Errors
    ///
    /// It gives another one.
    async fn no_plan(&self, plan: &Plan, machine: SocketAddr) -> SimulationResult<Option<String>> {
        match join::plan(&self.calls_once(machine)).await {
            Ok(held) if held == *plan => Ok(None),
            Ok(_) => Err(failed(format!("one cell: {machine} has another plan"))),
            Err(error) => Ok(Some(format!("liveness: the plan of {machine}: {error}"))),
        }
    }

    /// Why the machine at `machine` is not in service in `cell` under the id that it has now.
    async fn not_in_service(&self, cell: &Cell, machine: SocketAddr) -> Option<String> {
        let Some(id) = self.calls_once(machine).machine(machine).await else {
            return Some(format!("liveness: {machine} does not answer"));
        };
        let is_in = cell.machines().get(&id).is_some_and(|one| one.in_service);
        (!is_in).then(|| format!("liveness: {machine} is not in service as {:x}", id.0))
    }

    /// `cell init` says that the healthy cell of `plan` is formed. It does not say
    /// it of a cell that lost a machine for good, and there it waits for that
    /// machine for all of its own time. So only that wait is no part of the time to
    /// heal.
    async fn init_is_true(&self, plan: &Plan, end: Duration) -> SimulationResult<()> {
        // The journals of the cell answer now, also when they lost more
        // first machines than a quorum can.
        let Init {
            lost,
            ended: mut formed,
        } = self.init().await;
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
        self.is_alive(lost).await?;
        let sockets: Vec<SocketAddr> = formed.iter().map(|(at, _)| *at).collect();
        let mut machines = self.machines();
        machines.sort_unstable();
        if sockets != machines {
            return Err(failed(format!("cell init answers for {sockets:?}")));
        }
        if self.planted == Some(Break::InitTrustsMachines) {
            return self.outlives_its_cell(end).await;
        }
        Ok(())
    }

    /// `cell init` said "ready", and the journals of `before` were lost for good when
    /// it began. None of them still is.
    ///
    /// A lost journal never comes back. So one that is lost before the call and after
    /// it was lost when `cell init` looked at it. One that is lost only now can be lost
    /// since then, so a person asks again.
    async fn is_alive(&self, mut before: LostForGood) -> SimulationResult<()> {
        loop {
            let now = self.lost_for_good();
            if let Some(why) = still_lost(&before, &now) {
                return Err(failed(format!(
                    "ready: cell init says that the cell is ready, but {why}"
                )));
            }
            if now.is_empty() {
                return Ok(());
            }
            self.record.count("init asked again for a lost journal");
            let again = self.init().await;
            if again.ended.is_err() {
                return Ok(());
            }
            before = again.lost;
        }
    }

    /// The journals of the cell that can never have a new leader: too many of their
    /// nodes or matchmakers in force lost their stores. None also while the harness
    /// does not know the cell.
    fn lost_for_good(&self) -> LostForGood {
        let Some(cell) = self.record.reigns().cell() else {
            return LostForGood::new();
        };
        let lost = self.record.lost_tasks();
        let bookings = [cell.control(), cell.election()];
        let why_lost = |booking: &Booking| {
            let settle = self.settle(&cell, booking);
            let gone = |role: Role| lost.contains(&task(booking, role).name());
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
            let journal = booking.journal;
            let why = format!("journal {:x} {}", journal.0, dead.join(" and "));
            (!dead.is_empty()).then_some((journal, why))
        };
        bookings.into_iter().filter_map(why_lost).collect()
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
        let Init { lost, ended } = self.init().await;
        match ended {
            Err(InitError::NotHealed) => self.is_alive(lost).await,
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

    /// The machine at `at` stopped. `status` shows it, and then the health check and `status`
    /// say the truth one time. The first questions come while the journals are short of the
    /// tasks of the machine. An answer that is false is asked again, so the true one can come
    /// after they healed.
    async fn shows_the_silent(&self, at: SocketAddr, budget: &Budget) -> SimulationResult<()> {
        Part::Health
            .piece(async {
                self.look_until_silent(at, budget.end()).await?;
                let ask = || async {
                    let truth = states_of(&self.health(&self.cell()));
                    Ok(match self.untrue_health().await? {
                        None => self.untrue_status(&truth).await?,
                        why => why,
                    })
                };
                let is_spent = || budget.is_spent(&self.ctx);
                let rest = || self.sleep_up_to(POLL);
                until_true(&self.record, ask, is_spent, rest).await
            })
            .await
    }

    /// The health of each machine of `cell` in service: one that the harness holds down, or
    /// that is gone for good, does not answer.
    fn health(&self, cell: &Cell) -> BTreeMap<u64, Health> {
        let in_service = cell.machines().iter().filter(|(_, one)| one.in_service);
        let health = |id: MachineId| {
            if self.is_held(cell, id) || self.is_on_the_departed(cell, id) {
                Health::Silent
            } else {
                Health::Answers
            }
        };
        in_service.map(|(id, _)| (id.0, health(*id))).collect()
    }

    /// At the levels with rot, a machine comes back without one store
    /// ([`Runtime::lose_one_store`]). Apart, so that the replicas take nothing from the
    /// members.
    async fn lose_stores(&self, mut budget: Budget) -> SimulationResult<Budget> {
        for replicas in [false, true] {
            budget = Box::pin(self.lose_one_store(budget, replicas)).await?;
        }
        Ok(budget)
    }

    /// One machine that answers stops, if every journal can go on without it
    /// ([`Runtime::hold_one`]), and stays away. The cell is healthy without it
    /// ([`Runtime::holds`]). When every journal can heal, the
    /// machine stays away to the end, a machine with a new id runs no task of the
    /// old one, and one more machine may stop: the journals
    /// then go on without that one too.
    ///
    /// When a journal is short of a spare node, it goes on without one, and the machine that
    /// stopped last comes back with its disk. Then the whole cell settles: the pool of the
    /// nodes ([`paros_journal::shard`]) wants a copy on each of its machines again.
    async fn stay_away(&self, mut budget: Budget) -> SimulationResult<Budget> {
        if self.planted == Some(Break::PastTheEdge) {
            return self.stays_past_the_edge(budget).await;
        }
        // The machines that were silent before the last stop.
        let mut away = self.gone(&self.cell());
        let mut held = self.hold_one();
        if held.is_none() && !away.is_empty() {
            // The settled cell went on without the ones that are gone.
            self.counts_who_is_down();
            held = self.hold_one();
        }
        let mut what = "after a stop: one machine stays away";
        while let Some(at) = held {
            let ip = at.ip().to_string();
            budget = self.stops(what, &[ip], &budget).await?;
            self.shows_the_silent(at, &budget).await?;
            let cell = self.cell();
            let gone = self.gone(&cell);
            let short: BTreeSet<JournalId> = (cell.bookings())
                .filter(|booking| !self.record.heals_without(booking, &gone))
                .map(|booking| booking.journal)
                .collect();
            let back: BTreeSet<MachineId> = (gone.iter().copied())
                .filter(|on| !short.is_empty() && !away.contains(on))
                .collect();
            self.loses_the_stores_of(&cell, &gone, &back);
            if !short.is_empty() && short.len() < cell.bookings().count() {
                self.record
                    .count("journal healed while another one was short of a node");
            }
            let too_few = !short.is_empty() && !self.has_enough_machines();
            let kept = Kept {
                short: short.clone(),
                back: back.clone(),
            };
            self.holds(&budget, kept, too_few).await?;
            self.counts_who_is_down();
            if !short.is_empty() {
                budget = self.come_back(&budget, &cell, &back, too_few).await?;
                break;
            }
            // Each journal healed, so its quorums can lose one more member.
            away = gone;
            held = self.hold_one();
            if held.is_some() {
                self.record
                    .count("one more machine held down after the journals healed");
            }
            what = "after a stop: one more machine stays away";
        }
        Ok(budget)
    }

    /// The machines of `back` come back with their disks, and the cell is healthy again. When
    /// there were `too_few` machines for a journal, it creates the journal now.
    async fn come_back(
        &self,
        before: &Budget,
        cell: &Cell,
        back: &BTreeSet<MachineId>,
        too_few: bool,
    ) -> SimulationResult<Budget> {
        let ips = back.iter();
        let ips = ips.map(|on| cell.machines()[on].socket.ip().to_string());
        let ips: Vec<String> = ips.collect();
        let budget = self.returns("after a return: a machine that was away", &ips, before);
        // A machine that is gone for good does not come back.
        if too_few && self.has_enough_machines() {
            self.places_again(budget.end()).await?;
        }
        self.holds(&budget, Kept::default(), false).await?;
        self.record.count("cell settled with its machine back");
        Ok(budget)
    }

    /// Do enough machines answer for a new journal?
    fn has_enough_machines(&self) -> bool {
        let health = self.health(&self.cell());
        let answer = health.values().filter(|one| **one == Health::Answers);
        answer.count() >= Shape::CELL.members()
    }

    /// The machines of `cell` that do not answer.
    fn gone(&self, cell: &Cell) -> BTreeSet<MachineId> {
        silent(cell, &self.health(cell))
    }

    /// The machines of `gone` never come back, but for the ones of `back`: their stores are
    /// lost. The ones of the machine that is gone for good are not: no other machine has its
    /// address.
    fn loses_the_stores_of(
        &self,
        cell: &Cell,
        gone: &BTreeSet<MachineId>,
        back: &BTreeSet<MachineId>,
    ) {
        let stay = |on: &MachineId| {
            gone.contains(on) && !back.contains(on) && !self.is_on_the_departed(cell, *on)
        };
        for booking in cell.bookings() {
            let stores = shape::now(booking).filter(|(role, _)| !diskless(*role));
            for (role, on) in stores.filter(|(_, on)| stay(on)) {
                let ip = cell.machines()[&on].socket.ip().to_string();
                let task = task(booking, role);
                self.record.lose_with_disk(task, &ip, &self.ctx);
            }
        }
    }

    /// Counts the machines in service that are down now: the journals went on without them.
    fn counts_who_is_down(&self) {
        let health = self.health(&self.cell());
        let down = health.values().filter(|one| **one == Health::Silent);
        self.record.count(match down.count() {
            0 => "journals went on after a machine was replaced",
            1 => "journals went on without one machine",
            2 => "journals went on without two machines",
            _ => "journals went on without three machines",
        });
    }

    /// The calls that ask for the health of the cell. A person does not know which machine is
    /// down, so they ask each one, and a machine that is down must not keep the answer away.
    fn health_calls(&self) -> Calls<SimProviders> {
        self.calls(self.machines())
    }

    /// Why the controller does not say now of each machine in service whether it answers, and
    /// of each one that answers every task that the cell books on it.
    async fn untrue_health(&self) -> SimulationResult<Option<String>> {
        let booked = |cell: &Cell, id: u64, lost: &BTreeSet<String>| -> BTreeMap<String, bool> {
            let name = |booking: &Booking, role| {
                let name = task(booking, role).name();
                let is_lost = lost.contains(&name);
                (name, is_lost)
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
        let calls = self.health_calls();
        let request = HealthRequest::default();
        let asked = calls.controller(|at| at.health(), &request);
        // Longer than the patience of the call, which ends with an error that no time heals.
        let end = self.ctx.time().now() + 2 * PERSON;
        let asked = self.answer_by(end, asked).await;
        let mut said = said_of_health(asked)?;
        self.looker.change_health(&mut said);
        let seen: BTreeMap<u64, Health> =
            said.iter().map(|one| (one.machine, one.health())).collect();
        let lost = self.record.lost_tasks();
        let cell = &self.cell();
        let truth = self.health(cell);
        let up = said.iter().filter(|one| one.health() == Health::Answers);
        let mut up = up.map(|one| {
            one.position >= Some(cell.position().0)
                && (one.tasks.iter())
                    .map(|task| (task.name.clone(), task.lost))
                    .collect::<BTreeMap<_, _>>()
                    == booked(cell, one.machine, &lost)
        });
        if seen != truth || !up.all(|fresh| fresh) {
            return Ok(Some(format!(
                "health: the controller says {said:?}, the truth is {truth:?}, and {lost:?} are lost"
            )));
        }
        let down = truth.values().any(|one| *one == Health::Silent);
        self.record.count(match (down, is_whole(cell)) {
            (true, true) => "health showed a machine that is down",
            (true, false) => "health showed a replaced machine and one that is down",
            (false, true) => "health showed a whole cell",
            (false, false) => "health showed a replaced machine",
        });
        Ok(None)
    }

    /// At the levels with rot, on half of the seeds, one machine that answers
    /// stops, and comes back without the store of one task that its journal can
    /// lose: a replica, or a node or a matchmaker. The faults seldom leave a machine so: they take the whole disk more
    /// often, and then a new machine answers.
    async fn lose_one_store(&self, budget: Budget, replicas: bool) -> SimulationResult<Budget> {
        if self.level < Level::Rot || !self.ctx.random().random_bool(0.5) {
            return Ok(budget);
        }
        let cell = &self.cell();
        let truth = &self.health(cell);
        let gone = &silent(cell, truth);
        let up = truth.keys().map(|id| MachineId(*id));
        let tasks: Vec<(MachineId, Task)> = up
            .filter(|on| !gone.contains(on))
            .flat_map(|on| {
                let of = cell.bookings();
                let tasks = of.flat_map(move |one| self.record.can_lose(one, on, gone));
                tasks.map(move |task| (on, task))
            })
            .filter(|(_, task)| matches!(task.role, Role::Replica(_)) == replicas)
            .collect();
        if tasks.is_empty() {
            return Ok(budget);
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
        let doom = || self.record.doom(&ip, task);
        let what = [
            "after a stop: one machine comes back without a store",
            "after a return: one machine comes back without a store",
        ];
        let budget = self.stops_and_starts(what, at, on, &budget, doom).await?;
        // Before another machine stops: a replica is a copy again only then.
        self.holds(&budget, Kept::default(), false).await?;
        self.record.count(match task.role {
            Role::Node(_) => "machine came back without the store of a node",
            Role::Replica(_) => "machine came back without the store of a replica",
            _ => "machine came back without the store of a matchmaker",
        });
        Ok(budget)
    }

    /// One journal loses two members more than it can ([`Break::PastTheEdge`]), and the cell
    /// must not be healthy.
    async fn stays_past_the_edge(&self, budget: Budget) -> SimulationResult<Budget> {
        let cell = self.cell();
        let bookings: Vec<&Booking> = cell.bookings().collect();
        let booking = bookings[self.ctx.random().random_range(0..bookings.len())];
        let cause = self.stop_two_members(&cell, booking)?;
        let budget = self
            .stops("after a stop: two members of one journal", &[], &budget)
            .await?;
        let ended = self.holds(&budget, Kept::default(), false).await;
        ended.map_err(|error| past_the_edge(&error, booking.journal, &cause))?;
        Ok(budget)
    }

    /// Stops two machines at the same time that carry nodes in force of the
    /// journal of `booking`, and one of its matchmakers in force at most
    /// ([`Break::PastTheEdge`]). It gives what the nodes that still run can do:
    /// they are no quorum, and only that stops the heal, because spare nodes run.
    fn stop_two_members(&self, cell: &Cell, booking: &Booking) -> SimulationResult<String> {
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
        }
        let truth = self.health(cell);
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
    async fn two_stop_at_one_time(&self, budget: Budget) -> SimulationResult<Budget> {
        let cell = self.cell();
        let in_service = cell.machines().values().filter(|one| one.in_service);
        if self.level < Level::Reboot || in_service.count() <= MACHINES {
            return Ok(budget);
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
            return Ok(budget);
        }
        let any = self.ctx.random().random_range(0..can_stop.len());
        let (one, two) = can_stop.swap_remove(any);
        let two = two
            .iter()
            .map(|on| cell.machines()[on].socket.ip().to_string());
        let two: Vec<String> = two.collect();
        let id = one.entry.booking.journal;
        let chain = self.chain(id, one.path);
        let what = "after a stop: two machines of proxy leaders";
        let budget = self.stops(what, &two, &budget).await?;
        let end = budget.end();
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
        let what = "after a return: two machines of proxy leaders";
        let budget = self.returns(what, &two, &budget);
        self.holds(&budget, Kept::default(), false).await?;
        Ok(budget)
    }

    /// On half of the seeds, the machines of two replicas of one journal stop at one
    /// time, or the machine of one when the cell is too small. They stay away until the
    /// cell gave each of these replicas to another machine, and come back with their
    /// disks. On half of these seeds they come back at once, and the machines of the new
    /// replicas, or one of them, stop then for a time, so that few of them copied the log.
    async fn replicas_move(&self, mut budget: Budget) -> SimulationResult<Budget> {
        // This controller tries its record of the first journal again and again, so no
        // replica of another one moves. The judge must see the spares.
        if self.planted == Some(Break::GivesNoSpare) {
            return Ok(budget);
        }
        let always = self.planted == Some(Break::DeletesFormerStores);
        if !always && !self.ctx.random().random_bool(0.5) {
            return Ok(budget);
        }
        let cell = self.cell();
        let Some((journal, on)) = self.replicas_to_move(&cell) else {
            return Ok(budget);
        };
        let mut of = cell.bookings().filter(|one| one.journal == journal);
        let before = replicas(of.next().expect("a journal of the cell"));
        let ips = on.iter();
        let ips = ips.map(|on| cell.machines()[on].socket.ip().to_string());
        let ips: Vec<String> = ips.collect();
        let what = "after a stop: the machines of replicas";
        budget = self.stops(what, &ips, &budget).await?;
        let end = budget.end();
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
        let mut is_back = false;
        if !at_once {
            self.whole_again(end).await?;
        } else if let Some(new) = new {
            let new = new.iter();
            let new = new.map(|on| cell.machines()[on].socket.ip().to_string());
            let new: Vec<String> = new.collect();
            let what = "after a stop: the machines of the new replicas";
            budget = self.strikes(what, &new, &budget);
            // One act with the stop: `can_stop` does not count the first machines, so they must
            // not be down beside these.
            for ip in &ips {
                self.record.give_back(ip);
            }
            // Shorter or longer than the silence after which the replicas move again.
            let away = Duration::from_secs(self.ctx.random().random_range(5..90));
            self.ctx.time().sleep(away).await.map_err(failed)?;
            let what = "after a return: the machines of the new replicas";
            budget = self.returns(what, &new, &budget);
            self.record.count(NEW_STOPS);
            is_back = true;
        }
        if !is_back {
            budget = self.returns("after a return: the machines of replicas", &ips, &budget);
        }
        self.record.count(match on.len() {
            1 => ONE_REPLICA,
            _ => TWO_REPLICAS,
        });
        self.holds(&budget, Kept::default(), false).await?;
        Ok(budget)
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
    fn hold_one(&self) -> Option<SocketAddr> {
        let cell = &self.cell();
        let truth = &self.health(cell);
        let bookings: &Vec<Booking> = &cell.bookings().cloned().collect();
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
        let held = !can_stop.is_empty()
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

    /// Why the matchmakers in force of a journal of `cell` do not leave the machines that are
    /// gone: a spare takes the place of each one, and every member of the new set serves it.
    fn matchmakers_that_stay(&self, cell: &Cell) -> Vec<String> {
        let gone = self.gone(cell);
        let of = cell.bookings().filter_map(|booking| {
            let on = self.matchmakers_on(cell, booking);
            let open = self.settle(cell, booking).matchmakers_not_serving();
            let why = if on.is_empty() || !on.is_disjoint(&gone) {
                format!(
                    "does not move its matchmakers off the machines that are down: \
                     they are on {on:?}, and down are {gone:?}"
                )
            } else if !open.is_empty() {
                format!("has matchmakers that do not serve: {open:?}")
            } else {
                return None;
            };
            Some(format!("liveness: journal {:x} {why}", booking.journal.0))
        });
        of.collect()
    }

    /// The clients of the created journal `id` of the namespace `path`.
    fn chain(&self, id: JournalId, path: NamespacePath) -> Chain {
        Chain::new(&self.ctx, id, path, self.planted)
    }

    /// Tells the judge of the quiet tail what each replica of the journal of `booking`
    /// learned.
    fn tell_learned(&self, booking: &Booking, registry: &Registry) {
        for (role, _) in shape::now(booking).filter(|(role, _)| matches!(role, Role::Replica(_))) {
            let end = self.record.learned(booking.journal, role);
            let replica = record::task_id(role);
            registry.record(self.now_ms(), Event::ReplicaHolds { replica, end });
        }
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.ctx.time().now().as_millis()).unwrap_or(u64::MAX)
    }

    /// What [`kept_off`] says of the journal of `booking` now.
    fn kept_off(&self, cell: &Cell, booking: &Booking) -> Vec<Event> {
        let left = |on| self.is_on_the_departed(cell, on);
        kept_off(booking, left, |on| self.is_held(cell, on))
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
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use journal_sim::end::{During, Open, Settled};
    use moonpool_sim::{Process, SimulationBuilder, buggify_init, buggify_reset};
    use paros_control::cell::{CellId, Command, TenantId, UniverseId, WriteLimits};
    use paros_replicated_state_machine::StateMachine;

    use super::*;

    /// A machine that runs nothing.
    struct Idle;

    #[async_trait]
    impl Process for Idle {
        fn name(&self) -> &'static str {
            crate::GROUP
        }

        async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
            ctx.shutdown().cancelled().await;
            Ok(())
        }
    }

    /// A program that only does one check.
    struct Checks(fn(SimContext) -> BoxFuture<'static, SimulationResult<()>>);

    #[async_trait]
    impl Workload for Checks {
        fn name(&self) -> &'static str {
            "a check"
        }

        async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
            (self.0)(ctx.clone()).await
        }
    }

    /// Runs `check` in one simulation with five machines that run nothing.
    fn in_a_run(check: fn(SimContext) -> BoxFuture<'static, SimulationResult<()>>) {
        let report = SimulationBuilder::new()
            .processes(5, || Box::new(Idle))
            .workload_factory(move || Box::new(Checks(check)))
            .set_iterations(1)
            .run()
            .expect("the simulation is configured");
        assert_eq!(report.successful_runs, 1, "{report:?}");
    }

    #[test]
    fn a_question_for_the_health_goes_also_to_a_machine_that_is_down() {
        in_a_run(|ctx| {
            Box::pin(async move {
                let listening = Runtime::listen(&ctx, Level::Calm, 6002, None, None);
                let (_driver, runtime) = listening.await?;
                let machines = runtime.machines();
                assert_eq!(machines.len(), 5);
                runtime.record.hold(&machines[0].ip().to_string());
                assert_eq!(runtime.up(), machines[1..]);
                assert_eq!(runtime.health_calls().machines(), machines);
                Ok(())
            })
        });
    }

    #[test]
    fn a_question_for_the_health_with_no_answer_is_red() {
        assert!(said_of_health(Some(Err(CallsError::NoAnswer))).is_err());
        // A controller that is not ready now can be ready at the next look.
        let later = said_of_health(Some(Err(CallsError::NotReady)));
        assert_eq!(later.expect("no red"), Vec::new());
        assert_eq!(said_of_health(None).expect("no red"), Vec::new());
    }

    #[test]
    fn the_edge_is_the_cause_only_for_the_journal_that_lost_its_members() {
        let says = |error: &str| past_the_edge(&failed(error), JournalId(0x1a), "no quorum");
        for what in ["settle", "take a write"] {
            let its_own = says(&format!("journal 1a did not {what}")).to_string();
            assert!(its_own.contains("no quorum"), "{its_own}");
            let other = says(&format!("journal 1 did not {what}")).to_string();
            assert!(!other.contains("no quorum"), "{other}");
        }
        let other = says("journal 1a lost a record").to_string();
        assert!(!other.contains("no quorum"), "{other}");
    }

    #[test]
    fn a_ready_is_a_lie_only_for_a_journal_lost_before_and_after_the_call() {
        let lost = |ids: &[u64]| -> LostForGood {
            let ids = ids.iter().map(|id| JournalId(*id));
            ids.map(|id| (id, format!("lost {}", id.0))).collect()
        };
        assert_eq!(still_lost(&lost(&[1]), &lost(&[1, 2])), Some("lost 1"));
        assert_eq!(still_lost(&lost(&[1]), &lost(&[2])), None);
        assert_eq!(still_lost(&lost(&[1]), &lost(&[])), None);
    }

    /// A made-up cell that is settled until `reads` reads ended, and never after `late`.
    struct Until<'a> {
        ended: &'a AtomicUsize,
        reads: usize,
        late: Duration,
    }

    #[async_trait]
    impl Settled for Until<'_> {
        async fn look(&mut self, ctx: &SimContext, _during: During) -> Vec<Open> {
            let is_late = ctx.time().now() > self.late;
            let is_open = is_late || self.ended.load(Ordering::Relaxed) >= self.reads;
            is_open
                .then(|| Open::new("copies", "late"))
                .into_iter()
                .collect()
        }

        fn pace(&self) -> Duration {
            Duration::from_secs(1)
        }
    }

    /// The last work on a cell that opens a condition after `reads` reads, or after the time
    /// `late` from now. The controller changes in each of the first `changes` rounds. It gives
    /// the end, and how many rounds ran.
    async fn works(
        ctx: &SimContext,
        start: Start,
        (reads, late): (usize, Duration),
        changes: usize,
    ) -> (SimulationResult<()>, usize) {
        let (wrote, ended) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let budget = Budget::new(Duration::from_secs(60), ctx.time().now());
        let mut cell = Until {
            ended: &ended,
            reads,
            late: ctx.time().now().saturating_add(late),
        };
        let mut looks = End::new(ctx, &mut cell, &budget);
        let left = Left::new(ctx, &budget);
        let wins = || wrote.load(Ordering::Relaxed).min(changes);
        let does = |count| async move {
            let _: usize = AtomicUsize::fetch_add(count, 1, Ordering::Relaxed);
            Ok(())
        };
        let looks = (ctx, &mut looks);
        let work = last_work(looks, start, &left, wins, || does(&wrote), || does(&ended));
        let red = work.await.map(|_| ());
        (red, ended.load(Ordering::Relaxed))
    }

    #[test]
    fn a_condition_that_opens_after_the_last_work_is_red() {
        in_a_run(|ctx| {
            Box::pin(async move {
                for start in [Start::Stays, Start::Once] {
                    let (ended, rounds) = works(&ctx, start, (1, NEVER), 0).await;
                    let red = ended.expect_err("the cell is not settled").to_string();
                    assert!(red.contains("copies: late"), "{red}");
                    // The cell was settled before the work: the look after it is red.
                    assert_eq!(rounds, 1);
                }
                Ok(())
            })
        });
    }

    #[test]
    fn one_settled_look_after_the_last_work_is_not_enough() {
        in_a_run(|ctx| {
            Box::pin(async move {
                // The looks are at 0, 1 and 2 seconds, and the work takes no time.
                let late = Duration::from_millis(1500);
                let (ended, rounds) = works(&ctx, Start::Once, (usize::MAX, late), 0).await;
                let red = ended.expect_err("the cell does not stay").to_string();
                assert!(red.contains("seen settled 2 of 3 times"), "{red}");
                assert_eq!(rounds, 1);
                Ok(())
            })
        });
    }

    #[test]
    fn the_clock_of_a_machine_counts_from_its_start() {
        in_a_run(|ctx| {
            Box::pin(async move {
                let record = Record::default();
                assert_eq!(record.runs_for(ctx.my_ip()), None);
                let passes = async |seconds| ctx.time().sleep(Duration::from_secs(seconds)).await;
                passes(5).await.map_err(failed)?;
                record.has_clock(&ctx);
                passes(2).await.map_err(failed)?;
                let runs = record.runs_for(ctx.my_ip()).expect("it started");
                assert!((Duration::from_secs(2)..Duration::from_secs(3)).contains(&runs));
                Ok(())
            })
        });
    }

    /// While the harness holds a machine down, no task of it measures a time.
    #[test]
    fn the_clock_of_a_machine_does_not_count_the_time_it_is_held_down() {
        in_a_run(|ctx| {
            Box::pin(async move {
                let (record, me) = (Record::default(), ctx.my_ip());
                let passes = async |seconds| ctx.time().sleep(Duration::from_secs(seconds)).await;
                record.hold(me);
                let gives_back = async {
                    passes(90).await.map_err(failed)?;
                    assert_eq!(record.runs_for(me), None, "it is held down");
                    record.give_back(me);
                    passes(5).await.map_err(failed)
                };
                let starts = async {
                    crate::machine::starts(&ctx, &record).await;
                    Ok(())
                };
                future::try_join(gives_back, starts).await?;
                let runs = record.runs_for(me).expect("it started");
                assert!((Duration::from_secs(4)..Duration::from_secs(6)).contains(&runs));
                Ok(())
            })
        });
    }

    #[test]
    fn only_an_act_of_the_harness_lets_the_last_work_start_at_one_look() {
        let record = Record::default();
        assert_eq!(Start::of(&record), Start::Stays);
        record.acts("after a stop: one machine", Duration::from_secs(1));
        assert_eq!(Start::of(&record), Start::Once);
    }

    #[test]
    fn a_question_after_a_stop_is_asked_until_one_answer_is_true() {
        in_a_run(|_| {
            Box::pin(async move {
                let asks = async |answers: Vec<SimulationResult<Option<String>>>, is_spent| {
                    let record = Record::default();
                    let answers = Mutex::new(answers.into_iter());
                    let next = || answers.lock().expect("one task").next();
                    let ask = || std::future::ready(next().expect("no question after the end"));
                    let ended =
                        until_true(&record, ask, || is_spent, || std::future::ready(Ok(()))).await;
                    let left = answers.lock().expect("one task").len();
                    (ended, record.reds(), left)
                };
                let late = || Ok(Some("late".to_owned()));
                let (ended, reds, left) = asks(vec![late(), Ok(None), late()], false).await;
                assert_eq!((ended.is_ok(), reds.len(), left), (true, 0, 1));
                // A red answer does not end the run, and the run stays red.
                let (ended, reds, _) = asks(vec![Err(failed("wrong")), Ok(None)], false).await;
                assert!(ended.is_ok());
                assert!(
                    matches!(&reds[..], [why] if why.contains("wrong")),
                    "{reds:?}"
                );
                let (ended, _, _) = asks(vec![late(), Ok(None)], true).await;
                assert!(ended.is_err_and(|why| why.to_string().contains("late")));
                Ok(())
            })
        });
    }

    #[test]
    fn a_controller_that_changes_during_the_last_work_starts_it_again() {
        in_a_run(|ctx| {
            Box::pin(async move {
                for start in [Start::Stays, Start::Once] {
                    let (ended, rounds) = works(&ctx, start, (usize::MAX, NEVER), 2).await;
                    assert_eq!(rounds, 3);
                    ended?;
                }
                Ok(())
            })
        });
    }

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

    /// The clock of a machine can run faster than the one of the harness.
    #[test]
    fn the_time_of_a_decision_is_judged_on_the_clock_of_its_machine() {
        let (_, cell) = five_machines();
        let all = [1, 2].map(MachineId);
        let journal = InForce {
            name: "a journal".to_owned(),
            nodes: all.to_vec(),
            matchmakers: all.to_vec(),
            spare_nodes: Vec::new(),
            spare_matchmakers: Vec::new(),
            lost_nodes: BTreeSet::new(),
            lost_matchmakers: BTreeSet::new(),
            index: Vec::new(),
            controllers: all.to_vec(),
            leader: None,
        };
        let states = all.map(|on| (on, MachineState::Answers)).into();
        let run = [460, 463].map(Duration::from_secs);
        let runs_for = |at: &SocketAddr| {
            let on = all.iter().position(|on| cell.machines()[on].socket == *at);
            on.map(|on| run[on])
        };
        let why = |seconds: [u64; 2]| {
            let one = |(on, seconds): (&MachineId, u64)| {
                serde_json::json!({
                    "node": cell.machines()[on].socket.to_string(),
                    "state": "up",
                    "decision": "steady",
                    "waits": false,
                    "acceptors": [],
                    "matchmakers": [],
                    "seconds": seconds,
                })
            };
            let said: Vec<_> = all.iter().zip(seconds).map(one).collect();
            let said = serde_json::json!({ "controllers": said });
            journal.false_wait(&cell, &states, &said, runs_for)
        };
        assert_eq!(why([460, 463]), None);
        assert!(why([461, 0]).is_some_and(|why| why.starts_with("10.0.0.1:4500")));
        assert!(why([0, 464]).is_some_and(|why| why.starts_with("10.0.0.2:4500")));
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
