//! The program of a run. It forms the cell, creates journals in it and writes
//! to all of them, then reads everything back once the faults stop.
//!
//! **`cell init`.** The program runs it until it ends. On a share of the
//! tries it stops the run at a random moment, or lets two runs go at the same
//! time. On half of the seeds it also tries before the first reboot, else a
//! seed whose machines are often down would write only in the quiet tail. The
//! disks already fail then, so this try has a time limit too.
//!
//! **While the faults run.** A [`Controller`] creates tenants and journals in
//! the control journal, and two writers append to the journal of the
//! election. One writer opens each created journal as a client does, and
//! appends to it. A reader reads each journal.
//!
//! **The quiet tail.** The program finishes `cell init` when it did not end,
//! waits until each journal settles (the judge of the quiet tail of
//! journal-sim), writes to each journal and reads it whole. It creates
//! journals until there are one or two, as the seed draws. Each machine must
//! then give the same plan and the same journals. A plan that the quiet tail itself forms gets
//! no write before the tail, and the same checks.

use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use async_trait::async_trait;
use futures::channel::mpsc::{UnboundedReceiver, unbounded};
use futures::future::{self, Either};
use futures::stream::{FuturesUnordered, StreamExt};
use journal_sim::event::{Event, Registry};
use journal_sim::judge::settle::Settle;
use journal_sim::judge::{self, Judge, Verdict, stores::Stores, votes::Votes};
use journal_sim::under_test::{matchmaker_task, node_task};
use moonpool_rpc::{RpcConfig, RpcDriver, RpcHandle};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationError, SimulationResult, TimeProvider,
    Workload,
};
use paros_client::{
    CallError as CallsError, Calls, Client, ClientError, Formed, InitError, JournalHandle,
    JournalReceiver, Patience, rpc_config,
};
use paros_consensus::Value;
use paros_consensus::journal::{LeaderUuid, Seq};
use paros_control::cell::placement::MEMBERS;
use paros_control::cell::{Booking, Cell, Description, MachineId, Plan, Task};
use paros_journal::config::{JournalConfig, Role};
use paros_journal::handle::{CallError, Handle};
use paros_journal_moonpool::address::host;
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, address};
use paros_protocol::OpenRequest;
use parosd::join;

use crate::campaign::Tally;
use crate::controller::{Controller, Created, JOURNALS, journal_name, journals};
use crate::ledger::Ledger;
use crate::record::Record;
use crate::{GROUP, LIMITS, failed, socket};

/// How long the program tries to form the cell while the faults run, and
/// how long it writes to a cell that is formed.
pub const RUN_FOR: Duration = Duration::from_secs(30);

/// How long the cell has to settle once the faults stopped.
const QUIET_FOR: Duration = Duration::from_secs(180);

/// The time between two looks of the quiet tail.
const POLL: Duration = Duration::from_millis(500);

/// The program.
pub struct Program {
    pub(crate) tally: Tally,
}

/// One runtime of the program, with what it calls the cell through.
struct Runtime {
    ctx: SimContext,
    record: Record,
    me: SocketAddr,
    rpc: RpcHandle<SimProviders>,
    journals: JournalRpc<SimProviders>,
    client: Client<SimProviders>,
}

pub(crate) type SimHandle = JournalHandle<SimProviders>;

/// Who writes the records that the quiet tail adds to a journal.
enum Pen<'a, 'j> {
    /// The controller: each record is a new tenant.
    Controller(&'a mut Controller<'j>),
    /// The one writer of a journal.
    One,
    /// One of many writers.
    Many,
}

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        "program"
    }

    async fn setup(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        if ctx.random().random_bool(0.5) {
            return Ok(());
        }
        let (driver, runtime) = Runtime::listen(ctx, 6000).await?;
        let end = ctx.time().now() + RUN_FOR;
        beside(runtime.form(Some(end)), driver).await?;
        if Record::of(ctx).plan().is_some() {
            Record::of(ctx).count("cell formed before the reboots");
        }
        Ok(())
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let (driver, runtime) = Runtime::listen(ctx, 6001).await?;
        let work = async {
            let end = ctx.time().now() + RUN_FOR;
            runtime.form(Some(end)).await?;
            match runtime.record.plan() {
                Some(plan) => runtime.write_all(&plan, ctx.time().now() + RUN_FOR).await,
                None => Ok(()),
            }
        };
        Box::pin(beside(work, driver)).await
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let record = Record::of(ctx);
        record.quiet(ctx);
        record.note(ctx, "the faults stopped");
        let (driver, runtime) = Runtime::listen(ctx, 6002).await?;
        let ended = Box::pin(beside(runtime.quiet_tail(), driver)).await;
        self.tally.add(&record.counts(), record.story());
        // The judges of safety run also when the cell did not settle: a
        // broken rule must not hide behind it.
        let mut reds = record.reds();
        for (journal, registry) in Registry::all(ctx.state()) {
            for (name, verdict) in judge::judge(safety(), &registry.since(0)) {
                if let Verdict::Red { at, why } = verdict {
                    reds.push(format!(
                        "{name}: journal {:x}, event {at}: {why}",
                        journal.0
                    ));
                }
            }
        }
        reds.extend(ended.err().map(|error| error.to_string()));
        if reds.is_empty() {
            Ok(())
        } else {
            Err(SimulationError::InvalidState(reds.join("; ")))
        }
    }
}

/// The judges of the nodes and the matchmakers of a journal.
fn safety() -> Vec<Box<dyn Judge>> {
    vec![Box::new(Votes::default()), Box::new(Stores::default())]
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
    receiver: JournalReceiver<SimProviders>,
) -> SimulationResult<T> {
    match future::select(pin!(work), pin!(receiver.run())).await {
        Either::Left((ended, _)) => ended,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

/// What a machine answered, or `None` when it gives no answer now. A machine
/// that did not read what the cell holds says "not ready", so every other
/// refusal is an error.
fn seen<T>(answer: Result<T, ClientError>) -> SimulationResult<Option<T>> {
    match answer {
        Ok(answer) => Ok(Some(answer)),
        Err(ClientError::NoAnswer | ClientError::NotReady) => Ok(None),
        Err(error) => Err(failed(format!("one state: {error}"))),
    }
}

/// The two journals of the cell of `plan`.
fn configs(plan: &Plan) -> [JournalConfig; 2] {
    let cell = Cell::formed(plan);
    let config = |booking: &Booking| cell.describe(booking).config();
    [config(plan.control()), config(plan.election())]
}

impl Runtime {
    async fn listen(
        ctx: &SimContext,
        port: u16,
    ) -> SimulationResult<(RpcDriver<SimProviders>, Self)> {
        let me = SocketAddr::new(ctx.my_ip().parse().map_err(failed)?, port);
        let config = rpc_config(LIMITS, RpcConfig::default());
        let providers = ctx.providers().clone();
        let at = me.to_string();
        let listening = RpcDriver::listen(providers.clone(), &at, config.clone());
        let (driver, rpc) = listening.await.map_err(failed)?;
        let journals = JournalRpc::register(&rpc, &config).map_err(failed)?;
        let machines = ctx.topology().ips_in_group(GROUP);
        let machines = machines.iter().map(|ip| socket(ip)).collect();
        let client = Client::new(
            providers,
            rpc.clone(),
            journals.clone(),
            me,
            machines,
            Patience::DEFAULT,
        );
        let runtime = Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            me,
            rpc,
            journals,
            client,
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

    /// Runs `cell init` one time: to its end, or stopped in the middle, or
    /// beside another run.
    async fn try_init(&self) -> SimulationResult<()> {
        let random = self.ctx.random();
        match random.random_range(0..4_u32) {
            0 | 1 => {
                let stop = self.sleep_up_to(Duration::from_millis(400));
                match future::select(pin!(self.client.init(LIMITS)), pin!(stop)).await {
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
                    Ok::<_, SimulationError>(self.client.init(LIMITS).await)
                };
                let (one, other) = future::join(self.client.init(LIMITS), late).await;
                self.record.count("two inits at the same time");
                self.formed(one).await?;
                self.formed(other?).await
            }
            _ => self.formed(self.client.init(LIMITS).await).await,
        }
    }

    /// Judges the end of a run of `cell init`, and keeps the plan when the
    /// cell is formed.
    async fn formed(
        &self,
        ended: Result<Vec<(SocketAddr, Formed)>, InitError>,
    ) -> SimulationResult<()> {
        self.record
            .note(&self.ctx, format_args!("cell init: {ended:?}"));
        match ended {
            // The quiet tail judges whether the journals go on without the
            // first machines.
            Err(InitError::LostMajority) => {
                self.record.count("init found a lost majority");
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
                Ok(())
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
        let machines = self.ctx.topology().ips_in_group(GROUP);
        machines.iter().map(|ip| socket(ip)).collect()
    }

    fn client(&self, machines: Vec<SocketAddr>) -> Client<SimProviders> {
        Client::new(
            self.ctx.providers().clone(),
            self.rpc.clone(),
            self.journals.clone(),
            self.me,
            machines,
            Patience::DEFAULT,
        )
    }

    fn calls(&self, machines: Vec<SocketAddr>) -> Calls<SimProviders> {
        let providers = self.ctx.providers().clone();
        Calls::new(providers, self.rpc.clone(), machines, Patience::DEFAULT)
    }

    fn open(
        &self,
        config: &JournalConfig,
    ) -> SimulationResult<(SimHandle, JournalReceiver<SimProviders>)> {
        let me = address(self.me, &format!("program-{:x}", config.journal.0));
        let network = self.journals.network(config, &me).map_err(failed)?;
        let clock = MoonpoolClock(self.ctx.time().clone());
        let random = MoonpoolRandom(self.ctx.random().clone());
        Ok(Handle::new(config.clone(), me, network, clock, &random))
    }

    async fn lead_cell<'j>(
        &self,
        plan: &Plan,
        journal: &'j SimHandle,
        end: Duration,
    ) -> SimulationResult<Option<Controller<'j>>> {
        let calls = self.calls(self.machines());
        Controller::lead(&self.ctx, calls, plan, journal, end).await
    }

    /// Creates journals, writes to every journal, and reads them, until
    /// `end`.
    async fn write_all(&self, plan: &Plan, end: Duration) -> SimulationResult<()> {
        let [control, election] = configs(plan);
        let (one, control_receiver) = self.open(&control)?;
        let (many, election_receiver) = self.open(&election)?;
        let (one_ledger, many_ledger) = (
            self.record.ledger(control.journal),
            self.record.ledger(election.journal),
        );
        let (created, tenants) = unbounded();
        let control = async {
            let write = async {
                match self.lead_cell(plan, &one, end).await? {
                    Some(mut controller) => controller.work(created, end).await,
                    None => Ok(()),
                }
            };
            future::try_join(write, self.read_often(&one, &one_ledger, end)).await
        };
        let election = async {
            let write = || self.append(&many, &many_ledger, end);
            let read = self.read_often(&many, &many_ledger, end);
            future::try_join3(write(), write(), read).await
        };
        let control = Box::pin(receiving(control, control_receiver));
        let election = Box::pin(receiving(election, election_receiver));
        let users = self.use_all(tenants, end);
        future::try_join3(control, election, users)
            .await
            .map(|_| ())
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

    /// What one of `machines` answers to `open` of `created`, if it has the
    /// right booking. `None` without an answer before `end`.
    ///
    /// A machine that did not read the creation says "not ready", and never
    /// that there is no such journal: neither to the client that created it,
    /// nor to a new one, which names no position.
    async fn knows(
        &self,
        machines: Vec<SocketAddr>,
        created: &Created,
        end: Duration,
    ) -> SimulationResult<Option<Description>> {
        let id = created.entry.booking.journal;
        let is_new = self.ctx.random().random_bool(0.5);
        let request = OpenRequest {
            tenant: created.tenant.to_string(),
            name: journal_name().to_string(),
            position: (!is_new).then_some(created.entry.at.0),
        };
        let calls = self.calls(machines);
        let reply = loop {
            match calls.catalog(|at| at.open(), &request).await {
                Ok(reply) => break reply,
                Err(CallsError::NoAnswer | CallsError::NotReady) if self.over(end) => {
                    return Ok(None);
                }
                Err(CallsError::NoAnswer | CallsError::NotReady) => {}
                Err(error) => {
                    let why = format!("one state: open {id:?} after its creation: {error}");
                    return Err(failed(why));
                }
            }
        };
        let known = Description::from_bytes(&reply.description);
        if known.as_ref().map(Description::booking) != Some(&created.entry.booking) {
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
        let Created { tenant, entry } = created;
        let id = entry.booking.journal;
        let of = self.client.tenant(tenant);
        let (journal, receiver) = loop {
            if let Some(opened) = seen(of.open(&journal_name()).await)? {
                break opened;
            }
            if self.over(end) {
                return Ok(());
            }
        };
        let ledger = self.record.ledger(id);
        self.record.count("created journal opened by name");
        let work = async {
            let write = self.write_single(&journal, &ledger, end);
            future::try_join(write, self.read_often(&journal, &ledger, end)).await
        };
        receiving(work, receiver).await.map(|_| ())
    }

    fn over(&self, end: Duration) -> bool {
        self.ctx.time().now() >= end
    }

    /// Takes a created journal for the one writer of the run. `None` when
    /// it did not answer before `end`.
    async fn lead(
        &self,
        journal: &SimHandle,
        ledger: &Ledger,
        end: Duration,
    ) -> SimulationResult<Option<(LeaderUuid, Seq)>> {
        let random = self.ctx.random();
        let me = ledger.leader(|| LeaderUuid(u128::from(random.random::<u64>()) + 1));
        while !self.over(end) {
            match journal.set_leader(me, None).await {
                Ok(view) => return Ok(Some((me, view.next_seq))),
                // An earlier try did it.
                Err(CallError::LeaderRefused(view)) if view.leader == Some(me) => {
                    return Ok(Some((me, view.next_seq)));
                }
                Err(CallError::Unknown) => {}
                Err(error) => return Err(failed(format!("take a journal: {error:?}"))),
            }
        }
        Ok(None)
    }

    /// The one writer of a created journal.
    async fn write_single(
        &self,
        journal: &SimHandle,
        ledger: &Ledger,
        end: Duration,
    ) -> SimulationResult<()> {
        let Some((me, mut next)) = self.lead(journal, ledger, end).await? else {
            return Ok(());
        };
        while !self.over(end) {
            let record = ledger.send();
            let value = Value::from(record.clone());
            let ticket = journal
                .write_ticket(me, next, vec![value])
                .map_err(|error| refused(&error))?;
            loop {
                match ticket.wait().await {
                    Ok(written) => {
                        ledger.acknowledge(written.seq.0, &record).map_err(failed)?;
                        self.record.count("write to a created journal");
                        next = Seq(next.0 + 1);
                        break;
                    }
                    Err(CallError::Unknown) if self.over(end) => return Ok(()),
                    Err(CallError::Unknown) => {}
                    Err(error) => return Err(refused(&error)),
                }
            }
            self.sleep_up_to(Duration::from_millis(300)).await?;
        }
        Ok(())
    }

    /// One of the writers of the journal of the election.
    async fn append(
        &self,
        journal: &SimHandle,
        ledger: &Ledger,
        end: Duration,
    ) -> SimulationResult<()> {
        while !self.over(end) {
            let record = ledger.send();
            let value = Value::from(record.clone());
            let ticket = journal
                .append_ticket(vec![value])
                .map_err(|error| refused(&error))?;
            loop {
                match ticket.wait().await {
                    Ok(written) => {
                        ledger.acknowledge(written.seq.0, &record).map_err(failed)?;
                        self.record.count("election write");
                        break;
                    }
                    Err(CallError::Unknown) if self.over(end) => return Ok(()),
                    Err(CallError::Unknown) => {}
                    Err(error) => return Err(refused(&error)),
                }
            }
            self.sleep_up_to(Duration::from_millis(300)).await?;
        }
        Ok(())
    }

    /// Reads the whole journal again and again.
    async fn read_often(
        &self,
        journal: &SimHandle,
        ledger: &Ledger,
        end: Duration,
    ) -> SimulationResult<()> {
        while !self.over(end) {
            self.sleep_up_to(Duration::from_secs(4)).await?;
            self.read_whole(journal, ledger, end).await?;
        }
        Ok(())
    }

    /// Reads the whole journal one time and judges it. `false` when it did
    /// not answer before `end`.
    async fn read_whole(
        &self,
        journal: &SimHandle,
        ledger: &Ledger,
        end: Duration,
    ) -> SimulationResult<bool> {
        let before = ledger.acknowledged();
        let mut read = Vec::new();
        loop {
            let from = Seq(read.len() as u64);
            match journal.read(from, 64).await {
                Ok(page) => {
                    let next = page.view.next_seq.0;
                    read.extend(page.records.iter().map(|record| record.as_bytes().to_vec()));
                    if read.len() as u64 >= next {
                        break;
                    }
                }
                Err(CallError::Unknown) if self.over(end) => return Ok(false),
                Err(CallError::Unknown) => {}
                Err(error) => return Err(refused(&error)),
            }
        }
        ledger.judge(&before, &read).map_err(failed)?;
        self.record.count("whole read");
        Ok(true)
    }

    async fn quiet_tail(&self) -> SimulationResult<()> {
        let end = self.ctx.time().now() + QUIET_FOR;
        while self.record.plan().is_none() {
            if self.over(end) {
                return Err(failed("liveness: the machines did not form a cell"));
            }
            self.formed(self.client.init(LIMITS).await).await?;
        }
        let plan = self.record.plan().expect("the cell is formed");
        let [control, election] = configs(&plan);
        let (journal, receiver) = self.open(&control)?;
        let cell = async {
            let leading = self.lead_cell(&plan, &journal, end).await?;
            let mut controller =
                leading.ok_or_else(|| failed("liveness: nobody can take the control journal"))?;
            let pen = Pen::Controller(&mut controller);
            self.settles(&control, &journal, pen, end).await?;
            self.has_journal(&mut controller, end).await?;
            if !controller.is_current(end).await? {
                return Err(failed("liveness: the control journal does not answer"));
            }
            Ok(controller.cell().clone())
        };
        let cell = Box::pin(receiving(cell, receiver));
        let election = Box::pin(self.settles_alone(&election, Pen::Many, end));
        let (cell, ()) = future::try_join(cell, election).await?;
        let created = journals(&cell).map(|one| cell.describe(&one.entry.booking));
        let created = created.map(|journal| async move {
            self.lose_old_ids(&journal, end).await?;
            self.settles_alone(&journal.config(), Pen::One, end).await
        });
        future::try_join_all(created).await?;
        self.one_state(&cell, end).await?;
        self.one_plan(&plan, end).await
    }

    /// The cell has a created journal, and on some seeds the most that a run
    /// creates, if three machines are in service.
    async fn has_journal(
        &self,
        controller: &mut Controller<'_>,
        end: Duration,
    ) -> SimulationResult<()> {
        let least = self.ctx.random().random_range(1..JOURNALS + 1);
        while journals(controller.cell()).count() < least {
            if self.over(end) || !controller.create_tenant(end).await? {
                return Err(failed("liveness: the cell takes no command"));
            }
            if controller.create_journal(end).await?.is_none()
                && self.with_old_id(controller.cell(), end).await? < MEMBERS
            {
                break;
            }
        }
        Ok(())
    }

    /// How many machines of `cell` still have the id that it knows.
    async fn with_old_id(&self, cell: &Cell, end: Duration) -> SimulationResult<usize> {
        let mut count = 0;
        for (id, machine) in cell.machines() {
            count += usize::from(self.id_at(machine.socket, end).await? == *id);
        }
        Ok(count)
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

    /// Records as lost each task of `journal` that is booked on an id whose
    /// machine lost its disk, maybe before it read the booking.
    async fn lose_old_ids(&self, journal: &Description, end: Duration) -> SimulationResult<()> {
        let config = journal.config();
        for (role, machine) in journal.booking().tasks() {
            let at = config.address(role).expect("a task of its journal");
            let socket = host(at).parse().map_err(failed)?;
            if !matches!(role, Role::Controller(_)) && self.id_at(socket, end).await? != machine {
                let booking = journal.booking();
                let (tenant, journal) = (booking.tenant, booking.journal);
                let task = Task {
                    tenant,
                    journal,
                    role,
                };
                self.record.lose_with_disk(task, &self.ctx);
            }
        }
        Ok(())
    }

    /// Every machine gives the tenants and the journals of `cell`.
    async fn one_state(&self, cell: &Cell, end: Duration) -> SimulationResult<()> {
        if journals(cell).count() > 1 {
            self.record.count("two tenants use one name");
        }
        let tenants: Vec<_> = cell.tenants().iter().collect();
        let tenants: Vec<_> = tenants
            .iter()
            .map(|(name, one)| ((*name).clone(), one.id))
            .collect();
        for machine in self.machines() {
            let client = self.client(vec![machine]);
            loop {
                if let Some(listed) = seen(client.tenants().await)? {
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
                let known = self.knows(vec![machine], &created, end).await?;
                let known = known.ok_or_else(|| {
                    failed(format!(
                        "liveness: {machine} does not open a created journal"
                    ))
                })?;
                if known != cell.describe(&created.entry.booking) {
                    return Err(failed(format!("one state: {machine} gives {known:?}")));
                }
                // The tenant has this journal and no other one.
                let id = created.entry.booking.journal;
                let of = client.tenant(created.tenant);
                let listed = loop {
                    match of.list().await {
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

    /// Every machine gives `plan`, and `cell init` says that the cell is
    /// formed.
    async fn one_plan(&self, plan: &Plan, end: Duration) -> SimulationResult<()> {
        for machine in self.machines() {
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
        let formed = match self.client.init(LIMITS).await {
            Err(InitError::LostMajority) if self.record.lost_majority(plan) => return Ok(()),
            Ok(_) if self.record.lost_majority(plan) => {
                return Err(failed("cell init: ready, but a journal lost its majority"));
            }
            formed => formed.map_err(failed)?,
        };
        let sockets: Vec<SocketAddr> = formed.iter().map(|(at, _)| *at).collect();
        let mut machines = self.machines();
        machines.sort_unstable();
        if sockets != machines {
            return Err(failed(format!("cell init answers for {sockets:?}")));
        }
        Ok(())
    }

    /// [`Runtime::settles`], through a handle of its own.
    async fn settles_alone(
        &self,
        config: &JournalConfig,
        pen: Pen<'_, '_>,
        end: Duration,
    ) -> SimulationResult<()> {
        let (journal, receiver) = self.open(config)?;
        receiving(self.settles(config, &journal, pen, end), receiver).await
    }

    /// The journal of `config` settles, takes a write, and holds every
    /// acknowledged one.
    async fn settles(
        &self,
        config: &JournalConfig,
        journal: &SimHandle,
        mut pen: Pen<'_, '_>,
        end: Duration,
    ) -> SimulationResult<()> {
        let registry = self.record.journal(config.journal, &self.ctx);
        self.declare(config, &registry);
        let ledger = self.record.ledger(config.journal);
        self.wait_settled(config, &registry, journal, &mut pen, end)
            .await?;
        if !self.write_one(&mut pen, journal, &ledger, end).await? {
            return Err(failed("liveness: a settled journal did not take a write"));
        }
        self.wait_settled(config, &registry, journal, &mut pen, end)
            .await?;
        if self.read_whole(journal, &ledger, end).await? {
            Ok(())
        } else {
            Err(failed("liveness: a journal did not answer the last read"))
        }
    }

    /// Tells the judge of the quiet tail the shape of the journal.
    fn declare(&self, config: &JournalConfig, registry: &Registry) {
        let window = config.tunables.tick
            * u32::try_from(config.tunables.election_ticks.1).unwrap_or(u32::MAX);
        let pool = config.nodes.keys().map(|id| node_task(*id)).collect();
        let matchmakers = config.matchmakers.keys();
        let matchmakers = matchmakers.map(|id| matchmaker_task(*id)).collect();
        let now = self.now_ms();
        registry.record(now, Event::Pool(pool));
        registry.record(now, Event::MatchmakerPool(matchmakers));
        let window_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
        registry.record(now, Event::Pace { window_ms });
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
        pen: &mut Pen<'_, '_>,
        end: Duration,
    ) -> SimulationResult<()> {
        let ledger = self.record.ledger(config.journal);
        let mut judge = Settle::default();
        let mut read = 0;
        loop {
            registry.record(self.now_ms(), Event::Poll);
            for event in registry.since(read) {
                judge.observe(&event);
                read += 1;
            }
            let open = judge.unsettled();
            if open.is_empty() && judge.steady() {
                return Ok(());
            }
            if self.over(end) {
                let journal = config.journal.0;
                let open = open.join("; ");
                return Err(failed(format!(
                    "liveness: journal {journal:x} did not settle: {open}"
                )));
            }
            if !judge.spares_not_whole().is_empty() {
                let soon = self.ctx.time().now() + POLL;
                // The next look names what is still open when the write did
                // not end.
                self.write_one(pen, journal, &ledger, soon.min(end)).await?;
            }
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
    }

    /// Writes one record. `false` when the journal did not take it before
    /// `end`.
    async fn write_one(
        &self,
        pen: &mut Pen<'_, '_>,
        journal: &SimHandle,
        ledger: &Ledger,
        end: Duration,
    ) -> SimulationResult<bool> {
        let single = match pen {
            Pen::Controller(controller) => return controller.create_tenant(end).await,
            Pen::One => true,
            Pen::Many => false,
        };
        loop {
            let record = ledger.send();
            let value = vec![Value::from(record.clone())];
            let ticket = if single {
                let Some((me, next)) = self.lead(journal, ledger, end).await? else {
                    return Ok(false);
                };
                journal.write_ticket(me, next, value)
            } else {
                journal.append_ticket(value)
            };
            let ticket = ticket.map_err(|error| refused(&error))?;
            loop {
                match ticket.wait().await {
                    Ok(written) => {
                        ledger.acknowledge(written.seq.0, &record).map_err(failed)?;
                        return Ok(true);
                    }
                    Err(CallError::Unknown) if self.over(end) => return Ok(false),
                    Err(CallError::Unknown) => {}
                    // A write of an earlier handle landed since: the next
                    // position moved.
                    Err(CallError::Refused(_)) if single => break,
                    Err(error) => return Err(refused(&error)),
                }
            }
        }
    }
}

/// A refusal that a correct journal never gives to this program.
fn refused(error: &CallError) -> SimulationError {
    failed(format!("a journal refused a correct call: {error:?}"))
}
