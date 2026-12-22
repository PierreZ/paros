//! The program of a run. It forms the cell and writes to its two journals,
//! then reads everything back once the faults stop.
//!
//! **`cell init`.** The program runs it until it ends. On a share of the
//! tries it stops the run at a random moment, or lets two runs go at the same
//! time. On half of the seeds it also tries before the first reboot, else a
//! seed whose machines are often down would write only in the quiet tail. The
//! disks already fail then, so this try has a time limit too.
//!
//! **While the faults run.** One writer appends to the control journal and
//! two write to the journal of the election, and a reader reads both.
//!
//! **The quiet tail.** The program finishes `cell init` when it did not end,
//! waits until each journal settles (the judge of the quiet tail of
//! journal-sim), writes to each journal and reads it whole. Each machine
//! must then give the same plan. A plan that the quiet tail itself forms
//! gets no write before the tail, and the same checks.

use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{self, Either};
use journal_sim::event::{Event, Registry};
use journal_sim::judge::settle::Settle;
use journal_sim::judge::{self, Judge, Verdict, votes::Votes};
use journal_sim::under_test::{matchmaker_task, node_task};
use moonpool_rpc::{RpcConfig, RpcDriver, RpcHandle};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationError, SimulationResult, TimeProvider,
    Workload,
};
use paros_client::{
    Calls, Client, Formed, InitError, JournalHandle, JournalReceiver, Patience, rpc_config,
};
use paros_consensus::Value;
use paros_consensus::journal::{LeaderUuid, Seq, WriterMode};
use paros_control::cell::{Booking, Cell, Plan};
use paros_journal::config::JournalConfig;
use paros_journal::handle::{CallError, Handle};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, address};
use parosd::join;

use crate::campaign::Tally;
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

type SimHandle = JournalHandle<SimProviders>;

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
            for (name, verdict) in
                judge::judge(vec![Box::new(Votes::default())], &registry.since(0))
            {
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

    /// Asks for the plan of the cell that is formed. Any machine gives the plan. Without an answer now, the
    /// next run finds the cell formed again.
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

    /// Writes to both journals, and reads them, until `end`.
    async fn write_all(&self, plan: &Plan, end: Duration) -> SimulationResult<()> {
        let [control, election] = configs(plan);
        let (one, control_receiver) = self.open(&control)?;
        let (many, election_receiver) = self.open(&election)?;
        let (one_ledger, many_ledger) = (
            self.record.ledger(control.journal),
            self.record.ledger(election.journal),
        );
        let control = async {
            let write = self.write_single(&one, &one_ledger, end);
            future::try_join(write, self.read_often(&one, &one_ledger, end)).await
        };
        let election = async {
            let write = || self.append(&many, &many_ledger, end);
            let read = self.read_often(&many, &many_ledger, end);
            future::try_join3(write(), write(), read).await
        };
        let control = Box::pin(receiving(control, control_receiver));
        let election = Box::pin(receiving(election, election_receiver));
        future::try_join(control, election).await.map(|_| ())
    }

    fn over(&self, end: Duration) -> bool {
        self.ctx.time().now() >= end
    }

    /// Takes the control journal for the one writer of the run. `None` when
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
                Err(error) => return Err(failed(format!("take the control journal: {error:?}"))),
            }
        }
        Ok(None)
    }

    /// The one writer of the control journal.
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
                        self.record.count("control write");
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
        future::try_join(self.settles(&control, end), self.settles(&election, end)).await?;
        self.one_plan(&plan, end).await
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

    /// The journal of `config` settles, takes a write, and holds every
    /// acknowledged one.
    async fn settles(&self, config: &JournalConfig, end: Duration) -> SimulationResult<()> {
        let registry = self.record.journal(config.journal, &self.ctx);
        self.declare(config, &registry);
        let ledger = self.record.ledger(config.journal);
        let (journal, receiver) = self.open(config)?;
        let work = async {
            let single = config.writer_mode == WriterMode::Single;
            self.wait_settled(config, &registry, &journal, &ledger, end)
                .await?;
            if !self.write_one(single, &journal, &ledger, end).await? {
                return Err(failed("liveness: a settled journal did not take a write"));
            }
            self.wait_settled(config, &registry, &journal, &ledger, end)
                .await?;
            if self.read_whole(&journal, &ledger, end).await? {
                Ok(())
            } else {
                Err(failed("liveness: a journal did not answer the last read"))
            }
        };
        receiving(work, receiver).await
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
        ledger: &Ledger,
        end: Duration,
    ) -> SimulationResult<()> {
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
                let single = config.writer_mode == WriterMode::Single;
                let soon = self.ctx.time().now() + POLL;
                // The next look names what is still open when the write did
                // not end.
                self.write_one(single, journal, ledger, soon.min(end))
                    .await?;
            }
            self.ctx.time().sleep(POLL).await.map_err(failed)?;
        }
    }

    /// Writes one record. `false` when the journal did not take it before
    /// `end`.
    async fn write_one(
        &self,
        single: bool,
        journal: &SimHandle,
        ledger: &Ledger,
        end: Duration,
    ) -> SimulationResult<bool> {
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
