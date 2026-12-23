//! `parosctl write`, `parosctl read` and [`paros_client::Journal`] against
//! five real machines, on the simulated network and disks of moonpool-sim.
//!
//! No machine is the controller of the cell yet. The test plays it one time:
//! it writes the creation of one tenant and of one journal to the control
//! journal, and stops. The machines then start the tasks of the journal by
//! themselves. So every test here also shows that a journal answers with no
//! controller.
//!
//! [`Typed::judge`] holds a whole read to what the commands said. Each
//! control is a client that breaks one rule, and the judge must name it.
//! Every run draws a new seed, and a red run prints it.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use clap::Parser;
use futures::future::{Either, FutureExt as _, join, select};
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::{
    FaultContext, FaultInjector, Process, RandomProvider, SimContext, SimProviders,
    SimulationBuilder, SimulationError, SimulationResult, TimeProvider, Workload,
};
use paros_client::{
    Calls, Client, ClientError, Journal, JournalError, JournalName, LeaderUuid, Patience,
    RequestId, Seq, TenantId, TenantName, Value, WriteLimits, rpc_config,
};
use paros_consensus::journal::{JournalId, WriterMode};
use paros_control::cell::{Cell, Command, Creation, Plan};
use paros_journal::handle::{CallError, Handle};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, address};
use paros_replicated_state_machine::{Error, Member, Tunables, journal as control};
use parosctl::{Cli, CommandError, data, program};
use parosd::{Reports, Settings, join as joins};

/// The machines of the cell: the processes `10.0.1.1` to `10.0.1.5`.
const MACHINES: u8 = 5;

/// The journal of every test.
const ORDERS: &str = "acme/orders";

/// The time between two looks at what the tests share.
const POLL: Duration = Duration::from_millis(50);

/// The time between two looks at the cuts that a client asks for.
const CUT: Duration = Duration::from_millis(1);

/// How many commands each of two clients runs in [`Case::TwoClients`].
const COMMANDS: usize = 8;

/// The most commands that [`Case::CommandWithoutAnswer`] cuts. It stops at the
/// first one that a cut hits after its write left.
const CUT_COMMANDS: usize = 300;

/// The most commands that [`Case::DeposedCommand`] runs.
const DEPOSED_COMMANDS: usize = 1000;

/// The seeds of one round of a control.
const ROUND: usize = 4;

/// The most rounds of a control. At least one seed in four is red, so 40
/// seeds miss it about one run in a hundred thousand.
const ROUNDS: usize = 10;

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

fn acme() -> TenantName {
    TenantName::new("acme").expect("a name")
}

fn orders() -> JournalName {
    JournalName::new("orders").expect("a name")
}

fn value(record: &str) -> Value {
    Value::from(record.as_bytes())
}

/// What a command said about the records that it typed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Said {
    /// "Committed", from this position.
    Committed(u64),
    /// "The records are not in it".
    Deposed,
    /// "Other programs take the journal at the same time".
    Busy,
    /// It failed before the records were sent.
    NotSent,
    /// "They can be in it, now or later".
    MaybeWritten,
}

/// Every command that wrote to the journal.
#[derive(Clone, Debug, Default)]
struct Typed(Vec<(Vec<String>, Said)>);

impl Typed {
    /// Judges `read`, the whole journal, one record on each line.
    fn judge(&self, read: &[String]) -> Result<(), String> {
        let typed: BTreeSet<_> = self.0.iter().flat_map(|(records, _)| records).collect();
        let mut seen = BTreeSet::new();
        for record in read {
            if !typed.contains(record) {
                return Err(format!("typed: nobody typed {record:?}"));
            }
            if !seen.insert(record) {
                return Err(format!("once: {record:?} is there two times"));
            }
        }
        for (records, said) in &self.0 {
            match said {
                Said::Committed(at) => {
                    let at = usize::try_from(*at).expect("a small position");
                    let found = read.get(at..at + records.len());
                    if found != Some(records.as_slice()) {
                        return Err(format!(
                            "committed: {records:?} at {at}, and a read gives {found:?}"
                        ));
                    }
                }
                Said::Deposed => {
                    if let Some(found) = records.iter().find(|record| read.contains(record)) {
                        return Err(format!("deposed: {found:?} is in the journal"));
                    }
                }
                Said::Busy | Said::NotSent => {
                    if let Some(found) = records.iter().find(|record| read.contains(record)) {
                        return Err(format!("unsent: {found:?} is in the journal"));
                    }
                }
                // One write: all of them in a row, or none.
                Said::MaybeWritten => {
                    let at = read.iter().position(|record| records.contains(record));
                    let found = at.map(|at| read.get(at..at + records.len()));
                    if found.is_some_and(|found| found != Some(records.as_slice())) {
                        return Err(format!("whole: {records:?}, and a read gives {found:?}"));
                    }
                }
            }
        }
        Ok(())
    }
}

/// How a client writes. Every one but the first two breaks a rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pen {
    /// `parosctl write`.
    Parosctl,
    /// [`Journal::take_over`] and [`Journal::write`], with cuts that aim at
    /// the write, as for the pens below.
    Library,
    /// No answer counts as written.
    NoAnswerIsWritten,
    /// After no answer, it writes again at the end that the journal has then.
    WritesAtANewPosition,
    /// It writes under the id of the writer that it finds, and counts a
    /// refusal as written.
    TakesNoPlace,
}

/// What the machines and the clients of a run share.
#[derive(Default)]
struct Shared {
    /// The machines that the test holds down.
    down: BTreeSet<String>,
    /// The journal exists: the second client starts.
    created: bool,
    /// The first client ended, also with an error.
    over: bool,
    /// How many clients have no more commands to run.
    ended: usize,
    typed: Typed,
    /// The clients with no network, and until when.
    cuts: BTreeMap<String, Duration>,
}

#[derive(Clone, Default)]
struct Run(Arc<Mutex<Shared>>);

impl Run {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.0.lock().expect("no test thread panicked")
    }

    async fn until(
        &self,
        ctx: &SimContext,
        holds: impl Fn(&Shared) -> bool,
    ) -> SimulationResult<()> {
        while !holds(&self.lock()) {
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    }
}

/// One machine: [`parosd::run`], while the test does not hold it down.
struct Machine(Run);

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me = ctx.my_ip();
        let at: SocketAddr = format!("{me}:4500").parse().map_err(failed)?;
        let others = (1..=MACHINES).map(socket).filter(|other| *other != at);
        let settings = Settings::new(at, "parosd", others.collect());
        let lives = async {
            loop {
                self.0.until(ctx, |run| !run.down.contains(me)).await?;
                let life = parosd::run(ctx.providers().clone(), &settings, &Reports(|_, _| {}));
                let killed = self.0.until(ctx, |run| run.down.contains(me));
                match select(pin!(life), pin!(killed)).await {
                    Either::Left((error, _)) => return Err(failed(error)),
                    Either::Right((killed, _)) => killed?,
                }
            }
        };
        match select(pin!(lives), pin!(ctx.shutdown().cancelled())).await {
            Either::Left((ended, _)) => ended,
            Either::Right(((), _)) => Ok(()),
        }
    }
}

/// Runs `work` with a client of the cell on a runtime of its own.
async fn with_client<T>(
    ctx: &SimContext,
    patience: Patience,
    work: impl AsyncFnOnce(&Client<SimProviders>) -> SimulationResult<T>,
) -> SimulationResult<T> {
    let (driver, _, client) = network(ctx, patience).await?;
    match select(pin!(work(&client)), pin!(driver.run())).await {
        Either::Left((done, _)) => done,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

type Network = (
    RpcDriver<SimProviders>,
    (Calls<SimProviders>, JournalRpc<SimProviders>, SocketAddr),
    Client<SimProviders>,
);

async fn network(ctx: &SimContext, patience: Patience) -> SimulationResult<Network> {
    let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
    let providers = ctx.providers().clone();
    let at = format!("{}:0", ctx.my_ip());
    let listening = RpcDriver::listen(providers.clone(), &at, config.clone());
    let (driver, rpc) = listening.await.map_err(failed)?;
    let me = rpc.address().expect("the runtime listens");
    let journals = JournalRpc::register(&rpc, &config).map_err(failed)?;
    let machines: Vec<SocketAddr> = (1..=MACHINES).map(socket).collect();
    let calls = Calls::new(providers.clone(), rpc.clone(), machines.clone(), patience);
    let client = Client::new(providers, rpc, journals.clone(), me, machines, patience);
    Ok((driver, (calls, journals, me), client))
}

/// Runs `work` on the journal, opened by `client`.
async fn on_journal<T>(
    client: &Client<SimProviders>,
    work: impl AsyncFnOnce(&mut Journal<'_, SimProviders>) -> SimulationResult<T>,
) -> SimulationResult<T> {
    let opened = client.tenant(acme()).journal(&orders()).await;
    let (mut journal, receiving) = opened.map_err(failed)?;
    match select(pin!(work(&mut journal)), pin!(receiving.run())).await {
        Either::Left((done, _)) => done,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

/// Runs the program `parosctl` with `words`, as a person types them.
async fn parosctl(ctx: &SimContext, words: &[&str]) -> SimulationResult<Result<String, String>> {
    let cell: Vec<String> = (1..=MACHINES).map(|n| socket(n).to_string()).collect();
    let (cell, listen) = (cell.join(","), format!("{}:0", ctx.my_ip()));
    let line = ["parosctl", "--cell", &cell, "--listen", &listen];
    let line = line.iter().chain(words);
    let cli = Cli::try_parse_from(line).map_err(failed)?;
    let ended = program::run(ctx.providers().clone(), &cli).await;
    if let Err(program::Error::Command(CommandError::Journal(JournalError::Unexpected(error)))) =
        &ended
    {
        return Err(failed(format!("parosctl {words:?}: {error:?}")));
    }
    Ok(ended.map_err(|error| error.to_string()))
}

/// The whole journal, as `parosctl read` prints it.
async fn read_all(ctx: &SimContext) -> SimulationResult<Vec<String>> {
    let printed = parosctl(ctx, &["read", ORDERS]).await?.map_err(failed)?;
    if printed == format!("The journal `{ORDERS}' has no records\n") {
        return Ok(Vec::new());
    }
    Ok(printed.lines().map(str::to_owned).collect())
}

/// The words of `parosctl write` with `records`.
fn write_words(records: &[String]) -> Vec<&str> {
    let words = ["write", ORDERS].into_iter();
    words.chain(records.iter().map(String::as_str)).collect()
}

/// Writes `records` with `parosctl write`, and answers what it said.
async fn type_records(ctx: &SimContext, records: &[String]) -> SimulationResult<Said> {
    what_it_said(records, parosctl(ctx, &write_words(records)).await?)
}

/// Reads what `parosctl write` printed for `records`.
fn what_it_said(records: &[String], printed: Result<String, String>) -> SimulationResult<Said> {
    let error = match printed {
        Ok(printed) => {
            let count = records.len() as u64;
            let digits = printed.split(|c: char| !c.is_ascii_digit());
            let mut numbers = digits.filter(|word| !word.is_empty()).map(str::parse);
            let at = numbers.next().expect("a position").map_err(failed)?;
            assert_eq!(printed, data::committed(Seq(at), count));
            return Ok(Said::Committed(at));
        }
        Err(error) => error,
    };
    let not_sent = [
        JournalError::NoAnswer.to_string(),
        ClientError::NoAnswer.to_string(),
        ClientError::NotReady.to_string(),
    ];
    if error == JournalError::Deposed.to_string() {
        Ok(Said::Deposed)
    } else if error == JournalError::Busy.to_string() {
        Ok(Said::Busy)
    } else if error == CommandError::MaybeWritten.to_string() {
        Ok(Said::MaybeWritten)
    } else if not_sent.contains(&error) {
        Ok(Said::NotSent)
    } else {
        Err(failed(format!("said: {records:?}: {error}")))
    }
}

/// Writes `records` as `pen` does, on an open journal. On half of the calls
/// the network cuts this client around the write.
async fn write_with(
    ctx: &SimContext,
    run: &Run,
    pen: Pen,
    records: &[String],
) -> SimulationResult<Said> {
    let values: Vec<Value> = records.iter().map(|record| value(record)).collect();
    with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(client, async |journal| {
            let view = journal.view().await.map_err(failed)?;
            let place = match view.leader {
                Some(writer) if pen == Pen::TakesNoPlace => (writer, view.next_seq),
                _ => {
                    let view = journal.take_over().await.map_err(failed)?;
                    (journal.writer().expect("it took over"), view.next_seq)
                }
            };
            let write = async {
                if pen == Pen::Library {
                    return match journal.write(values).await {
                        Ok(at) => Ok(Said::Committed(at.0)),
                        Err(JournalError::Deposed) => Ok(Said::Deposed),
                        Err(error) => Err(failed(error)),
                    };
                }
                break_a_rule(journal, pen, place, &values).await
            };
            let (said, cuts) = join(write, cut_at_random(ctx, run, 0.5, 8)).await;
            cuts?;
            said
        })
        .await
    })
    .await
}

/// Writes `records` at `place` with the calls of the handle, and breaks the
/// rule of `pen`.
async fn break_a_rule(
    journal: &mut Journal<'_, SimProviders>,
    pen: Pen,
    (uuid, mut at): (LeaderUuid, Seq),
    records: &[Value],
) -> SimulationResult<Said> {
    loop {
        match journal.handle().write(uuid, at, records.to_vec()).await {
            Ok(written) => return Ok(Said::Committed(written.seq.0)),
            Err(CallError::Unknown) => match pen {
                Pen::NoAnswerIsWritten => return Ok(Said::Committed(at.0)),
                Pen::WritesAtANewPosition => {
                    at = journal.view().await.map_err(failed)?.next_seq;
                }
                _ => {}
            },
            Err(CallError::Refused(_)) if pen == Pen::TakesNoPlace => {
                return Ok(Said::Committed(at.0));
            }
            Err(CallError::Refused(_)) => return Ok(Said::Deposed),
            Err(error) => return Err(failed(format!("{error:?}"))),
        }
    }
}

/// Cuts this client from every machine for `long`, and returns once the cut
/// is in force.
async fn cut(ctx: &SimContext, run: &Run, long: Duration) -> SimulationResult<()> {
    let until = ctx.time().now() + long;
    run.lock().cuts.insert(ctx.my_ip().to_owned(), until);
    ctx.time().sleep(2 * CUT).await.map_err(failed)
}

/// Ends the cut of this client.
async fn heal(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    cut(ctx, run, Duration::ZERO).await
}

/// Cuts this client with the probability `share`, at most `within_ms` from
/// now, for longer than a call of a journal waits.
async fn cut_at_random(
    ctx: &SimContext,
    run: &Run,
    share: f64,
    within_ms: u64,
) -> SimulationResult<()> {
    let random = ctx.random();
    if !random.random_bool(share) {
        return Ok(());
    }
    let wait = Duration::from_millis(random.random_range(0..within_ms));
    ctx.time().sleep(wait).await.map_err(failed)?;
    cut(
        ctx,
        run,
        Duration::from_millis(random.random_range(3_200..5_000)),
    )
    .await
}

/// Makes the cuts that the clients ask for with [`cut`].
struct Cuts(Run);

#[async_trait]
impl FaultInjector for Cuts {
    fn name(&self) -> &'static str {
        "cuts"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let mut in_force = BTreeSet::new();
        while !ctx.chaos_shutdown().is_cancelled() {
            let cuts = self.0.lock().cuts.clone();
            for (client, until) in cuts {
                let is_over = ctx.time().now() >= until;
                for machine in (1..=MACHINES).map(|n| socket(n).ip().to_string()) {
                    if is_over {
                        ctx.heal_partition(&client, &machine)?;
                    } else if !in_force.contains(&client) {
                        ctx.partition(&client, &machine)?;
                    }
                }
                if is_over {
                    in_force.remove(&client);
                    self.0.lock().cuts.remove(&client);
                } else {
                    in_force.insert(client);
                }
            }
            ctx.sleep(CUT).await?;
        }
        Ok(())
    }
}

/// One of the two clients of [`Case::TwoClients`]: it runs its commands one
/// after the other, and the network cuts it in the middle of some of them.
async fn type_all(ctx: &SimContext, run: &Run, pen: Pen, who: &str) -> SimulationResult<()> {
    let typed = type_commands(ctx, run, pen, who).await;
    // Also after a failure: the other client waits for this one.
    run.lock().ended += 1;
    typed
}

async fn type_commands(ctx: &SimContext, run: &Run, pen: Pen, who: &str) -> SimulationResult<()> {
    let random = ctx.random();
    for n in 0..COMMANDS {
        let count = random.random_range(1..4_usize);
        let records: Vec<String> = (0..count).map(|k| format!("{who}-{n}-{k}")).collect();
        let said = if pen == Pen::Parosctl {
            let command = type_records(ctx, &records);
            let (said, cuts) = join(command, cut_at_random(ctx, run, 0.6, 150)).await;
            cuts?;
            said
        } else {
            write_with(ctx, run, pen, &records).await
        };
        let said = said?;
        // Each cut ends before the patience of a client does, and the other
        // client takes over one time for each of its commands.
        if !matches!(said, Said::Committed(_) | Said::Deposed) {
            return Err(failed(format!("said: {records:?}: {said:?}")));
        }
        run.lock().typed.0.push((records, said));
    }
    Ok(())
}

/// What a run does once the journal exists.
#[derive(Clone, Copy, Debug)]
enum Case {
    TwoClients(Pen),
    ManyPages,
    Deposed {
        again: bool,
    },
    OneMachineDies,
    NoAnswer,
    CommandWithoutAnswer,
    DeposedCommand,
    TimeLimit,
    /// The first client fails before the journal exists.
    NoJournal,
}

/// The first client. It forms the cell, and judges at the end.
struct First(Run, Case);

#[async_trait]
impl Workload for First {
    fn name(&self) -> &'static str {
        "first"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let done = self.commands(ctx).await;
        // Also after a failure: the second client waits for the journal.
        self.0.lock().over = true;
        done
    }
}

impl First {
    async fn commands(&self, ctx: &SimContext) -> SimulationResult<()> {
        let Self(run, case) = self;
        if let Case::NoJournal = case {
            return Err(failed("setup: no journal"));
        }
        parosctl(ctx, &["init"]).await?.map_err(failed)?;
        create(ctx).await?;
        let empty = format!("The journal `{ORDERS}' has no records\n");
        assert_eq!(parosctl(ctx, &["read", ORDERS]).await?, Ok(empty));
        run.lock().created = true;
        match *case {
            Case::TwoClients(pen) => {
                type_all(ctx, run, pen, "first").await?;
                run.until(ctx, |run| run.ended == 2).await?;
                let typed = run.lock().typed.clone();
                typed.judge(&read_all(ctx).await?).map_err(failed)
            }
            Case::ManyPages => many_pages(ctx).await,
            Case::Deposed { again } => deposed(ctx, again).await,
            Case::OneMachineDies => one_machine_dies(ctx, run).await,
            Case::NoAnswer => no_answer(ctx, run).await,
            Case::CommandWithoutAnswer => command_without_answer(ctx, run).await,
            Case::DeposedCommand => deposed_command(ctx).await,
            Case::TimeLimit => time_limit(ctx, run).await,
            Case::NoJournal => unreachable!("it ended before the journal"),
        }
    }
}

/// The second client of [`Case::TwoClients`], with an address of its own. In
/// every case it waits for the journal, or for the end of the first one.
struct Second(Run, Case);

#[async_trait]
impl Workload for Second {
    fn name(&self) -> &'static str {
        "second"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let Self(run, case) = self;
        run.until(ctx, |run| run.created || run.over).await?;
        let created = run.lock().created;
        if let Case::TwoClients(pen) = *case
            && created
        {
            type_all(ctx, run, pen, "second").await?;
        }
        Ok(())
    }
}

/// Plays the controller: it creates [`ORDERS`] in the control journal.
async fn create(ctx: &SimContext) -> SimulationResult<()> {
    let (driver, (calls, journals, me), _) = network(ctx, Patience::DEFAULT).await?;
    let work = async {
        let plan = joins::plan(&calls).await.map_err(failed)?;
        let config = Cell::formed(&plan).describe(plan.control()).config();
        let me = address(me, "controller");
        let network = journals.network(&config, &me).map_err(failed)?;
        let clock = MoonpoolClock(ctx.time().clone());
        let random = MoonpoolRandom(ctx.random().clone());
        let (handle, receiver) = Handle::new(config, me, network, clock, &random);
        let write = write_creation(ctx, &plan, &handle);
        match select(pin!(write), pin!(receiver.run())).await {
            Either::Left((done, _)) => done,
            Either::Right((error, _)) => Err(failed(error)),
        }
    };
    match select(pin!(work), pin!(driver.run())).await {
        Either::Left((done, _)) => done,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

async fn write_creation<J: control::Journal>(
    ctx: &SimContext,
    plan: &Plan,
    control: &J,
) -> SimulationResult<()> {
    let mut member = Member::new(
        control,
        WriterMode::Single,
        Cell::formed(plan),
        Tunables::DEFAULT,
    );
    let end = ctx.time().now() + Patience::DEFAULT.total;
    let me = LeaderUuid(1);
    while !answered(ctx, end, member.lead(me).await)? {}
    let cell = |member: &Member<&J, Cell>| member.state().expect("a state").clone();
    let id = TenantId(ctx.random().random());
    let tenant = cell(&member).create_tenant(&acme(), RequestId(1), id);
    let Ok(Creation::Write(tenant)) = tenant else {
        return Err(failed(format!("create a tenant: {tenant:?}")));
    };
    write_record(ctx, end, &mut member, &tenant).await?;
    let id = JournalId(ctx.random().random());
    let journal = cell(&member).create(&acme(), &orders(), RequestId(2), id, |_| true);
    let Ok(Creation::Write(journal)) = journal else {
        return Err(failed(format!("create a journal: {journal:?}")));
    };
    write_record(ctx, end, &mut member, &journal).await
}

/// Whether a call of the control journal has its answer. The network can lose
/// one, and the caller then goes on, until `end`.
fn answered<T>(
    ctx: &SimContext,
    end: Duration,
    called: Result<T, Error>,
) -> SimulationResult<bool> {
    match called {
        Ok(_) => Ok(true),
        Err(Error::Unsettled { .. } | Error::Journal(control::CallError::Unknown))
            if ctx.time().now() < end =>
        {
            Ok(false)
        }
        Err(error) => Err(failed(format!("the control journal: {error:?}"))),
    }
}

/// Writes `command`, and returns once `member` holds its record.
async fn write_record<J: control::Journal>(
    ctx: &SimContext,
    end: Duration,
    member: &mut Member<J, Cell>,
    command: &Command,
) -> SimulationResult<()> {
    if answered(ctx, end, member.propose(command).await)? {
        return Ok(());
    }
    while !answered(ctx, end, member.settle().await)? {}
    while !answered(ctx, end, member.sync().await)? {}
    Ok(())
}

/// A read goes on after each full page.
async fn many_pages(ctx: &SimContext) -> SimulationResult<()> {
    // A page holds at most as many records as one write.
    let limit = usize::try_from(WriteLimits::DEFAULT.records).expect("a small limit");
    let mut typed = Typed::default();
    for round in 0..3 {
        let records: Vec<String> = (0..=limit / 2).map(|n| format!("{round}-{n}")).collect();
        let said = type_records(ctx, &records).await?;
        assert!(matches!(said, Said::Committed(_)), "{said:?}");
        typed.0.push((records, said));
    }
    typed.judge(&read_all(ctx).await?).map_err(failed)?;

    // The control: a client that stops at the first page.
    let page = with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(client, async |journal| {
            let page = journal.handle().read(Seq(0), usize::MAX).await;
            page.map_err(|error| failed(format!("{error:?}")))
        })
        .await
    });
    let page = data::lines(&page.await?.records);
    let page: Vec<String> = page.lines().map(str::to_owned).collect();
    let judged = typed.judge(&page);
    let missed = judged.expect_err("one page does not hold the journal");
    assert!(missed.starts_with("committed:"), "{missed}");

    // `--from`, inside the journal and at its end.
    let last = 3 * (limit / 2 + 1) - 1;
    let from = parosctl(ctx, &["read", ORDERS, "--from", &last.to_string()]).await?;
    assert_eq!(from, Ok(format!("2-{}\n", limit / 2)));
    let from = parosctl(ctx, &["read", ORDERS, "--from", &(last + 1).to_string()]).await?;
    let none = format!(
        "The journal `{ORDERS}' has no records from position {}\n",
        last + 1
    );
    assert_eq!(from, Ok(none));

    // Records larger than one page in bytes. The last page before them is
    // cut at the records.
    let bytes = usize::try_from(WriteLimits::DEFAULT.bytes).expect("a small limit");
    with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(client, async |journal| {
            let start = journal.take_over().await.map_err(failed)?.next_seq;
            let large = |byte: u8| Value::from(vec![byte; bytes / 2 + 1]);
            let refused = journal.write(vec![large(0), large(1)]).await;
            assert!(matches!(refused, Err(JournalError::TooLarge)));
            for byte in 0..3 {
                let at = journal.write(vec![large(byte)]).await.map_err(failed)?;
                assert_eq!(at.0, start.0 + u64::from(byte));
            }
            let read = journal.read(start, Seq(u64::MAX)).await.map_err(failed)?;
            assert_eq!(read.len(), 3);
            assert!(
                (0..3)
                    .zip(&read)
                    .all(|(byte, record)| *record == large(byte))
            );

            // The writer trims the journal: a read below says so.
            let writer = journal.writer().expect("it took over");
            let end = Seq(start.0 + 3);
            let trimmed = journal.handle().truncate(writer, start, end).await;
            assert_eq!(trimmed.map(|view| view.first_seq), Ok(start));
            let below = journal.read(Seq(0), end).await;
            assert!(matches!(below, Err(JournalError::Trimmed(first)) if first == start));
            assert_eq!(journal.view().await.map_err(failed)?.next_seq, end);
            Ok(())
        })
        .await
    })
    .await?;
    let gone = parosctl(ctx, &["read", ORDERS, "--from", "0"]).await?;
    let text = format!("the records below position {} are gone", last + 1);
    assert_eq!(gone, Err(text));
    Ok(())
}

/// A program that lost its place writes nothing more. With `again`, it takes
/// the place again by itself, and the judge must see that.
async fn deposed(ctx: &SimContext, again: bool) -> SimulationResult<()> {
    let mut typed = Typed::default();
    let record = |name: &str| vec![name.to_owned()];
    with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(client, async |journal| {
            let early = journal.write(vec![value("early")]).await;
            assert!(matches!(early, Err(JournalError::NotWriter)));
            journal.take_over().await.map_err(failed)?;
            let at = journal.write(vec![value("a-0")]).await.map_err(failed)?;
            typed.0.push((record("a-0"), Said::Committed(at.0)));

            let other = record("b-0");
            let said = type_records(ctx, &other).await?;
            assert_eq!(said, Said::Committed(1));
            typed.0.push((other, said));

            let late = journal.write(vec![value("a-1")]).await;
            assert!(matches!(late, Err(JournalError::Deposed)), "{late:?}");
            typed.0.push((record("a-1"), Said::Deposed));
            if again {
                journal.take_over().await.map_err(failed)?;
                journal.write(vec![value("a-1")]).await.map_err(failed)?;
            }
            let last = journal.write(vec![value("a-2")]).await;
            assert_eq!(matches!(last, Err(JournalError::NotWriter)), !again);
            let said = last.map_or(Said::NotSent, |at| Said::Committed(at.0));
            typed.0.push((record("a-2"), said));
            Ok(())
        })
        .await
    })
    .await?;
    typed.judge(&read_all(ctx).await?).map_err(failed)
}

/// Each machine with a first node of the journal dies in turn. The commands
/// go on, and each one ends before its patience does.
async fn one_machine_dies(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    let of = with_client(ctx, Patience::DEFAULT, async |client| {
        let tenant = client.tenant(acme());
        tenant.describe(&orders()).await.map_err(failed)
    })
    .await?;
    let Patience { call, total, .. } = Patience::DEFAULT;
    let mut typed = Typed::default();
    for (n, node) in of.booking().nodes.members.values().enumerate() {
        let machine = of.machines()[node].ip().to_string();
        let kill = async {
            let wait = Duration::from_millis(ctx.random().random_range(0..300));
            ctx.time().sleep(wait).await.map_err(failed)?;
            run.lock().down.insert(machine.clone());
            Ok::<_, SimulationError>(())
        };
        let commands = async {
            for k in 0..5 {
                let records = vec![format!("{n}-{k}")];
                let began = ctx.time().now();
                let said = type_records(ctx, &records).await?;
                assert!(matches!(said, Said::Committed(_)), "{records:?}: {said:?}");
                typed.0.push((records, said));
                typed.judge(&read_all(ctx).await?).map_err(failed)?;
                let took = ctx.time().now().saturating_sub(began);
                assert!(took < total, "{took:?}");
            }
            Ok::<_, SimulationError>(())
        };
        let (commands, kill) = join(commands, kill).await;
        commands?;
        kill?;
        run.lock().down.remove(&machine);
        // It catches up before the next one dies.
        ctx.time().sleep(call).await.map_err(failed)?;
    }
    typed.judge(&read_all(ctx).await?).map_err(failed)
}

/// What a write does when its answers do not come.
async fn no_answer(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    // A call of the cell is short here, so that a round over its machines is.
    let once = Patience {
        call: Duration::from_secs(1),
        total: Duration::ZERO,
        ..Patience::DEFAULT
    };
    with_client(ctx, once, async |client| {
        on_journal(client, async |journal| {
            journal.take_over().await.map_err(failed)?;
            // The one round ends before the cut does. The journal opens
            // again, and the write goes again.
            let old = journal.handle().clone();
            let handle_waits = WriteLimits::DEFAULT.tunables().call_timeout;
            cut(ctx, run, handle_waits + once.pause * 3).await?;
            let at = journal.write(vec![value("one")]).await.map_err(failed)?;
            assert_eq!(at, Seq(0));
            // Nobody receives for the old handle any more.
            let answer = old.read(Seq(0), 1).await;
            assert_eq!(answer, Err(CallError::Unknown), "it did not open again");
            let at = journal.write(vec![value("two")]).await.map_err(failed)?;
            assert_eq!(at, Seq(1));

            // Nothing answers for longer than the patience: the program does
            // not know, and it is no writer.
            let long = Duration::from_secs(20);
            cut(ctx, run, long).await?;
            let unknown = journal.write(vec![value("three")]).await;
            assert!(matches!(unknown, Err(JournalError::NoAnswer)));
            let next = journal.write(vec![value("four")]).await;
            assert!(matches!(next, Err(JournalError::NotWriter)));
            ctx.time().sleep(long).await.map_err(failed)?;
            while let Err(error) = journal.take_over().await {
                assert!(matches!(error, JournalError::NoAnswer), "{error}");
            }
            let read = journal.read(Seq(0), Seq(u64::MAX)).await.map_err(failed)?;
            // The third record can be there, one time.
            let records = ["one", "two", "three"].map(value);
            assert!(read == records || read == records[..2], "{read:?}");

            // The program drops a write that left: it is no writer, and only
            // a new take over ends the doubt.
            let dropped = journal.write(vec![value("five")]).now_or_never();
            assert!(dropped.is_none(), "{dropped:?}");
            let next = journal.write(vec![value("six")]).await;
            assert!(matches!(next, Err(JournalError::NotWriter)), "{next:?}");
            let end = journal.take_over().await.map_err(failed)?.next_seq;
            let at = journal.write(vec![value("seven")]).await;
            assert_eq!(at.map_err(failed)?, end);
            let after = Seq(read.len() as u64);
            let read = journal.read(after, Seq(u64::MAX)).await.map_err(failed)?;
            let records = ["five", "seven"].map(value);
            assert!(read == records || read == records[1..], "{read:?}");
            Ok(())
        })
        .await
    })
    .await
}

/// `parosctl write` with no network from a moment of its run until its end.
async fn command_without_answer(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    // Short, so that a command gives up soon.
    let once = Patience {
        call: Duration::from_secs(1),
        total: Duration::ZERO,
        ..Patience::DEFAULT
    };
    let mut typed = Typed::default();
    let mut whole = Duration::ZERO;
    // The first command also waits for the machines to read the new journal.
    for n in 0..2 {
        let began = ctx.time().now();
        let records = vec![format!("first-{n}")];
        let said = type_records(ctx, &records).await?;
        assert!(matches!(said, Said::Committed(_)), "{said:?}");
        typed.0.push((records, said));
        whole = ctx.time().now().saturating_sub(began);
    }

    for n in 0..CUT_COMMANDS {
        let records: Vec<String> = (0..2).map(|k| format!("cut-{n}-{k}")).collect();
        let command = with_client(ctx, once, async |client| {
            let words = write_words(&records);
            let cli =
                Cli::try_parse_from(["parosctl", "--cell", "10.0.1.1:4500"].iter().chain(&words));
            Ok(cli.map_err(failed)?.command.run(client).await)
        });
        let wait = whole.mul_f64(ctx.random().random_range(0.0..1.0));
        let cuts = async {
            ctx.time().sleep(wait).await.map_err(failed)?;
            cut(ctx, run, Duration::from_hours(1)).await
        };
        let (printed, cuts) = join(command, cuts).await;
        cuts?;
        heal(ctx, run).await?;
        let printed = printed?.map_err(|error| error.to_string());
        let said = what_it_said(&records, printed)?;
        typed.0.push((records, said));

        // The next writer ends the doubt: a write from before it is there
        // now, or never.
        let next = vec![format!("next-{n}")];
        let after = type_records(ctx, &next).await?;
        assert!(matches!(after, Said::Committed(_)), "{after:?}");
        typed.0.push((next, after));
        typed.judge(&read_all(ctx).await?).map_err(failed)?;
        if said == Said::MaybeWritten {
            return Ok(());
        }
    }
    Err(failed(format!("no cut hit a write: {typed:?}")))
}

/// `parosctl write`, again and again, while another program takes the journal
/// over without a pause, until a command loses its place before its write.
async fn deposed_command(ctx: &SimContext) -> SimulationResult<()> {
    let mut typed = Typed::default();
    for n in 0..DEPOSED_COMMANDS {
        let records = vec![format!("a-{n}")];
        let command = type_records(ctx, &records);
        let other = with_client(ctx, Patience::DEFAULT, async |client| {
            on_journal(client, async |journal| {
                loop {
                    match journal.take_over().await {
                        Ok(_) | Err(JournalError::Busy) => {}
                        Err(error) => return Err::<(), _>(failed(error)),
                    }
                }
            })
            .await
        });
        let said = match select(pin!(command), pin!(other)).await {
            Either::Left((said, _)) => said?,
            Either::Right((other, _)) => return other,
        };
        typed.0.push((records, said));
        typed.judge(&read_all(ctx).await?).map_err(failed)?;
        match said {
            Said::Deposed => return Ok(()),
            Said::Committed(_) | Said::Busy => {}
            _ => return Err(failed(format!("said: {typed:?}"))),
        }
    }
    Err(failed(format!("no command was deposed: {typed:?}")))
}

/// A command ends in the time of `--timeout`, and says what it knows.
async fn time_limit(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    const LIMIT: Duration = Duration::from_secs(20);
    let timed = async |limit: Duration, words: &[&str]| {
        let seconds = limit.as_secs().to_string();
        let began = ctx.time().now();
        let words: Vec<&str> = ["--timeout", &seconds]
            .iter()
            .chain(words)
            .copied()
            .collect();
        let printed = parosctl(ctx, &words).await?;
        let took = ctx.time().now().saturating_sub(began);
        // The timer starts once the program listens.
        assert!(took <= limit + POLL, "{words:?}: {took:?}");
        Ok::<_, SimulationError>(printed)
    };
    // Every machine answers, and nobody plays the controller any more.
    let create = timed(LIMIT, &["tenant", "create", "beta"]).await?;
    assert_eq!(create, Err(ClientError::NotReady.to_string()));

    cut(ctx, run, Duration::from_hours(1)).await?;
    let silent = Err(ClientError::NoAnswer.to_string());
    assert_eq!(timed(LIMIT, &["tenant", "create", "beta"]).await?, silent);
    assert_eq!(timed(LIMIT, &["read", ORDERS]).await?, silent);
    assert_eq!(timed(LIMIT, &["write", ORDERS, "one"]).await?, silent);
    // Less than the wait for one answer: the limit of the command ends it.
    let short = Duration::from_secs(1);
    let ended = |changes| {
        let after = short;
        Err(program::Error::TimedOut { after, changes }.to_string())
    };
    let create = timed(short, &["tenant", "create", "beta"]).await?;
    assert_eq!(create, ended(true));
    assert_eq!(timed(short, &["read", ORDERS]).await?, ended(false));
    let maybe = Err(CommandError::MaybeWritten.to_string());
    assert_eq!(timed(short, &["write", ORDERS, "one"]).await?, maybe);
    heal(ctx, run).await?;

    // The nodes of the journal are down, and the other machines answer: a
    // command makes several calls, and the limit is for all of them.
    let of = with_client(ctx, Patience::DEFAULT, async |client| {
        let tenant = client.tenant(acme());
        tenant.describe(&orders()).await.map_err(failed)
    })
    .await?;
    let nodes = &of.booking().nodes;
    for node in nodes.members.values().chain(nodes.spares.values()).take(4) {
        let machine = of.machines()[node].ip().to_string();
        run.lock().down.insert(machine);
    }
    ctx.time().sleep(LIMIT).await.map_err(failed)?;
    let read = timed(LIMIT, &["read", ORDERS]).await?;
    assert!(read.is_err(), "{read:?}");
    run.lock().down.clear();
    ctx.time().sleep(LIMIT).await.map_err(failed)?;
    let wrote = timed(LIMIT, &["write", ORDERS, "one"]).await?;
    assert_eq!(wrote, Ok(data::committed(Seq(0), 1)));
    Ok(())
}

/// Runs one new seed of `case`. When it is red, it gives the seed and the
/// cause.
fn red(case: Case) -> Option<(u64, String)> {
    let run = Run::default();
    let (machines, cuts) = (run.clone(), run.clone());
    let report = SimulationBuilder::new()
        .processes(usize::from(MACHINES), move || {
            Box::new(Machine(machines.clone()))
        })
        .workload(First(run.clone(), case))
        .workload(Second(run, case))
        .fault_factory(move || Box::new(Cuts(cuts.clone())))
        .chaos_duration(Duration::from_hours(1))
        .chaos_until_run_ends()
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    let stalled = &report.seeds_stalled;
    assert!(stalled.is_empty(), "{case:?}: stalled: {stalled:?}");
    let seed = *report.seeds_failing.first()?;
    let why = report.failure_causes.get(&seed).cloned();
    Some((seed, why.unwrap_or_default()))
}

/// Runs `seeds` new seeds of `case` at the same time, and gives the red ones.
fn reds(case: Case, seeds: usize) -> Vec<(u64, String)> {
    std::thread::scope(|scope| {
        let runs: Vec<_> = (0..seeds).map(|_| scope.spawn(|| red(case))).collect();
        let ended = runs.into_iter().map(|run| run.join().expect("a run ends"));
        ended.flatten().collect()
    })
}

fn holds(case: Case, seeds: usize) {
    let red = reds(case, seeds);
    assert!(red.is_empty(), "{case:?}: {red:?}");
}

/// Runs seeds of `case` until one is red by `rule`. A seed can also be red
/// by a rule of `others`, which the same break breaks.
fn turns_red(case: Case, rule: &str, others: &[&str]) {
    for _ in 0..ROUNDS {
        let red = reds(case, ROUND);
        println!("{case:?}: {red:?}");
        for (seed, cause) in &red {
            let named = |rule: &&str| cause.contains(rule);
            assert!(named(&rule) || others.iter().any(named), "{seed}: {cause}");
        }
        if red.iter().any(|(_, cause)| cause.contains(rule)) {
            return;
        }
    }
    panic!("{case:?}: no seed of {ROUNDS} times {ROUND} is red by {rule}");
}

#[test]
fn two_clients_write_what_they_say() {
    holds(Case::TwoClients(Pen::Parosctl), 4);
}

#[test]
fn two_programs_write_what_they_say() {
    holds(Case::TwoClients(Pen::Library), 4);
}

#[test]
fn a_client_that_counts_no_answer_as_written_turns_red() {
    turns_red(Case::TwoClients(Pen::NoAnswerIsWritten), "committed:", &[]);
}

#[test]
fn a_client_that_writes_again_at_a_new_position_turns_red() {
    turns_red(
        Case::TwoClients(Pen::WritesAtANewPosition),
        "once:",
        &["deposed:"],
    );
}

#[test]
fn a_client_that_takes_no_place_turns_red() {
    turns_red(Case::TwoClients(Pen::TakesNoPlace), "committed:", &[]);
}

#[test]
fn a_read_goes_on_after_a_full_page() {
    holds(Case::ManyPages, 1);
}

#[test]
fn a_deposed_program_writes_nothing_more() {
    holds(Case::Deposed { again: false }, 1);
}

#[test]
fn a_deposed_program_that_takes_over_by_itself_turns_red() {
    turns_red(Case::Deposed { again: true }, "deposed:", &[]);
}

#[test]
fn the_commands_go_on_when_a_machine_dies() {
    holds(Case::OneMachineDies, 2);
}

#[test]
fn a_write_with_no_answer_goes_again_and_lands_once() {
    holds(Case::NoAnswer, 2);
}

#[test]
fn a_command_with_no_answer_says_that_the_records_can_be_there() {
    holds(Case::CommandWithoutAnswer, 2);
}

#[test]
fn a_command_ends_in_its_time_limit() {
    holds(Case::TimeLimit, 2);
}

#[test]
fn a_command_that_loses_its_place_says_that_it_was_deposed() {
    holds(Case::DeposedCommand, 4);
}

/// A first client that fails also ends the second one, so the run names the
/// cause and does not stall.
#[test]
fn a_run_whose_first_client_fails_names_the_cause() {
    let (seed, cause) = red(Case::NoJournal).expect("the first client fails");
    assert!(cause.contains("setup: no journal"), "{seed}: {cause}");
}
