//! Five real machines, the faults that a test asks for, and the clients.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::pending;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use async_trait::async_trait;
use clap::Parser;
use futures::future::{Either, select};
use moonpool_rpc::RpcHandle;
use moonpool_sim::{
    FaultContext, FaultInjector, LocalStorageProvider, Process, SimContext, SimProviders,
    SimTimeProvider, SimulationBuilder, SimulationError, SimulationResult, TimeProvider,
};
use paros_client::election::Registers;
use paros_client::election::command::Command as Asks;
use paros_client::{
    Client, JournalError, JournalName, LeaderUuid, Namespace, Patience, Seq, Universe, Value,
    connect::{Connected, connect},
};
use paros_consensus::journal::JournalView;
use paros_consensus::matchmaker::{MatchmakerWriteOp, RegistryStorage};
use paros_control::cell::health::Heard;
use paros_control::cell::{Cell, Command, Description, MachineId, Step, Task, View};
use paros_journal::ports::{LearnedStorage, Network, Storage};
use paros_journal_moonpool::storage::NodeImage;
use paros_metrics::{Definition, MemoryMetrics};
use paros_protocol::{BeatReply, BeatRequest};
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::{StateMachine, record::Record};
use parosctl::terminal::Terminal;
use parosctl::{Cli, CommandError, program};
use parosd::{CellHandle, Found, Settings, Watch};

use crate::slow_disk::SlowDisk;

/// The machines of the cell: the processes `10.0.1.1` to `10.0.1.5`. A scenario can
/// ask for more ([`red_with`]).
pub const MACHINES: u8 = 5;

/// The time between two looks at what a test shares with its machines.
pub const POLL: Duration = Duration::from_millis(50);

/// More time than a cell or a journal needs to heal.
pub const HEALS: Duration = Duration::from_mins(2);

/// The time between two looks at the cuts that a test asks for.
const CUT: Duration = Duration::from_millis(1);

/// The time between two looks of a machine at its disk.
const LOOK: Duration = Duration::from_secs(1);

/// How long the machine of `trusts_silence` waits for a read: less than the
/// time after which it calls a read slow.
const SILENCE: Duration = Duration::from_millis(500);

/// The seeds of one round of a control.
const ROUND: usize = 4;

/// The most rounds of a control. At least one seed in four is red, so 40
/// seeds miss it about one run in a hundred thousand.
const ROUNDS: usize = 10;

/// The address of machine `n`, from 1.
pub fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

/// Every machine of the run.
fn all(ctx: &SimContext) -> Vec<SocketAddr> {
    let count = ctx.topology().all_process_ips().len();
    let count = u8::try_from(count).expect("a few machines");
    (1..=count).map(socket).collect()
}

pub fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// What a test does to its machines.
#[derive(Default)]
pub struct Faults {
    /// The machines that the test holds down.
    pub down: BTreeSet<String>,
    /// The pairs of addresses with no network between them, and until when.
    cuts: BTreeMap<(String, String), Duration>,
    /// The next controller that writes such a creation dies before it answers.
    pub dies_after: Option<Creates>,
    /// The machine that died so.
    pub died: Option<String>,
    /// A planted break: this machine takes a control journal that does not
    /// answer for one with nothing new.
    pub trusts_silence: Option<String>,
    /// The machine whose disk is slow to make a store ([`SLOW`]).
    ///
    /// [`SLOW`]: crate::slow_disk::SLOW
    pub slow: Option<String>,
    /// The slow machine waits for its disk now.
    pub waits_for_disk: bool,
    /// How many times it waited to the end.
    pub waited: usize,
    /// A planted break: the candidate of the slow machine calls the journal of
    /// the election and the registers only while the machine does not wait for its disk.
    pub candidate_waits: bool,
    /// A planted break: what never leaves a lost machine.
    pub stays: Option<Stays>,
    /// How long each write of the control journal waits first, as on a slow disk.
    pub writes_wait: Duration,
    /// A machine whose reads of the journal of the election have no answer.
    pub blind: Option<String>,
    /// A machine whose reads of the two journals of the cell have no answer. It does
    /// not lead, and it answers from the state that it has.
    pub stale: Option<String>,
    /// The machine of each step that asked for the control journal, in order.
    pub led: Vec<String>,
    /// The stores of nodes and of matchmakers that hold files on the disk of each
    /// machine, by the names of their tasks, as the machine saw them last.
    pub voters: BTreeMap<String, BTreeSet<String>>,
    /// The numbers of each machine.
    metrics: BTreeMap<String, Arc<MemoryMetrics>>,
}

/// What a planted break never lets go from a lost machine to another one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stays {
    /// No record that puts other registers of the election in force reaches its journal.
    Registers,
    /// The controller of the cell gives no node and no matchmaker of a silent machine to
    /// another one. Its other tasks move.
    Spares,
}

/// What a record of the control journal creates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Creates {
    Namespace,
    Journal,
}

#[derive(Clone, Default)]
pub struct Machines(Arc<Mutex<Faults>>);

impl Machines {
    pub fn lock(&self) -> MutexGuard<'_, Faults> {
        self.0.lock().expect("no test thread panicked")
    }

    /// Whether a cut that a test asked for is still in force.
    pub fn is_cut(&self) -> bool {
        !self.lock().cuts.is_empty()
    }

    /// The machines that say more than zero for `metric`.
    pub fn say(&self, metric: &Definition) -> Vec<String> {
        let faults = self.lock();
        let machines = faults.metrics.iter();
        let machines = machines.filter(|(_, numbers)| numbers.total(metric) != 0);
        machines.map(|(me, _)| me.clone()).collect()
    }

    /// The numbers of the machine `me`.
    fn numbers_of(&self, me: &str) -> Arc<MemoryMetrics> {
        let mut faults = self.lock();
        Arc::clone(faults.metrics.entry(me.to_owned()).or_default())
    }

    /// Waits until `holds`.
    pub async fn until(
        &self,
        ctx: &SimContext,
        holds: impl Fn(&Faults) -> bool,
    ) -> SimulationResult<()> {
        while !holds(&self.lock()) {
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    }

    /// Cuts each pair of `pairs` for `long`, and returns once the cuts are in
    /// force.
    pub async fn cut(
        &self,
        ctx: &SimContext,
        pairs: impl IntoIterator<Item = (String, String)>,
        long: Duration,
    ) -> SimulationResult<()> {
        let until = ctx.time().now() + long;
        let pairs = pairs.into_iter().map(|pair| (pair, until));
        self.lock().cuts.extend(pairs);
        ctx.time().sleep(2 * CUT).await.map_err(failed)
    }
}

/// This client and each machine.
fn to_all(ctx: &SimContext) -> impl Iterator<Item = (String, String)> {
    let me = ctx.my_ip().to_owned();
    (1..=MACHINES).map(move |n| (me.clone(), socket(n).ip().to_string()))
}

/// Cuts this client from every machine for `long`, and returns once the cut
/// is in force.
pub async fn cut(ctx: &SimContext, machines: &Machines, long: Duration) -> SimulationResult<()> {
    machines.cut(ctx, to_all(ctx), long).await
}

/// Ends the cut of this client.
pub async fn heal(ctx: &SimContext, machines: &Machines) -> SimulationResult<()> {
    cut(ctx, machines, Duration::ZERO).await
}

/// Makes the cuts that a test asks for.
struct Cuts(Machines);

#[async_trait]
impl FaultInjector for Cuts {
    fn name(&self) -> &'static str {
        "cuts"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let mut in_force = BTreeSet::new();
        while !ctx.chaos_shutdown().is_cancelled() {
            let cuts = self.0.lock().cuts.clone();
            for (pair, until) in cuts {
                let (one, other) = &pair;
                if ctx.time().now() >= until {
                    ctx.heal_partition(one, other)?;
                    in_force.remove(&pair);
                    self.0.lock().cuts.remove(&pair);
                } else if !in_force.contains(&pair) {
                    ctx.partition(one, other)?;
                    in_force.insert(pair);
                }
            }
            ctx.sleep(CUT).await?;
        }
        Ok(())
    }
}

/// Tells [`Faults::voters`] of the machine of `ctx`, again and again.
async fn looks_at_its_disk(ctx: &SimContext, machines: &Machines) -> SimulationResult<()> {
    let (storage, tasks) = (ctx.storage(), "parosd/tasks");
    loop {
        ctx.time().sleep(LOOK).await.map_err(failed)?;
        if !storage.exists(tasks).await.map_err(failed)? {
            continue;
        }
        let mut voters = BTreeSet::new();
        for store in storage.list_dir(tasks).await.map_err(failed)? {
            let files = storage.list_dir(&format!("{tasks}/{store}")).await;
            let is_voter = store.contains("-node-") || store.contains("-matchmaker-");
            if is_voter && !files.map_err(failed)?.is_empty() {
                voters.insert(store);
            }
        }
        machines
            .lock()
            .voters
            .insert(ctx.my_ip().to_owned(), voters);
    }
}

/// One machine: [`parosd::run`], while the test does not hold it down.
struct Machine(Machines);

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me = ctx.my_ip();
        let at: SocketAddr = format!("{me}:4500").parse().map_err(failed)?;
        let mut others = all(ctx);
        others.retain(|other| *other != at);
        let settings = Settings::new(at, "parosd", others);
        let watched = Watched {
            time: ctx.time().clone(),
            machines: &self.0,
            me,
            metrics: self.0.numbers_of(me),
        };
        let lives = async {
            loop {
                self.0.until(ctx, |run| !run.down.contains(me)).await?;
                let providers = SlowDisk::new(ctx.providers().clone(), self.0.clone(), me);
                let life = parosd::run(providers, &settings, &watched);
                let killed = self.0.until(ctx, |run| run.down.contains(me));
                match select(pin!(life), pin!(killed)).await {
                    Either::Left((error, _)) => return Err(failed(error)),
                    Either::Right((killed, _)) => killed?,
                }
            }
        };
        let lives = async {
            match select(pin!(lives), pin!(looks_at_its_disk(ctx, &self.0))).await {
                Either::Left((ended, _)) | Either::Right((ended, _)) => ended,
            }
        };
        match select(pin!(lives), pin!(ctx.shutdown().cancelled())).await {
            Either::Left((ended, _)) => ended,
            Either::Right(((), _)) => Ok(()),
        }
    }
}

/// Stands between a machine and the journals of its cell, for the faults that
/// a test asks for there.
struct Watched<'a> {
    time: SimTimeProvider,
    machines: &'a Machines,
    me: &'a str,
    metrics: Arc<MemoryMetrics>,
}

impl<'a> Watch for Watched<'a> {
    type Node<S>
        = S
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    type Replica<S>
        = S
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    type Matchmaker<S>
        = S
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    type Network<N: Network> = N;

    type Journal<J: Journal> = Watching<'a, J>;

    type Registers<R: Registers> = Beating<'a, R>;

    type Metrics = MemoryMetrics;

    fn metrics(&self) -> &MemoryMetrics {
        &self.metrics
    }

    fn opened(&self, _: MachineId, _: Found) {}

    fn leaves(&self, _: Task) {}

    fn released(&self, _: Task) {}

    fn node<S>(&self, _: Task, store: S) -> S
    where
        S: LearnedStorage<Image = Option<NodeImage>>,
    {
        store
    }

    fn replica<S>(&self, _: Task, store: S) -> S
    where
        S: LearnedStorage<Image = Option<NodeImage>>,
    {
        store
    }

    fn matchmaker<S>(&self, _: Task, store: S) -> S
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage,
    {
        store
    }

    fn network<N: Network>(&self, _: Task, network: N) -> N {
        network
    }

    fn journal<J: Journal>(&self, who: CellHandle, _: &Description, inner: J) -> Watching<'a, J> {
        Watching {
            control: who != CellHandle::Candidate,
            inner,
            time: self.time.clone(),
            machines: self.machines,
            me: self.me.to_owned(),
            last: Mutex::default(),
        }
    }

    fn registers<R: Registers>(&self, inner: R) -> Beating<'a, R> {
        Beating {
            inner,
            time: self.time.clone(),
            machines: self.machines,
            me: self.me.to_owned(),
        }
    }

    fn step(&self, step: Step) {
        if let Step::Lead(_) = step {
            self.machines.lock().led.push(self.me.to_owned());
        }
    }

    fn late(&self, _: MachineId) {}

    fn hears(&self, _: MachineId, _: &Heard, _: &View) {}
}

/// A journal of the cell, as one machine calls it.
struct Watching<'a, J> {
    inner: J,
    time: SimTimeProvider,
    machines: &'a Machines,
    me: String,
    /// Whether this is the control journal.
    control: bool,
    /// What the last read that had an answer said of the journal.
    last: Mutex<Option<JournalView>>,
}

impl<J> Watching<'_, J> {
    /// The planted break [`Faults::candidate_waits`].
    async fn waits_for_disk(&self) {
        if !self.control {
            candidate_waits(&self.time, self.machines, &self.me).await;
        }
    }

    /// The faults [`Faults::blind`] and [`Faults::stale`].
    async fn waits_for_an_answer(&self) {
        let has_none = || {
            let faults = self.machines.lock();
            let me = Some(&self.me);
            faults.stale.as_ref() == me || !self.control && faults.blind.as_ref() == me
        };
        while has_none() {
            // It fails only when the run ends.
            let _ = self.time.sleep(POLL).await;
        }
    }
}

/// The candidate of the machine `me` waits while the planted break
/// [`Faults::candidate_waits`] says so.
async fn candidate_waits(time: &SimTimeProvider, machines: &Machines, me: &str) {
    let waits = || {
        let faults = machines.lock();
        faults.candidate_waits && faults.waits_for_disk && faults.slow.as_deref() == Some(me)
    };
    while waits() {
        // It fails only when the run ends.
        let _ = time.sleep(POLL).await;
    }
}

/// The registers of the election, as one machine calls them.
#[derive(Clone)]
struct Beating<'a, R> {
    inner: R,
    time: SimTimeProvider,
    machines: &'a Machines,
    me: String,
}

impl<R: Registers> Registers for Beating<'_, R> {
    fn count(&self) -> usize {
        self.inner.count()
    }

    async fn beat(&self, register: usize, request: BeatRequest) -> Option<BeatReply> {
        candidate_waits(&self.time, self.machines, &self.me).await;
        self.inner.beat(register, request).await
    }
}

impl<J: Journal> Journal for Watching<'_, J> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        mut records: Vec<Value>,
    ) -> Result<Written, CallError> {
        self.waits_for_disk().await;
        let stays = self.machines.lock().stays;
        if self.control && stays == Some(Stays::Spares) {
            for record in &mut records {
                if let Some(others) = without_spares(record) {
                    *record = others.ok_or(CallError::Unknown)?;
                }
            }
        }
        let keeps = !self.control && stays == Some(Stays::Registers);
        if keeps && records.iter().any(moves_registers) {
            return Err(CallError::Unknown);
        }
        let writes_wait = self.machines.lock().writes_wait;
        if self.control && !writes_wait.is_zero() {
            // It fails only when the run ends.
            let _ = self.time.sleep(writes_wait).await;
        }
        let creates: Vec<_> = records.iter().filter_map(creates).collect();
        let written = self.inner.write(leader, seq, records).await?;
        let dies = {
            let mut faults = self.machines.lock();
            let dies = faults.dies_after.is_some_and(|one| creates.contains(&one));
            if dies {
                faults.dies_after = None;
                faults.down.insert(self.me.clone());
                faults.died = Some(self.me.clone());
            }
            dies
        };
        if dies {
            // The process is gone at the next look of its supervisor.
            pending::<()>().await;
        }
        Ok(written)
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        self.waits_for_disk().await;
        self.waits_for_an_answer().await;
        let last = || self.last.lock().expect("no test thread panicked");
        let read = self.inner.read(from, max);
        let trusts = self.control && self.machines.lock().trusts_silence.as_ref() == Some(&self.me);
        let read = if trusts {
            match select(pin!(read), pin!(self.time.sleep(SILENCE))).await {
                Either::Left((read, _)) => read,
                Either::Right(_) => Err(CallError::Unknown),
            }
        } else {
            read.await
        };
        match read {
            Ok(page) => {
                *last() = Some(page.view);
                Ok(page)
            }
            Err(CallError::Unknown) if trusts => {
                let view = last().ok_or(CallError::Unknown)?;
                Ok(Page {
                    from,
                    records: Vec::new(),
                    view,
                })
            }
            Err(error) => Err(error),
        }
    }

    async fn set_leader(
        &self,
        new: Option<LeaderUuid>,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.inner.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.inner.truncate(leader, up_to, seen).await
    }
}

/// What `record` of a control journal creates.
fn creates(record: &Value) -> Option<Creates> {
    let Some(Record::Command(command)) = Record::decode(record.as_bytes()) else {
        return None;
    };
    match Cell::decode(&command)? {
        Command::Create { .. } => Some(Creates::Journal),
        Command::CreateNamespace { .. } => Some(Creates::Namespace),
        _ => None,
    }
}

/// The record of [`Stays::Spares`] in place of `record` of a control journal, or
/// `None` when that gives no spare. The inner `None` is for one that gives only spares.
#[expect(
    clippy::option_option,
    reason = "the outer option says whether the record changes, and the inner one if it is left"
)]
fn without_spares(record: &Value) -> Option<Option<Value>> {
    let Some(Record::Command(command)) = Record::decode(record.as_bytes()) else {
        return None;
    };
    let mut command = Cell::decode(&command)?;
    let Command::Replace { moves } = &mut command else {
        return None;
    };
    let mut gave = false;
    for one in moves.iter_mut() {
        gave |= one.node.take().is_some() | one.matchmaker.take().is_some();
    }
    if !gave {
        return None;
    }
    moves.retain(|one| !one.places.is_empty() || one.controller.is_some());
    let is_left = !moves.is_empty();
    Some(is_left.then(|| Record::Command(Cell::encode(&command)).encode()))
}

/// Whether `record` of the election puts other registers in force.
fn moves_registers(record: &Value) -> bool {
    let Some(Record::Command(command)) = Record::decode(record.as_bytes()) else {
        return false;
    };
    matches!(Asks::decode(&command), Some(Asks::Hand { .. }))
}

/// Runs `work` with a client of the cell on a runtime of its own.
pub async fn with_client<T>(
    ctx: &SimContext,
    patience: Patience,
    work: impl AsyncFnOnce(&Client<SimProviders>) -> SimulationResult<T>,
) -> SimulationResult<T> {
    with_runtime(ctx, patience, async |client, _, _| work(client).await).await
}

/// Runs `work` with a client of the cell, one of its universe, and their runtime.
pub async fn with_runtime<T>(
    ctx: &SimContext,
    patience: Patience,
    work: impl AsyncFnOnce(
        &Client<SimProviders>,
        &Universe<SimProviders>,
        &RpcHandle<SimProviders>,
    ) -> SimulationResult<T>,
) -> SimulationResult<T> {
    let me = format!("{}:0", ctx.my_ip()).parse().map_err(failed)?;
    let connected = connect(ctx.providers().clone(), me, all(ctx), patience).await;
    let Connected {
        client,
        universe,
        rpc,
        driver,
    } = connected.map_err(failed)?;
    match select(pin!(work(&client, &universe, &rpc)), pin!(driver.run())).await {
        Either::Left((done, _)) => done,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

/// Runs `work` on the journal `name` of `tenant`.
pub async fn on_journal<T>(
    tenant: &Namespace<'_, SimProviders>,
    name: &JournalName,
    work: impl AsyncFnOnce(&mut paros_client::Journal<'_, SimProviders>) -> SimulationResult<T>,
) -> SimulationResult<T> {
    let (mut journal, receiving) = tenant.journal(name).await.map_err(failed)?;
    match select(pin!(work(&mut journal)), pin!(receiving.run())).await {
        Either::Left((done, _)) => done,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

/// The streams of a person who runs `parosctl`.
#[derive(Default)]
pub struct Person {
    /// The input that the program did not take. [`Poll::Pending`] is a moment
    /// with no record there.
    pub input: Mutex<VecDeque<Poll<io::Result<Vec<u8>>>>>,
    /// The person types more later: the end of `input` is not the end.
    types_on: Mutex<bool>,
    /// The program that waits for more.
    waits: Mutex<Option<Waker>>,
    /// What the program printed.
    pub printed: Mutex<String>,
    /// How many times it printed.
    pub prints: AtomicUsize,
    /// What it said beside its answer.
    pub notes: Mutex<String>,
}

impl Person {
    /// A person who gives `records` in the input, all at the same time.
    pub fn with<R: AsRef<[u8]>>(records: impl IntoIterator<Item = R>) -> Self {
        let records = records.into_iter();
        let input = records.map(|record| Poll::Ready(Ok(record.as_ref().to_vec())));
        Self {
            input: Mutex::new(input.collect()),
            ..Self::default()
        }
    }

    /// The same person, who does not end the input yet.
    #[must_use]
    pub fn and_more(self) -> Self {
        *self.types_on.lock().expect("no panic") = true;
        self
    }

    /// Types `record` as the last one.
    pub fn types_last(&self, record: &str) {
        let record = Poll::Ready(Ok(record.as_bytes().to_vec()));
        self.input.lock().expect("no panic").push_back(record);
        *self.types_on.lock().expect("no panic") = false;
        if let Some(waits) = self.waits.lock().expect("no panic").take() {
            waits.wake();
        }
    }

    /// What the program printed.
    pub fn printed(&self) -> String {
        self.printed.lock().expect("no panic").clone()
    }

    /// What it said beside its answer.
    pub fn notes(&self) -> String {
        self.notes.lock().expect("no panic").clone()
    }
}

impl Terminal for Person {
    fn print(&self, text: &str) -> io::Result<()> {
        self.printed.lock().expect("no panic").push_str(text);
        self.prints.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn note(&self, text: &str) {
        self.notes.lock().expect("no panic").push_str(text);
    }

    fn poll_record(&self, context: &mut Context<'_>) -> Poll<Option<io::Result<Vec<u8>>>> {
        match self.input.lock().expect("no panic").pop_front() {
            Some(Poll::Pending) => {
                context.waker().wake_by_ref();
                Poll::Pending
            }
            Some(Poll::Ready(record)) => Poll::Ready(Some(record)),
            None if *self.types_on.lock().expect("no panic") => {
                *self.waits.lock().expect("no panic") = Some(context.waker().clone());
                Poll::Pending
            }
            None => Poll::Ready(None),
        }
    }
}

/// Every machine, as a person names them to `parosctl`.
pub fn nodes() -> String {
    let nodes: Vec<String> = (1..=MACHINES).map(|n| socket(n).to_string()).collect();
    nodes.join(",")
}

/// Runs the program `parosctl` with `words`, as `person` types them.
pub async fn types(
    ctx: &SimContext,
    person: &Person,
    words: &[&str],
) -> SimulationResult<Result<(), String>> {
    Box::pin(types_to(ctx, person, &nodes(), words)).await
}

/// As [`types()`], and the person names only the machines of `nodes`.
pub async fn types_to(
    ctx: &SimContext,
    person: &Person,
    nodes: &str,
    words: &[&str],
) -> SimulationResult<Result<(), String>> {
    let listen = format!("{}:0", ctx.my_ip());
    let line = ["parosctl", "--universe", nodes, "--listen", &listen];
    let line = line.iter().chain(words);
    let cli = Cli::try_parse_from(line).map_err(failed)?;
    let ended = program::run(ctx.providers().clone(), &cli, person).await;
    if let Err(program::Error::Command(CommandError::Journal(_, JournalError::Unexpected(error)))) =
        &ended
    {
        return Err(failed(format!("parosctl {words:?}: {error:?}")));
    }
    Ok(ended.map_err(|error| error.to_string()))
}

/// What the program `parosctl` prints for `words`, with no input.
pub async fn parosctl(
    ctx: &SimContext,
    words: &[&str],
) -> SimulationResult<Result<String, String>> {
    let person = Person::default();
    let ended = types(ctx, &person, words).await?;
    Ok(ended.map(|()| person.printed()))
}

/// `text` with no ` (N ms)`: how long a command took.
pub fn untimed(text: &str) -> String {
    let mut parts = text.split(" (");
    let mut untimed = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let time = part.split_once(" ms)");
        if let Some((_, rest)) = time.filter(|(time, _)| time.parse::<u64>().is_ok()) {
            untimed.push_str(rest);
        } else {
            untimed.push_str(" (");
            untimed.push_str(part);
        }
    }
    untimed
}

/// Runs one new seed of `machines` with the workloads that `clients` adds.
/// When it is red, it gives the seed and the cause.
pub fn red(
    machines: &Machines,
    clients: impl FnOnce(SimulationBuilder) -> SimulationBuilder,
) -> Option<(u64, String)> {
    red_with(MACHINES, machines, clients)
}

/// [`red`], with a cell of `count` machines.
pub fn red_with(
    count: u8,
    machines: &Machines,
    clients: impl FnOnce(SimulationBuilder) -> SimulationBuilder,
) -> Option<(u64, String)> {
    let (processes, cuts) = (machines.clone(), machines.clone());
    let simulation = SimulationBuilder::new().processes(usize::from(count), move || {
        Box::new(Machine(processes.clone()))
    });
    let report = clients(simulation)
        .fault_factory(move || Box::new(Cuts(cuts.clone())))
        .chaos_duration(Duration::from_hours(1))
        .chaos_until_run_ends()
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    let stalled = &report.seeds_stalled;
    assert!(stalled.is_empty(), "stalled: {stalled:?}");
    let seed = *report.seeds_failing.first()?;
    let why = report.failure_causes.get(&seed).cloned();
    Some((seed, why.unwrap_or_default()))
}

/// Runs `one` for `seeds` new seeds at the same time, and gives the red ones.
fn reds(one: impl Fn() -> Option<(u64, String)> + Sync, seeds: usize) -> Vec<(u64, String)> {
    std::thread::scope(|scope| {
        let runs: Vec<_> = (0..seeds).map(|_| scope.spawn(&one)).collect();
        let ended = runs.into_iter().map(|run| run.join().expect("a run ends"));
        ended.flatten().collect()
    })
}

/// Runs `seeds` new seeds of `one`, the case `what`: each one is green.
pub fn holds(what: &str, one: impl Fn() -> Option<(u64, String)> + Sync, seeds: usize) {
    let red = reds(one, seeds);
    assert!(red.is_empty(), "{what}: {red:?}");
}

/// Runs seeds of `one`, the case `what`, until one is red by `rule`. A seed can
/// also be red by a rule of `others`, which the same break breaks.
pub fn turns_red(
    what: &str,
    one: impl Fn() -> Option<(u64, String)> + Sync,
    rule: &str,
    others: &[&str],
) {
    for _ in 0..ROUNDS {
        let red = reds(&one, ROUND);
        println!("{what}: {red:?}");
        for (seed, cause) in &red {
            let named = |rule: &&str| cause.contains(rule);
            assert!(named(&rule) || others.iter().any(named), "{seed}: {cause}");
        }
        if red.iter().any(|(_, cause)| cause.contains(rule)) {
            return;
        }
    }
    panic!("{what}: no seed of {ROUNDS} times {ROUND} is red by {rule}");
}
