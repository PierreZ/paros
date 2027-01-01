//! The [`Watch`] of a machine under test: it records what the tasks write,
//! send and lose, and changes nothing.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use election_sim::event::Life;
use journal_sim::level::Level;
use journal_sim::under_test::agreement::Agreement;
use journal_sim::under_test::held::HeldSlots;
use journal_sim::under_test::lossy::LostBase;
use journal_sim::under_test::recorded::{
    RecordedMatchmakerStorage, RecordedNetwork, RecordedStorage,
};
use journal_sim::under_test::whole::WholeReports;
use moonpool_sim::{SimContext, TimeProvider};
use paros_client::election::Registers;
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry, RegistryStorage, ToMatchmaker};
use paros_consensus::{Slot, WriteOp};
use paros_control::cell::health::{Health, Heard};
use paros_control::cell::{Description, MachineId, Step, Task, View};
use paros_journal::config::{Address, Role};
use paros_journal::ports::{
    DiskProgress, LearnedStorage, Network, Records, ReplicaImage, Scrub, Storage,
};
use paros_journal::wire::{ClientCall, Packet};
use paros_journal_moonpool::storage::{self, NodeImage};
use paros_replicated_state_machine::journal::Journal;
use parosd::{CellHandle, Found, Watch};

use crate::beats::Beats;
use crate::calls::Calls;
use crate::journals::{Voted, forgets, forgets_the_claim};
use crate::line::Line;
use crate::load;
use crate::neighbour;
use crate::numbers::{Counted, Numbers, OF_A_LIFE};
use crate::planted::Break;
use crate::record::{LATE_REGISTER, Record, Run, now_ms};
use crate::seats::INHERITS;
use crate::shape::diskless;

/// What the harness sees of one start of a machine.
pub struct Watched {
    ctx: SimContext,
    record: Record,
    /// The tasks that this start began from a store.
    stores: Stores,
    /// The break of this start gives no network to a diskless task.
    mute: bool,
    /// The number of this start.
    life: Life,
    /// Did the controller of the start before this one serve to its end?
    served_before: bool,
    level: Level,
    planted: Option<Break>,
    /// The judge of the watermarks of each node and replica, which its store
    /// and its network share. A node has the judge of its reports too.
    judges: Mutex<BTreeMap<Task, (Option<WholeReports>, HeldSlots)>>,
    /// What this start records, and what passes at its ports.
    numbers: Arc<Numbers>,
    /// The tasks that never stop ([`Break::KeepsMovedTasks`]).
    kept: Mutex<Vec<Run>>,
}

/// The stores that a start of a machine opened, by their task: `false`
/// once the store is lost.
type Stores = Arc<Mutex<BTreeMap<Task, bool>>>;

fn lock<T>(by_task: &Mutex<BTreeMap<Task, T>>) -> MutexGuard<'_, BTreeMap<Task, T>> {
    by_task.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Watched {
    /// The machine of `ctx` starts.
    #[must_use]
    pub fn new(
        ctx: &SimContext,
        record: &Record,
        level: Level,
        planted: Option<Break>,
        numbers: Arc<Numbers>,
    ) -> Self {
        record.starts(ctx);
        record.records(ctx, Some(Arc::clone(&numbers)));
        let machines = neighbour::machines(ctx);
        let first = machines.first().is_some_and(|ip| ip == ctx.my_ip());
        let mute = planted == Some(Break::NoDiskless) && first && record.ran_before(ctx);
        Self {
            ctx: ctx.clone(),
            record: record.clone(),
            stores: Stores::default(),
            mute,
            life: record.reigns().new_life(ctx.my_ip()),
            level,
            planted,
            served_before: record.reigns().served_before(ctx.my_ip()),
            judges: Mutex::default(),
            numbers,
            kept: Mutex::default(),
        }
    }

    fn losing<S: Storage>(
        &self,
        task: Task,
        inner: S,
        blank: fn(&S::Image) -> bool,
        empty: fn(&S::Image) -> bool,
    ) -> Losing<S> {
        lock(&self.stores).insert(task, true);
        Losing {
            inner,
            blank,
            empty,
            task,
            ctx: self.ctx.clone(),
            record: self.record.clone(),
            stores: Arc::clone(&self.stores),
            numbers: Arc::clone(&self.numbers),
        }
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        self.record.stops(self.ctx.my_ip());
        self.record.records(&self.ctx, None);
        // The machine dropped its tasks and its calls before this.
        if let Some(why) = self.numbers.false_after_its_end() {
            self.record
                .red(format!("numbers: {}: {why}", self.ctx.my_ip()));
        }
        self.record.count(OF_A_LIFE);
        self.record.reigns().ends(self.life);
        if self.record.reigns().stopped(self.life) {
            self.record.count("controller stopped before its answer");
        }
    }
}

impl Watch for Watched {
    type Node<S>
        = Losing<Voted<RecordedStorage<S>>>
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    type Replica<S>
        = Losing<Reports<S>>
    where
        S: LearnedStorage<Image = Option<NodeImage>>;

    type Matchmaker<S>
        = Losing<Formats<RecordedMatchmakerStorage<S>>>
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    type Network<N: Network> = Seen<Counted<N>>;

    type Metrics = Numbers;

    type Journal<J: Journal> = Line<J>;

    type Registers<R: Registers> = Beats<R>;

    fn metrics(&self) -> &Numbers {
        &self.numbers
    }

    fn opened(&self, machine: MachineId, found: Found) {
        let what = format_args!("is {:x}, found {found:?}", machine.0);
        self.record.note(&self.ctx, what);
        self.record.finds(&self.ctx, machine, found);
        let now = self.record.world();
        self.record.with_lives(|lives| lives.begins(&self.ctx, now));
        self.record.with_heard(|all| all.runs(machine, now));
        if matches!(found, Found::New { .. }) {
            if self.record.plan().is_some() && !neighbour::others(&self.ctx).is_empty() {
                self.record.count(neighbour::EMPTY_AMONG_BOTH);
            }
            if self.served_before {
                self.record.count("machine of the controller lost its disk");
            }
            // The machine is a new one at this address, so every task of the
            // machine before it is lost.
            self.record.lose_all(&self.ctx);
        }
    }

    fn node<S>(&self, task: Task, store: S) -> Self::Node<S>
    where
        S: LearnedStorage<Image = Option<NodeImage>>,
    {
        let recorder = self.record.recorder(task, &self.ctx);
        let agreement = Agreement::node(&self.ctx, &recorder);
        let whole = WholeReports::new(&self.ctx, &recorder);
        let held = HeldSlots::default();
        lock(&self.judges).insert(task, (Some(whole.clone()), held.clone()));
        let store = RecordedStorage {
            inner: store,
            whole,
            held,
            recorder,
            agreement,
            sealed_damaged: false,
            base: LostBase::default(),
            damaged: std::collections::BTreeSet::new(),
        };
        let store = Voted {
            inner: store,
            task,
            record: self.record.clone(),
            planted: self.planted,
        };
        self.losing(task, store, Option::is_none, |_| false)
    }

    fn replica<S>(&self, task: Task, store: S) -> Self::Replica<S>
    where
        S: LearnedStorage<Image = Option<NodeImage>>,
    {
        let held = HeldSlots::default();
        lock(&self.judges).insert(task, (None, held.clone()));
        let store = Reports {
            inner: store,
            held,
            task,
            ctx: self.ctx.clone(),
            record: self.record.clone(),
        };
        self.losing(task, store, Option::is_none, |image| {
            image.as_ref().is_some_and(ReplicaImage::is_new)
        })
    }

    fn matchmaker<S>(&self, task: Task, store: S) -> Self::Matchmaker<S>
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage,
    {
        let recorder = self.record.recorder(task, &self.ctx);
        let agreement = Agreement::matchmaker(&self.ctx, &recorder);
        let store = Formats {
            inner: RecordedMatchmakerStorage::new(store, &recorder, agreement),
            task,
            record: self.record.clone(),
        };
        self.losing(task, store, |_| false, |_| false)
    }

    fn journal<J: Journal>(
        &self,
        who: CellHandle,
        description: &Description,
        handle: J,
    ) -> Line<J> {
        Line {
            inner: handle,
            ctx: self.ctx.clone(),
            record: self.record.clone(),
            ledger: self.record.ledger(description.booking().journal),
            life: self.life,
            who,
            has_reboots: self.level >= Level::Reboot,
            planted: self.planted,
        }
    }

    fn registers<R: Registers>(&self, registers: R) -> Beats<R> {
        Beats {
            inner: registers,
            ctx: self.ctx.clone(),
            record: self.record.clone(),
            life: self.life,
            planted: self.planted,
        }
    }

    fn step(&self, step: Step) {
        let now = self.record.world();
        if let Some(term) = self.record.reigns().term_of(self.life) {
            self.record
                .with_heard(|all| all.steps(self.life, term, now));
        }
        if step == Step::Resign {
            self.record.count("controller gave its turn up");
        }
        if self.record.reigns().goes_on(self.life, step) {
            self.record.count("reign goes on in the same term");
        }
        if let Err(why) = self.record.reigns().step(self.life, step) {
            self.record.red(why);
        }
        if step == Step::Serve {
            let lost = self.record.all_gone(&self.ctx);
            self.record.reigns().looks(self.life, lost);
        }
        let step = match step {
            Step::Settle if self.planted == Some(Break::NeverSettles) => Step::Serve,
            step => step,
        };
        if let Err(why) = self.record.reigns().tries(self.life, step) {
            self.record.red(why);
        }
    }

    fn late(&self, _: MachineId) {
        self.record.count(LATE_REGISTER);
        if self.record.has_faults() {
            self.record.count("late register refused while faults ran");
        }
    }

    fn leaves(&self, task: Task) {
        self.record.leaves_store(task, &self.ctx);
    }

    fn released(&self, task: Task) {
        self.record.released(task, &self.ctx);
    }

    fn hears(&self, machine: MachineId, heard: &Heard, view: &View) {
        let seen = view.machines().get(&machine);
        let trusts = self.planted == Some(Break::HealthTrustsAddress);
        let is_silent = seen.map(|seen| seen.health() == Health::Silent && !trusts);
        if let Some(is_silent) = is_silent {
            self.record
                .hears(self.ctx.my_ip(), machine, heard, is_silent);
        }
        let report = match heard {
            Heard::Report(report) => Some(report),
            _ => None,
        };
        let now = self.record.world();
        let load = report.map(|report| &report.load);
        let asked = (self.record).with_heard(|all| all.hears(self.life, machine, now, load));
        if let Some(report) = report {
            load::judge(&self.ctx, &self.record, report, asked, self.planted);
        }
    }

    fn network<N: Network>(&self, task: Task, network: N) -> Seen<Counted<N>> {
        let store = lock(&self.stores).get(&task).copied();
        let votes = matches!(task.role, Role::Node(_) | Role::Matchmaker(_));
        let is_lost = votes && store != Some(true);
        let numbers = Arc::clone(&self.numbers);
        let network = Counted::new(network, task.role, !is_lost, numbers);
        let inherits = self.record.inherits(task, &self.ctx);
        if inherits && self.planted == Some(Break::WaitsForSeat) {
            self.record.count("planted break");
            return Seen::Mute(network, None);
        }
        if inherits {
            self.record.count(INHERITS);
        }
        let run = self.record.runs(task, &self.ctx);
        if self.planted == Some(Break::KeepsMovedTasks) && diskless(task.role) {
            self.record.count("planted break");
            let kept = self.record.runs(task, &self.ctx);
            self.kept.lock().expect("no panic").push(kept);
        }
        if self.mute && diskless(task.role) {
            // The run ends here, as the one of a task that returns.
            self.record.count("planted break");
            return Seen::Mute(network, None);
        }
        let silent = match self.planted {
            Some(Break::TwoProxyLeaders) => Some(Role::ProxyLeader(0)),
            Some(Break::TwoReplicas) => Some(Role::Replica(0)),
            _ => None,
        };
        if silent == Some(task.role) {
            self.record.count("planted break");
            return Seen::Mute(network, Some(run));
        }
        if is_lost {
            if store.is_none() {
                // The task of a machine that was at this address before.
                self.record
                    .lose_with_disk(task, self.ctx.my_ip(), &self.ctx);
            }
            let is_created = self.record.created(task.journal).is_some();
            self.record.count(match (task.role, is_created) {
                (Role::Matchmaker(_), _) => "lost matchmaker answers",
                (_, true) => "lost node of a created journal answers",
                (_, false) => "lost node answers",
            });
            return Seen::Lost(network, run);
        }
        let recorder = self.record.recorder(task, &self.ctx);
        let retired = recorder.clone();
        let retiring = Arc::new(move || retired.retired());
        let network = RecordedNetwork::new(network, recorder, retiring);
        let inner = if matches!(task.role, Role::Node(_) | Role::Replica(_)) {
            let judges = lock(&self.judges).get(&task).cloned();
            let (whole, held) = judges.expect("a machine opens a store before its network");
            let network = network.holding(held);
            match whole {
                Some(whole) => network.judging(whole),
                None => network,
            }
        } else if matches!(task.role, Role::Controller(_)) {
            network.of_controller()
        } else {
            network
        };
        Seen::Runs(Box::new(Running {
            inner,
            task,
            ctx: self.ctx.clone(),
            record: self.record.clone(),
            planted: self.planted.filter(|one| match task.role {
                Role::Controller(_) => true,
                Role::Node(_) => *one == Break::DeletesRetiredStores,
                _ => false,
            }),
            forgets: self.planted == Some(Break::ForgetsARecord)
                && self.record.created(task.journal).is_some(),
            forgets_the_claim: self.planted == Some(Break::ForgetsTheClaim)
                && !matches!(task.role, Role::Unbatcher(_))
                && self.record.created(task.journal).is_some(),
            deletes: self.planted == Some(Break::DeletesFormerStores)
                && matches!(task.role, Role::Replica(_)),
            calls: self.record.calls(task.journal),
            _run: run,
        }))
    }
}

/// The time between two looks of a planted break.
const MOMENT: Duration = Duration::from_millis(20);

/// The network of a task that runs. It loses some garbage collections
/// ([`Record::loses_gc`]), as a network can: the leader sends them again.
pub struct Running<N> {
    inner: RecordedNetwork<N>,
    task: Task,
    ctx: SimContext,
    record: Record,
    /// What the task does wrong, when it is a controller, or a node under
    /// [`Break::DeletesRetiredStores`].
    planted: Option<Break>,
    /// The task is one of a created journal under [`Break::ForgetsARecord`].
    forgets: bool,
    /// The same under [`Break::ForgetsTheClaim`]. The unbatcher passes on what a node
    /// said.
    forgets_the_claim: bool,
    /// The task is a replica under [`Break::DeletesFormerStores`].
    deletes: bool,
    calls: Calls,
    _run: Run,
}

/// Whether `packet` asks a node to retire.
fn asks_to_retire(packet: &Packet) -> bool {
    matches!(
        packet,
        Packet::Call {
            call: ClientCall::Retire,
            ..
        }
    )
}

/// Whether `packet` releases a matchmaker that left.
fn releases(packet: &Packet) -> bool {
    matches!(
        packet,
        Packet::Call {
            call: ClientCall::Release { .. },
            ..
        }
    )
}

impl<N: Network> Running<N> {
    async fn send(&self, to: &Address, mut packet: Packet) -> io::Result<()> {
        if self.forgets && self.record.is_quiet() && forgets(&mut packet) {
            self.record.count("planted break");
        }
        if self.forgets_the_claim {
            for _ in 0..forgets_the_claim(&mut packet, self.ctx.random()) {
                self.record.count("planted break");
            }
        }
        self.calls.says(&packet, now_ms(&self.ctx));
        let stays = self.planted == Some(Break::MatchmakersStay);
        if stays && self.record.holds_one() && matches!(packet, Packet::ToMatchmaker { .. }) {
            self.record.count("planted break");
            return Ok(());
        }
        if self.planted == Some(Break::NeverLetsGo) && asks_to_retire(&packet)
            || self.planted == Some(Break::NeverReleases) && releases(&packet)
        {
            self.record.count("planted break");
            return Ok(());
        }
        if self.planted == Some(Break::RetiresNodes)
            && let Packet::AskFeedback { reply_to, ask } = &packet
        {
            self.record.count("planted break");
            let call = Packet::Call {
                reply_to: reply_to.clone(),
                id: *ask,
                call: ClientCall::Retire,
            };
            self.inner.send(to, call).await?;
        }
        if let Packet::ToMatchmaker {
            request: ToMatchmaker::Gc(gc),
            ..
        } = &packet
            && self
                .record
                .loses_gc(self.task.journal, gc.watermark, &self.ctx)
        {
            return Ok(());
        }
        if let Packet::ReplicaHolds { holds, .. } = packet {
            let me = self.ctx.my_ip();
            self.record.says_it_holds(self.task, me, holds);
        }
        self.inner.send(to, packet).await
    }

    /// What a new replica says to the former one that it replaced, when it holds the
    /// whole log. Under [`Break::DeletesFormerStores`] the former one hears it at once.
    async fn holds_all(&self) -> Packet {
        while self.record.has_place(self.task, self.ctx.my_ip()) {
            if self.ctx.time().sleep(MOMENT).await.is_err() {
                return std::future::pending().await;
            }
        }
        let _ = self.ctx.time().sleep(MOMENT).await;
        self.record.count("planted break");
        let now = self.record.reigns().booked(self.task.journal);
        let now = now.expect("a journal that moved");
        Packet::ReplicaHolds {
            generation: now.generation(self.task.role),
            holds: Slot(u64::MAX),
        }
    }

    async fn receive(&self) -> io::Result<Packet> {
        if self.deletes {
            return moonpool_sim::select! {
                packet = self.inner.receive() => packet,
                packet = self.holds_all() => Ok(packet),
            };
        }
        let packet = self.inner.receive().await?;
        self.calls.hears(&packet, now_ms(&self.ctx));
        if let Packet::ReplicaHolds { holds, .. } = packet {
            let me = self.ctx.my_ip();
            self.record.hears_it_holds(self.task, me, holds);
        }
        // From the first check on, the matchmakers refuse the node for ever.
        // So a node hears it only once another one has its seat.
        let is_node = matches!(self.task.role, Role::Node(_));
        if is_node && asks_to_retire(&packet) && self.planted == Some(Break::DeletesRetiredStores) {
            self.record.count("planted break");
            self.record.leaves_store(self.task, &self.ctx);
        }
        if is_node && asks_to_retire(&packet) && self.record.reigns().has_seat(self.task) {
            self.record.red(format!(
                "spares: {} was asked to retire, and no other node has its seat",
                self.task.name()
            ));
        }
        Ok(packet)
    }
}

/// The network of a task.
pub enum Seen<N> {
    /// The task runs from its store.
    Runs(Box<Running<N>>),
    /// The task only answers that its store is lost.
    Lost(N, Run),
    /// The task sends and hears nothing, as if it did not run. With no [`Run`],
    /// the record counts it as stopped ([`Break::NoDiskless`], [`Break::WaitsForSeat`]). With
    /// one, as in [`Break::TwoProxyLeaders`], it runs for the record.
    Mute(N, Option<Run>),
}

impl<N: Network> Network for Seen<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        match self {
            Self::Runs(network) => network.send(to, packet).await,
            Self::Lost(network, _) => network.send(to, packet).await,
            Self::Mute(..) => Ok(()),
        }
    }

    async fn receive(&self) -> io::Result<Packet> {
        match self {
            Self::Runs(network) => network.receive().await,
            Self::Lost(network, _) => network.receive().await,
            Self::Mute(..) => std::future::pending().await,
        }
    }

    fn host(&self, address: &Address) -> String {
        match self {
            Self::Runs(network) => network.inner.host(address),
            Self::Lost(network, _) | Self::Mute(network, _) => network.host(address),
        }
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        match self {
            Self::Runs(network) => network.inner.moving(address),
            Self::Lost(network, _) | Self::Mute(network, _) => network.moving(address),
        }
    }

    fn is_dead(&self, address: &Address) -> bool {
        match self {
            Self::Runs(network) => network.inner.is_dead(address),
            Self::Lost(network, _) | Self::Mute(network, _) => network.is_dead(address),
        }
    }
}

/// A store whose refusal on damage loses its task.
pub struct Losing<S: Storage> {
    inner: S,
    /// Whether an image says that there is no store.
    blank: fn(&S::Image) -> bool,
    /// Whether an image is the one of a store that holds nothing yet.
    empty: fn(&S::Image) -> bool,
    task: Task,
    ctx: SimContext,
    record: Record,
    stores: Stores,
    numbers: Arc<Numbers>,
}

impl<S: Storage> Losing<S> {
    /// The disk holds no store of the task.
    fn gone(&self) {
        self.record.finds_no_store(self.task, &self.ctx);
        lock(&self.stores).insert(self.task, false);
    }

    fn judge<T>(&self, result: io::Result<T>) -> io::Result<T> {
        if result.as_ref().is_err_and(storage::is_damage) {
            self.record.count(match self.task.role {
                Role::Node(_) => "node store refused on damage",
                Role::Replica(_) => "replica store refused on damage",
                _ => "matchmaker store refused on damage",
            });
            self.record.lose(self.task, self.ctx.my_ip(), &self.ctx);
            lock(&self.stores).insert(self.task, false);
        }
        if result.as_ref().is_err_and(storage::is_gone) {
            self.gone();
        }
        result
    }
}

impl<S: Storage> Storage for Losing<S> {
    type Image = S::Image;
    type Write = S::Write;

    async fn load(&mut self) -> io::Result<S::Image> {
        let loaded = self.inner.load().await;
        let image = self.judge(loaded)?;
        if (self.blank)(&image) {
            self.gone();
        } else {
            let empty = (self.empty)(&image);
            self.record.runs_from_store(self.task, empty, &self.ctx);
        }
        Ok(image)
    }

    async fn persist(&mut self, writes: &[S::Write]) -> io::Result<()> {
        let persisted = self.inner.persist(writes).await;
        self.numbers.wrote(self.task.role, persisted.is_ok());
        self.judge(persisted)
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<Scrub> {
        let scrubbed = self.inner.scrub(spare).await;
        self.judge(scrubbed)
    }
}

impl<S: LearnedStorage> LearnedStorage for Losing<S> {
    fn progress(&self) -> DiskProgress {
        self.inner.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.inner.keep_recent(bytes);
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        let records = self.inner.recall(slots, max_bytes).await;
        self.judge(records)
    }
}

/// The store of a replica: it tells the record each durable report, and what the
/// store holds.
pub struct Reports<S> {
    inner: S,
    held: HeldSlots,
    task: Task,
    ctx: SimContext,
    record: Record,
}

impl<S> Reports<S> {
    /// Tells the record what the store holds, for the judge of the quiet tail
    /// ([`Record::learned`]).
    fn holds(&self) {
        let ip = self.ctx.my_ip();
        self.record.learns(self.task, ip, self.held.end());
    }
}

impl<S> Storage for Reports<S>
where
    S: LearnedStorage<Image = Option<NodeImage>>,
{
    type Image = S::Image;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<S::Image> {
        let image = self.inner.load().await?;
        if let Some(image) = &image {
            self.held.opened(image);
            self.holds();
        }
        Ok(image)
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        self.inner.persist(writes).await?;
        self.held.persisted(writes);
        self.holds();
        for write in writes {
            if let WriteOp::Report(watermark) = write {
                self.record.reports(self.task, *watermark, self.ctx.my_ip());
            }
        }
        Ok(())
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<Scrub> {
        self.inner.scrub(spare).await
    }
}

impl<S> LearnedStorage for Reports<S>
where
    S: LearnedStorage<Image = Option<NodeImage>>,
{
    fn progress(&self) -> DiskProgress {
        self.inner.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.inner.keep_recent(bytes);
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        self.inner.recall(slots, max_bytes).await
    }
}

/// The store of a matchmaker, judged: it reads back what it wrote.
pub struct Formats<S> {
    inner: S,
    task: Task,
    record: Record,
}

impl<S> Storage for Formats<S>
where
    S: Storage<Write = MatchmakerWriteOp>,
    S::Image: RegistryStorage,
{
    type Image = S::Image;
    type Write = MatchmakerWriteOp;

    async fn load(&mut self) -> io::Result<S::Image> {
        let image = self.inner.load().await?;
        let registrations = image.registrations().into_iter().collect();
        let found = MemRegistry::new(image.initial_state(), registrations);
        self.record.read(self.task, found);
        Ok(image)
    }

    async fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> io::Result<()> {
        self.record.writes(self.task, writes);
        self.inner.persist(writes).await?;
        self.record.wrote(self.task);
        Ok(())
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<Scrub> {
        self.inner.scrub(spare).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use moonpool_sim::{Providers as _, SystemProvider as _};
    use paros_consensus::journal::Seq;
    use paros_control::cell::{Load, Report};

    use super::*;
    use crate::numbers::Keeps;
    use crate::program::tests::in_a_run;
    use crate::{reigns, seats};

    const MACHINE: MachineId = MachineId(1);

    /// The machine of `ctx` runs after the faults, and read its counters three times. Gives
    /// also its report with what it knew after the first time: no share.
    async fn reads_three_times(ctx: &SimContext) -> (Watched, Heard) {
        let record = Record::of(ctx);
        record.has_world(ctx);
        record.quiet(ctx);
        let numbers = Arc::new(Numbers::new(ctx, Keeps::Nothing, None));
        let watched = Watched::new(ctx, &record, Level::Calm, None, numbers);
        let found = Found::New {
            damaged: false,
            stores: 0,
        };
        watched.opened(MACHINE, found);
        let mut load = None;
        for _ in 0..3 {
            passes(ctx, 1_000).await;
            let now = ctx.providers().system().sample("").expect("a reading");
            load.get_or_insert(Load {
                disk_active: now.disk.map(|disk| disk.in_flight),
                ..Load::default()
            });
        }
        passes(ctx, 500).await;
        let report = Report {
            machine: MACHINE,
            position: None,
            runs: Duration::ZERO,
            tasks: BTreeMap::new(),
            decided: BTreeMap::new(),
            holds: BTreeMap::new(),
            load: load.expect("three readings"),
        };
        (watched, Heard::Report(Box::new(report)))
    }

    async fn passes(ctx: &SimContext, ms: u64) {
        let slept = ctx.time().sleep(Duration::from_millis(ms)).await;
        slept.expect("the run goes on");
    }

    #[test]
    fn a_report_is_judged_from_the_end_of_the_ask_before_it() {
        in_a_run(|ctx| {
            Box::pin(async move {
                let (watched, old) = reads_three_times(&ctx).await;
                let view = View::new(&seats::tests::cell(5));
                // No ask came before, so this one can be as old as the machine.
                watched.hears(MACHINE, &old, &view);
                assert_eq!(watched.record.reds(), Vec::<String>::new());
                // The ask before it ended after the last reading.
                passes(&ctx, 100).await;
                watched.hears(MACHINE, &old, &view);
                let reds = watched.record.reds();
                assert!(reds.len() == 1, "{reds:?}");
                assert!(reds[0].contains("its readings do not"), "{reds:?}");
                Ok(())
            })
        });
    }

    #[test]
    fn a_report_is_judged_from_the_start_of_the_reign() {
        in_a_run(|ctx| {
            Box::pin(async move {
                let (watched, old) = reads_three_times(&ctx).await;
                let (reigns, records) = (watched.record.reigns(), reigns::tests::election());
                reigns.joins(watched.life, records[0].as_bytes(), Duration::ZERO);
                assert_eq!(reigns.election(Seq(0), &records[..1]), Ok(()));
                watched.step(Step::Wait);
                passes(&ctx, 100).await;
                let view = View::new(&seats::tests::cell(5));
                watched.hears(MACHINE, &old, &view);
                let reds = watched.record.reds();
                assert!(reds.len() == 1, "{reds:?}");
                assert!(reds[0].contains("its readings do not"), "{reds:?}");
                Ok(())
            })
        });
    }
}
