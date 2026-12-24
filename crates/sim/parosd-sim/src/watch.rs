//! The [`Watch`] of a machine under test: it records what the tasks write,
//! send and lose, and changes nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use election_sim::event::Life;
use journal_sim::level::Level;
use journal_sim::under_test::agreement::Agreement;
use journal_sim::under_test::lossy::LostBase;
use journal_sim::under_test::recorded::{
    RecordedMatchmakerStorage, RecordedNetwork, RecordedStorage,
};
use journal_sim::under_test::whole::WholeReports;
use moonpool_sim::SimContext;
use paros_consensus::journal::{JournalId, WriterMode};
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry, RegistryStorage, ToMatchmaker};
use paros_consensus::{Slot, WriteOp};
use paros_control::cell::{Description, MachineId, Step, Task, View};
use paros_journal::config::{Address, Role};
use paros_journal::ports::{Network, ReplicaImage, Scrub, Storage};
use paros_journal::wire::Packet;
use paros_journal_moonpool::storage::{self, NodeImage};
use paros_replicated_state_machine::journal::Journal;
use parosd::{Found, Watch};

use crate::GROUP;
use crate::line::Line;
use crate::planted::Break;
use crate::record::{LATE_REGISTER, Record, Run};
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
    level: Level,
    planted: Option<Break>,
    /// The judge of the reports of a whole store of each node, which its
    /// store and its network share.
    whole: Mutex<BTreeMap<Task, WholeReports>>,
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
    pub fn new(ctx: &SimContext, record: &Record, level: Level, planted: Option<Break>) -> Self {
        record.starts(ctx);
        let machines = ctx.topology().ips_in_group(GROUP);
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
            whole: Mutex::default(),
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
        }
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        self.record.stops(self.ctx.my_ip());
        if self.record.reigns().stopped(self.life) {
            self.record.count("controller stopped before its answer");
        }
    }
}

impl Watch for Watched {
    type Node<S>
        = Losing<RecordedStorage<S>>
    where
        S: Storage<Image = Option<NodeImage>, Write = WriteOp>;

    type Replica<S>
        = Losing<Reports<S>>
    where
        S: Storage<Image = Option<NodeImage>, Write = WriteOp>;

    type Matchmaker<S>
        = Losing<Formats<RecordedMatchmakerStorage<S>>>
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    type Network<N: Network> = Seen<N>;

    type Journal<J: Journal> = Line<J>;

    fn opened(&self, machine: MachineId, found: Found) {
        let what = format_args!("is {:x}, found {found:?}", machine.0);
        self.record.note(&self.ctx, what);
        self.record.finds(&self.ctx, machine, found);
        if matches!(found, Found::New { .. }) {
            // The machine is a new one at this address, so every task of the
            // machine before it is lost.
            self.record.lose_all(&self.ctx);
        }
    }

    fn node<S>(&self, task: Task, store: S) -> Self::Node<S>
    where
        S: Storage<Image = Option<NodeImage>, Write = WriteOp>,
    {
        let recorder = self.record.recorder(task, &self.ctx);
        let agreement = Agreement::node(&self.ctx, &recorder);
        let whole = WholeReports::new(&self.ctx, &recorder);
        lock(&self.whole).insert(task, whole.clone());
        let store = RecordedStorage {
            inner: store,
            whole,
            recorder,
            agreement,
            sealed_damaged: false,
            base: LostBase::default(),
        };
        self.losing(task, store, Option::is_none, |_| false)
    }

    fn replica<S>(&self, task: Task, store: S) -> Self::Replica<S>
    where
        S: Storage<Image = Option<NodeImage>, Write = WriteOp>,
    {
        let store = Reports {
            inner: store,
            held: Held::default(),
            task,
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

    fn journal<J: Journal>(&self, journal: &Description, handle: J) -> Line<J> {
        Line {
            inner: handle,
            ctx: self.ctx.clone(),
            record: self.record.clone(),
            ledger: self.record.ledger(journal.booking().journal),
            life: self.life,
            is_control: journal.config().writer_mode == WriterMode::Single,
            has_reboots: self.level >= Level::Reboot,
            planted: self.planted,
        }
    }

    fn step(&self, step: Step) {
        if step == Step::Resign {
            self.record.count("controller gave its turn up");
        }
        if self.record.reigns().goes_on(self.life, step) {
            self.record.count("reign goes on in the same term");
        }
        if let Err(why) = self.record.reigns().step(self.life, step) {
            self.record.red(why);
        }
    }

    fn late(&self, _: MachineId) {
        self.record.count(LATE_REGISTER);
        if !self.record.is_quiet() {
            self.record.count("late register refused while faults ran");
        }
    }

    fn round(&self, view: &View) {
        let trusts = self.planted == Some(Break::HealthTrustsAddress);
        self.record.round(self.ctx.my_ip(), view, trusts);
    }

    fn network<N: Network>(&self, task: Task, network: N) -> Seen<N> {
        let run = self.record.runs(task, &self.ctx);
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
        let store = lock(&self.stores).get(&task).copied();
        if matches!(task.role, Role::Node(_)) && store != Some(true) {
            if store.is_none() {
                // The task of a machine that was at this address before.
                self.record.lose_with_disk(task, &self.ctx);
            }
            self.record
                .count(if self.record.created(task.journal).is_some() {
                    "lost node of a created journal answers"
                } else {
                    "lost node answers"
                });
            return Seen::Lost(network, run);
        }
        let recorder = self.record.recorder(task, &self.ctx);
        let retired = recorder.clone();
        let retiring = Arc::new(move || retired.retired());
        let network = RecordedNetwork::new(network, recorder, retiring);
        let inner = if matches!(task.role, Role::Node(_)) {
            let whole = lock(&self.whole).get(&task).cloned();
            network.judging(whole.expect("a machine opens the store of a node before its network"))
        } else {
            network
        };
        Seen::Runs(Box::new(Running {
            inner,
            journal: task.journal,
            ctx: self.ctx.clone(),
            record: self.record.clone(),
            stays: self.planted == Some(Break::MatchmakersStay)
                && matches!(task.role, Role::Controller(_)),
            _run: run,
        }))
    }
}

/// The network of a task that runs. It loses some garbage collections
/// ([`Record::loses_gc`]), as a network can: the leader sends them again.
pub struct Running<N> {
    inner: RecordedNetwork<N>,
    journal: JournalId,
    ctx: SimContext,
    record: Record,
    /// The task is a controller under [`Break::MatchmakersStay`].
    stays: bool,
    _run: Run,
}

impl<N: Network> Running<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        if self.stays && self.record.holds_one() && matches!(packet, Packet::ToMatchmaker { .. }) {
            self.record.count("planted break");
            return Ok(());
        }
        if let Packet::ToMatchmaker {
            request: ToMatchmaker::Gc(gc),
            ..
        } = &packet
            && self.record.loses_gc(self.journal, gc.watermark, &self.ctx)
        {
            return Ok(());
        }
        self.inner.send(to, packet).await
    }
}

/// The network of a task.
pub enum Seen<N> {
    /// The task runs from its store.
    Runs(Box<Running<N>>),
    /// The task only answers that its store is lost.
    Lost(N, Run),
    /// The task sends and hears nothing, as if it did not run. With no [`Run`],
    /// the record counts it as stopped ([`Break::NoDiskless`], [`Break::TwoProxyLeaders`]).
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
            Self::Runs(network) => network.inner.receive().await,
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
}

impl<S: Storage> Losing<S> {
    /// The disk holds no store of the task.
    fn gone(&self) {
        self.record.finds_no_store(self.task);
        lock(&self.stores).insert(self.task, false);
    }

    fn judge<T>(&self, result: io::Result<T>) -> io::Result<T> {
        if result.as_ref().is_err_and(storage::is_damage) {
            self.record.count(match self.task.role {
                Role::Node(_) => "node store refused on damage",
                Role::Replica(_) => "replica store refused on damage",
                _ => "matchmaker store refused on damage",
            });
            self.record.lose(self.task, &self.ctx);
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
        self.judge(persisted)
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<Scrub> {
        let scrubbed = self.inner.scrub(spare).await;
        self.judge(scrubbed)
    }
}

/// The learned slots that the store of a replica durably holds.
#[derive(Debug, Default)]
struct Held {
    /// The first slot that it does not hold.
    next: Slot,
    /// The slots that it holds above it.
    above: BTreeSet<Slot>,
}

impl Held {
    fn read(image: &impl paros_consensus::Storage) -> Self {
        let first = image.learned_first();
        let last = image.learned_last().map_or(first.0, |last| last.0 + 1);
        let slots = (first.0..last).map(Slot);
        let mut held = Self {
            next: first,
            above: slots
                .filter(|slot| image.learned(*slot).is_some())
                .collect(),
        };
        held.advance();
        held
    }

    fn apply(&mut self, write: &WriteOp) {
        match write {
            WriteOp::Learned { slot, .. } if *slot >= self.next => {
                self.above.insert(*slot);
            }
            WriteOp::TrimmedTo { point, .. } => self.next = self.next.max(*point),
            _ => {}
        }
        self.advance();
    }

    fn advance(&mut self) {
        while let Some(slot) = self.above.first().copied()
            && slot <= self.next
        {
            self.above.remove(&slot);
            self.next = self.next.max(Slot(slot.0 + 1));
        }
    }
}

/// The store of a replica: it tells the record each durable report, and what
/// the store holds.
pub struct Reports<S> {
    inner: S,
    held: Held,
    task: Task,
    record: Record,
}

impl<S> Storage for Reports<S>
where
    S: Storage<Image = Option<NodeImage>, Write = WriteOp>,
{
    type Image = S::Image;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<S::Image> {
        let image = self.inner.load().await?;
        self.held = image.as_ref().map_or_default(Held::read);
        Ok(image)
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        self.inner.persist(writes).await?;
        for write in writes {
            self.held.apply(write);
            if let WriteOp::Report(watermark) = write {
                self.record.reports(self.task, *watermark, self.held.next);
            }
        }
        Ok(())
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<Scrub> {
        self.inner.scrub(spare).await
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
    use paros_consensus::Ballot;
    use paros_consensus::journal::Command;
    use paros_consensus::journal::state::JournalState;

    use super::*;

    fn learned(slot: u64) -> WriteOp {
        WriteOp::Learned {
            slot: Slot(slot),
            ballot: Ballot::default(),
            command: Command::Noop,
        }
    }

    #[test]
    fn a_store_holds_its_slots_up_to_the_first_hole() {
        let mut held = Held::default();
        held.apply(&learned(1));
        assert_eq!(held.next, Slot(0));
        held.apply(&learned(0));
        assert_eq!(held.next, Slot(2));
        held.apply(&learned(5));
        held.apply(&WriteOp::TrimmedTo {
            point: Slot(5),
            state: JournalState::default(),
        });
        assert_eq!(held.next, Slot(6));
    }
}
