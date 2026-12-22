//! The [`Watch`] of a machine under test: it records what the tasks write,
//! send and lose, and changes nothing.

use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use journal_sim::under_test::agreement::Agreement;
use journal_sim::under_test::recorded::{
    RecordedMatchmakerStorage, RecordedNetwork, RecordedStorage,
};
use moonpool_sim::SimContext;
use paros_consensus::WriteOp;
use paros_consensus::matchmaker::{MatchmakerHardState, MatchmakerWriteOp, RegistryStorage};
use paros_control::cell::Task;
use paros_journal::config::{Address, Role};
use paros_journal::ports::{Network, Storage};
use paros_journal::wire::Packet;
use paros_journal_moonpool::storage;
use parosd::Watch;

use crate::record::Record;

/// What the harness sees of one start of a machine.
pub struct Watched {
    ctx: SimContext,
    record: Record,
    /// The tasks that this start runs from a store.
    stored: Mutex<BTreeSet<Task>>,
}

impl Watched {
    /// The machine of `ctx` starts.
    #[must_use]
    pub fn new(ctx: &SimContext, record: &Record) -> Self {
        record.starts(ctx);
        Self {
            ctx: ctx.clone(),
            record: record.clone(),
            stored: Mutex::default(),
        }
    }

    fn runs_from_store(&self, task: Task) {
        self.record.runs_from_store(task, &self.ctx);
        self.stored().insert(task);
    }

    fn stored(&self) -> std::sync::MutexGuard<'_, BTreeSet<Task>> {
        self.stored.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        self.record.stops(self.ctx.my_ip());
    }
}

impl Watch for Watched {
    type Node<S, I>
        = Losing<RecordedStorage<S>>
    where
        S: Storage<Image = Option<I>, Write = WriteOp>,
        I: paros_consensus::Storage;

    type Matchmaker<S>
        = Losing<Formats<RecordedMatchmakerStorage<S>>>
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage;

    type Network<N: Network> = Seen<N>;

    fn node<S, I>(&self, task: Task, store: S) -> Self::Node<S, I>
    where
        S: Storage<Image = Option<I>, Write = WriteOp>,
        I: paros_consensus::Storage,
    {
        self.runs_from_store(task);
        let recorder = self.record.recorder(task, &self.ctx);
        let agreement = Agreement::node(&self.ctx, &recorder, task.journal);
        Losing {
            inner: RecordedStorage {
                inner: store,
                recorder,
                agreement,
            },
            task,
            ctx: self.ctx.clone(),
            record: self.record.clone(),
        }
    }

    fn matchmaker<S>(&self, task: Task, store: S) -> Self::Matchmaker<S>
    where
        S: Storage<Write = MatchmakerWriteOp>,
        S::Image: RegistryStorage,
    {
        self.runs_from_store(task);
        let recorder = self.record.recorder(task, &self.ctx);
        let agreement = Agreement::matchmaker(&self.ctx, &recorder, task.journal);
        Losing {
            inner: Formats {
                inner: RecordedMatchmakerStorage::new(store, &recorder, agreement),
                task,
                record: self.record.clone(),
            },
            task,
            ctx: self.ctx.clone(),
            record: self.record.clone(),
        }
    }

    fn network<N: Network>(&self, task: Task, network: N) -> Seen<N> {
        self.record.runs(task, &self.ctx);
        let answers_lost = matches!(task.role, Role::Node(_)) && !self.stored().contains(&task);
        if answers_lost {
            // The machine is a new one at this address, so every task of
            // the machine before it is lost.
            self.record.lose_all(&self.ctx);
            self.record.lose(task, &self.ctx);
            self.record.count("lost node answers");
            return Seen::Lost(network);
        }
        let recorder = self.record.recorder(task, &self.ctx);
        let retired = recorder.clone();
        let retiring = Arc::new(move || retired.retired());
        Seen::Runs(Box::new(RecordedNetwork::new(network, recorder, retiring)))
    }
}

/// The network of a task.
pub enum Seen<N> {
    /// The task runs from its store.
    Runs(Box<RecordedNetwork<N>>),
    /// The task only answers that its store is lost.
    Lost(N),
}

impl<N: Network> Network for Seen<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        match self {
            Self::Runs(network) => network.send(to, packet).await,
            Self::Lost(network) => network.send(to, packet).await,
        }
    }

    async fn receive(&self) -> io::Result<Packet> {
        match self {
            Self::Runs(network) => network.receive().await,
            Self::Lost(network) => network.receive().await,
        }
    }

    fn host(&self, address: &Address) -> String {
        match self {
            Self::Runs(network) => network.host(address),
            Self::Lost(network) => network.host(address),
        }
    }
}

/// A store whose refusal on damage loses its task.
pub struct Losing<S> {
    inner: S,
    task: Task,
    ctx: SimContext,
    record: Record,
}

impl<S> Losing<S> {
    fn judge<T>(&self, result: io::Result<T>) -> io::Result<T> {
        if result.as_ref().is_err_and(storage::is_damage) {
            self.record.count("store refused on damage");
            self.record.lose(self.task, &self.ctx);
        }
        result
    }
}

impl<S: Storage> Storage for Losing<S> {
    type Image = S::Image;
    type Write = S::Write;

    async fn load(&mut self) -> io::Result<S::Image> {
        let loaded = self.inner.load().await;
        self.judge(loaded)
    }

    async fn persist(&mut self, writes: &[S::Write]) -> io::Result<()> {
        let persisted = self.inner.persist(writes).await;
        self.judge(persisted)
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<bool> {
        let scrubbed = self.inner.scrub(spare).await;
        self.judge(scrubbed)
    }
}

/// The store of a matchmaker, judged: once it was written, it is never new
/// again.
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
        let new = image.initial_state() == MatchmakerHardState::formatted()
            && image.registrations().is_empty();
        self.record.read(self.task, new);
        Ok(image)
    }

    async fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> io::Result<()> {
        self.inner.persist(writes).await?;
        if !writes.is_empty() {
            self.record.wrote(self.task);
        }
        Ok(())
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<bool> {
        self.inner.scrub(spare).await
    }
}
