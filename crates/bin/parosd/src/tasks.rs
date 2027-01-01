//! The tasks of a machine: each one runs beside the others, until the machine
//! stops it or the process ends.

use std::pin::pin;

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender};
use futures::future::{AbortRegistration, Abortable, Aborted};
use futures::stream::{FuturesUnordered, StreamExt};
use moonpool_core::{LocalStorageProvider, LocalTimeProvider};
use moonpool_rpc::RpcProviders;
use paros_control::cell::{Description, MachineId, Task};
use paros_journal::config::{JournalConfig as ConfigOfJournal, Role};
use paros_journal::measured::{MeasuredNetwork, MeasuredStorage};
use paros_journal::ports::{Network, Storage};
use paros_journal::shard;
use paros_journal::task::{
    Observer, Policy, TaskError, run_batcher, run_controller, run_lost, run_matchmaker, run_node,
    run_proxy_leader, run_replica, run_unbatcher,
};
use paros_journal_moonpool::storage::{self, JournalConfig, StoreKind, journal_id};
use paros_journal_moonpool::{
    JournalRpc, MatchmakerStore, MoonpoolClock, MoonpoolRandom, NodeStore, SharedDisk,
};

use crate::copied::Copied;
use crate::copies;
use crate::decisions::Decisions;
use crate::disk::{format_replica, store_dir};
use crate::events::Ended;
use crate::helpers::Helpers;
use crate::machine::MachineError;
use crate::metrics::{self, Exact, SLOW_WRITE, TASKS};
use crate::watch::Watch;

/// A task to run, from its store.
pub(crate) struct Job {
    pub(crate) task: Task,
    pub(crate) journal: Description,
    /// The store of the node is lost with an earlier life of the machine.
    pub(crate) lost: bool,
    /// The machine that runs it.
    pub(crate) on: MachineId,
    /// Ends the task: the machine does it only to a task that keeps nothing on
    /// disk, and to a node that the cell withdrew.
    pub(crate) stop: AbortRegistration,
}

/// What every task of the machine needs.
pub(crate) struct Runner<'a, P: RpcProviders, S, W> {
    pub(crate) providers: P,
    pub(crate) journals: JournalRpc<P>,
    pub(crate) storage: S,
    pub(crate) dir: String,
    /// The socket of the machine, as the simulation names its host.
    pub(crate) here: String,
    pub(crate) store: JournalConfig,
    /// The disk that the stores of the nodes and the replicas share.
    pub(crate) disk: SharedDisk,
    pub(crate) policy: Policy,
    pub(crate) watch: &'a W,
    /// Gets what each controller of a journal decides.
    pub(crate) decisions: &'a Decisions,
    /// Gets how much of the log each replica holds.
    pub(crate) copied: &'a Copied,
    /// Where the tasks with an index of each journal are.
    pub(crate) helpers: &'a Helpers,
    /// Gets each task that ended, and why.
    pub(crate) ended: UnboundedSender<(Task, Ended)>,
}

impl<P: RpcProviders, S: LocalStorageProvider, W: Watch> Runner<'_, P, S, W> {
    /// Runs each job of `jobs`, until one fails.
    pub(crate) async fn run(&self, mut jobs: UnboundedReceiver<Job>) -> MachineError {
        let mut running = FuturesUnordered::new();
        loop {
            futures::select_biased! {
                job = jobs.next() => match job {
                    Some(job) => {
                        let (which, (task, stop)) = (job.task, self.one(job));
                        let task = Abortable::new(task, stop);
                        running.push(async move { (which, task.await) });
                    }
                    None => return MachineError::Broken("the machine stopped".to_owned()),
                },
                (task, ended) = running.select_next_some() => match ended {
                    Ok(Err(error)) => return error,
                    // The machine deletes the store once nothing uses it any more.
                    Err(Aborted) if matches!(task.role, Role::Node(_) | Role::Matchmaker(_)) => {
                        self.tell(task, Ended::Withdrawn);
                    }
                    Ok(Ok(())) | Err(Aborted) => {}
                },
            }
        }
    }

    /// Runs one task. It returns when the task has nothing more to do: a
    /// node or a matchmaker that retired, or a replica that has another machine now. A replica whose store is lost runs again.
    fn one(
        &self,
        job: Job,
    ) -> (
        impl Future<Output = Result<(), MachineError>>,
        AbortRegistration,
    ) {
        (self.task(job.task, job.journal, job.lost, job.on), job.stop)
    }

    async fn task(
        &self,
        task: Task,
        journal: Description,
        lost: bool,
        on: MachineId,
    ) -> Result<(), MachineError> {
        let config = match task.role {
            Role::Replica(index) => self.helpers.config_of_replica(&journal, index, on),
            role => self.helpers.config_of(&journal, role),
        };
        let config = config.expect("a task of its journal");
        let me = config.address(task.role).expect("a task of its journal");
        // The next network of a task takes the place of the one before.
        let network = || {
            let network = self.journals.network(&journal.config(), me)?;
            Ok::<_, std::io::Error>(self.watch.network(task, self.counts(task, network)))
        };
        metrics::can_end(self.watch.metrics(), task.role.name());
        let runs = || TASKS.hold(self.watch.metrics(), [task.role.name()], 1);
        let clock = MoonpoolClock(self.providers.time().clone());
        let random = MoonpoolRandom(self.providers.random().clone());
        let (storage, store) = (self.storage.clone(), self.store.clone());
        let dir = store_dir(&self.dir, task);
        match task.role {
            Role::Node(id) => {
                let of = journal_id(task.journal, StoreKind::Node, id.0);
                if !lost {
                    let kept = NodeStore::new(storage, &dir, of, store, &self.disk);
                    let kept = self.watch.node(task, self.measures(task, kept));
                    let node = run_node(
                        &config,
                        id,
                        kept,
                        network()?,
                        clock,
                        random,
                        self.watch.metrics(),
                    );
                    let runs = runs();
                    let ended = Box::pin(node).await;
                    drop(runs);
                    if !self.is_lost(task, &journal, &dir, &ended).await? {
                        ended?;
                        self.tell(task, Ended::Retired);
                        return Ok(());
                    }
                }
                Ok(run_lost(&config, task.role, network()?).await?)
            }
            Role::Matchmaker(id) => {
                let of = journal_id(task.journal, StoreKind::Matchmaker, id.0);
                if !lost {
                    let kept = MatchmakerStore::new(storage, &dir, of, store);
                    let kept = self.watch.matchmaker(task, self.measures(task, kept));
                    let matchmaker = run_matchmaker(&config, id, kept, network()?, clock);
                    let runs = runs();
                    let ended = Box::pin(matchmaker).await;
                    drop(runs);
                    if !self.is_lost(task, &journal, &dir, &ended).await? {
                        // A journal controller released it: no set needs its store.
                        ended?;
                        self.watch.released(task);
                        self.tell(task, Ended::Retired);
                        return Ok(());
                    }
                }
                // It never serves again, and the journal replaces it.
                Ok(run_lost(&config, task.role, network()?).await?)
            }
            Role::Controller(id) => {
                let _runs = runs();
                let policy = self.policy;
                let time = self.providers.time();
                let observer = Observer {
                    metrics: self.watch.metrics(),
                    decided: |decision: &_, silent: &_| {
                        self.decisions.take(task, decision, silent, time.now());
                    },
                };
                let run = run_controller(&config, id, network()?, clock, random, policy, observer);
                Ok(Box::pin(run).await?)
            }
            // These three keep nothing on disk: only the machine stops them.
            Role::Batcher(index) => {
                let _runs = runs();
                Ok(Box::pin(run_batcher(&config, index, network()?, clock)).await?)
            }
            Role::ProxyLeader(index) => {
                let _runs = runs();
                Ok(Box::pin(run_proxy_leader(&config, index, network()?)).await?)
            }
            Role::Unbatcher(index) => {
                let _runs = runs();
                Ok(run_unbatcher(&config, index, network()?).await?)
            }
            Role::Replica(index) => {
                let _runs = runs();
                Box::pin(self.replica(task, index, &config)).await
            }
        }
    }

    /// Runs the replica `task`, which has `index` in the journal of `config`. It
    /// holds no promise and no vote: when its store is lost, it starts again
    /// with an empty one, under the same index. When another machine has its place, the
    /// task ends: the new one holds as much, or this store is lost.
    async fn replica(
        &self,
        task: Task,
        index: usize,
        config: &ConfigOfJournal,
    ) -> Result<(), MachineError> {
        let me = config.address(task.role).expect("a task of its journal");
        let dir = store_dir(&self.dir, task);
        let of = journal_id(task.journal, StoreKind::Replica, index as u64);
        loop {
            let (storage, store) = (self.storage.clone(), self.store.clone());
            let kept = NodeStore::new(storage.clone(), &dir, of, store.clone(), &self.disk);
            let kept = self.watch.replica(task, self.measures(task, kept));
            // It takes the place of the network of the run before.
            let network = self.journals.network(config, me)?;
            let network = self.watch.network(task, self.counts(task, network));
            let clock = MoonpoolClock(self.providers.time().clone());
            self.copied.forget(task);
            let holds = |slot| self.copied.take(task, slot);
            let ended = run_replica(config, index, kept, network, clock, holds).await;
            if lost(&ended).is_none() {
                ended?;
                self.tell(task, Ended::Left { lost: false });
                return Ok(());
            }
            // First: what is left of the store is no copy of the log.
            shard::lose_replica(config, index, &self.here);
            if config
                .place(task.role)
                .is_some_and(|now| now.address != *me)
            {
                self.tell(task, Ended::Left { lost: true });
                return Ok(());
            }
            let why = self.loss(&dir, &ended).await?;
            let damaged = matches!(why, Some(Ended::Damaged));
            self.tell(task, Ended::StartsEmpty { damaged });
            format_replica(storage, &dir, store, task, config, index).await?;
        }
    }

    /// The `network` of `task`, which counts its packets.
    fn counts<N: Network>(&self, task: Task, network: N) -> MeasuredNetwork<N, &W::Metrics> {
        MeasuredNetwork::new(network, self.watch.metrics(), task.role)
    }

    /// The `store` of `task`, which counts its writes.
    fn measures<K: Storage>(
        &self,
        task: Task,
        store: K,
    ) -> MeasuredStorage<K, Exact<P::Time>, &W::Metrics> {
        let clock = Exact(self.providers.time().clone());
        MeasuredStorage::new(store, clock, self.watch.metrics(), task.role, SLOW_WRITE)
    }

    fn tell(&self, task: Task, why: Ended) {
        metrics::ended(self.watch.metrics(), task.role.name(), why);
        // The machine reads it as long as it runs.
        let _ = self.ended.unbounded_send((task, why));
    }

    /// Whether the task `ended` because its store is lost, for good.
    async fn is_lost(
        &self,
        task: Task,
        journal: &Description,
        dir: &str,
        ended: &Result<(), TaskError>,
    ) -> Result<bool, MachineError> {
        let why = self.loss(dir, ended).await?;
        if let Some(why) = why {
            copies::lost(task, journal, &self.here);
            self.tell(task, why);
        }
        Ok(why.is_some())
    }

    /// How the store in `dir` was lost, when its task `ended` for that. What is
    /// left of the store is then deleted, so that no later start reads it.
    async fn loss(
        &self,
        dir: &str,
        ended: &Result<(), TaskError>,
    ) -> Result<Option<Ended>, MachineError> {
        let why = lost(ended);
        if why.is_some() && !matches!(ended, Err(TaskError::Blank(_))) {
            let clear = pin!(storage::clear(&self.storage, dir));
            clear.await?;
        }
        Ok(why)
    }
}

/// How the store of a task was lost, when the task `ended` for that.
fn lost(ended: &Result<(), TaskError>) -> Option<Ended> {
    match ended {
        Err(TaskError::Blank(_)) => Some(Ended::Lost),
        Err(TaskError::Storage(error)) if storage::is_gone(error) => Some(Ended::Lost),
        Err(TaskError::Storage(error)) if storage::is_damage(error) => Some(Ended::Damaged),
        _ => None,
    }
}
