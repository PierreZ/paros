//! The system under test: one journal of `paros-journal`, run by the
//! runner, and its client.
//!
//! Each seed draws the tasks of the journal: `2F + 1` nodes and `2M + 1`
//! matchmakers, with `F` and `M` in `1..=2`. The runner places them in the
//! processes of the seed and starts each one at each boot, with the
//! recording wrappers around its storage and its network
//! ([`recorded`]). The client of the workload is a `paros-journal` handle.
//!
//! The network is paros-journal-moonpool on moonpool-rpc: each task owns one
//! runtime, listening at its address, and the client of the workload owns
//! one too. So the faults of the network of moonpool reach the journal. The
//! storage is still a stand-in in memory ([`stand_in`]) until the storage of
//! paros-journal-moonpool exists: it is honest for the levels with no
//! storage fault, and the journal is judged at those levels only.
//!
//! This module is the only one that knows paros-journal. The judges and
//! the operations share no code with it.

pub mod recorded;
pub mod stand_in;

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{self, Either};
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::{
    AttritionVictims, RandomProvider, SimContext, SimProviders, SimTimeProvider, SimulationBuilder,
    SimulationError, SimulationResult, TimeProvider,
};
use paros_consensus::journal::{JournalId, LeaderUuid, Seq as CoreSeq};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value};
use paros_journal::config::{Address, JournalConfig};
use paros_journal::handle::{CallError, Handle};
use paros_journal::task::{run_matchmaker, run_node};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, RpcNetwork};

use crate::operation::{Answer, Block, LeaderUuid as SimLeader, Operation, Seq, View};
use crate::runner::{self, Recorder, Tasks};
use crate::system::{Connection, JournalClient, System};
use crate::topology::{GROUP, Shape, Task, TaskId, Topology};
use recorded::{RecordedNetwork, RecordedStorage};
use stand_in::Disks;

/// The role of a node task.
const NODE: &str = "node";

/// The role of a matchmaker task.
const MATCHMAKER: &str = "matchmaker";

/// The id of the journal of every seed.
const JOURNAL: JournalId = JournalId(1);

/// The key of the count of connections, for a fresh address for each.
const CONNECTIONS: &str = "journal-sim connections";

/// The port of the runtime of the first connection of a workload; the next
/// ones count up from it. It is above the ports of the tasks
/// (`crate::topology`), which are in processes of their own anyway.
const CLIENT_PORT: u16 = 6000;

/// One journal of `paros-journal` on moonpool-rpc and the stand-in disks.
#[derive(Clone, Copy, Debug, Default)]
pub struct ParosJournal;

/// The node id of task `task`: ids start at one.
fn node_id(task: TaskId) -> NodeId {
    NodeId(u64::from(task.0) + 1)
}

/// The matchmaker id of task `task`.
fn matchmaker_id(task: TaskId) -> MatchmakerId {
    MatchmakerId(u64::from(task.0))
}

/// The address of `task` in the journal: the socket of its runtime, then
/// its role and id.
fn task_address(task: &Task) -> Address {
    let socket = task
        .address
        .parse()
        .expect("the topology gives each task an ip:port");
    paros_journal_moonpool::address(socket, &format!("{}-{}", task.role, task.id.0))
}

/// The configuration of the journal that `topology` runs.
fn journal_config(topology: &Topology) -> JournalConfig {
    let tasks = |role: &'static str| {
        topology
            .tasks
            .iter()
            .filter(move |task| task.role == role)
            .map(|task| (task.id, task_address(task)))
    };
    JournalConfig::new(
        JOURNAL,
        tasks(NODE).map(|(id, address)| (node_id(id), address)),
        tasks(MATCHMAKER).map(|(id, address)| (matchmaker_id(id), address)),
    )
}

/// The network of a task or a client in the simulation.
type SimNetwork = RpcNetwork<SimProviders>;

/// Starts a moonpool-rpc runtime at `socket` with the endpoints of the
/// journal, and gives the network of `me` on it. The caller polls the
/// driver beside the work that uses the network.
async fn runtime(
    ctx: &SimContext,
    socket: &str,
    me: &Address,
) -> SimulationResult<(RpcDriver<SimProviders>, SimNetwork)> {
    let (driver, rpc) = RpcDriver::listen(ctx.providers().clone(), socket, RpcConfig::default())
        .await
        .map_err(stopped)?;
    let network = JournalRpc::register(&rpc)
        .map_err(stopped)?
        .network(JOURNAL, me)
        .map_err(stopped)?;
    Ok((driver, network))
}

/// Runs `work` beside the runtime of `driver`, until `work` ends. A runtime
/// that stops first is an error: the work has no network any more.
async fn beside<T>(
    driver: RpcDriver<SimProviders>,
    work: impl std::future::Future<Output = T>,
) -> Result<T, io::Error> {
    let driver = std::pin::pin!(driver.run());
    let work = std::pin::pin!(work);
    match future::select(work, driver).await {
        Either::Left((result, _)) => Ok(result),
        Either::Right((error, _)) => Err(error),
    }
}

fn stopped(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

#[async_trait]
impl Tasks for ParosJournal {
    fn draw(&self, ctx: &SimContext) -> Shape {
        let f = ctx.random().random_range(1..3usize);
        let m = ctx.random().random_range(1..3usize);
        let nodes = 2 * f + 1;
        let matchmakers = 2 * m + 1;
        let mut roles = vec![NODE; nodes];
        roles.extend(vec![MATCHMAKER; matchmakers]);
        let count = u16::try_from(roles.len()).expect("a few tasks");
        Shape {
            roles,
            // The nodes hold the records and the matchmakers the
            // configurations: losing any `min(F, M)` of them together keeps
            // a majority of each.
            holders: (0..count).map(TaskId).collect(),
            tolerates: f.min(m),
        }
    }

    async fn run(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: Recorder,
    ) -> SimulationResult<()> {
        let config = journal_config(topology);
        let disks = Disks::of(ctx.state());
        let (driver, network) = runtime(ctx, &task.address, &task_address(task)).await?;
        let clock = MoonpoolClock(ctx.time().clone());
        let ran = if task.role == NODE {
            let id = node_id(task.id);
            let storage = RecordedStorage {
                inner: disks.node(task.id, config.node_config(id)),
                recorder: recorder.clone(),
            };
            let network = RecordedNetwork {
                inner: network,
                recorder,
            };
            let random = MoonpoolRandom(ctx.random().clone());
            beside(
                driver,
                run_node(&config, id, storage, network, clock, random),
            )
            .await
        } else {
            let storage = disks.matchmaker(task.id);
            beside(
                driver,
                run_matchmaker(&config, matchmaker_id(task.id), storage, network),
            )
            .await
        };
        ran.map_err(stopped)?.map_err(stopped)
    }
}

#[async_trait]
impl System for ParosJournal {
    fn name(&self) -> &'static str {
        "paros-journal on moonpool-rpc and the stand-in disks"
    }

    fn survives_rot(&self) -> bool {
        false
    }

    fn processes(&self, builder: SimulationBuilder) -> SimulationBuilder {
        runner::processes(builder, Arc::new(*self))
    }

    fn victims(&self) -> (AttritionVictims, usize) {
        (AttritionVictims::group(GROUP), 5)
    }

    async fn connect(&self, ctx: &SimContext) -> SimulationResult<Connection> {
        let topology = runner::topology(ctx, self);
        let count = ctx
            .state()
            .get::<Arc<AtomicU64>>(CONNECTIONS)
            .unwrap_or_else(|| {
                let count = Arc::new(AtomicU64::new(0));
                ctx.state().publish(CONNECTIONS, Arc::clone(&count));
                count
            });
        let number = count.fetch_add(1, Ordering::Relaxed);
        let port = u16::try_from(number)
            .ok()
            .and_then(|number| CLIENT_PORT.checked_add(number))
            .ok_or_else(|| stopped("no client port is left on this machine"))?;
        let socket = format!("{}:{port}", ctx.my_ip());
        let address = paros_journal_moonpool::address(
            socket.parse().map_err(stopped)?,
            &format!("client-{number}"),
        );
        let (driver, network) = runtime(ctx, &socket, &address).await?;
        let clock = MoonpoolClock(ctx.time().clone());
        let (handle, receiver) = Handle::new(journal_config(&topology), address, network, clock);
        let client = ParosClient {
            handle,
            time: ctx.time().clone(),
        };
        // The connection ends when its network stops: the handle has no
        // way to send or to hear an answer any more.
        let driver = async move {
            let _ = beside(driver, receiver.run()).await;
        };
        Ok(Connection {
            client: Arc::new(client),
            driver: Box::pin(driver),
        })
    }
}

/// The client of the workload: a handle of paros-journal.
struct ParosClient {
    handle: Handle<SimNetwork, MoonpoolClock<SimTimeProvider>>,
    time: SimTimeProvider,
}

/// The view of the simulation for a view of the journal.
fn view(view: paros_consensus::journal::JournalView) -> View {
    View {
        leader: view.leader.map(|leader| SimLeader(leader.0)),
        next_seq: Seq(view.next_seq.0),
        first_seq: Seq(view.first_seq.0),
    }
}

/// The answer of the simulation for a refusal of the handle.
///
/// # Panics
///
/// On an answer that does not fit its call: a bug of the journal, which
/// fails the seed.
fn refusal(error: CallError) -> Answer {
    match error {
        CallError::Refused(at) => Answer::Refused(view(at)),
        CallError::Truncated(at) => Answer::Truncated(view(at)),
        CallError::LeaderRefused(at) => Answer::LeaderRefused(view(at)),
        CallError::TruncateRefused(at) => Answer::TruncateRefused(view(at)),
        CallError::Unknown => Answer::Unknown,
        CallError::WrongMode(at) => {
            panic!("a single-writer call refused as the other mode: {at:?}")
        }
        CallError::Unexpected(answer) => panic!("an answer that does not fit its call: {answer:?}"),
    }
}

impl ParosClient {
    async fn answer(&self, op: &Operation) -> Answer {
        let handle = &self.handle;
        match op {
            Operation::Write {
                leader,
                seq,
                blocks,
            } => {
                let records = blocks
                    .iter()
                    .map(|block| Value::from(block.to_bytes().to_vec()))
                    .collect();
                match handle
                    .write(LeaderUuid(leader.0), CoreSeq(seq.0), records)
                    .await
                {
                    Ok(written) if written.duplicate => Answer::Duplicate {
                        seq: Seq(written.seq.0),
                        count: written.count,
                    },
                    Ok(written) => Answer::Written {
                        seq: Seq(written.seq.0),
                        count: written.count,
                    },
                    Err(error) => refusal(error),
                }
            }
            Operation::Read { from, max } => {
                let max = usize::try_from(*max).unwrap_or(usize::MAX);
                match handle.read(CoreSeq(from.0), max).await {
                    Ok(page) => Answer::Records {
                        from: Seq(page.from.0),
                        blocks: page
                            .records
                            .iter()
                            .map(|record| {
                                Block::from_bytes(record)
                                    .expect("the journal returns the bytes of a block")
                            })
                            .collect(),
                        view: view(page.view),
                    },
                    Err(error) => refusal(error),
                }
            }
            Operation::SetLeader { new, old } => {
                let old = old.map(|old| LeaderUuid(old.0));
                match handle.set_leader(LeaderUuid(new.0), old).await {
                    Ok(at) => Answer::Leader(view(at)),
                    Err(error) => refusal(error),
                }
            }
            Operation::Truncate { leader, up_to } => {
                match handle
                    .truncate(LeaderUuid(leader.0), CoreSeq(up_to.0))
                    .await
                {
                    Ok(at) => Answer::Trimmed(view(at)),
                    Err(error) => refusal(error),
                }
            }
        }
    }
}

#[async_trait]
impl JournalClient for ParosClient {
    async fn call(&self, op: &Operation, timeout: Duration) -> Answer {
        self.time
            .timeout(timeout, self.answer(op))
            .await
            .unwrap_or(Answer::Unknown)
    }
}
