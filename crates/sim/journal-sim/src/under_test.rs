//! The system under test: one journal of `paros-journal`, run by the
//! runner, and its client.
//!
//! Each seed draws the tasks of the journal: `2F + 1` nodes of the first
//! configuration, zero to three spare nodes, `2M + 1` matchmakers of the
//! first set and zero to two spare matchmakers, with `F` and `M` in
//! `1..=2`. The runner places them in the processes of the
//! seed and starts each one at each boot, with the recording wrappers
//! around its storage and its network ([`recorded`]). The client of the
//! workload is a `paros-journal` handle: the four calls, and the changes of
//! the operator (members, retirements, handovers of the matchmakers).
//!
//! The journal declares its own shards (`paros_journal::shard`): the
//! first connection declares the first configuration and the matchmakers,
//! and then each leader declares the configurations in force, with a move
//! while a change of members is not done; the leader, or a node that runs a
//! handover, declares the matchmaker set, with a move while the handover
//! runs. A node that retired stops; the
//! runner does not start it again at the next boot of its process.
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

use std::collections::BTreeSet;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{self, Either};
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::{
    AttritionVictims, RandomProvider, SimContext, SimProviders, SimTimeProvider, SimulationBuilder,
    SimulationError, SimulationResult, TimeProvider,
};
use paros_consensus::journal::{JournalId, LeaderUuid, Seq as CoreSeq};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId};
use paros_consensus::{NodeId, Value};
use paros_journal::config::{Address, JournalConfig};
use paros_journal::handle::{CallError, Handle};
use paros_journal::task::{run_matchmaker, run_node};
use paros_journal::wire::{ChangeRefusal, RetireWait};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, RpcNetwork};

use crate::operation::{
    Answer, Block, Change, ChangeAnswer, ConfigTag, LeaderUuid as SimLeader, Operation, Seq, View,
};
use crate::runner::{self, Recorder, Tasks};
use crate::system::{Connection, JournalClient, System};
use crate::topology::{GROUP, Shape, Task, TaskId, Topology};
use recorded::{RecordedNetwork, RecordedStorage};
use stand_in::Disks;

/// The role of a node task of the first configuration.
const NODE: &str = "node";

/// The role of a spare node task: a node of the pool outside the first
/// configuration.
const SPARE: &str = "spare";

/// The key of the nodes that retired, in the state of the iteration.
const RETIRED: &str = "journal-sim retired nodes";

/// The role of a matchmaker task of the first set.
const MATCHMAKER: &str = "matchmaker";

/// The role of a spare matchmaker task: a matchmaker of the pool outside
/// the first set.
const SPARE_MATCHMAKER: &str = "spare matchmaker";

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

/// The task of node `id`.
fn node_task(id: NodeId) -> TaskId {
    TaskId(u16::try_from(id.0 - 1).expect("a node id of a task"))
}

/// The nodes that retired in this iteration. A retired node never runs
/// again: the runner does not start it at the next boot of its process.
#[derive(Clone, Default)]
struct Retired(Arc<Mutex<BTreeSet<TaskId>>>);

impl Retired {
    fn of(state: &moonpool_sim::StateHandle) -> Self {
        if let Some(retired) = state.get::<Retired>(RETIRED) {
            return retired;
        }
        let retired = Self::default();
        state.publish(RETIRED, retired.clone());
        retired
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<TaskId>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The matchmaker id of task `task`.
fn matchmaker_id(task: TaskId) -> MatchmakerId {
    MatchmakerId(u64::from(task.0))
}

/// The task of matchmaker `id`.
fn matchmaker_task(id: MatchmakerId) -> TaskId {
    TaskId(u16::try_from(id.0).expect("a matchmaker id of a task"))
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

/// The configuration of the journal that `topology` runs: the nodes and
/// the spares are the pool, the nodes the first configuration; the
/// matchmakers and the spare matchmakers are the matchmaker pool, the
/// matchmakers the first set.
fn journal_config(topology: &Topology) -> JournalConfig {
    let tasks = |roles: &'static [&'static str]| {
        topology
            .tasks
            .iter()
            .filter(move |task| roles.contains(&task.role))
            .map(|task| (task.id, task_address(task)))
    };
    JournalConfig::new(
        JOURNAL,
        tasks(&[NODE, SPARE]).map(|(id, address)| (node_id(id), address)),
        tasks(&[MATCHMAKER, SPARE_MATCHMAKER]).map(|(id, address)| (matchmaker_id(id), address)),
    )
    .with_members(tasks(&[NODE]).map(|(id, _)| node_id(id)))
    .with_matchmaker_members(tasks(&[MATCHMAKER]).map(|(id, _)| matchmaker_id(id)))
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
        let spares = ctx.random().random_range(0..4usize);
        let spare_matchmakers = ctx.random().random_range(0..3usize);
        let nodes = 2 * f + 1;
        let matchmakers = 2 * m + 1;
        let mut roles = vec![NODE; nodes];
        roles.extend(vec![SPARE; spares]);
        roles.extend(vec![MATCHMAKER; matchmakers]);
        roles.extend(vec![SPARE_MATCHMAKER; spare_matchmakers]);
        Shape {
            roles,
            // The journal declares its own shards: its leader knows which
            // nodes hold the data after each change of members.
            holders: Vec::new(),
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
        let retired = Retired::of(ctx.state());
        if retired.lock().contains(&task.id) {
            ctx.shutdown().cancelled().await;
            return Ok(());
        }
        let (driver, network) = runtime(ctx, &task.address, &task_address(task)).await?;
        let clock = MoonpoolClock(ctx.time().clone());
        let ran = if task.role == MATCHMAKER || task.role == SPARE_MATCHMAKER {
            let storage = disks.matchmaker(task.id, task.role == MATCHMAKER);
            beside(
                driver,
                run_matchmaker(&config, matchmaker_id(task.id), storage, network),
            )
            .await
        } else {
            let id = node_id(task.id);
            let storage = RecordedStorage {
                inner: disks.node(task.id, config.node_config(id)),
                recorder: recorder.clone(),
            };
            let rounds = disks.rounds(task.id);
            let network = RecordedNetwork {
                inner: network,
                recorder,
            };
            let random = MoonpoolRandom(ctx.random().clone());
            let node = async {
                let ran = run_node(&config, id, storage, rounds, network, clock, random).await;
                if ran.is_ok() {
                    // The node retired: it never runs again in this
                    // iteration. Its runtime stays up, so that the answer
                    // to the retirement leaves.
                    retired.lock().insert(task.id);
                    ctx.shutdown().cancelled().await;
                }
                ran
            };
            // The node holds its core and its handover: a large future,
            // kept on the heap.
            Box::pin(beside(driver, node)).await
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
        let config = journal_config(&topology);
        if number == 0 {
            // Until a leader declares the configurations in force, the
            // simulation keeps the first one whole.
            paros_journal::shard::declare_first(&config, paros_journal_moonpool::address::host);
        }
        let matchmaker_pool = config
            .matchmakers
            .keys()
            .copied()
            .map(matchmaker_task)
            .collect();
        let (handle, receiver) = Handle::new(config, address, network, clock);
        let client = ParosClient {
            handle,
            matchmaker_pool,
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
    /// Every matchmaker of the journal, by task.
    matchmaker_pool: Vec<TaskId>,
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
        error @ (CallError::Unexpected(_)
        | CallError::ChangeRefused(_)
        | CallError::RetireWaits(_)) => {
            panic!("an answer that does not fit its call: {error:?}")
        }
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

impl ParosClient {
    async fn change_answer(&self, change: &Change) -> ChangeAnswer {
        let handle = &self.handle;
        let tag = |ballot: paros_consensus::Ballot| ConfigTag(ballot.round, ballot.node.0);
        let tasks = |ids: &[NodeId]| ids.iter().copied().map(node_task).collect();
        match change {
            Change::Members => match handle.members().await {
                Ok(members) => ChangeAnswer::Members {
                    since: tag(members.since),
                    members: tasks(&members.members),
                    pool: tasks(&members.pool),
                    moving: members.moving,
                    generation: members.matchmakers.generation.0,
                    matchmakers: members
                        .matchmakers
                        .members()
                        .iter()
                        .copied()
                        .map(matchmaker_task)
                        .collect(),
                    matchmaker_pool: self.matchmaker_pool.clone(),
                    handing_over: members.handing_over,
                },
                Err(error) => change_refusal(error),
            },
            Change::Reconfigure { since, members } => {
                let since = paros_consensus::Ballot {
                    round: since.0,
                    node: NodeId(since.1),
                };
                let members = members.iter().copied().map(node_id).collect();
                match handle.reconfigure(since, members).await {
                    Ok(ballot) => ChangeAnswer::Started(tag(ballot)),
                    Err(error) => change_refusal(error),
                }
            }
            Change::Retire(task) => match handle.retire(node_id(*task)).await {
                Ok(()) => ChangeAnswer::Retired,
                Err(error) => change_refusal(error),
            },
            Change::HandOver {
                generation,
                matchmakers,
            } => {
                let matchmakers = matchmakers.iter().copied().map(matchmaker_id).collect();
                match handle
                    .hand_over_matchmakers(MatchmakerGeneration(*generation), matchmakers)
                    .await
                {
                    Ok(generation) => ChangeAnswer::HandingOver(generation.0),
                    Err(error) => change_refusal(error),
                }
            }
        }
    }
}

/// The answer of the simulation for a refused change.
///
/// # Panics
///
/// On an answer that does not fit its call: a bug of the journal, which
/// fails the seed.
fn change_refusal(error: CallError) -> ChangeAnswer {
    match error {
        CallError::Unknown => ChangeAnswer::Unknown,
        CallError::ChangeRefused(refusal) => ChangeAnswer::Refused(match refusal {
            ChangeRefusal::Stale => "stale",
            ChangeRefusal::Moving => "moving",
            ChangeRefusal::Unchanged => "unchanged",
            ChangeRefusal::UnknownMember => "unknown member",
            ChangeRefusal::Retired => "retired member",
            ChangeRefusal::Unproven => "unproven",
            ChangeRefusal::RoundExhausted => "round exhausted",
            ChangeRefusal::HandingOver => "handing over",
        }),
        CallError::RetireWaits(wait) => ChangeAnswer::Waits(match wait {
            RetireWait::Member => "member",
            RetireWait::Leader => "leader",
            RetireWait::NoFloor => "no floor",
            RetireWait::Checking => "checking",
        }),
        error => panic!("a change answered with a refusal that does not fit it: {error:?}"),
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

    async fn change(&self, change: &Change, timeout: Duration) -> ChangeAnswer {
        self.time
            .timeout(timeout, self.change_answer(change))
            .await
            .unwrap_or(ChangeAnswer::Unknown)
    }
}
