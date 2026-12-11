//! The system under test: one journal of `paros-journal`, run by the
//! runner, and its client.
//!
//! Each seed draws the tasks of the journal: `2F + 1` nodes and `2M + 1`
//! matchmakers, with `F` and `M` in `1..=2`. The runner places them in the
//! processes of the seed and starts each one at each boot, with the
//! recording wrappers around its storage and its network
//! ([`recorded`]). The client of the workload is a `paros-journal` handle.
//!
//! The storage and the network are stand-ins in memory ([`stand_in`]) until
//! paros-journal-moonpool exists: they are honest for the calm level only,
//! and the journal is judged at that level only.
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
use moonpool_sim::{
    AttritionVictims, RandomProvider, SimContext, SimRandomProvider, SimTimeProvider,
    SimulationBuilder, SimulationError, SimulationResult, TimeProvider,
};
use paros_consensus::journal::{JournalId, LeaderUuid, Seq as CoreSeq};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value};
use paros_journal::config::{Address, JournalConfig};
use paros_journal::handle::{CallError, Handle};
use paros_journal::ports::{Clock, Random};
use paros_journal::task::{run_matchmaker, run_node};

use crate::operation::{Answer, Block, LeaderUuid as SimLeader, Operation, Seq, View};
use crate::runner::{self, Recorder, Tasks};
use crate::system::{Connection, JournalClient, System};
use crate::topology::{GROUP, Shape, Task, TaskId, Topology};
use recorded::{RecordedNetwork, RecordedStorage};
use stand_in::{Disks, Wire, Wires};

/// The role of a node task.
const NODE: &str = "node";

/// The role of a matchmaker task.
const MATCHMAKER: &str = "matchmaker";

/// The id of the journal of every seed.
const JOURNAL: JournalId = JournalId(1);

/// The key of the count of connections, for a fresh address for each.
const CONNECTIONS: &str = "journal-sim connections";

/// One journal of `paros-journal` on the stand-ins.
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

/// The configuration of the journal that `topology` runs.
fn journal_config(topology: &Topology) -> JournalConfig {
    let tasks = |role: &'static str| {
        topology
            .tasks
            .iter()
            .filter(move |task| task.role == role)
            .map(|task| (task.id, Address(task.address.clone())))
    };
    JournalConfig::new(
        JOURNAL,
        tasks(NODE).map(|(id, address)| (node_id(id), address)),
        tasks(MATCHMAKER).map(|(id, address)| (matchmaker_id(id), address)),
    )
}

/// The clock of moonpool-sim, as paros-journal reads it.
#[derive(Clone)]
pub struct SimClock(pub SimTimeProvider);

impl Clock for SimClock {
    fn now(&self) -> Duration {
        self.0.now()
    }

    async fn sleep(&self, duration: Duration) {
        // The simulation is ending: the task waits for its end, and never
        // takes another beat.
        if self.0.sleep(duration).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// The random values of moonpool-sim.
#[derive(Clone)]
pub struct SimRandom(pub SimRandomProvider);

impl Random for SimRandom {
    fn between(&self, low: u64, high: u64) -> u64 {
        self.0.random_range(low..high)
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
        let wire = Wires::of(ctx.state()).bind(Address(task.address.clone()));
        if task.role == NODE {
            let id = node_id(task.id);
            let storage = RecordedStorage {
                inner: disks.node(task.id, config.node_config(id)),
                recorder: recorder.clone(),
            };
            let network = RecordedNetwork {
                inner: wire,
                recorder,
            };
            let clock = SimClock(ctx.time().clone());
            let random = SimRandom(ctx.random().clone());
            run_node(&config, id, storage, network, clock, random)
                .await
                .map_err(stopped)
        } else {
            let storage = disks.matchmaker(task.id);
            run_matchmaker(&config, matchmaker_id(task.id), storage, wire)
                .await
                .map_err(stopped)
        }
    }
}

#[async_trait]
impl System for ParosJournal {
    fn name(&self) -> &'static str {
        "paros-journal on the stand-ins"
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
        let address = Address(format!("client-{}", count.fetch_add(1, Ordering::Relaxed)));
        let wire = Wires::of(ctx.state()).bind(address.clone());
        let clock = SimClock(ctx.time().clone());
        let (handle, receiver) = Handle::new(journal_config(&topology), address, wire, clock);
        let client = ParosClient {
            handle,
            time: ctx.time().clone(),
        };
        let driver = async move {
            let _: io::Error = receiver.run().await;
        };
        Ok(Connection {
            client: Arc::new(client),
            driver: Box::pin(driver),
        })
    }
}

/// The client of the workload: a handle of paros-journal.
struct ParosClient {
    handle: Handle<Wire, SimClock>,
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
