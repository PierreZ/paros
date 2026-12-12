//! One journal on moonpool-rpc, under moonpool-sim.
//!
//! Three machines run the journal. Each machine is one process with one
//! moonpool-rpc runtime: the program creates the runtime, polls it, and
//! hands its handle to [`JournalRpc::register`]. The runtime of a machine
//! carries two tasks, a node and a matchmaker, at the same socket: the
//! name after the socket picks the task (`10.0.1.1:4500/node-1`). A
//! program on a fourth machine makes the four calls through a handle, with
//! its own runtime.
//!
//! The storage is in memory here: the storage on moonpool-journal is the
//! next step of the plan. No fault of moonpool-sim is on. The two fault
//! points of the adapter (a repeated and a held-back packet) fire as in
//! every simulation, since moonpool-sim turns `buggify!` on for each
//! iteration. The fault levels are in `crates/sim/journal-sim`.
//!
//! Run it with `cargo run -p paros-journal-moonpool --example journal_sim`.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use futures::future::{self, Either};
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    Workload,
};
use paros_consensus::contract::MemStorage;
use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value, WriteOp};
use paros_journal::config::JournalConfig;
use paros_journal::handle::{CallError, Handle};
use paros_journal::ports::Storage;
use paros_journal::task::{HandoverRound, run_matchmaker, run_node};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, address, rpc_config};

/// The id of the journal.
const JOURNAL: JournalId = JournalId(1);

/// The machines of the journal: the processes `10.0.1.1` to `10.0.1.3`.
const MACHINES: u64 = 3;

/// The port of the runtime of each machine.
const PORT: u16 = 4500;

/// The socket of the runtime of machine `n`, from 1.
fn socket(n: u64) -> SocketAddr {
    format!("10.0.1.{n}:{PORT}")
        .parse()
        .expect("a socket address")
}

/// The configuration of the journal: on each machine `n`, node `n` and
/// matchmaker `n`.
fn journal() -> JournalConfig {
    let machines = 1..=MACHINES;
    JournalConfig::new(
        JOURNAL,
        machines
            .clone()
            .map(|n| (NodeId(n), address(socket(n), &format!("node-{n}")))),
        machines.map(|n| {
            (
                MatchmakerId(n),
                address(socket(n), &format!("matchmaker-{n}")),
            )
        }),
    )
}

/// The disk of a node, in memory, formatted with the node's identity at
/// its creation. A persist is durable when it returns.
struct NodeDisk(Arc<Mutex<MemStorage>>);

impl Storage for NodeDisk {
    type Image = Option<MemStorage>;
    type Write = WriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
        future::ready(Ok(Some(
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone(),
        )))
    }

    fn persist(&mut self, writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .apply(writes);
        future::ready(Ok(()))
    }
}

/// The disk of the round of a node's handover of the matchmakers, in
/// memory. This example hands nothing over: the round stays 0.
struct RoundDisk(Arc<Mutex<u64>>);

impl Storage for RoundDisk {
    type Image = HandoverRound;
    type Write = HandoverRound;

    fn load(&mut self) -> impl Future<Output = io::Result<HandoverRound>> {
        future::ready(Ok(HandoverRound(
            *self.0.lock().unwrap_or_else(PoisonError::into_inner),
        )))
    }

    fn persist(&mut self, writes: &[HandoverRound]) -> impl Future<Output = io::Result<()>> {
        if let Some(HandoverRound(round)) = writes.last() {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = *round;
        }
        future::ready(Ok(()))
    }
}

/// The disk of a matchmaker, in memory, formatted at its creation.
struct MatchmakerDisk(Arc<Mutex<MemRegistry>>);

impl Storage for MatchmakerDisk {
    type Image = MemRegistry;
    type Write = MatchmakerWriteOp;

    fn load(&mut self) -> impl Future<Output = io::Result<MemRegistry>> {
        future::ready(Ok(self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()))
    }

    fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> impl Future<Output = io::Result<()>> {
        let mut disk = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for write in writes {
            disk.apply(write);
        }
        future::ready(Ok(()))
    }
}

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// Runs `work` beside the runtime of `driver`, until `work` ends.
async fn beside<T>(
    driver: RpcDriver<SimProviders>,
    work: impl Future<Output = T>,
) -> SimulationResult<T> {
    let driver = std::pin::pin!(driver.run());
    let work = std::pin::pin!(work);
    match future::select(work, driver).await {
        Either::Left((value, _)) => Ok(value),
        Either::Right((error, _)) => Err(failed(error)),
    }
}

/// One machine: a runtime, and the node and the matchmaker on it.
struct Machine;

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let config = journal();
        let n = (1..=MACHINES)
            .find(|n| socket(*n).ip().to_string() == ctx.my_ip())
            .ok_or_else(|| failed("a machine outside the journal"))?;
        // The program owns the runtime; the journal only registers on it.
        let rpc_config = rpc_config(&config, RpcConfig::default());
        let (driver, rpc) = RpcDriver::listen(
            ctx.providers().clone(),
            &socket(n).to_string(),
            rpc_config.clone(),
        )
        .await
        .map_err(failed)?;
        let journal_rpc = JournalRpc::register(&rpc, &rpc_config).map_err(failed)?;
        let node = NodeId(n);
        let matchmaker = MatchmakerId(n);
        let node_network = journal_rpc
            .network(&config, &config.nodes[&node])
            .map_err(failed)?;
        let matchmaker_network = journal_rpc
            .network(&config, &config.matchmakers[&matchmaker])
            .map_err(failed)?;
        let node_disk = NodeDisk(Arc::new(Mutex::new(MemStorage::new(
            config.node_config(node),
        ))));
        let matchmaker_disk = MatchmakerDisk(Arc::new(Mutex::new(MemRegistry::formatted())));
        let tasks = future::join(
            run_node(
                &config,
                node,
                node_disk,
                RoundDisk(Arc::new(Mutex::new(0))),
                node_network,
                MoonpoolClock(ctx.time().clone()),
                MoonpoolRandom(ctx.random().clone()),
            ),
            run_matchmaker(&config, matchmaker, matchmaker_disk, matchmaker_network),
        );
        let stopped = std::pin::pin!(ctx.shutdown().cancelled());
        match beside(driver, future::select(stopped, std::pin::pin!(tasks))).await? {
            Either::Left(((), _)) => Ok(()),
            Either::Right(((node, matchmaker), _)) => Err(failed(format!(
                "the tasks stopped: {node:?}, {matchmaker:?}"
            ))),
        }
    }
}

/// The program: a handle that makes the four calls.
struct Program;

type SimHandle = Handle<
    paros_journal_moonpool::RpcNetwork<SimProviders>,
    MoonpoolClock<moonpool_sim::SimTimeProvider>,
>;

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        "program"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me: SocketAddr = format!("{}:6000", ctx.my_ip()).parse().map_err(failed)?;
        let (driver, rpc) = RpcDriver::listen(
            ctx.providers().clone(),
            &me.to_string(),
            rpc_config(&journal(), RpcConfig::default()),
        )
        .await
        .map_err(failed)?;
        let me = address(me, "program");
        let network = JournalRpc::register(&rpc, &rpc_config(&journal(), RpcConfig::default()))
            .map_err(failed)?
            .network(&journal(), &me)
            .map_err(failed)?;
        let (handle, receiver) =
            Handle::new(journal(), me, network, MoonpoolClock(ctx.time().clone()));
        let calls = std::pin::pin!(four_calls(&handle));
        let answers = std::pin::pin!(receiver.run());
        match beside(driver, future::select(calls, answers)).await? {
            Either::Left((done, _)) => done,
            Either::Right((error, _)) => Err(failed(error)),
        }
    }
}

/// Asks `call` until the journal answers: the first calls can come before
/// the first election, and an unknown answer is asked again.
async fn until_answered<T, F: Future<Output = Result<T, CallError>>>(
    mut call: impl FnMut() -> F,
) -> Result<T, CallError> {
    loop {
        match call().await {
            Err(CallError::Unknown) => {}
            answer => return answer,
        }
    }
}

async fn four_calls(handle: &SimHandle) -> SimulationResult<()> {
    let writer = LeaderUuid(41);
    // A set leader asked again after an unknown answer may find itself
    // already applied: the journal then names this writer as the leader.
    let view = match until_answered(|| handle.set_leader(writer, None)).await {
        Ok(view) | Err(CallError::LeaderRefused(view)) => view,
        Err(error) => return Err(failed(format!("set leader: {error:?}"))),
    };
    assert_eq!(view.leader, Some(writer), "the program is the writer");
    println!("set leader: the writer is {}", writer.0);

    for (n, text) in ["alpha", "bravo", "charlie"].into_iter().enumerate() {
        let at = Seq(n as u64);
        let records = vec![Value::from(text.as_bytes().to_vec())];
        // A write asked again at the same position is a duplicate, never
        // a second record.
        let written = until_answered(|| handle.write(writer, at, records.clone()))
            .await
            .map_err(|error| failed(format!("write: {error:?}")))?;
        assert_eq!((written.seq, written.count), (at, 1));
        println!("write: {text:?} at position {}", written.seq.0);
    }

    let page = until_answered(|| handle.read(Seq(0), 10))
        .await
        .map_err(|error| failed(format!("read: {error:?}")))?;
    let texts: Vec<String> = page
        .records
        .iter()
        .map(|record| String::from_utf8_lossy(record).into_owned())
        .collect();
    assert_eq!(texts, ["alpha", "bravo", "charlie"]);
    println!("read: {texts:?}");

    // A write above the write limits would make a page larger than a frame:
    // it is refused, and nothing happens.
    let limit = journal().tunables.write_bytes;
    let large = vec![Value::from(vec![0; limit + 1])];
    let refused = handle.write(writer, Seq(3), large).await;
    assert!(matches!(refused, Err(CallError::TooLarge)), "{refused:?}");
    println!("write: {} bytes is too large", limit + 1);

    let view = until_answered(|| handle.truncate(writer, Seq(2)))
        .await
        .map_err(|error| failed(format!("truncate: {error:?}")))?;
    assert_eq!(view.first_seq, Seq(2));
    println!("truncate: the journal starts at {}", view.first_seq.0);
    Ok(())
}

fn main() {
    let report = SimulationBuilder::new()
        .processes(3, || Box::new(Machine))
        .workload(Program)
        .set_iterations(3)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty(),
        "a seed failed: {:?}",
        report.failure_causes
    );
    println!("{} seeds, every one green", report.iterations);
}
