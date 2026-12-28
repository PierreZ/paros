//! One journal on moonpool-rpc, on real sockets and a real disk.
//!
//! This is the program of `journal_sim.rs`, on the tokio providers of
//! moonpool in place of the simulation: the same tasks, the same adapter
//! and the same calls. It shows that the adapter needs nothing of the
//! simulation.
//!
//! Three runtimes listen on `127.0.0.1`, one for each machine. Each one
//! carries a node and a matchmaker, at the same socket: the name after the
//! socket picks the task. Each task keeps its state in its own moonpool
//! journal, in a temporary directory. A fourth runtime carries the handle
//! of the program, which makes the four calls and stops. The directory is
//! removed at the end, also when the program fails.
//!
//! Run it with `cargo run -p paros-journal-moonpool --example journal_tokio`.

use std::convert::Infallible;
use std::future::Future;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures::future::{self, Either};
use moonpool_core::{TokioProviders, TokioRandomProvider, TokioStorageProvider, TokioTimeProvider};
use moonpool_rpc::{RpcConfig, RpcDriver};
use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value};
use paros_journal::config::JournalConfig;
use paros_journal::handle::{CallError, Handle};
use paros_journal::numbers::NoMetrics;
use paros_journal::task::{run_matchmaker, run_node};
use paros_journal_moonpool::storage::{JournalConfig as StoreConfig, StoreKind, journal_id};
use paros_journal_moonpool::{
    Bounded, JournalRpc, MatchmakerStore, MoonpoolClock, MoonpoolRandom, NodeStore, RpcNetwork,
    SharedDisk, address, rpc_config,
};

/// The id of the journal.
const JOURNAL: JournalId = JournalId(1);

/// The machines of the journal: three runtimes on this host.
const MACHINES: u64 = 3;

/// The time that the whole program may take before it fails: a guard
/// against a hang in CI, not a timeout of the journal.
const DEADLINE: Duration = Duration::from_secs(120);

/// Every failure of the example, reported from `main`.
type Error = Box<dyn std::error::Error>;

/// `n` free sockets of `127.0.0.1`. The configuration names every socket
/// before any runtime listens, so the system picks each port first. Each
/// listener stays open until all are picked, so no two sockets are the
/// same. Another process can still take a port between the drop and the
/// listen of its runtime.
fn free_sockets(n: u64) -> Result<Vec<SocketAddr>, Error> {
    let listeners = (0..n)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(listeners
        .iter()
        .map(TcpListener::local_addr)
        .collect::<Result<Vec<_>, _>>()?)
}

/// A temporary directory that starts empty and is removed when it drops,
/// also when the program panics.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Result<Self, Error> {
        let path = std::env::temp_dir().join(format!("paros-journal-tokio-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The configuration of the journal: on the machine at `sockets[n - 1]`,
/// node `n` and matchmaker `n`.
fn journal(sockets: &[SocketAddr]) -> JournalConfig {
    let machines = 1..=MACHINES;
    let socket = |n: u64| sockets[usize::try_from(n - 1).expect("a small index")];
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

/// Starts the runtime of machine `n`, formats its two stores under `dir`
/// and runs its node and its matchmaker. It ends only when a task or the
/// runtime stops, which is a failure.
async fn machine(
    config: JournalConfig,
    socket: SocketAddr,
    n: u64,
    dir: PathBuf,
) -> Result<Infallible, Error> {
    let rpc_config = rpc_config(&config, RpcConfig::default());
    let (driver, rpc) = RpcDriver::listen(
        TokioProviders::new(),
        &socket.to_string(),
        rpc_config.clone(),
    )
    .await?;
    let journal_rpc = JournalRpc::register(&rpc, &rpc_config)?;
    let node = NodeId(n);
    let matchmaker = MatchmakerId(n);
    let node_network = journal_rpc.network(&config, &config.nodes[&node])?;
    let matchmaker_network = journal_rpc.network(&config, &config.matchmakers[&matchmaker])?;
    // Each I/O of a store ends within the time limit of the journal.
    let provider = Bounded::new(
        TokioStorageProvider::new(),
        TokioTimeProvider::new(),
        config.tunables.storage_timeout,
    );
    let at = |kind| journal_id(JOURNAL, kind, n);
    let path = |name: String| dir.join(name).to_string_lossy().into_owned();
    let node_dir = path(format!("node-{n}"));
    let matchmaker_dir = path(format!("matchmaker-{n}"));
    let store = StoreConfig::small();
    let (node_id, matchmaker_id) = (at(StoreKind::Node), at(StoreKind::Matchmaker));
    // The machine boots once, so it formats its stores here: a format
    // clears what a store holds.
    NodeStore::format(
        provider.clone(),
        &node_dir,
        node_id,
        store.clone(),
        config.node_config(node),
    )
    .await?;
    MatchmakerStore::format(
        provider.clone(),
        &matchmaker_dir,
        matchmaker_id,
        store.clone(),
    )
    .await?;
    let node_disk = NodeStore::new(
        provider.clone(),
        &node_dir,
        node_id,
        store.clone(),
        &SharedDisk::default(),
    );
    let matchmaker_disk = MatchmakerStore::new(provider, &matchmaker_dir, matchmaker_id, store);
    // The two tasks hold large state: they live on the heap.
    let tasks = Box::pin(future::join(
        run_node(
            &config,
            node,
            node_disk,
            node_network,
            MoonpoolClock(TokioTimeProvider::new()),
            MoonpoolRandom(TokioRandomProvider::new()),
            NoMetrics,
        ),
        run_matchmaker(
            &config,
            matchmaker,
            matchmaker_disk,
            matchmaker_network,
            MoonpoolClock(TokioTimeProvider::new()),
        ),
    ));
    match future::select(tasks, std::pin::pin!(driver.run())).await {
        Either::Left(((node, matchmaker), _)) => {
            Err(format!("the tasks of machine {n} stopped: {node:?}, {matchmaker:?}").into())
        }
        Either::Right((error, _)) => Err(format!("the runtime of machine {n}: {error}").into()),
    }
}

type TokioHandle = Handle<RpcNetwork<TokioProviders>, MoonpoolClock<TokioTimeProvider>>;

/// The program: a handle on its own runtime at `me`, which makes the four
/// calls.
async fn program(config: JournalConfig, me: SocketAddr) -> Result<(), Error> {
    let rpc_config = rpc_config(&config, RpcConfig::default());
    let (driver, rpc) =
        RpcDriver::listen(TokioProviders::new(), &me.to_string(), rpc_config.clone()).await?;
    let me = address(me, "program");
    let network = JournalRpc::register(&rpc, &rpc_config)?.network(&config, &me)?;
    let (handle, receiver) = Handle::new(
        config,
        me,
        network,
        MoonpoolClock(TokioTimeProvider::new()),
        &MoonpoolRandom(TokioRandomProvider::new()),
    );
    let calls = std::pin::pin!(four_calls(&handle));
    let (serve, receive) = (std::pin::pin!(driver.run()), std::pin::pin!(receiver.run()));
    let network = future::select(serve, receive);
    match future::select(calls, network).await {
        Either::Left((done, _)) => done,
        Either::Right((Either::Left((error, _)), _)) => {
            Err(format!("the runtime of the program: {error}").into())
        }
        Either::Right((Either::Right((error, _)), _)) => {
            Err(format!("the handle stopped receiving: {error}").into())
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

async fn four_calls(handle: &TokioHandle) -> Result<(), Error> {
    let writer = LeaderUuid(41);
    // A set leader asked again after an unknown answer may find itself
    // already applied: the journal then names this writer as the leader.
    let view = match until_answered(|| handle.set_leader(Some(writer), None)).await {
        Ok(view) | Err(CallError::LeaderRefused(view)) => view,
        Err(error) => return Err(format!("set leader: {error:?}").into()),
    };
    assert_eq!(view.leader, Some(writer), "the program is the writer");
    println!("set leader: the writer is {}", writer.0);

    for (n, text) in (0u64..).zip(["alpha", "bravo", "charlie"]) {
        let records = vec![Value::from(text.as_bytes().to_vec())];
        // A write asked again at the same position is a duplicate, never
        // a second record.
        let written = until_answered(|| handle.write(writer, Seq(n), records.clone()))
            .await
            .map_err(|error| format!("write: {error:?}"))?;
        assert_eq!((written.seq, written.count), (Seq(n), 1));
        println!("write: {text:?} at position {}", written.seq.0);
    }

    let page = until_answered(|| handle.read(Seq(0), 10))
        .await
        .map_err(|error| format!("read: {error:?}"))?;
    let texts: Vec<String> = page
        .records
        .iter()
        .map(|record| String::from_utf8_lossy(record).into_owned())
        .collect();
    assert_eq!(texts, ["alpha", "bravo", "charlie"]);
    println!("read: {texts:?}");

    let view = until_answered(|| handle.truncate(writer, Seq(2), page.view.next_seq))
        .await
        .map_err(|error| format!("truncate: {error:?}"))?;
    assert_eq!(view.first_seq, Seq(2));
    println!("truncate: the journal starts at {}", view.first_seq.0);
    Ok(())
}

/// Runs the three machines and the program, until the program ends or a
/// machine fails.
async fn run(dir: &Path) -> Result<(), Error> {
    let mut sockets = free_sockets(MACHINES + 1)?;
    let me = sockets.pop().ok_or("no socket for the program")?;
    let config = journal(&sockets);
    let machines: Vec<_> = (1..=MACHINES)
        .zip(&sockets)
        .map(|(n, socket)| {
            tokio::task::spawn_local(machine(config.clone(), *socket, n, dir.to_owned()))
        })
        .collect();
    let program = std::pin::pin!(program(config, me));
    match future::select(program, future::select_all(machines)).await {
        Either::Left((done, _)) => done,
        Either::Right(((stopped, _, _), _)) => match stopped {
            Ok(Err(error)) => Err(error),
            Ok(Ok(never)) => match never {},
            Err(error) => Err(error.into()),
        },
    }
}

fn main() -> Result<(), Error> {
    let dir = Dir::new()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        tokio::time::timeout(DEADLINE, run(&dir.0))
            .await
            .map_err(|_| format!("the program did not end within {DEADLINE:?}"))?
    })?;
    println!("the journal ran on real sockets and a real disk");
    Ok(())
}
