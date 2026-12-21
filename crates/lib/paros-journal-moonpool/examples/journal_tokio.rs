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
//! of the program, which makes the four calls and stops. The program
//! deletes the directory at the end.
//!
//! Run it with `cargo run -p paros-journal-moonpool --example journal_tokio`.

use std::future::Future;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::time::Duration;

use moonpool_core::{TokioProviders, TokioStorageProvider, TokioTimeProvider};
use moonpool_rpc::{RpcConfig, RpcDriver};
use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value};
use paros_journal::config::JournalConfig;
use paros_journal::handle::{CallError, Handle};
use paros_journal::task::{run_matchmaker, run_node};
use paros_journal_moonpool::storage::{JournalConfig as StoreConfig, StoreKind, journal_id};
use paros_journal_moonpool::{
    Bounded, JournalRpc, MatchmakerStore, MoonpoolClock, MoonpoolRandom, NodeStore, RpcNetwork,
    address, rpc_config,
};

/// The id of the journal.
const JOURNAL: JournalId = JournalId(1);

/// The machines of the journal: three runtimes on this host.
const MACHINES: u64 = 3;

/// The time that the whole program may take before it fails.
const DEADLINE: Duration = Duration::from_secs(120);

/// Every failure of the example, reported from `main`.
type Error = Box<dyn std::error::Error>;

/// A free port of `127.0.0.1`: the system picks it, and the program then
/// gives it to its runtime. The configuration names every socket before
/// any runtime listens.
fn free_socket() -> Result<SocketAddr, Error> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?)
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
/// and runs its node and its matchmaker until the program stops.
async fn machine(
    config: JournalConfig,
    socket: SocketAddr,
    n: u64,
    dir: PathBuf,
) -> Result<(), Error> {
    let rpc_config = rpc_config(&config, RpcConfig::default());
    let (driver, rpc) = RpcDriver::listen(
        TokioProviders::new(),
        &socket.to_string(),
        rpc_config.clone(),
    )
    .await?;
    tokio::task::spawn_local(async move {
        let _ = driver.run().await;
    });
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
    let path = |name: &str| dir.join(name).to_string_lossy().into_owned();
    let (node_dir, matchmaker_dir) = (path(&format!("node-{n}")), path(&format!("matchmaker-{n}")));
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
    let node_disk = NodeStore::new(provider.clone(), &node_dir, node_id, store.clone());
    let matchmaker_disk = MatchmakerStore::new(provider, &matchmaker_dir, matchmaker_id, store);
    // The two tasks hold large state: they live on the heap.
    let (node, matchmaker) = Box::pin(futures::future::join(
        run_node(
            &config,
            node,
            node_disk,
            node_network,
            MoonpoolClock(TokioTimeProvider::new()),
            MoonpoolRandom(moonpool_core::TokioRandomProvider::new()),
        ),
        run_matchmaker(&config, matchmaker, matchmaker_disk, matchmaker_network),
    ))
    .await;
    Err(format!("the tasks of machine {n} stopped: {node:?}, {matchmaker:?}").into())
}

type TokioHandle = Handle<RpcNetwork<TokioProviders>, MoonpoolClock<TokioTimeProvider>>;

/// The program: a handle on its own runtime that makes the four calls.
async fn program(config: JournalConfig) -> Result<(), Error> {
    let me = free_socket()?;
    let rpc_config = rpc_config(&config, RpcConfig::default());
    let (driver, rpc) =
        RpcDriver::listen(TokioProviders::new(), &me.to_string(), rpc_config.clone()).await?;
    tokio::task::spawn_local(async move {
        let _ = driver.run().await;
    });
    let me = address(me, "program");
    let network = JournalRpc::register(&rpc, &rpc_config)?.network(&config, &me)?;
    let (handle, receiver) = Handle::new(
        config,
        me,
        network,
        MoonpoolClock(TokioTimeProvider::new()),
        &MoonpoolRandom(moonpool_core::TokioRandomProvider::new()),
    );
    tokio::task::spawn_local(async move {
        let _ = receiver.run().await;
    });
    four_calls(&handle).await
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
    let view = match until_answered(|| handle.set_leader(writer, None)).await {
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

/// Runs the three machines and the program, until the program ends.
async fn run(dir: &Path) -> Result<(), Error> {
    let sockets = (1..=MACHINES)
        .map(|_| free_socket())
        .collect::<Result<Vec<_>, _>>()?;
    let config = journal(&sockets);
    let machines: Vec<_> = (1..=MACHINES)
        .zip(&sockets)
        .map(|(n, socket)| {
            tokio::task::spawn_local(machine(config.clone(), *socket, n, dir.to_owned()))
        })
        .collect();
    let program = std::pin::pin!(program(config));
    let stopped = std::pin::pin!(futures::future::select_all(machines));
    match futures::future::select(program, stopped).await {
        futures::future::Either::Left((done, _)) => done,
        futures::future::Either::Right(((stopped, _, _), _)) => match stopped {
            Ok(Err(error)) => Err(error),
            Ok(Ok(())) => Err("a machine stopped".into()),
            Err(error) => Err(error.into()),
        },
    }
}

fn main() -> Result<(), Error> {
    let dir = std::env::temp_dir().join(format!("paros-journal-tokio-{}", std::process::id()));
    std::fs::create_dir_all(&dir)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let local = tokio::task::LocalSet::new();
    let done = local.block_on(&runtime, async {
        tokio::time::timeout(DEADLINE, run(&dir))
            .await
            .map_err(|_| format!("the program did not end within {DEADLINE:?}"))?
    });
    std::fs::remove_dir_all(&dir)?;
    done?;
    println!("the journal ran on real sockets and a real disk");
    Ok(())
}
