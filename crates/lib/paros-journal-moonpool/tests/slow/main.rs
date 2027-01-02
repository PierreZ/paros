//! The journal on slow machines, under moonpool-sim: each run has three machines
//! and a program that writes.
//!
//! - [`disk`]: a leader and its followers are never silent while they wait for a
//!   hard disk.
//! - [`link`]: a leader stays while large records cross slow links, and the
//!   writes go on when messages are lost.
//! - [`large`]: a leader stays while slow disks write large records.

mod disk;
mod large;
mod link;

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{self, Either};
use moonpool_rpc::{RpcConfig, RpcDriver, RpcHandle};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationError, SimulationReport, SimulationResult,
    TimeProvider, Workload,
};
use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_consensus::links::Moving;
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value};
use paros_journal::config::{Address, JournalConfig};
use paros_journal::handle::{CallError, Handle};
use paros_journal::ports::Network;
use paros_journal::task::{run_matchmaker, run_node};
use paros_journal::wire::Packet;
use paros_journal_moonpool::storage::{JournalConfig as StoreConfig, StoreKind, journal_id};
use paros_journal_moonpool::{
    Bounded, JournalRpc, MatchmakerStore, MoonpoolClock, MoonpoolRandom, NodeStore, SharedDisk,
    address, rpc_config,
};

/// What a run is.
#[derive(Clone, Copy)]
struct Case {
    /// How often a node repeats its last beat or its last answer at most.
    repeated: u64,
    judges: Judges,
    /// The bytes of each record.
    record: usize,
    /// The records that the program writes at least: a run with no leader has
    /// nothing to judge.
    written: u64,
    /// Only the followers have a slow disk ([`large`]).
    fast_leader: bool,
}

/// What the network of each node judges. A control breaks one rule, and so it
/// runs one judge: it shows that this judge alone is red.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Judges {
    /// The leaders and the followers beside a hard disk ([`disk`]).
    Beats,
    /// The leaders beside a hard disk.
    Leaders,
    /// The followers beside a hard disk.
    Followers,
    /// The leader on slow links ([`link`]).
    Links,
    /// As [`Self::Links`], and no node hears that data moves once the journal
    /// took a record.
    DeafLinks,
    /// As [`Self::Links`], and every machine loses messages.
    LossyLinks,
    /// The leader beside a disk that writes large records ([`large`]).
    LargeWrites,
    /// As [`Self::LargeWrites`], and no node hears that its disk moves once the
    /// journal took a record.
    DeafDisks,
    /// As [`Self::LargeWrites`], and no leader hears that the disk of a follower moves
    /// once the journal took a record.
    SilentDisks,
    /// As [`Self::LargeWrites`], and the first beat of a leader leaves only behind its
    /// first large write.
    LateBeats,
}

/// The key of the count of the records that the journal took.
const TAKEN: &str = "records taken";

const JOURNAL: JournalId = JournalId(1);

/// The machines of the journal, each with one node and one matchmaker.
const MACHINES: u64 = 3;

/// The time that the program writes.
const WRITES: Duration = Duration::from_mins(1);

/// The writer of the journal.
const WRITER: LeaderUuid = LeaderUuid(41);

fn socket(n: u64) -> SocketAddr {
    format!("10.0.1.{n}:4500")
        .parse()
        .expect("a socket address")
}

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// The journal, whose nodes repeat a beat or an answer `repeated` times at most.
fn config(repeated: u64) -> JournalConfig {
    let node = |n| (NodeId(n), address(socket(n), &format!("node-{n}")));
    let matchmaker = |n| {
        let at = address(socket(n), &format!("matchmaker-{n}"));
        (MatchmakerId(n), at)
    };
    let machines = 1..=MACHINES;
    let mut config = JournalConfig::new(
        JOURNAL,
        machines.clone().map(node),
        machines.map(matchmaker),
    );
    config.tunables.repeated_beats = repeated;
    config
}

/// The network of a node, with the judges of the run.
struct Watched<N> {
    network: N,
    beats: Arc<disk::Beats>,
    leader: link::Leader,
    broken: large::Broken,
}

impl<N: Network> Network for Watched<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        self.beats.sends(&packet);
        self.leader.sends(&packet);
        match self.broken.sends(packet) {
            Some(packet) => self.network.send(to, packet).await,
            None => Ok(()),
        }
    }

    async fn receive(&self) -> io::Result<Packet> {
        let packet = self.network.receive().await?;
        self.beats.hears(&packet);
        Ok(packet)
    }

    fn host(&self, address: &Address) -> String {
        self.network.host(address)
    }

    fn moving(&self, address: &Address) -> Option<Moving> {
        self.leader.hears(self.network.moving(address))
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.network.is_dead(address)
    }
}

/// One machine: one disk, with a node and a matchmaker.
struct Machine(Case);

impl Machine {
    async fn tasks(
        &self,
        ctx: &SimContext,
        transport: &RpcHandle<SimProviders>,
        rpc: &JournalRpc<SimProviders>,
        n: u64,
    ) -> io::Result<()> {
        let config = config(self.0.repeated);
        let limit = config.tunables.storage_timeout;
        let disk = Bounded::new(ctx.storage().clone(), ctx.time().clone(), limit);
        let clock = || MoonpoolClock(ctx.time().clone());
        let store = StoreConfig::small();
        let id = journal_id(JOURNAL, StoreKind::Node, n);
        let first = config.node_config(NodeId(n));
        NodeStore::format(disk.clone(), "node", id, store.clone(), first).await?;
        let shortest = u32::try_from(config.tunables.election_ticks.0).expect("a few ticks");
        let longest = config.tunables.tick * shortest / 2;
        let beats = Arc::new(disk::Beats::new(self.0.judges, ctx, longest));
        let node = run_node(
            &config,
            NodeId(n),
            large::Heard::new(
                NodeStore::new(
                    disk.clone(),
                    "node",
                    id,
                    store.clone(),
                    &SharedDisk::default(),
                ),
                self.0,
                ctx,
            ),
            Watched {
                network: rpc.network(&config, &config.nodes[&NodeId(n)])?,
                beats: Arc::clone(&beats),
                leader: link::Leader::new(self.0.judges, ctx, transport),
                broken: large::Broken::new(self.0, ctx),
            },
            clock(),
            MoonpoolRandom(ctx.random().clone()),
            disk::Leads(beats),
        );
        let id = journal_id(JOURNAL, StoreKind::Matchmaker, n);
        MatchmakerStore::format(disk.clone(), "matchmaker", id, store.clone()).await?;
        let matchmaker = run_matchmaker(
            &config,
            MatchmakerId(n),
            MatchmakerStore::new(disk, "matchmaker", id, store),
            rpc.network(&config, &config.matchmakers[&MatchmakerId(n)])?,
            clock(),
        );
        moonpool_sim::select! {
            stopped = Box::pin(node) => stopped,
            stopped = Box::pin(matchmaker) => stopped,
        }
        .map_err(io::Error::other)
    }
}

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let n = (1..=MACHINES).find(|n| socket(*n).ip().to_string() == ctx.my_ip());
        let n = n.expect("a machine of the journal");
        let runtime = rpc_config(&config(self.0.repeated), RpcConfig::default());
        let at = socket(n).to_string();
        let listening = RpcDriver::listen(ctx.providers().clone(), &at, runtime.clone());
        let (driver, rpc) = listening.await.map_err(failed)?;
        let transport = rpc.clone();
        let rpc = JournalRpc::register(&rpc, &runtime).map_err(failed)?;
        moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => Ok(()),
            error = driver.run() => panic!("the runtime of machine {n} stopped: {error}"),
            stopped = self.tasks(ctx, &transport, &rpc, n) => panic!("machine {n} stopped: {stopped:?}"),
        }
    }
}

/// Writes to the journal.
struct Program(Case);

impl Program {
    /// Writes one record after the other, and never ends. `written` counts
    /// them.
    async fn writes(
        &self,
        ctx: &SimContext,
        rpc: &JournalRpc<SimProviders>,
        written: &AtomicU64,
    ) -> io::Error {
        let config = config(self.0.repeated);
        let me = address(socket_of(ctx), "writer");
        let network = match rpc.network(&config, &me) {
            Ok(network) => network,
            Err(error) => return error,
        };
        let clock = MoonpoolClock(ctx.time().clone());
        let random = MoonpoolRandom(ctx.random().clone());
        let (handle, receiver) = Handle::new(config, me, network, clock, &random);
        let calls = async {
            while let Err(error) = handle.set_leader(Some(WRITER), None).await {
                match error {
                    CallError::Unknown => {}
                    CallError::LeaderRefused(view) if view.leader == Some(WRITER) => break,
                    other => return io::Error::other(format!("no writer: {other:?}")),
                }
            }
            let mut seq = 0;
            loop {
                let record = vec![Value::from(vec![7; self.0.record])];
                match handle.write(WRITER, Seq(seq), record).await {
                    Ok(_) => {
                        seq += 1;
                        written.store(seq, Ordering::Relaxed);
                        ctx.state().publish(TAKEN, seq);
                    }
                    Err(CallError::Unknown) => {}
                    Err(other) => return io::Error::other(format!("write {seq}: {other:?}")),
                }
            }
        };
        match future::select(std::pin::pin!(calls), std::pin::pin!(receiver.run())).await {
            Either::Left((error, _)) => error,
            Either::Right((error, _)) => io::Error::other(error),
        }
    }
}

/// The address of the program.
fn socket_of(ctx: &SimContext) -> SocketAddr {
    let at = format!("{}:6000", ctx.my_ip());
    at.parse().expect("a socket address")
}

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        "program"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let runtime = rpc_config(&config(self.0.repeated), RpcConfig::default());
        let at = socket_of(ctx).to_string();
        let listening = RpcDriver::listen(ctx.providers().clone(), &at, runtime.clone());
        let (driver, rpc) = listening.await.map_err(failed)?;
        let rpc = JournalRpc::register(&rpc, &runtime).map_err(failed)?;
        let written = AtomicU64::new(0);
        moonpool_sim::select! {
            _ = ctx.time().sleep(WRITES) => {}
            error = self.writes(ctx, &rpc, &written) => return Err(failed(error)),
            error = driver.run() => return Err(failed(error)),
        }
        link::check_lost(self.0.judges, ctx)?;
        let written = written.into_inner();
        if written < self.0.written {
            return Err(failed(format!("only {written} records in {WRITES:?}")));
        }
        Ok(())
    }
}

/// The red seeds of `report`, each with its cause: every one of `seeds` seeds is
/// red, for `cause`.
fn assert_red(report: &SimulationReport, seeds: usize, cause: &str) {
    assert_eq!(report.seeds_failing.len(), seeds, "every seed is red");
    for (seed, found) in &report.failure_causes {
        assert!(found.contains(cause), "{seed}: {found}");
    }
}
