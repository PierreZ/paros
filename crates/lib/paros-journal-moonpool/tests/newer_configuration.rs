//! A node starts again with a newer configuration than the one of its store.
//!
//! The program books one node and one matchmaker more in the journal, and the
//! machines restart before these ever announced themselves. Each node must take
//! the new ones in its pools, or no controller can move the journal onto them,
//! and no candidate asks them.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    TimeProvider, Workload,
};
use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::JournalConfig;
use paros_journal::numbers::NoMetrics;
use paros_journal::ports::Network;
use paros_journal::task::run_node;
use paros_journal::wire::{Feedback, Packet};
use paros_journal_moonpool::storage::{JournalConfig as StoreConfig, StoreKind, journal_id};
use paros_journal_moonpool::{
    Bounded, JournalRpc, MoonpoolClock, MoonpoolRandom, NodeStore, RpcNetwork, SharedDisk, address,
    rpc_config,
};

const JOURNAL: JournalId = JournalId(1);

/// The nodes that the journal has first.
const FIRST: u64 = 3;

/// The time for the nodes to answer: many rounds.
const LONG: Duration = Duration::from_secs(5);

fn socket(n: u64) -> SocketAddr {
    format!("10.0.1.{n}:4500")
        .parse()
        .expect("a socket address")
}

/// The key of the mark that a node asked the new matchmaker.
const ASKED: &str = "a node asked the new matchmaker";

/// The journal with `nodes` nodes and matchmakers, the first ones its members.
fn config(nodes: u64) -> JournalConfig {
    let node = |n| (NodeId(n), address(socket(n), &format!("node-{n}")));
    let matchmaker = |n| {
        let at = address(socket(n), &format!("matchmaker-{n}"));
        (MatchmakerId(n), at)
    };
    JournalConfig::new(JOURNAL, (1..=nodes).map(node), (1..=nodes).map(matchmaker))
        .with_members((1..=FIRST).map(NodeId))
        .with_matchmaker_members((1..=FIRST).map(MatchmakerId))
}

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// A machine with one node. Its store has the first configuration, and the
/// node runs with the newer one. No first matchmaker runs, so each node goes on
/// to ask every matchmaker that it knows. The last machine has the new
/// matchmaker, which only marks that a node asked it.
struct Machine;

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let n = (1..=FIRST + 1).find(|n| socket(*n).ip().to_string() == ctx.my_ip());
        let n = n.expect("a machine of the journal");
        let (old, new) = (config(FIRST), config(FIRST + 1));
        let runtime = rpc_config(&new, RpcConfig::default());
        let at = socket(n).to_string();
        let listening = RpcDriver::listen(ctx.providers().clone(), &at, runtime.clone());
        let (driver, rpc) = listening.await.map_err(failed)?;
        let rpc = JournalRpc::register(&rpc, &runtime).map_err(failed)?;
        let node = async {
            if n > FIRST {
                let network = rpc.network(&new, &new.matchmakers[&MatchmakerId(n)])?;
                loop {
                    network.receive().await.map_err(io::Error::other)?;
                    ctx.state().publish(ASKED, true);
                }
            }
            let limit = new.tunables.storage_timeout;
            let disk = Bounded::new(ctx.storage().clone(), ctx.time().clone(), limit);
            let (id, store) = (
                journal_id(JOURNAL, StoreKind::Node, n),
                StoreConfig::small(),
            );
            let first = old.node_config(NodeId(n));
            NodeStore::format(disk.clone(), "node", id, store.clone(), first).await?;
            let kept = NodeStore::new(disk, "node", id, store, &SharedDisk::default());
            let network = rpc.network(&new, &new.nodes[&NodeId(n)])?;
            let clock = MoonpoolClock(ctx.time().clone());
            let random = MoonpoolRandom(ctx.random().clone());
            let node = run_node(&new, NodeId(n), kept, network, clock, random, NoMetrics);
            Box::pin(node).await.map_err(io::Error::other)
        };
        moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => Ok(()),
            error = driver.run() => panic!("the runtime of machine {n} stopped: {error}"),
            stopped = node => panic!("node {n} stopped: {stopped:?}"),
        }
    }
}

/// Asks the nodes for their pools.
struct Program;

impl Program {
    async fn work(
        ctx: &SimContext,
        network: &RpcNetwork<SimProviders>,
        me: SocketAddr,
    ) -> SimulationResult<()> {
        let mut left: Vec<u64> = (1..=FIRST).collect();
        let end = ctx.time().now() + LONG;
        loop {
            let is_asked = ctx.state().get::<bool>(ASKED).is_some();
            let Some(n) = left.first().copied().or((!is_asked).then_some(1)) else {
                break;
            };
            if ctx.time().now() > end {
                return Err(failed(format!(
                    "the pools of the nodes {left:?} do not grow, or no node asks the new \
                     matchmaker: {is_asked}"
                )));
            }
            let ask = Packet::AskFeedback {
                reply_to: address(me, "program"),
                ask: n,
            };
            let to = address(socket(n), &format!("node-{n}"));
            network.send(&to, ask).await.map_err(failed)?;
            let answer = moonpool_sim::select! {
                answer = network.receive() => answer.map_err(failed)?,
                _ = ctx.time().sleep(Duration::from_millis(500)) => continue,
            };
            if let Packet::Feedback {
                ask,
                feedback: Feedback::Node { node, .. },
            } = answer
                && node.pool.contains(&NodeId(FIRST + 1))
            {
                left.retain(|one| *one != ask);
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        "program"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me: SocketAddr = format!("{}:6000", ctx.my_ip()).parse().map_err(failed)?;
        let new = config(FIRST + 1);
        let runtime = rpc_config(&new, RpcConfig::default());
        let at = me.to_string();
        let listening = RpcDriver::listen(ctx.providers().clone(), &at, runtime.clone());
        let (driver, rpc) = listening.await.map_err(failed)?;
        let rpc = JournalRpc::register(&rpc, &runtime).map_err(failed)?;
        let network = rpc.network(&new, &address(me, "program")).map_err(failed)?;
        moonpool_sim::select! {
            done = Self::work(ctx, &network, me) => done,
            error = driver.run() => Err(failed(error)),
        }
    }
}

#[test]
fn a_node_takes_the_new_tasks_of_a_newer_configuration_in_its_pools() {
    let report = SimulationBuilder::new()
        .processes(4, || Box::new(Machine))
        .workload(Program)
        .set_iterations(10)
        .run()
        .expect("the simulation is configured");
    let red = &report.failure_causes;
    assert!(report.seeds_failing.is_empty(), "{red:?}");
}
