//! A machine that loses its disk runs new tasks of the journal at the same
//! address, and the fault engine of moonpool-sim counts the copies of a shard
//! by machine. So the store of a new task must be no copy of a lost one, and it
//! must be a copy of its own.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{
    FaultContext, FaultInjector, Process, RebootKind, SimContext, SimulationBuilder,
    SimulationError, SimulationResult, StateHandle, TimeProvider, Workload,
};
use paros_consensus::journal::JournalId;
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId};
use paros_consensus::{Config, NodeId};
use paros_journal::config::JournalConfig;
use paros_journal::ports::Storage;
use paros_journal::shard;
use paros_journal_moonpool::address::host;
use paros_journal_moonpool::storage::{JournalConfig as StoreConfig, StoreKind, journal_id};
use paros_journal_moonpool::{MatchmakerStore, NodeStore, SharedDisk, address};

const JOURNAL: JournalId = JournalId(1);

/// The machines, each with a node and a matchmaker. The first three hold the
/// members, the last one the spares.
const MACHINES: usize = 4;

/// The ids of the tasks that the first machine runs after the loss of its
/// disk.
const NEW: u64 = 9;

/// The seeds of the run.
const SEEDS: usize = 5;

/// How many copies each shard can still lose.
type Slack = BTreeMap<String, Option<usize>>;

async fn wait_for(
    state: &StateHandle,
    time: &impl TimeProvider,
    key: &str,
) -> SimulationResult<()> {
    while state.get::<bool>(key).is_none() {
        let wait = time.sleep(Duration::from_millis(5)).await;
        wait.map_err(|error| SimulationError::InvalidState(format!("sleep: {error}")))?;
    }
    Ok(())
}

/// The address of `task` on the machine at `ip`.
fn at(ip: &str, task: &str) -> paros_journal::config::Address {
    address(format!("{ip}:4500").parse().expect("a socket"), task)
}

/// The journal on the machines `ips`.
fn config(ips: &[String]) -> JournalConfig {
    let on = |task: &'static str| {
        let on = move |(id, ip): (u64, &String)| (id, at(ip, task));
        (0..).zip(ips).map(on)
    };
    let nodes = on("node").map(|(id, address)| (NodeId(id), address));
    let matchmakers = on("matchmaker").map(|(id, address)| (MatchmakerId(id), address));
    JournalConfig::new(JOURNAL, nodes, matchmakers)
        .with_members([0, 1, 2].map(NodeId))
        .with_matchmaker_members([0, 1, 2].map(MatchmakerId))
}

/// The slack of the shards of the members and of the matchmaker pool.
fn slack(ctx: &SimContext) -> Slack {
    let shards = ctx.shards();
    let names = [
        shard::nodes(JOURNAL),
        shard::matchmakers(JOURNAL, MatchmakerGeneration(0)),
        shard::matchmaker_pool(JOURNAL),
    ];
    names.map(|name| (name.clone(), shards.slack(&name))).into()
}

/// A machine that formats a node and a matchmaker in each life, and stays up.
struct Machine;

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me = ctx.my_ip().to_string();
        let mut ips = ctx.topology().all_process_ips().clone();
        ips.push(me.clone());
        ips.sort();
        ips.dedup();
        let config = config(&ips);
        let rank = ips.iter().position(|ip| *ip == me).expect("a rank") as u64;
        let again = ctx.state().get::<bool>(&format!("runs:{me}")).is_some();
        let id = if again { NEW } else { rank };
        if again {
            shard::lose_node(&config, NodeId(rank), host);
            shard::lose_matchmaker(&config, MatchmakerId(rank));
            ctx.state().publish("after the loss", slack(ctx));
        } else if rank == 0 {
            shard::declare_first(&config, host);
        }

        let store = StoreConfig::small();
        let disk = ctx.storage().clone();
        let node = journal_id(JOURNAL, StoreKind::Node, id);
        let first = Config::new(NodeId(id), JOURNAL);
        NodeStore::format(disk.clone(), "node", node, store.clone(), first).await?;
        let mut nodes = NodeStore::new(
            disk.clone(),
            "node",
            node,
            store.clone(),
            &SharedDisk::default(),
        );
        nodes.load().await?;
        let matchmaker = journal_id(JOURNAL, StoreKind::Matchmaker, id);
        MatchmakerStore::format(disk, "matchmaker", matchmaker, store).await?;
        if again {
            ctx.state().publish("with the new stores", slack(ctx));
            let new = MatchmakerId(id);
            shard::join_matchmaker(&config, new, at(&me, "matchmaker"), host);
            ctx.state().publish("with the new matchmaker", slack(ctx));
            ctx.state().publish("done", true);
        }
        ctx.state().publish(&format!("runs:{me}"), true);
        ctx.shutdown().cancelled().await;
        Ok(())
    }
}

/// Takes the disk of the first machine once every machine runs.
struct Wipe;

#[async_trait]
impl FaultInjector for Wipe {
    fn name(&self) -> &'static str {
        "wipe"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let ips = ctx.process_ips();
        for ip in &ips {
            wait_for(ctx.state(), ctx.time(), &format!("runs:{ip}")).await?;
        }
        let first = ips.iter().min().expect("a machine");
        ctx.reboot(first, RebootKind::CrashAndWipe)
    }
}

struct Judge;

#[async_trait]
impl Workload for Judge {
    fn name(&self) -> &'static str {
        "judge"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        wait_for(ctx.state(), ctx.time(), "done").await?;
        // Two members of three are left, and three matchmakers of four.
        let expected = |pool: usize| -> Slack {
            [
                (shard::nodes(JOURNAL), Some(0)),
                (
                    shard::matchmakers(JOURNAL, MatchmakerGeneration(0)),
                    Some(0),
                ),
                (shard::matchmaker_pool(JOURNAL), Some(pool)),
            ]
            .into()
        };
        for (step, pool) in [
            ("after the loss", 0),
            ("with the new stores", 0),
            ("with the new matchmaker", 1),
        ] {
            let read: Option<Slack> = ctx.state().get(step);
            if read != Some(expected(pool)) {
                return Err(SimulationError::InvalidState(format!(
                    "{step}: the shards can lose {read:?}, expected {:?}",
                    expected(pool)
                )));
            }
        }
        Ok(())
    }
}

#[test]
fn a_new_store_is_no_copy_of_the_lost_one_on_its_machine() {
    let report = SimulationBuilder::new()
        .processes(MACHINES, || Box::new(Machine))
        .workload_factory(|| Box::new(Judge))
        .fault_factory(|| Box::new(Wipe))
        .chaos_duration(Duration::from_secs(30))
        .set_iterations(SEEDS)
        .run()
        .expect("a valid simulation");
    assert_eq!(report.failed_runs, 0, "{:?}", report.failure_causes);
}
