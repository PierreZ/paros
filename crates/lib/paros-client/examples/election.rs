//! Three machines elect a leader on one journal, under moonpool-sim.
//!
//! Each machine runs a node and a matchmaker of the journal, a register in
//! memory for the beats of the candidates, and one candidate. The journal has many writers, so each candidate writes to it.
//! A candidate waits for its turn, leads for five seconds and leaves: two of
//! them resign, and the next one leads at once. The other one stops without a
//! word, and the next one leads after the timeout. A program on a fourth
//! machine asks who leads, and is no candidate.
//!
//! Run it with `cargo run -p paros-client --example election`.

use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{self, Either};
use moonpool_rpc::{AccessClass, RpcConfig, RpcDriver, RpcHandle};
use moonpool_sim::{
    Process, RandomProvider, SimContext, SimProviders, SimulationBuilder, SimulationError,
    SimulationResult, TimeProvider, Workload,
};
use paros_client::election::register::Register;
use paros_client::election::{Config, Error, RpcRegisters};
use paros_client::{CellId, Election, JournalHandle, JournalId, JournalReceiver};
use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::JournalConfig;
use paros_journal::handle::Handle;
use paros_journal::numbers::NoMetrics;
use paros_journal::task::{run_matchmaker, run_node};
use paros_journal_moonpool::storage::{JournalConfig as StoreConfig, StoreKind, journal_id};
use paros_journal_moonpool::{
    Bounded, JournalRpc, MatchmakerStore, MoonpoolClock, MoonpoolRandom, NodeStore, SharedDisk,
    address, rpc_config,
};
use paros_protocol::{Beat, REGISTER};

const CELL: CellId = CellId(1);
const JOURNAL: JournalId = JournalId(1);

/// How long each leader leads.
const REIGN: Duration = Duration::from_secs(5);

/// The machine that stops without a word.
const SILENT: u8 = 2;

fn failed(error: impl std::fmt::Debug) -> SimulationError {
    SimulationError::InvalidState(format!("{error:?}"))
}

/// Machine `n`, from 1 to 3.
fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

/// The journal of the election: node `n` and matchmaker `n` on machine `n`.
/// In a cell, the plan books it.
fn journal() -> JournalConfig {
    let on = |n: u8, name: &str| address(socket(n), &format!("{name}-{n}"));
    JournalConfig::new(
        JOURNAL,
        (1..=3).map(|n| (NodeId(n.into()), on(n, "node"))),
        (1..=3).map(|n| (MatchmakerId(n.into()), on(n, "matchmaker"))),
    )
}

/// The runtime of the process at `me`.
async fn listen(
    ctx: &SimContext,
    me: SocketAddr,
) -> SimulationResult<(
    RpcDriver<SimProviders>,
    RpcHandle<SimProviders>,
    JournalRpc<SimProviders>,
)> {
    let config = rpc_config(&journal(), RpcConfig::default());
    let providers = ctx.providers().clone();
    let listening = RpcDriver::listen(providers, &me.to_string(), config.clone()).await;
    let (driver, rpc) = listening.map_err(failed)?;
    let journals = JournalRpc::register(&rpc, &config).map_err(failed)?;
    Ok((driver, rpc, journals))
}

/// The registers of the election: one on each machine of the journal.
fn registers(rpc: &RpcHandle<SimProviders>) -> RpcRegisters<SimProviders> {
    let call = journal().tunables.call_timeout;
    RpcRegisters::new(rpc.clone(), (CELL, JOURNAL), (1..=3).map(socket), call)
}

/// The register of this machine. It is new at each start of the machine.
async fn answer_beats(ctx: &SimContext, rpc: &RpcHandle<SimProviders>) -> SimulationResult<()> {
    let served = rpc.register_well_known::<Beat>(REGISTER, AccessClass::Public);
    let (_, mut beats) = served.map_err(failed)?;
    let mut register = Register::new(ctx.random().random());
    while let Some(asked) = beats.recv().await {
        asked
            .reply
            .send(&register.answer(Some(CELL), &asked.request));
    }
    Err(failed("the network stopped"))
}

/// A handle on the journal, from the process at `me`. A user of a cell gets
/// one from `Namespace::open`.
fn open(
    ctx: &SimContext,
    journals: &JournalRpc<SimProviders>,
    me: SocketAddr,
) -> SimulationResult<(JournalHandle<SimProviders>, JournalReceiver<SimProviders>)> {
    let me = address(me, "client");
    let network = journals.network(&journal(), &me).map_err(failed)?;
    let clock = MoonpoolClock(ctx.time().clone());
    let random = MoonpoolRandom(ctx.random().clone());
    let (handle, receiver) = Handle::new(journal(), me, network, clock, &random);
    Ok((handle, receiver.into()))
}

/// The candidate of machine `n`: it leads once.
async fn candidate(
    ctx: &SimContext,
    n: u8,
    rpc: &RpcHandle<SimProviders>,
    journal: &JournalHandle<SimProviders>,
) -> Result<(), Error> {
    let my_address = socket(n).to_string().into_bytes();
    let mut election = Election::new(
        ctx.providers().clone(),
        journal,
        registers(rpc),
        my_address,
        Config::DEFAULT,
    );
    let mut term = election.lead().await?;
    let lease = term.lease();
    println!("machine {n} leads, term {}", term.number().0.0);
    let work = async {
        let end = ctx.time().now() + REIGN;
        while ctx.time().now() < end {
            // A leader asks its lease before each step: it can be stopped
            // for a while between two of them.
            assert!(lease.held(), "`lost` keeps the lease beside the work");
            let _ = ctx.time().sleep(Duration::from_millis(500)).await;
        }
    };
    let worked = match future::select(pin!(term.lost()), pin!(work)).await {
        Either::Left((lost, _)) => {
            println!("machine {n} lost its term: {:?}", lost?);
            false
        }
        Either::Right(((), _)) => true,
    };
    assert!(worked, "no fault is on, so a leader keeps its turn");
    if n == SILENT {
        println!("machine {n} stops without a word");
    } else {
        term.resign().await?;
        assert!(!lease.held(), "a leader that resigned has no lease");
        println!("machine {n} resigns");
    }
    Ok(())
}

struct Machine;

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let n = (1..=3)
            .find(|n| socket(*n).ip().to_string() == ctx.my_ip())
            .ok_or_else(|| failed("a machine outside the journal"))?;
        let config = journal();
        let (driver, rpc, journals) = listen(ctx, socket(n)).await?;
        let (node, matchmaker) = (NodeId(n.into()), MatchmakerId(n.into()));
        let network = |at| journals.network(&config, at).map_err(failed);
        let node_network = network(&config.nodes[&node])?;
        let matchmaker_network = network(&config.matchmakers[&matchmaker])?;

        // The machine boots once, so it formats its two stores here.
        let limit = config.tunables.storage_timeout;
        let disk = Bounded::new(ctx.storage().clone(), ctx.time().clone(), limit);
        let small = StoreConfig::small();
        let id = |kind| journal_id(JOURNAL, kind, n.into());
        let (nodes, matchmakers) = (id(StoreKind::Node), id(StoreKind::Matchmaker));
        let first = config.node_config(node);
        NodeStore::format(disk.clone(), "node", nodes, small.clone(), first)
            .await
            .map_err(failed)?;
        MatchmakerStore::format(disk.clone(), "matchmaker", matchmakers, small.clone())
            .await
            .map_err(failed)?;
        let node_disk = NodeStore::new(
            disk.clone(),
            "node",
            nodes,
            small.clone(),
            &SharedDisk::default(),
        );
        let matchmaker_disk = MatchmakerStore::new(disk, "matchmaker", matchmakers, small);
        let clock = MoonpoolClock(ctx.time().clone());
        let random = MoonpoolRandom(ctx.random().clone());
        let tasks = future::join(
            run_node(
                &config,
                node,
                node_disk,
                node_network,
                clock.clone(),
                random,
                NoMetrics,
            ),
            run_matchmaker(
                &config,
                matchmaker,
                matchmaker_disk,
                matchmaker_network,
                clock,
            ),
        );

        let (handle, receiver) = open(ctx, &journals, socket(n))?;
        let elect = async {
            candidate(ctx, n, &rpc, &handle).await.map_err(failed)?;
            // The tasks of the journal go on after the candidate.
            future::pending::<SimulationResult<()>>().await
        };
        moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => Ok(()),
            error = driver.run() => Err(failed(error)),
            error = receiver.run() => Err(failed(error)),
            _ = tasks => Err(failed("a task of the journal stopped")),
            ended = answer_beats(ctx, &rpc) => ended,
            ended = elect => ended,
        }
    }
}

/// The program that asks who leads.
struct Observer;

#[async_trait]
impl Workload for Observer {
    fn name(&self) -> &'static str {
        "observer"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me: SocketAddr = format!("{}:6000", ctx.my_ip()).parse().map_err(failed)?;
        let (driver, rpc, journals) = listen(ctx, me).await?;
        let (handle, receiver) = open(ctx, &journals, me)?;
        moonpool_sim::select! {
            error = driver.run() => Err(failed(error)),
            error = receiver.run() => Err(failed(error)),
            seen = three_leaders(ctx, &rpc, &handle) => seen.map_err(failed),
        }
    }
}

/// Watches the election until three machines led.
async fn three_leaders(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    journal: &JournalHandle<SimProviders>,
) -> Result<(), Error> {
    let providers = ctx.providers().clone();
    let mut election = Election::new(
        providers,
        journal,
        registers(rpc),
        Vec::new(),
        Config::DEFAULT,
    );
    let mut seen = Vec::new();
    while seen.len() < 3 {
        let leader = match election.leader().await {
            // The first calls can come before the journal has a leader.
            Err(Error::NoAnswer) => None,
            leader => leader?,
        };
        if let Some(leader) = leader
            && seen.last().is_none_or(|(term, _)| *term != leader.term)
        {
            let address = String::from_utf8(leader.data).expect("an address");
            println!("the observer sees {address} lead");
            seen.push((leader.term, address));
        }
        let _ = ctx.time().sleep(Duration::from_millis(500)).await;
    }
    assert!(seen.is_sorted(), "a new leader has a higher term");
    let mut machines: Vec<_> = seen.into_iter().map(|(_, address)| address).collect();
    machines.sort();
    machines.dedup();
    assert_eq!(machines.len(), 3, "each machine led once");
    Ok(())
}

fn main() {
    let report = SimulationBuilder::new()
        .processes(3, || Box::new(Machine))
        .workload(Observer)
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty(),
        "a seed failed: {:?}",
        report.failure_causes
    );
}
