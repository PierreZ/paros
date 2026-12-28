//! A leader on a hard disk beats while it waits for the disk, and a follower
//! answers, under moonpool-sim.
//!
//! A hard disk makes about 120 operations each second, and one call of a store
//! is many of them: a commit, or a scrub that reads one small batch after the
//! other. Such a call outlasts the election timeout of the followers, and the
//! node is one task, which waits for it. So the leader repeats its beat meanwhile
//! (`Tunables::repeated_beats`), and a follower repeats its last answer: a leader
//! that misses the answers of a member reports it silent, and the controller
//! replaces it.
//!
//! The run has no fault: only the disks are slow. A program writes one record
//! after the other for a minute. The judge stands at the network of each node:
//! from its first beat at a ballot until it leaves that ballot, a leader must not
//! be silent for half of the shortest election timeout. It leaves the ballot when
//! it asks for a new round, or when it hears a ballot of another node: that last
//! silence counts too, since it is the one that can cost the journal. The control
//! is a leader that repeats no beat: the judge is red on every seed. A second
//! judge stands there for the followers: between two answers at one ballot, a
//! follower must not be silent for the shortest election timeout, which is the
//! least window in which a leader counts the answers. Its control is a
//! follower that repeats no answer.
//!
//! The judge does not count the leaders: a node that just won has no beat to
//! repeat yet, and another node may win then (L37 of
//! `docs/design/known-limits.md`). It is strict for a leader that resigns: no
//! packet says so, and its silence is red.

use std::io;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{self, Either};
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::{
    Chaos, ChaosMode, Process, SimContext, SimProviders, SimTimeProvider, SimulationBuilder,
    SimulationError, SimulationReport, SimulationResult, StorageConfiguration, TimeProvider,
    Workload,
};
use paros_consensus::contract::message::Message;
use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_consensus::matchmaker::ToMatchmaker;
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{Ballot, NodeId, Value};
use paros_journal::config::{Address, JournalConfig, Tunables};
use paros_journal::handle::{CallError, Handle};
use paros_journal::numbers::NoMetrics;
use paros_journal::ports::Network;
use paros_journal::task::{run_matchmaker, run_node};
use paros_journal::wire::Packet;
use paros_journal_moonpool::storage::{JournalConfig as StoreConfig, StoreKind, journal_id};
use paros_journal_moonpool::{
    Bounded, JournalRpc, MatchmakerStore, MoonpoolClock, MoonpoolRandom, NodeStore, SharedDisk,
    address, rpc_config,
};

const JOURNAL: JournalId = JournalId(1);

/// The machines of the journal, each with one node and one matchmaker.
const MACHINES: u64 = 3;

/// The operations that a hard disk makes in one second.
const HARD_DISK: u64 = 120;

/// The time that the program writes.
const WRITES: Duration = Duration::from_mins(1);

/// The records that it writes at least: a run with no leader has no beat to
/// judge.
const WRITTEN: u64 = 30;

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

/// The nodes that a run judges. No node repeats anything in a control, so each
/// control judges one kind only: it shows that this judge alone is red.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Judges {
    Both,
    Leaders,
    Followers,
}

/// The network of a node, with the judges of its beats and its answers.
struct Judged<N> {
    network: N,
    time: SimTimeProvider,
    longest: Duration,
    /// The highest ballot that the node used or heard, and when it beat last
    /// there, if it leads at it.
    seen: Mutex<(Ballot, Option<Duration>)>,
    /// The ballot of the last answer to a beat of the node, and when it left.
    answered: Mutex<(Ballot, Duration)>,
    judges: Judges,
}

impl<N> Judged<N> {
    /// The node answers a beat of `ballot`: it was not silent for too long since
    /// its last answer there. A silence that no later answer at that ballot ends
    /// is not judged here: the follower may have no leader then.
    fn judge_answer(&self, ballot: Ballot) {
        if self.judges == Judges::Leaders {
            return;
        }
        let now = self.time.now();
        let mut answered = self.answered.lock().expect("no judge panics but this one");
        let (last, at) = std::mem::replace(&mut *answered, (ballot, now));
        let silent = now.saturating_sub(at);
        assert!(
            last != ballot || silent < self.longest * 2,
            "a follower was silent for {silent:?} at {ballot:?}"
        );
    }

    /// The node beats at `ballot`, or it leaves a lower one for it: it was not
    /// silent for too long until now.
    fn judge(&self, ballot: Ballot, beats: bool) {
        if self.judges == Judges::Followers {
            return;
        }
        let now = self.time.now();
        let mut seen = self.seen.lock().expect("no judge panics but this one");
        let (led, at) = *seen;
        // A move of a leader asks at the next step of its ballot, and the
        // leader beats at the step before until then.
        let same = (ballot.round, ballot.node) == (led.round, led.node);
        if ballot < led || (same && !beats) {
            return;
        }
        if let Some(at) = at {
            let silent = now.saturating_sub(at);
            assert!(
                silent < self.longest,
                "a leader was silent for {silent:?} at {led:?}, until {ballot:?}"
            );
        }
        *seen = (ballot, beats.then_some(now));
    }
}

impl<N: Network> Network for Judged<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        match &packet {
            Packet::Peer {
                message: Message::Heartbeat { ballot, .. },
                ..
            } => self.judge(*ballot, true),
            Packet::Peer {
                message: Message::HeartbeatAck { ballot, .. },
                ..
            } => self.judge_answer(*ballot),
            Packet::ToMatchmaker {
                request: ToMatchmaker::Match(request),
                ..
            } => self.judge(request.ballot, false),
            _ => {}
        }
        self.network.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        let packet = self.network.receive().await?;
        if let Packet::Peer {
            message: Message::Heartbeat { ballot, .. } | Message::Prepare { ballot, .. },
            ..
        } = &packet
        {
            self.judge(*ballot, false);
        }
        Ok(packet)
    }

    fn host(&self, address: &Address) -> String {
        self.network.host(address)
    }
}

/// One machine: one slow disk, with a node and a matchmaker.
struct Machine {
    repeated: u64,
    judges: Judges,
}

impl Machine {
    async fn tasks(
        &self,
        ctx: &SimContext,
        rpc: &JournalRpc<SimProviders>,
        n: u64,
    ) -> io::Result<()> {
        let config = config(self.repeated);
        let limit = config.tunables.storage_timeout;
        let disk = Bounded::new(ctx.storage().clone(), ctx.time().clone(), limit);
        let clock = || MoonpoolClock(ctx.time().clone());
        let store = StoreConfig::small();
        let id = journal_id(JOURNAL, StoreKind::Node, n);
        let first = config.node_config(NodeId(n));
        NodeStore::format(disk.clone(), "node", id, store.clone(), first).await?;
        let shortest = u32::try_from(config.tunables.election_ticks.0).expect("a few ticks");
        let node = run_node(
            &config,
            NodeId(n),
            NodeStore::new(
                disk.clone(),
                "node",
                id,
                store.clone(),
                &SharedDisk::default(),
            ),
            Judged {
                network: rpc.network(&config, &config.nodes[&NodeId(n)])?,
                time: ctx.time().clone(),
                longest: config.tunables.tick * shortest / 2,
                seen: Mutex::default(),
                answered: Mutex::default(),
                judges: self.judges,
            },
            clock(),
            MoonpoolRandom(ctx.random().clone()),
            NoMetrics,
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
        let runtime = rpc_config(&config(self.repeated), RpcConfig::default());
        let at = socket(n).to_string();
        let listening = RpcDriver::listen(ctx.providers().clone(), &at, runtime.clone());
        let (driver, rpc) = listening.await.map_err(failed)?;
        let rpc = JournalRpc::register(&rpc, &runtime).map_err(failed)?;
        moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => Ok(()),
            error = driver.run() => panic!("the runtime of machine {n} stopped: {error}"),
            stopped = self.tasks(ctx, &rpc, n) => panic!("machine {n} stopped: {stopped:?}"),
        }
    }
}

/// Writes to the journal.
struct Program {
    repeated: u64,
}

impl Program {
    /// Writes one record after the other, and never ends. `written` counts
    /// them.
    async fn writes(
        &self,
        ctx: &SimContext,
        rpc: &JournalRpc<SimProviders>,
        written: &AtomicU64,
    ) -> io::Error {
        let config = config(self.repeated);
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
                let record = vec![Value::from(b"a record".to_vec())];
                match handle.write(WRITER, Seq(seq), record).await {
                    Ok(_) => {
                        seq += 1;
                        written.store(seq, Ordering::Relaxed);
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
        let runtime = rpc_config(&config(self.repeated), RpcConfig::default());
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
        let written = written.into_inner();
        if written < WRITTEN {
            return Err(failed(format!("only {written} records in {WRITES:?}")));
        }
        Ok(())
    }
}

/// Runs the journal on hard disks that never fail.
fn run(repeated: u64, judges: Judges, seeds: usize) -> SimulationReport {
    SimulationBuilder::new()
        .processes(3, move || Box::new(Machine { repeated, judges }))
        .workload(Program { repeated })
        .enable_chaos([Chaos::Storage(ChaosMode::Random)])
        .tune_storage_chaos(|disk| {
            *disk = StorageConfiguration {
                iops: HARD_DISK,
                ..StorageConfiguration::default()
            };
        })
        .set_iterations(seeds)
        .run()
        .expect("the simulation is configured")
}

#[test]
fn a_node_beats_or_answers_while_it_waits_for_a_hard_disk() {
    let report = run(Tunables::DEFAULT.repeated_beats, Judges::Both, 10);
    let red = &report.failure_causes;
    assert!(report.seeds_failing.is_empty(), "{red:?}");
}

/// The control: a leader that is silent while it waits for its disk.
#[test]
fn a_leader_that_repeats_no_beat_is_silent() {
    let report = run(0, Judges::Leaders, 5);
    assert_eq!(report.seeds_failing.len(), 5, "every seed is red");
    for (seed, cause) in &report.failure_causes {
        assert!(cause.contains("a leader was silent"), "{seed}: {cause}");
    }
}

/// The control: a follower that is silent while it waits for its disk.
#[test]
fn a_follower_that_repeats_no_answer_is_silent() {
    let report = run(0, Judges::Followers, 5);
    assert_eq!(report.seeds_failing.len(), 5, "every seed is red");
    for (seed, cause) in &report.failure_causes {
        assert!(cause.contains("a follower was silent"), "{seed}: {cause}");
    }
}
