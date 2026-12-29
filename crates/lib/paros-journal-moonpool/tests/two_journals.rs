//! Two journals on the same three machines, under moonpool-sim.
//!
//! Each machine has one moonpool-rpc runtime and one disk. They carry a
//! node and a matchmaker of each journal. The two journals use the same
//! sockets, the same task names, the same node ids and the same writer, so
//! only the journal id tells their packets apart. A program on a fourth
//! machine writes to both at the same time, and one machine crashes while
//! the writes run.
//!
//! What the test judges on every seed:
//!
//! - **Routing** ([`Ledger::receive`]): a task or a handle takes a packet
//!   only if its own journal sent that packet to its address, and at most
//!   as many times as the journal sent it.
//! - **Records** ([`written_and_read`]): each journal holds exactly the
//!   records that the program wrote to it, in order.
//! - **Crash** ([`Program::crashed_once`]): one machine crashed while the
//!   writes ran, and it booted again.
//! - **Settled** ([`settled`]): after the crash, every node and every
//!   matchmaker of both journals answers, and each journal has one leader
//!   that every node follows and that hears every node.
//! - **Traffic** ([`Program::traffic`]): the runtime of the program counts the
//!   bytes of the packets that the program sent. It counts at least the ones
//!   that the program took, and at most the ones that were sent to it.
//!
//! [`Plant`] is the control of each judge: a mistake that the judge must
//! find on every seed. The fault levels are in `crates/sim/journal-sim`.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt as _;
use futures::future::{self, Either};
use moonpool_journal::JournalId as StoreId;
use moonpool_rpc::protocol::request_envelope_len;
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::{
    Process, RandomProvider, RebootKind, SimContext, SimFaultEvent, SimProviders,
    SimStorageProvider, SimTimeProvider, SimulationBuilder, SimulationError, SimulationReport,
    SimulationResult, StateHandle, TimeProvider, Workload,
};
use paros_consensus::contract::feedback::{MatchmakerFeedback, NodeFeedback};
use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value};
use paros_journal::config::{Address, JournalConfig};
use paros_journal::handle::{CallError, Handle};
use paros_journal::numbers::NoMetrics;
use paros_journal::ports::Network;
use paros_journal::task::{run_matchmaker, run_node};
use paros_journal::wire::{Feedback, Packet};
use paros_journal_moonpool::methods::{Envelope, encode};
use paros_journal_moonpool::storage::{JournalConfig as StoreConfig, StoreKind, journal_id};
use paros_journal_moonpool::{
    Bounded, JournalRpc, MatchmakerStore, MoonpoolClock, MoonpoolRandom, NodeStore, RpcNetwork,
    SharedDisk, Traffic, address, rpc_config,
};
use prost::Message as _;

/// The two journals.
const JOURNALS: [JournalId; 2] = [JournalId(1), JournalId(2)];

/// The machines that carry them: the processes `10.0.1.1` to `10.0.1.3`.
const MACHINES: u64 = 3;

/// The records that the program writes to each journal, one write each.
const RECORDS: u64 = 12;

/// The writes that the program makes in all.
const WRITES: u64 = RECORDS * JOURNALS.len() as u64;

/// The seeds of the run with no planted mistake.
const SEEDS: usize = 20;

/// The seeds of each control: its judge must find the mistake on every one.
const CONTROL_SEEDS: usize = 5;

/// How long both journals may take to settle after the last write.
const SETTLE: Duration = Duration::from_secs(10);

/// A mistake that one judge must find.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Plant {
    /// Node 1 of journal 1 sends its packets under the id of journal 2:
    /// the judge of the routing.
    Misrouted,
    /// The program writes one record of journal 1 to journal 2: the judge
    /// of the records.
    MixedRecord,
    /// No machine crashes: the judge of the crash.
    NoCrash,
    /// The machine crashes after the last write: the judge of the crash.
    LateCrash,
    /// The machine that crashed stays down: the judge of the crash.
    StaysDown,
    /// The machine that crashed starts no task of journal 2 when it boots
    /// again: the judge of the settled journals.
    HalfBoot,
    /// The program sends a packet that the ledger does not see: the judge of
    /// the traffic.
    Unseen,
    /// Packets come in that nobody sent, as the ledger says: the same judge.
    Uninvited,
}

/// The socket of the runtime of machine `n`, from 1.
fn socket(n: u64) -> SocketAddr {
    format!("10.0.1.{n}:4500")
        .parse()
        .expect("a socket address")
}

/// The configuration of `journal`: on each machine `n`, node `n` and
/// matchmaker `n`. The two journals differ in their id only.
fn config(journal: JournalId) -> JournalConfig {
    let machines = 1..=MACHINES;
    JournalConfig::new(
        journal,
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

/// The socket of the runtime that carries the task at `address`.
fn runtime(address: &Address) -> String {
    let (socket, _) = address.0.split_once('/').expect("ip:port/task");
    socket.to_owned()
}

/// The configuration of a runtime that carries both journals.
fn runtime_config() -> RpcConfig {
    JOURNALS
        .into_iter()
        .fold(RpcConfig::default(), |base, journal| {
            rpc_config(&config(journal), base)
        })
}

/// Record `n` of `journal`.
fn record(journal: JournalId, n: u64) -> Value {
    Value::from(format!("record {n} of journal {}", journal.0).into_bytes())
}

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// A packet on its way: its journal, its address and its bytes.
type Sent = (u64, String, Vec<u8>);

/// What the test knows outside the machines, for one seed.
#[derive(Default)]
struct Observed {
    /// The packets that each journal sent and that no one took yet.
    sent: BTreeMap<Sent, usize>,
    /// The bytes that each runtime sent, and the ones that its tasks took.
    traffic: BTreeMap<String, Traffic>,
    /// The bytes that all the runtimes sent to each one.
    addressed: BTreeMap<String, u64>,
    /// The boots of each machine.
    boots: BTreeMap<u64, u32>,
    /// The machines whose stores are formatted.
    formatted: Vec<u64>,
    /// The machine that must crash now.
    victim: Option<u64>,
    /// The writes that the two journals acknowledged.
    acked: u64,
    /// The value of `acked` when the machine crashed.
    acked_at_crash: Option<u64>,
}

/// The [`Observed`] of one seed, shared by the machines and the program.
///
/// A lost packet stays in `sent`, so the judge of the routing does not see
/// a misrouted packet that is equal, byte for byte, to a packet that the
/// other journal sent to the same task name and lost.
#[derive(Clone, Default)]
struct Ledger(Arc<Mutex<Observed>>);

impl Ledger {
    /// The ledger of the seed of `state`.
    fn of(state: &StateHandle) -> Self {
        const KEY: &str = "two journals";
        state.get(KEY).unwrap_or_else(|| {
            let ledger = Self::default();
            state.publish(KEY, ledger.clone());
            ledger
        })
    }

    fn lock(&self) -> MutexGuard<'_, Observed> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The runtime at `me` sent `packet` of `journal` to `to`.
    fn carried(&self, me: &Address, journal: JournalId, to: &Address, packet: &Packet) {
        let bytes = Self::bytes(journal, to, packet);
        let mut observed = self.lock();
        observed.traffic.entry(runtime(me)).or_default().sent += bytes;
        *observed.addressed.entry(runtime(to)).or_default() += bytes;
    }

    /// The task at `me` took `packet` of `journal`.
    fn took(&self, me: &Address, journal: JournalId, packet: &Packet) {
        let bytes = Self::bytes(journal, me, packet);
        let mut observed = self.lock();
        observed.traffic.entry(runtime(me)).or_default().received += bytes;
    }

    /// The size of the request that brings `packet` of `journal` to `to`.
    fn bytes(journal: JournalId, to: &Address, packet: &Packet) -> u64 {
        let (_, target) = to.0.split_once('/').expect("ip:port/task");
        let envelope = Envelope {
            journal: journal.0,
            target: target.to_owned(),
            body: encode(packet).expect("a packet encodes"),
        };
        request_envelope_len(envelope.encoded_len()) as u64
    }

    /// `journal` sends `packet` to `to`.
    fn send(&self, journal: JournalId, to: &Address, packet: &Packet) {
        let bytes = encode(packet).expect("a packet encodes");
        *self
            .lock()
            .sent
            .entry((journal.0, to.0.clone(), bytes))
            .or_default() += 1;
    }

    /// The judge of the routing: the task of `journal` at `me` takes
    /// `packet`, which its journal must have sent there. The network
    /// delivers a packet at most once, so each send allows one receive.
    ///
    /// # Errors
    ///
    /// The journal did not send this packet to `me`. The error stops the
    /// task or the handle, which fails the seed.
    fn receive(&self, journal: JournalId, me: &Address, packet: &Packet) -> io::Result<()> {
        let bytes = encode(packet).map_err(io::Error::other)?;
        let sent = &mut self.lock().sent;
        let key = (journal.0, me.0.clone(), bytes);
        let Some(left) = sent.get_mut(&key) else {
            return Err(io::Error::other(format!(
                "routing: {me} of journal {} took a packet that its journal did not send: \
                 {packet:?}",
                journal.0
            )));
        };
        *left -= 1;
        if *left == 0 {
            sent.remove(&key);
        }
        Ok(())
    }
}

/// The network of one task or handle, under the judge of the routing.
struct Judged {
    journal: JournalId,
    me: Address,
    inner: RpcNetwork<SimProviders>,
    /// [`Plant::Misrouted`]: the network of the other journal, which
    /// carries what this one sends.
    misrouted: Option<RpcNetwork<SimProviders>>,
    ledger: Ledger,
}

impl Judged {
    fn new(
        rpc: &JournalRpc<SimProviders>,
        config: &JournalConfig,
        me: &Address,
        ledger: &Ledger,
    ) -> io::Result<Self> {
        Ok(Self {
            journal: config.journal,
            me: me.clone(),
            inner: rpc.network(config, me)?,
            misrouted: None,
            ledger: ledger.clone(),
        })
    }
}

impl Network for Judged {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        self.ledger.send(self.journal, to, &packet);
        let network = self.misrouted.as_ref().unwrap_or(&self.inner);
        network.send(to, packet.clone()).await?;
        self.ledger.carried(&self.me, self.journal, to, &packet);
        Ok(())
    }

    async fn receive(&self) -> io::Result<Packet> {
        let packet = self.inner.receive().await?;
        self.ledger.receive(self.journal, &self.me, &packet)?;
        self.ledger.took(&self.me, self.journal, &packet);
        Ok(packet)
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}

/// The stores of the node and the matchmaker of one journal, on the disk of
/// one machine: the provider, and the directory and the id of each store.
struct Disk {
    provider: Bounded<SimStorageProvider, SimTimeProvider>,
    node: (String, StoreId),
    matchmaker: (String, StoreId),
}

impl Disk {
    fn new(ctx: &SimContext, config: &JournalConfig, n: u64) -> Self {
        let journal = config.journal;
        Self {
            provider: Bounded::new(
                ctx.storage().clone(),
                ctx.time().clone(),
                config.tunables.storage_timeout,
            ),
            node: (
                format!("journal-{}/node-{n}", journal.0),
                journal_id(journal, StoreKind::Node, n),
            ),
            matchmaker: (
                format!("journal-{}/matchmaker-{n}", journal.0),
                journal_id(journal, StoreKind::Matchmaker, n),
            ),
        }
    }

    /// Formats both stores.
    async fn format(self, node: paros_consensus::Config) -> io::Result<()> {
        let store = StoreConfig::small();
        let (dir, id) = self.node;
        NodeStore::format(self.provider.clone(), &dir, id, store.clone(), node).await?;
        let (dir, id) = self.matchmaker;
        MatchmakerStore::format(self.provider, &dir, id, store).await
    }
}

/// One machine: one runtime and one disk, with a node and a matchmaker of
/// each journal.
struct Machine {
    plant: Option<Plant>,
}

impl Machine {
    /// Runs the tasks of `journal` on machine `n`, until one stops.
    async fn tasks(
        &self,
        ctx: &SimContext,
        rpc: &JournalRpc<SimProviders>,
        journal: JournalId,
        n: u64,
    ) -> io::Result<()> {
        let config = config(journal);
        let ledger = Ledger::of(ctx.state());
        let (node, matchmaker) = (NodeId(n), MatchmakerId(n));
        let mut node_network = Judged::new(rpc, &config, &config.nodes[&node], &ledger)?;
        let matchmaker_network =
            Judged::new(rpc, &config, &config.matchmakers[&matchmaker], &ledger)?;
        if self.plant == Some(Plant::Misrouted) && journal == JOURNALS[0] && n == 1 {
            let sender = address(socket(n), "misrouted");
            node_network.misrouted = Some(rpc.network(&self::config(JOURNALS[1]), &sender)?);
        }
        let disk = Disk::new(ctx, &config, n);
        let store = StoreConfig::small();
        let (dir, id) = disk.node;
        let node_store = NodeStore::new(
            disk.provider.clone(),
            &dir,
            id,
            store.clone(),
            &SharedDisk::default(),
        );
        let (dir, id) = disk.matchmaker;
        let matchmaker_store = MatchmakerStore::new(disk.provider, &dir, id, store);
        let node = run_node(
            &config,
            node,
            node_store,
            node_network,
            MoonpoolClock(ctx.time().clone()),
            MoonpoolRandom(ctx.random().clone()),
            NoMetrics,
        );
        let matchmaker = run_matchmaker(
            &config,
            matchmaker,
            matchmaker_store,
            matchmaker_network,
            MoonpoolClock(ctx.time().clone()),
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
        let ledger = Ledger::of(ctx.state());
        let n = (1..=MACHINES)
            .find(|n| socket(*n).ip().to_string() == ctx.my_ip())
            .expect("a machine of the journals");
        *ledger.lock().boots.entry(n).or_default() += 1;
        let first = ledger.lock().boots[&n] == 1;
        let runtime = runtime_config();
        let (driver, rpc) = RpcDriver::listen(
            ctx.providers().clone(),
            &socket(n).to_string(),
            runtime.clone(),
        )
        .await
        .map_err(failed)?;
        let rpc = JournalRpc::register(&rpc, &runtime).map_err(failed)?;
        let work = async {
            // A program formats a store once. A format that the crash cut
            // is done again from the start.
            if !ledger.lock().formatted.contains(&n) {
                for journal in JOURNALS {
                    let config = config(journal);
                    let node = config.node_config(NodeId(n));
                    Disk::new(ctx, &config, n).format(node).await?;
                }
                ledger.lock().formatted.push(n);
            }
            let one = Box::pin(self.tasks(ctx, &rpc, JOURNALS[0], n));
            let two = async {
                if self.plant == Some(Plant::HalfBoot) && !first {
                    future::pending::<()>().await;
                }
                Box::pin(self.tasks(ctx, &rpc, JOURNALS[1], n)).await
            };
            future::try_join(one, two).await.map(drop)
        };
        let crash = async {
            let victim = loop {
                let victim = ledger.lock().victim;
                match victim {
                    Some(victim) => break victim,
                    None => ctx.time().sleep(Duration::from_millis(5)).await.ok(),
                };
            };
            if !first || victim != n {
                future::pending::<()>().await;
            }
            let down = if self.plant == Some(Plant::StaysDown) {
                Duration::from_hours(1)
            } else {
                Duration::from_millis(ctx.random().random_range(100..5_000))
            };
            {
                let mut observed = ledger.lock();
                observed.acked_at_crash = Some(observed.acked);
            }
            ctx.crash_self(RebootKind::Crash, Some(down))
                .expect("a machine crashes itself");
            future::pending::<()>().await;
        };
        moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => Ok(()),
            () = crash => Ok(()),
            error = driver.run() => panic!("the runtime of machine {n} stopped: {error}"),
            // moonpool fails a seed on a panic of a process, not on its error.
            stopped = work => panic!("the tasks of machine {n} stopped: {stopped:?}"),
        }
    }
}

type SimHandle = Handle<Judged, MoonpoolClock<SimTimeProvider>>;

/// Asks `call` until the journal answers: an unknown answer is asked again.
async fn until_answered<T, F: Future<Output = Result<T, CallError>>>(
    mut call: impl FnMut() -> F,
) -> SimulationResult<T> {
    loop {
        match call().await {
            Err(CallError::Unknown) => {}
            answer => return answer.map_err(|error| failed(format!("a call: {error:?}"))),
        }
    }
}

/// Writes the records of `journal`, then reads the whole journal: the judge
/// of the records. It calls `wrote` after each write that the journal
/// acknowledged.
async fn written_and_read(
    journal: JournalId,
    handle: &SimHandle,
    plant: Option<Plant>,
    wrote: impl Fn(),
) -> SimulationResult<()> {
    // The two journals have the same writer.
    let writer = LeaderUuid(41);
    until_answered(async || match handle.set_leader(Some(writer), None).await {
        // A set leader asked again may find itself already applied.
        Err(CallError::LeaderRefused(view)) if view.leader == Some(writer) => Ok(view),
        answer => answer,
    })
    .await?;
    for n in 0..RECORDS {
        let mixed = plant == Some(Plant::MixedRecord) && journal == JOURNALS[1] && n == 3;
        let from = if mixed { JOURNALS[0] } else { journal };
        until_answered(|| handle.write(writer, Seq(n), vec![record(from, n)])).await?;
        wrote();
    }
    let mut held = Vec::new();
    loop {
        let from = Seq(held.len() as u64);
        let page = until_answered(|| handle.read(from, usize::MAX)).await?;
        if page.records.is_empty() {
            break;
        }
        held.extend(page.records);
    }
    let expected: Vec<Value> = (0..RECORDS).map(|n| record(journal, n)).collect();
    if held != expected {
        let held: Vec<_> = held
            .iter()
            .map(|record| String::from_utf8_lossy(record.as_bytes()).into_owned())
            .collect();
        return Err(failed(format!(
            "records: journal {} holds other records than its own: {held:?}",
            journal.0
        )));
    }
    Ok(())
}

/// Did the journal settle? Every node and every matchmaker answered, every
/// node follows the ballot of the one leader, that leader has no recovery
/// open and heard every node, and every matchmaker serves.
fn is_settled(nodes: &[NodeFeedback], matchmakers: &[MatchmakerFeedback]) -> bool {
    let leaders: Vec<_> = nodes
        .iter()
        .filter_map(|node| node.leading.as_ref().map(|leading| (node.ballot, leading)))
        .collect();
    let [(ballot, leading)] = leaders[..] else {
        return false;
    };
    nodes.len() as u64 == MACHINES
        && matchmakers.len() as u64 == MACHINES
        && nodes.iter().all(|node| node.ballot == ballot)
        && leading.settled
        && leading.missed.is_empty()
        && matchmakers
            .iter()
            .all(|matchmaker| matchmaker.active && !matchmaker.lost)
}

/// The judge of the settled journals: asks every task of `config` for its
/// feedback, round after round, until one round shows a settled journal
/// ([`is_settled`]) or [`SETTLE`] passes.
async fn settled(
    ctx: &SimContext,
    config: &JournalConfig,
    network: Judged,
) -> SimulationResult<()> {
    let deadline = ctx.time().now() + SETTLE;
    let mut round = 0;
    let mut last = String::from("no round ended");
    while ctx.time().now() < deadline {
        round += 1;
        for to in config.nodes.values().chain(config.matchmakers.values()) {
            let ask = Packet::AskFeedback {
                reply_to: network.me.clone(),
                ask: round,
            };
            network.send(to, ask).await.map_err(failed)?;
        }
        let (mut nodes, mut matchmakers) = (Vec::new(), Vec::new());
        let answers = async {
            loop {
                match network.receive().await {
                    Ok(Packet::Feedback { ask, feedback }) if ask == round => match feedback {
                        Feedback::Node { node, .. } => nodes.push(*node),
                        Feedback::Matchmaker(matchmaker) => matchmakers.push(*matchmaker),
                        other => break failed(format!("a feedback: {other:?}")),
                    },
                    // The answer to an earlier round.
                    Ok(Packet::Feedback { .. }) => {}
                    other => break failed(format!("a packet for the judge: {other:?}")),
                }
            }
        };
        moonpool_sim::select! {
            error = answers => return Err(error),
            _ = ctx.time().sleep(Duration::from_millis(500)) => {}
        }
        if is_settled(&nodes, &matchmakers) {
            return Ok(());
        }
        last = format!("{nodes:?}, {matchmakers:?}");
    }
    Err(failed(format!(
        "settled: journal {} did not settle: {last}",
        config.journal.0
    )))
}

/// The program: it writes to both journals at the same time, through two
/// handles with the same address on one runtime.
struct Program {
    plant: Option<Plant>,
}

impl Program {
    /// Works on both journals: the writes and the reads with the crash
    /// between them, then the judge of the settled journals.
    async fn work(
        &self,
        ctx: &SimContext,
        rpc: &JournalRpc<SimProviders>,
        me: SocketAddr,
    ) -> SimulationResult<()> {
        let ledger = Ledger::of(ctx.state());
        let victim = ctx.random().random_range(1..MACHINES + 1);
        // The crash comes after this many acknowledged writes, so it always
        // comes while writes are left.
        let before = if self.plant == Some(Plant::LateCrash) {
            WRITES
        } else {
            ctx.random().random_range(1..RECORDS)
        };
        let wrote = || {
            let mut observed = ledger.lock();
            observed.acked += 1;
            if observed.acked == before && self.plant != Some(Plant::NoCrash) {
                observed.victim = Some(victim);
            }
        };
        let journals = JOURNALS.map(|journal| {
            let (ledger, wrote) = (&ledger, &wrote);
            async move {
                let config = config(journal);
                let me = address(me, "program");
                let network = Judged::new(rpc, &config, &me, ledger).map_err(failed)?;
                let (handle, receiver) = Handle::new(
                    config,
                    me,
                    network,
                    MoonpoolClock(ctx.time().clone()),
                    &MoonpoolRandom(ctx.random().clone()),
                );
                let calls = std::pin::pin!(written_and_read(journal, &handle, self.plant, wrote));
                match future::select(calls, std::pin::pin!(receiver.run())).await {
                    Either::Left((done, _)) => done,
                    Either::Right((error, _)) => Err(failed(error)),
                }
            }
        });
        future::try_join_all(journals).await?;
        self.crashed_once(ctx, victim).await?;
        future::try_join_all(JOURNALS.map(|journal| {
            let ledger = &ledger;
            async move {
                let config = config(journal);
                let me = address(me, "judge");
                let network = Judged::new(rpc, &config, &me, ledger).map_err(failed)?;
                settled(ctx, &config, network).await
            }
        }))
        .await?;
        self.traffic(&ledger, rpc, me).await
    }

    /// The judge of the traffic. No journal works for the program any more.
    async fn traffic(
        &self,
        ledger: &Ledger,
        rpc: &JournalRpc<SimProviders>,
        me: SocketAddr,
    ) -> SimulationResult<()> {
        let config = config(JOURNALS[0]);
        let own = address(me, "stranger");
        let ask = Packet::AskFeedback {
            reply_to: own.clone(),
            ask: 1,
        };
        let stranger = rpc.network(&config, &own).map_err(failed)?;
        if self.plant == Some(Plant::Unseen) {
            let to = &config.nodes[&NodeId(1)];
            stranger.send(to, ask).await.map_err(failed)?;
        } else if self.plant == Some(Plant::Uninvited) {
            let bytes = Ledger::bytes(JOURNALS[0], &own, &ask);
            let addressed = ledger.lock().addressed[&runtime(&own)];
            // The packets that a fault lost can hide some of these. A fault can
            // also take one of these, so no step waits for the one it sent.
            while rpc.traffic().received <= addressed {
                stranger.send(&own, ask.clone()).await.map_err(failed)?;
                let _ = stranger.receive().now_or_never();
                let mut observed = ledger.lock();
                observed.traffic.entry(runtime(&own)).or_default().sent += bytes;
            }
        }
        let (counted, observed) = (rpc.traffic(), ledger.lock());
        let (seen, addressed) = (
            observed.traffic[&runtime(&own)],
            observed.addressed[&runtime(&own)],
        );
        if counted.sent != seen.sent {
            return Err(failed(format!(
                "traffic: the runtime counts {} bytes sent, and the program sent {}",
                counted.sent, seen.sent
            )));
        }
        if !(seen.received..=addressed).contains(&counted.received) {
            return Err(failed(format!(
                "traffic: the runtime counts {} bytes received, and the program took {} of {addressed}",
                counted.received, seen.received
            )));
        }
        Ok(())
    }

    /// The judge of the crash: machine `victim` crashed once, while writes
    /// were left, and booted again, and no other machine stopped.
    async fn crashed_once(&self, ctx: &SimContext, victim: u64) -> SimulationResult<()> {
        let at = Ledger::of(ctx.state()).lock().acked_at_crash;
        if at.is_none_or(|acked| acked >= WRITES) {
            return Err(failed(format!(
                "crash: machine {victim} must crash while writes are left, it crashed after \
                 {at:?} of {WRITES}"
            )));
        }
        let crashes: Vec<String> = ctx
            .faults()
            .records()
            .into_iter()
            .filter_map(|record| match record.event {
                SimFaultEvent::StorageCrash { ip } => Some(ip),
                _ => None,
            })
            .collect();
        if crashes != [socket(victim).ip().to_string()] {
            return Err(failed(format!(
                "crash: machine {victim} must crash once, the crashes are {crashes:?}"
            )));
        }
        // The machine stays down for less than five seconds.
        ctx.time().sleep(Duration::from_secs(5)).await.ok();
        let boots = Ledger::of(ctx.state()).lock().boots.clone();
        let expected: BTreeMap<u64, u32> = (1..=MACHINES)
            .map(|n| (n, if n == victim { 2 } else { 1 }))
            .collect();
        if boots != expected {
            return Err(failed(format!(
                "crash: the boots are {boots:?}, not {expected:?}"
            )));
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
        let runtime = runtime_config();
        let (driver, rpc) =
            RpcDriver::listen(ctx.providers().clone(), &me.to_string(), runtime.clone())
                .await
                .map_err(failed)?;
        let rpc = JournalRpc::register(&rpc, &runtime).map_err(failed)?;
        moonpool_sim::select! {
            done = self.work(ctx, &rpc, me) => done,
            error = driver.run() => Err(failed(error)),
        }
    }
}

/// Runs `seeds` seeds of the two journals.
fn run(plant: Option<Plant>, seeds: usize) -> SimulationReport {
    SimulationBuilder::new()
        .processes(3, move || Box::new(Machine { plant }))
        .workload(Program { plant })
        .set_iterations(seeds)
        .run()
        .expect("the simulation is configured")
}

/// `plant` turns every seed red, and `judge` is the one that says so.
fn assert_red(plant: Plant, judge: &str) {
    let report = run(Some(plant), CONTROL_SEEDS);
    assert_eq!(
        report.seeds_failing.len(),
        CONTROL_SEEDS,
        "{plant:?} must turn every seed red"
    );
    for (seed, cause) in &report.failure_causes {
        assert!(
            cause.contains(judge),
            "{plant:?}, seed {seed}: the judge \"{judge}\" must find it, not: {cause}"
        );
    }
}

#[test]
fn two_journals_share_three_machines_and_one_crashes() {
    let report = run(None, SEEDS);
    assert_eq!(report.iterations, SEEDS);
    assert!(
        report.seeds_failing.is_empty(),
        "a seed failed: {:?}",
        report.failure_causes
    );
}

#[test]
fn a_misrouted_packet_is_red() {
    assert_red(Plant::Misrouted, "routing: ");
}

#[test]
fn a_record_in_the_other_journal_is_red() {
    assert_red(Plant::MixedRecord, "records: journal 2");
}

#[test]
fn a_run_with_no_crash_is_red() {
    assert_red(Plant::NoCrash, "must crash while writes are left");
}

#[test]
fn a_crash_after_the_last_write_is_red() {
    assert_red(Plant::LateCrash, "must crash while writes are left");
}

#[test]
fn a_machine_that_stays_down_is_red() {
    assert_red(Plant::StaysDown, "crash: the boots are");
}

#[test]
fn a_journal_that_does_not_come_back_is_red() {
    assert_red(Plant::HalfBoot, "settled: journal 2");
}

#[test]
fn a_packet_that_the_ledger_does_not_see_is_red() {
    assert_red(Plant::Unseen, "bytes sent, and the program sent");
}

#[test]
fn a_packet_that_nobody_sent_is_red() {
    assert_red(Plant::Uninvited, "bytes received, and the program took");
}

/// A program that opens journals on one runtime whose frame is fixed.
struct Frames;

#[async_trait]
impl Workload for Frames {
    fn name(&self) -> &'static str {
        "frames"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let small = config(JOURNALS[0]);
        let mut large = config(JOURNALS[1]);
        large.tunables.write_bytes *= 2;
        for (port, carried, takes_large) in [
            (6000, vec![&small], false),
            (6001, vec![&small, &large], true),
            (6002, vec![&large, &small], true),
        ] {
            let me: SocketAddr = format!("{}:{port}", ctx.my_ip()).parse().map_err(failed)?;
            let runtime = carried
                .into_iter()
                .fold(RpcConfig::default(), |base, config| {
                    rpc_config(config, base)
                });
            let (_driver, rpc) =
                RpcDriver::listen(ctx.providers().clone(), &me.to_string(), runtime.clone())
                    .await
                    .map_err(failed)?;
            let rpc = JournalRpc::register(&rpc, &runtime).map_err(failed)?;
            let me = address(me, "program");
            assert!(rpc.network(&small, &me).is_ok());
            let opened = rpc.network(&large, &me).map(drop);
            assert_eq!(
                opened.map_err(|error| error.kind()),
                if takes_large {
                    Ok(())
                } else {
                    Err(io::ErrorKind::InvalidInput)
                },
                "the runtime at port {port}"
            );
        }
        Ok(())
    }
}

/// The frame of a runtime is fixed when it starts: a journal with larger
/// write limits is refused on it, unless the runtime was sized for it.
#[test]
fn a_runtime_refuses_a_journal_above_its_frame() {
    let report = SimulationBuilder::new()
        .workload(Frames)
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty(),
        "{:?}",
        report.failure_causes
    );
}
