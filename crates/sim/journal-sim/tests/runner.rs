//! The runner on a stand-in: acceptors that run on the simulated disk and
//! network, under a topology that each seed draws.
//!
//! The journal itself runs in `tests/paros_journal.rs`. Here the runner is
//! tested alone, on the smallest honest stand-in of its tasks: an acceptor of
//! single-decree Paxos for each slot, as a task of the runner. It stores its
//! promise and its votes on the simulated disk (one entry per sector, synced
//! before it answers), and answers `Prepare` and `Accept` over the simulated
//! network. A proposer in the workload drives it. The acceptor code knows
//! only two small traits, [`Store`] and [`Outbox`]; the runner's thin
//! wrappers around them ([`RecordedStore`], [`RecordedOutbox`]) fill the
//! registry. The judges then read the registry, as they will for the
//! journal.
//!
//! The planted break swaps the order of the acceptor: it sends its answer,
//! then writes it. The judge of votes must turn every seed red.

use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::io::{AsyncReadExt, AsyncWriteExt};
use moonpool_sim::{
    Chaos, ChaosMode, NetworkProvider, OpenOptions, RandomProvider, SECTOR_SIZE, SimContext,
    SimulationBuilder, SimulationError, SimulationResult, StorageFile, StorageProvider,
    TcpListenerTrait, TimeProvider, Workload, assert_sometimes, hint,
};

use journal_sim::event::{Ballot, Event, JournalRef, Registry, VoteRecord};
use journal_sim::judge;
use journal_sim::level::Level;
use journal_sim::runner::{self, Recorder, Stop, Tasks};
use journal_sim::topology::{Placement, Shape, Task, TaskId, Topology};

/// How long the proposer drives the acceptors while the faults run.
const RUN_FOR: Duration = Duration::from_secs(10);

/// How long the proposer waits for one answer.
const ANSWER_TIMEOUT: Duration = Duration::from_millis(500);

/// How long an acceptor waits for the request of a connection.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

// ---------------------------------------------------------------------------
// The wire of the stand-in: fixed frames of 33 bytes.
// ---------------------------------------------------------------------------

const FRAME: usize = 33;

/// A request of the proposer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Request {
    Prepare(Ballot),
    Accept {
        slot: u64,
        ballot: Ballot,
        value: u64,
    },
}

/// An answer of an acceptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Promised(Ballot),
    Accepted {
        slot: u64,
        ballot: Ballot,
        value: u64,
    },
    Refused(Ballot),
}

fn frame(tag: u8, ballot: Ballot, slot: u64, value: u64) -> [u8; FRAME] {
    let mut bytes = [0; FRAME];
    bytes[0] = tag;
    for (i, word) in [ballot.round, ballot.node, slot, value]
        .into_iter()
        .enumerate()
    {
        bytes[1 + 8 * i..9 + 8 * i].copy_from_slice(&word.to_le_bytes());
    }
    bytes
}

fn unframe(bytes: &[u8; FRAME]) -> (u8, Ballot, u64, u64) {
    let word = |i: usize| {
        let mut w = [0; 8];
        w.copy_from_slice(&bytes[1 + 8 * i..9 + 8 * i]);
        u64::from_le_bytes(w)
    };
    (
        bytes[0],
        Ballot {
            round: word(0),
            node: word(1),
            step: 0,
        },
        word(2),
        word(3),
    )
}

impl Request {
    fn to_bytes(self) -> [u8; FRAME] {
        match self {
            Request::Prepare(ballot) => frame(1, ballot, 0, 0),
            Request::Accept {
                slot,
                ballot,
                value,
            } => frame(2, ballot, slot, value),
        }
    }

    fn from_bytes(bytes: &[u8; FRAME]) -> Option<Self> {
        match unframe(bytes) {
            (1, ballot, _, _) => Some(Request::Prepare(ballot)),
            (2, ballot, slot, value) => Some(Request::Accept {
                slot,
                ballot,
                value,
            }),
            _ => None,
        }
    }
}

impl Reply {
    fn to_bytes(self) -> [u8; FRAME] {
        match self {
            Reply::Promised(ballot) => frame(1, ballot, 0, 0),
            Reply::Accepted {
                slot,
                ballot,
                value,
            } => frame(2, ballot, slot, value),
            Reply::Refused(ballot) => frame(3, ballot, 0, 0),
        }
    }

    fn from_bytes(bytes: &[u8; FRAME]) -> Option<Self> {
        match unframe(bytes) {
            (1, ballot, _, _) => Some(Reply::Promised(ballot)),
            (2, ballot, slot, value) => Some(Reply::Accepted {
                slot,
                ballot,
                value,
            }),
            (3, ballot, _, _) => Some(Reply::Refused(ballot)),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// The acceptor: the code under test. It knows only `Store` and `Outbox`.
// ---------------------------------------------------------------------------

/// The durable state of an acceptor.
trait Store {
    /// Reads the storage at boot: the promise, which is the highest of the
    /// stored promises and the ballots of the stored votes, and the votes.
    async fn load(&mut self) -> io::Result<(Ballot, Vec<VoteRecord>)>;
    /// Makes the promise `ballot` durable.
    async fn promise(&mut self, ballot: Ballot) -> io::Result<()>;
    /// Makes a vote durable.
    async fn vote(&mut self, slot: u64, ballot: Ballot, value: u64) -> io::Result<()>;
}

/// Where an acceptor sends its answer.
trait Outbox {
    async fn send(&mut self, reply: Reply) -> io::Result<()>;
}

/// The order of an acceptor: the correct one, or the planted break.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
    /// Write, then send: the rule of every Paxos role.
    WriteThenSend,
    /// The planted break: send, then write.
    SendThenWrite,
}

/// An acceptor of single-decree Paxos for each slot.
struct Acceptor<S> {
    store: S,
    promise: Ballot,
    order: Order,
}

impl<S: Store> Acceptor<S> {
    async fn boot(mut store: S, order: Order) -> io::Result<Self> {
        let (promise, _) = store.load().await?;
        Ok(Self {
            store,
            promise,
            order,
        })
    }

    /// Answers one request.
    async fn step(&mut self, request: Request, outbox: &mut impl Outbox) -> io::Result<()> {
        match request {
            Request::Prepare(ballot) if ballot > self.promise => {
                self.promise = ballot;
                let reply = Reply::Promised(ballot);
                self.persist_and_send(reply, outbox, |store| store.promise(ballot))
                    .await
            }
            Request::Accept {
                slot,
                ballot,
                value,
            } if ballot >= self.promise => {
                self.promise = ballot;
                let reply = Reply::Accepted {
                    slot,
                    ballot,
                    value,
                };
                self.persist_and_send(reply, outbox, |store| store.vote(slot, ballot, value))
                    .await
            }
            Request::Prepare(_) | Request::Accept { .. } => {
                outbox.send(Reply::Refused(self.promise)).await
            }
        }
    }

    async fn persist_and_send<'a, F>(
        &'a mut self,
        reply: Reply,
        outbox: &mut impl Outbox,
        write: impl FnOnce(&'a mut S) -> F,
    ) -> io::Result<()>
    where
        F: Future<Output = io::Result<()>> + 'a,
    {
        match self.order {
            Order::WriteThenSend => {
                write(&mut self.store).await?;
                hint!("journal-sim stand-in: durable, not sent").await;
                outbox.send(reply).await
            }
            Order::SendThenWrite => {
                outbox.send(reply).await?;
                write(&mut self.store).await
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The storage and the network of the acceptor on moonpool.
// ---------------------------------------------------------------------------

/// An append-only log of entries on the simulated disk. Each entry starts
/// on its own sector, so that a crash that damages an unsynced entry never
/// touches a synced one. An entry is synced before the call returns.
struct DiskStore<F> {
    file: F,
    next: u64,
}

const PROMISE: u8 = 1;
const VOTE: u8 = 2;

fn checksum(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

impl<F: StorageFile> DiskStore<F> {
    async fn append(&mut self, tag: u8, ballot: Ballot, slot: u64, value: u64) -> io::Result<()> {
        let mut entry = vec![0; SECTOR_SIZE];
        entry[..FRAME].copy_from_slice(&frame(tag, ballot, slot, value));
        let sum = checksum(&entry[..FRAME]);
        entry[FRAME..FRAME + 8].copy_from_slice(&sum.to_le_bytes());
        let offset = self.next * SECTOR_SIZE as u64;
        let mut done = 0;
        while done < entry.len() {
            done += self
                .file
                .write_at(offset + done as u64, &entry[done..])
                .await?;
        }
        self.file.sync_data().await?;
        self.next += 1;
        Ok(())
    }

    /// Reads the entry at `index`, or `None` at the end of the log: a short
    /// read, or an entry whose checksum does not match (the torn tail of an
    /// entry that no sync covered).
    async fn read(&self, index: u64) -> io::Result<Option<(u8, VoteRecord)>> {
        let mut entry = vec![0; SECTOR_SIZE];
        let offset = index * SECTOR_SIZE as u64;
        let mut done = 0;
        while done < entry.len() {
            let read = self
                .file
                .read_at(offset + done as u64, &mut entry[done..])
                .await?;
            if read == 0 {
                return Ok(None);
            }
            done += read;
        }
        let mut sum = [0; 8];
        sum.copy_from_slice(&entry[FRAME..FRAME + 8]);
        if checksum(&entry[..FRAME]) != u64::from_le_bytes(sum) {
            return Ok(None);
        }
        let mut bytes = [0; FRAME];
        bytes.copy_from_slice(&entry[..FRAME]);
        let (tag, ballot, slot, value) = unframe(&bytes);
        let record = VoteRecord {
            slot,
            ballot,
            value,
        };
        Ok(matches!(tag, PROMISE | VOTE).then_some((tag, record)))
    }
}

impl<F: StorageFile> Store for DiskStore<F> {
    async fn load(&mut self) -> io::Result<(Ballot, Vec<VoteRecord>)> {
        let mut promise = Ballot::default();
        let mut votes = Vec::new();
        let mut index = 0;
        while let Some((tag, record)) = self.read(index).await? {
            promise = promise.max(record.ballot);
            if tag == VOTE {
                votes.push(record);
            }
            index += 1;
        }
        self.next = index;
        Ok((promise, votes))
    }

    async fn promise(&mut self, ballot: Ballot) -> io::Result<()> {
        self.append(PROMISE, ballot, 0, 0).await
    }

    async fn vote(&mut self, slot: u64, ballot: Ballot, value: u64) -> io::Result<()> {
        self.append(VOTE, ballot, slot, value).await
    }
}

/// The answer of one connection.
struct Connection<S>(S);

impl<S: futures::io::AsyncWrite + Unpin> Outbox for Connection<S> {
    async fn send(&mut self, reply: Reply) -> io::Result<()> {
        self.0.write_all(&reply.to_bytes()).await?;
        self.0.flush().await
    }
}

// ---------------------------------------------------------------------------
// The thin wrappers of the runner: they record, and change nothing.
// ---------------------------------------------------------------------------

struct RecordedStore<S> {
    inner: S,
    recorder: Recorder,
}

impl<S: Store> Store for RecordedStore<S> {
    async fn load(&mut self) -> io::Result<(Ballot, Vec<VoteRecord>)> {
        let (promise, votes) = self.inner.load().await?;
        self.recorder
            .booted(promise, votes.clone(), Vec::new(), Vec::new());
        Ok((promise, votes))
    }

    async fn promise(&mut self, ballot: Ballot) -> io::Result<()> {
        self.inner.promise(ballot).await?;
        self.recorder.promised(ballot);
        Ok(())
    }

    async fn vote(&mut self, slot: u64, ballot: Ballot, value: u64) -> io::Result<()> {
        self.inner.vote(slot, ballot, value).await?;
        self.recorder.voted(slot, ballot, value);
        Ok(())
    }
}

struct RecordedOutbox<'a, O> {
    inner: O,
    recorder: &'a Recorder,
}

impl<O: Outbox> Outbox for RecordedOutbox<'_, O> {
    async fn send(&mut self, reply: Reply) -> io::Result<()> {
        match reply {
            Reply::Promised(ballot) => self.recorder.sends_promise(ballot),
            Reply::Accepted {
                slot,
                ballot,
                value,
            } => self.recorder.sends_vote(slot, ballot, value),
            Reply::Refused(_) => {}
        }
        self.inner.send(reply).await
    }
}

// ---------------------------------------------------------------------------
// The tasks of the stand-in, as the runner starts them.
// ---------------------------------------------------------------------------

/// The directory of the acceptors' files.
const DIR: &str = "journal";

struct StandIn {
    order: Order,
    /// The journals that the runner starts the tasks for.
    journals: Vec<JournalRef>,
    /// The planted break: each task of this journal stops on an error after
    /// its boot.
    stops: Option<JournalRef>,
}

#[async_trait]
impl Tasks for StandIn {
    fn journals(&self) -> Vec<JournalRef> {
        self.journals.clone()
    }

    fn process_count(&self) -> std::ops::RangeInclusive<usize> {
        // Three or five acceptors: up to five processes, each with a task
        // when the seed has five acceptors.
        1..=5
    }

    fn draw(&self, ctx: &SimContext) -> Shape {
        let f = ctx.random().random_range(1..3usize);
        let count = 2 * f + 1;
        Shape {
            roles: vec!["acceptor"; count],
            holders: (0..count)
                .map(|id| TaskId(u16::try_from(id).expect("a few tasks")))
                .collect(),
            first: Vec::new(),
        }
    }

    async fn run(
        &self,
        task: &Task,
        _topology: &Topology,
        ctx: &SimContext,
        recorder: Recorder,
    ) -> Result<(), Stop> {
        let io = |error: io::Error| SimulationError::IoError(error.to_string());
        // The file of the acceptor, and its directory entry, are durable
        // before the first entry is written.
        let journal = recorder.journal();
        let path = format!("{DIR}/acceptor-{}-{}", journal.0, task.id.0);
        ctx.storage().create_dir_all(DIR).await.map_err(io)?;
        let file = ctx
            .storage()
            .open(&path, OpenOptions::read_write().create(true))
            .await
            .map_err(io)?;
        ctx.storage().sync_dir(DIR).await.map_err(io)?;
        let store = RecordedStore {
            inner: DiskStore { file, next: 0 },
            recorder: recorder.clone(),
        };
        let mut acceptor = Acceptor::boot(store, self.order).await.map_err(io)?;
        if self.stops == Some(journal) {
            return Err(SimulationError::InvalidState("the planted stop".into()).into());
        }
        let listener = ctx.network().bind(&task.address).await.map_err(io)?;
        loop {
            let (mut stream, _) = listener.accept().await.map_err(io)?;
            let mut bytes = [0; FRAME];
            let read = ctx
                .time()
                .timeout(REQUEST_TIMEOUT, stream.read_exact(&mut bytes));
            let Ok(Ok(())) = read.await else { continue };
            let Some(request) = Request::from_bytes(&bytes) else {
                continue;
            };
            let mut outbox = RecordedOutbox {
                inner: Connection(stream),
                recorder: &recorder,
            };
            // A lost answer is the proposer's to handle: it asks again.
            // A storage error stops the task: no level fails the disk.
            if let Err(error) = acceptor.step(request, &mut outbox).await
                && error.kind() != io::ErrorKind::BrokenPipe
                && error.kind() != io::ErrorKind::ConnectionReset
            {
                return Err(io(error).into());
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The workload: one proposer, then the judges.
// ---------------------------------------------------------------------------

/// What the seeds of a campaign did, for the asserts of a test.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<SeenInner>>);

#[derive(Default)]
struct SeenInner {
    /// The seeds in which an acceptor sent a vote.
    seeds_with_votes: usize,
    /// The boots after the first boot of each task: the reboots.
    reboots: u64,
    shapes: BTreeSet<(usize, Vec<Placement>, usize)>,
}

struct Proposer {
    tasks: Arc<StandIn>,
    seen: Seen,
}

impl Proposer {
    /// Sends `request` to `address` and waits for the answer.
    async fn ask(ctx: &SimContext, address: &str, request: Request) -> Option<Reply> {
        let exchange = async {
            let mut stream = ctx.network().connect(address).await.ok()?;
            stream.write_all(&request.to_bytes()).await.ok()?;
            stream.flush().await.ok()?;
            let mut bytes = [0; FRAME];
            stream.read_exact(&mut bytes).await.ok()?;
            Reply::from_bytes(&bytes)
        };
        ctx.time()
            .timeout(ANSWER_TIMEOUT, exchange)
            .await
            .ok()
            .flatten()
    }
}

#[async_trait]
impl Workload for Proposer {
    fn name(&self) -> &'static str {
        "stand-in proposer"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let topology = runner::topology(ctx, self.tasks.as_ref());
        let acceptors = topology.holder_addresses();
        let majority = acceptors.len() / 2 + 1;
        let end = ctx.time().now() + RUN_FOR;
        let (mut round, mut slot) = (0, 0);
        while ctx.time().now() < end {
            round += 1;
            let ballot = Ballot {
                round,
                node: 1,
                step: 0,
            };
            let mut promised = 0;
            for address in &acceptors {
                let reply = Self::ask(ctx, address, Request::Prepare(ballot)).await;
                promised += usize::from(reply == Some(Reply::Promised(ballot)));
            }
            if promised >= majority {
                for _ in 0..3 {
                    let value = ctx.random().random::<u64>();
                    let request = Request::Accept {
                        slot,
                        ballot,
                        value,
                    };
                    let mut accepted = 0;
                    for address in &acceptors {
                        let reply = Self::ask(ctx, address, request).await;
                        let vote = Reply::Accepted {
                            slot,
                            ballot,
                            value,
                        };
                        accepted += usize::from(reply == Some(vote));
                    }
                    assert_sometimes!(accepted >= majority, "stand-in: a slot is chosen");
                    slot += 1;
                }
            }
            let pause = Duration::from_millis(ctx.random().random_range(0..100));
            if ctx.time().sleep(pause).await.is_err() {
                break;
            }
        }
        Ok(())
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let registry = Registry::of(ctx.state(), JournalRef::default());
        let now = u64::try_from(ctx.time().now().as_millis()).unwrap_or(u64::MAX);
        registry.record(now, Event::Quiet);
        let events = registry.since(0);
        let topology = runner::topology(ctx, self.tasks.as_ref());
        {
            let mut seen = self.seen.0.lock().expect("the seen lock");
            seen.seeds_with_votes += usize::from(
                events
                    .iter()
                    .any(|event| matches!(event.event, Event::VoteSent { .. })),
            );
            let boots = events
                .iter()
                .filter(|event| matches!(event.event, Event::Boot { .. }))
                .count();
            seen.reboots += boots.saturating_sub(topology.tasks.len()) as u64;
            seen.shapes.insert((
                topology.processes.len(),
                topology.placement.clone(),
                topology.tasks.len(),
            ));
        }
        let reds = judge::reds(&events);
        if reds.is_empty() {
            Ok(())
        } else {
            Err(SimulationError::InvalidState(reds.join("; ")))
        }
    }
}

/// Runs `seeds` seeds of the stand-in at `level`, and returns the causes of
/// the red seeds and what the seeds did.
fn campaign(tasks: StandIn, level: Level, seeds: usize) -> (Vec<String>, Seen) {
    let tasks = Arc::new(tasks);
    let seen = Seen::default();
    let builder = runner::processes(SimulationBuilder::new(), &tasks, level);
    let workload_seen = seen.clone();
    let groups: Vec<&'static str> = tasks.groups().iter().map(|group| group.name).collect();
    let mut builder = level.apply_to(false, &groups, None, builder);
    // The level draws its reboots in swarm mode, so a seed may have none,
    // and a run of a few seeds may have none at all. A second regime of the
    // same reboots, in random mode, is on in every seed, so a seed almost
    // always reboots.
    if level >= Level::Reboot {
        builder = builder.enable_chaos([Chaos::Attrition {
            config: level.reboots(),
            mode: ChaosMode::Random,
        }]);
    }
    let builder = builder
        .workload_factory(move || {
            Box::new(Proposer {
                tasks: Arc::clone(&tasks),
                seen: workload_seen.clone(),
            })
        })
        .chaos_duration(RUN_FOR)
        .chaos_until_run_ends()
        .set_iterations(seeds);
    let report = builder.run().expect("the simulation is configured");
    assert!(
        report.seeds_stalled.is_empty(),
        "stalled seeds: {:?}",
        report.seeds_stalled
    );
    let red = report
        .seeds_failing
        .iter()
        .map(|seed| {
            let cause = report.failure_causes.get(seed).cloned().unwrap_or_default();
            format!("seed {seed}: {cause}")
        })
        .collect();
    (red, seen)
}

/// The correct stand-in stays green on every drawn topology, with no fault
/// and with reboots, and the proposer gets votes: the judges read a run
/// that did something.
#[test]
fn the_runner_runs_drawn_topologies_green() {
    for level in [Level::Calm, Level::Reboot] {
        let tasks = StandIn {
            order: Order::WriteThenSend,
            journals: vec![JournalRef::default()],
            stops: None,
        };
        let (red, seen) = campaign(tasks, level, 12);
        assert!(red.is_empty(), "{level:?}: red seeds: {red:#?}");
        let seen = seen.0.lock().expect("the seen lock");
        // With no fault, every seed chooses slots; with reboots, most do.
        if level == Level::Calm {
            assert_eq!(seen.seeds_with_votes, 12, "{level:?}: a seed sent no vote");
        } else {
            assert!(seen.seeds_with_votes > 0, "{level:?}: no seed sent a vote");
        }
        assert_eq!(
            seen.reboots > 0,
            level >= Level::Reboot,
            "{level:?}: {} reboots",
            seen.reboots
        );
        assert!(
            seen.shapes.len() > 1,
            "{level:?}: every seed drew one topology: {:?}",
            seen.shapes
        );
    }
}

/// The planted break: an acceptor that sends before it writes. The judge
/// of votes turns every seed red.
#[test]
fn send_before_write_turns_red() {
    let seeds = 6;
    let tasks = StandIn {
        order: Order::SendThenWrite,
        journals: vec![JournalRef::default()],
        stops: None,
    };
    let (red, _) = campaign(tasks, Level::Calm, seeds);
    assert_eq!(
        red.len(),
        seeds,
        "only {} of {seeds} seeds red: {red:#?}",
        red.len()
    );
    for cause in &red {
        assert!(
            cause.contains("judge votes:") && cause.contains("before it was durable"),
            "red for another reason: {cause}"
        );
    }
}

/// The planted break of a task that stops on an error: the runner fails
/// every seed, even though the judges see nothing wrong. In a run of two
/// journals the stop of a task of either one ends the process, while the
/// tasks of the other one run on.
#[test]
fn a_task_that_stops_on_an_error_turns_red() {
    let seeds = 3;
    let (one, two) = (JournalRef(1), JournalRef(2));
    for (journals, stops) in [
        (vec![one], one),
        (vec![one, two], one),
        (vec![one, two], two),
    ] {
        let tasks = StandIn {
            order: Order::WriteThenSend,
            journals: journals.clone(),
            stops: Some(stops),
        };
        let (red, _) = campaign(tasks, Level::Calm, seeds);
        assert_eq!(
            red.len(),
            seeds,
            "{stops:?} of {journals:?} stops: only {} of {seeds} seeds red: {red:#?}",
            red.len()
        );
        for cause in &red {
            assert!(
                cause.contains("the planted stop"),
                "red for another reason: {cause}"
            );
        }
    }
}
