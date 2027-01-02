//! The helpers and the replicas that another machine replaces: the batchers, the
//! unbatchers, the proxy leaders and the replicas of the journal (#2286 (replace dead
//! roles)).
//!
//! A helper keeps no data, so a cell replaces one whose machine is gone. The
//! journal controller finds it silent; the cell books a new place under the
//! same index, with the next generation; and each machine reads the booking
//! and tells the tasks that it runs. This module plays the cell and the
//! machines, and the tasks run the production code:
//!
//! - **the loss**: from [`Level::Reboot`](crate::level::Level::Reboot) on, in
//!   a part of the seeds, a helper is lost for good after a drawn time
//!   ([`leaves`]). Nothing ever answers at its address again, also when its
//!   process restarts. The faults of the network and of the processes make a
//!   helper silent that is not lost, and then two of them run at once for a
//!   while;
//! - **the booking** ([`Booked`]): a cell books the new place at once, some seconds
//!   after a controller finds the helper silent, or only when the faults stop, as
//!   the seed draws it ([`BooksAfter`]). Meanwhile the journal goes on with the
//!   helpers that are left. The first controller whose wait ends wins, and the
//!   others name a generation that is gone. The
//!   new task runs at a port of its own of the same process
//!   ([`super::incarnation`]), as the later nodes of a machine do;
//! - **the news** ([`Program`]): each program (a task with its runtime, or a
//!   client) reads the bookings at drawn times, one in four of them seldom while the faults run, and tells its tasks with
//!   `JournalConfig::move_task`. No task restarts for it. An old task stops
//!   when its own program reads the booking.
//!
//! The booking also names the nodes that the cell wants out of the journal although
//! they work ([`Booked::wants_out`]), and the programs read it with the places.
//!
//! A replica moves in the same way, at once when it is silent for the window of the seed, and
//! no replica is lost for good here. Its new place is a store of its own on the same
//! process. The old one runs until the new one holds as much.
//!
//! The judge of the places ([`crate::judge::places`]) reads each packet that a
//! program sends to an old place. The judge of the quiet tail asks each helper
//! to run, so a helper that nobody replaces is red there.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use moonpool_sim::{
    RandomProvider, SimContext, StateHandle, TimeProvider, assert_sometimes, chaos_ended_at,
};
use paros_consensus::membership::{MatchmakerId, ProxyId};
use paros_consensus::{Message, NodeId};
use paros_journal::config::{Address, JournalConfig, Place, Role, replica_node_id};
use paros_journal::ports::Network;
use paros_journal::task::Silent;
use paros_journal::wire::{Feedback, Packet};

use super::planted::Break;
use super::{
    BATCHER, INCARNATIONS, PROXY_LEADER, REPLICA, incarnation, stateless_index, task_address,
};
use crate::event::{Event, HelperRef, JournalRef, Registry, of_journal};
use crate::topology::{Task, Topology};

/// The key of the bookings of a journal in the state of the run.
const BOOKED: &str = "journal-sim helpers";

/// The longest time between two reads of the bookings by one program, in
/// milliseconds: a machine reads its control journal every half second.
const NEWS_MS: u64 = 500;

/// One program in this many runs on a machine that gets few answers from its control
/// journal while the faults run. A leader there learns from the others where the tasks of
/// its journal are, or beats to old places for as long.
const LATE_ONE_IN: u64 = 4;

/// Such a program reads the bookings at one in this many of its tries: about once in
/// 5 seconds.
const LATE_READS_ONE_IN: u64 = 20;

/// How often a helper looks whether it must stop, and its machine whether it
/// must start a new one, in milliseconds.
pub(super) const LOOK_MS: u64 = 20;

/// The time for which a helper runs before it is lost for good, in
/// milliseconds of the faulty phase: at most two thirds of it, so that
/// clients write after a loss.
const LIFE_MS: std::ops::Range<u64> = 100..20_000;

/// The key of the wait before a booking of a seed in its state.
const BOOKS_AFTER: &str = "journal-sim books after";

/// The wait before a booking, in milliseconds, in the seeds that draw one: up to half
/// of the faulty phase.
const BOOKING_MS: std::ops::Range<u64> = 1_000..15_000;

/// How long after a controller finds a helper silent a cell books its new place. The
/// booking always comes, at the latest when the faults stop. A replica never waits: the
/// journal needs `f + 1` of them to drop votes, and its move must run under faults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BooksAfter {
    /// At the same beat.
    AtOnce,
    /// Once one run of a controller found it silent at each beat for so many
    /// milliseconds. A controller that restarts counts from zero.
    Millis(u64),
    /// Only when the faults stop, also in a quiet gap between two windows of faults.
    FaultsStop,
}

impl BooksAfter {
    /// The wait of this seed, drawn on the first call: half of the seeds book at once,
    /// a quarter after a drawn time, and a quarter when the faults stop.
    fn of(ctx: &SimContext) -> Self {
        if let Some(after) = ctx.state().get::<Self>(BOOKS_AFTER) {
            return after;
        }
        let random = ctx.random();
        let after = match random.random_range(0..4u32) {
            0 | 1 => Self::AtOnce,
            2 => Self::Millis(random.random_range(BOOKING_MS)),
            _ => Self::FaultsStop,
        };
        ctx.state().publish(BOOKS_AFTER, after);
        after
    }
}

/// What one run of a controller found silent, and since when. A run that starts knows
/// nothing, and a helper that answers again is not silent any more.
pub(super) struct Found {
    after: BooksAfter,
    since: Mutex<BTreeMap<(Role, u64), u64>>,
}

impl Found {
    /// The run of a controller that starts now.
    pub(super) fn new(ctx: &SimContext) -> Self {
        Self {
            after: BooksAfter::of(ctx),
            since: Mutex::default(),
        }
    }

    /// The part of `silent`, what the controller finds silent at `now`, whose wait ended.
    /// `quiet`: the faults are stopped.
    pub(super) fn due(&self, silent: &Silent, now: u64, quiet: bool) -> Silent {
        let mut since = self.since.lock().unwrap_or_else(PoisonError::into_inner);
        since.retain(|(role, generation), _| silent.get(role) == Some(generation));
        for (role, generation) in silent {
            since.entry((*role, *generation)).or_insert(now);
        }
        let due = since.iter().filter(|((role, _), first)| {
            quiet
                || matches!(role, Role::Replica(_))
                || match self.after {
                    BooksAfter::AtOnce => true,
                    BooksAfter::Millis(wait) => now >= *first + wait,
                    BooksAfter::FaultsStop => false,
                }
        });
        due.map(|(helper, _)| *helper).collect()
    }
}

/// The helpers of one journal, as a cell books them.
#[derive(Debug, Default)]
struct Ledger {
    /// Each generation of each helper that moved, from the first one.
    places: BTreeMap<Role, Vec<Place>>,
    /// The newest generation of each helper that ran, and of each replica that opened
    /// its store.
    ran: BTreeMap<Role, u64>,
    /// The generations that are lost for good.
    lost: BTreeMap<Role, u64>,
    /// The generations of the replicas whose store is gone: the new one held as much,
    /// or a fault took it.
    left: BTreeSet<(Role, u64)>,
    /// The nodes that must leave the journal ([`Booked::wants_out`]).
    leaving: BTreeSet<NodeId>,
    /// The matchmakers that must leave the journal ([`Booked::wants_matchmaker_out`]).
    matchmakers_leaving: BTreeSet<MatchmakerId>,
    /// How many programs ran.
    programs: u64,
    /// How many tasks of proxy leaders run now. An old one beside the new one of its
    /// index is one more.
    proxies: usize,
    /// How many times a task of a proxy leader started or stopped.
    proxy_turns: u64,
}

/// A task of a proxy leader that runs, until the guard drops ([`Booked::proxy_runs`]):
/// it ends, or its process stops.
pub(super) struct ProxyRuns(Booked);

impl Drop for ProxyRuns {
    fn drop(&mut self) {
        let mut ledger = self.0.lock();
        ledger.proxy_turns += 1;
        ledger.proxies -= 1;
    }
}

/// Where the helpers of a journal are booked, for every process of the run.
#[derive(Clone, Default)]
pub struct Booked(Arc<Mutex<Ledger>>);

impl Booked {
    /// The bookings of `journal` in the run of `state`.
    pub(super) fn of(state: &StateHandle, journal: JournalRef) -> Self {
        of_journal(state, BOOKED, journal)
    }

    fn lock(&self) -> MutexGuard<'_, Ledger> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The generation that `role` is booked at.
    pub(super) fn generation(&self, role: Role) -> u64 {
        let ledger = self.lock();
        let booked = ledger.places.get(&role).and_then(|places| places.last());
        booked.map_or(1, |place| place.generation)
    }

    /// A task of a proxy leader runs, until the guard drops.
    pub(super) fn proxy_runs(&self) -> ProxyRuns {
        let mut ledger = self.lock();
        ledger.proxy_turns += 1;
        ledger.proxies += 1;
        ProxyRuns(self.clone())
    }

    /// When one task of a proxy leader of the journal runs now and no other one: how many
    /// times one started or stopped so far. Two equal answers say that it ran alone in between.
    pub(super) fn one_proxy_leader(&self) -> Option<u64> {
        let ledger = self.lock();
        (ledger.proxies == 1).then_some(ledger.proxy_turns)
    }

    /// Books a new place for each helper that a cell replaces now (`silent`), on
    /// the topology of the journal. A cell starts a new task on a live
    /// machine, and moves nothing from a machine that answers, however slow
    /// (`paros_control::cell::replace`). Here each place of a task is on one process: a
    /// place that never ran is not replaced, because the process is down, or its disk
    /// still opens the store, and the next place would be on it too. A task that ran
    /// moves also when its process is only slow, which is harder than in a cell.
    pub(super) fn replace(
        &self,
        silent: &Silent,
        topology: &Topology,
        registry: &Registry,
        now: u64,
    ) {
        // No machine here can take a new node: the topology has them all.
        for (role, generation) in silent.iter().filter(|(role, _)| role.moves()) {
            let task = task_of(topology, *role).expect("a task of the topology");
            let booked = self.generation(*role);
            let mut ledger = self.lock();
            if *generation != booked || ledger.ran.get(role) != Some(&booked) {
                continue;
            }
            let first = || vec![place(task, 1)];
            let places = ledger.places.entry(*role).or_insert_with(first);
            places.push(place(task, booked + 1));
            drop(ledger);
            let generation = booked + 1;
            let helper = helper_ref(*role);
            registry.record(now, Event::HelperMoved { helper, generation });
            if let Role::Replica(_) = role {
                assert_sometimes!(true, "journal-sim: a replica gets a new place");
            }
        }
    }

    /// The cell wants `node` out of the journal: each program reads it with the
    /// bookings.
    pub(super) fn wants_out(&self, node: NodeId) {
        self.lock().leaving.insert(node);
    }

    /// The nodes that must leave.
    pub(super) fn leaving(&self) -> BTreeSet<NodeId> {
        self.lock().leaving.clone()
    }

    /// The cell wants `matchmaker` out of the journal: each program reads it with the
    /// bookings.
    pub(super) fn wants_matchmaker_out(&self, matchmaker: MatchmakerId) {
        self.lock().matchmakers_leaving.insert(matchmaker);
    }

    /// The matchmakers that must leave.
    pub(super) fn matchmakers_leaving(&self) -> BTreeSet<MatchmakerId> {
        self.lock().matchmakers_leaving.clone()
    }

    /// The store of the replica `role` at its place of `generation` is gone.
    pub(super) fn leaves(&self, role: Role, generation: u64) {
        self.lock().left.insert((role, generation));
    }

    /// Is the store of the replica `role` at its place of `generation` gone?
    pub(super) fn has_left(&self, role: Role, generation: u64) -> bool {
        self.lock().left.contains(&(role, generation))
    }

    /// The task of `role` runs at its place of `generation`: a replica, once its store
    /// is open.
    pub(super) fn runs(&self, role: Role, generation: u64) {
        let mut ledger = self.lock();
        let ran = ledger.ran.entry(role).or_default();
        *ran = generation.max(*ran);
    }

    /// Is the place of `generation` of `role` lost for good?
    pub(super) fn is_lost(&self, role: Role, generation: u64) -> bool {
        self.lock()
            .lost
            .get(&role)
            .is_some_and(|lost| generation <= *lost)
    }

    fn lose(&self, role: Role, generation: u64) {
        let mut ledger = self.lock();
        let lost = ledger.lost.entry(role).or_default();
        *lost = generation.max(*lost);
    }

    /// The helper and the generation whose place is `address`, of a helper that
    /// moved.
    fn at(&self, address: &Address) -> Option<(Role, u64)> {
        self.lock().places.iter().find_map(|(role, places)| {
            let place = places.iter().find(|place| place.address == *address)?;
            Some((*role, place.generation))
        })
    }

    /// Did a helper of the journal move?
    pub(super) fn any(&self) -> bool {
        !self.lock().places.is_empty()
    }

    /// The newest place of each helper that moved.
    fn newest(&self) -> Vec<(Role, Place)> {
        let ledger = self.lock();
        let newest = ledger.places.iter();
        newest
            .filter_map(|(role, places)| Some((*role, places.last()?.clone())))
            .collect()
    }
}

/// The task of the topology whose process runs helper or replica `role`.
fn task_of(topology: &Topology, role: Role) -> Option<&Task> {
    let mut tasks = topology.tasks.iter();
    tasks.find(|task| match role {
        Role::Replica(index) => task.role == REPLICA && stateless_index(topology, task) == index,
        _ => helper_role(topology, task) == Some(role),
    })
}

/// The helper that `task` runs, or `None` when it runs another role.
pub(super) fn helper_role(topology: &Topology, task: &Task) -> Option<Role> {
    let index = || stateless_index(topology, task);
    match task.role {
        BATCHER => Some(Role::Batcher(index())),
        super::UNBATCHER => Some(Role::Unbatcher(index())),
        PROXY_LEADER => Some(Role::ProxyLeader(index())),
        _ => None,
    }
}

/// `role`, as the judges name it.
fn helper_ref(role: Role) -> HelperRef {
    let (Role::Batcher(index)
    | Role::Unbatcher(index)
    | Role::ProxyLeader(index)
    | Role::Replica(index)) = role
    else {
        panic!("{role:?} keeps its place");
    };
    HelperRef {
        role: role.name(),
        index,
    }
}

/// Whether `packet` is the pull of the new replica at `role` from the former
/// store of its place: it goes to the old place on purpose.
fn pulls_from_former(role: Role, packet: &Packet) -> bool {
    matches!(
        (role, packet),
        (
            Role::Replica(index),
            Packet::Peer {
                from,
                message: Message::CatchUpRequest { .. },
            },
        ) if *from == replica_node_id(index)
    )
}

/// The task that runs helper `task` at its place of `generation`: a later one
/// has a port of its own, so that nothing answers at an old address.
pub(super) fn helper_at(task: &Task, generation: u64) -> Task {
    let n = u16::try_from(generation - 1).ok();
    let n = n.filter(|n| *n < INCARNATIONS);
    incarnation(task, n.expect("a helper moves a few times in one run"))
}

fn place(task: &Task, generation: u64) -> Place {
    Place {
        generation,
        address: task_address(&helper_at(task, generation)),
    }
}

/// Runs until the helper `role` at its place of `generation` must stop: its
/// program (`config`) read of a later place, or the helper is lost for good, when
/// `loses` says that this run loses helpers.
pub(super) async fn leaves(
    ctx: &SimContext,
    config: &JournalConfig,
    (role, generation): (Role, u64),
    loses: bool,
) {
    let journal = JournalRef(config.journal.0);
    let registry = Registry::of(ctx.state(), journal);
    let booked = Booked::of(ctx.state(), journal);
    booked.runs(role, generation);
    let is_lost = loses && ctx.random().random_bool(0.5);
    let mut left = is_lost.then(|| Duration::from_millis(ctx.random().random_range(LIFE_MS)));
    let look = Duration::from_millis(LOOK_MS);
    loop {
        // A sleep fails when the run stops: no time passes any more.
        if ctx.time().sleep(look).await.is_err() {
            return std::future::pending().await;
        }
        if config
            .place(role)
            .is_some_and(|place| place.generation > generation)
        {
            return;
        }
        // A life counts only while the faults run.
        if let Some(left) = left.as_mut().filter(|_| !registry.quiet()) {
            *left = left.saturating_sub(look);
            if left.is_zero() {
                booked.lose(role, generation);
                return;
            }
        }
    }
}

/// Whether `packet` answers a question of the task that receives it. A helper
/// that was replaced can still run: a batcher asks a controller for the members
/// in force, and a node gives a batch back to the batcher that sent it.
fn is_answer(packet: &Packet) -> bool {
    match packet {
        Packet::Feedback { .. }
        | Packet::NotLeader { .. }
        | Packet::FromMatchmaker(_)
        | Packet::Answer { .. }
        | Packet::Reply(_)
        | Packet::ReplicaHolds { .. }
        | Packet::Underway { .. } => true,
        Packet::Peer { .. }
        | Packet::ToMatchmaker { .. }
        | Packet::Read { .. }
        | Packet::Call { .. }
        | Packet::AskFeedback { .. }
        | Packet::Submit { .. }
        | Packet::Propose { .. }
        | Packet::Results(_)
        | Packet::FromProxy { .. }
        | Packet::FormerHolds { .. } => false,
    }
}

/// Marks `packet`, which goes to a helper at a new place, when it is the work
/// of a helper.
fn mark_work(packet: &Packet) {
    match packet {
        Packet::Submit { .. } => {
            assert_sometimes!(true, "journal-sim: a batcher at a new place gets a request");
        }
        Packet::Results(_) => {
            assert_sometimes!(
                true,
                "journal-sim: an unbatcher at a new place gets results"
            );
        }
        Packet::Peer {
            message: Message::Accept { .. },
            ..
        } => {
            assert_sometimes!(
                true,
                "journal-sim: a proxy leader at a new place gets a slot"
            );
        }
        _ => {}
    }
}

/// One program: it reads the bookings, and tells its tasks.
#[derive(Clone)]
pub struct Program {
    booked: Booked,
    registry: Registry,
    /// The number of the program in the run: a process that restarts runs a new
    /// one, which knows nothing.
    number: u64,
    /// The highest generation of each helper that the tasks of the program were
    /// told.
    told: Arc<Mutex<BTreeMap<Role, u64>>>,
    config: JournalConfig,
    ctx: SimContext,
}

impl Program {
    /// The program of the task that runs under `config`.
    pub(super) fn new(ctx: &SimContext, config: &JournalConfig) -> Self {
        let journal = JournalRef(config.journal.0);
        let booked = Booked::of(ctx.state(), journal);
        let number = {
            let mut ledger = booked.lock();
            ledger.programs += 1;
            ledger.programs
        };
        Self {
            booked,
            registry: Registry::of(ctx.state(), journal),
            number,
            told: Arc::default(),
            config: config.clone(),
            ctx: ctx.clone(),
        }
    }

    fn record(&self, event: Event) {
        let now = u64::try_from(self.ctx.time().now().as_millis()).unwrap_or(u64::MAX);
        self.registry.record(now, event);
    }

    /// The tasks of the program know of the place of `generation` of `role`.
    fn tells(&self, role: Role, generation: u64) {
        let news = {
            let mut told = self.told.lock().unwrap_or_else(PoisonError::into_inner);
            let told = told.entry(role).or_insert(1);
            let news = generation > *told;
            *told = generation.max(*told);
            news
        };
        if news {
            self.record(Event::HelperTold {
                program: self.number,
                helper: helper_ref(role),
                generation,
            });
        }
    }

    /// Reads the bookings at drawn times, for ever.
    pub(super) async fn run(self) -> Infallible {
        let late = self.ctx.random().random_range(0..LATE_ONE_IN) == 0;
        loop {
            let wait = self.ctx.random().random_range(1..NEWS_MS + 1);
            if (self.ctx.time().sleep(Duration::from_millis(wait)).await).is_err() {
                match std::future::pending::<Infallible>().await {}
            }
            if late
                && chaos_ended_at().is_none()
                && self.ctx.random().random_range(0..LATE_READS_ONE_IN) != 0
            {
                continue;
            }
            for (role, place) in self.booked.newest() {
                let generation = place.generation;
                // The message of a proxy leader can have told the tasks first.
                let _news = self.config.move_task(role, place);
                self.tells(role, generation);
            }
            for node in self.booked.leaving() {
                self.config.leave_node(node);
            }
            for matchmaker in self.booked.matchmakers_leaving() {
                self.config.leave_matchmaker(matchmaker);
            }
        }
    }

    /// A task of the program sends `packet` to `to`. An answer goes to the
    /// address that its question named ([`is_answer`]): it says nothing of the
    /// places that the program knows.
    pub(super) fn sends(&self, to: &Address, packet: &Packet) {
        if is_answer(packet) {
            return;
        }
        let Some((role, generation)) = self.booked.at(to) else {
            return;
        };
        if generation > 1 {
            mark_work(packet);
        }
        if !pulls_from_former(role, packet) {
            self.record(Event::ToHelper {
                program: self.number,
                helper: helper_ref(role),
                generation,
            });
        }
    }

    /// `network` of a node of the program: the node learns where a proxy leader
    /// is when it takes its message, and where a replica is when that one says
    /// so. With [`Break::KeepsOldReplicas`] the node hears nothing of the
    /// latter. No wrapper goes around this one: a wrapper
    /// can hold a message back, as a slow link does
    /// ([`Slowed`](super::slow_leaver::Slowed)), and the node knows nothing of
    /// it meanwhile.
    pub(super) fn hears<N>(self, network: N, planted: Option<Break>) -> Hears<N> {
        Hears {
            inner: network,
            program: self,
            deaf: planted == Some(Break::KeepsOldReplicas),
        }
    }

    /// A node of the program takes `packet`: the message of a proxy leader tells
    /// it where that one runs, and so does the announcement of a replica.
    fn received(&self, packet: &Packet) {
        if let Some((index, place)) = announced(packet) {
            self.tells(Role::Replica(index), place.generation);
        }
        if let Packet::FromProxy {
            from: ProxyId(index),
            at,
            ..
        } = packet
            && let Ok(index) = usize::try_from(*index)
        {
            self.tells(Role::ProxyLeader(index), at.generation);
        }
    }
}

/// The network of a node whose program notes what the node learns
/// ([`Program::hears`]).
pub struct Hears<N> {
    inner: N,
    program: Program,
    /// The node does not hear where a replica says that it is.
    deaf: bool,
}

/// The replica that says in `packet` where it is, and the place.
fn announced(packet: &Packet) -> Option<(usize, &Place)> {
    match packet {
        Packet::Feedback {
            feedback: Feedback::ReplicaAnnounce { index, place },
            ..
        } => Some((*index, place)),
        _ => None,
    }
}

impl<N: Network> Network for Hears<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        loop {
            let packet = self.inner.receive().await?;
            self.program.received(&packet);
            if !(self.deaf && announced(&packet).is_some()) {
                return Ok(packet);
            }
        }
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
