//! The acceptance tests of the owner of the matchmaker set (#1766
//! (matchmaker failure: one owner)): a journal controller can change, two
//! can run the same handover at once, and one can stop at any step of a
//! handover while another one, or its own next run, ends it.
//!
//! The matchmakers are the cores of `paros-consensus`, in memory; the
//! packets go through one queue in the order that a schedule picks, so
//! each test walks many orders with no random source.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use paros_consensus::matchmaker::{
    FromMatchmaker, MatchmakerPhase, MemRegistry, ReconfigureOutcome, ReconfigurePurpose,
    ReconfigureReply, ReconfigureRequest, ReconfigurerPhase, ToMatchmaker,
};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_consensus::{Ballot, Matchmaker, NodeId, journal::JournalId};

use moonpool_buggify::shard::{Declaration, Keep};

use super::{Controller, Policy};
use crate::config::{Address, JournalConfig, endpoint_of};
use crate::ports::{Network, Random};
use crate::shard;
use crate::shard::tests::ClearSink;
use crate::wire::{ChangeRefusal, ClientAnswer, Feedback, Packet};

/// The packets in flight, shared by every controller of a test.
type Queue = Rc<RefCell<VecDeque<(Address, Packet)>>>;

/// The machines that the failure detector of every controller finds dead.
type Dead = Rc<RefCell<BTreeSet<Address>>>;

/// A network that puts each packet it sends in the shared queue.
struct Queued(Queue, Dead);

impl Network for Queued {
    fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
        self.0.borrow_mut().push_back((to.clone(), packet));
        std::future::ready(Ok(()))
    }

    fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
        std::future::pending()
    }

    fn host(&self, address: &Address) -> String {
        address.0.clone()
    }

    fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
        None
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.1.borrow().contains(address)
    }
}

/// A random source that counts up from its seed: each controller run gets
/// a seed of its own, so two runs draw two run ids.
struct Counter(std::cell::Cell<u64>);

impl Random for Counter {
    fn between(&self, low: u64, high: u64) -> u64 {
        self.0.set(self.0.get() + 1);
        low + self.0.get() % (high - low)
    }
}

const POLICY: Policy = Policy {
    max_age: 4,
    silent_windows: 2,
    install_ticks: 8,
};

/// The shards that stand, as the fault engine of a simulation holds them:
/// for each name, its rule and its sets of members (the members, and the
/// next members of a move).
#[derive(Default)]
struct Ledger(BTreeMap<String, (Keep, Vec<Vec<String>>)>);

/// A shard sink that writes each declaration into a shared [`Ledger`].
struct Recording(Rc<RefCell<Ledger>>);

impl moonpool_buggify::shard::Sink for Recording {
    fn declare(&self, declaration: Declaration) {
        let mut ledger = self.0.borrow_mut();
        let Some(declared) = declaration.sets else {
            ledger.0.remove(&declaration.name);
            return;
        };
        let keep = declaration
            .keep
            .or_else(|| ledger.0.get(&declaration.name).map(|(keep, _)| *keep))
            .expect("the first declaration of a shard gives its rule");
        let hosts = |replicas: Vec<moonpool_buggify::shard::Replica>| {
            replicas
                .iter()
                .map(|replica| replica.address().to_owned())
                .collect()
        };
        let sets = declared.into_iter().map(hosts).collect();
        ledger.0.insert(declaration.name, (keep, sets));
    }
}

/// Installs a [`Recording`] sink, and declares what the handle declares
/// before the first handover: the first set and its pool.
fn record_shards(config: &JournalConfig) -> (Rc<RefCell<Ledger>>, ClearSink) {
    let ledger = Rc::new(RefCell::new(Ledger::default()));
    let sink = ClearSink::install(Box::new(Recording(Rc::clone(&ledger))));
    let host = |address: &Address| address.0.clone();
    let set = MatchmakerSet::new(MatchmakerGeneration(0), config.matchmaker_members.clone());
    shard::declare_matchmakers(config, &set, set.members(), &host);
    shard::declare_matchmaker_pool(config, set.members().len(), &host);
    (ledger, sink)
}

impl Ledger {
    /// Whether every fault that the shards permit leaves a quorum of `set`
    /// among `holders`: one shard alone must keep it, since the engine
    /// keeps each shard on its own. The hosts of every shard that keeps all
    /// its members stay together.
    fn keeps_quorum(&self, set: &MatchmakerSet, holders: &BTreeSet<MatchmakerId>) -> bool {
        let id = |host: &str| -> Option<MatchmakerId> {
            host.strip_prefix("mm-")
                .and_then(|id| id.parse().ok())
                .map(MatchmakerId)
                .filter(|id| holders.contains(id))
        };
        let pinned: BTreeSet<MatchmakerId> = self
            .0
            .values()
            .filter(|(keep, _)| *keep == Keep::All)
            .flat_map(|(_, sets)| sets.iter().flatten())
            .filter_map(|host| id(host))
            .collect();
        if set.has_quorum(&pinned) {
            return true;
        }
        self.0.values().any(|(keep, sets)| {
            sets.iter().any(|members| {
                // The worst case: the engine keeps the members outside
                // `holders` first.
                let kept = members.iter().filter_map(|host| id(host));
                let outside = members.len() - kept.clone().count();
                let need = keep.needs(members.len()).saturating_sub(outside);
                set.has_quorum(&kept.take(need).collect())
            })
        })
    }

    /// The names of the owner bookings that stand.
    fn owner_bookings(&self) -> Vec<&String> {
        self.0
            .keys()
            .filter(|name| name.contains("matchmaker handover by"))
            .collect()
    }
}

/// Three nodes, matchmakers 0, 1 and 2 in the first set, and matchmakers 3
/// and 4 spares; controllers 100 and 101.
fn journal() -> JournalConfig {
    let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = [0, 1, 2, 3, 4].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
    JournalConfig::new(JournalId(1), nodes, matchmakers)
        .with_members([1, 2, 3].map(NodeId))
        .with_matchmaker_members([0, 1, 2].map(MatchmakerId))
        .with_controllers([100, 101].map(|c| (NodeId(c), Address(format!("controller-{c}")))))
}

/// The set of `generation` that a handover chose, with the address of each
/// member (#1869 (pool refills)).
fn handed_over<const N: usize>(generation: u64, members: [u64; N]) -> MatchmakerSet {
    let members = members.map(MatchmakerId).to_vec();
    let endpoints = members
        .iter()
        .map(|id| (*id, endpoint_of(&Address(format!("mm-{}", id.0)))))
        .collect();
    MatchmakerSet::new(MatchmakerGeneration(generation), members).with_endpoints(endpoints)
}

fn first_set() -> MatchmakerSet {
    MatchmakerSet::new(
        MatchmakerGeneration(0),
        [0, 1, 2].map(MatchmakerId).to_vec(),
    )
}

fn done<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("a send to the queue is at once"),
    }
}

/// The matchmakers of the journal, the queue and the controllers that run.
struct World<'a> {
    config: &'a JournalConfig,
    queue: Queue,
    matchmakers: BTreeMap<MatchmakerId, Matchmaker>,
    controllers: BTreeMap<NodeId, Controller<'a, Queued>>,
    /// The matchmakers that are down: a packet to one is lost, and the controllers find
    /// it dead from the next beat on.
    down: Vec<MatchmakerId>,
    dead: Dead,
    /// A packet that this returns true for is lost.
    lose: fn(&Address, &Packet) -> bool,
    /// The answers that reached an address that is no matchmaker and no
    /// controller (an operator).
    answers: Vec<(Address, Packet)>,
    /// The shards that the controllers declared, checked after each packet
    /// and each beat when a test records them.
    ledger: Option<Rc<RefCell<Ledger>>>,
    /// Clears the sink of [`Self::ledger`] when the test ends.
    _sink: Option<ClearSink>,
}

impl<'a> World<'a> {
    fn new(config: &'a JournalConfig) -> Self {
        let matchmakers = config
            .matchmakers
            .keys()
            .map(|&id| {
                let image = MemRegistry::formatted();
                let core =
                    Matchmaker::new(&config.matchmaker_config(id), &image, config.core_limits());
                (id, core)
            })
            .collect();
        World {
            config,
            queue: Rc::default(),
            matchmakers,
            controllers: BTreeMap::new(),
            down: Vec::new(),
            dead: Dead::default(),
            lose: |_, _| false,
            answers: Vec::new(),
            ledger: None,
            _sink: None,
        }
    }

    /// [`Self::new`], with the shards that the controllers declare
    /// recorded and checked ([`Self::check_shards`]).
    fn recorded(config: &'a JournalConfig) -> Self {
        let (ledger, sink) = record_shards(config);
        World {
            ledger: Some(ledger),
            _sink: Some(sink),
            ..Self::new(config)
        }
    }

    /// Checks that the shards settled with the handovers: no owner booking
    /// stands, and the only matchmaker set shard is the shard of `set`, the
    /// set in force, which names its members with no next set.
    fn assert_shards_settled(&self, set: &MatchmakerSet) {
        let ledger = self.ledger.as_ref().expect("the test records its shards");
        let ledger = ledger.borrow();
        assert!(
            ledger.owner_bookings().is_empty(),
            "every owner booking ends: {:?}",
            ledger.0
        );
        let members = set.members().iter();
        let members = members.map(|id| self.config.matchmakers[id].0.clone());
        let members: Vec<String> = members.collect();
        let sets = shard::matchmaker_sets(self.config.journal);
        let standing: Vec<_> = ledger
            .0
            .iter()
            .filter(|(name, _)| name.starts_with(&sets))
            .collect();
        let name = shard::matchmakers(self.config.journal, set.generation);
        let shape = (Keep::AtLeast(shard::quorum_size(set)), vec![members]);
        assert_eq!(
            standing,
            [(&name, &shape)],
            "only the shard of the set in force stands, with its members"
        );
    }

    /// Checks that the shards keep what a fault must leave. Until a quorum
    /// of the latest chosen set serves it, a quorum of the set before it
    /// (the votes of its decree tell which set was chosen). And a quorum of
    /// the members of the latest chosen set that hold its bootstrap: no
    /// later owner can bootstrap a member again.
    fn check_shards(&self) {
        let Some(ledger) = &self.ledger else {
            return;
        };
        let ledger = ledger.borrow();
        let mut known: BTreeMap<MatchmakerGeneration, MatchmakerSet> = BTreeMap::new();
        for core in self.matchmakers.values() {
            known.insert(core.set().generation, core.set().clone());
            if let Some(successor) = core.successor() {
                known.insert(successor.generation, successor.clone());
            }
        }
        let (_, chosen) = known.last_key_value().expect("the first set is known");
        let every = |set: &MatchmakerSet| set.members().iter().copied().collect();
        if chosen.generation.0 == 0 {
            assert!(
                ledger.keeps_quorum(chosen, &every(chosen)),
                "no set is chosen yet: the first set keeps a quorum: {:?}",
                ledger.0
            );
            return;
        }
        // A member that served the chosen set holds it, also once it stops.
        let serving: BTreeSet<MatchmakerId> = self
            .matchmakers
            .iter()
            .filter(|(_, core)| {
                core.set() == chosen
                    && matches!(
                        core.phase(),
                        MatchmakerPhase::Active | MatchmakerPhase::Stopped
                    )
            })
            .map(|(id, _)| *id)
            .collect();
        if !chosen.has_quorum(&serving) {
            let before = &known[&MatchmakerGeneration(chosen.generation.0 - 1)];
            assert!(
                ledger.keeps_quorum(before, &every(before)),
                "no quorum of {chosen:?} serves it: {before:?} keeps a quorum: {:?}",
                ledger.0
            );
        }
        let holders: BTreeSet<MatchmakerId> = self
            .matchmakers
            .iter()
            .filter(|(id, core)| {
                serving.contains(id)
                    || core
                        .hard_state()
                        .pending
                        .iter()
                        .any(|pending| pending.set == *chosen)
            })
            .map(|(id, _)| *id)
            .collect();
        assert!(
            ledger.keeps_quorum(chosen, &holders),
            "the chosen set {chosen:?} keeps a quorum of its holders {holders:?}: {:?}",
            ledger.0
        );
    }

    /// Starts controller `id` with no memory, on a run of its own.
    fn boot(&mut self, id: u64, seed: u64) {
        self.boot_on(self.config, id, seed);
    }

    /// [`Self::boot`] on `config`, a later configuration of the journal.
    fn boot_on(&mut self, config: &'a JournalConfig, id: u64, seed: u64) {
        let id = NodeId(id);
        let controller = Controller::new(
            config,
            id,
            config.controllers[&id].clone(),
            Queued(Rc::clone(&self.queue), Rc::clone(&self.dead)),
            &Counter(std::cell::Cell::new(seed)),
            POLICY,
        );
        self.controllers.insert(id, controller);
    }

    /// Controller `id` stops: it forgets all it held.
    fn stop(&mut self, id: u64) {
        self.controllers.remove(&NodeId(id));
    }

    /// Controller `id` starts a handover of `set` toward `target`.
    fn run(&mut self, id: u64, set: &MatchmakerSet, target: impl IntoIterator<Item = u64>) {
        let controller = self.controllers.get_mut(&NodeId(id)).expect("it runs");
        let target = target.into_iter().map(MatchmakerId).collect();
        assert!(
            done(controller.run_handover(set, target)),
            "the handover starts"
        );
    }

    /// Delivers one packet: the front of the queue, or its back when `back`,
    /// then checks the shards. Whether one was in flight.
    fn deliver(&mut self, back: bool) -> bool {
        let delivered = self.deliver_one(back);
        self.check_shards();
        delivered
    }

    /// [`Self::deliver`], with no check.
    fn deliver_one(&mut self, back: bool) -> bool {
        let next = if back {
            self.queue.borrow_mut().pop_back()
        } else {
            self.queue.borrow_mut().pop_front()
        };
        let Some((to, packet)) = next else {
            return false;
        };
        if (self.lose)(&to, &packet) {
            return true;
        }
        let matchmaker = self
            .config
            .matchmakers
            .iter()
            .find_map(|(id, address)| (*address == to).then_some(*id));
        if matchmaker.is_some_and(|id| self.down.contains(&id)) {
            return true;
        }
        if let (Some(id), Packet::ToMatchmaker { request, reply_to }) = (matchmaker, &packet) {
            let core = self
                .matchmakers
                .get_mut(&id)
                .expect("a matchmaker of the pool");
            core.step(request.clone());
            let ready = core.ready();
            let replies = ready.replies();
            ready.advance();
            for (_, reply) in replies {
                let packet = Packet::FromMatchmaker(reply);
                self.queue
                    .borrow_mut()
                    .push_back((reply_to.clone(), packet));
            }
            return true;
        }
        if matches!(packet, Packet::Answer { .. }) {
            self.answers.push((to, packet));
            return true;
        }
        let controller = self
            .controllers
            .values_mut()
            .find(|controller| controller.me == to);
        if let (Some(controller), Packet::FromMatchmaker(FromMatchmaker::Reconfigure(_))) =
            (controller, &packet)
        {
            done(controller.take(packet));
        }
        // A packet to a controller that stopped is lost.
        true
    }

    /// Delivers `count` packets in the order that `schedule` picks (bit `i`
    /// set: the `i`-th packet is the back of the queue). How many it
    /// delivered.
    fn deliver_some(&mut self, count: usize, schedule: u64) -> usize {
        let mut delivered = 0;
        while delivered < count && self.deliver(schedule >> (delivered % 64) & 1 == 1) {
            delivered += 1;
        }
        delivered
    }

    /// Each matchmaker that runs reports to each controller, as a matchmaker
    /// answers the feedback ask of a controller.
    fn report(&mut self) {
        let down = self
            .down
            .iter()
            .map(|id| self.config.matchmakers[id].clone());
        self.dead.replace(down.collect());
        let feedback: Vec<_> = self
            .matchmakers
            .iter()
            .filter(|(id, _)| !self.down.contains(id))
            .map(|(_, core)| core.feedback())
            .collect();
        for controller in self.controllers.values_mut() {
            for feedback in &feedback {
                let packet = Packet::Feedback {
                    ask: controller.asked,
                    feedback: Feedback::Matchmaker(Box::new(feedback.clone())),
                };
                done(controller.take(packet));
            }
        }
    }

    /// One whole beat of each controller, its rules included, then every
    /// packet in flight.
    fn beat(&mut self, seed: u64) {
        self.report();
        let random = Counter(std::cell::Cell::new(seed));
        for controller in self.controllers.values_mut() {
            done(controller.beat(&random));
        }
        self.check_shards();
        while self.deliver(false) {}
    }

    /// Beats ([`Self::beat`]) until `member` serves a set later than `set`, and
    /// settles: the rules of the controllers ended the handover to `set`, then
    /// replaced its lost member. The set that every member serves.
    fn beat_until_a_set_past(
        &mut self,
        set: &MatchmakerSet,
        member: MatchmakerId,
    ) -> MatchmakerSet {
        for beat in 0..400 {
            self.beat(beat);
            let latest = self.matchmakers[&member].feedback();
            if latest.active && latest.set.generation > set.generation {
                self.settle(0);
                let chosen = self.chosen_at(set.generation.0 + 1);
                self.assert_shards_settled(&chosen);
                return chosen;
            }
        }
        panic!("matchmaker {} serves no set past {set:?}", member.0);
    }

    /// Delivers until nothing is in flight, with a beat of each controller
    /// every `beat` packets, so that a controller re-sends what a stopped
    /// one left unanswered, and gives up what cannot end.
    fn settle(&mut self, schedule: u64) {
        for round in 0..400 {
            let quiet = self.deliver_some(16, schedule.rotate_left(round)) == 0;
            let random = Counter(std::cell::Cell::new(u64::from(round)));
            self.report();
            for controller in self.controllers.values_mut() {
                controller.end_passed_bookings();
                done(controller.beat_handover(&random));
            }
            self.check_shards();
            let busy = self
                .controllers
                .values()
                .any(|controller| controller.handover.is_busy());
            if quiet && !busy && self.queue.borrow().is_empty() {
                return;
            }
        }
        panic!("the handover does not end");
    }

    /// The one set that the matchmakers chose to follow `first_set()`: every
    /// matchmaker that knows a successor or serves generation 1 names the
    /// same set, and each member of that set serves it.
    fn chosen(&self) -> MatchmakerSet {
        self.chosen_at(1)
    }

    /// [`Self::chosen`] for the set of `generation`. A member that is down
    /// is not asked.
    fn chosen_at(&self, generation: u64) -> MatchmakerSet {
        let mut chosen: Option<MatchmakerSet> = None;
        let mut agree = |set: &MatchmakerSet| {
            if set.generation.0 != generation {
                return;
            }
            match &chosen {
                Some(known) => assert_eq!(known, set, "two sets chosen for one generation"),
                None => chosen = Some(set.clone()),
            }
        };
        for core in self.matchmakers.values() {
            if let Some(successor) = core.successor() {
                agree(successor);
            }
            let feedback = core.feedback();
            if feedback.active {
                agree(&feedback.set);
            }
        }
        let chosen = chosen.expect("a set is chosen");
        for member in chosen.members().iter().filter(|id| !self.down.contains(id)) {
            let feedback = self.matchmakers[member].feedback();
            assert!(
                feedback.active && feedback.set == chosen,
                "matchmaker {} serves the chosen set: {feedback:?}",
                member.0
            );
        }
        chosen
    }
}

/// How many packets a whole handover of one controller takes, with no
/// fault: the steps that the stop tests cut at.
fn steps_of_one_handover() -> usize {
    let config = journal();
    let mut world = World::recorded(&config);
    world.boot(100, 1);
    world.run(100, &first_set(), [0, 1, 3]);
    let mut steps = 0;
    while world.deliver(false) {
        steps += 1;
    }
    assert!(steps > 10, "a handover has its steps: {steps}");
    let chosen = world.chosen();
    assert_eq!(chosen.members(), [0, 1, 3].map(MatchmakerId));
    steps
}

#[test]
fn two_controllers_that_run_the_same_handover_choose_one_set() {
    for schedule in 0..64u64 {
        let config = journal();
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.boot(101, 1_000);
        world.run(100, &first_set(), [0, 1, 3]);
        world.run(101, &first_set(), [1, 2, 4]);
        world.settle(schedule.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let chosen = world.chosen();
        world.assert_shards_settled(&chosen);
        assert!(
            chosen.members() == [0, 1, 3].map(MatchmakerId)
                || chosen.members() == [1, 2, 4].map(MatchmakerId),
            "the chosen set is the target of one controller: {chosen:?}"
        );
    }
}

#[test]
fn another_controller_ends_a_handover_that_one_left_at_any_step() {
    let steps = steps_of_one_handover();
    for cut in 0..=steps {
        let config = journal();
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.run(100, &first_set(), [0, 1, 3]);
        world.deliver_some(cut, 0);
        world.stop(100);
        // A fresh controller meets a set that may be stopped, half
        // bootstrapped, half decided or chosen and not published.
        world.boot(101, 1_000);
        world.run(101, &first_set(), [1, 2, 4]);
        world.settle(0);
        let chosen = world.chosen();
        world.assert_shards_settled(&chosen);
        if cut == steps {
            assert_eq!(chosen.members(), [0, 1, 3].map(MatchmakerId), "it was done");
        }
    }
}

#[test]
fn the_next_run_of_a_controller_ends_the_handover_of_its_last_run() {
    let steps = steps_of_one_handover();
    for cut in 0..=steps {
        let config = journal();
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.run(100, &first_set(), [0, 1, 3]);
        world.deliver_some(cut, 0);
        // The controller reboots: same id, no memory, a new run id. A late
        // answer to its last run reaches the new one.
        world.stop(100);
        world.boot(100, 7_000);
        world.run(100, &first_set(), [0, 1, 3]);
        world.settle(u64::MAX);
        let chosen = world.chosen();
        assert_eq!(chosen.members(), [0, 1, 3].map(MatchmakerId));
        world.assert_shards_settled(&chosen);
    }
}

/// The next run of a controller hands over to another target, but the old
/// set can still choose the target of the last run. Only three members of
/// that target took its bootstrap, so all three stay over the restart.
#[test]
fn a_restarted_controller_keeps_the_target_of_its_last_run() {
    fn bootstrap_to_0_or_2(to: &Address, packet: &Packet) -> bool {
        ["mm-0", "mm-2"].contains(&to.0.as_str()) && is_bootstrap(packet)
    }
    let config = journal_of_five();
    let first = MatchmakerSet::new(MatchmakerGeneration(0), (0..5).map(MatchmakerId).collect());
    let start = || {
        let mut world = World::recorded(&config);
        world.lose = bootstrap_to_0_or_2;
        world.boot(100, 1);
        world.run(100, &first, [0, 2, 3, 4, 5]);
        world
    };
    let steps = {
        let mut world = start();
        std::iter::from_fn(|| world.deliver(false).then_some(())).count()
    };
    let mut adopted = 0;
    for cut in 0..=steps {
        let mut world = start();
        world.deliver_some(cut, 0);
        let chose = matches!(
            world.controllers[&NodeId(100)].handover.phase(),
            ReconfigurerPhase::Publishing { .. }
        );
        world.stop(100);
        let told = |world: &World| {
            let mut successors = world.matchmakers.values().filter_map(Matchmaker::successor);
            successors.any(|set| set.contains(MatchmakerId(5)))
        };
        let known = chose || told(&world);
        world.lose = |_, _| false;
        world.boot(100, 7_000);
        world.run(100, &first, [0, 1, 2, 3, 4]);
        world.settle(0);
        adopted += usize::from(!known && told(&world));
    }
    assert!(adopted > 0, "a next run adopts the target of the last one");
}

/// The booking of two runs of one controller, with a target each, ends
/// once the chosen set serves.
#[test]
fn a_booking_of_two_runs_ends() {
    let config = journal_of_five();
    let first = MatchmakerSet::new(MatchmakerGeneration(0), (0..5).map(MatchmakerId).collect());
    for cut in 0..=2 * steps_of_one_handover() {
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.run(100, &first, [0, 2, 3, 4, 5]);
        world.deliver_some(cut, 0);
        world.stop(100);
        world.boot(100, 7_000);
        world.run(100, &first, [0, 1, 2, 3, 4]);
        world.settle(0);
        let chosen = world.chosen();
        world.assert_shards_settled(&chosen);
    }
}

#[test]
fn a_member_that_missed_its_chosen_does_not_block_the_next_stop() {
    let config = journal();
    let mut world = World::recorded(&config);
    // The handover to {0, 1, 3} chooses its set, but the `Chosen` to 3 is
    // lost for good: 3 holds the bootstrap and stays inactive. The owner
    // stops before it tells 3 again.
    world.lose = |to, packet| {
        to.0 == "mm-3"
            && matches!(
                packet,
                Packet::ToMatchmaker {
                    request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                        purpose: ReconfigurePurpose::Chosen { .. },
                        ..
                    }),
                    ..
                }
            )
    };
    world.boot(100, 1);
    world.run(100, &first_set(), [0, 1, 3]);
    while world.deliver(false) {}
    world.stop(100);
    let next = handed_over(1, [0, 1, 3]);
    assert!(
        !world.matchmakers[&MatchmakerId(3)].feedback().active,
        "3 missed it"
    );
    // Then matchmaker 1 is down. A stop of {0, 1, 3} closes only with 3:
    // the next owner tells 3 the set when 3 refuses the stop.
    world.lose = |_, _| false;
    world.down.push(MatchmakerId(1));
    world.boot(101, 1_000);
    world.run(101, &next, [0, 3, 4]);
    world.settle(0);
    assert_eq!(world.chosen_at(2).members(), [0, 3, 4].map(MatchmakerId));
}

#[test]
fn a_member_whose_chosen_is_lost_learns_the_set_at_the_next_resend() {
    thread_local! {
        static LOST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    fn chosen_to_3(to: &Address, packet: &Packet) -> bool {
        to.0 == "mm-3"
            && matches!(
                packet,
                Packet::ToMatchmaker {
                    request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                        purpose: ReconfigurePurpose::Chosen { .. },
                        ..
                    }),
                    ..
                }
            )
    }
    let config = journal();
    let mut world = World::recorded(&config);
    // The handover to {0, 1, 3} chooses its set, but every `Chosen` to 3
    // is lost: 3 holds the bootstrap and stays inactive.
    world.lose = chosen_to_3;
    world.boot(100, 1);
    world.run(100, &first_set(), [0, 1, 3]);
    while world.deliver(false) {}
    world.stop(100);
    let next = handed_over(1, [0, 1, 3]);
    // Matchmaker 1 is down, so the stop of {0, 1, 3} by the next owner
    // waits for 3. The first `Chosen` that this owner sends to 3 is lost
    // too: the owner tells 3 again at its next re-send, and the stop
    // closes before the owner gives the handover up.
    world.lose = |to, packet| chosen_to_3(to, packet) && !LOST.with(|lost| lost.replace(true));
    world.down.push(MatchmakerId(1));
    world.boot(101, 1_000);
    world.run(101, &next, [0, 3, 4]);
    world.settle(0);
    assert!(
        LOST.with(std::cell::Cell::get),
        "the first `Chosen` was lost"
    );
    assert_eq!(world.chosen_at(2).members(), [0, 3, 4].map(MatchmakerId));
}

#[test]
fn a_member_with_no_bootstrap_does_not_trade_chosen_and_refusal_for_ever() {
    let config = journal();
    let mut world = World::recorded(&config);
    // The handover to {0, 1, 3} chooses its set while every packet to 3 is
    // lost: 3 never takes the bootstrap, and still holds no set.
    world.lose = |to, _| to.0 == "mm-3";
    world.boot(100, 1);
    world.run(100, &first_set(), [0, 1, 3]);
    while world.deliver(false) {}
    world.stop(100);
    let next = handed_over(1, [0, 1, 3]);
    // Then matchmaker 1 is down, and the next owner stops {0, 1, 3}: the
    // stop waits for 3. Member 3 refuses with an older set, and refuses
    // each `Chosen` of {0, 1, 3} in the same way: the owner tells it once
    // until its next re-send, so the packets in flight end with no beat.
    world.lose = |_, _| false;
    world.down.push(MatchmakerId(1));
    world.boot(101, 1_000);
    world.run(101, &next, [0, 3, 4]);
    let delivered = world.deliver_some(10_000, 0);
    assert!(delivered < 10_000, "the packets in flight end: {delivered}");
}

#[test]
fn an_owner_that_meets_a_chosen_set_tells_its_members() {
    let config = journal();
    let mut world = World::recorded(&config);
    // The handover to {2, 3, 4} chooses its set, and 0 and 1 learn it, but
    // every `Chosen` to a member of the set is lost and the owner stops: no
    // member of the set serves it, so none can publish it.
    world.lose = |to, packet| {
        ["mm-2", "mm-3", "mm-4"].contains(&to.0.as_str())
            && matches!(
                packet,
                Packet::ToMatchmaker {
                    request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                        purpose: ReconfigurePurpose::Chosen { .. },
                        ..
                    }),
                    ..
                }
            )
    };
    world.boot(100, 1);
    world.run(100, &first_set(), [2, 3, 4]);
    while world.deliver(false) {}
    world.stop(100);
    for member in [2, 3, 4] {
        assert!(
            !world.matchmakers[&MatchmakerId(member)].feedback().active,
            "{member} missed it"
        );
    }
    // The next owner stops the set before it, 0 and 1 name the chosen set,
    // and the owner tells each member of it.
    world.lose = |_, _| false;
    world.boot(101, 1_000);
    world.run(101, &first_set(), [0, 1, 3]);
    world.settle(0);
    let chosen = world.chosen();
    assert_eq!(chosen.members(), [2, 3, 4].map(MatchmakerId));
    world.assert_shards_settled(&chosen);
}

/// [`an_owner_that_meets_a_chosen_set_tells_its_members`], with the
/// `Chosen` requests of the second owner lost too: the second owner takes
/// the chosen set as its target, so its run stays busy and sends the
/// bootstrap and the `Chosen` again on its beats, until each member serves
/// the set.
#[test]
fn an_owner_tells_a_chosen_set_again_when_its_publish_is_lost() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.lose = |to, packet| {
        ["mm-2", "mm-3", "mm-4"].contains(&to.0.as_str())
            && matches!(
                packet,
                Packet::ToMatchmaker {
                    request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                        purpose: ReconfigurePurpose::Chosen { .. },
                        ..
                    }),
                    ..
                }
            )
    };
    world.boot(100, 1);
    world.run(100, &first_set(), [2, 3, 4]);
    while world.deliver(false) {}
    world.stop(100);
    // The next owner meets the chosen set, and its first `Chosen` requests
    // are lost as well.
    world.boot(101, 1_000);
    world.run(101, &first_set(), [0, 1, 3]);
    while world.deliver(false) {}
    for member in [2, 3, 4] {
        assert!(
            !world.matchmakers[&MatchmakerId(member)].feedback().active,
            "{member} missed it"
        );
    }
    assert!(
        world.controllers[&NodeId(101)].handover.is_busy(),
        "the owner keeps its run on the chosen set to tell it again"
    );
    world.lose = |_, _| false;
    world.settle(0);
    let chosen = world.chosen();
    assert_eq!(chosen.members(), [2, 3, 4].map(MatchmakerId));
    world.assert_shards_settled(&chosen);
}

/// Whether `packet` is a `Chosen` request to a matchmaker other than 1.
fn chosen_past_1(to: &Address, packet: &Packet) -> bool {
    to.0 != "mm-1" && is_chosen(packet)
}

/// Whether `packet` is a `Chosen` request.
fn is_chosen(packet: &Packet) -> bool {
    matches!(
        packet,
        Packet::ToMatchmaker {
            request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                purpose: ReconfigurePurpose::Chosen { .. },
                ..
            }),
            ..
        }
    )
}

/// Whether `packet` asks a matchmaker to stop its set.
fn is_stop(packet: &Packet) -> bool {
    matches!(
        packet,
        Packet::ToMatchmaker {
            request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                purpose: ReconfigurePurpose::Stop { .. },
                ..
            }),
            ..
        }
    )
}

/// Whether `packet` brings a matchmaker a page of a bootstrap.
fn is_bootstrap(packet: &Packet) -> bool {
    matches!(
        packet,
        Packet::ToMatchmaker {
            request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                purpose: ReconfigurePurpose::Bootstrap { .. },
                ..
            }),
            ..
        }
    )
}

/// The matchmakers that a `Chosen` in flight goes to.
fn told(world: &World<'_>) -> BTreeSet<String> {
    let queue = world.queue.borrow();
    let chosen = queue.iter().filter(|(_, packet)| is_chosen(packet));
    chosen.map(|(to, _)| to.0.clone()).collect()
}

/// The handover from {0, 1, 2} to {1, 2, 3} chose its set, only matchmaker 1
/// learned it, the owner stopped, and matchmaker 0 is lost. The next owner
/// stops {0, 1, 2} again (item M1b), with the same target or another one:
/// the stop needs 1 and 2, but 1 serves the later set and names no
/// successor. The owner tells 2 and 3 the set that 1 serves, and tells them
/// again when its first `Chosen` requests are lost.
#[test]
fn an_owner_whose_stop_meets_a_member_that_moved_on_tells_the_later_set() {
    for target in [[1, 2, 3], [1, 2, 4]] {
        let config = journal();
        let mut world = World::recorded(&config);
        world.lose = chosen_past_1;
        world.boot(100, 1);
        world.run(100, &first_set(), [1, 2, 3]);
        while world.deliver(false) {}
        world.stop(100);
        let serves = |world: &World<'_>, member| {
            let feedback = world.matchmakers[&MatchmakerId(member)].feedback();
            feedback.active && feedback.set.generation == MatchmakerGeneration(1)
        };
        assert!(serves(&world, 1), "1 learned the set");
        assert!(!serves(&world, 2) && !serves(&world, 3), "2 and 3 missed");
        world.down.push(MatchmakerId(0));
        world.boot(101, 1_000);
        world.run(101, &first_set(), target);
        let mut first = BTreeSet::new();
        while world.deliver(false) {
            first.append(&mut told(&world));
        }
        assert_eq!(
            first,
            ["mm-2", "mm-3"].map(String::from).into(),
            "the refusal of 1 makes the owner tell 2 and 3"
        );
        assert!(!serves(&world, 2), "the first `Chosen` is lost");
        world.lose = |_, _| false;
        // The run is given up, because 0 is dead: the rules tell the set again (item M3).
        for beat in 0..20 {
            world.beat(beat);
        }
        world.settle(0);
        let chosen = world.chosen();
        assert_eq!(chosen.members(), [1, 2, 3].map(MatchmakerId));
        world.assert_shards_settled(&chosen);
    }
}

/// The handover from {0, 1, 2} to {1, 2, 3} chose its set, 1 and 3 serve it,
/// and 2 holds its bootstrap and missed the `Chosen`. The owner stopped, and
/// 0 and 1 are lost. The stop of {0, 1, 2} never closes, and its only member
/// left serves nothing: only the feedback of 3, which was never a member of
/// {0, 1, 2}, says that {1, 2, 3} is chosen. The next owner tells 2 that set,
/// and then a majority serves it.
#[test]
fn an_owner_whose_stop_meets_no_member_that_moved_on_tells_the_set_a_new_member_serves() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.lose = |to, packet| to.0 == "mm-2" && is_chosen(packet);
    world.boot(100, 1);
    world.run(100, &first_set(), [1, 2, 3]);
    while world.deliver(false) {}
    world.stop(100);
    let serves = |world: &World<'_>, member| {
        let feedback = world.matchmakers[&MatchmakerId(member)].feedback();
        feedback.active && feedback.set.generation == MatchmakerGeneration(1)
    };
    assert!(serves(&world, 1) && serves(&world, 3), "1 and 3 serve it");
    assert!(!serves(&world, 2), "2 missed it");
    world.down.extend([0, 1].map(MatchmakerId));
    world.boot(101, 1_000);
    // The feedback of 3 says nothing of a run toward another target.
    world.lose = |_, _| false;
    world.run(101, &first_set(), [1, 2, 4]);
    world.settle(0);
    assert!(!serves(&world, 2), "no owner tells a set that it guessed");
    world.run(101, &first_set(), [1, 2, 3]);
    world.settle(0);
    assert!(serves(&world, 2), "the owner tells 2 the set that 3 serves");
}

/// The handover from {0, 1, 2} to {1, 2, 3} chose its set before 1 got its
/// bootstrap. 0, 1 and 2 recorded the set, only 2 serves it, the owner
/// stopped, and 3 is lost. The feedback of no member says that a handover
/// did not finish, and no `Chosen` helps 1. The rules of the next controller
/// give 1 the bootstrap again, then replace 3 with a spare.
#[test]
fn the_rules_end_a_handover_that_every_frozen_member_knows() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.lose = |to, packet| to.0 == "mm-1" && is_bootstrap(packet);
    world.boot(100, 1);
    world.run(100, &first_set(), [1, 2, 3]);
    while world.deliver(false) {}
    world.stop(100);
    world.down.push(MatchmakerId(3));
    world.lose = |_, _| false;
    let feedback = |world: &World<'_>, member| world.matchmakers[&MatchmakerId(member)].feedback();
    let set = handed_over(1, [1, 2, 3]);
    assert!(feedback(&world, 2).active, "2 serves the set");
    for member in [0, 1] {
        let known = feedback(&world, member);
        assert!(!known.active && !known.stopped, "{member} froze");
        assert_eq!(known.successor, Some(set.clone()), "{member} knows the set");
    }
    world.boot(101, 1_000);
    let chosen = world.beat_until_a_set_past(&set, MatchmakerId(2));
    assert!(!chosen.contains(MatchmakerId(3)), "a spare replaces 3");
}

/// The handover from {0, 1, 2} to {2, 3, 4} chose its set. Only 0 recorded
/// it, 3 and 4 hold its bootstrap, no member serves it, and 1 and 2 are
/// lost. Each `Chosen` of the next controller is lost for longer than the
/// install wait of its rules. No stop can close, so the rules start no
/// handover, and go on telling 3 and 4 the set that 0 recorded.
#[test]
fn the_rules_tell_a_chosen_set_when_no_stop_can_close() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.lose = |to, packet| to.0 != "mm-0" && is_chosen(packet);
    world.boot(100, 1);
    world.run(100, &first_set(), [2, 3, 4]);
    while world.deliver(false) {}
    world.stop(100);
    world.down.extend([1, 2].map(MatchmakerId));
    world.boot(101, 1_000);
    for beat in 0..2 * POLICY.install_ticks {
        world.beat(beat);
    }
    world.lose = |_, _| false;
    let set = handed_over(1, [2, 3, 4]);
    let chosen = world.beat_until_a_set_past(&set, MatchmakerId(3));
    assert!(!chosen.contains(MatchmakerId(2)), "a spare replaces 2");
}

/// The handover from {0, 1, 2} to {1, 3, 4} chose its set. 2 missed every
/// packet, so it still serves the first set; 3 missed its bootstrap; 4 is
/// lost, and 0 comes back after the install wait of the rules. A stop can
/// close on 0 and 2 and rebuild the bootstrap of 3, whether or not 0 recorded
/// the chosen set.
#[test]
fn the_rules_end_a_handover_when_a_member_missed_its_stop() {
    for recorded in [false, true] {
        let config = journal();
        let mut world = World::recorded(&config);
        world.lose = if recorded {
            |to, packet| to.0 == "mm-2" || (to.0 == "mm-3" && is_bootstrap(packet))
        } else {
            |to, packet| {
                to.0 == "mm-2"
                    || (to.0 == "mm-3" && is_bootstrap(packet))
                    || (to.0 == "mm-0" && is_chosen(packet))
            }
        };
        world.boot(100, 1);
        world.run(100, &first_set(), [1, 3, 4]);
        while world.deliver(false) {}
        world.stop(100);
        world.down.extend([0, 4].map(MatchmakerId));
        world.lose = |_, _| false;
        world.boot(101, 1_000);
        for beat in 0..2 * POLICY.install_ticks {
            world.beat(beat);
        }
        world.down.retain(|id| *id != MatchmakerId(0));
        let chosen = world.beat_until_a_set_past(&handed_over(1, [1, 3, 4]), MatchmakerId(3));
        assert!(!chosen.contains(MatchmakerId(4)), "a spare replaces 4");
    }
}

/// Matchmaker 2 got no bootstrap of {1, 2, 3}, holds the one of the next set
/// {1, 2, 4}, and missed its `Chosen`. Only 1 serves the next set, 4 is lost,
/// and 2 comes back after the install wait of the rules. Only 3 is frozen,
/// so a stop of {1, 2, 3} can never close: 2 needs the `Chosen` alone.
#[test]
fn the_rules_tell_a_chosen_set_to_a_member_that_never_served_the_set_before() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.lose = |to, packet| to.0 == "mm-2" && is_bootstrap(packet);
    world.boot(100, 1);
    world.run(100, &first_set(), [1, 2, 3]);
    while world.deliver(false) {}
    world.stop(100);
    world.lose = |to, packet| to.0 == "mm-2" && is_chosen(packet);
    world.boot(100, 500);
    world.run(100, &handed_over(1, [1, 2, 3]), [1, 2, 4]);
    while world.deliver(false) {}
    world.stop(100);
    world.down.extend([2, 4].map(MatchmakerId));
    world.lose = |_, _| false;
    world.boot(101, 1_000);
    for beat in 0..2 * POLICY.install_ticks {
        world.beat(beat);
    }
    world.down.retain(|id| *id != MatchmakerId(2));
    let chosen = world.beat_until_a_set_past(&handed_over(2, [1, 2, 4]), MatchmakerId(2));
    assert!(!chosen.contains(MatchmakerId(4)), "a spare replaces 4");
}

/// Matchmaker 2 missed the `Chosen` of {1, 2, 3}, and holds only the
/// bootstrap of that set. The next handover chose {1, 2, 4}, only 1 serves
/// it, and 4 is lost. The stop of {1, 2, 3} needs 2 and 3, so the owner
/// tells 2 the set {1, 2, 3} and never {1, 2, 4}, which would end the
/// bootstrap of 2. The stop closes, and 2 takes a new bootstrap.
#[test]
fn an_owner_tells_a_member_that_did_not_freeze_the_stopped_set_first() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.lose = |to, packet| to.0 == "mm-2" && is_chosen(packet);
    world.boot(100, 1);
    world.run(100, &first_set(), [1, 2, 3]);
    while world.deliver(false) {}
    let second = handed_over(1, [1, 2, 3]);
    world.stop(100);
    world.lose = |to, packet| to.0 == "mm-2" || chosen_past_1(to, packet);
    world.boot(100, 500);
    world.run(100, &second, [1, 2, 4]);
    while world.deliver(false) {}
    world.stop(100);
    let generation = |world: &World<'_>, member| {
        let feedback = world.matchmakers[&MatchmakerId(member)].feedback();
        (feedback.active, feedback.set.generation.0)
    };
    assert_eq!(generation(&world, 1), (true, 2), "1 serves the last set");
    assert!(!generation(&world, 2).0, "2 serves no set");
    world.down.push(MatchmakerId(4));
    world.lose = |_, _| false;
    world.boot(101, 1_000);
    world.run(101, &second, [1, 2, 4]);
    world.settle(0);
    assert_eq!(world.chosen_at(2).members(), [1, 2, 4].map(MatchmakerId));
}

/// Matchmaker 1 missed both handovers, to {1, 2, 3} and to the same members
/// again, so it can freeze neither set. 3 serves the last set, 2 froze the
/// set before it, and the owner stopped. The next owner stops {1, 2, 3} and
/// tells 2 the last set. Then 2 and 3 serve that set, and no answer can close
/// the stop: the owner gives it up, answers its operator that the call is
/// stale, and its rules replace 1 with a spare.
/// The same holds when a third controller froze the last set and stopped.
#[test]
fn an_owner_gives_up_the_stop_of_a_set_once_a_later_set_is_served() {
    for frozen in [false, true] {
        let config = journal();
        let mut world = World::recorded(&config);
        world.lose = |to, _| to.0 == "mm-1";
        world.boot(100, 1);
        world.run(100, &first_set(), [1, 2, 3]);
        while world.deliver(false) {}
        world.stop(100);
        let second = handed_over(1, [1, 2, 3]);
        // What the members of the second set report before the last one.
        let before = [2, 3].map(|member| world.matchmakers[&MatchmakerId(member)].feedback());
        world.lose = |to, packet| to.0 == "mm-1" || (to.0 == "mm-2" && is_chosen(packet));
        world.boot(100, 500);
        world.run(100, &second, [1, 2, 3]);
        while world.deliver(false) {}
        world.stop(100);
        let last = handed_over(2, [1, 2, 3]);
        let feedback =
            |world: &World<'_>, member| world.matchmakers[&MatchmakerId(member)].feedback();
        let serves = |world: &World<'_>, member| {
            let feedback = feedback(world, member);
            feedback.active && feedback.set == last
        };
        assert!(serves(&world, 3) && !serves(&world, 2), "only 3 serves it");
        world.lose = |_, _| false;
        world.boot(101, 1_000);
        let controller = world.controllers.get_mut(&NodeId(101)).expect("it runs");
        for feedback in before {
            done(controller.take(Packet::Feedback {
                ask: controller.asked,
                feedback: Feedback::Matchmaker(Box::new(feedback)),
            }));
        }
        done(controller.take(hand_over_to(1, [1, 2, 3])));
        while world.deliver(false) {}
        assert!(serves(&world, 2), "the owner tells 2 the last set");
        assert!(!serves(&world, 1), "1 has no bootstrap of it");
        if frozen {
            world.boot(100, 2_000);
            world.run(100, &last, [1, 2, 3]);
            world.stop(100);
            while world.deliver(false) {}
            for member in [2, 3] {
                assert!(
                    feedback(&world, member).stopped,
                    "{member} froze the last set"
                );
            }
        }
        let chosen = world.beat_until_a_set_past(&last, MatchmakerId(2));
        assert!(!chosen.contains(MatchmakerId(1)), "a spare replaces 1");
        assert_eq!(
            operator_answers(&world),
            [ClientAnswer::ChangeRefused(ChangeRefusal::Stale)],
            "the operator learns that a later set went into force"
        );
    }
}

/// The handover from {0, 1, 2} to {1, 2, 3} chose its set, 1 and 3 serve it,
/// and 2 got no bootstrap. The next controller saw both serve, and then 3 is
/// lost. Its rules stop {0, 1, 2} again, to give 2 the bootstrap, and the two
/// answers of that stop come many beats apart. The old feedback of 3 does not
/// end the stop, which closes.
#[test]
fn an_owner_goes_on_with_a_stop_when_a_member_of_the_later_set_is_lost() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.lose = |to, packet| to.0 == "mm-2" && is_bootstrap(packet);
    world.boot(100, 1);
    world.run(100, &first_set(), [1, 2, 3]);
    while world.deliver(false) {}
    world.stop(100);
    let set = handed_over(1, [1, 2, 3]);
    let serves = |world: &World<'_>, member| {
        let feedback = world.matchmakers[&MatchmakerId(member)].feedback();
        feedback.active && feedback.set == set
    };
    assert!(serves(&world, 1) && serves(&world, 3), "1 and 3 serve it");
    assert!(!serves(&world, 2), "2 has no bootstrap of it");
    world.lose = |to, packet| to.0 == "mm-2" && is_stop(packet);
    world.boot(101, 1_000);
    world.beat(0);
    world.down.push(MatchmakerId(3));
    for beat in 0..4 * POLICY.install_ticks {
        world.beat(beat);
    }
    assert!(!serves(&world, 2), "the stop waits for 2");
    world.lose = |to, packet| to.0 == "mm-0" && is_stop(packet);
    let chosen = world.beat_until_a_set_past(&set, MatchmakerId(2));
    assert!(!chosen.contains(MatchmakerId(3)), "a spare replaces 3");
}

/// An operator that read the set of generation 1 asks a controller whose
/// view still shows generation 0 to hand generation 0 over. The handover
/// starts, meets the chosen successor, and the call is answered `Stale`,
/// never "handing over": the set it names was not in force.
#[test]
fn a_handover_of_a_superseded_set_is_answered_stale() {
    let config = journal();
    let mut world = World::recorded(&config);
    // What the matchmakers of the first set report before the handover.
    let before: Vec<_> = [0, 1, 2]
        .map(|member| world.matchmakers[&MatchmakerId(member)].feedback())
        .to_vec();
    world.boot(100, 1);
    world.run(100, &first_set(), [2, 3, 4]);
    world.settle(0);
    let chosen = world.chosen();
    assert_eq!(chosen.members(), [2, 3, 4].map(MatchmakerId));
    world.assert_shards_settled(&chosen);
    world.stop(100);
    // A controller that saw only the first set in force.
    world.boot(101, 1_000);
    let controller = world.controllers.get_mut(&NodeId(101)).expect("it runs");
    for feedback in before {
        done(controller.take(Packet::Feedback {
            ask: controller.asked,
            feedback: Feedback::Matchmaker(Box::new(feedback)),
        }));
    }
    done(controller.take(hand_over_to(0, [0, 1, 3])));
    while world.deliver(false) {}
    assert_eq!(
        operator_answers(&world),
        [ClientAnswer::ChangeRefused(ChangeRefusal::Stale)]
    );
    // The beats of the controller end what its call booked.
    world.settle(0);
    let chosen = world.chosen();
    assert_eq!(chosen.members(), [2, 3, 4].map(MatchmakerId));
    world.assert_shards_settled(&chosen);
}

/// A call of the operator: a handover of `generation` to `target`, call 7.
fn hand_over_to(generation: u64, target: [u64; 3]) -> Packet {
    Packet::Call {
        reply_to: Address::from("operator"),
        id: 7,
        call: crate::wire::ClientCall::HandOver {
            generation: MatchmakerGeneration(generation),
            matchmakers: target.map(MatchmakerId).to_vec(),
        },
    }
}

/// The answers that reached the operator.
fn operator_answers(world: &World<'_>) -> Vec<ClientAnswer> {
    world
        .answers
        .iter()
        .filter_map(|(_, packet)| match packet {
            Packet::Answer { answer, .. } => Some(answer.clone()),
            _ => None,
        })
        .collect()
}

/// A handover of the set in force is answered "handing over" once its
/// decree proposes, and it ends.
#[test]
fn a_handover_of_the_set_in_force_is_answered_once_it_proposes() {
    let config = journal();
    let mut world = World::recorded(&config);
    let before: Vec<_> = [0, 1, 2]
        .map(|member| world.matchmakers[&MatchmakerId(member)].feedback())
        .to_vec();
    world.boot(101, 1_000);
    let controller = world.controllers.get_mut(&NodeId(101)).expect("it runs");
    for feedback in before {
        done(controller.take(Packet::Feedback {
            ask: controller.asked,
            feedback: Feedback::Matchmaker(Box::new(feedback)),
        }));
    }
    done(controller.take(hand_over_to(0, [2, 3, 4])));
    assert!(
        operator_answers(&world).is_empty(),
        "no answer before the decree"
    );
    world.settle(0);
    assert_eq!(
        operator_answers(&world),
        [ClientAnswer::HandingOver(MatchmakerGeneration(0))]
    );
    let chosen = world.chosen();
    assert_eq!(chosen.members(), [2, 3, 4].map(MatchmakerId));
    world.assert_shards_settled(&chosen);
}

/// A promise that holds a vote but belongs to an earlier generation (the
/// network brings a packet of a past handover late) is ignored by the decree,
/// so it does not turn the answer into `Stale`.
#[test]
fn a_stale_promise_with_a_vote_does_not_refuse_the_call() {
    let config = journal();
    let mut world = World::recorded(&config);
    let before: Vec<_> = [0, 1, 2]
        .map(|member| world.matchmakers[&MatchmakerId(member)].feedback())
        .to_vec();
    world.boot(101, 1_000);
    let controller = world.controllers.get_mut(&NodeId(101)).expect("it runs");
    for feedback in before {
        done(controller.take(Packet::Feedback {
            ask: controller.asked,
            feedback: Feedback::Matchmaker(Box::new(feedback)),
        }));
    }
    done(controller.take(hand_over_to(0, [2, 3, 4])));
    let stale = ReconfigureReply {
        matchmaker: MatchmakerId(0),
        outcome: ReconfigureOutcome::Promised {
            generation: MatchmakerGeneration(7),
            ballot: Ballot {
                round: 1,
                node: NodeId(9),
                step: 0,
            },
            vote: Some((
                Ballot {
                    round: 1,
                    node: NodeId(9),
                    step: 0,
                },
                MatchmakerSet::new(MatchmakerGeneration(1), vec![MatchmakerId(5)]),
            )),
        },
    };
    done(controller.take(Packet::FromMatchmaker(FromMatchmaker::Reconfigure(stale))));
    world.settle(0);
    assert_eq!(
        operator_answers(&world),
        [ClientAnswer::HandingOver(MatchmakerGeneration(0))]
    );
    let chosen = world.chosen();
    assert_eq!(chosen.members(), [2, 3, 4].map(MatchmakerId));
    world.assert_shards_settled(&chosen);
}

/// An earlier owner chose {2, 3, 4} and told only matchmaker 3 before it
/// stopped: the old members voted and never learned the choice, so a stop
/// meets no successor. A controller whose view still shows generation 0
/// takes a call for the same target. Its decree finds the votes, which
/// equal its own proposal, and the call is answered `Stale`: generation 1
/// was chosen before the call, and an operator may have read it.
#[test]
fn a_handover_whose_target_was_already_chosen_is_answered_stale() {
    let config = journal();
    let mut world = World::recorded(&config);
    let before: Vec<_> = [0, 1, 2]
        .map(|member| world.matchmakers[&MatchmakerId(member)].feedback())
        .to_vec();
    world.lose = |to, packet| {
        to.0 != "mm-3"
            && matches!(
                packet,
                Packet::ToMatchmaker {
                    request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                        purpose: ReconfigurePurpose::Chosen { .. },
                        ..
                    }),
                    ..
                }
            )
    };
    world.boot(100, 1);
    world.run(100, &first_set(), [2, 3, 4]);
    while world.deliver(false) {}
    world.stop(100);
    assert!(
        world.matchmakers[&MatchmakerId(3)].feedback().active,
        "3 learned the chosen set"
    );
    // 3 is down: no member that serves the chosen set answers the second
    // owner, so only the votes tell it.
    world.lose = |_, _| false;
    world.down = vec![MatchmakerId(3)];
    world.boot(101, 1_000);
    let controller = world.controllers.get_mut(&NodeId(101)).expect("it runs");
    for feedback in before {
        done(controller.take(Packet::Feedback {
            ask: controller.asked,
            feedback: Feedback::Matchmaker(Box::new(feedback)),
        }));
    }
    done(controller.take(hand_over_to(0, [2, 3, 4])));
    while world.deliver(false) {}
    assert_eq!(
        operator_answers(&world),
        [ClientAnswer::ChangeRefused(ChangeRefusal::Stale)]
    );
}

/// A controller whose view still shows the first set in force declares it
/// again on each beat while another controller hands it over: its shard
/// adds to the shard of the new set and never replaces it, and it ends
/// once the controller sees the new set.
#[test]
fn a_controller_with_an_old_view_never_replaces_the_shard_of_a_later_set() {
    let config = journal();
    let mut world = World::recorded(&config);
    let before: Vec<_> = [0, 1, 2]
        .map(|member| world.matchmakers[&MatchmakerId(member)].feedback())
        .to_vec();
    world.boot(100, 1);
    world.boot(101, 1_000);
    let late = world.controllers.get_mut(&NodeId(101)).expect("it runs");
    for feedback in before {
        done(late.take(Packet::Feedback {
            ask: late.asked,
            feedback: Feedback::Matchmaker(Box::new(feedback)),
        }));
    }
    world.run(100, &first_set(), [2, 3, 4]);
    loop {
        let late = world.controllers.get_mut(&NodeId(101)).expect("it runs");
        late.end_passed_bookings();
        world.check_shards();
        if !world.deliver(false) {
            break;
        }
    }
    world.settle(0);
    let chosen = world.chosen();
    assert_eq!(chosen.members(), [2, 3, 4].map(MatchmakerId));
    world.assert_shards_settled(&chosen);
}

/// A controller that restarts with a view of only the old members runs a
/// handover of the replaced set again and books its target, then goes
/// down at any step of that run. The controller that runs ends what it
/// left once the set in force is whole: a handover of a replaced set
/// chooses no new set.
#[test]
fn a_booking_of_a_replaced_set_by_a_controller_that_went_down_ends() {
    for cut in 0..=steps_of_one_handover() {
        let config = journal();
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.run(100, &first_set(), [2, 3, 4]);
        world.settle(0);
        let chosen = world.chosen();
        world.assert_shards_settled(&chosen);
        world.boot(101, 1_000);
        let stale = world.controllers.get_mut(&NodeId(101)).expect("it runs");
        for member in [0, 1] {
            let feedback = world.matchmakers[&MatchmakerId(member)].feedback();
            done(stale.take(Packet::Feedback {
                ask: stale.asked,
                feedback: Feedback::Matchmaker(Box::new(feedback)),
            }));
        }
        world.run(101, &first_set(), [0, 1, 3]);
        let booked = |world: &World| {
            let ledger = world.ledger.as_ref().expect("the test records its shards");
            ledger
                .borrow()
                .owner_bookings()
                .iter()
                .any(|name| name.contains("controller-101"))
        };
        assert!(booked(&world), "the restarted controller books its target");
        world.deliver_some(cut, 0);
        world.stop(101);
        world.settle(0);
        world.assert_shards_settled(&chosen);
    }
}

/// The same stale booking, while the set in force cannot be whole (a
/// member is down): the old members then join a later set, so no
/// matchmaker reports the replaced generation any more when the later set
/// is whole. Its booking still ends.
#[test]
fn a_stale_booking_ends_once_its_old_members_serve_a_later_set() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.boot(100, 1);
    world.run(100, &first_set(), [2, 3, 4]);
    world.settle(0);
    world.boot(101, 1_000);
    let stale = world.controllers.get_mut(&NodeId(101)).expect("it runs");
    for member in [0, 1] {
        let feedback = world.matchmakers[&MatchmakerId(member)].feedback();
        done(stale.take(Packet::Feedback {
            ask: stale.asked,
            feedback: Feedback::Matchmaker(Box::new(feedback)),
        }));
    }
    world.run(101, &first_set(), [0, 1, 3]);
    world.stop(101);
    world.down.push(MatchmakerId(4));
    let second = world.chosen();
    world.run(100, &second, [0, 1, 2]);
    world.settle(0);
    let third = world.chosen_at(2);
    assert_eq!(third.members(), [0, 1, 2].map(MatchmakerId));
    world.assert_shards_settled(&third);
}

/// The configuration of [`journal`] once the cell replaced controller 100,
/// which is gone for good, by controller 102.
fn journal_without_100() -> JournalConfig {
    journal().with_controllers([101, 102].map(|c| (NodeId(c), Address(format!("controller-{c}")))))
}

/// A controller goes down for good at any step of its handover, and the cell
/// replaces it. No configuration names it any more, and its booking still
/// ends once a later set is whole.
#[test]
fn the_booking_of_a_controller_that_was_replaced_ends() {
    let steps = steps_of_one_handover();
    let next = journal_without_100();
    for cut in 0..=steps {
        let config = journal();
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.run(100, &first_set(), [0, 1, 3]);
        world.deliver_some(cut, 0);
        world.stop(100);
        world.boot_on(&next, 101, 1_000);
        world.boot_on(&next, 102, 2_000);
        world.run(102, &first_set(), [1, 2, 4]);
        world.settle(0);
        let chosen = world.chosen();
        world.assert_shards_settled(&chosen);
    }
}

/// A late controller runs the handover of the first set again, and goes down
/// at any step of it. It can declare the set in force with only the members
/// that it knows as holders, and its booking then keeps the others. The
/// controller that runs hears no member of the first set, and declares the
/// whole set again when it ends that booking.
#[test]
fn the_set_in_force_is_whole_again_once_a_late_booking_ends() {
    for cut in 0..=steps_of_one_handover() {
        let config = journal();
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.run(100, &first_set(), [2, 3, 4]);
        world.settle(0);
        world.stop(100);
        let first_only = [0, 1].map(MatchmakerId).to_vec();
        world.down.clone_from(&first_only);
        world.boot(101, 1_000);
        world.settle(0);
        let chosen = world.chosen();
        world.assert_shards_settled(&chosen);
        world.down.clear();
        world.boot(100, 2_000);
        world.run(100, &first_set(), [0, 1, 3]);
        world.deliver_some(cut, 0);
        world.stop(100);
        world.down = first_only;
        world.settle(0);
        world.assert_shards_settled(&chosen);
    }
}

/// A controller with an old view books a handover of the first set after
/// every booking of that set ended, when no matchmaker reports that set any
/// more, and goes down for good. The booking ends at the next beat of
/// another controller.
#[test]
fn a_late_booking_of_a_set_that_nobody_reports_ends() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.boot(101, 1);
    world.run(101, &first_set(), [2, 3, 4]);
    world.settle(0);
    let second = world.chosen();
    world.run(101, &second, [0, 1, 2]);
    world.settle(0);
    let third = world.chosen_at(2);
    world.assert_shards_settled(&third);
    world.boot(100, 1_000);
    world.run(100, &first_set(), [0, 1, 3]);
    let ledger = world.ledger.as_ref().expect("the test records its shards");
    assert_eq!(
        ledger.borrow().owner_bookings().len(),
        1,
        "the late controller books its target"
    );
    world.stop(100);
    world.settle(0);
    world.assert_shards_settled(&third);
}

/// Five matchmakers in the first set and three spares.
fn journal_of_five() -> JournalConfig {
    let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = (0..8).map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
    JournalConfig::new(JournalId(1), nodes, matchmakers)
        .with_members([1, 2, 3].map(NodeId))
        .with_matchmaker_members((0..5).map(MatchmakerId))
        .with_controllers([100, 101].map(|c| (NodeId(c), Address(format!("controller-{c}")))))
}

/// A set of five holds a quorum of three: each shard keeps a quorum of
/// the set, also when it names only three holders.
#[test]
fn two_controllers_hand_over_a_set_of_five_and_keep_a_quorum_of_it() {
    for schedule in 0..32u64 {
        let config = journal_of_five();
        let first = MatchmakerSet::new(MatchmakerGeneration(0), (0..5).map(MatchmakerId).collect());
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.boot(101, 1_000);
        world.run(100, &first, [0, 1, 5, 6, 7]);
        world.run(101, &first, [2, 3, 4, 5, 6]);
        world.settle(schedule.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let chosen = world.chosen();
        world.assert_shards_settled(&chosen);
    }
}

/// A set of five hands over to a set of three: until a quorum of the new
/// set serves it, the shard keeps a quorum of the old set of five, which
/// holds the votes of the decree.
#[test]
fn a_set_of_five_hands_over_to_a_set_of_three_and_keeps_the_old_quorum() {
    let steps = {
        let config = journal_of_five();
        let first = MatchmakerSet::new(MatchmakerGeneration(0), (0..5).map(MatchmakerId).collect());
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.run(100, &first, [3, 5, 6]);
        let mut steps = 0;
        while world.deliver(false) {
            steps += 1;
        }
        steps
    };
    for cut in 0..=steps {
        let config = journal_of_five();
        let first = MatchmakerSet::new(MatchmakerGeneration(0), (0..5).map(MatchmakerId).collect());
        let mut world = World::recorded(&config);
        world.boot(100, 1);
        world.run(100, &first, [3, 5, 6]);
        world.deliver_some(cut, 0);
        world.stop(100);
        world.boot(101, 1_000);
        world.run(101, &first, [0, 1, 7]);
        world.settle(0);
        let chosen = world.chosen();
        world.assert_shards_settled(&chosen);
    }
}

/// A random source with no pattern (`SplitMix64`), from its seed.
struct Mixed(std::cell::Cell<u64>);

impl Random for Mixed {
    fn between(&self, low: u64, high: u64) -> u64 {
        self.0.set(self.0.get().wrapping_add(0x9E37_79B9_7F4A_7C15));
        let mut z = self.0.get();
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        low + (z ^ (z >> 31)) % (high - low)
    }
}

/// Matchmakers 0 to 4 in the first set, 5 and 6 spares, and three
/// controllers.
fn wide_journal() -> JournalConfig {
    let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = [0, 1, 2, 3, 4, 5, 6].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
    JournalConfig::new(JournalId(1), nodes, matchmakers)
        .with_members([1, 2, 3].map(NodeId))
        .with_matchmaker_members([0, 1, 2, 3, 4].map(MatchmakerId))
        .with_controllers([100, 101, 102].map(|c| (NodeId(c), Address(format!("controller-{c}")))))
}

/// Three controllers that run the decree of one set against each other, on
/// a slow network and slow disks. The time runs in beats.
struct Duel<'a> {
    world: World<'a>,
    random: Mixed,
    beat: u64,
    /// The most beats that a packet takes. It takes one at least.
    slowest: u64,
    /// The beats of a durable write of a matchmaker. Its next request waits.
    persist: u64,
    /// The packets on their way, by the beat that they arrive at and the
    /// order that they left in.
    on_the_way: BTreeMap<(u64, u64), (Address, Packet)>,
    left: u64,
    /// The requests that wait at each matchmaker, and the beat that its
    /// write ends at.
    waiting: BTreeMap<Address, (u64, VecDeque<Packet>)>,
}

impl<'a> Duel<'a> {
    /// The three controllers of `config` start a handover of the first set
    /// of five, whose member 0 is lost.
    fn new(config: &'a JournalConfig, slowest: u64, persist: u64, seed: u64) -> Self {
        let mut world = World::new(config);
        world.down.push(MatchmakerId(0));
        let first = config.matchmaker_members.clone();
        let set = MatchmakerSet::new(MatchmakerGeneration(0), first);
        for id in [100, 101, 102] {
            world.boot(id, seed.wrapping_mul(1000) + id);
            world.run(id, &set, [1, 2, 3, 4, 5]);
        }
        Duel {
            world,
            random: Mixed(std::cell::Cell::new(seed)),
            beat: 0,
            slowest,
            persist,
            on_the_way: BTreeMap::new(),
            left: 0,
            waiting: BTreeMap::new(),
        }
    }

    /// The packets of the queue leave after `after` beats.
    fn leave(&mut self, after: u64) {
        for packet in self.world.queue.take() {
            let at = self.beat + after + self.random.between(1, self.slowest + 1);
            self.left += 1;
            self.on_the_way.insert((at, self.left), packet);
        }
    }

    /// Delivers `packet` alone. Whether a matchmaker wrote for it.
    fn deliver(&mut self, to: Address, packet: Packet) -> bool {
        let states = |world: &World<'_>| -> Vec<_> {
            let cores = world.matchmakers.values();
            cores.map(|core| core.hard_state().clone()).collect()
        };
        let before = states(&self.world);
        self.world.queue.borrow_mut().push_back((to, packet));
        self.world.deliver(false);
        states(&self.world) != before
    }

    /// One beat: the packets arrive, each matchmaker takes its requests up
    /// to one that it writes for, and each controller beats.
    fn step(&mut self) {
        self.leave(0);
        self.beat += 1;
        let later = self.on_the_way.split_off(&(self.beat + 1, 0));
        for (to, packet) in std::mem::replace(&mut self.on_the_way, later).into_values() {
            if self.world.config.matchmakers.values().any(|at| *at == to) {
                self.waiting.entry(to).or_default().1.push_back(packet);
            } else {
                self.deliver(to, packet);
                self.leave(0);
            }
        }
        for (at, (mut free, mut requests)) in std::mem::take(&mut self.waiting) {
            while free <= self.beat
                && let Some(request) = requests.pop_front()
            {
                if self.deliver(at.clone(), request) {
                    self.leave(self.persist);
                    free = self.beat + self.persist;
                    break;
                }
                self.leave(0);
            }
            self.waiting.insert(at, (free, requests));
        }
        for controller in self.world.controllers.values_mut() {
            done(controller.beat_handover(&self.random));
        }
    }

    /// The beats until a matchmaker serves the next set: `None` when none
    /// does in `most`.
    fn ends_in(mut self, most: u64) -> Option<u64> {
        while self.beat < most {
            self.step();
            let mut cores = self.world.matchmakers.values();
            if cores.any(|core| core.set().generation.0 > 0) {
                return Some(self.beat);
            }
        }
        None
    }
}

/// Three owners end their duel in the time of a few rounds, also when a round
/// takes longer than the longest wait between two re-sends. A round is four
/// packets on their way and two writes of each matchmaker.
#[test]
fn three_owners_end_their_duel_on_a_slow_network() {
    let config = wide_journal();
    for (slowest, persist) in [(1, 1), (2, 1), (4, 2), (6, 3), (10, 4)] {
        let round = 4 * slowest + 2 * persist;
        for seed in 0..32 {
            let ends = Duel::new(&config, slowest, persist, seed).ends_in(8 * round);
            assert!(
                ends.is_some(),
                "the owners outbid each other: a packet takes up to {slowest} beats, a write \
                 {persist}, seed {seed}"
            );
        }
    }
}

/// Controller 100 runs the decree of the first set, and lost so many rounds
/// that it waits long before the next one.
fn waiting_after_lost_rounds(config: &JournalConfig) -> World<'_> {
    let mut world = World::new(config);
    world.boot(100, 1);
    world.run(100, &first_set(), [0, 1, 3]);
    let deciding = |world: &World<'_>| {
        let phase = world.controllers[&NodeId(100)].handover.phase();
        matches!(phase, ReconfigurerPhase::Deciding { .. })
    };
    while !deciding(&world) {
        assert!(world.deliver(false), "the run opens its decree");
    }
    let controller = world.controllers.get_mut(&NodeId(100)).expect("it runs");
    controller.lost_rounds = 5;
    controller.lost_round = true;
    controller.resend_in = 60;
    world
}

/// A refusal ends the run of a controller that waits after lost rounds: it
/// names another set as the chosen one, and the first `Chosen` requests to
/// that set are lost. The controller sends them again at the pace of a
/// re-send, not after the wait of the decree that ended.
#[test]
fn a_superseded_run_drops_its_wait_after_lost_rounds() {
    let config = journal();
    for seed in 0..16 {
        let mut world = waiting_after_lost_rounds(&config);
        let controller = world.controllers.get_mut(&NodeId(100)).expect("it runs");
        done(controller.take_handover_reply(ReconfigureReply {
            matchmaker: MatchmakerId(2),
            outcome: ReconfigureOutcome::Refused {
                current: handed_over(1, [2, 3, 4]),
                phase: MatchmakerPhase::Active,
                successor: None,
            },
        }));
        assert!(!controller.handover.is_busy(), "another set was chosen");
        world.queue.borrow_mut().clear();
        let random = Mixed(std::cell::Cell::new(seed));
        let mut beats = 0;
        while told(&world).is_empty() {
            let controller = world.controllers.get_mut(&NodeId(100)).expect("it runs");
            done(controller.beat_handover(&random));
            beats += 1;
            assert!(beats <= 4, "the owner waits for a round that ended");
        }
    }
}

/// A run that starts after a lost round of the last one sends again at the
/// next beat.
#[test]
fn a_new_run_takes_no_wait_from_the_last_one() {
    let config = journal();
    let mut world = waiting_after_lost_rounds(&config);
    let controller = world.controllers.get_mut(&NodeId(100)).expect("it runs");
    assert!(controller.handover.abandon(), "the run is given up");
    world.run(100, &first_set(), [0, 1, 3]);
    world.queue.borrow_mut().clear();
    let controller = world.controllers.get_mut(&NodeId(100)).expect("it runs");
    done(controller.beat_handover(&Mixed(std::cell::Cell::new(1))));
    assert!(!world.queue.borrow().is_empty(), "the stop goes out again");
}

/// Two members of a set of five are gone for good, and a handover replaces
/// one member. The first handover brings a set that still names a lost
/// member, and is given up once each live member serves it: the next one replaces
/// that member. The shards keep a quorum of the chosen set after each packet.
#[test]
fn a_handover_that_waits_for_a_dead_member_lets_the_next_one_replace_it() {
    let config = journal_of_five();
    let first = MatchmakerSet::new(MatchmakerGeneration(0), (0..5).map(MatchmakerId).collect());
    let mut world = World::recorded(&config);
    world.down = [3, 4].map(MatchmakerId).to_vec();
    world.boot(100, 1);
    // One beat with the reports of the first set, as before each handover.
    world.settle(0);
    world.run(100, &first, [0, 1, 2, 4, 5]);
    world.settle(0);
    let second = world.chosen();
    assert_eq!(second.members(), [0, 1, 2, 4, 5].map(MatchmakerId));

    world.run(100, &second, [0, 1, 2, 5, 6]);
    world.settle(0);
    assert_eq!(
        world.chosen_at(2).members(),
        [0, 1, 2, 5, 6].map(MatchmakerId)
    );
}

/// Beats the controller 100 of `world` `beats` times with every packet in flight, and
/// says whether its handover still runs.
fn runs_after(world: &mut World<'_>, beats: u64) -> bool {
    for beat in 0..beats {
        while world.deliver(false) {}
        world.report();
        let controller = world.controllers.get_mut(&NodeId(100)).expect("it runs");
        done(controller.beat_handover(&Counter(std::cell::Cell::new(beat))));
    }
    world.controllers[&NodeId(100)].handover.is_busy()
}

/// The packets to matchmaker 2 that bring it a set are lost: it answers, and
/// it does not serve a new set.
fn sets_to_2(to: &Address, packet: &Packet) -> bool {
    to.0 == "mm-2"
        && matches!(
            packet,
            Packet::ToMatchmaker {
                request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                    purpose: ReconfigurePurpose::Bootstrap { .. }
                        | ReconfigurePurpose::Chosen { .. },
                    ..
                }),
                ..
            }
        )
}

/// A member of the new set lives and does not serve the set: it is only slow, so the
/// handover waits for it for as long as it takes. When its machine dies, when it says
/// that it lost its store, or when a later set is in force, the handover ends at the
/// next beat. An old report of a later set does not end it: the member that sent it
/// can be dead since.
#[test]
fn a_handover_waits_for_a_slow_member_and_not_for_a_dead_one() {
    let config = journal();
    for end in [
        "it answers",
        "it dies",
        "it lost its store",
        "a later set",
        "an old report of a later set",
    ] {
        let mut world = World::new(&config);
        world.boot(100, 1);
        world.settle(0);
        world.lose = sets_to_2;
        world.run(100, &first_set(), [0, 1, 2]);
        assert!(runs_after(&mut world, 1000), "matchmaker 2 is only slow");
        match end {
            "it answers" => world.lose = |_, _| false,
            "it dies" => world.down.push(MatchmakerId(2)),
            _ => {
                let mut feedback = world.matchmakers[&MatchmakerId(2)].feedback();
                if end == "it lost its store" {
                    feedback.lost = true;
                } else {
                    feedback.set = MatchmakerSet::new(
                        MatchmakerGeneration(9),
                        feedback.set.members().to_vec(),
                    );
                }
                let controller = world.controllers.get_mut(&NodeId(100)).expect("it runs");
                controller.view.observe_matchmaker(feedback);
                let old = end == "an old report of a later set";
                if old {
                    for _ in 0..=POLICY.max_age {
                        controller.view.tick();
                    }
                }
                done(controller.beat_handover(&Counter(std::cell::Cell::new(0))));
                assert_eq!(controller.handover.is_busy(), old, "{end}");
                continue;
            }
        }
        assert!(!runs_after(&mut world, 10), "{end}");
        let serves = world.matchmakers[&MatchmakerId(2)]
            .feedback()
            .set
            .generation;
        let expected = u64::from(end == "it answers");
        assert_eq!(serves, MatchmakerGeneration(expected), "{end}");
    }
}

/// A stop that no quorum can answer is given up at the next beat, also when one
/// machine dies after another one answered.
#[test]
fn a_handover_with_no_live_quorum_is_given_up() {
    let config = journal();
    for down in [[0, 1], [0, 2], [1, 2]] {
        let mut world = World::new(&config);
        world.boot(100, 1);
        world.settle(0);
        world.down = down.map(MatchmakerId).to_vec();
        world.run(100, &first_set(), [0, 3, 4]);
        assert!(!runs_after(&mut world, 1), "{down:?}");
    }
}

/// Hands {0, 1, 2} over to {1, 2, 3}, and every packet to 3 is lost: 1 and 2
/// serve the set, and 3 still reports generation 0. It has no bootstrap of
/// the set, so it can never freeze it, vote in its decree or learn its
/// successor. The controller that ran the handover stops.
fn a_set_with_a_member_that_never_got_it(world: &mut World<'_>) -> MatchmakerSet {
    world.lose = |to, _| to.0 == "mm-3";
    world.boot(100, 1);
    world.run(100, &first_set(), [1, 2, 3]);
    while world.deliver(false) {}
    world.stop(100);
    let set = handed_over(1, [1, 2, 3]);
    let generation = |id| {
        world.matchmakers[&MatchmakerId(id)]
            .feedback()
            .set
            .generation
    };
    assert_eq!(
        generation(3),
        MatchmakerGeneration(0),
        "3 never got the set"
    );
    set
}

/// Delivers the packets of `world` one at a time until the handover of
/// controller 100 is in the phase that `reached` accepts, then takes
/// matchmaker `down` down.
fn down_once(world: &mut World<'_>, reached: fn(&ReconfigurerPhase) -> bool, down: u64) {
    while !reached(world.controllers[&NodeId(100)].handover.phase()) {
        assert!(world.deliver(false), "the handover reaches the phase");
    }
    world.down.push(MatchmakerId(down));
}

/// The old set is {1, 2, 3}, and 3 never got it. The handover to {0, 2, 4}
/// chose its set and each member of the successor serves it, then 1 dies. The
/// publication needs a quorum of the old set that learned the successor, and
/// only 2 can learn it: 3 refuses the `Chosen` of a generation that it never
/// served. The handover is given up.
#[test]
fn a_publication_does_not_wait_for_a_member_that_never_got_the_old_set() {
    let config = journal();
    let mut world = World::recorded(&config);
    let old = a_set_with_a_member_that_never_got_it(&mut world);
    world.lose = |_, _| false;
    world.boot(100, 500);
    world.report();
    world.run(100, &old, [0, 2, 4]);
    down_once(
        &mut world,
        |phase| matches!(phase, ReconfigurerPhase::Publishing { .. }),
        1,
    );
    let successor = handed_over(2, [0, 2, 4]);
    assert!(!runs_after(&mut world, 100), "the handover is given up");
    assert_eq!(world.chosen_at(2), successor);
}

/// The old set is {1, 2, 3}, and 3 never got it. Controller 101 chose {0, 1, 4}
/// with the votes of 1 and 2: 0 and 4 serve it, and the `Chosen` to 1 and 2 are
/// lost. Controller 100 then hands {1, 2, 3} over to {1, 2, 3}, which names
/// neither 0 nor 4, so no member refuses a step because it serves the later set.
/// Its stop closes with 1 and 2, and 1 dies before its decree. The decree needs
/// a quorum of the old set, and 3 can never vote in it. The handover is given
/// up.
#[test]
fn a_decree_does_not_wait_for_a_member_that_never_got_the_old_set() {
    let config = journal();
    let mut world = World::recorded(&config);
    let old = a_set_with_a_member_that_never_got_it(&mut world);
    world.lose = |to, packet| (to.0 == "mm-1" || to.0 == "mm-2") && is_chosen(packet);
    world.boot(101, 500);
    world.run(101, &old, [0, 1, 4]);
    while world.deliver(false) {}
    world.stop(101);
    let later = handed_over(2, [0, 1, 4]);
    for member in [0, 4] {
        let feedback = world.matchmakers[&MatchmakerId(member)].feedback();
        assert!(
            feedback.active && feedback.set == later,
            "{member} serves it"
        );
    }
    world.lose = |_, _| false;
    world.boot(100, 1_000);
    world.run(100, &old, [1, 2, 3]);
    down_once(
        &mut world,
        |phase| matches!(phase, ReconfigurerPhase::Deciding { .. }),
        1,
    );
    assert!(!runs_after(&mut world, 100), "the handover is given up");
}

/// The old set is {1, 2, 3}, and 3 holds its bootstrap but missed its `Chosen`. 1 is
/// down. The stop of the handover to {0, 2, 4} tells 3 the set, 3 serves it and
/// freezes it, and the stop closes with 2 and 3. The view of the controller still
/// holds the feedback of 3 from before, with generation 0: the decree waits for 3
/// all the same, and the handover ends.
#[test]
fn a_decree_waits_for_a_member_that_learned_the_old_set_in_its_stop() {
    let config = journal();
    let mut world = World::recorded(&config);
    world.lose = |to, packet| to.0 == "mm-3" && is_chosen(packet);
    world.boot(100, 1);
    world.run(100, &first_set(), [1, 2, 3]);
    while world.deliver(false) {}
    world.stop(100);
    let old = handed_over(1, [1, 2, 3]);
    let feedback = world.matchmakers[&MatchmakerId(3)].feedback();
    assert_eq!(
        feedback.set.generation,
        MatchmakerGeneration(0),
        "3 missed it"
    );
    world.lose = |_, _| false;
    world.boot(100, 500);
    world.down.push(MatchmakerId(1));
    world.report();
    world.run(100, &old, [0, 2, 4]);
    for beat in 0.. {
        let phase = world.controllers[&NodeId(100)].handover.phase();
        if matches!(phase, ReconfigurerPhase::Deciding { .. }) {
            break;
        }
        assert!(beat < 100, "the stop closes with 2 and 3: {phase:?}");
        if !world.deliver(false) {
            let controller = world.controllers.get_mut(&NodeId(100)).expect("it runs");
            done(controller.beat_handover(&Counter(std::cell::Cell::new(beat))));
        }
    }
    let controller = world.controllers.get_mut(&NodeId(100)).expect("it runs");
    controller.view.observe_matchmaker(feedback);
    done(controller.beat_handover(&Counter(std::cell::Cell::new(0))));
    assert!(controller.handover.is_busy(), "the decree waits for 3");
    while world.deliver(false) {}
    assert_eq!(world.chosen_at(2), handed_over(2, [0, 2, 4]));
}
