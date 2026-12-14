//! The system under test: one journal of `paros-journal`, run by the
//! runner, and its client.
//!
//! Each seed draws the tasks of the journal: `2F + 1` nodes of the first
//! configuration, zero to three spare nodes, `2M + 1` matchmakers of the
//! first set and zero to two spare matchmakers, with `F` and `M` in
//! `1..=2`. The runner places them in the processes of the
//! seed and starts each one at each boot, with the recording wrappers
//! around its storage and its network ([`recorded`]). The client of the
//! workload is a `paros-journal` handle: the four calls, and the changes of
//! the operator (members, retirements, handovers of the matchmakers).
//!
//! The journal declares its own shards (`paros_journal::shard`): the
//! first connection declares the first configuration and the matchmakers,
//! and then each leader declares the configurations in force, with a move
//! while a change of members is not done; the leader, or a node that runs a
//! handover, declares the matchmaker set, with a move while the handover
//! runs. A node that retired stops; the
//! runner does not start it again at the next boot of its process.
//!
//! **Controllers.** Every seed draws one or two journal controllers
//! (`run_controller`), as a journal runs: they replace a silent member,
//! retire each node that left, and depose a leader that a stranded node
//! keeps from retiring. A controller is a task of its own, placed freely: it
//! may share a process with a node, so a crash or a wipe of that process
//! restarts it with no memory. A seed that restarts its controllers
//! ([`controller_restarts_on`]) also restarts each controller task alone,
//! until the quiet tail. The system logs each start and each order of a
//! controller ([`System::controllers`]) for two must-reach marks: the move
//! that healed the journal came from a controller that restarted after the
//! last wipe, and
//! two controllers ordered a move in the same beat.
//!
//! **Wipes** (step 5 of the plan). A seed that wipes disks ([`wipes_on`])
//! also draws at least one spare node, and keeps the matchmakers in a process of their
//! own ([`Shape::kept`]); the wipe levels draw four
//! to eight processes, and the drawn degree of collocation places the
//! nodes on the other processes (piled up on one of them, spread evenly,
//! or between). It tells moonpool which wipes the
//! journal survives with a kill policy, judged on the live state at each
//! wipe with no budget (always near the limit): never a
//! process that runs a matchmaker; each configuration that the journal
//! declares in force keeps a majority of nodes that are not lost; and each
//! lost member of the newest configuration has a fresh spare in another
//! process. The shard gate of moonpool is the second guard. When a process
//! boots after moonpool wiped it, each of its nodes finds a blank disk,
//! records [`Recorder::wiped`] once, and never runs again under its id: a
//! node with no identity mark does not run. The controller sees it silent,
//! and moves the journal onto a spare. Three planted breaks:
//! [`ParosJournal::rebooking_wiped`] formats the blank disk again under the
//! old id, and the judge of votes turns red; [`ParosJournal::stale_accepts`]
//! takes and answers each accept below the durable promise of a node
//! (`stale`), and the judge of votes turns red; [`ParosJournal::past_the_edge`]
//! lets the policy go one node past a majority, and a judge turns red.
//!
//! The network is paros-journal-moonpool on moonpool-rpc: each task owns one
//! runtime, listening at its address, and the client of the workload owns
//! one too. So the faults of the network of moonpool reach the journal. The
//! storage is paros-journal-moonpool on moonpool-journal, on the simulated
//! disk of each process ([`disks`]): a crash, a reboot and a wipe act on
//! the files of the stores, and the stores merge their old files as they
//! run.
//!
//! This module is the only one that knows paros-journal. The judges and
//! the operations share no code with it.

pub mod aimed_rot;
pub mod disks;
pub mod planted;
pub mod recorded;
pub mod stale;

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{self, Either};
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::shard::{Need, Replica, Replication};
use moonpool_sim::{
    AttritionVictims, KillPolicy, KillVerdict, RandomProvider, ShardState, Shards, SimContext,
    SimProviders, SimTimeProvider, SimulationBuilder, SimulationError, SimulationResult,
    TimeProvider, WipeLedger, assert_sometimes,
};
use paros_consensus::contract::Limits;
use paros_consensus::journal::{JournalId, LeaderUuid, Seq as CoreSeq};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId};
use paros_consensus::{NodeId, Value};
use paros_journal::config::{Address, JournalConfig};
use paros_journal::handle::{CallError, Handle};
use paros_journal::task::{Policy, TaskError, run_controller, run_matchmaker, run_node};
use paros_journal::wire::{ChangeRefusal, ClientCall, Packet, RetireWait};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, RpcNetwork, storage};

use crate::event::{Event, Registry};
use crate::judge::settle::SILENT_WINDOWS;
use crate::level::Level;
use crate::operation::{
    Answer, Block, Change, ChangeAnswer, ConfigTag, LeaderUuid as SimLeader, Operation, Seq, View,
};
use crate::runner::{self, Recorder, Stop, Tasks};
use crate::system::{Connection, Controllers, JournalClient, System};
use crate::topology::{GROUP, Shape, Task, TaskId, Topology};
use crate::workload::{controller_restarts_on, wipes_on};
use crate::writes::WriteLimits;
use disks::Disks;
use planted::{Break, Planted};
use recorded::{Framed, Ordered, RecordedMatchmakerStorage, RecordedNetwork, RecordedStorage};
use stale::{SharedStorage, StaleAccepts};

/// The role of a node task of the first configuration.
const NODE: &str = "node";

/// The role of a spare node task: a node of the pool outside the first
/// configuration.
const SPARE: &str = "spare";

/// The key of the nodes that retired, in the state of the iteration.
const RETIRED: &str = "journal-sim retired nodes";

/// The role of a matchmaker task of the first set.
const MATCHMAKER: &str = "matchmaker";

/// The role of a spare matchmaker task: a matchmaker of the pool outside
/// the first set.
const SPARE_MATCHMAKER: &str = "spare matchmaker";

/// The role of a journal controller task.
const CONTROLLER: &str = "controller";

/// The thresholds of the controllers on half of the seeds: a feedback is
/// fresh for two seconds of beats, a member is silent after two windows of
/// the leader, and a matchmaker is stuck after five seconds of beats.
const CONTROLLER_POLICY: Policy = Policy {
    max_age: 8,
    silent_windows: 2,
    install_ticks: 20,
};

/// The key of the pages of the core of a seed in its state.
const PAGES: &str = "journal-sim core pages";

/// The pages of the core of this seed, drawn on the first call: half of
/// the seeds run the default pages (each at its ceiling), the others draw
/// small pages of the recovery, the promises, the re-sends and the apply
/// walk, one to eight entries, so that each walks its continuation: a
/// recovery over many batches, a `Promise` and a re-send over many pages,
/// and an apply walk that yields.
fn core_pages(ctx: &SimContext) -> Limits {
    let (recovery_page, promise_page, resend_page, apply_page) =
        if let Some(pages) = ctx.state().get::<(usize, usize, usize, usize)>(PAGES) {
            pages
        } else {
            let random = ctx.random();
            let pages = if random.random_bool(0.5) {
                let d = Limits::DEFAULT;
                (d.recovery_page, d.promise_page, d.resend_page, d.apply_page)
            } else {
                (
                    random.random_range(1..9usize),
                    random.random_range(1..9usize),
                    random.random_range(1..9usize),
                    random.random_range(1..9usize),
                )
            };
            ctx.state().publish(PAGES, pages);
            pages
        };
    Limits {
        recovery_page,
        promise_page,
        resend_page,
        apply_page,
        ..Limits::DEFAULT
    }
}

/// The key of the handover stall of a seed in its state.
const STALL: &str = "journal-sim handover stall";

/// How many beats with no progress a journal controller of this seed lets
/// a handover of the matchmakers run before it gives it up, drawn on the
/// first call: half of the seeds keep the default, the others give up
/// after 2 to 20 beats. A handover given up in its decree leaves the set
/// stopped; a controller finishes it on a new decree ballot (item M1 of
/// its rules), and that ballot adopts the vote of the one before it
/// (P2c).
fn handover_stall(ctx: &SimContext, default: u64) -> u64 {
    if let Some(stall) = ctx.state().get::<u64>(STALL) {
        return stall;
    }
    let random = ctx.random();
    let stall = if random.random_bool(0.5) {
        default
    } else {
        random.random_range(2..21u64)
    };
    ctx.state().publish(STALL, stall);
    stall
}

/// The key of the pace of the controllers of a seed in its state.
const PACE: &str = "journal-sim controller pace";

/// The pace of the controllers of this seed, drawn on the first call:
/// their thresholds and the time between two of their beats. Half of the
/// seeds run [`CONTROLLER_POLICY`] at the beat of the tunables; the others
/// draw a feedback fresh for 1 to 8 beats, a member silent after 1 or 2
/// windows of the leader (at most [`SILENT_WINDOWS`], where the judge of
/// the quiet tail calls a member silent, so a member that it calls silent
/// is silent for every controller), a matchmaker stuck after 3 to 10
/// seconds of beats, and a beat of 25 to 250 ms. A program picks
/// these, and a fast, tight controller acts while the leader still
/// recovers (rule 8) or while the configuration before a move is still in
/// force (rule 9): the journal must stay safe and heal at any pace.
fn controller_pace(ctx: &SimContext, tunables_tick: Duration) -> (Policy, Duration) {
    if let Some((max_age, silent_windows, install_ticks, beat_ms)) =
        ctx.state().get::<(u64, u64, u64, u64)>(PACE)
    {
        let policy = Policy {
            max_age,
            silent_windows,
            install_ticks,
        };
        return (policy, Duration::from_millis(beat_ms));
    }
    let random = ctx.random();
    let (policy, beat) = if random.random_bool(0.5) {
        (CONTROLLER_POLICY, tunables_tick)
    } else {
        let beat_ms = random.random_range(25..251u64);
        // Item M3 tells a member that missed its `Chosen` again at each
        // beat; item M2 waits a few seconds more before it replaces it.
        let install_ms = random.random_range(3_000..10_001u64);
        let policy = Policy {
            max_age: random.random_range(1..9u64),
            silent_windows: random.random_range(1..SILENT_WINDOWS + 1),
            install_ticks: install_ms.div_ceil(beat_ms),
        };
        (policy, Duration::from_millis(beat_ms))
    };
    let beat_ms = u64::try_from(beat.as_millis()).expect("a beat of a few milliseconds");
    ctx.state().publish(
        PACE,
        (
            policy.max_age,
            policy.silent_windows,
            policy.install_ticks,
            beat_ms,
        ),
    );
    (policy, beat)
}

// The judge of the quiet tail calls a member silent no sooner than the
// controllers act on it.
const _: () = assert!(CONTROLLER_POLICY.silent_windows <= SILENT_WINDOWS);

/// The id of the journal of every seed.
pub(crate) const JOURNAL: JournalId = JournalId(1);

/// The key of the count of connections, for a fresh address for each.
const CONNECTIONS: &str = "journal-sim connections";

/// The port of the runtime of the first connection of a workload; the next
/// ones count up from it. It is above the ports of the tasks
/// (`crate::topology`), which are in processes of their own anyway.
const CLIENT_PORT: u16 = 6000;

/// One journal of `paros-journal` on moonpool-rpc and moonpool-journal.
#[derive(Clone, Copy, Debug, Default)]
pub struct ParosJournal {
    /// The level that the campaign runs at.
    level: Level,
    /// The planted break: a node whose disk was wiped runs again under its
    /// id, on a disk formatted again.
    rebook_wiped: bool,
    /// The planted break one step past the edge: the kill policy lets each
    /// configuration lose one node more than a majority allows and asks
    /// for no spare, and the shard gate is off for the nodes.
    past_the_edge: bool,
    /// The planted break of a stale accept that answers: each node takes an
    /// accept below its durable promise, writes the vote and answers it
    /// (`stale`).
    stale_accepts: bool,
    /// The planted break of a change of members ([`planted`]), if any.
    planted: Option<Break>,
}

impl ParosJournal {
    /// The network of a node, as the run sees it: the planted break of a
    /// change, the check that every configuration in force is declared,
    /// and the recorder of its promises, votes and reports.
    fn node_network<N>(
        self,
        network: N,
        ctx: &SimContext,
        config: &JournalConfig,
        recorder: Recorder,
        retiring: Arc<dyn Fn() + Send + Sync>,
    ) -> RecordedNetwork<Declared<Planted<N>>> {
        RecordedNetwork::new(
            Declared {
                recorder: recorder.clone(),
                inner: Planted {
                    inner: network,
                    planted: self.planted,
                },
                shards: (!self.past_the_edge).then(|| ctx.shards()),
                hosts: config
                    .nodes
                    .iter()
                    .map(|(id, address)| (*id, paros_journal_moonpool::address::host(address)))
                    .collect(),
            },
            recorder,
            retiring,
        )
    }

    /// The journal with the planted break `planted`, which keeps one kind
    /// of change from ever ending. The judge of the quiet tail must turn
    /// red on it.
    #[must_use]
    pub fn planted(planted: Break) -> Self {
        Self {
            planted: Some(planted),
            ..Self::default()
        }
    }

    /// The journal with the planted break of a wiped node that comes back
    /// under its old id. The judge of votes must turn red on it.
    #[must_use]
    pub fn rebooking_wiped() -> Self {
        Self {
            rebook_wiped: true,
            ..Self::default()
        }
    }

    /// The journal with the planted break one step past the edge of the
    /// wipes: the kill policy lets a configuration lose one node more than
    /// a majority allows and asks for no spare, and the shard gate of
    /// moonpool, the second guard, is off for the nodes. A judge must turn red on it: the edge of
    /// `kill_policy` is the edge.
    #[must_use]
    pub fn past_the_edge() -> Self {
        Self {
            past_the_edge: true,
            ..Self::default()
        }
    }

    /// The journal with the planted break of a stale accept that answers:
    /// a node writes and answers an accept below its durable promise. The
    /// judge of votes must turn red on it.
    #[must_use]
    pub fn stale_accepts() -> Self {
        Self {
            stale_accepts: true,
            ..Self::default()
        }
    }
}

/// The key of the shards of the run, in the state of the iteration: the
/// kill policy reads what the journal declared from it.
const SHARDS: &str = "journal-sim shards";

/// What moonpool may wipe in a seed that wipes disks (`wipes`), judged on
/// the live state at each wipe, with no budget: the most that the journal
/// can lose and still heal and go on (always near the limit). A wipe of process `P` is allowed when, with the nodes of `P`
/// lost too:
///
/// - `P` runs no matchmaker (the plan wipes Paxos nodes, never a
///   matchmaker);
/// - each configuration that the journal declares in force (`shard!`: the
///   one its leader leads with, the ones before it while their garbage
///   collection is not effective, and the target of a move) keeps a
///   majority of nodes that are not lost: a future leader needs a promise
///   quorum of each, and the data is there;
/// - the lost nodes that any declared configuration names (the one in
///   force, the ones before it, and the target of a move) are no more
///   than the fresh spares outside `P`, so that the controller can replace
///   each one. A lost member of an older configuration keeps its spare
///   until the move that takes it out ends: a move may be abandoned, and
///   the spare that it named is then used up. So the policy keeps a fresh
///   spare for each lost node until its heal ends. The controller can still
///   give that spare to a member that only restarts (it cannot tell the
///   two), so rule 5 of the judge of the quiet tail is red on a wiped
///   member only while a fresh spare is free.
///
/// While a node is lost, each declared member that is down counts as one
/// more node that needs a spare: a controller replaces a silent member,
/// and it cannot tell a crash that comes back from a wipe that does not,
/// so it may give the crashed member the spare that the lost node needs.
/// A wipe is judged with them. A crash that keeps its disk runs as drawn.
///
/// A node is lost when its process is wiped (moonpool's ledger: nothing
/// heals a wipe here) or its disk is blank. A fresh spare is a spare node
/// that no declaration of the run named, is not lost, never sent a vote,
/// did not retire, that the operator did not book for a move
/// ([`System::may_book`]) and that no controller ordered a move onto: the controller offers only a spare that no
/// configuration it saw named, and it may retire a spare that a lost
/// campaign named (its contract), so a spare that any declaration named
/// counts as used up. The policy reads
/// the configurations that the journal declared and what each needs. The
/// shard gate of moonpool is the second guard. Every wipe that
/// the policy refuses runs as a crash. The policy draws nothing.
///
/// `slack` is the planted break: the policy lets each configuration lose
/// `slack` more nodes than a majority allows, and asks for no spare.
fn kill_policy(wipes: bool, slack: usize) -> KillPolicy {
    KillPolicy::new(move |state, ask| {
        if !ask.wipes() {
            return KillVerdict::Allow;
        }
        let Some(topology) = Topology::drawn(state).filter(|_| wipes) else {
            return KillVerdict::KeepDisk;
        };
        let Some(victim) = topology.process_of(&ask.victim.to_string()) else {
            return KillVerdict::KeepDisk;
        };
        let name = paros_journal::shard::nodes(JOURNAL);
        let Some(shards) = state.get::<Shards>(SHARDS) else {
            return KillVerdict::KeepDisk;
        };
        let Some(declared) = shards.get(&name) else {
            return KillVerdict::KeepDisk;
        };
        let history = history(&shards);
        let processes = |ips: &BTreeSet<std::net::IpAddr>| -> BTreeSet<usize> {
            ips.iter()
                .filter_map(|ip| topology.process_of(&ip.to_string()))
                .collect()
        };
        let mut lost = processes(&ask.wiped);
        lost.insert(victim);
        let edge = Edge {
            topology: &topology,
            declared: &declared,
            history: &history,
            wiped: lost,
            down: processes(&ask.dead),
            disks: Disks::of(state),
            voted: acted(&Registry::of(state)),
            retired: Retired::of(state).lock().clone(),
            booked: booked(state),
        };
        let matchmakers = topology
            .tasks_in(victim)
            .any(|task| task.role == MATCHMAKER || task.role == SPARE_MATCHMAKER);
        if !matchmakers
            && edge.keeps_majorities(slack)
            && (slack > 0 || edge.can_heal(Some(victim), &[]))
        {
            // A view that a stopped matchmaker withdrew would have kept
            // this disk: the withdraw freed the process.
            assert_sometimes!(
                !edge.keeps(&withdrawn(&shards), slack),
                "journal-sim: a wipe that a withdrawn view would have kept"
            );
            AllowedWipes::of(state).lock().insert(victim);
            assert_sometimes!(
                declared.views.iter().any(|view| view.next.is_some()),
                "journal-sim: a wipe lands during a move"
            );
            KillVerdict::Allow
        } else {
            KillVerdict::KeepDisk
        }
    })
}

/// The processes whose disk is lost: wiped and not healed (moonpool's
/// ledger), or with a wipe that the kill policy allowed and that has not
/// landed yet ([`AllowedWipes`]).
fn lost_processes(state: &moonpool_sim::StateHandle, topology: &Topology) -> BTreeSet<usize> {
    WipeLedger::unhealed(state)
        .iter()
        .filter_map(|ip| topology.process_of(&ip.to_string()))
        .chain(AllowedWipes::of(state).lock().iter().copied())
        .collect()
}

/// Does a target of `nodes` keep a majority of nodes that are not lost?
/// The journal takes a target with a repeated node as the set of its
/// nodes, so a repeated node counts once: `[1, 3, 1]` is the target
/// `{1, 3}`, which a lost node 3 leaves with no majority.
fn keeps_majority(edge: &Edge<'_>, nodes: &[TaskId]) -> bool {
    let nodes: BTreeSet<TaskId> = nodes.iter().copied().collect();
    let kept = nodes
        .iter()
        .filter_map(|id| edge.topology.task(*id))
        .filter(|task| !edge.lost(task))
        .count();
    kept * 2 > nodes.len()
}

/// The nodes that a move may name before the journal declares it: each
/// node that the operator booked ([`System::may_book`]), and each node of
/// a move that a controller ordered ([`ControllerLog`]). The kill policy
/// counts none of them as a fresh spare: a move ordered just before a wipe
/// takes its spare whatever the wipe needs.
fn booked(state: &moonpool_sim::StateHandle) -> BTreeSet<TaskId> {
    let mut booked = Booked::of(state).lock().clone();
    for (members, _) in &ControllerLog::of(state).lock().moves {
        booked.extend(members.iter().copied());
    }
    booked
}

/// The replications of the views of the nodes that a declarer withdrew and
/// did not declare again: the last stable view of each one before its
/// withdraw.
fn withdrawn(shards: &Shards) -> Vec<Replication> {
    let name = paros_journal::shard::nodes(JOURNAL);
    let mut last: std::collections::BTreeMap<_, (Option<Replication>, bool)> =
        std::collections::BTreeMap::new();
    for event in shards
        .events()
        .into_iter()
        .filter(|event| event.name == name)
    {
        let entry = last.entry((event.process, event.by)).or_default();
        if event.withdrawn {
            entry.1 = true;
        } else {
            *entry = (event.current, false);
        }
    }
    last.into_values()
        .filter_map(|(replication, gone)| replication.filter(|_| gone))
        .collect()
}

/// Every replication that the journal declared for its nodes in the run,
/// as a move or not.
fn history(shards: &Shards) -> Vec<Replication> {
    let name = paros_journal::shard::nodes(JOURNAL);
    shards
        .events()
        .into_iter()
        .filter(|event| event.name == name)
        .flat_map(|event| event.current.into_iter().chain(event.next))
        .collect()
}

/// The live state that a wipe is judged on ([`kill_policy`]).
struct Edge<'a> {
    topology: &'a Topology,
    /// What the journal declares for its nodes now.
    declared: &'a ShardState,
    /// Every replication that the journal declared for its nodes in the
    /// run, moves included.
    history: &'a [Replication],
    /// The processes whose disk is lost: the ones wiped so far, and the
    /// victim.
    wiped: BTreeSet<usize>,
    /// The processes that are down now (crashed, not yet back).
    down: BTreeSet<usize>,
    disks: Disks,
    /// The nodes that sent a vote in the run so far.
    voted: BTreeSet<TaskId>,
    /// The nodes that retired.
    retired: BTreeSet<TaskId>,
    /// The nodes that the operator booked or that a controller ordered a
    /// move onto ([`booked`]).
    booked: BTreeSet<TaskId>,
}

impl Edge<'_> {
    /// The node task at the address of `replica`.
    fn node(&self, replica: &Replica) -> Option<&Task> {
        self.topology.tasks.iter().find(|task| {
            (task.role == NODE || task.role == SPARE) && task.address == replica.address()
        })
    }

    /// Is the node `task` lost: on a wiped process, with a blank disk, or
    /// with a store that refused on damage?
    fn lost(&self, task: &Task) -> bool {
        self.wiped.contains(&task.process)
            || self.disks.blank(task.id)
            || self.disks.damaged(task.id)
    }

    /// The node task at the address of each replica of `replicas`.
    ///
    /// # Panics
    ///
    /// When a replica is not a node of the topology: the journal declares
    /// only its nodes.
    fn nodes(&self, replicas: &[Replica]) -> Vec<&Task> {
        replicas
            .iter()
            .map(|replica| {
                self.node(replica)
                    .unwrap_or_else(|| panic!("the journal declares a node: {replica:?}"))
            })
            .collect()
    }

    /// Each configuration of `replications`: the count of its nodes that it
    /// needs, and its nodes.
    fn configurations(&self, replications: &[Replication]) -> Vec<(usize, Vec<&Task>)> {
        let mut out = Vec::new();
        for replication in replications {
            configurations_of(&replication.durable, &mut |needs, replicas| {
                out.push((needs, self.nodes(replicas)));
            });
        }
        out
    }

    /// Does each declared configuration keep the nodes that it needs (its
    /// majority) among the nodes that are not lost, give or take `slack`
    /// (the planted break)?
    fn keeps_majorities(&self, slack: usize) -> bool {
        self.keeps(&self.declared.replications(), slack)
    }

    /// Does each configuration of `replications` keep its majority among
    /// the nodes that are not lost, give or take `slack`?
    fn keeps(&self, replications: &[Replication], slack: usize) -> bool {
        self.configurations(replications)
            .iter()
            .all(|(needs, members)| {
                let kept = members.iter().filter(|task| !self.lost(task)).count();
                kept.saturating_add(slack) >= *needs
            })
    }

    /// Are the lost nodes that the declared configurations name, and the
    /// lost nodes of `booking`, no more than the fresh spares outside
    /// process `victim`, once the operator booked `booking` too? A move
    /// that names a lost node (its process was wiped and has not booted
    /// it yet) needs a spare to heal it. While a node is lost, each
    /// declared member that is down counts as one more: a controller
    /// replaces a silent member, and it cannot tell a crash that comes
    /// back from a wipe that does not, so it may spend on the crashed
    /// member the spare that the lost node needs.
    fn can_heal(&self, victim: Option<usize>, booking: &[TaskId]) -> bool {
        let mut declared: BTreeSet<TaskId> = booking.iter().copied().collect();
        for view in &self.declared.views {
            for replication in std::iter::once(&view.current).chain(&view.next) {
                configurations_of(&replication.durable, &mut |_, replicas| {
                    declared.extend(self.nodes(replicas).iter().map(|task| task.id));
                });
            }
        }
        let mut named = BTreeSet::new();
        for replication in self.history {
            configurations_of(&replication.durable, &mut |_, replicas| {
                named.extend(self.nodes(replicas).iter().map(|task| task.id));
            });
        }
        let tasks: Vec<&Task> = declared
            .iter()
            .filter_map(|id| self.topology.task(*id))
            .collect();
        let lost = tasks.iter().filter(|task| self.lost(task)).count();
        if lost == 0 {
            return true;
        }
        let silent = tasks
            .iter()
            .filter(|task| !self.lost(task) && self.down.contains(&task.process))
            .count();
        let fresh = self
            .topology
            .tasks
            .iter()
            .filter(|task| {
                task.role == SPARE
                    && Some(task.process) != victim
                    && !self.lost(task)
                    && !named.contains(&task.id)
                    && !self.voted.contains(&task.id)
                    && !self.retired.contains(&task.id)
                    && !self.booked.contains(&task.id)
                    && !booking.contains(&task.id)
            })
            .count();
        lost + silent <= fresh
    }
}

/// Calls `each` with the count that each configuration that `need` names
/// needs, and its replicas: the journal declares one `AtLeast` (its
/// majority) for each configuration, under an `All` when there are many.
fn configurations_of(need: &Need, each: &mut impl FnMut(usize, &[Replica])) {
    match need {
        Need::AtLeast(needs, replicas) => each(*needs, replicas),
        Need::All(needs) | Need::Any(needs) => {
            for need in needs {
                configurations_of(need, each);
            }
        }
    }
}

/// The tasks that sent a vote in the run so far: a vote leaves only to a
/// leader whose configuration names the node. A durable record proves
/// nothing: a spare writes the records that it catches up.
fn acted(registry: &Registry) -> BTreeSet<TaskId> {
    registry
        .since(0)
        .iter()
        .filter_map(|event| match event.event {
            Event::VoteSent { acceptor, .. } => u16::try_from(acceptor.0).ok().map(TaskId),
            _ => None,
        })
        .collect()
}

/// Did moonpool wipe the disk of this process, and has it not healed?
/// Nothing heals a wipe in this simulation, so a process that was wiped
/// once is wiped for the rest of the run.
fn wiped_here(ctx: &SimContext) -> bool {
    WipeLedger::unhealed(ctx.state())
        .iter()
        .any(|ip| ip.to_string() == ctx.my_ip())
}

/// The node id of task `task`: ids start at one.
fn node_id(task: TaskId) -> NodeId {
    NodeId(u64::from(task.0) + 1)
}

/// The task of node `id`.
fn node_task(id: NodeId) -> TaskId {
    TaskId(u16::try_from(id.0 - 1).expect("a node id of a task"))
}

/// The key of the spares that the operator booked, in the state of the
/// iteration.
const BOOKED: &str = "journal-sim booked spares";

/// The spares that the operator booked for a move ([`System::may_book`]):
/// the kill policy counts none of them as fresh from then on, also when
/// the move never starts.
#[derive(Clone, Debug, Default)]
struct Booked(Arc<Mutex<BTreeSet<TaskId>>>);

impl Booked {
    fn of(state: &moonpool_sim::StateHandle) -> Self {
        if let Some(booked) = state.get::<Booked>(BOOKED) {
            return booked;
        }
        let booked = Self::default();
        state.publish(BOOKED, booked.clone());
        booked
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<TaskId>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The key of the wipes that the kill policy allowed, in the state of the
/// iteration.
const ALLOWED_WIPES: &str = "journal-sim allowed wipes";

/// The processes whose wipe the kill policy allowed. The disk is lost at
/// the decision, but the wipe reaches moonpool's ledger only when it lands,
/// so the operator reads this record too: a spare on such a process is
/// lost already ([`System::may_book`]).
#[derive(Clone, Debug, Default)]
struct AllowedWipes(Arc<Mutex<BTreeSet<usize>>>);

impl AllowedWipes {
    fn of(state: &moonpool_sim::StateHandle) -> Self {
        if let Some(wipes) = state.get::<AllowedWipes>(ALLOWED_WIPES) {
            return wipes;
        }
        let wipes = Self::default();
        state.publish(ALLOWED_WIPES, wipes.clone());
        wipes
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<usize>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The nodes that retired in this iteration. A retired node never runs
/// again: the runner does not start it at the next boot of its process.
#[derive(Clone, Default)]
struct Retired(Arc<Mutex<BTreeSet<TaskId>>>);

impl Retired {
    fn of(state: &moonpool_sim::StateHandle) -> Self {
        if let Some(retired) = state.get::<Retired>(RETIRED) {
            return retired;
        }
        let retired = Self::default();
        state.publish(RETIRED, retired.clone());
        retired
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<TaskId>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The key of the log of the controllers, in the state of the iteration.
const CONTROLLERS: &str = "journal-sim controllers";

/// The longest life of a controller task in a seed that restarts it, apart
/// from the restarts of its process: a third of the faulty phase. The
/// shortest is two beats of the controller ([`controller`]).
const CONTROLLER_LIFETIME_MAX: Duration = Duration::from_secs(10);

/// What the controllers did, in the state of the iteration: each start,
/// and the time of the last move that each controller ordered. It survives reboots.
#[derive(Clone, Default)]
struct ControllerLog(Arc<Mutex<ControllerRecords>>);

#[derive(Default)]
struct ControllerRecords {
    /// Each start of a controller task, with the length of the event
    /// stream when it started ([`Controllers::starts`]).
    starts: Vec<(TaskId, usize)>,
    /// The time of the last move that each controller task ordered.
    orders: std::collections::BTreeMap<TaskId, u64>,
    /// Each move ordered, with the start of its run ([`Controllers::moves`]).
    moves: Vec<(Vec<TaskId>, usize)>,
}

impl ControllerLog {
    fn of(state: &moonpool_sim::StateHandle) -> Self {
        if let Some(log) = state.get::<ControllerLog>(CONTROLLERS) {
            return log;
        }
        let log = Self::default();
        state.publish(CONTROLLERS, log.clone());
        log
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ControllerRecords> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Controller `task`, in its run that started at place `started` of
    /// the stream, ordered a move onto `members` at `now`. Another
    /// controller that ordered one less than a beat before ordered it in
    /// the same beat.
    fn order(&self, task: TaskId, started: usize, members: Vec<TaskId>, now: u64, beat: u64) {
        let mut records = self.lock();
        records.moves.push((members, started));
        let together = records
            .orders
            .iter()
            .any(|(other, at)| *other != task && now.saturating_sub(*at) < beat);
        if together {
            assert_sometimes!(
                true,
                "journal-sim: two controllers ordered a move in the same beat"
            );
        }
        records.orders.insert(task, now);
    }
}

/// The network of a controller: it logs each move that the controller
/// orders (a reconfiguration call to the leader), and forwards everything.
/// Two moves in one beat are the case that the compare-and-set of the
/// leader settles. The time is the clock of the controller's process, which
/// drifts from the cut level on: a mark, never a judge, reads it.
struct Watched<'a, N> {
    inner: &'a N,
    task: TaskId,
    /// The place in the stream where this run started.
    started: usize,
    log: ControllerLog,
    time: SimTimeProvider,
    beat: u64,
}

impl<N: paros_journal::ports::Network> paros_journal::ports::Network for Watched<'_, N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        if let Packet::Call {
            call: ClientCall::Reconfigure { members, .. },
            ..
        } = &packet
        {
            let now = u64::try_from(self.time.now().as_millis()).unwrap_or(u64::MAX);
            let members = members.iter().map(|id| node_task(*id)).collect();
            self.log
                .order(self.task, self.started, members, now, self.beat);
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        self.inner.receive().await
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }
}

/// Runs the controller `task` until its network fails. The task logs each
/// start. In a seed that restarts its controllers
/// ([`controller_restarts_on`]), the task also starts again with no memory
/// after a drawn time, from two beats to [`CONTROLLER_LIFETIME_MAX`], apart
/// from the restarts of its process, until the quiet tail: there the faults
/// stop, and the run keeps its memory so that the journal can settle.
async fn controller<N: paros_journal::ports::Network>(
    ctx: &SimContext,
    config: &JournalConfig,
    task: &Task,
    network: &N,
    clock: MoonpoolClock<SimTimeProvider>,
    level: Level,
) -> Result<(), paros_journal::task::TaskError> {
    let (policy, tick) = controller_pace(ctx, config.tunables.controller_tick);
    let mut config = config.clone();
    config.tunables.controller_tick = tick;
    let log = ControllerLog::of(ctx.state());
    let registry = Registry::of(ctx.state());
    let restarts = controller_restarts_on(level);
    let beat = u64::try_from(tick.as_millis()).unwrap_or(u64::MAX);
    let lifetimes = u64::try_from((2 * tick).as_millis()).unwrap_or(u64::MAX)
        ..u64::try_from(CONTROLLER_LIFETIME_MAX.as_millis()).unwrap_or(u64::MAX);
    loop {
        let started = registry.len();
        log.lock().starts.push((task.id, started));
        let watched = Watched {
            inner: network,
            task: task.id,
            started,
            log: log.clone(),
            time: ctx.time().clone(),
            beat,
        };
        let run = run_controller(
            &config,
            node_id(task.id),
            watched,
            clock.clone(),
            MoonpoolRandom(ctx.random().clone()),
            policy,
        );
        if !restarts || registry.quiet() {
            return run.await;
        }
        let lifetime = Duration::from_millis(ctx.random().random_range(lifetimes.clone()));
        match future::select(
            std::pin::pin!(run),
            std::pin::pin!(ctx.time().sleep(lifetime)),
        )
        .await
        {
            Either::Left((ran, _)) => return ran,
            // A life that ends in the quiet tail does not restart: the run
            // goes on with its memory.
            Either::Right((_, run)) if registry.quiet() => return run.await,
            Either::Right(_) => {
                assert_sometimes!(true, "journal-sim: a controller task restarted");
            }
        }
    }
}

/// The matchmaker id of task `task`.
fn matchmaker_id(task: TaskId) -> MatchmakerId {
    MatchmakerId(u64::from(task.0))
}

/// The task of matchmaker `id`.
fn matchmaker_task(id: MatchmakerId) -> TaskId {
    TaskId(u16::try_from(id.0).expect("a matchmaker id of a task"))
}

/// The address of `task` in the journal: the socket of its runtime, then
/// its role and id.
fn task_address(task: &Task) -> Address {
    let socket = task
        .address
        .parse()
        .expect("the topology gives each task an ip:port");
    paros_journal_moonpool::address(socket, &format!("{}-{}", task.role, task.id.0))
}

/// The configuration of the journal that `topology` runs: the nodes and
/// the spares are the pool, the nodes the first configuration; the
/// matchmakers and the spare matchmakers are the matchmaker pool, the
/// matchmakers the first set.
fn journal_config(ctx: &SimContext, topology: &Topology) -> JournalConfig {
    let limits = WriteLimits::of(ctx);
    let tasks = |roles: &'static [&'static str]| {
        topology
            .tasks
            .iter()
            .filter(move |task| roles.contains(&task.role))
            .map(|task| (task.id, task_address(task)))
    };
    let mut config = JournalConfig::new(
        JOURNAL,
        tasks(&[NODE, SPARE]).map(|(id, address)| (node_id(id), address)),
        tasks(&[MATCHMAKER, SPARE_MATCHMAKER]).map(|(id, address)| (matchmaker_id(id), address)),
    )
    .with_members(tasks(&[NODE]).map(|(id, _)| node_id(id)))
    .with_matchmaker_members(tasks(&[MATCHMAKER]).map(|(id, _)| matchmaker_id(id)))
    .with_controllers(tasks(&[CONTROLLER]).map(|(id, address)| (node_id(id), address)));
    config.tunables.write_records = usize::try_from(limits.records).expect("a limit of a seed");
    config.tunables.write_bytes = usize::try_from(limits.bytes).expect("a limit of a seed");
    config.tunables.handover_stall_ticks =
        handover_stall(ctx, config.tunables.handover_stall_ticks);
    config.limits = core_pages(ctx);
    config
}

/// The network of a task or a client in the simulation.
type SimNetwork = Framed<RpcNetwork<SimProviders>>;

/// Starts a moonpool-rpc runtime at `socket` with the endpoints of the
/// journal, and gives the network of `me` on it. The caller polls the
/// driver beside the work that uses the network.
///
/// The runtime runs with the frame of the journal
/// (`paros_journal_moonpool::rpc_config`). A packet above the frame fails
/// the seed ([`Framed`]).
async fn runtime(
    ctx: &SimContext,
    config: &JournalConfig,
    socket: &str,
    me: &Address,
) -> SimulationResult<(RpcDriver<SimProviders>, SimNetwork)> {
    let rpc_config = paros_journal_moonpool::rpc_config(config, RpcConfig::default());
    let (driver, rpc) = RpcDriver::listen(ctx.providers().clone(), socket, rpc_config.clone())
        .await
        .map_err(stopped)?;
    let network = JournalRpc::register(&rpc, &rpc_config)
        .map_err(stopped)?
        .network(config, me)
        .map_err(stopped)?;
    Ok((driver, Framed { inner: network }))
}

/// Runs `work` beside the runtime of `driver`, until `work` ends. A runtime
/// that stops first is an error: the work has no network any more.
async fn beside<T>(
    driver: RpcDriver<SimProviders>,
    work: impl std::future::Future<Output = T>,
) -> Result<T, io::Error> {
    let driver = std::pin::pin!(driver.run());
    let work = std::pin::pin!(work);
    match future::select(work, driver).await {
        Either::Left((result, _)) => Ok(result),
        Either::Right((error, _)) => Err(error),
    }
}

fn stopped(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// The stop of a task whose store failed with `error`: an operating
/// failure of the disk restarts the process, and a refusal of the store
/// fails the seed. A node's refusal on evidence of damage never gets here:
/// the node lost its state ([`damaged`]). A matchmaker store takes no
/// storage fault, so its refusal here is a finding, as is a refusal while
/// a store formats (the program's first boot of the task) or on a broken
/// rule of the store.
fn disk(error: io::Error) -> Stop {
    if storage::refuses(&error) {
        Stop::Broken(stopped(error))
    } else {
        Stop::Disk(error.to_string())
    }
}

/// The stop of a task of paros-journal: a failure of its storage is a
/// failure of the disk ([`disk`]); every other stop breaks the contract.
fn task_stopped(error: TaskError) -> Stop {
    match error {
        TaskError::Storage(error) => disk(error),
        other => Stop::Broken(stopped(other)),
    }
}

/// Does `task` stay down in this iteration? A retired node and a node whose
/// store refused on damage never run again under their id; a node whose
/// disk moonpool wiped is recorded once. A wiped matchmaker breaks the
/// contract of the journal.
fn stays_down(
    task: &Task,
    ctx: &SimContext,
    disks: &Disks,
    retired: &Retired,
    recorder: &Recorder,
) -> Result<bool, Stop> {
    if retired.lock().contains(&task.id) {
        return Ok(true);
    }
    let node = task.role == NODE || task.role == SPARE;
    let matchmaker = task.role == MATCHMAKER || task.role == SPARE_MATCHMAKER;
    if matchmaker && wiped_here(ctx) {
        // The kill policy wipes only a process with no matchmaker: a
        // matchmaker that loses its state is not the crash-recovery
        // machine of Matchmaker Paxos (MMP §2.1), so such a wipe breaks
        // the contract of the journal and tests nothing.
        return Err(Stop::Broken(SimulationError::InvalidState(format!(
            "moonpool wiped the disk of matchmaker task {}",
            task.id.0
        ))));
    }
    if node && wiped_here(ctx) && disks.wipe(task.id) {
        recorder.wiped();
    }
    // A task whose store refused on damage lost its state: it never runs
    // again under its id, as a wiped node.
    Ok(disks.damaged(task.id))
}

#[async_trait]
impl Tasks for ParosJournal {
    fn process_count(&self) -> std::ops::RangeInclusive<usize> {
        // A wipe needs the nodes on processes apart from the matchmakers,
        // and enough of them that a node can lose its disk while a majority
        // keeps theirs: the wipe levels draw four to eight processes.
        if self.level >= Level::Wipe {
            4..=8
        } else {
            crate::topology::PROCESSES
        }
    }

    fn draw(&self, ctx: &SimContext) -> Shape {
        let wipes = wipes_on(self.level);
        let shards = ctx.shards();
        if self.past_the_edge {
            shards.switch_off(&paros_journal::shard::nodes(JOURNAL));
        }
        ctx.state().publish(SHARDS, shards);
        kill_policy(wipes, usize::from(self.past_the_edge)).publish(ctx.state());
        let f = ctx.random().random_range(1..3usize);
        let m = ctx.random().random_range(1..3usize);
        // A seed that wipes disks has a spare to heal onto.
        let spares = ctx.random().random_range(usize::from(wipes)..4);
        let spare_matchmakers = ctx.random().random_range(0..3usize);
        // Every seed runs its controllers, as a journal does.
        let controllers = ctx.random().random_range(1..3usize);
        let nodes = 2 * f + 1;
        let matchmakers = 2 * m + 1;
        let mut roles = vec![NODE; nodes];
        roles.extend(vec![SPARE; spares]);
        roles.extend(vec![MATCHMAKER; matchmakers]);
        roles.extend(vec![SPARE_MATCHMAKER; spare_matchmakers]);
        roles.extend(vec![CONTROLLER; controllers]);
        Shape {
            roles,
            // The journal declares its own shards: its leader knows which
            // nodes hold the data after each change of members.
            holders: Vec::new(),
            tolerates: f.min(m),
            // The matchmakers stay apart from the nodes that may lose their
            // disk. A controller holds no disk, and its placement is free:
            // it may share a process with a node, the leader too, as a task
            // of its own, so a crash or a wipe of that process restarts it.
            kept: if wipes {
                vec![MATCHMAKER, SPARE_MATCHMAKER]
            } else {
                Vec::new()
            }, // The nodes and the spares hold the data: each process gets
            // one of them first, so a kill hits the data as often as it can.
            first: vec![NODE, SPARE],
        }
    }

    async fn run(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: Recorder,
    ) -> Result<(), Stop> {
        let config = journal_config(ctx, topology);
        let disks = Disks::of(ctx.state());
        let retired = Retired::of(ctx.state());
        let node = task.role == NODE || task.role == SPARE;
        let matchmaker = task.role == MATCHMAKER || task.role == SPARE_MATCHMAKER;
        if stays_down(task, ctx, &disks, &retired, &recorder)? {
            ctx.shutdown().cancelled().await;
            return Ok(());
        }
        // A node with no identity mark never runs under its id: `run_node`
        // refuses its blank disk (below), its machine is a new node now, and
        // the journal heals onto a spare.
        let blank = node && disks.blank(task.id);
        if blank && self.rebook_wiped {
            disks
                .format_again(ctx, task.id, config.node_config(node_id(task.id)))
                .await
                .map_err(disk)?;
        }
        let blank = blank && !self.rebook_wiped;
        let (driver, network) = runtime(ctx, &config, &task.address, &task_address(task)).await?;
        let clock = MoonpoolClock(ctx.time().clone());
        let ran = if task.role == CONTROLLER {
            // The controller runs each handover, so a planted break of a
            // handover lives in its network.
            let network = Ordered {
                inner: Planted {
                    inner: network,
                    planted: self.planted,
                },
            };
            // The controller holds the reconfigurer of the matchmaker set:
            // its future lives on the heap.
            let controller = Box::pin(controller(ctx, &config, task, &network, clock, self.level));
            beside(driver, controller).await
        } else if matchmaker {
            let inner = disks.matchmaker(ctx, task.id);
            let storage = RecordedMatchmakerStorage::new(inner.await.map_err(disk)?, &recorder);
            let network = RecordedNetwork::new(network, recorder.clone(), Arc::new(|| {}));
            beside(
                driver,
                run_matchmaker(&config, matchmaker_id(task.id), storage, network),
            )
            .await
        } else {
            let id = node_id(task.id);
            let inner = disks
                .node(ctx, task.id, config.node_config(id))
                .await
                .map_err(disk)?;
            let storage = RecordedStorage {
                inner,
                recorder: recorder.clone(),
            };
            // The node is retired once its answer `Retired` leaves: a crash
            // of the process right after it boots the node no more (the
            // early exit above), so the event is recorded here, once.
            let retiring = {
                let (retired, id, recorder) = (retired.clone(), task.id, recorder.clone());
                Arc::new(move || {
                    if retired.lock().insert(id) {
                        recorder.retired();
                    }
                })
            };
            let network = self.node_network(network, ctx, &config, recorder.clone(), retiring);
            let random = MoonpoolRandom(ctx.random().clone());
            let node = async {
                let ran = if self.stale_accepts {
                    let storage = SharedStorage::new(storage);
                    let network = StaleAccepts {
                        inner: network,
                        storage: storage.clone(),
                        me: id,
                        config: config.clone(),
                        kept: Mutex::new(Vec::new()),
                        accepts: AtomicU64::new(0),
                    };
                    Box::pin(run_node(&config, id, storage, network, clock, random)).await
                } else {
                    Box::pin(run_node(&config, id, storage, network, clock, random)).await
                };
                if blank {
                    return ran;
                }
                if ran.is_ok() {
                    // The node retired: it never runs again in this
                    // iteration. Its runtime stays up, so that the answer
                    // to the retirement leaves.
                    if retired.lock().insert(task.id) {
                        recorder.retired();
                    }
                    ctx.shutdown().cancelled().await;
                }
                ran
            };
            // The node holds its core and its handover: a large future,
            // kept on the heap.
            Box::pin(beside(driver, node)).await
        };
        let ran = ran.map_err(stopped)?;
        if blank {
            // A node must refuse its blank disk, and nothing else: then it
            // never runs again in this iteration of the workload.
            refused_blank(ran, node_id(task.id), task)?;
            ctx.shutdown().cancelled().await;
            return Ok(());
        }
        match ran {
            // A matchmaker store takes no storage fault: its refusal is a
            // finding (`task_stopped`).
            Err(TaskError::Storage(ref error)) if node && storage::is_damage(error) => {
                damaged(&disks, task, &recorder);
                ctx.shutdown().cancelled().await;
                Ok(())
            }
            ran => ran.map_err(task_stopped),
        }
    }
}

/// Records that a store of node `task` refused on evidence of damage: the
/// node lost its promises and votes, and it never runs again under its id.
/// The shard gate of moonpool placed the damage only where the shard of the
/// nodes can lose a copy (the stores publish their layout), so the journal
/// heals: the controller replaces the node with a spare. A damaged store
/// that the gate did not allow would be a red of the judges or of liveness.
fn damaged(disks: &Disks, task: &Task, recorder: &Recorder) {
    if disks.damage(task.id) {
        recorder.damaged();
    }
    assert_sometimes!(true, "journal-sim: a node store refused on damage");
}

/// Checks that the run of a node on a blank disk ended with the refusal of
/// that disk, under the node's own id. A failed call of the disk while the
/// node reads the blank store is a failure of the disk ([`disk`]): the
/// process restarts, and the disk is still blank.
fn refused_blank(ran: Result<(), TaskError>, id: NodeId, task: &Task) -> Result<(), Stop> {
    match ran {
        Err(TaskError::Blank(refused)) if refused == id => Ok(()),
        Err(TaskError::Storage(error)) => Err(disk(error)),
        ran => Err(Stop::Broken(SimulationError::InvalidState(format!(
            "node task {} did not refuse its blank disk: {ran:?}",
            task.id.0
        )))),
    }
}

#[async_trait]
impl System for ParosJournal {
    fn name(&self) -> &'static str {
        "paros-journal on moonpool-rpc and moonpool-journal"
    }

    fn survives_rot(&self) -> bool {
        true
    }

    fn at_level(&mut self, level: Level) {
        self.level = level;
    }

    fn retired(&self, ctx: &SimContext) -> BTreeSet<TaskId> {
        Retired::of(ctx.state()).lock().clone()
    }

    /// The `CheckQuorum` window of a leader at the top of the range of
    /// election timeouts: the election timeout, in beats of a node.
    fn window(&self) -> Duration {
        let tunables = paros_journal::config::Tunables::DEFAULT;
        tunables.tick * u32::try_from(tunables.election_ticks.1).expect("a few beats")
    }

    fn pool(&self, ctx: &SimContext) -> Option<Vec<TaskId>> {
        let topology = Topology::drawn(ctx.state())?;
        Some(
            topology
                .tasks
                .iter()
                .filter(|task| task.role == NODE || task.role == SPARE)
                .map(|task| task.id)
                .collect(),
        )
    }

    /// Yes when the seed wipes nothing, or when the fresh spares left
    /// once `nodes` are booked still cover every lost node that a
    /// declared configuration names ([`kill_policy`]).
    fn may_book(&self, ctx: &SimContext, nodes: &[TaskId]) -> bool {
        let state = ctx.state();
        let Some(topology) = Topology::drawn(state).filter(|_| wipes_on(self.level)) else {
            return true;
        };
        let name = paros_journal::shard::nodes(JOURNAL);
        let Some(shards) = state.get::<Shards>(SHARDS) else {
            return true;
        };
        let Some(declared) = shards.get(&name) else {
            return true;
        };
        let history = history(&shards);
        let edge = Edge {
            topology: &topology,
            declared: &declared,
            history: &history,
            wiped: lost_processes(state, &topology),
            down: BTreeSet::new(),
            disks: Disks::of(state),
            voted: acted(&Registry::of(state)),
            retired: Retired::of(state).lock().clone(),
            booked: booked(state),
        };
        if !keeps_majority(&edge, nodes) || !edge.can_heal(None, nodes) {
            return false;
        }
        Booked::of(state).lock().extend(nodes.iter().copied());
        true
    }

    fn keeps_majority(&self, ctx: &SimContext, nodes: &[TaskId]) -> bool {
        let state = ctx.state();
        let Some(topology) = Topology::drawn(state).filter(|_| wipes_on(self.level)) else {
            return true;
        };
        let edge = Edge {
            topology: &topology,
            declared: &ShardState {
                name: String::new(),
                views: Vec::new(),
            },
            history: &[],
            wiped: lost_processes(state, &topology),
            down: BTreeSet::new(),
            disks: Disks::of(state),
            voted: BTreeSet::new(),
            retired: BTreeSet::new(),
            booked: BTreeSet::new(),
        };
        keeps_majority(&edge, nodes)
    }

    fn controllers(&self, ctx: &SimContext) -> Controllers {
        let log = ControllerLog::of(ctx.state());
        let records = log.lock();
        Controllers {
            starts: records.starts.clone(),
            moves: records.moves.clone(),
        }
    }

    fn processes(&self, builder: SimulationBuilder) -> SimulationBuilder {
        let builder =
            runner::processes(builder, Arc::new(*self)).storage_exempt(disks::is_matchmaker_path);
        // The rot levels also aim rot at the newest vote of a node while
        // another node is down: the case that keeps a repair probe open.
        if self.level >= Level::Rot {
            builder.fault_factory(|| Box::new(aimed_rot::AimedRot))
        } else {
            builder
        }
    }

    /// Every process of the journal, as many at one time as it has: the
    /// shard gate, not a count, keeps a majority of each configuration up.
    fn victims(&self) -> (AttritionVictims, usize) {
        (AttritionVictims::group(GROUP), *self.process_count().end())
    }

    async fn connect(&self, ctx: &SimContext) -> SimulationResult<Connection> {
        let topology = runner::topology(ctx, self);
        let count = ctx
            .state()
            .get::<Arc<AtomicU64>>(CONNECTIONS)
            .unwrap_or_else(|| {
                let count = Arc::new(AtomicU64::new(0));
                ctx.state().publish(CONNECTIONS, Arc::clone(&count));
                count
            });
        let number = count.fetch_add(1, Ordering::Relaxed);
        let port = u16::try_from(number)
            .ok()
            .and_then(|number| CLIENT_PORT.checked_add(number))
            .ok_or_else(|| stopped("no client port is left on this machine"))?;
        let socket = format!("{}:{port}", ctx.my_ip());
        let address = paros_journal_moonpool::address(
            socket.parse().map_err(stopped)?,
            &format!("client-{number}"),
        );
        let config = journal_config(ctx, &topology);
        let (driver, network) = runtime(ctx, &config, &socket, &address).await?;
        let clock = MoonpoolClock(ctx.time().clone());
        if number == 0 {
            // Until a leader declares the configurations in force, the
            // simulation keeps the first one whole.
            paros_journal::shard::declare_first(&config, paros_journal_moonpool::address::host);
        }
        let matchmaker_pool = config
            .matchmakers
            .keys()
            .copied()
            .map(matchmaker_task)
            .collect();
        let hosts = config
            .nodes
            .iter()
            .map(|(id, address)| (*id, paros_journal_moonpool::address::host(address)))
            .collect();
        let (handle, receiver) = Handle::new(
            config,
            address,
            network,
            clock,
            &MoonpoolRandom(ctx.random().clone()),
        );
        let client = ParosClient {
            handle,
            matchmaker_pool,
            time: ctx.time().clone(),
            shards: ctx.shards(),
            hosts,
        };
        // The connection ends when its network stops: the handle has no
        // way to send or to hear an answer any more.
        let driver = async move {
            let _ = beside(driver, receiver.run()).await;
        };
        Ok(Connection {
            client: Arc::new(client),
            driver: Box::pin(driver),
        })
    }
}

/// The client of the workload: a handle of paros-journal.
struct ParosClient {
    handle: Handle<SimNetwork, MoonpoolClock<SimTimeProvider>>,
    /// Every matchmaker of the journal, by task.
    matchmaker_pool: Vec<TaskId>,
    time: SimTimeProvider,
    /// The shards of the run: a move that started is declared.
    shards: Shards,
    /// The host of each node, as the journal declares it.
    hosts: std::collections::BTreeMap<NodeId, String>,
}

/// The view of the simulation for a view of the journal.
fn view(view: paros_consensus::journal::JournalView) -> View {
    View {
        leader: view.leader.map(|leader| SimLeader(leader.0)),
        next_seq: Seq(view.next_seq.0),
        first_seq: Seq(view.first_seq.0),
    }
}

/// The answer of the simulation for a refusal of the handle.
///
/// # Panics
///
/// On an answer that does not fit its call: a bug of the journal, which
/// fails the seed.
fn refusal(error: CallError) -> Answer {
    match error {
        CallError::Refused(at) => Answer::Refused(view(at)),
        CallError::Truncated(at) => Answer::Truncated(view(at)),
        CallError::LeaderRefused(at) => Answer::LeaderRefused(view(at)),
        CallError::TruncateRefused(at) => Answer::TruncateRefused(view(at)),
        CallError::Unknown => Answer::Unknown,
        CallError::WrongMode(at) => Answer::WrongMode(view(at)),
        CallError::TooLarge => Answer::TooLarge,
        error @ (CallError::Unexpected(_)
        | CallError::ChangeRefused(_)
        | CallError::RetireWaits(_)) => {
            panic!("an answer that does not fit its call: {error:?}")
        }
    }
}

impl ParosClient {
    async fn answer(&self, op: &Operation) -> Answer {
        let handle = &self.handle;
        match op {
            Operation::Write {
                leader,
                seq,
                blocks,
            } => {
                let records = blocks
                    .iter()
                    .map(|block| Value::from(block.to_bytes()))
                    .collect();
                match handle
                    .write(LeaderUuid(leader.0), CoreSeq(seq.0), records)
                    .await
                {
                    Ok(written) if written.duplicate => Answer::Duplicate {
                        seq: Seq(written.seq.0),
                        count: written.count,
                    },
                    Ok(written) => Answer::Written {
                        seq: Seq(written.seq.0),
                        count: written.count,
                    },
                    Err(error) => refusal(error),
                }
            }
            Operation::Read { from, max } => {
                let max = usize::try_from(*max).unwrap_or(usize::MAX);
                match handle.read(CoreSeq(from.0), max).await {
                    Ok(page) => Answer::Records {
                        from: Seq(page.from.0),
                        blocks: page
                            .records
                            .iter()
                            .map(|record| {
                                Block::from_bytes(record)
                                    .expect("the journal returns the bytes of a block")
                            })
                            .collect(),
                        view: view(page.view),
                    },
                    Err(error) => refusal(error),
                }
            }
            Operation::SetLeader { new, old } => {
                let old = old.map(|old| LeaderUuid(old.0));
                match handle.set_leader(LeaderUuid(new.0), old).await {
                    Ok(at) => Answer::Leader(view(at)),
                    Err(error) => refusal(error),
                }
            }
            Operation::Truncate {
                leader,
                up_to,
                seen,
            } => {
                match handle
                    .truncate(LeaderUuid(leader.0), CoreSeq(up_to.0), CoreSeq(seen.0))
                    .await
                {
                    Ok(at) => Answer::Trimmed(view(at)),
                    Err(error) => refusal(error),
                }
            }
        }
    }
}

impl ParosClient {
    async fn change_answer(&self, change: &Change) -> ChangeAnswer {
        let handle = &self.handle;
        let tag = |ballot: paros_consensus::Ballot| ConfigTag(ballot.round, ballot.node.0);
        let tasks = |ids: &[NodeId]| ids.iter().copied().map(node_task).collect();
        match change {
            Change::Members => match handle.members().await {
                Ok(members) => ChangeAnswer::Members {
                    since: tag(members.since),
                    members: tasks(&members.members),
                    pool: tasks(&members.pool),
                    moving: members.moving,
                    generation: members.matchmakers.generation.0,
                    matchmakers: members
                        .matchmakers
                        .members()
                        .iter()
                        .copied()
                        .map(matchmaker_task)
                        .collect(),
                    matchmaker_pool: self.matchmaker_pool.clone(),
                },
                Err(error) => change_refusal(error),
            },
            Change::Reconfigure { since, members } => {
                let since = paros_consensus::Ballot {
                    round: since.0,
                    node: NodeId(since.1),
                };
                let members: Vec<NodeId> = members.iter().copied().map(node_id).collect();
                let before = self.shards.events().len();
                match handle.reconfigure(since, members.clone()).await {
                    Ok(ballot) => {
                        self.assert_declared(&members, before);
                        ChangeAnswer::Started(tag(ballot))
                    }
                    Err(error) => change_refusal(error),
                }
            }
            Change::Retire(task) => match handle.retire(node_id(*task)).await {
                Ok(()) => ChangeAnswer::Retired,
                Err(error) => change_refusal(error),
            },
            Change::HandOver {
                generation,
                matchmakers,
            } => {
                let matchmakers = matchmakers.iter().copied().map(matchmaker_id).collect();
                match handle
                    .hand_over_matchmakers(MatchmakerGeneration(*generation), matchmakers)
                    .await
                {
                    Ok(generation) => ChangeAnswer::HandingOver(generation.0),
                    Err(error) => change_refusal(error),
                }
            }
        }
    }

    /// Asserts that the journal declared the move to `members` that it
    /// answered as started: some declaration made after the call left
    /// (event `from` of the run on) names `members` as current or next. A
    /// later declaration may replace it before the answer arrives (the
    /// matchmakers refuse the move and the leader declares its old
    /// configuration again), so the judge reads the history of the
    /// declarations, not only the last one (Pierre, 2026-12-12).
    ///
    /// # Panics
    ///
    /// When no declaration names the target: a bug of the journal, which
    /// fails the seed.
    fn assert_declared(&self, members: &[NodeId], from: usize) {
        let mut target: Vec<&str> = members
            .iter()
            .filter_map(|id| self.hosts.get(id))
            .map(String::as_str)
            .collect();
        target.sort_unstable();
        target.dedup();
        let name = paros_journal::shard::nodes(JOURNAL);
        let events = self.shards.events();
        let declared = events
            .iter()
            .skip(from)
            .filter(|event| event.name == name)
            .flat_map(|event| event.current.iter().chain(event.next.iter()))
            .any(|replication| {
                let mut hosts: Vec<&str> =
                    replication.replicas.iter().map(Replica::address).collect();
                hosts.sort_unstable();
                hosts == target
            });
        assert!(
            declared,
            "a move to {members:?} started, and the journal declared it in no event since the call left: {:?}",
            &events[from.min(events.len())..]
        );
    }
}

/// The network of a node, checked: each configuration that the node, as
/// the leader, reports in force (its own and each prior one whose garbage
/// collection is not effective) is one that the journal declares to the
/// simulation now (`shard!`), as the current or the next configuration of
/// some view. The kill policy and the shard gate protect only what the
/// journal declares, so a configuration in force that no view names would
/// lose its protection: a move whose declaration a later one replaced, and
/// that still ended, is such a case. It changes nothing.
///
/// A leader that a later ballot deposed and that does not know it yet
/// reports the configuration it believes, which the journal may have
/// collected since. A later ballot is promised durably before its leader
/// can bind or collect a configuration, so the check reads only a leader
/// whose ballot no durable promise exceeds
/// ([`Registry::highest_promise`](crate::event::Registry::highest_promise)).
/// A lost campaign that leaves a higher promise behind turns the check off
/// until the leader moves above it, so a must-reach mark proves that the
/// check still reads a leader after the faults stop at every level. The
/// rule is not narrower: a winner may need no quorum of the deposed
/// leader's configuration (it was collected long before), and may send no
/// vote and no report before the deposed leader's next feedback.
struct Declared<N> {
    inner: N,
    /// Where the promises of the run are recorded.
    recorder: Recorder,
    /// The shards of the run; `None` when the planted break turns the
    /// shard gate off for the nodes.
    shards: Option<Shards>,
    /// The host of each node, as the journal declares it.
    hosts: std::collections::BTreeMap<NodeId, String>,
}

impl<N> Declared<N> {
    /// Asserts that each configuration in force in `feedback` of a leader
    /// is declared.
    ///
    /// # Panics
    ///
    /// When one is not: a bug of the journal, which fails the seed.
    fn assert_declared(&self, feedback: &paros_consensus::contract::feedback::NodeFeedback) {
        let (Some(shards), Some(leading)) = (&self.shards, &feedback.leading) else {
            return;
        };
        if self
            .recorder
            .highest_promise()
            .is_some_and(|promised| promised > recorded::ballot(feedback.ballot))
        {
            return;
        }
        assert_sometimes!(
            self.recorder.quiet(),
            "journal-sim: the declared check reads a quiet leader"
        );
        let hosts = |members: &[NodeId]| {
            let mut hosts: Vec<String> = members
                .iter()
                .filter_map(|id| self.hosts.get(id).cloned())
                .collect();
            hosts.sort_unstable();
            hosts.dedup();
            hosts
        };
        let name = paros_journal::shard::nodes(JOURNAL);
        let mut declared = BTreeSet::new();
        // What the view of each matchmaker declares, by matchmaker.
        let mut by_matchmaker: BTreeMap<String, BTreeSet<Vec<String>>> = BTreeMap::new();
        if let Some(state) = shards.get(&name) {
            for view in &state.views {
                for replication in std::iter::once(&view.current).chain(view.next.iter()) {
                    configurations_of(&replication.durable, &mut |_, replicas| {
                        let mut hosts: Vec<String> =
                            replicas.iter().map(|r| r.address().to_owned()).collect();
                        hosts.sort_unstable();
                        if let Some(by) = &view.by {
                            by_matchmaker
                                .entry(by.clone())
                                .or_default()
                                .insert(hosts.clone());
                        }
                        declared.insert(hosts);
                    });
                }
            }
        }
        let config = hosts(feedback.acceptors.members());
        assert!(
            declared.contains(&config),
            "the leader {:?} reports its configuration {config:?} in force, and the journal \
             declares it in no view: {declared:?}",
            feedback.id
        );
        // A prior configuration is in force at the leader until it hears
        // that a matchmaker quorum acked the GC floor above it. The
        // matchmakers that acked raised their watermark and declared their
        // registry again without it (`shard::declare_registry`), so the
        // configuration may leave every view first. It is collected when the
        // views of a majority of the matchmaker set in force exclude it; else
        // it must still be declared. A chosen successor is in force from
        // the moment a matchmaker of the set it replaces finds it durable,
        // at a persist or at a boot (`Event::SetChosen`), before any
        // of its members reports that it serves: the replaced set
        // withdraws its views only after that (`shard::withdraw_registry`). Each member of the
        // successor declared the registry of its bootstrap before the
        // decree, and the registry it activates on holds only
        // registrations of that bootstrap, so a configuration that the
        // views of a majority of the successor exclude is collected.
        let set = self.recorder.matchmakers_in_force();
        for prior in &leading.prior {
            let prior = hosts(prior.members());
            if declared.contains(&prior) {
                continue;
            }
            let collected = set
                .iter()
                .filter(|matchmaker| {
                    let by = paros_journal::shard::matchmaker_declarer(MatchmakerId(matchmaker.0));
                    by_matchmaker
                        .get(&by)
                        .is_some_and(|configs| !configs.contains(&prior))
                })
                .count();
            assert!(
                collected > set.len() / 2,
                "the leader {:?} reports the prior configuration {prior:?} in force, the journal \
                 declares it in no view, and only {collected} of the matchmakers {set:?} in force \
                 declare a registry without it: {declared:?}",
                feedback.id
            );
            assert_sometimes!(true, "journal-sim: a prior config left the views at GC");
        }
    }
}

impl<N: paros_journal::ports::Network> paros_journal::ports::Network for Declared<N> {
    async fn send(&self, to: &Address, packet: paros_journal::wire::Packet) -> io::Result<()> {
        if let paros_journal::wire::Packet::Feedback(paros_journal::wire::Feedback::Node(
            feedback,
        )) = &packet
        {
            self.assert_declared(feedback);
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<paros_journal::wire::Packet> {
        self.inner.receive().await
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }
}

/// The answer of the simulation for a refused change.
///
/// # Panics
///
/// On an answer that does not fit its call: a bug of the journal, which
/// fails the seed.
fn change_refusal(error: CallError) -> ChangeAnswer {
    match error {
        CallError::Unknown => ChangeAnswer::Unknown,
        CallError::ChangeRefused(refusal) => ChangeAnswer::Refused(match refusal {
            ChangeRefusal::Stale => "stale",
            ChangeRefusal::Moving => "moving",
            ChangeRefusal::Unchanged => "unchanged",
            ChangeRefusal::UnknownMember => "unknown member",
            ChangeRefusal::Retired => "retired member",
            ChangeRefusal::Unproven => "unproven",
            ChangeRefusal::RoundExhausted => "round exhausted",
            ChangeRefusal::HandingOver => "handing over",
        }),
        CallError::RetireWaits(wait) => ChangeAnswer::Waits(match wait {
            RetireWait::Member => "member",
            RetireWait::Leader => "leader",
            RetireWait::NoFloor => "no floor",
            RetireWait::Checking => "checking",
        }),
        error => panic!("a change answered with a refusal that does not fit it: {error:?}"),
    }
}

#[async_trait]
impl JournalClient for ParosClient {
    async fn call(&self, op: &Operation, timeout: Duration) -> Answer {
        self.time
            .timeout(timeout, self.answer(op))
            .await
            .unwrap_or(Answer::Unknown)
    }

    async fn change(&self, change: &Change, timeout: Duration) -> ChangeAnswer {
        self.time
            .timeout(timeout, self.change_answer(change))
            .await
            .unwrap_or(ChangeAnswer::Unknown)
    }
}

#[cfg(test)]
mod tests;
