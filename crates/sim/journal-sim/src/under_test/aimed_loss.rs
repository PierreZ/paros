//! The aimed loss: a nemesis of the wipe levels that lets only a few
//! members of a journal learn new slots, and then wipes the disks of
//! exactly those members.
//!
//! A slot is chosen once a quorum votes it. A member then drops its vote
//! when the floor point of the leader passes the slot: enough learners hold
//! it. "Enough" is one more than the failures that the configuration
//! outlives (`f + 1`), so that a loss of `f` disks leaves the slot on one
//! learner, or its votes on a quorum. Random wipes seldom test that: a
//! member that missed a learn asks for it at the next beat, so most slots
//! are on every member within a beat.
//!
//! A strike makes the case:
//!
//! 1. it waits until every shard has room for the loss that it plans, picks
//!    `f` members, the leader among them, and starves every other
//!    node of the journal: each message that teaches a slot is lost on its
//!    way to them ([`Starving`]);
//! 2. it waits until the picked members hold learned slots that no other
//!    node of the journal holds, and some beats more, so that a floor point that asks for
//!    too few learners passes those slots;
//! 3. it wipes the disks of the picked members, one after the other, and
//!    ends the hunger.
//!
//! A strike gives up when its leader lost its place, because a leader learns
//! the slots that it chooses, starved or not. It also gives up when the room
//! went to another fault. The nemesis then starts a new strike.
//!
//! The strike stays inside what the journal survives. A lost message is a
//! fault of the network, and the fault engine of moonpool judges each wipe:
//! it turns a wipe that a shard has no room for into a crash. The hunger
//! ends with the strike, and a strike ends at its next look after the faults
//! stop ([`TRY_MS`]).

use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::shard::Replica;
use moonpool_sim::{
    FaultContext, FaultInjector, RandomProvider, RebootKind, SimulationResult, StateHandle,
    assert_sometimes,
};
use paros_consensus::Message;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::QuorumSystem;
use paros_journal::config::Address;
use paros_journal::ports::Network;
use paros_journal::wire::Packet;
use paros_journal_moonpool::storage::NodeRecord;

use super::aimed_rot::last_leading;
use super::disks::node_dir;
use super::{Joined, NODE, QUORUM, SPARE, STRIDE};
use crate::event::{JournalRef, journal_key, of_journal};
use crate::level::Level;
use crate::topology::{TaskId, Topology};
use crate::workload::wipes_on;

/// The key of the starved nodes of a journal.
const HUNGER: &str = "journal-sim hunger";

/// How many times the nemesis tries to start a strike, and the time between
/// two tries, in milliseconds.
const TRIES: usize = 200;
const TRY_MS: u64 = 100;

/// How many times a strike looks at the records of its members, one look for
/// each [`TRY_MS`], before it gives up. The next strike picks other members.
const LOOKS: usize = 25;

/// The members that a strike feeds. Every other node of the journal starves
/// while it is set.
type Fed = Arc<Mutex<Option<BTreeSet<TaskId>>>>;

fn fed(state: &StateHandle, journal: JournalRef) -> Fed {
    of_journal::<Fed>(state, HUNGER, journal)
}

/// The network of a node that loses each message that teaches a slot, while
/// a strike starves the node.
pub struct Starving<N> {
    inner: N,
    fed: Fed,
    task: TaskId,
}

impl<N> Starving<N> {
    /// The network `inner` of node `task` of `journal`.
    pub fn new(inner: N, state: &StateHandle, journal: JournalRef, task: TaskId) -> Self {
        Self {
            inner,
            fed: fed(state, journal),
            task,
        }
    }

    fn loses(&self, packet: &Packet) -> bool {
        teaches(packet)
            && self
                .fed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .is_some_and(|fed| !fed.contains(&self.task))
    }
}

/// Does `packet` teach a slot to the node that receives it? The leader, a
/// proxy leader and a peer that is ahead can each teach one.
pub(super) fn teaches(packet: &Packet) -> bool {
    matches!(
        packet,
        Packet::Peer {
            message: Message::Commit { .. }
                | Message::CatchUpResponse { .. }
                | Message::TrimmedTo { .. },
            ..
        } | Packet::FromProxy {
            message: Message::Commit { .. },
            ..
        }
    )
}

impl<N: Network> Network for Starving<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        loop {
            let packet = self.inner.receive().await?;
            if !self.loses(&packet) {
                return Ok(packet);
            }
        }
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }
}

/// The hunger of a strike. It ends when the strike does.
struct Hunger(Fed);

impl Hunger {
    fn start(ctx: &FaultContext, journal: JournalRef, picked: &BTreeSet<TaskId>) -> Self {
        let fed = fed(ctx.state(), journal);
        *fed.lock().unwrap_or_else(PoisonError::into_inner) = Some(picked.clone());
        Self(fed)
    }
}

impl Drop for Hunger {
    fn drop(&mut self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

/// The nemesis ([module docs](self)).
pub struct AimedLoss {
    /// The journal whose learners it aims at.
    pub journal: JournalRef,
    /// Whether every seed has strikes. Otherwise half of the seeds that wipe
    /// disks do.
    pub always: bool,
}

#[async_trait]
impl FaultInjector for AimedLoss {
    fn name(&self) -> &'static str {
        "aimed loss"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // Swarm: a part of the seeds that wipe have no aimed loss.
        let drawn = wipes_on(Level::Wipe) && ctx.random().random_bool(0.5);
        if !self.always && !drawn {
            return Ok(());
        }
        let strikes = ctx.random().random_range(2..6usize);
        for _ in 0..strikes {
            let wait = ctx.random().random_range(200..5_000u64);
            pause(ctx, wait).await?;
            for _ in 0..TRIES {
                if ctx.chaos_shutdown().is_cancelled() {
                    return Ok(());
                }
                match strike(ctx, self.journal).await? {
                    Strike::Landed => break,
                    Strike::NotNow => ctx.sleep(Duration::from_millis(TRY_MS)).await?,
                    // The starved nodes learn again before the next strike.
                    Strike::GaveUp => {
                        let rest = ctx.random().random_range(500..2_000u64);
                        pause(ctx, rest).await?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Waits `ms` milliseconds, or until the faults stop.
async fn pause(ctx: &FaultContext, ms: u64) -> SimulationResult<()> {
    let mut left = ms;
    while left > 0 && !ctx.chaos_shutdown().is_cancelled() {
        let step = left.min(TRY_MS);
        ctx.sleep(Duration::from_millis(step)).await?;
        left -= step;
    }
    Ok(())
}

/// How a strike ended.
enum Strike {
    /// The moment did not let it start.
    NotNow,
    /// It starved the nodes, and its case did not come.
    GaveUp,
    /// It wiped the picked members.
    Landed,
}

/// One strike ([module docs](self)).
async fn strike(ctx: &FaultContext, journal: JournalRef) -> SimulationResult<Strike> {
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return Ok(Strike::NotNow);
    };
    let Some((leader, members)) = last_leading(ctx, journal) else {
        return Ok(Strike::NotNow);
    };
    let quorum = ctx
        .state()
        .get::<QuorumSystem>(&journal_key(QUORUM, journal));
    let outlives = match quorum {
        Some(QuorumSystem::Majority) => members.len().saturating_sub(1) / 2,
        Some(QuorumSystem::Grid { rows, cols }) => rows.min(cols).saturating_sub(1),
        None => 0,
    };
    let nodes = Nodes {
        ctx,
        journal,
        topology: &topology,
    };
    let up = |task: &TaskId| nodes.ip(*task).is_some_and(|ip| !ctx.is_dead(ip));
    if outlives == 0 || !up(&leader) {
        return Ok(Strike::NotNow);
    }
    let needed = members.len() - outlives;
    let mut running: Vec<TaskId> = members
        .into_iter()
        .filter(|id| *id != leader && up(id))
        .collect();
    // The members that run can choose slots, the leader among them.
    if running.len() < needed {
        return Ok(Strike::NotNow);
    }
    let mut picked = BTreeSet::from([leader]);
    while picked.len() < outlives {
        picked.insert(running.swap_remove(ctx.random().random_range(0..running.len())));
    }
    let aimed: Vec<&str> = picked.iter().filter_map(|task| nodes.ip(*task)).collect();
    if !has_room(ctx, &aimed) {
        return Ok(Strike::NotNow);
    }
    let hunger = Hunger::start(ctx, journal, &picked);
    if nodes.await_learned_alone(&picked, &[]).await?.is_empty() {
        return Ok(Strike::GaveUp);
    }
    // Some beats, so that each picked member reports its watermark and the
    // leader sends the floor point that it makes of the reports.
    let beats = ctx.random().random_range(200..1_500u64);
    pause(ctx, beats).await?;
    let alone = nodes.await_learned_alone(&picked, &aimed).await?;
    if alone.is_empty() {
        return Ok(Strike::GaveUp);
    }
    let mut wiped = 0;
    for ip in aimed {
        if ctx.chaos_shutdown().is_cancelled() || ctx.is_dead(ip) {
            break;
        }
        ctx.reboot(ip, RebootKind::CrashAndWipe)?;
        let gap = ctx.random().random_range(1..100u64);
        ctx.sleep(Duration::from_millis(gap)).await?;
        // The fault engine may turn a wipe into a crash, which keeps the
        // records of the node.
        wiped += usize::from(ctx.record_copies(ip)?.is_empty());
    }
    let kept = nodes.learned_by_others(&picked)?;
    drop(hunger);
    let gone = wiped == picked.len() && alone.iter().any(|slot| !kept.contains(slot));
    assert_sometimes!(gone, "journal-sim: every learner of a slot loses its disk");
    assert_sometimes!(
        gone && wiped > 1,
        "journal-sim: the only two learners of a slot lose their disks"
    );
    Ok(Strike::Landed)
}

/// The nodes of one journal, and what their disks hold.
struct Nodes<'a> {
    ctx: &'a FaultContext,
    journal: JournalRef,
    topology: &'a Topology,
}

impl Nodes<'_> {
    /// The machine of node `task`. A later node of a machine runs where its
    /// first one ran.
    fn ip(&self, task: TaskId) -> Option<&str> {
        let first = TaskId(task.0 % STRIDE);
        let task = self.topology.tasks.iter().find(|other| other.id == first)?;
        Some(&self.topology.processes[task.process])
    }

    /// Waits until the `picked` members, and no other node, hold a slot,
    /// while every shard has room for the loss of the machines `aimed`: the
    /// slots that they alone hold. Empty when the moment did not come, when
    /// no picked member leads any more, or when the faults stopped.
    async fn await_learned_alone(
        &self,
        picked: &BTreeSet<TaskId>,
        aimed: &[&str],
    ) -> SimulationResult<BTreeSet<u64>> {
        for _ in 0..LOOKS {
            let leads = last_leading(self.ctx, self.journal)
                .is_some_and(|(leader, _)| picked.contains(&leader));
            if !leads || self.ctx.chaos_shutdown().is_cancelled() {
                break;
            }
            let alone = self.learned_alone(picked)?;
            if !alone.is_empty() && has_room(self.ctx, aimed) {
                return Ok(alone);
            }
            self.ctx.sleep(Duration::from_millis(TRY_MS)).await?;
        }
        Ok(BTreeSet::new())
    }

    /// The learned slots that each `picked` member holds on disk, and that
    /// no other node of the journal holds.
    fn learned_alone(&self, picked: &BTreeSet<TaskId>) -> SimulationResult<BTreeSet<u64>> {
        let mut alone: Option<BTreeSet<u64>> = None;
        for task in picked {
            let held = self.learned(*task)?;
            alone = Some(match alone {
                Some(slots) => slots.intersection(&held).copied().collect(),
                None => held,
            });
        }
        let kept = self.learned_by_others(picked)?;
        let mut alone = alone.unwrap_or_default();
        alone.retain(|slot| !kept.contains(slot));
        Ok(alone)
    }

    /// The learned slots on the disks of every node of the journal that is
    /// not `picked`: the members, the spares, the nodes that left, and the
    /// later nodes of a machine.
    fn learned_by_others(&self, picked: &BTreeSet<TaskId>) -> SimulationResult<BTreeSet<u64>> {
        let mut nodes: BTreeSet<TaskId> = self
            .topology
            .tasks
            .iter()
            .filter(|task| task.role == NODE || task.role == SPARE)
            .map(|task| task.id)
            .collect();
        nodes.extend(Joined::of(self.ctx.state(), self.journal).lock().iter());
        let mut slots = BTreeSet::new();
        for task in nodes.difference(picked) {
            slots.append(&mut self.learned(*task)?);
        }
        Ok(slots)
    }

    /// The learned slots on the disk of node `task`.
    fn learned(&self, task: TaskId) -> SimulationResult<BTreeSet<u64>> {
        let Some(ip) = self.ip(task) else {
            return Ok(BTreeSet::new());
        };
        let shard = paros_journal::shard::nodes(JournalId(self.journal.0));
        let store = format!("{}/", node_dir(self.journal, task));
        let copies = self.ctx.record_copies(ip)?.into_iter();
        Ok(copies
            .filter(|copy| copy.shard == shard)
            .filter(|copy| {
                let mut paths = copy.locations.iter().map(|(path, _)| path);
                paths.all(|path| path.starts_with(&store))
            })
            .filter_map(|copy| match NodeRecord::of(copy.id) {
                NodeRecord::Learned(slot) => Some(slot.0),
                NodeRecord::Vote(_) | NodeRecord::Sealed | NodeRecord::Interim => None,
            })
            .collect())
    }
}

/// Has every shard room for the loss of its copies on all the machines
/// `aimed`? The fault engine refuses the wipes that a shard has no room for.
fn has_room(ctx: &FaultContext, aimed: &[&str]) -> bool {
    let shards = ctx.shards();
    shards.names().iter().all(|name| {
        let Some(state) = shards.get(name) else {
            return true;
        };
        let holds = |ip: &&&str| {
            let on = |replica: &Replica| replica.address().split(':').next() == Some(**ip);
            state.sets.iter().flatten().any(on)
        };
        let copies = aimed.iter().filter(holds).count();
        copies == 0 || shards.slack(name).is_some_and(|room| room >= copies)
    })
}
