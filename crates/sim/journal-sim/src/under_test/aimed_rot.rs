//! The aimed rot: a nemesis of the rot levels that rots the entry of one
//! chosen record of a node, and then crashes nodes in an order that makes
//! the faulty record matter.
//!
//! Random rot lands on any record, and a running node reads it only at its
//! next boot, by which time a learn or a repair often wrote it again. Four
//! cases need a strike that picks its record and its crashes:
//!
//! - **a lagging vote** that a new leader cannot decide (CTRL, Case 3): a
//!   follower is down while the leader and the other follower vote a slot.
//!   The strike rots the vote of that slot (and its learned record, so that
//!   the floor does not pass the slot) on the other follower, stops the
//!   leader, then crashes the follower for a short time. Once the lagging
//!   follower is back, the election of the two followers meets a faulty
//!   vote above every clean one, and the repair probe of the new leader
//!   waits for the stopped leader: the controller holds on a leader that
//!   is not settled while a member is silent (rule 8 of
//!   `paros-controller`). The lagging follower never received the slot and
//!   the leader keeps its copy, so the fault engine sees a majority of
//!   copies;
//! - **a learned record** of a node that leads next: the fresh leader heals
//!   the chosen slot from its promise quorum before a learn reaches it. The
//!   strike rots a newest learned record of the leader, which no node sends
//!   a learn, crashes it for a short time, then stops another node;
//! - **a helix**: each member holds a faulty slot at the same time, and
//!   each slot keeps a majority of clean copies. The strike rots a learned
//!   record of another slot on each live node, then crashes each one in
//!   turn for a short time, the leader last, so that the first ones are
//!   still faulty when the last one boots;
//! - **a sealed state**: a node loses what the slots below its floor folded
//!   to, and learns it again from the trim point of a peer. The strike rots
//!   the entry of one node that has a floor, then crashes it for a short
//!   time.
//!
//! Each damage hits only the entry of a record (its last location): the
//! hint record stays intact, so the store reads the entry as faulty, never
//! as a lost store. Each crash after a damage is short, so that the node
//! loads the faulty record at its boot. The strike knows no disk format: it
//! reads the records that the store declared on the machine
//! (`FaultContext::record_copies`), and what each one holds from its
//! identifier (`NodeRecord`). Every fault goes through the fault engine of
//! moonpool: it refuses a damage where the copy may not be lost, and a
//! crash that would stop the journal for good. A refused step ends the
//! strike, and so does the end of the chaos: a strike makes no fault after
//! the faults stop. So a strike stays inside what the journal can heal. A strike
//! waits, a short time at most, for a moment when its case can land: a
//! leader that writes through both followers, or one that holds a learned
//! record.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, RandomProvider, SimulationResult};
use paros_consensus::journal::JournalId;
use paros_journal_moonpool::storage::NodeRecord;

use super::disks::node_dir;
use super::{NODE, SPARE};
use crate::event::{Ballot, Event, JournalRef, Registry};
use crate::topology::{Task, TaskId, Topology};

/// How many of the newest records of a kind a strike picks from.
const NEWEST: usize = 2;

/// How many times a strike looks for a moment when its case can land, and
/// the time between two looks, in milliseconds.
const TRIES: usize = 40;
const TRY_MS: u64 = 250;

/// How many of the last events a recent vote is among.
const RECENT: usize = 40;

/// The entry of one record: its slot, its file and its bytes there.
pub(super) type Entry<'a> = (u64, &'a String, &'a Range<u64>);

/// The nemesis ([module docs](self)).
pub struct AimedRot {
    /// The journal whose records it aims at.
    pub journal: JournalRef,
}

#[async_trait]
impl FaultInjector for AimedRot {
    fn name(&self) -> &'static str {
        "aimed rot"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let journal = self.journal;
        // Swarm: half of the seeds have no aimed rot.
        if !ctx.random().random_bool(0.5) {
            return Ok(());
        }
        let strikes = ctx.random().random_range(3..7usize);
        for _ in 0..strikes {
            let wait = ctx.random().random_range(2_000..10_000u64);
            ctx.sleep(Duration::from_millis(wait)).await?;
            if ctx.chaos_shutdown().is_cancelled() {
                return Ok(());
            }
            let Some(topology) = Topology::drawn(ctx.state()) else {
                return Ok(());
            };
            match ctx.random().random_range(0..5u8) {
                0 | 1 => {
                    for _ in 0..TRIES {
                        if lagging_vote(ctx, journal, &topology).await?
                            || ctx.chaos_shutdown().is_cancelled()
                        {
                            break;
                        }
                        ctx.sleep(Duration::from_millis(TRY_MS)).await?;
                    }
                }
                2 => {
                    for _ in 0..TRIES {
                        let nodes = live_nodes(ctx, journal, &topology)?;
                        if learned(ctx, journal, &topology, &nodes).await?
                            || ctx.chaos_shutdown().is_cancelled()
                        {
                            break;
                        }
                        ctx.sleep(Duration::from_millis(TRY_MS)).await?;
                    }
                }
                3 => {
                    for _ in 0..TRIES {
                        let nodes = live_nodes(ctx, journal, &topology)?;
                        if sealed(ctx, &topology, &nodes)? || ctx.chaos_shutdown().is_cancelled() {
                            break;
                        }
                        ctx.sleep(Duration::from_millis(TRY_MS)).await?;
                    }
                }
                _ => {
                    helix(
                        ctx,
                        journal,
                        &topology,
                        &live_nodes(ctx, journal, &topology)?,
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }
}

/// A live node, and the entry of each record of the shard of the nodes on
/// its disk.
pub(super) struct Node<'a> {
    pub task: &'a Task,
    pub records: Vec<(NodeRecord, String, Range<u64>)>,
}

impl Node<'_> {
    /// The entries of the votes on its disk, highest slot first.
    fn votes(&self) -> Vec<Entry<'_>> {
        self.of_kind(|record| match record {
            NodeRecord::Vote(slot) => Some(slot.0),
            NodeRecord::Learned(_) | NodeRecord::Sealed | NodeRecord::Interim => None,
        })
    }

    /// The entries of the learned records on its disk, highest slot first.
    pub fn learned(&self) -> Vec<Entry<'_>> {
        self.of_kind(|record| match record {
            NodeRecord::Learned(slot) => Some(slot.0),
            NodeRecord::Vote(_) | NodeRecord::Sealed | NodeRecord::Interim => None,
        })
    }

    /// The entry of the sealed state on its disk, if the node has one.
    pub fn sealed(&self) -> Option<Entry<'_>> {
        self.of_kind(|record| (record == NodeRecord::Sealed).then_some(0))
            .pop()
    }

    fn of_kind(&self, slot: impl Fn(NodeRecord) -> Option<u64>) -> Vec<Entry<'_>> {
        let mut found: Vec<Entry<'_>> = self
            .records
            .iter()
            .filter_map(|(record, path, bytes)| slot(*record).map(|slot| (slot, path, bytes)))
            .collect();
        found.sort_by_key(|entry| std::cmp::Reverse(entry.0));
        found
    }
}

/// Each live node and spare node with a record on its disk.
pub(super) fn live_nodes<'a>(
    ctx: &FaultContext,
    journal: JournalRef,
    topology: &'a Topology,
) -> SimulationResult<Vec<Node<'a>>> {
    let shard = paros_journal::shard::nodes(JournalId(journal.0));
    let mut nodes = Vec::new();
    for task in topology
        .tasks
        .iter()
        .filter(|task| task.role == NODE || task.role == SPARE)
    {
        let ip = &topology.processes[task.process];
        if ctx.is_dead(ip) {
            continue;
        }
        let prefix = format!("{}/", node_dir(journal, task.id));
        let records: Vec<_> = ctx
            .record_copies(ip)?
            .into_iter()
            .filter(|copy| copy.shard == shard && copy.locations.len() > 1)
            .filter(|copy| {
                copy.locations
                    .iter()
                    .all(|(path, _)| path.starts_with(&prefix))
            })
            .filter_map(|copy| {
                let (path, bytes) = copy.locations.last()?.clone();
                (!bytes.is_empty()).then(|| (NodeRecord::of(copy.id), path, bytes))
            })
            .collect();
        if !records.is_empty() {
            nodes.push(Node { task, records });
        }
    }
    Ok(nodes)
}

/// The case of a lagging vote ([module docs](self)): whether the moment
/// let the strike start.
async fn lagging_vote(
    ctx: &FaultContext,
    journal: JournalRef,
    topology: &Topology,
) -> SimulationResult<bool> {
    let Some((leader, members)) = last_leading(ctx, journal) else {
        return Ok(false);
    };
    let followers: Vec<TaskId> = members.into_iter().filter(|id| *id != leader).collect();
    if followers.len() != 2 {
        return Ok(false);
    }
    let pick = ctx.random().random_range(0..2usize);
    let (lagging, voter) = (followers[pick], followers[1 - pick]);
    let process = |id: TaskId| topology.tasks.iter().find(|task| task.id == id);
    let (Some(lagging), Some(voter), Some(leading)) =
        (process(lagging), process(voter), process(leader))
    else {
        return Ok(false);
    };
    if lagging.process == voter.process
        || lagging.process == leading.process
        || voter.process == leading.process
    {
        return Ok(false);
    }
    // The journal must write through the leader and the voter now; the
    // lagging node then misses the slots that they vote while it is down.
    let started = Registry::of(ctx.state(), journal).read(0, <[_]>::len);
    if ctx.is_dead(&topology.processes[voter.process])
        || newest_shared_vote(
            ctx,
            journal,
            started.saturating_sub(RECENT),
            voter.id,
            leader,
        )
        .is_none()
    {
        return Ok(false);
    }
    let down = ctx.random().random_range(4_000..10_000u64);
    if !crash_gated(ctx, topology, lagging, down)? {
        return Ok(true);
    }
    // Waits for a slot that the voter votes at the ballot of the leader's
    // own vote, until the lagging node is close to coming back.
    let mut waited = 0;
    let slot = loop {
        ctx.sleep(Duration::from_millis(100)).await?;
        waited += 100;
        if let Some(slot) = newest_shared_vote(ctx, journal, started, voter.id, leader) {
            break slot;
        }
        if waited + 1_500 > down {
            return Ok(true);
        }
    };
    let nodes = live_nodes(ctx, journal, topology)?;
    let Some(node) = nodes.iter().find(|node| node.task.id == voter.id) else {
        return Ok(true);
    };
    let Some(vote) = node.votes().into_iter().find(|vote| vote.0 == slot) else {
        return Ok(true);
    };
    if !rot(ctx, topology, voter, &[vote]) {
        return Ok(true);
    }
    // The learned record of the slot too, if the voter holds one: a
    // replica that holds the slot raises the floor above it, and the
    // floor ends the repair probe before it waits.
    let learned: Vec<Entry<'_>> = node
        .learned()
        .into_iter()
        .filter(|entry| entry.0 == slot)
        .collect();
    if !learned.is_empty() && !rot(ctx, topology, voter, &learned) {
        return Ok(true);
    }
    // The leader goes down before the lagging node is back, then the voter
    // restarts and loads the faulty vote: the election of the voter and the
    // lagging node meets a faulty vote above every clean one (CTRL case 3),
    // and its repair probe waits for the leader.
    let long = ctx.random().random_range(2_000..15_000u64);
    if !crash_gated(ctx, topology, leading, long)? {
        return Ok(true);
    }
    let gap = ctx.random().random_range(1..20u64);
    ctx.sleep(Duration::from_millis(gap)).await?;
    let short = ctx.random().random_range(50..300u64);
    crash_gated(ctx, topology, voter, short)?;
    Ok(true)
}

/// The newest slot that `voter` voted durably after the first `started`
/// events, at the ballot at which `leader` voted it.
fn newest_shared_vote(
    ctx: &FaultContext,
    journal: JournalRef,
    started: usize,
    voter: TaskId,
    leader: TaskId,
) -> Option<u64> {
    let mut by_slot: BTreeMap<u64, (Option<Ballot>, Option<Ballot>)> = BTreeMap::new();
    Registry::of(ctx.state(), journal).read(started, |events| {
        for stamped in events {
            if let Event::Vote {
                acceptor,
                slot,
                ballot,
                ..
            } = &stamped.event
            {
                let entry = by_slot.entry(*slot).or_default();
                if acceptor.0 == u64::from(voter.0) {
                    entry.0 = Some(*ballot);
                } else if acceptor.0 == u64::from(leader.0) {
                    entry.1 = Some(*ballot);
                }
            }
        }
    });
    by_slot
        .iter()
        .rev()
        .find(|(_, (by_voter, by_leader))| by_voter.is_some() && by_voter == by_leader)
        .map(|(slot, _)| *slot)
}

/// Crashes the process of `task` for `down` milliseconds, if it is up and
/// the chaos runs: whether the crash was scheduled.
fn crash_gated(
    ctx: &FaultContext,
    topology: &Topology,
    task: &Task,
    down: u64,
) -> SimulationResult<bool> {
    let ip = &topology.processes[task.process];
    if ctx.is_dead(ip) || ctx.chaos_shutdown().is_cancelled() {
        return Ok(false);
    }
    ctx.crash_for(ip, Duration::from_millis(down))?;
    Ok(ctx.is_dead(ip))
}

/// The leader that the nodes reported last, and its configuration.
pub(super) fn last_leading(
    ctx: &FaultContext,
    journal: JournalRef,
) -> Option<(TaskId, Vec<TaskId>)> {
    Registry::of(ctx.state(), journal).read(0, |events| {
        events
            .iter()
            .rev()
            .find_map(|stamped| match &stamped.event {
                Event::NodeReport { acceptor, report } if report.leading.is_some() => {
                    let leader = u16::try_from(acceptor.0).ok().map(TaskId)?;
                    let members = report
                        .members
                        .iter()
                        .filter_map(|id| u16::try_from(id.0).ok().map(TaskId))
                        .collect();
                    Some((leader, members))
                }
                _ => None,
            })
    })
}

/// The case of a learned record ([module docs](self)): whether the moment
/// let the strike start.
async fn learned(
    ctx: &FaultContext,
    journal: JournalRef,
    topology: &Topology,
    nodes: &[Node<'_>],
) -> SimulationResult<bool> {
    // The leader that the nodes reported last, when it runs: no node sends
    // it a learn, and it leads again unless another node wins first.
    let leader = last_leader(ctx, journal);
    let Some(rotted) = nodes
        .iter()
        .find(|node| Some(node.task.id) == leader && !node.learned().is_empty())
    else {
        return Ok(false);
    };
    let learned = rotted.learned();
    if !rot(
        ctx,
        topology,
        rotted.task,
        &learned[..learned.len().min(NEWEST)],
    ) {
        return Ok(true);
    }
    let Some(short) = crash_short(ctx, topology, rotted.task, 20..200)? else {
        return Ok(true);
    };
    let others: Vec<&Node<'_>> = nodes
        .iter()
        .filter(|node| node.task.process != rotted.task.process)
        .collect();
    stop_long(ctx, journal, topology, &others, short).await?;
    Ok(true)
}

/// The case of a sealed state ([module docs](self)): whether the moment let
/// the strike start.
fn sealed(ctx: &FaultContext, topology: &Topology, nodes: &[Node<'_>]) -> SimulationResult<bool> {
    let floors: Vec<(&Node<'_>, Entry<'_>)> = nodes
        .iter()
        .filter_map(|node| Some((node, node.sealed()?)))
        .collect();
    if floors.is_empty() {
        return Ok(false);
    }
    let (node, entry) = &floors[ctx.random().random_range(0..floors.len())];
    if rot(ctx, topology, node.task, &[*entry]) {
        crash_short(ctx, topology, node.task, 20..200)?;
    }
    Ok(true)
}

/// The case of a helix ([module docs](self)).
async fn helix(
    ctx: &FaultContext,
    journal: JournalRef,
    topology: &Topology,
    nodes: &[Node<'_>],
) -> SimulationResult<()> {
    let leader = last_leader(ctx, journal);
    // The followers first, the leader last.
    let mut order: Vec<&Node<'_>> = nodes
        .iter()
        .filter(|node| Some(node.task.id) != leader)
        .collect();
    order.extend(nodes.iter().filter(|node| Some(node.task.id) == leader));
    // Each node gets a slot of its own, so each slot is faulty on one node.
    let mut used: BTreeSet<u64> = BTreeSet::new();
    for node in &order {
        let Some(record) = node
            .learned()
            .into_iter()
            .find(|record| !used.contains(&record.0))
        else {
            return Ok(());
        };
        used.insert(record.0);
        if !rot(ctx, topology, node.task, &[record]) {
            return Ok(());
        }
    }
    // Then each process boots once and reads its faulty records.
    let mut crashed: Vec<usize> = Vec::new();
    for node in &order {
        if crashed.contains(&node.task.process) {
            continue;
        }
        crashed.push(node.task.process);
        let Some(short) = crash_short(ctx, topology, node.task, 20..200)? else {
            return Ok(());
        };
        let gap = ctx.random().random_range(1..50u64);
        ctx.sleep(Duration::from_millis(short + gap)).await?;
    }
    Ok(())
}

/// Rots the entry of one of `entries` of `task`, while the chaos runs:
/// whether the damage landed. The fault engine refuses it where this copy may not be lost,
/// and an error says that the record moved (a merge removed its file, or
/// its bytes are past the durable end of the file).
pub(super) fn rot(
    ctx: &FaultContext,
    topology: &Topology,
    task: &Task,
    entries: &[Entry<'_>],
) -> bool {
    if entries.is_empty() || ctx.chaos_shutdown().is_cancelled() {
        return false;
    }
    let (_, path, bytes) = entries[ctx.random().random_range(0..entries.len())];
    let ip = &topology.processes[task.process];
    let before = ctx.durable_bytes(ip, path).ok();
    ctx.corrupt_bytes(ip, path, bytes.clone()).is_ok()
        && before.is_some()
        && ctx.durable_bytes(ip, path).ok() != before
}

/// Crashes the process of `task` for a time drawn in `down`, so that its
/// nodes load their records again: the time in milliseconds, or `None`
/// when the crash did not happen.
pub(super) fn crash_short(
    ctx: &FaultContext,
    topology: &Topology,
    task: &Task,
    down: Range<u64>,
) -> SimulationResult<Option<u64>> {
    let short = ctx.random().random_range(down);
    Ok(crash_gated(ctx, topology, task, short)?.then_some(short))
}

/// Once the node that a crash of `short` milliseconds stopped is back,
/// crashes for longer the process of the leader that the nodes reported
/// last if it is among `others`, else of one of `others`: the election
/// that follows needs the rotted node. The fault engine refuses a crash
/// that puts both down at once, so the second crash comes after the first
/// node is back.
async fn stop_long(
    ctx: &FaultContext,
    journal: JournalRef,
    topology: &Topology,
    others: &[&Node<'_>],
    short: u64,
) -> SimulationResult<()> {
    if others.is_empty() {
        return Ok(());
    }
    let leader = last_leader(ctx, journal);
    let stopped = others
        .iter()
        .find(|node| Some(node.task.id) == leader)
        .unwrap_or(&others[ctx.random().random_range(0..others.len())]);
    let ip = topology.processes[stopped.task.process].clone();
    let gap = ctx.random().random_range(1..20u64);
    ctx.sleep(Duration::from_millis(short + gap)).await?;
    let long = ctx.random().random_range(2_000..15_000u64);
    if !ctx.chaos_shutdown().is_cancelled() {
        ctx.crash_for(&ip, Duration::from_millis(long))?;
    }
    Ok(())
}

/// The task of the node that reported last that it leads.
pub(super) fn last_leader(ctx: &FaultContext, journal: JournalRef) -> Option<TaskId> {
    last_leading(ctx, journal).map(|(leader, _)| leader)
}
