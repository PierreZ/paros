//! The aimed rot: a nemesis of the rot levels that rots the newest vote of
//! one node and then stops the leader.
//!
//! Random rot lands anywhere on a disk. A faulty record that a new leader
//! cannot decide is rarer: the faulty vote must be the only copy that the
//! promise quorum holds, at a ballot above every vote of the others, and the
//! member that holds the other copy must be down (CTRL, Case 3). Only then
//! does the leader keep its repair probe open, and the controller holds on a
//! leader that is not settled (rule 8 of `paros-controller`).
//!
//! The newest vote of a node is the one that a lagging member does not have
//! yet. So a strike picks a node that holds the vote at the highest
//! position while some node is behind, reads the newest hint record of its
//! store, flips one byte of the payload (the entry header and the identity
//! stay intact: the store reads the entry as faulty, never as a lost
//! store), and crashes that process for a short time, so that its node
//! loads the faulty record. Once it is back, the strike crashes for longer
//! the process of the leader that the nodes reported last (or of another
//! node that holds the vote): the election that follows needs the rotted
//! node, and its promise quorum lacks the other copy.
//!
//! Every fault goes through the gates of moonpool: the shard gate refuses a
//! damage where the copy may not be lost, and the kill policy and the shard
//! gate refuse a crash that would stop the journal for good. A refused step
//! is skipped. So a strike stays inside what the journal can heal.

use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, RandomProvider, SimulationResult};

use super::disks::node_dir;
use super::{NODE, SPARE};
use crate::event::{Event, Registry};
use crate::topology::{TaskId, Topology};

/// The size of a block of moonpool-journal: block 0 of a file is its header.
const BLOCK: u64 = 4096;
/// The size of a hint record and of an entry header of moonpool-journal.
const RECORD: u64 = 64;
/// Where a hint record keeps its kind, its length, its batch and the offset
/// of its entry in units of 8 bytes (the format of moonpool-journal).
const KIND_AT: usize = 0;
const LEN_AT: usize = 8;
const BATCH_AT: usize = 12;
const POSITION_AT: usize = 20;
const OFFSET_AT: usize = 52;
/// The kind of an entry at a position (a vote of a node store).
const PUT: u8 = 1;
/// The most pairs of files a node store has: the search for the newest
/// stops after this many missing numbers in a row.
const GAP: u64 = 8;

/// The nemesis ([module docs](self)).
pub struct AimedRot;

#[async_trait]
impl FaultInjector for AimedRot {
    fn name(&self) -> &'static str {
        "aimed rot"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // Swarm: half of the seeds have no aimed rot.
        if !ctx.random().random_bool(0.5) {
            return Ok(());
        }
        let strikes = ctx.random().random_range(1..4usize);
        for _ in 0..strikes {
            let wait = ctx.random().random_range(2_000..20_000u64);
            ctx.sleep(Duration::from_millis(wait)).await?;
            if ctx.chaos_shutdown().is_cancelled() {
                return Ok(());
            }
            strike(ctx).await?;
        }
        Ok(())
    }
}

/// One strike ([module docs](self)).
async fn strike(ctx: &FaultContext) -> SimulationResult<()> {
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return Ok(());
    };
    let nodes: Vec<_> = topology
        .tasks
        .iter()
        .filter(|task| task.role == NODE || task.role == SPARE)
        .filter_map(|task| {
            let ip = &topology.processes[task.process];
            if ctx.is_dead(ip) {
                return None;
            }
            newest_payload(ctx, ip, &node_dir(task.id)).map(|vote| (task, vote))
        })
        .collect();
    let Some(ahead) = nodes.iter().map(|(_, vote)| vote.position).max() else {
        return Ok(());
    };
    // A vote that no live node lacks is decided by any promise quorum: the
    // strike needs a node behind.
    if nodes.iter().all(|(_, vote)| vote.position == ahead) {
        return Ok(());
    }
    let mut leading: Vec<_> = nodes
        .iter()
        .filter(|(_, vote)| vote.position == ahead)
        .collect();
    // The leader that the nodes reported last: the strike rots another
    // node that holds the vote, and stops the leader, so the election
    // that follows needs the rotted node.
    let leader = last_leader(ctx);
    let followers: Vec<usize> = (0..leading.len())
        .filter(|at| Some(leading[*at].0.id) != leader)
        .collect();
    let at = if followers.is_empty() {
        ctx.random().random_range(0..leading.len())
    } else {
        followers[ctx.random().random_range(0..followers.len())]
    };
    let &(rotted, ref vote) = leading.swap_remove(at);
    let ip = &topology.processes[rotted.process];
    // Gated: the shard gate refuses the damage where this copy may not be
    // lost, and leaves the bytes as they are; the crashes are then plain
    // restarts.
    if ctx
        .corrupt_bytes(ip, &vote.path, vote.bytes.clone())
        .is_err()
    {
        return Ok(());
    }
    let short = ctx.random().random_range(50..1_000u64);
    ctx.crash_for(ip, Duration::from_millis(short))?;
    // The node to stop holds the other copy of the vote when one does, so
    // that the promise quorum of the nodes left cannot decide the position.
    // When the rotted vote is the only copy, any other node is stopped:
    // the nodes left then lack the position.
    leading.retain(|(task, _)| task.process != rotted.process);
    let others: Vec<_> = if leading.is_empty() {
        nodes
            .iter()
            .filter(|(task, _)| task.process != rotted.process)
            .collect()
    } else {
        leading
    };
    let stopped = others
        .iter()
        .find(|(task, _)| Some(task.id) == leader)
        .or_else(|| others.get(ctx.random().random_range(0..others.len().max(1))));
    let Some(&&(stopped, _)) = stopped else {
        return Ok(());
    };
    let stopped = topology.processes[stopped.process].clone();
    // The second crash waits until the rotted node is back: the shard gate
    // never lets both be down at once. The rotted node loads its faulty
    // record at its boot, and the next election needs it.
    let gap = ctx.random().random_range(1..200u64);
    ctx.sleep(Duration::from_millis(short + gap)).await?;
    let long = ctx.random().random_range(2_000..15_000u64);
    ctx.crash_for(&stopped, Duration::from_millis(long))?;
    Ok(())
}

/// The task of the node that reported last that it leads.
fn last_leader(ctx: &FaultContext) -> Option<TaskId> {
    Registry::of(ctx.state())
        .since(0)
        .iter()
        .rev()
        .find_map(|stamped| match &stamped.event {
            Event::NodeReport { acceptor, report } if report.leading.is_some() => {
                u16::try_from(acceptor.0).ok().map(TaskId)
            }
            _ => None,
        })
}

/// The data file and the byte of the payload of the newest vote of the store
/// in `dir` on `ip`, if it has a vote with a payload. The newest pair of
/// files can hold no vote yet (it just rolled over), so the search walks the
/// pairs from the newest down.
fn newest_payload(ctx: &FaultContext, ip: &str, dir: &str) -> Option<Vote> {
    pairs(ctx, ip, dir)
        .into_iter()
        .rev()
        .find_map(|number| payload_in(ctx, ip, dir, number))
}

/// The byte of the payload of the newest vote of pair `number`.
fn payload_in(ctx: &FaultContext, ip: &str, dir: &str, number: u64) -> Option<Vote> {
    let hint = ctx
        .durable_bytes(ip, &format!("{dir}/{number:020}.hint"))
        .ok()?;
    let mut newest: Option<(u64, u64, u64, u64)> = None;
    for record in hint
        .get(usize::try_from(BLOCK).ok()?..)?
        .chunks_exact(usize::try_from(RECORD).ok()?)
    {
        let len = u64::from(u32::from_le_bytes(
            record[LEN_AT..LEN_AT + 4].try_into().ok()?,
        ));
        let batch = u64::from_le_bytes(record[BATCH_AT..BATCH_AT + 8].try_into().ok()?);
        let offset = u64::from(u32::from_le_bytes(
            record[OFFSET_AT..OFFSET_AT + 4].try_into().ok()?,
        )) * 8;
        let position = u64::from_le_bytes(record[POSITION_AT..POSITION_AT + 8].try_into().ok()?);
        if record[KIND_AT] == PUT && len > 0 && newest.is_none_or(|(at, ..)| batch > at) {
            newest = Some((batch, position, offset, len));
        }
    }
    let (_, position, offset, len) = newest?;
    let data = format!("{dir}/{number:020}.data");
    let size = u64::try_from(ctx.durable_bytes(ip, &data).ok()?.len()).ok()?;
    // One byte inside the payload, which follows the entry header.
    let byte = offset + RECORD + ctx.random().random_range(0..len);
    (byte < size).then(|| Vote {
        position,
        path: data,
        bytes: byte..byte + 1,
    })
}

/// The newest vote of a node store, and one byte of its payload.
struct Vote {
    /// The position (slot) of the vote.
    position: u64,
    /// The data file that holds it.
    path: String,
    /// One byte of its payload.
    bytes: std::ops::Range<u64>,
}

/// The numbers of the pairs of files of the store in `dir` on `ip`, in
/// order. A merge deletes the oldest pairs, so the search goes on past the
/// first missing numbers until [`GAP`] are missing in a row after a pair.
fn pairs(ctx: &FaultContext, ip: &str, dir: &str) -> Vec<u64> {
    let mut found = Vec::new();
    let mut missing = 0;
    let mut number = 1;
    while missing < GAP || found.is_empty() && number < 4 * GAP {
        if ctx
            .durable_bytes(ip, &format!("{dir}/{number:020}.hint"))
            .is_ok()
        {
            found.push(number);
            missing = 0;
        } else {
            missing += 1;
        }
        number += 1;
    }
    found
}
