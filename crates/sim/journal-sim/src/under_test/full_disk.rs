//! The full disk: a nemesis of the torn-write levels that fills the disk of
//! one process that holds data for a while, then gives the room back.
//!
//! A full disk refuses a write that needs new space with `ENOSPC`. When a
//! part of the write fits, that part may land first: the write comes back
//! short, and `ENOSPC` answers the rest. The store goes on while the batch
//! still fits:
//! it writes without growing its file ahead, or uses the space that it
//! keeps in reserve. A batch that does not fit fails, and paros answers
//! with a crash of its own: the task stops, and its process crashes and
//! restarts. While the disk stays full, the process cannot grow its stores,
//! so its copy of the journal is lost for that time, and the journal goes
//! on with the other copies. When the episode ends, the process writes
//! again and catches up.
//!
//! moonpool's fault engine judges each `ENOSPC` like a failed write: the
//! error lands only where the crash it causes keeps every shard of the
//! machine within its rule. Elsewhere the write fits. So a full disk stays
//! inside what the journal can heal. Recovery mode lifts every limit, so
//! the quiet tail runs on disks with room.

use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{DiskCapacity, FaultContext, FaultInjector, RandomProvider, SimulationResult};

use super::{MATCHMAKER, NODE, SPARE, SPARE_MATCHMAKER};
use crate::topology::Topology;

/// How many seeds have a full disk: one in two (swarm).
const ODDS: f64 = 0.5;

/// How many episodes a seed with a full disk has.
const EPISODES: std::ops::Range<usize> = 1..4;

/// The wait before each episode, in milliseconds.
const WAIT_MS: std::ops::Range<u64> = 1_000..15_000;

/// How long the disk stays full, in milliseconds: long enough that the
/// process crashes on it more than once, short enough that the journal
/// goes on with the other copies.
const HOLD_MS: std::ops::Range<u64> = 500..10_000;

/// The room left on the disk when it fills, in sectors of 4 KiB: none, or
/// a few writes.
const ROOM_SECTORS: std::ops::Range<u64> = 0..8;

/// The nemesis ([module docs](self)).
pub struct FullDisk;

#[async_trait]
impl FaultInjector for FullDisk {
    fn name(&self) -> &'static str {
        "full disk"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        if !ctx.random().random_bool(ODDS) {
            return Ok(());
        }
        let episodes = ctx.random().random_range(EPISODES);
        for _ in 0..episodes {
            let wait = ctx.random().random_range(WAIT_MS);
            ctx.sleep(Duration::from_millis(wait)).await?;
            if ctx.chaos_shutdown().is_cancelled() {
                return Ok(());
            }
            let Some(ip) = target(ctx) else {
                continue;
            };
            fill(ctx, &ip)?;
            let hold = ctx.random().random_range(HOLD_MS);
            ctx.sleep(Duration::from_millis(hold)).await?;
            ctx.set_disk_capacity(&ip, None)?;
        }
        Ok(())
    }
}

/// A live process that runs a task that holds data, drawn.
fn target(ctx: &FaultContext) -> Option<String> {
    let topology = Topology::drawn(ctx.state())?;
    let mut processes: Vec<&String> = topology
        .tasks
        .iter()
        .filter(|task| [NODE, SPARE, MATCHMAKER, SPARE_MATCHMAKER].contains(&task.role))
        .map(|task| &topology.processes[task.process])
        .filter(|ip| !ctx.is_dead(ip))
        .collect();
    processes.sort();
    processes.dedup();
    if processes.is_empty() {
        return None;
    }
    Some(processes[ctx.random().random_range(0..processes.len())].clone())
}

/// Gives the disk of `ip` a size: what its files use now, and a few
/// sectors of room or none.
fn fill(ctx: &FaultContext, ip: &str) -> SimulationResult<()> {
    // A disk with no limit reports no space: a limit of every byte reads
    // what the files use.
    ctx.set_disk_capacity(ip, Some(DiskCapacity::new(u64::MAX)))?;
    let used = ctx
        .disk_space(ip)?
        .map_or(0, |space| space.total_bytes - space.free_bytes);
    let room = ctx.random().random_range(ROOM_SECTORS) * 4_096;
    ctx.set_disk_capacity(ip, Some(DiskCapacity::new(used + room)))
}
