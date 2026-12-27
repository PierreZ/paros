//! The record rot: a nemesis of the rot levels that rots every location of
//! one record of one node, then crashes that node for a short time, or lets it
//! run on.
//!
//! A node store declares each entry as a record of the shard of the nodes
//! (`record!`), so random rot mostly hits one location of a record: the
//! store reads the entry back as a faulty record (CTRL), and the leader
//! heals it from its peers. Rot on every location of one record is rarer:
//! the store has nothing on its disk that gives the entry back, refuses on
//! the damage, and the node loses its state. The controller then replaces
//! it with a spare. A node that crashed finds the damage when it loads its
//! store. A node that runs on finds it at the read, the commit, the merge or
//! the scrub that needs the record first.
//!
//! The strike knows no disk format: it reads the locations of the records
//! that the store declared on the machine (`FaultContext::record_copies`),
//! and damages each one. Every damage goes through the fault engine of
//! moonpool, which refuses a damage where the copy may not be lost: a
//! refused damage is not placed, and the crash, if any, is then a plain restart. So
//! a strike stays inside what the journal can heal.

use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, RandomProvider, SimulationResult};

use paros_consensus::journal::JournalId;

use super::disks::{Disks, node_dir};
use super::{NODE, SPARE};
use crate::event::JournalRef;
use crate::topology::Topology;

/// The nemesis ([module docs](self)).
pub struct RecordRot {
    /// The journal whose records it aims at.
    pub journal: JournalRef,
}

#[async_trait]
impl FaultInjector for RecordRot {
    fn name(&self) -> &'static str {
        "record rot"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // Swarm: half of the seeds have no record rot.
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
            strike(ctx, self.journal)?;
        }
        Ok(())
    }
}

/// One strike ([module docs](self)).
fn strike(ctx: &FaultContext, journal: JournalRef) -> SimulationResult<()> {
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return Ok(());
    };
    let shard = paros_journal::shard::nodes(JournalId(journal.0));
    // Each live node with a record on its disk, and its records.
    let mut targets = Vec::new();
    // A spare that a move made a member holds records too.
    for task in topology
        .tasks
        .iter()
        .filter(|task| task.role == NODE || task.role == SPARE)
    {
        let ip = &topology.processes[task.process];
        if ctx.is_dead(ip) {
            continue;
        }
        let dir = format!("{}/", node_dir(journal, task.id));
        let records: Vec<_> = ctx
            .record_copies(ip)?
            .into_iter()
            .filter(|copy| copy.shard == shard)
            .filter(|copy| {
                !copy.locations.is_empty()
                    && copy
                        .locations
                        .iter()
                        .all(|(path, _)| path.starts_with(&dir))
            })
            .collect();
        if !records.is_empty() {
            targets.push((task.id, ip.clone(), records));
        }
    }
    if targets.is_empty() {
        return Ok(());
    }
    let (task, ip, records) = &targets[ctx.random().random_range(0..targets.len())];
    let record = &records[ctx.random().random_range(0..records.len())];
    let mut ruined = true;
    for (path, bytes) in &record.locations {
        // Gated: where this copy may not be lost, the fault engine
        // refuses the damage and leaves the bytes as they are. An error
        // says that the file is gone (a merge removed it) or that the
        // bytes are past its durable end: the record moved, and the
        // strike ends.
        let before = ctx.durable_bytes(ip, path).ok();
        if ctx.corrupt_bytes(ip, path, bytes.clone()).is_err() {
            ruined = false;
            break;
        }
        let after = ctx.durable_bytes(ip, path).ok();
        ruined &= before.is_some() && before != after;
    }
    // Every location of the record changed: the node refuses once it reads
    // the record, if it does not write it again or drop it before. The disk
    // counts as gone from now on, so that no move books the node in between
    // ([`Disks::ruin`]).
    if ruined {
        Disks::of(ctx.state(), journal).ruin(*task);
    }
    // Half of the nodes run on, and find the damage under their work.
    if ctx.random().random_bool(0.5) {
        return Ok(());
    }
    // The others load their store again, and read the damage.
    let short = ctx.random().random_range(50..1_000u64);
    ctx.crash_for(ip, Duration::from_millis(short))?;
    Ok(())
}
