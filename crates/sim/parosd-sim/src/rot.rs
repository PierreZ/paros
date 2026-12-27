//! The store rot: at the levels with rot, it damages every location of one
//! record of a node, then crashes the machine for a short time, or lets it run
//! on.
//!
//! Random rot mostly hits one location of a record, and the node heals the
//! record from its peers. With every location gone, the store refuses at its
//! next load, or before, when it needs the record: the machine deletes it and answers that the node is lost. This
//! path is rare without a strike.
//!
//! moonpool's fault engine judges each damage, and places none where the
//! copy may not be lost. The crash, if any, is then a plain restart. So a strike stays
//! inside what the journal can heal.

use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, RandomProvider, SimulationResult};

use crate::GROUP;
use crate::machine::DIR;
use crate::neighbour::NEIGHBOUR;

/// The time between two strikes, in milliseconds.
const WAIT_MS: std::ops::Range<u64> = 2_000..15_000;

/// The strikes of a run ([module docs](self)).
pub struct StoreRot;

#[async_trait]
impl FaultInjector for StoreRot {
    fn name(&self) -> &'static str {
        "store rot"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // Swarm: a quarter of the seeds have none. The engine refuses most strikes.
        if !ctx.random().random_bool(0.75) {
            return Ok(());
        }
        loop {
            let wait = ctx.random().random_range(WAIT_MS);
            ctx.sleep(Duration::from_millis(wait)).await?;
            if ctx.chaos_shutdown().is_cancelled() {
                return Ok(());
            }
            strike(ctx)?;
        }
    }
}

/// Damages one record of one store of a live machine.
fn strike(ctx: &FaultContext) -> SimulationResult<()> {
    let stores = format!("{DIR}/tasks/");
    let mut records = Vec::new();
    let near = ctx.ips_in_group(NEIGHBOUR);
    for ip in ctx.ips_in_group(GROUP).into_iter().chain(near) {
        if ctx.is_dead(&ip) {
            continue;
        }
        let of_nodes = ctx.record_copies(&ip)?.into_iter().filter(|copy| {
            let mut files = copy.locations.iter().map(|(path, _)| path);
            !copy.locations.is_empty() && files.all(|path| path.starts_with(&stores))
        });
        records.extend(of_nodes.map(|copy| (ip.clone(), copy)));
    }
    if records.is_empty() {
        return Ok(());
    }
    let (ip, record) = &records[ctx.random().random_range(0..records.len())];
    for (path, bytes) in &record.locations {
        // On an error the record moved since: the strike ends.
        if ctx.corrupt_bytes(ip, path, bytes.clone()).is_err() {
            break;
        }
    }
    // Half of the machines run on, and find the damage under their work.
    if ctx.random().random_bool(0.5) {
        return Ok(());
    }
    let down = ctx.random().random_range(50..1_000u64);
    ctx.crash_for(ip, Duration::from_millis(down))
}
