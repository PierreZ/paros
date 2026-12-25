//! Every first machine of a cell loses its disk, one after the other, and then
//! the whole cell restarts. After that, machines go on losing their disks.
//!
//! Random wipes seldom do that in one run. After it, no machine that the plan
//! of the cell names is left. A machine that starts again knows the journals of
//! the cell only from what it kept on its disk when the replacements took the
//! seats, and it has nobody to ask before some other machine runs.
//!
//! moonpool's fault engine judges each wipe, and makes a plain crash of one that
//! a journal cannot heal from now. So each wipe waits until every journal can
//! lose one more copy: the wipes come as fast as the cell heals. While one
//! heals, a machine crashes now and then.

use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, RandomProvider, RebootKind, SimulationResult};

use crate::record::{KEY, Record};
use crate::{GROUP, socket};

/// The most time that the program uses the cell while this runs.
pub const USE_FOR: Duration = Duration::from_secs(240);

/// The faults go on after the restart of the whole cell until a machine that
/// replaced another one lost its disk too, and for this long at most.
pub const MORE_FOR: Duration = Duration::from_secs(90);

/// The time between two looks at the cell, in milliseconds.
const WAIT_MS: std::ops::Range<u64> = 1_000..5_000;

/// While a journal heals, one look of this many crashes a machine. A crash at
/// each look would often stop the move that heals the journal.
const HEALS_IN_PEACE: u32 = 4;

/// The faults of a run ([module docs](self)).
pub struct Replacements;

#[async_trait]
impl FaultInjector for Replacements {
    fn name(&self) -> &'static str {
        "replacements"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        loop {
            let wait = ctx.random().random_range(WAIT_MS);
            ctx.sleep(Duration::from_millis(wait)).await?;
            if ctx.chaos_shutdown().is_cancelled() {
                return Ok(());
            }
            let Some((record, first)) = first_machines(ctx) else {
                continue;
            };
            let every = ctx.ips_in_group(GROUP);
            let restarted = record.was_replaced();
            if first.is_empty() && !restarted {
                // The machines come back in any order. The engine can keep some
                // of them up: then the next round tries again.
                for ip in every {
                    ctx.reboot(&ip, RebootKind::Crash)?;
                }
                continue;
            }
            let some = if restarted { every } else { first };
            let any = &some[ctx.random().random_range(0..some.len())];
            if can_lose_one(ctx) {
                // By chance alone, few of these machines run the controller.
                let serving = record.reigns().serving_ip();
                let serving = serving.filter(|ip| some.contains(ip));
                let serving = serving.filter(|_| ctx.random().random_bool(0.5));
                ctx.reboot(serving.as_ref().unwrap_or(any), RebootKind::CrashAndWipe)?;
            } else if ctx.random().random_range(0..HEALS_IN_PEACE) == 0 {
                let ran = !ctx.is_dead(any);
                ctx.reboot(any, RebootKind::Crash)?;
                if ran && ctx.is_dead(any) {
                    record.count("machine crashed while a journal healed");
                }
            }
        }
    }
}

/// Can each journal lose one more copy, whichever machine loses its disk?
fn can_lose_one(ctx: &FaultContext) -> bool {
    let shards = ctx.shards();
    let mut names = shards.names().into_iter();
    names.all(|name| shards.slack(&name).is_none_or(|copies| copies > 0))
}

/// The record, and the address of each first machine that is still in service. `None` while no
/// cell is formed, and while a new machine has no seat yet: a controller serves
/// only after some time with no fault.
fn first_machines(ctx: &FaultContext) -> Option<(Record, Vec<String>)> {
    let record = ctx.state().get::<Record>(KEY)?;
    let (cell, plan) = (record.reigns().cell()?, record.plan()?);
    if !record.all_registered(&cell) || !cell.missing().is_empty() {
        return None;
    }
    let first = |ip: &String| {
        let at = |(_, one): &(&_, &std::net::SocketAddr)| **one == socket(ip);
        let id = plan.machines().iter().find(at).map(|(id, _)| id);
        id.is_some_and(|id| cell.machines()[id].in_service)
    };
    let first = ctx.ips_in_group(GROUP).into_iter().filter(first).collect();
    Some((record, first))
}
