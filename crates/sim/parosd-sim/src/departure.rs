//! The departure: at the levels with long down times, one machine stops while
//! the faults run, and never starts again.
//!
//! No machine takes its address, so the cell gives its seats to nobody: the
//! journals go on with the spares that they have. After the faults stop, the cell
//! must be whole on the machines that are left.
//!
//! moonpool's fault engine judges the stop, and refuses it when a journal cannot
//! lose what the machine carries. Then the machine only restarts, and the next try
//! takes another one.
//!
//! On half of the seeds it also takes a machine that lost its disk, as soon as it
//! runs again and before its new id registers. The journals lost these copies
//! before, so the engine permits it often.

use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, RandomProvider, SimulationResult};

use crate::record::Record;

/// The time before the first try, in milliseconds.
const WAIT_MS: std::ops::Range<u64> = 5_000..30_000;

/// The time before the next try, in milliseconds. Where machines lose their disks,
/// a journal can lose one more only between two repairs, and that time is short.
const AGAIN_MS: std::ops::Range<u64> = 2_000..8_000;

/// How often it looks for a machine that has an empty disk.
const LOOK: Duration = Duration::from_millis(50);

/// The departure of one cell of a run ([module docs](self)).
pub struct Departure {
    /// The group of the machines of the cell.
    pub group: &'static str,
}

#[async_trait]
impl FaultInjector for Departure {
    fn name(&self) -> &'static str {
        "departure"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let group = self.group;
        let record_of = |ctx: &FaultContext| Record::known(ctx.state(), group);
        // Swarm: half of the windows with faults have none.
        if !ctx.random().random_bool(0.5) {
            return Ok(());
        }
        let takes_empty = ctx.random().random_bool(0.5);
        let is_empty = |ip: &String| {
            let waits = record_of(ctx).is_some_and(|record| record.waits_for_its_new_id(ip));
            waits && !ctx.is_dead(ip)
        };
        let mut waits = WAIT_MS;
        // After a refused stop of an empty machine, the next try takes any one.
        let mut looks = takes_empty;
        loop {
            let wait = Duration::from_millis(ctx.random().random_range(waits));
            waits = AGAIN_MS;
            let mut empty = None;
            if looks {
                let mut slept = Duration::ZERO;
                while slept < wait && empty.is_none() && !ctx.chaos_shutdown().is_cancelled() {
                    ctx.sleep(LOOK).await?;
                    slept += LOOK;
                    empty = ctx.ips_in_group(group).into_iter().find(is_empty);
                }
            } else {
                ctx.sleep(wait).await?;
            }
            if ctx.chaos_shutdown().is_cancelled() {
                return Ok(());
            }
            // With faults in waves, each window has its own injector.
            if record_of(ctx).is_some_and(|record| record.lost_one_for_good()) {
                return Ok(());
            }
            // `cell init` needs every machine that it names.
            let Some(record) = record_of(ctx).filter(|one| one.reigns().cell().is_some()) else {
                continue;
            };
            let mut up = ctx.ips_in_group(group);
            up.retain(|ip| !ctx.is_dead(ip));
            if up.is_empty() {
                continue;
            }
            looks = takes_empty && empty.is_none();
            let any = ctx.random().random_range(0..up.len());
            let ip = &empty.unwrap_or_else(|| up.swap_remove(any));
            ctx.crash(ip)?;
            if ctx.is_dead(ip) {
                record.leaves(ip);
                return Ok(());
            }
        }
    }
}
