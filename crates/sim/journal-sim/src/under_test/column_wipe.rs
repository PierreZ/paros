//! The column wipe: a nemesis of the campaigns that run every seed on an
//! acceptor grid ([`on_a_grid`](super::ParosJournal::on_a_grid)). It asks
//! for a wipe of every node of one column of the grid at one instant.
//!
//! A column is a Phase 2 quorum (Compartmentalized Paxos §3.2), so it can
//! hold the only votes of a slot, and each row, a Phase 1 quorum, needs a
//! node of it. Once a whole column lost its stores, no election and no move
//! can end.
//!
//! The fault engine of moonpool judges each wipe on what the journal
//! declares. With the rule of the journal it refuses the last wipes of the
//! column, and the journal heals the others. With the planted break
//! [`Edge::OneMore`](super::planted::Edge::OneMore) it can allow them all on
//! a grid of two rows; a column of three rows keeps one node. Wipes
//! at random moments seldom meet in one column before the journal heals, so
//! without this strike few seeds show the break.

use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, RandomProvider, RebootKind, SimulationResult};
use paros_consensus::membership::QuorumSystem;

use super::aimed_rot::last_leading;
use super::{QUORUM, journal_key, machine_task};
use crate::event::JournalRef;
use crate::topology::Topology;

/// The nemesis ([module docs](self)).
pub struct ColumnWipe {
    /// The journal whose nodes it wipes.
    pub journal: JournalRef,
}

#[async_trait]
impl FaultInjector for ColumnWipe {
    fn name(&self) -> &'static str {
        "column wipe"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // The waits are short, so that strikes land while the node pool still
        // holds spares: it refuses a wipe that no spare can heal.
        let mut strikes = ctx.random().random_range(4..9usize);
        while strikes > 0 {
            let wait = ctx.random().random_range(500..5_000u64);
            ctx.sleep(Duration::from_millis(wait)).await?;
            if ctx.chaos_shutdown().is_cancelled() {
                return Ok(());
            }
            strikes -= usize::from(strike(ctx, self.journal)?);
        }
        Ok(())
    }
}

/// One strike ([module docs](self)), on the configuration that a leader
/// reported last: whether it struck. A process that is down takes no wipe,
/// so a strike on its column waits for a later moment.
fn strike(ctx: &FaultContext, journal: JournalRef) -> SimulationResult<bool> {
    let quorum = ctx.state().get(&journal_key(QUORUM, journal));
    let (Some(topology), Some(QuorumSystem::Grid { cols, .. }), Some((_, mut members))) = (
        Topology::drawn(ctx.state()),
        quorum,
        last_leading(ctx, journal),
    ) else {
        return Ok(false);
    };
    // The grid lays the sorted members out row by row.
    members.sort_unstable();
    let column = ctx.random().random_range(0..cols);
    let processes: Vec<&String> = members
        .iter()
        .skip(column)
        .step_by(cols)
        .filter_map(|id| machine_task(&topology, *id))
        .map(|task| &topology.processes[task.process])
        .collect();
    if processes.iter().any(|ip| ctx.is_dead(ip)) {
        return Ok(false);
    }
    for ip in processes {
        ctx.reboot(ip, RebootKind::CrashAndWipe)?;
    }
    Ok(true)
}
