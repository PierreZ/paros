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
//!    way to them ([`super::starvation`]);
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
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{
    FaultContext, FaultInjector, RandomProvider, RebootKind, SimulationResult, assert_sometimes,
};

use super::aimed_rot::last_leading;
use super::starvation::{Hunger, Nodes, TRY_MS, has_room, marks_move, outlives, pause};
use crate::event::JournalRef;
use crate::level::Level;
use crate::topology::{TaskId, Topology};
use crate::workload::wipes_on;

/// How many times the nemesis tries to start a strike, one try for each
/// [`TRY_MS`].
const TRIES: usize = 200;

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
                // The time of another strike costs this one no try.
                while Hunger::runs(ctx, self.journal) && !ctx.chaos_shutdown().is_cancelled() {
                    ctx.sleep(Duration::from_millis(TRY_MS)).await?;
                }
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
    let outlives = outlives(ctx, journal, members.len());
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
    let Some(hunger) = Hunger::start(ctx, journal, &picked) else {
        return Ok(Strike::NotNow);
    };
    if nodes.await_learned_alone(&picked, &[]).await?.is_empty() {
        return Ok(Strike::GaveUp);
    }
    // Each picked member reports its watermark, and the leader sends the floor
    // point that it makes of the reports.
    let beats = marks_move(ctx) + ctx.random().random_range(200..1_500u64);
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
