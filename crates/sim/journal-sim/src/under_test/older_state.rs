//! The older state: a nemesis of the rot levels that damages the sealed
//! state of a node whose peers are all behind it.
//!
//! A node that lost its sealed state to damage takes a state from the trim
//! point of a peer. That state can be older than the lost one, when the peer
//! lags. It gives the node a base to run on, but the disk still misses the
//! slots between the two floors, so the damage does not end (#2068 (an older
//! state ends the damage)). A journal seldom shows it, because its nodes
//! apply each truncate within a beat.
//!
//! A strike makes the case:
//!
//! 1. while the leader holds a sealed state, it starves every other node
//!    ([`super::starvation`]) until the leader writes a new entry of its
//!    state. That is a state that no peer has, or, when a merge moved the
//!    entry, the state of before: then the strike lands on nothing new;
//! 2. it rots the entry of that state, and crashes the leader for a short
//!    time, so that it loads the damage at its boot;
//! 3. it ends the hunger once the leader holds a state beside the damaged
//!    one, or after some seconds. The peers then learn the log, and the
//!    leader holds every slot again;
//! 4. in half of the strikes, it rots the state that ended the damage too,
//!    with a short crash. The node caught up in large steps, so the truncate
//!    that it ran again can have a higher floor than on any peer. Then no
//!    state with that floor comes, and the older one ends the damage with
//!    the learned slots above it.
//!
//! The strike stays inside what the journal heals: the hunger ends with it,
//! and moonpool's fault engine judges the damage and the crash. A strike ends
//! at its next look after the faults stop ([`TRY_MS`]).

use std::collections::BTreeSet;
use std::ops::Range;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, RandomProvider, SimulationResult};
use paros_journal_moonpool::storage::NodeRecord;

use super::aimed_rot::{Node, crash_short, last_leader, live_nodes, rot};
use super::starvation::{Hunger, TRY_MS, pause};
use crate::event::JournalRef;
use crate::topology::{TaskId, Topology};

/// How many looks a strike takes for a new state of the leader, one for each
/// [`TRY_MS`]. A client truncates about once in some seconds.
const FOLDS: usize = 80;
/// How many looks it takes for the state beside the damaged one, and then for
/// the one that ends the damage.
const HEALS: usize = 30;

/// The nemesis ([module docs](self)).
pub struct OlderState {
    /// The journal whose leader it aims at.
    pub journal: JournalRef,
}

#[async_trait]
impl FaultInjector for OlderState {
    fn name(&self) -> &'static str {
        "older state"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // Swarm: half of the seeds have no such strike.
        if !ctx.random().random_bool(0.5) {
            return Ok(());
        }
        let mut strikes = ctx.random().random_range(2..5usize);
        while strikes > 0 && !ctx.chaos_shutdown().is_cancelled() {
            let wait = ctx.random().random_range(500..3_000u64);
            pause(ctx, wait).await?;
            strikes -= usize::from(strike(ctx, self.journal).await?);
        }
        Ok(())
    }
}

/// One strike ([module docs](self)): whether it damaged a state.
async fn strike(ctx: &FaultContext, journal: JournalRef) -> SimulationResult<bool> {
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return Ok(false);
    };
    let Some(leader) = last_leader(ctx, journal) else {
        return Ok(false);
    };
    // Where the disk of the leader holds its state.
    let state = || state_of(ctx, journal, &topology, leader);
    let Some(before) = state()? else {
        return Ok(false);
    };
    let Some(hunger) = Hunger::start(ctx, journal, &BTreeSet::from([leader])) else {
        return Ok(false);
    };
    let mut folded = None;
    for _ in 0..FOLDS {
        if last_leader(ctx, journal) != Some(leader) || ctx.chaos_shutdown().is_cancelled() {
            break;
        }
        folded = state()?.filter(|now| *now != before);
        if folded.is_some() {
            break;
        }
        pause(ctx, TRY_MS).await?;
    }
    let task = topology.tasks.iter().find(|task| task.id == leader);
    let (Some((path, bytes)), Some(task)) = (folded, task) else {
        return Ok(false);
    };
    if !rot(ctx, &topology, task, &[(0, &path, &bytes)]) {
        return Ok(false);
    }
    if crash_short(ctx, &topology, task, 20..200)?.is_none() {
        return Ok(true);
    }
    let damaged = (path, bytes);
    for _ in 0..HEALS {
        pause(ctx, TRY_MS).await?;
        let nodes = live_nodes(ctx, journal, &topology)?;
        let mut records = nodes
            .iter()
            .filter(|node| node.task.id == leader)
            .flat_map(|node| &node.records);
        if records.any(|(record, _, _)| *record == NodeRecord::Interim)
            || ctx.chaos_shutdown().is_cancelled()
        {
            break;
        }
    }
    drop(hunger);
    if ctx.random().random_bool(0.5) {
        return Ok(true);
    }
    for _ in 0..HEALS {
        if ctx.chaos_shutdown().is_cancelled() {
            break;
        }
        if let Some((path, bytes)) = state()?.filter(|now| *now != damaged) {
            if rot(ctx, &topology, task, &[(0, &path, &bytes)]) {
                crash_short(ctx, &topology, task, 20..200)?;
            }
            break;
        }
        pause(ctx, TRY_MS).await?;
    }
    Ok(true)
}

/// Where the disk of node `task` holds its sealed state.
pub(super) fn state_of(
    ctx: &FaultContext,
    journal: JournalRef,
    topology: &Topology,
    task: TaskId,
) -> SimulationResult<Option<(String, Range<u64>)>> {
    let nodes = live_nodes(ctx, journal, topology)?;
    let node = nodes.iter().find(|node| node.task.id == task);
    let entry = node.and_then(Node::sealed);
    Ok(entry.map(|(_, path, bytes)| (path.clone(), bytes.clone())))
}
