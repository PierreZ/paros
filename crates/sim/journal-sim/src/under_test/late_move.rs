//! The late move: a nemesis of the wipe levels that makes the journal move
//! onto nodes that lag, and then takes the disks of the nodes that do not.
//!
//! A move ends when the garbage collection of the old configurations is
//! effective: the old nodes may then retire. Below its fence, the leader
//! counts on the learners of the new configuration, `f + 1` of them (#1962
//! (GC forgets the learners of the prefix)). The acceptor floors of the new
//! members prove nothing of the kind: a node takes the floor from any beat
//! of the leader, also when it holds no slot. A journal seldom shows the
//! difference, because its nodes learn each slot within a beat.
//!
//! A strike makes the case:
//!
//! 1. while no move runs, it feeds the leader and `f` other members, and
//!    starves every other node ([`super::starvation`]);
//! 2. it loses every write until the move starts, so that the acceptor
//!    floors of all the members reach the last slot and stay there. After
//!    some beats, it wipes one fed member that does not lead. The controller
//!    moves the journal, and `f` fed members at most stay;
//! 3. it lets the new members starve a while longer. The move has to wait
//!    for them;
//! 4. it ends the hunger, unless the move ended before. When the move ends,
//!    it wipes the other fed members, at most `f` of the configuration in
//!    force. A later move can come first.
//!
//! A move onto a journal with a replica tier waits for the learners of the
//! tier and for no node, so there a strike never makes the case. A run that
//! aims at it ([`super::Aim::LateMove`]) draws no tier; the other runs strike
//! with and without one.
//!
//! The strike stays inside what the journal survives: the starved nodes learn
//! the log after the hunger, and moonpool's fault engine judges each wipe. A
//! strike ends at its next look after the faults stop ([`TRY_MS`]).

use std::collections::BTreeSet;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{
    FaultContext, FaultInjector, RandomProvider, RebootKind, SimulationResult, assert_sometimes,
};

use super::starvation::{Hunger, Nodes, TRY_MS, has_room, marks_move, outlives, pause};
use crate::event::{AcceptorId, Event, JournalRef, Registry};
use crate::level::Level;
use crate::topology::{TaskId, Topology};
use crate::workload::wipes_on;

/// How many looks a strike takes for a move that starts, one for each
/// [`TRY_MS`].
const STARTS: usize = 80;
/// How many looks must see a move that is open while its members lag
/// ([`Nodes::lag_holds`]).
const HELD: usize = 10;
/// How many looks a strike takes for the end of that move, and for room for
/// the last wipe.
const ENDS: usize = 150;

/// The nemesis ([module docs](self)).
pub struct LateMove {
    /// The journal whose moves it aims at.
    pub journal: JournalRef,
    /// Whether every seed strikes, and not only the seeds that draw it.
    pub always: bool,
}

#[async_trait]
impl FaultInjector for LateMove {
    fn name(&self) -> &'static str {
        "late move"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // Swarm: a part of the seeds that wipe have no late move.
        let drawn = wipes_on(Level::Wipe) && ctx.random().random_bool(0.5);
        if !self.always && !drawn {
            return Ok(());
        }
        let mut strikes = ctx.random().random_range(6..15usize);
        while strikes > 0 && !ctx.chaos_shutdown().is_cancelled() {
            let wait = ctx.random().random_range(100..1_000u64);
            pause(ctx, wait).await?;
            strikes -= usize::from(strike(ctx, self.journal).await?);
        }
        Ok(())
    }
}

/// What the leader that reported last says of its configurations.
pub(super) struct Leading {
    pub leader: TaskId,
    pub members: BTreeSet<TaskId>,
    /// No recovery and no repair is open.
    settled: bool,
    /// Every earlier configuration is out of force: no move runs.
    alone: bool,
}

impl Leading {
    pub fn last(ctx: &FaultContext, journal: JournalRef) -> Option<Self> {
        let events = Registry::of(ctx.state(), journal).since(0);
        events.iter().rev().find_map(|stamped| {
            let Event::NodeReport { acceptor, report } = &stamped.event else {
                return None;
            };
            let leading = report.leading.as_ref()?;
            Some(Self {
                leader: task(*acceptor)?,
                members: report.members.iter().copied().filter_map(task).collect(),
                settled: leading.settled,
                alone: leading.prior.is_empty(),
            })
        })
    }

    /// The leadership is settled, and no move runs.
    pub fn at_rest(&self) -> bool {
        self.settled && self.alone
    }
}

fn task(id: AcceptorId) -> Option<TaskId> {
    u16::try_from(id.0).ok().map(TaskId)
}

/// One strike ([module docs](self)): whether the moment let it start.
async fn strike(ctx: &FaultContext, journal: JournalRef) -> SimulationResult<bool> {
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return Ok(false);
    };
    let Some(before) = Leading::last(ctx, journal).filter(Leading::at_rest) else {
        return Ok(false);
    };
    let nodes = Nodes {
        ctx,
        journal,
        topology: &topology,
    };
    let up = |task: &TaskId| nodes.ip(*task).is_some_and(|ip| !ctx.is_dead(ip));
    let outlives = outlives(ctx, journal, before.members.len());
    let mut others: Vec<TaskId> = before.members.iter().copied().collect();
    others.retain(|task| *task != before.leader && up(task));
    if outlives == 0 || !up(&before.leader) || others.len() < outlives {
        return Ok(false);
    }
    let mut fed = BTreeSet::from([before.leader]);
    let wiped_first = others.swap_remove(ctx.random().random_range(0..others.len()));
    fed.insert(wiped_first);
    while fed.len() <= outlives {
        fed.insert(others.swap_remove(ctx.random().random_range(0..others.len())));
    }
    let Some(lost) = nodes.ip(wiped_first).filter(|ip| has_room(ctx, &[*ip])) else {
        return Ok(false);
    };
    let Some(hunger) = Hunger::start(ctx, journal, &fed) else {
        return Ok(false);
    };
    // The other nodes miss some slots before the move.
    if nodes.await_learned_alone(&fed, &[lost]).await?.is_empty() || ctx.is_dead(lost) {
        return Ok(true);
    }
    hunger.quiet(true);
    let beats = marks_move(ctx) + ctx.random().random_range(300..1_500u64);
    pause(ctx, beats).await?;
    if ctx.chaos_shutdown().is_cancelled() || ctx.is_dead(lost) || !has_room(ctx, &[lost]) {
        return Ok(true);
    }
    let Some(prefix) = nodes.learned(before.leader)?.last().copied() else {
        return Ok(true);
    };
    ctx.reboot(lost, RebootKind::CrashAndWipe)?;
    let Some(target) = moved_off(ctx, journal, wiped_first, &fed).await? else {
        return Ok(true);
    };
    hunger.quiet(false);
    let ended =
        || Leading::last(ctx, journal).is_some_and(|now| now.members == target && now.at_rest());
    let mut looks = ctx.random().random_range(HELD..3 * HELD);
    let mut held = 0;
    while looks > 0 && !ended() && !ctx.chaos_shutdown().is_cancelled() {
        pause(ctx, TRY_MS).await?;
        looks -= 1;
        held += usize::from(nodes.lag_holds(&target, prefix)?);
    }
    let waited = held >= HELD;
    assert_sometimes!(waited, "journal-sim: a move waits for members that lag");
    // A move that ended keeps its members hungry until the last wipe.
    let hunger = ended().then_some(hunger);
    fed.remove(&wiped_first);
    let rest: BTreeSet<&str> = fed.iter().filter_map(|task| nodes.ip(*task)).collect();
    let rest: Vec<&str> = rest.into_iter().collect();
    // The journal can move again before the wipe. The move that waited is over
    // then too, and the configuration in force must outlive the wipe.
    let over = || {
        Leading::last(ctx, journal).is_some_and(|now| {
            let lost = now.members.intersection(&fed).count();
            now.at_rest() && lost <= self::outlives(ctx, journal, now.members.len())
        })
    };
    looks = ENDS;
    while looks > 0 && !(over() && has_room(ctx, &rest)) && !ctx.chaos_shutdown().is_cancelled() {
        pause(ctx, TRY_MS).await?;
        looks -= 1;
    }
    if !over() || !has_room(ctx, &rest) {
        return Ok(true);
    }
    let mut wiped = 0;
    for ip in &rest {
        if ctx.chaos_shutdown().is_cancelled() || ctx.is_dead(ip) {
            break;
        }
        ctx.reboot(ip, RebootKind::CrashAndWipe)?;
        let gap = ctx.random().random_range(1..100u64);
        ctx.sleep(Duration::from_millis(gap)).await?;
        wiped += usize::from(ctx.record_copies(ip)?.is_empty());
    }
    drop(hunger);
    assert_sometimes!(
        waited && wiped == rest.len(),
        "journal-sim: the nodes that did not lag lose their disks"
    );
    Ok(true)
}

impl Nodes<'_> {
    /// Does node `task` lead, as far as it reported? Its machine is up, and
    /// its last report says so.
    fn leads(&self, task: TaskId) -> bool {
        let last = Registry::of(self.ctx.state(), self.journal).read(0, |events| {
            events
                .iter()
                .rev()
                .find_map(|stamped| match &stamped.event {
                    Event::NodeReport { acceptor, report } if acceptor.0 == u64::from(task.0) => {
                        Some(report.leading.is_some())
                    }
                    _ => None,
                })
        });
        let up = self.ip(task).is_some_and(|ip| !self.ctx.is_dead(ip));
        up && last == Some(true)
    }

    /// Is the move onto `target` open while its members lag? A settled leader
    /// that learned the slot `prefix` waits for the earlier configurations to
    /// go, and at most `f` members learned that slot. A slot that a client
    /// truncated counts for no member.
    fn lag_holds(&self, target: &BTreeSet<TaskId>, prefix: u64) -> SimulationResult<bool> {
        let Some(now) = Leading::last(self.ctx, self.journal) else {
            return Ok(false);
        };
        let has = |task| -> SimulationResult<bool> { Ok(self.learned(task)?.contains(&prefix)) };
        if now.members != *target || !now.settled || now.alone || !self.leads(now.leader) {
            return Ok(false);
        }
        if !has(now.leader)? {
            return Ok(false);
        }
        let mut holds = 0;
        for task in target {
            holds += usize::from(has(*task)?);
        }
        Ok(holds <= outlives(self.ctx, self.journal, target.len()))
    }
}

/// Waits until a leader runs a configuration without the node `lost`: its
/// members, when it keeps too few `fed` ones to hold the prefix alone. A move
/// that keeps `lost` (another node was replaced) does not end the wait.
async fn moved_off(
    ctx: &FaultContext,
    journal: JournalRef,
    lost: TaskId,
    fed: &BTreeSet<TaskId>,
) -> SimulationResult<Option<BTreeSet<TaskId>>> {
    for _ in 0..STARTS {
        pause(ctx, TRY_MS).await?;
        if ctx.chaos_shutdown().is_cancelled() {
            break;
        }
        let now = Leading::last(ctx, journal);
        if let Some(now) = now.filter(|now| !now.members.contains(&lost)) {
            let stay = now.members.intersection(fed).count();
            let few = stay <= outlives(ctx, journal, now.members.len());
            return Ok(few.then_some(now.members));
        }
    }
    Ok(None)
}
