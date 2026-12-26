//! The base again: a nemesis of the rot levels that leads the scrub of a node
//! to write the base of its replica again.
//!
//! A node whose sealed state is damaged boots with an older base, from a peer
//! that lags, or with none. When it holds every slot below the lost floor
//! again, its scrub writes that base over the damaged entry. A journal seldom
//! gets there: the node learns the truncate that made the lost state with the
//! slots below it, applies it, and so writes a new state first.
//!
//! A strike keeps that truncate away. It needs a leader and two followers, the
//! victim and the teacher:
//!
//! 1. the victim learns nothing for about a second ([`super::starvation`]);
//! 2. the teacher then learns each slot below the next truncate, and stops
//!    there. So it keeps the slots that the truncate drops everywhere else;
//! 3. the journal gets no write, so that the leader drops those slots, and the
//!    victim takes the trim point of the leader: it holds a state that the
//!    teacher does not have. Then the writes go on;
//! 4. the strike rots that state and crashes the victim for a short time.
//!    The victim then learns from the teacher alone, up to the truncate;
//! 5. the scrub of the victim writes its base again. In most strikes the
//!    victim crashes in that write: a crash can keep the entry of the base
//!    and lose the metainfo that ends the damage.
//!
//! A run that aims at this strike ([`super::Aim::OldBase`]) goes on, to the
//! boot where the base that the scrub wrote is an old one:
//!
//! 6. before step 3 ends, a client makes a second truncate, of records whose
//!    slots are all below the first one. So the lost floor of the victim is
//!    above the floor that the first truncate gives. After step 4 the teacher
//!    takes that first truncate, and its state is between the base of the
//!    victim and the lost floor;
//! 7. after the crash of step 5, the base reads damaged for one boot. The
//!    victim also loses a slot that the state of the teacher folds and one
//!    above it, so it cannot write its base again;
//! 8. the victim takes the state of the teacher as its interim state, and
//!    clears the slots below it;
//! 9. one more crash: the base reads well again, above cleared slots. The node
//!    must go on from the interim state.
//!
//! The strike stays inside what the journal heals: the leader learns
//! everything, the hunger ends with the strike, and moonpool's fault engine
//! judges the damage and each crash. A strike ends at its next look after the
//! faults stop ([`TRY_MS`]), and after [`JUMP`] and [`HEAL`] at the latest (a run
//! that aims at it: [`ALL_JUMPS`], [`ROOM`] and two times [`HEAL`]): one strike
//! at a time starves a journal, and the other nemeses need their turn.
//! For the same reason, a strike starts only once a follower can be the
//! teacher: it holds a state, which gives the victim a base to go on from.

use std::collections::BTreeSet;
use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{
    FaultContext, FaultInjector, RandomProvider, SimulationResult, TimeProvider, assert_sometimes,
};

use paros_consensus::Slot;
use paros_consensus::journal::Seq;

use super::aimed_rot::{crash_short, last_leading, live_nodes, rot};
use super::node_id;
use super::older_state::state_of;
use super::starvation::{Appetite, Hunger, Nodes, TRY_MS, pause};
use crate::event::store::NodeWrite;
use crate::event::{AcceptorId, Ask, Event, JournalRef, Registry};
use crate::operation;
use crate::topology::{Task, TaskId, Topology};

/// How long the strikes of a run try, in all, to give the victim a state that
/// the teacher does not have. A client truncates about once in some seconds.
const JUMP: Duration = Duration::from_secs(12);
/// The same in a run that aims at this strike.
const ALL_JUMPS: Duration = Duration::from_secs(40);
/// How long it waits for the victim to learn the slots and to scrub. The
/// victim asks the teacher only when its leader did not answer for an election
/// timeout.
const HEAL: Duration = Duration::from_secs(12);
/// How long the journal goes without a strike before the next one, in
/// milliseconds.
const REST_MS: Range<u64> = 500..3_000;
/// How many looks a strike takes for one truncate to drop its slots, and for
/// the trim point on the disk of the victim, one for each [`TRY_MS`].
const JUMPS: usize = 20;
/// How long a crash of the victim keeps it down, in milliseconds.
const DOWN_MS: Range<u64> = 20..200;
/// How long after the order of a crash the disk took it: shorter than each of
/// [`DOWN_MS`].
const CRASHED: Duration = Duration::from_millis(1);
/// How long a strike waits until the shards of the nodes have a copy to spare.
const ROOM: Duration = Duration::from_secs(3);
/// The time between two looks for the slots below the lost floor.
const LEARN_LOOK: Duration = Duration::from_millis(5);
/// The time between two looks for the write of the scrub: a crash must land
/// between the entry and the metainfo of that write.
const SCRUB_LOOK: Duration = Duration::from_micros(200);

/// The nemesis ([module docs](self)).
pub struct BaseAgain {
    /// The journal whose followers it aims at.
    pub journal: JournalRef,
    /// Each seed has such strikes, and each strike goes on with steps 6 to 9
    /// ([module docs](self)).
    pub always: bool,
}

#[async_trait]
impl FaultInjector for BaseAgain {
    fn name(&self) -> &'static str {
        "base again"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // Swarm: half of the seeds have no such strike.
        if !self.always && !ctx.random().random_bool(0.5) {
            return Ok(());
        }
        let mut strikes = ctx.random().random_range(1..3usize);
        let mut left = JUMP;
        if self.always {
            strikes = 6;
            left = ALL_JUMPS;
        }
        let _asks = Asks(Registry::of(ctx.state(), self.journal));
        while strikes > 0 && !left.is_zero() && !ctx.chaos_shutdown().is_cancelled() {
            let wait = ctx.random().random_range(REST_MS);
            pause(ctx, wait).await?;
            strikes -= usize::from(strike(ctx, self.journal, self.always, &mut left).await?);
        }
        Ok(())
    }
}

/// The floors of the states that node `task` handed to its store since event
/// `from`, in order.
fn floors(ctx: &FaultContext, journal: JournalRef, task: TaskId, from: usize) -> Vec<u64> {
    let node = AcceptorId(u64::from(task.0));
    let events = Registry::of(ctx.state(), journal).since(from);
    let writes = events.iter().filter_map(|stamped| match &stamped.event {
        Event::Persists { acceptor, writes } if *acceptor == node => Some(writes),
        _ => None,
    });
    writes
        .flatten()
        .filter_map(|write| match write {
            NodeWrite::Trim { floor, .. } => Some(*floor),
            _ => None,
        })
        .collect()
}

/// The floor of the last state that node `task` handed to its store, or 0.
fn last_floor(ctx: &FaultContext, journal: JournalRef, task: TaskId) -> u64 {
    let floors = floors(ctx, journal, task, 0);
    floors.last().copied().unwrap_or_default()
}

/// Whether the store of node `task` made its last batch durable, with the
/// metainfo of that batch.
fn durable(ctx: &FaultContext, journal: JournalRef, task: TaskId) -> bool {
    let node = AcceptorId(u64::from(task.0));
    let events = Registry::of(ctx.state(), journal).since(0);
    let last = events
        .iter()
        .rev()
        .find_map(|stamped| match &stamped.event {
            Event::Persists { acceptor, .. } if *acceptor == node => Some(false),
            Event::Persisted { acceptor } if *acceptor == node => Some(true),
            _ => None,
        });
    last.unwrap_or_default()
}

/// The first slot that node `task` does not know chosen.
fn next_slot(ctx: &FaultContext, journal: JournalRef, task: TaskId) -> u64 {
    let node = AcceptorId(u64::from(task.0));
    let events = Registry::of(ctx.state(), journal).since(0);
    let chosen = events
        .iter()
        .rev()
        .find_map(|stamped| match &stamped.event {
            Event::Persists { acceptor, writes } if *acceptor == node => {
                writes.iter().rev().find_map(|write| match write {
                    NodeWrite::ChosenIndex(slot) => Some(slot + 1),
                    NodeWrite::Trim { floor, .. } => Some(*floor),
                    _ => None,
                })
            }
            _ => None,
        });
    chosen.unwrap_or_default()
}

/// The two followers of a strike, and what steers what they learn.
struct Strike<'a> {
    ctx: &'a FaultContext,
    journal: JournalRef,
    topology: &'a Topology,
    hunger: Hunger,
    victim: TaskId,
    teacher: TaskId,
    /// The strike goes on with steps 6 to 9 ([module docs](self)).
    twice: bool,
    /// When the present part of the strike ends.
    until: Duration,
}

/// One strike ([module docs](self)): whether it damaged a state. It takes the
/// time of its first three steps from `left`.
async fn strike(
    ctx: &FaultContext,
    journal: JournalRef,
    twice: bool,
    left: &mut Duration,
) -> SimulationResult<bool> {
    let Some(topology) = Topology::drawn(ctx.state()) else {
        return Ok(false);
    };
    let Some((leader, members)) = last_leading(ctx, journal) else {
        return Ok(false);
    };
    let mut followers: Vec<TaskId> = members.iter().copied().filter(|id| *id != leader).collect();
    let mut teachers = followers.clone();
    teachers.retain(|id| last_floor(ctx, journal, *id) > 0);
    if twice && teachers.is_empty() {
        Registry::of(ctx.state(), journal).ask_truncate(Some(Ask::Any));
    }
    if followers.len() < 2 || teachers.is_empty() {
        return Ok(false);
    }
    let teacher = teachers.swap_remove(ctx.random().random_range(0..teachers.len()));
    followers.retain(|id| *id != teacher);
    let victim = followers.swap_remove(ctx.random().random_range(0..followers.len()));
    let Some(task) = topology.tasks.iter().find(|task| task.id == victim) else {
        return Ok(false);
    };
    let fed: BTreeSet<TaskId> = members.into_iter().filter(|id| *id != victim).collect();
    let Some(hunger) = Hunger::start(ctx, journal, &fed) else {
        return Ok(false);
    };
    let mut strike = Strike {
        ctx,
        journal,
        topology: &topology,
        hunger,
        victim,
        teacher,
        twice,
        until: ctx.time().now() + *left,
    };
    let jumped = strike.jump().await?;
    *left = strike.until.saturating_sub(ctx.time().now());
    let Some(Jumped {
        path,
        bytes,
        held,
        between,
    }) = jumped
    else {
        return Ok(false);
    };
    let taught = strike.floor(teacher);
    let floor = strike.floor(victim);
    strike.hunger.quiet(false);
    strike.hunger.feed(victim, Appetite::From(node_id(teacher)));
    strike.until = ctx.time().now() + HEAL;
    let rotted = Registry::of(ctx.state(), journal).since(0).len();
    if !rot(ctx, &topology, task, &[(0, &path, &bytes)]) {
        return Ok(false);
    }
    if crash_short(ctx, &topology, task, DOWN_MS)?.is_none() {
        return Ok(true);
    }
    if !strike.learns(taught..floor).await? {
        return Ok(true);
    }
    if between.is_some() {
        let next = Appetite::UntilTruncate {
            after: Some(held),
            held: None,
            cuts: true,
        };
        // The victim would fold the truncate too, and rebase above `taught`.
        strike.hunger.feed(victim, Appetite::Nothing);
        strike.hunger.feed(teacher, next);
    }
    if strike.scrubs(&(path, bytes), floor, rotted).await? {
        assert_sometimes!(true, "journal-sim: a scrub writes the base of a node again");
        // The copy of a record moves once its entry and its hint landed. The
        // metainfo of the batch lands after them, so a crash at this look
        // can keep the base and lose the metainfo.
        if let Some(between) = between {
            strike
                .outruns(task, taught..between, between..floor)
                .await?;
        } else if ctx.random().random_bool(0.75) {
            crash_short(ctx, &topology, task, DOWN_MS)?;
        }
    }
    Ok(true)
}

/// The asks of the strikes of a run: they end with the nemesis, so no client
/// makes such a truncate after the faults stop.
struct Asks(Registry);

impl Drop for Asks {
    fn drop(&mut self) {
        self.0.ask_truncate(None);
    }
}

/// What the first three steps of a strike made.
struct Jumped {
    /// Where the entry of the new state of the victim is.
    path: String,
    bytes: Range<u64>,
    /// The slot of the truncate that waits for the teacher.
    held: Slot,
    /// The floor that this truncate gives the teacher, below the one of the
    /// victim, in a strike that goes on ([`Strike::outruns`]).
    between: Option<u64>,
}

impl Strike<'_> {
    /// Steps 7 to 9, from the look at which the scrub wrote the base again.
    /// The victim holds the slots `old`, which the state of the teacher
    /// folds, and the slots `kept` from there up to the lost floor.
    async fn outruns(
        &self,
        task: &Task,
        old: Range<u64>,
        kept: Range<u64>,
    ) -> SimulationResult<()> {
        // The short damage costs a copy of the node, so each shard of the nodes
        // needs one to spare.
        let room = || {
            let shards = self.ctx.shards();
            let names = shards.names();
            let mut nodes = names.iter().filter(|name| name.contains("node"));
            nodes.all(|name| shards.slack(name).is_none_or(|slack| slack > 0))
        };
        let asked = self.ctx.time().now();
        while !room() {
            if self.ctx.time().now() >= asked + ROOM || self.ctx.chaos_shutdown().is_cancelled() {
                return Ok(());
            }
            self.ctx.sleep(LEARN_LOOK).await?;
        }
        let nodes = live_nodes(self.ctx, self.journal, self.topology)?;
        let Some(node) = nodes.iter().find(|live| live.task.id == self.victim) else {
            return Ok(());
        };
        let learned = node.learned();
        let of = |slots: &Range<u64>| {
            let entry = learned.iter().find(|(slot, ..)| slots.contains(slot));
            entry.map(|(_, path, bytes)| ((*path).clone(), (*bytes).clone()))
        };
        let (Some((base, at)), Some(lost), Some(above)) = (self.state()?, of(&old), of(&kept))
        else {
            return Ok(());
        };
        let from = Registry::of(self.ctx.state(), self.journal).since(0).len();
        let teacher = Appetite::TrimsOf(node_id(self.teacher));
        self.hunger.feed(self.victim, teacher);
        if crash_short(self.ctx, self.topology, task, DOWN_MS)?.is_none() {
            return Ok(());
        }
        // The disk takes the crash after this step of the nemesis, and it ends
        // a boot there: a damage of one boot must come after it.
        self.ctx.sleep(CRASHED).await?;
        if self.ctx.chaos_shutdown().is_cancelled() {
            return Ok(());
        }
        let ip = &self.topology.processes[task.process];
        // The crash can lose the file that holds the base, or the engine
        // refuses the damage: the strike ends.
        if !self.ctx.corrupt_reads(ip, &base, at, 1).unwrap_or(false) {
            return Ok(());
        }
        for (path, bytes) in [lost, above] {
            // With every slot, the scrub of the victim writes its base again.
            if !rot(self.ctx, self.topology, task, &[(0, &path, &bytes)]) {
                return Ok(());
            }
        }
        let until = self.ctx.time().now() + HEAL;
        let over = || self.ctx.chaos_shutdown().is_cancelled() || self.ctx.time().now() >= until;
        while !over() {
            let floors = floors(self.ctx, self.journal, self.victim, from);
            let jumped = floors
                .last()
                .is_some_and(|floor| old.start < *floor && *floor <= old.end);
            if jumped && durable(self.ctx, self.journal, self.victim) {
                break;
            }
            self.ctx.sleep(LEARN_LOOK).await?;
        }
        // The next batch of the victim clears the slots below its new floor.
        let batches = || {
            let node = AcceptorId(u64::from(self.victim.0));
            let events = Registry::of(self.ctx.state(), self.journal).since(from);
            let persisted =
                |event: &Event| matches!(event, Event::Persisted { acceptor } if *acceptor == node);
            events
                .iter()
                .filter(|stamped| persisted(&stamped.event))
                .count()
        };
        let before = batches();
        while batches() == before {
            if over() {
                return Ok(());
            }
            self.ctx.sleep(LEARN_LOOK).await?;
        }
        crash_short(self.ctx, self.topology, task, DOWN_MS)?;
        Ok(())
    }

    /// Whether the faults stopped, or this part of the strike took its time.
    fn over(&self) -> bool {
        self.ctx.chaos_shutdown().is_cancelled() || self.ctx.time().now() >= self.until
    }

    /// The floor of the last state of node `task`.
    fn floor(&self, task: TaskId) -> u64 {
        last_floor(self.ctx, self.journal, task)
    }

    /// The first slot that node `task` does not know chosen.
    fn next(&self, task: TaskId) -> u64 {
        next_slot(self.ctx, self.journal, task)
    }

    /// The leader, unless it is the victim or the teacher: a leader learns
    /// every slot by itself.
    fn leader(&self) -> Option<TaskId> {
        let (leader, _) = last_leading(self.ctx, self.journal)?;
        (leader != self.victim && leader != self.teacher).then_some(leader)
    }

    /// The entry of the sealed state on the disk of the victim.
    fn state(&self) -> SimulationResult<Option<(String, Range<u64>)>> {
        state_of(self.ctx, self.journal, self.topology, self.victim)
    }

    /// Steps 1 to 3: the victim holds a state whose floor the teacher does not
    /// have, and the teacher holds each slot below it. Where the entry of that
    /// state is. The metainfo of the victim names the floor of that state too,
    /// so the victim needs every slot below it to end the damage.
    async fn jump(&self) -> SimulationResult<Option<Jumped>> {
        let lag = self.ctx.random().random_range(500..1_500u64);
        let lag = Duration::from_millis(lag);
        let left = self.until.saturating_sub(self.ctx.time().now());
        self.ctx.sleep(lag.min(left)).await?;
        // A truncate can drop nothing that the victim misses: then the strike
        // waits for a later one.
        let mut after = None;
        while !self.over() {
            self.hunger.quiet(false);
            self.hunger.feed(self.victim, Appetite::Nothing);
            let Some((held, seen)) = self.truncate(after).await? else {
                return Ok(None);
            };
            after = Some(held);
            self.hunger.quiet(!self.twice);
            if !self.dropped(held).await? {
                if self.twice {
                    return Ok(None);
                }
                continue;
            }
            let mut between = None;
            if self.twice {
                between = self.truncates_again(held, seen).await?;
                if between.is_none() {
                    return Ok(None);
                }
            }
            let before = self.state()?;
            self.hunger.feed(self.victim, Appetite::Trims);
            for _ in 0..JUMPS {
                let now = self.state()?.filter(|now| Some(now) != before.as_ref());
                let floor = self.floor(self.victim);
                // The teacher holds every slot from its floor up to `held`.
                let least = between.unwrap_or_else(|| self.floor(self.teacher));
                let above = floor > least && floor <= held.0;
                if above
                    && durable(self.ctx, self.journal, self.victim)
                    && let Some((path, bytes)) = now
                {
                    return Ok(Some(Jumped {
                        path,
                        bytes,
                        held,
                        between,
                    }));
                }
                if self.over() {
                    return Ok(None);
                }
                pause(self.ctx, TRY_MS).await?;
            }
        }
        Ok(None)
    }

    /// Asks a client for a second truncate, of records whose slots are all
    /// below `held`, and waits until the leader applied it: the floor that the
    /// first one gave the leader. `seen` is the end that the client of the
    /// first one saw.
    async fn truncates_again(&self, held: Slot, seen: Seq) -> SimulationResult<Option<u64>> {
        let Some(leader) = self.leader() else {
            return Ok(None);
        };
        let first = self.floor(leader);
        let registry = Registry::of(self.ctx.state(), self.journal);
        registry.ask_truncate(Some(Ask::UpTo(operation::Seq(seen.0.saturating_sub(1)))));
        self.hunger.quiet(false);
        let mut found = None;
        for look in 0..2 * JUMPS {
            pause(self.ctx, TRY_MS).await?;
            let floor = self.floor(leader);
            if self.over() || self.leader() != Some(leader) || floor > held.0 {
                break;
            }
            if floor > first && self.next(self.victim) < floor && self.next(self.teacher) >= floor {
                found = Some(first);
                break;
            }
            // The leader drops slots in a quiet journal.
            self.hunger.quiet(look % 5 > 2);
        }
        registry.ask_truncate(None);
        self.hunger.quiet(true);
        Ok(found)
    }

    /// Stops the teacher at the first truncate after `after`: its slot.
    async fn truncate(&self, after: Option<Slot>) -> SimulationResult<Option<(Slot, Seq)>> {
        let until = Appetite::UntilTruncate {
            after,
            held: None,
            cuts: self.twice,
        };
        self.hunger.feed(self.teacher, until);
        if self.twice {
            Registry::of(self.ctx.state(), self.journal).ask_truncate(Some(Ask::Any));
        }
        while !self.over() && self.leader().is_some() {
            let held = self.hunger.held(self.teacher);
            if held.is_some() {
                return Ok(held);
            }
            pause(self.ctx, TRY_MS).await?;
        }
        Ok(None)
    }

    /// Whether the leader applied the truncate at slot `held`, and dropped by
    /// it a slot that the teacher holds, and that the victim misses unless the
    /// strike goes on: it then waits for a second truncate.
    async fn dropped(&self, held: Slot) -> SimulationResult<bool> {
        for _ in 0..JUMPS {
            let Some(leader) = self.leader() else {
                break;
            };
            let floor = self.floor(leader);
            if floor > self.floor(self.teacher)
                && floor <= held.0
                && (self.twice || self.next(self.victim) < floor)
                && self.next(self.teacher) >= floor
            {
                return Ok(true);
            }
            // A second truncate needs the first one applied, and a leader learns
            // its slot before that.
            let past = if self.twice { floor } else { self.next(leader) };
            if past > held.0 || self.over() {
                break;
            }
            pause(self.ctx, TRY_MS).await?;
        }
        Ok(false)
    }

    /// Whether the victim learns each of `slots`.
    async fn learns(&self, slots: Range<u64>) -> SimulationResult<bool> {
        let nodes = Nodes {
            ctx: self.ctx,
            journal: self.journal,
            topology: self.topology,
        };
        while !self.over() {
            let learned = nodes.learned(self.victim)?;
            if slots.clone().all(|slot| learned.contains(&slot)) {
                return Ok(true);
            }
            self.ctx.sleep(LEARN_LOOK).await?;
        }
        Ok(false)
    }

    /// Whether the scrub of the victim writes its base over the `damaged`
    /// entry, whose state had `floor`. It returns at the first look that shows
    /// the new entry. A node that handed its store a state at `floor` or above
    /// since event `rotted` wrote an entry itself.
    async fn scrubs(
        &self,
        damaged: &(String, Range<u64>),
        floor: u64,
        rotted: usize,
    ) -> SimulationResult<bool> {
        while !self.over() {
            if self.state()?.is_some_and(|now| now != *damaged) {
                let since = floors(self.ctx, self.journal, self.victim, rotted);
                return Ok(since.iter().all(|new| *new < floor));
            }
            self.ctx.sleep(SCRUB_LOOK).await?;
        }
        Ok(false)
    }
}
