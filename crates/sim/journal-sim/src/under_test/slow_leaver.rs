//! The slow leaver: a nemesis that makes a journal need a spare while a node
//! that left its configuration does not know it yet ([`Aim::SlowLeaver`]).
//!
//! A node that left still reports as a member until a beat of the leader tells
//! it. Its report of a whole store then says nothing of the damage that struck
//! since the last pass of its scrub, so a controller must not take it for the
//! report of a spare ([`super::offers`]). A beat reaches the node soon, so the
//! case is rare without a strike:
//!
//! 1. one member gets mute: what it sends is lost. The controller finds it
//!    silent and moves the journal off it. Meanwhile the link that brings it the
//!    messages of its peers gets slower and slower ([`Slowed`]): it follows old
//!    beats, so it does not campaign. After the move it is heard again;
//! 2. the strike wipes another member of the new configuration. The controller
//!    needs a second spare, and the first node outside the configuration is the
//!    one that left;
//! 3. the link is fast again once a move replaced the wiped member, or after a
//!    while. The node then hears that it left.
//!
//! The messages of the controller are not slow. A network can do that: the
//! link from another machine is another link. The fault engine of moonpool
//! judges the wipe.
//!
//! [`Aim::SlowLeaver`]: super::Aim::SlowLeaver

use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use moonpool_sim::{
    FaultContext, FaultInjector, RandomProvider, RebootKind, SimulationResult, StateHandle,
    assert_sometimes,
};
use paros_journal::config::Address;
use paros_journal::ports::Network;
use paros_journal::wire::{Feedback, Packet};

use super::late_move::Leading;
use super::starvation::{Nodes, TRY_MS, has_room, outlives, pause};
use crate::event::{JournalRef, of_journal};
use crate::level::Level;
use crate::topology::{TaskId, Topology};
use crate::workload::wipes_on;

/// The key of the slow node of a journal.
const SLOW: &str = "journal-sim slow node";

/// How many looks a strike takes for each move, one for each [`TRY_MS`].
const LOOKS: usize = 100;

/// How many looks a strike takes for a report of the node that left.
const HEARD: usize = 20;

/// What a strike does to the links of a node.
#[derive(Clone, Copy, Debug)]
struct Link {
    task: TaskId,
    /// Each message that the node sends is lost.
    mute: bool,
    /// The last report that left the node since it is heard again was the one of
    /// a member with a whole store.
    member: bool,
}

/// The links that a strike changes in a journal, while it runs.
type Shared = Arc<Mutex<Option<Link>>>;

/// The network of a node, whose link from its peers gets slower while a strike
/// slows it: it delivers one message for two that arrive, in their order. A
/// fast link delivers what waits at once. A mute node loses what it sends.
pub struct Slowed<N> {
    inner: N,
    slow: Shared,
    task: TaskId,
    /// The messages on their way, and whether the last one that arrived
    /// brought none.
    line: Mutex<(VecDeque<Packet>, bool)>,
}

impl<N> Slowed<N> {
    /// The network `inner` of node `task` of `journal`.
    pub fn new(inner: N, state: &StateHandle, journal: JournalRef, task: TaskId) -> Self {
        Self {
            inner,
            slow: of_journal::<Shared>(state, SLOW, journal),
            task,
            line: Mutex::default(),
        }
    }

    /// Whether the node is mute now. Notes the report that a node which is
    /// heard sends to a controller.
    fn loses(&self, packet: &Packet) -> bool {
        let mut slow = self.slow.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(link) = slow.as_mut().filter(|link| link.task == self.task) else {
            return false;
        };
        if let Packet::Feedback {
            feedback: Feedback::Node { node, whole },
            ..
        } = packet
            && !link.mute
        {
            link.member = *whole && node.acceptors.contains(node.id);
        }
        link.mute
    }

    /// The link of this node, when a strike changes it now.
    fn link(&self) -> Option<Link> {
        let slow = self.slow.lock().unwrap_or_else(PoisonError::into_inner);
        slow.filter(|link| link.task == self.task)
    }

    fn line(&self) -> std::sync::MutexGuard<'_, (VecDeque<Packet>, bool)> {
        self.line.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<N: Network> Network for Slowed<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        if self.loses(&packet) {
            return Ok(());
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        loop {
            if self.link().is_none()
                && let Some(packet) = self.line().0.pop_front()
            {
                return Ok(packet);
            }
            let packet = self.inner.receive().await?;
            let peers = matches!(packet, Packet::Peer { .. } | Packet::FromProxy { .. });
            let mut line = self.line();
            let (waiting, brought_none) = &mut *line;
            if !peers || (waiting.is_empty() && self.link().is_none()) {
                return Ok(packet);
            }
            waiting.push_back(packet);
            *brought_none = !*brought_none;
            if !*brought_none && let Some(packet) = waiting.pop_front() {
                return Ok(packet);
            }
        }
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}

/// The slow link of a strike. It ends when the strike does.
struct SlowLink(Shared);

impl SlowLink {
    fn start(ctx: &FaultContext, journal: JournalRef, task: TaskId) -> Self {
        let slow = of_journal::<Shared>(ctx.state(), SLOW, journal);
        *slow.lock().unwrap_or_else(PoisonError::into_inner) = Some(Link {
            task,
            mute: true,
            member: false,
        });
        Self(slow)
    }

    /// The node is heard again. It still hears its peers late.
    fn unmute(&self) {
        let mut slow = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(link) = slow.as_mut() {
            link.mute = false;
        }
    }

    /// Waits for the next report that leaves the node, a short time at most:
    /// whether it says that the node is a member and that its store is whole.
    async fn says_member(&self, ctx: &FaultContext) -> SimulationResult<bool> {
        let link = || self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(link) = link().as_mut() {
            link.member = false;
        }
        for _ in 0..HEARD {
            if ctx.chaos_shutdown().is_cancelled() {
                break;
            }
            pause(ctx, TRY_MS).await?;
            if link().is_some_and(|link| link.member) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl Drop for SlowLink {
    fn drop(&mut self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

/// The nemesis ([module docs](self)).
pub struct SlowLeaver {
    /// The journal whose members it slows.
    pub journal: JournalRef,
    /// Whether every seed strikes, and not only the seeds that draw it.
    pub always: bool,
}

#[async_trait]
impl FaultInjector for SlowLeaver {
    fn name(&self) -> &'static str {
        "slow leaver"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // Swarm: a quarter of the seeds that wipe have a slow leaver.
        let drawn = wipes_on(Level::Wipe) && ctx.random().random_bool(0.25);
        if !self.always && !drawn {
            return Ok(());
        }
        let mut strikes = ctx.random().random_range(3..7usize);
        while strikes > 0 && !ctx.chaos_shutdown().is_cancelled() {
            let wait = ctx.random().random_range(100..1_000u64);
            pause(ctx, wait).await?;
            strikes -= usize::from(strike(ctx, self.journal).await?);
        }
        Ok(())
    }
}

/// Waits until a leader at rest runs a configuration without `task`.
async fn moved_off(
    ctx: &FaultContext,
    journal: JournalRef,
    task: TaskId,
) -> SimulationResult<Option<Leading>> {
    for _ in 0..LOOKS {
        pause(ctx, TRY_MS).await?;
        if ctx.chaos_shutdown().is_cancelled() {
            break;
        }
        let now = Leading::last(ctx, journal);
        if let Some(now) = now.filter(|now| now.at_rest() && !now.members.contains(&task)) {
            return Ok(Some(now));
        }
    }
    Ok(None)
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
    let followers = |now: &Leading| {
        let others = now.members.iter().copied();
        let others = others.filter(|task| *task != now.leader && up(task));
        others.collect::<Vec<TaskId>>()
    };
    let others = followers(&before);
    if outlives(ctx, journal, before.members.len()) == 0 || others.is_empty() {
        return Ok(false);
    }
    let left = others[ctx.random().random_range(0..others.len())];
    let slow = SlowLink::start(ctx, journal, left);
    let Some(now) = moved_off(ctx, journal, left).await? else {
        return Ok(true);
    };
    slow.unmute();
    // The strike goes on without that report too: the node may be down.
    slow.says_member(ctx).await?;
    let others = followers(&now);
    if others.is_empty() {
        return Ok(true);
    }
    let lost = others[ctx.random().random_range(0..others.len())];
    let Some(ip) = nodes.ip(lost).filter(|ip| has_room(ctx, &[*ip])) else {
        return Ok(true);
    };
    if ctx.chaos_shutdown().is_cancelled() {
        return Ok(true);
    }
    ctx.reboot(ip, RebootKind::CrashAndWipe)?;
    let healed = moved_off(ctx, journal, lost).await?;
    let passed_over = healed.is_some_and(|now| !now.members.contains(&left));
    let unaware = slow.says_member(ctx).await?;
    assert_sometimes!(
        unaware && passed_over,
        "journal-sim: a node unaware that it left is not taken back"
    );
    Ok(true)
}
