//! The starvation: nodes of a journal that hear nothing, or only a part
//! ([`Appetite`]), of what was chosen, for as long as a strike of a nemesis
//! needs them to lag, and what the disks of the nodes hold
//! ([`super::aimed_loss`], [`super::late_move`], [`super::older_state`],
//! [`super::base_again`]).
//!
//! A starved node votes and follows its leader like any other. Only the
//! messages that teach a slot ([`teaches`]) are lost on their way to it. A
//! strike can also keep the journal quiet ([`Hunger::quiet`]): then every
//! node loses the writes on their way to it. A lost message is a fault of the
//! network, and the starvation ends with the strike ([`Hunger`]), so the node
//! then learns the log.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use moonpool_sim::shard::Replica;
use moonpool_sim::{FaultContext, SimulationResult, StateHandle};
use paros_consensus::contract::limits::Limits;
use paros_consensus::journal::{Command, Control, JournalId, Op, Request, Seq};
use paros_consensus::membership::QuorumSystem;
use paros_consensus::{Message, NodeId, Slot};
use paros_journal::config::{Address, REPORT_BEATS, Tunables};
use paros_journal::ports::Network;
use paros_journal::wire::Packet;
use paros_journal_moonpool::storage::NodeRecord;

use super::aimed_rot::last_leading;
use super::disks::node_dir;
use super::{Joined, LIMITS, NODE, QUORUM, SPARE, STRIDE};
use crate::event::{JournalRef, journal_key, of_journal};
use crate::topology::{TaskId, Topology};

/// How many times a strike looks at the records of its members, one look for
/// each [`TRY_MS`], before it gives up. The next strike picks other members.
const LOOKS: usize = 25;

/// The time between two looks of a strike, in milliseconds.
pub(super) const TRY_MS: u64 = 100;

/// The key of the starved nodes of a journal.
const HUNGER: &str = "journal-sim hunger";

/// What a node learns while a strike runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Appetite {
    /// Every slot.
    All,
    /// No slot.
    Nothing,
    /// Each slot below the first truncate after slot `after` that is on its
    /// way to the node. A message that teaches the truncate is lost whole, with
    /// the slots below it: the node learns them from another one. With `cuts`,
    /// a page of a peer ends below the truncate instead, as a shorter page of
    /// that peer does. `held` is the slot of that
    /// truncate, once a message carried it, with the end of the journal that
    /// its client saw: every record below that end has a slot below the
    /// truncate.
    UntilTruncate {
        after: Option<Slot>,
        held: Option<(Slot, Seq)>,
        cuts: bool,
    },
    /// No slot, only the trim point of a peer.
    Trims,
    /// No slot, only the trim point of this peer.
    TrimsOf(NodeId),
    /// What the catch-up of this node teaches, and nothing else.
    From(NodeId),
}

impl Appetite {
    /// Does the node learn from `message`, which teaches a slot? A page can
    /// lose its end ([`Self::UntilTruncate`]).
    fn takes(&mut self, message: &mut Message) -> bool {
        match self {
            Self::All => true,
            Self::Nothing => false,
            Self::Trims => matches!(message, Message::TrimmedTo { .. }),
            Self::TrimsOf(peer) => {
                matches!(message, Message::TrimmedTo { from, .. } if from == peer)
            }
            Self::From(peer) => match message {
                Message::CatchUpResponse { from, .. } | Message::TrimmedTo { from, .. } => {
                    from == peer
                }
                _ => false,
            },
            Self::UntilTruncate { after, held, cuts } => {
                let taught: Vec<(Slot, &Command)> = match &*message {
                    Message::Commit { slot, command, .. } => vec![(*slot, command)],
                    Message::CatchUpResponse { entries, .. } => entries
                        .iter()
                        .map(|(slot, (_, command))| (*slot, command))
                        .collect(),
                    // A trim point stands for a truncate.
                    _ => return false,
                };
                let truncate = taught
                    .iter()
                    .filter(|(slot, _)| Some(*slot) > *after)
                    .find_map(|(slot, command)| Some((*slot, truncates(command)?)));
                *held = match (*held, truncate) {
                    (Some(held), Some(other)) => Some(held.min(other)),
                    (held, other) => held.or(other),
                };
                let Some((held, _)) = *held else {
                    return true;
                };
                let below = taught.iter().all(|(slot, _)| *slot < held);
                match message {
                    Message::CatchUpResponse { entries, .. } if *cuts => {
                        entries.retain(|slot, _| *slot < held);
                        !entries.is_empty()
                    }
                    _ => below,
                }
            }
        }
    }
}

/// The end of the journal that the client of the first truncate in `command`
/// saw, if `command` holds one.
fn truncates(command: &Command) -> Option<Seq> {
    let seen = |request: &Request| match request.op {
        Op::Control(Control::Truncate { seen, .. }) => Some(seen),
        _ => None,
    };
    command.requests().iter().find_map(seen)
}

/// What a strike does to the messages of a journal now.
struct Diet {
    /// What each node learns. Every other node of the journal starves.
    fed: BTreeMap<TaskId, Appetite>,
    /// No node gets a write ([`Hunger::quiet`]).
    quiet: bool,
}

/// The diet of a journal, while a strike runs.
type Shared = Arc<Mutex<Option<Diet>>>;

fn shared(state: &StateHandle, journal: JournalRef) -> Shared {
    of_journal::<Shared>(state, HUNGER, journal)
}

/// The network of a node that loses each message that teaches a slot which
/// its [`Appetite`] does not take, while a strike starves the node, and each
/// write, while a strike keeps the journal quiet.
pub struct Starving<N> {
    inner: N,
    diet: Shared,
    task: TaskId,
}

impl<N> Starving<N> {
    /// The network `inner` of node `task` of `journal`.
    pub fn new(inner: N, state: &StateHandle, journal: JournalRef, task: TaskId) -> Self {
        Self {
            inner,
            diet: shared(state, journal),
            task,
        }
    }

    fn loses(&self, packet: &mut Packet) -> bool {
        let mut diet = self.diet.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(diet) = diet.as_mut() else {
            return false;
        };
        let teaches = teaches(packet);
        match packet {
            Packet::Propose { .. } => diet.quiet,
            Packet::Peer { message, .. } | Packet::FromProxy { message, .. } if teaches => {
                let appetite = diet.fed.get_mut(&self.task);
                !appetite.is_some_and(|appetite| appetite.takes(message))
            }
            _ => false,
        }
    }
}

/// Does `packet` teach a slot to the node that receives it? The leader, a
/// proxy leader and a peer that is ahead can each teach one.
pub(super) fn teaches(packet: &Packet) -> bool {
    matches!(
        packet,
        Packet::Peer {
            message: Message::Commit { .. }
                | Message::CatchUpResponse { .. }
                | Message::TrimmedTo { .. },
            ..
        } | Packet::FromProxy {
            message: Message::Commit { .. },
            ..
        }
    )
}

impl<N: Network> Network for Starving<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        loop {
            let mut packet = self.inner.receive().await?;
            if !self.loses(&mut packet) {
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

/// The hunger of a strike. It ends when the strike does.
pub(super) struct Hunger(Shared);

impl Hunger {
    /// Does a strike starve `journal` now?
    pub fn runs(ctx: &FaultContext, journal: JournalRef) -> bool {
        let diet = shared(ctx.state(), journal);
        let now = diet.lock().unwrap_or_else(PoisonError::into_inner);
        now.is_some()
    }

    /// Starves every node of `journal` but `picked`, unless another strike
    /// starves the journal now.
    pub fn start(
        ctx: &FaultContext,
        journal: JournalRef,
        picked: &BTreeSet<TaskId>,
    ) -> Option<Self> {
        let diet = shared(ctx.state(), journal);
        let mut now = diet.lock().unwrap_or_else(PoisonError::into_inner);
        if now.is_some() {
            return None;
        }
        *now = Some(Diet {
            fed: picked.iter().map(|task| (*task, Appetite::All)).collect(),
            quiet: false,
        });
        drop(now);
        Some(Self(diet))
    }

    /// Changes what `task` learns from now on.
    pub fn feed(&self, task: TaskId, appetite: Appetite) {
        let mut now = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(diet) = now.as_mut() {
            diet.fed.insert(task, appetite);
        }
    }

    /// The slot of the truncate that waits on its way to `task`
    /// ([`Appetite::UntilTruncate`]), and the end that its client saw.
    pub fn held(&self, task: TaskId) -> Option<(Slot, Seq)> {
        let now = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match now.as_ref()?.fed.get(&task)? {
            Appetite::UntilTruncate { held, .. } => *held,
            _ => None,
        }
    }

    /// Loses every write on its way to a node, or stops that. In a quiet
    /// journal the acceptor floors reach the last slot that the fed members
    /// learned.
    pub fn quiet(&self, quiet: bool) {
        let mut now = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(diet) = now.as_mut() {
            diet.quiet = quiet;
        }
    }
}

impl Drop for Hunger {
    fn drop(&mut self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

/// Waits `ms` milliseconds, or until the faults stop.
pub(super) async fn pause(ctx: &FaultContext, ms: u64) -> SimulationResult<()> {
    let mut left = ms;
    while left > 0 && !ctx.chaos_shutdown().is_cancelled() {
        let step = left.min(TRY_MS);
        ctx.sleep(Duration::from_millis(step)).await?;
        left -= step;
    }
    Ok(())
}

/// The time in which each member reports what it learned, and the leader then
/// moves its floor point: two reporting beats of the shipped tick
/// ([`Limits::report_beats`]).
pub(super) fn marks_move(ctx: &FaultContext) -> u64 {
    let limits = ctx.state().get::<Limits>(LIMITS);
    let beats = 2 * limits.map_or(REPORT_BEATS, |limits| limits.report_beats);
    let tick = Tunables::DEFAULT.tick.as_millis();
    beats * u64::try_from(tick).expect("a tick of a few milliseconds")
}

/// The nodes of one journal, and what their disks hold.
pub(super) struct Nodes<'a> {
    pub ctx: &'a FaultContext,
    pub journal: JournalRef,
    pub topology: &'a Topology,
}

impl Nodes<'_> {
    /// The machine of node `task`. A later node of a machine runs where its
    /// first one ran.
    pub fn ip(&self, task: TaskId) -> Option<&str> {
        let first = TaskId(task.0 % STRIDE);
        let task = self.topology.tasks.iter().find(|other| other.id == first)?;
        Some(&self.topology.processes[task.process])
    }

    /// Waits until the `picked` members, and no other node, hold a slot,
    /// while every shard has room for the loss of the machines `aimed`: the
    /// slots that they alone hold. Empty when the moment did not come, when
    /// no picked member leads any more, or when the faults stopped.
    pub async fn await_learned_alone(
        &self,
        picked: &BTreeSet<TaskId>,
        aimed: &[&str],
    ) -> SimulationResult<BTreeSet<u64>> {
        for _ in 0..LOOKS {
            let leads = last_leading(self.ctx, self.journal)
                .is_some_and(|(leader, _)| picked.contains(&leader));
            if !leads || self.ctx.chaos_shutdown().is_cancelled() {
                break;
            }
            let alone = self.learned_alone(picked)?;
            if !alone.is_empty() && has_room(self.ctx, aimed) {
                return Ok(alone);
            }
            self.ctx.sleep(Duration::from_millis(TRY_MS)).await?;
        }
        Ok(BTreeSet::new())
    }

    /// The learned slots that each `picked` member holds on disk, and that
    /// no other node of the journal holds.
    fn learned_alone(&self, picked: &BTreeSet<TaskId>) -> SimulationResult<BTreeSet<u64>> {
        let mut alone: Option<BTreeSet<u64>> = None;
        for task in picked {
            let held = self.learned(*task)?;
            alone = Some(match alone {
                Some(slots) => slots.intersection(&held).copied().collect(),
                None => held,
            });
        }
        let kept = self.learned_by_others(picked)?;
        let mut alone = alone.unwrap_or_default();
        alone.retain(|slot| !kept.contains(slot));
        Ok(alone)
    }

    /// The learned slots on the disks of every node of the journal that is
    /// not `picked`: the members, the spares, the nodes that left, and the
    /// later nodes of a machine.
    pub fn learned_by_others(&self, picked: &BTreeSet<TaskId>) -> SimulationResult<BTreeSet<u64>> {
        let mut nodes: BTreeSet<TaskId> = self
            .topology
            .tasks
            .iter()
            .filter(|task| task.role == NODE || task.role == SPARE)
            .map(|task| task.id)
            .collect();
        nodes.extend(Joined::of(self.ctx.state(), self.journal).lock().iter());
        let mut slots = BTreeSet::new();
        for task in nodes.difference(picked) {
            slots.append(&mut self.learned(*task)?);
        }
        Ok(slots)
    }

    /// The learned slots on the disk of node `task`.
    pub fn learned(&self, task: TaskId) -> SimulationResult<BTreeSet<u64>> {
        let Some(ip) = self.ip(task) else {
            return Ok(BTreeSet::new());
        };
        let shard = paros_journal::shard::nodes(JournalId(self.journal.0));
        let store = format!("{}/", node_dir(self.journal, task));
        let copies = self.ctx.record_copies(ip)?.into_iter();
        Ok(copies
            .filter(|copy| copy.shard == shard)
            .filter(|copy| {
                let mut paths = copy.locations.iter().map(|(path, _)| path);
                paths.all(|path| path.starts_with(&store))
            })
            .filter_map(|copy| match NodeRecord::of(copy.id) {
                NodeRecord::Learned(slot) => Some(slot.0),
                NodeRecord::Vote(_) | NodeRecord::Sealed | NodeRecord::Interim => None,
            })
            .collect())
    }
}

/// Has every shard room for the loss of its copies on all the machines
/// `aimed`? The fault engine refuses the wipes that a shard has no room for.
pub(super) fn has_room(ctx: &FaultContext, aimed: &[&str]) -> bool {
    let shards = ctx.shards();
    shards.names().iter().all(|name| {
        let Some(state) = shards.get(name) else {
            return true;
        };
        let holds = |ip: &&&str| {
            let on = |replica: &Replica| replica.address().split(':').next() == Some(**ip);
            state.sets.iter().flatten().any(on)
        };
        let copies = aimed.iter().filter(holds).count();
        copies == 0 || shards.slack(name).is_some_and(|room| room >= copies)
    })
}

/// How many of `members` nodes of `journal` a configuration outlives: the
/// `f` of its size and its quorums.
pub(super) fn outlives(ctx: &FaultContext, journal: JournalRef, members: usize) -> usize {
    let quorum = ctx
        .state()
        .get::<QuorumSystem>(&journal_key(QUORUM, journal));
    match quorum {
        Some(QuorumSystem::Majority) => members.saturating_sub(1) / 2,
        Some(QuorumSystem::Grid { rows, cols }) => rows.min(cols).saturating_sub(1),
        None => 0,
    }
}
