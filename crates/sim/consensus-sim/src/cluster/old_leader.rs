//! The steer of a [`Steer::OldLeader`] walk: a deposed leader that beats on
//! while a later ballot moves the journal away from its members.
//!
//! The network keeps one leader and `f + 1` other members (the old side)
//! from every message of a later ballot, but for the `Commit`s. The other
//! members elect a leader, which moves the journal onto nodes outside the
//! old side. Once its GC floor is effective, the network loses what the other
//! members of the new configuration would learn. The old side then learns
//! slots of the later ballot that only one node of the new configuration
//! holds, and it reports them to the old leader. A floor point there would
//! drop the votes of the new configuration, and the operator retires the old
//! side: [`FLOOR_HELD`](crate::oracle::ledger::FLOOR_HELD) judges it.

use std::collections::BTreeSet;

use moonpool_walk::{Cx, Phase, sometimes};
use paros_consensus::{Ballot, ColocatedNode, Message, NodeId, Slot};

use super::{Cluster, SLOW_LEARN_TICKS, Steer, TIMEOUT_MIN, TIMEOUT_SPREAD, reach};

/// The ticks for which the old side hears no later ballot: an election, a
/// move, a GC floor and a few writes.
const OLD_SIDE_TICKS: u64 = 150;
/// The ticks between the later GC floor and the retirements: a few writes, and
/// two beats of the old leader.
const RETIRE_AFTER: u64 = 12;
/// The election timeout of the old leader: longer than its side stays cut.
const PATIENT: u64 = 1_000;
/// What every election timeout grows by while an old side is cut, and in the
/// chaos of a [`Steer::SeatedAgain`] walk. With the short clocks of the walk,
/// the later leaders depose one another before one makes its GC floor
/// effective, or hears the reports of its replicas.
const CALM: u64 = 20;
/// The members of a configuration that a walk moves onto.
pub(super) const MOVED_SIZE: usize = 3;

/// A deposed leader and the members that still answer it.
#[derive(Clone, Debug)]
pub(super) struct OldSide {
    leader: NodeId,
    ballot: Ballot,
    nodes: BTreeSet<NodeId>,
    ticks: u64,
    /// The ticks since the later GC floor was effective.
    collected: u64,
}

impl Cluster {
    /// The leader of a ballot above the old side's, while one is cut.
    pub(super) fn later_leader(&self) -> Option<NodeId> {
        let side = self.old_side.as_ref()?;
        self.leaders()
            .into_iter()
            .filter(|id| !side.nodes.contains(id))
            .find(|id| {
                let node = self.node(*id).live.as_ref();
                node.is_some_and(|node| node.ballot() > side.ballot)
            })
    }

    /// What an election timeout drawn now grows by.
    pub(super) fn old_side_patience(&self) -> u64 {
        let seats = self.flavor.steer == Steer::SeatedAgain && !self.calmed;
        if self.old_side.is_some() || seats {
            CALM
        } else {
            0
        }
    }

    /// Whether node `id` is on the old side.
    pub(super) fn on_the_old_side(&self, id: NodeId) -> bool {
        self.old_side
            .as_ref()
            .is_some_and(|side| side.nodes.contains(&id))
    }

    /// Whether an old side is cut.
    pub(super) fn cuts_an_old_side(&self) -> bool {
        self.old_side.is_some()
    }

    /// Whether the network keeps `msg` from node `id` of the old side. The
    /// leader hears only the answers to its beats: a `Commit` of a later
    /// ballot would end its leadership, and a `Recover` its ballot. The others miss
    /// what names a later ballot, but for the `Commit`s, until the operator
    /// retires them: a node retires only once it heard the later GC floor.
    pub(super) fn cut_from(&self, id: NodeId, msg: &Message) -> bool {
        let Some(side) = self.old_side.as_ref().filter(|s| s.nodes.contains(&id)) else {
            return false;
        };
        if id == side.leader {
            return !matches!(msg, Message::HeartbeatAck { from, .. } if side.nodes.contains(from));
        }
        if side.collected >= RETIRE_AFTER {
            return false;
        }
        match msg {
            Message::Prepare { ballot, .. }
            | Message::Accept { ballot, .. }
            | Message::Heartbeat { ballot, .. }
            | Message::Nack { ballot, .. } => *ballot > side.ballot,
            _ => false,
        }
    }

    /// The floor point of the old leader with no regard to its own prefix:
    /// the `f + 1`-th highest report of its side. What the planted
    /// [`Mutant::FloorOfALaterBallot`](super::Mutant::FloorOfALaterBallot)
    /// puts on its beats.
    pub(super) fn floor_of_the_old_side(&self, msg: &Message) -> Option<Slot> {
        let Message::Heartbeat { from, .. } = msg else {
            return None;
        };
        let side = self.old_side.as_ref().filter(|side| side.leader == *from)?;
        let mut held: Vec<Slot> = side
            .nodes
            .iter()
            .filter_map(|id| self.ledger.report_of(&format!("node {}", id.0)))
            .collect();
        held.sort_unstable();
        let nth = self.flavor.failures_of(self.config.members().len()) + 1;
        held.len().checked_sub(nth).map(|i| held[i])
    }

    /// Each node that runs draws a new election timeout.
    pub(super) fn draw_short_clocks(&mut self, cx: &mut Cx<'_, Self>) {
        for site in &mut self.nodes {
            if let Some(node) = site.live.as_mut() {
                node.set_election_timeout(TIMEOUT_MIN + cx.rng().below(TIMEOUT_SPREAD));
            }
        }
    }

    /// One tick of the steer.
    pub(super) fn tick_old_side(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::OldLeader {
            return;
        }
        if cx.phase() == Phase::Settle {
            if self.old_side.take().is_some() || !self.settled_clocks {
                self.settled_clocks = true;
                // The long election timeouts of the steer end with the
                // faults: a member campaigns before a node that left.
                self.draw_short_clocks(cx);
            }
            return;
        }
        let Some(side) = self.old_side.as_mut() else {
            self.cut_an_old_side(cx);
            return;
        };
        side.ticks -= 1;
        let (leader, ballot, over) = (side.leader, side.ballot, side.ticks == 0);
        let leads = |node: &ColocatedNode| node.is_leader() && node.ballot() == ballot;
        if over || !self.node(leader).live.as_ref().is_some_and(leads) {
            self.old_side = None;
            return;
        }
        let Some(later) = self.later_leader() else {
            self.elect_a_later_leader(cx);
            return;
        };
        let node = self.node(later).live.as_ref().expect("a leader is up");
        let members = node.acceptors().members().to_vec();
        let collected = node.gc_effective().is_some();
        if members.iter().any(|id| self.on_the_old_side(*id)) {
            self.reconfigure(cx);
        } else if collected {
            for id in members.into_iter().filter(|id| *id != later) {
                self.slow_learners
                    .entry(id)
                    .or_insert(Some(SLOW_LEARN_TICKS));
            }
            sometimes!(true, reach::OLD_SIDE);
            self.propose(cx);
            self.retire_the_old_side(cx);
        }
    }

    /// The operator retires the members that answer the old leader, a few
    /// beats after the later GC floor lets them go.
    fn retire_the_old_side(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(side) = self.old_side.as_mut() else {
            return;
        };
        side.collected += 1;
        if side.collected < RETIRE_AFTER {
            return;
        }
        let side = side.clone();
        let up = |id: &&NodeId| **id != side.leader && self.node(**id).live.is_some();
        if let Some(id) = side.nodes.iter().find(up) {
            if self.checking.replace(*id) != Some(*id) {
                // A node asks an open check again on its election clock.
                let node = self.node_mut(*id).live.as_mut();
                node.expect("a live node").set_election_timeout(TIMEOUT_MIN);
            }
            self.retire(cx);
        }
    }

    /// Whether a member that answers the old leader is up: the later leader
    /// holds each slot too, so both of them retire before `f + 1` holders
    /// are too few.
    pub(super) fn retires_an_old_side(&self) -> bool {
        self.old_side.as_ref().is_some_and(|side| {
            let up = |id: &NodeId| *id != side.leader && self.node(*id).live.is_some();
            side.nodes.iter().any(up)
        })
    }

    /// Cut a leader and `f + 1` other members from later ballots, when the
    /// members that stay can elect a leader.
    fn cut_an_old_side(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(leader) = self.pick_leader(cx).filter(|_| cx.rng().chance(1, 4)) else {
            return;
        };
        let node = self.node(leader).live.as_ref().expect("a leader is up");
        let ballot = node.ballot();
        let config = node.acceptors().clone();
        if Some(config.failures()) != self.flavor.failures {
            // The nodes boot with the `f` of their size: the operator names
            // the lower one first.
            self.reconfigure(cx);
            return;
        }
        let mut rest: Vec<NodeId> = config
            .members()
            .iter()
            .copied()
            .filter(|id| *id != leader && self.node(*id).live.is_some())
            .collect();
        let mut nodes = BTreeSet::from([leader]);
        while nodes.len() < config.failures() + 2 && !rest.is_empty() {
            let i = Self::index(cx.rng().below(rest.len() as u64));
            nodes.insert(rest.swap_remove(i));
        }
        if !config.contains(leader) || !config.has_phase1_quorum(&rest.into_iter().collect()) {
            return;
        }
        self.old_side = Some(OldSide {
            leader,
            ballot,
            nodes,
            ticks: OLD_SIDE_TICKS,
            collected: 0,
        });
        for site in &mut self.nodes {
            let ticks = if site.id == leader { PATIENT } else { CALM };
            if let Some(node) = site.live.as_mut() {
                node.set_election_timeout(ticks + cx.rng().below(CALM));
            }
        }
        self.elect_a_later_leader(cx);
    }

    /// A member outside the old side campaigns, when none does.
    fn elect_a_later_leader(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(side) = self.old_side.as_ref() else {
            return;
        };
        let leader = self.node(side.leader).live.as_ref();
        let config = leader.expect("the old leader is up").acceptors().clone();
        let others: Vec<NodeId> = config
            .members()
            .iter()
            .copied()
            .filter(|id| !side.nodes.contains(id) && self.node(*id).live.is_some())
            .collect();
        let campaigns = |id: &NodeId| {
            let node = self.node(*id).live.as_ref();
            node.is_some_and(|node| node.role() == paros_consensus::node::NodeRole::Candidate)
        };
        if others.iter().any(campaigns) {
            return;
        }
        if let Some(&id) = cx.rng().pick(&others) {
            let node = self.node_mut(id).live.as_mut();
            node.expect("a live node").campaign();
            self.drain_node(id, cx);
        }
    }
}
