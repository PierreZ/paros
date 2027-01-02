//! The move of [`Steer::RemovedLeader`]: in the settle rounds the only leader
//! moves the journal to a configuration without itself, while a client sends
//! it a write before every tick. Once the move settled, the leader must end
//! its leadership within its own election timeout ([`REMOVED_LEADER_ENDS`]): it refuses
//! each new write, its open rounds decide, and it resigns. In most walks
//! the network loses every vote for those rounds, so its election clock ends the
//! leadership. The walk must then converge on a leader inside its own
//! configuration.
//!
//! A leadership that ends before its move settled starts nothing: the walk moves
//! the next leader out, which may be the same node at a later ballot.

use moonpool_walk::{Cx, sometimes};
use paros_consensus::node::ProposeResult;
use paros_consensus::{Ballot, ColocatedNode, Message, NodeId};

use super::{Cluster, ClusterEvent, Mutant, Steer, Wire, reach};

/// The judge of the move: a write that a client keeps sending never holds a
/// removed leader in its leadership.
pub const REMOVED_LEADER_ENDS: &str =
    "a leader that its own reconfiguration removed ends its leadership";

/// The move of a walk.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum RemovedLeader {
    /// No move yet.
    #[default]
    Waits,
    /// `leader` moves the journal to a configuration without itself, at ballot
    /// `to`. It still led at `settled` ticks since the move settled, and it
    /// `refused` a write. Its open rounds decide within `timeout` ticks, the
    /// election timeout that it drew, or that timeout ends the leadership. When
    /// `starved`, the network loses the votes for its rounds at `to`.
    Leaves {
        leader: NodeId,
        to: Ballot,
        settled: u64,
        timeout: u64,
        refused: bool,
        starved: bool,
    },
    /// The removed leader ended its leadership.
    Gone,
}

impl Cluster {
    /// One settle round of the move, before the nodes tick: start it, send
    /// the leader a write, judge how long it stays.
    pub(super) fn tick_removed_leader(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::RemovedLeader {
            return;
        }
        match self.removed_leader {
            RemovedLeader::Gone => {}
            RemovedLeader::Waits => {
                if let Some((leader, to)) = self.move_the_leader_out(cx) {
                    self.removed_leader = RemovedLeader::Leaves {
                        leader,
                        to,
                        settled: 0,
                        timeout: 0,
                        refused: false,
                        starved: self.flavor.mutant == Some(Mutant::UndrainedLeader)
                            || cx.rng().chance(3, 4),
                    };
                }
            }
            RemovedLeader::Leaves {
                leader,
                to,
                settled,
                timeout,
                refused,
                starved,
            } => {
                let node = self.node(leader).live.as_ref();
                let leads = node.filter(|node| node.is_leader() && node.ballot() <= to);
                let Some(node) = leads else {
                    sometimes!(refused, reach::REMOVED_LEADER);
                    sometimes!(starved && settled > 1, reach::STARVED_LEADER);
                    self.removed_leader = if settled > 0 {
                        RemovedLeader::Gone
                    } else {
                        RemovedLeader::Waits
                    };
                    return;
                };
                // The planted bug stops the clock after this look.
                let timeout = if settled == 0 {
                    node.election_timeout()
                } else {
                    timeout
                };
                let settled = if self.move_settled(leader, to) {
                    settled + 1
                } else {
                    settled
                };
                assert!(
                    settled <= timeout,
                    "{REMOVED_LEADER_ENDS}: node {} still leads {settled} ticks after its move \
                     settled, and its election timeout is {timeout}",
                    leader.0
                );
                let refused = self.write_at(leader, cx) || refused;
                self.removed_leader = RemovedLeader::Leaves {
                    leader,
                    to,
                    settled,
                    timeout,
                    refused,
                    starved,
                };
                if settled > 0 && self.flavor.mutant == Some(Mutant::UndrainedLeader) {
                    let node = self.node_mut(leader).live.as_mut().expect("it leads");
                    node.set_election_timeout(0);
                    cx.record(ClusterEvent::Planted);
                }
            }
        }
    }

    /// The only leader starts a move to the nodes of its pool without itself.
    fn move_the_leader_out(&mut self, cx: &mut Cx<'_, Self>) -> Option<(NodeId, Ballot)> {
        let leaders = self.leaders();
        let [leader] = leaders.as_slice() else {
            return None;
        };
        let leader = *leader;
        let size = Self::index(self.flavor.acceptors);
        let node = self.node_mut(leader).live.as_mut().expect("a leader runs");
        let mut members: Vec<NodeId> = node
            .pool()
            .iter()
            .copied()
            .filter(|id| *id != leader)
            .collect();
        while members.len() > size {
            members.remove(Self::index(cx.rng().below(members.len() as u64)));
        }
        self.move_to(leader, members, cx).map(|to| (leader, to))
    }

    /// The client writes at `leader`: whether it refused.
    pub(super) fn write_at(&mut self, leader: NodeId, cx: &mut Cx<'_, Self>) -> bool {
        let node = self.node(leader).live.as_ref().expect("a leader runs");
        let journal = node.replica().journal();
        let request = self.client.write(&journal, cx);
        let node = self.node_mut(leader).live.as_mut().expect("a leader runs");
        let result = node.propose(vec![request]);
        self.drain_node(leader, cx);
        matches!(result, ProposeResult::NotLeader(_))
    }

    /// Whether node `id` leads at `to`, the ballot of its move, on a
    /// configuration that leaves it out. At an earlier ballot the move still
    /// runs, and the leader takes writes.
    fn leads_from_outside(&self, id: NodeId, to: Ballot) -> bool {
        self.node(id)
            .live
            .as_ref()
            .is_some_and(|node| node.is_leader() && node.ballot() == to && !node.is_acceptor())
    }

    /// Whether node `id` leads from outside its configuration and the move to
    /// `to` settled: from then on it takes no write.
    fn move_settled(&self, id: NodeId, to: Ballot) -> bool {
        self.leads_from_outside(id, to)
            && self
                .node(id)
                .live
                .as_ref()
                .is_some_and(ColocatedNode::is_settled)
    }

    /// Whether the network loses `wire` on its way to node `id`: a vote for a
    /// round of a removed leader that is starved.
    pub(super) fn starves_the_removed_leader(&self, id: NodeId, wire: &Wire) -> bool {
        matches!(wire, Wire::Paxos(Message::Accepted { .. }))
            && matches!(self.removed_leader, RemovedLeader::Leaves { leader, to, starved: true, .. }
                if leader == id && self.leads_from_outside(id, to))
    }

    /// The removed leader is gone, on a walk that has one, and the leader is a
    /// member of the configuration it leads.
    pub(super) fn removed_leader_gone(&self) -> Result<(), String> {
        if self.flavor.steer != Steer::RemovedLeader {
            return Ok(());
        }
        if self.removed_leader != RemovedLeader::Gone {
            return Err(format!("the move is not over: {:?}", self.removed_leader));
        }
        let outside = |id: &NodeId| {
            let node = self.node(*id).live.as_ref();
            node.is_some_and(|node| !node.is_acceptor())
        };
        match self.leaders().into_iter().find(outside) {
            Some(id) => Err(format!("leader {} is outside its configuration", id.0)),
            None => Ok(()),
        }
    }
}
