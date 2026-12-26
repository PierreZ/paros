//! The cut of [`Steer::CutOffNode`]: a member campaigns, and the network
//! loses every message between it and the other parties, except the
//! `PreRead`s it gets and the answers it sends. Its campaign never wins. The
//! leader has no open round and gets no write, and no slot to fill that needs
//! the cut-off node, so it opens no later ballot: the promise of the cut-off
//! node stays above the leadership in force (the walk asserts it),
//! and the node refuses every read on its basis. The other members hold a
//! quorum of each read: a grid has another row, and a majority has another
//! majority.
//!
//! A leader fills the slots up to a vote of an earlier ballot that its Phase 1
//! did not see (`fill_to_watermark` in `paros_consensus::node`). A majority
//! closes that round in the cut. On a grid, the column of the round can hold
//! the cut-off node: the round then never closes, and the leader takes a later
//! ballot, as it must.
//!
//! The cut opens on the first settle round with one leader that every member
//! follows, and on a grid with no such vote, and closes after [`CUT_TICKS`].
//! While it is open, no reader goes [`SILENT_TICKS`] with no answer
//! ([`READ_PAST_REFUSAL`]). Then the network heals, and the walk must converge
//! as any other.

use moonpool_walk::{Cx, sometimes};
use paros_consensus::contract::limits::READ_TTL_TICKS;
use paros_consensus::membership::QuorumSystem;
use paros_consensus::{Ballot, Message, NodeId};

use super::{Cluster, Envelope, Party, Steer, Wire, reach};

/// The judge of the cut: the other acceptors serve each read that the cut-off
/// node refuses.
pub const READ_PAST_REFUSAL: &str = "a read is answered while a cut-off node refuses it";

/// The settle rounds the cut lasts: a few read windows, so that a reader
/// that a refusal stops goes silent within it.
pub(super) const CUT_TICKS: u64 = 3 * READ_TTL_TICKS;

/// The most ticks a reader goes with no answer while the cut is open: one
/// read window, and the tick that asks the read again.
const SILENT_TICKS: u64 = READ_TTL_TICKS + 1;

/// The cut of a walk.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum CutOff {
    /// No cut yet.
    #[default]
    Waits,
    /// `node` is cut off, for `left` more ticks.
    Open { node: NodeId, left: u64 },
    /// The network healed after a silence (`cluster/silent.rs`): the readers ask
    /// on until each one was served by the row of `node`.
    Returned { node: NodeId },
    /// The network healed, and the walk goes on as any other.
    Healed,
}

impl Cluster {
    /// The node that is cut off now.
    pub(super) fn cut_off_node(&self) -> Option<NodeId> {
        match self.cut_off {
            CutOff::Open { node, .. } => Some(node),
            CutOff::Waits | CutOff::Returned { .. } | CutOff::Healed => None,
        }
    }

    /// Whether the cut loses `envelope`, sent by node `from`.
    pub(super) fn lost_to_the_cut(&self, from: NodeId, envelope: &Envelope) -> bool {
        let Some(node) = self.cut_off_node() else {
            return false;
        };
        let reads = self.flavor.steer == Steer::CutOffNode
            && matches!(
                envelope.msg,
                Wire::Paxos(Message::PreRead { .. } | Message::PreReadAck { .. })
            );
        (from == node || envelope.to == Party::Node(node)) && !reads
    }

    /// One settle round of the cut: open it, judge the readers, close it.
    pub(super) fn tick_cut_off(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::CutOffNode {
            return;
        }
        match self.cut_off {
            CutOff::Returned { .. } | CutOff::Healed => {}
            CutOff::Waits => {
                // The beats tell the leader of each vote past its log, so the
                // fill ends this wait.
                if self.fill_needs_every_member() {
                    return;
                }
                let Some((node, above)) = self.follower_to_cut(cx) else {
                    return;
                };
                self.cut_off = CutOff::Open {
                    node,
                    left: CUT_TICKS,
                };
                self.settle_reads.clear();
                let live = self.node_mut(node).live.as_mut().expect("a live node");
                live.campaign_above(above);
                self.drain_node(node, cx);
            }
            CutOff::Open { node, left } => {
                self.assert_refuses(node);
                for (host, read) in &self.settle_reads {
                    assert!(
                        read.silent() <= SILENT_TICKS,
                        "{READ_PAST_REFUSAL}: the reader of {} got no answer for {} ticks, with node {} \
                         cut off",
                        host.0,
                        read.silent(),
                        node.0,
                    );
                }
                self.cut_off = if left == 0 {
                    // The judge of the settle rounds asks new reads.
                    self.settle_reads.clear();
                    CutOff::Healed
                } else {
                    CutOff::Open {
                        node,
                        left: left - 1,
                    }
                };
            }
        }
    }

    /// The cut-off node promised above every leader, so it refuses each read.
    fn assert_refuses(&self, node: NodeId) {
        let live = self.node(node).live.as_ref();
        let promised = live.expect("a cut-off node runs").acceptor().promised();
        for leader in self.leaders() {
            let ballot = self
                .node(leader)
                .live
                .as_ref()
                .expect("a leader runs")
                .ballot();
            assert!(
                promised > ballot,
                "node {} is cut off at {promised:?}, not above the leader at {ballot:?}",
                node.0
            );
        }
    }

    /// Whether a member of a grid holds a vote at a slot that a leader did not
    /// allocate: a leader that hears of it opens a round there, and the round
    /// needs its whole column.
    fn fill_needs_every_member(&self) -> bool {
        self.leaders().into_iter().any(|leader| {
            let live = self.node(leader).live.as_ref().expect("a leader runs");
            let next = live.proposer().next_slot();
            let grid = matches!(live.acceptors().quorum_system(), QuorumSystem::Grid { .. });
            grid && live.acceptors().members().iter().any(|id| {
                self.node(*id).live.as_ref().is_some_and(|node| {
                    let acceptor = node.acceptor();
                    let voted = acceptor.records().keys().next_back();
                    voted.max(acceptor.faulty().keys().next_back()) >= Some(&next)
                })
            })
        })
    }

    /// A member to cut off, and the ballot of the only leader: every member
    /// runs and holds the read basis of that leader, and the leader has no
    /// open round.
    pub(super) fn follower_to_cut(&self, cx: &mut Cx<'_, Self>) -> Option<(NodeId, Ballot)> {
        let leaders = self.leaders();
        let [leader] = leaders.as_slice() else {
            return None;
        };
        let live = self.node(*leader).live.as_ref()?;
        let ballot = live.ballot();
        let members = live.acceptors().members();
        let follow = members.iter().all(|id| {
            self.node(*id).live.as_ref().is_some_and(|node| {
                node.acceptor().promised() <= ballot
                    && node.read_basis().is_some_and(|basis| basis.since == ballot)
            })
        });
        if !follow || !live.proposer().rounds().by_slot().is_empty() {
            return None;
        }
        let others: Vec<NodeId> = members.iter().copied().filter(|id| id != leader).collect();
        cx.rng().pick(&others).map(|id| (*id, ballot))
    }

    /// The cut healed, on a walk that has one.
    pub(super) fn cut_healed(&self) -> Result<(), String> {
        let cuts = matches!(self.flavor.steer, Steer::CutOffNode | Steer::SilentNode);
        if cuts && self.cut_off != CutOff::Healed {
            return Err(format!("the cut is not over: {:?}", self.cut_off));
        }
        Ok(())
    }

    /// The reader at `host` got an answer: the walk reached the case when
    /// the node that is cut off now refused a round of that reader.
    pub(super) fn answered_past_the_cut(&self, host: NodeId) {
        sometimes!(
            self.cut_off_node().is_some() && self.refused_in_the_cut.contains(&host),
            reach::CUT_OFF_READ
        );
    }
}
