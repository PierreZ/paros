//! The cut of [`Steer::CutOffNode`]: a member campaigns, and the network
//! loses every message between it and the other parties, except the
//! `PreRead`s it gets and the answers it sends. Its campaign never wins. The
//! leader has no open round and gets no write, so it opens no later ballot:
//! the promise of the cut-off node stays above the leadership in force (the
//! walk asserts it), and the node refuses every read on its basis. The other members hold a quorum of each read:
//! a grid has another row, and a majority has another majority.
//!
//! The cut opens on the first settle round with one leader that every member
//! follows, and closes after [`CUT_TICKS`]. While it is open, no reader goes
//! [`SILENT_TICKS`] with no answer ([`READ_PAST_REFUSAL`]). Then the network
//! heals, and the walk must converge as any other.
//!
//! In a walk of [`Steer::SilentNode`] the node does not campaign, and the
//! network loses the `PreRead`s and their answers too: the node is silent, as
//! one that is down. A round on its row of a grid is never whole. A reader
//! finds that out within one read window. From there each read goes to another
//! row, so no reader waits [`READ_SILENT_TICKS`] for an answer
//! ([`READ_PAST_SILENCE`]). Once the network heals, the readers ask on until
//! each one opened a round on the row of that node ([`ROW_SERVES`]).

use moonpool_walk::{Cx, sometimes};
use paros_consensus::contract::limits::{READ_SILENT_TICKS, READ_TTL_TICKS};
use paros_consensus::reader::Reader;
use paros_consensus::{Ballot, Message, NodeId};

use super::{Cluster, ClusterEvent, Envelope, Mutant, Party, Steer, Wire, reach};

/// The judge of the cut: the other acceptors serve each read that the cut-off
/// node refuses.
pub const READ_PAST_REFUSAL: &str = "a read is answered while a cut-off node refuses it";

/// The judge of a silent node: the readers know its row, and wait for no
/// answer of it.
pub const READ_PAST_SILENCE: &str = "a read does not wait for a node that is silent";

/// The judge of a silent node that came back: its row serves reads again.
pub const ROW_SERVES: &str = "the row of a node that came back serves reads again";

/// The settle rounds the cut lasts: a few read windows, so that a reader
/// that a refusal stops goes silent within it.
const CUT_TICKS: u64 = 3 * READ_TTL_TICKS;

/// The most ticks a reader goes with no answer while the cut is open: one
/// read window, and the tick that asks the read again.
const SILENT_TICKS: u64 = READ_TTL_TICKS + 1;

/// The ticks of the cut after which no reader waits for a silent node: the
/// first read on its row waits one read window, then the reader asks it again
/// and gets the answer.
const KNOWN_TICKS: u64 = SILENT_TICKS + READ_SILENT_TICKS;

/// The cut of a walk.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum CutOff {
    /// No cut yet.
    #[default]
    Waits,
    /// `node` is cut off, for `left` more ticks.
    Open { node: NodeId, left: u64 },
    /// The network healed, and the readers ask on until each one opened a round
    /// on the row of `node`, which was silent.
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

    /// Whether the readers ask a new read after each answer.
    pub(super) fn reads_go_on(&self) -> bool {
        matches!(self.cut_off, CutOff::Open { .. } | CutOff::Returned { .. })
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
        let silent = self.flavor.steer == Steer::SilentNode;
        if self.flavor.steer != Steer::CutOffNode && !silent {
            return;
        }
        match self.cut_off {
            CutOff::Healed => {}
            CutOff::Returned { node } => {
                let mut others = self.settle_reads.keys().filter(|host| **host != node);
                if others.all(|host| self.back_on_the_row.contains(host)) {
                    sometimes!(true, reach::SILENT_ROW_SERVES);
                    self.settle_reads.clear();
                    self.cut_off = CutOff::Healed;
                }
            }
            CutOff::Waits => {
                let Some((node, above)) = self.follower_to_cut(cx) else {
                    return;
                };
                self.cut_off = CutOff::Open {
                    node,
                    left: CUT_TICKS,
                };
                self.settle_reads.clear();
                if silent {
                    return;
                }
                let live = self.node_mut(node).live.as_mut().expect("a live node");
                live.campaign_above(above);
                self.drain_node(node, cx);
            }
            CutOff::Open { node, left } if silent => {
                self.judge_past_silence(node, left);
                self.cut_off = if left == 0 {
                    CutOff::Returned { node }
                } else {
                    CutOff::Open {
                        node,
                        left: left - 1,
                    }
                };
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

    /// [`READ_PAST_SILENCE`], once each reader had a read window to find the
    /// silence out.
    fn judge_past_silence(&self, node: NodeId, left: u64) {
        let slowest = self.settle_reads.values().map(|read| read.silent()).max();
        sometimes!(
            slowest.is_some_and(|ticks| ticks >= READ_SILENT_TICKS),
            reach::SILENT_ROW_ASKED
        );
        if CUT_TICKS - left <= KNOWN_TICKS {
            return;
        }
        for (host, read) in &self.settle_reads {
            assert!(
                read.silent() < READ_SILENT_TICKS,
                "{READ_PAST_SILENCE}: the reader of {} got no answer for {} ticks, with node {} \
                 silent",
                host.0,
                read.silent(),
                node.0,
            );
        }
    }

    /// Whether the open `round` of `reader` counts the answer of `node`.
    fn asks_the_node(reader: &Reader, round: u64, node: NodeId) -> bool {
        let mut rounds = reader.rounds().pending().iter();
        let round = rounds.find(|open| open.ctx() == round);
        round.is_some_and(|open| open.config().is_phase1_addressee(node, open.row()))
    }

    /// The reader at `host` opened `round`: note the first one on the row of a
    /// node that came back.
    pub(super) fn note_round(&mut self, host: NodeId, round: u64) {
        if let CutOff::Returned { node } = self.cut_off
            && Self::asks_the_node(&self.readers[&host], round, node)
        {
            self.back_on_the_row.insert(host);
        }
    }

    /// The [`Mutant::AnswersNoRound`] bug: the silent node answers the reader
    /// at `host` on each round that does not count it.
    pub(super) fn plant_at_the_reader(&mut self, host: NodeId, cx: &mut Cx<'_, Self>) {
        let Some(node) = self.cut_off_node() else {
            return;
        };
        if self.flavor.mutant != Some(Mutant::AnswersNoRound) {
            return;
        }
        let reader = self.readers.get_mut(&host).expect("a reader");
        let Some(open) = reader.rounds().pending().iter().find(|open| {
            // The question that the round of another row carries to the node.
            !open.config().is_phase1_addressee(node, open.row())
        }) else {
            return;
        };
        let answer = Message::PreReadAck {
            from: node,
            ctx: open.ctx(),
            watermark: None,
            config_since: None,
        };
        cx.record(ClusterEvent::Planted);
        reader.step(answer);
    }

    /// Whether a planted bug loses `msg`, the answer of a node that came back
    /// ([`Mutant::DeafToTheReturned`]).
    pub(super) fn hides_the_returned(&self, msg: &Message) -> bool {
        self.flavor.mutant == Some(Mutant::DeafToTheReturned)
            && matches!(
                (self.cut_off, msg),
                (CutOff::Returned { node }, Message::PreReadAck { from, .. }) if node == *from
            )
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

    /// A member to cut off, and the ballot of the only leader: every member
    /// runs and holds the read basis of that leader, and the leader has no
    /// open round.
    fn follower_to_cut(&self, cx: &mut Cx<'_, Self>) -> Option<(NodeId, Ballot)> {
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
        if let CutOff::Returned { node } = self.cut_off {
            return Err(format!(
                "{ROW_SERVES}: only the readers of {:?} asked the row of node {}",
                self.back_on_the_row, node.0
            ));
        }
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
