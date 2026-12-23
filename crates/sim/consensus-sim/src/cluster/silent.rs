//! The silence of [`Steer::SilentNode`]: the network loses every message to a
//! member and from it, as when it is down, and then heals. A read round on the
//! row of that member of a grid is never whole meanwhile. The leader has no open
//! round and gets no write (`Cluster::follower_to_cut`), so no slot waits for
//! the member.
//!
//! While the member is silent, a client asks a read at every other reader in
//! every tick, also while an earlier one waits. Each second read goes to the row
//! of the silent member until its reader notes the silence, `READ_SILENT_TICKS`
//! after its first question to that row. A read that starts later goes to another
//! row, and is answered at once ([`READ_PAST_SILENCE`]).
//!
//! A log that still heals may ask for a new round meanwhile. An acceptor of the
//! new ballot refuses the rounds on the older basis, and a new basis starts the
//! rounds of a reader again, so the clocks of a reader start when it holds the
//! basis of the leader.
//!
//! Once the network heals, the readers ask on until the row of the member
//! answered a round of each one ([`ROW_SERVES`]).

use std::collections::{BTreeMap, BTreeSet};

use moonpool_walk::{Cx, sometimes};
use paros_consensus::contract::limits::READ_SILENT_TICKS;
use paros_consensus::{ColocatedNode, Message, NodeId};

use super::cut_off::{CUT_TICKS, CutOff};
use super::{Cluster, ClusterEvent, Mutant, Steer, reach};

/// The judge of a silent node: the readers know its row, and wait for no
/// answer of it.
pub const READ_PAST_SILENCE: &str = "a read does not wait for a node that is silent";

/// The judge of a silent node that came back: its row serves reads again.
pub const ROW_SERVES: &str = "the row of a node that came back serves reads again";

/// The ticks after which a reader knows the silence, from its first question to
/// the row of the member. A read asked from then on goes past it, also one that
/// waits in its lane: a tick notes the silence before it sends what the lanes
/// hold.
const KNOWN_TICKS: u64 = READ_SILENT_TICKS;

/// The most ticks a read waits past a silence that its reader knows: the one of
/// its lane, and the one of its answer.
const PROMPT_TICKS: u64 = 2;

/// The reads that no reader answered yet, and the readers that the row of the
/// member served since it came back.
#[derive(Clone, Debug, Default)]
pub(super) struct Silence {
    /// Each read with the host of its reader and the ticks of the silence that
    /// were over when it was asked.
    waiting: Vec<(NodeId, u64, u64)>,
    /// For each host, the tick of the silence at which its reader first asked
    /// the row of the member. A reader that notes another member after the
    /// faults asks that row late.
    first_asked: BTreeMap<NodeId, u64>,
    /// For each host, the last tick of the silence at which its reader did not
    /// hold the basis of the only leader.
    behind: BTreeMap<NodeId, u64>,
    /// The hosts of those readers.
    served: BTreeSet<NodeId>,
}

impl Cluster {
    /// Whether the readers of the settle rounds ask a new read after each
    /// answer.
    pub(super) fn reads_go_on(&self) -> bool {
        matches!(self.cut_off, CutOff::Open { .. } | CutOff::Returned { .. })
    }

    /// One settle round of the silence: open it, judge the readers, end it.
    pub(super) fn tick_silence(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::SilentNode {
            return;
        }
        match self.cut_off {
            CutOff::Healed => {}
            CutOff::Waits => {
                if let Some((node, _)) = self.follower_to_cut(cx) {
                    self.cut_off = CutOff::Open {
                        node,
                        left: CUT_TICKS,
                    };
                }
            }
            CutOff::Open { node, left } => {
                self.judge_past_silence(node, CUT_TICKS - left);
                self.cut_off = if left == 0 {
                    self.settle_reads.clear();
                    CutOff::Returned { node }
                } else {
                    self.ask_past_silence(node, CUT_TICKS - left, cx);
                    CutOff::Open {
                        node,
                        left: left - 1,
                    }
                };
            }
            CutOff::Returned { .. } => {
                let mut hosts = self.live_hosts().into_iter();
                if hosts.all(|host| self.silence.served.contains(&host)) {
                    sometimes!(true, reach::SILENT_ROW_SERVES);
                    self.settle_reads.clear();
                    self.cut_off = CutOff::Healed;
                }
            }
        }
    }

    /// A read at the reader of each host but the silent `node`, at tick `now`
    /// of the silence.
    fn ask_past_silence(&mut self, node: NodeId, now: u64, cx: &mut Cx<'_, Self>) {
        for host in self.live_hosts() {
            if host == node {
                continue;
            }
            let ctx = self.next_ctx;
            self.next_ctx += 1;
            self.linearizable_read(host, host, ctx, cx);
            self.silence.waiting.push((host, ctx, now));
        }
    }

    /// [`READ_PAST_SILENCE`] at tick `now` of the silence.
    fn judge_past_silence(&mut self, node: NodeId, now: u64) {
        let leaders = self.leaders();
        let leads = match leaders.as_slice() {
            [leader] => self.node(*leader).live.as_ref(),
            _ => None,
        };
        let led = leads.map(ColocatedNode::ballot);
        for (host, reader) in &self.readers {
            if led.is_none() || reader.basis().map(|basis| basis.since) != led {
                self.silence.behind.insert(*host, now);
            }
            let mut open = reader.rounds().pending().iter();
            if open.any(|open| open.config().is_phase1_addressee(node, open.row())) {
                // The round opened in the last tick, and it stays open.
                let last = now.saturating_sub(1);
                self.silence.first_asked.entry(*host).or_insert(last);
            }
        }
        let reads = &self.reads;
        self.silence
            .waiting
            .retain(|(_, ctx, _)| !reads.is_answered(*ctx));
        let Silence {
            waiting,
            first_asked,
            behind,
            ..
        } = &self.silence;
        let current = |host: &NodeId| behind.get(host).copied().unwrap_or(0);
        let late = |(host, _, asked): &&(NodeId, u64, u64)| {
            now - (*asked).max(current(host)) > PROMPT_TICKS
        };
        // A reader that never asked the row has no read that waits for it.
        let known = |host: &NodeId| {
            let first = first_asked.get(host);
            first.map_or(0, |first| (*first).max(current(host)) + KNOWN_TICKS)
        };
        let mut stalled = waiting.iter().filter(late);
        sometimes!(stalled.clone().next().is_some(), reach::SILENT_ROW_ASKED);
        if let Some((host, _, asked)) = stalled.find(|(host, _, asked)| *asked >= known(host)) {
            panic!(
                "{READ_PAST_SILENCE}: a read of the reader of {}, asked at tick {asked} of the \
                 silence of node {}, waits at tick {now}",
                host.0, node.0
            );
        }
    }

    /// The open round that `msg` answers at the reader of `host`, when that
    /// round needs the node that came back.
    pub(super) fn round_of_the_returned(&self, host: NodeId, msg: &Message) -> Option<u64> {
        let (CutOff::Returned { node }, Message::PreReadAck { ctx, .. }) = (self.cut_off, msg)
        else {
            return None;
        };
        let rounds = self.readers[&host].rounds();
        let round = rounds.pending().iter().find(|round| round.ctx() == *ctx)?;
        let needs = round.config().is_phase1_addressee(node, round.row());
        needs.then_some(*ctx)
    }

    /// The reader at `host` has no `round` open any more, and no refusal ended
    /// it: the row of the node that came back served.
    pub(super) fn served_by_the_returned(&mut self, host: NodeId, round: u64) {
        let mut open = self.readers[&host].rounds().pending().iter();
        if open.all(|open| open.ctx() != round) {
            self.silence.served.insert(host);
        }
    }

    /// The [`Mutant::AnswersNoRound`] bug: the silent node answers the reader
    /// at `host` on each round that does not count it.
    pub(super) fn answer_no_round(&mut self, host: NodeId, cx: &mut Cx<'_, Self>) {
        if self.flavor.mutant != Some(Mutant::AnswersNoRound) {
            return;
        }
        let Some(node) = self.cut_off_node() else {
            return;
        };
        let reader = self.readers.get_mut(&host).expect("a reader");
        let mut open = reader.rounds().pending().iter();
        let other = open.find(|open| !open.config().is_phase1_addressee(node, open.row()));
        if let Some(ctx) = other.map(paros_consensus::quorum_read::QuorumRead::ctx) {
            cx.record(ClusterEvent::Planted);
            reader.step(Message::PreReadAck {
                from: node,
                ctx,
                watermark: None,
                config_since: None,
            });
        }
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

    /// [`ROW_SERVES`] at the end of a walk.
    pub(super) fn silent_row_serves(&self) -> Result<(), String> {
        if let CutOff::Returned { node } = self.cut_off {
            return Err(format!(
                "{ROW_SERVES}: the row of node {} served only the readers of {:?}",
                node.0, self.silence.served
            ));
        }
        Ok(())
    }
}
