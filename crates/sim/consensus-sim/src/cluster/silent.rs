//! The silence of [`Steer::SilentNode`]: the network loses every message to a
//! member and from it, as when it is down, and then heals. A read round on the
//! row of that member of a grid is never whole meanwhile. The leader has no open
//! round and gets no write (`Cluster::follower_to_cut`), so no slot waits for
//! the member.
//!
//! While the member is silent, a client asks a read at every other reader in
//! every tick, also while an earlier one waits. Each second read goes to the row
//! of the silent member until its reader notes the silence, once a round there
//! stayed open for `READ_SILENT_TICKS`. A read that starts later goes to another
//! row, and is answered at once ([`READ_PAST_SILENCE`]).
//!
//! A round that ends before shows no silence: it expires with its oldest read, and
//! the acceptors of a newer ballot refuse it. Nor does a round that started before
//! the silence, because the reader excuses each round that is not younger than
//! the last answer of the member.
//!
//! In half of the walks another member campaigns in the middle of the silence. A
//! read then waits until its reader holds the basis of the new leader. The silence
//! that the reader knows stays known.
//!
//! Once the network heals, the readers ask on until the row of the member
//! answered a round of each one ([`ROW_SERVES`]).

use std::collections::{BTreeMap, BTreeSet};

use moonpool_walk::{Cx, sometimes};
use paros_consensus::contract::limits::READ_SILENT_TICKS;
use paros_consensus::reader::Reader;
use paros_consensus::{Ballot, ColocatedNode, Message, NodeId};

use super::cut_off::{CUT_TICKS, CutOff};
use super::{Cluster, ClusterEvent, Mutant, Steer, reach};

/// The judge of a silent node: the readers know its row, and wait for no
/// answer of it.
pub const READ_PAST_SILENCE: &str = "a read does not wait for a node that is silent";

/// The judge of a silent node that came back: its row serves reads again.
pub const ROW_SERVES: &str = "the row of a node that came back serves reads again";

/// The ticks after which a reader knows the silence, from the start of a round on
/// the row of the member. A read asked from then on goes past it, also one that
/// waits in its lane: a tick notes the silence before it sends what the lanes
/// hold.
const KNOWN_TICKS: u64 = READ_SILENT_TICKS;

/// The most ticks a read waits past a silence that its reader knows: the one of
/// its lane, and the one of its answer.
const PROMPT_TICKS: u64 = 2;

/// The tick of the silence at which another member may campaign: every reader knows
/// the silence, and ticks are left to read on.
const CAMPAIGN_AT: u64 = CUT_TICKS / 3;

/// The state of a walk with a silence.
#[derive(Clone, Debug, Default)]
pub(super) struct Silence {
    /// The reads that no reader answered yet: each one with the host of its reader and the ticks of the silence that
    /// were over when it was asked.
    waiting: Vec<(NodeId, u64, u64)>,
    /// What the reader of each host asked the row of the member. A reader that
    /// notes another member after the faults asks that row late.
    asked: BTreeMap<NodeId, Asked>,
    /// For each host, the last tick of the silence at which its reader did not
    /// hold the basis of the only leader.
    behind: BTreeMap<NodeId, u64>,
    /// The ballot of the leader that lost its leadership in the silence.
    deposed: Option<Ballot>,
    /// The hosts whose reader forgot the silence at the new leadership, a planted
    /// bug.
    forgot: BTreeSet<NodeId>,
    /// The hosts of the readers that the row of the member served since it came
    /// back.
    served: BTreeSet<NodeId>,
}

/// The rounds of one reader on the row of the silent member, in the ticks of the
/// silence.
#[derive(Clone, Debug, Default)]
struct Asked {
    /// The tick at which each round that is open started. `None` for one that the
    /// last answer of the member may excuse.
    open: BTreeMap<u64, Option<u64>>,
    /// The last tick at which a round ended. Its reads were asked before, and
    /// start again.
    ended: u64,
    /// The first tick at which a read goes past the member, once a round lasted
    /// long enough to show the silence. No later round moves it.
    known: Option<u64>,
}

impl Asked {
    /// The rounds `on_row` are open at tick `now`. A new one started at `start`.
    fn observe(&mut self, on_row: &BTreeSet<u64>, start: Option<u64>, now: u64) {
        let before = self.open.len();
        self.open.retain(|round, _| on_row.contains(round));
        if self.open.len() < before {
            self.ended = now;
        }
        for round in on_row {
            self.open.entry(*round).or_insert(start);
        }
        if self.known.is_none() {
            let first = self.open.values().flatten().min();
            let shown = first.map(|start| start + KNOWN_TICKS);
            self.known = shown.filter(|shown| now >= *shown);
        }
    }

    /// The first tick at which a read must go past the member, if there is one
    /// yet. Without a round on the row, no read waits for it.
    fn known(&self) -> Option<u64> {
        self.known
            .or_else(|| self.open.is_empty().then_some(self.ended))
    }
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
                    let now = CUT_TICKS - left;
                    if now == CAMPAIGN_AT && cx.rng().chance(1, 2) {
                        self.depose_in_silence(node, cx);
                    }
                    self.ask_past_silence(node, now, cx);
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

    /// A member that is not the silent `node` campaigns above the leader.
    fn depose_in_silence(&mut self, node: NodeId, cx: &mut Cx<'_, Self>) {
        let leaders = self.leaders();
        let [leader] = leaders.as_slice() else {
            return;
        };
        let live = self.node(*leader).live.as_ref().expect("a leader runs");
        let ballot = live.ballot();
        let members = live.acceptors().members();
        let others = members.iter().filter(|id| *id != leader && **id != node);
        let others: Vec<NodeId> = others.copied().collect();
        let Some(id) = cx.rng().pick(&others).copied() else {
            return;
        };
        self.silence.deposed = Some(ballot);
        let live = self.node_mut(id).live.as_mut().expect("a member runs");
        live.campaign_above(ballot);
        self.drain_node(id, cx);
    }

    /// Whether the reader at `host` holds the basis of a leader that came in the
    /// silence.
    fn reads_on_the_new_basis(&self, host: NodeId) -> bool {
        let basis = self.readers.get(&host).and_then(Reader::basis);
        let basis = basis.map(|basis| basis.since);
        self.silence.deposed.is_some_and(|old| basis > Some(old))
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
        self.observe_the_row(node, Some(now), now);
    }

    /// What each reader asks the row of the silent `node` at tick `now`. A round
    /// that is new started at `start`.
    fn observe_the_row(&mut self, node: NodeId, start: Option<u64>, now: u64) {
        for (host, reader) in &self.readers {
            let open = reader.rounds().pending().iter();
            let on_row = open.filter(|open| open.config().is_phase1_addressee(node, open.row()));
            let on_row = on_row.map(paros_consensus::quorum_read::QuorumRead::ctx);
            let asked = self.silence.asked.entry(*host).or_default();
            asked.observe(&on_row.collect(), start, now);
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
        }
        // A new round started in the tick of the readers that is just over, one
        // tick after the reads of the ask before it. At the start of the silence
        // it is older.
        self.observe_the_row(node, (now > 0).then_some(now), now);
        let reads = &self.reads;
        let before = self.silence.waiting.len();
        self.silence
            .waiting
            .retain(|(_, ctx, _)| !reads.is_answered(*ctx));
        let answered = self.silence.waiting.len() < before;
        let mut hosts = self.live_hosts().into_iter().filter(|host| *host != node);
        let renewed = hosts.all(|host| self.reads_on_the_new_basis(host));
        sometimes!(answered && renewed, reach::SILENT_NEW_LEADER);
        let silence = &self.silence;
        let late = |(host, _, asked): &&(NodeId, u64, u64)| {
            let behind = silence.behind.get(host).copied().unwrap_or(0);
            now - (*asked).max(behind) > PROMPT_TICKS
        };
        let known = |host: &NodeId| silence.asked.get(host).map_or(Some(0), Asked::known);
        let mut stalled = silence.waiting.iter().filter(late);
        sometimes!(stalled.clone().next().is_some(), reach::SILENT_ROW_ASKED);
        if let Some((host, _, asked)) =
            stalled.find(|(host, _, asked)| known(host).is_some_and(|known| *asked >= known))
        {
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

    /// The bugs of a reader that forgets the silent node: it answers the reader at
    /// `host` on a round that does not count it. [`Mutant::AnswersNoRound`]: on
    /// each one. [`Mutant::ForgetsAtLeadership`]: once, when the reader holds the
    /// basis of a new leader.
    pub(super) fn answer_no_round(&mut self, host: NodeId, cx: &mut Cx<'_, Self>) {
        let plants = match self.flavor.mutant {
            Some(Mutant::AnswersNoRound) => true,
            Some(Mutant::ForgetsAtLeadership) => {
                self.reads_on_the_new_basis(host) && !self.silence.forgot.contains(&host)
            }
            _ => false,
        };
        if !plants {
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
            self.silence.forgot.insert(host);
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
