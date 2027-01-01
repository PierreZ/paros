//! The member of [`Steer::LostMember`]: when the faults stop, one member of a
//! grid that the seed draws stays down, or gets each message late, and a client
//! writes at the leader before every tick. The leadership must last
//! ([`STEADY_GRID`]): a column decides only with every member, so a slot in the
//! column of this one waits for a new round, and a leader that goes on giving
//! slots to that column campaigns again for as long as the client writes.
//!
//! - When the member is down, a member of the other column may be slow: that column
//!   still decides, and must get every slot.
//! - In a third of the walks with proxy leaders, the member answers the leader and
//!   no proxy leader reaches it, and a member of the other column is slow. So the
//!   leader takes the good column for the lost one. The writes must still advance
//!   ([`GRID_ADVANCES`]); the leadership need not last.
//! - In half of the other walks each member is well again once the leadership
//!   lasted. The leader must then give slots to the column that it skipped
//!   ([`COLUMN_SERVES`]).
//! - With no proxy leader the leader skips in every round: once the others
//!   answered some beats, no slot goes to the column of a member that is down
//!   ([`NO_LOST_COLUMN`]).
//!
//! A slow member waits for a leader longer by its own round trip, and leads with
//! that wait. A shorter one is outside the contract of
//! `ColocatedNode::set_election_timeout`.
//!
//! A proxy leader may stay down too, as in every walk with proxy leaders: one
//! failure of each role is inside the contract.

use std::collections::BTreeMap;

use moonpool_walk::{Cx, Model, sometimes};
use paros_consensus::membership::QuorumSystem;
use paros_consensus::node::{Delegation, LATE_BEATS};
use paros_consensus::{Ballot, Message, NodeId, Slot};

use super::{
    Cluster, ClusterEvent, Envelope, Mutant, Party, Steer, TIMEOUT_MIN, TIMEOUT_SPREAD, Wire, reach,
};

/// The judge of a member that stays down or slow: the writes that a client
/// keeps sending never make the leader campaign again without end.
pub const STEADY_GRID: &str = "a leader outlasts a member of a grid that is down or slow";

/// The judge of a member that is well again: the leader gives slots to its
/// column.
pub const COLUMN_SERVES: &str = "the column of a member that came back gets slots again";

/// The judge of a member that answers the leader and that no proxy leader
/// reaches: the journal goes on past its column.
pub const GRID_ADVANCES: &str = "the writes advance past a member that no proxy leader reaches";

/// The judge of a leader with no proxy leader that heard the others answer and the
/// member that is down not: it gives no write to the column of that member, at any
/// ballot. A unit test of the core judges the slots that a leader recovers
/// (`node/tests/columns.rs`).
pub const NO_LOST_COLUMN: &str = "a leader gives no write to a column that it knows is lost";

/// The beats after which a leader knows that a member is down: it counts the member
/// from the first one, and each other member answered the one that makes the column late.
const KNOWS_BEATS: u64 = LATE_BEATS + 1;

/// The slots that the journal must choose past such a member: each pair of a
/// proxy leader and a column comes two times. The settle rounds leave room for
/// the rounds that skip, where each ballot waits for an election timeout.
const ADVANCE: u64 = 12;

/// The ticks that a message takes to a member that is slow beside the lost one:
/// late enough for the leader to skip its column, and below any election timeout.
const SLOW: u64 = TIMEOUT_MIN - 1;

/// The ticks for which one leader leads at one ballot under the writes. A slot
/// in a column that does not decide ends the ballot within one election timeout,
/// so a few of them show that no slot goes there.
const STEADY_TICKS: u64 = 4 * (TIMEOUT_MIN + TIMEOUT_SPREAD);

/// The most ticks that a message to the slow member takes, longer than any
/// election timeout: the walk meets a member that is fast enough for a round,
/// and one that is not.
const SLOWEST: u64 = TIMEOUT_MIN + TIMEOUT_SPREAD;

/// What a [`Steer::LostMember`] walk does now.
#[derive(Clone, Debug, Default)]
pub(super) struct LostMember {
    /// The member that is down or slow. `None` before the faults stop.
    id: Option<NodeId>,
    /// The member that no proxy leader reaches, when it is this one.
    cut: Option<NodeId>,
    /// The messages of a member that is slow: this one, or one of the other
    /// column.
    slow: Option<Slow>,
    /// What each node sent as a leader since the faults stopped.
    beats: BTreeMap<NodeId, Beats>,
    writes: Writes,
}

/// The beats of one node, over all its ballots.
#[derive(Clone, Copy, Debug, Default)]
struct Beats {
    sent: u64,
    /// The newest one that each member but the one that is down answered. An answer
    /// to a beat of an earlier ballot does not count.
    answered: u64,
}

impl Beats {
    /// The leader sends one more beat, after `ticks` of them at its ballot. The answer
    /// to a beat is at the leader after `answer_ticks`. Returns whether the leader knows
    /// that a member that answered none of them is down.
    fn sends(&mut self, ticks: u64, answer_ticks: u64) -> bool {
        if ticks > answer_ticks {
            self.answered = self.sent - answer_ticks;
        }
        self.sent += 1;
        self.answered >= KNOWS_BEATS
    }
}

/// The messages to a slow member: each one takes `ticks` ticks.
#[derive(Clone, Debug)]
struct Slow {
    id: NodeId,
    ticks: u64,
    /// The messages on their way, and the ticks each still takes.
    held: Vec<(u64, Envelope)>,
}

impl LostMember {
    /// The ticks from a beat to the answer of the slowest member that runs: the ones
    /// that this walk draws for a message to its slow member, if it has one, and one.
    fn answer_ticks(&self) -> u64 {
        self.slow.as_ref().map_or(0, |slow| slow.ticks) + 1
    }
}

/// The writes of a walk.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Writes {
    /// No single leader yet, or the last leadership ended.
    #[default]
    Waits,
    /// `leader` leads at `ballot` for `ticks` ticks under the writes.
    Lasts {
        leader: NodeId,
        ballot: Ballot,
        ticks: u64,
    },
    /// The member is cut from the proxy leaders, and the writes go on until the
    /// leader knows every slot below `until` as chosen. The first settle round
    /// sets it.
    Advances { until: Option<Slot> },
    /// The leadership lasted, and the member is well again: the writes go on
    /// until a leader gives a slot to its column.
    Returned,
    /// The writes are over.
    Over,
}

impl Cluster {
    /// The faults stop: a member of the grid stops for good, gets slow, or is cut
    /// from the proxy leaders.
    pub(super) fn lose_a_member(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::LostMember {
            return;
        }
        let id = NodeId(cx.rng().below(self.flavor.acceptors));
        // The members lie row by row, two in a row: these two are in the other
        // column, in the same row and in the other one.
        let beside = NodeId(id.0 ^ if cx.rng().chance(1, 2) { 1 } else { 3 });
        self.lost_member.id = Some(id);
        let slow = if self.flavor.proxies > 0 && cx.rng().chance(1, 3) {
            self.lost_member.cut = Some(id);
            self.lost_member.writes = Writes::Advances { until: None };
            Some((beside, SLOW))
        } else if cx.rng().chance(1, 2) {
            Some((id, 1 + cx.rng().below(SLOWEST)))
        } else {
            self.stop_node(id, cx);
            cx.rng().chance(1, 2).then_some((beside, SLOW))
        };
        self.lost_member.slow = slow.map(|(id, ticks)| Slow {
            id,
            ticks,
            held: Vec::new(),
        });
        if let Some((id, _)) = slow {
            let timeout = TIMEOUT_MIN + self.patience_of_the_slow(id);
            if let Some(node) = self.node_mut(id).live.as_mut() {
                node.set_election_timeout(timeout);
            }
        }
    }

    /// One settle round of the writes, before the nodes tick.
    pub(super) fn tick_lost_member(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::LostMember {
            return;
        }
        self.deliver_to_the_slow_member(cx);
        if self.lost_member.writes == Writes::Over {
            return;
        }
        let leaders = self.leaders();
        let leading = match leaders.as_slice() {
            [leader] => {
                let node = self.node(*leader).live.as_ref().expect("a leader runs");
                Some((*leader, node.ballot()))
            }
            _ => None,
        };
        self.lost_member.writes = match (self.lost_member.writes, leading) {
            (Writes::Returned, _) => Writes::Returned,
            (Writes::Advances { until: None }, _) => {
                let nodes = self.nodes.iter().filter_map(|site| site.live.as_ref());
                let known = nodes.map(|node| node.replica().first_unchosen().0).max();
                let until = Some(Slot(known.unwrap_or(0) + ADVANCE));
                Writes::Advances { until }
            }
            (Writes::Advances { until: Some(until) }, leading) => {
                let advanced = leading.is_some_and(|(leader, _)| {
                    let node = self.node(leader).live.as_ref().expect("a leader runs");
                    node.replica().first_unchosen() >= until
                });
                sometimes!(advanced, reach::MEMBER_CUT);
                if advanced {
                    Writes::Over
                } else {
                    self.lost_member.writes
                }
            }
            (
                Writes::Lasts {
                    leader,
                    ballot,
                    ticks,
                },
                Some(now),
            ) if (leader, ballot) == now => {
                if ticks < STEADY_TICKS {
                    Writes::Lasts {
                        leader,
                        ballot,
                        ticks: ticks + 1,
                    }
                } else {
                    self.grid_lasted(cx)
                }
            }
            (_, Some((leader, ballot))) => Writes::Lasts {
                leader,
                ballot,
                ticks: 0,
            },
            (_, None) => Writes::Waits,
        };
        let Some((leader, _)) = leading else { return };
        if self.lost_member.writes == Writes::Over {
            return;
        }
        let slot = self.next_slot_of(leader);
        if !self.plant_pair_rule(leader, cx) {
            self.write_at(leader, cx);
        }
        self.judge_lost_column(leader, slot);
        if self.lost_member.writes == Writes::Returned && self.runs_in_its_column(leader, slot) {
            sometimes!(true, reach::COLUMN_SERVES_AGAIN);
            self.lost_member.writes = Writes::Over;
        }
    }

    /// The ticks that a member waits for a leader beyond the usual ones: the round
    /// trip of a slow one.
    pub(super) fn patience_of_the_slow(&self, id: NodeId) -> u64 {
        let slow = self.lost_member.slow.as_ref();
        slow.filter(|slow| slow.id == id)
            .map_or(0, |slow| 2 * slow.ticks)
    }

    /// [`NO_LOST_COLUMN`] for the round of `slot`, which `leader` just opened.
    fn judge_lost_column(&mut self, leader: NodeId, slot: Slot) {
        let Writes::Lasts { ticks, .. } = self.lost_member.writes else {
            return;
        };
        // The leader sends a beat after the write of each tick: `ticks` of them at
        // this ballot so far.
        let answer_ticks = self.lost_member.answer_ticks();
        let beats = self.lost_member.beats.entry(leader).or_default();
        let knows = beats.sends(ticks, answer_ticks);
        let id = self.lost_member.id.expect("the member is drawn");
        if knows && self.flavor.proxies == 0 && self.control.dead.contains(&id) {
            assert!(
                !self.runs_in_its_column(leader, slot),
                "{NO_LOST_COLUMN}: node {} gives {slot:?} to the column of node {}, which is down",
                leader.0,
                id.0
            );
        }
    }

    /// The [`Mutant::PairRuleInTurns`] bug: the write of this tick goes to the
    /// column of the pair rule in every second run of rounds, as a leader that skips
    /// only in turns.
    fn plant_pair_rule(&mut self, leader: NodeId, cx: &mut Cx<'_, Self>) -> bool {
        if self.flavor.mutant != Some(Mutant::PairRuleInTurns) {
            return false;
        }
        let node = self.node(leader).live.as_ref().expect("a leader runs");
        let config = node.acceptors();
        let round = node.ballot().round;
        let QuorumSystem::Grid { cols, .. } = config.quorum_system() else {
            return false;
        };
        let column = config.column_of(node.proposer().next_slot(), round);
        if (round / cols as u64).is_multiple_of(2) {
            return false;
        }
        cx.record(ClusterEvent::Planted);
        let journal = node.replica().journal();
        let request = self.client.write(&journal, cx);
        let node = self.node_mut(leader).live.as_mut().expect("a leader runs");
        let _ = node.propose_in(vec![request], column, Delegation::Colocated);
        self.drain_node(leader, cx);
        true
    }

    fn next_slot_of(&self, leader: NodeId) -> Slot {
        let node = self.node(leader).live.as_ref().expect("a leader runs");
        node.proposer().next_slot()
    }

    /// Whether `leader` opened the round of `slot` in the column of the member
    /// of the walk.
    fn runs_in_its_column(&self, leader: NodeId, slot: Slot) -> bool {
        let member = self.lost_member.id.expect("the member is drawn");
        let node = self.node(leader).live.as_ref().expect("a leader runs");
        let column = node.round_column(slot);
        column.is_some() && node.acceptors().is_phase2_addressee(member, column)
    }

    /// The leadership lasted: half of the walks whose column the leader skipped
    /// bring each member back.
    fn grid_lasted(&mut self, cx: &mut Cx<'_, Self>) -> Writes {
        let id = self.lost_member.id.expect("the member is drawn");
        let down = self.control.dead.contains(&id);
        let slow = self.lost_member.slow.as_ref().map(|slow| slow.ticks);
        let too_slow = !down && slow.is_some_and(|ticks| 2 * ticks > SLOWEST);
        sometimes!(too_slow, reach::MEMBER_TOO_SLOW);
        sometimes!(down && slow.is_none(), reach::MEMBER_DOWN);
        sometimes!(down && slow.is_some(), reach::MEMBER_DOWN_AND_SLOW);
        let skipped = down || slow.is_some_and(|ticks| ticks >= SLOW);
        if !skipped || cx.rng().chance(1, 2) {
            return Writes::Over;
        }
        if let Some(slow) = self.lost_member.slow.take() {
            for (_, envelope) in slow.held {
                self.deliver(envelope, cx);
            }
        }
        if down {
            self.control.dead.remove(&id);
            self.boot_node(id, true, cx);
        }
        Writes::Returned
    }

    /// `envelope`, unless the network loses it on its way from a proxy leader to
    /// the member that is cut off, or brings it to the slow member later.
    pub(super) fn reaches_the_member(&mut self, envelope: Envelope) -> Option<Envelope> {
        if let Wire::Paxos(Message::Accept { reply_to, .. }) = &envelope.msg
            && matches!(reply_to, paros_consensus::contract::Party::Proxy(_))
            && self.lost_member.cut.map(Party::Node) == Some(envelope.to)
        {
            return None;
        }
        let Some(slow) = self.lost_member.slow.as_mut() else {
            return Some(envelope);
        };
        if envelope.to != Party::Node(slow.id) {
            return Some(envelope);
        }
        slow.held.push((slow.ticks, envelope));
        None
    }

    /// One tick of the network of the slow member: each message whose time is
    /// over arrives.
    fn deliver_to_the_slow_member(&mut self, cx: &mut Cx<'_, Self>) {
        // Out of its place while the messages arrive, so that none waits again.
        let Some(mut slow) = self.lost_member.slow.take() else {
            return;
        };
        for (left, _) in &mut slow.held {
            *left -= 1;
        }
        // Every message takes the same time, so the first ones arrive first.
        let due = slow.held.partition_point(|(left, _)| *left == 0);
        let arrived: Vec<_> = slow.held.drain(..due).collect();
        for (_, envelope) in arrived {
            self.deliver(envelope, cx);
        }
        self.lost_member.slow = Some(slow);
    }

    /// The planted bugs in the answers to the beats of `leader`, at the answer
    /// `wire`: whether the network loses it.
    ///
    /// - Those of a proxy leader ([`Cluster::hides_a_proxy`]).
    /// - [`Mutant::AnswersForTheLost`]: each answer of another member comes with
    ///   one in the name of the member that is down or slow.
    /// - [`Mutant::DeafToTheReturnedMember`]: the answers of the member that
    ///   came back are lost.
    pub(super) fn tampers_with_an_answer(
        &mut self,
        leader: NodeId,
        wire: &Wire,
        cx: &mut Cx<'_, Self>,
    ) -> bool {
        if self.hides_a_proxy(wire) {
            cx.record(ClusterEvent::Planted);
            return true;
        }
        let (
            Some(lost),
            Wire::Paxos(Message::HeartbeatAck {
                from, ballot, beat, ..
            }),
        ) = (self.lost_member.id, wire)
        else {
            return false;
        };
        let returned = self.lost_member.writes == Writes::Returned;
        match self.flavor.mutant {
            Some(Mutant::DeafToTheReturnedMember) if returned && lost == *from => {
                cx.record(ClusterEvent::Planted);
                true
            }
            Some(Mutant::AnswersForTheLost) if !returned && lost != *from && lost != leader => {
                cx.record(ClusterEvent::Planted);
                let node = self.node_mut(leader).live.as_mut().expect("a live node");
                node.step(Message::HeartbeatAck {
                    disk: None,
                    from: lost,
                    ballot: *ballot,
                    floor: None,
                    watermark: None,
                    chosen_watermark: Slot(0),
                    beat: *beat,
                });
                self.drain_node(leader, cx);
                false
            }
            _ => false,
        }
    }

    /// The [`Mutant::SkipsEveryRound`] bug: whether the round that `msg` gives to
    /// a proxy leader is in the column of the slow member, which a leader that
    /// skips in every round gives to the column of the member that is cut off.
    /// It lasts as long as the writes, so that their judge is the one that sees
    /// it.
    pub(super) fn goes_to_the_cut_column(&self, msg: &Message, cx: &mut Cx<'_, Self>) -> bool {
        let (Writes::Advances { .. }, Some(slow), Message::Accept { column, .. }) =
            (self.lost_member.writes, self.lost_member.slow.as_ref(), msg)
        else {
            return false;
        };
        let planted = self.flavor.mutant == Some(Mutant::SkipsEveryRound)
            && self.config.is_phase2_addressee(slow.id, *column);
        if planted {
            cx.record(ClusterEvent::Planted);
        }
        planted
    }

    /// The [`Mutant::PairColumn`] bug: a proxy leader runs a round in the column
    /// of the pair rule, not in the one that the leader picked.
    pub(super) fn plant_pair_column(&self, msg: &mut Message, cx: &mut Cx<'_, Self>) {
        if self.flavor.mutant != Some(Mutant::PairColumn) || self.lost_member.id.is_none() {
            return;
        }
        let proxies = Self::index(self.flavor.proxies);
        let replicas = Self::index(self.flavor.replicas);
        let config = self.config.clone().with_counts(proxies, replicas);
        if let Message::Accept {
            slot,
            ballot,
            column,
            ..
        } = msg
        {
            let pair = config.column_of(*slot, ballot.round);
            if *column != pair {
                cx.record(ClusterEvent::Planted);
                *column = pair;
            }
        }
    }

    /// The leadership lasted, on a walk that asks it to, and the column of a
    /// member that is well again serves.
    pub(super) fn steady_grid(&self) -> Result<(), String> {
        if self.flavor.steer != Steer::LostMember {
            return Ok(());
        }
        let member = self.lost_member.id;
        match self.lost_member.writes {
            Writes::Over => Ok(()),
            Writes::Advances { until } => Err(format!("{GRID_ADVANCES}: not to {until:?}")),
            Writes::Returned => Err(format!("{COLUMN_SERVES}: the one of {member:?} got none")),
            writes => {
                let late = self.lost_member.slow.as_ref().map(|slow| slow.ticks);
                Err(format!(
                    "{STEADY_GRID}: {member:?} is lost, late by {late:?} ticks, {writes:?}"
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The beat at which the leader of `walk` knows that a silent member is down, when
    /// it leads at one ballot all the time.
    fn knows_at(walk: &LostMember) -> Option<u64> {
        let mut beats = Beats::default();
        (0..STEADY_TICKS).find(|ticks| beats.sends(*ticks, walk.answer_ticks()))
    }

    #[test]
    fn the_judge_waits_for_the_answers_of_the_slow_member_of_the_walk() {
        let slow = |ticks| LostMember {
            slow: Some(Slow {
                id: NodeId(1),
                ticks,
                held: Vec::new(),
            }),
            ..LostMember::default()
        };
        // The answer to a beat is there at the next tick, and no member is slow.
        assert_eq!(knows_at(&LostMember::default()), Some(LATE_BEATS + 2));
        assert_eq!(knows_at(&slow(SLOW)), Some(LATE_BEATS + 2 + SLOW));
        assert_eq!(knows_at(&slow(5)), Some(LATE_BEATS + 2 + 5));
    }
}
