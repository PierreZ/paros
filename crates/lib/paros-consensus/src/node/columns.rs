//! The members that a leader hears, and the pick of the grid column of a
//! round.
//!
//! A column of a grid decides only with every member (Compartmentalized Paxos
//! §3.2), so one member that is down stops each slot of its column until a new
//! round moves the slot (`node/recover.rs`). The pair rule
//! ([`AcceptorConfig::column_of`](crate::membership::AcceptorConfig::column_of))
//! gives such a column one slot in `cols`, for as long as clients write. The
//! paper needs one whole column to be left, and leaves the pick open:
//! frankenpaxos draws it. So a leader skips a column that is **late**. The age of
//! a column is the oldest one among the newest answers of its members to a beat,
//! because it waits for each of them. A column is late when it is `LATE_BEATS`
//! or more behind the best one. The slots of the columns that it skips go round
//! the others.
//!
//! - Every column is a Phase-2 quorum of its configuration, and every Phase-1
//!   quorum of it meets every column. So the pick changes no decision. The round
//!   records its column, and its delegation carries it: a proxy leader judges
//!   the round over that column and derives none.
//! - A member that answers a newer beat gets its column back.
//! - The best column is never late, also when it has a member that is slow: a
//!   column that is slow decides, and one with a member that is down does not.
//! - A column that is a beat behind is not late, so the order in which the
//!   answers of one beat arrive moves no slot.
//! - What the leader heard outlives the leadership, as for a proxy leader
//!   (`node/proxies.rs`): a slot that waits on a member that stopped ends the
//!   ballot, and the same node leads again at the next one.
//! - A member that never answered counts from the first beat that this node sent
//!   it, so a member of a new configuration has the time to answer.
//! - With proxy leaders the rounds alternate, as for a proxy leader
//!   ([`ColocatedNode::round_skips`]): an answer to a beat does not show that a
//!   proxy leader reaches the member. A column with such a member decides
//!   nothing, and it takes every slot when each other column is late. The pair
//!   rule moves each slot past it. With no proxy leader, the leader reaches the
//!   members itself, and it skips in every round.
//!
//! A member that answers the leader and that no proxy leader reaches is not late
//! (L32 of `docs/design/known-limits.md`).

use std::collections::BTreeMap;

use super::{ColocatedNode, NodeId, Slot};

/// How many beats a column is behind the best one when a leader skips it.
///
/// Public because an observer that judges "this leader knows that the column is lost"
/// counts the beats against this constant.
pub const LATE_BEATS: u64 = 2;

/// The number of the newest beat that each member of the configuration
/// answered, or of the first one it was sent. Volatile.
#[derive(Clone, Debug, Default)]
pub(super) struct Heard(BTreeMap<NodeId, u64>);

impl ColocatedNode {
    /// The leader sends beat number `beats`: a member that is new counts from
    /// here.
    pub(super) fn expect_answers(&mut self) {
        let config = self.belief.config();
        self.heard.0.retain(|id, _| config.contains(*id));
        for id in config.members() {
            self.heard.0.entry(*id).or_insert(self.beats);
        }
    }

    /// A member answered beat number `beat` of this leadership.
    pub(super) fn hear_answer(&mut self, from: NodeId, beat: u64) {
        // A beat of an earlier life of this node has an earlier ballot, which
        // the caller refuses; a later number is no beat of this one.
        if beat > self.beats {
            return;
        }
        if let Some(newest) = self.heard.0.get_mut(&from) {
            *newest = beat.max(*newest);
        }
    }

    /// The oldest beat among the newest ones that the members of `column`
    /// answered. This node counts as one that answers each beat at once.
    fn oldest_answer(&self, column: usize) -> u64 {
        let members = self.belief.config().phase2_addressees(Some(column));
        let others = members.into_iter().filter(|id| *id != self.config.id);
        let beats = others.map(|id| self.heard.0.get(&id).copied().unwrap_or(self.beats));
        beats.min().unwrap_or(self.beats)
    }

    /// The column that this leader sends the round of `slot` to: the one of the
    /// pair rule, or another one when that one is late. `None` under a majority.
    pub(super) fn pick_column(&self, slot: Slot) -> Option<usize> {
        let config = self.belief.config();
        let round = self.ballot.round;
        let column = config.column_of(slot, round)?;
        let oldest = (0..config.quorum_system().columns()).map(|column| self.oldest_answer(column));
        let oldest: Vec<u64> = oldest.collect();
        let best = oldest.iter().max().expect("a grid has columns");
        let late = |column: usize| oldest[column].saturating_add(LATE_BEATS) <= *best;
        if !self.round_skips() || !late(column) {
            return Some(column);
        }
        probe!(reachable, "phase2: a round skips a late column");
        let others: Vec<usize> = (0..oldest.len()).filter(|column| !late(*column)).collect();
        // The slots of one pair are `pairs` apart, so the turn moves by one
        // from each of them to the next: they go round the others.
        let turn = slot.0.wrapping_add(round) / config.pairs();
        let count = u64::try_from(others.len()).expect("a count fits a u64");
        let picked = others[usize::try_from(turn % count).expect("a rank below a count")];
        assert!(picked != column, "a late column gets no round");
        Some(picked)
    }
}
