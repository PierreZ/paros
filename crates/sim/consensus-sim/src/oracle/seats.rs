//! The judge of a floor point over replicas that lose their store
//! (D7 of `docs/design/paper-departures.md`).
//!
//! A replica that lost its disk is seated again, empty, under the same id.
//! The leader cannot know it before it hears the new store, so until then it
//! may count the lost store: one loss, within the `f` that a floor point
//! covers. From then on only what the new store reported counts. This judge
//! follows each store by the messages that left it and the ones that reached
//! the leader, and it judges each floor point that rises.

use std::collections::BTreeMap;

use paros_consensus::{Ballot, NodeId, Slot};

/// Oracle: when a leader's floor point rises, `f + 1` replicas of the tier
/// reported it from the store they have now. A lost store counts only until
/// the leader hears an answer to a beat that the lost store did not answer.
pub const FLOOR_SEATED: &str = "a floor point rests on the stores that the replicas have now";

/// What a leadership saw of one replica.
#[derive(Clone, Copy, Debug, Default)]
struct Beats {
    /// The last beat that the present store answered.
    answered: Option<u64>,
    /// The last beat that a lost store answered.
    lost: Option<u64>,
    /// The last beat whose answer reached the leader.
    heard: Option<u64>,
    /// The highest report that reached the leader.
    report: Slot,
}

/// The stores of the replica tier. See the module documentation.
#[derive(Clone, Debug, Default)]
pub struct Seats {
    /// Per replica, the highest report of the store it has now.
    reported: BTreeMap<NodeId, Slot>,
    /// Per replica that lost a store, the highest report of a lost one.
    lost: BTreeMap<NodeId, Slot>,
    /// Per replica and leadership, the beats of their exchange.
    beats: BTreeMap<(NodeId, Ballot), Beats>,
    /// The highest floor point that a beat carried.
    floor: Slot,
}

impl Seats {
    /// The present store of `replica` holds a report of `watermark`.
    pub fn reported(&mut self, replica: NodeId, watermark: Slot) {
        let known = self.reported.entry(replica).or_default();
        *known = (*known).max(watermark);
    }

    /// `replica` answered `beat` of the leadership at `ballot`.
    pub fn answered(&mut self, replica: NodeId, ballot: Ballot, beat: u64) {
        let beats = self.beats.entry((replica, ballot)).or_default();
        beats.answered = beats.answered.max(Some(beat));
    }

    /// The leader at `ballot` got the answer of `replica` to `beat`: a
    /// report of `watermark`.
    pub fn heard(&mut self, replica: NodeId, ballot: Ballot, beat: u64, watermark: Slot) {
        let beats = self.beats.entry((replica, ballot)).or_default();
        beats.heard = beats.heard.max(Some(beat));
        beats.report = beats.report.max(watermark);
    }

    /// The highest report of `replica` that reached the leader at `ballot`.
    #[must_use]
    pub fn heard_report_of(&self, replica: NodeId, ballot: Ballot) -> Slot {
        let beats = self.beats.get(&(replica, ballot));
        beats.map_or(Slot(0), |beats| beats.report)
    }

    /// `replica` lost its store.
    pub fn lose(&mut self, replica: NodeId) {
        let report = self.reported.remove(&replica).unwrap_or_default();
        let known = self.lost.entry(replica).or_default();
        *known = (*known).max(report);
        for ((of, _), beats) in &mut self.beats {
            if *of == replica {
                beats.lost = beats.lost.max(beats.answered.take());
            }
        }
    }

    /// The highest report of the store that `replica` has now.
    #[must_use]
    pub fn report_of(&self, replica: NodeId) -> Slot {
        self.reported.get(&replica).copied().unwrap_or_default()
    }

    /// The highest report of a store that `replica` lost, if it lost one.
    #[must_use]
    pub fn lost_report_of(&self, replica: NodeId) -> Option<Slot> {
        self.lost.get(&replica).copied()
    }

    /// Whether each replica that lost a store holds again all that any
    /// store ever reported: one more loss is then the only one.
    #[must_use]
    pub fn healed(&self) -> bool {
        let top = self.reported.values().chain(self.lost.values()).max();
        self.lost
            .keys()
            .all(|replica| Some(&self.report_of(*replica)) >= top)
    }

    /// Oracle 11: a leader at `ballot` sent a beat with the floor point
    /// `floor`, in a deployment built to survive `f` failures. A point at or
    /// below an earlier one drops no vote that the earlier one kept.
    ///
    /// # Panics
    ///
    /// If the point rose and fewer than `f + 1` of `tier` hold it.
    pub fn floor_sent(&mut self, tier: &[NodeId], ballot: Ballot, floor: Slot, f: usize) {
        if floor <= self.floor {
            return;
        }
        self.floor = floor;
        let counted: BTreeMap<NodeId, Slot> = tier
            .iter()
            .map(|replica| (*replica, self.counted(*replica, ballot)))
            .collect();
        let holders = counted.values().filter(|held| **held >= floor).count();
        assert!(
            holders > f,
            "{FLOOR_SEATED}: the leader at {ballot:?} raised its floor point to {}, the replicas hold {counted:?} (f = {f}, lost {:?})",
            floor.0,
            self.lost
        );
    }

    /// The most that the leader at `ballot` may count `replica` at.
    fn counted(&self, replica: NodeId, ballot: Ballot) -> Slot {
        let present = self.report_of(replica);
        let beats = self.beats.get(&(replica, ballot));
        // The lost store answered this leadership, and no later answer
        // reached the leader.
        let unknown = beats.is_some_and(|b| b.lost.is_some() && b.heard <= b.lost);
        if unknown {
            present.max(self.lost_report_of(replica).unwrap_or_default())
        } else {
            present
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIER: [NodeId; 3] = [NodeId(100), NodeId(101), NodeId(102)];

    fn ballot(round: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(0),
            step: 0,
        }
    }

    /// Replica 100 reported 9 and answered beat 4, then lost its store.
    /// Replica 101 holds 9 also.
    fn one_lost() -> Seats {
        let mut seats = Seats::default();
        seats.reported(TIER[0], Slot(9));
        seats.answered(TIER[0], ballot(1), 4);
        seats.heard(TIER[0], ballot(1), 4, Slot(9));
        seats.lose(TIER[0]);
        seats.reported(TIER[1], Slot(9));
        seats
    }

    fn red(mut seats: Seats, at: Ballot) -> bool {
        let judge = move || seats.floor_sent(&TIER, at, Slot(9), 1);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(judge)).is_err()
    }

    #[test]
    fn a_lost_store_counts_until_the_new_one_is_heard() {
        assert!(!red(one_lost(), ballot(1)));
        let mut seats = one_lost();
        seats.answered(TIER[0], ballot(1), 5);
        assert!(!red(seats.clone(), ballot(1)), "the answer is on its way");
        seats.heard(TIER[0], ballot(1), 5, Slot(0));
        assert!(red(seats.clone(), ballot(1)));
        seats.reported(TIER[0], Slot(9));
        assert!(!red(seats, ballot(1)), "the new store learned the log");
    }

    #[test]
    fn a_lost_store_never_counts_for_a_leadership_it_did_not_answer() {
        assert!(red(one_lost(), ballot(2)));
    }

    #[test]
    fn a_replica_is_healed_once_it_holds_all_that_was_reported() {
        let mut seats = one_lost();
        assert!(!seats.healed());
        seats.reported(TIER[0], Slot(8));
        assert!(!seats.healed());
        seats.reported(TIER[0], Slot(9));
        assert!(seats.healed());
    }
}
