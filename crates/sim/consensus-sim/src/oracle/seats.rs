//! The judge of a floor point over replicas that lose their store
//! (D7 of `docs/design/paper-departures.md`).
//!
//! A replica that lost its disk is seated again, empty, under the same id.
//! The leader cannot know it at once. It may count the lost store until it
//! hears an answer to a beat later than every beat that the lost store
//! answered: one loss, within the `f` that a floor point covers. From then on
//! only what the new store reported counts. A leadership that the lost store
//! never answered counts it never. This judge follows each store by the
//! messages that left it and the ones that reached the leader. It judges the
//! floor point of each beat, and the first GC request of each leadership.

use std::collections::{BTreeMap, BTreeSet};

use paros_consensus::{Ballot, NodeId, Slot};

use super::ledger::GC_HELD;

/// Oracle: `f + 1` replicas of the tier reported the floor point of each
/// beat, from the store they have now. A lost store counts only until the
/// leader hears an answer to a beat later than every beat that it answered.
pub const FLOOR_SEATED: &str = "a floor point rests on the stores that the replicas have now";

/// What one store answered to one leadership.
#[derive(Clone, Copy, Debug)]
struct Answers {
    /// The last beat that it answered.
    last: u64,
    /// Its highest report.
    report: Slot,
}

/// What a leadership saw of one replica.
#[derive(Clone, Debug, Default)]
struct Beats {
    /// The answers of the present store.
    present: Option<Answers>,
    /// The answers of each lost store.
    lost: Vec<Answers>,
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
    /// The leaderships that asked the matchmakers for GC.
    collected: BTreeSet<Ballot>,
}

impl Seats {
    /// The present store of `replica` holds a report of `watermark`.
    pub fn reported(&mut self, replica: NodeId, watermark: Slot) {
        let known = self.reported.entry(replica).or_default();
        *known = (*known).max(watermark);
    }

    /// `replica` answered `beat` of the leadership at `ballot` with a report
    /// of `watermark`.
    pub fn answered(&mut self, replica: NodeId, ballot: Ballot, beat: u64, watermark: Slot) {
        let beats = self.beats.entry((replica, ballot)).or_default();
        let present = beats.present.get_or_insert(Answers {
            last: beat,
            report: watermark,
        });
        present.last = present.last.max(beat);
        present.report = present.report.max(watermark);
    }

    /// The leader at `ballot` got the answer of `replica` to `beat`: a
    /// report of `watermark`.
    pub fn heard(&mut self, replica: NodeId, ballot: Ballot, beat: u64, watermark: Slot) {
        let beats = self.beats.entry((replica, ballot)).or_default();
        beats.heard = beats.heard.max(Some(beat));
        beats.report = beats.report.max(watermark);
    }

    /// Whether the answer of `replica` to `beat` of the leadership at
    /// `ballot` can come from a store that it lost.
    #[must_use]
    pub fn may_be_lost(&self, replica: NodeId, ballot: Ballot, beat: u64) -> bool {
        let beats = self.beats.get(&(replica, ballot));
        beats.is_some_and(|beats| beats.lost.iter().any(|store| beat <= store.last))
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
                beats.lost.extend(beats.present.take());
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

    /// Whether each replica but `replica` that lost a store reported again
    /// all that its lost stores reported. It is then as if it lost nothing:
    /// a loss of `replica` is the only one.
    #[must_use]
    pub fn healed_but(&self, replica: NodeId) -> bool {
        self.lost
            .iter()
            .filter(|(other, _)| **other != replica)
            .all(|(other, report)| self.report_of(*other) >= *report)
    }

    /// Whether a replica of `tier` that lost a store reported past `fence`
    /// before the loss, and not yet after it.
    #[must_use]
    pub fn lost_past(&self, tier: &[NodeId], fence: Slot) -> bool {
        tier.iter().any(|replica| {
            self.report_of(*replica) <= fence
                && self.lost.get(replica).is_some_and(|report| *report > fence)
        })
    }

    /// Whether the first GC request of the leadership at `ballot` was
    /// judged.
    #[must_use]
    pub fn judged_gc_of(&self, ballot: Ballot) -> bool {
        self.collected.contains(&ballot)
    }

    /// Oracle 11: a leader at `ballot` sent a beat with the floor point
    /// `floor`, in a deployment built to survive `f` failures.
    ///
    /// # Panics
    ///
    /// If fewer than `f + 1` of `tier` hold it.
    pub fn floor_sent(&self, tier: &[NodeId], ballot: Ballot, floor: Slot, f: usize) {
        let counted = self.counted_of(tier, ballot);
        let holders = counted.values().filter(|held| **held >= floor).count();
        assert!(
            holders > f || floor == Slot(0),
            "{FLOOR_SEATED}: the leader at {ballot:?} sent the floor point {}, the replicas hold {counted:?} (f = {f}, lost {:?})",
            floor.0,
            self.lost
        );
    }

    /// Oracle 10 for a tier whose replicas lose stores: the leader at
    /// `ballot` asked the matchmakers for GC, and `fence` is the last slot
    /// that an older configuration can have chosen. Only the first request
    /// of a leadership is judged: the later ones repeat it, and a store may
    /// be lost between them.
    ///
    /// # Panics
    ///
    /// If fewer than `f + 1` of `tier` hold each slot up to `fence`.
    pub fn collects(&mut self, tier: &[NodeId], ballot: Ballot, fence: Option<Slot>, f: usize) {
        if !self.collected.insert(ballot) {
            return;
        }
        // With no fence, no older configuration can have chosen a slot.
        let Some(fence) = fence else { return };
        let counted = self.counted_of(tier, ballot);
        let holders = counted.values().filter(|held| **held > fence).count();
        assert!(
            holders > f,
            "{GC_HELD}: the leader at {ballot:?} asked for GC past the fence {}, the replicas hold {counted:?} (f = {f}, lost {:?})",
            fence.0,
            self.lost
        );
    }

    fn counted_of(&self, tier: &[NodeId], ballot: Ballot) -> BTreeMap<NodeId, Slot> {
        tier.iter()
            .map(|replica| (*replica, self.counted(*replica, ballot)))
            .collect()
    }

    /// The most that the leader at `ballot` may count `replica` at: the
    /// report of the store it has now, or what a lost store answered to this
    /// leadership, while no answer to a later beat reached the leader.
    fn counted(&self, replica: NodeId, ballot: Ballot) -> Slot {
        let beats = self.beats.get(&(replica, ballot));
        let unknown = beats.into_iter().flat_map(|beats| {
            let open = beats.lost.iter().filter(|a| beats.heard <= Some(a.last));
            open.map(|answers| answers.report)
        });
        unknown.fold(self.report_of(replica), Slot::max)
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
        seats.answered(TIER[0], ballot(1), 4, Slot(9));
        seats.heard(TIER[0], ballot(1), 4, Slot(9));
        seats.lose(TIER[0]);
        seats.reported(TIER[1], Slot(9));
        seats
    }

    fn red(seats: Seats, at: Ballot) -> bool {
        let judge = move || seats.floor_sent(&TIER, at, Slot(9), 1);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(judge)).is_err()
    }

    #[test]
    fn a_lost_store_counts_until_the_new_one_is_heard() {
        assert!(!red(one_lost(), ballot(1)));
        let mut seats = one_lost();
        seats.answered(TIER[0], ballot(1), 5, Slot(0));
        assert!(!red(seats.clone(), ballot(1)), "the answer is on its way");
        assert!(seats.may_be_lost(TIER[0], ballot(1), 4));
        assert!(!seats.may_be_lost(TIER[0], ballot(1), 5));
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
        assert!(!seats.healed_but(TIER[1]));
        assert!(seats.healed_but(TIER[0]), "it is the one loss itself");
        seats.reported(TIER[0], Slot(8));
        assert!(!seats.healed_but(TIER[1]));
        seats.reported(TIER[1], Slot(12));
        seats.reported(TIER[0], Slot(9));
        assert!(seats.healed_but(TIER[1]));
    }

    /// The answer of the lost store to a later beat is still on its way when
    /// the leader hears the new store.
    #[test]
    fn an_answer_to_an_earlier_beat_does_not_end_the_lost_store() {
        let mut seats = one_lost();
        seats.answered(TIER[0], ballot(1), 3, Slot(0));
        seats.heard(TIER[0], ballot(1), 3, Slot(0));
        assert!(!red(seats, ballot(1)));
    }

    #[test]
    fn a_gc_request_counts_no_store_that_the_leader_knows_lost() {
        let mut seats = one_lost();
        let collects = |seats: &Seats, round: u64| {
            let mut seats = seats.clone();
            let judge = move || seats.collects(&TIER, ballot(round), Some(Slot(8)), 1);
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(judge)).is_ok()
        };
        assert!(collects(&seats, 1));
        assert!(!collects(&seats, 2));
        seats.heard(TIER[0], ballot(1), 5, Slot(0));
        assert!(!collects(&seats, 1));
    }

    /// Two losses of one replica: the second store answered another ballot,
    /// and with less.
    #[test]
    fn a_leadership_counts_a_lost_store_at_what_it_answered_there() {
        let mut seats = one_lost();
        seats.reported(TIER[0], Slot(3));
        seats.answered(TIER[0], ballot(2), 1, Slot(3));
        seats.heard(TIER[0], ballot(2), 1, Slot(3));
        assert!(red(seats.clone(), ballot(2)));
        seats.lose(TIER[0]);
        assert!(red(seats, ballot(2)));
    }

    /// Two losses under one ballot: the leader heard the second store, so it
    /// knows that the first one is lost.
    #[test]
    fn an_answer_of_a_second_store_ends_the_first_one() {
        let mut seats = one_lost();
        seats.reported(TIER[0], Slot(3));
        seats.answered(TIER[0], ballot(1), 6, Slot(3));
        seats.lose(TIER[0]);
        assert!(
            !red(seats.clone(), ballot(1)),
            "the leader heard neither loss"
        );
        seats.heard(TIER[0], ballot(1), 6, Slot(3));
        assert!(red(seats, ballot(1)));
    }
}
