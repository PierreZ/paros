//! The replicas' **watermark reports** and the **floor point** a leader
//! computes from them (Compartmentalized Paxos §3.3, frankenpaxos's
//! `ChosenWatermark`; `301b57d:specs/tla/replica-watermark/`, `FloorPoint`).
//!
//! A replica reports its watermark: every slot below it is learned, readable
//! and on disk ([`crate::contract::write::WriteOp::Report`] lands before the
//! report leaves). A leader's floor point is the lowest watermark of the
//! `f + 1` replicas that reported highest. With at most `f` replica losses
//! at once, one of those replicas still holds each slot below the point, so
//! an acceptor may drop its votes there.
//!
//! Which report of a learner counts depends on what its name means:
//!
//! - A **node** ([`NodeId`]) is one store for ever: a machine that lost its
//!   disk comes back under another id. The leader keeps its highest report.
//! - A **place of the replica tier** ([`ReplicaId`]) can get another store: a
//!   replica that lost its disk is seated again, empty, under the same id.
//!   The leader keeps the answer to its latest beat ([`TierReport`]). A
//!   store answers no beat after its loss. So once the leader hears the
//!   answer to a beat later than every beat that the lost store answered, it
//!   never counts the lost store again, whatever the network delays or
//!   repeats.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::membership::ReplicaId;
use crate::types::{Ballot, NodeId, Slot};

/// The report of a replica of the tier, with the beat that it answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TierReport {
    /// The ballot of the beat.
    pub(crate) ballot: Ballot,
    /// The number of the beat ([`crate::Message::Heartbeat::beat`]).
    pub(crate) beat: u64,
    /// The watermark of the replica when it answered.
    pub(crate) watermark: Slot,
}

impl TierReport {
    /// The report `watermark`, the answer to beat `beat` of the leadership
    /// at `ballot`.
    pub(crate) fn new(ballot: Ballot, beat: u64, watermark: Slot) -> Self {
        Self {
            ballot,
            beat,
            watermark,
        }
    }
}

/// The report that counts for each learner this node heard. Volatile: a
/// restarted leader hears them again on its next beats, and a point that it
/// computes from fewer reports is lower, which is safe.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Reports {
    /// The highest watermark of each node.
    nodes: BTreeMap<NodeId, Slot>,
    /// The answer to the latest beat of each place of the tier.
    tier: BTreeMap<ReplicaId, TierReport>,
}

impl Reports {
    /// Keep `watermark` as the report of `node` when it is the highest that
    /// `node` sent. A lower report (a replica that lost a damaged record)
    /// leaves the higher one: the point only counts what a learner once
    /// held on disk, and at most `f` learners lose it at once.
    pub(crate) fn hear_node(&mut self, node: NodeId, watermark: Slot) {
        let entry = self.nodes.entry(node).or_insert(watermark);
        *entry = (*entry).max(watermark);
    }

    /// Keep `report` as the report of the place `replica` when it answers a
    /// later beat than the kept one, also when it is lower. Two answers to
    /// one beat (a beat that the network repeats can meet two stores) leave
    /// the lower one.
    pub(crate) fn hear_replica(&mut self, replica: ReplicaId, report: TierReport) {
        let kept = self.tier.entry(replica).or_insert(report);
        let (heard, known) = ((report.ballot, report.beat), (kept.ballot, kept.beat));
        let less = report.watermark < kept.watermark;
        match heard.cmp(&known) {
            Ordering::Greater => {
                probe!(
                    sometimes,
                    less && report.ballot == kept.ballot,
                    "watermark: a place of the tier reports less than before"
                );
                *kept = report;
            }
            Ordering::Equal => kept.watermark = kept.watermark.min(report.watermark),
            Ordering::Less => {}
        }
        assert!(
            (kept.ballot, kept.beat) >= heard,
            "the kept report of a place answers the latest beat heard"
        );
    }

    /// The reports of the nodes `counted` that reported, in no order.
    /// [`crate::membership::AcceptorConfig::floor_point`] turns them into a
    /// floor point.
    pub(crate) fn of_nodes(&self, counted: impl IntoIterator<Item = NodeId>) -> Vec<Slot> {
        counted
            .into_iter()
            .filter_map(|node| self.nodes.get(&node).copied())
            .collect()
    }

    /// The reports of the places `counted` that answer a beat of the
    /// leadership at `ballot`, in no order.
    pub(crate) fn of_tier(
        &self,
        ballot: Ballot,
        counted: impl IntoIterator<Item = ReplicaId>,
    ) -> Vec<Slot> {
        counted
            .into_iter()
            .filter_map(|replica| self.tier.get(&replica))
            .filter(|report| report.ballot == ballot)
            .map(|report| report.watermark)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{Reports, TierReport};
    use crate::membership::ReplicaId;
    use crate::types::{Ballot, NodeId, Slot};

    fn ballot(round: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(0),
            step: 0,
        }
    }

    fn report(round: u64, beat: u64, watermark: u64) -> TierReport {
        TierReport::new(ballot(round), beat, Slot(watermark))
    }

    #[test]
    fn only_the_counted_learners_are_read() {
        let mut reports = Reports::default();
        reports.hear_node(NodeId(1), Slot(9));
        reports.hear_replica(ReplicaId(0), report(1, 1, 20));
        reports.hear_replica(ReplicaId(1), report(1, 1, 15));
        let mut heard = reports.of_tier(ballot(1), (0..3).map(ReplicaId));
        heard.sort_unstable();
        assert_eq!(heard, vec![Slot(15), Slot(20)]);
        assert_eq!(reports.of_tier(ballot(1), [ReplicaId(1)]), vec![Slot(15)]);
        assert_eq!(reports.of_nodes([NodeId(1), NodeId(2)]), vec![Slot(9)]);
    }

    #[test]
    fn a_lower_report_of_a_node_keeps_the_higher_one() {
        let mut reports = Reports::default();
        reports.hear_node(NodeId(1), Slot(9));
        reports.hear_node(NodeId(1), Slot(3));
        assert_eq!(reports.of_nodes([NodeId(1)]), vec![Slot(9)]);
        reports.hear_node(NodeId(1), Slot(11));
        assert_eq!(reports.of_nodes([NodeId(1)]), vec![Slot(11)]);
    }

    /// A place of the tier that got an empty store: its answer to a later
    /// beat replaces the higher report of the lost store, and a late answer
    /// of the lost store never comes back.
    #[test]
    fn a_place_of_the_tier_is_counted_at_its_latest_answer() {
        let place = ReplicaId(1);
        let mut reports = Reports::default();
        let counted = |reports: &Reports| reports.of_tier(ballot(1), [place]);
        reports.hear_replica(place, report(1, 4, 8));
        reports.hear_replica(place, report(1, 6, 0));
        assert_eq!(counted(&reports), vec![Slot(0)]);
        reports.hear_replica(place, report(1, 5, 8));
        assert_eq!(counted(&reports), vec![Slot(0)], "a late answer");
        // The network repeated beat 6: one answer of each store.
        reports.hear_replica(place, report(1, 6, 8));
        assert_eq!(counted(&reports), vec![Slot(0)], "the lower of a tie");
        reports.hear_replica(place, report(1, 7, 3));
        assert_eq!(counted(&reports), vec![Slot(3)]);
        reports.hear_replica(place, report(1, 7, 2));
        assert_eq!(counted(&reports), vec![Slot(2)], "the lower of a tie");
    }

    /// A report counts only for the leadership whose beat it answers.
    #[test]
    fn a_report_of_an_earlier_leadership_counts_for_nothing() {
        let place = ReplicaId(0);
        let mut reports = Reports::default();
        reports.hear_replica(place, report(1, 9, 8));
        assert_eq!(reports.of_tier(ballot(2), [place]), Vec::new());
        reports.hear_replica(place, report(2, 1, 5));
        assert_eq!(reports.of_tier(ballot(2), [place]), vec![Slot(5)]);
        reports.hear_replica(place, report(1, 10, 9));
        assert_eq!(reports.of_tier(ballot(2), [place]), vec![Slot(5)]);
    }
}
