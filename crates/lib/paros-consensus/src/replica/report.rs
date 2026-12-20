//! The replicas' **watermark reports** and the **floor point** a leader
//! computes from them (Compartmentalized Paxos §3.3, frankenpaxos's
//! `ChosenWatermark`; `hand-tla-final:specs/tla/replica-watermark/`, `FloorPoint`).
//!
//! A replica reports its watermark: every slot below it is learned, readable
//! and on disk ([`crate::contract::write::WriteOp::Report`] lands before the
//! report leaves). A leader keeps the highest report of each replica, and
//! its floor point is the lowest watermark of the `f + 1` replicas that
//! reported highest. With at most `f` replica losses at once, one of those
//! replicas still holds each slot below the point, so an acceptor may drop
//! its votes there.

use std::collections::BTreeMap;

use crate::membership::ReplicaId;
use crate::types::{NodeId, Slot};

/// Who sent a report: the replica half of a node, or a replica of the tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Reporter {
    /// The replica colocated with a node.
    Node(NodeId),
    /// A [`crate::ReplicaNode`] of the replica tier.
    Replica(ReplicaId),
}

/// The highest watermark each replica reported to this node. Volatile: a
/// restarted leader hears them again on its next beats, and a point that it
/// computes from fewer reports is lower, which is safe.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Reports {
    highest: BTreeMap<Reporter, Slot>,
}

impl Reports {
    /// Keep `watermark` as the report of `reporter` when it is the highest
    /// that `reporter` sent. A lower report (a replica that lost a damaged
    /// record) leaves the higher one: the point only counts what a replica
    /// once held on disk, and at most `f` replicas lose it at once.
    pub(crate) fn hear(&mut self, reporter: Reporter, watermark: Slot) {
        let entry = self.highest.entry(reporter).or_insert(watermark);
        *entry = (*entry).max(watermark);
        assert!(
            self.highest.get(&reporter).is_some_and(|w| *w >= watermark),
            "a heard report is kept, or a higher one of the same replica"
        );
    }

    /// The highest report of `reporter`, if it reported.
    pub(crate) fn of(&self, reporter: Reporter) -> Option<Slot> {
        self.highest.get(&reporter).copied()
    }

    /// The reports of the learners `counted` that reported, in no order.
    /// [`crate::membership::AcceptorConfig::floor_point`] turns them into a
    /// floor point.
    pub(crate) fn of_all(&self, counted: impl IntoIterator<Item = Reporter>) -> Vec<Slot> {
        counted
            .into_iter()
            .filter_map(|reporter| self.of(reporter))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{Reporter, Reports};
    use crate::membership::ReplicaId;
    use crate::types::{NodeId, Slot};

    fn node(id: u64) -> Reporter {
        Reporter::Node(NodeId(id))
    }

    #[test]
    fn only_the_counted_learners_are_read() {
        let mut reports = Reports::default();
        reports.hear(node(1), Slot(9));
        reports.hear(Reporter::Replica(ReplicaId(0)), Slot(20));
        reports.hear(Reporter::Replica(ReplicaId(1)), Slot(15));
        let tier = [
            Reporter::Replica(ReplicaId(0)),
            Reporter::Replica(ReplicaId(1)),
            Reporter::Replica(ReplicaId(2)),
        ];
        let mut heard = reports.of_all(tier);
        heard.sort_unstable();
        assert_eq!(heard, vec![Slot(15), Slot(20)]);
        assert_eq!(reports.of_all([node(1), node(2)]), vec![Slot(9)]);
    }

    #[test]
    fn a_lower_report_keeps_the_higher_one() {
        let mut reports = Reports::default();
        reports.hear(node(1), Slot(9));
        reports.hear(node(1), Slot(3));
        assert_eq!(reports.of(node(1)), Some(Slot(9)));
        reports.hear(node(1), Slot(11));
        assert_eq!(reports.of(node(1)), Some(Slot(11)));
    }
}
