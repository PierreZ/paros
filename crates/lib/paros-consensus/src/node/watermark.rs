//! The replicas' watermark reports and the acceptor floor that a leader's
//! floor point raises (Matchmaker Paxos §3.5 scenario 3, frankenpaxos's
//! `ChosenWatermark` and `persistedWatermark`; D7 of
//! `docs/design/paper-departures.md`; `hand-tla-final:specs/tla/replica-watermark/`, #1791 (C5 code)).
//!
//! The replica half of a node reports its watermark on each beat ack, and a
//! [`crate::ReplicaNode`] answers each beat with a
//! [`Message::ChosenWatermark`]. A leader keeps the highest report of each
//! replica ([`Reports`]) and carries its floor point on its beats: the
//! lowest watermark of the `f + 1` replicas that reported highest, over the
//! replica tier of the configuration in force, or over its members when it
//! has no tier. An acceptor raises its floor to a point it hears, and drops
//! its votes below: one of those replicas still holds each slot there.

use super::{ColocatedNode, NodeId, Slot};
use crate::contract::write::WriteOp;
use crate::membership::{MAX_ROLE_COUNT, ReplicaId};
use crate::replica::report::Reporter;

impl ColocatedNode {
    /// The watermark this node's replica reports: its first slot that it
    /// does not hold readable (the fold's hole, or the first unchosen
    /// slot). When it rose since the last report, a [`WriteOp::Report`]
    /// joins the batch, so the fsync covers the learned log below it before
    /// the report leaves (`hand-tla-final:specs/tla/replica-watermark/`, `Report`).
    pub(super) fn report_watermark(&mut self) -> Slot {
        let watermark = self.catch_up_need();
        if watermark > self.reported {
            self.pending_writes.push(WriteOp::Report(watermark));
            self.reported = watermark;
        }
        // A report never names a slot this replica does not hold, and a
        // report above the last durable one has its sync in this batch.
        assert!(
            watermark <= self.first_unchosen(),
            "a report covers only the chosen prefix"
        );
        assert!(
            watermark <= self.reported,
            "a reported watermark is synced before it leaves"
        );
        watermark
    }

    /// A replica's report reached this node: keep it if it is the highest
    /// of that replica. Only a pooled node's report, or a replica of the
    /// tier cap's: a report is a fact, so it counts at any ballot, and a
    /// replica outside the configuration in force is counted by no point.
    pub(super) fn hear_report(&mut self, reporter: Reporter, watermark: Slot) {
        let known = match reporter {
            Reporter::Node(node) => self.in_pool(node),
            Reporter::Replica(ReplicaId(id)) => {
                usize::try_from(id).is_ok_and(|id| id < MAX_ROLE_COUNT)
            }
        };
        if !known {
            return;
        }
        self.reports.hear(reporter, watermark);
        assert!(
            self.reports.of(reporter) >= Some(watermark),
            "a heard report is kept"
        );
    }

    /// This leader's floor point: the `f + 1`-th highest report of the
    /// replica tier of the configuration in force, or of its members when
    /// it has no tier. Zero until `f + 1` of them reported.
    pub(super) fn floor_point(&self) -> Slot {
        let config = self.belief.config();
        if config.has_replicas() {
            let tier = (0..config.replica_count()).map(|id| {
                Reporter::Replica(ReplicaId(
                    u64::try_from(id).expect("a replica count fits a u64"),
                ))
            });
            config.floor_point(self.reports.of_all(tier))
        } else {
            let members = config.members().iter().map(|m| Reporter::Node(*m));
            config.floor_point(self.reports.of_all(members))
        }
    }

    /// Raise the acceptor floor to `point`, a floor point a leader carried,
    /// the acceptor floor a pooled peer's `Nack` carried, or the floor of
    /// this node's own fold: drop the votes below it, and
    /// the work of the proposer there (the slots are chosen, and `f + 1`
    /// replicas hold them). A point at or below the floor moves nothing.
    pub(super) fn raise_acceptor_floor(&mut self, point: Slot) {
        if point <= self.acceptor.first_slot() {
            return;
        }
        // A blocked repair below the point is resolved: f + 1 replicas hold
        // the slot, so it is chosen and no vote there is needed again. With
        // a learn that frees no blocked slot, this raise (or a trim-point
        // jump) is the way a blocked slot leaves before the repair timeout.
        probe!(
            sometimes,
            self.proposer
                .probe()
                .is_some_and(|probe| probe.blocked().first().is_some_and(|s| *s < point)),
            "watermark: a floor raise drops a repair probe's blocked slot"
        );
        self.acceptor.raise_floor(point, &mut self.pending_writes);
        self.proposer.rounds_mut().retain_from(point);
        self.proposer.probe_retain_from(point);
        self.proposer.raise_next_slot(point);
        assert!(
            self.acceptor.first_slot() == point,
            "the acceptor floor lands on the point"
        );
        assert!(
            self.proposer.next_slot() >= point,
            "the allocator frontier is at or past the acceptor floor"
        );
    }

    /// The floor point of a beat from `from`: a fact about the replicas,
    /// at any ballot (every slot below it is chosen and held by `f + 1` of
    /// them), so it raises the acceptor floor whatever this node promised.
    /// Only a pooled node's beat is heard.
    pub(super) fn hear_floor_point(&mut self, from: NodeId, floor: Slot) {
        if self.in_pool(from) {
            self.raise_acceptor_floor(floor);
        }
    }

    /// A [`crate::ReplicaNode`]'s report, its answer to this leader's beat.
    pub(super) fn on_chosen_watermark(
        &mut self,
        from: NodeId,
        replica: ReplicaId,
        watermark: Slot,
    ) {
        // Only a replica of a tier answers: its id is outside the pool.
        if self.in_pool(from) || !self.belief.config().has_replicas() {
            return;
        }
        self.hear_report(Reporter::Replica(replica), watermark);
    }
}
