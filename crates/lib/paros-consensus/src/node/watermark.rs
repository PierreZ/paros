//! The replicas' watermark reports and the acceptor floor that a leader's
//! floor point raises (Matchmaker Paxos §3.5 scenario 3, frankenpaxos's
//! `ChosenWatermark` and `persistedWatermark`; D7 of
//! `docs/design/paper-departures.md`; `301b57d:specs/tla/replica-watermark/`, #1791 (C5 code)).
//!
//! The replica half of a node reports its watermark on each beat ack, and a
//! [`crate::ReplicaNode`] answers each beat with a
//! [`Message::ChosenWatermark`]. A leader keeps the highest report of each
//! node and the latest one of each replica of the tier
//! ([`Reports`](crate::replica::report::Reports)), and carries its floor
//! point on its beats: the
//! lowest watermark of the `f + 1` replicas that reported highest, over the
//! replica tier of the configuration in force, or over its members when it
//! has no tier. An acceptor raises its floor to a point it hears, and drops
//! its votes below: one of those replicas still holds each slot there. A floor
//! point never passes the prefix that the leader itself knows chosen
//! ([`ColocatedNode::floor_point`]): above it, a later ballot may have chosen
//! the slots, and the learners that hold them may retire.
//!
//! A report and a raise of the floor are each a sync, so they come on few
//! beats (`Limits::mark`). On the other beats a learner repeats its last
//! synced report, and the leader its last floor.

use super::{Ballot, ColocatedNode, NodeId, NodeRole, Slot};
use crate::contract::write::WriteOp;
use crate::membership::{AcceptorConfig, MAX_ROLE_COUNT, ReplicaId};
use crate::replica::report::TierReport;

impl ColocatedNode {
    /// The watermark this node's replica reports: its first slot that it
    /// does not hold readable (the fold's hole, or the first unchosen
    /// slot). When a rise is due on this beat (`Limits::mark`), a
    /// [`WriteOp::Report`] joins the batch, so the fsync covers the learned
    /// log below it before the report leaves
    /// (`301b57d:specs/tla/replica-watermark/`, `Report`). Else the report
    /// stays the last synced one.
    pub(super) fn report_watermark(&mut self, beat: u64, waits: bool) -> Slot {
        let need = self.catch_up_need();
        let watermark = self.limits.mark(self.reported, need, beat, waits);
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

    /// The report of a node's replica reached this node: keep it if it is
    /// the highest of that node. Only a pooled node's report: it is a fact,
    /// so it counts at any ballot, and a node outside the configuration in
    /// force is counted by no point.
    pub(super) fn hear_report(&mut self, node: NodeId, watermark: Slot) {
        if !self.in_pool(node) {
            return;
        }
        self.reports.hear_node(node, watermark);
        assert!(
            self.reports.of_nodes([node]) >= vec![watermark],
            "a heard report is kept"
        );
    }

    /// This leader's floor point: the `f + 1`-th highest report of the
    /// replica tier of the configuration in force, or of its members when
    /// it has no tier. Zero until `f + 1` of them reported.
    ///
    /// A report of the tier counts only for the leadership whose beat it
    /// answers, and only until its place answers a later beat: a place can
    /// get an empty store, and a move can give it to another replica. So
    /// the point can fall when a leadership or a move starts, and when a
    /// place reports less; an acceptor floor never falls with it.
    ///
    /// On a matchmaker deployment it is never above this leader's own chosen
    /// prefix (on plain Multi-Paxos no learner retires). A leader that a later
    /// ballot deposed may not know it yet, and its members may learn slots
    /// that the later ballot chose, from its `Commit`s. A floor point there
    /// makes the later configuration drop votes for learners that are not in
    /// it, and that retire. The leader's own prefix is chosen at or below its
    /// ballot (`end_below`, `end_past_floor`), so each later ballot found
    /// every slot of it in its Phase 1: it is at or below the fence of that
    /// ballot, where GC waits for the learners that stay (`gc_covered`).
    pub(super) fn floor_point(&self) -> Slot {
        let config = self.belief.config();
        let held = if config.has_replicas() {
            let tier = (0..config.replica_count())
                .map(|id| ReplicaId(u64::try_from(id).expect("a replica count fits a u64")));
            config.floor_point(self.reports.of_tier(self.ballot, tier))
        } else {
            config.floor_point(self.reports.of_nodes(config.members().iter().copied()))
        };
        if !self.config.has_matchmakers() {
            return held;
        }
        let own = self.first_unchosen();
        probe!(
            sometimes,
            held > own,
            "watermark: a leader's floor point stops at its own prefix"
        );
        held.min(own)
    }

    /// Whether something at this node waits for a report and a floor on the
    /// next beat, whatever `Limits::report_beats` says: the GC of the
    /// leadership whose beat carries `config` and `gc_floor`, or the memory of
    /// this node, when the records that stay until both cover them fill it.
    pub(super) fn marks_wait(
        &self,
        config: Option<&AcceptorConfig>,
        gc_floor: Option<Ballot>,
    ) -> bool {
        (config.is_some() && gc_floor.is_none())
            || (self.learned).is_full(self.limits.window_bytes, self.durable_mark())
    }

    /// The floor that this leader carries on the beat `beat`, which its own
    /// acceptor takes too: its floor point when a rise is due
    /// (`Limits::mark`), else the last one that it carried, or its point when
    /// that is lower.
    pub(super) fn floor_to_carry(&self, beat: u64, waits: bool) -> Slot {
        let carried = self.acceptor.first_slot();
        self.limits.mark(carried, self.floor_point(), beat, waits)
    }

    /// The floor of this node's leader work: the higher of the acceptor
    /// floor and the floor of its own replica. Every slot below it is
    /// chosen, and this node either holds what the slots folded to or knows
    /// that `f + 1` learners hold them, so its leadership opens no round and
    /// no repair there.
    pub(super) fn settled_floor(&self) -> Slot {
        self.acceptor.first_slot().max(self.learned.floor())
    }

    /// Drop the work of the proposer below `point`, where every slot is
    /// chosen: its rounds, its blocked repairs, and the allocator frontier.
    pub(super) fn drop_work_below(&mut self, point: Slot) {
        self.proposer.rounds_mut().retain_from(point);
        self.proposer.probe_retain_from(point);
        self.proposer.raise_next_slot(point);
        assert!(
            self.proposer.next_slot() >= point,
            "the allocator frontier is at or past the settled floor"
        );
    }

    /// Raise the acceptor floor to `point`, a floor point a leader carried
    /// or the acceptor floor a pooled peer's `Nack` carried: drop the votes
    /// below it, and the work of the proposer there (the slots are chosen,
    /// and `f + 1` replicas hold them). A point at or below the floor moves
    /// nothing.
    ///
    /// The floor of this node's own replica never moves it. One replica is
    /// not `f + 1`: were the votes dropped on its word, and were its sealed
    /// state damaged later, a peer that took this floor from a `Nack` would
    /// drop its votes too, and no copy of the slot would stay (the control
    /// `floor_top` of `301b57d:specs/tla/replica-watermark/`).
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
        self.drop_work_below(point);
        assert!(
            self.acceptor.first_slot() == point,
            "the acceptor floor lands on the point"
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

    /// A [`crate::ReplicaNode`]'s report, its answer to a beat of this node.
    /// It counts only while this node leads at the ballot of that beat, and
    /// only for a place below the tier cap.
    pub(super) fn on_chosen_watermark(
        &mut self,
        from: NodeId,
        replica: ReplicaId,
        report: TierReport,
    ) {
        // Only a replica of a tier answers: its id is outside the pool.
        if self.in_pool(from) || !self.belief.config().has_replicas() {
            return;
        }
        let in_cap = usize::try_from(replica.0).is_ok_and(|id| id < MAX_ROLE_COUNT);
        if !in_cap || self.role != NodeRole::Leader || report.ballot != self.ballot {
            return;
        }
        self.reports.hear_replica(replica, report);
        let watermark = report.watermark;
        // A member that is ahead of a leader's beat pushes what the leader
        // misses (`on_heartbeat`), and a replica only reports. So the
        // leader pulls: the log of an idle leader does not stall, and its GC
        // waits for its own prefix (`floor_point`). On plain Multi-Paxos
        // nothing waits for it, and the next write makes the log stall.
        if watermark > self.first_unchosen() && self.config.has_matchmakers() {
            let request = self.catch_up_request(self.catch_up_need());
            self.send(from, request);
        }
        // GC waits for the floor point of the tier (`gc_covered`).
        self.try_gc();
    }
}
