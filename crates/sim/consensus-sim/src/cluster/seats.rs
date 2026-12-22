//! A replica of the tier that loses its disk and is seated again, empty,
//! under the same id ([`Flavor::replica_wipes`](super::Flavor)).
//!
//! The steer of a [`Steer::SeatedAgain`] walk makes the loss matter. First
//! the network keeps what every replica but one would learn, so that one
//! reports past the others. It loses its disk. Then the network lets one of
//! the others learn, and keeps the log from the last one and from the empty
//! store for some beats. A leader that still counts the lost store raises
//! its floor point to slots that one replica holds
//! ([`FLOOR_SEATED`](crate::oracle::seats::FLOOR_SEATED)).

use moonpool_walk::{Cx, Model, sometimes};
use paros_consensus::{Message, NodeId, Slot};

use super::{Cluster, ClusterEvent, Envelope, Mutant, Party, Steer, Wire, reach};

/// One replica learns alone for at most this many ticks.
const ALONE_TICKS: u64 = 40;
/// It loses its disk once a leader heard it report this many slots past the
/// others.
const AHEAD: u64 = 2;
/// The ticks for which the empty store and one other replica learn nothing.
const EMPTY_TICKS: u64 = 40;
/// One loss starts in this many ticks, once the last one healed.
const LOSS_ODDS: u64 = 3;

/// The replica that a walk is about to wipe.
#[derive(Clone, Copy, Debug)]
pub(super) struct NextLoss {
    replica: NodeId,
    /// The replica that stays behind after the loss.
    behind: NodeId,
    ticks: u64,
}

impl Cluster {
    /// Whether replica `id` may lose its disk now: the flavor wipes, the
    /// faults are on, it reported a slot, and each replica that lost a disk before holds the log
    /// again. So at most one replica misses what it reported, the `f` of the
    /// walk.
    pub(super) fn may_wipe_replica(&self, id: NodeId) -> bool {
        self.flavor.replica_wipes
            && !self.calmed
            && self.seats.report_of(id) > Slot(0)
            && self.seats.healed()
    }

    /// Replica `id` crashes and loses its disk.
    pub(super) fn wipe_replica(&mut self, id: NodeId) {
        assert!(self.may_wipe_replica(id), "a loss past the f of the walk");
        sometimes!(true, reach::REPLICA_WIPED);
        self.replica_mut(id).wipe();
        self.ledger.wiped(&format!("replica {}", id.0));
        self.seats.lose(id);
    }

    /// Whether the steer makes or follows a loss: no node crashes and none
    /// is deposed by the walk, so one leader hears the lost store and the
    /// new one.
    pub(super) fn a_loss_runs(&self) -> bool {
        self.flavor.steer == Steer::SeatedAgain
            && !self.calmed
            && (self.next_loss.is_some() || !self.slow_learners.is_empty())
    }

    /// One tick of the steer.
    pub(super) fn tick_seats(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::SeatedAgain {
            return;
        }
        if self.calmed {
            self.next_loss = None;
            return;
        }
        let Some(loss) = self.next_loss.as_mut() else {
            if self.slow_learners.is_empty() && self.seats.healed() && cx.rng().chance(1, LOSS_ODDS)
            {
                self.start_a_loss(cx);
            }
            return;
        };
        loss.ticks -= 1;
        let loss = *loss;
        // A crash of the walk may have wiped a replica meanwhile.
        let gives_up = loss.ticks == 0 || !self.seats.healed();
        if !gives_up && !self.is_ahead(loss.replica) {
            return;
        }
        self.next_loss = None;
        self.slow_learners.clear();
        if gives_up {
            return;
        }
        self.wipe_replica(loss.replica);
        for id in [loss.replica, loss.behind] {
            self.slow_learners.insert(id, Some(EMPTY_TICKS));
        }
        self.restart(&Party::Replica(loss.replica), cx);
    }

    /// Whether a leader heard replica `id` report [`AHEAD`] slots past what
    /// each other one reported.
    fn is_ahead(&self, id: NodeId) -> bool {
        let others = self.replica_ids().into_iter().filter(|other| *other != id);
        let top = others.map(|other| self.seats.report_of(other).0).max();
        self.leaders().into_iter().any(|leader| {
            let ballot = self
                .node(leader)
                .live
                .as_ref()
                .expect("a leader is up")
                .ballot();
            self.seats.heard_report_of(id, ballot).0 >= top.unwrap_or_default() + AHEAD
        })
    }

    fn start_a_loss(&mut self, cx: &mut Cx<'_, Self>) {
        let mut ids = self.replica_ids();
        let mut draw = || {
            let at = Self::index(cx.rng().below(ids.len() as u64));
            ids.swap_remove(at)
        };
        let (replica, behind) = (draw(), draw());
        self.next_loss = Some(NextLoss {
            replica,
            behind,
            ticks: ALONE_TICKS,
        });
        for id in self.replica_ids().into_iter().filter(|id| *id != replica) {
            self.slow_learners.insert(id, Some(ALONE_TICKS));
        }
    }

    /// The report `msg` of a replica reaches node `id`: the judge follows
    /// what a leader heard, and the planted [`Mutant::LostStoreCounts`]
    /// raises it to the report of the store that the replica lost.
    pub(super) fn hears_a_replica(&mut self, id: NodeId, msg: &mut Message, cx: &mut Cx<'_, Self>) {
        let Message::ChosenWatermark {
            from,
            ballot,
            beat,
            watermark,
            ..
        } = msg
        else {
            return;
        };
        let leads = self
            .node(id)
            .live
            .as_ref()
            .is_some_and(|node| node.is_leader() && node.ballot() == *ballot);
        if !leads {
            return;
        }
        self.seats.heard(*from, *ballot, *beat, *watermark);
        let Some(lost) = self.seats.lost_report_of(*from).filter(|l| *l > *watermark) else {
            return;
        };
        sometimes!(true, reach::SEATED_REPORTS_LESS);
        if self.flavor.mutant == Some(Mutant::LostStoreCounts) {
            *watermark = lost;
            cx.record(ClusterEvent::Planted);
        }
    }

    /// A message of replica `id` leaves it.
    pub(super) fn replica_sent(&mut self, id: NodeId, envelope: &Envelope) {
        if let Wire::Paxos(Message::ChosenWatermark { ballot, beat, .. }) = &envelope.msg {
            self.seats.answered(id, *ballot, *beat);
        }
    }

    /// A beat of a leader leaves it: the judge of its floor point.
    pub(super) fn beat_sent(&mut self, msg: &Message) {
        let Message::Heartbeat { ballot, floor, .. } = msg else {
            return;
        };
        let tier = self.replica_ids();
        if !tier.is_empty() {
            self.seats
                .floor_sent(&tier, *ballot, *floor, self.config.failures());
        }
    }
}
