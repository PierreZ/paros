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
//!
//! After half of the losses the leader steps down and wins again at a new
//! ballot, and the network loses the answers of the new store. That leader
//! heard the lost store at its earlier ballot only.

use moonpool_walk::{Cx, Model, sometimes};
use paros_consensus::matchmaker::GcRequest;
use paros_consensus::{ColocatedNode, Message, NodeId, Slot};

use super::{Cluster, ClusterEvent, Envelope, Mutant, Party, Steer, Wire, reach, replica_rank};

/// One replica learns alone for at most this many ticks.
const ALONE_TICKS: u64 = 100;
/// It loses its disk once a leader heard it report this many slots past the
/// others.
const AHEAD: u64 = 2;
/// The ticks for which the empty store and one other replica learn nothing.
const EMPTY_TICKS: u64 = 40;
/// One loss starts in this many ticks, once the last one healed.
const LOSS_ODDS: u64 = 12;
/// The ticks between two campaigns of the steer.
const CAMPAIGN_TICKS: u64 = 8;

/// What the steer does now.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Losses {
    /// The replica that is about to lose its disk.
    next: Option<NextLoss>,
    /// The replica whose answers the network loses.
    unheard: Option<Unheard>,
    /// The ticks for which no node led.
    idle: u64,
}

/// The replica that a walk is about to wipe.
#[derive(Clone, Copy, Debug)]
struct NextLoss {
    replica: NodeId,
    /// The replica that stays behind after the loss.
    behind: NodeId,
    ticks: u64,
}

/// A replica seated again whose answers the network loses, after the leader
/// moved to a new ballot.
#[derive(Clone, Copy, Debug)]
struct Unheard {
    replica: NodeId,
    ticks: u64,
}

impl Cluster {
    /// Whether replica `id` may lose its disk now: the flavor wipes, the
    /// faults are on, it reported a slot, and each other replica that lost a
    /// disk holds the log again. So at most one replica misses what it
    /// reported, the `f` of the walk.
    pub(super) fn may_wipe_replica(&self, id: NodeId) -> bool {
        self.flavor.replica_wipes
            && !self.calmed
            && self.seats.report_of(id) > Slot(0)
            && self.seats.healed_but(id)
    }

    /// Replica `id` crashes and loses its disk.
    pub(super) fn wipe_replica(&mut self, id: NodeId) {
        assert!(self.may_wipe_replica(id), "a loss past the f of the walk");
        sometimes!(true, reach::REPLICA_WIPED);
        self.replica_mut(id).wipe();
        self.ledger.wiped(&format!("replica {}", id.0));
        self.seats.lose(id);
    }

    /// Whether the steer makes or follows a loss. The walk then crashes no
    /// party and deposes no leader, so one leader hears the lost store and
    /// the new one, or leads again by [`Cluster::leads_again`]. Between the
    /// losses the parties crash as on any walk.
    pub(super) fn a_loss_runs(&self) -> bool {
        self.flavor.steer == Steer::SeatedAgain
            && !self.calmed
            && (self.losses.next.is_some() || !self.slow_learners.is_empty())
    }

    /// One tick of the steer.
    pub(super) fn tick_seats(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::SeatedAgain {
            return;
        }
        if self.calmed {
            self.losses.next = None;
            self.losses.unheard = None;
            if !self.settled_clocks {
                // The long election timeouts of the steer end with the
                // faults, else a node outside the configuration campaigns
                // before each member.
                self.settled_clocks = true;
                self.draw_short_clocks(cx);
            }
            return;
        }
        self.tick_unheard(cx);
        self.elects_a_leader(cx);
        let Some(loss) = self.losses.next.as_mut() else {
            if self.slow_learners.is_empty() && cx.rng().chance(1, LOSS_ODDS) {
                self.start_a_loss(cx);
            }
            return;
        };
        loss.ticks -= 1;
        let loss = *loss;
        if cx.rng().chance(1, 12) {
            self.propose(cx);
        }
        // A crash of the walk may have wiped a replica meanwhile.
        let gives_up = loss.ticks == 0 || !self.seats.healed_but(loss.replica);
        let led = self.leader_that_heard(loss.replica);
        let ready = led.is_some() && self.may_wipe_replica(loss.replica);
        if !gives_up && !ready {
            return;
        }
        self.losses.next = None;
        self.slow_learners.clear();
        if gives_up {
            return;
        }
        self.wipe_replica(loss.replica);
        for id in [loss.replica, loss.behind] {
            self.slow_learners.insert(id, Some(EMPTY_TICKS));
        }
        self.restart(&Party::Replica(loss.replica), cx);
        if let Some(leader) = led.filter(|_| cx.rng().chance(1, 2)) {
            self.leads_again(leader, loss.replica, cx);
        }
    }

    /// `leader`, which heard the lost store of `replica`, steps down and
    /// campaigns at once. The network loses what the new store answers.
    fn leads_again(&mut self, leader: NodeId, replica: NodeId, cx: &mut Cx<'_, Self>) {
        self.losses.unheard = Some(Unheard {
            replica,
            ticks: EMPTY_TICKS,
        });
        let node = self.node_mut(leader).live.as_mut().expect("a leader is up");
        node.step_down();
        node.campaign();
        self.drain_node(leader, cx);
    }

    /// While no node leads, one member campaigns every [`CAMPAIGN_TICKS`] ticks. The network first loses all
    /// that is in flight: the re-sends of the chaos fill it, and it then
    /// loses most campaigns.
    fn elects_a_leader(&mut self, cx: &mut Cx<'_, Self>) {
        self.losses.idle += 1;
        if !self.leaders().is_empty() {
            self.losses.idle = 0;
        }
        if self.losses.idle < CAMPAIGN_TICKS {
            return;
        }
        self.losses.idle = 0;
        let member = self.nodes.iter().find(|site| {
            let config = site.live.as_ref().map(ColocatedNode::acceptors);
            config.is_some_and(|config| config.contains(site.id))
        });
        let Some(id) = member.map(|site| site.id) else {
            return;
        };
        cx.drop_where(|_| true);
        let node = self.node_mut(id).live.as_mut().expect("a live node");
        node.campaign();
        self.drain_node(id, cx);
    }

    /// One tick of the lost answers. The planted
    /// [`Mutant::EarlierReportCounts`] gives the leader the last report of
    /// the lost store as an answer to its own beat.
    fn tick_unheard(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(unheard) = self.losses.unheard.as_mut() else {
            return;
        };
        unheard.ticks -= 1;
        let Unheard { replica, ticks } = *unheard;
        if ticks == 0 {
            self.losses.unheard = None;
        }
        if self.flavor.mutant != Some(Mutant::EarlierReportCounts) {
            return;
        }
        let watermark = self.seats.lost_report_of(replica).expect("a lost store");
        for leader in self.leaders() {
            let node = self.node_mut(leader).live.as_mut().expect("a leader is up");
            let ballot = node.ballot();
            node.step(Message::ChosenWatermark {
                from: replica,
                replica: replica_rank(replica),
                ballot,
                beat: 1,
                watermark,
            });
            cx.record(ClusterEvent::Planted);
            self.drain_node(leader, cx);
        }
    }

    /// Whether the network loses `envelope`, an answer of the new store of a
    /// replica ([`Cluster::leads_again`]).
    pub(super) fn answers_unheard(&self, envelope: &Envelope) -> bool {
        let Some(unheard) = self.losses.unheard else {
            return false;
        };
        let lost = matches!(
            envelope.msg,
            Wire::Paxos(Message::ChosenWatermark { from, .. }) if from == unheard.replica
        );
        sometimes!(lost, reach::SEATED_UNHEARD);
        lost
    }

    /// The leader that heard replica `id` report [`AHEAD`] slots past what
    /// each other one reported.
    fn leader_that_heard(&self, id: NodeId) -> Option<NodeId> {
        let others = self.replica_ids().into_iter().filter(|other| *other != id);
        let top = others.map(|other| self.seats.report_of(other).0).max();
        let ahead = top.unwrap_or_default() + AHEAD;
        self.leaders().into_iter().find(|leader| {
            let node = self.node(*leader).live.as_ref().expect("a leader is up");
            self.seats.heard_report_of(id, node.ballot()).0 >= ahead
        })
    }

    fn start_a_loss(&mut self, cx: &mut Cx<'_, Self>) {
        let mut ids = self.replica_ids();
        let mut draw = || {
            let at = Self::index(cx.rng().below(ids.len() as u64));
            ids.swap_remove(at)
        };
        let (replica, behind) = (draw(), draw());
        // The steer keeps the log from the replicas, so an empty one heals
        // first.
        if !self.seats.healed_but(replica) {
            return;
        }
        self.losses.next = Some(NextLoss {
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
                .floor_sent(&tier, *ballot, *floor, self.tier_failures());
        }
    }

    /// The leader `id` sent `request`: on a walk whose replicas lose stores,
    /// the judge of what lets the old configurations go. It judges the
    /// request, since a store may be lost before the matchmakers answer.
    pub(super) fn gc_sent(&mut self, id: NodeId, request: &GcRequest) {
        if !self.flavor.replica_wipes {
            return;
        }
        let Some(node) = self.node(id).live.as_ref() else {
            return;
        };
        // A node also passes on a floor that it heard from another leader.
        if !node.is_leader() || request.watermark != node.ballot() {
            return;
        }
        let (ballot, fence) = (node.ballot(), node.gc_fence());
        let (tier, f) = (self.replica_ids(), self.tier_failures());
        self.seats.collects(&tier, ballot, fence, f);
    }

    fn tier_failures(&self) -> usize {
        self.flavor.failures_of(self.config.members().len())
    }
}
