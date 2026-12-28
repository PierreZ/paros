//! The place of a replica that moves
//! ([`Flavor::replica_wipes`](super::Flavor)): the new replica starts with an
//! empty store, and the machine that had the place keeps the old one
//! (`ReplicaNode::hear_former`).
//!
//! For a leader the move is a loss: the replica reports from its new store
//! alone, so the walk makes and judges it as one (`cluster/seats.rs`). The
//! former store runs beside the new one. It hears only the requests of the new
//! one, tells it again and again what it holds, and goes once the new one
//! durably holds as much. A new store that is lost before then is lost as any
//! other, and the former one serves the next one.

use moonpool_walk::{Cx, sometimes};
use paros_consensus::contract::message::Audience;
use paros_consensus::{Limits, Message, NodeId, ReplicaNode, Slot};

use super::disk::Disk;
use super::{Cluster, DRAIN_LIMIT, Envelope, Party, Wire, reach, replica_rank, window};

/// The former store says what it holds one time in this many ticks.
const TELL_ODDS: u64 = 4;

/// The former store of a place, and the replica that runs on it.
pub(super) struct Former {
    disk: Disk,
    core: ReplicaNode,
}

impl Former {
    /// Replica `id` starts again on `disk`, which has a new owner of its
    /// place.
    pub(super) fn new(id: NodeId, mut disk: Disk, limits: Limits) -> Self {
        disk.keep_recent(limits.window_bytes);
        let core = ReplicaNode::new(replica_rank(id), &*disk, limits);
        Self { disk, core }
    }

    /// The first slot above all that it learned in order.
    fn top(&self) -> Slot {
        self.core.replica().first_unchosen()
    }
}

/// The messages `out` of the new replica `id`: a catch-up request to its own id
/// goes to the former store of its place, which has the same id. Any other
/// message to it is for the reader beside the replica.
pub(super) fn route_own(mut out: Vec<Envelope>, id: NodeId) -> Vec<Envelope> {
    for envelope in &mut out {
        if envelope.to == Party::Node(id)
            && let Wire::Paxos(request @ Message::CatchUpRequest { .. }) = &envelope.msg
        {
            *envelope = Envelope {
                to: Party::Replica(id),
                msg: Wire::AskFormer(request.clone()),
            };
        }
    }
    out
}

impl Cluster {
    /// One tick of the former stores.
    pub(super) fn tick_formers(&mut self, cx: &mut Cx<'_, Self>) {
        for id in self.replica_ids() {
            let Some(top) = self.replica(id).former.as_ref().map(Former::top) else {
                continue;
            };
            if self.seats.report_of(id) >= top {
                sometimes!(true, reach::FORMER_GONE);
                self.replica_mut(id).former = None;
            } else if cx.rng().chance(1, TELL_ODDS) {
                cx.send(Envelope {
                    to: Party::Replica(id),
                    msg: Wire::FormerHolds(top),
                });
            }
            self.drain_former(id, cx);
        }
    }

    /// The new replica `id` hears that the former store holds every slot below
    /// `holds`.
    pub(super) fn hear_former(&mut self, id: NodeId, holds: Slot, cx: &mut Cx<'_, Self>) {
        if self.seats.report_of(id) >= holds {
            return;
        }
        if let Some(replica) = self.replica_mut(id).live.as_mut() {
            replica.hear_former(holds);
            self.drain_replica(id, cx);
        }
    }

    /// The request of the new replica `id` reaches the former store, if it is
    /// still there.
    pub(super) fn ask_former(&mut self, id: NodeId, request: Message, cx: &mut Cx<'_, Self>) {
        if let Some(former) = self.replica_mut(id).former.as_mut() {
            former.core.step(request);
            self.drain_former(id, cx);
        }
    }

    fn drain_former(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let Some(former) = self.replica_mut(id).former.as_mut() else {
            return;
        };
        for _ in 0..DRAIN_LIMIT {
            window::recall_from(&former.disk, &mut former.core, cx);
            let ready = former.core.ready();
            if ready.is_empty() {
                ready.advance();
                return;
            }
            let writes = ready.writes().to_vec();
            let messages = ready.messages().to_vec();
            for write in &writes {
                former.disk.persist(write);
            }
            former.disk.sync();
            former.core.ready().advance();
            for (audience, msg) in messages {
                assert!(
                    audience == Audience::Node(id),
                    "a former replica speaks to the new one alone"
                );
                cx.send(Envelope {
                    to: Party::Replica(id),
                    msg: Wire::Paxos(msg),
                });
            }
        }
    }
}
