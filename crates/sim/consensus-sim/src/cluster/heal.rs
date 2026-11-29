//! The heals of a sealed segment (R8 of `docs/architecture/04-7-segments.md`,
//! `specs/tla/heal-chain/`, `specs/tla/heal-learn/`): each node's driver
//! holds a `Healer`. In a flavor whose walk heals
//! ([`LastSite::Healed`](super::flavor::LastSite::Healed)), the operator
//! orders at a node the next heal of the first segment once the node's fold
//! sealed it: the heal moves the last replica site in for the first one, or
//! the first one back in for the last. The driver reads the heals that the
//! order carries from the chain of a matchmaker of the node's believed set,
//! where every record is chosen. The healer keeps only its heal round on
//! disk: a crash of its node loses the rest. Every node and replica of a
//! flavor with matchmakers reads the chosen heals from the chain every third
//! beat (`HEAL_READ_TICKS`)
//! ([`ColocatedNode::read_heals`](paros_consensus::ColocatedNode::read_heals),
//! [`ReplicaNode::read_heals`](paros_consensus::ReplicaNode::read_heals)).

use moonpool_walk::{Cx, sometimes};
use paros_consensus::NodeId;
use paros_consensus::journal::{Heal, HealNumber, ReplicaSet, SegmentId};
use paros_consensus::matchmaker::{HealOrder, HealReply, HealRequest, HealStep, Healer};
use paros_consensus::membership::{MatchmakerId, MatchmakerSet};
use std::collections::BTreeMap;

use super::{Cluster, Envelope, Mutant, Party, REPLICA_BASE, Wire, reach};

/// The driver ticks a heal may stall before its node gives it up, as a
/// handover's (`handover.rs`): each tick re-sends every unanswered request,
/// so a heal gives up only after more than the longest election timeout
/// of the walk with no reply that moved it. Giving up is always safe: the
/// votes stay at the matchmakers, and the next order adopts them.
const ABANDON_TICKS: u64 = 12;
const _: () = assert!(ABANDON_TICKS > super::TIMEOUT_MIN + super::TIMEOUT_SPREAD);

impl Cluster {
    /// A fresh healer for node `id`, from its heal round on disk.
    pub(super) fn healer(&self, id: NodeId) -> Healer {
        Healer::new(id, self.heal_rounds[Self::index(id.0)])
    }

    /// The operator orders the next heal of the first segment at a node
    /// that runs, whose fold sealed it and whose healer is idle.
    pub(super) fn heal(&mut self, cx: &mut Cx<'_, Self>) {
        let ready: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|site| {
                site.live
                    .as_ref()
                    .is_some_and(|n| n.sealed_segment(SegmentId::FIRST).is_some())
                    && !self.healers[Self::index(site.id.0)].is_busy()
            })
            .map(|site| site.id)
            .collect();
        let Some(&id) = cx.rng().pick(&ready) else {
            return;
        };
        self.heal_at(id, false, cx);
        // A steer: half the orders meet a second one at another node (two
        // operators, or a controller and an operator) that wants another
        // set, so that two healers run one heal at once and one adopts the
        // value that the other left.
        let others: Vec<NodeId> = ready.into_iter().filter(|n| *n != id).collect();
        if cx.rng().chance(1, 2)
            && let Some(&other) = cx.rng().pick(&others)
        {
            self.heal_at(other, true, cx);
        }
    }

    /// The operator orders the next heal of the first segment at node `id`,
    /// whose fold sealed it and whose healer is idle: the swap of the first
    /// and the last site, or, for a second order (`duel`), one member out for
    /// one site outside the set, both drawn.
    fn heal_at(&mut self, id: NodeId, duel: bool, cx: &mut Cx<'_, Self>) {
        let node = self.node(id).live.as_ref().expect("a live node");
        let Some(set) = node.matchmaker_set().cloned() else {
            return;
        };
        let sealed = node
            .sealed_segment(SegmentId::FIRST)
            .cloned()
            .expect("a node that sealed the segment");
        let Some(mut base) = sealed.replicas.clone() else {
            return;
        };
        let heals = self.chain_heals(&set, SegmentId::FIRST);
        if let Some((_, last)) = heals.last_key_value() {
            base = last.replicas.clone();
        }
        let replicas = if duel {
            self.draw(&base, cx)
        } else {
            self.swap(&base)
        };
        let Some(replicas) = replicas else {
            return;
        };
        let mut sealed_set = sealed.replicas.clone().expect("a sealed set");
        if self.flavor.mutant == Some(Mutant::HealOffSeal) {
            // The bug: the order takes a sealed set that the fold never
            // gave, so the first heal sits on a set that no `Roll` sealed.
            sealed_set = ReplicaSet::new(sealed_set.members().iter().skip(1).copied());
        }
        let order = HealOrder {
            segment: SegmentId::FIRST,
            start: sealed.start,
            end: sealed.end,
            sealed: sealed_set,
            heals,
            replicas,
        };
        if self.healers[Self::index(id.0)].start(&set, order).is_ok() {
            self.flush_healer(id, cx);
        }
    }

    /// The set a heal of `base` gives: the last replica site in for the
    /// first one, or the first one back in for the last. `None` when `base`
    /// names both or neither.
    fn swap(&self, base: &ReplicaSet) -> Option<ReplicaSet> {
        let first = NodeId(REPLICA_BASE);
        let last = NodeId(REPLICA_BASE + self.flavor.replicas - 1);
        let (out, into) = match (base.contains(first), base.contains(last)) {
            (true, false) => (first, last),
            (false, true) => (last, first),
            _ => return None,
        };
        let members = base
            .members()
            .iter()
            .copied()
            .filter(|m| *m != out)
            .chain([into]);
        Some(ReplicaSet::new(members))
    }

    /// The set of one member of `base` out for one replica site outside it,
    /// both drawn. `None` when no site is outside `base`.
    fn draw(&self, base: &ReplicaSet, cx: &mut Cx<'_, Self>) -> Option<ReplicaSet> {
        let outside: Vec<NodeId> = self
            .replica_ids()
            .into_iter()
            .filter(|r| !base.contains(*r))
            .collect();
        let into = *cx.rng().pick(&outside)?;
        let out = *cx.rng().pick(base.members())?;
        let members = base
            .members()
            .iter()
            .copied()
            .filter(|m| *m != out)
            .chain([into]);
        Some(ReplicaSet::new(members))
    }

    /// The heals of `segment` that the chain holds at the matchmakers of
    /// `set` that run, the longest record: every record of a chain is
    /// chosen, so any one of them is chosen values.
    fn chain_heals(&self, set: &MatchmakerSet, segment: SegmentId) -> BTreeMap<HealNumber, Heal> {
        set.members()
            .iter()
            .filter_map(|m| {
                let record = self.matchmaker(*m).live.as_ref()?.chain()?.get(&segment)?;
                record.is_sealed().then(|| record.heals.clone())
            })
            .max_by_key(BTreeMap::len)
            .unwrap_or_default()
    }

    /// The heals of the first segment that the chain holds at the
    /// matchmaker set in force (the latest set that a running node
    /// believes), read as an order reads them: what the liveness judge asks
    /// the replicas of the healed set to keep and to know.
    pub(super) fn chain_heals_in_force(&self) -> BTreeMap<HealNumber, Heal> {
        let set = self
            .nodes
            .iter()
            .filter_map(|site| site.live.as_ref()?.matchmaker_set().cloned())
            .max_by_key(|set| set.generation);
        set.map_or_else(BTreeMap::new, |set| {
            self.chain_heals(&set, SegmentId::FIRST)
        })
    }

    /// Send the healer's batch of node `id`.
    pub(super) fn flush_healer(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let index = Self::index(id.0);
        let ready = self.healers[index].ready();
        // Persist before send: the round is on disk before its requests leave.
        let round = ready.round();
        let requests = ready.requests().to_vec();
        ready.advance();
        if let Some(round) = round {
            self.heal_rounds[index] = round;
        }
        for (to, request) in requests {
            cx.send(Envelope {
                to: Party::Matchmaker(to),
                msg: Wire::Heal(request),
            });
        }
    }

    /// The driver's beat of node `id`'s healer: give up a stalled heal, and
    /// re-send what is unanswered.
    pub(super) fn tick_healer(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        if self.node(id).live.is_none() {
            return;
        }
        let healer = &mut self.healers[Self::index(id.0)];
        if !healer.is_busy() {
            return;
        }
        healer.tick();
        if healer.stalled_for() >= ABANDON_TICKS {
            let _ = healer.abandon();
            return;
        }
        healer.resend();
        self.flush_healer(id, cx);
    }

    /// A matchmaker answers a heal's request: step, persist, judge its
    /// chain, reply to the node or the replica that asked.
    pub(super) fn heal_request(
        &mut self,
        id: MatchmakerId,
        request: HealRequest,
        cx: &mut Cx<'_, Self>,
    ) {
        let from = request.from();
        let Some(replies) = self.matchmaker_mut(id).heal(request) else {
            return;
        };
        self.judge_chain(id);
        let to = if from.0 >= REPLICA_BASE {
            Party::Replica(from)
        } else {
            Party::Node(from)
        };
        for reply in replies {
            cx.send(Envelope {
                to,
                msg: Wire::HealReply(reply),
            });
        }
    }

    /// Node `id` folds a matchmaker's answer to a heal's request: a page of
    /// the chosen heals goes to its held tally, a refusal to both, and the
    /// rest to its healer.
    pub(super) fn heal_reply(&mut self, id: NodeId, reply: &HealReply, cx: &mut Cx<'_, Self>) {
        let Some(node) = self.node_mut(id).live.as_mut() else {
            return;
        };
        let reads = matches!(reply, HealReply::Heals { .. } | HealReply::Refused { .. });
        if reads {
            let moved = node.on_heal_reply(reply);
            sometimes!(!moved.is_empty(), reach::HEAL_LEADER_LEARNED);
            sometimes!(
                node.held_at(SegmentId::FIRST).is_some_and(|v| v > 0),
                reach::HEAL_HELD
            );
            self.drain_node(id, cx);
        }
        if matches!(reply, HealReply::Heals { .. }) {
            return;
        }
        let step = self.healers[Self::index(id.0)].on_reply(reply);
        sometimes!(matches!(step, HealStep::Chosen { .. }), reach::HEAL_CHOSEN);
        sometimes!(
            matches!(&step, HealStep::Chosen { number, .. } if number.0 > 1),
            reach::HEAL_TWICE
        );
        sometimes!(
            matches!(step, HealStep::Preempted { .. }),
            reach::HEAL_PREEMPTED
        );
        sometimes!(
            matches!(step, HealStep::Proposing { adopted: true, .. }),
            reach::HEAL_ADOPTED
        );
        sometimes!(matches!(step, HealStep::Done { .. }), reach::HEAL_PUBLISHED);
        sometimes!(
            matches!(step, HealStep::Superseded { .. }),
            reach::HEAL_SUPERSEDED
        );
        let generation = self
            .node(id)
            .live
            .as_ref()
            .and_then(|n| n.matchmaker_set().map(|s| s.generation.0));
        sometimes!(
            matches!(step, HealStep::Chosen { .. }) && generation.is_some_and(|g| g > 0),
            reach::HEAL_AFTER_HANDOVER
        );
        if let HealStep::Superseded { newer } = &step {
            let node = self.node_mut(id).live.as_mut().expect("a live node");
            let _ = node.learn_matchmakers(newer);
            self.drain_node(id, cx);
        }
        self.flush_healer(id, cx);
    }

    /// Replica `id` folds a matchmaker's answer to its read of the heals.
    pub(super) fn replica_heal_reply(
        &mut self,
        id: NodeId,
        reply: &HealReply,
        cx: &mut Cx<'_, Self>,
    ) {
        let Some(replica) = self.replica_mut(id).live.as_mut() else {
            return;
        };
        let moved = replica.on_heal_reply(reply);
        sometimes!(moved, reach::HEAL_REPLICA_LEARNED);
        self.drain_replica(id, cx);
    }
}
