//! The matchmaker set handover ([`Action::Handover`](super::Action::Handover)):
//! each node's driver holds a `MatchmakerReconfigurer`. A node starts a
//! handover to a target drawn from the matchmaker pool, finishes a frozen
//! generation it meets with no successor toward the target that its stop
//! named (MMP §5), adopts the set a handover chose,
//! and tells a matchmaker left behind the set it knows (the discovery rules of
//! `paros_consensus::models::handover`). The reconfigurer keeps only its
//! decree round on disk: a crash of its node loses the rest.

use moonpool_walk::{Cx, sometimes};
use paros_consensus::matchmaker::{
    MatchOutcome, MatchRefusal, MatchReply, ReconfigurePurpose, ReconfigureReply,
    ReconfigureRequest, ReconfigurerStep,
};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_consensus::{MatchmakerReconfigurer, NodeId};

use super::{Cluster, Envelope, Mutant, Party, Wire, reach, trace};

/// The driver ticks a handover may stall before its node gives it up.
const ABANDON_TICKS: u64 = 12;

impl Cluster {
    /// A fresh reconfigurer for node `id`, from its decree round on disk.
    pub(super) fn reconfigurer(&self, id: NodeId) -> MatchmakerReconfigurer {
        let round = self.decree_rounds[Self::index(id.0)];
        MatchmakerReconfigurer::new(id, round)
    }

    /// A node starts a handover from the set it believes to a target drawn
    /// from the matchmaker pool. Returns whether a handover started.
    pub(super) fn handover(&mut self, cx: &mut Cx<'_, Self>) -> bool {
        let live: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|site| site.live.is_some())
            .map(|site| site.id)
            .collect();
        let Some(&id) = cx.rng().pick(&live) else {
            return false;
        };
        let node = self.node(id).live.as_ref().expect("a live node");
        let Some(set) = node.matchmaker_set().cloned() else {
            return false;
        };
        let mut pool = self.matchmaker_ids();
        // A matchmaker held down for a retirement check is the lost member
        // that the handover replaces (`Steer::HeldCheck`).
        pool.retain(|m| self.held_for_check.is_none_or(|(held, _)| held != *m));
        // A matchmaker held down for good since the calm never joins a new
        // set: a target that names it could lose its majority for good.
        pool.retain(|m| self.control.held != Some(*m));
        let size = if cx.rng().chance(1, 4) { 1 } else { 3 };
        while pool.len() > size {
            let out = Self::index(cx.rng().below(pool.len() as u64));
            pool.remove(out);
        }
        if pool == set.members() {
            return false;
        }
        let index = Self::index(id.0);
        let size = pool.len();
        if self.reconfigurers[index].start(&set, pool).is_err() {
            return false;
        }
        self.control.chosen = Some(size);
        self.flush_reconfigurer(id, cx);
        true
    }

    /// Send the reconfigurer's batch of node `id`.
    pub(super) fn flush_reconfigurer(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let index = Self::index(id.0);
        let ready = self.reconfigurers[index].ready();
        // Persist before send: the round is on disk before its requests leave.
        let round = ready.round();
        let requests = ready.requests().to_vec();
        ready.advance();
        if let Some(round) = round {
            self.decree_rounds[index] = round;
        }
        for (to, request) in requests {
            cx.send(Envelope {
                to: Party::Matchmaker(to),
                msg: Wire::Reconfigure(request),
            });
        }
    }

    /// The driver's beat of node `id`'s handover: give up a stalled one,
    /// re-send what is unanswered.
    pub(super) fn tick_reconfigurer(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let reconfigurer = &mut self.reconfigurers[Self::index(id.0)];
        if !reconfigurer.is_busy() {
            return;
        }
        reconfigurer.tick();
        if reconfigurer.stalled_for() >= ABANDON_TICKS {
            let _ = reconfigurer.abandon();
            return;
        }
        reconfigurer.resend();
        self.flush_reconfigurer(id, cx);
    }

    /// A matchmaker answers a handover's request: step, persist, reply.
    pub(super) fn reconfigure_request(
        &mut self,
        id: MatchmakerId,
        request: ReconfigureRequest,
        cx: &mut Cx<'_, Self>,
    ) {
        let from = request.from;
        let mut request = request;
        if self.flavor.mutant == Some(Mutant::ShrinkBootstrap) {
            shrink_bootstrap(&mut request);
        }
        let before = self
            .matchmaker(id)
            .live
            .as_ref()
            .map(trace::handover_before);
        let Some(replies) = self.matchmaker_mut(id).reconfigure(request) else {
            return;
        };
        if let (Some(before), Some(matchmaker)) = (before, self.matchmaker(id).live.as_ref()) {
            for event in trace::handover_steps(id, &before, matchmaker) {
                cx.record(event);
            }
        }
        self.bind_registrations(id);
        for reply in replies {
            cx.send(Envelope {
                to: Party::Node(from),
                msg: Wire::ReconfigureReply(reply),
            });
        }
    }

    /// Node `id`'s reconfigurer folds a matchmaker's answer; the node adopts
    /// a set the handover chose.
    pub(super) fn reconfigure_reply(
        &mut self,
        id: NodeId,
        reply: ReconfigureReply,
        cx: &mut Cx<'_, Self>,
    ) {
        if self.node(id).live.is_none() {
            return;
        }
        let step = self.reconfigurers[Self::index(id.0)].on_reply(reply);
        sometimes!(
            matches!(step, ReconfigurerStep::Chosen { .. }),
            reach::HANDED_OVER
        );
        if let ReconfigurerStep::Chosen { successor }
        | ReconfigurerStep::Done { successor }
        | ReconfigurerStep::Superseded { successor } = &step
        {
            let node = self.node_mut(id).live.as_mut().expect("a live node");
            let _ = node.learn_matchmakers(successor);
            self.drain_node(id, cx);
        }
        self.flush_reconfigurer(id, cx);
    }

    /// The driver's discovery rules on a matchmaking answer to node `id`,
    /// before the node folds it: finish a frozen generation with no
    /// successor, and tell a matchmaker left behind the set the node knows.
    pub(super) fn discover(&mut self, id: NodeId, reply: &MatchReply, cx: &mut Cx<'_, Self>) {
        let MatchOutcome::Refused(refusal) = &reply.outcome else {
            return;
        };
        let Some(believed) = self
            .node(id)
            .live
            .as_ref()
            .and_then(|node| node.matchmaker_set().cloned())
        else {
            return;
        };
        match refusal {
            MatchRefusal::Stopped {
                successor: None,
                target: Some(target),
            } => {
                self.finish(id, reply.generation, target.clone(), cx);
            }
            MatchRefusal::Generation { current }
                if current.generation < believed.generation && believed.generation.0 > 0 =>
            {
                Self::republish(id, reply.matchmaker, &believed, cx);
            }
            MatchRefusal::Inactive if believed.generation.0 > 0 => {
                Self::republish(id, reply.matchmaker, &believed, cx);
            }
            _ => {}
        }
    }

    /// Node `id` met `generation` frozen with no successor (a matchmaking
    /// refusal or a GC ack): it finishes the handover toward `target`, the
    /// target that the stop which froze it named, when it believes that
    /// generation and runs no handover of its own.
    pub(super) fn finish(
        &mut self,
        id: NodeId,
        generation: MatchmakerGeneration,
        target: Vec<MatchmakerId>,
        cx: &mut Cx<'_, Self>,
    ) {
        let Some(believed) = self
            .node(id)
            .live
            .as_ref()
            .and_then(|node| node.matchmaker_set().cloned())
        else {
            return;
        };
        let reconfigurer = &mut self.reconfigurers[Self::index(id.0)];
        if generation == believed.generation
            && !reconfigurer.is_busy()
            && reconfigurer.start(&believed, target).is_ok()
        {
            self.flush_reconfigurer(id, cx);
        }
    }

    /// Whether a crash of matchmaker `id` may wipe its disk: the flavor
    /// wipes, the faults are on, no disk was wiped yet, `id` is a member of
    /// the bootstrap set, no matchmaker holds a later generation, and `id`
    /// holds no bootstrap of a proposed set. The bootstrap set has three
    /// members, so one lost store leaves a quorum. A proposed set can be
    /// smaller: a set of one survives no loss, so a wipe of a member that
    /// holds its bootstrap is a fault beyond the contract of the set, and
    /// the chosen set could never activate.
    pub(super) fn may_wipe(&self, id: MatchmakerId) -> bool {
        self.flavor.matchmaker_wipes
            && !self.calmed
            && !self.wiped
            && id.0 < self.flavor.matchmakers
            && self.matchmakers.iter().all(|site| site.generation().0 == 0)
            && !self.matchmaker(id).holds_a_bootstrap()
    }

    /// The driver of node `id` carries the controller's `Republish` (rule
    /// 15): it tells matchmaker `to` the set of `generation`, when the node
    /// runs and believes that set.
    pub(super) fn republish_believed(
        &mut self,
        id: NodeId,
        generation: MatchmakerGeneration,
        to: MatchmakerId,
        cx: &mut Cx<'_, Self>,
    ) {
        let Some(believed) = self
            .node(id)
            .live
            .as_ref()
            .and_then(|node| node.matchmaker_set().cloned())
        else {
            return;
        };
        if believed.generation == generation && generation.0 > 0 {
            Self::republish(id, to, &believed, cx);
        }
    }

    /// Tell matchmaker `to` the set `set` that node `from` knows was chosen.
    fn republish(from: NodeId, to: MatchmakerId, set: &MatchmakerSet, cx: &mut Cx<'_, Self>) {
        cx.send(Envelope {
            to: Party::Matchmaker(to),
            msg: Wire::Reconfigure(ReconfigureRequest {
                from,
                purpose: ReconfigurePurpose::Chosen {
                    generation: MatchmakerGeneration(set.generation.0 - 1),
                    successor: set.clone(),
                },
            }),
        });
    }
}

/// The [`Mutant::ShrinkBootstrap`] bug: a bootstrap loses its lowest
/// record on the wire.
fn shrink_bootstrap(request: &mut ReconfigureRequest) {
    if let ReconfigurePurpose::Bootstrap { bootstrap } = &mut request.purpose {
        bootstrap.registry.history.pop_first();
    }
}
