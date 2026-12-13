//! The handover of the matchmaker set, as a node runs it (Matchmaker Paxos
//! §5): the `MatchmakerReconfigurer` of paros-consensus, its decree round on
//! a storage of its own, and the rules by which a node finishes a handover
//! that another node left.
//!
//! A node runs a handover in three cases, and in no other:
//!
//! - the operator asks the leader for one ([`ClientCall::HandOver`]);
//! - the journal controller asks the leader to finish a set that its
//!   matchmakers report stopped ([`ClientCall::FinishHandover`]): a steady
//!   leader sends no matchmaking request, so it never meets the refusal
//!   below;
//! - a matchmaker refuses a request because its set is stopped with no
//!   successor ([`MatchRefusal::Stopped`] with no successor, or a
//!   garbage-collection ack that reports the set frozen): the node that
//!   stopped it is gone, and this node finishes the handover toward the
//!   target that the stop named.
//!
//! A node runs one handover at a time.
//!
//! When the handover chooses a set, or meets a set that another handover
//! chose, the node learns it (`ColocatedNode::learn_matchmakers`). A
//! matchmaker that missed the publication answers a later request as
//! inactive, or as a member of an older set: the node tells it the set that
//! it knows was chosen (the `Chosen` request, relayed as the core allows).
//! A steady leader sends no matchmaking request, so the journal controller
//! asks the leader to tell a member of the set in force that its feedback
//! shows behind ([`ClientCall::Republish`]).
//!
//! The reconfigurer keeps one value on disk: the round of its decree. The
//! node writes each new round to its round storage before a request of that
//! round leaves. A crash loses the rest of a handover; the steps are
//! idempotent, so the next node that meets the stopped set runs them again.
//!
//! [`ClientCall::HandOver`]: crate::wire::ClientCall::HandOver
//! [`ClientCall::FinishHandover`]: crate::wire::ClientCall::FinishHandover
//! [`ClientCall::Republish`]: crate::wire::ClientCall::Republish

use moonpool_buggify::hint;
use paros_consensus::WriteOp;
use paros_consensus::collector::GcStep;
use paros_consensus::matchmaker::{
    FromMatchmaker, MatchOutcome, MatchRefusal, MatchReply, ReconfigureOutcome, ReconfigurePurpose,
    ReconfigureReply, ReconfigureRequest, ReconfigurerPhase, ReconfigurerStep, ToMatchmaker,
};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_consensus::node::MatchmakerStep;

use super::Node;
use crate::config::Address;
use crate::ports::{Network, Random, Storage};
use crate::shard;
use crate::task::{HandoverRound, TaskError};
use crate::wire::{ChangeRefusal, ClientAnswer, Packet};

/// The beats to skip between two re-sends of a running handover: drawn in
/// this range after each re-send (`low..high`, so the re-sends are 2 to 4 beats apart),
/// so that two nodes that run the decree of the same set do not re-open it
/// at the same beat for ever. A handover that starts re-sends at the next
/// beat.
const RESEND_TICKS: (u64, u64) = (1, 4);

/// The most times a node doubles its patience with a handover after it
/// gives one up: `handover_stall_ticks` times 2 to this power.
const PATIENCE_DOUBLINGS: u32 = 6;

/// The patience of a node with its next handover, in beats with no
/// progress, after it gave one up at `patience`: twice as much, up to
/// `stall` (the `handover_stall_ticks` of the journal) times
/// 2^[`PATIENCE_DOUBLINGS`]. A node that gives up a handover finishes it
/// again (the set stays stopped), so a patience shorter than one step of
/// the handover (a round trip and the durable writes of the node and of
/// the matchmakers) would give up every try for ever. The doubling makes
/// the patience pass any step time that the cap allows, so the handover
/// ends once the faults stop. Once no handover runs and the node believes
/// a newer set, the patience is `stall` again.
fn patience_after_give_up(patience: u64, stall: u64) -> u64 {
    let cap = stall.saturating_mul(1 << PATIENCE_DOUBLINGS);
    patience.saturating_mul(2).min(cap).max(stall)
}

impl<S, D, N> Node<'_, S, D, N>
where
    S: Storage<Write = WriteOp>,
    D: Storage<Image = HandoverRound, Write = HandoverRound>,
    N: Network,
{
    /// Steps one answer of a matchmaker: into the core, or into the
    /// handover when it answers a step of the handover.
    pub(super) async fn take_matchmaker_answer(
        &mut self,
        reply: FromMatchmaker,
    ) -> Result<(), TaskError> {
        match &reply {
            FromMatchmaker::Match(reply) => self.discover(reply).await?,
            FromMatchmaker::Reconfigure(reply) => self.teach_stale(reply).await,
            FromMatchmaker::Gc(_) => {}
        }
        match self.core.step_matchmaker(reply) {
            MatchmakerStep::Handover(reply) => {
                let step = self.handover.on_reply(reply);
                mark_step(&step);
                if let ReconfigurerStep::Chosen { successor }
                | ReconfigurerStep::Done { successor }
                | ReconfigurerStep::Superseded { successor } = &step
                {
                    self.core.learn_matchmakers(successor);
                }
                if let ReconfigurerStep::Done { .. } = &step {
                    hint!("paros-journal: a handover is done").await;
                }
                self.flush_handover().await
            }
            // A stable leader meets a set that a handover stopped and did
            // not finish only here: it finishes the handover.
            MatchmakerStep::Gc(GcStep::Frozen { generation, target }) => {
                if self.finish(generation, target, &[]).await? {
                    probe!(
                        reachable,
                        "paros-journal: handover: a frozen gc answer finishes it"
                    );
                }
                Ok(())
            }
            MatchmakerStep::Match(_) | MatchmakerStep::Gc(_) => Ok(()),
        }
    }

    /// The rules of a node on a matchmaking answer, before the core folds
    /// it: finish a set that a handover stopped with no successor, and tell
    /// a matchmaker that missed a publication the set that this node knows
    /// was chosen.
    async fn discover(&mut self, reply: &MatchReply) -> Result<(), TaskError> {
        let MatchOutcome::Refused(refusal) = &reply.outcome else {
            return Ok(());
        };
        let Some(believed) = self.core.matchmaker_set().cloned() else {
            return Ok(());
        };
        match refusal {
            MatchRefusal::Stopped {
                successor: None,
                target: Some(target),
            } => {
                if self.finish(reply.generation, target.clone(), &[]).await? {
                    probe!(
                        reachable,
                        "paros-journal: handover: a stopped answer finishes it"
                    );
                }
            }
            MatchRefusal::Generation { current } if current.generation < believed.generation => {
                probe!(
                    reachable,
                    "paros-journal: handover: a stale matchmaker learns the set"
                );
                self.republish(reply.matchmaker, &believed).await;
            }
            MatchRefusal::Inactive => {
                probe!(
                    reachable,
                    "paros-journal: handover: an inactive matchmaker learns the set"
                );
                self.republish(reply.matchmaker, &believed).await;
            }
            _ => {}
        }
        Ok(())
    }

    /// Finishes the handover that stopped the set of `generation` toward
    /// `target`, when this node believes that set and runs no handover.
    /// `target` is the target that the stop named, or that target with the
    /// silent members `replaced` swapped for spares. A running handover
    /// that still waits to stop or to bootstrap a target that holds a
    /// replaced member gives way: that member never takes its bootstrap, so
    /// the handover cannot end, and an abandon is always safe (the decree
    /// keeps one successor). Whether it started the finish.
    ///
    /// A target that names a matchmaker outside the pool of the journal is
    /// never finished: the bootstrap of such a set waits for a member that
    /// has no address, and every later finish would aim at it, so one bad
    /// call would freeze the matchmakers for good. [`Self::hand_over`]
    /// holds a new target to the same rule.
    pub(super) async fn finish(
        &mut self,
        generation: MatchmakerGeneration,
        target: Vec<MatchmakerId>,
        replaced: &[MatchmakerId],
    ) -> Result<bool, TaskError> {
        if target.is_empty()
            || !target
                .iter()
                .all(|id| self.config.matchmakers.contains_key(id))
        {
            return Ok(false);
        }
        let Some(believed) = self.core.matchmaker_set().cloned() else {
            return Ok(false);
        };
        if generation != believed.generation {
            return Ok(false);
        }
        let stopped_size = match self.handover.phase() {
            ReconfigurerPhase::Stopping { target, .. } => target.len(),
            ReconfigurerPhase::Bootstrapping { bootstrap, .. } => bootstrap.set.members().len(),
            _ => 0,
        };
        let waits_on_replaced = match self.handover.phase() {
            ReconfigurerPhase::Stopping { target, .. } => {
                target.iter().any(|id| replaced.contains(id))
            }
            ReconfigurerPhase::Bootstrapping { bootstrap, .. } => bootstrap
                .set
                .members()
                .iter()
                .any(|id| replaced.contains(id)),
            _ => false,
        };
        if waits_on_replaced {
            probe!(
                reachable,
                "paros-journal: handover: a finish gives way to a new target"
            );
            let _ = self.handover.abandon();
        }
        // Rule 3a names a new target smaller than the stopped one when no
        // spare covers a silent member (`ShrinkTarget` of
        // `specs/tla/handover/`).
        if target.len() < stopped_size {
            probe!(
                reachable,
                "paros-journal: handover: a finish shrinks the target"
            );
        }
        if self.handover.is_busy() {
            return Ok(false);
        }
        if self.handover.start(&believed, target).is_err() {
            return Ok(false);
        }
        self.handover_resend_in = 0;
        hint!("paros-journal: a node finishes a stopped handover").await;
        self.flush_handover().await?;
        Ok(true)
    }

    /// The rule of a node on a handover answer, before the core folds it:
    /// a member of the set this node knows was chosen that refuses a step
    /// of the handover for an older set missed its publication (a handover
    /// given up after its decree chose and before every member heard), so
    /// the node tells it the set. Without it, that matchmaker never answers
    /// a step of the newer set, and a handover of the newer set never
    /// closes its stop.
    ///
    /// Only a member learns: the decree chose the set only once every
    /// member held its bootstrap, so a member activates on the lesson and
    /// answers `Learned`. A matchmaker outside the set (a spare, or one that
    /// two handovers left behind) cannot apply it and refuses again with its
    /// old set; teaching it would answer each refusal with a lesson for
    /// ever. A member that still refuses (a lost store) gets at most one
    /// lesson for each beat ([`Self::beat_handover`] clears the record).
    async fn teach_stale(&mut self, reply: &ReconfigureReply) {
        let ReconfigureOutcome::Refused { current, .. } = &reply.outcome else {
            return;
        };
        let Some(believed) = self.core.matchmaker_set().cloned() else {
            return;
        };
        if current.generation < believed.generation
            && believed.contains(reply.matchmaker)
            && self.taught.insert(reply.matchmaker)
        {
            probe!(
                reachable,
                "paros-journal: handover: a stale member learns the set"
            );
            self.republish(reply.matchmaker, &believed).await;
        }
    }

    /// Tells matchmaker `to` that the set of `generation` was chosen, when
    /// this node believes that set: the journal controller asks it for a
    /// member of the set in force that missed the publication (rule 15 of
    /// `paros_controller::rules`), since a steady leader sends no
    /// matchmaking request and so never meets the member's refusal.
    /// Whether it sent the `Chosen`.
    pub(super) async fn republish_believed(
        &self,
        generation: MatchmakerGeneration,
        to: MatchmakerId,
    ) -> bool {
        let Some(believed) = self.core.matchmaker_set().cloned() else {
            return false;
        };
        if believed.generation != generation || generation.0 == 0 {
            return false;
        }
        hint!("paros-journal: a node tells a matchmaker the set in force").await;
        self.republish(to, &believed).await;
        true
    }

    /// Tells matchmaker `to` that `set` was chosen, when `set` succeeds
    /// another set. A matchmaker records it only when it fits what it holds.
    async fn republish(&self, to: MatchmakerId, set: &MatchmakerSet) {
        let Some(generation) = set.generation.0.checked_sub(1) else {
            return;
        };
        let Some(address) = self.config.matchmakers.get(&to) else {
            return;
        };
        let request = ReconfigureRequest {
            from: self.id,
            purpose: ReconfigurePurpose::Chosen {
                generation: MatchmakerGeneration(generation),
                successor: set.clone(),
            },
        };
        let packet = Packet::ToMatchmaker(ToMatchmaker::Reconfigure(request));
        let _ = self.network.send(address, packet).await;
    }

    /// The operator asks for a handover of the set of `generation` to
    /// `matchmakers`. Only the leader takes it, so that the operator reads
    /// its progress from the same node ([`Node::members`]).
    pub(super) async fn hand_over(
        &mut self,
        generation: MatchmakerGeneration,
        mut matchmakers: Vec<MatchmakerId>,
    ) -> Result<ClientAnswer, TaskError> {
        if !self.core.is_leader() {
            return Ok(ClientAnswer::NotLeader(self.core.leader()));
        }
        let Some(believed) = self.core.matchmaker_set().cloned() else {
            return Ok(ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember));
        };
        if believed.generation != generation {
            return Ok(ClientAnswer::ChangeRefused(ChangeRefusal::Stale));
        }
        if self.handover.is_busy() {
            return Ok(ClientAnswer::ChangeRefused(ChangeRefusal::HandingOver));
        }
        matchmakers.sort_unstable();
        matchmakers.dedup();
        if matchmakers.is_empty()
            || !matchmakers
                .iter()
                .all(|id| self.config.matchmakers.contains_key(id))
        {
            return Ok(ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember));
        }
        if matchmakers == believed.members() {
            return Ok(ClientAnswer::ChangeRefused(ChangeRefusal::Unchanged));
        }
        if matchmakers.len() < believed.members().len() {
            // Rule 3b with no spare left drops the stuck members
            // (`Shrink` of `specs/tla/handover-heal/`).
            probe!(
                reachable,
                "paros-journal: handover: a handover shrinks the set"
            );
        }
        if self.handover.start(&believed, matchmakers).is_err() {
            // Neither busy nor empty: checked above.
            return Ok(ClientAnswer::ChangeRefused(ChangeRefusal::HandingOver));
        }
        self.handover_resend_in = 0;
        // The handover is declared before its first request leaves.
        self.declare_matchmakers();
        self.flush_handover().await?;
        probe!(
            reachable,
            "paros-journal: handover: the operator starts one"
        );
        hint!("paros-journal: a handover starts").await;
        Ok(ClientAnswer::HandingOver(generation))
    }

    /// The beat of the handover: give up one that made no progress for
    /// too long, else re-send what is not answered.
    pub(super) async fn beat_handover(&mut self, random: &impl Random) -> Result<(), TaskError> {
        self.taught.clear();
        if !self.handover.is_busy() {
            // The patience raised by give-ups belongs to one set: once this
            // node believes a newer set (its own handover is done, another
            // node finished one, or a matchmaker named it), it starts again.
            // Only while no handover runs: the belief moves at `Chosen`,
            // and the publication that follows keeps the raised patience.
            let believed = self.core.matchmaker_set().map(|set| set.generation);
            if believed != self.patience_generation {
                self.patience_generation = believed;
                self.handover_patience = self.config.tunables.handover_stall_ticks;
            }
            return Ok(());
        }
        self.handover.tick();
        if self.handover.stalled_for() >= self.handover_patience {
            probe!(
                reachable,
                "paros-journal: handover: a stalled handover is given up"
            );
            let _ = self.handover.abandon();
            self.handover_patience = patience_after_give_up(
                self.handover_patience,
                self.config.tunables.handover_stall_ticks,
            );
            return Ok(());
        }
        if self.handover_resend_in > 0 {
            self.handover_resend_in -= 1;
            return Ok(());
        }
        let (low, high) = RESEND_TICKS;
        self.handover_resend_in = random.between(low, high);
        self.handover.resend();
        self.flush_handover().await
    }

    /// Sends the batch of the handover: first the round of its decree,
    /// durably, then the requests.
    async fn flush_handover(&mut self) -> Result<(), TaskError> {
        let ready = self.handover.ready();
        if let Some(round) = ready.round() {
            self.rounds
                .persist(&[HandoverRound(round)])
                .await
                .map_err(TaskError::Storage)?;
            hint!("paros-journal: a handover round is durable, not sent").await;
        }
        let requests = ready.requests().to_vec();
        ready.advance();
        // A set chosen in this batch is declared before the requests that
        // publish it leave.
        self.declare_matchmakers();
        for (to, request) in requests {
            if let Some(address) = self.config.matchmakers.get(&to) {
                let packet = Packet::ToMatchmaker(ToMatchmaker::Reconfigure(request));
                let _ = self.network.send(address, packet).await;
            }
        }
        Ok(())
    }

    /// The members of the set that the running handover proposes or
    /// publishes, if one runs.
    fn handover_target(&self) -> Option<Vec<MatchmakerId>> {
        match self.handover.phase() {
            ReconfigurerPhase::Idle => None,
            ReconfigurerPhase::Stopping { target, .. } => Some(target.clone()),
            ReconfigurerPhase::Bootstrapping { bootstrap, .. } => {
                Some(bootstrap.set.members().to_vec())
            }
            // Phase 1 of the decree can adopt a value that another node
            // proposed (P2c): that value is the target from then on.
            ReconfigurerPhase::Deciding {
                bootstrap, decree, ..
            } => Some(
                decree
                    .value()
                    .cloned()
                    .unwrap_or_else(|| bootstrap.set.members().to_vec()),
            ),
            ReconfigurerPhase::Publishing { successor, .. } => Some(successor.members().to_vec()),
        }
    }

    /// Declares to a simulation the matchmaker set in force, when this node
    /// leads or runs a handover, and it changed since its last declaration
    /// ([`crate::shard`]). While a handover runs, the declaration is a move
    /// from the set that the node believes to the target: the journal needs
    /// a majority of each until the new set is chosen and published. A node
    /// that neither leads nor runs a handover declares nothing, and forgets
    /// what it declared, as for the nodes. One exception: a node that
    /// declared a move and is no longer busy ends that move with one last
    /// declaration of the set it believes, since no leader declares the
    /// set again while it stays the same for the leader.
    pub(super) fn declare_matchmakers(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let busy = self.handover.is_busy();
        if !self.core.is_leader() && !busy {
            let declared_move = matches!(&self.declared_matchmakers, Some((_, Some(_))));
            self.declared_matchmakers = None;
            if declared_move && let Some(believed) = self.core.matchmaker_set() {
                let host = |address: &Address| self.network.host(address);
                let now = shard::matchmaker_hosts(self.config, believed.members(), &host);
                let current = shard::replication(std::slice::from_ref(&now));
                moonpool_buggify::shard!(
                    shard::matchmakers(self.config.journal),
                    by = shard::declarer(self.id),
                    current = current
                );
            }
            return;
        }
        let Some(believed) = self.core.matchmaker_set() else {
            return;
        };
        let host = |address: &Address| self.network.host(address);
        let now = shard::matchmaker_hosts(self.config, believed.members(), &host);
        let next = self
            .handover_target()
            .filter(|target| target.as_slice() != believed.members())
            .map(|target| shard::matchmaker_hosts(self.config, &target, &host));
        let view = (now, next);
        if self.declared_matchmakers.as_ref() == Some(&view) {
            return;
        }
        let name = shard::matchmakers(self.config.journal);
        let by = shard::declarer(self.id);
        let current = shard::replication(std::slice::from_ref(&view.0));
        match &view.1 {
            None => moonpool_buggify::shard!(name, by = by, current = current),
            Some(next) => moonpool_buggify::shard!(
                name,
                by = by,
                current = current,
                next = shard::replication(std::slice::from_ref(next))
            ),
        }
        self.declared_matchmakers = Some(view);
    }
}

/// Marks each step of a matchmaker handover that a reply moves (MMP §5):
/// the simulation must reach every one.
fn mark_step(step: &ReconfigurerStep) {
    match step {
        ReconfigurerStep::Closed { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: the stop closes at a majority"
            );
        }
        ReconfigurerStep::Deciding { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: every target holds the bootstrap"
            );
        }
        ReconfigurerStep::Proposing { adopted: false, .. } => {
            probe!(
                reachable,
                "paros-journal: handover: the decree proposes its target"
            );
        }
        ReconfigurerStep::Proposing { adopted: true, .. } => {
            probe!(
                reachable,
                "paros-journal: handover: the decree adopts a prior vote"
            );
        }
        ReconfigurerStep::Preempted { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: a higher promise preempts the decree"
            );
        }
        ReconfigurerStep::Chosen { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: the successor is chosen"
            );
        }
        ReconfigurerStep::Done { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: the successor is published"
            );
        }
        ReconfigurerStep::Superseded { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: a chosen successor supersedes it"
            );
        }
        ReconfigurerStep::Ignored => {
            probe!(
                reachable,
                "paros-journal: handover: a reply of another phase is ignored"
            );
        }
        ReconfigurerStep::Stopped { .. } => {
            probe!(reachable, "paros-journal: handover: a matchmaker stops");
        }
        ReconfigurerStep::Bootstrapped { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: a target takes the bootstrap"
            );
        }
        ReconfigurerStep::Promised { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: a target promises the decree"
            );
        }
        ReconfigurerStep::Accepted { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: a target votes the decree"
            );
        }
        ReconfigurerStep::Published { .. } => {
            probe!(
                reachable,
                "paros-journal: handover: a matchmaker learns the successor"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{PATIENCE_DOUBLINGS, patience_after_give_up};

    #[test]
    fn each_give_up_doubles_the_patience_up_to_its_cap() {
        let stall = 2;
        let mut patience = stall;
        let mut seen = vec![patience];
        for _ in 0..10 {
            patience = patience_after_give_up(patience, stall);
            seen.push(patience);
        }
        assert_eq!(seen[..8], [2, 4, 8, 16, 32, 64, 128, 128]);
        assert_eq!(patience, stall << PATIENCE_DOUBLINGS, "the cap holds");
    }

    #[test]
    fn the_patience_never_falls_below_the_stall_and_never_overflows() {
        assert_eq!(patience_after_give_up(0, 5), 5);
        assert_eq!(patience_after_give_up(u64::MAX, u64::MAX), u64::MAX);
        assert_eq!(
            patience_after_give_up(u64::MAX / 2, u64::MAX / 4),
            u64::MAX - 1
        );
    }
}
