//! The handover of the matchmaker set, as its one owner runs it (Matchmaker
//! Paxos §5): the `MatchmakerReconfigurer` of paros-consensus, in the loop
//! of a journal controller (#1766 (matchmaker failure: one owner), rule 3;
//! the `Reconfigurer` role of frankenpaxos).
//!
//! A controller runs a handover in two cases, and in no other:
//!
//! - the rules order one ([`Order::RunHandover`]): a set that a stop froze
//!   (item M1 of `paros_controller::rules`), or a member of the set in
//!   force that stays stuck (item M2);
//! - an operator asks for one ([`ClientCall::HandOver`]).
//!
//! It runs one handover at a time. It keeps nothing on disk: each run of
//! the controller draws a new run id, which the decree ballots carry (rule
//! 4). A controller that stops loses its handover; the steps are
//! idempotent, and the next owner that meets the stopped set (this
//! controller again, or another one) finishes it toward its own target.
//! Two controllers that run the same handover at one time run one decree,
//! and choose one successor (`specs/tla/handover/`).
//!
//! The owner alone declares the matchmaker shard to a simulation, when the
//! decree chose a set: the members of the new set that hold its bootstrap,
//! with the old set until a majority of the new set serves it, then every
//! member once each one serves it; and the matchmaker pool, as large as
//! the new set.
//!
//! [`Order::RunHandover`]: paros_controller::Order::RunHandover
//! [`ClientCall::HandOver`]: crate::wire::ClientCall::HandOver

use moonpool_buggify::hint;
use paros_consensus::matchmaker::{
    MatchmakerPhase, ReconfigureOutcome, ReconfigurePurpose, ReconfigureReply, ReconfigureRequest,
    ReconfigurerPhase, ReconfigurerStep, StartRefusal, ToMatchmaker,
};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_controller::matchmakers_in_force;

use super::Controller;
use crate::config::Address;
use crate::ports::{Network, Random};
use crate::shard;
use crate::wire::{ChangeRefusal, ClientAnswer, Packet};

/// The beats to skip between two re-sends of a running handover: drawn in
/// this range after each re-send (`low..high`, so the re-sends are 2 to 4
/// beats apart), so that two controllers that run the decree of the same
/// set do not re-open it at the same beat for ever. A handover that starts
/// re-sends at the next beat.
const RESEND_TICKS: (u64, u64) = (1, 4);

/// The most times a controller doubles its patience with a handover after
/// it gives one up: `handover_stall_ticks` times 2 to this power.
const PATIENCE_DOUBLINGS: u32 = 6;

/// The patience of a controller with its next handover, in beats with no
/// progress, after it gave one up at `patience`: twice as much, up to
/// `stall` (the `handover_stall_ticks` of the journal) times
/// 2^[`PATIENCE_DOUBLINGS`]. A controller that gives up a handover finishes
/// it again (the set stays stopped), so a patience shorter than one step of
/// the handover (a round trip and the durable writes of the matchmakers)
/// would give up every try for ever. The doubling makes the patience pass
/// any step time that the cap allows, so the handover ends once the faults
/// stop. Once no handover runs and the matchmakers report a newer set, the
/// patience is `stall` again.
pub(super) fn patience_after_give_up(patience: u64, stall: u64) -> u64 {
    let cap = stall.saturating_mul(1 << PATIENCE_DOUBLINGS);
    patience.saturating_mul(2).min(cap).max(stall)
}

impl<N: Network> Controller<'_, N> {
    /// Starts a handover of `set` toward `target`, when none runs and
    /// `target` names only matchmakers of the pool. Whether it started.
    ///
    /// A target that names a matchmaker outside the pool is never run: the
    /// bootstrap of such a set waits for a member that has no address, so
    /// one bad call would freeze the matchmakers until the owner gives up.
    pub(super) async fn run_handover(
        &mut self,
        set: &MatchmakerSet,
        target: Vec<MatchmakerId>,
    ) -> bool {
        self.start_handover(set, target).await.is_ok()
    }

    /// [`Self::run_handover`], with the reason when it does not start: a
    /// target outside the pool is [`StartRefusal::Empty`], as an empty one.
    async fn start_handover(
        &mut self,
        set: &MatchmakerSet,
        target: Vec<MatchmakerId>,
    ) -> Result<(), StartRefusal> {
        if !target
            .iter()
            .all(|id| self.config.matchmakers.contains_key(id))
        {
            return Err(StartRefusal::Empty);
        }
        self.handover.start(set, target)?;
        self.saw_vote = false;
        self.resend_in = 0;
        hint!("paros-journal: a controller starts a handover").await;
        self.flush_handover().await;
        Ok(())
    }

    /// The operator asks for a handover of the set of `generation` to
    /// `matchmakers` ([`crate::wire::ClientCall::HandOver`]), call `id`
    /// from `reply_to`. The controller takes it when it sees that
    /// generation in force. A target equal to the set is a handover of the
    /// set to itself: it gives a member that lost its bootstrap the set
    /// again, under a new generation.
    ///
    /// A refusal is the answer, at once. A handover that starts is answered
    /// later ([`Self::answer_handover`]): the view of this controller can lag
    /// behind the set in force (the operator may have read a later
    /// generation from a leader), so only the matchmakers tell whether the
    /// set of `generation` is still in force.
    pub(super) async fn hand_over(
        &mut self,
        reply_to: &Address,
        id: u64,
        generation: MatchmakerGeneration,
        matchmakers: Vec<MatchmakerId>,
    ) -> Option<ClientAnswer> {
        let answer = self.take_hand_over(generation, matchmakers).await;
        if answer.is_none() {
            self.answering = Some((reply_to.clone(), id, generation));
        }
        answer
    }

    /// [`Self::hand_over`]: the refusal, or `None` once the handover started.
    async fn take_hand_over(
        &mut self,
        generation: MatchmakerGeneration,
        mut matchmakers: Vec<MatchmakerId>,
    ) -> Option<ClientAnswer> {
        matchmakers.sort_unstable();
        matchmakers.dedup();
        if matchmakers.is_empty()
            || !matchmakers
                .iter()
                .all(|id| self.config.matchmakers.contains_key(id))
        {
            return Some(ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember));
        }
        if self.handover.is_busy() {
            return Some(ClientAnswer::ChangeRefused(ChangeRefusal::HandingOver));
        }
        // The operator read `generation` from a leader, and the view of
        // this controller can lag behind it (a lost feedback, a handover
        // that another controller ran): a generation below one that any
        // party reported is stale, whatever the view shows in force.
        if generation < self.highest_generation() {
            return Some(ClientAnswer::ChangeRefused(ChangeRefusal::Stale));
        }
        let Some(set) = matchmakers_in_force(&self.view, &self.policy) else {
            // A controller that just started heard no feedback yet: it
            // cannot tell which set is in force.
            return Some(ClientAnswer::ChangeRefused(ChangeRefusal::Unproven));
        };
        if set.generation != generation {
            return Some(ClientAnswer::ChangeRefused(ChangeRefusal::Stale));
        }
        match self.start_handover(&set, matchmakers).await {
            Ok(()) => {}
            Err(StartRefusal::Busy) => {
                return Some(ClientAnswer::ChangeRefused(ChangeRefusal::HandingOver));
            }
            Err(StartRefusal::Empty) => {
                return Some(ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember));
            }
        }
        probe!(
            reachable,
            "paros-journal: handover: the operator starts one"
        );
        None
    }

    /// Answers the operator's handover that runs ([`Self::hand_over`]) once
    /// `step` tells whether its set was in force:
    ///
    /// - the decree proposes, and no member of the old set reported a vote
    ///   in its promise ([`Controller::saw_vote`]): a quorum of the old set
    ///   promised the decree with no vote, so no successor was chosen
    ///   before the call (a choice needs the votes of a quorum, and two
    ///   quorums meet), and the answer is `HandingOver`;
    /// - a member reported a vote, even one for the same target, or a
    ///   member names a successor: a handover of another owner may have
    ///   gone first, and the answer is `Stale`.
    ///
    /// A handover given up gets no answer: the call of the operator times
    /// out, and the handover may or may not end.
    async fn answer_handover(&mut self, step: &ReconfigurerStep) {
        let answer = match step {
            ReconfigurerStep::Proposing { .. } if !self.saw_vote => {
                let Some((_, _, generation)) = &self.answering else {
                    return;
                };
                ClientAnswer::HandingOver(*generation)
            }
            ReconfigurerStep::Proposing { .. } | ReconfigurerStep::Superseded { .. } => {
                ClientAnswer::ChangeRefused(ChangeRefusal::Stale)
            }
            _ => return,
        };
        let Some((reply_to, id, _)) = self.answering.take() else {
            return;
        };
        let _ = self
            .network
            .send(&reply_to, Packet::Answer { id, answer })
            .await;
    }

    /// The highest matchmaker generation that any feedback in the view
    /// reported: a set that a matchmaker serves or froze, or a set that a
    /// node believes. Each party only moves forward, so it never falls.
    fn highest_generation(&self) -> MatchmakerGeneration {
        let matchmakers = self
            .view
            .matchmakers()
            .values()
            .map(|aged| aged.feedback.set.generation);
        let nodes = self
            .view
            .nodes()
            .values()
            .filter_map(|aged| aged.feedback.matchmakers);
        matchmakers
            .chain(nodes)
            .max()
            .unwrap_or(MatchmakerGeneration(0))
    }

    /// Steps one answer of a matchmaker to a step of the handover.
    ///
    /// A member of the set that the handover stops can refuse the stop
    /// because it missed the publication of that set: it reports an older
    /// set, or the set while it is inactive. The owner stops only a set
    /// that a member served, so the set was chosen, and the owner tells
    /// the member (the `Chosen` request): a member that holds the
    /// bootstrap activates and its next answer is a stop. Without it, a
    /// stop that needs that member would never close.
    pub(super) async fn take_handover_reply(&mut self, reply: ReconfigureReply) {
        if let ReconfigureOutcome::Refused { current, phase, .. } = &reply.outcome
            && let ReconfigurerPhase::Stopping { old, .. } = self.handover.phase()
            && old.contains(reply.matchmaker)
            && (current.generation < old.generation
                || (current.generation == old.generation && *phase == MatchmakerPhase::Inactive))
        {
            probe!(
                reachable,
                "paros-journal: handover: a stale member learns the set"
            );
            let old = old.clone();
            self.publish_to_matchmaker(&old, reply.matchmaker).await;
        }
        let held_vote = matches!(
            &reply.outcome,
            ReconfigureOutcome::Promised { vote: Some(_), .. }
        );
        let step = self.handover.on_reply(reply);
        // Only a promise the decree counted tells of a vote: a repeated or
        // late promise of an earlier generation or ballot is ignored by the
        // reconfigurer, and the vote it carries says nothing of this decree.
        if held_vote
            && matches!(
                step,
                ReconfigurerStep::Promised { .. } | ReconfigurerStep::Proposing { .. }
            )
        {
            self.saw_vote = true;
        }
        mark_step(&step);
        self.answer_handover(&step).await;
        if let ReconfigurerStep::Done { successor } = &step {
            // Every member serves the set now: each one holds a whole copy.
            self.declare(successor, successor.members(), None);
            hint!("paros-journal: a handover is done").await;
        }
        if let ReconfigurerStep::Superseded { successor } = &step {
            // A member names the successor that the decree chose, so the
            // set is chosen. The owner that chose it can be gone before it
            // told the successor: each member of the successor that holds
            // the bootstrap and missed the `Chosen` stays inactive for
            // ever, and no member of it serves to publish it (item M3).
            // The owner that meets the chosen set tells each member, and
            // tells them again on its beats until each one serves it: the
            // `Chosen` requests can be lost too. The pool keeps the spares
            // of the set before any member learns it from this owner.
            self.declare(successor, &[], None);
            for member in successor.members() {
                self.publish_to_matchmaker(successor, *member).await;
            }
            self.superseded = Some(successor.clone());
        }
        self.flush_handover().await;
    }

    /// Tells matchmaker `to` that `set` was chosen (item M3 of
    /// `paros_controller::rules`): the `Chosen` request of the core. A
    /// matchmaker records it only when it fits what it holds.
    pub(super) async fn publish_to_matchmaker(&self, set: &MatchmakerSet, to: MatchmakerId) {
        let Some(generation) = set.generation.0.checked_sub(1) else {
            return;
        };
        let Some(address) = self.config.matchmakers.get(&to) else {
            return;
        };
        hint!("paros-journal: a controller tells a matchmaker the set in force").await;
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

    /// The beat of the handover: give up one that made no progress for
    /// too long, else re-send what is not answered.
    pub(super) async fn beat_handover(&mut self, random: &impl Random) {
        if !self.handover.is_busy() {
            self.republish(random).await;
            // The patience raised by give-ups belongs to one set: once the
            // matchmakers report a newer set, it starts again.
            let latest = self
                .view
                .matchmakers()
                .values()
                .map(|aged| aged.feedback.set.generation)
                .max();
            if latest != self.patience_generation {
                self.patience_generation = latest;
                self.patience = self.config.tunables.handover_stall_ticks;
            }
            return;
        }
        self.handover.tick();
        if self.handover.stalled_for() >= self.patience {
            probe!(
                reachable,
                "paros-journal: handover: a stalled handover is given up"
            );
            let _ = self.handover.abandon();
            self.answering = None;
            self.patience =
                patience_after_give_up(self.patience, self.config.tunables.handover_stall_ticks);
            return;
        }
        if self.resend_in > 0 {
            self.resend_in -= 1;
            return;
        }
        let (low, high) = RESEND_TICKS;
        self.resend_in = random.between(low, high);
        self.handover.resend();
        self.flush_handover().await;
    }

    /// Tells again each member of the chosen set that this controller met
    /// as a successor ([`Controller::superseded`]) and that does not serve
    /// it yet, on the re-send cadence of the handover. It stops once a
    /// majority of the set serves it (item M3 then tells each member that
    /// lags, from a member that serves; a member that never got the
    /// bootstrap cannot serve from a `Chosen` alone), or once a matchmaker
    /// reports a later set.
    async fn republish(&mut self, random: &impl Random) {
        let Some(set) = self.superseded.clone() else {
            return;
        };
        let matchmakers = self.view.matchmakers();
        let later = matchmakers
            .values()
            .any(|aged| aged.feedback.set.generation > set.generation);
        let missing: Vec<MatchmakerId> = set
            .members()
            .iter()
            .copied()
            .filter(|member| {
                !matchmakers.get(member).is_some_and(|aged| {
                    aged.feedback.active && aged.feedback.set.generation == set.generation
                })
            })
            .collect();
        let serving = set.members().len() - missing.len();
        if later || serving > set.members().len() / 2 {
            self.superseded = None;
            return;
        }
        if self.resend_in > 0 {
            self.resend_in -= 1;
            return;
        }
        let (low, high) = RESEND_TICKS;
        self.resend_in = random.between(low, high);
        for member in missing {
            self.publish_to_matchmaker(&set, member).await;
        }
    }

    /// Sends the batch of the handover. The reconfigurer keeps nothing on
    /// disk, so nothing is written first. A set chosen in this batch is
    /// declared before the requests that publish it leave.
    async fn flush_handover(&mut self) {
        let ready = self.handover.ready();
        let requests = ready.requests().to_vec();
        ready.advance();
        self.declare_matchmakers();
        self.book_target();
        for (to, request) in requests {
            if let Some(address) = self.config.matchmakers.get(&to) {
                let packet = Packet::ToMatchmaker(ToMatchmaker::Reconfigure(request));
                let _ = self.network.send(address, packet).await;
            }
        }
    }

    /// Declares to a simulation the target of the handover that this run
    /// drives, before a request of it leaves: every member keeps its store
    /// from the first `Bootstrap` on, until this run declares the chosen
    /// set with the members that hold its bootstrap. A member that took
    /// the bootstrap and lost its store before that declaration would
    /// leave a chosen set with too few holders to serve it, and the owner
    /// keeps nothing on disk to bootstrap it again. The booking ends when
    /// the run declares the chosen set, adopts the set of another owner,
    /// or gives the handover up; a booking of an earlier run ends once a
    /// majority of a later set serves ([`Self::end_passed_bookings`]).
    fn book_target(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let wanted = match self.handover.phase() {
            ReconfigurerPhase::Stopping { old, target, .. } => {
                Some((old.generation, target.clone()))
            }
            ReconfigurerPhase::Bootstrapping { old, bootstrap, .. }
            | ReconfigurerPhase::Deciding { old, bootstrap, .. } => {
                Some((old.generation, bootstrap.set.members().to_vec()))
            }
            ReconfigurerPhase::Publishing { .. } | ReconfigurerPhase::Idle => None,
        };
        if wanted == self.target_booked {
            return;
        }
        if let Some((generation, _)) = self.target_booked.take() {
            shard::end_matchmaker_owner_booking(self.config, &self.me, generation);
        }
        if let Some((generation, target)) = wanted {
            let host = |address: &Address| self.network.host(address);
            shard::book_matchmaker_target(self.config, &self.me, generation, &target, &host);
            self.own_ended = None;
            probe!(
                reachable,
                "paros-journal: handover: the owner books its target"
            );
            self.target_booked = Some((generation, target));
        }
    }

    /// Ends the target bookings of every controller of a handover that
    /// replaced a set below the latest set that a majority of its members
    /// serves: each such handover chose a set that serves, or never
    /// chooses (its old set was replaced). The booking of this controller
    /// for the set that serves ends too when this run drives no handover: a
    /// majority of the set serves, so no stop of it closed, and no decree
    /// of an earlier run of this controller ever voted on its target. The
    /// booking of another controller for the set that serves stands: its
    /// handover may run.
    pub(super) fn end_passed_bookings(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let matchmakers = self.view.matchmakers();
        let serves = |generation: MatchmakerGeneration, members: &[MatchmakerId]| {
            let serving = members
                .iter()
                .filter(|member| {
                    matchmakers.get(member).is_some_and(|aged| {
                        aged.feedback.active && aged.feedback.set.generation == generation
                    })
                })
                .count();
            serving * 2 > members.len()
        };
        let Some(in_force) = matchmakers
            .values()
            .map(|aged| &aged.feedback.set)
            .filter(|set| serves(set.generation, set.members()))
            .map(|set| set.generation)
            .max()
        else {
            return;
        };
        if !self.handover.is_busy() {
            // A booking of this controller for the set that serves is of an
            // earlier run, or of a handover that this run left.
            self.target_booked = None;
            if self.own_ended != Some(in_force) {
                shard::end_matchmaker_owner_booking(self.config, &self.me, in_force);
                self.own_ended = Some(in_force);
            }
        } else if self
            .target_booked
            .as_ref()
            .is_some_and(|(generation, _)| *generation < in_force)
        {
            self.target_booked = None;
        }
        let mut generation = self.bookings_passed;
        while generation < in_force {
            for controller in self.config.controllers.values() {
                shard::end_matchmaker_owner_booking(self.config, controller, generation);
            }
            generation = MatchmakerGeneration(generation.0 + 1);
        }
        self.bookings_passed = self.bookings_passed.max(in_force);
    }

    /// Declares to a simulation the matchmaker set that the running
    /// handover chose ([`crate::shard`]) while it publishes it: the members
    /// that hold its bootstrap or already serve it (only they hold a whole
    /// copy). Until a majority of the new set serves it, the old set keeps
    /// a majority too: the owner keeps nothing on disk, and before a member
    /// serves the new set only the votes of the decree in the old set tell
    /// which set was chosen, so an owner that stops then leaves the next
    /// owner the old set to learn it from (the durable knower of
    /// `specs/tla/handover-heal/`). [`Self::take_handover_reply`] declares
    /// every member once the handover is done. Only the owner declares the
    /// matchmaker shard, and only a chosen set: a set is chosen once, so
    /// two owners declare the same one.
    fn declare_matchmakers(&mut self) {
        let (old, successor, holders, serving) = match self.handover.phase() {
            ReconfigurerPhase::Publishing {
                old,
                successor,
                boot_acks,
                new_acks,
                ..
            } => (
                old.clone(),
                successor.clone(),
                boot_acks.union(new_acks).copied().collect::<Vec<_>>(),
                new_acks.len(),
            ),
            _ => return,
        };
        let known = serving * 2 > successor.members().len();
        if known {
            probe!(
                reachable,
                "paros-journal: handover: the owner releases the old set"
            );
        }
        self.declare(&successor, &holders, (!known).then_some(&old));
    }

    /// Declares `holders`, members of the chosen set `successor`, as the
    /// holders of the matchmaker shard, with the set `before` it while no
    /// majority of `successor` serves it, when it changed since the last
    /// declaration of this controller. It declares the matchmaker pool
    /// first, also with no holder: as many clean copies as `successor` has
    /// members, so a lost member of it has a spare. A controller whose view shows a
    /// later generation than `successor` declares nothing: its answer came
    /// late.
    fn declare(
        &mut self,
        successor: &MatchmakerSet,
        holders: &[MatchmakerId],
        before: Option<&MatchmakerSet>,
    ) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let later = self
            .view
            .matchmakers()
            .values()
            .any(|aged| aged.feedback.set.generation > successor.generation);
        if later {
            return;
        }
        let declared = (successor.generation, holders.to_vec(), before.is_some());
        if self.declared.as_ref() == Some(&declared) {
            return;
        }
        let host = |address: &Address| self.network.host(address);
        // The pool needs no holder: a chosen set needs its spares from the
        // moment any party can learn it, also when its bootstrap holders
        // are not known to this controller yet (its decree adopted the
        // proposal of another owner).
        shard::declare_matchmaker_pool(self.config, successor.members().len(), &host);
        let hosts = shard::matchmaker_hosts(self.config, holders, &host);
        if hosts.is_empty() {
            return;
        }
        match before {
            Some(before) => {
                let old = shard::matchmaker_hosts(self.config, before.members(), &host);
                shard::declare_matchmakers(self.config, &old, Some(&hosts));
            }
            None => shard::declare_matchmakers(self.config, &hosts, None),
        }
        probe!(
            reachable,
            "paros-journal: handover: the owner declares a chosen set"
        );
        self.declared = Some(declared);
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
                "paros-journal: handover: a target majority holds the bootstrap"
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
