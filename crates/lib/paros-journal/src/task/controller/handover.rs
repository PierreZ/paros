//! The handover of the matchmaker set, as its one owner runs it (Matchmaker
//! Paxos §5): the `MatchmakerReconfigurer` of paros-consensus, in the loop
//! of a journal controller (#1766 (matchmaker failure: one owner), rule 3;
//! the `Reconfigurer` role of frankenpaxos).
//!
//! A controller runs a handover in two cases, and in no other:
//!
//! - the rules order one ([`Order::RunHandover`]): a set that a stop froze
//!   (item M1 of `paros_controller::rules`), a chosen set that no majority
//!   serves (item M1b), or a member of the set in force that stays stuck
//!   (item M2);
//! - an operator asks for one ([`ClientCall::HandOver`]).
//!
//! It runs one handover at a time. It keeps nothing on disk: each run of
//! the controller draws a new run id, which the decree ballots carry (rule
//! 4). A controller that stops loses its handover; the steps are
//! idempotent, and the next owner that meets the stopped set (this
//! controller again, or another one) finishes it toward its own target.
//! Two controllers that run the same handover at one time run one decree,
//! and choose one successor (`301b57d:specs/tla/handover/`).
//!
//! The owner alone declares the matchmaker shard to a simulation, when the
//! decree chose a set: the members of the new set that hold its bootstrap,
//! with the old set until a majority of the new set serves it, then every
//! member once each one serves it; and the matchmaker pool, as large as
//! the new set.
//!
//! [`Order::RunHandover`]: paros_controller::Order::RunHandover
//! [`ClientCall::HandOver`]: crate::wire::ClientCall::HandOver

use std::collections::{BTreeMap, BTreeSet};

use moonpool_buggify::hint;
use paros_consensus::contract::feedback::MatchmakerFeedback;
use paros_consensus::matchmaker::{
    MatchmakerPhase, ReconfigureOutcome, ReconfigurePurpose, ReconfigureReply, ReconfigureRequest,
    ReconfigurerPhase, ReconfigurerStep, StartRefusal, ToMatchmaker,
};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_controller::matchmakers_in_force;
use paros_controller::view::Aged;

use super::Controller;
use crate::config::{Address, endpoint_of};
use crate::ports::{Network, Random};
use crate::shard;
use crate::wire::{ChangeRefusal, ClientAnswer, Packet};

/// The beats to skip between two re-sends of a running handover: drawn in
/// this range after each re-send (`low..high`, so the re-sends are 2 to 4
/// beats apart), so that two controllers that run the decree of the same
/// set do not re-open it at the same beat for ever. A handover that starts
/// re-sends at the next beat. After a lost round of the decree the range is
/// longer ([`wait_after_lost_rounds`]).
const RESEND_TICKS: (u64, u64) = (1, 4);

/// The most times lost rounds double the range of [`RESEND_TICKS`].
const LOST_ROUND_DOUBLINGS: u32 = 4;

/// The range that a controller draws its wait from, in beats, before it
/// opens the decree again after it lost `lost` rounds to other controllers:
/// [`RESEND_TICKS`], whose end doubles with each lost round up to
/// 2^[`LOST_ROUND_DOUBLINGS`] times. A round needs two round trips and the
/// durable writes of the matchmakers. On a network where that takes longer
/// than the wait, each controller opens a higher round before the one of
/// another controller ends, and with a fixed range they can do so for ever.
/// With the doubling, soon one controller draws a wait that is shorter than
/// the others by a whole round, and its round ends.
fn wait_after_lost_rounds(lost: u32) -> (u64, u64) {
    let (low, high) = RESEND_TICKS;
    (low, high << lost.min(LOST_ROUND_DOUBLINGS))
}

impl<N: Network> Controller<'_, N> {
    /// Starts a handover of `set` toward `target`, when none runs and
    /// `target` names only matchmakers of the pool. Whether it started.
    ///
    /// A target that names a matchmaker outside the pool is never run: the
    /// bootstrap of such a set waits for a member that has no address, so
    /// one bad call would freeze the matchmakers for ever.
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
            .all(|id| self.addresses.matchmaker(*id).is_some())
        {
            return Err(StartRefusal::Empty);
        }
        // The decree chooses the target with the address of each member,
        // so that a task that learns the successor can reach it.
        let endpoints = target
            .iter()
            .map(|id| {
                let at = self
                    .addresses
                    .matchmaker(*id)
                    .expect("every member of the target is in the book, checked above");
                (*id, endpoint_of(at))
            })
            .collect();
        self.handover.start_naming(set, target, endpoints)?;
        self.saw_vote = false;
        self.resend_in = 0;
        self.lost_round = false;
        self.told.clear();
        self.counted.clear();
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
                .all(|id| self.addresses.matchmaker(*id).is_some())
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
            // The endpoints come from the same pool as the target, so
            // `Endpoints` does not happen here; it reads as an unknown member.
            Err(StartRefusal::Empty | StartRefusal::Endpoints) => {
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
    ///   member names a successor (the run is superseded, or it learns
    ///   that the set it proposes was chosen before its own decree): a
    ///   handover of another owner may have gone first, and the answer is
    ///   `Stale`.
    ///
    /// A handover given up because a later set went into force
    /// ([`Self::is_passed`]) is answered `Stale` too. One given up because a
    /// member is dead gets no answer: the call of the operator times out, and
    /// the handover may or may not end.
    async fn answer_handover(&mut self, step: &ReconfigurerStep) {
        let answer = match step {
            ReconfigurerStep::Proposing { .. } if !self.saw_vote => {
                let Some((_, _, generation)) = &self.answering else {
                    return;
                };
                ClientAnswer::HandingOver(*generation)
            }
            ReconfigurerStep::Proposing { .. }
            | ReconfigurerStep::Superseded { .. }
            | ReconfigurerStep::Chosen { .. } => ClientAnswer::ChangeRefused(ChangeRefusal::Stale),
            _ => return,
        };
        self.answer_operator(answer).await;
    }

    /// Sends `answer` to the operator whose handover runs, if one waits.
    async fn answer_operator(&mut self, answer: ClientAnswer) {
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
    /// node believes. Each party only moves forward, so it falls
    /// only when a matchmaker says that it lost its store.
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
    /// stop that needs that member would never close. A member that does
    /// not hold the bootstrap refuses the `Chosen` too, with the same
    /// refusal: the owner tells it once for each re-send of the handover
    /// ([`Controller::told`]), so the two do not send each other packets
    /// with no end.
    pub(super) async fn take_handover_reply(&mut self, reply: ReconfigureReply) {
        if let ReconfigureOutcome::Refused { current, phase, .. } = &reply.outcome
            && let ReconfigurerPhase::Stopping { old, .. } = self.handover.phase()
            && old.contains(reply.matchmaker)
            && (current.generation < old.generation
                || (current.generation == old.generation && *phase == MatchmakerPhase::Inactive))
            && self.told.insert(reply.matchmaker)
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
        let paged = page_of(&reply.outcome);
        let matchmaker = reply.matchmaker;
        // An answer to a step of the set that the run replaces: not a refusal, and not
        // an answer of the target to its bootstrap.
        let holds_old = !matches!(
            reply.outcome,
            ReconfigureOutcome::Refused { .. }
                | ReconfigureOutcome::Bootstrapped { .. }
                | ReconfigureOutcome::BootstrapPaged { .. }
        );
        let step = self.handover.on_reply(reply);
        if step != ReconfigurerStep::Ignored {
            mark_page(paged);
            if holds_old {
                self.counted.insert(matchmaker);
            }
        }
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
        if matches!(step, ReconfigurerStep::Preempted { .. }) {
            self.lost_rounds = self.lost_rounds.saturating_add(1);
            self.lost_round = true;
        }
        if matches!(
            step,
            ReconfigurerStep::Chosen { .. } | ReconfigurerStep::Superseded { .. }
        ) {
            // The decree ended, so no round waits: the controller tells the
            // chosen set again at the pace of a re-send.
            self.lost_round = false;
            self.resend_in = self.resend_in.min(RESEND_TICKS.1 - 1);
        }
        mark_step(&step);
        self.answer_handover(&step).await;
        self.tell_served_set().await;
        if let ReconfigurerStep::Done { successor } = &step {
            // Every member serves the set now: each one holds a whole copy.
            let _ = self.declare(successor, successor.members(), None);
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
            // of the set, and the owner books its members, before any
            // member learns it from this owner: this owner does not know
            // which members hold the bootstrap.
            self.superseded = Some(successor.clone());
            let _ = self.declare(successor, &[], None);
            self.book_target();
            for member in successor.members() {
                self.publish_to_matchmaker(successor, *member).await;
            }
        }
        self.flush_handover().await;
    }

    /// Tells the chosen set to its members while a stop waits, once a member
    /// of the stopped set refused the stop because it serves that set, or
    /// once the feedback of a member of the target says that it serves it. A
    /// member that is new in the target gets no stop, so only its feedback
    /// tells: when each member of the stopped set that moved on is lost, no
    /// refusal ever comes.
    ///
    /// The owner that chose the set can be gone before its `Chosen` reached
    /// the other members. When too few frozen members of the stopped set are
    /// left (one member of three moved on and another is lost for good), the
    /// stop can never close. While this handover runs, the controller
    /// publishes nothing else (item M3), so no other step tells those
    /// members. A member that holds the bootstrap serves the set after the
    /// `Chosen`. The owner tells each one at most once for each re-send of
    /// the handover ([`Controller::told`]).
    ///
    /// A member of the stopped set that did not freeze yet is not told: it
    /// may have missed the publication of the stopped set, and a later set
    /// would end the bootstrap that it needs to serve, and stop, that one
    /// ([`Self::take_handover_reply`]).
    async fn tell_served_set(&mut self) {
        let ReconfigurerPhase::Stopping {
            old,
            target,
            acks,
            activated,
            ..
        } = self.handover.phase()
        else {
            return;
        };
        // A member that moved on made the run take the set it serves as its
        // target (`MatchmakerReconfigurer::on_reply`): one generation above
        // `old`, with the endpoint of each member. A member serves a set only
        // once a decree chose it, so its feedback is proof at any age.
        let reported = self
            .view
            .matchmakers()
            .values()
            .map(|aged| &aged.feedback)
            .find(|feedback| {
                feedback.active
                    && feedback.set.contains(feedback.id)
                    && feedback.set.generation == target.generation
                    && feedback.set.members() == target.members()
            })
            .map(|feedback| &feedback.set);
        let by_feedback = activated.is_empty();
        let chosen = match reported {
            _ if !by_feedback => target.clone(),
            Some(set) => set.clone(),
            None => return,
        };
        let missing: Vec<MatchmakerId> = chosen
            .members()
            .iter()
            .copied()
            .filter(|member| !old.contains(*member) || acks.contains_key(member))
            .collect();
        // The run may have taken a new target: it is booked before a member
        // learns it from this owner.
        self.book_target();
        for member in missing {
            if self.told.insert(member) {
                if by_feedback {
                    probe!(
                        reachable,
                        "paros-journal: handover: a stop tells the set in a feedback"
                    );
                } else {
                    probe!(
                        reachable,
                        "paros-journal: handover: a stop tells the set a member serves"
                    );
                }
                self.publish_to_matchmaker(&chosen, member).await;
            }
        }
    }

    /// Tells matchmaker `to` that `set` was chosen (item M3 of
    /// `paros_controller::rules`): the `Chosen` request of the core. A
    /// matchmaker records it only when it fits what it holds.
    pub(super) async fn publish_to_matchmaker(&self, set: &MatchmakerSet, to: MatchmakerId) {
        let Some(generation) = set.generation.0.checked_sub(1) else {
            return;
        };
        let Some(address) = self.addresses.matchmaker(to) else {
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
        let packet = Packet::ToMatchmaker {
            request: ToMatchmaker::Reconfigure(request),
            reply_to: self.me.clone(),
        };
        let _ = self.network.send(address, packet).await;
    }

    /// The beat of the handover: give up one whose set was replaced or that waits
    /// for a dead member, else re-send what is not answered.
    pub(super) async fn beat_handover(&mut self, random: &impl Random) {
        self.renew_rounds();
        if !self.handover.is_busy() {
            self.republish(random).await;
            return;
        }
        if self.is_passed() {
            let _ = self.handover.abandon();
            let stale = ClientAnswer::ChangeRefused(ChangeRefusal::Stale);
            self.answer_operator(stale).await;
            return;
        }
        if self.waits_for_the_dead() {
            probe!(
                reachable,
                "paros-journal: handover: a wait for a dead member ends"
            );
            let _ = self.handover.abandon();
            self.answering = None;
            return;
        }
        if std::mem::take(&mut self.lost_round) {
            let (low, high) = wait_after_lost_rounds(self.lost_rounds);
            self.resend_in = random.between(low, high);
        }
        if self.resend_in > 0 {
            self.resend_in -= 1;
            return;
        }
        let (low, high) = RESEND_TICKS;
        self.resend_in = random.between(low, high);
        self.told.clear();
        self.handover.resend();
        self.tell_served_set().await;
        self.flush_handover().await;
    }

    /// Whether a set after the one that this run replaces went into force, so nobody
    /// waits for this run:
    ///
    /// - it stops a set, and a quorum of a later set serves that set, or served it
    ///   before a handover froze it. A member that froze for this run and then moved on
    ///   answers no stop again, so no answer may be left that ends the run. The rules
    ///   then see the later set too, and never order again the run that ends here;
    /// - it publishes a set, and a matchmaker reports a later one.
    ///
    /// Only fresh feedback counts: a member that reported a later set once and died
    /// since says nothing of the sets in force now.
    fn is_passed(&self) -> bool {
        let fresh = self
            .view
            .matchmakers()
            .values()
            .filter(|aged| aged.age <= self.policy.max_age);
        match self.handover.phase() {
            ReconfigurerPhase::Stopping { old, .. } => {
                let later: Vec<&MatchmakerFeedback> = fresh
                    .map(|aged| &aged.feedback)
                    .filter(|feedback| {
                        feedback.set.generation > old.generation
                            && (feedback.active || feedback.stopped || feedback.successor.is_some())
                    })
                    .collect();
                later.iter().any(|feedback| {
                    let same = later.iter().filter(|other| other.set == feedback.set);
                    feedback
                        .set
                        .has_quorum(&same.map(|other| other.id).collect())
                })
            }
            ReconfigurerPhase::Publishing { successor, .. } => fresh
                .map(|aged| aged.feedback.set.generation)
                .any(|generation| generation > successor.generation),
            _ => false,
        }
    }

    /// Whether the step that runs can end only with the answer of a member that is dead:
    /// its machine is dead ([`Network::is_dead`]), or it lost its store. The next
    /// owner that meets the stopped set brings a target without that member. A member
    /// that is only slow is waited for, whatever the time that it takes.
    ///
    /// - The stop and the decree need a quorum of the old set. A member that serves the
    ///   successor does not freeze any more.
    /// - The bootstrap needs a quorum of the target.
    /// - The publication needs each member of the successor. While a live member does
    ///   not serve the set, the run goes on: it alone holds the bootstrap of that one.
    ///   It then needs a quorum of the old set that learned the successor.
    ///
    /// In the decree and in the last step of the publication, a live member of the old
    /// set whose fresh feedback names an older generation never answers: it refuses
    /// each ballot and each `Chosen` of a set that it never served, and no step after
    /// the stop brings it the old set. The stop is different: it tells such a member
    /// the old set ([`Self::take_handover_reply`]). One that holds the bootstrap then
    /// serves the set and answers, also before its next feedback: a member that this
    /// run counted an answer of holds the set ([`Controller::counted`]). One with no
    /// bootstrap is waited for in the stop: then less than a quorum of the old set
    /// holds it, and no run can replace it.
    fn waits_for_the_dead(&self) -> bool {
        // `set` has a quorum of members that answered (`acks`), or that can answer.
        let has_quorum = |set: &MatchmakerSet, answers: &dyn Fn(&MatchmakerId) -> bool| {
            let members = set.members().iter().copied();
            set.has_quorum(&members.filter(|id| answers(id)).collect())
        };
        let lives = |id: &MatchmakerId| !self.is_gone(*id);
        let knows = |old: &MatchmakerSet, id: &MatchmakerId| lives(id) && !self.never_got(old, *id);
        match self.handover.phase() {
            ReconfigurerPhase::Idle => false,
            ReconfigurerPhase::Stopping {
                old,
                acks,
                activated,
                ..
            } => !has_quorum(old, &|id| {
                acks.contains_key(id) || lives(id) && !activated.contains(id)
            }),
            ReconfigurerPhase::Bootstrapping {
                bootstrap, acks, ..
            } => !has_quorum(&bootstrap.set, &|id| acks.contains(id) || lives(id)),
            ReconfigurerPhase::Deciding { old, .. } => !has_quorum(old, &|id| knows(old, id)),
            ReconfigurerPhase::Publishing {
                old,
                successor,
                old_acks,
                new_acks,
                ..
            } => {
                let mut missing = successor.members().iter();
                let mut missing = missing.by_ref().filter(|id| !new_acks.contains(id));
                match missing.next() {
                    Some(first) => !lives(first) && !missing.any(lives),
                    None => !has_quorum(old, &|id| old_acks.contains(id) || knows(old, id)),
                }
            }
        }
    }

    /// Whether matchmaker `id` never served `set`, the set that the handover replaces:
    /// its fresh feedback names an older generation, and the handover counted no
    /// answer of it.
    fn never_got(&self, set: &MatchmakerSet, id: MatchmakerId) -> bool {
        !self.counted.contains(&id)
            && self.view.matchmakers().get(&id).is_some_and(|aged| {
                aged.age <= self.policy.max_age && aged.feedback.set.generation < set.generation
            })
    }

    /// Whether matchmaker `id` answers no step of a handover any more: its machine is
    /// dead, or its last feedback says that it lost its store.
    ///
    /// A machine whose address another one has looks alive here. Its seats move after a
    /// while, and then a controller hands over again ([`Self::is_passed`]).
    fn is_gone(&self, id: MatchmakerId) -> bool {
        let address = self.addresses.matchmaker(id);
        address.is_none_or(|address| self.network.is_dead(address))
            || (self.view.matchmakers().get(&id)).is_some_and(|aged| aged.feedback.lost)
    }

    /// Forgets the lost rounds once the matchmakers report a newer set: they belong to
    /// the decree of one set.
    fn renew_rounds(&mut self) {
        let matchmakers = self.view.matchmakers().values();
        let latest = matchmakers.map(|aged| aged.feedback.set.generation).max();
        if latest > self.rounds_generation {
            self.rounds_generation = latest;
            self.lost_rounds = 0;
        }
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
            if let Some(address) = self.addresses.matchmaker(to) {
                let packet = Packet::ToMatchmaker {
                    request: ToMatchmaker::Reconfigure(request),
                    reply_to: self.me.clone(),
                };
                let _ = self.network.send(address, packet).await;
            }
        }
    }

    /// Declares to a simulation the booking of the handover that this run
    /// drives, before a request of it leaves ([`shard::OwnerBooking`],
    /// #1841 (a later owner cannot bootstrap a chosen set again)): each
    /// target keeps a quorum of its members, and a quorum of it among the
    /// members that took its bootstrap. A member of a target may lose its
    /// store before it takes the bootstrap, and a holder past a quorum of
    /// holders may lose it too: the decree needs a quorum of holders, and
    /// they keep the state of the chosen set until a later owner declares
    /// it, also when this run goes down before it learns the choice.
    ///
    /// The booking of one generation keeps every target that this run
    /// booked for it, and the chosen set when this run publishes it or
    /// meets it: it never shrinks while the run lives. A restart keeps each
    /// target that the old set can still choose. A chosen set met
    /// through `Superseded` (a set past the next generation, or a quorum
    /// that already serves the chosen set) is booked with no set before,
    /// so it keeps every member. The booking ends once every
    /// member of a later set serves ([`Self::end_passed_bookings`]).
    fn book_target(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let (old, members, holders) = match self.handover.phase() {
            ReconfigurerPhase::Stopping { old, target, .. } => {
                (Some(old), target.members().to_vec(), BTreeSet::new())
            }
            ReconfigurerPhase::Bootstrapping {
                old,
                bootstrap,
                acks,
                ..
            } => (Some(old), bootstrap.set.members().to_vec(), acks.clone()),
            ReconfigurerPhase::Deciding {
                old,
                bootstrap,
                boot_acks,
                ..
            } => (
                Some(old),
                bootstrap.set.members().to_vec(),
                boot_acks.clone(),
            ),
            ReconfigurerPhase::Publishing {
                old,
                successor,
                boot_acks,
                new_acks,
                ..
            } => (
                Some(old),
                successor.members().to_vec(),
                boot_acks.union(new_acks).copied().collect(),
            ),
            ReconfigurerPhase::Idle => match &self.superseded {
                Some(successor) => (None, successor.members().to_vec(), BTreeSet::new()),
                None => return,
            },
        };
        // A matchmaker quorum is a majority of the set (the only quorum
        // model of matchmakers).
        let quorum = members.len() / 2 + 1;
        let (generation, slack) = if let Some(old) = old {
            (old.generation, members.len() - quorum)
        } else {
            let successor = self
                .superseded
                .as_ref()
                .expect("a booking with no set before is of a superseded run");
            (
                MatchmakerGeneration(successor.generation.0.saturating_sub(1)),
                0,
            )
        };
        let last = self.target_booked.replace(generation);
        if let Some(booked) = last.filter(|booked| *booked != generation) {
            // A booking of an earlier generation: a later set was chosen,
            // so its handover ended or never chooses.
            shard::end_matchmaker_owner_booking(self.config, &self.me, booked);
        }
        let target = shard::BookedTarget {
            members: members.into_iter().collect(),
            slack,
            holders,
            quorum,
            chosen: matches!(
                self.handover.phase(),
                ReconfigurerPhase::Publishing { .. } | ReconfigurerPhase::Idle
            ),
        };
        let new_run = last.is_none();
        let host = |address: &Address| self.network.host(address);
        if shard::book_owner(self.config, &self.me, generation, target, new_run, &host) {
            self.own_ended = None;
            probe!(
                reachable,
                "paros-journal: handover: the owner books its target"
            );
        }
    }

    /// Ends the target bookings of every controller of a handover that
    /// replaced a set below the latest set that a quorum of its members
    /// serves, once every member of that set serves it: each such handover
    /// chose a set that serves, or never chooses (its old set was
    /// replaced). It first declares that whole set in its shard, and ends
    /// the set shards below it. The booking of this controller for the set
    /// that serves ends too when this run drives no handover and a quorum
    /// of the set reports it serves and never stopped in a feedback that
    /// came after the run went idle: a stop is for good, so no stop of it
    /// closed, and no decree of an earlier run of this controller ever
    /// voted on its target. The booking of another controller for the set
    /// that serves stands: its handover may run. While that set is whole,
    /// each beat ends every booking below it that stands: a controller with
    /// a view of only the old members can book a handover of a replaced set
    /// late, and go down. The bookings are those of the run
    /// ([`shard::end_owner_bookings_below`]), not those of the controllers in
    /// the configuration: a controller that was replaced is in no
    /// configuration any more, and never runs again to end its own. The set
    /// shard of each replaced generation that a matchmaker reported since it
    /// last ended ends again too.
    pub(super) fn end_passed_bookings(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        // Each generation that a matchmaker reports: a controller that
        // hears only its members may run a handover of it, and book it.
        let heard: Vec<MatchmakerGeneration> = self
            .view
            .matchmakers()
            .values()
            .map(|aged| aged.feedback.set.generation)
            .collect();
        for generation in heard {
            self.reported.insert(generation, false);
        }
        let idle = !self.handover.is_busy() && self.superseded.is_none();
        self.idle_beats = if idle {
            self.idle_beats.saturating_add(1)
        } else {
            0
        };
        let matchmakers = self.view.matchmakers();
        let Some(set_in_force) = matchmakers
            .values()
            .map(|aged| &aged.feedback.set)
            .filter(|set| set.has_quorum(&serving_members(matchmakers, set, None)))
            .max_by_key(|set| set.generation)
            .cloned()
        else {
            return;
        };
        let in_force = set_in_force.generation;
        if in_force < self.bookings_passed {
            // An old view: this controller saw a later set in force.
            return;
        }
        // The bookings below the set in force end only once every member
        // of it reports that it serves: then each one holds a whole copy,
        // and this controller first declares the whole set in its shard. A
        // controller cannot tell which of the members that do not report
        // hold a copy, and a shard that names fewer members than the last
        // declaration keeps less: until every member serves, the bookings
        // stand and keep more than needed. The owner that chose the set
        // declares its holders only once it knows them, and a decree that
        // adopted the vote of another owner knows none until it is done.
        // A declaration that `declare` declines (a later set in the view)
        // keeps the bookings: nothing else may keep the set in force.
        let members: Vec<MatchmakerId> = set_in_force.members().to_vec();
        let whole = serving_members(matchmakers, &set_in_force, None).len() == members.len()
            && self.declare(&set_in_force, &members, None);
        let matchmakers = self.view.matchmakers();
        let serving = |set: &MatchmakerSet, fresh: Option<u64>| {
            set.has_quorum(&serving_members(matchmakers, set, fresh))
        };
        if let Some(generation) = self.target_booked {
            let fresh_in_force = idle
                && generation == in_force
                && matchmakers
                    .values()
                    .map(|aged| &aged.feedback.set)
                    .any(|set| set.generation == in_force && serving(set, Some(self.idle_beats)));
            if (whole && generation < in_force) || fresh_in_force {
                self.target_booked = None;
                shard::end_matchmaker_owner_booking(self.config, &self.me, generation);
            }
        } else if idle && self.own_ended != Some(in_force) {
            // A booking of an earlier run of this controller for the set
            // in force, once a fresh majority shows that it never stopped.
            let fresh = matchmakers
                .values()
                .map(|aged| &aged.feedback.set)
                .any(|set| set.generation == in_force && serving(set, Some(self.idle_beats)));
            if fresh {
                shard::end_matchmaker_owner_booking(self.config, &self.me, in_force);
                self.own_ended = Some(in_force);
            }
        }
        if !whole {
            return;
        }
        let ended = shard::end_owner_bookings_below(self.config, in_force);
        let mut generation = self.bookings_passed;
        while generation < in_force {
            shard::end_matchmakers(self.config, generation);
            generation = MatchmakerGeneration(generation.0 + 1);
        }
        self.bookings_passed = self.bookings_passed.max(in_force);
        // A controller that restarted with a view of only the members of a
        // replaced set can run a handover of it again (rule M1 reads the
        // latest generation that it hears), and declare a replaced set. A
        // handover of a replaced set chooses no new set, so the set shard of
        // each replaced generation that a matchmaker reported since it last
        // ended ends again (`reported`, filled at each beat). Such a run can
        // also learn the set in force as its successor and declare it as a
        // move from the replaced set (#1841 (a later owner cannot bootstrap a
        // chosen set again)). Its booking, which it makes in the same step,
        // then keeps what that declaration leaves out. So the whole set in
        // force is declared again too, also when only a booking ended.
        let again: Vec<MatchmakerGeneration> = self
            .reported
            .iter_mut()
            .filter(|(generation, ended)| **generation < in_force && !**ended)
            .map(|(generation, ended)| {
                *ended = true;
                *generation
            })
            .collect();
        if again.is_empty() && !ended {
            return;
        }
        for generation in again {
            shard::end_matchmakers(self.config, generation);
        }
        self.declared = None;
        self.declare(&set_in_force, &members, None);
    }

    /// Declares to a simulation the matchmaker set that the running
    /// handover chose ([`crate::shard`]) while it publishes it: the members
    /// that hold its bootstrap or already serve it (only they hold a whole
    /// copy). Until a quorum of the new set serves it, the old set keeps a
    /// quorum too: the owner keeps nothing on disk, and before a member
    /// serves the new set only the votes of the decree in the old set tell
    /// which set was chosen, so an owner that stops then leaves the next
    /// owner the old set to learn it from (the durable knower of
    /// `301b57d:specs/tla/handover-heal/`). [`Self::take_handover_reply`] declares
    /// every member once the handover is done. A controller declares only a
    /// chosen set, in the shard of its generation: a set is chosen once, so
    /// two controllers declare the same one.
    fn declare_matchmakers(&mut self) {
        let (old, successor, holders, known) = match self.handover.phase() {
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
                successor.has_quorum(new_acks),
            ),
            _ => return,
        };
        if known {
            probe!(
                reachable,
                "paros-journal: handover: the owner releases the old set"
            );
        }
        let _ = self.declare(&successor, &holders, (!known).then_some(&old));
    }

    /// Declares `holders`, members of the chosen set `successor`, as the
    /// holders of the shard of `successor`, with the set `before` it while
    /// no quorum of `successor` serves it, when it changed since the last
    /// declaration of this controller. Without `before`, it ends the shard
    /// of the set below. It declares the matchmaker pool first, also with
    /// no holder: as many clean copies as `successor` has members, so a
    /// lost member of it has a spare. A controller whose view shows a later
    /// generation than `successor` declares nothing: its answer came late.
    /// Nor does a controller that saw a set above `successor` whole, or a
    /// move to a set that it saw whole. Returns whether the shard of
    /// `successor` holds this declaration.
    fn declare(
        &mut self,
        successor: &MatchmakerSet,
        holders: &[MatchmakerId],
        before: Option<&MatchmakerSet>,
    ) -> bool {
        if !moonpool_buggify::shard::is_active() {
            return false;
        }
        let later = self
            .view
            .matchmakers()
            .values()
            .any(|aged| aged.feedback.set.generation > successor.generation);
        // A set below one that this controller saw whole, or a move of a
        // set that it saw whole: a late packet took its view back.
        let passed = successor.generation < self.bookings_passed
            || (before.is_some() && successor.generation <= self.bookings_passed);
        if later || passed {
            return false;
        }
        let declared = (successor.generation, holders.to_vec(), before.is_some());
        if self.declared.as_ref() == Some(&declared) {
            return true;
        }
        let host = |address: &Address| self.network.host(address);
        // The pool needs no holder: a chosen set needs its spares from the
        // moment any party can learn it, also when its bootstrap holders
        // are not known to this controller yet (its decree adopted the
        // proposal of another owner).
        let pool = (successor.generation, successor.members().len());
        if self.pool_declared != Some(pool) {
            shard::declare_matchmaker_pool(self.config, pool.1, &host);
            self.pool_declared = Some(pool);
        }
        if holders.is_empty() {
            return false;
        }
        if let Some(before) = before {
            shard::declare_move(self.config, before, successor, holders, &host);
        } else {
            shard::declare_matchmakers(self.config, successor, holders, &host);
            if let Some(below) = successor.generation.0.checked_sub(1) {
                shard::end_matchmakers(self.config, MatchmakerGeneration(below));
            }
        }
        probe!(
            reachable,
            "paros-journal: handover: the owner declares a chosen set"
        );
        self.declared = Some(declared);
        true
    }
}

/// The members of `set` that report they serve it and never stopped, in a
/// feedback younger than `fresh` beats when it is given.
fn serving_members(
    matchmakers: &BTreeMap<MatchmakerId, Aged<MatchmakerFeedback>>,
    set: &MatchmakerSet,
    fresh: Option<u64>,
) -> BTreeSet<MatchmakerId> {
    set.members()
        .iter()
        .copied()
        .filter(|member| {
            matchmakers.get(member).is_some_and(|aged| {
                aged.feedback.active
                    && !aged.feedback.stopped
                    && aged.feedback.set.generation == set.generation
                    && fresh.is_none_or(|beats| aged.age < beats)
            })
        })
        .collect()
}

/// A page of a handover that a reply carries or asks for (departure M17).
#[derive(Clone, Copy)]
enum Page {
    /// A stop answer past the first page of its registry.
    LaterStop,
    /// A target asks a page past the first of the bootstrap.
    LaterBootstrap,
    /// A target asks the bootstrap from its first page again: it restarted
    /// or dropped a transfer.
    RestartBootstrap,
}

/// The page that `outcome` carries or asks for, if it is one past the
/// first or a bootstrap asked again from the start.
fn page_of(outcome: &ReconfigureOutcome) -> Option<Page> {
    match outcome {
        ReconfigureOutcome::Stopped { page, .. } if page.from_ballot.is_some() => {
            Some(Page::LaterStop)
        }
        ReconfigureOutcome::BootstrapPaged {
            next_from_ballot, ..
        } => Some(if next_from_ballot.is_some() {
            Page::LaterBootstrap
        } else {
            Page::RestartBootstrap
        }),
        _ => None,
    }
}

/// Marks a page of a handover in a reply that the reconfigurer did not
/// ignore (a stop page of a run that changed its target counts too): the
/// simulation
/// must page both halves of a handover, and see a target start a
/// bootstrap again.
fn mark_page(page: Option<Page>) {
    match page {
        Some(Page::LaterStop) => {
            probe!(
                reachable,
                "paros-journal: handover: a stop answer comes in pages"
            );
        }
        Some(Page::LaterBootstrap) => {
            probe!(
                reachable,
                "paros-journal: handover: a bootstrap goes in pages"
            );
        }
        Some(Page::RestartBootstrap) => {
            probe!(
                reachable,
                "paros-journal: handover: a target restarts the bootstrap"
            );
        }
        None => {}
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
        // A target asked the next page of the bootstrap, or the first again
        // after a restart: the reconfigurer sent it already.
        ReconfigurerStep::BootstrapPaged => {}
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
    use super::{LOST_ROUND_DOUBLINGS, RESEND_TICKS, wait_after_lost_rounds};

    #[test]
    fn each_lost_round_doubles_the_wait_up_to_its_cap() {
        let (low, high) = RESEND_TICKS;
        assert_eq!(wait_after_lost_rounds(0), (low, high));
        assert_eq!(wait_after_lost_rounds(1), (low, 2 * high));
        let cap = (low, high << LOST_ROUND_DOUBLINGS);
        assert_eq!(wait_after_lost_rounds(LOST_ROUND_DOUBLINGS), cap);
        assert_eq!(wait_after_lost_rounds(u32::MAX), cap);
    }
}
