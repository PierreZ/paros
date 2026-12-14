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
//! then every member once each one serves it.
//!
//! [`Order::RunHandover`]: paros_controller::Order::RunHandover
//! [`ClientCall::HandOver`]: crate::wire::ClientCall::HandOver

use moonpool_buggify::hint;
use paros_consensus::matchmaker::{
    ReconfigurePurpose, ReconfigureReply, ReconfigureRequest, ReconfigurerPhase, ReconfigurerStep,
    ToMatchmaker,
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
        if target.is_empty()
            || !target
                .iter()
                .all(|id| self.config.matchmakers.contains_key(id))
            || self.handover.start(set, target).is_err()
        {
            return false;
        }
        self.resend_in = 0;
        hint!("paros-journal: a controller starts a handover").await;
        self.flush_handover().await;
        true
    }

    /// The operator asks for a handover of the set of `generation` to
    /// `matchmakers` ([`crate::wire::ClientCall::HandOver`]). The
    /// controller takes it when it sees that generation in force. A target
    /// equal to the set is a handover of the set to itself: it gives a
    /// member that lost its bootstrap the set again, under a new generation.
    pub(super) async fn hand_over(
        &mut self,
        generation: MatchmakerGeneration,
        mut matchmakers: Vec<MatchmakerId>,
    ) -> ClientAnswer {
        matchmakers.sort_unstable();
        matchmakers.dedup();
        if matchmakers.is_empty()
            || !matchmakers
                .iter()
                .all(|id| self.config.matchmakers.contains_key(id))
        {
            return ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember);
        }
        if self.handover.is_busy() {
            return ClientAnswer::ChangeRefused(ChangeRefusal::HandingOver);
        }
        let Some(set) = matchmakers_in_force(&self.view, &self.policy) else {
            // A controller that just started heard no feedback yet: it
            // cannot tell which set is in force.
            return ClientAnswer::ChangeRefused(ChangeRefusal::Unproven);
        };
        if set.generation != generation {
            return ClientAnswer::ChangeRefused(ChangeRefusal::Stale);
        }
        if !self.run_handover(&set, matchmakers).await {
            // Neither busy nor outside the pool: checked above.
            return ClientAnswer::ChangeRefused(ChangeRefusal::HandingOver);
        }
        probe!(
            reachable,
            "paros-journal: handover: the operator starts one"
        );
        ClientAnswer::HandingOver(generation)
    }

    /// Steps one answer of a matchmaker to a step of the handover.
    pub(super) async fn take_handover_reply(&mut self, reply: ReconfigureReply) {
        let step = self.handover.on_reply(reply);
        mark_step(&step);
        if let ReconfigurerStep::Done { .. } = &step {
            hint!("paros-journal: a handover is done").await;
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

    /// Sends the batch of the handover. The reconfigurer keeps nothing on
    /// disk, so nothing is written first. A set chosen in this batch is
    /// declared before the requests that publish it leave.
    async fn flush_handover(&mut self) {
        let ready = self.handover.ready();
        let requests = ready.requests().to_vec();
        ready.advance();
        self.declare_matchmakers();
        for (to, request) in requests {
            if let Some(address) = self.config.matchmakers.get(&to) {
                let packet = Packet::ToMatchmaker(ToMatchmaker::Reconfigure(request));
                let _ = self.network.send(address, packet).await;
            }
        }
    }

    /// Declares to a simulation the matchmaker set that the running
    /// handover chose ([`crate::shard`]), when it changed since the last
    /// declaration of this controller: the members that hold its bootstrap
    /// while the handover publishes it (only they hold a whole copy), and
    /// every member once the handover is done. Only the owner declares the
    /// matchmaker shard, and only a chosen set: a set is chosen once, so
    /// two owners declare the same one. A controller whose view shows a
    /// later generation than the set it chose declares nothing: its answer
    /// came late.
    fn declare_matchmakers(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let (successor, holders) = match self.handover.phase() {
            ReconfigurerPhase::Publishing {
                successor,
                boot_acks,
                ..
            } => (successor.clone(), boot_acks.iter().copied().collect()),
            _ => return,
        };
        let later = self
            .view
            .matchmakers()
            .values()
            .any(|aged| aged.feedback.set.generation > successor.generation);
        if later {
            return;
        }
        let holders: Vec<MatchmakerId> = holders;
        let declared = (successor.generation, holders.clone());
        if self.declared.as_ref() == Some(&declared) {
            return;
        }
        let host = |address: &Address| self.network.host(address);
        let hosts = shard::matchmaker_hosts(self.config, &holders, &host);
        if hosts.is_empty() {
            return;
        }
        moonpool_buggify::shard!(
            shard::matchmakers(self.config.journal),
            by = shard::OWNER,
            current = shard::replication(std::slice::from_ref(&hosts))
        );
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
