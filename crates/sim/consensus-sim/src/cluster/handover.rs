//! The matchmaker set handover ([`Action::Handover`](super::Action::Handover))
//! and its owners (#1766 (matchmaker failure: one owner)): a handover runs
//! only at an owner of the matchmaker set, never at a node. The walk runs
//! [`OWNERS`] owners, each a `MatchmakerReconfigurer` with no disk, so two
//! owners can run at once and an owner can crash at any phase; a restarted
//! owner draws a new run id, which keeps its decree ballots apart from
//! those of every earlier run (`301b57d:specs/tla/decree-restart/`, `Bind = "run"`).
//!
//! An owner follows the rules of `301b57d:specs/tla/handover-heal/` at each beat:
//!
//! - it finishes a set that a stop froze with no successor toward its own
//!   target: the stopped set, with a spare for each member that no longer
//!   holds it, or the member itself when no spare runs (MMP §5; the stop
//!   names no target);
//! - it hands the set in force over to itself (or to a spare) when a member
//!   of it stays out of the set for [`HEAL_TICKS`] beats: a member that
//!   holds no bootstrap is brought back by a new handover;
//! - it publishes the chosen set to the old and the new members until a
//!   majority of each knows it (the reconfigurer's own `Publishing`).
//!
//! A node only tells a matchmaker left behind the set it knows (the
//! discovery rules of `paros_consensus::models::handover`), and carries no
//! handover. A wiped matchmaker never serves under its id again: its store
//! has no identity mark, and the owners offer it as no spare.

use moonpool_walk::{Cx, Phase, sometimes};
use paros_consensus::matchmaker::{
    JournalRegistry, MatchOutcome, MatchRefusal, MatchReply, MatchmakerPhase, ReconfigurePurpose,
    ReconfigureReply, ReconfigureRequest, ReconfigurerPhase, ReconfigurerStep,
};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_consensus::{MatchmakerReconfigurer, NodeId};

use super::{Action, Cluster, Envelope, Flavor, Mutant, Party, Wire, reach, trace};

/// The owners of the matchmaker set that a walk runs: two, so that two
/// owners can bring two targets to one stopped set.
pub(super) const OWNERS: u64 = 2;

/// The id of the first owner: far above every node of a pool, so a reply
/// to an owner never reaches a node.
const OWNER_BASE: u64 = 1 << 32;

/// The driver ticks a handover may stall before its owner gives it up.
const ABANDON_TICKS: u64 = 12;

/// The beats a member of the set in force may stay out of it before an
/// owner hands the set over again: as long as an owner waits on a stalled
/// handover before it gives it up.
const HEAL_TICKS: u64 = ABANDON_TICKS;

/// One owner of the matchmaker set: what it holds in memory while it runs.
#[derive(Debug)]
pub(super) struct Owner {
    /// The handover it runs, with the run id of this incarnation.
    reconfigurer: MatchmakerReconfigurer,
    /// The beats for which a member of the set in force has not served it.
    stuck_for: u64,
    /// A steer: the member whose bootstraps the network loses until the
    /// decree chooses the set, when the owner crashes.
    starved: Option<MatchmakerId>,
}

/// An owner's site: down after a crash, until the walk restarts it.
#[derive(Debug)]
pub(super) struct OwnerSite {
    /// The owner while it runs.
    pub(super) live: Option<Owner>,
}

impl Cluster {
    /// The node id under which owner `index` sends its requests.
    fn owner_id(index: u64) -> NodeId {
        assert!(index < OWNERS, "an owner of the walk");
        NodeId(OWNER_BASE + index)
    }

    /// The owner that `from` names, if it names one.
    fn owner_of(from: NodeId) -> Option<u64> {
        (from.0 >= OWNER_BASE).then(|| from.0 - OWNER_BASE)
    }

    /// A new incarnation of owner `index`: nothing on disk, a fresh run id,
    /// and the bootstrap page of the flavor's limits.
    pub(super) fn boot_owner(index: u64, flavor: &Flavor, cx: &mut Cx<'_, Self>) -> Owner {
        let run = 1 + cx.rng().below(u64::MAX - 1);
        Owner {
            reconfigurer: MatchmakerReconfigurer::new(Self::owner_id(index), run)
                .with_registry_page(flavor.limits.registry_page),
            stuck_for: 0,
            starved: None,
        }
    }

    /// The owner sites of a new walk, every owner running.
    /// A flavor with no handover and no controller has no owner that
    /// runs: it draws no run id, so its walk draws what it drew before the
    /// owners came (the differential of the plain flavors).
    pub(super) fn boot_owners(flavor: &Flavor, cx: &mut Cx<'_, Self>) -> Vec<OwnerSite> {
        let runs = flavor.allows(Action::Handover) || flavor.controllers;
        (0..OWNERS)
            .map(|index| OwnerSite {
                live: runs.then(|| Self::boot_owner(index, flavor, cx)),
            })
            .collect()
    }

    /// Owner `index` crashes: it loses its handover, whatever its phase.
    pub(super) fn crash_owner(&mut self, index: u64) {
        let site = &mut self.owners[Self::index(index)];
        if let Some(owner) = site.live.take() {
            let phase = owner.reconfigurer.phase();
            sometimes!(
                matches!(phase, ReconfigurerPhase::Stopping { .. }),
                reach::OWNER_CRASH_STOPPING
            );
            sometimes!(
                matches!(phase, ReconfigurerPhase::Bootstrapping { .. }),
                reach::OWNER_CRASH_BOOTSTRAPPING
            );
            sometimes!(
                matches!(phase, ReconfigurerPhase::Deciding { .. }),
                reach::OWNER_CRASH_DECIDING
            );
            sometimes!(
                matches!(phase, ReconfigurerPhase::Publishing { .. }),
                reach::OWNER_CRASH_PUBLISHING
            );
        }
    }

    /// Owner `index` restarts with a new run id.
    pub(super) fn restart_owner(&mut self, index: u64, cx: &mut Cx<'_, Self>) {
        if self.owners[Self::index(index)].live.is_none() {
            let owner = Self::boot_owner(index, &self.flavor, cx);
            self.owners[Self::index(index)].live = Some(owner);
        }
    }

    /// The set in force as the matchmakers report it: the highest
    /// generation that a matchmaker that runs serves or froze. Only a
    /// chosen set is ever active, so a proposed set is never taken.
    pub(super) fn set_in_force(&self) -> Option<MatchmakerSet> {
        self.matchmakers
            .iter()
            .filter_map(|site| site.live.as_ref())
            .map(paros_consensus::Matchmaker::feedback)
            .filter(|feedback| feedback.active || feedback.stopped)
            .map(|feedback| feedback.set)
            .max_by_key(|set| set.generation)
    }

    /// Whether matchmaker `id` runs and holds `set`: it serves it, or a stop
    /// froze it in `set`.
    fn holds(&self, id: MatchmakerId, set: &MatchmakerSet) -> bool {
        self.matchmaker(id).live.as_ref().is_some_and(|matchmaker| {
            let feedback = matchmaker.feedback();
            feedback.set == *set && (feedback.active || feedback.stopped)
        })
    }

    /// Whether matchmaker `id` runs and holds no bootstrap of the successor
    /// of `set` with the members `target`. A matchmaker that is down may
    /// hold one on its disk.
    fn lacks_bootstrap(
        &self,
        id: MatchmakerId,
        set: &MatchmakerSet,
        target: &[MatchmakerId],
    ) -> bool {
        self.matchmaker(id).live.as_ref().is_some_and(|matchmaker| {
            !matchmaker.hard_state().pending.iter().any(|pending| {
                pending.set.generation.0 == set.generation.0 + 1 && pending.set.members() == target
            })
        })
    }

    /// The matchmakers that an owner may name in a target: every matchmaker
    /// of the pool but the wiped ones, which come back under no id of the
    /// pool, and the one a retirement check holds down
    /// (`Steer::HeldCheck`).
    fn offered(&self) -> Vec<MatchmakerId> {
        self.matchmaker_ids()
            .into_iter()
            .filter(|id| !self.wiped.contains(id))
            .filter(|id| self.held_for_check.is_none_or(|(held, _)| held != *id))
            .collect()
    }

    /// The owner's own target for `set`: each member that holds it stays,
    /// each other member gives its place to the next spare that runs
    /// outside the set, or stays when no spare runs (`stopped_set` of
    /// `paros-controller`, `301b57d:specs/tla/handover-heal/`).
    fn own_target(&self, set: &MatchmakerSet) -> Vec<MatchmakerId> {
        self.target_keeping(set, |id| self.holds(id, set))
    }

    /// The owner's target to heal `set`: a member that runs and was never
    /// wiped stays, since a handover of the set to itself hands it the
    /// bootstrap it lacks; a member that is down or wiped gives its place to
    /// the next spare that runs, or stays when no spare runs
    /// (`301b57d:specs/tla/handover-heal/`, the control `noself`).
    fn heal_target(&self, set: &MatchmakerSet) -> Vec<MatchmakerId> {
        self.target_keeping(set, |id| {
            self.matchmaker(id).live.is_some() && !self.wiped.contains(&id)
        })
    }

    /// The target for `set` that keeps each member that `keep` keeps and
    /// gives the place of each other member to the next spare that runs
    /// outside the set, or keeps it when no spare runs.
    fn target_keeping(
        &self,
        set: &MatchmakerSet,
        keep: impl Fn(MatchmakerId) -> bool,
    ) -> Vec<MatchmakerId> {
        let mut spares: Vec<MatchmakerId> = self
            .offered()
            .into_iter()
            .filter(|id| !set.contains(*id) && self.matchmaker(*id).live.is_some())
            .collect();
        spares.reverse();
        let mut target: Vec<MatchmakerId> = set
            .members()
            .iter()
            .map(|&id| {
                if keep(id) {
                    id
                } else {
                    spares.pop().unwrap_or(id)
                }
            })
            .collect();
        target.sort_unstable();
        target.dedup();
        assert_eq!(
            target.len(),
            set.members().len(),
            "an owner's own target keeps the size of the set"
        );
        target
    }

    /// The operator asks an idle owner to hand the set in force over to a
    /// target drawn from the matchmakers it may name. Returns whether a
    /// handover started.
    pub(super) fn handover(&mut self, cx: &mut Cx<'_, Self>) -> bool {
        let Some(set) = self.set_in_force() else {
            return false;
        };
        let mut pool = self.offered();
        let size = if cx.rng().chance(1, 4) { 1 } else { 3 };
        while pool.len() > size {
            let out = Self::index(cx.rng().below(pool.len() as u64));
            pool.remove(out);
        }
        if pool == set.members() {
            return false;
        }
        let index = cx.rng().below(OWNERS);
        self.start_owner(index, &set, pool, cx)
    }

    /// Owner `index` starts a handover of `set` to `target`, when it runs
    /// and runs no other. Returns whether it started.
    fn start_owner(
        &mut self,
        index: u64,
        set: &MatchmakerSet,
        target: Vec<MatchmakerId>,
        cx: &mut Cx<'_, Self>,
    ) -> bool {
        let busy_elsewhere = self.owners.iter().enumerate().any(|(i, site)| {
            i != Self::index(index) && site.live.as_ref().is_some_and(|o| o.reconfigurer.is_busy())
        });
        let Some(owner) = self.owners[Self::index(index)].live.as_mut() else {
            return false;
        };
        let mut target_members = target.clone();
        target_members.sort_unstable();
        if owner.reconfigurer.start(set, target).is_err() {
            return false;
        }
        owner.stuck_for = 0;
        sometimes!(busy_elsewhere, reach::OWNERS_AT_ONCE);
        // A steer (`Steer::StarvedMember`): in the chaos, the network loses
        // every bootstrap to one member of the target that runs and holds
        // none, and the owner crashes once the other members serve the
        // chosen set (`Cluster::owner_reply`). Only a new handover of the
        // set to itself brings it in. Every
        // handover of a `StarvedMember` walk does so from its start; the
        // other walks starve a member later, at the first write
        // (`Cluster::owner_reply`).
        let lacking: Vec<MatchmakerId> = target_members
            .iter()
            .copied()
            .filter(|&id| self.lacks_bootstrap(id, set, &target_members))
            .collect();
        let starve = cx.phase() == Phase::Chaos && self.flavor.steer == super::Steer::StarvedMember;
        if starve {
            let starved = cx.rng().pick(&lacking).copied();
            self.owners[Self::index(index)]
                .live
                .as_mut()
                .expect("a running owner")
                .starved = starved;
        }
        self.flush_owner(index, cx);
        true
    }

    /// A controller's `RunHandover` (items M1 and M2 of
    /// `paros_controller::rules`): the first owner that runs and runs no
    /// handover takes it, from the set that the controller sees in force.
    /// An owner that a stale controller sends to a set that is not in force
    /// meets refusals, and gives the handover up.
    pub(super) fn carry_handover(
        &mut self,
        set: &MatchmakerSet,
        target: Vec<MatchmakerId>,
        cx: &mut Cx<'_, Self>,
    ) {
        if let Some(index) = self.idle_owner() {
            let _ = self.start_owner(index, set, target, cx);
        }
    }

    /// The first owner that runs and runs no handover.
    pub(super) fn idle_owner(&self) -> Option<u64> {
        (0..OWNERS).find(|&index| {
            self.owners[Self::index(index)]
                .live
                .as_ref()
                .is_some_and(|owner| !owner.reconfigurer.is_busy())
        })
    }

    /// Send the reconfigurer's batch of owner `index`. Nothing goes to disk:
    /// the run id keeps the decree ballots of each incarnation apart.
    fn flush_owner(&mut self, index: u64, cx: &mut Cx<'_, Self>) {
        let Some(owner) = self.owners[Self::index(index)].live.as_mut() else {
            return;
        };
        let ready = owner.reconfigurer.ready();
        let requests = ready.requests().to_vec();
        ready.advance();
        // The faults stop with the chaos: so does the starve steer.
        let starved = owner.starved.filter(|_| cx.phase() == Phase::Chaos);
        // A `StarvedMember` walk keeps the member that a crashed owner
        // starved without the bootstrap of that set from every owner: a
        // later owner whose decree adopts the set, or whose stop meets the
        // set, sends its own reconstruction as the bootstrap of the set
        // (#1841 (a later owner cannot bootstrap a chosen set again)), and
        // would bring the member in before the owners hand the set to
        // itself.
        let starved_member = self.starved_member.filter(|_| cx.phase() == Phase::Chaos);
        for (to, request) in requests {
            let starved_set = matches!(
                &request.purpose,
                ReconfigurePurpose::Bootstrap { set, .. }
                    if starved_member == Some((to, set.generation))
            );
            if starved_set
                || (starved == Some(to)
                    && matches!(request.purpose, ReconfigurePurpose::Bootstrap { .. }))
            {
                continue;
            }
            cx.send(Envelope {
                to: Party::Matchmaker(to),
                msg: Wire::Reconfigure(request),
            });
        }
    }

    /// The beat of every owner that runs: give up a stalled handover,
    /// re-send what is unanswered, and follow the owner rules when idle.
    pub(super) fn tick_owners(&mut self, cx: &mut Cx<'_, Self>) {
        self.wipe_a_later_member(cx);
        for index in 0..OWNERS {
            self.tick_owner(index, cx);
        }
    }

    /// A steer of a [`Steer::LaterWipe`] walk: in the chaos, on every
    /// beat, a member of the set in force of a later generation that may
    /// lose its disk crashes with a wipe (`Cluster::may_wipe` keeps a spare
    /// for each wipe and a majority of state in each held set). The crashes
    /// of the chaos come mostly before the first handover finishes, so a
    /// crash alone seldom wipes a matchmaker of a later generation.
    fn wipe_a_later_member(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != super::Steer::LaterWipe || cx.phase() != Phase::Chaos {
            return;
        }
        let Some(set) = self.set_in_force() else {
            return;
        };
        if set.generation.0 == 0 {
            return;
        }
        let wipeable: Vec<MatchmakerId> = set
            .members()
            .iter()
            .copied()
            .filter(|&id| self.matchmaker(id).live.is_some() && self.may_wipe(id))
            .collect();
        if let Some(&id) = cx.rng().pick(&wipeable) {
            self.wipe_matchmaker(id);
            cx.crashed(&Party::Matchmaker(id));
        }
    }

    fn tick_owner(&mut self, index: u64, cx: &mut Cx<'_, Self>) {
        let Some(owner) = self.owners[Self::index(index)].live.as_mut() else {
            return;
        };
        if !owner.reconfigurer.is_busy() {
            owner.starved = None;
        }
        let reconfigurer = &mut owner.reconfigurer;
        if reconfigurer.is_busy() {
            reconfigurer.tick();
            if reconfigurer.stalled_for() >= ABANDON_TICKS {
                let _ = reconfigurer.abandon();
                return;
            }
            reconfigurer.resend();
            self.flush_owner(index, cx);
            return;
        }
        if self.flavor.allows(super::Action::Handover) {
            self.owner_rules(index, cx);
        }
    }

    /// The rules of an idle owner over the set in force: finish it when a
    /// stop froze it, hand it over again when a member stays out of it.
    fn owner_rules(&mut self, index: u64, cx: &mut Cx<'_, Self>) {
        let Some(set) = self.set_in_force() else {
            return;
        };
        self.publish_left_behind(index, &set, cx);
        let stopped = set.members().iter().any(|&id| {
            self.matchmaker(id)
                .live
                .as_ref()
                .is_some_and(|m| m.feedback().stopped && m.feedback().set == set)
        });
        if stopped {
            let target = self.own_target(&set);
            sometimes!(
                target.as_slice() != set.members(),
                reach::OWNER_FINISH_WITH_SPARE
            );
            let _ = self.start_owner(index, &set, target, cx);
            return;
        }
        // A member that is down comes back with its store: the walk
        // restarts it. A wiped member never does, and a member that runs
        // outside the set waits for a handover.
        let out = set.members().iter().any(|&id| {
            self.wiped.contains(&id)
                || self
                    .matchmaker(id)
                    .live
                    .as_ref()
                    .is_some_and(|m| m.phase() != MatchmakerPhase::Active || m.set() != &set)
        });
        // The starved member steer ends once the set it lacks is no longer
        // in force, or the member serves it.
        if self
            .starved_member
            .is_some_and(|(_, generation)| !out || set.generation != generation)
        {
            self.starved_member = None;
        }
        let owner = self.owners[Self::index(index)]
            .live
            .as_mut()
            .expect("a running owner");
        owner.stuck_for = if out { owner.stuck_for + 1 } else { 0 };
        if owner.stuck_for >= HEAL_TICKS {
            let target = self.heal_target(&set);
            sometimes!(
                target.as_slice() == set.members(),
                reach::OWNER_SELF_HANDOVER
            );
            let _ = self.start_owner(index, &set, target, cx);
        }
    }

    /// Owner `index` tells each matchmaker that runs behind `set`, the set
    /// in force, that `set` was chosen: a member that holds its bootstrap
    /// activates, and an old member learns its successor (rule 7 of #1766:
    /// publish until every party reports the set). A handover whose owner
    /// crashed after the decree leaves such members, and only a member
    /// that serves `set` can freeze it for the next handover.
    fn publish_left_behind(&self, index: u64, set: &MatchmakerSet, cx: &mut Cx<'_, Self>) {
        if set.generation.0 == 0 {
            return;
        }
        let behind: Vec<MatchmakerId> = self
            .matchmakers
            .iter()
            .filter_map(|site| site.live.as_ref())
            .map(paros_consensus::Matchmaker::feedback)
            .filter(|feedback| feedback.set.generation < set.generation)
            .map(|feedback| feedback.id)
            .collect();
        sometimes!(!behind.is_empty(), reach::OWNER_PUBLISHED_BEHIND);
        for to in behind {
            Self::republish(Self::owner_id(index), to, set, cx);
        }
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
        if self.flavor.mutant == Some(Mutant::ShrinkBootstrap) && shrink_bootstrap(&mut request) {
            cx.record(super::ClusterEvent::Planted);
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
        self.judge_wiped(id);
        self.bind_registrations(id);
        // A node sends only a `Chosen` it knows; only an owner reads the
        // answers.
        let Some(owner) = Self::owner_of(from) else {
            return;
        };
        for reply in replies {
            cx.send(Envelope {
                to: Party::Owner(owner),
                msg: Wire::ReconfigureReply(reply),
            });
        }
    }

    /// A wiped matchmaker never serves under its id again: its store has no
    /// identity mark, so it takes no bootstrap and no `Chosen` activates it
    /// (`MatchmakerHardState::formatted`).
    fn judge_wiped(&self, id: MatchmakerId) {
        if !self.wiped.contains(&id) {
            return;
        }
        if let Some(matchmaker) = self.matchmaker(id).live.as_ref() {
            assert!(
                matchmaker.phase() != MatchmakerPhase::Active,
                "wiped matchmaker {} serves under its id again",
                id.0
            );
        }
    }

    /// Owner `index`'s reconfigurer folds a matchmaker's answer.
    pub(super) fn owner_reply(
        &mut self,
        index: u64,
        reply: ReconfigureReply,
        cx: &mut Cx<'_, Self>,
    ) {
        let Some(owner) = self.owners[Self::index(index)].live.as_mut() else {
            return;
        };
        let step = owner.reconfigurer.on_reply(reply);
        let owner_phase_successor = match owner.reconfigurer.phase() {
            ReconfigurerPhase::Publishing { successor, .. } => Some(successor.generation),
            _ => None,
        };
        sometimes!(
            matches!(step, ReconfigurerStep::Chosen { .. }),
            reach::HANDED_OVER
        );
        sometimes!(
            matches!(step, ReconfigurerStep::Superseded { .. }),
            reach::OWNER_SUPERSEDED
        );
        // A steer: once the first write closed at a majority, one time in
        // two in the chaos (every time in a `StarvedAtDecree` walk), the network loses every bootstrap to one member
        // that lacks it until the decree chooses the set, and then the owner
        // crashes, before its `Publishing` hands that member the bootstrap.
        // Only a new handover of the set to itself brings it in. A
        // `StarvedMember` walk starved a member from the handover's start.
        if self.flavor.steer != super::Steer::StarvedMember
            && matches!(step, ReconfigurerStep::Deciding { .. })
            && cx.phase() == Phase::Chaos
            && (self.flavor.steer == super::Steer::StarvedAtDecree || cx.rng().chance(1, 2))
        {
            let owner = self.owners[Self::index(index)]
                .live
                .as_mut()
                .expect("a running owner");
            owner.starved = match owner.reconfigurer.phase() {
                ReconfigurerPhase::Deciding {
                    bootstrap,
                    boot_acks,
                    ..
                } => bootstrap
                    .set
                    .members()
                    .iter()
                    .copied()
                    .find(|id| !boot_acks.contains(id)),
                _ => None,
            };
        }
        let starved_id = self.owners[Self::index(index)]
            .live
            .as_ref()
            .and_then(|owner| owner.starved);
        let starved = starved_id.is_some();
        // A steer: an owner that has just learned the chosen set crashes one
        // time in three in the chaos, and every time after it starved a
        // member, and the network loses the bootstraps it still had in
        // flight.
        // A `StarvedMember` walk crashes the owner later: once every member
        // of the chosen set but the starved one serves it. Crashed at the
        // choice, the owner leaves the set to a later owner whose decree
        // adopts it, and that owner gives the starved member its own
        // reconstruction as the bootstrap (#1841 (a later owner cannot
        // bootstrap a chosen set again)).
        let starved_member_walk = self.flavor.steer == super::Steer::StarvedMember;
        let crash_point = if starved_member_walk && starved {
            matches!(
                step,
                ReconfigurerStep::Published {
                    new_remaining: 1,
                    ..
                }
            )
        } else {
            matches!(step, ReconfigurerStep::Chosen { .. })
        };
        if crash_point && cx.phase() == Phase::Chaos && (starved || cx.rng().chance(1, 3)) {
            sometimes!(starved, reach::OWNER_CRASH_STARVED);
            if let (Some(id), true) = (starved_id, starved_member_walk) {
                let generation =
                    owner_phase_successor.expect("a starved owner crashes while it publishes");
                self.starved_member = Some((id, generation));
            }
            let from = Self::owner_id(index);
            cx.drop_where(|envelope| {
                matches!(
                    &envelope.msg,
                    Wire::Reconfigure(ReconfigureRequest {
                        from: sender,
                        purpose: ReconfigurePurpose::Bootstrap { .. },
                    }) if *sender == from
                )
            });
            self.crash_owner(index);
            return;
        }
        self.flush_owner(index, cx);
    }

    /// The driver's discovery rules on a matchmaking answer to node `id`,
    /// before the node folds it: tell a matchmaker left behind the set the
    /// node knows. A node finishes no handover: the owners do.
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

    /// Matchmaker `id` crashes and loses its disk: it never serves under its
    /// id again, and the owners offer it as no spare.
    pub(super) fn wipe_matchmaker(&mut self, id: MatchmakerId) {
        sometimes!(
            self.matchmaker(id).generation().0 > 0,
            reach::MATCHMAKER_WIPED_LATER
        );
        self.wiped.insert(id);
        self.matchmaker_mut(id).wipe();
    }

    /// Whether a crash of matchmaker `id` may wipe its disk: the flavor
    /// wipes, the faults are on, a spare is left for each wiped matchmaker,
    /// and every set that a store or an owner holds keeps a majority of
    /// [`Self::holders`] without `id` (each set a store serves or froze,
    /// each proposed set it holds a bootstrap of, each successor it learned,
    /// each set an owner runs from or toward). A set whose state only a
    /// minority holds can never be stopped again nor activate the rest of
    /// its members: a wipe there is a fault beyond the contract of the set
    /// (the first write closes at a majority, so a chosen set may have only
    /// a majority of holders until a handover brings the rest).
    pub(super) fn may_wipe(&self, id: MatchmakerId) -> bool {
        self.flavor.matchmaker_wipes
            && !self.calmed
            && (self.wiped.len() as u64) < self.flavor.matchmaker_spares
            && self
                .held_sets()
                .iter()
                .filter(|set| set.contains(id))
                .all(|set| 2 * self.holders(set, Some(id)) > set.members().len())
    }

    /// Whether the walk may hold matchmaker `id` down after the faults stop,
    /// until a member is replaced. The replacement needs a majority that
    /// serves, so without `id`:
    ///
    /// - a set whose state a majority holds, so that it may be chosen, keeps
    ///   a majority of [`Self::holders`];
    /// - a set that no majority holds yet, which its owner may still get
    ///   chosen, keeps a majority of members that a wipe did not take: the
    ///   owner runs to the end and brings them the state.
    pub(super) fn may_hold(&self, id: MatchmakerId) -> bool {
        self.held_sets()
            .iter()
            .filter(|set| set.contains(id))
            .all(|set| {
                let majority = |count: usize| 2 * count > set.members().len();
                if majority(self.holders(set, None)) {
                    return majority(self.holders(set, Some(id)));
                }
                let left = |m: &&MatchmakerId| **m != id && !self.wiped.contains(m);
                majority(set.members().iter().filter(left).count())
            })
    }

    /// How many members of `set` other than `without` hold its state on a
    /// disk that was never wiped.
    fn holders(&self, set: &MatchmakerSet, without: Option<MatchmakerId>) -> usize {
        set.members()
            .iter()
            .filter(|&&m| Some(m) != without && !self.wiped.contains(&m))
            .filter(|&&m| self.matchmaker(m).holds_state_of(set))
            .count()
    }

    /// Every set that a store or an owner holds: see [`Self::may_wipe`].
    fn held_sets(&self) -> Vec<MatchmakerSet> {
        let mut sets: Vec<MatchmakerSet> = Vec::new();
        for site in &self.matchmakers {
            sets.push(site.set_on_disk());
            let state = site.hard_state();
            sets.extend(state.successor.iter().cloned());
            sets.extend(state.pending.iter().map(|pending| pending.set.clone()));
        }
        for site in &self.owners {
            let Some(owner) = &site.live else { continue };
            match owner.reconfigurer.phase() {
                ReconfigurerPhase::Idle => {}
                ReconfigurerPhase::Stopping { old, target, .. } => {
                    sets.push(old.clone());
                    sets.push(target.clone());
                }
                ReconfigurerPhase::Bootstrapping { old, bootstrap, .. }
                | ReconfigurerPhase::Deciding { old, bootstrap, .. } => {
                    sets.push(old.clone());
                    sets.push(bootstrap.set.clone());
                }
                ReconfigurerPhase::Publishing { old, successor, .. } => {
                    sets.push(old.clone());
                    sets.push(successor.clone());
                }
            }
        }
        sets.sort_by_key(|set| (set.generation, set.members().to_vec()));
        sets.dedup();
        sets
    }

    /// A controller's `Publish` to a matchmaker (item M3 of
    /// `paros_controller::rules`): the first owner that runs tells
    /// matchmaker `to` that `set` was chosen.
    pub(super) fn publish_to_matchmaker(
        &mut self,
        set: &MatchmakerSet,
        to: MatchmakerId,
        cx: &mut Cx<'_, Self>,
    ) {
        let running = (0..OWNERS).find(|&index| self.owners[Self::index(index)].live.is_some());
        if let Some(index) = running
            && set.generation.0 > 0
        {
            Self::republish(Self::owner_id(index), to, set, cx);
        }
    }

    /// A controller's `Publish` to a node (item M3): the driver of node
    /// `id` hands `set` to the node, which learns it when it is later than
    /// the set it believes.
    pub(super) fn publish_to_node(
        &mut self,
        set: &MatchmakerSet,
        id: NodeId,
        cx: &mut Cx<'_, Self>,
    ) {
        let Some(node) = self.node_mut(id).live.as_mut() else {
            return;
        };
        if node.learn_matchmakers(set) {
            self.drain_node(id, cx);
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

/// The [`Mutant::ShrinkBootstrap`] bug: a bootstrap that comes in one page
/// loses its lowest record on the wire, and the page carries the digest of
/// what is left, so the member holds the shrunk registry.
fn shrink_bootstrap(request: &mut ReconfigureRequest) -> bool {
    let ReconfigurePurpose::Bootstrap { page, .. } = &mut request.purpose else {
        return false;
    };
    if page.from_ballot.is_some()
        || page.next_from_ballot.is_some()
        || page.history.pop_first().is_none()
    {
        return false;
    }
    page.digest = JournalRegistry {
        gc_watermark: page.gc_watermark,
        history: page.history.clone(),
        retired: page.retired.clone(),
    }
    .digest();
    true
}
