//! The journal controllers of a walk (#1564 (journal controller, version
//! 1), step 6): the driver gathers the feedback of every party that runs,
//! two controllers fold it into their views, decide with
//! `paros_controller::evaluate`, and the driver carries each
//! order with the calls of today (`ColocatedNode::reconfigure`,
//! `check_retirement`, `may_retire`).
//!
//! - The **fresh** controller sees each feedback that reaches it at once.
//!   In the chaos a feedback is lost on its way one time in four.
//! - The **stale** controller sees every feedback [`LAG`] control rounds
//!   late: a second controller with an older view, which two controllers at
//!   the same time make safe (§4.8.1 of `docs/architecture/`).
//!
//! When the faults stop, one member of the configuration in force stops for
//! good ([`Cluster::calm`](moonpool_walk::Model::calm)). In half the seeds a
//! matchmaker stops with it and comes back only once that member is
//! replaced, or once no node can replace it: until then no retirement check
//! ends, and the controller must replace the member all the same (#1589 (a
//! retirement check that never ends hides a silent member)). Goal 2 is the
//! oracle ([`Cluster::healed`]): once the faults stop, within the settle
//! rounds of the walk, each member of the configuration in force runs and
//! the fresh controller is `Steady`, or it holds for a reason that the
//! oracle confirms from the cluster with its own count.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use moonpool_walk::{Cx, Phase, sometimes};
use paros_consensus::contract::feedback::{MatchmakerFeedback, NodeFeedback, ProxyFeedback};
use paros_consensus::matchmaker::{ReconfigurePurpose, ReconfigurerPhase};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::node::ReconfigureResult;
use paros_consensus::{Ballot, NodeId};
use paros_controller::{Decision, Order, Policy, Spares, View, evaluate};

use super::{Cluster, ClusterEvent, Mutant, reach};
use crate::oracle::healed::{Facts, HEALED, judge, judge_hand_over, judge_order};

/// The control rounds by which the stale controller lags the fresh one.
pub(super) const LAG: usize = 8;

/// The thresholds of the walk's controllers. A control round runs at each
/// tick of the cluster and reads every party that runs, so a party that runs
/// is seen at age 0 or 1 once the faults stop, and a member that stopped for
/// good is missed at each window of the leader. Measured on the `healing`
/// flavor, 200 seeds each: every policy of `max_age` in {0, 1, 2, 4, 16} and
/// `silent_windows` in {1, 2, 3, 5} heals every seed, so this walk does not
/// tell the thresholds apart, and they are no default of the core. The heal
/// takes 9 to 82 control rounds after the calm (p50 24, p90 41, p99 59), in
/// the 200 settle rounds that bound goal 2 here.
///
/// A matchmaker of the set in force is stuck once the set served for 32
/// control rounds and it still does not serve it (rule 3b): longer than a
/// handover takes to publish its `Chosen` to every member here. A shrunk
/// set grows back to the size of the set that the walk's last handover
/// named, or of the set of generation 0 ([`Cluster::policy`], which always
/// sets `matchmakers`).
pub const POLICY: Policy = Policy {
    max_age: 4,
    silent_windows: 2,
    install_ticks: 32,
    matchmakers: 3,
};

/// One round of feedback: each party that runs, as the driver read it.
#[derive(Clone, Debug, Default)]
struct Round {
    nodes: Vec<NodeFeedback>,
    proxies: Vec<ProxyFeedback>,
    matchmakers: Vec<MatchmakerFeedback>,
}

/// The two controllers of a walk and what the driver knows about the pool.
#[derive(Debug, Default)]
pub(super) struct Controllers {
    /// The view of the fresh controller.
    fresh: View,
    /// The view of the stale controller.
    stale: View,
    /// The rounds that the stale controller has not seen yet, oldest first.
    behind: VecDeque<Round>,
    /// Each node that a configuration in force named: the driver offers
    /// only the other nodes of the pool as spares.
    members: BTreeSet<NodeId>,
    /// The member that stopped for good when the faults stopped.
    pub(super) dead: Option<NodeId>,
    /// The matchmaker that stopped with it. It stays down until that
    /// member left the configuration in force, or until no node runs that
    /// could replace it.
    pub(super) held: Option<MatchmakerId>,
    /// The size of the set that the walk's last handover named, as the
    /// operator that the walk plays tells it to the controllers; `None`
    /// before the first.
    pub(super) chosen: Option<usize>,
    /// Each node that the driver started to retire, with the watermarks of
    /// its `Retire` orders. Rule 6 orders no more once the matchmakers
    /// checked the node at the floor in force, so the node's own driver
    /// keeps the order and calls `may_retire` at each control round until
    /// the node retires.
    retiring: BTreeMap<NodeId, BTreeSet<Ballot>>,
}

impl Cluster {
    /// The policy of the controllers: [`POLICY`], with the size of the set
    /// that the walk's last handover named (of the set of generation 0
    /// before) as the size that a shrunk set grows back to.
    pub(super) fn policy(&self) -> Policy {
        let first = self.bootstrap_matchmakers().len().max(1);
        Policy {
            matchmakers: self.control.chosen.unwrap_or(first),
            ..POLICY
        }
    }

    /// One control round: the views age by a tick, the driver gathers the
    /// feedback, each controller decides, and the driver carries the order.
    pub(super) fn control(&mut self, cx: &mut Cx<'_, Self>) {
        if !self.flavor.controllers {
            return;
        }
        let chaos = cx.phase() == Phase::Chaos;
        self.release_held();
        self.finish_retirements(cx);
        let round = self.gather();
        let lost: Vec<bool> =
            (0..round.nodes.len() + round.proxies.len() + round.matchmakers.len())
                .map(|_| chaos && cx.rng().chance(1, 4))
                .collect();
        let spares = self.spares();
        let policy = self.policy();
        let control = &mut self.control;
        control.fresh.tick();
        control.stale.tick();
        let late = self.flavor.mutant == Some(Mutant::LateView);
        if !late {
            observe(&mut control.fresh, &round, &lost);
        }
        control.behind.push_back(round);
        if control.behind.len() > LAG {
            let old = control.behind.pop_front().expect("a round behind");
            observe(&mut control.stale, &old, &[]);
            if late {
                observe(&mut control.fresh, &old, &[]);
            }
        }
        assert!(control.behind.len() <= LAG, "the stale view lags by LAG");
        let fresh = evaluate(&self.control.fresh, &spares, &policy);
        let stale = evaluate(&self.control.stale, &spares, &policy);
        sometimes!(
            matches!(fresh, Decision::Order(Order::Reconfigure { .. })),
            reach::CONTROL_RECONFIGURE
        );
        sometimes!(
            matches!(fresh, Decision::Order(Order::Retire { .. })),
            reach::CONTROL_RETIRE
        );
        sometimes!(
            matches!(stale, Decision::Order(_)),
            reach::CONTROL_STALE_ORDER
        );
        sometimes!(
            matches!(fresh, Decision::Order(Order::Reconfigure { .. }))
                && round_waits(&self.control.behind, &spares.nodes),
            reach::CONTROL_HEAL_PAST_RETIRE
        );
        if !chaos && let Decision::Order(order @ Order::Reconfigure { leader, .. }) = &fresh {
            let members = self.members_of(*leader);
            judge_order(order, &members, |id| self.node(id).live.is_some());
        }
        if !chaos && let Decision::Order(order @ Order::HandOver { leader, .. }) = &fresh {
            let set = self.matchmaker_set_of(*leader);
            judge_hand_over(order, &set, |id| self.serves(id, &set));
        }
        for decision in [fresh, stale] {
            if let Decision::Order(order) = decision {
                self.carry(order, cx);
            }
        }
    }

    /// The feedback of every party that runs, and the members of every
    /// configuration in force that a leader reports.
    fn gather(&mut self) -> Round {
        let mut round = Round::default();
        for site in &self.nodes {
            let Some(node) = &site.live else { continue };
            round.nodes.push(node.feedback());
            if node.is_leader() {
                self.control
                    .members
                    .extend(node.acceptors().members().iter().copied());
            }
        }
        for site in &self.proxies {
            if let Some(proxy) = &site.live {
                round.proxies.push(proxy.feedback());
            }
        }
        for site in &self.matchmakers {
            if let Some(matchmaker) = &site.live {
                round.matchmakers.push(matchmaker.feedback());
            }
        }
        round
    }

    /// The spares that the driver offers: the nodes of
    /// [`Self::spare_nodes`], and every matchmaker of the matchmaker pool
    /// (the rules take one outside the set in force that answers).
    fn spares(&self) -> Spares {
        Spares {
            nodes: self.spare_nodes(),
            matchmakers: self.matchmaker_ids(),
        }
    }

    /// The spare nodes that the driver offers: each node of the pool that
    /// no configuration in force named, that is not retired, that did not
    /// stop for good and that does not leave the cell, in the order of the
    /// pool. A node that was a member is no spare: rule 6 retires it once a
    /// floor is effective, as it retires the node that leaves.
    fn spare_nodes(&self) -> Vec<NodeId> {
        let spares: Vec<NodeId> = self
            .pool
            .iter()
            .copied()
            .filter(|id| Some(*id) != self.leaving())
            .filter(|id| !self.control.members.contains(id))
            .filter(|id| !self.retired.contains(id) && self.control.dead != Some(*id))
            .collect();
        assert!(
            spares.iter().all(|s| self.pool.contains(s)),
            "a spare is a node of the pool"
        );
        spares
    }

    /// The node that leaves the cell: the last node of the pool, which the
    /// driver offers to no controller.
    fn leaving(&self) -> Option<NodeId> {
        let last = self.pool.last().copied();
        assert!(
            last.is_none_or(|id| id.0 >= self.flavor.acceptors),
            "the node that leaves is no member at boot"
        );
        last
    }

    /// Carry `order` as a driver does: to the node it names, with the calls
    /// of today. An order for another leadership is dropped.
    fn carry(&mut self, order: Order, cx: &mut Cx<'_, Self>) {
        if self.flavor.mutant == Some(Mutant::DropOrders) {
            return;
        }
        match order {
            Order::Reconfigure {
                leader,
                ballot,
                since,
                config,
            } => {
                let Some(node) = self.node_mut(leader).live.as_mut() else {
                    return;
                };
                if !node.is_leader() || node.ballot() != ballot || node.acceptors_since() != since {
                    return;
                }
                let result = node.reconfigure(&config);
                sometimes!(
                    matches!(result, ReconfigureResult::Started(_)),
                    reach::CONTROL_STARTED
                );
                if let ReconfigureResult::Started(started) = result {
                    self.asked.push((started, config.members().to_vec()));
                }
                self.drain_node(leader, cx);
            }
            Order::Retire {
                node: id,
                watermark,
            } => {
                if self.flavor.mutant == Some(Mutant::DropRetires)
                    || self.asked_names(id, watermark)
                {
                    return;
                }
                let Some(node) = self.node_mut(id).live.as_mut() else {
                    return;
                };
                if node.may_retire(watermark) {
                    self.retire_for_good(id, cx);
                    return;
                }
                let _ = node.check_retirement(watermark);
                self.removed.insert(id);
                self.control
                    .retiring
                    .entry(id)
                    .or_default()
                    .insert(watermark);
                self.drain_node(id, cx);
            }
            Order::StepDown { leader, ballot } => {
                let Some(node) = self.node_mut(leader).live.as_mut() else {
                    return;
                };
                if !node.is_leader() || node.ballot() != ballot {
                    return;
                }
                node.step_down();
                self.drain_node(leader, cx);
            }
            // The two start the reconfigurer of the leader in the same way:
            // toward the target the stopped set kept, or toward the set that
            // replaces a stuck member.
            Order::FinishHandover {
                node: leader,
                generation,
                target,
                ..
            }
            | Order::HandOver {
                leader,
                generation,
                target,
            } => {
                if self.node(leader).live.is_some() {
                    self.finish(leader, generation, target, cx);
                }
            }
            Order::Republish {
                leader,
                generation,
                matchmaker,
            } => self.republish_believed(leader, generation, matchmaker, cx),
        }
    }

    /// The driver of each node that it started to retire: once the
    /// matchmakers checked the node, the node's own `may_retire` decides, at
    /// the node, with no further order of a controller.
    fn finish_retirements(&mut self, cx: &mut Cx<'_, Self>) {
        let retiring: Vec<(NodeId, Vec<Ballot>)> = self
            .control
            .retiring
            .iter()
            .map(|(id, marks)| (*id, marks.iter().copied().collect()))
            .collect();
        for (id, watermarks) in retiring {
            if self.retired.contains(&id) {
                self.control.retiring.remove(&id);
                continue;
            }
            let Some(node) = self.node(id).live.as_ref() else {
                continue;
            };
            let checked = node.retire_mark().checked;
            if checked && watermarks.iter().any(|w| node.may_retire(*w)) {
                sometimes!(true, reach::CONTROL_RETIRED_CHECKED);
                self.retire_for_good(id, cx);
            }
        }
    }

    /// Retire the node `id`: it leaves the journal for good.
    fn retire_for_good(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        assert!(!self.retired.contains(&id), "a node retires once");
        sometimes!(true, reach::CONTROL_RETIRED);
        cx.record(ClusterEvent::Retire { node: id });
        self.retired.insert(id);
        self.removed.insert(id);
        self.control.retiring.remove(&id);
        self.crash_node(id, cx);
        cx.crashed(&super::Party::Node(id));
    }

    /// When the faults stop, a member of the configuration in force stops
    /// for good: the one machine that the controller must replace.
    pub(super) fn stop_for_good(&mut self, cx: &mut Cx<'_, Self>) {
        if !self.flavor.controllers {
            return;
        }
        let members: Vec<NodeId> = self
            .leaders()
            .first()
            .and_then(|id| self.node(*id).live.as_ref())
            .map_or_else(
                || (0..self.flavor.acceptors).map(NodeId).collect(),
                |node| node.acceptors().members().to_vec(),
            );
        let Some(&id) = cx.rng().pick(&members) else {
            return;
        };
        assert!(!self.retired.contains(&id), "a member is not retired");
        self.control.dead = Some(id);
        if self.node(id).live.is_some() {
            self.crash_node(id, cx);
            cx.crashed(&super::Party::Node(id));
        }
        // Half the seeds: a matchmaker that runs stops too, so that each
        // retirement check waits for it. Only one whose loss every set that
        // may be in force survives: a set that a shrink left with two
        // members survives no loss (L30 of `docs/architecture/`), as the
        // shard gate of journal-sim judges.
        if cx.rng().chance(1, 2) {
            let mut sets = self.matchmaker_sets();
            // The handover requests in flight name sets too: a `Stop` whose
            // target no matchmaker holds yet, a bootstrap, a decree vote, a
            // published successor. Nothing is lost: the filter admits none.
            cx.drop_where(|envelope| {
                if let super::Wire::Reconfigure(request) = &envelope.msg {
                    sets.extend(requested_set(&request.purpose));
                }
                false
            });
            let running: Vec<MatchmakerId> = self
                .matchmakers
                .iter()
                .filter(|site| site.live.is_some())
                .map(|site| site.id)
                .filter(|id| sets.iter().all(|set| self.survives_hold(set, *id)))
                .collect();
            if let Some(&matchmaker) = cx.rng().pick(&running) {
                self.control.held = Some(matchmaker);
                let party = super::Party::Matchmaker(matchmaker);
                moonpool_walk::Model::crash(self, &party, cx);
                cx.crashed(&party);
            }
        }
    }

    /// Whether `set` keeps a majority of running members once `held` is
    /// down: a set that does not contain it, or whose other running members
    /// are still a majority of it.
    fn survives_hold(&self, set: &[MatchmakerId], held: MatchmakerId) -> bool {
        if !set.contains(&held) {
            return true;
        }
        let running = set
            .iter()
            .filter(|id| **id != held && self.matchmaker(**id).live.is_some())
            .count();
        2 * running > set.len()
    }

    /// Every matchmaker set that may be in force or chosen: the set that
    /// each running node believes, the set and the stopped target that each
    /// running matchmaker reports, the set that each reconfigurer proposes
    /// or publishes, and every set that a matchmaker's disk names as a
    /// possible next set.
    fn matchmaker_sets(&self) -> Vec<Vec<MatchmakerId>> {
        let believed = self
            .nodes
            .iter()
            .filter_map(|site| site.live.as_ref())
            .filter_map(|node| node.matchmaker_set())
            .map(|set| set.members().to_vec());
        let reported = self
            .matchmakers
            .iter()
            .filter_map(|site| site.live.as_ref())
            .flat_map(|matchmaker| {
                let feedback = matchmaker.feedback();
                std::iter::once(feedback.set.members().to_vec()).chain(feedback.stopped_toward)
            });
        let named = self
            .matchmakers
            .iter()
            .flat_map(super::sites::MatchmakerSite::named_sets);
        let proposed =
            self.reconfigurers
                .iter()
                .filter_map(|reconfigurer| match reconfigurer.phase() {
                    ReconfigurerPhase::Idle => None,
                    ReconfigurerPhase::Stopping { target, .. } => Some(target.clone()),
                    ReconfigurerPhase::Bootstrapping { bootstrap, .. }
                    | ReconfigurerPhase::Deciding { bootstrap, .. } => {
                        Some(bootstrap.set.members().to_vec())
                    }
                    ReconfigurerPhase::Publishing { successor, .. } => {
                        Some(successor.members().to_vec())
                    }
                });
        believed
            .chain(reported)
            .chain(named)
            .chain(proposed)
            .collect()
    }

    /// Bring back the matchmaker held down since the calm, once the member
    /// that stopped for good left the configuration of the leader, or once
    /// no node runs that could replace it.
    fn release_held(&mut self) {
        let Some(id) = self.control.held else { return };
        let leaders = self.leaders();
        let [leader] = leaders.as_slice() else { return };
        let Some(node) = self.node(*leader).live.as_ref() else {
            return;
        };
        let members = node.acceptors().members().to_vec();
        let replaced = self
            .control
            .dead
            .is_none_or(|dead| !members.contains(&dead));
        if replaced || !self.spare_runs(&members) {
            self.control.held = None;
            self.matchmaker_mut(id).boot();
            assert!(
                self.matchmaker(id).live.is_some(),
                "a released matchmaker runs"
            );
        }
    }

    /// The driver's own count: whether a node of the pool runs outside
    /// `members`, is not retired, was never a member and does not leave the
    /// cell, so that it could replace a member.
    fn spare_runs(&self, members: &[NodeId]) -> bool {
        self.pool.iter().any(|id| {
            !members.contains(id)
                && Some(*id) != self.leaving()
                && self.node(*id).live.is_some()
                && !self.retired.contains(id)
                && !self.control.members.contains(id)
        })
    }

    /// The members of the matchmaker set that the node `leader` believes in
    /// force, or none when it does not run or has no matchmakers.
    fn matchmaker_set_of(&self, leader: NodeId) -> Vec<MatchmakerId> {
        self.node(leader)
            .live
            .as_ref()
            .and_then(|node| node.matchmaker_set())
            .map_or_else(Vec::new, |set| set.members().to_vec())
    }

    /// Whether matchmaker `id` runs and is active in the set of `members`.
    fn serves(&self, id: MatchmakerId, members: &[MatchmakerId]) -> bool {
        self.matchmaker(id).live.as_ref().is_some_and(|matchmaker| {
            let feedback = matchmaker.feedback();
            feedback.active && feedback.set.members() == members
        })
    }

    /// Goal 2, judged once the faults stop: each member of the
    /// configuration in force runs and the fresh controller is `Steady`, or
    /// it holds for a reason that the oracle confirms with its own count of
    /// the cluster. The oracle never calls the rules: it counts the members
    /// that run and the nodes that could replace one.
    pub(super) fn healed(&self) -> Result<(), String> {
        if !self.flavor.controllers {
            return Ok(());
        }
        let leaders = self.leaders();
        let [leader] = leaders.as_slice() else {
            return Err(format!("{HEALED}: {} leaders", leaders.len()));
        };
        let node = self.node(*leader).live.as_ref().expect("a leader runs");
        let members = node.acceptors().members();
        let down: Vec<NodeId> = members
            .iter()
            .copied()
            .filter(|id| self.node(*id).live.is_none())
            .collect();
        // The driver's own count of a node that could replace one.
        let spare_runs = self.spare_runs(members);
        // A node that runs outside the configuration in force, and that a
        // configuration named or that leaves the cell, retires once the
        // leader made a floor effective: rule 6 orders it, and its driver
        // finishes it.
        let lingering: Vec<NodeId> = if node.gc_effective().is_some() {
            self.pool
                .iter()
                .copied()
                .filter(|id| !members.contains(id) && self.node(*id).live.is_some())
                .filter(|id| Some(*id) == self.leaving() || self.control.members.contains(id))
                .filter(|id| !self.retired.contains(id))
                .collect()
        } else {
            Vec::new()
        };
        // The driver's own count of the matchmaker set in force: the members
        // of the leader's set that do not serve it.
        let set = self.matchmaker_set_of(*leader);
        let unserved: Vec<MatchmakerId> = set
            .iter()
            .copied()
            .filter(|id| !self.serves(*id, &set))
            .collect();
        let decision = evaluate(&self.control.fresh, &self.spares(), &self.policy());
        judge(
            &decision,
            &Facts {
                members,
                down: &down,
                spare_runs,
                lingering: &lingering,
                unserved: &unserved,
            },
        )
    }

    /// The members of the configuration of the node `leader` that an order
    /// names, or none when it does not run.
    fn members_of(&self, leader: NodeId) -> Vec<NodeId> {
        self.node(leader)
            .live
            .as_ref()
            .map_or_else(Vec::new, |node| node.acceptors().members().to_vec())
    }
}

/// Fold `round` into `view`, without the feedback that `lost` marks.
fn observe(view: &mut View, round: &Round, lost: &[bool]) {
    let mut lost = lost.iter().copied().chain(std::iter::repeat(false));
    for feedback in &round.nodes {
        if !lost.next().expect("an endless mark") {
            view.observe_node(feedback.clone());
        }
    }
    for feedback in &round.proxies {
        if !lost.next().expect("an endless mark") {
            view.observe_proxy(feedback.clone());
        }
    }
    for feedback in &round.matchmakers {
        if !lost.next().expect("an endless mark") {
            view.observe_matchmaker(feedback.clone());
        }
    }
}

/// Whether the newest round of `behind` holds a node, not a spare, that
/// waits for the matchmakers' check of its retirement.
fn round_waits(behind: &VecDeque<Round>, spares: &[NodeId]) -> bool {
    behind.back().is_some_and(|round| {
        round
            .nodes
            .iter()
            .any(|node| node.retirement_unchecked.is_some() && !spares.contains(&node.id))
    })
}

/// The set that a handover request names, if any.
fn requested_set(purpose: &ReconfigurePurpose) -> Option<Vec<MatchmakerId>> {
    match purpose {
        ReconfigurePurpose::Stop { target, .. } => Some(target.clone()),
        ReconfigurePurpose::Bootstrap { bootstrap } => Some(bootstrap.set.members().to_vec()),
        ReconfigurePurpose::DecreeAccept { members, .. } => Some(members.clone()),
        ReconfigurePurpose::Chosen { successor, .. } => Some(successor.members().to_vec()),
        ReconfigurePurpose::DecreePrepare { .. } => None,
    }
}
