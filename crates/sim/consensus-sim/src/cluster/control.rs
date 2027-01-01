//! The journal controllers of a walk (#1564 (journal controller, version
//! 1), step 6): the driver gathers the feedback of every party that runs,
//! two controllers fold it into their views, decide with
//! `paros_controller::evaluate`, and the driver carries each
//! order with the calls of the core (`ColocatedNode::order_configuration`,
//! `check_retirement`, `may_retire`).
//!
//! - The **fresh** controller sees each feedback that reaches it at once.
//!   In the chaos a feedback is lost on its way one time in four.
//! - The **stale** controller sees every feedback [`LAG`] control rounds
//!   late: a second controller with an older view, which two controllers at
//!   the same time make safe (`docs/design/journal-controller.md`, "Two controllers").
//!
//! When the faults stop, `f` members of the configuration in force stop for
//! good ([`Cluster::calm`](moonpool_walk::Model::calm)):
//! one of a majority of three, two of a grid of three by three. In half the
//! seeds a matchmaker stops with them and comes back only once they are
//! replaced, or once no node can replace them: until then no retirement check
//! ends, and the controller must replace the members all the same (#1589 (a
//! retirement check that never ends hides a silent member)). Goal 2 is the
//! oracle ([`Cluster::healed`]): once the faults stop, within the settle
//! rounds of the walk, each member of the configuration in force runs and
//! the fresh controller is `Steady`, or it holds for a reason that the
//! oracle confirms from the cluster with its own count.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use moonpool_walk::{Cx, Phase, sometimes};
use paros_consensus::contract::feedback::{MatchmakerFeedback, NodeFeedback, ProxyFeedback};
use paros_consensus::contract::write::Bound;
use paros_consensus::membership::{AcceptorConfig, MatchmakerId, MatchmakerSet};
use paros_consensus::node::{AdoptResult, OrderResult, ReconfigureRefusal};
use paros_consensus::{Ballot, NodeId};
use paros_controller::{Decision, Learner, Order, Policy, Spares, View, evaluate};

use super::{Cluster, ClusterEvent, Mutant, Party, Steer, reach};
use crate::oracle::healed::{Facts, HEALED, judge, judge_hand_over, judge_order};

/// A node refuses an order for a retired node.
const RETIRED: OrderResult = OrderResult::Refused(ReconfigureRefusal::Retired);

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
/// control rounds and it still does not serve it (item M2): longer than a
/// handover takes to publish its `Chosen` to every member here.
pub const POLICY: Policy = Policy {
    max_age: 4,
    silent_windows: 2,
    install_ticks: 32,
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
    /// The members that stopped for good when the faults stopped.
    pub(super) dead: BTreeSet<NodeId>,
    /// The matchmaker that stopped with them. It stays down until they
    /// left the configuration in force, or until no node runs that could
    /// replace one.
    pub(super) held: Option<MatchmakerId>,
    /// Each node that the driver started to retire, with the watermarks of
    /// its `Retire` orders. Rule 6 orders no more once the matchmakers
    /// checked the node at the floor in force, so the node's own driver
    /// keeps the order and calls `may_retire` at each control round until
    /// the node retires.
    retiring: BTreeMap<NodeId, BTreeSet<Ballot>>,
}

impl Cluster {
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
        let fresh = evaluate(&self.control.fresh, &spares, &POLICY);
        let stale = evaluate(&self.control.stale, &spares, &POLICY);
        sometimes!(
            matches!(fresh, Decision::Order(Order::Configure { .. })),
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
            matches!(fresh, Decision::Order(Order::Configure { .. }))
                && round_waits(&self.control.behind, &spares.nodes),
            reach::CONTROL_HEAL_PAST_RETIRE
        );
        if !chaos && let Decision::Order(order @ Order::Configure { leader, .. }) = &fresh {
            let members = self.members_of(*leader);
            judge_order(order, &members, |id| self.node(id).live.is_some());
        }
        if let Decision::Order(Order::Configure { leader, config, .. }) = &fresh {
            let members = self.members_of(*leader);
            let leave = members.iter().filter(|id| !config.contains(**id)).count();
            sometimes!(leave > 1, reach::CONTROL_HEAL_SEVERAL);
        }
        // The judge takes the set from the cluster, never from the order:
        // the set that the first leader that runs believes. An order of
        // another generation is a stopped set (item M1) or a stale view,
        // and the matchmakers refuse it.
        if !chaos
            && let Decision::Order(order @ Order::RunHandover { set, .. }) = &fresh
            && let Some(believed) = self
                .leaders()
                .first()
                .and_then(|leader| self.node(*leader).live.as_ref())
                .and_then(|node| node.matchmaker_set().cloned())
            && believed.generation == set.generation
        {
            judge_hand_over(order, believed.members(), |id| self.serves(id, &believed));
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
            waiting: Vec::new(),
            leaving: BTreeSet::new(),
            matchmakers_leaving: BTreeSet::new(),
            matchmakers: self.matchmaker_ids(),
        }
    }

    /// The spare nodes that the driver offers: each node of the pool that
    /// no configuration in force named, that is not retired, that no
    /// matchmaker of the fresh view holds retired, that did not stop for
    /// good and that does not leave the cell, in the order of the pool. A
    /// node that was a member is no spare: rule 6 retires it once a floor is
    /// effective, as it retires the node that leaves. A node that one
    /// matchmaker holds retired is no spare, whatever the node itself
    /// remembers (`MatchmakerFeedback::retired`), as the journal's
    /// controller offers none either.
    fn spare_nodes(&self) -> Vec<NodeId> {
        let spares: Vec<NodeId> = self
            .pool
            .iter()
            .copied()
            .filter(|id| Some(*id) != self.leaving())
            .filter(|id| !self.control.members.contains(id))
            .filter(|id| !self.retired.contains(id) && !self.control.dead.contains(id))
            .filter(|id| !self.held_retired(*id))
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

    /// Give the order of the move that `leader` started to another member of
    /// `config` too. It stores the order, then reboots on it or campaigns
    /// with it at once.
    fn order_follower(&mut self, leader: NodeId, config: &AcceptorConfig, cx: &mut Cx<'_, Self>) {
        let followers: Vec<NodeId> = config
            .members()
            .iter()
            .copied()
            .filter(|id| *id != leader && self.node(*id).live.is_some())
            .collect();
        if followers.is_empty() {
            return;
        }
        let id = followers[Self::index(cx.rng().below(followers.len() as u64))];
        let node = self.node_mut(id).live.as_mut().expect("a live follower");
        if node.is_leader() {
            return;
        }
        let result = node.order_configuration(config);
        if result != OrderResult::Stored {
            self.judge_refused(id, config, result == RETIRED);
            return;
        }
        let kept = node.stored_config().map(|stored| stored.bound);
        sometimes!(kept == Some(Bound::Order), reach::ORDERED_FOLLOWER);
        if cx.rng().chance(1, 2) {
            self.drain_node(id, cx);
            self.crash_node(id, cx);
            cx.crashed(&Party::Node(id));
            self.boot_node(id, true, cx);
        } else {
            if let Some(node) = self.node_mut(id).live.as_mut() {
                node.campaign();
            }
            self.drain_node(id, cx);
        }
    }

    /// Carry `order` as a driver does: to the node it names, with the calls
    /// of the core (a `Configure` is the owner's order,
    /// `ColocatedNode::order_configuration`). An order for another leadership
    /// is dropped.
    fn carry(&mut self, order: Order, cx: &mut Cx<'_, Self>) {
        if self.flavor.mutant == Some(Mutant::DropOrders) {
            return;
        }
        match order {
            Order::Configure {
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
                let result = node.order_configuration(&config);
                self.judge_refused(leader, &config, result == RETIRED);
                let started = matches!(result, OrderResult::Started(_));
                sometimes!(started, reach::CONTROL_STARTED);
                if let OrderResult::Started(ballot) = result {
                    self.asked.push((ballot, config.members().to_vec()));
                }
                self.drain_node(leader, cx);
                if started
                    && self.flavor.steer == Steer::OrderedRestart
                    && cx.phase() != Phase::Settle
                    && cx.rng().chance(1, 2)
                {
                    self.order_follower(leader, &config, cx);
                }
                // `Steer::OrderedRestart`: the leader reboots in the move it
                // was ordered, and campaigns with the order it stored. Like
                // the operator's moves (`Steer::Reconfiguring` reboots a
                // voter), it may come in the quiet phase, which still heals;
                // never in the settle rounds, which judge convergence.
                if started
                    && self.flavor.steer == Steer::OrderedRestart
                    && cx.phase() != Phase::Settle
                    && cx.rng().chance(1, 2)
                {
                    sometimes!(true, reach::ORDERED_RESTART);
                    self.crash_node(leader, cx);
                    cx.crashed(&Party::Node(leader));
                    self.boot_node(leader, true, cx);
                }
            }
            Order::Retire { node, watermark } => self.carry_retire(node, watermark, cx),
            Order::StepDown {
                leader,
                ballot,
                above,
            } => {
                let Some(node) = self.node_mut(leader).live.as_mut() else {
                    return;
                };
                if !node.is_leader() || node.ballot() != ballot {
                    return;
                }
                node.step_down();
                if let Some(seen) = above {
                    node.campaign_above(seen);
                }
                self.drain_node(leader, cx);
            }
            // An owner of the set runs it: toward the controller's own
            // target for a stopped set, or toward the set that replaces a
            // stuck member.
            Order::RunHandover { set, target } => self.carry_handover(&set, target, cx),
            Order::Publish {
                set,
                to: Learner::Matchmaker(matchmaker),
            } => self.publish_to_matchmaker(&set, matchmaker, cx),
            Order::Publish {
                set,
                to: Learner::Node(node),
            } => self.publish_to_node(&set, node, cx),
            Order::Adopt {
                node,
                bound,
                at,
                config,
            } => self.carry_adopt(node, bound, at, &config, cx),
            Order::Release { .. } => unreachable!("no matchmaker leaves here"),
        }
    }

    /// Carry an [`Order::Retire`]: the node checks its retirement at `watermark`, or
    /// retires for good when it may already.
    fn carry_retire(&mut self, id: NodeId, watermark: Ballot, cx: &mut Cx<'_, Self>) {
        if self.flavor.mutant == Some(Mutant::DropRetires) || self.asked_names(id, watermark) {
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

    /// Carry an [`Order::Adopt`] (rule 1b): the node takes the registered
    /// configuration for its next campaign
    /// (`ColocatedNode::adopt_registered`), unless it left the view.
    fn carry_adopt(
        &mut self,
        id: NodeId,
        bound: Bound,
        at: Ballot,
        config: &AcceptorConfig,
        cx: &mut Cx<'_, Self>,
    ) {
        if self.flavor.mutant == Some(Mutant::NoAdopt) {
            return;
        }
        let Some(node) = self.node_mut(id).live.as_mut() else {
            return;
        };
        let before = node.stored_config().cloned();
        let result = node.adopt_registered(bound, at, config);
        let replaced = result == AdoptResult::Stored && node.stored_config() != before.as_ref();
        sometimes!(replaced, reach::CONTROL_ADOPTED);
        let refused = result == AdoptResult::Refused(ReconfigureRefusal::Retired);
        self.judge_refused(id, config, refused);
        self.drain_node(id, cx);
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
        // A node that an operator's check (not a controller's) left checked
        // retires the same way, at its own driver, as a journal node does at
        // its next beat: once the faults stop no operator comes back for it.
        self.finish_checked_retirements(cx);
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
        self.held_back_campaigns(id, cx);
    }

    /// When the faults stop, `f` members of the configuration in force are
    /// down for good, the retired ones included: the machines that the
    /// controller must replace.
    pub(super) fn stop_for_good(&mut self, cx: &mut Cx<'_, Self>) {
        if !self.flavor.controllers {
            return;
        }
        let mut members: Vec<NodeId> = self
            .leaders()
            .first()
            .and_then(|id| self.node(*id).live.as_ref())
            .map_or_else(
                || (0..self.flavor.acceptors).map(NodeId).collect(),
                |node| node.acceptors().members().to_vec(),
            );
        // A member that retired is already down for good (a
        // `Steer::Retiring` walk retires a node that a move names): it
        // counts against `f`, and it is not stopped twice.
        let budget = self.flavor.failures_of(members.len()).saturating_sub(
            members
                .iter()
                .filter(|id| self.retired.contains(id))
                .count(),
        );
        members.retain(|id| !self.retired.contains(id));
        for _ in 0..budget {
            let Some(&id) = cx.rng().pick(&members) else {
                return;
            };
            members.retain(|member| *member != id);
            self.stop_node(id, cx);
        }
        // Half the seeds: a matchmaker that runs stops too, so that each
        // retirement check waits for it.
        if cx.rng().chance(1, 2) {
            let mut running: Vec<MatchmakerId> = self
                .matchmakers
                .iter()
                .filter(|site| site.live.is_some())
                .map(|site| site.id)
                .filter(|id| self.may_hold(*id))
                .collect();
            // A member of the set in force three times in four, when one of
            // them may stop: a spare that stops hinders no check.
            let in_force = self.set_in_force();
            let member = |id: &MatchmakerId| in_force.as_ref().is_some_and(|set| set.contains(*id));
            if running.iter().any(member) && !running.iter().all(member) && cx.rng().chance(3, 4) {
                running.retain(member);
            }
            if let Some(&matchmaker) = cx.rng().pick(&running) {
                sometimes!(member(&matchmaker), super::reach::MATCHMAKER_HELD);
                self.control.held = Some(matchmaker);
                let party = super::Party::Matchmaker(matchmaker);
                moonpool_walk::Model::crash(self, &party, cx);
                cx.crashed(&party);
            }
        }
    }

    /// Node `id` stops and never comes back.
    pub(super) fn stop_node(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        self.control.dead.insert(id);
        if self.node(id).live.is_some() {
            self.crash_node(id, cx);
            cx.crashed(&super::Party::Node(id));
        }
    }

    /// Bring back the matchmaker held down since the calm, once the members
    /// that stopped for good left the configuration of the leader, or once
    /// no node runs that could replace one.
    fn release_held(&mut self) {
        let Some(id) = self.control.held else { return };
        let leaders = self.leaders();
        let [leader] = leaders.as_slice() else { return };
        let Some(node) = self.node(*leader).live.as_ref() else {
            return;
        };
        let members = node.acceptors().members().to_vec();
        let replaced = self.control.dead.iter().all(|dead| !members.contains(dead));
        // A node that a matchmaker holds retired replaces no member: the
        // driver does not wait for it, as the controller offers it nothing
        // (`Cluster::spare_nodes`).
        let replacement_runs = self
            .pool
            .iter()
            .any(|id| self.may_replace(&members, *id) && !self.held_retired(*id));
        if replaced || !replacement_runs {
            self.control.held = None;
            self.matchmaker_mut(id).boot();
            assert!(
                self.matchmaker(id).live.is_some(),
                "a released matchmaker runs"
            );
        }
    }

    /// Whether a matchmaker of the fresh view holds the node `id` retired:
    /// it refuses every registration that names the node, so the node is
    /// no spare.
    fn held_retired(&self, id: NodeId) -> bool {
        self.control
            .fresh
            .matchmakers()
            .values()
            .any(|aged| aged.feedback.retired.contains(&id))
    }

    /// The driver's own count: whether a node of the pool runs outside
    /// `members`, is not retired, was never a member and does not leave the
    /// cell, so that it could replace a member.
    fn spare_runs(&self, members: &[NodeId]) -> bool {
        self.pool.iter().any(|id| self.may_replace(members, *id))
    }

    /// Whether node `id` runs outside `members`, is not retired, was never
    /// a member and does not leave the cell ([`Self::spare_runs`]).
    fn may_replace(&self, members: &[NodeId], id: NodeId) -> bool {
        !members.contains(&id)
            && Some(id) != self.leaving()
            && self.node(id).live.is_some()
            && !self.retired.contains(&id)
            && !self.control.members.contains(&id)
    }

    /// Whether matchmaker `id` runs and is active in `set`. One that is
    /// active in an earlier generation does not serve `set`, with the same
    /// members too: a handover can come back to them.
    pub(super) fn serves(&self, id: MatchmakerId, set: &MatchmakerSet) -> bool {
        self.matchmaker(id).live.as_ref().is_some_and(|matchmaker| {
            let feedback = matchmaker.feedback();
            feedback.active && feedback.set == *set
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
        // of the leader's set that do not serve it, and whether a matchmaker
        // runs outside it.
        let set = node
            .matchmaker_set()
            .expect("a flavor with controllers has matchmakers");
        let unserved: Vec<MatchmakerId> = set
            .members()
            .iter()
            .copied()
            .filter(|id| !self.serves(*id, set))
            .collect();
        let unserved_down: Vec<MatchmakerId> = unserved
            .iter()
            .copied()
            .filter(|id| self.matchmaker(*id).live.is_none())
            .collect();
        let spare_matchmaker_runs = self
            .matchmaker_ids()
            .into_iter()
            .any(|id| !set.contains(id) && self.matchmaker(id).live.is_some());
        let decision = evaluate(&self.control.fresh, &self.spares(), &POLICY);
        judge(
            &decision,
            &Facts {
                members,
                down: &down,
                spare_runs,
                lingering: &lingering,
                unserved: &unserved,
                unserved_down: &unserved_down,
                spare_matchmaker_runs,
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
