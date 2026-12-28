//! The operator's moves on the pool of a cluster with matchmakers: retire a
//! node ([`Action::Retire`](super::Action::Retire)) and admit a late node to
//! the pool of one node ([`Action::Admit`](super::Action::Admit)).
//!
//! The operator retires a node only on the evidence the core asks for: a
//! GC floor that a leader made effective at a matchmaker quorum
//! (`ColocatedNode::gc_effective`), or the floor a beat carried to a node
//! whose slot was released (`ColocatedNode::may_retire_heard`). It keeps
//! its own half of the contract (`docs/design/consensus-rules.md`,
//! *Retire carries the evidence*): it never retires a node that a reconfiguration it asked for
//! above the floor names, and never asks the check of one either, as rule 6
//! of `paros-controller` does not. A [`Steer::Retiring`] walk also plays a
//! second controller, which does not know the reconfigurations of the
//! first and asks the check of a node that one names (#1692 (no leader
//! after a check of a named node)): the matchmakers that agreed first hold
//! the node retired, and the campaigns that name it must fall back. A
//! retired node is down for good, and its id is
//! never named again: once the operator asks the matchmakers to check a
//! node, no later configuration it asks for names that node
//! (`301b57d:specs/tla/retire-fence`, `Rebook = FALSE`).

use moonpool_walk::{Cx, sometimes};
use paros_consensus::membership::{AcceptorConfig, MatchmakerId};
use paros_consensus::{Ballot, NodeId};

use super::{Cluster, ClusterEvent, Mutant, Steer, reach};

impl Cluster {
    /// Retire one node that the evidence releases, or ask the matchmakers
    /// to check it when the check is still missing.
    pub(super) fn retire(&mut self, cx: &mut Cx<'_, Self>) {
        let leader = self.pick_leader(cx);
        let floor = leader.and_then(|id| {
            let node = self.node(id).live.as_ref()?;
            node.gc_effective().map(|(floor, _)| floor)
        });
        // The planted mutant retires one node with no evidence: while the
        // leader holds no effective floor and no matchmaker checked it. A
        // retired node stays down for good, so the mutant retires once, and
        // only a node that the leader's configuration leaves out: a member
        // that stays down could cost the walk its quorum before the trace
        // check judges the retirement.
        let leader_members = leader
            .and_then(|id| self.node(id).live.as_ref())
            .map(|node| node.acceptors().members().to_vec());
        let unchecked = self.flavor.mutant == Some(Mutant::RetireUnchecked)
            && floor.is_none()
            && self.retired.is_empty()
            && leader_members.is_some();
        let members: Vec<NodeId> = if unchecked {
            leader_members.unwrap_or_default()
        } else {
            Vec::new()
        };
        let candidates: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|site| Some(site.id) != leader && site.live.is_some())
            .filter(|site| !members.contains(&site.id))
            .map(|site| site.id)
            .collect();
        // An operator that asked a check comes back for that node, so the
        // check that ends is followed by the retirement it allows. A random
        // pick seldom meets the node again before a handover or a new floor
        // asks a new check. The pick holds while the node is up and does not
        // lead, also through a restart that lost its heard floor (those
        // moves then do nothing until a beat or an effective floor comes).
        // Only the retire moves wait on it; every other move goes on.
        let sticky = self.checking.filter(|id| {
            matches!(
                self.flavor.steer,
                Steer::Retiring | Steer::HeldCheck | Steer::SlowLearners | Steer::OldLeader
            ) && candidates.contains(id)
        });
        let Some(id) = sticky.or_else(|| cx.rng().pick(&candidates).copied()) else {
            return;
        };
        let heard = floor.is_none() || cx.rng().chance(1, 3);
        let may = if heard {
            // The operator's half holds for the check as for the
            // retirement, as rule 6 of `paros-controller` keeps it (it
            // checks no spare of its own) and the controller path of
            // `control.rs` does: each matchmaker that agrees holds the node
            // retired for good and refuses a reconfiguration that names it,
            // so one operator asks no check of a node that a
            // reconfiguration it asked for above the floor names.
            let heard_floor = self
                .node(id)
                .live
                .as_ref()
                .and_then(paros_consensus::ColocatedNode::gc_floor_heard);
            // With no floor heard, no check is asked, so nothing is recorded.
            let Some(heard_floor) = heard_floor else {
                return;
            };
            // The second controller of a retiring walk does not know what
            // the first one asked.
            let second = self.flavor.steer == Steer::Retiring && cx.rng().chance(1, 2);
            if self.asked_names(id, heard_floor) {
                sometimes!(second, reach::SECOND_CONTROLLER);
                if !second {
                    // A sticky pick would come back to this node for ever.
                    self.checking = None;
                    return;
                }
            }
            let node = self.node_mut(id).live.as_mut().expect("a candidate is up");
            let may = node.may_retire_heard();
            if !may {
                let _ = node.check_retirement_heard();
            }
            may
        } else {
            let floor = floor.expect("a floor on the operator's path");
            if self.asked_names(id, floor) {
                self.checking = None;
                return;
            }
            let node = self.node_mut(id).live.as_mut().expect("a candidate is up");
            let may = node.may_retire(floor);
            if !may {
                let _ = node.check_retirement(floor);
            }
            may
        };
        self.checking = (!may).then_some(id);
        if !may {
            self.hold_for_check(id, cx);
        }
        // A matchmaker that agreed holds the node retired for good: the
        // operator never names it again.
        self.removed.insert(id);
        if may || unchecked {
            if !may {
                cx.record(ClusterEvent::Planted);
            }
            self.retire_checked(id, cx);
            return;
        }
        self.drain_node(id, cx);
    }

    /// Give the judge of the refusals the nodes that matchmaker `id` holds
    /// retired, once it stepped a request.
    pub(super) fn note_retired(&mut self, id: MatchmakerId) {
        let Some(matchmaker) = self.matchmaker(id).live.as_ref() else {
            return;
        };
        let feedback = matchmaker.feedback();
        if feedback.active {
            self.held_retired
                .holds(feedback.set.generation, id, feedback.retired);
        }
    }

    /// Node `id` got `config` from the operator or a controller: when it
    /// `refused` it for a retired node, judge the refusal
    /// ([`REFUSED_BY_A_QUORUM`](crate::oracle::retired::REFUSED_BY_A_QUORUM)).
    pub(super) fn judge_refused(&self, id: NodeId, config: &AcceptorConfig, refused: bool) {
        if !refused {
            return;
        }
        let node = self.node(id).live.as_ref();
        let node = node.expect("a node that answered runs");
        let set = node.matchmaker_set();
        let set = set.expect("only a deployment with matchmakers holds a node retired");
        self.held_retired.refused(id, set, config.members());
    }

    /// A walk move of the [`Steer::Retiring`] and [`Steer::HeldCheck`]
    /// walks: the operator that asked a retirement check comes back on each
    /// beat, as rule 6 of `paros-controller` asks `may_retire` at each tick
    /// (`Cluster::finish_retirements`). Once the check of the node it waits
    /// for has passed, under the floor the node heard or under a leader's
    /// effective floor, the node retires on that evidence at once. It plays
    /// the first operator only: when a reconfiguration that the operator
    /// asked above the floor names the node, it drops the check, and the
    /// second controller of a `Steer::Retiring` walk retires such a node
    /// only by a random retire move. A leadership that
    /// a stalled slot replaces (`node/recover.rs`) seldom lasts until a
    /// random retire move comes back.
    pub(super) fn follow_check(&mut self, cx: &mut Cx<'_, Self>) {
        if !matches!(
            self.flavor.steer,
            Steer::Retiring | Steer::HeldCheck | Steer::SlowLearners | Steer::OldLeader
        ) || cx.phase() == moonpool_walk::Phase::Settle
        {
            return;
        }
        let Some(id) = self.checking else {
            return;
        };
        let Some(node) = self.node(id).live.as_ref() else {
            return;
        };
        // The evidence of the check that passed: the floor the node heard,
        // or a leader's effective floor.
        let heard = node.gc_floor_heard().filter(|_| node.may_retire_heard());
        let floor = heard.or_else(|| {
            self.leaders()
                .iter()
                .filter_map(|&leader| self.node(leader).live.as_ref()?.gc_effective())
                .map(|(floor, _)| floor)
                .find(|&floor| node.may_retire(floor))
        });
        let Some(floor) = floor else {
            return;
        };
        // The operator's half holds here as in the retire move: it retires
        // no node that a reconfiguration it asked for above the floor names.
        if self.asked_names(id, floor) {
            self.checking = None;
            return;
        }
        self.retire_checked(id, cx);
    }

    /// The operator's [`Cluster::follow_check`], for every node that a
    /// check marked, in the settle rounds too: once the matchmakers checked
    /// a node that does not lead, and it may retire on the floor it heard
    /// or on a leader's effective floor, it retires on that evidence, as a
    /// journal node does on a `Retire` call (`may_retire_heard`) or at its
    /// next beat. Once the faults stop, no random retire move comes back
    /// for such a node, and `HEALED` asks that it retires.
    pub(super) fn finish_checked_retirements(&mut self, cx: &mut Cx<'_, Self>) {
        let effective: Vec<Ballot> = self
            .leaders()
            .iter()
            .filter_map(|&leader| self.node(leader).live.as_ref()?.gc_effective())
            .map(|(floor, _)| floor)
            .collect();
        let ready: Vec<NodeId> = self
            .pool
            .iter()
            .copied()
            .filter(|id| !self.retired.contains(id))
            .filter(|id| {
                self.node(*id).live.as_ref().is_some_and(|node| {
                    node.retire_mark().checked
                        && !node.is_leader()
                        && (node.gc_floor_heard().is_some() && node.may_retire_heard()
                            || effective.iter().any(|floor| node.may_retire(*floor)))
                })
            })
            .collect();
        for id in ready {
            self.retire_checked(id, cx);
        }
    }

    /// Node `id` retires on a check that passed: a matchmaker that agreed
    /// holds it retired for good, so the operator never names it again.
    fn retire_checked(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        self.checking = None;
        self.removed.insert(id);
        sometimes!(true, reach::RETIRED);
        cx.record(ClusterEvent::Retire { node: id });
        self.retired.insert(id);
        let f = self.flavor.failures_of(self.config.members().len());
        self.ledger.retired(&format!("node {}", id.0), f);
        self.crash_node(id, cx);
        cx.crashed(&super::Party::Node(id));
        self.held_back_campaigns(id, cx);
        // The slow learners of the configuration in force learn again, once
        // no member of an old side waits for its own retirement.
        if !self.retires_an_old_side() {
            self.slow_learners.retain(|_, left| left.is_none());
        }
    }

    /// The steer of a [`Steer::HeldCheck`] walk, once node `id` asked its
    /// retirement check before the settle rounds: half the time, while no
    /// matchmaker is held yet, one member of the set that the node believes
    /// stops and stays down (#1734 (retire check stalls on an inactive
    /// matchmaker)) until `release_held_check` brings it back. The
    /// two members that run close the check's probe, and the check waits
    /// for the third; a handover starts at once and replaces it
    /// (`Cluster::handover` draws no target with it), so only the rest of
    /// the pool can name the new set to the check.
    fn hold_for_check(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::HeldCheck
            || cx.phase() == moonpool_walk::Phase::Settle
            || self.held_for_check.is_some()
            || !cx.rng().chance(1, 2)
        {
            return;
        }
        let Some(set) = self
            .node(id)
            .live
            .as_ref()
            .and_then(|node| node.matchmaker_set().cloned())
        else {
            return;
        };
        let running: Vec<MatchmakerId> = set
            .members()
            .iter()
            .copied()
            .filter(|m| self.matchmaker(*m).live.is_some())
            .collect();
        // A set of one has no quorum without its member: hold none.
        if running.len() < 3 {
            return;
        }
        let Some(&held) = cx.rng().pick(&running) else {
            return;
        };
        self.held_for_check = Some((held, id));
        // A handover starts at once toward a set without the held member,
        // as an operator replaces a lost matchmaker. With no handover the
        // member is not held: nothing would replace it.
        if !self.handover(cx) {
            self.held_for_check = None;
            return;
        }
        sometimes!(true, reach::CHECK_HELD);
        let party = super::Party::Matchmaker(held);
        moonpool_walk::Model::crash(self, &party, cx);
        cx.crashed(&party);
    }

    /// Bring back the matchmaker held down for a retirement check, once the
    /// node that asked the check is down or believes a set without it (a
    /// handover replaced it), and at the latest when the settle rounds
    /// start: every check of the set in force can then end.
    pub(super) fn release_held_check(&mut self, settle: bool) {
        let Some((held, id)) = self.held_for_check else {
            return;
        };
        let moved_on = self
            .node(id)
            .live
            .as_ref()
            .is_none_or(|node| node.matchmaker_set().is_none_or(|set| !set.contains(held)));
        if !(moved_on || settle) {
            return;
        }
        self.held_for_check = None;
        let site = self.matchmaker_mut(held);
        if site.live.is_none() {
            site.boot();
        }
    }

    /// One operator move of a [`Steer::Retiring`](super::Steer::Retiring)
    /// walk: a reconfiguration or a retirement.
    pub(super) fn operate(&mut self, cx: &mut Cx<'_, Self>) {
        if cx.rng().chance(1, 2) {
            let asked = self.asked.len();
            self.reconfigure(cx);
            if self.asked.len() > asked {
                // Half of the reconfigurations that start race a second
                // controller's check of a node they name: the matchmakers
                // that the registration has not reached yet agree and hold
                // the node retired, while one that it reached reports the
                // reconfiguration (#1692 (no leader after a check of a
                // named node)).
                if cx.rng().chance(1, 2) {
                    self.check_named(cx);
                }
                // Half meet a campaign of a node that has not heard them yet
                // (`Cluster::usurp`).
                if cx.rng().chance(1, 2) {
                    self.usurp(cx);
                }
            }
        } else {
            self.retire(cx);
        }
    }

    /// A second controller, which does not know what the first one asked,
    /// asks the check of a node that the newest reconfiguration names, on
    /// the floor that node heard.
    fn check_named(&mut self, cx: &mut Cx<'_, Self>) {
        let Some((_, named)) = self.asked.last() else {
            return;
        };
        let candidates: Vec<NodeId> = named
            .iter()
            .copied()
            .filter(|id| {
                self.node(*id).live.as_ref().is_some_and(|node| {
                    !node.is_leader() && node.gc_floor_heard().is_some() && !node.may_retire_heard()
                })
            })
            .collect();
        let Some(&id) = cx.rng().pick(&candidates) else {
            return;
        };
        sometimes!(true, reach::SECOND_CONTROLLER);
        let node = self.node_mut(id).live.as_mut().expect("a candidate is up");
        let _ = node.check_retirement_heard();
        // A matchmaker that agreed holds the node retired for good: the
        // operator never names it again.
        self.removed.insert(id);
    }

    /// Whether a reconfiguration the operator asked for above `floor`
    /// names `id`: the operator's half of a retirement.
    pub(super) fn asked_names(&self, id: NodeId, floor: Ballot) -> bool {
        self.asked
            .iter()
            .any(|(ballot, members)| *ballot > floor && members.contains(&id))
    }

    /// One party admits one late node to its pool: a node or a replica (a
    /// proxy leader keeps no pool). Each pool lags on its own, as a deployment's registry
    /// reaches each process at its own time.
    pub(super) fn admit(&mut self, cx: &mut Cx<'_, Self>) {
        let late = self.late_ids();
        // A lagging-reader walk admits the late nodes only at node 0: when
        // node 0 or a late node leads, it moves onto a late node while every
        // other pool lags until the settle rounds (`Cluster::tick_all`).
        let steer = self.flavor.steer == Steer::LaggingReader;
        let nodes = self
            .nodes
            .iter()
            .filter(|site| site.live.is_some())
            .filter(|site| !steer || site.id == NodeId(0))
            .map(|site| Admitter::Node(site.id));
        // A replica's pool lags as a node's does: it ignores what a late
        // node teaches until it admits it.
        let replicas = self
            .replicas
            .iter()
            .filter(|site| site.live.is_some() && !steer)
            .map(|site| Admitter::Replica(site.id));
        let pairs: Vec<(Admitter, NodeId)> = nodes
            .chain(replicas)
            .flat_map(|who| late.iter().map(move |l| (who, *l)))
            .filter(|(who, l)| !self.admits(*who, *l))
            .collect();
        // A node's matchmaker pool lags on its own too. Only node 0 admits a
        // late matchmaker before the settle rounds: the other nodes lag
        // until `Cluster::tick_all` admits it, so a leader among them meets a handover it
        // cannot learn, and its GC meets refusals that name a set outside
        // its pool.
        let late_matchmakers = self.late_matchmaker_ids();
        let matchmaker_pairs: Vec<(NodeId, MatchmakerId)> = self
            .nodes
            .iter()
            .filter(|site| site.live.is_some() && site.id == NodeId(0))
            .flat_map(|site| late_matchmakers.iter().map(move |m| (site.id, *m)))
            .filter(|(id, m)| {
                !self
                    .matchmakers_admitted
                    .get(id)
                    .is_some_and(|known| known.contains(m))
            })
            .collect();
        // One draw over both lists: with no late matchmaker it is the draw
        // of a pick over the late nodes alone.
        let Some(pick) = cx.rng().index(pairs.len() + matchmaker_pairs.len()) else {
            return;
        };
        if let Some(&(id, matchmaker)) = pick
            .checked_sub(pairs.len())
            .and_then(|i| matchmaker_pairs.get(i))
        {
            let node = self.node_mut(id).live.as_mut().expect("a live node");
            let grew = node.extend_matchmaker_pool(&[matchmaker]);
            sometimes!(grew, reach::MATCHMAKER_ADMITTED);
            self.matchmakers_admitted
                .entry(id)
                .or_default()
                .insert(matchmaker);
            return;
        }
        let (who, late) = pairs[pick];
        match who {
            Admitter::Node(id) => {
                let node = self.node_mut(id).live.as_mut().expect("a live node");
                let grew = node.extend_pool(&[late]);
                sometimes!(grew, reach::ADMITTED);
                self.admitted.entry(id).or_default().insert(late);
            }
            Admitter::Replica(id) => {
                let replica = self.replica_mut(id).live.as_mut().expect("a live replica");
                let grew = replica.extend_pool(&[late]);
                sometimes!(grew, reach::REPLICA_ADMITTED);
                self.admitted.entry(id).or_default().insert(late);
            }
        }
    }

    /// Whether `who` already holds `late` in its pool: its own id, or a
    /// late node it admitted.
    fn admits(&self, who: Admitter, late: NodeId) -> bool {
        match who {
            Admitter::Node(id) | Admitter::Replica(id) => {
                id == late || self.admitted(id).contains(&late)
            }
        }
    }

    /// Every node and replica admits every late node (a proxy leader keeps
    /// no pool).
    /// Every node also admits every late matchmaker: a matchmaker pool lags
    /// through the quiet phase, where leaders stand and collect.
    pub(super) fn admit_all(&mut self) {
        self.admit_nodes_and_replicas();
        let late_matchmakers = self.late_matchmaker_ids();
        if !late_matchmakers.is_empty() {
            for site in &mut self.nodes {
                self.matchmakers_admitted
                    .entry(site.id)
                    .or_default()
                    .extend(late_matchmakers.iter().copied());
                if let Some(node) = site.live.as_mut() {
                    let _ = node.extend_matchmaker_pool(&late_matchmakers);
                }
            }
        }
    }

    /// Every node and every replica admits every late node.
    pub(super) fn admit_nodes_and_replicas(&mut self) {
        let late = self.late_ids();
        for site in &mut self.nodes {
            let known = self.admitted.entry(site.id).or_default();
            known.extend(late.iter().filter(|l| **l != site.id));
            if let Some(node) = site.live.as_mut() {
                let _ = node.extend_pool(&late);
            }
        }
        for site in &mut self.replicas {
            self.admitted
                .entry(site.id)
                .or_default()
                .extend(late.iter().copied());
            if let Some(replica) = site.live.as_mut() {
                let _ = replica.extend_pool(&late);
            }
        }
    }
}

/// A party whose pool may lag: it admits a late node on its own.
#[derive(Clone, Copy)]
enum Admitter {
    Node(NodeId),
    Replica(NodeId),
}
