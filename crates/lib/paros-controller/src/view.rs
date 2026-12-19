//! The **view** of a journal controller: the last feedback of each
//! deployment of one journal, and its age.

use std::collections::BTreeMap;

use paros_consensus::NodeId;
use paros_consensus::contract::feedback::{MatchmakerFeedback, NodeFeedback, ProxyFeedback};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, ProxyId};

/// A feedback and its age, in ticks of the holder of the view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Aged<F> {
    /// The last feedback.
    pub feedback: F,
    /// The ticks of the holder since it arrived.
    pub age: u64,
}

/// The last feedback of each node, proxy leader and matchmaker of one
/// journal, each with its age. A new feedback replaces the last one of its
/// sender at age 0; [`View::tick`] ages every feedback by one. The view
/// holds what it was given and judges nothing: [`super::evaluate`] does.
///
/// The view does not order the feedback of one sender: a feedback that
/// arrives late replaces a newer one. So the caller delivers the feedback
/// of each sender in the order the sender gave it (one stream for each
/// sender). The counters of a feedback cannot order it: a node that
/// restarts counts its ticks from zero again. A view that is wrong this
/// way costs a wasted order at most, never safety: each order is a call
/// that the node judges again (`may_retire`, and `reconfigure` at the
/// leader's own ballot).
///
/// The view also keeps, for the latest matchmaker generation that a member
/// reported it serves, the ticks since the first such report
/// ([`View::serving_for`]). Item M2 of [`super::rules`] waits on it: a
/// member of a new set activates only when a `Chosen` reaches it, so a
/// member that does not serve a set that serves for a short time is not
/// stuck yet.
///
/// It also keeps, for the latest generation that a member reported it
/// serves or that a member of the set before reported as its recorded
/// successor, the ticks since the first such report ([`View::known_for`]).
/// Item M3 walks its turns on it: a chosen set that no member serves yet
/// still gets each member that lags told in turn.
///
/// It also keeps each node that answered that its store is **lost** (it
/// holds no identity mark: a wiped disk, or a store that refused on
/// damage), with the age of that answer ([`View::observe_lost`]). Such a
/// node never runs under its id again, so rule 7 of [`super::rules`]
/// counts it silent at once, and replaces it first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct View {
    nodes: BTreeMap<NodeId, Aged<NodeFeedback>>,
    /// The nodes that answered that their store is lost, and the age of
    /// the last such answer.
    lost: BTreeMap<NodeId, u64>,
    proxies: BTreeMap<ProxyId, Aged<ProxyFeedback>>,
    matchmakers: BTreeMap<MatchmakerId, Aged<MatchmakerFeedback>>,
    /// The latest generation that a member reported it serves, and the
    /// ticks since the first such report. Empty until one does.
    serving: Option<(MatchmakerGeneration, u64)>,
    /// The latest generation that a member reported it serves or that a
    /// member of the set before reported as its successor, and the ticks
    /// since the first such report. Empty until one does.
    known: Option<(MatchmakerGeneration, u64)>,
}

impl View {
    /// An empty view: a controller that starts or restarts knows nothing.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn new() -> Self {
        let view = Self::default();
        assert!(view.nodes.is_empty(), "a new view knows no node");
        assert!(
            view.matchmakers.is_empty(),
            "a new view knows no matchmaker"
        );
        view
    }

    /// Keep `feedback` as the last of its node, at age 0.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn observe_node(&mut self, feedback: NodeFeedback) {
        let id = feedback.id;
        let before = self.nodes.len();
        self.lost.remove(&id);
        self.nodes.insert(id, Aged { feedback, age: 0 });
        assert!(
            self.nodes.keys().all(|node| !self.lost.contains_key(node)),
            "no node is both lost and holds a feedback"
        );
        assert!(
            self.nodes.len() <= before + 1,
            "a feedback replaces the last of its sender"
        );
        assert!(
            self.nodes.get(&id).is_some_and(|aged| aged.age == 0),
            "a new feedback is fresh"
        );
    }

    /// Keep that node `id` answered that its store is lost, at age 0. Its
    /// last feedback goes: it came from a store that is gone. A later
    /// feedback of the node replaces this answer ([`View::observe_node`]).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn observe_lost(&mut self, id: NodeId) {
        self.nodes.remove(&id);
        self.lost.insert(id, 0);
        assert!(
            self.nodes.keys().all(|node| !self.lost.contains_key(node)),
            "no node is both lost and holds a feedback"
        );
    }

    /// The nodes that answered that their store is lost, each with the age
    /// of its last such answer.
    #[must_use]
    pub fn lost(&self) -> &BTreeMap<NodeId, u64> {
        &self.lost
    }

    /// Keep `feedback` as the last of its proxy leader, at age 0.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn observe_proxy(&mut self, feedback: ProxyFeedback) {
        let id = feedback.id;
        let before = self.proxies.len();
        self.proxies.insert(id, Aged { feedback, age: 0 });
        assert!(
            self.proxies.len() <= before + 1,
            "a feedback replaces the last of its sender"
        );
        assert!(
            self.proxies.get(&id).is_some_and(|aged| aged.age == 0),
            "a new feedback is fresh"
        );
    }

    /// Keep `feedback` as the last of its matchmaker, at age 0.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn observe_matchmaker(&mut self, feedback: MatchmakerFeedback) {
        let id = feedback.id;
        let before = self.matchmakers.len();
        let generation = feedback.set.generation;
        if feedback.active
            && feedback.set.contains(id)
            && self.serving.is_none_or(|(latest, _)| generation > latest)
        {
            self.serving = Some((generation, 0));
        }
        let named = (!feedback.lost && feedback.set.contains(id))
            .then(|| {
                let served = feedback.active.then_some(generation);
                let successor = feedback.successor.as_ref().map(|set| set.generation);
                served.max(successor)
            })
            .flatten();
        if let Some(named) = named
            && self.known.is_none_or(|(latest, _)| named > latest)
        {
            self.known = Some((named, 0));
        }
        self.matchmakers.insert(id, Aged { feedback, age: 0 });
        assert!(
            self.matchmakers.len() <= before + 1,
            "a feedback replaces the last of its sender"
        );
        assert!(
            self.matchmakers.get(&id).is_some_and(|aged| aged.age == 0),
            "a new feedback is fresh"
        );
    }

    /// One tick of the holder: every feedback is one tick older.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn tick(&mut self) {
        let known = (self.nodes.len(), self.proxies.len(), self.matchmakers.len());
        for aged in self.nodes.values_mut() {
            aged.age = aged.age.saturating_add(1);
        }
        for age in self.lost.values_mut() {
            *age = age.saturating_add(1);
        }
        for aged in self.proxies.values_mut() {
            aged.age = aged.age.saturating_add(1);
        }
        for aged in self.matchmakers.values_mut() {
            aged.age = aged.age.saturating_add(1);
        }
        if let Some((_, ticks)) = &mut self.serving {
            *ticks = ticks.saturating_add(1);
        }
        if let Some((_, ticks)) = &mut self.known {
            *ticks = ticks.saturating_add(1);
        }
        assert!(
            known == (self.nodes.len(), self.proxies.len(), self.matchmakers.len()),
            "a tick forgets no feedback"
        );
        assert!(
            self.nodes.values().all(|aged| aged.age > 0),
            "a ticked feedback is no longer new"
        );
    }

    /// The last feedback of each node.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn nodes(&self) -> &BTreeMap<NodeId, Aged<NodeFeedback>> {
        assert!(
            self.nodes.iter().all(|(id, aged)| *id == aged.feedback.id),
            "each feedback is kept under its own sender"
        );
        &self.nodes
    }

    /// The last feedback of each proxy leader.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn proxies(&self) -> &BTreeMap<ProxyId, Aged<ProxyFeedback>> {
        assert!(
            self.proxies
                .iter()
                .all(|(id, aged)| *id == aged.feedback.id),
            "each feedback is kept under its own sender"
        );
        &self.proxies
    }

    /// The ticks since a member first reported that it serves `generation`,
    /// when `generation` is the latest generation that a member reported it
    /// serves; `None` otherwise.
    #[must_use]
    pub fn serving_for(&self, generation: MatchmakerGeneration) -> Option<u64> {
        self.serving
            .filter(|(latest, _)| *latest == generation)
            .map(|(_, ticks)| ticks)
    }

    /// The ticks since a member first reported that it serves
    /// `generation`, or a member of the set before first reported it as its
    /// recorded successor, when `generation` is the latest such generation;
    /// `None` otherwise.
    #[must_use]
    pub fn known_for(&self, generation: MatchmakerGeneration) -> Option<u64> {
        self.known
            .filter(|(latest, _)| *latest == generation)
            .map(|(_, ticks)| ticks)
    }

    /// The last feedback of each matchmaker.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn matchmakers(&self) -> &BTreeMap<MatchmakerId, Aged<MatchmakerFeedback>> {
        assert!(
            self.matchmakers
                .iter()
                .all(|(id, aged)| *id == aged.feedback.id),
            "each feedback is kept under its own sender"
        );
        &self.matchmakers
    }
}
