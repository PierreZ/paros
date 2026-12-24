//! The node's **feedback** ([`NodeFeedback`]): one snapshot of what it
//! believes and what it concluded, for a driver or a journal controller
//! (#1564 (journal controller, version 1)). Read-only: every field comes
//! from an accessor of the node.

use crate::contract::feedback::{LeaderFeedback, NodeFeedback};

use super::{ColocatedNode, NodeRole};

impl ColocatedNode {
    /// What this node reports about itself, as plain data
    /// ([`crate::contract::feedback`]). Not durable, and in no order with
    /// the messages of a `Ready`: a driver reads it at its own pace.
    ///
    /// ```
    /// use paros_consensus::contract::MemStorage;
    /// use paros_consensus::journal::JournalId;
    /// use paros_consensus::{ColocatedNode, Config, Limits, NodeId};
    ///
    /// let ids = [NodeId(1), NodeId(2), NodeId(3)];
    /// let disk = MemStorage::new(Config::new(ids[0], JournalId::UNSET).with_peers(ids));
    /// let node = ColocatedNode::new(&disk, Limits::DEFAULT);
    /// let feedback = node.feedback();
    /// assert_eq!(feedback.id, NodeId(1));
    /// assert!(feedback.leading.is_none(), "a fresh node does not lead");
    /// ```
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn feedback(&self) -> NodeFeedback {
        let retirement_unchecked = self
            .gc_floor_heard()
            .filter(|floor| !self.may_retire(*floor) && self.retirement_unchecked(*floor));
        let feedback = NodeFeedback {
            id: self.config.id,
            ballot: self.ballot(),
            acceptors: self.acceptors().clone(),
            since: self.acceptors_since(),
            next_member: self.campaign_config().contains(self.config.id),
            pool: self.pool().to_vec(),
            campaign: self.campaign_config(),
            campaign_bound: self.campaign_bound(),
            retire_mark: self.retire_mark(),
            retirement_unchecked,
            matchmakers: self.matchmakers.as_ref().map(|set| set.generation),
            leading: self.leader_feedback(),
        };
        assert!(
            feedback.matchmakers.is_some() == self.config.has_matchmakers(),
            "only a deployment with matchmakers reports a matchmaker generation"
        );
        assert!(
            feedback.leading.is_some() == (self.role == NodeRole::Leader),
            "only a leader reports a leadership"
        );
        assert!(
            feedback.acceptors.is_drawn_from(&feedback.pool),
            "a reported configuration is drawn from the reported pool"
        );
        feedback
    }

    /// The part of the feedback that only a leader has.
    fn leader_feedback(&self) -> Option<LeaderFeedback> {
        let (prior, current) = self.configs_in_force()?;
        let prior_cut = prior.len().saturating_sub(self.limits.registry_page);
        let prior: Vec<_> = prior.into_iter().skip(prior_cut).cloned().collect();
        assert!(
            prior.iter().all(|c| c != current),
            "the configuration in force is never its own prior"
        );
        assert!(
            prior.len() <= self.limits.registry_page,
            "a feedback reports at most a registry page of prior configurations"
        );
        assert!(
            prior_cut == 0 || prior.len() == self.limits.registry_page,
            "a feedback cuts only the configurations past a full page"
        );
        let missed = self.missed_windows();
        assert!(
            missed.iter().all(|(id, _)| current.contains(*id)),
            "a leader counts missed windows of its members only"
        );
        Some(LeaderFeedback {
            settled: self.is_settled(),
            prior,
            prior_cut,
            gc_effective: self.gc_effective().map(|(floor, _)| floor),
            missed,
        })
    }
}
