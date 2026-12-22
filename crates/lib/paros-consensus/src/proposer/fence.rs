//! The fence Phase 1 of a leader's move (MMP §4.4 with the quorum reads of
//! Compartmentalized Paxos §3.4).
//!
//! A leader at `b` that moves to `C_new` at the next step `b + 1` runs no
//! Phase 1 for its values: no ballot lies between `b` and `b + 1`. But a
//! leaderless read asks a Phase-1 quorum of the configuration of its read
//! basis, and a member of an old configuration that never heard of `b + 1`
//! answers a read on the old basis as if nothing was chosen above it. So the
//! leader still asks each prior configuration of `b + 1` to promise `b + 1`
//! (the **fence Phase 1**), and decides no slot at `b + 1` before each of
//! them did (the **decision hold**): a read that returns a slot of `b + 1`
//! then comes after the fence, and a later read on an old basis meets a
//! member that promised `b + 1` and ends. `301b57d:specs/tla/zero-stall/` checks the
//! rule (`Hold`, `ReadHold = "prefix"`), with the controls that fail without
//! it.
//!
//! The fence keeps no vote: the Phase 1 of `b` already reported every vote
//! below `b`, and the leader made every vote of `b` itself. It counts only
//! who promised.

use std::collections::BTreeSet;

use crate::membership::AcceptorConfig;
use crate::types::{Ballot, Slot};

/// The open fence Phase 1 of a move: the prior configurations of the new
/// ballot that still need a promise of it, and who promised.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fence<Id> {
    /// The ballot of the move, `b + 1`.
    ballot: Ballot,
    /// The slot its `Prepare` asks from: the allocator frontier at the
    /// switch.
    from: Slot,
    /// The prior configurations of `ballot` other than its own: each needs a
    /// Phase-1 seal (a Phase-1 quorum, and one member of each row of a full
    /// grid) of promises at `ballot`. A row of the ballot's own
    /// configuration meets each column that chooses at `ballot`, so it needs
    /// none (the rule `Seal = "others"` of `301b57d:specs/tla/reads/`).
    prior: Vec<AcceptorConfig<Id>>,
    /// The acceptors that promised `ballot`.
    promised: BTreeSet<Id>,
}

impl<Id: Copy + Ord> Fence<Id> {
    /// Whether the fence asks `id`: a member of a prior configuration.
    #[must_use]
    pub(crate) fn asks(&self, id: Id) -> bool {
        self.prior.iter().any(|c| c.contains(id))
    }

    /// Open the fence of `ballot` over the configurations of `prior` other
    /// than `own`, with the promise of `me` when it is an acceptor. `None`
    /// when no configuration needs a promise: the fence is covered at once.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn open(
        ballot: Ballot,
        from: Slot,
        own: &AcceptorConfig<Id>,
        prior: &[AcceptorConfig<Id>],
        me: Option<Id>,
    ) -> Option<Self> {
        let mut others: Vec<AcceptorConfig<Id>> = Vec::new();
        for config in prior {
            if config != own && !others.contains(config) {
                others.push(config.clone());
            }
        }
        // The leader's own promise counts where it is a member.
        let promised = me
            .filter(|id| others.iter().any(|c| c.contains(*id)))
            .into_iter()
            .collect();
        let fence = Self {
            ballot,
            from,
            prior: others,
            promised,
        };
        assert!(
            fence.prior.iter().all(|c| c != own),
            "the fence never asks the ballot's own configuration"
        );
        (!fence.covered()).then_some(fence)
    }

    /// The ballot of the move and the slot its `Prepare` asks from.
    #[must_use]
    pub(crate) fn prepare(&self) -> (Ballot, Slot) {
        (self.ballot, self.from)
    }

    /// The acceptors the fence asks: every member of a prior configuration
    /// that did not promise yet.
    #[must_use]
    pub(crate) fn targets(&self) -> BTreeSet<Id> {
        self.prior
            .iter()
            .flat_map(|c| c.members().iter().copied())
            .filter(|id| !self.promised.contains(id))
            .collect()
    }

    /// Count the promise of `from` at `ballot`. Returns whether it counted:
    /// a promise of another ballot, or of an acceptor in no prior
    /// configuration, or one already counted, is ignored (wire input).
    ///
    /// # Panics
    ///
    /// If an assertion on its own postconditions fails: a programmer error,
    /// never an operating condition.
    pub(crate) fn fold(&mut self, from: Id, ballot: Ballot) -> bool {
        if ballot != self.ballot || !self.prior.iter().any(|c| c.contains(from)) {
            return false;
        }
        let fresh = self.promised.insert(from);
        assert!(
            self.promised.contains(&from),
            "a counted promise stays counted"
        );
        fresh
    }

    /// Whether every prior configuration holds a Phase-1 seal of promises.
    #[must_use]
    pub(crate) fn covered(&self) -> bool {
        self.prior.iter().all(|c| c.has_phase1_seal(&self.promised))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::QuorumSystem;
    use crate::types::NodeId;

    fn cfg(ids: &[u64]) -> AcceptorConfig<NodeId> {
        AcceptorConfig::new(
            ids.iter().copied().map(NodeId).collect(),
            QuorumSystem::Majority,
        )
    }

    fn ballot() -> Ballot {
        Ballot::new(1, NodeId(0)).next_step()
    }

    #[test]
    fn a_move_with_no_other_prior_configuration_needs_no_fence() {
        let own = cfg(&[0, 1, 2]);
        assert_eq!(
            Fence::open(
                ballot(),
                Slot(0),
                &own,
                std::slice::from_ref(&own),
                Some(NodeId(0))
            ),
            None
        );
        assert_eq!(Fence::open(ballot(), Slot(0), &own, &[], None), None);
    }

    #[test]
    fn the_fence_is_covered_by_a_quorum_of_each_prior_configuration() {
        let own = cfg(&[0, 3, 4]);
        let old = cfg(&[0, 1, 2]);
        let older = cfg(&[1, 2, 5]);
        let mut fence = Fence::open(
            ballot(),
            Slot(0),
            &own,
            &[old.clone(), older, own.clone()],
            Some(NodeId(0)),
        )
        .expect("two prior configurations need promises");
        assert_eq!(
            fence.targets(),
            [1, 2, 5].into_iter().map(NodeId).collect::<BTreeSet<_>>()
        );
        assert!(
            !fence.fold(NodeId(3), ballot()),
            "3 is in no prior configuration"
        );
        assert!(
            !fence.fold(NodeId(1), ballot().next_step()),
            "another ballot"
        );
        assert!(fence.fold(NodeId(1), ballot()));
        assert!(!fence.fold(NodeId(1), ballot()), "counted once");
        // {0, 1} is a quorum of the old configuration, {1} is none of the
        // older one.
        assert!(!fence.covered());
        assert!(fence.fold(NodeId(5), ballot()));
        assert!(fence.covered());
        assert_eq!(fence.targets(), [NodeId(2)].into_iter().collect());
    }

    #[test]
    fn a_full_grid_needs_a_promise_in_each_row() {
        let grid = |ids: &[u64]| {
            AcceptorConfig::new(
                ids.iter().copied().map(NodeId).collect(),
                QuorumSystem::grid(2, 2),
            )
        };
        let own = grid(&[0, 1, 2, 4]);
        let old = grid(&[0, 1, 2, 3]);
        let mut fence = Fence::open(ballot(), Slot(0), &own, &[old], Some(NodeId(0)))
            .expect("the old grid needs a seal");
        // {0, 1} is the row 0 of the old grid, a Phase-1 quorum, but no seal.
        assert!(fence.fold(NodeId(1), ballot()));
        assert!(!fence.covered());
        assert!(fence.fold(NodeId(2), ballot()));
        assert!(fence.covered());
    }
}
