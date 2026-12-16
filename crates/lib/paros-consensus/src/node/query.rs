//! [`MatchQuery`]: what a follower asks the matchmakers outside a campaign.
//! The [`RetireCheck`] and the clock that asks it again under a leader.

use crate::matchmaking::RetireCheck;

/// What a follower asks the matchmakers outside a campaign (#1002 (retire
/// fence gaps)): at most one retirement check, on a tag of its own.
///
/// Volatile; idle on plain Multi-Paxos, always.
#[derive(Clone, Debug, Default)]
pub(super) struct MatchQuery {
    check: Option<RetireCheck>,
    /// Ticks since the check was last asked while the node follows a
    /// leader: the leader's beats hold the election clock, so this is the
    /// check's own re-ask cadence (`ColocatedNode::tick_check`).
    elapsed: u64,
}

impl MatchQuery {
    /// Forget a retirement check: the belief moved, or a campaign opened.
    pub(super) fn forget(&mut self) {
        self.check = None;
    }

    /// The check, to fold an answer.
    pub(super) fn check_mut(&mut self) -> Option<&mut RetireCheck> {
        self.check.as_mut()
    }

    /// The open retirement check.
    pub(super) fn retire(&self) -> Option<&RetireCheck> {
        self.check.as_ref()
    }

    /// Replace the check.
    pub(super) fn set_check(&mut self, check: Option<RetireCheck>) {
        self.check = check;
    }

    /// Restart the re-ask clock.
    pub(super) fn reset_clock(&mut self) {
        self.elapsed = 0;
    }

    /// Advance the re-ask clock by one tick: whether `timeout` ticks passed
    /// since the check was last asked, which restarts the clock. A zero
    /// timeout never fires.
    pub(super) fn tick_clock(&mut self, timeout: u64) -> bool {
        self.elapsed = self.elapsed.saturating_add(1);
        let fired = timeout != 0 && self.elapsed >= timeout;
        if fired {
            self.elapsed = 0;
        }
        fired
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::MatchmakerGeneration;
    use crate::types::{Ballot, NodeId};

    fn tag(round: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(1),
            step: 0,
        }
    }

    #[test]
    fn forgetting_drops_a_retirement_check() {
        let generation = MatchmakerGeneration(0);
        let mut query = MatchQuery::default();
        query.set_check(Some(RetireCheck::retire(tag(4), tag(2), generation)));
        assert!(query.retire().is_some());
        query.forget();
        assert!(query.retire().is_none(), "a moved belief ends the check");
    }

    #[test]
    fn the_clock_fires_once_per_timeout_and_never_at_zero() {
        let mut query = MatchQuery::default();
        assert!(!query.tick_clock(2));
        assert!(query.tick_clock(2));
        assert!(!query.tick_clock(2), "a fired clock restarts");
        query.reset_clock();
        assert!(!query.tick_clock(2));
        assert!(
            (0..10).all(|_| !query.tick_clock(0)),
            "a zero timeout never fires"
        );
    }
}
