//! [`MatchQuery`]: what a follower asks the matchmakers outside a campaign.
//! The membership probe, open or closed, the [`RetireCheck`] that rides
//! on a probe's tag, and the clock that asks them again under a leader.

use crate::matchmaking::{MembershipProbe, RetireCheck};
use crate::types::Ballot;

/// The state of the membership probe ([`MembershipProbe`], #173).
#[derive(Clone, Debug, Default)]
enum Probe {
    /// No probe is open, and no closed probe keeps its tag.
    #[default]
    Idle,
    /// The open probe. Boxed: it is rare and the node is held inside the
    /// driver's future.
    Open(Box<MembershipProbe>),
    /// The tag of a probe that closed with its node outside (#278): its late
    /// answers are still folded, so the one holder of a reconfiguration that
    /// a minority registered is heard even when it answers last.
    Closed(Ballot),
}

/// What a follower asks the matchmakers outside a campaign (#173, #278,
/// #1002 (retire fence gaps)).
///
/// A probe is open or closed, never both. One retirement check rides on it
/// at most. Volatile; idle on plain Multi-Paxos, always.
#[derive(Clone, Debug, Default)]
pub(super) struct MatchQuery {
    probe: Probe,
    check: Option<RetireCheck>,
    /// Ticks since the query was last asked while the node follows a
    /// leader: the leader's beats hold the election clock, so this is the
    /// query's own re-ask cadence (`ColocatedNode::tick_probe`).
    elapsed: u64,
}

impl MatchQuery {
    /// The open probe.
    pub(super) fn open(&self) -> Option<&MembershipProbe> {
        match &self.probe {
            Probe::Open(probe) => Some(probe),
            Probe::Idle | Probe::Closed(_) => None,
        }
    }

    /// The open probe, to fold an answer.
    pub(super) fn open_mut(&mut self) -> Option<&mut MembershipProbe> {
        match &mut self.probe {
            Probe::Open(probe) => Some(probe),
            Probe::Idle | Probe::Closed(_) => None,
        }
    }

    /// Whether a probe is open.
    pub(super) fn is_open(&self) -> bool {
        matches!(self.probe, Probe::Open(_))
    }

    /// The tag of the open probe.
    pub(super) fn open_tag(&self) -> Option<Ballot> {
        self.open().map(MembershipProbe::ballot)
    }

    /// The tag of a probe that closed with its node outside.
    pub(super) fn closed_tag(&self) -> Option<Ballot> {
        match self.probe {
            Probe::Closed(tag) => Some(tag),
            Probe::Idle | Probe::Open(_) => None,
        }
    }

    /// Open `probe`. A fresh probe supersedes the closed one's late answers
    /// (#278).
    pub(super) fn start(&mut self, probe: MembershipProbe) {
        self.probe = Probe::Open(Box::new(probe));
    }

    /// End the open probe with nothing kept. A closed probe's tag stays.
    pub(super) fn end_open(&mut self) {
        if self.is_open() {
            self.probe = Probe::Idle;
        }
    }

    /// The open probe closed with its node outside: keep its tag for the
    /// late answers.
    pub(super) fn close_outside(&mut self, tag: Ballot) {
        self.probe = Probe::Closed(tag);
    }

    /// Forget the probe, open or closed, and a retirement check: the belief
    /// moved, or a campaign opened.
    pub(super) fn forget(&mut self) {
        self.probe = Probe::Idle;
        self.drop_retire();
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

    /// End an open retirement check.
    pub(super) fn drop_retire(&mut self) {
        self.check = None;
    }

    /// Restart the re-ask clock.
    pub(super) fn reset_clock(&mut self) {
        self.elapsed = 0;
    }

    /// Advance the re-ask clock by one tick: whether `timeout` ticks passed
    /// since the query was last asked, which restarts the clock. A zero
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
    use crate::membership::{AcceptorConfig, MatchmakerGeneration, QuorumSystem};
    use crate::types::NodeId;

    fn tag(round: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(1),
        }
    }

    fn probe(round: u64) -> MembershipProbe {
        MembershipProbe::new(
            tag(round),
            AcceptorConfig::new(vec![NodeId(1)], QuorumSystem::Majority),
        )
    }

    #[test]
    fn a_probe_is_open_or_closed_never_both() {
        let mut query = MatchQuery::default();
        query.close_outside(tag(2));
        assert_eq!(query.closed_tag(), Some(tag(2)));
        query.start(probe(3));
        assert_eq!(query.open_tag(), Some(tag(3)));
        assert_eq!(
            query.closed_tag(),
            None,
            "a fresh probe drops the closed tag"
        );
        query.end_open();
        assert!(!query.is_open());
        query.close_outside(tag(3));
        query.end_open();
        assert_eq!(
            query.closed_tag(),
            Some(tag(3)),
            "ending no open probe keeps the closed tag"
        );
    }

    #[test]
    fn forgetting_the_probe_drops_a_retirement_check() {
        let generation = MatchmakerGeneration(0);
        let mut query = MatchQuery::default();
        query.start(probe(4));
        query.set_check(Some(RetireCheck::retire(tag(4), tag(2), generation)));
        assert!(query.retire().is_some());
        query.forget();
        assert!(!query.is_open());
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
