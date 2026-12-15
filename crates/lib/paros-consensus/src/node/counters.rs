//! The node's **observability counters**: [`NodeCounters`], the one struct
//! the node counts in and [`ColocatedNode::counters`] hands out.

use super::ColocatedNode;

/// The repair counters ([`NodeCounters::repair`]): monotone per
/// incarnation, observability only.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepairCounters {
    /// Faulty records repaired in place.
    pub repaired: u64,
    /// Blocked slots resolved as Case 1 (re-proposed from a straggler's
    /// `have`) after the election closed.
    pub case1: u64,
    /// Blocked slots resolved as Case 2 (a full Q1 of `none` assembled from
    /// stragglers; decided `Noop`).
    pub case2: u64,
    /// Recovery-timeout step-downs: a leader resigning because it could not
    /// finish repairing its blocked slots.
    pub step_downs: u64,
}

/// The campaign-membership counters ([`NodeCounters::membership`],
/// #122): monotone per incarnation, observability only.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MembershipCounters {
    /// Leaderships resigned once this node's own reconfiguration removed it
    /// from the acceptor set.
    pub step_downs: u64,
    /// Quorum reads not opened for want of a read basis (#260): no won
    /// leadership heard this incarnation, or the node's belief bound above
    /// its basis.
    pub reads_without_basis: u64,
}

/// Every observability counter of a node, in one read
/// ([`ColocatedNode::counters`]): monotone per incarnation unless a field
/// says otherwise, read by the driver's audit report and by the examples,
/// and never a decision.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeCounters {
    /// The repair counters (Stage 8).
    pub repair: RepairCounters,
    /// The campaign-membership counters (#122, #260).
    pub membership: MembershipCounters,
    /// Undecided holes filled with a [`crate::journal::Control::Noop`] when this node won
    /// its *current* leadership: 0 on a node that has never led, and re-set
    /// at each election it wins.
    pub election_gap_fills: u64,
    /// Slots this node, as a settled leader, filled with a
    /// [`crate::journal::Control::Noop`] because a pre-read reported a vote watermark at or
    /// past its allocator frontier.
    pub watermark_fills: u64,
    /// `CheckQuorum` step-downs (#95): full election-timeout windows
    /// without an ack quorum.
    pub quorum_lost_step_downs: u64,
    /// `CheckQuorum` windows held: full election-timeout windows this node,
    /// as Leader, closed with an ack quorum. A leadership that held one has
    /// peers that followed it for an election timeout, a settlement the
    /// driver's election backoff reads.
    pub quorum_windows_held: u64,
    /// Election timeouts that re-sent an open matchmaking phase's requests
    /// instead of abandoning the campaign (#120).
    pub matchmaking_timeouts: u64,
    /// The blocked slots the leader's open repair probe still holds (0 when
    /// no probe is open). A gauge, not monotone.
    pub blocked_repairs: usize,
    /// Ticks this node took as a non-leader with an election timeout of
    /// zero: [`ColocatedNode::set_election_timeout`] not called yet on this
    /// incarnation, or called with `0`. Such a node never campaigns by
    /// itself: only [`ColocatedNode::campaign`] makes it a candidate. A
    /// leader with a timeout of zero runs no `CheckQuorum` either, so it
    /// never steps down by itself; this count does not see that case. A
    /// driver that forgets the timeout sees this count grow; a test that
    /// elects by hand with no clock may ignore it.
    pub ticks_without_election_timeout: u64,
    /// `Recover`s this node sent as a learner whose log stalled under a
    /// leader it follows (`node/recover.rs`).
    pub recovers_sent: u64,
    /// New rounds this node opened as a leader on a stalled log: its own,
    /// or a learner's `Recover` (`node/recover.rs`).
    pub recover_rounds: u64,
}

impl ColocatedNode {
    /// Every observability counter this incarnation, in one read, for the
    /// driver's audit report. The node counts in this struct itself; only
    /// the two values that another role owns are filled here: the records
    /// the acceptor repaired and the gauge of the blocked repairs.
    #[must_use]
    pub fn counters(&self) -> NodeCounters {
        let mut counters = self.counters;
        counters.repair.repaired = self.acceptor.faulty_repaired();
        counters.blocked_repairs = self.proposer.probe().map_or(0, |p| p.blocked().len());
        counters
    }
}
