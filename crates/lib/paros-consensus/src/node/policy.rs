//! The node's **driver-policy** methods: the moves a driver makes on its
//! own clock or judgement (advance a recovery, step down, campaign above a
//! ballot, the election timeout, a grown pool). Each one has
//! an honest contract and decides nothing the protocol needs.

use super::{Ballot, ColocatedNode, MatchmakerId, NodeId, NodeRole};

impl ColocatedNode {
    /// Advance the next bounded page of deferred chosen-prefix application or
    /// inherited leader-recovery rounds after the caller has fully processed
    /// the previous [`crate::Ready`] batch. A no-op when neither continuation exists.
    ///
    /// Drivers call this after persistence, sends, and application complete;
    /// keeping it separate from [`Ready::advance`](crate::Ready::advance)
    /// prevents a single-node recovery from advancing the in-memory chosen
    /// prefix ahead of the batch the driver is still persisting.
    ///
    /// # Panics
    ///
    /// If an internal role/recovery invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0)))]
    pub fn advance_recovery(&mut self) {
        self.assert_landed();
        let marks = self.durable_marks();
        let writes_before = self.pending_writes.len();
        self.advance_chosen_index();
        if self.pending_writes.len() != writes_before {
            self.assert_marks_monotone(marks);
            self.assert_invariants();
            return;
        }
        self.pump_leader_recovery();
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// Voluntarily resign the leadership: Leader → Follower, keeping every
    /// durable commitment (the promised ballot and the accepted log are
    /// untouched) and dropping only the volatile leadership state — the in-flight
    /// Phase-2 `proposer` map and the standing authority. A no-op on a
    /// node that is not the leader.
    ///
    /// A legitimate operational primitive: a node may want to hand leadership on
    /// before a planned restart or a rebalance (etcd-raft exposes the same idea as
    /// leadership transfer), and stepping down is always sound — Paxos never
    /// requires a leader to *stay* one. The slots the resigning leader was still
    /// re-proposing are simply undecided; the next leader recovers them from its
    /// promise quorum, or fills the ones the quorum never saw with a
    /// [`crate::journal::Command::Noop`].
    ///
    /// In the deterministic simulation this is the decision that makes an
    /// undecided slot wait for the next leader: the hole a lost `Accept`
    /// leaves behind heals by a new round of the leader that holds it
    /// (`node/recover.rs`), and after a step-down by the next leader's
    /// Phase 1 and gap fill (#54); the leadership churn it creates is what
    /// #67's arc needs.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0)))]
    pub fn step_down(&mut self) {
        self.assert_landed();
        if self.role != NodeRole::Leader {
            return;
        }
        let marks = self.durable_marks();
        self.become_follower(None);
        // Stepping down keeps every durable commitment and drops every
        // volatile leadership tally.
        assert!(
            self.proposer.authority().fence().is_none(),
            "a resigned leader holds no fence"
        );
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// Campaign now, as if the election clock had just run out:
    /// [`ColocatedNode::campaign_above`] with nothing seen. A driver calls it
    /// to start the first election of a journal, and a test or an example calls
    /// it to elect a node without a clock. A no-op on the leader.
    ///
    /// Always sound, as `campaign_above` is: a campaign costs availability
    /// only.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    pub fn campaign(&mut self) {
        self.assert_landed();
        self.campaign_above(Ballot::zero());
    }

    /// Campaign now, strictly above `seen`, as if the election clock had
    /// just run out: a follower or a candidate opens a fresh campaign (the
    /// same path a timeout takes) at a round above `seen.round`. A no-op on
    /// the leader, on a campaign that still waits on its matchmakers (its
    /// ballot is already promised) and on a node whose retirement check is
    /// open while its campaign configuration leaves it out (the check is
    /// asked again).
    ///
    /// Always sound: any node may campaign at any time, at any fresh round,
    /// and a campaign costs availability only. Paxos safety never depends on
    /// who campaigns or when. `seen` only raises the volatile round floor, as
    /// a matchmaker's `Stale` refusal does. The driver calls it for an
    /// acceptor about to overwrite a value it accepted with a different one
    /// at `seen` (#376): the campaign promises above the overwriting
    /// `Accept`, so that `Accept` is refused, and its Phase 1 reads both
    /// values for the slot, where P2c keeps the higher ballot.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, round = seen.round)))]
    pub fn campaign_above(&mut self, seen: Ballot) {
        self.assert_landed();
        if self.role == NodeRole::Leader || self.matchmaking.is_some() {
            return;
        }
        let marks = self.durable_marks();
        let ballot = self.ballot;
        let promised = self.acceptor.promised();
        self.round_floor = self.round_floor.max(seen.round);
        // The timeout's own bookkeeping: the clock restarts and the driver
        // draws the next timeout.
        self.election_elapsed = 0;
        self.needs_election_timeout = true;
        self.on_check_leader();
        assert!(
            self.ballot >= ballot,
            "a campaign never lowers the operating ballot"
        );
        assert!(
            self.acceptor.promised() >= promised,
            "a campaign never lowers the promise"
        );
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// The driver supplies a randomized election timeout (in ticks, with
    /// jitter from the driver's own random source). Clears the [`ColocatedNode::needs_election_timeout`]
    /// flag.
    ///
    /// The timeout is not only the wait for a leader. A leader waits that long
    /// for a stalled slot, an open move and a quorum of beats, and three times
    /// that long for a repair. So a driver that gives some nodes a longer wait
    /// for a leader gives them the usual one while they lead.
    ///
    /// It stays above the round trip of this node to the others, also while it
    /// leads. With a shorter one, a slot that is on its way looks stalled, so the
    /// node campaigns against itself and against each leader (L32 of
    /// `docs/design/known-limits.md`).
    ///
    /// # Panics
    ///
    /// If a batch is still in flight, or an internal invariant is broken: a
    /// programmer error.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, ticks)))]
    pub fn set_election_timeout(&mut self, ticks: u64) {
        self.assert_landed();
        self.election_timeout = ticks;
        self.needs_election_timeout = false;
        self.assert_invariants();
    }

    /// Admit `nodes` to the addressable pool (#189): a node registered with
    /// the deployment at runtime becomes one this node follows, counts and
    /// answers — a configuration may name it, a reconfiguration may pull it
    /// in. **Grow-only**: a node leaves no pool here (a retired node is kept
    /// out by the caller, who stops talking to it; a configuration that
    /// still names it must stay one this node can run). Pure hygiene: it
    /// emits nothing. Refused — `false`, nothing moves — on a deployment
    /// without matchmakers: plain Multi-Paxos never reconfigures, so a node
    /// admitted to its pool could never be named by a configuration, and its
    /// learner traffic stays exactly today's. Returns whether the pool grew.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, nodes = nodes.len())))]
    pub fn extend_pool(&mut self, nodes: &[NodeId]) -> bool {
        self.assert_landed();
        if !self.config.has_matchmakers() {
            return false;
        }
        let before = self.pool.len();
        self.pool.extend_from_slice(nodes);
        self.pool.sort_unstable();
        self.pool.dedup();
        let grew = self.pool.len() > before;
        self.assert_invariants();
        grew
    }

    /// Admit `matchmakers` to the matchmaker pool (#501 (matchmaker sets
    /// off the founders)): a machine registered with the deployment at
    /// runtime may host a matchmaker of a later generation, so a set that
    /// names it is one this node can learn. **Grow-only**, like
    /// [`ColocatedNode::extend_pool`]. Refused (`false`, nothing moves) on
    /// a deployment without matchmakers: plain Multi-Paxos has no set to
    /// learn. Pure hygiene: it emits nothing. Returns whether the pool
    /// grew.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, matchmakers = matchmakers.len())))]
    pub fn extend_matchmaker_pool(&mut self, matchmakers: &[MatchmakerId]) -> bool {
        self.assert_landed();
        if !self.config.has_matchmakers() {
            return false;
        }
        let before = self.matchmaker_pool.len();
        self.matchmaker_pool.extend_from_slice(matchmakers);
        self.matchmaker_pool.sort_unstable();
        self.matchmaker_pool.dedup();
        let grew = self.matchmaker_pool.len() > before;
        self.assert_invariants();
        grew
    }
}
