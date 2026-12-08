//! The node's **driver-policy** methods: the moves a driver makes on its
//! own clock or judgement (re-send, take back a delegated round, step down,
//! campaign above a ballot, the election timeout, a grown pool). Each one has
//! an honest contract and decides nothing the protocol needs.

use super::{
    Ballot, ColocatedNode, MatchmakerId, NodeId, NodeRole, ProxyId, QuorumSystem, Round, Slot,
};
use crate::contract::limits::COLUMN_MOVE_RESENDS;

impl ColocatedNode {
    /// Re-broadcast a fair bounded page of this leader's in-flight `Accept`
    /// rounds. A no-op on a node that is not the leader, and on a leader with
    /// nothing pending.
    ///
    /// **The driver is expected to call this on each heartbeat beat**, right after
    /// [`ColocatedNode::tick`] — that is what lets a peer that lost the original
    /// `Accept` (or was down when it went out) catch up without waiting for an
    /// election.
    ///
    /// **Skipping a call is always safe.** Re-sending is pure optimization:
    /// nothing in Paxos safety depends on it, because the round's first broadcast
    /// already went out and a round that never gathers a quorum is simply
    /// *undecided*, which is a state the protocol is built to survive. A skipped
    /// round stalls until a later call re-sends it, or until an election recovers
    /// it. That is precisely why this is a *method* rather than something `tick`
    /// does implicitly: the decision to skip is the one whose rare omission makes
    /// the #54 election hole reachable — an undecided slot sitting *below* a
    /// decided one, which no environmental fault can produce on its own (a
    /// partition takes slots away in contiguous runs, never one here and one
    /// there) and which the `Control::Noop` gap fill exists to close. The
    /// deterministic simulation drives exactly that by skipping calls; production
    /// never skips.
    ///
    /// **A delegated round is re-delegated** (#142): its re-send goes to
    /// the proxy it was handed to, whose re-fan-out is P2b-idempotent, and
    /// the round counts the re-delegation so a proxy that never answers
    /// becomes visible ([`ColocatedNode::take_back_delegated`]).
    ///
    /// **A round that waits too long for its column moves to the next one**
    /// (Compartmentalized Paxos §3.2: Phase 2 goes to "an arbitrary column").
    /// On a grid one dead acceptor stops its column, so a colocated round
    /// re-sent [`COLUMN_MOVE_RESENDS`] times without a decision moves to
    /// column `(c + 1) % cols`: the same slot, ballot and command, its tally
    /// started again in the new column. Each move doubles the wait before
    /// the next one ([`COLUMN_MOVE_BACKOFF_CAP`]), so a round whose columns
    /// are all slow stops moving once the wait outlasts the delay. The move
    /// is always safe: inside one ballot a slot has one value, so the votes
    /// left in the old column are harmless; every Phase-1 quorum meets every
    /// column, so a later election finds the value or proves it was not
    /// chosen. Slots are independent, so the new column needs no backfill.
    /// A delegated round does not move: its votes are the proxy's, and the
    /// leader takes it back first ([`ColocatedNode::take_back_delegated`]).
    /// `specs/tla/grid-move/` checks that the rule ends a slot with any one
    /// acceptor down, and its controls that a rule that skips a column does
    /// not.
    ///
    /// [`COLUMN_MOVE_RESENDS`]: crate::contract::limits::COLUMN_MOVE_RESENDS
    /// [`COLUMN_MOVE_BACKOFF_CAP`]: crate::contract::limits::COLUMN_MOVE_BACKOFF_CAP
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0)))]
    pub fn resend_pending(&mut self) {
        self.assert_landed();
        if self.role != NodeRole::Leader {
            return;
        }
        let marks = self.durable_marks();
        let pending = self
            .proposer
            .rounds_mut()
            .resend_page(self.limits.resend_page);
        // A re-send carries the leadership's own rounds, nothing else.
        assert!(
            pending.iter().all(|accept| accept.ballot == self.ballot),
            "a re-sent Accept runs at the leader's ballot"
        );
        for accept in pending {
            // The same column the round was opened against: a re-send never
            // widens a grid round to another column — and the same proxy.
            self.send_accept(
                accept.slot,
                accept.ballot,
                accept.command,
                accept.column,
                accept.proxy,
            );
        }
        self.move_stalled_rounds();
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// Move each colocated grid round that waited out its budget in its
    /// column to the next column (see [`ColocatedNode::resend_pending`]).
    fn move_stalled_rounds(&mut self) {
        let QuorumSystem::Grid { cols, .. } = self.belief.config().quorum_system() else {
            return;
        };
        for slot in self
            .proposer
            .rounds()
            .stalled_in_column(COLUMN_MOVE_RESENDS)
        {
            let Some(column) = self
                .proposer
                .rounds()
                .by_slot()
                .get(&slot)
                .and_then(Round::column)
            else {
                continue;
            };
            assert!(column < cols, "a round runs in a column of the grid");
            let next = (column + 1) % cols;
            let moved = self.move_round_to(slot, next);
            // A grid has two columns or more, so the next one is another.
            assert!(moved, "a stalled colocated round moves to the next column");
            if let Some(round) = self.proposer.rounds().by_slot().get(&slot) {
                assert!(
                    round.column() == Some(next),
                    "a moved round runs in its new column"
                );
            }
        }
    }

    /// **Take back** every delegated round re-delegated at least
    /// `after_resends` times without the proxy's `Commit` arriving, and run
    /// each colocated from here on (#142). A no-op on a node that is not
    /// the leader, on a deployment without proxies, and while every
    /// delegated round is young.
    ///
    /// **The driver is expected to call this each beat**, right after
    /// [`ColocatedNode::resend_pending`], with its own budget: how many
    /// re-delegations a proxy may swallow is driver policy (a tunable, born
    /// buggified), not a constant of the state machine, exactly as the
    /// repair budget is. Liveness under a dead proxy is the leader's, and
    /// this is the whole of it: the fallback is always today's colocated
    /// Phase 2. **Skipping a call is always safe** — a delegated round
    /// nobody takes back is simply undecided until its proxy answers or the
    /// next leadership recovers it — and so is taking a round back early:
    /// the proxy may still decide it behind this call, and two fan-outs of
    /// one `(slot, ballot, command)` are P2b-idempotent, so the two
    /// verdicts can only agree.
    ///
    /// Returns the rounds it took back, each with the proxy it was
    /// delegated to — what a driver reports and an oracle counts; empty
    /// whenever the call was a no-op.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, after_resends)))]
    pub fn take_back_delegated(&mut self, after_resends: u64) -> Vec<(Slot, ProxyId)> {
        self.assert_landed();
        if self.role != NodeRole::Leader {
            return Vec::new();
        }
        let marks = self.durable_marks();
        let mut taken = Vec::new();
        for slot in self.proposer.rounds().stalled_delegations(after_resends) {
            if let Some(proxy) = self
                .proposer
                .rounds()
                .by_slot()
                .get(&slot)
                .and_then(Round::proxy)
            {
                self.take_back(slot);
                taken.push((slot, proxy));
            }
        }
        // A round taken back is colocated (or already decided and closed).
        assert!(
            taken.iter().all(|(slot, _)| self
                .proposer
                .rounds()
                .by_slot()
                .get(slot)
                .is_none_or(|r| r.proxy().is_none())),
            "a round taken back runs colocated"
        );
        assert!(
            taken
                .iter()
                .all(|(_, proxy)| proxy.is_in(self.belief.config().proxy_count())),
            "a round was delegated only to a deployed proxy"
        );
        // Read from the rounds, apart from `stalled_delegations` (#269): no
        // delegation past the budget stays with its proxy.
        assert!(
            self.proposer
                .rounds()
                .by_slot()
                .values()
                .all(|r| r.proxy().is_none() || r.resends() < after_resends),
            "no delegation past the take-back budget stays delegated"
        );
        self.assert_marks_monotone(marks);
        self.assert_invariants();
        taken
    }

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
    /// [`crate::journal::Control::Noop`].
    ///
    /// In the deterministic simulation this is the decision that makes an
    /// undecided slot **permanent**: the hole a skipped
    /// [`resend_pending`](ColocatedNode::resend_pending) leaves behind heals for as long
    /// as its holder keeps re-proposing it, and stops healing the moment that node
    /// stops being leader (#54) — and the leadership churn it creates is what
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
    /// just run out: a follower or a candidate opens a fresh campaign (or its
    /// membership probe, the same path a timeout takes) at a round above
    /// `seen.round`. A no-op on the leader and on a campaign that still waits
    /// on its matchmakers (its ballot is already promised).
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
