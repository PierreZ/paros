//! The node's **read-only accessors**: what a driver, an oracle or an
//! example reads, never a mutation.

use super::{
    Acceptor, AcceptorConfig, Ballot, BeliefSource, ColocatedNode, Command, Config, HardState,
    HeldReads, Limits, MatchmakerId, NodeId, NodeRole, Proposer, ProxyId, ReadBasis, Replica, Seq,
    Slot, StoredConfig,
};
#[cfg(test)]
use crate::replica::learned::LearnedLog;
use crate::replica::{ChosenLog, WithRecalled};
use std::collections::BTreeMap;

impl ColocatedNode {
    /// The slots this leader currently holds **delegated** to a proxy, with
    /// the proxy each went to — for drivers / oracles (a node that is not the
    /// leader holds none).
    #[must_use]
    pub fn delegated_rounds(&self) -> Vec<(Slot, ProxyId)> {
        self.proposer
            .rounds()
            .by_slot()
            .iter()
            .filter_map(|(slot, round)| round.proxy().map(|proxy| (*slot, proxy)))
            .collect()
    }

    /// The grid column that the open round of `slot` runs in: the one that
    /// this leader picked. `None` with no open round, and under a majority.
    #[must_use]
    pub fn round_column(&self, slot: Slot) -> Option<usize> {
        self.proposer.rounds().column(slot).flatten()
    }

    /// Whether this leader has open Phase-2 rounds: slots it proposed that it
    /// does not know chosen yet. The leader never sends their `Accept`s
    /// again; a stalled one heals by a new round (`node/recover.rs`).
    #[must_use]
    pub fn has_pending_accepts(&self) -> bool {
        self.role == NodeRole::Leader && !self.proposer.rounds().by_slot().is_empty()
    }

    /// The page sizes this node runs under, fixed at boot.
    #[must_use]
    pub fn limits(&self) -> Limits {
        self.limits
    }

    /// The election timeout in force (in ticks; zero until the driver set
    /// one) — the unit the driver paces its other timeouts in. Zero is a
    /// node with no election clock: it never campaigns on a tick, only on
    /// [`ColocatedNode::campaign`], and each of its ticks as a non-leader
    /// counts in [`NodeCounters::ticks_without_election_timeout`](crate::node::NodeCounters::ticks_without_election_timeout).
    #[must_use]
    pub fn election_timeout(&self) -> u64 {
        self.election_timeout
    }

    /// Ticks since the election clock last reset — how far toward
    /// [`ColocatedNode::election_timeout`] the timer has run. Read-only: the
    /// clock resets wherever the core hears from a live leadership or starts
    /// a campaign, and a caller that wants to draw it reads it here rather
    /// than re-deriving those reset sites.
    #[must_use]
    pub fn election_elapsed(&self) -> u64 {
        self.election_elapsed
    }

    /// This node's static configuration (identity, bootstrap membership, pool
    /// and matchmaker set).
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The addressable pool in force (#189): `Config::pool`, plus every node
    /// [`ColocatedNode::extend_pool`] admitted since this incarnation booted.
    #[must_use]
    pub fn pool(&self) -> &[NodeId] {
        &self.pool
    }

    /// The matchmaker pool in force (#501 (matchmaker sets off the
    /// founders)): `Config::matchmaker_pool`, plus every matchmaker
    /// [`ColocatedNode::extend_matchmaker_pool`] admitted since this
    /// incarnation booted.
    #[must_use]
    pub fn matchmaker_pool(&self) -> &[MatchmakerId] {
        &self.matchmaker_pool
    }

    /// The acceptor configuration in force for the highest ballot this node
    /// has seen registered: on a leader, the one its Phase 2 quorums are
    /// counted over; on a follower, its belief about the latest one. The
    /// bootstrap configuration on plain Multi-Paxos, always.
    #[must_use]
    pub fn acceptors(&self) -> &AcceptorConfig {
        self.belief.config()
    }

    /// The ballot [`ColocatedNode::acceptors`] was registered under
    /// (`Ballot::zero()` for the bootstrap configuration).
    #[must_use]
    pub fn acceptors_since(&self) -> Ballot {
        self.belief.since()
    }

    /// The read basis of this node (#260, [`ReadBasis`]): the
    /// configuration of the last won leadership it heard, that ballot and
    /// that leadership's fence. A replica refuses a read on an older basis
    /// and hands the reader this one (`Message::ReadRefused`). `None` on a
    /// matchmaker deployment before any won leadership was heard this
    /// incarnation; on plain Multi-Paxos, always the static configuration
    /// with no fence.
    #[must_use]
    pub fn read_basis(&self) -> Option<ReadBasis<NodeId>> {
        self.belief.read_basis(&self.pool)
    }

    /// Where [`ColocatedNode::acceptors`] came from: the bootstrap default,
    /// or something this incarnation heard (#173, [`BeliefSource`]).
    #[must_use]
    pub fn belief_source(&self) -> BeliefSource {
        self.belief_source
    }

    /// The owner testimony (the gone-node gap, PR #1064): the highest ballot
    /// at which this node won Phase 1, as the store holds it once the
    /// pending writes land. A `Promise` carries it on a matchmaker
    /// deployment. Zero on plain Multi-Paxos and on a node that never won.
    #[must_use]
    pub fn phase2_opened(&self) -> Ballot {
        self.phase2_opened
    }

    /// The configuration this node stores for its next campaign (#1777
    /// (campaign with the stored configuration)), as the store holds it
    /// once the pending writes land. `None` on plain Multi-Paxos and on a
    /// node that never received one.
    #[must_use]
    pub fn stored_config(&self) -> Option<&StoredConfig> {
        self.stored.as_ref()
    }

    /// The membership fence [`ColocatedNode::may_retire`] reads: the highest
    /// ballot a configuration naming this node was bound to, as far as this
    /// incarnation heard (volatile; `Ballot::zero()` at boot).
    #[must_use]
    pub fn last_member_ballot(&self) -> Ballot {
        self.last_member_ballot
    }

    /// Whether this node is a member of its active configuration
    /// ([`ColocatedNode::acceptors`]) — a real acceptor whose own vote counts.
    #[must_use]
    pub fn is_acceptor(&self) -> bool {
        self.belief.config().contains(self.config.id)
    }

    /// The current durable scalars (promised ballot, chosen
    /// index), composed from the components that own them.
    #[must_use]
    pub fn hard_state(&self) -> HardState {
        HardState {
            max_promised_ballot: self.acceptor.promised(),
            chosen_index: self.replica.chosen_index(),
        }
    }

    /// The node's **acceptor** role: the durable promise, the per-slot
    /// accepted log, the compaction floor and the CTRL tri-state. A read
    /// view for drivers and oracles; every write goes through the [`crate::Ready`]
    /// batch this node emits.
    #[must_use]
    pub fn acceptor(&self) -> &Acceptor<Command> {
        &self.acceptor
    }

    /// The bytes of the records this node holds in memory: the votes of its
    /// acceptor from the acceptor floor up ([`Acceptor::retained_bytes`]),
    /// and the learned log of its replica from the replica's floor up. A
    /// driver reads it to bound that memory:
    /// above a limit of its own, it refuses a client before it calls
    /// `propose`, and a `Truncate` brings the sum down (#1153 (retained log
    /// memory)). The core sets no limit and refuses nothing for it.
    #[must_use]
    pub fn retained_bytes(&self) -> u64 {
        self.acceptor.retained_bytes() + self.learned.retained_bytes()
    }

    /// The node's replica's learned log, for the crate's own checks.
    #[cfg(test)]
    pub(crate) fn learned(&self) -> &LearnedLog {
        &self.learned
    }

    /// Every slot this node knows chosen (contiguous or not) with its
    /// command, in slot order, read from the learned log: what a
    /// driver or an oracle observes of the chosen log. The slots below the
    /// window ([`Replica::window`]) are only on disk, and not here.
    ///
    /// # Panics
    ///
    /// If a chosen slot has no record: the node broke the coupling of a
    /// chosen slot and its record, a programmer error.
    pub fn chosen_commands(&self) -> impl Iterator<Item = (Slot, &Command)> + '_ {
        let window = self.replica.window();
        self.replica.chosen().range(window..).map(|slot| {
            let command = self
                .replica
                .chosen_at(&self.learned, *slot)
                .expect("a slot known chosen is read from its record");
            (*slot, command)
        })
    }

    /// The command chosen at `slot`, if this node knows it chosen and holds
    /// it: read from the replica's learned log (`Replica::chosen_at`). `None`
    /// below the window ([`Replica::window`]) too, where the record is only on
    /// disk.
    ///
    /// # Panics
    ///
    /// If a slot known chosen has no retained record: a programmer error.
    #[must_use]
    pub fn chosen_at(&self, slot: Slot) -> Option<&Command> {
        if slot < self.replica.window() {
            return None;
        }
        self.replica.chosen_at(&self.learned, slot)
    }

    /// The learned record at `slot`, if this node holds it in memory (at or
    /// above the window, [`Replica::window`]): the ballot the slot was learned
    /// at and its command. Apart from the acceptor's
    /// vote at `slot` ([`Acceptor::record`](crate::acceptor::Acceptor::record)),
    /// which can hold another value at a lower ballot.
    #[must_use]
    pub fn learned_record(&self, slot: Slot) -> Option<(Ballot, &Command)> {
        self.learned.record(slot)
    }

    /// The floor of the replica's learned log: a compaction or a trim-point
    /// jump folded every slot below it into the journal state. It can be
    /// above the acceptor's floor
    /// ([`Acceptor::first_slot`](crate::acceptor::Acceptor::first_slot)):
    /// the votes stay until `f + 1` learners hold their slots.
    #[must_use]
    pub fn learned_floor(&self) -> Slot {
        self.learned.floor()
    }

    /// The node's **replica** role: the chosen log, the contiguous apply
    /// walk and the journal state it folds. A
    /// read view, like [`ColocatedNode::acceptor`].
    #[must_use]
    pub fn replica(&self) -> &Replica {
        &self.replica
    }

    /// A **journal read** (#204) from this node's journal fold:
    /// `Replica::read`. A pure read — nothing in the node moves.
    ///
    /// # Panics
    ///
    /// If the journal fold's index points at a write it does not hold: a programmer error.
    #[must_use]
    pub fn read_log(&self, from: Seq, limit: usize, max_bytes: usize) -> crate::replica::LogRead {
        self.replica.read(&self.learned, from, limit, max_bytes)
    }

    /// [`ColocatedNode::read_log`] with the `recalled` records that the driver
    /// read from its learned log, after the read answered
    /// [`LogRead::OnDisk`](crate::replica::LogRead::OnDisk).
    ///
    /// # Panics
    ///
    /// As [`ColocatedNode::read_log`].
    #[must_use]
    pub fn read_log_with(
        &self,
        recalled: &BTreeMap<Slot, (Ballot, Command)>,
        from: Seq,
        limit: usize,
        max_bytes: usize,
    ) -> crate::replica::LogRead {
        let log = &self.learned;
        self.replica
            .read(&WithRecalled { log, recalled }, from, limit, max_bytes)
    }

    /// The node's **proposer** role: the open Phase 1, the CTRL repair
    /// probe, the in-flight Phase-2 rounds, the allocator frontier and the
    /// leadership's standing authority. A read view, like
    /// [`ColocatedNode::acceptor`].
    #[must_use]
    pub fn proposer(&self) -> &Proposer<NodeId, Command> {
        &self.proposer
    }

    /// The reads this node's replica holds until its prefix covers them
    /// (#143, [`crate::quorum_read`]), for drivers / oracles.
    #[must_use]
    pub fn held_reads(&self) -> &HeldReads {
        &self.held_reads
    }

    /// The ticks this node has taken ([`ColocatedNode::tick`]): its own
    /// logical clock. A holder of feedback ages a report in its own ticks,
    /// so no clock crosses two processes.
    #[must_use]
    pub fn ticks(&self) -> u64 {
        self.tick_count
    }

    /// Whether this node leads a **settled** leadership: it is the leader,
    /// and no Phase-1-shaped work is open (no election recovery, no repair
    /// probe). A reconfiguration and a GC floor start only from a settled
    /// leadership.
    #[must_use]
    pub fn is_settled(&self) -> bool {
        self.role == NodeRole::Leader && self.leadership_settled()
    }

    /// For each member of the leader's configuration that missed the last
    /// `CheckQuorum` window: the windows in a row that closed with a quorum
    /// but without its ack (`crate::proposer::Authority::missed`). Empty
    /// on a node that does not lead. It only observes.
    ///
    /// # Panics
    ///
    /// If the leader's authority counts a window of zero misses: a programmer error.
    #[must_use]
    pub fn missed_windows(&self) -> Vec<(NodeId, u64)> {
        if self.role != NodeRole::Leader {
            return Vec::new();
        }
        self.proposer
            .authority()
            .missed()
            .iter()
            .map(|(id, count)| (*id, *count))
            .collect()
    }

    /// This node's current role.
    #[must_use]
    pub fn role(&self) -> NodeRole {
        self.role
    }

    /// The node this one believes is leader, if any.
    #[must_use]
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    /// Whether this node is currently the leader.
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.role == NodeRole::Leader
    }

    /// This node's current operating ballot.
    #[must_use]
    pub fn ballot(&self) -> Ballot {
        self.ballot
    }

    /// Whether the driver should feed a fresh randomized election timeout:
    /// at boot, and each time the election clock resets. A driver checks it
    /// after each input and answers with
    /// [`ColocatedNode::set_election_timeout`]. A node that never gets a
    /// timeout never elects by itself.
    #[must_use]
    pub fn needs_election_timeout(&self) -> bool {
        self.needs_election_timeout
    }
}
