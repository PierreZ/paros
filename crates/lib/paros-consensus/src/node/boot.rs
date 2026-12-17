//! The node's **boot wiring**: the one path that turns durable state back
//! into a [`ColocatedNode`]. Bootstrap and restart share it, so a rebooted node
//! answers exactly as it would have without the crash.
//!
//! Three steps, each with its own trust-boundary asserts: the configuration's
//! shape, the read-back of the durable log into the acceptor's working state,
//! and the volatile state every incarnation starts from — a Follower with no
//! leadership, whose allocator and dedup tables are *derived* from what was
//! read back rather than persisted beside it.

use super::{
    Acceptor, BTreeMap, Ballot, BeliefSource, ColocatedNode, Command, Config, NodeCounters,
    NodeRole, Proposer, RecoverClock, Replica, Slot, Storage,
};
use crate::belief::Belief;
use crate::contract::limits::Limits;
use crate::contract::write::{RetireMark, StoredConfig};
use crate::matchmaking::RetiredHeard;
use crate::membership::{MatchmakerGeneration, MatchmakerSet};
use crate::quorum_read::HeldReads;
use crate::replica::UnbatcherTurn;
use crate::replica::catch_up::CatchUp;
use crate::replica::learned::{LearnedBoot, LearnedLog};
use crate::replica::report::Reports;
use crate::types::NodeId;

impl ColocatedNode {
    /// Construct from a read-only [`Storage`] by reading durable state back in.
    /// Bootstrap and restart share this path. The `chosen` map and the
    /// journal fold are rebuilt from the durable `accepted` log, the
    /// `chosen_index` and the sealed journal state at the floor.
    ///
    /// The node runs under `limits` for this incarnation: its page sizes.
    ///
    /// A restart reads back what the driver persisted, and the node boots
    /// as a follower:
    ///
    /// ```
    /// use paros_consensus::contract::MemStorage;
    /// use paros_consensus::journal::JournalId;
    /// use paros_consensus::{ColocatedNode, Config, Limits, NodeId};
    ///
    /// let config = Config::new(NodeId(1), JournalId::UNSET).with_peers([NodeId(1)]);
    /// let mut disk = MemStorage::new(config);
    /// let mut node = ColocatedNode::new(&disk, Limits::DEFAULT);
    ///
    /// // A node alone is its own quorum: the campaign wins at once.
    /// node.campaign();
    /// let ready = node.ready();
    /// disk.apply(ready.writes());
    /// ready.advance();
    /// assert!(node.is_leader());
    /// let promised = node.hard_state().max_promised_ballot;
    ///
    /// // The process stops. The next incarnation keeps the promise, and it
    /// // does not keep the leadership.
    /// drop(node);
    /// let node = ColocatedNode::new(&disk, Limits::DEFAULT);
    /// assert_eq!(node.hard_state().max_promised_ballot, promised);
    /// assert!(!node.is_leader());
    /// ```
    ///
    /// # Panics
    ///
    /// If `limits` breaks [`Limits::assert_valid`], the configuration is
    /// malformed (membership not sorted/deduplicated,
    /// or missing this node's own id) or the durable state violates the write
    /// ordering contract (a floor past the chosen prefix). A broken invariant
    /// here means corrupted storage or a broken storage implementation;
    /// crashing beats running on it.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all))]
    pub fn new<S: Storage>(storage: &S, limits: Limits) -> Self {
        limits.assert_valid();
        let (hard_state, config) = storage.initial_state();
        assert_node_config(&config);
        let acceptors = config.bootstrap();
        // The `None` arm of the state machine: a plain deployment holds no
        // matchmaker set at all, never an empty one.
        let matchmakers = config
            .has_matchmakers()
            .then(|| MatchmakerSet::new(MatchmakerGeneration(0), config.matchmakers.clone()));
        let matchmaker_pool = config.matchmaker_pool().to_vec();
        let ballot = hard_state.max_promised_ballot;
        let registration_fence = read_registration_fence(storage, &config);
        let phase2_opened = read_phase2_opened(storage, &config, ballot);
        let retire_mark = read_retire_mark(storage, &config);
        let stored = read_stored_config(storage, &config);

        let (first_slot, accepted, faulty) =
            read_back_log(storage, config.id, hard_state.max_promised_ballot);
        // The replica half reads its own learned log, apart from the
        // acceptor's records (Compartmentalized Paxos §3.3).
        let first_unchosen = hard_state.chosen_index.map_or(Slot(0), |ci| Slot(ci.0 + 1));
        let LearnedBoot {
            log: learned,
            above: learned_above,
        } = LearnedLog::boot(storage, format_args!("node {}", config.id), first_unchosen);
        let mut replica = Replica::from_boot(
            config.writer_mode,
            hard_state.chosen_index,
            learned.floor(),
            storage.sealed_state(),
            learned.records(),
        );
        replica.set_apply_page(limits.apply_page);

        // Next free slot: one past the highest accepted entry (readable or
        // faulty) or learned record, or (when both logs are empty, e.g.
        // fully truncated) one past the durable chosen index; at least the
        // acceptor floor, which a floor point may have carried past the
        // chosen prefix.
        let next_slot = next_free_slot(
            accepted
                .keys()
                .chain(faulty.keys())
                .chain(learned_above.keys())
                .copied(),
            first_unchosen.max(first_slot),
        );

        let pool = config.pool().to_vec();
        let mut node = Self {
            config,
            belief: Belief::new(acceptors, matchmakers.is_some()),
            belief_source: BeliefSource::Bootstrap,
            retired_heard: RetiredHeard::default(),
            // The bootstrap configuration is bound to `Ballot::zero()`, so a
            // node that boots inside it was a member at exactly that ballot —
            // and a node that boots as a spare has not been a member of
            // anything, which is the same starting value. A registration
            // that named this node before the restart is still in the
            // matchmakers' histories: the durable fence carries it over
            // (#1002 (retire fence gaps)).
            last_member_ballot: registration_fence,
            registration_fence,
            // The owner testimony is durable: every ballot this node won
            // before the restart is at or below it.
            phase2_opened,
            registrations_checked: None,
            retire_mark,
            stored: None,
            gc_floor_heard: None,
            pool,
            acceptor: Acceptor::new(hard_state.max_promised_ballot, accepted, first_slot, faulty),
            learned,
            replica,
            pending_writes: Vec::new(),
            pending_messages: Vec::new(),
            pending_results: Vec::new(),
            unbatcher_turn: UnbatcherTurn::default(),
            held_reads: HeldReads::new(),
            pending_recovery_batch: None,
            limits,
            tick_count: 0,
            role: NodeRole::Follower,
            leader: None,
            ballot,
            election_elapsed: 0,
            move_elapsed: 0,
            pull_index: None,
            pull_beats: 0,
            recover: RecoverClock::default(),
            catch_up: CatchUp::default(),
            reported: Slot(0),
            reports: Reports::default(),
            election_timeout: 0,
            needs_election_timeout: true,
            counters: NodeCounters::default(),
            proposer: {
                let mut proposer = Proposer::new();
                // The allocator frontier the durable log implies: one past the
                // highest record read back (see the local binding above).
                proposer.set_next_slot(next_slot);
                proposer
            },
            matchmaking: None,
            query: super::query::MatchQuery::default(),
            pending_match_requests: Vec::new(),
            pending_gc_requests: Vec::new(),
            matchmakers,
            matchmaker_pool,
            gc: None,
            round_floor: 0,
            flight: None,
            flights: 0,
        };
        if let Some(stored) = stored {
            node.restore_stored(stored);
        }
        node.learn_again(learned_above);
        node.heal_faulty_votes();
        node.finish_boot();
        node
    }

    /// This node with `count` unbatchers (Compartmentalized Paxos §4.2):
    /// its result batches go to them in turn
    /// ([`Config::unbatcher_count`](crate::Config::unbatcher_count)). The
    /// format marker does not record the count, so a store that encodes
    /// its configuration gives it back as zero: a driver that boots from
    /// such a store sets the count of its deployment at each boot.
    ///
    /// # Panics
    ///
    /// If an invariant of the node breaks ([`Self::new`] checked them all,
    /// and the count is no part of one): a programmer error.
    #[must_use]
    pub fn with_unbatcher_count(mut self, count: usize) -> Self {
        self.config.unbatcher_count = count;
        self.assert_invariants();
        self
    }

    /// The learned records above the durable chosen index were learned
    /// chosen before the restart: the replica learns them again in slot
    /// order, and its walk moves over the ones that are contiguous.
    fn learn_again(&mut self, above: BTreeMap<Slot, (Ballot, Command)>) {
        for (slot, (ballot, command)) in above {
            self.learned.hold(slot, (ballot, command.clone()));
            self.replica.learn(&self.learned, slot, &command);
        }
        self.advance_chosen_index();
    }

    /// A faulty vote of a slot the learned log holds is written again from
    /// the learned record of its slot (`Acceptor::learn_chosen`), as a learn
    /// of the slot writes it: the chosen value at the choosing ballot, or at
    /// the faulty ballot when that is higher. The vote of a chosen slot
    /// carries the chosen value (P2c), so this is the vote the disk lost.
    /// Left faulty, a scrub finds it again at every beat.
    ///
    /// Then the votes read back against the durable write order: a learn
    /// writes the vote of its slot before its learned record and the chosen
    /// index (`mark_chosen`), so every slot of the chosen prefix at or above
    /// the acceptor floor holds a vote, readable or faulty. The GC fence
    /// counts those votes (`node/gc.rs`).
    fn heal_faulty_votes(&mut self) {
        let promised = self.acceptor.promised();
        let faulty: Vec<Slot> = self.acceptor.faulty().keys().copied().collect();
        for slot in faulty {
            if let Some((ballot, command)) = self.learned.records().get(&slot).cloned() {
                probe!(
                    reachable,
                    "boot: a faulty vote of a learned slot heals from its learned record"
                );
                self.acceptor
                    .learn_chosen(slot, ballot, &command, &mut self.pending_writes);
            }
        }
        // The learned record and the promise that covers its vote came in
        // one atomic batch, the promise first.
        assert!(
            self.acceptor.promised() == promised,
            "node {}: a heal at boot never raises the promise",
            self.config.id
        );
        for s in self.acceptor.first_slot().0..self.first_unchosen().0 {
            assert!(
                self.acceptor.record(Slot(s)).is_some()
                    || self.acceptor.faulty().contains_key(&Slot(s)),
                "node {}: every retained slot below the chosen prefix has a durable vote \
                 (slot {s} has none; floor {}, first unchosen slot {})",
                self.config.id,
                self.acceptor.first_slot(),
                self.first_unchosen()
            );
        }
    }

    /// The last step of a boot, once every field is read back: check the
    /// invariants.
    fn finish_boot(&mut self) {
        if self.replica.fold_hole().is_some() {
            // A faulty record under the durable chosen index (#343): the fold
            // stops at its hole until a peer brings the value back.
            probe!(
                reachable,
                "boot: the fold stops at a hole under the chosen prefix"
            );
        }
        self.assert_invariants();
    }
}

/// Read the stored configuration (#1777 (campaign with the stored
/// configuration)): a plain deployment never wrote one. The write half is
/// `ColocatedNode::store_config`, which stores only a configuration drawn
/// from the pool of that incarnation; `ColocatedNode::restore_stored`
/// admits its members to the pool again, because the driver's admission
/// (`ColocatedNode::extend_pool`) is not durable and a configuration this
/// node stored must stay one it can run.
fn read_stored_config<S: Storage>(storage: &S, config: &Config) -> Option<StoredConfig> {
    if !config.has_matchmakers() {
        return None;
    }
    storage.stored_config()
}

/// Read half of the registration fence pair (#1002 (retire fence gaps)): a
/// plain deployment never wrote one. The write half is
/// [`WriteOp::RegistrationFence`](crate::contract::WriteOp::RegistrationFence);
/// `assert_invariants` checks that the booted membership fence covers it.
fn read_registration_fence<S: Storage>(storage: &S, config: &Config) -> Ballot {
    let fence = storage.registration_fence();
    if !config.has_matchmakers() {
        assert!(
            fence == Ballot::zero(),
            "node {}: a plain deployment holds no registration fence, and the store reads back {fence}",
            config.id
        );
    }
    fence
}

/// Read half of the owner testimony pair (the gone-node gap, PR #1064): a
/// plain deployment never wrote one, and a node wins only at its own
/// promise, which never falls, so the testimony is at or below the durable
/// promise. The write half is
/// [`WriteOp::Phase2Opened`](crate::contract::WriteOp::Phase2Opened).
fn read_phase2_opened<S: Storage>(storage: &S, config: &Config, promise: Ballot) -> Ballot {
    let won = storage.phase2_opened();
    if !config.has_matchmakers() {
        assert!(
            won == Ballot::zero(),
            "node {}: a plain deployment holds no won ballot, and the store reads back {won}",
            config.id
        );
    }
    assert!(
        won <= promise,
        "node {}: a won ballot {won} is at or below the durable promise {promise}",
        config.id
    );
    won
}

/// Read half of the retire mark pair (#1002 (retire fence gaps)): a plain
/// deployment never wrote one, and a written mark is checked. The write half
/// is [`WriteOp::RetireMark`](crate::contract::WriteOp::RetireMark). A node
/// that boots on a checked mark stays retirable: a removed node id is never
/// booked again, so nothing asks the matchmakers to take it back.
fn read_retire_mark<S: Storage>(storage: &S, config: &Config) -> RetireMark {
    let mark = storage.retire_mark();
    if !config.has_matchmakers() {
        assert!(
            mark == RetireMark::default(),
            "node {}: a plain deployment holds no retire mark, and the store reads back {mark:?}",
            config.id
        );
    }
    mark
}

/// The node's own place in the configuration, asserted once at boot after
/// [`Config::assert_valid`]: a node is in the pool it votes from.
///
/// # Panics
///
/// If the pool does not name this node, or a plain deployment's membership
/// leaves it out.
fn assert_node_config(config: &Config) {
    config.assert_valid();
    // A missing self silently deflates a quorum. On a plain deployment (no
    // `nodes`, no matchmakers) the pool *is* the membership, so this is
    // "membership includes this node's own id": a node outside the acceptor
    // set exists only where a reconfiguration could add or remove it.
    assert!(
        config.pool().binary_search(&config.id).is_ok(),
        "Config::id is not in the node pool (Config::nodes, or Config::peers when nodes is empty)"
    );
    if !config.has_matchmakers() {
        assert!(
            config.peers.binary_search(&config.id).is_ok(),
            "Config::id is not in Config::peers: a plain deployment's membership includes this node's own id"
        );
    }
}

/// The acceptor's working state as a boot scan reads it back: the compaction
/// floor, the readable records, and the faulty entries.
type BootLog = (
    Slot,
    BTreeMap<Slot, (Ballot, Command)>,
    BTreeMap<Slot, Ballot>,
);

/// Rebuild the working accepted log from the durable per-slot log: the
/// readable records, the faulty entries (value lost, identity known — Stage 8)
/// and the compaction floor they sit above.
///
/// # Panics
///
/// If the durable state breaks the write-side ordering (a record or a faulty
/// entry above the durable promise) or the tri-state partition (a slot both
/// readable and faulty): corrupted storage, or a broken storage
/// implementation.
#[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all))]
fn read_back_log<S: Storage>(storage: &S, node: NodeId, promised: Ballot) -> BootLog {
    let first_slot = storage.first_slot();
    // Scan the durable per-slot log (first_slot..=last_slot); gaps read back
    // as `None` and are skipped.
    let mut accepted: BTreeMap<Slot, (Ballot, Command)> = BTreeMap::new();
    let first = first_slot.0;
    let scan = storage
        .last_slot()
        .into_iter()
        .flat_map(move |last| first..=last.0);
    for s in scan {
        if let Some(record) = storage.accepted(Slot(s)) {
            // Boot-side pair of the write-side ordering (`on_accept` /
            // `start_accept_round` raise the promise in the same batch as
            // the append): no durable accept ever outranks the durable
            // promise. This scan is already O(N), so the per-record check
            // stays a hard assert — crash beats corruption.
            assert!(
                record.0 <= promised,
                "node {node}: the durable promise dominates every accepted record \
                 (slot {s} was accepted at {}, the durable promise is {promised})",
                record.0
            );
            accepted.insert(Slot(s), record);
        }
    }

    let mut faulty: BTreeMap<Slot, Ballot> = BTreeMap::new();
    // The boot scan's recoverable faulty entries (Stage 8): value lost,
    // identity known. They are *records this node accepted*, so they bound
    // `next_slot` exactly like readable records; they are simply unreadable
    // and reported as `faulty` instead of `have`. Nothing below the floor is
    // retained, and a slot never appears in both maps.
    for (slot, ballot) in storage.faulty_entries() {
        if slot < first_slot {
            continue;
        }
        assert!(
            !accepted.contains_key(&slot),
            "node {node}: a faulty entry is never also a readable accepted record (slot {slot})"
        );
        // Same boot-side promise domination as the readable scan above: a
        // faulty entry's identity ballot was a real accepted ballot once,
        // so the durable promise flushed with it still covers it.
        assert!(
            ballot <= promised,
            "node {node}: the durable promise dominates every faulty record \
             (slot {slot} was accepted at {ballot}, the durable promise is {promised})"
        );
        faulty.insert(slot, ballot);
    }

    (first_slot, accepted, faulty)
}

/// One past the highest slot of `held`, and never below `lowest`: the
/// first slot that is neither chosen nor below the acceptor floor.
fn next_free_slot(held: impl Iterator<Item = Slot>, lowest: Slot) -> Slot {
    let next_slot = held.max().map_or(lowest, |s| Slot(s.0 + 1)).max(lowest);
    assert!(
        next_slot >= lowest,
        "the rebuilt next slot never falls inside the chosen prefix or below the floor \
         (next slot {next_slot}, lowest free slot {lowest})"
    );
    next_slot
}
