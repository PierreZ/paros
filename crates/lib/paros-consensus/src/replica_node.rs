//! The **replica tier** (#144, Compartmentalized Paxos §3.3,
//! Compartmentalization 3): [`ReplicaNode`], a node that learns the chosen
//! log and never votes — since #186 a **read replica**: it serves journal
//! reads and applies nothing — and the coupling analysis that says what an
//! acceptor must keep beside its votes.
//!
//! # `ReplicaNode`: the third deployment
//!
//! After the proxy leader (#142), the second process that runs one role
//! without the rest: a [`Replica`] over a durable chosen log, and nothing
//! else. The `Replica` role already consumed "slot `s` chose `v`" and
//! nothing more (a removed member or a spare heals exactly this way), so
//! what is new here is a node with **no [`Acceptor`](crate::acceptor::Acceptor)
//! at all**: it answers no `Prepare` and no `Accept`, is never a member of a
//! configuration, never sits in `Config::peers` or the node pool, acks no
//! beat and counts toward no quorum. It scales independently of the
//! acceptors — adding a replica adds read capacity, never a vote.
//!
//! - **In:** `Commit` (from a leader or a proxy leader, the two alike), the
//!   `CatchUpResponse` its own requests draw (from a pooled node or a peer
//!   replica of its segment), the `CatchUpRequest` of a peer replica of its
//!   segment, the `TrimmedTo` a peer serves
//!   when it asked below that peer's trim point, `Heartbeat` — for the
//!   commit watermark, the leader hint and, on a matchmaker deployment, the
//!   configuration in force, never the ballot — and the `PreReadAck`s its
//!   own quorum reads draw. Every other message is not a replica's to hear
//!   and is ignored.
//! - **Out:** `CatchUpRequest`, to the beat's sender when its watermark is
//!   ahead of this replica's prefix, and on the driver's tick while a faulty
//!   record is open; `PreRead`, to a row of acceptors, for a quorum read;
//!   `SegmentHeld`, to the beat's sender, once sealed with its whole
//!   segment on a matchmaker deployment (R7 of §4.7). A lagging replica is
//!   healed by the acceptors, as a lagging acceptor is, until they drop its
//!   segment at the `Hold`. Then a trim point of a later segment that does
//!   not prove the segment released makes it pull from the next replica
//!   peer of its segment's set, never a pooled node of the set
//!   (`CatchUpRequest` to [`Audience::ReplicasOf`] that one peer), and a
//!   peer answers with the records it holds, contiguous from the asked slot
//!   (`CatchUpResponse`, R8). Every record a replica holds is chosen, so a
//!   peer is a safe source (safety: `CanCopy` of
//!   `specs/tla/held-floor/HeldFloor.tla`); the pull heals the replica
//!   (liveness: `Heals` of `specs/tla/peer-pull/`).
//! - **Reads:** the journal read ([`ReplicaNode::read_log`], #185) is served
//!   from this replica's own chosen prefix, so read load leaves the
//!   acceptors; the leaderless read (§3.4, the paper's own reader,
//!   [`ReplicaNode::quorum_read_in`]) runs the node's [`QuorumReads`] tally —
//!   a row's vote watermarks, the maximum — and [`ReplicaReady::read_states`]
//!   surfaces the read once *this replica's* prefix covers it. The reader is
//!   never an addressee of its own row (it votes nothing), and a read over a
//!   superseded configuration is abandoned when a beat names a newer one.
//! - **Durable:** the chosen log through the same record surface a node
//!   uses — [`WriteOp::Learned`] where a node writes an accepted record, the
//!   relaxed [`WriteOp::SetChosenIndex`] from the walk, and the floor-moving
//!   [`WriteOp::Truncate`] / [`WriteOp::TrimmedTo`] — never an
//!   [`WriteOp::Acceptor`] op. A boot scan reads it back through the same
//!   [`Storage`] port and [`Replica::from_boot`] rebuilds the prefix and
//!   the sealed journal state as it does on a node.
//! - **The walk:** [`ReplicaReady::committed`] in contiguous slot order, the
//!   slots the prefix just moved over — reported by the driver, handed to no
//!   application (#186: the client folds what it reads).
//! - **One segment** (R6 of `docs/architecture/04-7-segments.md`): a
//!   replica keeps the segment of its base, the journal state at its floor.
//!   Its walk stops after the `Roll` that ends the segment; it learns no
//!   slot past the end, takes no trim point of another segment, pulls
//!   nothing once sealed, and keeps the `Roll` when it compacts. A replica of
//!   a later segment joins it fresh ([`ReplicaNode::join_segment`]) from the
//!   boundary state the chain holds, with no record of an earlier segment.
//!   A sealed replica answers a read past its end "sealed"
//!   ([`LogRead::Sealed`](crate::replica::LogRead::Sealed),
//!   [`ReplicaReady::ended_reads`]), and a replica that a `SetReplicas` of
//!   its segment left out answers a read past it "moved"
//!   ([`LogRead::Moved`](crate::replica::LogRead::Moved), D10). Its model is
//!   `specs/tla/compartments/`. On a deployment that never rolls (every plain
//!   one), the segment never ends.
//! - **The reply:** [`AcceptorConfig::reply_owner`] names the one replica that owns
//!   a slot's client reply (§3.3, `slot % replica_count`). Nothing routes on
//!   it yet: the node a client asked keeps acking what it serves, until a
//!   client library that connects to replicas exists.
//!
//! # The couplings: what forces an acceptor to keep a chosen index?
//!
//! #144 introduced the *bare acceptor*, an acceptor that shed the
//! application and stayed a learner; #186 made every acceptor one, since
//! paros runs no application at all. That an acceptor must stay a learner
//! is a claim about the code, so here it is derived from the code, coupling
//! by coupling — every place `ColocatedNode` lets its acceptor half read the
//! replica half, or the other way round.
//!
//! **Load-bearing — an acceptor must keep them, so a bare acceptor keeps a
//! chosen index and a chosen prefix:**
//!
//! 1. **A chosen value becomes the authoritative record before the chosen
//!    index advances** (`mark_chosen`, `node/learn.rs`). This is the P2c
//!    chain the boot rebuild trusts ([`Replica::from_boot`] reads the chosen
//!    prefix out of the accepted records) and the upsert that overwrites a
//!    stale lower-ballot accept. The acceptor only knows *which* record to
//!    overwrite because the learner half told it the slot is chosen.
//! 2. **The compaction floor moves only inside the chosen prefix.** A
//!    decided `Truncate` is executed when the contiguous walk *applies* it
//!    (`ColocatedNode::compact`, "compaction never drops an undecided
//!    slot"), and the acceptor's below-floor `Nack` of a `Prepare` is sound
//!    only because every slot below the floor is chosen — the paper's
//!    acceptor-side persisted watermark. Without a chosen index an acceptor
//!    could never truncate, and its log would grow without bound.
//! 3. **The CTRL repair probe and the election recovery skip chosen slots**
//!    (`close_phase1(|slot| replica.is_chosen(slot))` and the recovery
//!    pump, `node/election.rs`): a faulty-reported slot already chosen
//!    re-replicates through commit and catch-up instead of blocking the
//!    leadership, and a recovered slot chosen underneath a page is not
//!    re-proposed.
//! 4. **The GC fence counts chosen indices** (`HeartbeatAck.chosen`,
//!    `node/gc.rs`): the condition that lets a configuration be forgotten
//!    is a Phase-2 quorum of `C_b` whose chosen index covers the election
//!    fence. An acceptor without one could never let GC complete.
//! 5. **Catch-up is served from the chosen prefix and the records beside
//!    it** (`serve_catchup`, `node/catch_up.rs`): the entries a
//!    lagging node — or a replica — learns are read from `chosen`, each
//!    with the choosing ballot its accepted record holds. The acceptors are
//!    the durable tier; a replica tier is healed *from* them.
//! 6. **The handoff's decided tail and the successor's fence**
//!    (`node/handoff.rs`) name chosen slots and a covered chosen index; a
//!    bare acceptor can lead, so it must be able to describe its tail.
//! 7. **The journal fold** (#204, `Replica::truncate`, the `state` of a
//!    `TrimmedTo`): the journal state machine is judged at apply by the
//!    walk, on every node and every replica alike; a truncation seals the
//!    state the slots it drops folded to and a trim-point jump hands it on.
//!    It is derived by the walk, never by an application, and it is what
//!    makes a read by position and a write's outcome identical everywhere.
//!
//! **What #144 shed and #186 deleted:** the application's input (the walk's
//! output, which survives only as the driver's report and the acks), the
//! application repair that re-emitted it, and the application snapshot a node
//! below the floor used to install — replaced by the bare `TrimmedTo` jump.
//! The GC rule stays the stronger one paros has (`node/gc.rs`, *Re-read
//! against a replica tier*).
//!
//! Hard `assert!`s throughout (AGENTS.md, *Assertion doctrine*).

pub mod heal;
pub mod ready;

use std::collections::{BTreeMap, BTreeSet};

use crate::belief::{Belief, Judgement};
use crate::contract::config::Config;
use crate::contract::limits::Limits;
use crate::contract::limits::{CATCHUP_BATCH, READ_TTL_TICKS};
use crate::contract::message::{Audience, Message, Party};
use crate::contract::storage::Storage;
use crate::contract::write::WriteOp;
use crate::journal::segment::ReplicaSet;
use crate::journal::state::JournalState;
use crate::journal::{Command, Heal, Seq};
use crate::matchmaker::HealRequest;
use crate::membership::{
    AcceptorConfig, MAX_ROLE_COUNT, MatchmakerGeneration, MatchmakerId, MatchmakerSet,
    QuorumSystem, ReplicaId,
};
use crate::quorum_read::ReadState;
use crate::quorum_read::{QuorumReads, ReadBasis, ReadOpen};
use crate::replica::Replica;
use crate::types::{Ballot, NodeId, Slot, Weigh};

/// Monotone counters this incarnation, for the driver's audit report and
/// the examples: what a replica did, never what it decided.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplicaCounters {
    /// Slots learned chosen for the first time here (a `Commit`, a
    /// catch-up replay).
    pub learned: u64,
    /// Learned slots that were already known with the same value.
    pub relearned: u64,
    /// `CatchUpRequest`s sent.
    pub catch_up_requests: u64,
    /// Trim-point jumps taken (#186).
    pub trim_jumps: u64,
    /// Quorum reads opened here (#143 on a replica, §3.4).
    pub quorum_reads: u64,
    /// Quorum reads not opened for want of a read basis (#260): no beat
    /// heard yet this incarnation, on a matchmaker deployment.
    pub reads_without_basis: u64,
    /// Messages that are not a replica's to hear (`Prepare`, `Accept`, …),
    /// or a beat from outside the pool.
    pub ignored: u64,
    /// Slots and trim points past the end of the segment this replica
    /// keeps, or of another segment (R6): not this replica's.
    pub past_end: u64,
    /// `CatchUpRequest`s sent to a peer replica of the segment (R8): the
    /// acceptors dropped records this replica misses.
    pub peer_pulls: u64,
    /// Pages of the segment served to a peer replica (R8).
    pub peer_pages: u64,
}

/// Why [`ReplicaNode::join_segment`] refused a join.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinRefusal {
    /// The replica learned or folded a slot already: only a fresh replica
    /// joins a segment.
    NotFresh,
    /// The boundary state does not open a later segment at the start.
    Boundary,
}

/// A replica that is not an acceptor: learns and serves reads, never votes. See the
/// module doc. Driven through the same `step` / `tick` → `ready` → `advance`
/// shape as every other handle.
#[derive(Clone, Debug)]
pub struct ReplicaNode {
    /// Who this replica is (outside the pool), the acceptors it pulls from
    /// before it has heard a leader, and the deployment's replica count.
    config: Config,
    /// The chosen prefix, the walk, the journal fold.
    replica: Replica,
    /// The compaction floor: the first slot whose record is still retained.
    floor: Slot,
    /// Retained chosen slots whose durable record the boot scan found
    /// unreadable (value lost, identity kept): pulled from the acceptors on
    /// the tick until a catch-up replay heals them.
    faulty: BTreeSet<Slot>,
    /// Every retained record this replica holds, with the ballot it was
    /// learned at: the replica's one copy of the retained log. Its
    /// [`Replica`] reads the commands through the
    /// [`ChosenLog`](crate::replica::ChosenLog) port, and the walk hands
    /// each ballot on with its slot ([`ReplicaReady::committed`]). Exactly
    /// the slots the replica knows chosen (#1101 (one copy of the retained
    /// log)).
    records: BTreeMap<Slot, (Ballot, Command)>,
    /// The sum of the weights of `records` ([`Weigh`]): the retained bytes a
    /// driver reads to bound the memory of the retained log (#1153 (retained
    /// log memory)). Kept by [`Self::hold`] and [`Self::drop_below`], the only
    /// writers of `records` after boot.
    retained_bytes: u64,
    /// The node whose beat this replica heard last — where it pulls from.
    leader: Option<NodeId>,
    /// The belief ([`Belief`]): the acceptor configuration this replica
    /// believes in force (the one a quorum read asks a row of), the
    /// bootstrap membership, then whatever a beat carries on a matchmaker
    /// deployment by the follower's rule; and the read basis (#260,
    /// [`ReadBasis`]), the configuration, ballot and fence of the last won
    /// leadership whose beat this replica heard. Only a matchmaker
    /// deployment keeps a basis, and reads none before it.
    belief: Belief,
    /// The open quorum reads (§3.4): a row's watermarks, then this
    /// replica's own applied prefix.
    quorum_reads: QuorumReads<NodeId>,
    /// The page sizes and the read window this replica runs under, fixed at
    /// boot ([`ReplicaNode::new`]): an open quorum read waits at least
    /// `READ_TTL_TICKS` (20 ticks) and the driver's window (#386).
    limits: Limits,
    /// Logical time, for the reads' TTL.
    tick_count: u64,
    pending_writes: Vec<WriteOp>,
    pending_messages: Vec<(Audience, Message)>,
    pending_read_states: Vec<ReadState>,
    /// The confirmed reads that this replica answers "sealed" (R6) or
    /// "moved" (D10): its segment ended before their index.
    pending_ended_reads: Vec<ReadState>,
    counters: ReplicaCounters,
    /// The lowest slot a `CatchUpRequest` of this replica asked from since
    /// its last trim-point jump: a `TrimmedTo` is taken only when it answers
    /// a request below its point, as on a node. Volatile.
    catchup_asked: Option<Slot>,
    /// The segment this replica keeps is released: a trim jump carried a
    /// state that proves every write of it below `first_seq`
    /// ([`JournalState::releases`]) while this replica did not hold all of
    /// it. It has nothing left to copy: it pulls nothing and serves no read.
    /// Volatile: after a boot, the next trim jump proves it again.
    trimmed: bool,
    /// How many pulls this replica sent to its peers (R8): the next pull
    /// goes to the next peer of the set, so a peer that is down or holds
    /// less is not asked forever. Volatile.
    peer_turn: u64,
    /// The matchmaker set this replica asks for the heals of its segment
    /// (R8): the bootstrap set at generation 0, then any later set a
    /// refusal names. `None` on a deployment without matchmakers. Volatile.
    matchmakers: Option<MatchmakerSet>,
    /// The chosen heals of the segment this replica keeps, read from the
    /// chain (`heal-learn/`): heal `k` at index `k - 1`, each on the set of
    /// the one before it. Its length is the version of the set this replica
    /// knows, which stamps its `SegmentHeld` report. Volatile: after a boot
    /// the next read learns them again, and a report stamped 0 meanwhile
    /// counts at no later version.
    heals: Vec<Heal>,
    /// The reads of the heals to send, one to each matchmaker of the
    /// believed set ([`ReplicaReady::heal_reads`]).
    pending_heal_reads: Vec<(MatchmakerId, HealRequest)>,
}

impl ReplicaNode {
    /// Construct from a read-only [`Storage`] by reading the durable chosen
    /// log back in. Bootstrap and restart share this path, as on a node.
    ///
    /// Every record a replica holds is chosen — it writes nothing else — so
    /// the records above the durable chosen index (a `Commit` learned out of
    /// order) are learned again rather than treated as in flight, and the
    /// walk runs once: the first batch may carry the prefix they complete.
    ///
    /// The replica runs under `limits` for this incarnation: its apply page
    /// and its read window, raised to the floor.
    ///
    /// # Panics
    ///
    /// If `limits` breaks [`Limits::assert_valid`], the configuration is
    /// malformed (an unsorted or duplicated pool, a
    /// bootstrap membership outside it, or a replica id *inside* it — a
    /// replica is never a member of anything) or the durable state breaks
    /// the write ordering (a floor past the chosen prefix, a hole in the
    /// retained chosen prefix).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all))]
    pub fn new<S: Storage>(storage: &S, limits: Limits) -> Self {
        limits.assert_valid();
        let limits = Limits {
            read_window: limits.kept_read_window(),
            ..limits
        };
        let (hard_state, config) = storage.initial_state();
        assert_replica_config_shape(&config);
        let floor = storage.first_slot();
        let chosen_index = hard_state.chosen_index;
        let first_unchosen = chosen_index.map_or(Slot(0), |ci| Slot(ci.0 + 1));
        assert!(
            floor <= first_unchosen,
            "the durable floor never outruns the durable chosen index"
        );
        let mut below: BTreeMap<Slot, (Ballot, Command)> = BTreeMap::new();
        let mut above: BTreeMap<Slot, (Ballot, Command)> = BTreeMap::new();
        let scan = storage
            .last_slot()
            .into_iter()
            .flat_map(|last| floor.0..=last.0);
        for s in scan {
            if let Some(record) = storage.accepted(Slot(s)) {
                if Slot(s) < first_unchosen {
                    below.insert(Slot(s), record);
                } else {
                    above.insert(Slot(s), record);
                }
            }
        }
        let faulty: BTreeSet<Slot> = storage
            .faulty_entries()
            .into_iter()
            .map(|(slot, _)| slot)
            .filter(|slot| *slot >= floor && *slot < first_unchosen)
            .collect();
        // The node's completeness check, restated for a replica: every
        // retained slot below the chosen prefix reads back as a record —
        // readable, or faulty with its identity — so the prefix a restart
        // resumes from has no silent hole.
        for s in floor.0..first_unchosen.0 {
            assert!(
                below.contains_key(&Slot(s)) || faulty.contains(&Slot(s)),
                "every retained slot below a replica's chosen prefix has a durable record"
            );
        }
        let mut replica = Replica::from_boot(
            config.writer_mode,
            config.segment_replicas.clone(),
            chosen_index,
            floor,
            storage.sealed_state(),
            &below,
        );
        replica.set_apply_page(limits.apply_page);
        replica.set_member(config.id);
        // A replica keeps one segment (R6): the segment of its base, the
        // first one, or the one it joined (`join_segment`, durable as the
        // trim point it wrote).
        replica.bind_segment();
        let belief = Belief::new(config.bootstrap(), config.has_matchmakers());
        let matchmakers = config
            .has_matchmakers()
            .then(|| MatchmakerSet::new(MatchmakerGeneration(0), config.matchmakers.clone()));
        let mut node = Self {
            config,
            replica,
            floor,
            faulty,
            retained_bytes: below.values().map(|(_, command)| command.weight()).sum(),
            records: below,
            leader: None,
            belief,
            quorum_reads: QuorumReads::new(),
            limits,
            tick_count: 0,
            pending_writes: Vec::new(),
            pending_messages: Vec::new(),
            pending_read_states: Vec::new(),
            pending_ended_reads: Vec::new(),
            counters: ReplicaCounters::default(),
            catchup_asked: None,
            peer_turn: 0,
            trimmed: false,
            matchmakers,
            heals: Vec::new(),
            pending_heal_reads: Vec::new(),
        };
        for (slot, record) in above {
            // A record past the end of a sealed segment is not this
            // replica's: the walk that sealed it dropped it, and a reboot
            // leaves it too. So does a record past the `SetReplicas` that
            // moved it.
            if node.replica.has_ended() {
                break;
            }
            let command = record.1.clone();
            node.hold(slot, record);
            node.replica.learn(&node.records, slot, &command);
        }
        node.advance();
        // The boot read-back of the learner's durable writes: the prefix
        // resumes at or past the durable chosen index, above the floor.
        assert!(
            node.replica.chosen_index() >= chosen_index,
            "a replica's boot never rewinds the durable chosen index"
        );
        assert!(
            node.faulty.iter().all(|s| *s >= floor),
            "a replica's faulty records lie above its floor"
        );
        node.assert_invariants();
        node
    }

    /// The learner's durable watermarks, captured at an entry point and
    /// compared at its exit: the chosen index and the floor only rise.
    fn marks(&self) -> (Option<Slot>, Slot) {
        let marks = (self.replica.chosen_index(), self.floor);
        assert!(
            marks.1 <= self.replica.first_unchosen(),
            "a replica's floor never outruns its chosen prefix"
        );
        marks
    }

    /// The exit half of [`ReplicaNode::marks`].
    fn assert_marks_monotone(&self, before: (Option<Slot>, Slot)) {
        assert!(
            self.replica.chosen_index() >= before.0,
            "a replica's chosen index never decreases"
        );
        assert!(self.floor >= before.1, "a replica's floor never decreases");
    }

    // ---- inputs ---------------------------------------------------------------

    /// The single wire entry point: `Commit`, `CatchUpResponse`,
    /// `TrimmedTo` and `Heartbeat`. Everything else is not a
    /// replica's to hear and is ignored — in particular a `Prepare` or an
    /// `Accept`, which a replica never answers.
    ///
    /// # Panics
    ///
    /// If a slot already chosen here is relearned with a different value
    /// (two values chosen for one slot, caught where it lands), or an
    /// internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(replica = self.config.id.0)))]
    pub fn step(&mut self, msg: Message) {
        let marks = self.marks();
        match msg {
            // Wire hygiene, as on a node: a decision is taught by a pooled
            // node or by a proxy leader of the deployment, history only by a
            // pooled node, and a page only up to the bound a correct server
            // cuts it at.
            Message::Commit {
                from,
                ballot,
                slot,
                command,
            } => {
                if self.is_party_addressable(from) {
                    self.learn(slot, ballot, &command);
                    assert!(
                        slot < self.floor
                            || self.replica.is_chosen(slot)
                            || self.replica.ended_at().is_some_and(|end| slot >= end),
                        "a taught decision is held chosen, lies below the floor or past the end"
                    );
                } else {
                    self.counters.ignored += 1;
                }
            }
            // A peer of the segment pulls what the acceptors dropped (R8).
            Message::CatchUpRequest { from, from_slot } if self.serves_pull_of(from) => {
                self.serve_peer(from, from_slot);
            }
            Message::CatchUpResponse { from, entries } => {
                if (self.in_pool(from) || self.is_segment_peer(from))
                    && entries.len() <= CATCHUP_BATCH
                {
                    for (slot, (ballot, command)) in entries {
                        self.learn(slot, ballot, &command);
                    }
                } else {
                    self.counters.ignored += 1;
                }
            }
            Message::TrimmedTo {
                from,
                point,
                state,
                first_seq,
            } => self.on_trimmed_to(from, point, state, first_seq),
            // A replica is no acceptor: the floor a beat carries is for the
            // acceptors it retires, not for it.
            Message::Heartbeat {
                from,
                ballot,
                commit,
                config,
                fence,
                gc_floor: _,
            } => self.on_heartbeat(from, ballot, commit, config, fence),
            Message::PreReadAck {
                from,
                ctx,
                watermark,
                config_since,
            } => self.on_pre_read_ack(from, ctx, watermark, config_since),
            _ => self.counters.ignored += 1,
        }
        self.serve_quorum_reads();
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// The page sizes and the read window this replica runs under, fixed
    /// at boot. The read window is the one the core keeps: the driver's,
    /// raised to its floor.
    #[must_use]
    pub fn limits(&self) -> Limits {
        self.limits
    }

    /// Advance logical time by one tick: while a faulty record is open, pull the decided range from its first missing
    /// slot — from the leader heard last, or from every bootstrap acceptor
    /// when none was. The same once-per-tick cadence a node's repair pull
    /// uses; the heartbeat drives every other catch-up.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(replica = self.config.id.0)))]
    pub fn tick(&mut self) {
        let marks = self.marks();
        let ticks = self.tick_count;
        self.tick_count += 1;
        assert!(
            self.limits.read_window >= READ_TTL_TICKS,
            "a read window keeps its floor"
        );
        self.quorum_reads
            .expire(self.tick_count, self.limits.read_window);
        self.serve_quorum_reads();
        let first_faulty = self.faulty.first().copied().filter(|_| !self.trimmed);
        if let Some(from_slot) = first_faulty {
            let targets: Vec<NodeId> = match self.leader {
                Some(leader) => vec![leader],
                None => self.config.peers.clone(),
            };
            for to in targets {
                self.request_catch_up(to, from_slot);
            }
        }
        assert!(
            self.tick_count == ticks + 1,
            "a tick advances logical time by one"
        );
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// **Leaderless read on a replica** (Compartmentalized Paxos §3.4, the
    /// paper's own shape): ask a row of the acceptor configuration this
    /// replica believes in force for their vote watermarks, settle on the
    /// maximum once the row answered whole, and surface a [`ReadState`]
    /// carrying `ctx` through [`ReplicaReady::read_states`] once *this
    /// replica's* applied prefix covers it — the state that answers the read
    /// is this replica's own. The same tally and the same safety argument as
    /// [`crate::ColocatedNode::quorum_read_in`] (see [`crate::quorum_read`]);
    /// what differs is only that the reader is never an addressee of its own
    /// row, since a replica votes nothing. `row` is the driver's choice, as
    /// on a node; a row the configuration lacks falls back to the default.
    ///
    /// Returns what the ask did ([`ReadOpen`]): a token already open, a
    /// trimmed replica, or no read basis yet, opens nothing and is a result,
    /// never a panic.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(replica = self.config.id.0, ctx)))]
    pub fn quorum_read_in(&mut self, ctx: u64, row: Option<usize>) -> ReadOpen {
        if self.quorum_reads.is_open(ctx) {
            self.assert_invariants();
            return ReadOpen::TokenInUse;
        }
        // A trimmed replica applies nothing again: a read it opened would
        // wait for a prefix it never reaches.
        if self.trimmed {
            assert!(
                self.replica.segment_bound().is_some(),
                "only a replica of a segment is trimmed"
            );
            self.assert_invariants();
            return ReadOpen::Trimmed;
        }
        // On a matchmaker deployment a read waits for a won leadership's
        // beat (#260): the bootstrap configuration is no basis, the
        // configurations in force since may hold slots its quorums never
        // voted. The driver's retry sweep answers the read unserved.
        let Some(basis) = self.read_basis() else {
            self.counters.reads_without_basis += 1;
            assert!(
                self.config.has_matchmakers(),
                "only a matchmaker deployment reads without a basis"
            );
            self.assert_invariants();
            return ReadOpen::NoBasis;
        };
        let row = basis.config.read_row(ctx, row);
        assert!(
            row.is_some()
                == matches!(basis.config.quorum_system(), QuorumSystem::Grid { rows, acks, .. } if acks == rows),
            "a read names a row exactly under a grid"
        );
        let addressees = self
            .quorum_reads
            .open(ctx, row, basis, self.tick_count, None)
            .expect("the token was checked free above");
        self.counters.quorum_reads += 1;
        // A replica votes nothing, so it is never its own row's addressee.
        assert!(
            addressees.iter().all(|to| self.in_pool(*to)),
            "a replica pre-reads only pooled acceptors"
        );
        assert!(
            self.quorum_reads.pending().iter().any(|r| r.ctx() == ctx),
            "an opened read is pending"
        );
        for to in addressees {
            self.pending_messages.push((
                Audience::Node(to),
                Message::PreRead {
                    reply_to: self.config.id,
                    ctx,
                },
            ));
        }
        self.assert_invariants();
        ReadOpen::Opened
    }

    /// Release the next bounded page of the apply walk after the caller has
    /// fully processed the previous batch — the node's
    /// [`crate::ColocatedNode::advance_recovery`], for the one continuation a
    /// replica has. A no-op when the walk is not deferred.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(replica = self.config.id.0)))]
    pub fn advance_recovery(&mut self) {
        let marks = self.marks();
        self.advance();
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// Borrow the replica to drain one batch. The returned [`ReplicaReady`]
    /// holds the unique `&mut` borrow, so a second `ready()` before
    /// [`ReplicaReady::advance`] is a **compile error**, as on the node.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(replica = self.config.id.0)))]
    pub fn ready(&mut self) -> ReplicaReady<'_> {
        ReplicaReady { node: self }
    }

    // ---- the learner ----------------------------------------------------------

    /// A leader's beat: follow its watermark, never its ballot. A replica
    /// promises nothing, so it acks nothing — its answer to a beat is a
    /// catch-up request when the beat's prefix is ahead of its own. On a
    /// matchmaker deployment the beat also carries the configuration the
    /// leader's ballot runs with, which the replica adopts by the follower's
    /// rule (strictly newer ballot) for the quorum reads it opens.
    fn on_heartbeat(
        &mut self,
        from: NodeId,
        ballot: Ballot,
        commit: Option<Slot>,
        config: Option<AcceptorConfig>,
        fence: Option<Slot>,
    ) {
        // Wire hygiene, as on a node: only a node of the pool is followed.
        if !self.in_pool(from) {
            self.counters.ignored += 1;
            return;
        }
        self.leader = Some(from);
        assert!(
            self.leader.is_some_and(|l| self.in_pool(l)),
            "a replica follows a pooled node"
        );
        if let Some(config) = &config {
            self.learn_read_basis(config, ballot, fence);
        }
        self.learn_config(ballot, config);
        // A sealed replica holds its whole segment, and a moved one holds
        // its part (D10): neither pulls anything more (the rule `Pull` of
        // `specs/tla/segment-reseat/` asks `~Out(r)`).
        if commit > self.replica.chosen_index() && !self.replica.has_ended() && !self.trimmed {
            self.request_catch_up(from, self.replica.first_unchosen());
        }
        self.report_held(from);
    }

    /// Answer a beat with [`Message::SegmentHeld`] when this replica holds
    /// the whole segment it keeps (R7): it is sealed, and its floor is the
    /// start of the segment, so it dropped none of its slots. A replica that compacted inside its
    /// segment or jumped into it reports nothing (**Open**: such a replica
    /// holds every slot that a decided `Truncate` did not release, and the
    /// rule that counts it needs its model). The records are durable before the report leaves:
    /// persist before send.
    fn report_held(&mut self, leader: NodeId) {
        if !self.config.has_matchmakers() {
            return;
        }
        let Some(end) = self.replica.sealed_end() else {
            return;
        };
        let base = self.replica.journal_base().segment;
        if self.floor != base.start {
            return;
        }
        // A damaged record is a hole in the fold, which then stops below
        // the `Roll`; one past the end is dropped at the seal. So a sealed
        // replica holds no damaged record of its segment.
        assert!(
            self.faulty.is_empty(),
            "a sealed replica holds no damaged record"
        );
        assert!(base.start < end, "a sealed segment holds its `Roll`");
        assert!(
            self.replica.segment_bound() == Some(base.id),
            "a sealed replica keeps the segment of its base"
        );
        self.pending_messages.push((
            Audience::Node(leader),
            Message::SegmentHeld {
                from: self.config.id,
                segment: base.id,
                end,
                version: self.heal_version(),
            },
        ));
    }

    /// The basis this replica's quorum reads are judged over (#260,
    /// [`ReadBasis`]): on a matchmaker deployment the last won leadership's
    /// beat (`None` before the first), on plain Multi-Paxos the static
    /// configuration with no fence.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn read_basis(&self) -> Option<ReadBasis<NodeId>> {
        let basis = self.belief.read_basis(self.config.pool());
        if !self.config.has_matchmakers() {
            assert!(
                basis.as_ref().is_some_and(|b| b.fence.is_none()),
                "a plain replica reads over its static configuration with no fence"
            );
        }
        basis
    }

    /// Learn the read basis a won leadership's beat carries (#260), by the
    /// rule of the [`Belief`]: a matchmaker deployment only, forward only,
    /// drawn from the pool.
    fn learn_read_basis(&mut self, config: &AcceptorConfig, ballot: Ballot, fence: Option<Slot>) {
        let before = self.belief.stored_basis().map(|b| b.since);
        let moved = self
            .belief
            .learn_read_basis(config, ballot, fence, self.config.pool());
        let after = self.belief.stored_basis().map(|b| b.since);
        assert!(
            !moved || after == Some(ballot),
            "a learned read basis binds the beat's ballot"
        );
        assert!(
            moved || after == before,
            "a refused read basis leaves the stored one"
        );
    }

    /// Adopt `config` by the follower rule of the [`Belief`] (a matchmaker
    /// deployment, a ballot above the belief's, a configuration drawn from
    /// the pool; a plain beat carries none), and abandon every read opened
    /// against the superseded one: the row asked need not intersect the
    /// successor's columns.
    fn learn_config(&mut self, ballot: Ballot, config: Option<AcceptorConfig>) {
        let since = self.belief.since();
        if self.belief.learn(ballot, config, self.config.pool()) != Judgement::Learn {
            return;
        }
        self.quorum_reads.abandon_superseded(ballot);
        assert!(
            self.belief.since() > since,
            "a learned configuration is strictly newer"
        );
        assert!(
            self.belief.config().is_drawn_from(self.config.pool()),
            "a replica's configuration is drawn from the pool"
        );
    }

    /// Fold an acceptor's watermark into the read at `ctx`: the node's
    /// guard, then the tally (which owns the row guard); `step` serves
    /// after.
    fn on_pre_read_ack(
        &mut self,
        from: NodeId,
        ctx: u64,
        watermark: Option<Slot>,
        config_since: Option<Ballot>,
    ) {
        if !self.in_pool(from) {
            self.counters.ignored += 1;
            return;
        }
        // What the fold did matters only through the serve `step` runs next.
        let _ = self.quorum_reads.fold(ctx, from, watermark, config_since);
    }

    /// Serve every confirmed read this replica's applied prefix covers. A
    /// sealed replica holds its whole segment, so it answers every confirmed
    /// read: one past its end is answered "sealed" (R6), and the reader asks
    /// the next segment for the rest.
    fn serve_quorum_reads(&mut self) {
        let replica = &self.replica;
        let ended = replica.has_ended();
        let served = self
            .quorum_reads
            .serve(|index| ended || replica.covers(index));
        for (ctx, index) in served {
            if self.replica.covers(index) {
                self.pending_read_states.push(ReadState { ctx, index });
            } else {
                assert!(
                    ended,
                    "only a replica whose segment ended answers a read it does not cover"
                );
                self.pending_ended_reads.push(ReadState { ctx, index });
            }
        }
        // The apply condition: this replica's own fold covers every read it
        // answers with a state.
        assert!(
            self.pending_read_states
                .iter()
                .all(|r| self.replica.covers(r.index)),
            "a served read's index is covered by the replica's fold"
        );
    }

    /// Drop the records past the end of a sealed segment, or past the
    /// `SetReplicas` that moved the replica: the walk that ended there
    /// dropped those slots, which are not its own.
    fn drop_past_end(&mut self) {
        let Some(end) = self.replica.ended_at() else {
            return;
        };
        probe!(
            sometimes,
            self.replica.is_moved(),
            "replica: a replica stops at a SetReplicas that leaves it out"
        );
        let past = self.records.split_off(&end);
        let dropped: u64 = past.values().map(|(_, command)| command.weight()).sum();
        assert!(
            dropped <= self.retained_bytes,
            "the retained bytes hold the weight of every record past the end"
        );
        self.retained_bytes -= dropped;
        // A faulty record lies inside the durable chosen prefix (the boot
        // reads only those), and the prefix of a replica whose segment
        // ended stops at its end.
        assert!(
            self.faulty.last().is_none_or(|s| *s < end),
            "a replica whose segment ended holds no faulty record past its end"
        );
        assert!(
            self.records.last_key_value().is_none_or(|(s, _)| *s < end),
            "a replica whose segment ended holds no record past its end"
        );
    }

    /// Join the segment that starts at `start` with `boundary`, the journal
    /// state at its start that the chain holds (R6 of
    /// `docs/architecture/04-7-segments.md`): the replica jumps there as a
    /// trim-point jump does, durably ([`WriteOp::TrimmedTo`]), holds no
    /// record of an earlier segment, and keeps this segment from now on. A
    /// driver calls it on a fresh replica, before it steps any message.
    ///
    /// # Errors
    ///
    /// [`JoinRefusal::NotFresh`] when the replica learned or folded a slot
    /// already; [`JoinRefusal::Boundary`] when `boundary` is not a well
    /// formed state ([`JournalState::is_well_formed`]) or does not open a
    /// later segment at `start`.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(replica = self.config.id.0, start = start.0)))]
    pub fn join_segment(&mut self, start: Slot, boundary: JournalState) -> Result<(), JoinRefusal> {
        // Fresh: no record, no fold and no chosen slot. A chosen slot whose
        // record rotted on the disk leaves no record and no fold after a
        // reboot, so the chosen index is a leg of its own. A raised floor
        // lies at or below the fold (`Replica::folded`), so it is asserted.
        if !self.records.is_empty()
            || self.replica.folded() != Slot(0)
            || self.replica.chosen_index().is_some()
        {
            return Err(JoinRefusal::NotFresh);
        }
        assert!(self.floor == Slot(0), "a fresh replica's floor is slot 0");
        if start.0 == 0
            || !boundary.is_well_formed()
            || boundary.segment.start != start
            || boundary.segment.id <= self.replica.journal_base().segment.id
        {
            return Err(JoinRefusal::Boundary);
        }
        let joined = boundary.segment.id;
        // A pull or a page of the segment before the join addresses a peer
        // of that segment, which may be no peer of the joined one: drop it,
        // as the network may.
        self.pending_messages
            .retain(|(to, _)| !matches!(to, Audience::ReplicasOf { .. }));
        assert!(
            self.pending_messages
                .iter()
                .all(|(to, _)| !matches!(to, Audience::ReplicasOf { .. })),
            "a join keeps no message of the segment it leaves"
        );
        // The heals it learned, and the reads it queued, are those of the
        // segment it leaves: the joined segment starts at version 0.
        self.heals.clear();
        self.pending_heal_reads.clear();
        assert!(
            self.heals.is_empty() && self.pending_heal_reads.is_empty(),
            "a join starts the joined segment at version 0"
        );
        self.replica.unbind_segment();
        self.trim_to(start, boundary);
        self.replica.bind_segment();
        assert!(
            self.floor == start,
            "a join lands the floor on the segment's start"
        );
        assert!(
            self.replica.segment_bound() == Some(joined),
            "a joined replica keeps the segment it joined"
        );
        self.assert_invariants();
        Ok(())
    }

    fn in_pool(&self, id: NodeId) -> bool {
        self.config.pool().binary_search(&id).is_ok()
    }

    /// Whether `party` may teach a decision: a pooled node, or a proxy
    /// leader of the deployment's proxy namespace (as on a node).
    fn is_party_addressable(&self, party: Party) -> bool {
        match party {
            Party::Node(node) => self.in_pool(node),
            Party::Proxy(proxy) => proxy.is_in(MAX_ROLE_COUNT),
        }
    }

    /// A peer's trim point: only a pooled node's, and only as the answer to
    /// a request of this replica below the point. An unasked point (a peer
    /// that pushes its prefix) makes the replica ask that peer.
    fn on_trimmed_to(&mut self, from: NodeId, point: Slot, state: JournalState, first_seq: Seq) {
        if !self.in_pool(from) || point <= self.floor || self.trimmed {
            self.counters.ignored += 1;
            return;
        }
        // A trim point of another segment, or one that a replica whose
        // segment ended (sealed or moved) does not need, would carry this replica out of the segment it keeps (R6).
        if self.replica.has_ended() || Some(state.segment.id) != self.replica.segment_bound() {
            self.counters.past_end += 1;
            // A lagging replica of a segment that a `Truncate` released gets
            // only trim points of later segments: the acceptors dropped the
            // segment with no report (R7). A state that proves every write
            // of the segment released ends the copy for good: there is
            // nothing left to hold (`TrimProof` of
            // `specs/tla/held-floor-trimmed/`).
            if let Some(bound) = self.replica.segment_bound()
                && !self.replica.has_ended()
                && !self.trimmed
                && state.is_well_formed()
                && state.releases(bound, first_seq)
            {
                probe!(
                    reachable,
                    "replica: a lagging replica finds its whole segment released"
                );
                self.trimmed = true;
                self.catchup_asked = None;
                assert!(
                    self.replica.segment_bound() == Some(bound),
                    "a trimmed replica keeps the segment it found released"
                );
            } else if self.replica.segment_bound().is_some() && !self.replica.has_ended() {
                // The trim point names a later segment: the floor of a
                // replica lies at or above the start of its segment, so a
                // trim point of an earlier one was ignored above. The
                // acceptors dropped the segment at its `Hold`: its peers
                // hold it (R7), and the copy comes from one of them (R8).
                // The pull goes to a replica peer only, which never answers
                // with a trim point, so a pull asks no second pull
                // (`PullRule = "replicas"` of `specs/tla/peer-pull/`).
                self.request_peer_catch_up();
            }
            return;
        }
        if self.open_catch_up().is_none_or(|asked| asked >= point) {
            self.request_catch_up(from, self.catch_up_need());
            return;
        }
        self.trim_to(point, state);
        self.catchup_asked = None;
        // The walk after the jump may apply a `Truncate` above the point.
        assert!(self.floor >= point, "an asked trim point is taken");
    }

    /// Admit `nodes` to the pool this replica learns from (#189: the
    /// registry is the pool). A journal moved onto a machine admitted at
    /// runtime is led from there, and only a pooled leader's beat is
    /// followed: without the admission, a replica of a journal that moved
    /// off its bootstrap acceptors ignores every beat of its new leader and
    /// never pulls the prefix it is behind on (witness: seed
    /// 6939805370942765451 on d615e2a, a machine's replica held slot 0 of
    /// a journal that had moved, under a leader it refused for the whole
    /// tail). **Grow-only**, as [`ColocatedNode::extend_pool`]: refused
    /// (`false`, nothing moves) on a deployment without matchmakers, whose
    /// journal never moves off its bootstrap acceptors. This replica is
    /// never admitted: a replica is outside its journal's pool. Pure
    /// hygiene: it emits nothing. Returns whether the pool grew.
    ///
    /// [`ColocatedNode::extend_pool`]: crate::node::ColocatedNode::extend_pool
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(replica = self.config.id.0, nodes = nodes.len())))]
    pub fn extend_pool(&mut self, nodes: &[NodeId]) -> bool {
        if !self.config.has_matchmakers() {
            return false;
        }
        let before = self.config.pool().len();
        let mut pool = self.config.pool().to_vec();
        pool.extend(nodes.iter().copied().filter(|n| *n != self.config.id));
        pool.sort_unstable();
        pool.dedup();
        self.config.nodes = pool;
        let grew = self.config.pool().len() > before;
        // Postconditions: the pool only grew, still holds the bootstrap
        // membership, and still leaves this replica out.
        assert!(self.config.pool().len() >= before, "the pool never shrinks");
        assert!(
            self.config
                .peers
                .iter()
                .all(|p| self.config.pool().binary_search(p).is_ok()),
            "the pool always holds the bootstrap membership"
        );
        assert!(
            self.config.pool().binary_search(&self.config.id).is_err(),
            "a replica is never in the node pool"
        );
        self.assert_invariants();
        grew
    }

    /// The lowest slot this replica still misses: its first faulty record,
    /// or else its first unchosen slot.
    fn catch_up_need(&self) -> Slot {
        let first_unchosen = self.replica.first_unchosen();
        let need = self
            .faulty
            .first()
            .map_or(first_unchosen, |faulty| (*faulty).min(first_unchosen));
        assert!(
            need <= first_unchosen,
            "the need is at or below the first unchosen slot"
        );
        assert!(
            need >= self.floor,
            "a replica never misses a slot below its floor"
        );
        need
    }

    /// The open catch-up request of this replica (`catchup_asked`), if it
    /// still asks for a slot the replica misses; a request below
    /// [`Self::catch_up_need`] is answered and dropped here.
    fn open_catch_up(&mut self) -> Option<Slot> {
        let need = self.catch_up_need();
        if self.catchup_asked.is_some_and(|asked| asked < need) {
            self.catchup_asked = None;
        }
        assert!(
            self.catchup_asked.is_none_or(|asked| asked >= need),
            "an open request asks for a slot the replica misses"
        );
        self.catchup_asked
    }

    /// The state that names the replicas of the segment this replica keeps:
    /// the head of its own fold, or the state that the `Roll` that ends the
    /// segment was judged in once sealed (the set of the segment at its
    /// end, never the set of the next one). `None` when it keeps no
    /// segment.
    fn segment_state(&self) -> Option<JournalState> {
        self.replica.segment_bound()?;
        let state = match self.replica.sealed_end() {
            Some(end) => self.replica.journal_at(Slot(end.0 - 1)),
            None => self.replica.journal(),
        };
        assert!(
            Some(state.segment.id) == self.replica.segment_bound(),
            "the peers come from a state of the segment this replica keeps"
        );
        Some(state)
    }

    /// The set that this replica's own fold gives the segment it keeps
    /// ([`ReplicaNode::segment_state`]: the `Roll` that opened the segment,
    /// or a later `SetReplicas` of it, D10), else the bootstrap set of the
    /// first segment. `None` when it keeps no segment or no set names one.
    fn fold_set(&self) -> Option<ReplicaSet> {
        let state = self.segment_state()?;
        assert!(
            self.replica.segment_bound() == Some(state.segment.id),
            "a fold set names the segment this replica keeps"
        );
        state
            .replicas
            .or_else(|| self.config.segment_replicas.clone())
    }

    /// The set of the segment this replica keeps, as it knows it: the set of
    /// the last heal it read from the chain (R8), else the set of its fold
    /// ([`ReplicaNode::fold_set`]).
    fn segment_set(&self) -> Option<ReplicaSet> {
        let set = match self.heals.last() {
            Some(heal) => Some(heal.replicas.clone()),
            None => self.fold_set(),
        };
        assert!(
            self.heals.is_empty() || set.is_some(),
            "a healed segment has a set"
        );
        set
    }

    /// The other replicas of the segment this replica keeps (R8): the set
    /// it knows ([`ReplicaNode::segment_set`]). So a new member that has
    /// not walked the `SetReplicas` yet pulls from the old set, whose
    /// members hold every slot up to it, and from the new set once it
    /// walked it; and a member that a heal added pulls from the healed set
    /// once it read the heal. Empty when it keeps no segment.
    fn segment_peers(&self) -> Vec<NodeId> {
        let set = self.segment_set();
        let peers: Vec<NodeId> = set.as_ref().map_or_else(Vec::new, |set| {
            set.members()
                .iter()
                .copied()
                .filter(|n| *n != self.config.id)
                .collect()
        });
        assert!(
            !peers.contains(&self.config.id),
            "a replica is not its own peer"
        );
        assert!(
            peers
                .iter()
                .all(|p| set.as_ref().is_some_and(|s| s.contains(*p))),
            "a peer is a member of the set the replica knows"
        );
        peers
    }

    pub(crate) fn is_segment_peer(&self, id: NodeId) -> bool {
        let peer = self.segment_peers().contains(&id);
        assert!(
            !peer || id != self.config.id,
            "a replica is never its own peer"
        );
        peer
    }

    /// Whether this replica serves a pull of `id` (R8, D10): a peer of its
    /// segment, or a member that a `SetReplicas` of the segment removed
    /// ([`JournalState::removed`]). A removed member that lags still pulls
    /// up to the `SetReplicas` that ends its segment, from the set it
    /// walked, whose members may have walked past it.
    pub(crate) fn serves_pull_of(&self, id: NodeId) -> bool {
        if self.is_segment_peer(id) {
            return true;
        }
        let removed = self
            .segment_state()
            .and_then(|state| state.removed)
            .is_some_and(|removed| removed.contains(id))
            && id != self.config.id;
        probe!(
            sometimes,
            removed,
            "replica: a peer serves a member that a SetReplicas removed"
        );
        removed
    }

    /// Pull the slots this replica misses from the next replica peer of
    /// its segment (R8 of `docs/architecture/04-7-segments.md`): the
    /// acceptors dropped them at the segment's `Hold`, and its peers hold
    /// them. A peer serves only chosen records, so any peer is a safe
    /// source (`CanCopy` of `specs/tla/held-floor/HeldFloor.tla`). A pooled
    /// node of the set is never asked: it dropped the segment too, and it
    /// answers with a trim point. The turn moves on at each pull, so every
    /// replica peer is asked in time (`Heals` of `specs/tla/peer-pull/`).
    fn request_peer_catch_up(&mut self) {
        let peers: Vec<NodeId> = self
            .segment_peers()
            .into_iter()
            .filter(|p| !self.in_pool(*p))
            .collect();
        let Some(bound) = self.replica.segment_bound() else {
            return;
        };
        if peers.is_empty() {
            return;
        }
        assert!(!self.trimmed, "a trimmed replica pulls nothing");
        assert!(
            !self.replica.has_ended(),
            "a sealed or moved replica pulls nothing"
        );
        let count = peers.len() as u64;
        let to = peers[usize::try_from(self.peer_turn % count).expect("a small set")];
        assert!(to != self.config.id, "a replica never pulls from itself");
        self.peer_turn += 1;
        probe!(
            reachable,
            "replica: a lagging replica pulls its segment from a peer"
        );
        self.counters.peer_pulls += 1;
        self.pending_messages.push((
            Audience::ReplicasOf {
                segment: bound,
                replicas: ReplicaSet::new([to]),
            },
            Message::CatchUpRequest {
                from: self.config.id,
                from_slot: self.catch_up_need(),
            },
        ));
    }

    /// Serve a peer of the segment (R8): the records this replica holds,
    /// contiguous from `from_slot`, at most a page. Every record it holds
    /// is chosen, so the peer learns only chosen values. A request below
    /// this replica's floor, or from a slot it does not hold, gets nothing:
    /// the peer asks the next peer.
    fn serve_peer(&mut self, to: NodeId, from_slot: Slot) {
        let Some(bound) = self.replica.segment_bound() else {
            return;
        };
        if self.trimmed {
            return;
        }
        // A page is contiguous from the asked slot, so a slot below the
        // floor (no record) gives an empty page and no answer.
        let mut entries: BTreeMap<Slot, (Ballot, Command)> = BTreeMap::new();
        let mut expected = from_slot;
        for (slot, record) in self.records.range(from_slot..) {
            if *slot != expected || entries.len() >= CATCHUP_BATCH {
                break;
            }
            entries.insert(*slot, record.clone());
            expected = Slot(slot.0 + 1);
        }
        if entries.is_empty() {
            return;
        }
        assert!(
            entries.keys().all(|slot| self.replica.is_chosen(*slot)),
            "a replica serves only chosen records"
        );
        assert!(
            entries
                .first_key_value()
                .is_some_and(|(s, _)| *s == from_slot),
            "a page starts where the peer asked"
        );
        probe!(reachable, "replica: a replica serves a peer of its segment");
        self.counters.peer_pages += 1;
        self.pending_messages.push((
            Audience::ReplicasOf {
                segment: bound,
                replicas: ReplicaSet::new([to]),
            },
            Message::CatchUpResponse {
                from: self.config.id,
                entries,
            },
        ));
    }

    fn request_catch_up(&mut self, to: NodeId, from_slot: Slot) {
        // A pull goes to an acceptor, never to a replica (itself included).
        assert!(to != self.config.id, "a replica never pulls from itself");
        assert!(self.in_pool(to), "a replica pulls only from a pooled node");
        assert!(!self.trimmed, "a trimmed replica pulls nothing");
        self.counters.catch_up_requests += 1;
        let open = self.open_catch_up();
        self.catchup_asked = Some(open.map_or(from_slot, |a| a.min(from_slot)));
        self.pending_messages.push((
            Audience::Node(to),
            Message::CatchUpRequest {
                from: self.config.id,
                from_slot,
            },
        ));
    }

    /// Learn `slot` chosen at `ballot` with `command`: persist the record,
    /// hand the fact to the replica, walk the prefix. Idempotent.
    fn learn(&mut self, slot: Slot, ballot: Ballot, command: &Command) {
        // Chosen, applied and truncated here: its effect is in the
        // application's state and its record is gone on purpose.
        if slot < self.floor {
            return;
        }
        // Past the end of the segment this replica keeps (R6), or past the
        // `SetReplicas` that moved it (D10): not its own.
        if self.replica.ended_at().is_some_and(|end| slot >= end) {
            self.counters.past_end += 1;
            return;
        }
        if let Some(known) = self.replica.chosen_at(&self.records, slot) {
            assert!(
                known == command,
                "a slot already chosen at a replica is relearned with the same value"
            );
            self.counters.relearned += 1;
            // A trim-point jump can leave the prefix below a slot already
            // known, so a replay of that slot re-drives the walk, as on a
            // node.
            self.advance();
            return;
        }
        self.pending_writes.push(WriteOp::Learned {
            slot,
            ballot,
            command: command.clone(),
        });
        self.hold(slot, (ballot, command.clone()));
        self.replica.learn(&self.records, slot, command);
        self.faulty.remove(&slot);
        self.counters.learned += 1;
        self.advance();
        // A learned slot is held chosen, or folded away below a truncation.
        if slot >= self.floor {
            assert!(
                self.replica.chosen_at(&self.records, slot) == Some(command),
                "a learned slot is chosen with its value"
            );
        }
        assert!(
            !self.faulty.contains(&slot),
            "a learned slot is no longer faulty"
        );
    }

    /// Walk the contiguous prefix and execute a decided truncation *after*
    /// the walk.
    fn advance(&mut self) {
        // Every faulty record here sits inside the chosen prefix (the boot
        // keeps only those): a hole in the journal fold, so the replica holds
        // the walk until it heals, exactly as a node's does.
        // The coupling a node asserts per applied slot — "the authoritative
        // record carries the applied command" — holds here by construction:
        // the walk reads the command from `records`, which `learn` filled
        // with the very `WriteOp::Learned` it persisted, and the boot scan
        // reads the prefix back from those records.
        let chosen = self.replica.chosen_index();
        let truncate_up_to = self
            .replica
            .advance(&self.records, &mut self.pending_writes);
        self.drop_past_end();
        if let Some(up_to) = truncate_up_to {
            self.compact(up_to);
        }
        self.replica.assert_compacted(&self.records);
        assert!(
            self.replica.chosen_index() >= chosen,
            "a replica's walk never retreats"
        );
    }

    /// Execute a decided truncation on this replica's log, as a node's
    /// `compact` does: clamped to what the journal fold lets go, sealing the
    /// state the dropped slots folded to.
    fn compact(&mut self, up_to: Slot) {
        let Some(highest_drop) = self.replica.compaction_floor(&self.records, up_to) else {
            return;
        };
        let first = Slot(highest_drop.0 + 1).max(self.floor);
        if first <= self.floor {
            return;
        }
        let writes = self.pending_writes.len();
        let sealed = self.replica.truncate(&self.records, first);
        self.drop_below(first);
        self.pending_writes
            .push(WriteOp::Truncate { first, sealed });
        assert!(
            self.pending_writes.len() == writes + 1,
            "a truncation is one durable write"
        );
        self.floor = first;
        self.faulty = self.faulty.split_off(&first);
        assert!(
            self.floor <= self.replica.first_unchosen(),
            "a replica's compaction never drops an undecided slot"
        );
    }

    /// Jump below a peer's trim point (#186): the node's
    /// `on_trimmed_to`, for a replica — drop what lies below `point`, move
    /// the chosen index to at least `point - 1`, raise the floor to `point`,
    /// take the journal state the peer's log folded to below it. A replica
    /// holds no promise, so there is nothing else to leave alone.
    fn trim_to(&mut self, point: Slot, state: JournalState) {
        if point <= self.floor {
            return;
        }
        let old_chosen_index = self.replica.chosen_index();
        self.drop_below(point);
        let sealed = self.replica.trim_to(&self.records, point, state);
        self.floor = point;
        self.faulty = self.faulty.split_off(&point);
        self.pending_writes.push(WriteOp::TrimmedTo {
            point,
            state: sealed,
        });
        self.counters.trim_jumps += 1;
        assert!(
            self.floor == point,
            "a replica's trim jump lands its floor on the point"
        );
        assert!(
            self.replica.chosen_index() >= old_chosen_index,
            "a replica's trim-point jump never rewinds its chosen index"
        );
        assert!(
            self.floor <= self.replica.first_unchosen(),
            "a replica's trim-point jump keeps its floor inside the prefix"
        );
        // A `Commit` learned out of order may sit just above the point.
        self.advance();
    }

    // ---- invariants and accessors ---------------------------------------------

    /// The replica node's own cross-field invariants, plus the replica
    /// role's against its floor.
    ///
    /// # Panics
    ///
    /// Panics when an invariant is broken: a programmer error, never an
    /// operating condition.
    pub(crate) fn assert_invariants(&self) {
        self.belief.assert_invariants(self.config.pool());
        self.assert_heals();
        assert!(
            !self.trimmed || self.replica.segment_bound().is_some(),
            "only a replica bound to a segment finds it released"
        );
        assert!(
            !self.trimmed || self.catchup_asked.is_none(),
            "a trimmed replica asks for nothing"
        );
        assert!(
            self.floor <= self.replica.first_unchosen(),
            "a replica's floor never outruns its chosen prefix"
        );
        self.replica.assert_invariants(self.floor);
        // The records are exactly the slots the replica knows chosen: one
        // copy of the retained log. Compared at both ends, so the check
        // stays O(log n) at every entry point (#619 (O(n) invariants)).
        assert!(
            self.records.keys().next() == self.replica.chosen().first(),
            "a replica's lowest record is its lowest chosen slot"
        );
        assert!(
            self.records.keys().next_back() == self.replica.chosen().last(),
            "a replica's highest record is its highest chosen slot"
        );
        assert!(
            self.records.len() == self.replica.chosen().len(),
            "a replica holds one record per chosen slot"
        );
        assert!(
            self.records.keys().next().is_none_or(|s| *s >= self.floor),
            "no record survives below a replica's floor"
        );
        assert!(
            self.faulty.first().is_none_or(|s| *s >= self.floor),
            "no faulty record survives below a replica's floor"
        );
        assert!(
            self.faulty.iter().all(|s| !self.replica.is_chosen(*s)),
            "a faulty record is one whose chosen value this replica cannot read"
        );
        // The negative space of "never votes": nothing this replica emits
        // is an acceptor's write or a vote.
        assert!(
            !self
                .pending_writes
                .iter()
                .any(|w| matches!(w, WriteOp::Acceptor(_))),
            "a replica never emits an acceptor write"
        );
        assert!(
            self.pending_messages.iter().all(|(audience, m)| match m {
                Message::CatchUpRequest { .. }
                | Message::PreRead { .. }
                | Message::SegmentHeld { .. } => true,
                Message::CatchUpResponse { .. } => {
                    matches!(audience, Audience::ReplicasOf { .. })
                }
                _ => false,
            }),
            "a replica sends nothing but catch-up requests, pre-reads, held reports and pages to its peers"
        );
        assert!(
            self.pending_messages.iter().all(|(_, m)| match m {
                Message::SegmentHeld { from, segment, .. } => {
                    *from == self.config.id
                        && self.replica.is_sealed()
                        && self.replica.segment_bound() == Some(*segment)
                }
                _ => true,
            }),
            "a held report comes from a sealed replica of its segment, in its own name"
        );
        assert!(
            self.quorum_reads
                .pending()
                .iter()
                .all(|r| r.watermarks().keys().all(|id| self.in_pool(*id))),
            "a replica folds no watermark from outside the pool"
        );
    }

    /// The configuration in force: the boot configuration, with its pool
    /// grown by `extend_pool`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn config(&self) -> &Config {
        assert!(
            self.config.pool().windows(2).all(|w| w[0] < w[1]),
            "a replica's pool is sorted with no duplicate, as `in_pool` searches it"
        );
        &self.config
    }

    /// The replica role: the chosen prefix, the journal fold, the chosen gap.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn replica(&self) -> &Replica {
        assert_eq!(
            self.replica.chosen().len(),
            self.records.len(),
            "a replica holds one record per chosen slot"
        );
        &self.replica
    }

    /// Every slot this replica knows chosen with its command, in slot
    /// order, read from its records.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    pub fn chosen_commands(&self) -> impl Iterator<Item = (Slot, &Command)> + '_ {
        self.records.iter().map(|(slot, (_, command))| {
            assert!(
                *slot >= self.floor,
                "a replica holds no record below its floor"
            );
            (*slot, command)
        })
    }

    /// The command chosen at `slot`, if this replica learned it and still
    /// holds it: read from its records, its one copy of the retained log
    /// ([`Replica::chosen_at`] over the records).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn chosen_at(&self, slot: Slot) -> Option<&Command> {
        let command = self.replica.chosen_at(&self.records, slot);
        assert_eq!(
            command.is_some(),
            self.replica.is_chosen(slot),
            "a replica reads a command exactly at a slot it knows chosen"
        );
        assert!(
            command.is_none() || slot >= self.floor,
            "a replica reads a chosen command at or above its floor"
        );
        command
    }

    /// The acceptor configuration this replica believes in force — the one
    /// its quorum reads ask a row of.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn acceptors(&self) -> &AcceptorConfig {
        assert!(
            self.belief.config().is_drawn_from(self.config.pool()),
            "a replica's configuration is drawn from the pool"
        );
        self.belief.config()
    }

    /// Whether this replica found the segment it keeps released while it
    /// lagged (a trim jump proved every write of it below `first_seq`): it
    /// has nothing left to copy, pulls nothing and serves no read
    /// ([`LogRead::NotHeld`](crate::replica::LogRead::NotHeld)).
    ///
    /// # Panics
    ///
    /// If a replica bound to no segment is trimmed: a programmer error.
    #[must_use]
    pub fn is_trimmed(&self) -> bool {
        assert!(
            !self.trimmed || self.replica.segment_bound().is_some(),
            "only a replica bound to a segment finds it released"
        );
        self.trimmed
    }

    /// The compaction floor: the first slot whose record is retained.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn first_slot(&self) -> Slot {
        assert!(
            self.records.keys().next().is_none_or(|s| *s >= self.floor),
            "a replica holds no record below its floor"
        );
        self.floor
    }

    /// A **journal read** (#204) from this replica's journal fold — read
    /// replicas serve `Read` so read load leaves the acceptors. A pure read.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn read_log(&self, from: Seq, limit: usize, max_bytes: usize) -> crate::replica::LogRead {
        // A trimmed replica holds its segment in part, and the journal
        // released all of it: the reader asks elsewhere.
        if self.trimmed {
            return crate::replica::LogRead::NotHeld;
        }
        let read = self.replica.read(&self.records, from, limit, max_bytes);
        if let crate::replica::LogRead::Page(page) = &read {
            assert!(
                page.state == self.replica.journal().view(),
                "a page names the fold's head"
            );
            assert!(page.from == from, "a page starts where the read asked");
        }
        read
    }

    /// The node whose beat this replica heard last, if any.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn leader(&self) -> Option<NodeId> {
        if let Some(leader) = self.leader {
            assert!(self.in_pool(leader), "a replica follows only a pooled node");
        }
        self.leader
    }

    /// The replica that owns `slot`'s client reply
    /// under the configuration it follows ([`AcceptorConfig::reply_owner`],
    /// #754 (counts off the format marker)).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn reply_owner(&self, slot: Slot) -> Option<ReplicaId> {
        let owner = self.belief.config().reply_owner(slot);
        if let Some(owner) = owner {
            assert!(
                owner.is_in(self.belief.config().replica_count()),
                "a reply owner is a deployed replica"
            );
        }
        owner
    }

    /// Monotone counters this incarnation.
    #[must_use]
    pub fn counters(&self) -> ReplicaCounters {
        self.counters
    }

    /// What this replica reports about itself, as plain data
    /// ([`crate::contract::feedback`]; #1564 (journal controller, version 1)).
    #[must_use]
    pub fn feedback(&self) -> crate::contract::feedback::ReplicaFeedback {
        crate::contract::feedback::ReplicaFeedback {
            leader: self.leader(),
            has_read_basis: self.read_basis().is_some(),
            learned: self.counters.learned,
            catch_up_requests: self.counters.catch_up_requests,
        }
    }

    /// The bytes of the records this replica holds in memory, from its
    /// compaction floor up: the sum of their [`Weigh::weight`]. A driver
    /// reads it to bound the memory of the retained log, as on a node
    /// (`ColocatedNode::retained_bytes`; #1153 (retained log memory)).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn retained_bytes(&self) -> u64 {
        assert!(
            !self.records.is_empty() || self.retained_bytes == 0,
            "a replica with no record retains no byte"
        );
        assert!(
            self.records
                .last_key_value()
                .is_none_or(|(_, (_, command))| command.weight() <= self.retained_bytes),
            "the retained bytes bound the newest record's weight"
        );
        self.retained_bytes
    }

    /// Hold the record learned at `slot`, and count its bytes. A replica
    /// holds a slot once: `learn` returns early on a slot already chosen,
    /// and the boot's records below and above the prefix are disjoint.
    fn hold(&mut self, slot: Slot, record: (Ballot, Command)) {
        let added = record.1.weight();
        let before = self.retained_bytes;
        let replaced = self.records.insert(slot, record);
        assert!(replaced.is_none(), "a replica never holds a slot twice");
        self.retained_bytes = before + added;
        assert!(
            self.retained_bytes >= added,
            "the retained bytes hold the record just learned"
        );
    }

    /// Drop every record below `first`, and their bytes.
    fn drop_below(&mut self, first: Slot) {
        let kept = self.records.split_off(&first);
        let dropped: u64 = self
            .records
            .values()
            .map(|(_, command)| command.weight())
            .sum();
        assert!(
            dropped <= self.retained_bytes,
            "the retained bytes hold the weight of every record a prefix drops"
        );
        self.retained_bytes -= dropped;
        self.records = kept;
        assert!(
            self.records
                .first_key_value()
                .is_none_or(|(s, _)| *s >= first),
            "no record survives below a dropped prefix"
        );
    }

    fn clear_pending(&mut self) {
        self.pending_writes.clear();
        self.pending_messages.clear();
        self.pending_read_states.clear();
        self.pending_ended_reads.clear();
        self.pending_heal_reads.clear();
        self.replica.clear_committed();
        assert!(
            self.pending_writes.is_empty(),
            "an advanced batch has no write left"
        );
        assert!(
            self.pending_messages.is_empty(),
            "an advanced batch has no message left"
        );
    }
}

/// The replica's configuration shape, asserted once at boot: the node's
/// rules for the pool and the bootstrap membership, and the one rule that
/// makes it a replica — its id is **outside** the pool.
///
/// # Panics
///
/// If the pool or the bootstrap membership is empty, unsorted or
/// duplicated, if the membership leaves the pool, or if the pool names this
/// replica.
fn assert_replica_config_shape(config: &Config) {
    config.assert_valid();
    assert!(
        config.pool().binary_search(&config.id).is_err(),
        "a replica is never in the node pool"
    );
}

#[cfg(test)]
mod tests;
pub use ready::ReplicaReady;
