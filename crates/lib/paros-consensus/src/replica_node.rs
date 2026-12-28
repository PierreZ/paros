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
//!   `CatchUpResponse` its own requests draw, the `TrimmedTo` a node serves
//!   when it asked below that node's trim point (both also from the former
//!   store of its place, [`ReplicaNode::hear_former`]), `Heartbeat` — for the
//!   commit watermark, the leader hint and, on a matchmaker deployment, the
//!   configuration in force and the read basis, never the ballot — a
//!   `CatchUpRequest` of a node or of a peer replica, and a reader's
//!   `Read`. Every other message is not a replica's to hear and is ignored.
//! - **Out:** `CatchUpRequest`, to the beat's sender when its watermark is
//!   ahead of this replica's prefix, and on the driver's tick while a faulty
//!   record is open; `ChosenWatermark`, the answer to each beat: the
//!   watermark of its learned log, which the batch that carries it covers
//!   with an fsync ([`WriteOp::Report`]); `CatchUpResponse` or `TrimmedTo`
//!   to a learner that asks (D7 of `docs/design/paper-departures.md`: below the
//!   leader's floor point the acceptors hold no vote, and the learners
//!   heal one another); `ReadRefused`, to a reader whose read basis is
//!   older than this replica's.
//! - **Reads:** the journal read ([`ReplicaNode::read_log`], #185) is served
//!   from this replica's own chosen prefix, so read load leaves the
//!   acceptors; the leaderless read (§3.4) is a client's
//!   ([`crate::reader::Reader`]): it sends `Read<x, i>` here, and
//!   [`ReplicaReady::read_states`] surfaces the read once *this replica's*
//!   prefix covers `i`.
//! - **Durable:** the learned log, as the replica half of a node keeps it —
//!   the relaxed [`WriteOp::Learned`] and [`WriteOp::SetChosenIndex`]
//!   (a crash may lose what no fsync covered, and the replica learns it
//!   again), and the floor-moving
//!   [`WriteOp::Truncate`] / [`WriteOp::TrimmedTo`] — never an
//!   [`WriteOp::Acceptor`] op. A boot scan reads it back through the same
//!   [`Storage`] port and `Replica::from_boot` rebuilds the prefix and
//!   the sealed journal state as it does on a node.
//! - **The walk:** [`ReplicaReady::committed`] in contiguous slot order, the
//!   slots the prefix just moved over — reported by the driver, handed to no
//!   application (#186: the client folds what it reads).
//! - **Execution and the reply.** As in Compartmentalized Paxos §3.3, a
//!   replica executes each chosen batch: the journal state machine runs
//!   each request alone, through the client table. One replica, `slot %
//!   replica_count` ([`crate::membership::ReplicaId::replier_of`]), sends
//!   the results of the slot to an unbatcher ([`ReplicaReady::results`]);
//!   the proposer holds no waiter for a request of a client. Every replica
//!   of the tier answers a **copy** of a client's last request, whatever
//!   its slot (frankenpaxos `Replica.executeCommand`): while a replica is
//!   down, the clients of its slots get their answers with a re-send, from
//!   each other replica that applies its slot. A `ReplicaNode` also serves leaderless reads
//!   on the chosen log (§3.4).
//!
//! # The couplings: what still ties an acceptor to a chosen index?
//!
//! #144 introduced the *bare acceptor*, an acceptor that shed the
//! application and stayed a learner; #186 made every acceptor one, since
//! paros runs no application at all. Compartmentalized Paxos §3.3 asks for
//! less: an acceptor only votes (#1791 (C5 code)). Here is each place where
//! `ColocatedNode` lets its acceptor half read the replica half, or the
//! other way round, and what is left of it.
//!
//! **Gone:** the chosen log is no longer the acceptor's records.
//! `mark_chosen` (`node/learn.rs`) writes the replica's learned log
//! ([`WriteOp::Learned`]), the boot rebuilds the chosen prefix from it, and
//! catch-up is served from it (`serve_catchup`, `node/catch_up.rs`), so a
//! node serves what its replica learned, as a `ReplicaNode` does. The
//! acceptor floor follows the **floor point** (`node/watermark.rs`,
//! `301b57d:specs/tla/replica-watermark/`): each learner reports the watermark of
//! its learned log, durable, on a beat answer; the leader takes the
//! (f+1)-th highest report (over the replica tier when the configuration
//! in force has one, else over its members) and carries it on its beats,
//! and every node drops its votes below it. Below the floor point the
//! learned logs of f+1 learners are the only copies of a slot.
//! A learn writes no vote, and the matchmaker GC fence counts the acceptor
//! floors of a Phase-2 quorum of `C_b` (Matchmaker Paxos §3.5, scenario 3,
//! #1781 (GC on the learners' watermark)): below them `f + 1` learners hold
//! each slot, and the quorum refuses a Phase 1 there. Those learners can all
//! be members of an old configuration, so GC also waits until the floor point
//! over the learners of `C_b` is above the fence (`node/gc.rs`).
//!
//! **Still load-bearing:**
//!
//! 1. **A leader does no work below the floor of its own replica**
//!    (`ColocatedNode::settled_floor`, `node/watermark.rs`). A decided
//!    `Truncate` is executed when the contiguous walk *applies* it
//!    (`ColocatedNode::compact`, "compaction never drops an undecided
//!    slot"), and a trim-point jump takes the floor of a peer. Below it the
//!    replica holds what the slots folded to, so its leadership proposes
//!    and repairs nothing there. The acceptor floor stays: one replica is
//!    not `f + 1`, so the votes stay until the floor point passes them.
//! 2. **The recovery pump skips a slot chosen underneath a page**
//!    (`pump_leader_recovery`, `node/election.rs`): a recovered slot that
//!    its replica learned is not proposed again. A move's Phase 1 bypass
//!    (`node/reconfigure.rs`) needs it: its recovery starts at the chosen
//!    prefix and fills the slots it does not carry. The campaign itself
//!    reads no replica: it asks Phase 1 from the floor point, and a
//!    faulty-reported slot stays in the CTRL repair probe until a floor
//!    point passes it (#1791 (C5 code)).
//! 3. **The journal fold** (#204, `Replica::truncate`, the `state` of a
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
//!
//! Hard `assert!`s throughout (the crate's `AGENTS.md`, *Hard `assert!` only*).

pub mod ready;

use std::collections::{BTreeMap, BTreeSet};

use crate::belief::{Belief, Judgement};
use crate::contract::config::Config;
use crate::contract::limits::{CATCHUP_BATCH, Limits, READ_BATCH, READ_TTL_TICKS, TABLE_PAGE};
use crate::contract::message::{Audience, Message, Party, ReadAt};
use crate::contract::reply::ResultBatch;
use crate::contract::storage::Storage;
use crate::contract::write::{MustSync, WriteOp};
use crate::journal::state::JournalState;
use crate::journal::{ClientId, Command, Seq};
use crate::membership::{AcceptorConfig, MAX_ROLE_COUNT, ReaderId, ReplicaId};
use crate::quorum_read::{HeldReads, ReadBasis};
use crate::replica::catch_up::serve::{Served, SlotPage, TablePage, serve};
use crate::replica::catch_up::{CatchUp, Page};
use crate::replica::learned::{LearnedBoot, LearnedLog};
use crate::replica::window::OldPulls;
use crate::replica::{Answers, Replica, UnbatcherTurn, WithRecalled};
use crate::types::{Ballot, NodeId, Slot};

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
    /// `CatchUpRequest`s of a peer answered.
    pub served: u64,
    /// Trim-point jumps taken (#186).
    pub trim_jumps: u64,
    /// Reads held here (`Read<x, i>`, §3.4).
    pub reads: u64,
    /// Linearizable reads refused on a basis older than this replica's.
    pub refused_reads: u64,
    /// Basis asks or refusals left unanswered for want of a read basis
    /// (#260): no beat heard yet this incarnation, on a matchmaker
    /// deployment.
    pub reads_without_basis: u64,
    /// Messages that are not a replica's to hear (`Prepare`, `Accept`, …),
    /// or a beat from outside the pool.
    pub ignored: u64,
}

/// A replica that is not an acceptor: learns and serves reads, never votes. See the
/// module doc. Driven through the same `step` / `tick` → `ready` → `advance`
/// shape as every other handle.
#[derive(Clone, Debug)]
pub struct ReplicaNode {
    /// Its place in the replica tier: it answers the clients of each slot
    /// `s` with `s % replica_count == id` ([`ReplicaId::replier_of`]), and
    /// a copy of a request in any slot.
    id: ReplicaId,
    /// Who this replica is (outside the pool), the acceptors it pulls from
    /// before it has heard a leader, and the deployment's replica count.
    config: Config,
    /// The chosen prefix, the walk, the journal fold.
    replica: Replica,
    /// The learned log: the replica's one copy of the retained log, its
    /// floor and the records a boot read faulty (pulled again on the tick
    /// until a catch-up replay heals them). Its [`Replica`] reads the
    /// commands through the [`ChosenLog`](crate::replica::ChosenLog) port.
    log: LearnedLog,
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
    /// The reads this replica holds until its prefix covers them (§3.4),
    /// and the reads served this batch.
    held_reads: HeldReads,
    /// The page sizes this replica runs under, fixed at boot
    /// ([`ReplicaNode::new`]).
    limits: Limits,
    /// Logical time, for the reads' TTL.
    tick_count: u64,
    pending_writes: Vec<WriteOp>,
    pending_messages: Vec<(Audience, Message)>,
    /// The result batches it answers clients with this batch.
    pending_results: Vec<ResultBatch>,
    /// The turn over the unbatchers that the result batches follow.
    unbatcher_turn: UnbatcherTurn,
    counters: ReplicaCounters,
    /// The open pull of this replica's learner: a `TrimmedTo` is taken only
    /// when it answers a request below its point, as on a node. Volatile.
    catch_up: CatchUp,
    /// The highest watermark this replica reported this incarnation,
    /// synced before it left (`WriteOp::Report`). Volatile.
    reported: Slot,
    /// The requests of learners that wait for records below the window.
    /// Volatile: a learner asks again.
    old_pulls: OldPulls,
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
    /// The replica runs under `limits` for this incarnation: its apply page.
    /// `id` is its place in the replica tier, the slots whose clients it
    /// answers. A tier of `n` replicas has the ids `0..n`; the replica of an
    /// id outside them answers no slot.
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
    pub fn new<S: Storage>(id: ReplicaId, storage: &S, limits: Limits) -> Self {
        limits.assert_valid();
        let (hard_state, config) = storage.initial_state();
        assert_replica_config_shape(&config);
        let chosen_index = hard_state.chosen_index;
        let first_unchosen = chosen_index.map_or(Slot(0), |ci| Slot(ci.0 + 1));
        let LearnedBoot { log, window, above } =
            LearnedLog::boot(storage, format_args!("replica {}", id.0), first_unchosen);
        let floor = log.floor();
        let mut replica =
            Replica::from_boot(chosen_index, floor, storage.sealed_state(), &log, window);
        replica.set_apply_page(limits.apply_page);
        let belief = Belief::new(config.bootstrap(), config.has_matchmakers());
        let mut node = Self {
            id,
            config,
            replica,
            log,
            leader: None,
            belief,
            held_reads: HeldReads::new(),
            limits,
            tick_count: 0,
            pending_writes: Vec::new(),
            pending_messages: Vec::new(),
            pending_results: Vec::new(),
            unbatcher_turn: UnbatcherTurn::default(),
            counters: ReplicaCounters::default(),
            catch_up: CatchUp::default(),
            reported: Slot(0),
            old_pulls: OldPulls::default(),
        };
        for (slot, record) in above {
            let command = record.1.clone();
            node.log.hold(slot, record);
            node.replica.learn(&node.log, slot, &command);
        }
        node.advance();
        // The boot read-back of the learner's durable writes: the prefix
        // resumes at or past the durable chosen index, above the floor.
        assert!(
            node.replica.chosen_index() >= chosen_index,
            "a replica's boot never rewinds the durable chosen index"
        );
        assert!(
            node.log.faulty().iter().all(|s| *s >= floor),
            "a replica's faulty records lie above its floor"
        );
        node.assert_invariants();
        node
    }

    /// The learner's durable watermarks, captured at an entry point and
    /// compared at its exit: the chosen index and the floor only rise.
    fn marks(&self) -> (Option<Slot>, Slot) {
        let marks = (self.replica.chosen_index(), self.log.floor());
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
        assert!(
            self.log.floor() >= before.1,
            "a replica's floor never decreases"
        );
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
            // pooled node or by the former store of this place, and a page
            // only up to the bound a correct server cuts it at.
            Message::Commit {
                from,
                ballot,
                slot,
                command,
            } => {
                if self.is_party_addressable(from) {
                    self.learn(slot, ballot, &command);
                    assert!(
                        slot < self.log.floor() || self.replica.is_chosen(slot),
                        "a taught decision is held chosen or lies below the floor"
                    );
                } else {
                    self.counters.ignored += 1;
                }
            }
            Message::CatchUpResponse {
                from,
                entries,
                ends,
            } => {
                if self.gives_history(from) && entries.len() <= CATCHUP_BATCH {
                    for (slot, (ballot, command)) in entries {
                        self.learn(slot, ballot, &command);
                    }
                    // As a node does: the end of an answer asks for the next
                    // slots at once while a beat told of more.
                    if self.catch_up.asks_more(ends, self.replica.chosen_index()) {
                        self.request_catch_up(from, self.replica.first_unchosen());
                    }
                } else {
                    self.counters.ignored += 1;
                }
            }
            Message::TrimmedTo {
                from,
                point,
                state,
                start,
                next,
            } => self.on_trimmed_to(from, point, state, start, next),
            // A replica is no acceptor: the floor point is not for it, and it
            // reads from the GC floor only if GC still waits for its report
            // (`ColocatedNode::marks_wait`).
            Message::Heartbeat {
                from,
                ballot,
                commit,
                config,
                fence,
                gc_floor,
                floor: _,
                beat,
            } => {
                let waits = (config.is_some() && gc_floor.is_none())
                    || self.log.is_full(self.limits.window_bytes, self.reported);
                self.on_heartbeat(from, ballot, (beat, waits), commit, config, fence);
            }
            Message::CatchUpRequest {
                from,
                from_slot,
                table_from,
            } => self.on_catchup_request(from, from_slot, table_from),
            Message::Read { reply_to, ctxs, at } => self.on_read(reply_to, &ctxs, at),
            _ => self.counters.ignored += 1,
        }
        self.serve_held_reads();
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// The page sizes this replica runs under, fixed at boot.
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
        self.replica.tick_held_points();
        self.held_reads.expire(self.tick_count, READ_TTL_TICKS);
        self.serve_held_reads();
        let first_faulty = self.log.faulty().first().copied();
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

    /// A reader's `Read<x, i>` for the reads `ctxs` (Compartmentalized
    /// Paxos §3.4): a linearizable read on a basis older than this
    /// replica's, and a basis ask, get this replica's basis
    /// ([`Message::ReadRefused`]); any other read waits until this
    /// replica's prefix covers its index, then surfaces through
    /// [`ReplicaReady::read_states`]. A replica with no basis answers a
    /// basis ask with nothing.
    fn on_read(&mut self, reply_to: ReaderId, ctxs: &[u64], at: ReadAt) {
        // A reader is a client in its own namespace: the driver routes the
        // answer and drops a reader it does not know. A read batch is
        // bounded.
        if ctxs.len() > READ_BATCH {
            self.counters.ignored += 1;
            return;
        }
        let basis = self.read_basis();
        let index = match at {
            ReadAt::Basis => None,
            ReadAt::Linearizable { since, .. }
                if basis.as_ref().is_some_and(|b| b.since > since) =>
            {
                None
            }
            ReadAt::Linearizable { index, .. } | ReadAt::AtLeast(index) => Some(index),
        };
        if let Some(index) = index {
            self.held_reads.hold(
                reply_to,
                ctxs,
                index,
                matches!(at, ReadAt::Linearizable { .. }),
                self.tick_count,
            );
            self.counters.reads += ctxs.len() as u64;
            return;
        }
        let Some(basis) = basis else {
            self.counters.reads_without_basis += 1;
            return;
        };
        self.counters.refused_reads += ctxs.len() as u64;
        self.pending_messages.push((
            Audience::Reader(reply_to),
            Message::ReadRefused {
                from: self.config.id,
                ctxs: ctxs.to_vec(),
                config: basis.config().clone(),
                since: basis.since,
                fence: basis.fence,
            },
        ));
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
        (beat, waits): (u64, bool),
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
        if self.catch_up.first_of(ballot, beat) {
            let pulls = self.catch_up.heard_beat(commit);
            // The slot of a fold that waits is held already.
            let behind = commit > self.replica.chosen_index() && !self.replica.fold_waits();
            if pulls && behind {
                self.request_catch_up(from, self.replica.first_unchosen());
            }
        }
        // The replica's report answers the beat (frankenpaxos's
        // `ChosenWatermark`), synced before it leaves. It names the beat, so
        // the leader tells it from an answer of the store that this place of
        // the tier had before. Between two rises (`Limits::mark`) it
        // repeats the last synced report.
        let need = self.catch_up_need();
        let watermark = self.limits.mark(self.reported, need, beat, waits);
        if watermark > self.reported {
            self.pending_writes.push(WriteOp::Report(watermark));
            self.reported = watermark;
        }
        self.pending_messages.push((
            Audience::Node(from),
            Message::ChosenWatermark {
                from: self.config.id,
                replica: self.id,
                ballot,
                beat,
                watermark,
            },
        ));
        assert!(
            watermark <= self.reported,
            "a reported watermark is synced before it leaves"
        );
    }

    /// A learner's pull (D7 of `docs/design/paper-departures.md`: a replica heals from
    /// a peer replica below the leader's floor point): the page of this
    /// replica's learned log from `from_slot`, or its trim point. The learner
    /// is a node of the pool, another replica of the tier, or the replica that
    /// has the place of this one now, under the same id
    /// ([`ReplicaNode::hear_former`]). The driver routes the answer, and this
    /// replica cannot tell them apart.
    fn on_catchup_request(&mut self, from: NodeId, from_slot: Slot, table_from: Option<ClientId>) {
        self.old_pulls.forget(from);
        if (self.old_pulls).defer(&self.replica, &self.log, (from, from_slot, table_from)) {
            return;
        }
        let writes = self.pending_writes.len();
        let me = self.config.id;
        match serve(
            &mut self.replica,
            &self.log,
            (from, from_slot, table_from),
            &self.limits,
        ) {
            Some(Served::Trimmed { point, pages }) => {
                for TablePage { state, start, next } in pages {
                    self.pending_messages.push((
                        Audience::Node(from),
                        Message::TrimmedTo {
                            from: me,
                            point,
                            state,
                            start,
                            next,
                        },
                    ));
                }
            }
            Some(Served::Slots(pages)) => {
                for SlotPage { entries, last } in pages {
                    self.pending_messages.push((
                        Audience::Node(from),
                        Message::CatchUpResponse {
                            from: me,
                            entries,
                            ends: last.then_some(from_slot),
                        },
                    ));
                }
            }
            None => return,
        }
        self.counters.served += 1;
        assert!(
            self.pending_writes.len() == writes,
            "serving catch-up writes nothing"
        );
    }

    /// The reads this replica holds until its prefix covers them (§3.4),
    /// for drivers / oracles.
    #[must_use]
    pub fn held_reads(&self) -> &HeldReads {
        &self.held_reads
    }

    /// The read basis of this replica (#260, [`ReadBasis`]), which it hands
    /// a reader whose basis is older: on a matchmaker deployment the last
    /// won leadership's beat (`None` before the first), on plain
    /// Multi-Paxos the static configuration with no fence.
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
    /// the pool; a plain beat carries none).
    fn learn_config(&mut self, ballot: Ballot, config: Option<AcceptorConfig>) {
        let since = self.belief.since();
        if self.belief.learn(ballot, config, self.config.pool()) != Judgement::Learn {
            return;
        }
        assert!(
            self.belief.since() > since,
            "a learned configuration is strictly newer"
        );
        assert!(
            self.belief.config().is_drawn_from(self.config.pool()),
            "a replica's configuration is drawn from the pool"
        );
    }

    /// Serve every held read this replica's prefix covers.
    fn serve_held_reads(&mut self) {
        let replica = &self.replica;
        self.held_reads.serve(|index| replica.covers(index));
    }

    /// The former store of this place holds every slot below `holds`: an
    /// earlier machine had the place, and came back with its disk (Matchmaker
    /// Paxos §5, where a new replica copies the state of another one). A
    /// replica that misses one of these slots pulls it from there. The store
    /// can hold the last copy: the acceptors dropped their votes on its
    /// reports, and the nodes that learned the slots can be gone.
    ///
    /// The former store has the id of this replica, so the request names this
    /// replica as its audience and its sender. The driver sends it to the
    /// former store. That store is quiet: it hears no beat and reports
    /// nothing, and tells what it holds again until this replica holds as much.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(replica = self.config.id.0, holds = holds.0)))]
    pub fn hear_former(&mut self, holds: Slot) {
        let marks = self.marks();
        let need = self.catch_up_need();
        // The slot of a fold that waits is held already.
        if need < holds && !self.replica.fold_waits() {
            let last = holds.0.checked_sub(1).map(Slot);
            if self.catch_up.heard_beat(last) {
                self.request_catch_up(self.config.id, need);
                probe!(
                    sometimes,
                    true,
                    "catch-up: a replica pulls from the former store of its place"
                );
            }
        }
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    fn in_pool(&self, id: NodeId) -> bool {
        self.config.pool().binary_search(&id).is_ok()
    }

    /// Whether `id` may give this replica a part of the chosen log: a pooled
    /// node, or the former store of its place ([`ReplicaNode::hear_former`]),
    /// which has the same id. Another replica of the tier gives it nothing.
    fn gives_history(&self, id: NodeId) -> bool {
        id == self.config.id || self.in_pool(id)
    }

    /// Whether `party` may teach a decision: a pooled node, or a proxy
    /// leader of the deployment's proxy namespace (as on a node).
    fn is_party_addressable(&self, party: Party) -> bool {
        match party {
            Party::Node(node) => self.in_pool(node),
            Party::Proxy(proxy) => proxy.is_in(MAX_ROLE_COUNT),
            Party::Reader(_) => false,
        }
    }

    /// A trim point: only of a peer that [gives history](Self::gives_history),
    /// and only as the answer to a request of this replica below the point. An unasked point (a peer
    /// that pushes its prefix) makes the replica ask that peer.
    fn on_trimmed_to(
        &mut self,
        from: NodeId,
        point: Slot,
        state: JournalState,
        start: Option<ClientId>,
        next: Option<ClientId>,
    ) {
        if !self.gives_history(from)
            || point <= self.log.floor()
            || state.clients.len() > TABLE_PAGE
        {
            self.counters.ignored += 1;
            return;
        }
        let need = self.catch_up_need();
        if !self.catch_up.takes_trim(need, point) {
            // The slots below the point came by other means: only the first
            // page of the table asks for the slots that follow. The later
            // pages ask nothing, and the pull of the next beat does.
            if point > need || start.is_none() {
                self.request_catch_up(from, need);
            }
            return;
        }
        // A client table larger than one page crosses in several pages of
        // one point: the replica gathers them, as a node does.
        let state = match self
            .catch_up
            .take_page(point, state, start, next, &self.limits)
        {
            Page::Whole(state) => state,
            Page::More(_) => return,
            Page::Ended(_) | Page::Restart => {
                self.request_catch_up(from, self.catch_up_need());
                return;
            }
            Page::Ignore => {
                self.counters.ignored += 1;
                return;
            }
        };
        self.trim_to(point, state);
        self.catch_up.answered();
        // The walk after the jump may apply a `Truncate` above the point.
        assert!(self.log.floor() >= point, "an asked trim point is taken");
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
            .log
            .faulty()
            .first()
            .map_or(first_unchosen, |faulty| (*faulty).min(first_unchosen));
        assert!(
            need <= first_unchosen,
            "the need is at or below the first unchosen slot"
        );
        assert!(
            need >= self.log.floor(),
            "a replica never misses a slot below its floor"
        );
        need
    }

    fn request_catch_up(&mut self, to: NodeId, from_slot: Slot) {
        assert!(
            self.gives_history(to),
            "a replica pulls only from a pooled node, or from the former store of its place"
        );
        self.counters.catch_up_requests += 1;
        let need = self.catch_up_need();
        self.catch_up.ask(need, from_slot);
        self.pending_messages.push((
            Audience::Node(to),
            Message::CatchUpRequest {
                from: self.config.id,
                from_slot,
                table_from: self.catch_up.table_from(need),
            },
        ));
    }

    /// Learn `slot` chosen at `ballot` with `command`: persist the record,
    /// hand the fact to the replica, walk the prefix. Idempotent.
    fn learn(&mut self, slot: Slot, ballot: Ballot, command: &Command) {
        // Chosen, applied and truncated here: its effect is in the
        // application's state and its record is gone on purpose.
        if slot < self.log.floor() {
            return;
        }
        if slot < self.replica.window() && !self.log.faulty().contains(&slot) {
            // Learned before, and only on disk.
            self.counters.relearned += 1;
            self.advance();
            return;
        }
        if let Some(known) = self.replica.chosen_at(&self.log, slot) {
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
        let window = self.replica.window();
        self.log
            .learn(window, slot, ballot, command, &mut self.pending_writes);
        self.replica.learn(&self.log, slot, command);
        self.counters.learned += 1;
        self.advance();
        // A learned slot is held chosen, or folded away below a truncation.
        if slot >= self.log.floor() {
            assert!(
                self.replica.chosen_at(&self.log, slot) == Some(command),
                "a learned slot is chosen with its value"
            );
        }
        assert!(
            !self.log.faulty().contains(&slot),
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
        let walked = self.replica.committed().len();
        let truncate_up_to = self.replica.advance(&self.log, &mut self.pending_writes);
        self.answer_clients(walked);
        if let Some(up_to) = truncate_up_to {
            self.compact(up_to);
        }
        self.replica.assert_compacted(&self.log);
        assert!(
            self.replica.chosen_index() >= chosen,
            "a replica's walk never retreats"
        );
    }

    /// Answer the clients of the slots the walk applied past `walked`
    /// (Compartmentalized Paxos §3.3, frankenpaxos `Replica.executeCommand`):
    /// this replica answers every request of a slot `s` when
    /// `s % replica_count` names it, under the count of the configuration
    /// it believes in force, and the copies ([`Answers::Copies`]) of every
    /// other slot. Two replicas that disagree on the count can both answer a
    /// slot, or neither, and a copy gets one answer from each replica: the
    /// client keeps the first one. The client's re-send heals a missing
    /// reply, also while a replica is down. A replica of an id outside the
    /// tier answers nothing.
    fn answer_clients(&mut self, walked: usize) {
        let count = self.belief.config().replica_count();
        let unbatchers = self.config.unbatcher_count;
        if !usize::try_from(self.id.0).is_ok_and(|id| id < count) {
            return;
        }
        let mut answered = (false, false);
        for committed in &self.replica.committed()[walked..] {
            let answers = if ReplicaId::replier_of(committed.slot, count) == Some(self.id) {
                Answers::Every
            } else {
                Answers::Copies
            };
            if let Some(batch) = self.unbatcher_turn.batch(committed, answers, unbatchers) {
                self.pending_results.push(batch);
                match answers {
                    Answers::Every => answered.0 = true,
                    Answers::Copies => answered.1 = true,
                }
            }
        }
        probe!(
            sometimes,
            answered.0,
            "reply: the replica of a slot answers its clients"
        );
        probe!(
            sometimes,
            answered.1,
            "reply: a replica answers a copy in a slot of another one"
        );
    }

    /// Execute a decided truncation on this replica's log, as a node's
    /// `compact` does: clamped to what the journal fold lets go, sealing the
    /// state the dropped slots folded to.
    fn compact(&mut self, up_to: Slot) {
        let Some(highest_drop) = self.replica.compaction_floor(&self.log, up_to) else {
            return;
        };
        let first = Slot(highest_drop.0 + 1).max(self.log.floor());
        if first <= self.log.floor() {
            return;
        }
        if !self.replica.may_cut(&self.log, first) {
            return;
        }
        let writes = self.pending_writes.len();
        let sealed = self.replica.truncate(&self.log, first);
        self.log.drop_below(first);
        self.pending_writes
            .push(WriteOp::Truncate { first, sealed });
        self.answer_old_pulls();
        assert!(
            self.pending_writes.len() == writes + 1,
            "a truncation is one durable write"
        );
        assert!(
            self.log.floor() <= self.replica.first_unchosen(),
            "a replica's compaction never drops an undecided slot"
        );
    }

    /// Jump below a peer's trim point (#186): the node's
    /// `on_trimmed_to`, for a replica — drop what lies below `point`, move
    /// the chosen index to at least `point - 1`, raise the floor to `point`,
    /// take the journal state the peer's log folded to below it. A replica
    /// holds no promise, so there is nothing else to leave alone.
    fn trim_to(&mut self, point: Slot, state: JournalState) {
        if point <= self.log.floor() {
            return;
        }
        let old_chosen_index = self.replica.chosen_index();
        let sealed = self.replica.trim_to(&self.log, point, state);
        self.log.drop_below(point);
        self.pending_writes.push(WriteOp::TrimmedTo {
            point,
            state: sealed,
        });
        self.counters.trim_jumps += 1;
        self.answer_old_pulls();
        assert!(
            self.log.floor() == point,
            "a replica's trim jump lands its floor on the point"
        );
        assert!(
            self.replica.chosen_index() >= old_chosen_index,
            "a replica's trim-point jump never rewinds its chosen index"
        );
        assert!(
            self.log.floor() <= self.replica.first_unchosen(),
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
        assert!(
            self.log.floor() <= self.replica.first_unchosen(),
            "a replica's floor never outruns its chosen prefix"
        );
        self.replica.assert_invariants(self.log.floor());
        self.old_pulls.assert_invariants(self.log.floor());
        let retained = self.replica.chosen_in_memory(self.log.faulty());
        // The records are exactly the slots the replica knows chosen, from its
        // window up: one
        // copy of the retained log. Compared at both ends, so the check
        // stays O(log n) at every entry point (#619 (O(n) invariants)).
        assert!(
            self.log.records().keys().next() == retained.first,
            "a replica's lowest record is its lowest chosen slot"
        );
        assert!(
            self.log.records().keys().next_back() == retained.last,
            "a replica's highest record is its highest chosen slot"
        );
        assert!(
            self.log.records().len() == retained.count,
            "a replica holds one record per chosen slot"
        );
        assert!(
            self.log
                .records()
                .keys()
                .next()
                .is_none_or(|s| *s >= self.log.floor()),
            "no record survives below a replica's floor"
        );
        assert!(
            self.log
                .faulty()
                .first()
                .is_none_or(|s| *s >= self.log.floor()),
            "no faulty record survives below a replica's floor"
        );
        assert!(
            self.log
                .faulty()
                .iter()
                .all(|s| !self.replica.is_chosen(*s)),
            "a faulty record is one whose chosen value this replica cannot read"
        );
        // The negative space of "never votes": nothing this replica emits
        // is an acceptor's write or a vote.
        assert!(
            !self
                .pending_writes
                .iter()
                .any(|w| matches!(w, WriteOp::Acceptor(_) | WriteOp::AcceptorFloor(_))),
            "a replica never emits an acceptor write"
        );
        assert!(
            self.pending_messages.iter().all(|(_, m)| matches!(
                m,
                Message::CatchUpRequest { .. }
                    | Message::CatchUpResponse { .. }
                    | Message::TrimmedTo { .. }
                    | Message::ChosenWatermark { .. }
                    | Message::ReadRefused { .. }
            )),
            "a replica sends nothing but catch-up, its report and read refusals"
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
            self.replica.chosen_in_memory(self.log.faulty()).count,
            self.log.records().len(),
            "a replica holds one record per chosen slot"
        );
        &self.replica
    }

    /// Every slot this replica knows chosen with its command, in slot
    /// order, read from its records. The slots below the window
    /// ([`Replica::window`]) are only on disk, and not here.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    pub fn chosen_commands(&self) -> impl Iterator<Item = (Slot, &Command)> + '_ {
        self.log.records().iter().map(|(slot, (_, command))| {
            assert!(
                *slot >= self.log.floor(),
                "a replica holds no record below its floor"
            );
            (*slot, command)
        })
    }

    /// The command chosen at `slot`, if this replica learned it and still
    /// holds it: read from its records, its one copy of the retained log
    /// (`Replica::chosen_at` over the records). `None` below the window
    /// ([`Replica::window`]) too, where the record is only on disk.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn chosen_at(&self, slot: Slot) -> Option<&Command> {
        if slot < self.replica.window() {
            return None;
        }
        let command = self.replica.chosen_at(&self.log, slot);
        assert_eq!(
            command.is_some(),
            self.replica.is_chosen(slot),
            "a replica reads a command exactly at a slot it knows chosen"
        );
        assert!(
            command.is_none() || slot >= self.log.floor(),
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

    /// The compaction floor: the first slot whose record is retained.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn first_slot(&self) -> Slot {
        assert!(
            self.log
                .records()
                .keys()
                .next()
                .is_none_or(|s| *s >= self.log.floor()),
            "a replica holds no record below its floor"
        );
        self.log.floor()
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
        let read = self.replica.read(&self.log, from, limit, max_bytes);
        if let crate::replica::LogRead::Page(page) = &read {
            assert!(
                page.state == self.replica.journal_view(),
                "a page names the fold's head"
            );
            assert!(page.from == from, "a page starts where the read asked");
        }
        read
    }

    /// [`ReplicaNode::read_log`] with the `recalled` records that the driver
    /// read from its learned log, after the read answered
    /// [`LogRead::OnDisk`](crate::replica::LogRead::OnDisk).
    ///
    /// # Panics
    ///
    /// As [`ReplicaNode::read_log`].
    #[must_use]
    pub fn read_log_with(
        &self,
        recalled: &BTreeMap<Slot, (Ballot, Command)>,
        from: Seq,
        limit: usize,
        max_bytes: usize,
    ) -> crate::replica::LogRead {
        let log = &self.log;
        self.replica
            .read(&WithRecalled { log, recalled }, from, limit, max_bytes)
    }

    /// The slots whose records this replica waits for, as
    /// [`crate::ColocatedNode::recalls`].
    #[must_use]
    pub fn recalls(&self) -> Vec<Slot> {
        self.old_pulls.recalls(&self.replica, &self.log)
    }

    /// The slots below the window learned again whose record no fsync covers
    /// yet: memory holds these records too.
    #[must_use]
    pub fn healed(&self) -> &BTreeSet<Slot> {
        self.log.healed()
    }

    /// Take the learned `records` that the driver read for
    /// [`ReplicaNode::recalls`], as [`crate::ColocatedNode::recalled`].
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(replica = self.config.id.0, records = records.len())))]
    pub fn recalled(&mut self, records: BTreeMap<Slot, (Ballot, Command)>) {
        let marks = self.marks();
        self.log.recall(self.replica.window(), records);
        self.advance();
        self.answer_old_pulls();
        self.serve_held_reads();
        self.log.forget_recalled(self.replica.fold_reads());
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// Answer the requests that waited for old records and no longer do, as
    /// the node's method of this name.
    fn answer_old_pulls(&mut self) {
        for (from, from_slot, table_from) in self.old_pulls.take_ready(&self.replica, &self.log) {
            self.on_catchup_request(from, from_slot, table_from);
        }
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

    /// Monotone counters this incarnation.
    #[must_use]
    pub fn counters(&self) -> ReplicaCounters {
        self.counters
    }

    /// The bytes of the records this replica holds in memory, from its
    /// compaction floor up: the sum of their [`crate::types::Weigh::weight`]. A driver
    /// reads it to bound the memory of the retained log, as on a node
    /// (`ColocatedNode::retained_bytes`; #1153 (retained log memory)).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn retained_bytes(&self) -> u64 {
        let bytes = self.log.retained_bytes();
        assert!(
            !self.log.records().is_empty() || bytes == 0,
            "a replica with no record retains no byte"
        );
        bytes
    }

    /// Let go of the oldest records past the memory limit, as a node does. A
    /// replica casts no vote, so its last report alone bounds what goes.
    fn shrink_window(&mut self) {
        self.replica
            .shrink(&mut self.log, self.limits.window_bytes, self.reported);
    }

    fn clear_pending(&mut self) {
        self.catch_up.end_batch();
        if MustSync::for_batch(&self.pending_writes) == MustSync::Sync {
            self.log.note_synced();
        }
        self.pending_writes.clear();
        self.pending_messages.clear();
        self.pending_results.clear();
        self.held_reads.clear_served();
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
