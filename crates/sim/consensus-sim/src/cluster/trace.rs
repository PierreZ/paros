//! The steps of a cluster walk as events of the TLA+ models of `301b57d:specs/tla/`
//! (#1198 (trace checking)).
//!
//! The [`Tracer`] watches the driver loop at three seams: a batch of a
//! node whose writes reached the disk, a batch that a proxy leader sends,
//! and a matchmaker that persisted its answer. A
//! batch that a crash lost before its persist took no step. A crash inside the
//! persist can keep the records of the batch without its scalars: its steps are
//! the ones that these records show (`Cluster::tear_node`). For a persisted
//! batch of a node, the tracer records, in this order:
//!
//! 1. `stepdown`: the node led at a ballot before the batch, and leads no
//!    more, or leads another ballot;
//! 2. `win`: the node became leader of its ballot by Phase 1, with its
//!    frontier. A ballot won in the batch that
//!    prepares it (an empty `H_b`) wins just after its `prepare`;
//! 3. `accept` and `record` (as in 5) of each vote the batch wrote before
//!    a floor; `learn`: each slot that the disk's chosen prefix grew by;
//!    then `compact` and `trim`: each floor the batch wrote. They drop
//!    the learned records below them, and an acceptor floor drops the votes
//!    below it, so a vote written before it comes first;
//! 4. one event for each message the batch sends that changes a model:
//!    the first `Prepare` of a ballot, the promise that raised an
//!    acceptor, each page of a promise (`page`), the first `Accept` of each `(ballot, slot)` (`propose`),
//!    the first `Accept` of it to the acceptors (`direct`) and to each
//!    proxy (`delegate`). A message the batch would send
//!    is a step even when a crash stops the send: its writes are durable;
//! 5. `accept`: each new vote the batch wrote (`own` when the node votes
//!    at the ballot it leads). A learn writes no vote.
//!
//! 6. `select`: the first registration the node sends for a ballot;
//!    `gcask`: the first GC request at a watermark;
//! 7. `basis`: a read basis the node did not hold before; `readack`: the
//!    first answer of the node to a read, and each later one with another
//!    fence.
//!
//! For a batch of a proxy: `fanout`, the proxy opened a round (slot,
//! ballot), and `commit`, the proxy decided it. For a matchmaker: `register`, a
//! registration it did not hold before, and `gcack`, a GC request it
//! applied. `restart` is a node that boots again from its disk, with a
//! `rot` for each record its boot read faulty, and
//! `crash` a proxy that lost its rounds. The driver loop records the
//! rest itself: the reads a node opens, folds and serves, the fold of each
//! slot the first party applies (`fold`, before the floor of its batch),
//! the highest slot applied (`applied`), and the steps of a read replica
//! (`compartments.rs`).
//!
//! The tracer keeps a mirror of what it recorded (the promise and the vote
//! of each node), so that it records a step only when it changes a model's
//! state. A message a node sends again is not a step. A proxy sends nothing
//! again, so each of its fan-outs and `Commit`s is a step.
//!
//! Each trace spec reads the events it has and leaves the others out
//! ([`Spec::keeps`]). At commit `301b57d`, every hand trace spec
//! extended a checked model and defined no step of its own (#1306 (trace
//! specs extend the checked model)). The nine trace specs of the log family (`MultiPaxosTrace`,
//! `ProxyLeaderTrace`, `MatchmakerTrace`,
//! `MatchmakerGridTrace`, `RetireTrace`, `ReadsTrace`, `TruncationTrace`,
//! `FaultsTrace` and `CompartmentsTrace`) extend `301b57d:specs/tla/node/Node.tla`,
//! the implementation model of `ColocatedNode` and of the proxy leaders:
//! `node.rs` writes their constants, and `multi_paxos.rs`,
//! `proxy_leader.rs`, `matchmaker.rs`, `reads.rs`,
//! `truncation.rs`, `compartments.rs` and `faults.rs` say which events each
//! keeps. `handover.rs` writes the trace of `301b57d:specs/tla/generations/`.

mod compartments;
mod encode;
mod faults;
mod handover;
mod log;
mod matchmaker;
mod multi_paxos;
mod node;
mod proxy_leader;
mod reads;
mod rules;
mod truncation;

pub(super) use compartments::replica_writes;

use std::collections::{BTreeMap, BTreeSet};

use moonpool_tla::Value;
use paros_consensus::contract::message::Audience;
use paros_consensus::contract::write::AcceptorWrite;
use paros_consensus::journal::{Command, command_fingerprint};
use paros_consensus::matchmaker::{GcRequest, MatchPurpose, MatchRequest};
use paros_consensus::membership::{MatchmakerId, MatchmakerSet, ProxyId};
use paros_consensus::proposer::PromiseFold;
use paros_consensus::{Ballot, ColocatedNode, Message, NodeId, Slot, WriteOp};

pub use log::{handover_labels, log_labels};
pub use rules::{Rule, TAUGHT};

/// What the tracer reads of a matchmaker before a handover's request.
pub(super) fn handover_before(matchmaker: &paros_consensus::Matchmaker) -> handover::Before {
    handover::Before::of(matchmaker)
}

/// The handover steps of matchmaker `id` since `before`.
pub(super) fn handover_steps(
    id: MatchmakerId,
    before: &handover::Before,
    matchmaker: &paros_consensus::Matchmaker,
) -> Vec<ClusterEvent> {
    handover::steps(id, before, matchmaker)
}

use super::Flavor;
use crate::trace::{Ranks, Trace, int};

/// A command as a model sees it: the gap-fill `Noop`, or a fresh
/// command by its fingerprint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Cmd {
    /// `Command::Noop`, the model's `Noop`.
    Noop,
    /// Any other command, by [`command_fingerprint`].
    Fresh(u64),
}

impl Cmd {
    /// The model's name of `command`.
    #[must_use]
    pub fn of(command: &Command) -> Self {
        match command {
            Command::Noop => Self::Noop,
            Command::Batch(_) => Self::Fresh(command_fingerprint(command)),
        }
    }

    fn value(self) -> Value {
        match self {
            Self::Noop => Value::from("noop"),
            Self::Fresh(fingerprint) => Value::Str(format!("c{fingerprint:x}")),
        }
    }
}

/// One step of a cluster walk, as the walk took it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClusterEvent {
    /// The driver's planted bug ([`Mutant`](super::Mutant)) changed what
    /// this step did. No trace view keeps it: it marks the walks of a
    /// control of the traces that hold the bug (`crate::harness::Control`).
    Planted,
    /// The owner of `ballot` opened Phase 1 from slot `from` (`Prepare`),
    /// over the configurations `prior` (`H_b`; empty without matchmakers).
    Prepare {
        ballot: Ballot,
        from: Slot,
        prior: Vec<Vec<NodeId>>,
    },
    /// `acceptor` raised its promise to `ballot` and reported these votes
    /// at or above `from` (`Promise`).
    Promise {
        acceptor: NodeId,
        ballot: Ballot,
        from: Slot,
        votes: Vec<(Slot, Ballot, Cmd)>,
    },
    /// The owner of `ballot` won Phase 1; its allocator starts at
    /// `frontier` (`Win`). `known`: the slots below the frontier that the
    /// owner already knows chosen, which its recovery does not propose
    /// again. `who`: the nodes whose promises the owner counted. `pages`: the
    /// nodes whose promises it read in part, each up to a slot.
    Win {
        ballot: Ballot,
        who: BTreeSet<NodeId>,
        pages: Vec<(NodeId, Slot)>,
        frontier: Slot,
        known: Vec<(Slot, Cmd)>,
    },
    /// The leader of the ballot before `ballot` moved to it with no Phase 1
    /// (`MoveOn`, MMP §4.4): its fence Phase 1 asks from `frontier`, its
    /// allocator frontier at the switch. `known`: the slots below the
    /// frontier that the leader knows chosen, which it does not carry.
    /// `prior`: the configurations of `H_b` but its own, which the fence asks.
    Move {
        ballot: Ballot,
        prior: Vec<Vec<NodeId>>,
        frontier: Slot,
        known: Vec<(Slot, Cmd)>,
    },
    /// The fence Phase 1 of the move to `ballot` is covered (`Cover`): its
    /// decision hold ends.
    Cover { ballot: Ballot },
    /// Node `by`, a leader of `ballot`, sent the first `Accept` of `slot`
    /// (`Allocate`, or a slot of the recovery that `Win`
    /// opened).
    Propose {
        by: NodeId,
        ballot: Ballot,
        slot: Slot,
        cmd: Cmd,
    },
    /// A leader of `ballot` sent the `Accept` of `slot` to the acceptors
    /// itself, for the first time: a colocated round.
    Direct {
        ballot: Ballot,
        slot: Slot,
        cmd: Cmd,
    },
    /// A leader of `ballot` handed the round of `slot` to `proxy`, for the
    /// first time (`Delegate`).
    Delegate {
        ballot: Ballot,
        slot: Slot,
        cmd: Cmd,
        proxy: ProxyId,
    },
    /// `proxy` opened the round of `slot` at `ballot` and fanned it out
    /// (`Delegated`).
    Fanout {
        proxy: ProxyId,
        ballot: Ballot,
        slot: Slot,
        cmd: Cmd,
    },
    /// `proxy` decided its round of `slot` and sent the `Commit`
    /// (`Decide`).
    Commit {
        proxy: ProxyId,
        ballot: Ballot,
        slot: Slot,
        cmd: Cmd,
    },
    /// `proxy` crashed and lost its rounds (`Crash`).
    Crash { proxy: ProxyId },
    /// `acceptor` durably voted for `cmd` at `ballot` and `slot`
    /// (`Accept`). `own`: the acceptor leads at `ballot` and records the
    /// round it opens (`record_own_round`).
    Accept {
        acceptor: NodeId,
        ballot: Ballot,
        slot: Slot,
        cmd: Cmd,
        own: bool,
    },
    /// `node`'s disk holds `cmd` chosen at `slot`.
    Learn { node: NodeId, slot: Slot, cmd: Cmd },
    /// `node` booted again from its disk (`Restart`). `upto` is the first
    /// slot past the chosen prefix that the disk holds: a crash may lose a
    /// `SetChosenIndex` that no fsync covered (`MustSync::Relaxed`), so the
    /// node may boot knowing a shorter prefix than it learned. `led` is the
    /// ballot the node led at when it went down: the leadership that the
    /// restart ends (the model ends every leadership of the node). `lost`:
    /// the learned records above `upto` that the boot read faulty
    /// (`LearnedLog::boot`) or that a crash lost (relaxed writes no fsync
    /// covered), so the node no longer knows their slots chosen.
    Restart {
        node: NodeId,
        upto: Slot,
        led: Option<Ballot>,
        lost: Vec<Slot>,
    },
    /// `node` led and stopped leading: a step down, a higher promise or a
    /// beat.
    StepDown { node: NodeId },
    /// The owner of `ballot` selected the acceptors `config` for it and
    /// sent its first registration to the matchmakers (`Select`).
    Select { ballot: Ballot, config: Vec<NodeId> },
    /// `matchmaker` registered `ballot` (`Register`).
    Register {
        matchmaker: MatchmakerId,
        ballot: Ballot,
    },
    /// The leader of `ballot` asked the matchmakers to forget the ballots
    /// below it (`GcAsk`).
    GcAsk { ballot: Ballot },
    /// `matchmaker` raised its GC watermark to `ballot` and acked it
    /// (`GcAck`).
    GcAck {
        matchmaker: MatchmakerId,
        ballot: Ballot,
    },
    /// `node` holds the read basis of the leadership that won `ballot`,
    /// with its `fence` (`LearnBasis` of `reads/`).
    Basis {
        node: NodeId,
        ballot: Ballot,
        fence: Option<Slot>,
    },
    /// A reader opened the round of `PreRead`s `ctx` on its basis
    /// (`ReadStart`): the basis ballot and fence. `ctx` is the walk's token
    /// of the round, one for each round of every reader.
    ReadStart {
        ctx: u64,
        ballot: Ballot,
        fence: Option<Slot>,
    },
    /// `acceptor` answered the read `ctx` with its vote watermark and its
    /// read fence (the `PreReadAck` it sent).
    ReadAck {
        acceptor: NodeId,
        ctx: u64,
        watermark: Option<Slot>,
        fence: Option<Ballot>,
    },
    /// The reader of the round `ctx` folded the answer of `acceptor`
    /// (`PreReadAck` of `reads/`): counted, or `refused` when its fence is
    /// above the basis of the round, which then never counts the acceptor.
    ReadFold {
        acceptor: NodeId,
        ctx: u64,
        watermark: Option<Slot>,
        fence: Option<Ballot>,
        refused: bool,
    },
    /// The node or replica `at` served the reads of the round `ctx` at
    /// `index` (`ReadServe`).
    ReadServe {
        at: NodeId,
        ctx: u64,
        index: Option<Slot>,
    },
    /// A party applied `slot`, the highest so far: the writes up to it
    /// completed (`Ack`).
    Applied { slot: Slot },
    /// The first party that applied `slot` folded it: its records end at
    /// position `high` (0: it holds none), and `first_seq` is `first`
    /// after it (`fold` of `truncation/`).
    Fold { slot: Slot, high: u64, first: u64 },
    /// `node` compacted its log below `floor`, the first slot it still
    /// holds (`WriteOp::Truncate`, `Compact`).
    Compact { node: NodeId, floor: Slot },
    /// `node` jumped to the trim point `floor` of a peer
    /// (`WriteOp::TrimmedTo`, `TrimTo`).
    Trim { node: NodeId, floor: Slot },
    /// `node` raised its acceptor floor to `floor`, the floor point that
    /// the learners reported (`WriteOp::AcceptorFloor`, `RaiseFloor`).
    FloorRaise { node: NodeId, floor: Slot },
    /// `node` raised its acceptor floor to `floor`, the acceptor floor that
    /// a `Nack` of `from` carried (`on_nack`, `TaughtFloor`).
    FloorTaught {
        node: NodeId,
        from: NodeId,
        floor: Slot,
    },
    /// `node` reported `watermark` durable on a beat answer
    /// (`WriteOp::Report`, `Report`).
    Report { node: NodeId, watermark: Slot },
    /// `matchmaker` froze its generation `generation` (`Stop`).
    MmStop {
        matchmaker: MatchmakerId,
        generation: u64,
    },
    /// `matchmaker` holds the whole bootstrap of the proposed `set`: the
    /// journal's `floor` and the ballots of its `registry` (`Bootstrap`).
    MmBoot {
        matchmaker: MatchmakerId,
        set: MatchmakerSet,
        floor: Ballot,
        registry: Vec<Ballot>,
    },
    /// `matchmaker` voted for `set` at `ballot` in the decree that chooses
    /// the successor of `generation` (`Decide`).
    MmVote {
        matchmaker: MatchmakerId,
        generation: u64,
        ballot: Ballot,
        set: Vec<MatchmakerId>,
    },
    /// `matchmaker` serves `set`'s generation, with the journal's `floor`
    /// and the ballots of its `registry` (`Activate`).
    MmActivate {
        matchmaker: MatchmakerId,
        set: MatchmakerSet,
        floor: Ballot,
        registry: Vec<Ballot>,
    },
    /// The operator retired `node` on the evidence the core asks for, and
    /// it shut down (`Shutdown`).
    Retire { node: NodeId },
    /// `acceptor` sent a page of its promise of `ballot`: the readable
    /// `votes` and the `faulty` records from `from` up to `next` (none: the
    /// last page). The first page, each continuation, and an answer again
    /// at a ballot it promised already; each page once.
    Page {
        acceptor: NodeId,
        ballot: Ballot,
        from: Slot,
        next: Option<Slot>,
        votes: Vec<(Slot, Ballot, Cmd)>,
        faulty: Vec<(Slot, Ballot)>,
    },
    /// The fold of `node` stops at `slot` (none: it runs to the end of the
    /// prefix): a slot of its prefix whose value a boot lost, until a
    /// catch-up brings it back (`Replica::fold_hole`).
    Hole { node: NodeId, slot: Option<Slot> },
    /// The boot of `node` read its vote of `slot` faulty: the vote keeps
    /// `ballot` and lost its value (CTRL's faulty entry, `Rot`).
    Rot {
        node: NodeId,
        slot: Slot,
        ballot: Ballot,
    },
    /// The boot of `node` read its learned record of `slot` faulty, inside
    /// the prefix it boots on: its fold stops there (`RotLearned`).
    RotLearned { node: NodeId, slot: Slot },
    /// The read replica `replica` holds `cmd`, chosen at `slot` at
    /// `ballot` (`WriteOp::Learned`).
    ReplicaLearn {
        replica: NodeId,
        slot: Slot,
        ballot: Ballot,
        cmd: Cmd,
    },
    /// `replica` folded `slot` into its journal state.
    ReplicaApply { replica: NodeId, slot: Slot },
    /// `replica` compacted its log, or jumped to a trim point when `jump`:
    /// `floor` is the first slot it still holds.
    ReplicaFloor {
        replica: NodeId,
        floor: Slot,
        jump: bool,
    },
    /// `replica` booted again; its fold is at `from`.
    ReplicaBoot { replica: NodeId, from: Slot },
    /// `replica` starts again with an empty store: it lost its disk, or its
    /// place moved.
    ReplicaLost { replica: NodeId },
    /// `replica` reported `watermark` durable on a beat answer
    /// (`WriteOp::Report`, `RReport`).
    ReplicaReport { replica: NodeId, watermark: Slot },
}

/// What one persisted batch of a node holds, for the tracer.
pub(super) struct Batch<'a> {
    pub(super) id: NodeId,
    /// The node's ballot and its frontier, when it led before the batch.
    pub(super) leading: Option<(Ballot, Slot)>,
    pub(super) writes: &'a [WriteOp],
    pub(super) messages: &'a [(Audience, Message)],
    /// The slots the disk's chosen prefix grew by, with their commands.
    pub(super) learned: Vec<(Slot, Cmd)>,
    /// The slots that the node knows chosen, below the frontier it leads
    /// with.
    pub(super) known: Vec<(Slot, Cmd)>,
    /// The members of each configuration of the node's open campaign
    /// (`H_b`), after the batch's step: what its `Prepare` opened Phase 1
    /// over.
    pub(super) prior: Vec<Vec<NodeId>>,
    /// The requests the batch sends to the matchmakers.
    pub(super) matchmaking: &'a [MatchRequest],
    /// The GC requests the batch sends to the matchmakers.
    pub(super) gc: &'a [GcRequest],
    /// The node's read basis after the batch, on a deployment with
    /// matchmakers: its ballot and its fence.
    pub(super) basis: Option<(Ballot, Option<Slot>)>,
    /// Whether the node holds an open fence Phase 1 after the batch.
    pub(super) fenced: bool,
}

/// The mirror of what the tracer recorded. See the module documentation.
#[derive(Debug, Default)]
pub(super) struct Tracer {
    /// The floors that a `Nack` stepped since the node's last batch
    /// carried, with their senders ([`Tracer::taught`]).
    taught: BTreeMap<NodeId, Vec<(NodeId, Slot)>>,
    prepared: BTreeSet<Ballot>,
    won: BTreeSet<Ballot>,
    proposed: BTreeSet<(Ballot, Slot)>,
    direct: BTreeSet<(Ballot, Slot)>,
    delegated: BTreeSet<(Ballot, Slot, ProxyId)>,
    promise: BTreeMap<NodeId, Ballot>,
    votes: BTreeMap<(NodeId, Slot), (Ballot, Cmd)>,
    /// The ballot each node leads at, as the tracer recorded it.
    leads: BTreeMap<NodeId, Ballot>,
    selected: BTreeSet<Ballot>,
    registered: BTreeSet<(MatchmakerId, Ballot)>,
    gc_asked: BTreeSet<Ballot>,
    gc_acked: BTreeSet<(MatchmakerId, Ballot)>,
    /// The read basis of each node, as the tracer recorded it.
    basis: BTreeMap<NodeId, (Ballot, Option<Slot>)>,
    /// The answers the tracer recorded, by acceptor, round token and
    /// fence.
    read_acks: BTreeSet<(NodeId, u64, Option<Ballot>)>,
    /// The next round token.
    next_read: u64,
    /// The token of each round, by reader and the reader's round number.
    read_rounds: BTreeMap<(NodeId, u64), u64>,
    /// The basis ballot of each round, by token.
    read_basis: BTreeMap<u64, Ballot>,
    /// The latest round of each read, by reader and read token.
    read_open: BTreeMap<(NodeId, u64), u64>,
    /// The round of each read sent whole, by reader, read token and index.
    read_whole: BTreeMap<(NodeId, u64, Option<Slot>), u64>,
    /// The rounds served.
    read_served: BTreeSet<u64>,
    /// The highest slot a party applied.
    applied: Option<Slot>,
    /// The fold of each slot a party applied: the end of its records and
    /// `first_seq` after it.
    folds: Vec<(u64, u64)>,
    /// Each page of a promise the tracer recorded.
    pages: faults::Pages,
    /// The fold hole of each node, as the tracer recorded it.
    holes: BTreeMap<NodeId, Slot>,
    /// The ballot of each node's move whose fence is open.
    fences: BTreeMap<NodeId, Ballot>,
    /// The slots each node learned, as the tracer recorded them (`Learn`).
    learned: BTreeMap<NodeId, BTreeSet<Slot>>,
    /// The promises that the open campaign of each node counted, with its
    /// ballot.
    counted: BTreeMap<NodeId, (Ballot, Counted)>,
}

/// What a campaign counted: the nodes whose whole promise it read, and the slot
/// up to which it read each other one.
#[derive(Debug, Default)]
struct Counted {
    whole: BTreeSet<NodeId>,
    pages: BTreeMap<NodeId, Slot>,
}

impl Tracer {
    /// The node steps `message`. A campaign that wins on it is closed at the
    /// next batch, so the promises that it counts are noted here, on a copy of
    /// its tally.
    pub(super) fn counts(&mut self, node: &ColocatedNode, message: &Message) {
        let Message::Promise {
            from,
            ballot,
            from_slot,
            accepted,
            faulty,
            next_from_slot,
            won,
        } = message
        else {
            return;
        };
        let mut proposer = node.proposer().clone();
        if proposer.election().is_none() {
            return;
        }
        if let Some(won) = won {
            proposer.note_testimony(*from, *ballot, *won);
        }
        let (accepted, faulty) = (accepted.clone(), faulty.clone());
        let fold = proposer.fold_promise(
            *from,
            *ballot,
            *from_slot,
            accepted,
            faulty,
            *next_from_slot,
        );
        let campaign = node.ballot();
        let (at, counted) = self.counted.entry(campaign.node).or_default();
        if *at != campaign {
            (*at, *counted) = (campaign, Counted::default());
        }
        if let PromiseFold::Continue(next) = fold {
            counted.pages.insert(*from, next);
        }
        let election = proposer.election().expect("a fold ends no campaign");
        counted.whole.clone_from(election.promised());
        counted
            .pages
            .retain(|from, _| !counted.whole.contains(from));
    }

    /// The events of one persisted batch of a node, in the order of the
    /// module documentation.
    pub(super) fn batch(&mut self, batch: &Batch<'_>) -> Vec<ClusterEvent> {
        let mut events = Vec::new();
        self.leadership(batch, &mut events);
        let leads = batch.leading.map(|(ballot, _)| ballot);
        // A vote the batch writes before a floor is a step before the
        // learns and the floor: a slot below a floor takes no vote. Every
        // vote but the leader's own round (a record of a learn, an `Accept`
        // of a peer's round) is a step before the learns too: a node learns
        // a value it holds. The leader's own round follows the `Win` or the
        // `Propose` of its batch.
        let floor = batch
            .writes
            .iter()
            .position(|w| matches!(w, WriteOp::Truncate { .. } | WriteOp::TrimmedTo { .. }));
        for (i, write) in batch.writes.iter().enumerate() {
            if let WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
                slot,
                ballot,
                value,
            }) = write
                && (floor.is_some_and(|f| i < f) || leads != Some(*ballot))
            {
                self.vote(batch.id, leads, *slot, *ballot, Cmd::of(value), &mut events);
            }
        }
        let taught = self.taught.remove(&batch.id).unwrap_or_default();
        Self::reports(batch, &taught, &mut events);
        Self::trims(batch, &mut events);
        for &(slot, cmd) in &batch.learned {
            self.learned.entry(batch.id).or_default().insert(slot);
            events.push(ClusterEvent::Learn {
                node: batch.id,
                slot,
                cmd,
            });
        }
        Self::compactions(batch, &mut events);
        for (audience, message) in batch.messages {
            self.message(batch.id, &batch.prior, audience, message, &mut events);
        }
        for request in batch.matchmaking {
            if matches!(request.purpose, MatchPurpose::Register(_))
                && self.selected.insert(request.ballot)
            {
                events.push(ClusterEvent::Select {
                    ballot: request.ballot,
                    config: request.config.members().to_vec(),
                });
            }
        }
        for request in batch.gc {
            if self.gc_asked.insert(request.watermark) {
                events.push(ClusterEvent::GcAsk {
                    ballot: request.watermark,
                });
            }
        }
        // A campaign that needs no promise but its owner's (an empty
        // `H_b`) wins in the batch that prepares it: the `Prepare` comes
        // first.
        let win = events
            .iter()
            .position(|e| matches!(e, ClusterEvent::Win { .. }));
        if let Some(w) = win
            && let ClusterEvent::Win { ballot, .. } = events[w]
            && let Some(p) = events
                .iter()
                .position(|e| matches!(e, ClusterEvent::Prepare { ballot: b, .. } if *b == ballot))
            && p > w
        {
            let win = events.remove(w);
            events.insert(p, win);
        }
        // The votes after the floor; `vote` skips those recorded above.
        for write in batch.writes {
            if let WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
                slot,
                ballot,
                value,
            }) = write
            {
                self.vote(batch.id, leads, *slot, *ballot, Cmd::of(value), &mut events);
            }
        }
        // A won leadership is a read basis once its `Win` is recorded.
        self.basis(batch, &mut events);
        // An answer carries the watermark of the votes of its batch.
        for (audience, message) in batch.messages {
            self.read_ack(audience, message, &mut events);
        }
        events
    }

    /// The ballot that node `id` leads at, as the tracer recorded it, with no
    /// frontier: a [`Batch::leading`] that changes nothing.
    pub(super) fn leading(&self, id: NodeId) -> Option<(Ballot, Slot)> {
        self.leads.get(&id).map(|ballot| (*ballot, Slot(0)))
    }

    /// The leadership events of a batch: the node stopped leading the
    /// ballot it led, or it leads a new one (`Win`).
    fn leadership(&mut self, batch: &Batch<'_>, events: &mut Vec<ClusterEvent>) {
        let id = batch.id;
        let now = batch.leading.map(|(ballot, _)| ballot);
        if let Some(&led) = self.leads.get(&id)
            && now != Some(led)
        {
            if let Some((ballot, frontier)) = batch.leading
                && ballot == led.next_step()
            {
                // A move: the leadership goes on at the next step, and the
                // fence `Prepare` of the batch is part of it.
                self.leads.insert(id, ballot);
                assert!(self.won.insert(ballot), "a ballot is won once");
                self.prepared.insert(ballot);
                events.push(ClusterEvent::Move {
                    ballot,
                    prior: batch.prior.clone(),
                    frontier,
                    known: batch.known.clone(),
                });
                if batch.fenced {
                    self.fences.insert(id, ballot);
                } else {
                    events.push(ClusterEvent::Cover { ballot });
                }
                return;
            }
            self.leads.remove(&id);
            self.fences.remove(&id);
            events.push(ClusterEvent::StepDown { node: id });
        }
        if let Some(&fenced) = self.fences.get(&id)
            && now == Some(fenced)
            && !batch.fenced
        {
            self.fences.remove(&id);
            events.push(ClusterEvent::Cover { ballot: fenced });
        }
        let Some((ballot, frontier)) = batch.leading else {
            return;
        };
        if self.leads.insert(id, ballot) == Some(ballot) {
            return;
        }
        assert!(self.won.insert(ballot), "a ballot is won once");
        // A campaign that asks nobody wins on the promise of its owner.
        let counted = self.counted.remove(&id).filter(|(at, _)| *at == ballot);
        let mut counted = counted.map_or_else(Counted::default, |(_, counted)| counted);
        counted.whole.insert(id);
        events.push(ClusterEvent::Win {
            ballot,
            who: counted.whole,
            pages: counted.pages.into_iter().collect(),
            frontier,
            known: batch.known.clone(),
        });
    }

    /// Node `id` booted again with the chosen prefix below `upto`: it
    /// leads nothing, holds no read basis, and its boot read the votes of
    /// `faulty` faulty, each with its ballot, and its learned records of
    /// `learned_faulty`. Its crashes lost the learned records of
    /// `crash_lost`, relaxed writes that no fsync covered.
    pub(super) fn restart(
        &mut self,
        id: NodeId,
        upto: Slot,
        faulty: &[(Slot, Ballot)],
        learned_faulty: &[Slot],
        crash_lost: &[Slot],
    ) -> Vec<ClusterEvent> {
        let led = self.leads.remove(&id);
        self.fences.remove(&id);
        self.basis.remove(&id);
        self.holes.remove(&id);
        self.taught.remove(&id);
        // A learned record comes before the chosen index that covers it, so
        // a crash loses only records above the durable prefix.
        assert!(
            crash_lost.iter().all(|slot| *slot >= upto),
            "node {}: a crash lost a learned record of its durable prefix",
            id.0
        );
        let (kept, faulty_lost): (Vec<Slot>, Vec<Slot>) =
            learned_faulty.iter().partition(|slot| **slot < upto);
        // A record above the chosen prefix that the node held but had not
        // applied is no `Learn` of the model: only a learned slot is lost.
        let learned = self.learned.entry(id).or_default();
        let lost: Vec<Slot> = faulty_lost
            .into_iter()
            .chain(crash_lost.iter().copied())
            .filter(|slot| learned.remove(slot))
            .collect::<BTreeSet<Slot>>()
            .into_iter()
            .collect();
        let mut events = vec![ClusterEvent::Restart {
            node: id,
            upto,
            led,
            lost,
        }];
        events.extend(
            faulty
                .iter()
                .map(|(slot, ballot)| self.rot(id, *slot, *ballot)),
        );
        events.extend(
            kept.into_iter()
                .map(|slot| ClusterEvent::RotLearned { node: id, slot }),
        );
        events
    }

    /// The slot from which a promise of `acceptor` reports, for the model. A
    /// keep-alive to a node outside the configurations of a campaign asks
    /// from the last slot there is, which no trace names: the first slot past
    /// every vote of the acceptor says the same.
    fn asked_from(&self, acceptor: NodeId, slot: Slot) -> Slot {
        if slot != Slot(u64::MAX) {
            return slot;
        }
        let voted = self
            .votes
            .range((acceptor, Slot(0))..=(acceptor, slot))
            .next_back()
            .map(|((_, last), _)| *last);
        let learned = self.learned.get(&acceptor).and_then(|s| s.last().copied());
        voted.max(learned).map_or(Slot(0), |last| Slot(last.0 + 1))
    }

    /// The event of one message a node sends, if it is a step.
    fn message(
        &mut self,
        id: NodeId,
        prior: &[Vec<NodeId>],
        audience: &Audience,
        message: &Message,
        events: &mut Vec<ClusterEvent>,
    ) {
        match message {
            Message::Prepare {
                ballot, from_slot, ..
            } if self.prepared.insert(*ballot) => {
                assert!(ballot.node == id, "a node prepares its own ballots");
                self.raise(id, *ballot);
                events.push(ClusterEvent::Prepare {
                    ballot: *ballot,
                    from: *from_slot,
                    prior: prior.to_vec(),
                });
            }
            Message::Promise {
                from,
                ballot,
                from_slot,
                accepted,
                ..
            } => {
                let from_slot = self.asked_from(*from, *from_slot);
                events.extend(self.page(message, from_slot));
                if self.promise.get(from).is_some_and(|p| p >= ballot) {
                    return;
                }
                self.raise(*from, *ballot);
                events.push(ClusterEvent::Promise {
                    acceptor: *from,
                    ballot: *ballot,
                    from: from_slot,
                    votes: accepted
                        .iter()
                        .map(|(slot, (at, command))| (*slot, *at, Cmd::of(command)))
                        .collect(),
                });
            }
            Message::Accept {
                ballot,
                slot,
                command,
                ..
            } => {
                let (ballot, slot, cmd) = (*ballot, *slot, Cmd::of(command));
                if self.proposed.insert((ballot, slot)) {
                    events.push(ClusterEvent::Propose {
                        by: id,
                        ballot,
                        slot,
                        cmd,
                    });
                }
                match audience.proxy() {
                    Some(proxy) if self.delegated.insert((ballot, slot, proxy)) => {
                        events.push(ClusterEvent::Delegate {
                            ballot,
                            slot,
                            cmd,
                            proxy,
                        });
                    }
                    None if self.direct.insert((ballot, slot)) => {
                        events.push(ClusterEvent::Direct { ballot, slot, cmd });
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }

    /// The event of one vote a node wrote, if it is new.
    fn vote(
        &mut self,
        id: NodeId,
        leads: Option<Ballot>,
        slot: Slot,
        ballot: Ballot,
        cmd: Cmd,
        events: &mut Vec<ClusterEvent>,
    ) {
        let vote = (ballot, cmd);
        if self.votes.insert((id, slot), vote) == Some(vote) {
            return;
        }
        // An acceptor votes at or above its promise only: a learn writes
        // no vote.
        assert!(
            self.promise.get(&id).is_none_or(|p| *p <= ballot),
            "node {id:?} wrote a vote below its promise"
        );
        self.raise(id, ballot);
        events.push(ClusterEvent::Accept {
            acceptor: id,
            ballot,
            slot,
            cmd,
            own: leads == Some(ballot),
        });
    }

    /// The events of one batch that proxy `id` sends: a round it opened,
    /// and a round it decided. Each `Accept` and each `Commit` is a step:
    /// a proxy sends nothing again, so a second fan-out or a second
    /// `Commit` of one round (a forgotten round opened again, say) reaches
    /// the model, which refuses it. The code forgets rounds and the model
    /// keeps them; the code never opens or decides a forgotten round, so
    /// the model's copy takes no step.
    pub(super) fn proxy_batch(id: ProxyId, messages: &[(Audience, Message)]) -> Vec<ClusterEvent> {
        messages
            .iter()
            .filter_map(|(_, message)| match message {
                Message::Accept {
                    ballot,
                    slot,
                    command,
                    ..
                } => Some(ClusterEvent::Fanout {
                    proxy: id,
                    ballot: *ballot,
                    slot: *slot,
                    cmd: Cmd::of(command),
                }),
                Message::Commit {
                    ballot,
                    slot,
                    command,
                    ..
                } => Some(ClusterEvent::Commit {
                    proxy: id,
                    ballot: *ballot,
                    slot: *slot,
                    cmd: Cmd::of(command),
                }),
                _ => None,
            })
            .collect()
    }

    /// Proxy `id` crashed: it boots empty.
    pub(super) fn proxy_crash(id: ProxyId) -> ClusterEvent {
        ClusterEvent::Crash { proxy: id }
    }

    /// Matchmaker `id` holds a registration of `ballot` that it did not
    /// hold before its step: a step the first time only.
    pub(super) fn register(&mut self, id: MatchmakerId, ballot: Ballot) -> Option<ClusterEvent> {
        self.registered
            .insert((id, ballot))
            .then_some(ClusterEvent::Register {
                matchmaker: id,
                ballot,
            })
    }

    /// Matchmaker `id` applied a GC request at `ballot`: a step the first
    /// time only.
    pub(super) fn gc_ack(&mut self, id: MatchmakerId, ballot: Ballot) -> Option<ClusterEvent> {
        self.gc_acked
            .insert((id, ballot))
            .then_some(ClusterEvent::GcAck {
                matchmaker: id,
                ballot,
            })
    }

    fn raise(&mut self, id: NodeId, ballot: Ballot) {
        let promise = self.promise.entry(id).or_insert(ballot);
        *promise = (*promise).max(ballot);
    }
}

/// The trace specs a cluster walk is checked against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Spec {
    /// `301b57d:specs/tla/node/MultiPaxosTrace.tla`: the log of every flavor
    /// without matchmakers.
    MultiPaxos,
    /// `301b57d:specs/tla/node/ProxyLeaderTrace.tla`: the log and the rounds of
    /// the proxy leaders: each delegation, fan-out, `Commit`, close and
    /// crash.
    ProxyLeader,
    /// `301b57d:specs/tla/node/MatchmakerTrace.tla`: matchmaking, Phase 1
    /// over `H_b`, Phase 2 in `C_b` and the GC, on a majority.
    Matchmaker,
    /// `301b57d:specs/tla/node/MatchmakerGridTrace.tla`: `MatchmakerTrace`
    /// with each configuration a grid: Phase 1 over every grid of `H_b`,
    /// Phase 2 in one column of `C_b`, and the rounds of the proxies, each
    /// `Commit` backed by a column of `C_b`.
    MatchmakerGrid,
    /// `301b57d:specs/tla/node/ReadsTrace.tla`: `MatchmakerTrace` and the
    /// leaderless reads: the read basis of a won leadership,
    /// the answers and their read fence, and the served index.
    Reads,
    /// `301b57d:specs/tla/node/TruncationTrace.tla`: `MultiPaxosTrace` and
    /// the compaction floor: the journal fold, each
    /// compaction and each trim-point jump.
    Truncation,
    /// `301b57d:specs/tla/node/CompartmentsTrace.tla`: `MultiPaxosTrace`,
    /// the floors and the read replica: its learns, its walk in
    /// slot order, its boot and its leaderless read.
    Compartments,
    /// `301b57d:specs/tla/node/FaultsTrace.tla`: `TruncationTrace` and the
    /// faulty entries of CTRL: a boot that reads a faulty record, the
    /// pages of a promise, the tri-state tally and the repair probe.
    Faults,
    /// `301b57d:specs/tla/node/RetireTrace.tla`: `MatchmakerTrace` and the
    /// retirement: a node retires on an effective floor that no
    /// registration above names.
    Retire,
    /// `301b57d:specs/tla/generations/HandoverTrace.tla`: the matchmaker set
    /// handover over many generations: each freeze, bootstrap, decree vote
    /// and activation, and the registrations and floors it carries.
    Handover,
}

impl Spec {
    /// The name of this view in the names of its trace files.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::MultiPaxos => "multi_paxos",
            Self::ProxyLeader => "proxy_leader",
            Self::Matchmaker => "matchmaker",
            Self::MatchmakerGrid => "matchmaker_grid",
            Self::Reads => "reads",
            Self::Truncation => "truncation",
            Self::Compartments => "compartments",
            Self::Faults => "faults",
            Self::Retire => "retire",
            Self::Handover => "handover",
        }
    }

    /// Whether the model of this spec has the step `event`. A step the
    /// model does not have is left out of its trace.
    #[must_use]
    pub fn keeps(self, event: &ClusterEvent) -> bool {
        if matches!(event, ClusterEvent::Planted) {
            return false;
        }
        // Every spec of `node/` judges the step downs, the proxy rounds and
        // the floors of its walks: one model has every step of
        // `ColocatedNode`.
        // A node that jumps to a trim point learns from it on, so a spec
        // that dropped the jump would refuse its next learn.
        let node = matches!(
            event,
            ClusterEvent::StepDown { .. } | ClusterEvent::Move { .. } | ClusterEvent::Cover { .. }
        ) || proxy_leader::keeps(event)
            || truncation::keeps(event);
        match self {
            Self::MultiPaxos | Self::ProxyLeader => node || multi_paxos::keeps(event),
            Self::Matchmaker | Self::MatchmakerGrid => node || matchmaker::keeps(event),
            Self::Handover => handover::keeps(event),
            Self::Retire => {
                node || matchmaker::keeps(event) || matches!(event, ClusterEvent::Retire { .. })
            }
            Self::Reads => node || matchmaker::keeps(event) || reads::keeps(event),
            Self::Truncation => node || multi_paxos::keeps(event) || truncation::keeps(event),
            Self::Compartments => {
                node || multi_paxos::keeps(event)
                    || truncation::keeps(event)
                    || compartments::keeps(event)
            }
            Self::Faults => {
                node || faults::keeps(event)
                    || (multi_paxos::keeps(event) || truncation::keeps(event))
                        && !matches!(event, ClusterEvent::Promise { .. })
            }
        }
    }

    /// The events a walk of `flavor` recorded, as a trace of this spec.
    /// Every event must be one the spec [`keeps`](Self::keeps).
    ///
    /// # Panics
    ///
    /// When an event names a ballot no `Prepare` opened, or an event this
    /// spec does not keep.
    #[must_use]
    pub fn trace(self, flavor: &Flavor, events: &[ClusterEvent]) -> Trace {
        assert!(
            events.iter().all(|event| self.keeps(event)),
            "a trace of {self:?} holds only the events it keeps"
        );
        match self {
            Self::Handover => handover::trace(
                flavor.matchmakers + flavor.matchmaker_spares,
                &(0..flavor.matchmakers)
                    .map(MatchmakerId)
                    .collect::<Vec<_>>(),
                events,
            ),
            Self::MultiPaxos
            | Self::ProxyLeader
            | Self::Matchmaker
            | Self::MatchmakerGrid
            | Self::Reads
            | Self::Truncation
            | Self::Compartments
            | Self::Faults
            | Self::Retire => node::trace(flavor, events),
        }
    }
}

/// A slot of the code as a slot of a model: both start at 0.
fn slot(s: Slot) -> Value {
    int(s.0)
}

/// What a trace needs beside its events: the commands, the slot count
/// `NS`, the restarts and the proxy crashes.
#[derive(Default)]
struct Sizes {
    commands: BTreeSet<Cmd>,
    slots: u64,
    restarts: u64,
    crashes: u64,
}

impl Sizes {
    /// `cmd` at slot `s`: the model's slots are `0..NS-1`.
    fn at(&mut self, s: Slot, cmd: Cmd) {
        self.slots = self.slots.max(s.0 + 1);
        self.commands.insert(cmd);
    }

    /// `from` and a frontier are at most `NS`.
    fn bound(&mut self, s: Slot) {
        self.slots = self.slots.max(s.0);
    }

    /// The commands as a set of names, the `Noop` too when `noop`.
    fn commands(&self, noop: bool) -> Value {
        Value::Set(
            self.commands
                .iter()
                .filter(|cmd| noop || **cmd != Cmd::Noop)
                .map(|cmd| cmd.value())
                .collect(),
        )
    }
}

/// The votes a promise reports, as a set of `[slot, bal, val]` records,
/// ballots ranked from `shift + 1`.
fn report(ranks: &Ranks, shift: i64, sizes: &mut Sizes, votes: &[(Slot, Ballot, Cmd)]) -> Value {
    Value::Set(
        votes
            .iter()
            .map(|(s, at, cmd)| {
                sizes.at(*s, *cmd);
                Value::record([
                    ("slot", slot(*s)),
                    ("bal", rank(ranks, shift, *at)),
                    ("val", cmd.value()),
                ])
            })
            .collect(),
    )
}

/// The rank of `ballot`, moved up by `shift` (0 stays 0, "none").
fn rank(ranks: &Ranks, shift: i64, ballot: Ballot) -> Value {
    match ranks.of(ballot) {
        Value::Int(0) => Value::Int(0),
        Value::Int(r) => Value::Int(r + shift),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ballot(round: u64, id: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(id),
            step: 0,
        }
    }

    fn accept(audience: Audience, round: u64, slot: u64) -> (Audience, Message) {
        (
            audience,
            Message::Accept {
                reply_to: paros_consensus::contract::message::Party::Node(NodeId(0)),
                leader: NodeId(0),
                ballot: ballot(round, 0),
                slot: Slot(slot),
                command: Command::Noop,
                config: None,
                chosen: Slot(0),
                column: None,
            },
        )
    }

    #[test]
    fn a_vote_written_again_is_not_a_step() {
        let mut tracer = Tracer::default();
        let write = WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
            slot: Slot(1),
            ballot: ballot(1, 0),
            value: Command::Noop,
        });
        let batch = Batch {
            id: NodeId(1),
            leading: None,
            writes: std::slice::from_ref(&write),
            messages: &[],
            learned: Vec::new(),
            known: Vec::new(),
            prior: Vec::new(),
            fenced: false,
            matchmaking: &[],
            gc: &[],
            basis: None,
        };
        assert_eq!(tracer.batch(&batch).len(), 1);
        assert!(tracer.batch(&batch).is_empty(), "the same vote again");
    }

    #[test]
    fn a_promise_past_every_vote_names_a_slot_of_the_walk() {
        let mut tracer = Tracer::default();
        let promise = |from: u64| Message::Promise {
            from: NodeId(from),
            ballot: ballot(2, 0),
            from_slot: Slot(u64::MAX),
            accepted: BTreeMap::new(),
            faulty: BTreeMap::new(),
            next_from_slot: None,
            won: None,
        };
        let cmd = Cmd::of(&Command::Noop);
        tracer
            .votes
            .insert((NodeId(1), Slot(4)), (ballot(1, 0), cmd));
        let mut events = Vec::new();
        for from in [1, 2] {
            let to = Audience::Node(NodeId(0));
            tracer.message(NodeId(from), &[], &to, &promise(from), &mut events);
        }
        let asked: Vec<Slot> = events
            .iter()
            .filter_map(|event| match event {
                ClusterEvent::Promise { from, .. } | ClusterEvent::Page { from, .. } => Some(*from),
                _ => None,
            })
            .collect();
        assert_eq!(asked, [Slot(5), Slot(5), Slot(0), Slot(0)]);
    }

    #[test]
    fn a_leader_wins_once_per_ballot() {
        let mut tracer = Tracer::default();
        let batch = Batch {
            id: NodeId(0),
            leading: Some((ballot(1, 0), Slot(1))),
            writes: &[],
            messages: &[],
            learned: vec![(Slot(1), Cmd::Noop)],
            known: Vec::new(),
            prior: Vec::new(),
            fenced: false,
            matchmaking: &[],
            gc: &[],
            basis: None,
        };
        let events = tracer.batch(&batch);
        assert!(matches!(events[0], ClusterEvent::Win { .. }));
        assert!(matches!(events[1], ClusterEvent::Learn { .. }));
        assert_eq!(tracer.batch(&batch).len(), 1, "only the learn again");
    }

    #[test]
    fn a_round_is_proposed_once_and_sent_once_per_audience() {
        let mut tracer = Tracer::default();
        let messages = [
            accept(Audience::Proxy(ProxyId(1)), 1, 3),
            accept(Audience::Learners, 1, 3),
            accept(Audience::Proxy(ProxyId(1)), 1, 3),
        ];
        let batch = Batch {
            id: NodeId(0),
            leading: None,
            writes: &[],
            messages: &messages,
            learned: Vec::new(),
            known: Vec::new(),
            prior: Vec::new(),
            fenced: false,
            matchmaking: &[],
            gc: &[],
            basis: None,
        };
        let events = tracer.batch(&batch);
        assert!(matches!(events[0], ClusterEvent::Propose { .. }));
        assert!(matches!(events[1], ClusterEvent::Delegate { .. }));
        assert!(matches!(events[2], ClusterEvent::Direct { .. }));
        assert_eq!(events.len(), 3);
    }

    #[test]
    fn every_fan_out_and_commit_of_a_proxy_is_a_step() {
        let open = [accept(Audience::Learners, 2, 0)];
        assert_eq!(Tracer::proxy_batch(ProxyId(0), &open).len(), 1);
        assert_eq!(
            Tracer::proxy_batch(ProxyId(0), &open).len(),
            1,
            "a second fan-out reaches the model, which refuses it"
        );
        let commit = [(
            Audience::Learners,
            Message::Commit {
                from: paros_consensus::contract::message::Party::Proxy(ProxyId(0)),
                ballot: ballot(2, 0),
                slot: Slot(0),
                command: Command::Noop,
            },
        )];
        assert!(matches!(
            Tracer::proxy_batch(ProxyId(0), &commit)[..],
            [ClusterEvent::Commit { .. }]
        ));
        assert!(matches!(
            Tracer::proxy_batch(ProxyId(0), &commit)[..],
            [ClusterEvent::Commit { .. }]
        ));
        assert!(matches!(
            Tracer::proxy_crash(ProxyId(0)),
            ClusterEvent::Crash { proxy: ProxyId(0) }
        ));
    }

    #[test]
    fn the_noop_has_its_own_name() {
        assert_eq!(Cmd::of(&Command::Noop).value(), Value::from("noop"));
        assert!(matches!(
            Cmd::of(&Command::single(
                paros_consensus::journal::Request::anonymous(
                    paros_consensus::journal::Op::Control(
                        paros_consensus::journal::Control::SetLeader {
                            new: Some(paros_consensus::journal::LeaderUuid(2)),
                            old: None,
                        }
                    )
                )
            )),
            Cmd::Fresh(_)
        ));
    }

    /// A node of any walk may jump to a peer's trim point, and it learns
    /// from that point on: every view of the node model keeps the floor
    /// steps, or a model refuses the first learn above the jump of a
    /// correct walk.
    #[test]
    fn every_node_spec_keeps_the_floors() {
        let floors = [
            ClusterEvent::Trim {
                node: NodeId(0),
                floor: Slot(1),
            },
            ClusterEvent::Compact {
                node: NodeId(0),
                floor: Slot(1),
            },
            ClusterEvent::Fold {
                slot: Slot(0),
                high: 0,
                first: 0,
            },
        ];
        for spec in [
            Spec::MultiPaxos,
            Spec::ProxyLeader,
            Spec::Matchmaker,
            Spec::MatchmakerGrid,
            Spec::Reads,
            Spec::Truncation,
            Spec::Compartments,
            Spec::Faults,
            Spec::Retire,
        ] {
            for event in &floors {
                assert!(spec.keeps(event), "{spec:?} drops {event:?}");
            }
        }
    }
}
