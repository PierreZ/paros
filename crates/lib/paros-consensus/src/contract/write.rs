//! Durable write deltas ([`WriteOp`]) and their durability classification
//! ([`MustSync`]) — the semantic persistence contract a [`crate::Ready`] batch
//! surfaces.
//!
//! Instead of cloning the whole [`crate::HardState`] on every mutation, the core
//! emits the *minimal* per-mutation deltas: raise the promised ballot, append (or
//! overwrite) a per-slot accepted entry, or advance the chosen index. This mirrors
//! etcd-raft's `HardState`-vs-`entries` split — the two small scalars persist
//! whole, the log persists per record — and is what lets later stages truncate,
//! checksum, and recover per entry without a blob rewrite.

use crate::journal::Command;
use crate::journal::state::JournalState;
use crate::membership::AcceptorConfig;
use crate::types::{Ballot, Slot};

/// The durable writes an [`Acceptor`](crate::acceptor::Acceptor) makes,
/// over whatever value that deployment's log carries.
///
/// They are the voting surface of the acceptor role — a promise raise
/// (Phase 1) and an accepted record (Phase 2, an upsert-by-slot: a higher
/// ballot overwrites a lower one) — named once here so a
/// second deployment over another value type reuses the *ops* along with the
/// role, and its own batch type only has to say where they sit.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum AcceptorWrite<V> {
    /// Persist a raised promised ballot (Phase 1). Monotonically
    /// non-decreasing.
    SetPromise(Ballot),
    /// Persist the `(ballot, value)` accepted for `slot` (Phase 2).
    AppendAccepted {
        /// The slot this accept is for.
        slot: Slot,
        /// The ballot the value was accepted under.
        ballot: Ballot,
        /// The accepted value (opaque to the acceptor).
        value: V,
    },
}

/// The order a relaxed write needs: it may be lost only as a suffix, so a
/// learned record comes before every chosen index that covers it, and a lost
/// suffix never leaves a durable chosen index above a missing record. One
/// pass, with the highest chosen index written so far.
///
/// # Panics
///
/// If a [`WriteOp::Learned`] comes after a [`WriteOp::SetChosenIndex`] at or
/// above its slot: a programmer error of the core.
pub(crate) fn assert_learns_before_chosen_index(writes: &[WriteOp]) {
    let mut chosen: Option<Slot> = None;
    for op in writes {
        match op {
            WriteOp::SetChosenIndex(index) => chosen = chosen.max(Some(*index)),
            WriteOp::Learned { slot, .. } => assert!(
                chosen.is_none_or(|index| index < *slot),
                "a learned record comes before the chosen index that covers it \
                 (slot {slot}, chosen index {chosen:?})"
            ),
            _ => {}
        }
    }
}

/// A single semantic durable write the driver must apply to stable storage,
/// **in order**, before sending the batch's messages. The writes of one
/// batch ([`crate::Ready::writes`], [`crate::replica_node::ReplicaReady::writes`])
/// are one unit. A crash inside their write leaves one of three images, never
/// a prefix:
///
/// - all of them;
/// - none of them;
/// - all their **records** (the votes, the learned records and the sealed
///   state) with the **scalars** of the batch before (the promise, the chosen
///   index, the floors, the fence, the testimony, the retire mark and the
///   stored configuration). Nothing of the batch left the node, so it may
///   forget them, but not what a record proves. The store raises these at the
///   boot, and the core checks the first two: a vote is a promise of its ballot; a vote at a
///   ballot of the node's own says that the node won that ballot
///   ([`Phase2Opened`](WriteOp::Phase2Opened)); a sealed state covers the
///   promise and the floors of its batch, and the chosen index below its own
///   slot.
///
/// The relaxed [`Learned`](WriteOp::Learned) and
/// [`SetChosenIndex`](WriteOp::SetChosenIndex) ops that no fsync covered yet
/// may also be lost. Between two writes of the store they are lost as a
/// suffix of ops, inside a batch or across batches
/// ([`MustSync::Relaxed`]); the core orders them so that such a loss never
/// leaves a chosen index above a missing record
/// (`assert_learns_before_chosen_index`).
///
/// A store may hold them back and write them with the next batch that needs an
/// fsync: they are then a part of that unit, with the same three images. The batch of
/// a win may go first and leave them behind ([`WriteOp::is_win`]). Every other
/// synced write covers each relaxed write before it.
///
/// The one durable write of a matchmaker is whole or lost.
///
/// The variants map one-to-one onto the durable state:
/// [`Acceptor`](WriteOp::Acceptor) carries the acceptor role's own two ops
/// over this deployment's value ([`AcceptorWrite`]),
/// [`AcceptorFloor`](WriteOp::AcceptorFloor) raises the acceptor's floor,
/// [`Learned`](WriteOp::Learned) writes a record of the replica's learned
/// log, [`SetChosenIndex`](WriteOp::SetChosenIndex) advances the contiguous
/// commit index, and [`Truncate`](WriteOp::Truncate) and
/// [`TrimmedTo`](WriteOp::TrimmedTo) move the floor of the learned log.
///
/// # Which role emits which op
///
/// The classification is role-shaped, and stays that way. The acceptor's
/// own durable state (the promise, the accepted records, the acceptor floor)
/// moves only by an [`Acceptor`](WriteOp::Acceptor) or
/// [`AcceptorFloor`](WriteOp::AcceptorFloor) op, emitted by
/// [`Acceptor`](crate::acceptor::Acceptor) in the method that makes the
/// change. The replica's learned log (Compartmentalized Paxos §3.3: a
/// replica learns) moves only by
/// [`Learned`](WriteOp::Learned), [`SetChosenIndex`](WriteOp::SetChosenIndex),
/// [`Truncate`](WriteOp::Truncate) and [`TrimmedTo`](WriteOp::TrimmedTo).
/// [`Proposer`](crate::proposer::Proposer) emits no log op: it holds no
/// log. A [`ColocatedNode`](crate::ColocatedNode) runs both an acceptor and a
/// replica, so its store keeps two logs; a
/// [`ReplicaNode`](crate::ReplicaNode) (#144) keeps only the learned log.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum WriteOp {
    /// A write of the node's acceptor role: the raised promise, or the
    /// `(ballot, command)` accepted for a slot. Overwriting a stale
    /// lower-ballot accept for a now-chosen slot is load-bearing for restart
    /// safety (see [`crate::ColocatedNode`]).
    Acceptor(AcceptorWrite<Command>),
    /// Persist the `(ballot, command)` **chosen** at `slot` in the replica's
    /// learned log, read back through [`crate::Storage::learned`]. Never a
    /// vote: the learned log is apart from the acceptor's records, and
    /// nothing counts it toward a quorum, so an audit that folds durable
    /// accepts into a quorum oracle must not fold this.
    Learned {
        /// The chosen slot.
        slot: Slot,
        /// The ballot the command was chosen at.
        ballot: Ballot,
        /// The chosen command.
        command: Command,
    },
    /// Raise the acceptor's floor to `slot`, and drop every accepted record
    /// and faulty entry below it. Monotonically non-decreasing. Emitted by
    /// the log's acceptor ([`crate::acceptor::Acceptor`]) only; the slot
    /// is a floor point, which `f + 1` learners reported durable
    /// (Compartmentalized Paxos §3.3, `301b57d:specs/tla/replica-watermark/`).
    AcceptorFloor(Slot),
    /// Advance the durable chosen index (commit index) to `slot`.
    SetChosenIndex(Slot),
    /// Sync the learned log before a **watermark report** of it leaves
    /// (frankenpaxos's `ChosenWatermark`, `crate::replica::report`): every
    /// slot below `watermark` is learned, readable and covered by a
    /// [`SetChosenIndex`](WriteOp::SetChosenIndex) written before this op.
    /// A marker with no state of its own: a store applies nothing for it,
    /// and only fsyncs the batch ([`MustSync::Sync`]), so a crash never
    /// loses a slot that a leader's floor point counts
    /// (`301b57d:specs/tla/replica-watermark/`, the control `report_before`).
    Report(Slot),
    /// Truncate the learned log below `first`, discarding the compacted
    /// prefix, and record `first` as the durable floor of the learned log. Decided by the log (a
    /// `Control::Truncate` the walk reached, see
    /// `crate::ColocatedNode::compact`); `first` always sits within the chosen
    /// prefix, so nothing undecided is dropped.
    Truncate {
        /// The first slot still retained. Everything below it is dropped.
        first: Slot,
        /// The journal state after every slot below `first` (#204),
        /// **sealed** durably in the same flush: the journal fold is rebuilt
        /// on boot by replaying the retained log from the floor, so the state
        /// the dropped slots folded to must be kept — a restart that folded
        /// from an empty state would judge every later write against the
        /// wrong writer and the wrong next position.
        sealed: JournalState,
    },
    /// Jump below the trim point (#186, [`crate::Message::TrimmedTo`]):
    /// record `point` as the durable floor of the learned log and at least
    /// `point - 1` as the durable chosen index, drop every learned record
    /// below `point`, and seal `state`. No bytes and no ballot: the promise does
    /// not move.
    TrimmedTo {
        /// The trim point: the first slot still retained.
        point: Slot,
        /// The journal state at `point`, persisted as the sealed base: the
        /// slots below it will never be walked here, so this is the only
        /// carrier of what they folded to (see [`WriteOp::Truncate::sealed`]).
        state: JournalState,
    },
    /// Raise the durable **registration fence** to `ballot` (#1002 (retire
    /// fence gaps)): a matchmaker registration at `ballot` names this node
    /// (its own campaign's, or one a probe answer reported), and it stays in
    /// the matchmakers' histories until a GC floor above it is effective.
    /// Read back through [`crate::Storage::registration_fence`]. Emitted by
    /// the node's wiring, not by a role, and only on a matchmaker
    /// deployment: plain Multi-Paxos never writes it. Synced: the campaign
    /// that raises it sends its registration in the same batch, and a crash
    /// must not leave the registration out with the fence lost.
    RegistrationFence(Ballot),
    /// Write the durable **owner testimony** (the gone-node gap, PR #1064):
    /// this node won Phase 1 at `ballot`, the highest ballot it ever won. Read
    /// back through [`crate::Storage::phase2_opened`]. Emitted by the node's
    /// wiring when a campaign wins, and only on a matchmaker deployment:
    /// plain Multi-Paxos never writes it. Synced: the win sends its first
    /// `Accept` in the same batch, and a crash must not leave an `Accept`
    /// out with the testimony lost, or a candidate could skip a
    /// configuration that holds its vote. For the same reason a store that
    /// kept the vote and lost the testimony raises it at the boot.
    Phase2Opened(Ballot),
    /// Write the durable **retire mark** (#1002 (retire fence gaps)): every
    /// matchmaker agreed that this node may retire. Read back through
    /// [`crate::Storage::retire_mark`]. Only a matchmaker deployment writes
    /// it, once, when a retirement check completes. Synced: the driver may
    /// shut the node down as soon as it reads the mark.
    RetireMark(RetireMark),
    /// Write the **stored configuration** (#1777 (campaign with the stored
    /// configuration)): the last acceptor configuration this node received,
    /// from an owner order or from a leadership it heard. Read back through
    /// [`crate::Storage::stored_config`]: a restarted node campaigns with it,
    /// as the proposer of Matchmaker Paxos uses the configuration an outside
    /// service gave it (MMP §4.2), and never learns it again from the
    /// matchmakers. Only a matchmaker deployment writes it. Synced: a
    /// campaign may register it in the same batch.
    StoredConfig(StoredConfig),
}

/// What binds a configuration that a node campaigns with (Pierre,
/// 2026-12-15, `301b57d:specs/tla/owner-config/`, `Stale = "refuse"`).
///
/// A node campaigns with the configuration it stores (MMP §4.2). A
/// configuration it heard from a leader is bound to the ballot of that
/// leadership; once the GC floor of every matchmaker passed that ballot,
/// nothing keeps the members of that configuration alive, and a
/// registration of it above the floor could put a configuration with no
/// live quorum in every later `H_b`. An owner's order and an operator's
/// reconfiguration name a configuration that is in force now.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Bound {
    /// An owner's order or an operator's reconfiguration: bound to no
    /// earlier ballot, never refused as released.
    Order,
    /// A belief: the configuration that the leadership of this ballot ran
    /// (zero for the bootstrap configuration).
    Heard(Ballot),
}

/// The acceptor configuration a node keeps on disk (#1777 (campaign with the
/// stored configuration)), and what binds it ([`Bound`]): the ballot of the
/// leadership that ran it, or an owner's order.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct StoredConfig {
    /// What binds the configuration.
    pub bound: Bound,
    /// The configuration.
    pub config: AcceptorConfig,
}

impl StoredConfig {
    /// The ballot the configuration is bound to: zero for an order.
    #[must_use]
    pub fn since(&self) -> Ballot {
        match self.bound {
            Bound::Order => Ballot::zero(),
            Bound::Heard(since) => since,
        }
    }
}

/// A node's **retire mark** in a journal (#1002 (retire fence gaps)):
/// whether every matchmaker of the set agreed it may retire. A check is
/// final: each matchmaker that agreed refuses every later registration that
/// names the node, and a removed node id is never booked again
/// (`301b57d:specs/tla/retire-fence`, `Rebook = FALSE`). A boot that reads a checked
/// mark stays checked.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RetireMark {
    /// Whether every matchmaker agreed this node may retire.
    pub checked: bool,
}

impl From<AcceptorWrite<Command>> for WriteOp {
    fn from(write: AcceptorWrite<Command>) -> Self {
        WriteOp::Acceptor(write)
    }
}

/// Whether a [`crate::Ready`] batch must be flushed to stable storage (fsync'd)
/// **before** its messages are sent.
///
/// A promise-raise or an accepted-append is a safety-critical durable write: a
/// crash that loses it lets a node renege on a promise or vote, so it requires an
/// fsync. A batch that only learns chosen slots and advances the chosen index
/// carries no new promise or vote — the chosen value is already durable in the
/// quorum of votes that chose it — so it may use a relaxed (non-fsync) write
/// that a store may lose, but only as a suffix of its writes:
/// a crash that loses it makes the replica forget what it learned above its
/// durable chosen index, and it learns those slots again. A learned record
/// always comes before the chosen index that covers it, so a lost suffix never
/// leaves a chosen index above a missing record.
///
/// A truncate is also fsync'd: it must land in the same flush as (and after) any
/// chosen-index advance in the batch, else a crash could leave a durable floor
/// above the durable chosen index (an unfillable hole below the node's own floor).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum MustSync {
    /// The batch raises a promise or appends an accept: fsync before sending.
    Sync,
    /// The batch only learns chosen slots and advances the chosen index: a
    /// relaxed write is safe.
    Relaxed,
}

impl MustSync {
    /// The durability a batch of `writes` needs: [`MustSync::Sync`] when any
    /// op needs an fsync ([`WriteOp::needs_sync`]), relaxed otherwise.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn for_batch(writes: &[WriteOp]) -> Self {
        let sync = if writes.iter().any(WriteOp::needs_sync) {
            MustSync::Sync
        } else {
            MustSync::Relaxed
        };
        // Negative space: a promise or a vote is never written relaxed.
        if writes.iter().any(|w| matches!(w, WriteOp::Acceptor(_))) {
            assert!(
                sync == MustSync::Sync,
                "a promise or a vote is always fsync'd"
            );
        }
        sync
    }
}

impl WriteOp {
    /// Whether this op requires an fsync (a promise-raise, an accepted
    /// record, an acceptor floor, a watermark report, a truncate, a trim-point jump, or a
    /// registration fence, a won ballot, a retire mark or a stored
    /// configuration). A learned record and the chosen index are relaxed.
    #[must_use]
    pub fn needs_sync(&self) -> bool {
        matches!(
            self,
            WriteOp::Acceptor(_)
                | WriteOp::AcceptorFloor(_)
                | WriteOp::Report(_)
                | WriteOp::Truncate { .. }
                | WriteOp::TrimmedTo { .. }
                | WriteOp::RegistrationFence(_)
                | WriteOp::Phase2Opened(_)
                | WriteOp::RetireMark(_)
                | WriteOp::StoredConfig(_)
        )
    }

    /// Whether `writes` is the batch of a node that just won, whose synced writes a
    /// store may make durable before the relaxed ones that wait, of this batch and of
    /// the ones before. The followers must hear their new leader before a slow disk
    /// wrote large learned records. The won ballot and the votes say nothing of the
    /// learned log. Any other synced write in the batch, such as a
    /// [`Report`](WriteOp::Report), covers the relaxed ones.
    #[must_use]
    pub fn is_win(writes: &[WriteOp]) -> bool {
        let wins = |op: &WriteOp| matches!(op, WriteOp::Phase2Opened(_));
        let votes = |op: &WriteOp| matches!(op, WriteOp::Acceptor(_));
        writes.iter().any(wins)
            && (writes.iter()).all(|op| wins(op) || votes(op) || !op.needs_sync())
    }
}

#[cfg(test)]
mod tests;
