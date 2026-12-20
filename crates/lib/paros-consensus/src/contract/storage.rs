//! The read-only [`Storage`] port the core depends on.

use crate::contract::config::Config;
use crate::contract::hard_state::HardState;
use crate::contract::write::{RetireMark, StoredConfig};
use crate::journal::Command;
use crate::journal::state::JournalState;
use crate::types::{Ballot, Slot};

/// A read-only recovery/serving port. The **application** implements it and owns
/// *all* writes; the core only ever *reads back* state the application has
/// already persisted (per the [`crate::Ready`] handshake's durability ordering).
///
/// This mirrors etcd-raft's `Storage`: every method is a read. The driver
/// writes the store when it applies the [`WriteOp`](crate::WriteOp)s of a [`crate::Ready`],
/// never through this trait, which keeps the core testable against an
/// in-memory fake. [`MemStorage`](crate::contract::MemStorage) is the
/// reference implementation of both halves.
///
/// Bootstrap and restart are the same path: the core reads durable state back in
/// on construction and resumes. A fresh node is just an empty/sentinel
/// `Storage`.
///
/// All methods are infallible: verifying and classifying durable records is
/// the storage layer's job (its boot scan), done before the core reads
/// anything back through this port.
///
/// Ten methods are required. Five more serve only a deployment with
/// matchmakers, and their defaults fit a deployment without them: no
/// registration fence, the retire mark of a node that never retired, no
/// vote mark, no stored configuration and no won ballot. A deployment with matchmakers
/// persists
/// [`WriteOp::RegistrationFence`](crate::WriteOp::RegistrationFence) and
/// [`WriteOp::RetireMark`](crate::WriteOp::RetireMark) and
/// [`WriteOp::StoredConfig`](crate::WriteOp::StoredConfig) and
/// [`WriteOp::Phase2Opened`](crate::WriteOp::Phase2Opened) and
/// [`WriteOp::Voted`](crate::WriteOp::Voted), so its store must
/// read them back: a default that hid a persisted fence would let a node
/// retire below a registration that names it, and one that hid a won
/// ballot would let a candidate skip a configuration that holds a vote. Each default asserts that
/// the configuration has no matchmakers, so a store that forgot to override
/// one stops the boot.
pub trait Storage {
    /// The durable [`HardState`] and static [`Config`] to initialize the node
    /// with. Called once, at construction.
    fn initial_state(&self) -> (HardState, Config);

    /// The `(ballot, command)` the acceptor accepted for `slot`, if any.
    fn accepted(&self, slot: Slot) -> Option<(Ballot, Command)>;

    /// The acceptor's floor: the first slot whose vote is still kept
    /// ([`WriteOp::AcceptorFloor`](crate::WriteOp::AcceptorFloor)).
    fn first_slot(&self) -> Slot;

    /// The last slot that holds an accepted record, or `None` when the
    /// acceptor holds none. No slot is a sentinel: `Slot(0)` is a real slot (#56).
    fn last_slot(&self) -> Option<Slot>;

    /// The `(ballot, command)` the replica learned chosen at `slot`, if any
    /// ([`WriteOp::Learned`](crate::WriteOp::Learned)). The learned log is
    /// apart from the acceptor's records (Compartmentalized Paxos §3.3: a
    /// replica learns).
    fn learned(&self, slot: Slot) -> Option<(Ballot, Command)>;

    /// The replica's floor: the first slot the learned log still keeps
    /// ([`WriteOp::Truncate`](crate::WriteOp::Truncate),
    /// [`WriteOp::TrimmedTo`](crate::WriteOp::TrimmedTo)).
    fn learned_first(&self) -> Slot;

    /// The last slot of the learned log, a readable or a faulty record, or
    /// `None` when it holds no record.
    fn learned_last(&self) -> Option<Slot>;

    /// The learned records whose value a boot scan found lost: the replica
    /// pulls them again from a peer. A storage that cannot rot has none.
    fn learned_faulty(&self) -> Vec<Slot>;

    /// The **sealed** journal state (#204): what the slots below
    /// [`Storage::learned_first`] folded to, persisted when truncation (or a
    /// trim-point jump) dropped them. Read once at construction: the journal
    /// fold starts from it at the floor and replays the retained log, so a
    /// restart after truncation reaches the state of a node that never
    /// restarted. A storage that has never truncated has nothing sealed: it
    /// returns the journal's birth, `JournalState::default()`.
    fn sealed_state(&self) -> JournalState;

    /// The **recoverable faulty entries** the boot scan classified (Stage 8,
    /// CTRL): the acceptor's retained slots whose accepted *value* is lost but whose
    /// identity — `(slot, accepted_ballot)` — survived (the identifier, or the
    /// entry's own checksummed identity region). Read once at construction; the
    /// core reports each as `faulty(ballot)` in its Promise tri-state (never as
    /// "nothing accepted here" — the CTRL Figure-2 bug class) and repairs it in
    /// place from peers. A record whose identity is *also* lost must not appear
    /// here: it is unidentifiable and stays a crash at the scan. A storage
    /// that cannot rot has nothing faulty: it returns an empty list.
    ///
    /// **`faulty` may never count toward the none-tally.** This is CTRL
    /// §5.1.1's first known-fatal mutation, and it was proven load-bearing by
    /// making it: a boot scan that classifies a rotted record normally but
    /// *withholds* it from the tri-state makes the acceptor answer "nothing
    /// accepted here" for a slot whose value it lost. A promise quorum that
    /// excludes the record's surviving clean copy then sees a unanimous `none`
    /// and no-op-fills (or re-allocates) an already-chosen slot — two values
    /// chosen for one slot, which turned the agreement oracles ("a durable
    /// accept quorum never decides two values for a slot", "at most one value
    /// is ever chosen for a slot") red with their full apply-time cascade.
    /// The mutation's other fate is the boot read-back's completeness assert:
    /// when the withheld record's hole lands *below* the chosen prefix, the
    /// node refuses to boot at all, before the misreport can reach a Promise.
    fn faulty_entries(&self) -> Vec<(Slot, Ballot)>;

    /// The durable **registration fence** (#1002 (retire fence gaps)): the
    /// highest ballot of a matchmaker registration this node knows names it
    /// ([`crate::contract::WriteOp::RegistrationFence`]). Read once at
    /// construction: a restarted node keeps refusing to retire below a
    /// registration it sent or heard of before the restart. A plain
    /// deployment never writes it, and a store that never held one returns
    /// `Ballot::zero()`: nothing to fence.
    ///
    /// # Panics
    ///
    /// The default panics when the configuration names matchmakers: such a
    /// store must implement this method.
    fn registration_fence(&self) -> Ballot {
        let (_, config) = self.initial_state();
        assert!(
            !config.has_matchmakers(),
            "node {}: a store of a deployment with matchmakers implements Storage::registration_fence",
            config.id
        );
        Ballot::zero()
    }

    /// The durable **owner testimony** (the gone-node gap, PR #1064): the
    /// highest ballot at which this node won Phase 1
    /// ([`crate::contract::WriteOp::Phase2Opened`]). Read once at
    /// construction: a restarted node never testifies below a ballot at which
    /// it sent an `Accept`. A plain deployment never writes it, and a store
    /// that never held one returns `Ballot::zero()`: this node never won.
    ///
    /// # Panics
    ///
    /// The default panics when the configuration names matchmakers: such a
    /// store must implement this method.
    fn phase2_opened(&self) -> Ballot {
        let (_, config) = self.initial_state();
        assert!(
            !config.has_matchmakers(),
            "node {}: a store of a deployment with matchmakers implements Storage::phase2_opened",
            config.id
        );
        Ballot::zero()
    }

    /// The durable **retire mark** (#1002 (retire fence gaps),
    /// [`crate::contract::WriteOp::RetireMark`]). Read once at construction.
    /// A plain deployment never writes it, and a store that never held one
    /// returns `RetireMark::default()`: unchecked.
    ///
    /// # Panics
    ///
    /// The default panics when the configuration names matchmakers: such a
    /// store must implement this method.
    fn retire_mark(&self) -> RetireMark {
        let (_, config) = self.initial_state();
        assert!(
            !config.has_matchmakers(),
            "node {}: a store of a deployment with matchmakers implements Storage::retire_mark",
            config.id
        );
        RetireMark::default()
    }

    /// The durable **vote mark** ([`crate::contract::WriteOp::Voted`]): this
    /// node voted once at least. Read once at construction. A plain
    /// deployment never writes it, and a store that never held one returns
    /// `false`.
    ///
    /// # Panics
    ///
    /// The default panics when the configuration names matchmakers: such a
    /// store must implement this method.
    fn voted(&self) -> bool {
        let (_, config) = self.initial_state();
        assert!(
            !config.has_matchmakers(),
            "node {}: a store of a deployment with matchmakers implements Storage::voted",
            config.id
        );
        false
    }

    /// The durable **stored configuration** (#1777 (campaign with the stored
    /// configuration), [`crate::contract::WriteOp::StoredConfig`]): the last
    /// configuration this node received, from an owner order or a
    /// leadership it heard. Read once at construction. A plain deployment
    /// never writes it, and a store that never held one returns `None`: the
    /// node boots on the bootstrap configuration.
    ///
    /// # Panics
    ///
    /// The default panics when the configuration names matchmakers: such a
    /// store must implement this method.
    fn stored_config(&self) -> Option<StoredConfig> {
        let (_, config) = self.initial_state();
        assert!(
            !config.has_matchmakers(),
            "node {}: a store of a deployment with matchmakers implements Storage::stored_config",
            config.id
        );
        None
    }
}

#[cfg(test)]
mod tests;
