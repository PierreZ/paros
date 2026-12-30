//! The four traits through which the journal reaches the outside: the
//! storage, the network, the clock and the random values. Beside them,
//! [`ReplicaImage`] is what a replica needs of the image of its storage.
//!
//! The library does no I/O and starts no runtime. A program implements
//! these traits (paros-journal-moonpool implements them on moonpool), and
//! gives them to each task and to each handle. The traits require no `Send`
//! and no executor: a future of the library is `Send` when the program's
//! types are.

// The traits ask no `Send` of their futures, on purpose: a program on a
// single-threaded executor (a simulation, a browser) needs none. A future
// of a program's own type is `Send` when that type's is.
#![expect(
    async_fn_in_trait,
    reason = "the futures of the ports are Send exactly when the program's are"
)]

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use paros_consensus::journal::Command;
use paros_consensus::links::Moving;
use paros_consensus::{Ballot, Slot, WriteOp};

use crate::config::Address;
use crate::wire::Packet;

/// What a call of [`Storage::scrub`] did, and what it knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scrub {
    /// The call read a part of the storage. A storage does not read at every
    /// call.
    pub read: bool,
    /// What it knows of the whole storage.
    pub found: Scrubbed,
    /// The storages that share a disk, this one too: the task rests for all of
    /// them, unless this one knows of damage
    /// ([`Tunables::scrub_rest`](crate::config::Tunables::scrub_rest)). At least
    /// one.
    pub stores: u32,
}

impl Scrub {
    /// The answer of a storage that checks nothing.
    pub const UNCHECKED: Self = Self {
        read: false,
        found: Scrubbed::Pass,
        stores: 1,
    };
}

/// What a call of [`Storage::scrub`] knows of the whole storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scrubbed {
    /// The call ended no pass, and it knows of no damage.
    Part,
    /// The call ended a pass over everything that the storage holds, and
    /// the storage knew of no damage at any call of that pass.
    Pass,
    /// The storage knows of damage that waits for a repair: a record that
    /// nobody wrote again yet and that no floor passed, or something that
    /// the storage repairs itself at a later call. The storage is not
    /// whole, whatever an earlier pass said, and the pass under way does not
    /// count: a check skips what the damage hides.
    Damage,
}

/// The durable state of one task.
///
/// One trait covers the shapes of storage that the roles have: a node
/// writes [`paros_consensus::WriteOp`]s and boots from a
/// [`paros_consensus::Storage`]; a matchmaker writes
/// [`paros_consensus::matchmaker::MatchmakerWriteOp`]s and boots from a
/// [`paros_consensus::matchmaker::RegistryStorage`].
///
/// A storage is created with what its role needs at its first boot: the
/// store of a node holds the node's `Config` from its creation, and the
/// store of a bootstrap matchmaker is formatted
/// (`MatchmakerHardState::formatted`).
///
/// **Time limit.** A storage fails each I/O that takes more than
/// [`Tunables::storage_timeout`] with an error of kind
/// [`io::ErrorKind::TimedOut`], and the task stops: a hung disk must not
/// hold a task for ever. The limit is on one I/O (a read, a write, a sync),
/// never on a whole call: a load scans the whole store, and its length
/// grows with the store. paros-journal-moonpool's `Bounded` provider does
/// it for a store on moonpool. A dropped I/O may still land, since a real
/// device does not stop an I/O it took. So after such an error the program
/// restarts the whole process, or waits until the device ends the I/O it
/// holds, before it loads the storage again: a load that runs beside a
/// late write of the dropped I/O may not read the last batch whole or not
/// at all.
///
/// [`Tunables::storage_timeout`]: crate::config::Tunables::storage_timeout
pub trait Storage {
    /// What a boot reads back.
    type Image;
    /// One write of the role.
    type Write;

    /// Reads the storage at a boot.
    ///
    /// The image holds every batch that [`Storage::persist`] returned for.
    /// After a crash or a failed `persist` (the task stopped), the image
    /// holds the last batch whole, not at all, or all its records with the
    /// scalars of the batch before: no promise, vote or report of that batch
    /// left the task. What it learned may have left (a `Commit`, a page, an
    /// answer): the votes of a quorum hold it. A record proves some scalars, and
    /// the storage raises them at the load: the promise is at or above the
    /// ballot of every vote, and the owner testimony of a node with
    /// matchmakers is at or above each of its votes at a ballot of its own
    /// ([`paros_consensus::WriteOp`] has the whole list). The batch
    /// of a matchmaker is one record: the image holds it whole or not at all.
    ///
    /// # Errors
    ///
    /// The storage cannot be read. The task stops. An error of kind
    /// [`io::ErrorKind::InvalidData`] is a refusal: the storage holds
    /// evidence of damage, or a rule of the storage was broken, and on a
    /// device whose damage stays, to load again gives the same error. Any other error is a failure of
    /// the device: the program restarts the task (in a simulation, its
    /// process crashes), and the next load reads what the device holds.
    async fn load(&mut self) -> io::Result<Self::Image>;

    /// Writes one batch, in order, and returns when the whole batch is
    /// durable.
    ///
    /// # Errors
    ///
    /// The batch may be durable or not. The task stops: the journal does
    /// not know what its storage holds, and it never writes again before
    /// a new load (a failed write may leave pages that the device lost
    /// in the cache, fsyncgate). The kinds of the errors are those of
    /// [`Storage::load`].
    async fn persist(&mut self, writes: &[Self::Write]) -> io::Result<()>;

    /// Checks and repairs a part of what the storage holds, between two
    /// batches: a node calls it at each beat, so damage on its disk is
    /// found and repaired with no write to drive it, also in a quiet
    /// journal. After a call that read, a node with no use for `soon` does
    /// not call it for a while ([`Tunables::scrub_rest`]), so a slow disk
    /// keeps time for the journal, and a node that owes no pass waits longer
    /// after a whole one ([`Tunables::scrub_pass_rest`]). So does one that asks `soon` of a storage
    /// that then reads nothing. A storage that checks nothing returns
    /// at once. The method
    /// has no default on purpose: a wrapper around a storage must forward
    /// it, or the scrub of the storage it wraps never runs.
    ///
    /// [`Tunables::scrub_rest`]: crate::config::Tunables::scrub_rest
    /// [`Tunables::scrub_pass_rest`]: crate::config::Tunables::scrub_pass_rest
    ///
    /// `soon` says that something waits for the end of a pass: the node
    /// serves in no configuration that it knows, and a move may name it only
    /// once a pass read its whole store. It serves no traffic, so the storage
    /// may check more at each call. Once that pass ended the node asks
    /// `soon` no more, so an idle spare does not read its disk at that pace
    /// for ever. While a record that the storage knows to be damaged waits
    /// for its write, no pass can count: the storage may then check at its
    /// usual pace, whatever `soon` says.
    ///
    /// The answer says what the call knows of the whole storage
    /// ([`Scrub`]). A node reports that its store is whole
    /// ([`crate::wire::Feedback::Node`]) from it, and a controller offers
    /// only such a node as a spare. A storage that checks nothing returns
    /// [`Scrub::UNCHECKED`].
    ///
    /// # Errors
    ///
    /// The kinds of the errors are those of [`Storage::load`]. The task
    /// stops, as after a failed [`Storage::persist`].
    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub>;
}

/// Learned records, by slot.
pub type Records = BTreeMap<Slot, (Ballot, Command)>;

/// The bytes that the disk of one storage moved, reads and writes together, since
/// the program created it. A clone is the same count: the storage adds to it
/// while the task that waits for the storage reads it.
#[derive(Clone, Debug, Default)]
pub struct DiskProgress(Arc<AtomicU64>);

impl DiskProgress {
    /// The disk moved `bytes` more.
    pub fn moved(&self, bytes: u64) {
        self.0.fetch_add(bytes, Ordering::Relaxed);
    }

    /// The bytes that it moved so far.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// The storage of a learner: a node, or a replica of the replica tier.
///
/// The core keeps only its recent learned records in memory
/// (`Limits::window_bytes` of [`JournalConfig::limits`]). The task reads an
/// older one back from here when a reader, a peer or the core needs it.
///
/// [`JournalConfig::limits`]: crate::config::JournalConfig::limits
pub trait LearnedStorage: Storage<Write = WriteOp> {
    /// From now on a [`Storage::load`] leaves only the newest learned records
    /// in memory, about `bytes` of them
    /// (`paros_consensus::Storage::learned_window` of its image). It still
    /// reads every record and reports each damaged one. The task calls this
    /// before its load with the `Limits::window_bytes` that it gives the core.
    fn keep_recent(&mut self, bytes: u64);

    /// Reads the learned records of `slots`, in order: the first of them, and
    /// the next ones while all together weigh at most `max_bytes`
    /// (`paros_consensus::Weigh`). The slots are not empty, a durable batch
    /// wrote each of them, and no durable floor passed one.
    ///
    /// # Errors
    ///
    /// The kinds of the errors are those of [`Storage::load`]. A damaged record
    /// is an error too, and no refusal: the task stops, and the next load finds
    /// the damage, so the core learns the slot again from a peer. A record that
    /// lost every copy of its identity too is a refusal, as in a load.
    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records>;

    /// What the disk of this storage moved. A node that waits for a call of its
    /// storage reads the count: a disk that moves is slow, and one that does
    /// not hangs ([`Tunables::repeated_beats`]). So a storage moves its data in
    /// pieces that each take a small part of that time, and counts each one
    /// when it ends.
    ///
    /// The method has no default on purpose: a wrapper around a storage must
    /// forward it, or the node takes a slow disk for a dead one.
    ///
    /// [`Tunables::repeated_beats`]: crate::config::Tunables::repeated_beats
    fn progress(&self) -> DiskProgress;
}

/// What a replica of the replica tier boots from
/// ([`run_replica`](crate::task::run_replica)): the image of its storage,
/// which can tell a new store from one that lost its base to damage.
pub trait ReplicaImage: paros_consensus::Storage {
    /// Whether no sealed state reads, and the storage holds one that is
    /// damaged: the slots below the replica's floor are lost, and the image
    /// shows no floor. A trimmed log with no record then looks like a new
    /// store.
    fn base_damaged(&self) -> bool;

    /// Whether the store is new: it holds no learned record, not even a
    /// damaged one, and no sealed state, not even a damaged one.
    fn is_new(&self) -> bool {
        self.learned_last().is_none()
            && self.learned_first() == paros_consensus::Slot(0)
            && !self.base_damaged()
    }
}

/// A storage in memory has no damaged sealed state.
impl ReplicaImage for paros_consensus::contract::MemStorage {
    fn base_damaged(&self) -> bool {
        false
    }
}

/// The network of one task or one handle: packets to an address, and the
/// packets that reach this one.
///
/// The contract of a TCP connection, as `FoundationDB`'s
/// `RequestStream::send` gives it: a packet may be lost or late, and it
/// reaches its address at most once. Packets from one sender to one address
/// keep their order, except across a new connection, where an older packet
/// can come after a newer one; packets of two kinds may cross. The network
/// never repeats a packet: a second copy is one that the journal itself
/// sent again (a handle that resends, a batcher that asks every node). The
/// journal is safe with each of those; it is live once the network delivers
/// again.
pub trait Network {
    /// Sends `packet` to `to`. It returns once the packet left, or was
    /// lost: no answer is waited for.
    ///
    /// # Errors
    ///
    /// The packet did not leave. The caller treats it as lost.
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()>;

    /// The next packet that reached this address.
    ///
    /// The future is **cancel safe**: a loop drops it when its clock fires
    /// first, and a packet that it did not return stays for the next call.
    ///
    /// # Errors
    ///
    /// The network of this address stopped. The task stops.
    async fn receive(&self) -> io::Result<Packet>;

    /// The name of the process that serves `address`, as a simulation
    /// knows it: an `ip` or an `ip:port`. The journal names the holders of
    /// its data with it when it declares them to a simulation
    /// ([`crate::shard`]). A network with no simulation gives the address
    /// itself.
    ///
    /// The method has no default on purpose: a wrapper around a network
    /// must forward it, or the simulation does not know the holders and
    /// protects nothing.
    fn host(&self, address: &Address) -> String;

    /// The link with the process of `address`, while a message on it is under
    /// way: a part of it passed, and the rest still comes. `None` when nothing
    /// moves: the link is idle, or silent.
    ///
    /// A wait on that process counts only silence
    /// ([`paros_consensus::links`]): on a slow link its answer comes after the
    /// large values that go before it.
    ///
    /// The method has no default on purpose: a wrapper around a network
    /// must forward it, or the tasks take a slow link for a dead one.
    fn moving(&self, address: &Address) -> Option<Moving>;

    /// Whether the failure detector of the network says that nobody answers at
    /// the socket of `address`. This is the one thing that says that a peer is dead: a
    /// process that is only slow is not. The detector knows nothing of an
    /// address before the first packet to it.
    ///
    /// The method has no default on purpose: a wrapper around a network
    /// must forward it, or nobody replaces a dead task.
    fn is_dead(&self, address: &Address) -> bool;
}

/// The time of a task or a handle.
pub trait Clock {
    /// The time now, from any fixed start.
    fn now(&self) -> Duration;

    /// Waits for `duration`. The future is cancel safe.
    async fn sleep(&self, duration: Duration);
}

/// The random values of a task: the election timeouts, the first call id
/// of a handle and of a controller.
pub trait Random {
    /// A value drawn in `range`, `low..high`, with `low < high`.
    fn between(&self, low: u64, high: u64) -> u64;
}
