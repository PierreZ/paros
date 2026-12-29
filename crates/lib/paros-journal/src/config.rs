//! The configuration of one journal: its id, the address of each task, and
//! the tunables of the loops.
//!
//! The whole configuration of a journal is its id, the list of its tasks
//! with their addresses, the nodes of its first configuration, and the
//! tunables (plan of stage 1, "What a program does with the library").
//! The program chooses the addresses, and gives the same [`JournalConfig`]
//! to every task and every handle. A journal controller
//! ([`crate::task::run_controller`]) heals the journal: it moves the
//! journal onto spare nodes.
//!
//! The nodes of the journal are its **pool**: every node that a
//! configuration may name. The first configuration names
//! [`JournalConfig::members`]; the other nodes are **spares**. A spare runs
//! like every node, holds no data and votes on nothing until a change of
//! members names it ([`crate::handle::Handle::reconfigure`]).
//!
//! **The pool grows** (#1869 (pool refills)). A machine can join later as
//! a new node under a new id: its program gives it the [`JournalConfig`]
//! of the journal with its own id and address added to
//! [`JournalConfig::nodes`]. The node tells each controller where it is
//! ([`crate::wire::Feedback::Announce`]), and a controller may then move
//! the journal onto it. While it knows no leader or is a spare, it tells
//! the nodes it knows too, and they admit it to their pool, and pass the
//! announcement on to the leader they know: a leader sends a node outside
//! its pool nothing, so the new node would never learn the leader, and
//! would campaign with no answer; and a controller moves the journal onto
//! a spare only once the leader and each member have it in their pool.
//! Each node that it knows may be lost, so a node that knows no leader also
//! asks the matchmakers where the members are, and the controllers, because
//! each matchmaker that it knows may be lost too.
//! Each configuration names its members with their addresses
//! (`AcceptorConfig::endpoints`), so the matchmakers record them with the
//! configuration, and each task learns where a new node is from the
//! configurations it sees ([`AddressBook`]).
//!
//! **A task with an index moves** (#2286 (replace dead roles)). A batcher, an
//! unbatcher, a proxy leader or a replica has no vote, so another machine takes
//! its place under the same index. The program tells its running tasks and
//! handles with [`JournalConfig::move_task`], and no task restarts ([`Places`]).
//! A replica has a store: the replica at the new place starts empty and
//! catches up, and the one at the old place gives back what only it holds
//! before it ends ([`crate::task::run_replica`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;

mod address_book;
mod places;

pub use address_book::{AddressBook, address_of, endpoint_of};
pub use places::{Place, Places};

use paros_consensus::Config;
use paros_consensus::contract::limits::READ_TTL_TICKS;
use paros_consensus::journal::{ClientAddress, JournalId, Op, Request};
use paros_consensus::matchmaker::MatchmakerConfig;
use paros_consensus::membership::{AcceptorConfig, MatchmakerId, QuorumSystem, ShapeError};
use paros_consensus::{Limits, NodeId, Value};

/// Where a task or a handle receives its packets. The network of the
/// program gives it a meaning (an `ip:port`, a name in memory).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Address(pub String);

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for Address {
    fn from(address: &str) -> Self {
        Self(address.to_owned())
    }
}

impl From<String> for Address {
    fn from(address: String) -> Self {
        Self(address)
    }
}

impl Address {
    /// The address as a request carries it, for its reply
    /// ([`Request::reply_to`](paros_consensus::journal::Request::reply_to)):
    /// its bytes.
    #[must_use]
    pub fn to_client(&self) -> ClientAddress {
        ClientAddress(self.0.as_bytes().to_vec())
    }

    /// The address that a request names for its reply, or `None` when its
    /// bytes are not an address (a correct client never sends such a
    /// request).
    #[must_use]
    pub fn from_client(address: &ClientAddress) -> Option<Self> {
        String::from_utf8(address.0.clone()).ok().map(Self)
    }
}

/// The most bytes of the address that a request names for its reply
/// ([`Request::reply_to`]). A node drops a batch with a longer one
/// ([`Tunables::fits_batch`]): the network bounds its frames with it.
pub const REPLY_ADDRESS_BYTES: usize = 129;

/// The most bytes of one row of the client table on the wire: its client
/// and request ids and its outcome. A trim point carries at most one
/// write's worth of rows ([`JournalConfig::core_limits`]).
pub const TABLE_ROW_BYTES: usize = 80;

/// The learned records that a node or a replica keeps in memory, in bytes
/// ([`Limits::window_bytes`]), unless [`JournalConfig::limits`] says
/// otherwise. An older record is read from the disk. A reader near the end of
/// the journal, or a node that was down for a short time, needs no old one.
pub const WINDOW_BYTES: u64 = 8 << 20;

/// The beats of a leader from one watermark report to the next
/// ([`Limits::report_beats`]), unless [`JournalConfig::limits`] says
/// otherwise: five seconds with the default [`Tunables::tick`]. The report
/// and the floor that follows it are syncs, so the period is long beside a
/// write on a slow disk: on 100 calls a second, a write takes about a second.
pub const REPORT_BEATS: u64 = 100;

/// One task of a journal: the consensus role that it runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Role {
    /// A node: a `ColocatedNode` of paros-consensus. It votes (it is an
    /// acceptor), it can lead, and it answers the calls of a handle.
    Node(NodeId),
    /// A matchmaker of Matchmaker Paxos: it keeps the configuration of each
    /// ballot.
    Matchmaker(MatchmakerId),
    /// A journal controller: it heals the journal, and it is the one owner
    /// of the matchmaker set. Its id is no node id: a matchmaker answers
    /// it at the address that its request names
    /// ([`Packet::ToMatchmaker`](crate::wire::Packet::ToMatchmaker)).
    Controller(NodeId),
    /// A batcher of Compartmentalized Paxos (§4.1), by its index in
    /// [`JournalConfig::batchers`]. It keeps nothing on disk.
    Batcher(usize),
    /// An unbatcher (§4.2), by its index in [`JournalConfig::unbatchers`].
    /// It keeps nothing on disk.
    Unbatcher(usize),
    /// A proxy leader of Compartmentalized Paxos (§3.1), by its index in
    /// [`JournalConfig::proxy_leaders`], its
    /// [`ProxyId`](paros_consensus::membership::ProxyId). It keeps nothing
    /// on disk.
    ProxyLeader(usize),
    /// A replica of the replica tier (Compartmentalized Paxos §3.3), by its
    /// index in [`JournalConfig::replicas`]. It keeps the chosen log on a
    /// store of its own.
    Replica(usize),
}

/// The first id of a replica in the messages of the core
/// ([`replica_node_id`]): far above every node id that a journal hands out,
/// so a replica is never in a pool.
const REPLICA_IDS: u64 = 1 << 62;

/// The id of replica `index` in the messages of the core: its address in
/// `Audience::Node` and in `CatchUpRequest`, outside every pool.
#[must_use]
pub const fn replica_node_id(index: usize) -> NodeId {
    NodeId(REPLICA_IDS + index as u64)
}

/// The index of the replica whose id is `id` ([`replica_node_id`]), if `id`
/// names a replica.
#[must_use]
pub fn replica_index(id: NodeId) -> Option<usize> {
    id.0.checked_sub(REPLICA_IDS)
        .and_then(|i| usize::try_from(i).ok())
}

impl Role {
    /// The name of the role, as a report shows it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Role::Node(_) => "node",
            Role::Matchmaker(_) => "matchmaker",
            Role::Controller(_) => "controller",
            Role::Batcher(_) => "batcher",
            Role::Unbatcher(_) => "unbatcher",
            Role::ProxyLeader(_) => "proxy leader",
            Role::Replica(_) => "replica",
        }
    }

    /// The id of the task, or its index in the role.
    #[must_use]
    pub fn number(self) -> u64 {
        match self {
            Role::Node(id) | Role::Controller(id) => id.0,
            Role::Matchmaker(id) => id.0,
            Role::Batcher(index)
            | Role::Unbatcher(index)
            | Role::ProxyLeader(index)
            | Role::Replica(index) => index as u64,
        }
    }

    /// The task with this [`Role::name`] and this [`Role::number`].
    #[must_use]
    pub fn of(name: &str, number: u64) -> Option<Self> {
        let index = usize::try_from(number).ok();
        let role = match name {
            "node" => Role::Node(NodeId(number)),
            "matchmaker" => Role::Matchmaker(MatchmakerId(number)),
            "controller" => Role::Controller(NodeId(number)),
            "batcher" => Role::Batcher(index?),
            "unbatcher" => Role::Unbatcher(index?),
            "proxy leader" => Role::ProxyLeader(index?),
            "replica" => Role::Replica(index?),
            _ => return None,
        };
        Some(role)
    }

    /// Whether the task has an index, and can run at another address under it
    /// ([`JournalConfig::move_task`]). The others keep their address for ever.
    #[must_use]
    pub fn moves(self) -> bool {
        match self {
            Role::Batcher(_) | Role::Unbatcher(_) | Role::ProxyLeader(_) | Role::Replica(_) => true,
            Role::Node(_) | Role::Matchmaker(_) | Role::Controller(_) => false,
        }
    }
}

/// The tunables of the loops. Each value has a range in which the journal
/// is safe: a tunable changes how fast the journal is, never what it
/// answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tunables {
    /// The time between two beats of a node: one `tick` of the core, with
    /// its re-sends. Floor: above zero (a zero tick spins the loop).
    pub tick: Duration,
    /// The election timeout of a node, in ticks: a node draws a new one in
    /// this range each time the core asks for one, and doubles the range
    /// for each campaign that brought no leader, until a leader lasts
    /// ([`Tunables::election_doublings`]). Floor: the lower end is
    /// above zero and not above the upper end.
    pub election_ticks: (u64, u64),
    /// How many times a leader repeats its last beat at most, one time for
    /// each tick, while it waits for one call of its storage; and how many
    /// times a follower repeats one answer to a beat while it waits for its
    /// own. On a slow disk one write or one scrub outlasts
    /// [`Tunables::election_ticks`], and the followers would elect another node
    /// each time; it also outlasts the windows after which the controller calls
    /// a member silent and replaces it. A larger value keeps a leader whose
    /// disk hangs for longer, and the journal takes no write then, and a member
    /// whose disk hangs (L38 of `docs/design/known-limits.md`). Floor: none.
    /// With zero a node is silent while it waits.
    pub repeated_beats: u64,
    /// How many times a node doubles [`Tunables::election_ticks`] at most.
    /// A campaign over a long log needs the other nodes to stay quiet until
    /// it ends, and a node that waits longer also finds a quorum later once
    /// an outage ends (L34 of `docs/design/known-limits.md`). Floor: none.
    /// With zero, nodes that a campaign does not ask can restart it for
    /// ever.
    pub election_doublings: u32,
    /// How much silence a handle bears in one call before it answers
    /// [`CallError::Unknown`](crate::handle::CallError::Unknown).
    /// The time in which data moves for the call does not count.
    /// Floor: above [`Tunables::resend`], so that a call has room for a
    /// re-send. Keep it well above the time that the network
    /// and the disks need for one commit: below that time, every call ends
    /// unknown.
    pub call_timeout: Duration,
    /// How long a node keeps a call that waits for its slot, its read or
    /// the registration of its move, in ticks. A call that waits longer is dropped: its handle answers
    /// unknown at its own timeout. Floor: above zero. Keep it at or above
    /// `call_timeout / tick`, or a node drops a call that its handle still
    /// waits for (the default keeps 10 s against 3 s).
    pub pending_ticks: u64,
    /// The most client calls that a node remembers ([`Tunables::pending_ticks`]
    /// long), the most reads that it holds, and the most readers whose
    /// address it keeps, each counted alone. A call or a read past the
    /// bound gets [`ClientAnswer::Busy`](crate::wire::ClientAnswer::Busy)
    /// and is not taken, so a client that sends many call ids cannot grow
    /// the memory of a node without a limit. Floor: above zero.
    pub held_calls: usize,
    /// How many beats of its controller a handover of the matchmaker set
    /// may first run with no progress before the controller gives it up.
    /// Each give-up doubles that patience, up to 64 times this value, so a
    /// short stall cannot give up every attempt in a loop; it starts again
    /// here once the matchmakers in the controller's view report a newer
    /// set. A controller that meets the stopped set finishes it later (item
    /// M1 of `paros_controller::rules`), and the operator can ask again.
    /// After lost rounds of the decree a controller waits up to 63 beats
    /// before it opens the next one, so a value below 64 can give a handover
    /// up during that wait. Floor: above zero.
    pub handover_stall_ticks: u64,
    /// The time between two beats of a journal controller: at each one it
    /// asks every task for its feedback and evaluates its rules once.
    /// Floor: above zero.
    pub controller_tick: Duration,
    /// How long a batcher, an unbatcher or a proxy leader leaves the asks of
    /// a journal controller with no answer before the controller calls it
    /// silent ([`Observer::decided`](crate::task::Observer::decided)): the
    /// program may then start it on another machine. It keeps no data, so a
    /// shorter time only starts it again more often. Floor: two beats of a
    /// controller.
    pub helper_silence: Duration,
    /// As [`Tunables::helper_silence`], for a replica, a node or a matchmaker. A new
    /// replica copies the whole log, and a new node stays in the journal for ever, so
    /// a machine that only restarts keeps them.
    /// Floor: [`Tunables::helper_silence`].
    pub replica_silence: Duration,
    /// The most records one write carries. A node drops a batch whose
    /// writes carry more ([`Tunables::fits_batch`]), and a read page carries at most this many records. Floor: above
    /// zero.
    ///
    /// With [`Tunables::write_bytes`], it bounds every packet of the
    /// journal: the largest write sets the largest `Accept`, and the byte
    /// budget of a page of the core ([`JournalConfig::core_limits`]) keeps
    /// a page at one write's worth of bytes. The network derives the size
    /// of its frames from the two (in the moonpool crate, `frame_bytes`).
    /// Never lower either one over the life of a journal: a write that it
    /// already holds must still fit a frame.
    pub write_records: usize,
    /// The most bytes of records one write carries: the sum of the lengths
    /// of its records. A node refuses a larger write, and a read page
    /// carries at most this many bytes. Floor: above zero.
    pub write_bytes: usize,
    /// The most requests one batch carries (Compartmentalized Paxos §4.1,
    /// the paper's batch size): a batcher flushes a lane that holds this
    /// many, and a node refuses a larger batch. With the write limits it
    /// bounds a slot's value: a batch's writes carry at most one write's
    /// worth of records and bytes together. Floor: above zero.
    pub batch_requests: usize,
    /// How long a batcher holds the first request of a lane at most before
    /// it sends the lane, so that more requests can join the batch. A lone
    /// request pays it. Apart from [`Tunables::tick`], which also sets the
    /// elections and the re-sends of the nodes. A delay above
    /// the tick acts as the tick, because a beat sends the lane too. Floor:
    /// none; with zero a batcher waits for no other request.
    pub batch_delay: Duration,
    /// How much silence a handle bears for a request before it sends
    /// the same request again: to another batcher, or, with no batcher, to
    /// every node of the journal. The client
    /// table runs a request once, however many copies reach the leader. It is
    /// also the period at which a read with no page asks one more node, so a
    /// short one lets a read wait on many nodes at once, and at which an operator call with no answer asks the matchmakers for the
    /// live nodes; the call itself goes once.
    /// Floor: above zero, and below [`Tunables::call_timeout`].
    pub resend: Duration,
    /// The time limit of one I/O of the storage of a node or a matchmaker
    /// (one read, one write, one sync), which the storage applies
    /// ([`Storage`]). An I/O past it fails as a failure of the device, and
    /// the task stops: a hung disk never holds a task for ever. The limit
    /// is on one I/O, never on a whole call: a load scans the whole store.
    /// Keep it above the slowest I/O of a slow but healthy disk. Floor:
    /// above zero.
    ///
    /// [`Storage`]: crate::ports::Storage
    pub storage_timeout: Duration,
    /// How long a node or a replica keeps learned slots in memory before it
    /// writes them on their own. They need no sync: the votes of a quorum hold
    /// each value, and a crash that takes them makes the task learn them
    /// again. So they go to the disk in front of the next write that needs a
    /// sync, and only a journal with no such write comes to this limit. A beat
    /// reads it, so a task that waits for its disk writes them later. A larger
    /// value makes a crash of a quiet journal take more slots, and leaves a
    /// damaged learned record unrepaired for longer. Floor: none; with zero
    /// each beat writes them.
    pub learned_wait: Duration,
    /// How many times the time of a scrub a node or a replica then rests from it
    /// ([`Storage::scrub`]), for each store on its disk ([`Scrub::stores`]).
    /// The beats alone would give the scrub the same number of reads on every
    /// disk. A machine runs the nodes and the replicas of many journals on one
    /// disk, and on a slow one the votes and the reads of the journals would
    /// wait behind these reads. With 15, the scrubs of all the stores of a disk
    /// together wait for it less than a fifteenth of the time, while the rest is
    /// below [`Tunables::scrub_rest_most`]. A store that knows of damage rests
    /// for itself alone, because only a later scrub learns that the damage is
    /// repaired. A spare that owes a pass does not
    /// rest, because a move waits for it, unless its store waits for the write
    /// of a damaged record: no pass can count before that write. Floor: none;
    /// with zero a node does not rest for the disk.
    ///
    /// [`Storage::scrub`]: crate::ports::Storage::scrub
    /// [`Scrub::stores`]: crate::ports::Scrub::stores
    pub scrub_rest: u32,
    /// The longest rest after a scrub, for each store on the disk. It keeps the
    /// time of a pass over a store bounded on any disk: for each part, this, the
    /// beats to the next scrub of the storage, and the read. A larger value
    /// leaves rot on a slow disk unread for longer. Floor: none; with zero a
    /// node does not rest for the disk.
    pub scrub_rest_most: Duration,
    /// The rest of a node or a replica after a scrub ended a pass over its whole store and
    /// found no damage, unless the node owes another pass. An idle journal
    /// has a small store, and the node would read all of it again at each
    /// scrub, for ever. A larger value leaves rot in a small store unread for
    /// longer. Floor: none; with zero the passes follow each other.
    pub scrub_pass_rest: Duration,
}

impl Tunables {
    /// The rest that a check of a store owes to the other work of its disk,
    /// after the check waited `took` for that disk, when `stores` stores of
    /// the disk are checked in the same way ([`Self::scrub_rest`],
    /// [`Self::scrub_rest_most`]).
    #[must_use]
    pub fn rest_after(&self, took: Duration, stores: u32) -> Duration {
        took.saturating_mul(self.scrub_rest)
            .min(self.scrub_rest_most)
            .saturating_mul(stores)
    }

    /// The default tunables: a beat every 50 ms, an election timeout of
    /// 10 to 20 beats, at most 32 times longer after lost campaigns, a leader
    /// that repeats its beat at most 60 times (3 s) while it waits for its
    /// disk, a call timeout of 3 s, a handover that may stall for 100 beats of its controller (25 s), at most 64 beats (3.2 s) between two re-sends
    /// of the open rounds, a controller that beats every 250 ms, a write
    /// of at most 1,024 records and 10 MB (10,000,000 bytes, the size limit
    /// of a `FoundationDB` transaction), batches of at most 16 requests
    /// that wait 1 ms for more, a re-send of a request after 500 ms with no
    /// reply, a node that holds at most 4,096 calls, reads and readers, a
    /// storage call that fails after 30 s, learned slots that wait 1 s for a
    /// sync, and a rest of 15 times the time of
    /// a scrub, 10 s at most, and one of 2 s after a whole pass.
    pub const DEFAULT: Self = Self {
        tick: Duration::from_millis(50),
        election_ticks: (10, 20),
        repeated_beats: 60,
        election_doublings: 5,
        call_timeout: Duration::from_secs(3),
        pending_ticks: 200,
        held_calls: 4096,
        handover_stall_ticks: 100,
        controller_tick: Duration::from_millis(250),
        helper_silence: Duration::from_secs(10),
        replica_silence: Duration::from_mins(1),
        write_records: 1024,
        write_bytes: 10_000_000,
        batch_requests: 16,
        batch_delay: Duration::from_millis(1),
        resend: Duration::from_millis(500),
        storage_timeout: Duration::from_secs(30),
        learned_wait: Duration::from_secs(1),
        scrub_rest: 15,
        scrub_rest_most: Duration::from_secs(10),
        scrub_pass_rest: Duration::from_secs(2),
    };

    /// How a leader repeats its beat while it waits for its storage: the time
    /// between two of them, and how many.
    pub(crate) fn repeats(&self) -> (Duration, u64) {
        (self.tick, self.repeated_beats)
    }

    /// Whether a write of `records` is inside the write limits
    /// ([`Tunables::write_records`], [`Tunables::write_bytes`]).
    #[must_use]
    pub fn fits(&self, records: &[Value]) -> bool {
        self.fits_records(records.iter())
    }

    /// Whether `records` together are inside the write limits.
    fn fits_records<'a>(&self, records: impl Iterator<Item = &'a Value>) -> bool {
        let (mut count, mut bytes) = (0_usize, 0_usize);
        for record in records {
            count = count.saturating_add(1);
            bytes = bytes.saturating_add(record.as_bytes().len());
        }
        count <= self.write_records && bytes <= self.write_bytes
    }

    /// Whether a batch of `requests` is inside the batch limits: one
    /// request or more, at most [`Tunables::batch_requests`] of them, each
    /// with a reply address of at most [`REPLY_ADDRESS_BYTES`], whose
    /// writes carry at most one write's worth of records and bytes
    /// together.
    #[must_use]
    pub fn fits_batch(&self, requests: &[Request]) -> bool {
        let records = requests.iter().flat_map(|request| match &request.op {
            Op::Write(entry) => entry.records.as_slice(),
            Op::Control(_) => &[],
        });
        !requests.is_empty()
            && requests.len() <= self.batch_requests
            && requests
                .iter()
                .all(|request| request.reply_to.0.len() <= REPLY_ADDRESS_BYTES)
            && self.fits_records(records)
    }
}

impl Tunables {
    /// The ticks that a handle keeps a read open: as long as its call lasts, and
    /// no less than the read window of a node.
    pub(crate) fn reader_window(&self) -> u64 {
        self.call_ticks().max(READ_TTL_TICKS)
    }

    /// The ticks of [`Tunables::call_timeout`].
    pub(crate) fn call_ticks(&self) -> u64 {
        let ticks = self.call_timeout.as_nanos().div_ceil(self.tick.as_nanos());
        u64::try_from(ticks).unwrap_or(u64::MAX)
    }

    /// The node ticks with no ask for feedback after which a node tells
    /// each controller where it is
    /// ([`Feedback::Announce`](crate::wire::Feedback::Announce)): two beats
    /// of a controller, which asks each node it knows at each beat.
    #[must_use]
    pub fn announce_ticks(&self) -> u64 {
        let beats = (2 * self.controller_tick.as_nanos()).div_ceil(self.tick.as_nanos().max(1));
        u64::try_from(beats).unwrap_or(u64::MAX).max(1)
    }

    /// Checks the floor of each tunable.
    ///
    /// # Panics
    ///
    /// When a tunable is below its floor: a programmer error.
    pub fn assert_valid(&self) {
        assert!(!self.tick.is_zero(), "a tick is above zero");
        assert!(
            self.election_ticks.0 > 0,
            "an election timeout is above zero"
        );
        assert!(
            self.election_ticks.0 <= self.election_ticks.1,
            "the election range is not empty"
        );
        assert!(self.pending_ticks > 0, "a node keeps a call for a tick");
        assert!(self.held_calls > 0, "a node holds a call");
        assert!(
            self.handover_stall_ticks > 0,
            "a handover runs for a tick before its node gives it up"
        );
        assert!(
            !self.controller_tick.is_zero(),
            "a controller beat is above zero"
        );
        assert!(
            self.helper_silence >= 2 * self.controller_tick,
            "a helper has two beats of a controller to answer"
        );
        assert!(
            self.replica_silence >= self.helper_silence,
            "a replica has the time of a helper to answer"
        );
        assert!(self.write_records > 0, "a write carries a record");
        assert!(self.write_bytes > 0, "a write carries a byte");
        assert!(
            !self.storage_timeout.is_zero(),
            "a storage I/O has time to answer"
        );
        assert!(self.batch_requests > 0, "a batch carries a request");
        assert!(!self.resend.is_zero(), "a re-send waits above zero");
        assert!(
            self.resend < self.call_timeout,
            "a call has room for a re-send"
        );
    }
}

impl Default for Tunables {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// The configuration of one journal, the same for every task and every
/// handle.
///
/// Every journal of this version has matchmakers (Matchmaker Paxos), runs
/// on the quorum system of [`JournalConfig::quorum`] (a majority or an
/// acceptor grid), may hand Phase 2 to proxy leaders
/// ([`JournalConfig::proxy_leaders`]), and has no replica. The nodes of a
/// configuration are its acceptors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalConfig {
    /// The id of the journal.
    pub journal: JournalId,
    /// The address of each node of the pool: the members of the first
    /// configuration and the spares. Every program of the journal spells
    /// each address the same way: a configuration carries the address of
    /// each member, and two spellings of one address make two different
    /// configurations.
    pub nodes: BTreeMap<NodeId, Address>,
    /// The nodes of the first configuration, sorted. Every other node of
    /// [`JournalConfig::nodes`] is a spare.
    pub members: Vec<NodeId>,
    /// The address of each matchmaker of the pool: the members of the
    /// first matchmaker set and the spare matchmakers.
    pub matchmakers: BTreeMap<MatchmakerId, Address>,
    /// The matchmakers of the first set, sorted. Every other matchmaker of
    /// [`JournalConfig::matchmakers`] is a spare.
    pub matchmaker_members: Vec<MatchmakerId>,
    /// The address of each journal controller
    /// ([`crate::task::run_controller`]), by its id. A controller owns the
    /// matchmaker set: its handover requests name it by this id, and a
    /// matchmaker sends the answers to its address. The ids are not ids of
    /// [`JournalConfig::nodes`]. A journal with no controller never heals
    /// and never hands its matchmakers over.
    pub controllers: BTreeMap<NodeId, Address>,
    /// The address of each batcher (Compartmentalized Paxos §4.1): a handle
    /// sends each request to one drawn at random among the ones that are
    /// not silent, and the batcher sends a
    /// batch of requests to the leader. Empty: a handle sends each request
    /// to the node it believes leads. A batcher keeps nothing on disk.
    pub batchers: Vec<Address>,
    /// The address of each unbatcher (§4.2), by its
    /// [`UnbatcherId`](paros_consensus::membership::UnbatcherId), the index
    /// here: the leader sends the results of a slot to one in turn, and the
    /// unbatcher sends each result to its client. Empty: the leader sends
    /// each result to its client. An unbatcher keeps nothing on disk.
    pub unbatchers: Vec<Address>,
    /// The address of each proxy leader (Compartmentalized Paxos §3.1), by
    /// its [`ProxyId`](paros_consensus::membership::ProxyId), the index
    /// here: the leader hands the Phase 2 of each slot to one of them
    /// (`AcceptorConfig::proxy_of`, past one that is behind), which sends the `Accept`s, folds the
    /// `Accepted`s and tells every node the slot is chosen. Every
    /// configuration of the journal names this many proxy leaders. Empty:
    /// the leader runs Phase 2 itself. A proxy leader keeps nothing on disk.
    pub proxy_leaders: Vec<Address>,
    /// The address of each replica of the replica tier (Compartmentalized
    /// Paxos §3.3), by its index here, its
    /// [`ReplicaId`](paros_consensus::membership::ReplicaId)
    /// ([`JournalConfig::with_replicas`]). A replica learns the chosen log
    /// on a store of its own, serves the reads, and answers the clients of
    /// its slots. Its id in the messages of the core is
    /// [`replica_node_id`], outside every pool. Every configuration of the
    /// journal names this many replicas. Empty: the nodes learn and answer.
    pub replicas: Vec<Address>,
    /// The quorum system of every configuration of the journal
    /// ([`JournalConfig::with_quorum`]): [`QuorumSystem::Majority`] by
    /// default, or an acceptor grid (Compartmentalized Paxos §3.2). It is
    /// fixed for the life of the journal, so every configuration of a grid
    /// journal names `rows * cols` nodes.
    pub quorum: QuorumSystem,
    /// The limits of the core. The tasks run the core under
    /// [`JournalConfig::core_limits`]: these, with a page byte budget of
    /// at most one write.
    pub limits: Limits,
    /// The tunables of the loops.
    pub tunables: Tunables,
    /// The later places of the batchers, the unbatchers, the proxy leaders
    /// and the replicas ([`JournalConfig::move_task`]); the lists above are
    /// where they start. The clones of a configuration share it.
    pub places: Places,
}

/// How many copies of its data a journal keeps. Its first configuration
/// chooses it, and no move changes it (like the `single` redundancy mode of
/// fdb, for local tests).
///
/// A move that would change it is refused
/// ([`ChangeRefusal::Replication`](crate::wire::ChangeRefusal::Replication)):
/// a single journal never moves, and a replicated journal never moves to
/// fewer than [`Replication::LEAST`] nodes. A set of one or two nodes
/// survives no failure: a damage that a copy elsewhere would heal, hidden
/// since before the move, breaks it once the old members retire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replication {
    /// One node holds the data, and the journal never moves.
    Single,
    /// Every move names [`Replication::LEAST`] nodes or more.
    Replicated,
}

impl Replication {
    /// The fewest nodes that a move of a replicated journal names: the
    /// smallest set that survives one failure.
    pub const LEAST: usize = 3;
}

impl JournalConfig {
    /// A journal with these nodes and matchmakers, the default limits (with a
    /// window of [`WINDOW_BYTES`] and a report on one beat of [`REPORT_BEATS`]) and the default tunables. Every node is a member of the first
    /// configuration: [`JournalConfig::with_members`] keeps some as spares.
    ///
    /// # Panics
    ///
    /// When the journal has no node or no matchmaker: a programmer error.
    #[must_use]
    pub fn new(
        journal: JournalId,
        nodes: impl IntoIterator<Item = (NodeId, Address)>,
        matchmakers: impl IntoIterator<Item = (MatchmakerId, Address)>,
    ) -> Self {
        let nodes: BTreeMap<NodeId, Address> = nodes.into_iter().collect();
        let matchmakers: BTreeMap<MatchmakerId, Address> = matchmakers.into_iter().collect();
        let config = Self {
            journal,
            members: nodes.keys().copied().collect(),
            nodes,
            matchmaker_members: matchmakers.keys().copied().collect(),
            matchmakers,
            controllers: BTreeMap::new(),
            batchers: Vec::new(),
            unbatchers: Vec::new(),
            proxy_leaders: Vec::new(),
            replicas: Vec::new(),
            quorum: QuorumSystem::Majority,
            limits: Limits {
                window_bytes: WINDOW_BYTES,
                report_beats: REPORT_BEATS,
                ..Limits::DEFAULT
            },
            tunables: Tunables::DEFAULT,
            places: Places::default(),
        };
        assert!(!config.nodes.is_empty(), "a journal has a node");
        assert!(!config.matchmakers.is_empty(), "a journal has a matchmaker");
        config
    }

    /// The same journal, with `members` as its first configuration. The
    /// other nodes are spares.
    ///
    /// # Panics
    ///
    /// When `members` is empty or names a node that the journal does not
    /// have: a programmer error.
    #[must_use]
    pub fn with_members(mut self, members: impl IntoIterator<Item = NodeId>) -> Self {
        let members: BTreeSet<NodeId> = members.into_iter().collect();
        assert!(!members.is_empty(), "a configuration has a member");
        assert!(
            members.iter().all(|id| self.nodes.contains_key(id)),
            "a member is a node of the journal"
        );
        assert!(
            self.quorum.admits(members.len()),
            "the quorum system of the journal admits the first configuration"
        );
        self.members = members.into_iter().collect();
        self
    }

    /// The limits that the core runs under: [`JournalConfig::limits`], with
    /// a page byte budget (`Limits::page_bytes`) of at most
    /// [`Tunables::write_bytes`], and a page of the client table
    /// (`Limits::table_page`) of at most as many rows as one write holds
    /// ([`TABLE_ROW_BYTES`]), one at least. A promise page, a catch-up page
    /// or a trim point then carries at most one write's worth of bytes,
    /// whatever its count of entries.
    #[must_use]
    pub fn core_limits(&self) -> Limits {
        let write_bytes = u64::try_from(self.tunables.write_bytes).unwrap_or(u64::MAX);
        let rows = (self.tunables.write_bytes / TABLE_ROW_BYTES).max(1);
        Limits {
            page_bytes: self.limits.page_bytes.min(write_bytes),
            table_page: self.limits.table_page.min(rows),
            ..self.limits
        }
    }

    /// The replication of the journal, chosen once by its first
    /// configuration: [`Replication::Single`] when it names one node, else
    /// [`Replication::Replicated`].
    #[must_use]
    pub fn replication(&self) -> Replication {
        if self.members.len() == 1 {
            Replication::Single
        } else {
            Replication::Replicated
        }
    }

    /// The nodes that are not in the first configuration.
    #[must_use]
    pub fn spares(&self) -> Vec<NodeId> {
        self.nodes
            .keys()
            .filter(|id| !self.members.contains(id))
            .copied()
            .collect()
    }

    /// The same journal, with `members` as its first matchmaker set. The
    /// other matchmakers are spares.
    ///
    /// # Panics
    ///
    /// When `members` is empty or names a matchmaker that the journal does
    /// not have: a programmer error.
    #[must_use]
    pub fn with_matchmaker_members(
        mut self,
        members: impl IntoIterator<Item = MatchmakerId>,
    ) -> Self {
        let members: BTreeSet<MatchmakerId> = members.into_iter().collect();
        assert!(!members.is_empty(), "a matchmaker set has a member");
        assert!(
            members.iter().all(|id| self.matchmakers.contains_key(id)),
            "a member is a matchmaker of the journal"
        );
        self.matchmaker_members = members.into_iter().collect();
        self
    }

    /// The same journal, with these journal controllers.
    ///
    /// # Panics
    ///
    /// When a controller has the id of a node of the journal: a matchmaker
    /// would send its answers to the node.
    #[must_use]
    pub fn with_controllers(
        mut self,
        controllers: impl IntoIterator<Item = (NodeId, Address)>,
    ) -> Self {
        self.controllers = controllers.into_iter().collect();
        assert!(
            self.controllers
                .keys()
                .all(|id| !self.nodes.contains_key(id)),
            "a controller id is not a node id"
        );
        self
    }

    /// The same journal, with these batchers (Compartmentalized Paxos §4.1)
    /// and unbatchers (§4.2), each by its index. Either list may be empty.
    #[must_use]
    pub fn with_batchers(
        mut self,
        batchers: impl IntoIterator<Item = Address>,
        unbatchers: impl IntoIterator<Item = Address>,
    ) -> Self {
        self.batchers = batchers.into_iter().collect();
        self.unbatchers = unbatchers.into_iter().collect();
        self
    }

    /// The same journal, with these proxy leaders (Compartmentalized Paxos
    /// §3.1), each by its index. Every configuration of the journal names
    /// as many: the first one, and each one that a move or the controller
    /// makes from it. A journal runs no proxy leader alone: zero, or two
    /// or more (a configuration deploys no role alone). Their number
    /// is fixed for the life of the journal: each configuration in force
    /// carries it, and the controller orders a move with the count of the
    /// configuration in force, so a restart with another number is refused
    /// by the controller's check on each order. A proxy leader keeps its
    /// index when it moves ([`JournalConfig::move_task`]).
    ///
    /// # Panics
    ///
    /// If it names exactly one proxy leader: a programmer error.
    #[must_use]
    pub fn with_proxy_leaders(mut self, proxy_leaders: impl IntoIterator<Item = Address>) -> Self {
        self.proxy_leaders = proxy_leaders.into_iter().collect();
        assert_ne!(
            self.proxy_leaders.len(),
            1,
            "a journal runs no proxy leader alone: zero, or two or more"
        );
        self
    }

    /// The same journal, with the replica tier `replicas`
    /// ([`JournalConfig::replicas`]): none, or two or more, and more than
    /// the failures that the first configuration tolerates (each slot below
    /// the floor point is held by `f + 1` replicas). The number of replicas is
    /// fixed for the life of the journal, as the one of the proxy leaders is,
    /// and each can move ([`JournalConfig::move_task`]). Call it
    /// after [`JournalConfig::with_members`] and
    /// [`JournalConfig::with_quorum`].
    ///
    /// # Panics
    ///
    /// If the first configuration cannot carry the tier: a programmer
    /// error.
    #[must_use]
    pub fn with_replicas(mut self, replicas: impl IntoIterator<Item = Address>) -> Self {
        self.replicas = replicas.into_iter().collect();
        assert!(
            self.configuration(self.members.clone()).is_ok(),
            "the first configuration carries the replica tier: none, or two or more and more \
             than the failures that it tolerates"
        );
        self
    }

    /// The same journal, with the quorum system `quorum` for every
    /// configuration. Call it after [`JournalConfig::with_members`]; each
    /// task checks the first configuration again when it builds its core
    /// configuration ([`JournalConfig::node_config`]).
    ///
    /// # Panics
    ///
    /// If `quorum` does not admit the first configuration (a grid that does
    /// not tile its members): a programmer error.
    #[must_use]
    pub fn with_quorum(mut self, quorum: QuorumSystem) -> Self {
        assert!(
            quorum.admits(self.members.len()),
            "the quorum system admits the first configuration"
        );
        self.quorum = quorum;
        self
    }

    /// The configuration of the journal over `members`: the quorum system
    /// of the journal ([`JournalConfig::quorum`]) and its proxy leaders,
    /// with no replica and no endpoint. Every place that builds a
    /// configuration of the journal from its members builds it here, or
    /// the error when `members` is no configuration of the journal (empty,
    /// or a size that the grid does not tile).
    ///
    /// # Errors
    ///
    /// The [`ShapeError`] of the first rule that `members` breaks.
    pub fn configuration(&self, members: Vec<NodeId>) -> Result<AcceptorConfig, ShapeError> {
        AcceptorConfig::try_new(members, self.quorum).and_then(|config| {
            config.try_with_counts(self.proxy_leaders.len(), self.replicas.len())
        })
    }

    /// The matchmakers that are not in the first set.
    #[must_use]
    pub fn spare_matchmakers(&self) -> Vec<MatchmakerId> {
        self.matchmakers
            .keys()
            .filter(|id| !self.matchmaker_members.contains(id))
            .copied()
            .collect()
    }

    /// Every task of the journal, with its address: the nodes, the
    /// matchmakers, the journal controllers, the batchers, the unbatchers,
    /// then the proxy leaders. A program runs each of them once.
    #[must_use]
    pub fn tasks(&self) -> Vec<(Role, Address)> {
        let nodes = self
            .nodes
            .iter()
            .map(|(id, address)| (Role::Node(*id), address.clone()));
        let matchmakers = self
            .matchmakers
            .iter()
            .map(|(id, address)| (Role::Matchmaker(*id), address.clone()));
        let controllers = self
            .controllers
            .iter()
            .map(|(id, address)| (Role::Controller(*id), address.clone()));
        let batchers = self
            .batchers
            .iter()
            .enumerate()
            .map(|(index, address)| (Role::Batcher(index), address.clone()));
        let unbatchers = self
            .unbatchers
            .iter()
            .enumerate()
            .map(|(index, address)| (Role::Unbatcher(index), address.clone()));
        let proxy_leaders = self
            .proxy_leaders
            .iter()
            .enumerate()
            .map(|(index, address)| (Role::ProxyLeader(index), address.clone()));
        let replicas = self
            .replicas
            .iter()
            .enumerate()
            .map(|(index, address)| (Role::Replica(index), address.clone()));
        nodes
            .chain(matchmakers)
            .chain(controllers)
            .chain(batchers)
            .chain(unbatchers)
            .chain(proxy_leaders)
            .chain(replicas)
            .collect()
    }

    /// Tells every task and every handle that got a clone of this
    /// configuration that `role` runs at `place`. Returns whether that is
    /// news: a place of a generation that is not above the known one changes
    /// nothing, and so does a role that has no index in the journal. A node
    /// or a matchmaker moves with a change of members.
    ///
    /// A replica that learns that another machine has its place goes on until
    /// the one there holds as much ([`crate::task::run_replica`]).
    ///
    /// The tasks do not restart: each reads the place again when it next
    /// sends to the role.
    #[must_use]
    pub fn move_task(&self, role: Role, place: Place) -> bool {
        let known = self.place(role).filter(|_| role.moves());
        if known.is_none_or(|known| place.generation <= known.generation) {
            return false;
        }
        self.places.set(role, place);
        true
    }

    /// Tells every controller that got a clone of this configuration that the node or
    /// the matchmaker `role` runs at `address`: it can have joined after the
    /// controller started. Such a task also announces itself, but no controller would
    /// ever ask, nor find silent, one whose machine dies before that. A task that a
    /// controller knows keeps its address, and a role with an index moves with
    /// [`JournalConfig::move_task`].
    pub fn add_task(&self, role: Role, address: Address) {
        if !role.moves() {
            self.places.add(role, address);
        }
    }

    /// Each node and each matchmaker of [`JournalConfig::add_task`].
    pub(crate) fn voters(&self) -> Vec<(Role, Address)> {
        self.places.voters()
    }

    /// Where `role` runs, as far as this configuration knows, if the journal
    /// has it: the place of the highest generation
    /// ([`JournalConfig::move_task`]), or its first address.
    #[must_use]
    pub fn place(&self, role: Role) -> Option<Place> {
        let first = self.address(role)?;
        let moved = self.places.get(role);
        Some(moved.unwrap_or_else(|| Place::first(first.clone())))
    }

    /// The first address of `role`, if the journal has it.
    #[must_use]
    pub fn address(&self, role: Role) -> Option<&Address> {
        match role {
            Role::Node(id) => self.nodes.get(&id),
            Role::Matchmaker(id) => self.matchmakers.get(&id),
            Role::Controller(id) => self.controllers.get(&id),
            Role::Batcher(index) => self.batchers.get(index),
            Role::Unbatcher(index) => self.unbatchers.get(index),
            Role::ProxyLeader(index) => self.proxy_leaders.get(index),
            Role::Replica(index) => self.replicas.get(index),
        }
    }

    /// The configuration that a proxy leader is built from
    /// (`ProxyLeader::new`): the first configuration of the journal, with
    /// no proxy count (a proxy runs no proxy). A proxy leader is no node;
    /// the id is the first member's, and a proxy leader reads only the
    /// bootstrap configuration and whether the journal has matchmakers. On
    /// a journal with matchmakers each delegation carries the configuration
    /// of its round, so the bootstrap is never the configuration of one.
    #[must_use]
    pub fn proxy_config(&self) -> Config {
        let mut config = self.node_config(self.members[0]);
        config.proxy_count = 0;
        config
    }

    /// The configuration of the core for node `id`: the members of the
    /// first configuration are its peers, with their addresses as
    /// endpoints, every node of the journal is in its pool, the first matchmaker set is its bootstrap set, and every
    /// matchmaker is in its matchmaker pool. A storage of
    /// a node holds it from its creation, and gives it back at each boot
    /// (`paros_consensus::Storage::initial_state`).
    ///
    /// # Panics
    ///
    /// When the first configuration is no configuration of the journal
    /// ([`JournalConfig::configuration`]): a programmer error.
    #[must_use]
    pub fn node_config(&self, id: NodeId) -> Config {
        let mut config = Config::new(id, self.journal).with_peers(self.members.iter().copied());
        config.nodes = self.nodes.keys().copied().collect();
        config.matchmakers.clone_from(&self.matchmaker_members);
        config.matchmaker_pool = self.matchmakers.keys().copied().collect();
        config.unbatcher_count = self.unbatchers.len();
        config.proxy_count = self.proxy_leaders.len();
        config.replica_count = self.replicas.len();
        config.quorum_system = self.quorum;
        assert!(
            self.configuration(self.members.clone()).is_ok(),
            "the first configuration is a configuration of the journal: its quorum system \
             admits it, and its proxy leaders outnumber the failures that it tolerates"
        );
        config.endpoints = self
            .members
            .iter()
            .map(|id| (*id, endpoint_of(&self.nodes[id])))
            .collect();
        config.assert_valid();
        config
    }

    /// The configuration of the core for replica `index` of the tier
    /// (`ReplicaNode::new`): the configuration of a node, under the id
    /// [`replica_node_id`] outside the pool. A storage of the replica holds
    /// it from its creation. A program that formats a storage in place of a
    /// lost one calls [`crate::shard::lose_replica`] first.
    ///
    /// # Panics
    ///
    /// When the journal has no replica `index`: a programmer error.
    #[must_use]
    pub fn replica_config(&self, index: usize) -> Config {
        assert!(
            index < self.replicas.len(),
            "the journal has replica {index}"
        );
        let mut config = self.node_config(self.members[0]);
        config.id = replica_node_id(index);
        config.assert_valid();
        config
    }

    /// The configuration of the core for matchmaker `id`: the first
    /// matchmaker set is the bootstrap set. A member of it boots active on a
    /// formatted storage; a spare boots inactive on a fresh one, and a
    /// handover activates it.
    #[must_use]
    pub fn matchmaker_config(&self, id: MatchmakerId) -> MatchmakerConfig {
        MatchmakerConfig {
            id,
            bootstrap: self.matchmaker_members.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn journal() -> JournalConfig {
        let nodes = [1, 2, 3, 4].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2, 3].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        JournalConfig::new(JournalId(1), nodes, matchmakers)
    }

    #[test]
    #[should_panic(expected = "a journal runs no proxy leader alone")]
    fn a_journal_runs_no_proxy_leader_alone() {
        let _ = journal().with_proxy_leaders([Address::from("proxy-0")]);
    }

    #[test]
    fn each_proxy_leader_is_a_task_at_its_address() {
        let config =
            journal().with_proxy_leaders([Address::from("proxy-0"), Address::from("proxy-1")]);
        let proxies: Vec<_> = config
            .tasks()
            .into_iter()
            .filter(|(role, _)| matches!(role, Role::ProxyLeader(_)))
            .collect();
        assert_eq!(
            proxies,
            [
                (Role::ProxyLeader(0), Address::from("proxy-0")),
                (Role::ProxyLeader(1), Address::from("proxy-1")),
            ]
        );
        assert_eq!(
            config.address(Role::ProxyLeader(1)),
            Some(&Address::from("proxy-1"))
        );
        assert_eq!(config.address(Role::ProxyLeader(2)), None);
        assert_eq!(
            config.node_config(NodeId(1)).proxy_count,
            2,
            "a node delegates Phase 2 to the proxy leaders"
        );
    }

    #[test]
    #[should_panic(expected = "the first configuration carries the replica tier")]
    fn a_journal_runs_no_replica_alone() {
        let _ = journal()
            .with_members([1, 2, 3].map(NodeId))
            .with_replicas([Address::from("replica-0")]);
    }

    #[test]
    fn each_replica_is_a_task_outside_every_pool() {
        let config = journal()
            .with_members([1, 2, 3].map(NodeId))
            .with_replicas([Address::from("replica-0"), Address::from("replica-1")]);
        let replicas: Vec<_> = config
            .tasks()
            .into_iter()
            .filter(|(role, _)| matches!(role, Role::Replica(_)))
            .collect();
        assert_eq!(
            replicas,
            [
                (Role::Replica(0), Address::from("replica-0")),
                (Role::Replica(1), Address::from("replica-1")),
            ]
        );
        assert_eq!(config.node_config(NodeId(1)).replica_count, 2);
        let three = config
            .configuration([1, 2, 3].map(NodeId).to_vec())
            .expect("three nodes carry two replicas");
        assert_eq!(
            three.replica_count(),
            2,
            "every configuration names the tier"
        );
        // A replica's id in the messages of the core is in no pool, and
        // names its index back.
        let id = replica_node_id(1);
        assert!(!config.nodes.contains_key(&id));
        assert_eq!(replica_index(id), Some(1));
        assert_eq!(replica_index(NodeId(1)), None);
        assert_eq!(config.replica_config(1).id, id);
    }

    #[test]
    fn every_configuration_has_the_quorum_system_of_the_journal() {
        let majority = journal();
        assert_eq!(majority.quorum, QuorumSystem::Majority);
        let three = majority.configuration(vec![NodeId(1), NodeId(2), NodeId(3)]);
        assert_eq!(three.map(|c| c.quorum_system()), Ok(QuorumSystem::Majority));
        let grid = QuorumSystem::Grid { rows: 2, cols: 2 };
        let config = journal()
            .with_proxy_leaders([Address::from("proxy-0"), Address::from("proxy-1")])
            .with_quorum(grid);
        assert_eq!(config.node_config(NodeId(1)).quorum_system, grid);
        let four = config
            .configuration([1, 2, 3, 4].map(NodeId).to_vec())
            .expect("a 2 by 2 grid tiles four nodes");
        assert_eq!(four.quorum_system(), grid);
        assert_eq!(four.proxy_count(), 2, "and names the proxy leaders");
        assert!(
            config
                .configuration(vec![NodeId(1), NodeId(2), NodeId(3)])
                .is_err(),
            "a grid journal has no configuration of three nodes"
        );
    }

    #[test]
    #[should_panic(expected = "the quorum system admits the first configuration")]
    fn a_grid_tiles_the_first_configuration() {
        let _ = journal()
            .with_members([NodeId(1), NodeId(2), NodeId(3)])
            .with_quorum(QuorumSystem::Grid { rows: 2, cols: 2 });
    }

    #[test]
    fn every_matchmaker_is_in_the_first_set_by_default() {
        let config = journal();
        assert_eq!(config.matchmaker_members.len(), 4);
        assert_eq!(config.spare_matchmakers(), Vec::<MatchmakerId>::new());
    }

    #[test]
    fn a_spare_matchmaker_is_in_the_pool_and_not_in_the_bootstrap_set() {
        let first = [MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)];
        let config = journal().with_matchmaker_members(first);
        assert_eq!(config.spare_matchmakers(), [MatchmakerId(3)]);
        // A matchmaker boots active only in the bootstrap set.
        assert_eq!(config.matchmaker_config(MatchmakerId(3)).bootstrap, first);
        // A node believes the first set, and may learn a set with the spare.
        let node = config.node_config(NodeId(1));
        assert_eq!(node.matchmakers, first);
        assert_eq!(
            node.matchmaker_pool,
            [0, 1, 2, 3].map(MatchmakerId).to_vec()
        );
    }

    #[test]
    #[should_panic(expected = "a member is a matchmaker of the journal")]
    fn a_first_set_names_only_matchmakers_of_the_journal() {
        let _ = journal().with_matchmaker_members([MatchmakerId(9)]);
    }

    #[test]
    #[should_panic(expected = "a matchmaker set has a member")]
    fn a_first_set_is_not_empty() {
        let _ = journal().with_matchmaker_members([]);
    }

    #[test]
    fn a_write_fits_up_to_both_limits_included() {
        let tunables = Tunables {
            write_records: 2,
            write_bytes: 5,
            ..Tunables::DEFAULT
        };
        let record = |len: usize| Value::new(vec![7; len]);
        assert!(tunables.fits(&[]));
        assert!(tunables.fits(&[record(2), record(3)]));
        // One byte too many.
        assert!(!tunables.fits(&[record(3), record(3)]));
        // One record too many, even with no byte.
        assert!(!tunables.fits(&[record(0), record(0), record(0)]));
        // A lone record above the byte limit.
        assert!(!tunables.fits(&[record(6)]));
    }

    #[test]
    fn the_core_pages_hold_at_most_one_write() {
        let mut config = journal();
        assert_eq!(config.core_limits().page_bytes, 10_000_000);
        config.tunables.write_bytes = 7;
        assert_eq!(config.core_limits().page_bytes, 7);
        config.limits.page_bytes = 3;
        assert_eq!(config.core_limits().page_bytes, 3, "a smaller budget stays");
        assert_eq!(
            config.core_limits().promise_page,
            config.limits.promise_page
        );
    }

    #[test]
    fn a_page_of_the_client_table_holds_at_most_one_write() {
        let mut config = journal();
        assert_eq!(
            config.core_limits().table_page,
            config.limits.table_page,
            "a 10 MB write holds a default page"
        );
        config.tunables.write_bytes = 10 * TABLE_ROW_BYTES;
        assert_eq!(config.core_limits().table_page, 10);
        config.tunables.write_bytes = 1;
        assert_eq!(config.core_limits().table_page, 1, "a page holds a row");
        config.tunables.write_bytes = 10 * TABLE_ROW_BYTES;
        config.limits.table_page = 3;
        assert_eq!(config.core_limits().table_page, 3, "a smaller page stays");
    }

    #[test]
    #[should_panic(expected = "a write carries a byte")]
    fn a_write_limit_is_above_zero() {
        Tunables {
            write_bytes: 0,
            ..Tunables::DEFAULT
        }
        .assert_valid();
    }

    #[test]
    #[should_panic(expected = "a storage I/O has time to answer")]
    fn a_storage_timeout_is_above_zero() {
        Tunables {
            storage_timeout: Duration::ZERO,
            ..Tunables::DEFAULT
        }
        .assert_valid();
    }

    #[test]
    #[should_panic(expected = "a handover runs for a tick")]
    fn a_handover_stall_is_above_zero() {
        Tunables {
            handover_stall_ticks: 0,
            ..Tunables::DEFAULT
        }
        .assert_valid();
    }

    #[test]
    #[should_panic(expected = "a call has room for a re-send")]
    fn a_call_shorter_than_a_resend_is_refused() {
        Tunables {
            call_timeout: Tunables::DEFAULT.resend,
            ..Tunables::DEFAULT
        }
        .assert_valid();
    }
}
