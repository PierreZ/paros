//! The event stream of each journal of a run, and the registry that holds it.
//!
//! A run has one stream for each of its journals ([`JournalRef`]), and the
//! judges read each stream on its own: the ids of the calls, the acceptors
//! and the slots of two journals are the same numbers and mean different
//! things. Everything a judge knows comes from the stream of its journal.
//! Three writers fill it:
//!
//! - the workload: each call when it is sent, each answer when it comes
//!   ([`Event::Call`], [`Event::Answer`]), the state of the hash chain
//!   after each acknowledged block ([`Event::AppendBlock`]), then
//!   [`Event::Quiet`];
//! - the system under test, through the wrappers of the runner
//!   ([`crate::runner::Recorder`]): what each acceptor promises and votes
//!   once it is durable ([`Event::Boot`], [`Event::Promise`],
//!   [`Event::Vote`]), each promise and vote that it sends
//!   ([`Event::PromiseSent`], [`Event::VoteSent`]), each batch that a
//!   store takes and what the store reads back at a boot ([`store`]), the loss of its
//!   disk ([`Event::Wiped`]), its retirement ([`Event::Retired`]), and what
//!   each node and each matchmaker reports about itself in its feedback
//!   ([`Event::NodeReport`], [`Event::MatchmakerReport`]);
//! - the network of the workload's handle
//!   ([`crate::under_test::writers::Writers`]): each request of the client
//!   table on the wire and each reply ([`Event::Sent`], [`Event::Replied`]).
//!
//! The registry keeps only what a judge reads.
//!
//! The stream lives in a [`Registry`] in memory, outside the simulated
//! processes. It is in the state of the iteration
//! ([`moonpool_sim::StateHandle`]), so it survives every reboot: a process
//! loses its memory, and the registry keeps what it promised and voted
//! before. A judge reads the registry directly, with no message on the
//! simulated network.

pub mod store;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use moonpool_sim::StateHandle;

use crate::operation::{Answer, Change, ChangeAnswer, Digest, Operation, Seq};
use store::{MatchmakerImage, MatchmakerWrite, NodeImage, NodeWrite};

/// Which journal of the run: the number of its id. A run with one journal
/// runs [`JournalRef::default`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JournalRef(pub u64);

impl Default for JournalRef {
    fn default() -> Self {
        Self(1)
    }
}

/// The value of `journal` under `key` in the state of the iteration, made
/// on the first call. A clone of `T` shares its content, so every process
/// and the workload see the same one, and it survives reboots.
pub(crate) fn of_journal<T>(state: &StateHandle, key: &str, journal: JournalRef) -> T
where
    T: Clone + Default + Send + Sync + 'static,
{
    let key = journal_key(key, journal);
    state.get::<T>(&key).unwrap_or_else(|| {
        let value = T::default();
        state.publish(&key, value.clone());
        value
    })
}

/// The key of what `journal` keeps under `key` in the state of the
/// iteration.
pub(crate) fn journal_key(key: &str, journal: JournalRef) -> String {
    format!("{key} of journal {}", journal.0)
}

/// Which client of the workload made a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(pub u32);

/// One call of one client. A retry keeps its call id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CallId(pub u64);

/// Who votes: one acceptor of the system under test, named by the system.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AcceptorId(pub u64);

/// A Paxos ballot, ordered by round, then by node, then by step.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ballot {
    /// The round.
    pub round: u64,
    /// The node that owns the ballot.
    pub node: u64,
    /// The step of a leader's move (MMP §3.6), `0` for a campaign.
    pub step: u64,
}

/// One vote, as an acceptor reads it back from its disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VoteRecord {
    /// The slot of the log.
    pub slot: u64,
    /// The ballot of the vote.
    pub ballot: Ballot,
    /// A fingerprint of the value voted for.
    pub value: u64,
}

/// A record that an acceptor's disk reports as damaged at a boot: its slot
/// and ballot are known, its value is lost (a rotted record).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DamagedRecord {
    /// The slot of the log.
    pub slot: u64,
    /// The ballot of the lost vote.
    pub ballot: Ballot,
}

/// One helper or replica of the system under test, a task that moves to another
/// machine under its index, by its role and its index among those of the role.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HelperRef {
    /// The name of the role: "batcher", "unbatcher", "proxy leader" or
    /// "replica".
    pub role: &'static str,
    /// The index.
    pub index: usize,
}

impl std::fmt::Display for HelperRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.role, self.index)
    }
}

/// Who serves matchmaking: one matchmaker of the system under test, named
/// by the system.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MatchmakerRef(pub u64);

/// What a node reports about itself in its feedback: only what the judge
/// of the quiet tail ([`crate::judge::settle`]) reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeReport {
    /// Its store is whole: a scrub read all of it since it opened, with no
    /// damage found, and the node holds again each record that the store
    /// handed over as faulty. Only such a node is a spare.
    pub whole: bool,
    /// Its ballot: its own while it leads or campaigns, else the highest it
    /// follows.
    pub ballot: Ballot,
    /// The ballot that the configuration it believes in force is bound to.
    pub since: Ballot,
    /// The nodes of that configuration.
    pub members: Vec<AcceptorId>,
    /// What only a leader reports: `Some` exactly when the node leads.
    pub leading: Option<LeadReport>,
}

impl NodeReport {
    /// Does node `id`, which reports this, say as a spare that its store is
    /// whole (departure M12)? A node that left and did not hear it yet reports
    /// as a member, and its report says nothing of the damage since it left.
    #[must_use]
    pub fn is_whole_spare(&self, id: AcceptorId) -> bool {
        self.whole && !self.members.contains(&id)
    }
}

/// What a leader reports beside [`NodeReport`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LeadReport {
    /// No election recovery and no repair probe is open.
    pub settled: bool,
    /// The nodes of each configuration other than its own that is still in
    /// force: a move whose garbage collection is not effective yet.
    pub prior: Vec<Vec<AcceptorId>>,
    /// For each member that missed the last window of beats: the windows
    /// in a row it missed.
    pub missed: Vec<(AcceptorId, u64)>,
}

/// What a matchmaker reports about itself in its feedback.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MatchmakerReport {
    /// The generation of the set it serves or last served.
    pub generation: u64,
    /// The matchmakers of that set.
    pub members: Vec<MatchmakerRef>,
    /// It serves matchmaking for that generation now.
    pub active: bool,
    /// Whether a stop froze its generation and it knows no successor: a
    /// handover stopped the set and did not finish. A stop names no target
    /// (#1766 (matchmaker failure: one owner), rule 5).
    pub stopped: bool,
    /// The nodes it holds retired: it refuses every registration that names
    /// one, so none of them is a spare.
    pub retired: Vec<AcceptorId>,
}

/// One event of a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A client sent a call. A retry sends the same call id again.
    Call {
        /// The client.
        client: ClientId,
        /// The call.
        call: CallId,
        /// What it asks.
        op: Operation,
    },
    /// A call got its answer, or the client gave up ([`Answer::Unknown`]).
    Answer {
        /// The client.
        client: ClientId,
        /// The call.
        call: CallId,
        /// The answer.
        answer: Answer,
    },
    /// A reader gets a record of another journal for the first time: a planted
    /// break ([`crate::under_test::crossed`]).
    Crossed,
    /// A write was acknowledged, and the chain that the client folded holds
    /// `n` blocks with the digest `h` after its block `n` (at position
    /// `n - 1`). The client records one for each block of the write.
    AppendBlock {
        /// The client that wrote the block.
        client: ClientId,
        /// How many blocks the chain holds with this one.
        n: u64,
        /// `H` after this block.
        h: Digest,
    },
    /// A node hands a batch of writes to its store, before the store writes
    /// it. The batch is durable at the next [`Event::Persisted`] of the
    /// node. A crash or a failed disk before it leaves the batch in doubt.
    Persists {
        /// The acceptor of the node.
        acceptor: AcceptorId,
        /// The writes, in order.
        writes: Vec<NodeWrite>,
    },
    /// The store of a node made its last batch durable
    /// ([`Event::Persists`]).
    Persisted {
        /// The acceptor of the node.
        acceptor: AcceptorId,
    },
    /// A node booted and read its store back, recorded before its
    /// [`Event::Boot`].
    StoreRead {
        /// The acceptor of the node.
        acceptor: AcceptorId,
        /// What it read.
        image: Box<NodeImage>,
    },
    /// A matchmaker hands a batch of writes to its store, as
    /// [`Event::Persists`] does for a node.
    MatchmakerPersists {
        /// The matchmaker.
        matchmaker: MatchmakerRef,
        /// The writes, in order.
        writes: Vec<MatchmakerWrite>,
    },
    /// The store of a matchmaker made its last batch durable.
    MatchmakerPersisted {
        /// The matchmaker.
        matchmaker: MatchmakerRef,
    },
    /// A matchmaker booted and read its store back.
    MatchmakerStoreRead {
        /// The matchmaker.
        matchmaker: MatchmakerRef,
        /// What it read.
        image: Box<MatchmakerImage>,
        /// The scalars are the ones that the format of a store writes.
        formatted: bool,
    },
    /// An acceptor booted with this promise, these votes and these damaged
    /// records read from its disk.
    Boot {
        /// The acceptor.
        acceptor: AcceptorId,
        /// The promise it read back.
        promise: Ballot,
        /// The votes it read back. A crash can land after a vote is synced
        /// and before its [`Event::Vote`] is recorded; the boot makes such
        /// a vote known, so that a later send of it is judged durable.
        votes: Vec<VoteRecord>,
        /// The records that the disk reports as damaged: the acceptor
        /// voted at that slot and ballot, and the value is lost.
        damaged: Vec<DamagedRecord>,
    },
    /// An acceptor made a promise durable.
    Promise {
        /// The acceptor.
        acceptor: AcceptorId,
        /// The ballot it promised.
        ballot: Ballot,
    },
    /// An acceptor made a vote durable.
    Vote {
        /// The acceptor.
        acceptor: AcceptorId,
        /// The slot of the log.
        slot: u64,
        /// The ballot of the vote.
        ballot: Ballot,
        /// A fingerprint of the value voted for, chosen by the system.
        value: u64,
    },
    /// A node read back learned records whose value rotted, at its boot
    /// (recorded right after its [`Event::Boot`], only when it read one):
    /// the slots of each. Below the floor point of an acceptor, the learned
    /// record is the copy of a slot on its node.
    LearnedFaulty {
        /// The node.
        acceptor: AcceptorId,
        /// The slot of each faulty learned record.
        slots: Vec<u64>,
    },
    /// A node made a learned record durable: the replica of the node
    /// learned `slot`, or wrote it again.
    Learned {
        /// The node.
        acceptor: AcceptorId,
        /// The slot of the log.
        slot: u64,
        /// A fingerprint of the chosen value, as [`Event::Vote`] names it.
        value: u64,
    },
    /// An acceptor hands a promise of `ballot` to its network. Recorded
    /// before the bytes leave, so that the judge of votes sees a promise
    /// that leaves before it is durable.
    PromiseSent {
        /// The acceptor.
        acceptor: AcceptorId,
        /// The ballot it promises.
        ballot: Ballot,
    },
    /// An acceptor hands a vote to its network, before the bytes leave.
    VoteSent {
        /// The acceptor.
        acceptor: AcceptorId,
        /// The slot of the log.
        slot: u64,
        /// The ballot of the vote.
        ballot: Ballot,
        /// A fingerprint of the value voted for.
        value: u64,
    },
    /// The disk of an acceptor was wiped: it lost every promise and every
    /// vote. The acceptor must never run again under its id.
    Wiped {
        /// The acceptor.
        acceptor: AcceptorId,
    },
    /// A machine runs a new node under a new id, after the store of its
    /// node was lost (#1869 (pool refills)): the node joins the pool of
    /// the journal, beside the pool that the topology drew
    /// ([`Event::Pool`]).
    Joined {
        /// The acceptor of the new node.
        acceptor: AcceptorId,
    },
    /// A store of an acceptor refused on evidence of damage (rot, a
    /// misdirected or phantom write, a latent sector error): it lost every
    /// promise and every vote, as a wiped disk does. The acceptor must
    /// never run again under its id.
    Damaged {
        /// The acceptor.
        acceptor: AcceptorId,
    },
    /// A matchmaker lost its store: its disk was wiped, or its store
    /// refused on evidence of damage. It holds no identity mark any more,
    /// so it never serves under its id again (#1766 (matchmaker failure:
    /// one owner), rule 1), and the owner of the set replaces it with a
    /// spare.
    MatchmakerLost {
        /// The matchmaker.
        matchmaker: MatchmakerRef,
    },
    /// The harness keeps the machine of a matchmaker off now. It is in the
    /// story that a judge gets, not in the record of the run: a machine can
    /// come back.
    MatchmakerDown {
        /// The matchmaker.
        matchmaker: MatchmakerRef,
    },
    /// A machine runs a new matchmaker under a new id, after the store of
    /// its matchmaker was lost (#1869 (pool refills)): the matchmaker joins
    /// the matchmaker pool of the journal, beside the pool that the topology
    /// drew ([`Event::MatchmakerPool`]).
    MatchmakerJoined {
        /// The new matchmaker.
        matchmaker: MatchmakerRef,
    },
    /// A store opened and read its state clean while the disk view of
    /// moonpool's fault engine priced its whole copy lost before the open:
    /// damage priced too high (`under_test::agreement`).
    PricedTooHigh,
    /// A task of a process met a failure of its disk, and the process
    /// crashed itself: it restarts and reads back only what its disk
    /// holds.
    DiskFailed,
    /// A node reports its state in its feedback ([`NodeReport`]). The
    /// recorder records a report when it differs from the last one of the
    /// same boot, and once more after [`Event::Quiet`], so the last report
    /// of a node that runs is its state now.
    NodeReport {
        /// The acceptor of the node.
        acceptor: AcceptorId,
        /// What it reports.
        report: NodeReport,
    },
    /// A matchmaker reports its state in its feedback
    /// ([`MatchmakerReport`]), recorded as [`Event::NodeReport`] is.
    MatchmakerReport {
        /// The matchmaker.
        matchmaker: MatchmakerRef,
        /// What it reports.
        report: MatchmakerReport,
    },
    /// A matchmaker found a set chosen: as a frozen member, the successor
    /// that the handover of its generation chose, durable (a persist that
    /// wrote it returned, or a boot read it back); as a member of that successor, the registry it
    /// installed for it. Recorded once for each boot and set.
    SetChosen {
        /// The matchmaker.
        matchmaker: MatchmakerRef,
        /// The generation of the chosen set.
        generation: u64,
        /// The matchmakers of the chosen set.
        members: Vec<MatchmakerRef>,
    },
    /// A node retired: it stopped for good, and never runs again under its
    /// id.
    Retired {
        /// The acceptor of the node.
        acceptor: AcceptorId,
    },
    /// The operator asked a node that left to retire: it takes the machine
    /// out of the journal, and asks again until the node retires.
    Decommissioned {
        /// The acceptor of the node.
        acceptor: AcceptorId,
    },
    /// The program wants a node out of the journal, for ever, although it works
    /// (`JournalConfig::leave_node`): a journal controller replaces it and retires it.
    Leaves {
        /// The acceptor of the node.
        acceptor: AcceptorId,
    },
    /// The program wants a matchmaker out of the journal, for ever, although it works
    /// (`JournalConfig::leave_matchmaker`): a journal controller hands the set over
    /// without it, and releases it.
    MatchmakerLeaves {
        /// The matchmaker.
        matchmaker: MatchmakerRef,
    },
    /// A matchmaker ended its task on a release (`ClientCall::Release`): its store
    /// holds nothing that a set needs. A restart of its process runs it again.
    MatchmakerReleased {
        /// The matchmaker.
        matchmaker: MatchmakerRef,
    },
    /// The cell took a node out of the journal, for ever: its machine may delete the
    /// store.
    TakenOut {
        /// The acceptor of the node.
        acceptor: AcceptorId,
    },
    /// The faults stopped and the workload makes its last reads. From here
    /// on, the judges also decide what was left open. A registry holds it once.
    Quiet,
    /// A window of faults ended, and another one comes after a quiet gap
    /// (a run in waves). The workload waits in the gap until the journal
    /// settles; the judge of the quiet tail starts again at
    /// [`Event::Resume`] and judges only the last tail.
    Gap {
        /// The longest time that a learned record waits in memory before a task
        /// starts to write it
        /// ([`System::learned_late`](crate::system::System::learned_late)), in
        /// milliseconds.
        learned_late_ms: u64,
    },
    /// The next window of faults started after a quiet gap.
    Resume,
    /// The write limits of the journal in this run, and the size of every
    /// block. The workload records it once, before its first call. A
    /// stream without it has no limit.
    Limits(crate::writes::WriteLimits),
    /// The pool of nodes of the journal, as the topology of the seed draws
    /// it: every node that a configuration may name. The workload records
    /// it once, before its first call, so that the judge of the inputs
    /// does not take the pool from the system's own answer. A stream
    /// without it takes the pool from the first `Members` answer.
    Pool(Vec<crate::topology::TaskId>),
    /// The pool of matchmakers of the journal, as the topology of the seed
    /// draws it: every matchmaker that a set may name. The workload records
    /// it once, before its first call, so that the judge of the quiet tail
    /// does not take the pool from the system's own reports. A stream
    /// without it takes no pool.
    MatchmakerPool(Vec<crate::topology::TaskId>),
    /// The nodes of the first configuration, as the topology of the seed
    /// draws it. The workload records it once, before its first call: one
    /// node makes a single journal, which never moves. A stream without it
    /// learns that from the `Members` answers.
    FirstMembers(Vec<crate::topology::TaskId>),
    /// The tasks of the write path, as the topology of the seed draws
    /// them: the batchers, the unbatchers, the proxy leaders and the
    /// replicas. The workload records it once, before its first call. A
    /// stream without it has no such task.
    WritePath(Vec<crate::topology::TaskId>),
    /// The replicas of the replica tier, as the topology of the seed draws
    /// them. The workload records it once, before its first call. A stream
    /// without it has no replica tier.
    Replicas(Vec<crate::topology::TaskId>),
    /// A replica of the tier starts, and holds nothing until its store opens;
    /// or its store opened; or a batch is durable on it, and what it holds
    /// changed. In a cell, where a replica moves between machines, the program
    /// records what the store in force holds at each look of the quiet tail.
    ReplicaHolds {
        /// The replica.
        replica: crate::topology::TaskId,
        /// The store holds each slot below this one, or the state that it
        /// folded to.
        end: u64,
    },
    /// A task of the write path started to run.
    Serves {
        /// The task.
        task: crate::topology::TaskId,
    },
    /// A task of the write path stopped: its task ended, or its process
    /// stopped.
    Stops {
        /// The task.
        task: crate::topology::TaskId,
    },
    /// How the clients write the journal in this run. The workload records it
    /// once, before its first call. A stream without it has one writer.
    Writers(crate::operation::Writers),
    /// The longest window of beats of a leader, in milliseconds: the
    /// `CheckQuorum` window at the top of the range of election timeouts.
    /// The workload records it before [`Event::Quiet`]. The judge of the
    /// quiet tail asks the journal to stay settled for
    /// [`STEADY_WINDOWS`](crate::judge::settle::STEADY_WINDOWS) of them, with no
    /// member silent.
    Pace {
        /// The window, in milliseconds.
        window_ms: u64,
        /// The windows in a row that a member misses before the journal
        /// controllers of this run call it silent.
        silent_windows: u64,
    },
    /// The quiet tail waits, and looked at the journal: the judge of the quiet tail
    /// reads its state at this time. Two of them are half a second apart at most
    /// while the tail rests ([`crate::end`]).
    Poll,
    /// The quiet tail looked at the journal beside its last writes or its last reads. It is a
    /// [`Event::Poll`], but what it finds open excuses no read from an answer.
    Look,
    /// The operator made a change of members, and got this answer. No
    /// judge reads it: the chain and the votes judge the journal across
    /// every change. A campaign counts the answers.
    Change {
        /// The change.
        change: Change,
        /// Its answer.
        answer: ChangeAnswer,
    },
    /// A task sends the result of one request of the client table to its
    /// client or to an unbatcher (Compartmentalized Paxos §3.3, §4.2). The
    /// judge of one run per request reads it.
    Reply {
        /// The client of the request: a pseudonym of a handle.
        client: u64,
        /// The id of the request for its client.
        request: u64,
        /// The slot of the log in which the request was chosen.
        slot: u64,
        /// The outcome that the result names, as text.
        outcome: String,
    },
    /// A handle sends a request of the client table, and the request goes
    /// on the wire under `wire`. The network of the handle records it at the
    /// first copy under each wire client and id. The judge of the writers
    /// reads it: one request in flight for each client of the table.
    Sent {
        /// The client and id of the request in the handle: a pseudonym and
        /// its id.
        handle: (u64, u64),
        /// The client and id of the request on the wire.
        wire: (u64, u64),
    },
    /// A batcher, an unbatcher, a proxy leader or a replica that did not answer gets a
    /// place on another machine ([`crate::judge::places`]).
    HelperMoved {
        /// The helper.
        helper: HelperRef,
        /// How many places it had, this one included.
        generation: u64,
    },
    /// The tasks of a program know of the place `generation` of a helper.
    HelperTold {
        /// The number of the program: a task with its runtime, or a client. A
        /// restart is a new program.
        program: u64,
        /// The helper.
        helper: HelperRef,
        /// The generation of the place.
        generation: u64,
    },
    /// A task of a program sends a packet to a helper that moved before.
    ToHelper {
        /// The number of the program.
        program: u64,
        /// The helper.
        helper: HelperRef,
        /// The generation of the place that the packet goes to.
        generation: u64,
    },
    /// A handle sends a copy of a request to a batcher. The judge of the
    /// silent batchers reads it.
    Copy {
        /// The connection of the handle.
        connection: u64,
        /// The client and id of the request on the wire.
        wire: (u64, u64),
        /// The index of the batcher.
        batcher: usize,
        /// The generation of its place: a batcher that moved is another
        /// machine.
        generation: u64,
        /// The number of batchers of the journal.
        batchers: usize,
        /// The re-send period of the handle.
        resend: Duration,
        /// For how many re-send periods the handle passes over a silent
        /// batcher.
        passes_over: u32,
        /// The time of the copy, on the clock of the simulation.
        at: Duration,
        /// How long nothing of the connection moved, in all, until this copy
        /// ([`crate::under_test::silence`]).
        quiet: Duration,
        /// How many times the workload waited again on a ticket before this
        /// copy: a copy of a later wait shows no silence, because the caller
        /// may have dropped the wait before it.
        waits: u64,
    },
    /// A reply to the request with client and id `wire` on the wire reached
    /// the handle.
    Replied {
        /// The client and id of the request on the wire.
        wire: (u64, u64),
    },
    /// The next call or change falls into this input class
    /// ([`crate::inputs::CLASSES`]). No judge reads it: a campaign counts
    /// the classes, to show what the workload tried.
    Input(&'static str),
}

impl Event {
    /// The name of an event of the system under test, as a report counts
    /// it: `None` for an event of the workload.
    #[must_use]
    pub fn system_kind(&self) -> Option<&'static str> {
        match self {
            Event::Persists { .. } => Some("store batch"),
            Event::Persisted { .. } => Some("store batch durable"),
            Event::StoreRead { .. } => Some("store read"),
            Event::MatchmakerPersists { .. } => Some("matchmaker store batch"),
            Event::MatchmakerPersisted { .. } => Some("matchmaker store batch durable"),
            Event::MatchmakerStoreRead { .. } => Some("matchmaker store read"),
            Event::Boot { .. } => Some("boot"),
            Event::Promise { .. } => Some("promise"),
            Event::Vote { .. } => Some("vote"),
            Event::LearnedFaulty { .. } => Some("learned faulty"),
            Event::Learned { .. } => Some("learned"),
            Event::PromiseSent { .. } => Some("promise sent"),
            Event::VoteSent { .. } => Some("vote sent"),
            Event::Wiped { .. } => Some("wiped"),
            Event::Joined { .. } => Some("joined"),
            Event::Damaged { .. } => Some("damaged"),
            Event::MatchmakerLost { .. } => Some("matchmaker lost"),
            Event::MatchmakerJoined { .. } => Some("matchmaker joined"),
            Event::DiskFailed => Some("disk failed"),
            Event::PricedTooHigh => Some("copy priced lost, opened clean"),
            Event::Retired { .. } => Some("retired"),
            Event::NodeReport { .. } => Some("node report"),
            Event::MatchmakerReport { .. } => Some("matchmaker report"),
            Event::SetChosen { .. } => Some("set chosen"),
            Event::MatchmakerReleased { .. } => Some("matchmaker released"),
            Event::Serves { .. } => Some("write path task runs"),
            Event::Stops { .. } => Some("write path task stops"),
            Event::ReplicaHolds { .. } => Some("replica learned"),
            Event::Reply { .. } => Some("reply"),
            Event::Sent { .. } => Some("request on the wire"),
            Event::HelperMoved { helper, .. } => Some(match helper.role {
                "batcher" => "batcher moved",
                "unbatcher" => "unbatcher moved",
                _ => "proxy leader moved",
            }),
            Event::HelperTold { .. } => Some("program told of a move"),
            Event::ToHelper { .. } => Some("packet to a helper that moved"),
            Event::Copy { .. } => Some("copy to a batcher"),
            Event::Replied { .. } => Some("reply on the wire"),
            Event::Crossed => Some("seed with a crossed record"),
            Event::Call { .. }
            | Event::Answer { .. }
            | Event::AppendBlock { .. }
            | Event::Decommissioned { .. }
            | Event::Leaves { .. }
            | Event::MatchmakerLeaves { .. }
            | Event::TakenOut { .. }
            | Event::Quiet
            | Event::Gap { .. }
            | Event::Resume
            | Event::Limits(_)
            | Event::Pool(_)
            | Event::MatchmakerPool(_)
            | Event::MatchmakerDown { .. }
            | Event::FirstMembers(_)
            | Event::WritePath(_)
            | Event::Replicas(_)
            | Event::Writers(_)
            | Event::Pace { .. }
            | Event::Poll
            | Event::Look
            | Event::Change { .. }
            | Event::Input(_) => None,
        }
    }
}

/// One event with its place in the run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stamped {
    /// Its order in the whole run, from 0.
    pub seq: u64,
    /// The simulated time, in milliseconds.
    pub time_ms: u64,
    /// The event.
    pub event: Event,
}

/// The key of the registries in the state of the iteration.
const REGISTRIES: &str = "journal-sim registries";

/// The registry of each journal of an iteration.
type Registries = Arc<Mutex<BTreeMap<JournalRef, Registry>>>;

/// A matchmaker set: its generation and its members.
type MatchmakerSet = (u64, Vec<MatchmakerRef>);

/// The truncate that a strike asks a client for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ask {
    /// Up to the middle of the records that the client sees.
    Any,
    /// Up to this position.
    UpTo(Seq),
}

/// The registry of one journal of a run: its event stream, in memory,
/// outside the simulated processes. A clone shares the same stream.
#[derive(Clone, Debug, Default)]
pub struct Registry {
    /// The journal whose events it holds.
    journal: JournalRef,
    events: Arc<Mutex<Vec<Stamped>>>,
    /// The faults stopped: the registry holds [`Event::Quiet`], or an
    /// [`Event::Gap`] with no [`Event::Resume`] after it.
    quiet: Arc<AtomicBool>,
    /// How many times the faults stopped or started again
    /// ([`Registry::phase`]).
    phase: Arc<AtomicU64>,
    /// The registry holds [`Event::Quiet`] ([`Registry::is_ending`]).
    ending: Arc<AtomicBool>,
    /// The highest ballot that an acceptor promised durably
    /// ([`Registry::highest_promise`]).
    promised: Arc<Mutex<Option<Ballot>>>,
    /// The matchmaker set in force ([`Registry::matchmakers_in_force`]).
    matchmakers: Arc<Mutex<Option<MatchmakerSet>>>,
    /// The truncate that a strike asks a client for
    /// ([`Registry::ask_truncate`]).
    asked: Arc<Mutex<Option<Ask>>>,
}

impl Registry {
    /// Asks the clients of the journal for a truncate, or takes an ask back.
    /// The next client that draws a call makes it, if this client can.
    ///
    /// # Panics
    ///
    /// A task panicked while it held the ask.
    pub fn ask_truncate(&self, ask: Option<Ask>) {
        *self
            .asked
            .lock()
            .expect("the ask lock: a prior task panicked") = ask;
    }

    /// Takes the truncate that a strike asks for, if it leaves records of a
    /// journal that holds `first` to `next`, as the truncates of a client do.
    ///
    /// # Panics
    ///
    /// A task panicked while it held the ask.
    #[must_use]
    pub fn asked_truncate(&self, first: Seq, next: Seq) -> Option<Ask> {
        let mut asked = self
            .asked
            .lock()
            .expect("the ask lock: a prior task panicked");
        asked.take_if(|ask| match ask {
            Ask::Any => next.0 > first.0 + 1,
            Ask::UpTo(up_to) => first < *up_to && *up_to < next,
        })
    }

    /// The registry of `journal` in this iteration, created on the first
    /// call. Every process and the workload get the same one, and it
    /// survives reboots.
    ///
    /// # Panics
    ///
    /// A task panicked while it held the registries.
    #[must_use]
    pub fn of(state: &StateHandle, journal: JournalRef) -> Self {
        Self::registries(state)
            .lock()
            .expect("the registries lock: a prior task panicked")
            .entry(journal)
            .or_insert_with(|| Self {
                journal,
                ..Self::default()
            })
            .clone()
    }

    /// The journal whose events it holds.
    #[must_use]
    pub fn journal(&self) -> JournalRef {
        self.journal
    }

    /// The registry of each journal that this iteration asked for (one
    /// that recorded nothing is empty), so that the end of a run judges every one of them.
    ///
    /// # Panics
    ///
    /// A task panicked while it held the registries.
    #[must_use]
    pub fn all(state: &StateHandle) -> BTreeMap<JournalRef, Self> {
        Self::registries(state)
            .lock()
            .expect("the registries lock: a prior task panicked")
            .clone()
    }

    /// The last event of each journal of a run, for a run that never ends.
    /// Another thread asks, so it waits for no lock of the run.
    pub(crate) fn last_of_all(state: &StateHandle) -> String {
        let last = |registry: &Self| {
            let events = registry.events.try_lock().ok()?;
            let Stamped {
                seq,
                time_ms,
                event,
            } = events.last()?;
            let event: String = format!("{event:?}").chars().take(300).collect();
            Some(format!("event {seq} at {time_ms} ms, {event}"))
        };
        let registries = Self::registries(state);
        let Ok(registries) = registries.try_lock() else {
            return "the run holds its registries".to_owned();
        };
        let lines = registries.iter().map(|(journal, registry)| {
            let last = last(registry).unwrap_or_else(|| "no event to read".to_owned());
            format!("the last of {journal:?} is {last}")
        });
        lines.collect::<Vec<_>>().join("; ")
    }

    fn registries(state: &StateHandle) -> Registries {
        state.get::<Registries>(REGISTRIES).unwrap_or_else(|| {
            let registries = Registries::default();
            state.publish(REGISTRIES, Arc::clone(&registries));
            registries
        })
    }

    /// The faults stopped for every journal: each registry that does not hold
    /// [`Event::Quiet`] yet records it. Two programs in one run can both say
    /// so. A task reports once after the first one, so a second mark would
    /// make a task that reported between the two look silent.
    ///
    /// # Panics
    ///
    /// A task panicked while it held the registries.
    pub fn faults_stopped(state: &StateHandle, time_ms: u64) {
        for registry in Self::all(state).values() {
            if !registry.is_ending() {
                registry.record(time_ms, Event::Quiet);
            }
        }
    }

    /// Records `event` at `time_ms` of simulated time.
    ///
    /// # Panics
    ///
    /// The faults stop twice: a registry holds [`Event::Quiet`] once.
    pub fn record(&self, time_ms: u64, event: Event) {
        if matches!(event, Event::Quiet | Event::Gap { .. } | Event::Resume) {
            self.quiet.store(event != Event::Resume, Ordering::Relaxed);
            self.phase.fetch_add(1, Ordering::Relaxed);
        }
        if event == Event::Quiet {
            let before = self.ending.swap(true, Ordering::Relaxed);
            assert!(!before, "the faults of a journal stop once");
        }
        if let Event::Promise { ballot, .. } = &event {
            let mut promised = self.promised();
            *promised = (*promised).max(Some(*ballot));
        }
        // A set is in force once a member serves it, or once a member of the
        // set before it durably learned that the handover chose it.
        let newer = match &event {
            Event::MatchmakerReport { report, .. } if report.active => {
                Some((report.generation, report.members.clone()))
            }
            Event::SetChosen {
                generation,
                members,
                ..
            } => Some((*generation, members.clone())),
            _ => None,
        };
        if let Some((generation, members)) = newer {
            let mut set = self.matchmaker_set();
            if set.as_ref().is_none_or(|(known, _)| generation > *known) {
                *set = Some((generation, members));
            }
        }
        let mut events = self.lock();
        let seq = events.len() as u64;
        events.push(Stamped {
            seq,
            time_ms,
            event,
        });
    }

    /// `H` after block `n` when no acknowledged write records it
    /// ([`Registry::digest_at`] knows nothing): the block `n` that a read
    /// returned, else the last block `n` that a write sent, acknowledged
    /// or not. In the second case no answer ever named block `n`, so no
    /// judge holds it, and a block that links to it breaks no rule that a
    /// judge can see: it is the best guess of a writer when no read can
    /// return block `n` any more.
    #[must_use]
    pub fn sent_digest_at(&self, n: u64) -> Option<Digest> {
        let events = self.lock();
        let read = events.iter().find_map(|stamped| match &stamped.event {
            Event::Answer {
                answer: Answer::Records { blocks, .. },
                ..
            } => blocks
                .iter()
                .find(|block| block.n == n)
                .map(|block| block.digest()),
            _ => None,
        });
        read.or_else(|| {
            events
                .iter()
                .rev()
                .find_map(|stamped| match &stamped.event {
                    Event::Call {
                        op: Operation::Write { blocks, .. },
                        ..
                    } => blocks
                        .iter()
                        .find(|block| block.n == n)
                        .map(|block| block.digest()),
                    _ => None,
                })
        })
    }

    /// The highest ballot that an acceptor promised durably
    /// ([`Event::Promise`]), if any.
    #[must_use]
    pub fn highest_promise(&self) -> Option<Ballot> {
        *self.promised()
    }

    /// The members of the matchmaker set in force: the set of the highest
    /// generation that an active matchmaker reported
    /// ([`Event::MatchmakerReport`]), or that a matchmaker of the
    /// generation before it wrote as the chosen successor
    /// ([`Event::SetChosen`]); empty before either.
    #[must_use]
    pub fn matchmakers_in_force(&self) -> Vec<MatchmakerRef> {
        self.matchmaker_set()
            .as_ref()
            .map_or_else(Vec::new, |(_, members)| members.clone())
    }

    /// A copy of every event from position `from` on.
    #[must_use]
    pub fn since(&self, from: usize) -> Vec<Stamped> {
        self.lock().get(from..).map_or_else(Vec::new, <[_]>::to_vec)
    }

    /// Calls `read` with the events from index `from` on, under the lock,
    /// with no copy: a reader that comes back often keeps a cursor and reads
    /// only what is new. `read` must not record.
    pub fn read<R>(&self, from: usize, read: impl FnOnce(&[Stamped]) -> R) -> R {
        let events = self.lock();
        read(events.get(from..).unwrap_or(&[]))
    }

    /// `H` after block `n` of the chain, as the last acknowledged write of
    /// that block recorded it ([`Event::AppendBlock`]); [`Digest::EMPTY`]
    /// for `n = 0`. A writer learns it here when a truncate let every
    /// record go, so that no read can return the last block.
    #[must_use]
    pub fn digest_at(&self, n: u64) -> Option<Digest> {
        if n == 0 {
            return Some(Digest::EMPTY);
        }
        self.lock()
            .iter()
            .rev()
            .find_map(|stamped| match stamped.event {
                Event::AppendBlock { n: at, h, .. } if at == n => Some(h),
                _ => None,
            })
    }

    /// Are the faults stopped now: in the quiet tail ([`Event::Quiet`]), or
    /// in a quiet gap between two windows of faults ([`Event::Gap`])?
    #[must_use]
    pub fn quiet(&self) -> bool {
        self.quiet.load(Ordering::Relaxed)
    }

    /// Does the registry hold [`Event::Quiet`]: did the last faults stop,
    /// with no window of faults after them?
    #[must_use]
    pub fn is_ending(&self) -> bool {
        self.ending.load(Ordering::Relaxed)
    }

    /// How many times the faults stopped or started again: one more at each
    /// [`Event::Quiet`], [`Event::Gap`] and [`Event::Resume`]. A recorder
    /// records each report once more in each phase.
    #[must_use]
    pub fn phase(&self) -> u64 {
        self.phase.load(Ordering::Relaxed)
    }

    /// How many events the registry holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Does the registry hold no event?
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn matchmaker_set(&self) -> MutexGuard<'_, Option<MatchmakerSet>> {
        self.matchmakers
            .lock()
            .expect("the registry lock: a prior task panicked")
    }

    fn promised(&self) -> MutexGuard<'_, Option<Ballot>> {
        self.promised
            .lock()
            .expect("the registry lock: a prior task panicked")
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Stamped>> {
        self.events
            .lock()
            .expect("the registry lock: a prior task panicked")
    }
}
