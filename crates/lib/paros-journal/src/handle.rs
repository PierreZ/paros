//! The handle: the four calls of a journal, as a program makes them.
//!
//! A write, a set leader and a truncate are **requests** of the client
//! table (Compartmentalized Paxos §3.3). The handle speaks as a pseudonym,
//! a client id drawn at random with one request in flight and ids that
//! count up, like a frankenpaxos client. It sends each request to a batcher
//! drawn at random (§4.1) among the ones that are not silent (D20 of
//! `docs/design/paper-departures.md`), or, with no batcher, to the node that leads as
//! far as it knows: a node that does not lead gives the request back with
//! a hint. The result comes from the leader or an unbatcher (§4.2). With no
//! result within [`Tunables::resend`](crate::config::Tunables::resend), the
//! handle sends the same request again (the same client and id) to another
//! batcher, or, with no batcher, to every node of the journal at once, as a
//! frankenpaxos client sends to every leader on a timeout: the client table
//! runs it once, and answers
//! each copy with the outcome of the first run. After a request that ended
//! with no result, or that its caller dropped, one request goes to every node
//! with its first copy (a batcher gets it as copy 2). With no result within
//! [`Tunables::call_timeout`](crate::config::Tunables::call_timeout), the
//! request is [`CallError::Unknown`]: it may be applied later, or never.
//!
//! The leader of the journal says who writes it: [`Handle::set_leader`]
//! claims it for one writer, or releases it to everyone. While nobody leads,
//! as on a new journal,
//! [`Handle::append`] writes at the next position, and the answer names it.
//! The log does not deduplicate there: only the client table runs a request
//! once, so the two writer rules of `301b57d:specs/tla/many-writers/` matter. The
//! handle keeps both: one request in flight for each pseudonym, and the
//! same id on every copy. A caller that needs its records written once
//! across a timeout takes a [`Ticket`] ([`Handle::append_ticket`]): after
//! [`CallError::Unknown`] it waits on the ticket again, and the handle sends
//! the same request under the same client and id, as a frankenpaxos client
//! sends a request again until it has the answer. The pseudonym stays in use
//! until the last clone of the ticket drops. A caller that sends the records
//! again in a new call writes them two times when the first call lands.
//!
//! A read is the leaderless read of Compartmentalized Paxos §3.4: the
//! handle is the client, and it runs the reader
//! ([`paros_consensus::reader::Reader`]). The reader asks a row of
//! acceptors for their vote watermarks, takes the maximum, and sends the
//! read to one node at that index; the node answers with the page once its
//! replica executed the index. While no page comes, the handle asks one more
//! node each re-send period, and takes the first page of any of them.
//!
//! The calls of an operator go to one node at a time and wait for its
//! answer. A node that does not lead answers
//! [`ClientAnswer::NotLeader`] with a hint, and the handle asks the hinted
//! node. Such a call that gets no answer in time is
//! [`CallError::Unknown`], and the handle never sends it again. Only
//! [`Handle::members_from_any`] goes to every node at the same time: it is a
//! read, so many copies of it change nothing.
//!
//! Every node that a handle knows may be lost for good while the journal
//! lives on new ones. So a handle that gets no answer within a re-send
//! period asks the matchmakers, whose feedback names the newest
//! configurations they keep with the address of each member, and
//! goes on at the nodes it learned. The matchmakers that it knows may be
//! lost too, so it also asks the controllers of the journal, which pass on
//! what the live matchmakers told them. When no controller answers either,
//! the call ends as unknown, and the next call asks them all again.
//!
//! A handle has its own address. Its answers come through a [`Receiver`],
//! which the program runs beside its calls.
//!
//! An operator changes the members through a handle too:
//! [`Handle::members`] reads the configuration in force,
//! [`Handle::reconfigure`] moves the journal onto other nodes of the pool,
//! [`Handle::retire`] stops a node that no configuration needs any more,
//! and [`Handle::hand_over_matchmakers`] replaces the matchmaker set with
//! other matchmakers of the matchmaker pool.
//! A change is a compare-and-set on the configuration that the operator
//! read, as the node that answers knows it. A repeated call is refused. A
//! deposed leader that does not know it yet can still take a late call,
//! and its move runs as a new campaign that may win: so an operator never
//! names again a node that it asked to retire.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::Duration;

use paros_consensus::contract::limits::READ_TTL_TICKS;
use paros_consensus::journal::{
    ClientId, Control, Entry, JournalView, LeaderUuid, Op, Outcome, Request, RequestId, Seq,
};
use paros_consensus::links::{Links, Moving};
use paros_consensus::membership::AcceptorConfig;
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, ReaderId};
use paros_consensus::quorum_read::ReadOpen;
use paros_consensus::reader::Reader;
use paros_consensus::{Ballot, Message, NodeId, Value};

use crate::config::{Address, AddressBook, JournalConfig, Role};
use crate::ports::{Clock, Network, Random};
use crate::race::{First, Mailbox, first};
use crate::shard;
use crate::silence::Silence;
use crate::task::underway::Wanted;
use crate::task::{after, ask_matchmakers, learn_members};
use crate::wire::{
    ChangeRefusal, ClientAnswer, ClientCall, Feedback, Members, Packet, PageAsk, RetireWait,
};

pub use paros_journal_port::{Page, Written};

/// Why a call did not do what it asked. Each refusal names the journal as
/// it judged the call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallError {
    /// A write was refused: its writer is not the one in force, its position
    /// is not the next one, its records differ from the ones taken there, or
    /// it has no record. An append is refused while a writer leads. The view
    /// names the writer in force.
    Refused(JournalView),
    /// The call names a position below `first_seq`: those records are
    /// gone.
    Truncated(JournalView),
    /// A set leader lost: `old` is not the writer in force, or `new`
    /// already is, or `new` is the unset uuid.
    LeaderRefused(JournalView),
    /// A truncate was refused: its writer is not the current one.
    TruncateRefused(JournalView),
    /// A reconfiguration was refused: nothing changed.
    ChangeRefused(ChangeRefusal),
    /// The node does not retire yet.
    RetireWaits(RetireWait),
    /// The write carries more records or more bytes than the write limits
    /// of the journal (`Tunables::write_records`, `Tunables::write_bytes`).
    /// Nothing was sent: split the write.
    TooLarge,
    /// No answer came in time. The call may be applied later, or never.
    Unknown,
    /// A node answered with an answer that does not fit the call. A
    /// correct journal never does this.
    Unexpected(ClientAnswer),
    /// A request got an outcome that does not fit it. A correct journal
    /// never does this.
    Unfit(Outcome),
}

/// The handle of one journal. Clone it to share it: the clones use the same
/// address and the same [`Receiver`].
pub struct Handle<N, C> {
    inner: Arc<Inner<N, C>>,
}

impl<N, C> Clone for Handle<N, C> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// The receiver of a handle: it hands each answer that reaches the address
/// of the handle to the call that waits for it. The program runs
/// [`Receiver::run`] beside its calls.
pub struct Receiver<N, C> {
    inner: Arc<Inner<N, C>>,
}

/// The ids that a handle draws its first call id from. Its calls count up
/// from it, and the upper half of the ids stays free for them. Two runs of a
/// handle at one address draw the same id with odds of one in [`FIRST_IDS`]
/// for each late answer: such an answer is taken only if it fits the call.
/// A write answer at another position fits only a write under the unset uuid,
/// which names no position.
const FIRST_IDS: u64 = u64::MAX / 2;

struct Inner<N, C> {
    config: JournalConfig,
    me: Address,
    network: N,
    clock: C,
    next_id: AtomicU64,
    waiting: Mutex<BTreeMap<u64, Mailbox<ClientAnswer>>>,
    /// The node that the next call asks first: the node that applied the
    /// last call or served the last read, the node that a hint named, or the
    /// node after one that did not answer.
    first: Mutex<Option<NodeId>>,
    /// The latest fence that this handle and its clones read in force: they
    /// book no call fenced above it ([`shard::Bookings`]).
    booked: Mutex<shard::Bookings>,
    /// The handovers that this handle and its clones booked and whose
    /// shards still stand ([`shard::HandOverBookings`]).
    handovers: Mutex<shard::HandOverBookings>,
    /// The requests that wait for their reply, by client and id.
    requests: Mutex<BTreeMap<(ClientId, RequestId), Mailbox<Heard>>>,
    /// The pseudonyms that no request uses now.
    idle: Mutex<Vec<Pseudonym>>,
    /// A wait of a request ended with no reply, and since then no request
    /// started and none got a reply: the node that the handle or its
    /// batchers believe leads may be gone. The next request that starts
    /// takes it.
    silent: AtomicBool,
    /// The batchers that left a copy with no reply for a re-send period, with
    /// the end of the last such wait ([`Inner::batcher`]), by address: a
    /// batcher that moved to another machine
    /// ([`JournalConfig::move_task`]) is not the one that was silent.
    silent_batchers: Mutex<BTreeMap<Address, Duration>>,
    /// The state of the generator that draws a batcher for each copy of a
    /// request and the client id of each new pseudonym (splitmix64, seeded
    /// from the `Random` of [`Handle::new`]).
    draws: Mutex<u64>,
    /// The reader of the handle (Compartmentalized Paxos §3.4), named by
    /// an id drawn at random, the time of its last tick, and the links of
    /// its rounds: it ticks only in silence.
    reader: Mutex<(Reader, Duration, Links<Address>)>,
    /// The page that each open read asks for, by its token.
    pages: Mutex<BTreeMap<u64, PageAsk>>,
    /// When a task last said that what a call waits for is on its way
    /// ([`Packet::Underway`]), for each call that waits.
    underway: Mutex<BTreeMap<Wanted, Duration>>,
    /// Where each node is: the nodes of `config`, each node that an
    /// operator admitted ([`Handle::admit`]), and each node that a hint, a
    /// configuration or a matchmaker named with its address (#1869 (pool
    /// refills)).
    book: Mutex<AddressBook>,
    /// The configurations that the matchmakers named
    /// ([`Inner::hear_members`]).
    named: Mutex<Named>,
}

/// The members of a configuration, and its ballot.
type MembersAt = (Ballot, Vec<NodeId>);

/// The newest configurations that the matchmakers named.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Named {
    /// The newest reconfiguration.
    reconfigured: Option<MembersAt>,
    /// The newest registration of any kind.
    registered: Option<MembersAt>,
}

/// For how many re-send periods a handle passes over a batcher that left a copy
/// with no reply. A batcher that is down then costs one period in ten, and one
/// that runs again gets requests soon.
///
/// Public because an observer that judges which batcher gets a copy counts the periods
/// against this constant.
pub const SILENT_RESENDS: u32 = 10;

/// What the request path brings back to a request that waits.
enum Heard {
    /// The outcome of the request, from the slot that ran it first.
    Reply(Outcome),
    /// The node `from` does not lead, and names the node `hint` that it
    /// believes leads.
    NotLeader { from: NodeId, hint: Option<NodeId> },
}

/// One client of the client table (Compartmentalized Paxos §3.3) that a
/// handle speaks as, like a pseudonym of a frankenpaxos client: it has at
/// most one request in flight, and its ids count up. So the table never
/// drops a request that still waits (`Outcome::Stale`), however many
/// requests the handle runs at once.
#[derive(Clone, Copy, Debug)]
struct Pseudonym {
    client: ClientId,
    next: RequestId,
}

impl<N: Network, C: Clock> Handle<N, C> {
    /// A handle of the journal of `config`, that receives its answers at
    /// `me` through `network`. The ids of its calls count up from a value
    /// drawn from `random`: a handle that restarts at the same address keeps
    /// nothing, and a node drops a call whose address and id it already
    /// holds, so ids that count from zero again would let the answer to a
    /// call of the earlier run reach a new call with the same id.
    ///
    /// # Panics
    ///
    /// When the journal has no node, when `me` is longer than
    /// [`REPLY_ADDRESS_BYTES`](crate::config::REPLY_ADDRESS_BYTES), or a
    /// tunable is below its floor
    /// ([`Tunables::assert_valid`](crate::config::Tunables::assert_valid)):
    /// a programmer error.
    pub fn new(
        config: JournalConfig,
        me: Address,
        network: N,
        clock: C,
        random: &impl Random,
    ) -> (Self, Receiver<N, C>) {
        assert!(!config.nodes.is_empty(), "a journal has a node");
        assert!(
            me.to_client().0.len() <= crate::config::REPLY_ADDRESS_BYTES,
            "the address of a handle fits a reply address"
        );
        config.tunables.assert_valid();
        // A call takes a late answer of an acceptor until it ends.
        let reader = Reader::new(ReaderId(random.between(0, u64::MAX)), 1)
            .with_window(config.tunables.reader_window());
        let started = clock.now();
        let book = Mutex::new(AddressBook::new(&config));
        let inner = Arc::new(Inner {
            book,
            config,
            me,
            network,
            clock,
            next_id: AtomicU64::new(random.between(0, FIRST_IDS)),
            waiting: Mutex::new(BTreeMap::new()),
            first: Mutex::new(None),
            booked: Mutex::new(shard::Bookings::default()),
            handovers: Mutex::new(shard::HandOverBookings::default()),
            requests: Mutex::new(BTreeMap::new()),
            idle: Mutex::new(Vec::new()),
            silent: AtomicBool::new(false),
            silent_batchers: Mutex::default(),
            draws: Mutex::new(random.between(0, u64::MAX)),
            reader: Mutex::new((reader, started, Links::default())),
            pages: Mutex::new(BTreeMap::new()),
            underway: Mutex::default(),
            named: Mutex::default(),
        });
        let receiver = Receiver {
            inner: Arc::clone(&inner),
        };
        (Self { inner }, receiver)
    }

    /// Appends `records` at `seq`, under the writer `leader`. The journal
    /// takes the whole write, or none of it.
    ///
    /// # Errors
    ///
    /// A refusal, or [`CallError::Unknown`] when no answer came in time.
    pub async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        // A write above the limits is refused the same way at every node:
        // asking would only spend a call.
        if !self.inner.config.tunables.fits(&records) {
            return Err(CallError::TooLarge);
        }
        let op = Op::Write(Entry {
            leader,
            seq,
            records,
        });
        written(self.request(op).await?, leader, seq)
    }

    /// Appends `records` to a journal that nobody leads, at its next
    /// position: a write under [`LeaderUuid::UNSET`] that names
    /// no position. [`Written::seq`] is the position that the journal gave
    /// it. The journal takes the whole write, or none of it.
    ///
    /// The handle sends the request again under the same request id until
    /// it has an answer, and keeps one request in flight for each client of
    /// the client table, so the write runs at most once. After
    /// [`CallError::Unknown`] the write may still land: sending the same
    /// records again in a new call can write them two times, because a
    /// journal does not deduplicate appends (`301b57d:specs/tla/many-writers/`,
    /// control `retry_new`). To wait again for the same write, use
    /// [`Handle::append_ticket`].
    ///
    /// # Errors
    ///
    /// [`CallError::Refused`] while a writer leads or for no record,
    /// [`CallError::TooLarge`], or
    /// [`CallError::Unknown`] when no answer came in time.
    pub async fn append(&self, records: Vec<Value>) -> Result<Written, CallError> {
        self.append_ticket(records)?.wait().await
    }

    /// The ticket of an append of `records` to a journal that nobody leads: the
    /// same write as [`Handle::append`], that the caller can wait for again
    /// after [`CallError::Unknown`]. Nothing is sent before the first
    /// [`Ticket::wait`].
    ///
    /// The ticket holds a client of the client table and one request id
    /// (Compartmentalized Paxos §3.3). Each wait sends that request, so the
    /// journal runs the write at most once, however many times the caller
    /// waits; a wait after the write ran gets the outcome of that run. The
    /// client takes no other request until the last clone of the ticket
    /// drops.
    ///
    /// # Errors
    ///
    /// [`CallError::TooLarge`]: nothing was sent.
    pub fn append_ticket(&self, records: Vec<Value>) -> Result<Ticket<N, C>, CallError> {
        self.write_ticket(LeaderUuid::UNSET, Seq(0), records)
    }

    /// The ticket of a write of `records` at `seq` under `leader`: the same
    /// write as [`Handle::write`], that the caller can wait for again after
    /// [`CallError::Unknown`], as [`Handle::append_ticket`] gives for an
    /// append. The journal takes a write under the unset uuid at its next
    /// position, whatever position it names: so a caller that
    /// sends such a write again needs its ticket too.
    ///
    /// # Errors
    ///
    /// [`CallError::TooLarge`]: nothing was sent.
    pub fn write_ticket(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Ticket<N, C>, CallError> {
        if !self.inner.config.tunables.fits(&records) {
            return Err(CallError::TooLarge);
        }
        let speaking = Speaking::new(&self.inner);
        let request = speaking.request(
            Op::Write(Entry {
                leader,
                seq,
                records,
            }),
            &self.inner.me,
        );
        Ok(Ticket {
            handle: self.clone(),
            held: Arc::new(Held {
                speaking,
                request,
                leader,
                seq,
            }),
        })
    }

    /// Reads at most `max` records from `from`, at a linearizable point: the
    /// view, and the records up to the end of the page, hold every write
    /// that the journal took before the call. A page also stops at one
    /// write's worth of records ([`Page::records`]).
    ///
    /// The read starts at the node that the calls of the handle ask first.
    /// While no page comes, it asks one more node each
    /// [`Tunables::resend`](crate::config::Tunables::resend), and takes the
    /// first page of any node that it asked. It asks the members that it
    /// heard of before the spares and the lost nodes of the journal. So a
    /// silent node costs one re-send period, not the call.
    ///
    /// # Errors
    ///
    /// [`CallError::Truncated`] when `from` is below `first_seq`, or
    /// [`CallError::Unknown`] when no answer came in time.
    pub async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        let inner = &self.inner;
        let tunables = inner.config.tunables;
        let mut waited = Waited::new(inner);
        // A node holds a read for one read window at most, and the page can take
        // longer: the node reads old records from its disk. So a try stays open
        // until the call ends, and its page counts whenever it comes: every try
        // reads at a point after the start of the call.
        let window = tunables.tick * u32::try_from(READ_TTL_TICKS).unwrap_or(u32::MAX);
        let every = tunables.resend.min(window);
        let mut start = ReadStart::new(inner);
        let mut target = start.at;
        let mut asked = Asks::on(inner.basis().map(|(since, _)| since));
        let mut tries: Vec<Try<'_, N, C>> = Vec::new();
        // The silence of the call at which the next node is asked, and the time
        // when a node that refused the read makes place for it.
        let mut next_try = Duration::ZERO;
        let mut hop: Option<Duration> = None;
        // Whether the last try got no answer, not a refusal.
        let mut silent = false;
        loop {
            let now = inner.clock.now();
            let silence = waited.silence(tries.iter().map(|open| Wanted::Call(open.id())));
            if silence >= tunables.call_timeout {
                return Err(CallError::Unknown);
            }
            if silence >= next_try || hop.is_some_and(|hop| now >= hop) {
                if asked.any() {
                    if silent {
                        // The node may be down, or its read waits on a
                        // leader, or its members are lost.
                        probe!(
                            reachable,
                            "paros-journal: a client reads again at the next node"
                        );
                        ask_matchmakers(&inner.network, inner.guides(), &inner.me).await;
                    }
                    target = inner.next_reader(target, &mut asked);
                }
                asked.ask(target);
                tries.push(Try::open(inner, target, from, max));
                inner.pump_reader().await;
                next_try = silence + every;
                hop = None;
                silent = true;
            }
            let wait = waited.next_look(next_try.min(tunables.call_timeout));
            let wait = hop.map_or(wait, |hop| hop.saturating_sub(now).min(wait));
            let (node, answer) = match first(any_answer(&tries), inner.clock.sleep(wait)).await {
                First::Left((at, answer)) => (tries.swap_remove(at).target, answer),
                First::Right(()) => {
                    inner.tick_reader();
                    inner.pump_reader().await;
                    continue;
                }
            };
            match answer {
                ClientAnswer::Records {
                    from,
                    records,
                    view,
                } => {
                    start.served = Some(node);
                    return Ok(Page {
                        from,
                        records,
                        view,
                    });
                }
                ClientAnswer::Truncated(view) => {
                    start.served = Some(node);
                    return Err(CallError::Truncated(view));
                }
                ClientAnswer::NotServed | ClientAnswer::Busy => {
                    // The node does not hold the records, or holds as many
                    // reads as it keeps: read at the next node. Every node
                    // may answer at once: each hop waits one tick, so the
                    // deadline comes.
                    if hop.is_none() {
                        hop = Some(inner.clock.now() + tunables.tick);
                        silent = false;
                    }
                }
                answer => return Err(CallError::Unexpected(answer)),
            }
        }
    }

    /// Makes `new` the writer, if `old` is the one in force. `None` stands
    /// for everyone: `set_leader(Some(me), None)` claims a journal that
    /// anyone writes, and `set_leader(None, Some(me))` releases it.
    ///
    /// The caller draws a new uuid for each claim. After
    /// [`CallError::Unknown`] the claim may still win. The caller makes the
    /// same claim again only through this handle, with no other call in
    /// flight: then both use one client of the client table, and once the
    /// second one ran, the first never does. Through another handle, a late
    /// first claim could win again after a release: the caller draws a new
    /// uuid there.
    ///
    /// # Errors
    ///
    /// [`CallError::LeaderRefused`] when `old` is not the writer in force,
    /// or [`CallError::Unknown`] when no answer came in time.
    pub async fn set_leader(
        &self,
        new: Option<LeaderUuid>,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        match self
            .request(Op::Control(Control::SetLeader { new, old }))
            .await?
        {
            Outcome::Leader(view) => Ok(view),
            outcome => Err(refusal(outcome)),
        }
    }

    /// Lets every record below `up_to` go, under the writer `leader`, but
    /// none at or above `seen`: the `next_seq` of the latest view the caller
    /// saw (an answer to a write, a read or an earlier call). A handle
    /// that hears no answer sends the call again, and the journal clamps each copy to
    /// `seen`, so a copy that comes after more writes trims none of them.
    /// A `seen` past the true end gives that up: a copy may then trim up to
    /// it.
    ///
    /// # Errors
    ///
    /// [`CallError::TruncateRefused`] when `leader` is not the current
    /// writer, or [`CallError::Unknown`] when no answer came in time.
    pub async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        match self
            .request(Op::Control(Control::Truncate {
                leader,
                up_to,
                seen,
            }))
            .await?
        {
            Outcome::Trimmed(view) => Ok(view),
            outcome => Err(refusal(outcome)),
        }
    }

    /// The configuration in force, as the leader reports it.
    ///
    /// # Errors
    ///
    /// [`CallError::Unknown`] when no leader answered in time.
    pub async fn members(&self) -> Result<Members, CallError> {
        self.learn(self.ask(ClientCall::Members).await?)
    }

    /// As [`Self::members`], asked at every node of the journal at the same time. The
    /// first answer counts. A silent node costs no time while a node that leads, or that
    /// knows the leader, answers. When the nodes know only a leader that is gone, every
    /// one of these calls waits there: drop this call then, and ask again. The next call
    /// starts at the node that answered.
    ///
    /// # Errors
    ///
    /// As [`Self::members`].
    pub async fn members_from_any(&self) -> Result<Members, CallError> {
        let nodes = self.inner.nodes().into_iter().enumerate();
        // One of them asks the matchmakers and the controllers for them all.
        let ask = |(at, node)| Box::pin(self.ask_from(node, ClientCall::Members, at == 0));
        let mut asks: Vec<_> = nodes.map(ask).collect();
        let first = std::future::poll_fn(|cx| {
            let mut answer = None;
            asks.retain_mut(|ask| match ask.as_mut().poll(cx) {
                Poll::Ready(said) => {
                    answer = answer.take().or(said.ok());
                    false
                }
                Poll::Pending => true,
            });
            if answer.is_none() && !asks.is_empty() {
                return Poll::Pending;
            }
            Poll::Ready(answer.take())
        });
        let (node, answer) = first.await.ok_or(CallError::Unknown)?;
        // A call that ends with no answer moves the handle on, so this comes last.
        drop(asks);
        *self.inner.first_mut() = Some(node);
        self.learn(answer)
    }

    /// Learns the configuration in force from `answer`.
    fn learn(&self, answer: ClientAnswer) -> Result<Members, CallError> {
        match answer {
            ClientAnswer::Members(members) => {
                for (node, at) in &members.addresses {
                    self.admit(*node, at.clone());
                }
                if moonpool_buggify::shard::is_active() {
                    // The leader believes this set in force, so it was
                    // chosen, and its owner declared the pool for it
                    // before any party could learn it: an owner declares
                    // the chosen set before its first `Chosen` leaves
                    // (`flush_handover`), and a party learns a set only
                    // from a `Chosen` or from a party that learned it. So
                    // every handover of an older set ended or never runs.
                    let inner = &self.inner;
                    inner
                        .handovers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .end_below(&inner.config, &inner.me, members.matchmakers.generation);
                    // The fence of the configuration in force: the caller
                    // may book a call fenced by it, and every leader that
                    // knows it refuses a call fenced below it.
                    inner
                        .booked
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .read_members(members.since, &members.members);
                    shard::Bookings::end_below(&inner.config, &inner.me, members.since);
                }
                Ok(*members)
            }
            answer => Err(CallError::Unexpected(answer)),
        }
    }

    /// Moves the journal onto `members`, a configuration of nodes of the
    /// pool that runs on a majority of them, if the configuration in force is still the one bound to `since`
    /// ([`Members::since`]): the latest fence that the caller read, since
    /// the handle books only a call fenced by the configuration that its
    /// last [`Handle::members`] read found in force ([`crate::shard`]). Returns the ballot of the move, once a
    /// matchmaker quorum registered it, so the move takes effect: it is
    /// done when [`Handle::members`] reports `members` bound to this
    /// ballot or a later one, and no move. The ballot can be later: a
    /// leader that the move removes resigns once the move ran, and a node
    /// of the new configuration leads at a new ballot.
    ///
    /// This is the owner's order of Matchmaker Paxos §4.2: the leader stores
    /// `members` durably, so a leader that restarts campaigns with them,
    /// then moves to a new ballot, registered at the matchmakers with the
    /// new configuration, and runs Phase 1 over the configurations in force
    /// (Matchmaker Paxos §4). The journal serves no write until it
    /// leads again. A new member needs no warm-up: it catches up as it
    /// votes.
    ///
    /// # Errors
    ///
    /// [`CallError::ChangeRefused`], or [`CallError::Unknown`] when no
    /// answer came in time: the move may start later, never, or it may be
    /// under way or done (its registration took longer than the call, or
    /// the answer was lost). Read [`Handle::members`] to know.
    pub async fn reconfigure(
        &self,
        since: Ballot,
        members: Vec<NodeId>,
    ) -> Result<Ballot, CallError> {
        let inner = &self.inner;
        // The call names where each member is, so a leader that does not
        // know a member learns it (#1869 (pool refills)).
        let addresses = {
            let book = inner.book();
            if !inside(&members, book.nodes()) {
                return Err(CallError::ChangeRefused(ChangeRefusal::UnknownMember));
            }
            members
                .iter()
                .filter_map(|id| Some((*id, book.get(*id)?)))
                .collect()
        };
        if shard::may_start(&inner.config, &members) && moonpool_buggify::shard::is_active() {
            // The target keeps a majority from the moment the caller books
            // it: the leader declares the move only once the call reaches
            // it, and a target that loses its majority in between binds
            // every later campaign once it is registered ([`crate::shard`]).
            let host = |a: &Address| inner.network.host(a);
            let placed = shard::placed(&inner.book(), &members, &host);
            let mut booked = inner.booked.lock().unwrap_or_else(PoisonError::into_inner);
            // Only the fence of the configuration that the caller read in
            // force books: the caller may name any fence, and a forged one
            // ends no booking of a call that can still start.
            if booked.book(&inner.config, &inner.me, since, &members, &placed, &placed) {
                probe!(
                    reachable,
                    "paros-journal: a caller declares the move it books"
                );
            }
        }
        let answer = self
            .ask(ClientCall::Reconfigure {
                since,
                members: members.clone(),
                addresses,
            })
            .await;
        if let Ok(answer) = &answer
            && shard::settles_booking(answer)
        {
            shard::Bookings::end(&inner.config, &inner.me, since, &members);
        }
        match answer? {
            ClientAnswer::Reconfiguring(ballot) => Ok(ballot),
            ClientAnswer::ChangeRefused(refusal) => Err(CallError::ChangeRefused(refusal)),
            answer => Err(CallError::Unexpected(answer)),
        }
    }

    /// Tells this handle and its clones that `node` is at `address`: a
    /// node that joined the journal after its [`JournalConfig`], which an
    /// operator now names in a [`Handle::reconfigure`] (#1869 (pool
    /// refills)). A node that the handle knows keeps its address. The
    /// handle also learns a node from a hint, from a configuration that a
    /// node sends it, and from the matchmakers and the controllers when it
    /// hears no node.
    pub fn admit(&self, node: NodeId, address: Address) {
        self.inner.book().admit(node, address);
    }

    /// Asks `node` to retire: to stop for good. It does once no
    /// configuration in force names it, it heard the garbage-collection
    /// floor above every configuration that named it, and every matchmaker
    /// agreed that no later registration names it (the retirement check of
    /// Matchmaker Paxos §4.4). A matchmaker that agrees refuses every later
    /// configuration that names the node: once the node answered that it
    /// retired, a move that names it never takes effect (it is refused
    /// [`ChangeRefusal::Retired`] or gets no answer). The caller never names
    /// a node that it asked to retire and that did not answer so.
    ///
    /// The first call asks the matchmakers and answers
    /// [`RetireWait::Checking`]. Once every matchmaker of the set in force
    /// agreed, the node retires by itself at its next beat, with no further
    /// call, so a later call usually gets no answer. A matchmaker that is
    /// down delays the retirement until a handover replaces it.
    ///
    /// # Errors
    ///
    /// [`CallError::RetireWaits`] with the reason,
    /// [`CallError::ChangeRefused`] with [`ChangeRefusal::UnknownMember`]
    /// when `node` is not a node of the pool of the journal (the call does
    /// not leave), or [`CallError::Unknown`] when no answer came in time:
    /// the node may have retired.
    pub async fn retire(&self, node: NodeId) -> Result<(), CallError> {
        let inner = &self.inner;
        let Some(address) = inner.address(node) else {
            return Err(CallError::ChangeRefused(ChangeRefusal::UnknownMember));
        };
        if moonpool_buggify::shard::is_active() {
            // A spare that the caller asks to retire is no slack from the
            // call on. The pool drops it before the first await of the
            // call: a fault may not spend the slack of a spare that the
            // node's own check takes away later. A member refuses, but the
            // call may reach it after it left, and it then retires: it is
            // never a spare again ([`shard::asked_to_retire`]).
            shard::asked_to_retire(&inner.config, (inner.network.host(&address), node));
        }
        match inner.ask_address(&address, ClientCall::Retire).await? {
            ClientAnswer::Retired => Ok(()),
            ClientAnswer::RetireWaits(wait) => Err(CallError::RetireWaits(wait)),
            answer => Err(CallError::Unexpected(answer)),
        }
    }

    /// Replaces the matchmaker set of generation `generation` with a new
    /// set of `matchmakers`, drawn from the matchmaker pool, if a journal
    /// controller sees that generation in force. A set of any size is
    /// taken; each of its quorums is a majority, so a set of 2f + 1
    /// matchmakers stands the loss of f. Returns the generation that the
    /// handover replaces: it is done when [`Handle::members`] reports a set
    /// of a later generation.
    ///
    /// A journal controller is the one owner of the matchmaker set (#1766
    /// (matchmaker failure: one owner)), so the call goes to the
    /// controllers of the journal ([`JournalConfig::controllers`]), one
    /// after the other, until one answers. The controller runs the handover
    /// of Matchmaker Paxos §5: it stops a majority of the old set, hands
    /// what they hold to the new set, decides the new set by single-decree
    /// Paxos among the old set, and tells both sets. The journal keeps
    /// serving writes during the handover. The steps that need the
    /// matchmakers wait until it ends: a new election, the end of a move of
    /// the members (the garbage collection of the old configuration) and
    /// the check before a retirement. A controller that meets a set stopped
    /// with no successor (the controller that ran the handover stopped)
    /// finishes it toward a target of its own.
    ///
    /// A controller refuses at once, but answers a handover that starts
    /// only once its decree proposes: then the matchmakers have shown that
    /// the set of `generation` was still in force (a controller's view can
    /// lag behind it). A controller that does not answer before the call
    /// timeout passes the call to the next controller, which may start a
    /// handover of the same generation: two owners can run one, and they
    /// choose one set. The first controller can still choose the target
    /// after the call left it; the next one then finds the votes of that
    /// choice and answers [`ChangeRefusal::Stale`], although the change the
    /// call asked for is made.
    ///
    /// # Errors
    ///
    /// [`CallError::ChangeRefused`], or [`CallError::Unknown`] when no
    /// controller answered in time: a handover may already run, or may
    /// start later, or never. Read the set in force to know.
    pub async fn hand_over_matchmakers(
        &self,
        generation: MatchmakerGeneration,
        matchmakers: Vec<MatchmakerId>,
    ) -> Result<MatchmakerGeneration, CallError> {
        if !inside(&matchmakers, self.inner.book().matchmakers()) {
            return Err(CallError::ChangeRefused(ChangeRefusal::UnknownMember));
        }
        let inner = &self.inner;
        if moonpool_buggify::shard::is_active() {
            // The pool keeps as many clean copies as the target from the
            // moment the caller books it: the owner declares the pool for
            // the target only once its decree chose it, and a member of the
            // target lost in between needs a spare ([`crate::shard`]). The
            // booking runs before the first await of the call, so no fault
            // lands between the caller's own check of the target and it.
            let host = |a: &Address| inner.network.host(a);
            let booked = inner
                .handovers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .book(&inner.config, &inner.me, generation, &matchmakers, &host);
            if booked {
                probe!(
                    reachable,
                    "paros-journal: a caller declares the handover it books"
                );
            }
        }
        let call = ClientCall::HandOver {
            generation,
            matchmakers,
        };
        for address in inner.config.controllers.values() {
            match inner.ask_address(address, call.clone()).await {
                Ok(ClientAnswer::HandingOver(generation)) => return Ok(generation),
                Ok(ClientAnswer::ChangeRefused(refusal)) => {
                    return Err(CallError::ChangeRefused(refusal));
                }
                Ok(answer) => return Err(CallError::Unexpected(answer)),
                Err(CallError::Unknown) => {}
                Err(error) => return Err(error),
            }
        }
        Err(CallError::Unknown)
    }

    /// Runs `op` as a request of the client table: to a batcher drawn at
    /// random (Compartmentalized Paxos §4.1) among the ones that answer
    /// ([`Inner::batcher`]), or, with no batcher, to the
    /// node that leads as far as this handle knows. The reply comes from
    /// the leader or an unbatcher. With no reply within
    /// [`Tunables::resend`](crate::config::Tunables::resend), the handle
    /// sends the same request again (the same client and id): to another
    /// batcher, or, with no batcher, to every node of the journal at once,
    /// as a batcher asks every node on a resend (`task/batcher.rs`). So the
    /// copy reaches the leader in one round trip, whatever number of nodes
    /// are down or gone, and the handle follows the first hint that a
    /// refusal of that copy names. The client table runs the request once,
    /// and answers each copy with the outcome of the first run. With no
    /// reply before the call timeout, the request is
    /// [`CallError::Unknown`].
    async fn request(&self, op: Op) -> Result<Outcome, CallError> {
        let speaking = Speaking::new(&self.inner);
        let request = speaking.request(op, &self.inner.me);
        self.send_until_reply(&request, &speaking).await
    }

    /// Sends `request` and its copies, and waits for its reply in the
    /// mailbox of `speaking`, until the call timeout ([`Handle::request`]).
    async fn send_until_reply(
        &self,
        request: &Request,
        speaking: &Speaking<N, C>,
    ) -> Result<Outcome, CallError> {
        let inner = &self.inner;
        let mailbox = &speaking.mailbox;
        let tunables = inner.config.tunables;
        let limit = tunables.call_timeout;
        let mut waited = Waited::new(inner);
        let held = [Wanted::Request(request.client, request.id)];
        let nodes = inner.nodes();
        // A refusal that came after an earlier wait of a ticket ended
        // refuses no copy of this wait; a reply stays, it ends the request.
        mailbox.drop_if(|heard| matches!(heard, Heard::NotLeader { .. }));
        if let Some(outcome) = speaking.stored_reply() {
            return Ok(outcome);
        }
        let mut target = inner.first().unwrap_or(nodes[0]);
        // After a request that ended with no reply, one request asks every
        // node at once, with or without a batcher: a batcher asks every
        // node on a copy above the first. So a caller that gives up before
        // a re-send still finds a new leader, and the other requests of
        // the handle still share batches.
        let after_silence = inner.silent.swap(false, Ordering::Relaxed);
        let mut asking = Asking::new(inner, &speaking.replies);
        let copies = &speaking.copies;
        if after_silence {
            copies.fetch_max(1, Ordering::Relaxed);
        }
        // Whether the last copy went to every node: a copy to one node that
        // heard no reply asks every node next, also over two waits of a
        // ticket.
        let mut every = copies.load(Ordering::Relaxed) > 0;
        let mut again = false;
        loop {
            let sent = waited.silence(held);
            if sent >= limit {
                return Err(CallError::Unknown);
            }
            if inner.config.batchers.is_empty() && !inner.knows(target) {
                // A hint that names no node of the journal: forget it, and
                // ask the first node.
                *inner.first_mut() = None;
                target = nodes[0];
            }
            if again {
                probe!(reachable, "paros-journal: a client sends a request again");
            }
            again = true;
            asking.alone = (inner.config.batchers.is_empty() && !every).then_some(target);
            let copy = copies.fetch_add(1, Ordering::Relaxed) + 1;
            let replies = speaking.replies.load(Ordering::Relaxed);
            let batcher = self
                .send_copy(
                    request,
                    copy,
                    if every { To::Every } else { To::One(target) },
                )
                .await;
            let until = (sent + tunables.resend).min(limit);
            let mut hinted = false;
            let heard = loop {
                let due = waited.silence(held) >= until;
                let wait = waited.next_look(until);
                match first(mailbox.take(), inner.clock.sleep(wait)).await {
                    First::Right(()) if !due => {}
                    // A refusal of a copy that went to every node: a node
                    // that leads took that copy, so the handle waits for
                    // its reply, and the next call asks the node of the
                    // first hint first.
                    First::Left(Heard::NotLeader { hint, .. }) if every => {
                        if let Some(hint) = hint
                            && !hinted
                            && inner.knows(hint)
                        {
                            hinted = true;
                            inner.move_first(hint);
                        }
                    }
                    // A refusal that a node other than the target sent:
                    // another wait on the same ticket asked that node. The
                    // target may still take this copy.
                    First::Left(Heard::NotLeader { from, .. }) if from != target => {
                        probe!(reachable, "paros-journal: a client ignores a stale refusal");
                    }
                    heard => break heard,
                }
            };
            match heard {
                First::Left(Heard::Reply(outcome)) => {
                    asking.answered();
                    mark_outcome(&outcome);
                    if let Some(batcher) = batcher {
                        inner.silent_batchers().remove(&batcher);
                    }
                    if inner.config.batchers.is_empty() && !every {
                        // Only the leader proposes a request: the next
                        // request goes to it first. After a copy to every
                        // node, the first hint already moved it.
                        *inner.first_mut() = Some(target);
                    }
                    return Ok(outcome);
                }
                First::Left(Heard::NotLeader { hint, .. }) => {
                    match hint {
                        Some(hint) if hint != target => target = hint,
                        _ => target = after(&nodes, target),
                    }
                    inner.move_first(target);
                    // Two nodes with stale beliefs can name each other: each
                    // hop waits one tick, so the nodes beat and the deadline
                    // comes.
                    waited.pause(held).await;
                }
                // No reply: a batcher or its leader may be down. The next
                // copy goes to a batcher drawn again.
                First::Right(()) if !inner.config.batchers.is_empty() => {
                    if let Some(batcher) = batcher {
                        speaking.heard_nothing(batcher, until.saturating_sub(sent), replies);
                    }
                }
                // No reply: the node may be down or gone, or the leader
                // slow. The next copy goes to every node, and the next
                // call asks the node after the silent one first, unless a
                // hint names a node before then.
                First::Right(()) => {
                    asking.leave_silent_node();
                    every = true;
                }
            }
        }
    }

    /// Sends copy `copy` of `request`: to a batcher ([`Inner::batcher`]), whose
    /// address it returns, or, with no batcher, to `to`.
    async fn send_copy(&self, request: &Request, copy: u32, to: To) -> Option<Address> {
        let inner = &self.inner;
        if inner.config.batchers.is_empty() {
            let packet = Packet::Propose {
                reply_to: inner.me.clone(),
                requests: vec![request.clone()],
            };
            match to {
                To::Every => {
                    probe!(
                        reachable,
                        "paros-journal: a client asks every node on a resend"
                    );
                    for address in inner.addresses() {
                        let _ = inner.network.send(&address, packet.clone()).await;
                    }
                    ask_matchmakers(&inner.network, inner.guides(), &inner.me).await;
                }
                To::One(node) => {
                    if let Some(address) = inner.address(node) {
                        let _ = inner.network.send(&address, packet).await;
                    }
                }
            }
            None
        } else {
            let batcher = inner.batcher(inner.clock.now());
            let packet = Packet::Submit {
                request: request.clone(),
                copy,
            };
            let _ = inner.network.send(&batcher, packet).await;
            Some(batcher)
        }
    }

    /// Sends `call` to the node that leads, as far as this handle knows,
    /// and follows the hints of the nodes that do not lead, until an answer
    /// comes or the call timeout passes.
    async fn ask(&self, call: ClientCall) -> Result<ClientAnswer, CallError> {
        let start = self.inner.first();
        let start = start.unwrap_or_else(|| self.inner.nodes()[0]);
        let (_, answer) = self.ask_from(start, call, true).await?;
        Ok(answer)
    }

    /// As [`Self::ask`], from the node `target` on. It gives the node that answered too.
    /// With `learns`, it asks the matchmakers and the controllers for the nodes
    /// while no answer comes.
    async fn ask_from(
        &self,
        mut target: NodeId,
        call: ClientCall,
        learns: bool,
    ) -> Result<(NodeId, ClientAnswer), CallError> {
        let inner = &self.inner;
        let tunables = inner.config.tunables;
        let limit = tunables.call_timeout;
        let mut waited = Waited::new(inner);
        let nodes = inner.nodes();
        loop {
            let sent = waited.silence([]);
            if sent >= limit {
                return Err(CallError::Unknown);
            }
            let Some(address) = inner.address(target) else {
                // A hint that names no node of the journal: forget it, and
                // ask the first node.
                *inner.first_mut() = None;
                target = nodes[0];
                continue;
            };
            let id = inner.next_id.fetch_add(1, Ordering::Relaxed);
            let mailbox = Mailbox::new();
            // Until this node answers, the call is pending: when it ends with
            // no answer (a timeout, or a caller that drops the call), the
            // next call asks the node after it. The node may be down. So
            // each node gets its turn, and no node holds the handle for
            // ever.
            let mut pending = Pending::new(inner, id, Some(target), mailbox.clone());
            let packet = Packet::Call {
                reply_to: inner.me.clone(),
                id,
                call: call.clone(),
            };
            let _ = inner.network.send(&address, packet).await;
            // The node may be lost, and each node that the handle knows with
            // it: the handle asks the matchmakers and the controllers after
            // each re-send period with no answer, so it learns the live nodes also when the
            // caller drops the call before the deadline.
            let mut next_ask = sent + tunables.resend;
            let answer = loop {
                let silence = waited.silence([Wanted::Call(id)]);
                if silence >= next_ask.min(limit) && learns {
                    next_ask += tunables.resend;
                    ask_matchmakers(&inner.network, inner.guides(), &inner.me).await;
                }
                if silence >= limit {
                    break mailbox.try_take();
                }
                let wait = waited.next_look(limit);
                if let First::Left(answer) = first(mailbox.take(), inner.clock.sleep(wait)).await {
                    break Some(answer);
                }
            };
            // A call that left and got no answer may be applied: never send
            // it again.
            let Some(answer) = answer else {
                return Err(CallError::Unknown);
            };
            // The node answered: the guard leaves the node that the next
            // call asks to the answer.
            pending.answered();
            match answer {
                // This copy was not proposed: ask the node that the hint
                // names, or the next node after a beat. A copy that the
                // network brings late can still reach that node; it
                // changes no record (known limit L25).
                ClientAnswer::NotLeader(Some(hint), at) if hint != target => {
                    if let Some(at) = at {
                        inner.book().admit(hint, at);
                    }
                    *inner.first_mut() = Some(hint);
                    target = hint;
                    // Two nodes with stale beliefs can name each other: each
                    // hop waits one tick, so the nodes beat and the deadline
                    // comes.
                    waited.pause([]).await;
                }
                // Not the leader, or a node that holds as many calls as it
                // keeps: it did not take the call, so a new copy under a
                // new id runs at most once.
                ClientAnswer::NotLeader(..) | ClientAnswer::Busy => {
                    let next = after(&nodes, target);
                    // The next call starts past this node too, unless another
                    // call moved the handle on since.
                    {
                        let mut first = inner.first_mut();
                        if first.is_none_or(|node| node == target) {
                            *first = Some(next);
                        }
                    }
                    target = next;
                    waited.pause([]).await;
                }
                // An answer or a refusal that any node can give: the node
                // that the next call asks stays.
                answer => return Ok((target, answer)),
            }
        }
    }
}

/// A request that waits for its reply. When it ends with none (the call
/// timeout, or a caller that drops the call), the next request that starts
/// asks every node, unless another request got a reply before.
struct Asking<'a, N, C> {
    inner: &'a Inner<N, C>,
    /// The node that got the last copy, when it went to one node only.
    alone: Option<NodeId>,
    /// How many replies the request got, in this wait or in another one on
    /// the same ticket ([`Speaking::replies`]).
    replies: &'a AtomicU32,
}

impl<'a, N, C> Asking<'a, N, C> {
    fn new(inner: &'a Inner<N, C>, replies: &'a AtomicU32) -> Self {
        Self {
            inner,
            alone: None,
            replies,
        }
    }

    /// The node that got the last copy alone did not answer: the next call
    /// asks the node after it first, unless another call already moved the
    /// handle on.
    fn leave_silent_node(&mut self) {
        let Some(silent) = self.alone.take() else {
            return;
        };
        let next = after(&self.inner.nodes(), silent);
        let mut first = self.inner.first_mut();
        if first.is_none_or(|node| node == silent) {
            *first = Some(next);
        }
    }

    fn answered(&self) {
        self.replies.fetch_add(1, Ordering::Relaxed);
    }
}

impl<N, C> Drop for Asking<'_, N, C> {
    fn drop(&mut self) {
        let answered = self.replies.load(Ordering::Relaxed) > 0;
        if !answered {
            self.leave_silent_node();
        }
        self.inner.silent.store(!answered, Ordering::Relaxed);
    }
}

/// A call that left for `target` and waits for its answer. When it is
/// dropped with no answer, the next call of the handle asks the node after
/// `target`, unless another call already moved the handle on. It always
/// takes its mailbox out of the handle.
struct Pending<'a, N, C> {
    inner: &'a Inner<N, C>,
    id: u64,
    /// The node that the call asked, for a call that moves the handle to
    /// the next node when it gets no answer.
    target: Option<NodeId>,
    answered: bool,
}

impl<'a, N, C> Pending<'a, N, C> {
    fn new(
        inner: &'a Inner<N, C>,
        id: u64,
        target: Option<NodeId>,
        mailbox: Mailbox<ClientAnswer>,
    ) -> Self {
        inner.waiting().insert(id, mailbox);
        Self {
            inner,
            id,
            target,
            answered: false,
        }
    }

    fn answered(&mut self) {
        self.answered = true;
    }
}

impl<N, C> Drop for Pending<'_, N, C> {
    fn drop(&mut self) {
        self.inner.waiting().remove(&self.id);
        self.inner.underway().remove(&Wanted::Call(self.id));
        let Some(target) = self.target.filter(|_| !self.answered) else {
            return;
        };
        let nodes = self.inner.nodes();
        let mut first = self.inner.first_mut();
        // Move on only from the node that this call asked: a concurrent call
        // that heard of the leader since then keeps what it heard.
        if first.is_none_or(|node| node == target) {
            *first = Some(after(&nodes, target));
        }
    }
}

/// Marks each outcome of a write, a set leader or a truncate that a client
/// hears: the simulation must reach each one.
fn mark_outcome(outcome: &Outcome) {
    match outcome {
        Outcome::Accepted { .. } => {
            probe!(reachable, "paros-journal: a client hears a write accepted");
        }
        Outcome::Duplicate { .. } => {
            probe!(reachable, "paros-journal: a client hears a write duplicate");
        }
        Outcome::Refused(_) => {
            probe!(reachable, "paros-journal: a client hears a write refused");
        }
        Outcome::Truncated(_) => {
            probe!(reachable, "paros-journal: a client hears a write truncated");
        }
        Outcome::Leader(view) => {
            probe!(reachable, "paros-journal: a client hears a set leader won");
            if view.leader.is_none() {
                probe!(reachable, "paros-journal: a client hears a release won");
            }
        }
        Outcome::LeaderRefused(_) => {
            probe!(
                reachable,
                "paros-journal: a client hears a set leader refused"
            );
        }
        Outcome::Trimmed(_) => {
            probe!(
                reachable,
                "paros-journal: a client hears a truncate applied"
            );
        }
        Outcome::TruncateRefused(_) => {
            probe!(
                reachable,
                "paros-journal: a client hears a truncate refused"
            );
        }
        // A reply never carries these: a copy of a request gets the outcome
        // of its first run, and a stale one gets no reply
        // (`paros_consensus::contract::reply::Reply`). The handle takes
        // either as an outcome that does not fit the call.
        Outcome::Repeat(_) | Outcome::Stale => {}
    }
}

/// A request in flight under a pseudonym of the handle: it takes an idle
/// pseudonym (or draws a new one) and its next id, and waits for the reply
/// in a mailbox. When it ends, however it ends, the pseudonym goes back
/// with the next id, and the mailbox leaves the handle. A copy of the
/// request that is still in flight then is older than the next request of
/// the pseudonym: if it runs after it, the client table drops it.
struct Speaking<N, C> {
    inner: Arc<Inner<N, C>>,
    client: ClientId,
    id: RequestId,
    mailbox: Mailbox<Heard>,
    /// The number of the last copy of the request that left, over every
    /// wait of its ticket. A request after silence counts from 1: its first
    /// copy is copy 2.
    copies: AtomicU32,
    /// How many replies the waits of the ticket got. Each reply wakes one
    /// wait only. So a wait that ends with none is no silence of the journal
    /// once another wait got one ([`Asking`]), and no silence of a batcher
    /// when the reply came after its copy left ([`Speaking::heard_nothing`]).
    replies: AtomicU32,
}

impl<N, C: Clock> Speaking<N, C> {
    /// A copy to `batcher` had no reply in `wait`: the batcher is silent.
    /// A wait shorter than half a re-send period (the rest of a call) says
    /// nothing about the batcher. `replies` is the count of
    /// [`Speaking::replies`] when the copy left: a reply that another wait
    /// got since then can be the reply of this batcher.
    fn heard_nothing(&self, batcher: Address, wait: Duration, replies: u32) {
        let inner = &self.inner;
        if wait >= inner.config.tunables.resend / 2
            && self.replies.load(Ordering::Relaxed) == replies
        {
            let now = inner.clock.now();
            inner.silent_batchers().insert(batcher, now);
        }
    }
}

impl<N, C> Speaking<N, C> {
    /// The reply that came after an earlier wait of the ticket ended, if
    /// any: the request needs no other copy.
    fn stored_reply(&self) -> Option<Outcome> {
        let Heard::Reply(outcome) = self.mailbox.try_take()? else {
            return None;
        };
        self.replies.fetch_add(1, Ordering::Relaxed);
        mark_outcome(&outcome);
        Some(outcome)
    }

    fn new(inner: &Arc<Inner<N, C>>) -> Self {
        let pseudonym = inner.idle().pop().unwrap_or_else(|| Pseudonym {
            // Zero is no client: the client table passes such a request by.
            client: ClientId(inner.draw().max(1)),
            next: RequestId(0),
        });
        let mailbox = Mailbox::new();
        inner
            .requests()
            .insert((pseudonym.client, pseudonym.next), mailbox.clone());
        Self {
            inner: Arc::clone(inner),
            client: pseudonym.client,
            id: pseudonym.next,
            mailbox,
            copies: AtomicU32::new(0),
            replies: AtomicU32::new(0),
        }
    }

    /// The request of `op` under this pseudonym and id, with its reply to
    /// `me`.
    fn request(&self, op: Op, me: &Address) -> Request {
        Request {
            client: self.client,
            id: self.id,
            reply_to: me.to_client(),
            op,
        }
    }
}

impl<N, C> Drop for Speaking<N, C> {
    fn drop(&mut self) {
        self.inner.requests().remove(&(self.client, self.id));
        let held = Wanted::Request(self.client, self.id);
        self.inner.underway().remove(&held);
        self.inner.idle().push(Pseudonym {
            client: self.client,
            next: RequestId(self.id.0 + 1),
        });
    }
}

/// A request that its caller can wait for again after
/// [`CallError::Unknown`] ([`Handle::append_ticket`]). Clone it to keep it
/// beside a wait that may be dropped: its client of the client table goes
/// back to the handle when the last clone drops. Wait on one clone at a
/// time: a reply wakes one wait only, and another wait that runs then may
/// wait until a later copy is answered, or end [`CallError::Unknown`].
pub struct Ticket<N, C> {
    handle: Handle<N, C>,
    held: Arc<Held<N, C>>,
}

impl<N, C> Clone for Ticket<N, C> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            held: Arc::clone(&self.held),
        }
    }
}

/// The pseudonym and the request of a ticket, with the writer and the
/// position that the write names.
struct Held<N, C> {
    speaking: Speaking<N, C>,
    request: Request,
    leader: LeaderUuid,
    seq: Seq,
}

impl<N: Network, C: Clock> Ticket<N, C> {
    /// Sends the request of the ticket, under its client and id, and waits
    /// for its outcome as [`Handle::write`] and [`Handle::append`] do.
    ///
    /// # Errors
    ///
    /// As [`Handle::write`]. After [`CallError::Unknown`], wait again.
    pub async fn wait(&self) -> Result<Written, CallError> {
        let held = &self.held;
        let outcome = self
            .handle
            .send_until_reply(&held.request, &held.speaking)
            .await?;
        written(outcome, held.leader, held.seq)
    }
}

/// The result of a write at `seq` under `leader` for its `outcome`.
fn written(outcome: Outcome, leader: LeaderUuid, seq: Seq) -> Result<Written, CallError> {
    match outcome {
        // A single writer names the position: an answer at another one is
        // not the answer to this call, and the call stays unknown. A
        // write under the unset uuid names none: the journal
        // takes it at its next position, and the answer names that
        // position.
        Outcome::Accepted { seq: at, .. } | Outcome::Duplicate { seq: at, .. }
            if at != seq && leader != LeaderUuid::UNSET =>
        {
            Err(CallError::Unknown)
        }
        Outcome::Accepted { seq, count } => Ok(Written {
            seq,
            count,
            duplicate: false,
        }),
        Outcome::Duplicate { seq, count } => Ok(Written {
            seq,
            count,
            duplicate: true,
        }),
        outcome => Err(refusal(outcome)),
    }
}

/// The page that an open read asks for, kept in the handle while the read
/// is open: the reader's `Read` carries it to the node.
struct Asked<'a, N, C> {
    inner: &'a Inner<N, C>,
    ctx: u64,
}

impl<'a, N, C> Asked<'a, N, C> {
    fn new(inner: &'a Inner<N, C>, page: PageAsk) -> Self {
        inner.pages().insert(page.ctx, page);
        Self {
            inner,
            ctx: page.ctx,
        }
    }
}

impl<N, C> Drop for Asked<'_, N, C> {
    fn drop(&mut self) {
        self.inner.pages().remove(&self.ctx);
    }
}

/// One try of a read: an open read at one node, under its own token. A late
/// answer to a try that ended finds no call, and is dropped.
struct Try<'a, N, C> {
    target: NodeId,
    mailbox: Mailbox<ClientAnswer>,
    pending: Pending<'a, N, C>,
    _asked: Asked<'a, N, C>,
}

impl<'a, N: Network, C: Clock> Try<'a, N, C> {
    /// Opens a read at `target` in the reader of the handle.
    fn open(inner: &'a Inner<N, C>, target: NodeId, from: Seq, max: usize) -> Self {
        // The reader drops its expired reads on its ticks: a handle whose
        // reads end inside one tick ticks it here.
        inner.tick_reader();
        loop {
            let id = inner.next_id.fetch_add(1, Ordering::Relaxed);
            // The mailbox and the page wait before the read opens: the
            // receiver may send its `Read` and take its answer at once.
            let mailbox = Mailbox::new();
            let opened = Self {
                target,
                pending: Pending::new(inner, id, None, mailbox.clone()),
                _asked: Asked::new(inner, PageAsk { ctx: id, from, max }),
                mailbox,
            };
            // A read of a call that wrapped the ids round may still hold
            // this token: then the next one.
            if inner.reader().0.read(id, target, None) != ReadOpen::TokenInUse {
                return opened;
            }
        }
    }
}

impl<N, C> Try<'_, N, C> {
    /// The id of its answer.
    fn id(&self) -> u64 {
        self.pending.id
    }
}

/// Waits for the first answer to one of `tries`, and names the try.
async fn any_answer<N, C>(tries: &[Try<'_, N, C>]) -> (usize, ClientAnswer) {
    std::future::poll_fn(|cx| {
        for (at, open) in tries.iter().enumerate() {
            if let Poll::Ready(answer) = open.mailbox.poll_take(cx) {
                return Poll::Ready((at, answer));
            }
        }
        Poll::Pending
    })
    .await
}

/// Where a read starts, and where the next call starts after it: at the node
/// that served, or, when none did, one node further. So every node gets its
/// turn, also when all the members that the handle heard of are lost.
/// Another call that moved the handle since the start keeps what it heard.
struct ReadStart<'a, N, C> {
    inner: &'a Inner<N, C>,
    /// The first node of the handle when the read started.
    heard: Option<NodeId>,
    /// The node that the read asks first.
    at: NodeId,
    served: Option<NodeId>,
}

impl<'a, N, C> ReadStart<'a, N, C> {
    fn new(inner: &'a Inner<N, C>) -> Self {
        // A hint may name no node of the journal: then the first node.
        let heard = inner.first();
        let at = heard
            .filter(|node| inner.knows(*node))
            .unwrap_or_else(|| inner.nodes()[0]);
        Self {
            inner,
            heard,
            at,
            served: None,
        }
    }
}

impl<N, C> Drop for ReadStart<'_, N, C> {
    fn drop(&mut self) {
        let next = self
            .served
            .unwrap_or_else(|| after(&self.inner.nodes(), self.at));
        let mut first = self.inner.first_mut();
        if *first == self.heard {
            *first = Some(next);
        }
    }
}

/// The nodes that one read asked since the reader of the handle reads on its
/// basis.
struct Asks {
    nodes: BTreeSet<NodeId>,
    basis: Option<Ballot>,
    /// Which configuration gives the next node ([`Inner::next_reader`]).
    turn: usize,
}

impl Asks {
    fn on(basis: Option<Ballot>) -> Self {
        Self {
            nodes: BTreeSet::new(),
            basis,
            turn: 0,
        }
    }

    fn any(&self) -> bool {
        !self.nodes.is_empty()
    }

    fn ask(&mut self, node: NodeId) {
        self.nodes.insert(node);
        self.turn += 1;
    }
}

/// Where a copy of a request goes, when the journal has no batcher.
#[derive(Clone, Copy, Debug)]
enum To {
    /// To this node.
    One(NodeId),
    /// To every node of the journal at once.
    Every,
}

/// The silence of one call since it began: a call ends after a time with no
/// progress ([`Silence`]).
struct Waited<'a, N, C> {
    inner: &'a Inner<N, C>,
    silence: Silence,
}

impl<'a, N: Network, C: Clock> Waited<'a, N, C> {
    fn new(inner: &'a Inner<N, C>) -> Self {
        Self {
            inner,
            silence: Silence::new(inner.clock.now()),
        }
    }

    /// The silence now, for a call that waits for `held`.
    fn silence(&mut self, held: impl IntoIterator<Item = Wanted>) -> Duration {
        let inner = self.inner;
        let (now, tunables) = (inner.clock.now(), &inner.config.tunables);
        let told = {
            let underway = inner.underway();
            let mut said = held.into_iter().filter_map(|held| underway.get(&held));
            said.any(|at| now.saturating_sub(*at) < tunables.resend)
        };
        self.silence.at(now, told, inner.moving(), tunables)
    }

    /// How long to wait before the next look ([`Silence::next_look`]).
    fn next_look(&self, due: Duration) -> Duration {
        self.silence.next_look(due, &self.inner.config.tunables)
    }

    /// Waits one tick, or less when the call for `held` ends first.
    async fn pause(&mut self, held: impl IntoIterator<Item = Wanted>) {
        self.silence(held);
        let wait = self.next_look(self.inner.config.tunables.call_timeout);
        self.inner.clock.sleep(wait).await;
    }
}

impl<N: Network, C: Clock> Receiver<N, C> {
    /// Hands each answer that reaches the handle to its call, until the
    /// network of the handle stops.
    ///
    /// # Errors
    ///
    /// The error of the network.
    pub async fn run(self) -> io::Error {
        loop {
            match self.inner.network.receive().await {
                Ok(packet) => {
                    self.inner.deliver(packet);
                    self.inner.pump_reader().await;
                }
                Err(error) => return error,
            }
        }
    }
}

impl<N: Network, C: Clock> Inner<N, C> {
    /// Sends what the reader released: each `PreRead` and `Read` to its
    /// node, a `Read` with the page that each of its reads asks for.
    async fn pump_reader(&self) {
        let sent = self.reader().0.take_messages();
        for (to, message) in sent {
            let Some(address) = self.address(to) else {
                continue;
            };
            let pages = match &message {
                Message::Read { ctxs, .. } => {
                    let asked = self.pages();
                    ctxs.iter()
                        .filter_map(|ctx| asked.get(ctx).copied())
                        .collect()
                }
                _ => Vec::new(),
            };
            let packet = Packet::Read {
                reply_to: self.me.clone(),
                message,
                pages,
            };
            let _ = self.network.send(&address, packet).await;
        }
    }

    /// The links of the handle that carry data now: those with the nodes, the batchers and the unbatchers.
    fn moving(&self) -> Vec<(Address, Moving)> {
        let config = &self.config;
        let batchers = (0..config.batchers.len()).map(Role::Batcher);
        let unbatchers = (0..config.unbatchers.len()).map(Role::Unbatcher);
        let helpers = batchers.chain(unbatchers);
        let helpers = helpers.filter_map(|role| Some(config.place(role)?.address));
        let tasks = self.addresses().into_iter().chain(helpers);
        tasks
            .filter_map(|address| {
                let link = self.network.moving(&address)?;
                Some((address, link))
            })
            .collect()
    }

    /// Ticks the reader once for each tick of the journal that passed since
    /// its last tick: the calls that wait on reads share one clock.
    fn tick_reader(&self) {
        let tick = self.config.tunables.tick;
        let now = self.clock.now();
        let moving = self.moving();
        let mut reader = self.reader();
        if now.saturating_sub(reader.1) < tick {
            return;
        }
        let window = self.config.tunables.reader_window();
        if !reader.2.pace(moving, window).counts() {
            reader.1 = now;
            return;
        }
        // A handle that slept long ticks a window of the reader at most: past
        // it, every read of the reader has expired.
        for _ in 0..=self.config.tunables.reader_window() {
            if now.saturating_sub(reader.1) < tick {
                break;
            }
            reader.0.tick();
            reader.1 += tick;
        }
        if now.saturating_sub(reader.1) >= tick {
            reader.1 = now;
        }
    }

    /// Sends `call` to the task at `address` alone, and waits for its
    /// answer until the call timeout. Unlike a call to the leader, a call
    /// to one task moves nothing: the next call asks the node that it would
    /// have asked. A node that holds as many calls as it keeps answers
    /// [`ClientAnswer::Busy`] and did not take the call: the handle sends
    /// it again under a new id after a tick, until the call timeout.
    async fn ask_address(
        &self,
        address: &Address,
        call: ClientCall,
    ) -> Result<ClientAnswer, CallError> {
        let tunables = self.config.tunables;
        let limit = tunables.call_timeout;
        let mut waited = Waited::new(self);
        loop {
            if waited.silence([]) >= limit {
                return Err(CallError::Unknown);
            }
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let mailbox = Mailbox::new();
            // The guard takes the mailbox out of the handle however the
            // call ends.
            let _pending = Pending::new(self, id, None, mailbox.clone());
            let packet = Packet::Call {
                reply_to: self.me.clone(),
                id,
                call: call.clone(),
            };
            let _ = self.network.send(address, packet).await;
            loop {
                let due = waited.silence([Wanted::Call(id)]) >= limit;
                let wait = waited.next_look(limit);
                match first(mailbox.take(), self.clock.sleep(wait)).await {
                    First::Left(ClientAnswer::Busy) => break,
                    First::Left(answer) => return Ok(answer),
                    First::Right(()) if due => return Err(CallError::Unknown),
                    First::Right(()) => {}
                }
            }
            self.clock.sleep(tunables.tick).await;
        }
    }
}

impl<N, C: Clock> Inner<N, C> {
    /// Hands `packet` to the call, the request or the reader that waits for
    /// it. Only answers, replies, refused requests, the answers of nodes to
    /// the reader and the feedback of the matchmakers
    /// ([`ask_matchmakers`]) come to a handle; anything else is not for it.
    fn deliver(&self, packet: Packet) {
        match packet {
            Packet::Answer { id, answer } => {
                if let Some(mailbox) = self.waiting().get(&id) {
                    mailbox.put(answer);
                }
            }
            Packet::Reply(reply) => {
                if let Some(mailbox) = self.requests().get(&(reply.client, reply.id)) {
                    // A reply ends the request: it goes in front of a
                    // refusal that still waits there.
                    mailbox.put_over(Heard::Reply(reply.outcome));
                }
            }
            // An answer of a node to the reader: a `PreReadAck` or a
            // `ReadRefused`.
            Packet::Peer { message, .. } => {
                if let Some(config) = message.config() {
                    self.book().learn(config);
                }
                self.reader().0.step(message);
            }
            Packet::Feedback { feedback, .. } => {
                learn_members(&mut self.book(), &feedback);
                self.hear_members(&feedback);
            }
            Packet::NotLeader {
                from,
                hint,
                at,
                requests,
            } => {
                if let (Some(hint), Some(at)) = (hint, at) {
                    self.book().admit(hint, at);
                }
                let waiting = self.requests();
                for request in requests {
                    if let Some(mailbox) = waiting.get(&(request.client, request.id)) {
                        mailbox.put(Heard::NotLeader { from, hint });
                    }
                }
            }
            Packet::Underway {
                requests,
                mut calls,
                rounds,
                basis,
            } => {
                {
                    let reader = &mut self.reader().0;
                    let of_round = |round: &u64| reader.round_reads(*round);
                    calls.extend(rounds.iter().filter_map(of_round).flatten());
                    if basis {
                        calls.extend(reader.waiting_reads());
                    }
                    reader.renew(&calls);
                }
                let now = self.clock.now();
                let requests = {
                    let waiting = self.requests();
                    let mut requests = requests;
                    requests.retain(|request| waiting.contains_key(request));
                    requests
                };
                let calls = {
                    let waiting = self.waiting();
                    let mut calls = calls;
                    calls.retain(|call| waiting.contains_key(call));
                    calls
                };
                let requests = requests
                    .into_iter()
                    .map(|(client, id)| Wanted::Request(client, id));
                let held = requests.chain(calls.into_iter().map(Wanted::Call));
                self.underway().extend(held.map(|held| (held, now)));
            }
            _ => {}
        }
    }
}

impl<N, C> Inner<N, C> {
    fn underway(&self) -> std::sync::MutexGuard<'_, BTreeMap<Wanted, Duration>> {
        let underway = self.underway.lock();
        underway.unwrap_or_else(PoisonError::into_inner)
    }

    fn waiting(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, Mailbox<ClientAnswer>>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn first(&self) -> Option<NodeId> {
        *self.first_mut()
    }

    fn reader(&self) -> std::sync::MutexGuard<'_, (Reader, Duration, Links<Address>)> {
        self.reader.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn pages(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, PageAsk>> {
        self.pages.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next call asks `node` first: a node that did not lead named it,
    /// or it comes after one.
    fn move_first(&self, node: NodeId) {
        *self.first_mut() = Some(node);
    }

    fn requests(
        &self,
    ) -> std::sync::MutexGuard<'_, BTreeMap<(ClientId, RequestId), Mailbox<Heard>>> {
        self.requests.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn idle(&self) -> std::sync::MutexGuard<'_, Vec<Pseudonym>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next value of the generator of the handle (splitmix64).
    fn draw(&self) -> u64 {
        let mut state = self.draws.lock().unwrap_or_else(PoisonError::into_inner);
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// The batcher for the next copy of a request: one drawn at random
    /// (Compartmentalized Paxos §4.1) among the ones that are not silent. A
    /// batcher is silent for [`SILENT_RESENDS`] re-send periods after a copy
    /// with no reply ([`Speaking::heard_nothing`]). The silence can also come
    /// from the tasks after it, so when every batcher is silent, the handle
    /// draws among all of them.
    fn batcher(&self, now: Duration) -> Address {
        let count = self.config.batchers.len();
        let places = (0..count).filter_map(|index| self.config.place(Role::Batcher(index)));
        let mut all: Vec<Address> = places.map(|place| place.address).collect();
        let mut silent = self.silent_batchers();
        let lasts = self.config.tunables.resend * SILENT_RESENDS;
        silent.retain(|_, since| now.saturating_sub(*since) < lasts);
        if all.iter().any(|one| !silent.contains_key(one)) {
            all.retain(|one| !silent.contains_key(one));
        }
        if all.len() < count {
            probe!(
                reachable,
                "paros-journal: a client passes over a silent batcher"
            );
        }
        let drawn = self.draw() % u64::try_from(all.len()).unwrap_or(u64::MAX);
        all.swap_remove(usize::try_from(drawn).unwrap_or(0))
    }

    fn silent_batchers(&self) -> std::sync::MutexGuard<'_, BTreeMap<Address, Duration>> {
        let silent = self.silent_batchers.lock();
        silent.unwrap_or_else(PoisonError::into_inner)
    }

    fn first_mut(&self) -> std::sync::MutexGuard<'_, Option<NodeId>> {
        self.first.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn named(&self) -> std::sync::MutexGuard<'_, Named> {
        self.named.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn book(&self) -> std::sync::MutexGuard<'_, AddressBook> {
        self.book.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whom the handle asks where the members are
    /// ([`AddressBook::guides`]).
    fn guides(&self) -> Vec<Address> {
        self.book().guides()
    }

    /// Every node that the handle knows, in id order.
    fn nodes(&self) -> Vec<NodeId> {
        self.book().nodes().keys().copied().collect()
    }

    /// The ballot and the members of the configuration that the reader reads
    /// on.
    fn basis(&self) -> Option<MembersAt> {
        let reader = self.reader();
        let basis = reader.0.basis()?;
        Some((basis.since, basis.config().members().to_vec()))
    }

    /// The node that a read asks after `target`: in turn a member of the
    /// configuration that the reader reads on, of the newest reconfiguration
    /// and of the newest registration that a matchmaker named, then any other
    /// node, each in id order after `target`, and only a node that is not in
    /// `asked`. After every node, the round starts again.
    ///
    /// None of the three is enough alone: the members of the one that the
    /// reader reads on may all be lost, a reconfiguration may never have won
    /// or a later one replaced it, and a late campaign can register an old
    /// configuration. A handle that heard of none takes the first
    /// configuration.
    ///
    /// A read asked on an old basis waits for answers of old members, so a
    /// healthy node gives it no page. Once the reader learns a new basis,
    /// the read may ask each node again, a member of the new basis first.
    fn next_reader(&self, target: NodeId, asked: &mut Asks) -> NodeId {
        let (basis, read_on) = self.basis().unzip();
        if basis != asked.basis {
            asked.basis = basis;
            asked.nodes.clear();
            asked.turn = 0;
        }
        let nodes = self.nodes();
        if nodes.iter().all(|node| asked.nodes.contains(node)) {
            asked.nodes.clear();
            asked.nodes.insert(target);
        }
        let named = self.named().clone();
        let mut lists: Vec<Vec<NodeId>> = Vec::new();
        let heard = [named.reconfigured, named.registered];
        for members in read_on
            .into_iter()
            .chain(heard.into_iter().flatten().map(|(_, members)| members))
        {
            if !lists.contains(&members) {
                lists.push(members);
            }
        }
        if lists.is_empty() {
            lists.push(self.config.members.clone());
        }
        let turn = asked.turn % lists.len();
        lists.rotate_left(turn);
        let start = nodes.partition_point(|node| *node <= target);
        let (before, behind) = nodes.split_at(start);
        let fresh = || {
            behind
                .iter()
                .chain(before)
                .copied()
                .filter(|node| !asked.nodes.contains(node))
        };
        lists
            .iter()
            .find_map(|members| fresh().find(|node| members.contains(node)))
            .or_else(|| fresh().next())
            .unwrap_or(target)
    }

    /// Keeps the newest reconfiguration and the newest registration that
    /// the matchmakers named, each by its ballot.
    fn hear_members(&self, feedback: &Feedback) {
        let Feedback::Matchmaker(feedback) = feedback else {
            return;
        };
        let mut named = self.named();
        let keep = |held: &mut Option<MembersAt>, heard: &Option<(Ballot, AcceptorConfig)>| {
            if let Some((ballot, config)) = heard
                && held.as_ref().is_none_or(|(since, _)| since < ballot)
            {
                *held = Some((*ballot, config.members().to_vec()));
            }
        };
        keep(&mut named.reconfigured, &feedback.reconfigured);
        keep(&mut named.registered, &feedback.registered);
    }

    /// Whether the handle knows where `node` is.
    fn knows(&self, node: NodeId) -> bool {
        self.book().knows(node)
    }

    /// Where `node` is, if the handle knows it.
    fn address(&self, node: NodeId) -> Option<Address> {
        self.book().get(node)
    }

    /// The address of every node that the handle knows.
    fn addresses(&self) -> Vec<Address> {
        self.book().nodes().values().cloned().collect()
    }
}

/// The refusal that the outcome of a request names.
fn refusal(outcome: Outcome) -> CallError {
    match outcome {
        Outcome::Refused(view) => CallError::Refused(view),
        Outcome::Truncated(view) => CallError::Truncated(view),
        Outcome::LeaderRefused(view) => CallError::LeaderRefused(view),
        Outcome::TruncateRefused(view) => CallError::TruncateRefused(view),
        outcome => CallError::Unfit(outcome),
    }
}

/// The handle is a journal for the libraries above one
/// (`paros_journal_port::Journal`): paros-replicated-state-machine, and the election of paros-client. A
/// refusal keeps its view; an answer that does not fit the call, and the
/// refusals of the calls of an operator, which the four calls never get, are
/// `Unexpected`.
///
/// A write under a leader uuid that lands at another position than the one
/// it names answers `Unknown`; a write under the unset uuid
/// takes the position that the journal gives it.
impl<N: Network, C: Clock> paros_journal_port::Journal for Handle<N, C> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, paros_journal_port::CallError> {
        Handle::write(self, leader, seq, records)
            .await
            .map_err(|error| to_port(&error))
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, paros_journal_port::CallError> {
        Handle::read(self, from, max)
            .await
            .map_err(|error| to_port(&error))
    }

    async fn set_leader(
        &self,
        new: Option<LeaderUuid>,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, paros_journal_port::CallError> {
        Handle::set_leader(self, new, old)
            .await
            .map_err(|error| to_port(&error))
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, paros_journal_port::CallError> {
        Handle::truncate(self, leader, up_to, seen)
            .await
            .map_err(|error| to_port(&error))
    }
}

/// The error of one of the four calls, as the trait of the four calls
/// names it.
fn to_port(error: &CallError) -> paros_journal_port::CallError {
    use paros_journal_port::CallError as Port;
    match error {
        CallError::Refused(view) => Port::Refused(*view),
        CallError::Truncated(view) => Port::Truncated(*view),
        CallError::LeaderRefused(view) => Port::LeaderRefused(*view),
        CallError::TruncateRefused(view) => Port::TruncateRefused(*view),
        CallError::TooLarge => Port::TooLarge,
        CallError::Unknown => Port::Unknown,
        CallError::ChangeRefused(_)
        | CallError::RetireWaits(_)
        | CallError::Unexpected(_)
        | CallError::Unfit(_) => Port::Unexpected,
    }
}

/// Whether `ids` names only members of `pool`, and no more of them than
/// the pool holds: such a list fits the frame of a call. The handle
/// refuses any other list before it sends, as a node would refuse it.
fn inside<K: Ord, V>(ids: &[K], pool: &std::collections::BTreeMap<K, V>) -> bool {
    ids.len() <= pool.len() && ids.iter().all(|id| pool.contains_key(id))
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Waker};

    use paros_consensus::Slot;
    use paros_consensus::contract::message::ReadAt;
    use paros_consensus::journal::JournalId;
    use paros_consensus::membership::{MatchmakerId, MatchmakerSet, QuorumSystem};
    use paros_consensus::quorum_read::ReadBasis;

    use super::*;
    use crate::config::Place;
    use crate::task::tests::feedback_naming_node_9;

    /// A network that records where each packet goes and delivers nothing. Its
    /// links carry data for as many looks as its number says.
    #[derive(Default)]
    struct Silent(Mutex<Vec<Address>>, Mutex<u32>);

    impl Network for Silent {
        fn send(&self, to: &Address, _packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.0.lock().unwrap().push(to.clone());
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<Moving> {
            let mut left = self.1.lock().unwrap();
            *left = left.checked_sub(1)?;
            Some(Moving {
                carried: 1,
                most: 1 << 20,
            })
        }

        fn is_dead(&self, _address: &Address) -> bool {
            false
        }
    }

    /// A network where node 1 answers `NotLeader` with no hint at once to each call and
    /// the other nodes stay silent.
    struct Refusing {
        sent: Mutex<Vec<Address>>,
        answers: Mutex<Option<Arc<Inner<Refusing, Hands>>>>,
    }

    impl Network for Refusing {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.sent.lock().unwrap().push(to.clone());
            if let (Packet::Call { id, .. }, "node-1") = (&packet, to.0.as_str())
                && let Some(inner) = self.answers.lock().unwrap().as_ref()
                && let Some(mailbox) = inner.waiting().get(id)
            {
                mailbox.put(ClientAnswer::NotLeader(None, None));
            }
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }

        fn is_dead(&self, _address: &Address) -> bool {
            false
        }
    }

    /// A clock that each sleep moves on by its length, or that only the test
    /// moves.
    #[derive(Default)]
    struct Hands {
        moves: bool,
        now: Mutex<Duration>,
    }

    impl Clock for Hands {
        fn now(&self) -> Duration {
            *self.now.lock().unwrap()
        }

        async fn sleep(&self, duration: Duration) {
            let end = self.now() + duration;
            std::future::poll_fn(|_| {
                let mut now = self.now.lock().unwrap();
                if self.moves {
                    *now = end.max(*now);
                }
                if *now >= end {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
        }
    }

    /// Draws the lowest value: the ids of the tests count from zero.
    struct Zero;

    impl Random for Zero {
        fn between(&self, low: u64, _high: u64) -> u64 {
            low
        }
    }

    fn handle(moves: bool) -> (Handle<Silent, Hands>, Receiver<Silent, Hands>) {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [(MatchmakerId(0), Address::from("matchmaker-0"))];
        let config = JournalConfig::new(JournalId(7), nodes, matchmakers);
        Handle::new(
            config,
            Address::from("client"),
            Silent::default(),
            Hands {
                moves,
                ..Hands::default()
            },
            &Zero,
        )
    }

    /// Polls `future` one time.
    fn poll_once<F: Future>(future: F) -> Poll<F::Output> {
        let mut future = pin!(future);
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    }

    /// Whether `to` is a matchmaker or the controller: a handle that hears no
    /// node asks them where the members are.
    fn is_guide(to: &Address) -> bool {
        to.0.starts_with("matchmaker-") || to.0 == "controller"
    }

    /// Where each packet to a node went.
    fn sent(handle: &Handle<Silent, Hands>) -> Vec<String> {
        handle
            .inner
            .network
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|to| !is_guide(to))
            .map(|a| a.0.clone())
            .collect()
    }

    #[test]
    fn a_change_outside_the_pool_is_refused_before_it_leaves() {
        let (handle, _receiver) = handle(true);
        let refused = CallError::ChangeRefused(ChangeRefusal::UnknownMember);
        for members in [vec![NodeId(4)], vec![NodeId(1); 4]] {
            let answer = poll_once(handle.reconfigure(Ballot::zero(), members));
            assert_eq!(answer, Poll::Ready(Err(refused.clone())));
        }
        for matchmakers in [vec![MatchmakerId(1)], vec![MatchmakerId(0); 2]] {
            let generation = MatchmakerGeneration(0);
            let answer = poll_once(handle.hand_over_matchmakers(generation, matchmakers));
            assert_eq!(answer, Poll::Ready(Err(refused.clone())));
        }
        assert!(sent(&handle).is_empty(), "nothing left the handle");
        // A list inside the pool leaves.
        let answer = poll_once(handle.reconfigure(Ballot::zero(), vec![NodeId(1), NodeId(2)]));
        assert!(matches!(answer, Poll::Ready(Err(CallError::Unknown))));
        assert_eq!(sent(&handle), ["node-1"]);
    }

    #[test]
    fn the_handle_is_a_journal_for_the_libraries_above() {
        use paros_journal_port::{CallError as Port, Journal};
        let reading = path(0, Box::new(|_, _| None));
        let answer = poll_once(Journal::read(&reading, Seq(0), 1));
        assert_eq!(answer, Poll::Ready(Err(Port::Unknown)));
        close(&reading);
        let (handle, _receiver) = handle(true);
        let too_large = vec![Value::from(vec![0_u8; 1]); 1025];
        let answer = poll_once(Journal::write(&handle, LeaderUuid(1), Seq(0), too_large));
        assert_eq!(answer, Poll::Ready(Err(Port::TooLarge)));
        // The four calls never get a refusal of the calls of an operator.
        let view = JournalView {
            leader: None,
            next_seq: Seq(0),
            first_seq: Seq(0),
        };
        assert_eq!(to_port(&CallError::Refused(view)), Port::Refused(view));
        assert_eq!(
            to_port(&CallError::ChangeRefused(ChangeRefusal::UnknownMember)),
            Port::Unexpected
        );
        assert_eq!(
            to_port(&CallError::Unexpected(ClientAnswer::NotServed)),
            Port::Unexpected
        );
    }

    #[test]
    fn a_call_with_no_answer_moves_the_next_call_to_the_next_node() {
        let (handle, _receiver) = handle(true);
        for _ in 0..4 {
            let answer = poll_once(handle.members());
            assert!(matches!(answer, Poll::Ready(Err(CallError::Unknown))));
        }
        assert_eq!(sent(&handle), ["node-1", "node-2", "node-3", "node-1"]);
        assert!(handle.inner.waiting().is_empty(), "no mailbox is left");
    }

    #[test]
    fn a_call_waits_while_data_moves_and_ends_after_its_silence() {
        let ends_at = |looks| {
            let (handle, _receiver) = handle(true);
            *handle.inner.network.1.lock().unwrap() = looks;
            let answer = poll_once(handle.members());
            assert!(matches!(answer, Poll::Ready(Err(CallError::Unknown))));
            assert_eq!(sent(&handle), ["node-1"], "the call goes once");
            handle.inner.clock.now()
        };
        let limit = crate::config::Tunables::DEFAULT.call_timeout;
        assert_eq!(ends_at(0), limit);
        assert!(ends_at(1_000) > limit * 3, "slow is not dead");
    }

    #[test]
    fn a_call_waits_while_its_task_says_that_it_is_on_its_way() {
        let (handle, _receiver) = handle(false);
        let crate::config::Tunables {
            tick,
            call_timeout,
            resend,
            ..
        } = crate::config::Tunables::DEFAULT;
        let inner = &handle.inner;
        let mut call = pin!(handle.members());
        let mut cx = Context::from_waker(Waker::noop());
        let mut step = || {
            *inner.clock.now.lock().unwrap() += tick;
            call.as_mut().poll(&mut cx)
        };
        assert!(step().is_pending());
        let id = *inner.waiting().keys().next().expect("the call waits");
        let underway = |id| Packet::Underway {
            requests: Vec::new(),
            calls: vec![id],
            rounds: Vec::new(),
            basis: false,
        };
        while inner.clock.now() < call_timeout * 3 {
            inner.deliver(underway(id));
            assert!(step().is_pending(), "the call is on its way");
        }
        // The word for another call holds nothing, and the last one ends.
        let since = inner.clock.now();
        while step().is_pending() {
            inner.deliver(underway(id + 1));
        }
        let took = inner.clock.now().saturating_sub(since);
        assert!(took >= call_timeout && took <= call_timeout + resend + tick * 2);
    }

    #[test]
    fn a_call_that_its_caller_drops_moves_the_next_call_to_the_next_node() {
        let (handle, _receiver) = handle(false);
        assert!(poll_once(handle.members()).is_pending());
        assert!(
            handle.inner.waiting().is_empty(),
            "the dropped call took its mailbox"
        );
        assert!(poll_once(handle.members()).is_pending());
        assert_eq!(sent(&handle), ["node-1", "node-2"]);
    }

    #[test]
    fn a_call_in_flight_does_not_move_the_other_calls() {
        let (handle, _receiver) = handle(false);
        let mut call = Box::pin(handle.members());
        assert!(
            call.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        // While the call waits at node 1, a second call starts there too:
        // the first call moved nothing yet.
        assert!(poll_once(handle.members()).is_pending());
        // Another call heard that node 3 leads; the first call then ends
        // with no answer, and leaves that knowledge in place.
        *handle.inner.first_mut() = Some(NodeId(3));
        drop(call);
        assert!(poll_once(handle.members()).is_pending());
        assert_eq!(sent(&handle), ["node-1", "node-1", "node-3"]);
    }

    #[test]
    fn a_call_to_every_node_waits_for_no_silent_one() {
        let (handle, _receiver) = handle(false);
        let mut call = Box::pin(handle.members_from_any());
        let mut cx = Context::from_waker(Waker::noop());
        let says = |at: usize, answer| {
            let mailbox = handle.inner.waiting().values().nth(at).cloned();
            mailbox.expect("a call").put(answer);
        };
        assert!(call.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sent(&handle), ["node-1", "node-2", "node-3"]);
        // Node 1 is silent. Node 3 names node 2, so a second call waits there.
        says(2, ClientAnswer::NotLeader(Some(NodeId(2)), None));
        assert!(call.as_mut().poll(&mut cx).is_pending());
        // The hop waits one tick.
        *handle.inner.clock.now.lock().unwrap() += handle.inner.config.tunables.tick;
        assert!(call.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sent(&handle)[3..], ["node-2"]);
        let members = Members {
            since: Ballot::zero(),
            members: vec![NodeId(2)],
            pool: vec![NodeId(2)],
            moving: false,
            matchmakers: MatchmakerSet::new(MatchmakerGeneration(0), vec![MatchmakerId(0)]),
            addresses: BTreeMap::new(),
        };
        says(1, ClientAnswer::Members(Box::new(members.clone())));
        assert_eq!(call.as_mut().poll(&mut cx), Poll::Ready(Ok(members)));
        drop(call);
        assert!(handle.inner.waiting().is_empty(), "no mailbox is left");
        // The call that lost at node 2 does not move the handle away from it.
        assert_eq!(handle.inner.first(), Some(NodeId(2)));
    }

    #[test]
    fn a_call_to_every_node_asks_the_matchmakers_once() {
        let (handle, _receiver) = self::handle(true);
        let to_matchmakers = |handle: &Handle<Silent, Hands>| {
            let sent = handle.inner.network.0.lock().unwrap();
            sent.iter().filter(|to| is_guide(to)).count()
        };
        let answer = poll_once(handle.members());
        assert_eq!(answer, Poll::Ready(Err(CallError::Unknown)));
        let of_one = to_matchmakers(&handle);
        let answer = poll_once(handle.members_from_any());
        assert_eq!(answer, Poll::Ready(Err(CallError::Unknown)));
        assert_eq!(to_matchmakers(&handle), 2 * of_one);
    }

    #[test]
    fn a_node_that_refuses_at_once_does_not_hold_the_handle() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [(MatchmakerId(0), Address::from("matchmaker-0"))];
        let config = JournalConfig::new(JournalId(7), nodes, matchmakers);
        let network = Refusing {
            sent: Mutex::new(Vec::new()),
            answers: Mutex::new(None),
        };
        // The pause after a refusal ends at once; the wait at node 2 too.
        let (handle, _receiver) = Handle::new(
            config,
            Address::from("client"),
            network,
            Hands {
                moves: true,
                ..Hands::default()
            },
            &Zero,
        );
        *handle.inner.network.answers.lock().unwrap() = Some(Arc::clone(&handle.inner));
        *handle.inner.first_mut() = Some(NodeId(1));
        for _ in 0..2 {
            let answer = poll_once(handle.members());
            assert!(matches!(answer, Poll::Ready(Err(CallError::Unknown))));
        }
        let sent: Vec<String> = handle
            .inner
            .network
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter(|to| !is_guide(to))
            .map(|a| a.0.clone())
            .collect();
        // Node 1 refuses, node 2 is silent: the next call asks node 3.
        assert_eq!(sent, ["node-1", "node-2", "node-3"]);
        *handle.inner.network.answers.lock().unwrap() = None;
    }

    /// What a [`Path`] network sends back for a packet that leaves the
    /// handle, if anything.
    type Respond = Box<dyn Fn(&Address, &Packet) -> Option<Packet>>;

    /// A network of the request path: it records each packet that leaves
    /// the handle, and hands what `respond` gives back to the handle at
    /// once.
    struct Path {
        sent: Mutex<Vec<(Address, Packet)>>,
        respond: Respond,
        /// Before each answer, a late refusal of a node that got no copy.
        noise: std::sync::atomic::AtomicBool,
        handle: Mutex<Option<Arc<Inner<Path, Ticking>>>>,
    }

    impl Network for Path {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            let back = (self.respond)(to, &packet);
            let proposed = match &packet {
                Packet::Propose { requests, .. } => requests.clone(),
                _ => Vec::new(),
            };
            self.sent.lock().unwrap().push((to.clone(), packet));
            if let Some(back) = back
                && let Some(inner) = self.handle.lock().unwrap().as_ref()
            {
                if self.noise.load(std::sync::atomic::Ordering::Relaxed) && !proposed.is_empty() {
                    inner.deliver(Packet::NotLeader {
                        from: NodeId(9),
                        hint: Some(NodeId(2)),
                        at: None,
                        requests: proposed,
                    });
                }
                inner.deliver(back);
            }
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }

        fn is_dead(&self, _address: &Address) -> bool {
            false
        }
    }

    /// A clock whose sleeps end at once and move it on by their length,
    /// or do not end while it is frozen.
    #[derive(Default)]
    struct Ticking {
        now: Mutex<Duration>,
        frozen: std::sync::atomic::AtomicBool,
    }

    impl Clock for Ticking {
        fn now(&self) -> Duration {
            *self.now.lock().unwrap()
        }

        async fn sleep(&self, duration: Duration) {
            std::future::poll_fn(|_| {
                if self.frozen.load(Ordering::Relaxed) {
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            *self.now.lock().unwrap() += duration;
        }
    }

    /// A handle on a [`Path`] network, with `batchers`.
    fn path(batchers: usize, respond: Respond) -> Handle<Path, Ticking> {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [(MatchmakerId(0), Address::from("matchmaker-0"))];
        let batchers = (0..batchers).map(|b| Address(format!("batcher-{b}")));
        let config = JournalConfig::new(JournalId(7), nodes, matchmakers)
            .with_controllers([(NodeId(100), Address::from("controller"))])
            .with_batchers(batchers, []);
        let network = Path {
            sent: Mutex::new(Vec::new()),
            respond,
            noise: std::sync::atomic::AtomicBool::new(false),
            handle: Mutex::new(None),
        };
        let (handle, _receiver) = Handle::new(
            config,
            Address::from("client"),
            network,
            Ticking::default(),
            &Zero,
        );
        *handle.inner.network.handle.lock().unwrap() = Some(Arc::clone(&handle.inner));
        handle
    }

    /// Where each packet to a node or a batcher went, and the requests that
    /// it carried.
    fn trail(handle: &Handle<Path, Ticking>) -> Vec<(String, Vec<(ClientId, RequestId)>)> {
        let sent = handle.inner.network.sent.lock().unwrap();
        sent.iter()
            .filter(|(to, _)| !is_guide(to))
            .map(|(to, packet)| {
                let requests = match packet {
                    Packet::Propose { requests, .. } => requests.clone(),
                    Packet::Submit { request, .. } => vec![request.clone()],
                    _ => Vec::new(),
                };
                let ids = requests.iter().map(|r| (r.client, r.id)).collect();
                (to.0.clone(), ids)
            })
            .collect()
    }

    /// Breaks the cycle between the handle and its network.
    fn close(handle: &Handle<Path, Ticking>) {
        *handle.inner.network.handle.lock().unwrap() = None;
    }

    fn one_write() -> Vec<Value> {
        vec![Value::new(vec![1])]
    }

    /// The reply of the leader to each request of a batch that reaches node
    /// 1, with `outcome`.
    fn node_1_replies(outcome: Outcome) -> Respond {
        Box::new(move |to, packet| match (to.0.as_str(), packet) {
            ("node-1", Packet::Propose { requests, .. }) => {
                let request = &requests[0];
                Some(Packet::Reply(paros_consensus::contract::reply::Reply {
                    client: request.client,
                    id: request.id,
                    reply_to: request.reply_to.clone(),
                    slot: paros_consensus::Slot(0),
                    outcome: outcome.clone(),
                }))
            }
            _ => None,
        })
    }

    #[test]
    fn a_reply_goes_in_front_of_a_stale_refusal_that_waits() {
        let handle = path(
            0,
            node_1_replies(Outcome::Accepted {
                seq: Seq(0),
                count: 1,
            }),
        );
        handle
            .inner
            .network
            .noise
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let answer = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        let to: Vec<String> = trail(&handle).into_iter().map(|(to, _)| to).collect();
        assert_eq!(to, ["node-1"], "one copy: the reply ended the request");
        close(&handle);
    }

    #[test]
    fn a_request_with_no_reply_asks_every_node_until_its_deadline() {
        let handle = path(0, Box::new(|_, _| None));
        let answer = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
        assert_eq!(answer, Poll::Ready(Err(CallError::Unknown)));
        let trail = trail(&handle);
        // A copy each 500 ms over the 3 s of the call: the first to the
        // node it believes leads, each next one to every node at once.
        let to: Vec<&str> = trail.iter().map(|(to, _)| to.as_str()).collect();
        let mut expected = vec!["node-1"];
        for _ in 0..5 {
            expected.extend(["node-1", "node-2", "node-3"]);
        }
        assert_eq!(to, expected);
        let first = trail[0].1.clone();
        assert_eq!(first.len(), 1);
        assert!(first[0].0.is_set(), "a request names its client");
        assert!(trail.iter().all(|(_, ids)| *ids == first), "{trail:?}");
        // The pseudonym is free again, at its next id.
        let idle = handle.inner.idle().clone();
        assert_eq!(idle.len(), 1);
        assert_eq!(
            (idle[0].client, idle[0].next.0),
            (first[0].0, first[0].1.0 + 1)
        );
        assert!(handle.inner.requests().is_empty(), "no mailbox is left");
        close(&handle);
    }

    /// The batchers answer the copies of a request that `answers` takes.
    fn copies_get_replies(answers: impl Fn(u32) -> bool + Send + Sync + 'static) -> Respond {
        let batcher = batchers_reply(&[]);
        Box::new(move |to, packet| match packet {
            Packet::Submit { copy, .. } if !answers(*copy) => None,
            _ => batcher(to, packet),
        })
    }

    /// Every batcher but the ones of `down` answers.
    fn batchers_reply(down: &'static [&'static str]) -> Respond {
        Box::new(move |to, packet| match packet {
            Packet::Submit { request, .. } if !down.contains(&to.0.as_str()) => {
                Some(Packet::Reply(paros_consensus::contract::reply::Reply {
                    client: request.client,
                    id: request.id,
                    reply_to: request.reply_to.clone(),
                    slot: paros_consensus::Slot(0),
                    outcome: Outcome::Accepted {
                        seq: Seq(0),
                        count: 1,
                    },
                }))
            }
            _ => None,
        })
    }

    /// Writes `count` times, and returns how many copies went to `batcher`.
    fn copies_to(handle: &Handle<Path, Ticking>, batcher: &str, count: usize) -> usize {
        handle.inner.network.sent.lock().unwrap().clear();
        for _ in 0..count {
            let answer = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
            assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        }
        trail(handle).iter().filter(|(to, _)| to == batcher).count()
    }

    #[test]
    fn a_silent_batcher_costs_one_copy_until_its_silence_ends() {
        let handle = path(3, batchers_reply(&["batcher-0"]));
        assert_eq!(copies_to(&handle, "batcher-0", 60), 1);
        // The silence ends, so the handle tries that batcher again, once.
        let lasts = handle.inner.config.tunables.resend * SILENT_RESENDS;
        *handle.inner.clock.now.lock().unwrap() += lasts;
        assert_eq!(copies_to(&handle, "batcher-0", 60), 1);
        close(&handle);
    }

    #[test]
    fn a_batcher_that_answers_again_gets_requests_again() {
        let handle = path(2, batchers_reply(&[]));
        handle
            .inner
            .silent_batchers()
            .insert(Address::from("batcher-0"), handle.inner.clock.now());
        assert_eq!(copies_to(&handle, "batcher-0", 60), 0);
        let lasts = handle.inner.config.tunables.resend * SILENT_RESENDS;
        *handle.inner.clock.now.lock().unwrap() += lasts;
        assert!(copies_to(&handle, "batcher-0", 60) > 10);
        close(&handle);
    }

    /// Both batchers are gone for good. The program tells the handle where a
    /// new one runs while a write waits: the write goes there, with no new
    /// call, and the silence of the old one does not count against it.
    #[test]
    fn a_write_that_waits_goes_to_the_new_place_of_a_batcher() {
        let handle = path(2, batchers_reply(&["batcher-0", "batcher-1"]));
        let program = handle.inner.config.clone();
        handle.inner.clock.frozen.store(true, Ordering::Relaxed);
        let mut write = pin!(handle.write(LeaderUuid(1), Seq(0), one_write()));
        let mut context = Context::from_waker(Waker::noop());
        assert!(write.as_mut().poll(&mut context).is_pending());
        let place = Place {
            generation: 2,
            address: Address::from("batcher-new"),
        };
        assert!(program.move_task(Role::Batcher(0), place));
        handle.inner.clock.frozen.store(false, Ordering::Relaxed);
        let answer = write.as_mut().poll(&mut context);
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        let to: Vec<String> = trail(&handle).into_iter().map(|(to, _)| to).collect();
        assert_eq!(to.last().map(String::as_str), Some("batcher-new"));
        assert!(!to[1..].contains(&"batcher-0".to_owned()), "{to:?}");
        close(&handle);
    }

    #[test]
    fn a_handle_asks_each_batcher_before_it_asks_one_again() {
        let handle = path(3, Box::new(|_, _| None));
        let answer = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
        assert_eq!(answer, Poll::Ready(Err(CallError::Unknown)));
        let to: Vec<String> = trail(&handle).into_iter().map(|(to, _)| to).collect();
        assert_eq!(to.len(), 6);
        let first: BTreeSet<&String> = to[..3].iter().collect();
        assert_eq!(first.len(), 3, "each batcher gets one copy first: {to:?}");
        close(&handle);
    }

    #[test]
    fn short_calls_do_not_stay_on_one_silent_batcher() {
        let handle = path(3, Box::new(|_, _| None));
        for batcher in 0..3 {
            let now = handle.inner.clock.now();
            let batcher = Address(format!("batcher-{batcher}"));
            handle.inner.silent_batchers().insert(batcher, now);
        }
        // Each caller drops its call before the first re-send.
        handle.inner.clock.frozen.store(true, Ordering::Relaxed);
        for _ in 0..30 {
            let dropped = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
            assert!(dropped.is_pending());
        }
        let to: BTreeSet<String> = trail(&handle).into_iter().map(|(to, _)| to).collect();
        assert_eq!(to.len(), 3, "{to:?}");
        close(&handle);
    }

    #[test]
    fn a_reply_that_waits_for_a_ticket_needs_no_other_copy() {
        let handle = path(2, Box::new(|_, _| None));
        handle.inner.clock.frozen.store(true, Ordering::Relaxed);
        let ticket = handle
            .write_ticket(LeaderUuid(1), Seq(0), one_write())
            .expect("a write with a value");
        assert!(poll_once(ticket.wait()).is_pending());
        let request = &ticket.held.request;
        handle
            .inner
            .deliver(Packet::Reply(paros_consensus::contract::reply::Reply {
                client: request.client,
                id: request.id,
                reply_to: request.reply_to.clone(),
                slot: paros_consensus::Slot(0),
                outcome: Outcome::Accepted {
                    seq: Seq(0),
                    count: 1,
                },
            }));
        let answer = poll_once(ticket.wait());
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        assert_eq!(trail(&handle).len(), 1, "the first copy only");
        assert!(handle.inner.silent_batchers().is_empty());
        close(&handle);
    }

    #[test]
    fn a_reply_that_another_wait_got_is_no_silence_of_the_batcher() {
        let handle = path(3, copies_get_replies(|copy| copy > 2));
        handle.inner.clock.frozen.store(true, Ordering::Relaxed);
        let ticket = handle
            .write_ticket(LeaderUuid(1), Seq(0), one_write())
            .expect("a write with a value");
        let mut one = pin!(ticket.wait());
        let mut two = pin!(ticket.wait());
        let mut context = Context::from_waker(Waker::noop());
        assert!(one.as_mut().poll(&mut context).is_pending());
        assert!(two.as_mut().poll(&mut context).is_pending());
        let request = &ticket.held.request;
        handle
            .inner
            .deliver(Packet::Reply(paros_consensus::contract::reply::Reply {
                client: request.client,
                id: request.id,
                reply_to: request.reply_to.clone(),
                slot: paros_consensus::Slot(0),
                outcome: Outcome::Accepted {
                    seq: Seq(0),
                    count: 1,
                },
            }));
        assert!(two.as_mut().poll(&mut context).is_ready());
        // The first wait hears nothing, and sends the request again.
        handle.inner.clock.frozen.store(false, Ordering::Relaxed);
        assert!(one.as_mut().poll(&mut context).is_ready());
        assert_eq!(trail(&handle).len(), 3);
        assert!(handle.inner.silent_batchers().is_empty());
        close(&handle);
    }

    #[test]
    fn a_reply_before_a_copy_does_not_hide_the_silence_after_it() {
        let handle = path(2, copies_get_replies(|copy| copy == 1));
        let ticket = handle
            .write_ticket(LeaderUuid(1), Seq(0), one_write())
            .expect("a write with a value");
        assert!(poll_once(ticket.wait()).is_ready());
        assert!(handle.inner.silent_batchers().is_empty());
        let again = poll_once(ticket.clone().wait());
        assert_eq!(again, Poll::Ready(Err(CallError::Unknown)));
        assert_eq!(handle.inner.silent_batchers().len(), 2);
        close(&handle);
    }

    #[test]
    fn a_request_goes_to_a_batcher_when_the_journal_has_one() {
        let handle = path(2, Box::new(|_, _| None));
        let answer = poll_once(handle.truncate(LeaderUuid(1), Seq(1), Seq(1)));
        assert_eq!(answer, Poll::Ready(Err(CallError::Unknown)));
        let trail = trail(&handle);
        assert_eq!(trail.len(), 6);
        assert!(
            trail.iter().all(|(to, _)| to.starts_with("batcher-")),
            "{trail:?}"
        );
        close(&handle);
    }

    #[test]
    fn a_node_that_does_not_lead_sends_the_request_to_the_hinted_node() {
        let handle = path(
            0,
            Box::new(|to, packet| match (to.0.as_str(), packet) {
                ("node-1", Packet::Propose { requests, .. }) => Some(Packet::NotLeader {
                    from: NodeId(1),
                    hint: Some(NodeId(3)),
                    at: None,
                    requests: requests.clone(),
                }),
                ("node-3", Packet::Propose { requests, .. }) => {
                    let request = &requests[0];
                    Some(Packet::Reply(paros_consensus::contract::reply::Reply {
                        client: request.client,
                        id: request.id,
                        reply_to: request.reply_to.clone(),
                        slot: paros_consensus::Slot(4),
                        outcome: Outcome::Leader(JournalView {
                            leader: Some(LeaderUuid(2)),
                            next_seq: Seq(0),
                            first_seq: Seq(0),
                        }),
                    }))
                }
                _ => None,
            }),
        );
        let answer = poll_once(handle.set_leader(Some(LeaderUuid(2)), None));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        let to: Vec<String> = trail(&handle).into_iter().map(|(to, _)| to).collect();
        assert_eq!(to, ["node-1", "node-3"]);
        // The next request asks node 3 first.
        assert_eq!(handle.inner.first(), Some(NodeId(3)));
        close(&handle);
    }

    /// A hint that names a node of no `JournalConfig` of the handle, with
    /// its address: the handle learns where the node is and asks it (#1869
    /// (pool refills)).
    #[test]
    fn a_hint_with_an_address_teaches_the_handle_a_new_node() {
        let handle = path(
            0,
            Box::new(|to, packet| match (to.0.as_str(), packet) {
                ("node-1", Packet::Propose { requests, .. }) => Some(Packet::NotLeader {
                    from: NodeId(1),
                    hint: Some(NodeId(9)),
                    at: Some(Address::from("node-9")),
                    requests: requests.clone(),
                }),
                ("node-9", Packet::Propose { requests, .. }) => {
                    let request = &requests[0];
                    Some(Packet::Reply(paros_consensus::contract::reply::Reply {
                        client: request.client,
                        id: request.id,
                        reply_to: request.reply_to.clone(),
                        slot: paros_consensus::Slot(4),
                        outcome: Outcome::Leader(JournalView {
                            leader: Some(LeaderUuid(2)),
                            next_seq: Seq(0),
                            first_seq: Seq(0),
                        }),
                    }))
                }
                _ => None,
            }),
        );
        assert!(!handle.inner.knows(NodeId(9)));
        let answer = poll_once(handle.set_leader(Some(LeaderUuid(2)), None));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        let to: Vec<String> = trail(&handle).into_iter().map(|(to, _)| to).collect();
        assert_eq!(to, ["node-1", "node-9"]);
        assert_eq!(
            handle.inner.address(NodeId(9)),
            Some(Address::from("node-9"))
        );
        // An operator can name a node that the handle does not know.
        handle.admit(NodeId(10), Address::from("node-10"));
        assert!(handle.inner.knows(NodeId(10)));
        close(&handle);
    }

    #[test]
    fn a_refusal_from_another_node_than_the_target_is_ignored() {
        let handle = path(
            0,
            Box::new(|to, packet| match (to.0.as_str(), packet) {
                // Node 1 is down, and a late refusal of node 2 comes back.
                ("node-1", Packet::Propose { requests, .. }) => Some(Packet::NotLeader {
                    from: NodeId(2),
                    hint: Some(NodeId(3)),
                    at: None,
                    requests: requests.clone(),
                }),
                _ => None,
            }),
        );
        let answer = poll_once(handle.set_leader(Some(LeaderUuid(2)), None));
        assert!(matches!(answer, Poll::Ready(Err(_))), "{answer:?}");
        let to: Vec<String> = trail(&handle).into_iter().map(|(to, _)| to).collect();
        // The refusal does not send the request to node 3 at once: the copy
        // waits a resend period, then asks every node.
        assert_eq!(&to[..4], ["node-1", "node-1", "node-2", "node-3"]);
        close(&handle);
    }

    #[test]
    fn a_resend_reaches_a_leader_behind_silent_nodes_in_one_round_trip() {
        let handle = path(
            0,
            Box::new(|to, packet| match (to.0.as_str(), packet) {
                // Nodes 1 and 2 are down or retired: they answer nothing.
                ("node-3", Packet::Propose { requests, .. }) => {
                    let request = &requests[0];
                    Some(Packet::Reply(paros_consensus::contract::reply::Reply {
                        client: request.client,
                        id: request.id,
                        reply_to: request.reply_to.clone(),
                        slot: paros_consensus::Slot(4),
                        outcome: Outcome::Accepted {
                            seq: Seq(0),
                            count: 1,
                        },
                    }))
                }
                _ => None,
            }),
        );
        let answer = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        let to: Vec<String> = trail(&handle).into_iter().map(|(to, _)| to).collect();
        assert_eq!(to, ["node-1", "node-1", "node-2", "node-3"]);
        assert_eq!(
            *handle.inner.clock.now.lock().unwrap(),
            Duration::from_millis(500),
            "one resend period, then the leader answers"
        );
        // The silent node is no longer first: the next call asks node 2.
        assert_eq!(handle.inner.first(), Some(NodeId(2)));
        close(&handle);
    }

    #[test]
    fn a_call_after_a_dropped_one_asks_every_node_at_once() {
        for batchers in [0, 1] {
            // Nothing answers: the leader that everyone believes in is gone.
            let handle = path(batchers, Box::new(|_, _| None));
            handle.inner.clock.frozen.store(true, Ordering::Relaxed);
            let copies = |handle: &Handle<Path, Ticking>| -> Vec<(String, u32)> {
                std::mem::take(&mut *handle.inner.network.sent.lock().unwrap())
                    .into_iter()
                    .map(|(to, packet)| match packet {
                        Packet::Submit { copy, .. } => (to.0, copy),
                        _ => (to.0, 0),
                    })
                    .collect()
            };
            let sent = |names: &[(&str, u32)]| -> Vec<(String, u32)> {
                names.iter().map(|(to, n)| ((*to).to_owned(), *n)).collect()
            };
            // The caller drops the call before the handle sends it again.
            let dropped = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
            assert!(dropped.is_pending());
            let first = copies(&handle);
            let dropped = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
            assert!(dropped.is_pending());
            let second = copies(&handle);
            if batchers == 0 {
                assert_eq!(first, sent(&[("node-1", 0)]));
                // Every node may be lost, so the matchmaker is asked too, and
                // the controller, because the matchmaker may be lost as well.
                let every = ["node-1", "node-2", "node-3", "matchmaker-0", "controller"];
                assert_eq!(second, sent(&every.map(|to| (to, 0))));
            } else {
                assert_eq!(first, sent(&[("batcher-0", 1)]));
                assert_eq!(second, sent(&[("batcher-0", 2)]));
            }
            close(&handle);
        }
    }

    #[test]
    fn one_request_asks_every_node_after_a_silence() {
        let handle = path(1, Box::new(|_, _| None));
        handle.inner.clock.frozen.store(true, Ordering::Relaxed);
        let mut calls: Vec<_> = (0..4)
            .map(|_| Box::pin(handle.write(LeaderUuid(1), Seq(0), one_write())))
            .collect();
        assert!(poll_once(calls.remove(0)).is_pending());
        let mut cx = Context::from_waker(Waker::noop());
        for call in &mut calls {
            assert!(call.as_mut().poll(&mut cx).is_pending());
        }
        let copies: Vec<u32> = handle
            .inner
            .network
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(_, packet)| match packet {
                Packet::Submit { copy, .. } => Some(*copy),
                _ => None,
            })
            .collect();
        assert_eq!(copies, [1, 2, 1, 1]);
        drop(calls);
        close(&handle);
    }

    #[test]
    fn a_dropped_wait_on_an_answered_ticket_is_no_silence() {
        let handle = path(1, Box::new(|_, _| None));
        handle.inner.clock.frozen.store(true, Ordering::Relaxed);
        let speaking = Speaking::new(&handle.inner);
        let one = Asking::new(&handle.inner, &speaking.replies);
        let two = Asking::new(&handle.inner, &speaking.replies);
        one.answered();
        drop(one);
        drop(two);
        assert!(!handle.inner.silent.load(Ordering::Relaxed));
        drop(speaking);
        close(&handle);
    }

    #[test]
    fn an_operator_call_asks_the_matchmakers_before_its_deadline() {
        // Every node that the handle knows is lost. A caller with a shorter
        // time limit drops the call before the deadline, so the handle asks
        // where the live nodes are after each re-send period.
        let handle = path(1, Box::new(|_, _| None));
        let answer = poll_once(handle.members());
        assert_eq!(answer, Poll::Ready(Err(CallError::Unknown)));
        let sent = std::mem::take(&mut *handle.inner.network.sent.lock().unwrap());
        let (asks, calls): (Vec<_>, Vec<_>) = sent.iter().partition(|(to, _)| is_guide(to));
        assert_eq!(calls.len(), 1, "the call itself goes once");
        let crate::config::Tunables {
            call_timeout,
            resend,
            ..
        } = crate::config::Tunables::DEFAULT;
        for guide in ["matchmaker-0", "controller"] {
            let asks = asks.iter().filter(|(to, _)| to.0 == guide).count();
            assert_eq!(
                asks as u128,
                call_timeout.as_millis() / resend.as_millis(),
                "the asks of {guide}"
            );
        }
        close(&handle);
    }

    #[test]
    fn a_dropped_call_leaves_the_node_that_did_not_answer() {
        let handle = path(0, Box::new(|_, _| None));
        handle.inner.clock.frozen.store(true, Ordering::Relaxed);
        assert!(poll_once(handle.write(LeaderUuid(1), Seq(0), one_write())).is_pending());
        assert_eq!(handle.inner.first(), Some(NodeId(2)));
        close(&handle);
    }

    #[test]
    fn a_refusal_of_a_copy_to_every_node_moves_the_next_call_to_its_hint() {
        let handle = path(
            0,
            Box::new(|to, packet| match (to.0.as_str(), packet) {
                // Node 1 is down, node 3 leads but answers late: only node
                // 2 answers, and names node 3.
                ("node-2", Packet::Propose { requests, .. }) => Some(Packet::NotLeader {
                    from: NodeId(2),
                    hint: Some(NodeId(3)),
                    at: None,
                    requests: requests.clone(),
                }),
                _ => None,
            }),
        );
        let answer = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
        assert_eq!(answer, Poll::Ready(Err(CallError::Unknown)));
        let to: Vec<String> = trail(&handle).into_iter().map(|(to, _)| to).collect();
        // The refusal sends nothing at once: each copy after the first
        // still asks every node.
        assert_eq!(
            &to[..7],
            [
                "node-1", "node-1", "node-2", "node-3", "node-1", "node-2", "node-3"
            ]
        );
        assert_eq!(
            handle.inner.first(),
            Some(NodeId(3)),
            "the next call asks node 3 first"
        );
        close(&handle);
    }

    #[test]
    fn a_write_answer_at_another_position_is_not_this_calls_answer() {
        for (at, expected) in [(5, None), (9, Some(CallError::Unknown))] {
            let handle = path(
                0,
                node_1_replies(Outcome::Accepted {
                    seq: Seq(at),
                    count: 1,
                }),
            );
            let answer = poll_once(handle.write(LeaderUuid(1), Seq(5), one_write()));
            close(&handle);
            match (answer, expected) {
                (Poll::Ready(Ok(written)), None) => assert_eq!(written.seq, Seq(5)),
                (Poll::Ready(Err(error)), Some(expected)) => assert_eq!(error, expected),
                (answer, _) => panic!("answer at {at}: {answer:?}"),
            }
        }
    }

    #[test]
    fn an_append_takes_the_position_that_the_journal_gives() {
        let handle = path(
            0,
            node_1_replies(Outcome::Accepted {
                seq: Seq(9),
                count: 1,
            }),
        );
        let answer = poll_once(handle.append(one_write()));
        let sent = trail(&handle);
        close(&handle);
        let Poll::Ready(Ok(written)) = answer else {
            panic!("{answer:?}");
        };
        assert_eq!(written.seq, Seq(9));
        // One request, under one pseudonym and one id.
        assert_eq!(sent.len(), 1, "{sent:?}");
    }

    #[test]
    fn an_append_sent_again_keeps_its_request_id() {
        // Node 1 and node 2 drop the request; node 3 answers it.
        let handle = path(
            0,
            Box::new(|to, packet| match (to.0.as_str(), packet) {
                ("node-3", Packet::Propose { requests, .. }) => {
                    let request = &requests[0];
                    Some(Packet::Reply(paros_consensus::contract::reply::Reply {
                        client: request.client,
                        id: request.id,
                        reply_to: request.reply_to.clone(),
                        slot: paros_consensus::Slot(0),
                        outcome: Outcome::Accepted {
                            seq: Seq(4),
                            count: 1,
                        },
                    }))
                }
                _ => None,
            }),
        );
        let answer = poll_once(handle.append(one_write()));
        let sent = trail(&handle);
        close(&handle);
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        let to: Vec<&str> = sent.iter().map(|(to, _)| to.as_str()).collect();
        assert_eq!(to, ["node-1", "node-1", "node-2", "node-3"]);
        // Every copy is the same request of the client table: a copy under
        // a new id would write the records again.
        assert!(sent.iter().all(|(_, ids)| *ids == sent[0].1), "{sent:?}");
    }

    #[test]
    fn a_ticket_waited_on_again_after_unknown_sends_the_same_request() {
        // No node answers until `on`; then node 1 accepts each copy.
        let on = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let answering = Arc::clone(&on);
        let handle = path(
            0,
            Box::new(move |to, packet| match (to.0.as_str(), packet) {
                ("node-1", Packet::Propose { requests, .. })
                    if answering.load(Ordering::Relaxed) =>
                {
                    let request = &requests[0];
                    Some(Packet::Reply(paros_consensus::contract::reply::Reply {
                        client: request.client,
                        id: request.id,
                        reply_to: request.reply_to.clone(),
                        slot: paros_consensus::Slot(0),
                        outcome: Outcome::Accepted {
                            seq: Seq(4),
                            count: 1,
                        },
                    }))
                }
                _ => None,
            }),
        );
        let ticket = handle.append_ticket(one_write()).expect("the write fits");
        // Nothing leaves before the first wait.
        assert_eq!(trail(&handle).len(), 0);
        let first = poll_once(ticket.wait());
        assert_eq!(first, Poll::Ready(Err(CallError::Unknown)));
        let asked = trail(&handle)[0].1.clone();
        // The ticket keeps its client: another write speaks as another one.
        assert!(handle.inner.idle().is_empty());
        let other = poll_once(handle.append(one_write()));
        assert_eq!(other, Poll::Ready(Err(CallError::Unknown)));
        let others = trail(&handle)
            .last()
            .expect("the other write left")
            .1
            .clone();
        assert_ne!(others[0].0, asked[0].0);
        on.store(true, Ordering::Relaxed);
        let again = poll_once(ticket.clone().wait());
        let sent = trail(&handle);
        assert_eq!(
            again,
            Poll::Ready(Ok(Written {
                seq: Seq(4),
                count: 1,
                duplicate: false
            }))
        );
        // The wait again sends the request of the first wait.
        assert_eq!(sent.last().expect("a copy left").1, asked);
        // The client goes back, with its next id, when the ticket drops.
        assert!(!handle.inner.idle().iter().any(|p| p.client == asked[0].0));
        drop(ticket);
        let idle = handle.inner.idle().clone();
        close(&handle);
        assert!(
            idle.iter()
                .any(|p| p.client == asked[0].0 && p.next.0 == asked[0].1.0 + 1),
            "{idle:?}"
        );
    }

    #[test]
    fn a_ticket_too_large_is_refused_before_it_leaves() {
        let handle = path(0, Box::new(|_, _| None));
        let records = vec![Value::new(vec![0]); 2_000];
        assert!(matches!(
            handle.append_ticket(records),
            Err(CallError::TooLarge)
        ));
        let sent = trail(&handle);
        close(&handle);
        assert_eq!(sent.len(), 0);
    }

    #[test]
    fn a_retirement_outside_the_pool_is_refused_before_it_leaves() {
        let handle = path(0, Box::new(|_, _| None));
        let answer = poll_once(handle.retire(NodeId(u64::MAX)));
        let sent = trail(&handle);
        close(&handle);
        assert_eq!(
            answer,
            Poll::Ready(Err(CallError::ChangeRefused(ChangeRefusal::UnknownMember)))
        );
        assert_eq!(sent.len(), 0);
    }

    #[test]
    fn an_outcome_that_does_not_fit_the_call_is_unfit() {
        let stale = Outcome::Stale;
        let handle = path(0, node_1_replies(stale.clone()));
        let answer = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
        close(&handle);
        assert_eq!(answer, Poll::Ready(Err(CallError::Unfit(stale))));
    }

    #[test]
    fn requests_at_once_speak_as_two_clients_and_one_after_the_other_as_one() {
        let handle = path(0, Box::new(|_, _| None));
        let mut cx = Context::from_waker(Waker::noop());
        // A clock that never moves: both requests stay in flight.
        handle.inner.clock.frozen.store(true, Ordering::Relaxed);
        let mut one = Box::pin(handle.write(LeaderUuid(1), Seq(0), one_write()));
        let mut two = Box::pin(handle.write(LeaderUuid(1), Seq(1), one_write()));
        let _ = one.as_mut().poll(&mut cx);
        let _ = two.as_mut().poll(&mut cx);
        drop((one, two));
        let trail_two = trail(&handle);
        assert_ne!(trail_two[0].1[0].0, trail_two[1].1[0].0, "two pseudonyms");
        assert_eq!(handle.inner.idle().len(), 2);
        // One after the other: the second request reuses an idle pseudonym.
        let mut three = Box::pin(handle.write(LeaderUuid(1), Seq(2), one_write()));
        let _ = three.as_mut().poll(&mut cx);
        drop(three);
        let trail = trail(&handle);
        let pseudonyms: BTreeSet<ClientId> = trail.iter().map(|(_, ids)| ids[0].0).collect();
        assert_eq!(pseudonyms.len(), 2, "{trail:?}");
        close(&handle);
    }

    #[test]
    fn the_node_after_goes_round_the_circle() {
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        assert_eq!(after(&nodes, NodeId(1)), NodeId(2));
        assert_eq!(after(&nodes, NodeId(2)), NodeId(3));
        assert_eq!(after(&nodes, NodeId(3)), NodeId(1));
    }

    #[test]
    fn a_node_outside_the_journal_gives_the_first_node() {
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        assert_eq!(after(&nodes, NodeId(9)), NodeId(1));
    }

    /// The nodes that the packets of a handle went to, in order, with each
    /// run of one node once.
    fn visited(handle: &Handle<Path, Ticking>) -> Vec<String> {
        let mut nodes: Vec<String> = Vec::new();
        for (to, _) in handle.inner.network.sent.lock().unwrap().iter() {
            if nodes.last() != Some(&to.0) && !is_guide(to) {
                nodes.push(to.0.clone());
            }
        }
        nodes
    }

    /// The node of an address of [`path`].
    fn node_of(to: &Address) -> NodeId {
        NodeId(to.0["node-".len()..].parse().expect("a node address"))
    }

    /// The view that [`play`] answers a page with.
    const PLAYED: JournalView = JournalView {
        leader: None,
        next_seq: Seq(3),
        first_seq: Seq(0),
    };

    /// Three nodes that answer a handle's reader at once: a basis of the
    /// three under a majority, a watermark one slot above the node's id, and
    /// a page of one record at the maximum. A node in `not_holding` answers
    /// `NotServed` to the read.
    fn play(to: &Address, packet: &Packet, not_holding: &[NodeId]) -> Option<Packet> {
        let Packet::Read { message, pages, .. } = packet else {
            return None;
        };
        let from = node_of(to);
        let back = match message {
            Message::Read {
                ctxs,
                at: ReadAt::Basis,
                ..
            } => Message::ReadRefused {
                from,
                ctxs: ctxs.clone(),
                config: AcceptorConfig::new(
                    vec![NodeId(1), NodeId(2), NodeId(3)],
                    QuorumSystem::Majority,
                ),
                since: Ballot::zero(),
                fence: None,
            },
            Message::PreRead { ctx, .. } => Message::PreReadAck {
                from,
                ctx: *ctx,
                // Each node voted one slot higher than the one before it.
                watermark: Some(Slot(from.0 + 1)),
                config_since: None,
            },
            Message::Read {
                ctxs,
                at: ReadAt::Linearizable { index, .. },
                ..
            } => {
                // Nodes 1 and 2 answered first: a majority, and the
                // maximum of their watermarks.
                assert_eq!(*index, Some(Slot(3)), "the maximum watermark");
                assert_eq!(pages.len(), 1, "the page goes with the read");
                let answer = if not_holding.contains(&from) {
                    ClientAnswer::NotServed
                } else {
                    ClientAnswer::Records {
                        from: pages[0].from,
                        records: vec![Value::from(vec![7_u8])],
                        view: PLAYED,
                    }
                };
                return Some(Packet::Answer {
                    id: ctxs[0],
                    answer,
                });
            }
            _ => return None,
        };
        Some(Packet::Peer {
            from,
            message: back,
        })
    }

    /// The handle is the reader (Compartmentalized Paxos §3.4): it asks a
    /// node for its basis, asks a row of the basis for its watermarks, and
    /// sends the read to the node at the maximum, with the page it asks.
    /// The node answers the page under the read's token.
    #[test]
    fn a_read_asks_a_basis_then_a_row_then_reads_at_the_maximum() {
        let view = PLAYED;
        let handle = path(0, Box::new(|to, packet| play(to, packet, &[])));
        let answer = poll_once(handle.read(Seq(2), 5));
        assert_eq!(
            answer,
            Poll::Ready(Ok(Page {
                from: Seq(2),
                records: vec![Value::from(vec![7_u8])],
                view,
            }))
        );
        let kinds: Vec<&str> = handle
            .inner
            .network
            .sent
            .lock()
            .unwrap()
            .iter()
            .map(|(_, packet)| match packet {
                Packet::Read {
                    message:
                        Message::Read {
                            at: ReadAt::Basis, ..
                        },
                    ..
                } => "basis",
                Packet::Read {
                    message: Message::PreRead { .. },
                    ..
                } => "pre-read",
                Packet::Read {
                    message: Message::Read { .. },
                    ..
                } => "read",
                _ => "other",
            })
            .collect();
        assert_eq!(kinds, ["basis", "pre-read", "pre-read", "pre-read", "read"]);
        assert!(handle.inner.pages().is_empty(), "no page is left");
        assert!(handle.inner.waiting().is_empty(), "no mailbox is left");
        close(&handle);
    }

    /// A node whose log no longer holds the records answers `NotServed`:
    /// the handle reads again at the next node, which serves the page, and
    /// the next call starts there.
    #[test]
    fn a_read_not_served_reads_again_at_the_next_node() {
        let handle = path(0, Box::new(|to, packet| play(to, packet, &[NodeId(1)])));
        let answer = poll_once(handle.read(Seq(2), 5));
        assert_eq!(
            answer,
            Poll::Ready(Ok(Page {
                from: Seq(2),
                records: vec![Value::from(vec![7_u8])],
                view: PLAYED,
            }))
        );
        let reads: Vec<String> = handle
            .inner
            .network
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, packet)| {
                matches!(
                    packet,
                    Packet::Read {
                        message: Message::Read {
                            at: ReadAt::Linearizable { .. },
                            ..
                        },
                        ..
                    }
                )
            })
            .map(|(to, _)| to.0.clone())
            .collect();
        assert_eq!(reads, ["node-1", "node-2"]);
        assert_eq!(handle.inner.first(), Some(NodeId(2)));
        assert!(handle.inner.pages().is_empty(), "no page is left");
        close(&handle);
    }

    /// A read with no page asks one more node each re-send period, under a
    /// new token, until the call timeout.
    #[test]
    fn a_read_with_no_page_asks_one_more_node_each_resend_period() {
        let handle = path(0, Box::new(|_, _| None));
        let answer = poll_once(handle.read(Seq(0), 1));
        assert_eq!(answer, Poll::Ready(Err(CallError::Unknown)));
        assert_eq!(visited(&handle)[..2], ["node-1", "node-2"]);
        let asked: BTreeSet<String> = visited(&handle).into_iter().collect();
        assert_eq!(asked.len(), 3, "{asked:?}");
        let tokens: BTreeSet<u64> = handle
            .inner
            .network
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(_, packet)| match packet {
                Packet::Read { pages, .. } => pages.first().map(|page| page.ctx),
                _ => None,
            })
            .collect();
        assert!(tokens.is_empty(), "no basis came: no read left the handle");
        assert!(handle.inner.pages().is_empty(), "no page is left");
        // The next read starts one node further.
        assert_eq!(handle.inner.first(), Some(NodeId(2)));
        close(&handle);
    }

    /// A journal of nodes 1 to 9, and what a handle of it knows.
    #[derive(Clone, Copy)]
    struct Scene {
        /// The members of the basis of the reader of the handle.
        basis: &'static [u64],
        /// The members of the configuration in force.
        in_force: &'static [u64],
        /// The members that the matchmaker names, if it names any.
        named: &'static [u64],
        /// The nodes that answer. Every other one is lost or a spare.
        live: &'static [u64],
    }

    fn round(round: u64) -> Ballot {
        Ballot {
            round,
            ..Ballot::zero()
        }
    }

    fn configuration(members: &[u64]) -> AcceptorConfig {
        let members = members.iter().copied().map(NodeId).collect();
        AcceptorConfig::new(members, QuorumSystem::Majority)
    }

    /// The feedback of a matchmaker that keeps these two registrations.
    fn feedback_of(
        reconfigured: Option<(Ballot, AcceptorConfig)>,
        registered: Option<(Ballot, AcceptorConfig)>,
    ) -> Packet {
        let mut packet = feedback_naming_node_9();
        if let Packet::Feedback {
            feedback: Feedback::Matchmaker(feedback),
            ..
        } = &mut packet
        {
            feedback.reconfigured = reconfigured;
            feedback.registered = registered;
        }
        packet
    }

    impl Scene {
        fn answer(self, to: &Address, packet: &Packet) -> Option<Packet> {
            if let Packet::AskFeedback { .. } = packet {
                let named = (!self.named.is_empty()).then(|| configuration(self.named));
                return Some(feedback_of(named.map(|named| (round(9), named)), None));
            }
            let Packet::Read { message, pages, .. } = packet else {
                return None;
            };
            let from = node_of(to);
            if !self.live.contains(&from.0) {
                return None;
            }
            let message = match message {
                Message::PreRead { ctx, .. } => Message::PreReadAck {
                    from,
                    ctx: *ctx,
                    watermark: Some(Slot(3)),
                    config_since: None,
                },
                Message::Read {
                    ctxs,
                    at: ReadAt::Basis,
                    ..
                } => Message::ReadRefused {
                    from,
                    ctxs: ctxs.clone(),
                    config: configuration(self.in_force),
                    since: round(5),
                    fence: None,
                },
                Message::Read { ctxs, .. } => {
                    return Some(Packet::Answer {
                        id: ctxs[0],
                        answer: ClientAnswer::Records {
                            from: pages[0].from,
                            records: Vec::new(),
                            view: PLAYED,
                        },
                    });
                }
                _ => return None,
            };
            Some(Packet::Peer { from, message })
        }

        /// A handle that asks node `first` first.
        fn handle(self, first: u64) -> Handle<Path, Ticking> {
            let respond = Box::new(move |to: &Address, packet: &Packet| self.answer(to, packet));
            self.handle_on(first, respond)
        }

        /// The same, on nodes that answer as `respond` does.
        fn handle_on(self, first: u64, respond: Respond) -> Handle<Path, Ticking> {
            let nodes = (1..=9).map(|n| (NodeId(n), Address(format!("node-{n}"))));
            let matchmakers = [(MatchmakerId(0), Address::from("matchmaker-0"))];
            let network = Path {
                sent: Mutex::new(Vec::new()),
                respond,
                noise: std::sync::atomic::AtomicBool::new(false),
                handle: Mutex::new(None),
            };
            let (handle, _receiver) = Handle::new(
                JournalConfig::new(JournalId(7), nodes, matchmakers),
                Address::from("client"),
                network,
                Ticking::default(),
                &Zero,
            );
            *handle.inner.network.handle.lock().unwrap() = Some(Arc::clone(&handle.inner));
            let basis = ReadBasis::new(configuration(self.basis), round(1), None);
            handle.inner.reader().0.learn_basis(basis);
            handle.inner.move_first(NodeId(first));
            handle
        }

        /// From each node that the handle may ask first, one read gets its
        /// page within `limit` (re-send periods, and a tick for the page), and
        /// the next call starts at a node that serves.
        fn one_read_is_enough(self, limit: Duration) {
            for first in 1..=9 {
                let handle = self.handle(first);
                let answer = poll_once(handle.read(Seq(3), 1));
                assert!(matches!(answer, Poll::Ready(Ok(_))), "{first}: {answer:?}");
                let took = *handle.inner.clock.now.lock().unwrap();
                assert!(took <= limit, "{first}: {took:?}");
                let next = handle.inner.first().expect("a node served");
                assert!(self.live.contains(&next.0), "{first}: {next:?}");
                close(&handle);
            }
        }
    }

    /// The journal healed on node 1 alone, and every other node is lost for
    /// good: a read asks the member before the other lost nodes.
    #[test]
    fn a_read_asks_a_member_before_the_lost_nodes() {
        Scene {
            basis: &[1],
            in_force: &[1],
            named: &[],
            live: &[1],
        }
        .one_read_is_enough(Duration::from_millis(550));
    }

    /// One member is silent: a read asks the other members, and no spare
    /// before them.
    #[test]
    fn a_read_asks_the_members_before_a_spare() {
        Scene {
            basis: &[1, 2, 3],
            in_force: &[1, 2, 3],
            named: &[],
            live: &[1, 2],
        }
        .one_read_is_enough(Duration::from_millis(1050));
    }

    /// A matchmaker names a configuration that never won, whose members are
    /// all silent: they do not hide the members in force.
    #[test]
    fn a_configuration_that_never_won_does_not_hide_the_members() {
        Scene {
            basis: &[1, 2, 3],
            in_force: &[1, 2, 3],
            named: &[4, 5, 6, 7],
            live: &[2, 3],
        }
        .one_read_is_enough(Duration::from_millis(2050));
    }

    /// Every member of the basis is lost, and the journal lives on two nodes
    /// that a matchmaker names. A node that the read asked on the old basis
    /// gets a new try once the reader learns the new one.
    #[test]
    fn a_read_on_a_lost_basis_ends_in_its_call() {
        Scene {
            basis: &[1, 2, 3],
            in_force: &[4, 5],
            named: &[4, 5],
            live: &[4, 5],
        }
        .one_read_is_enough(Duration::from_millis(2500));
    }

    /// The same where the journal healed on one member of the old basis.
    #[test]
    fn a_read_on_a_basis_with_one_live_member_ends_in_its_call() {
        Scene {
            basis: &[1, 2, 3],
            in_force: &[1],
            named: &[1],
            live: &[1],
        }
        .one_read_is_enough(Duration::from_millis(2500));
    }

    /// The answer of the first node counts after the read asked another one.
    #[test]
    fn a_read_takes_a_late_page_of_its_first_node() {
        let handle = path(0, Box::new(|_, _| None));
        let page = ClientAnswer::Records {
            from: Seq(0),
            records: Vec::new(),
            view: PLAYED,
        };
        let inner = &handle.inner;
        let tries: Vec<_> = [1, 2]
            .map(|node| Try::open(inner, NodeId(node), Seq(0), 1))
            .into();
        let first = *inner.waiting().keys().next().expect("two tries wait");
        inner.deliver(Packet::Answer {
            id: first,
            answer: page.clone(),
        });
        assert_eq!(poll_once(any_answer(&tries)), Poll::Ready((0, page)));
        drop(tries);
        assert!(inner.waiting().is_empty(), "no mailbox is left");
        close(&handle);
    }

    /// The page of a node on a slow disk comes after the read window, and before
    /// the end of the call: the read takes it.
    #[test]
    fn a_read_takes_a_page_that_comes_after_the_read_window() {
        let scene = Scene {
            basis: &[1, 2, 3],
            in_force: &[1, 2, 3],
            named: &[],
            live: &[1, 2, 3, 4, 5, 6, 7, 8, 9],
        };
        let pages = Mutex::new(Vec::new());
        let respond = move |to: &Address, packet: &Packet| {
            let answer = scene.answer(to, packet)?;
            if !matches!(answer, Packet::Answer { .. }) {
                return Some(answer);
            }
            // The read asks one more node each half second: the first page
            // comes with the fifth ask, after two seconds.
            let mut pages = pages.lock().unwrap();
            pages.push(answer);
            (pages.len() == 5).then(|| pages.remove(0))
        };
        let handle = scene.handle_on(1, Box::new(respond));
        let answer = poll_once(handle.read(Seq(3), 1));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        let took = *handle.inner.clock.now.lock().unwrap();
        assert!(took >= Duration::from_secs(2), "{took:?}");
        close(&handle);
    }

    /// The only acceptor is on a slow disk, and each of its answers to a
    /// `PreRead` comes 1.5 s later, after the read window: the read takes it.
    #[test]
    fn a_read_takes_a_watermark_that_comes_after_the_read_window() {
        let scene = Scene {
            basis: &[1],
            in_force: &[1],
            named: &[],
            live: &[1, 2, 3, 4, 5, 6, 7, 8, 9],
        };
        let acks = Mutex::new(Vec::new());
        let respond = move |to: &Address, packet: &Packet| {
            let answer = scene.answer(to, packet)?;
            let pre_read = matches!(
                packet,
                Packet::Read {
                    message: Message::PreRead { .. },
                    ..
                }
            );
            if !pre_read {
                return Some(answer);
            }
            // The read opens one more round each half second: the answer to a
            // round comes when the third round after it opens.
            let mut acks = acks.lock().unwrap();
            acks.push(answer);
            (acks.len() == 4).then(|| acks.remove(0))
        };
        let handle = scene.handle_on(1, Box::new(respond));
        let answer = poll_once(handle.read(Seq(3), 1));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        let took = *handle.inner.clock.now.lock().unwrap();
        assert!(took >= Duration::from_millis(1500), "{took:?}");
        close(&handle);
    }

    /// The members that the handle knows may all be lost, and the journal
    /// may live on another node: the silent calls together ask every node.
    #[test]
    fn silent_reads_ask_every_node_over_a_few_calls() {
        let handle = Scene {
            basis: &[1, 2, 3],
            in_force: &[],
            named: &[],
            live: &[],
        }
        .handle(1);
        for start in 1..=9 {
            assert_eq!(handle.inner.first(), Some(NodeId(start)));
            let answer = poll_once(handle.read(Seq(3), 1));
            assert_eq!(answer, Poll::Ready(Err(CallError::Unknown)));
        }
        assert_eq!(handle.inner.first(), Some(NodeId(1)));
        close(&handle);
    }

    /// A read that asked every node asks each one again.
    #[test]
    fn a_read_goes_round_the_nodes() {
        let handle = path(0, Box::new(|_, _| None));
        let mut asked = Asks::on(None);
        let mut node = NodeId(1);
        let order = [(); 5].map(|()| {
            asked.ask(node);
            node = handle.inner.next_reader(node, &mut asked);
            node.0
        });
        assert_eq!(order, [2, 3, 1, 2, 3]);
        close(&handle);
    }

    /// Another call heard of the leader while a read ran: the read does not
    /// move the handle away from it.
    #[test]
    fn a_read_keeps_the_node_that_another_call_heard_of() {
        let handle = path(0, Box::new(|_, _| None));
        for served in [None, Some(NodeId(1))] {
            handle.inner.move_first(NodeId(1));
            let mut start = ReadStart::new(&handle.inner);
            handle.inner.move_first(NodeId(3));
            start.served = served;
            drop(start);
            assert_eq!(handle.inner.first(), Some(NodeId(3)));
        }
        close(&handle);
    }

    /// The handle keeps the newest configuration of each kind that a
    /// matchmaker named.
    #[test]
    fn the_handle_keeps_the_newest_configuration_of_each_kind() {
        let handle = path(0, Box::new(|_, _| None));
        let config = |ballot, member| Some((round(ballot), configuration(&[member])));
        let kept = |ballot, member| Some((round(ballot), vec![NodeId(member)]));
        let hear = |reconfigured, registered| {
            handle.inner.deliver(feedback_of(reconfigured, registered));
            let Named {
                reconfigured,
                registered,
            } = handle.inner.named().clone();
            (reconfigured, registered)
        };
        assert_eq!(hear(None, None), (None, None));
        assert_eq!(hear(config(3, 3), config(4, 1)), (kept(3, 3), kept(4, 1)));
        assert_eq!(hear(config(2, 2), None), (kept(3, 3), kept(4, 1)));
        assert_eq!(hear(None, config(5, 5)), (kept(3, 3), kept(5, 5)));
        close(&handle);
    }

    /// The members of the basis are lost and the journal lives on two other
    /// nodes. One matchmaker names their reconfiguration, and another one,
    /// which did not hear of it, names a late campaign of the old members.
    /// The read ends in its call, whichever answer came last.
    #[test]
    fn a_late_registration_does_not_hide_the_reconfiguration() {
        let scene = Scene {
            basis: &[1, 2, 3],
            in_force: &[7, 8],
            named: &[7, 8],
            live: &[7, 8],
        };
        let late = || feedback_of(None, Some((round(10), configuration(&[1, 2, 3]))));
        let moved = || feedback_of(Some((round(9), configuration(&[7, 8]))), None);
        for answers in [[late(), moved()], [moved(), late()]] {
            let handle = scene.handle(1);
            for answer in answers {
                handle.inner.deliver(answer);
            }
            let answer = poll_once(handle.read(Seq(3), 1));
            assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
            close(&handle);
        }
    }

    /// The same where the reconfiguration fell below the GC floor of the
    /// matchmakers, and the handle holds an older one of lost nodes.
    #[test]
    fn an_old_reconfiguration_does_not_hide_the_registration() {
        let scene = Scene {
            basis: &[1, 2, 3],
            in_force: &[7, 8],
            named: &[],
            live: &[7, 8],
        };
        let handle = scene.handle(1);
        for answer in [
            feedback_of(Some((round(5), configuration(&[4, 5, 6]))), None),
            feedback_of(None, Some((round(10), configuration(&[7, 8])))),
        ] {
            handle.inner.deliver(answer);
        }
        let answer = poll_once(handle.read(Seq(3), 1));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        close(&handle);
    }

    /// A journal whose nodes 1, 2 and 3 are lost and that lives on node 9,
    /// which only the task at `guide` names.
    fn moved(guide: &'static str) -> Handle<Path, Ticking> {
        path(
            0,
            Box::new(move |to, packet| {
                let read = match (to.0.as_str(), packet) {
                    (to, Packet::AskFeedback { .. }) if to == guide => {
                        return Some(feedback_naming_node_9());
                    }
                    ("node-9", Packet::Propose { requests, .. }) => {
                        let request = &requests[0];
                        return Some(Packet::Reply(paros_consensus::contract::reply::Reply {
                            client: request.client,
                            id: request.id,
                            reply_to: request.reply_to.clone(),
                            slot: Slot(4),
                            outcome: Outcome::Accepted {
                                seq: Seq(0),
                                count: 1,
                            },
                        }));
                    }
                    ("node-9", Packet::Read { message, .. }) => message,
                    _ => return None,
                };
                let from = NodeId(9);
                let message = match read {
                    Message::Read {
                        ctxs,
                        at: ReadAt::Basis,
                        ..
                    } => Message::ReadRefused {
                        from,
                        ctxs: ctxs.clone(),
                        config: AcceptorConfig::new(vec![from], QuorumSystem::Majority),
                        since: Ballot::zero(),
                        fence: None,
                    },
                    Message::PreRead { ctx, .. } => Message::PreReadAck {
                        from,
                        ctx: *ctx,
                        watermark: None,
                        config_since: None,
                    },
                    Message::Read { ctxs, .. } => {
                        return Some(Packet::Answer {
                            id: ctxs[0],
                            answer: ClientAnswer::Records {
                                from: Seq(0),
                                records: Vec::new(),
                                view: PLAYED,
                            },
                        });
                    }
                    _ => return None,
                };
                Some(Packet::Peer { from, message })
            }),
        )
    }

    /// Every node and every matchmaker that the handle knows is lost: the
    /// controller, which stays at its address, names a live member.
    #[test]
    fn a_read_finds_the_members_through_a_controller() {
        let handle = moved("controller");
        let answer = poll_once(handle.read(Seq(0), 1));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        close(&handle);
    }

    /// Every node that the handle knows is lost: once the first one is
    /// silent, the matchmaker names a live member, and the same read goes
    /// to it before the other lost nodes.
    #[test]
    fn a_read_reaches_a_member_that_a_matchmaker_named() {
        let handle = moved("matchmaker-0");
        let answer = poll_once(handle.read(Seq(0), 1));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        // The try at node 1 stays open, and the reader still sends for it:
        // the order counts only up to the member.
        assert_eq!(visited(&handle)[..2], ["node-1", "node-9"]);
        assert_eq!(handle.inner.first(), Some(NodeId(9)));
        close(&handle);
    }

    /// The same for a request: its next copy to every node goes to the
    /// member that the matchmaker named.
    #[test]
    fn a_request_reaches_a_member_that_a_matchmaker_named() {
        let handle = moved("matchmaker-0");
        let answer = poll_once(handle.write(LeaderUuid(1), Seq(0), one_write()));
        assert!(matches!(answer, Poll::Ready(Ok(_))), "{answer:?}");
        assert_eq!(
            *handle.inner.clock.now.lock().unwrap(),
            Duration::from_millis(1000),
            "two resend periods: one to ask, one to reach the member"
        );
        close(&handle);
    }

    /// A call of an operator that hears no node asks the matchmaker, for
    /// the next call.
    #[test]
    fn a_call_with_no_answer_learns_the_members_from_a_matchmaker() {
        let handle = moved("matchmaker-0");
        assert!(!handle.inner.knows(NodeId(9)));
        let answer = poll_once(handle.members());
        assert!(matches!(answer, Poll::Ready(Err(CallError::Unknown))));
        assert!(handle.inner.knows(NodeId(9)));
        close(&handle);
    }
}
