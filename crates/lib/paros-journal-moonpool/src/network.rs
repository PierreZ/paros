//! The network of paros-journal on moonpool-rpc.
//!
//! The program owns its moonpool-rpc runtime: it creates the
//! `RpcDriver`, polls it, and gives its `RpcHandle` to
//! [`JournalRpc::register`]. The journal never opens a port and never
//! chooses an address. [`JournalRpc`] registers one well-known endpoint for
//! each kind of packet ([`crate::methods`]) on that runtime, and hands each
//! packet that comes in to the task that it names. One runtime can carry
//! many tasks of many journals: [`JournalRpc::network`] gives the
//! [`RpcNetwork`] of one of them.
//!
//! The endpoints are well-known, so a sender reaches a task again after the
//! task restarts at the same address. The endpoints are public: there is no
//! tenant and no token.
//!
//! **Many journals on one runtime.** The journal id of a packet and the name
//! of its task pick the mailbox together, so two journals may use the same
//! task names on the same socket. The frame of the runtime is fixed when the
//! runtime starts, and [`JournalRpc::network`] refuses a journal whose
//! packets can be larger. So a cell fixes the write limits once, for all its
//! journals ([`crate::frame`]).
//!
//! Each packet leaves as a one-way moonpool-rpc request, which keeps the
//! contract of the `RequestStream::send` of `FoundationDB`: delivered zero or one
//! time, in order on its connection. Order breaks across a new connection,
//! and across packet kinds: `Router::pump` empties the endpoint of each
//! kind in turn. The journal resends on its own timeouts, so it sees its
//! own repeats.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};

use moonpool_rpc::protocol::request_envelope_len;
use moonpool_rpc::{
    AccessClass, AddressState, IncomingRequest, RequestStream, RpcConfig, RpcError, RpcHandle,
    RpcMethod, RpcProviders, WellKnownRef,
};
use paros_consensus::journal::JournalId;
use paros_consensus::links::Moving;
use paros_journal::config::{Address, JournalConfig};
use paros_journal::ports::Network;
use paros_journal::wire::Packet;
use prost::Message as _;

use crate::address;
use crate::frame::frame_bytes;
use crate::methods::{
    AskFeedbackMethod, CallAnswerMethod, CleanUpMethod, Envelope, FeedbackMethod, Kind,
    MatchMethod, MatchmakerAnswerMethod, NotLeaderMethod, OperateMethod, PeerMethod, ProposeMethod,
    ReadMethod, ReconfigureMethod, ReplyMethod, ResultsMethod, SubmitMethod, UnderwayMethod,
    decode, encode,
};

/// The most packets that wait for one task. A packet beyond it is dropped,
/// like a lost one: a task that does not keep up loses packets, never
/// memory.
pub const MAILBOX_PACKETS: usize = 1024;

/// The most bytes of bodies that wait for one task, in frames of the
/// journal ([`crate::frame_bytes`]). A packet that would go above it is
/// dropped, like a lost one: a frame can hold about ten megabytes, so the
/// count of packets alone would let one slow task hold gigabytes. A mailbox
/// that is empty always takes one packet, whatever its size.
pub const MAILBOX_FRAMES: usize = 4;

/// The bytes of the packets that a runtime carried since it started, of every
/// journal, task and handle on it. A packet counts as its request, without
/// what the transport puts around it. A packet between two tasks of this
/// runtime counts too, as sent and as received, and it uses no network. One
/// that was sent can be lost on its way, and one that came in can be dropped
/// here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    /// Given to the transport.
    pub sent: u64,
    /// Came in.
    pub received: u64,
}

/// The bytes of `envelope` on the wire.
fn request_bytes(envelope: &Envelope) -> usize {
    request_envelope_len(envelope.encoded_len())
}

/// The key of a task on a runtime: its journal and its name.
type Key = (u64, String);

/// The journal on one moonpool-rpc runtime: the endpoints of every kind of
/// packet, and the mailbox of each task that the runtime carries.
pub struct JournalRpc<P: RpcProviders> {
    rpc: RpcHandle<P>,
    /// The `max_frame_bytes` of the runtime of `rpc`.
    max_frame_bytes: u32,
    /// The bytes that wait on one connection of that runtime at most.
    queue_bytes: u64,
    shared: Arc<Shared>,
}

impl<P: RpcProviders> Clone for JournalRpc<P> {
    fn clone(&self) -> Self {
        Self {
            rpc: self.rpc.clone(),
            max_frame_bytes: self.max_frame_bytes,
            queue_bytes: self.queue_bytes,
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<P: RpcProviders> JournalRpc<P> {
    /// Registers the endpoints of the journal on the runtime of `rpc`,
    /// which runs with `config`. Call it once for each runtime.
    ///
    /// # Errors
    ///
    /// The runtime refused a registration: it stopped, or the endpoints of
    /// the journal are already registered on it.
    pub fn register(rpc: &RpcHandle<P>, config: &RpcConfig) -> Result<Self, RpcError> {
        let inlets: Vec<Box<dyn Inlet>> = vec![
            inlet::<P, PeerMethod>(rpc, Kind::Peer)?,
            inlet::<P, MatchMethod>(rpc, Kind::Match)?,
            inlet::<P, CleanUpMethod>(rpc, Kind::CleanUp)?,
            inlet::<P, ReconfigureMethod>(rpc, Kind::Reconfigure)?,
            inlet::<P, ReadMethod>(rpc, Kind::Read)?,
            inlet::<P, MatchmakerAnswerMethod>(rpc, Kind::MatchmakerAnswer)?,
            inlet::<P, CallAnswerMethod>(rpc, Kind::CallAnswer)?,
            inlet::<P, OperateMethod>(rpc, Kind::Operate)?,
            inlet::<P, AskFeedbackMethod>(rpc, Kind::AskFeedback)?,
            inlet::<P, FeedbackMethod>(rpc, Kind::Feedback)?,
            inlet::<P, SubmitMethod>(rpc, Kind::Submit)?,
            inlet::<P, ProposeMethod>(rpc, Kind::Propose)?,
            inlet::<P, NotLeaderMethod>(rpc, Kind::NotLeader)?,
            inlet::<P, ResultsMethod>(rpc, Kind::Results)?,
            inlet::<P, ReplyMethod>(rpc, Kind::Reply)?,
            inlet::<P, UnderwayMethod>(rpc, Kind::Underway)?,
        ];
        Ok(Self {
            rpc: rpc.clone(),
            max_frame_bytes: config.max_frame_bytes,
            queue_bytes: config.limits.max_queued_bytes_per_connection,
            shared: Arc::new(Shared {
                router: Mutex::new(Router {
                    inlets,
                    mailboxes: BTreeMap::new(),
                    networks: 0,
                    received: 0,
                }),
                wakers: Arc::new(Fanout::default()),
                sent: AtomicU64::new(0),
            }),
        })
    }

    /// What this runtime carried up to now.
    #[must_use]
    pub fn traffic(&self) -> Traffic {
        Traffic {
            sent: self.shared.sent.load(Ordering::Relaxed),
            received: self.shared.router().received,
        }
    }

    /// The network of the task at `me` in the journal of `config`. `me` is
    /// the address of the task in the configuration of the journal
    /// ([`crate::address()`]); its socket is the address of this runtime.
    ///
    /// A second network at the same address replaces the first one: the
    /// packets go to the new one, and the old one gets none.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::InvalidInput`] when `me` is not an address of this
    /// crate, or when a packet of the journal can be larger than a frame
    /// of this runtime ([`crate::frame_bytes`]): such a packet would be
    /// lost on each try.
    pub fn network(&self, config: &JournalConfig, me: &Address) -> io::Result<RpcNetwork<P>> {
        let frame = frame_bytes(config);
        if frame > self.max_frame_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "a packet of journal {} takes up to {frame} bytes, above the frame of \
                     the runtime ({} bytes)",
                    config.journal.0, self.max_frame_bytes
                ),
            ));
        }
        let journal = config.journal;
        let (_, task) = address::parse(me)?;
        let key = (journal.0, task.to_owned());
        let mut router = self.shared.router();
        router.networks += 1;
        let owner = router.networks;
        router.mailboxes.insert(
            key.clone(),
            Mailbox {
                owner,
                packets: VecDeque::new(),
                bytes: 0,
                limit: usize::try_from(frame)
                    .unwrap_or(usize::MAX)
                    .saturating_mul(MAILBOX_FRAMES),
            },
        );
        drop(router);
        Ok(RpcNetwork {
            journal,
            frame: self.max_frame_bytes as usize,
            queue_bytes: self.queue_bytes,
            key,
            owner,
            rpc: self.rpc.clone(),
            shared: Arc::clone(&self.shared),
        })
    }
}

/// What the networks of one runtime share.
struct Shared {
    router: Mutex<Router>,
    /// The waker of each task that waits for a packet.
    wakers: Arc<Fanout>,
    /// See [`Traffic::sent`].
    sent: AtomicU64,
}

impl Shared {
    fn router(&self) -> MutexGuard<'_, Router> {
        self.router.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next packet of the task at `key`, for the network `owner`.
    ///
    /// The owner is checked before the waker is kept: a network that
    /// another one replaced never takes the waker of the new one.
    fn poll_receive(&self, key: &Key, owner: u64, cx: &Context<'_>) -> Poll<io::Result<Packet>> {
        let mut router = self.router();
        if router
            .mailboxes
            .get(key)
            .is_none_or(|mailbox| mailbox.owner != owner)
        {
            return Poll::Ready(Err(io::Error::other(
                "another network took the address of this task",
            )));
        }
        self.wakers.set(key, cx.waker());
        let fanout = Waker::from(Arc::clone(&self.wakers));
        let mut endpoints = Context::from_waker(&fanout);
        let open = router.pump(&mut endpoints, &self.wakers);
        let mailbox = router
            .mailboxes
            .get_mut(key)
            .expect("pump keeps every mailbox");
        if let Some((packet, bytes)) = mailbox.packets.pop_front() {
            mailbox.bytes -= bytes;
            return Poll::Ready(Ok(packet));
        }
        if open {
            Poll::Pending
        } else {
            Poll::Ready(Err(io::Error::other("the rpc runtime stopped")))
        }
    }
}

/// The endpoints of a runtime and the mailboxes of its tasks.
struct Router {
    inlets: Vec<Box<dyn Inlet>>,
    mailboxes: BTreeMap<Key, Mailbox>,
    /// The number of the last network created on this runtime.
    networks: u64,
    /// See [`Traffic::received`].
    received: u64,
}

/// The packets that wait for one task, each with the size of its body, and
/// the network that owns them.
struct Mailbox {
    owner: u64,
    packets: VecDeque<(Packet, usize)>,
    /// The sum of the sizes of the bodies in `packets`.
    bytes: usize,
    /// The most bytes of bodies that may wait ([`MAILBOX_FRAMES`]).
    limit: usize,
}

impl Router {
    /// Takes every packet that came in, and puts each in the mailbox of
    /// its task. Returns `false` once every endpoint is closed: the
    /// runtime stopped.
    fn pump(&mut self, cx: &mut Context<'_>, wakers: &Fanout) -> bool {
        let mut open = false;
        for inlet in &mut self.inlets {
            loop {
                match inlet.poll(cx) {
                    Poll::Ready(Some(envelope)) => {
                        self.received += request_bytes(&envelope) as u64;
                        Self::deliver(&mut self.mailboxes, inlet.kind(), envelope, wakers);
                    }
                    Poll::Ready(None) => break,
                    Poll::Pending => {
                        open = true;
                        break;
                    }
                }
            }
        }
        open
    }

    /// Puts the packet of `envelope` in the mailbox of its task. A packet
    /// for no task of this runtime (one that is not running now), a body
    /// that does not decode, or a full mailbox (in packets or in bytes)
    /// drops it: the packet is lost.
    fn deliver(
        mailboxes: &mut BTreeMap<Key, Mailbox>,
        kind: Kind,
        envelope: Envelope,
        wakers: &Fanout,
    ) {
        let key = (envelope.journal, envelope.target);
        let Some(mailbox) = mailboxes.get_mut(&key) else {
            return;
        };
        let Some(packet) = decode(kind, &envelope.body) else {
            return;
        };
        let bytes = envelope.body.len();
        let fits = mailbox.packets.is_empty() || mailbox.bytes + bytes <= mailbox.limit;
        if mailbox.packets.len() < MAILBOX_PACKETS && fits {
            mailbox.packets.push_back((packet, bytes));
            mailbox.bytes += bytes;
            wakers.wake(&key);
        }
    }
}

/// One endpoint of the runtime, whatever its method.
trait Inlet: Send {
    fn kind(&self) -> Kind;
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<Envelope>>;
}

/// The endpoint of method `M`, for packets of `kind`.
struct Endpoint<M: RpcMethod> {
    kind: Kind,
    requests: RequestStream<M>,
}

impl<M: RpcMethod<Request = Envelope>> Inlet for Endpoint<M> {
    fn kind(&self) -> Kind {
        self.kind
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<Envelope>> {
        self.requests.poll_recv(cx).map(|request| {
            request.map(|IncomingRequest { request, reply }| {
                // A one-way request has no reply: the journal answers with
                // a packet of its own.
                reply.never_reply();
                request
            })
        })
    }
}

/// Registers the well-known endpoint of method `M` on `rpc`.
fn inlet<P: RpcProviders, M: RpcMethod<Request = Envelope>>(
    rpc: &RpcHandle<P>,
    kind: Kind,
) -> Result<Box<dyn Inlet>, RpcError> {
    let (_, requests) = rpc.register_well_known::<M>(kind.well_known(), AccessClass::Public)?;
    Ok(Box::new(Endpoint { kind, requests }))
}

/// The wakers of the tasks of one runtime. The endpoints wake this one
/// waker, and it wakes every task that waits: any task that polls takes
/// the packets of all of them, so no task sleeps on a packet that came in
/// while another one polled.
#[derive(Default)]
struct Fanout(Mutex<BTreeMap<Key, Waker>>);

impl Fanout {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Key, Waker>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set(&self, key: &Key, waker: &Waker) {
        let mut wakers = self.lock();
        match wakers.get_mut(key) {
            Some(known) if known.will_wake(waker) => {}
            Some(known) => known.clone_from(waker),
            None => {
                wakers.insert(key.clone(), waker.clone());
            }
        }
    }

    fn wake(&self, key: &Key) {
        let waker = self.lock().get(key).cloned();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn remove(&self, key: &Key) {
        self.lock().remove(key);
    }
}

impl Wake for Fanout {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let wakers: Vec<Waker> = self.lock().values().cloned().collect();
        for waker in wakers {
            waker.wake();
        }
    }
}

/// The network of one task (or one handle) of a journal, on a moonpool-rpc
/// runtime.
pub struct RpcNetwork<P: RpcProviders> {
    journal: JournalId,
    /// The `max_frame_bytes` of the runtime: a larger packet is refused
    /// with [`PacketTooLarge`].
    frame: usize,
    /// The bytes that wait on one connection of the runtime at most. Each
    /// runtime of the journal has the same bound.
    queue_bytes: u64,
    key: Key,
    /// The number of this network on its runtime.
    owner: u64,
    rpc: RpcHandle<P>,
    shared: Arc<Shared>,
}

/// The error of [`Network::send`] for a packet larger than one frame of
/// the runtime: the packet does not leave. [`frame_bytes`] bounds every
/// packet (writes, reads, the pages of the core and of a handover) within
/// its counts, so only a packet past them can get it: the retired set of a
/// journal that retired more nodes than the bound keeps room for (L21 of
/// `docs/design/known-limits.md`). A simulation treats it as a finding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PacketTooLarge {
    /// The bytes of the frame of the packet.
    pub len: usize,
    /// The `max_frame_bytes` of the runtime.
    pub frame: usize,
    /// The method of the packet, as its name.
    pub kind: String,
}

impl std::fmt::Display for PacketTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a {} packet of {} bytes is larger than the frame of the runtime ({} bytes)",
            self.kind, self.len, self.frame
        )
    }
}

impl std::error::Error for PacketTooLarge {}

impl<P: RpcProviders> RpcNetwork<P> {
    /// Sends `packet` to `to` as a one-way request.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::InvalidInput`] for an address of another crate, and
    /// [`io::ErrorKind::InvalidData`] with a [`PacketTooLarge`] for a packet
    /// larger than a frame of the runtime; the error of moonpool-rpc for a
    /// request it does not queue.
    fn send_packet(&self, to: &Address, packet: &Packet) -> io::Result<()> {
        let (socket, task) = address::parse(to)?;
        let kind = Kind::of(packet);
        let envelope = Envelope {
            journal: self.journal.0,
            target: task.to_owned(),
            body: encode(packet).map_err(io::Error::other)?,
        };
        let len = request_bytes(&envelope);
        if len > self.frame {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                PacketTooLarge {
                    len,
                    frame: self.frame,
                    kind: format!("{kind:?}"),
                },
            ));
        }
        let envelope = &envelope;
        let sent = match kind {
            kind @ Kind::Peer => self.send_as::<PeerMethod>(kind, socket, envelope),
            kind @ Kind::Match => self.send_as::<MatchMethod>(kind, socket, envelope),
            kind @ Kind::CleanUp => self.send_as::<CleanUpMethod>(kind, socket, envelope),
            kind @ Kind::Reconfigure => self.send_as::<ReconfigureMethod>(kind, socket, envelope),
            kind @ Kind::Read => self.send_as::<ReadMethod>(kind, socket, envelope),
            kind @ Kind::MatchmakerAnswer => {
                self.send_as::<MatchmakerAnswerMethod>(kind, socket, envelope)
            }
            kind @ Kind::CallAnswer => self.send_as::<CallAnswerMethod>(kind, socket, envelope),
            kind @ Kind::Operate => self.send_as::<OperateMethod>(kind, socket, envelope),
            kind @ Kind::AskFeedback => self.send_as::<AskFeedbackMethod>(kind, socket, envelope),
            kind @ Kind::Feedback => self.send_as::<FeedbackMethod>(kind, socket, envelope),
            kind @ Kind::Submit => self.send_as::<SubmitMethod>(kind, socket, envelope),
            kind @ Kind::Propose => self.send_as::<ProposeMethod>(kind, socket, envelope),
            kind @ Kind::NotLeader => self.send_as::<NotLeaderMethod>(kind, socket, envelope),
            kind @ Kind::Results => self.send_as::<ResultsMethod>(kind, socket, envelope),
            kind @ Kind::Reply => self.send_as::<ReplyMethod>(kind, socket, envelope),
            kind @ Kind::Underway => self.send_as::<UnderwayMethod>(kind, socket, envelope),
        };
        sent.map_err(io::Error::other)?;
        self.shared.sent.fetch_add(len as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Sends `envelope` on the well-known endpoint of `M`, the method of
    /// `kind`, at `socket`.
    fn send_as<M: RpcMethod<Request = Envelope>>(
        &self,
        kind: Kind,
        socket: SocketAddr,
        envelope: &Envelope,
    ) -> Result<(), RpcError> {
        let endpoint = WellKnownRef::<M>::new(
            moonpool_rpc::BootstrapAddress::Resolved(socket),
            kind.well_known(),
            AccessClass::Public,
        );
        self.rpc.client(&endpoint.at(socket)).send(envelope)
    }
}

impl<P: RpcProviders> Network for RpcNetwork<P> {
    fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
        // moonpool-rpc queues a one-way request at once: nothing to wait for.
        std::future::ready(self.send_packet(to, &packet))
    }

    /// The socket of `address`: the process that serves it, as moonpool
    /// knows it. An address that does not parse names itself.
    fn host(&self, address: &Address) -> String {
        address::host(address)
    }

    fn moving(&self, address: &Address) -> Option<Moving> {
        let (socket, _) = address::parse(address).ok()?;
        let carried = self.rpc.moving(socket)?;
        let most = self.queue_bytes.saturating_mul(2);
        Some(Moving { carried, most })
    }

    fn is_dead(&self, address: &Address) -> bool {
        let Ok((socket, _)) = address::parse(address) else {
            return false;
        };
        let monitor = self.rpc.failure_monitor();
        monitor.is_some_and(|monitor| monitor.address_state(socket) == AddressState::Failed)
    }

    async fn receive(&self) -> io::Result<Packet> {
        std::future::poll_fn(|cx| self.shared.poll_receive(&self.key, self.owner, cx)).await
    }
}

impl<P: RpcProviders> Drop for RpcNetwork<P> {
    fn drop(&mut self) {
        let mut router = self.shared.router();
        // A network that replaced this one keeps its mailbox and its waker.
        if router
            .mailboxes
            .get(&self.key)
            .is_some_and(|mailbox| mailbox.owner == self.owner)
        {
            router.mailboxes.remove(&self.key);
            self.shared.wakers.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use paros_consensus::{Message, NodeId};

    use super::*;

    /// An endpoint that hands out the envelopes put in it, then waits, or
    /// ends once it is closed.
    struct Queue {
        envelopes: Arc<Mutex<VecDeque<Envelope>>>,
        closed: bool,
    }

    impl Inlet for Queue {
        fn kind(&self) -> Kind {
            Kind::Peer
        }

        fn poll(&mut self, _cx: &mut Context<'_>) -> Poll<Option<Envelope>> {
            match self.envelopes.lock().unwrap().pop_front() {
                Some(envelope) => Poll::Ready(Some(envelope)),
                None if self.closed => Poll::Ready(None),
                None => Poll::Pending,
            }
        }
    }

    /// A waker that counts its wakes.
    #[derive(Default)]
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Count {
        fn get(&self) -> usize {
            self.0.load(Ordering::Relaxed)
        }
    }

    fn shared(closed: bool) -> (Shared, Arc<Mutex<VecDeque<Envelope>>>) {
        let envelopes = Arc::new(Mutex::new(VecDeque::new()));
        let shared = Shared {
            router: Mutex::new(Router {
                inlets: vec![Box::new(Queue {
                    envelopes: Arc::clone(&envelopes),
                    closed,
                })],
                mailboxes: BTreeMap::new(),
                networks: 0,
                received: 0,
            }),
            wakers: Arc::new(Fanout::default()),
            sent: AtomicU64::new(0),
        };
        (shared, envelopes)
    }

    /// Opens the mailbox of `task`, as `JournalRpc::network` does; returns
    /// its owner.
    fn open(shared: &Shared, task: &str) -> u64 {
        open_with(shared, task, usize::MAX)
    }

    /// Opens the mailbox of `task` that holds at most `limit` bytes of
    /// bodies; returns its owner.
    fn open_with(shared: &Shared, task: &str, limit: usize) -> u64 {
        let mut router = shared.router();
        router.networks += 1;
        let owner = router.networks;
        router.mailboxes.insert(
            key(task),
            Mailbox {
                owner,
                packets: VecDeque::new(),
                bytes: 0,
                limit,
            },
        );
        owner
    }

    fn key(task: &str) -> Key {
        (7, task.to_owned())
    }

    fn peer(ctx: u64) -> Packet {
        Packet::Peer {
            from: NodeId(1),
            message: Message::PreRead {
                reply_to: paros_consensus::membership::ReaderId(1),
                ctx,
            },
        }
    }

    fn envelope(task: &str, packet: &Packet) -> Envelope {
        Envelope {
            journal: 7,
            target: task.to_owned(),
            body: encode(packet).unwrap(),
        }
    }

    fn poll(
        shared: &Shared,
        task: &str,
        owner: u64,
        waker: &Arc<Count>,
    ) -> Poll<io::Result<Packet>> {
        let waker = Waker::from(Arc::clone(waker));
        shared.poll_receive(&key(task), owner, &Context::from_waker(&waker))
    }

    #[test]
    fn a_packet_reaches_its_task_in_order() {
        let (shared, inbox) = shared(false);
        let owner = open(&shared, "node-1");
        let count = Arc::new(Count::default());
        for ctx in 0..3 {
            inbox
                .lock()
                .unwrap()
                .push_back(envelope("node-1", &peer(ctx)));
        }
        for ctx in 0..3 {
            let Poll::Ready(Ok(packet)) = poll(&shared, "node-1", owner, &count) else {
                panic!("a packet waits");
            };
            assert_eq!(packet, peer(ctx));
        }
        assert!(poll(&shared, "node-1", owner, &count).is_pending());
    }

    #[test]
    fn a_task_that_polls_takes_and_wakes_for_the_others() {
        let (shared, inbox) = shared(false);
        let one = open(&shared, "node-1");
        let two = open(&shared, "node-2");
        let (wake_one, wake_two) = (Arc::new(Count::default()), Arc::new(Count::default()));
        assert!(poll(&shared, "node-1", one, &wake_one).is_pending());
        assert!(poll(&shared, "node-2", two, &wake_two).is_pending());
        // A packet for node 2 comes in while only node 1 polls.
        inbox
            .lock()
            .unwrap()
            .push_back(envelope("node-2", &peer(5)));
        assert!(poll(&shared, "node-1", one, &wake_one).is_pending());
        assert_eq!(wake_two.get(), 1, "node 2 is woken");
        let Poll::Ready(Ok(packet)) = poll(&shared, "node-2", two, &wake_two) else {
            panic!("the packet of node 2 waits in its mailbox");
        };
        assert_eq!(packet, peer(5));
    }

    #[test]
    fn a_replaced_network_gets_an_error_and_never_takes_the_waker() {
        let (shared, inbox) = shared(false);
        let old = open(&shared, "node-1");
        let new = open(&shared, "node-1");
        let (wake_old, wake_new) = (Arc::new(Count::default()), Arc::new(Count::default()));
        assert!(poll(&shared, "node-1", new, &wake_new).is_pending());
        assert!(matches!(
            poll(&shared, "node-1", old, &wake_old),
            Poll::Ready(Err(_))
        ));
        // The packet wakes the new network, not the old one.
        inbox
            .lock()
            .unwrap()
            .push_back(envelope("node-1", &peer(1)));
        Fanout::wake_by_ref(&shared.wakers);
        assert!(wake_new.get() >= 1, "the new network is woken");
        assert_eq!(wake_old.get(), 0, "the old network kept no waker");
        assert!(matches!(
            poll(&shared, "node-1", new, &wake_new),
            Poll::Ready(Ok(_))
        ));
    }

    #[test]
    fn a_full_mailbox_drops_a_packet() {
        let (shared, inbox) = shared(false);
        let owner = open(&shared, "node-1");
        let count = Arc::new(Count::default());
        for ctx in 0..=MAILBOX_PACKETS as u64 {
            inbox
                .lock()
                .unwrap()
                .push_back(envelope("node-1", &peer(ctx)));
        }
        let mut got = 0;
        while let Poll::Ready(Ok(_)) = poll(&shared, "node-1", owner, &count) {
            got += 1;
        }
        assert_eq!(got, MAILBOX_PACKETS);
    }

    #[test]
    fn a_mailbox_full_of_bytes_drops_a_packet() {
        let (shared, inbox) = shared(false);
        let body = envelope("node-1", &peer(0)).body.len();
        // Room for two bodies and a half: the third packet is dropped.
        let owner = open_with(&shared, "node-1", body * 5 / 2);
        let count = Arc::new(Count::default());
        for ctx in 0..3 {
            inbox
                .lock()
                .unwrap()
                .push_back(envelope("node-1", &peer(ctx)));
        }
        let mut got = 0;
        while let Poll::Ready(Ok(_)) = poll(&shared, "node-1", owner, &count) {
            got += 1;
        }
        assert_eq!(got, 2);
        // The bytes of the taken packets are free again.
        for ctx in 3..5 {
            inbox
                .lock()
                .unwrap()
                .push_back(envelope("node-1", &peer(ctx)));
        }
        let mut again = 0;
        while let Poll::Ready(Ok(_)) = poll(&shared, "node-1", owner, &count) {
            again += 1;
        }
        assert_eq!(again, 2);
        // An empty mailbox takes a packet larger than its limit.
        let small = open_with(&shared, "node-2", 1);
        inbox
            .lock()
            .unwrap()
            .push_back(envelope("node-2", &peer(9)));
        assert!(matches!(
            poll(&shared, "node-2", small, &count),
            Poll::Ready(Ok(_))
        ));
    }

    #[test]
    fn a_packet_for_no_task_or_of_bad_bytes_is_lost() {
        let (shared, inbox) = shared(false);
        let owner = open(&shared, "node-1");
        let count = Arc::new(Count::default());
        inbox
            .lock()
            .unwrap()
            .push_back(envelope("node-9", &peer(1)));
        inbox.lock().unwrap().push_back(Envelope {
            journal: 7,
            target: "node-1".to_owned(),
            body: vec![0xff; 3],
        });
        assert!(poll(&shared, "node-1", owner, &count).is_pending());
    }

    #[test]
    fn a_stopped_runtime_ends_the_receive() {
        let (shared, _inbox) = shared(true);
        let owner = open(&shared, "node-1");
        let count = Arc::new(Count::default());
        assert!(matches!(
            poll(&shared, "node-1", owner, &count),
            Poll::Ready(Err(_))
        ));
    }
}
