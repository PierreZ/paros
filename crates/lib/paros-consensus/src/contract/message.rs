//! The protocol message enum. Pure in-memory data — the core never serializes
//! it. The driver decodes inbound bytes into a [`Message`] before
//! [`crate::ColocatedNode::step`], and encodes [`crate::Ready::messages`] after
//! draining a batch.

use std::collections::BTreeMap;
use std::fmt;

use crate::journal::state::JournalState;
use crate::journal::{ClientId, Command};
use crate::links::Moving;
use crate::membership::{AcceptorConfig, ProxyId, ReaderId, ReplicaId};
use crate::types::{Ballot, NodeId, Slot};

/// A **party** to the Phase-2 exchange: the address an `Accept` asks its
/// `Accepted` sent to, and the sender a `Commit` names. A node, or a proxy
/// leader (#142) — two identity namespaces, because a proxy is not an
/// acceptor and never has a [`NodeId`]. Every other message keeps naming
/// nodes: Phase 1 is never proxied, a learner is always a node, and a
/// proxy holds nothing a catch-up could serve.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Party {
    /// A node of the pool.
    Node(NodeId),
    /// A proxy leader of the deployment.
    Proxy(ProxyId),
    /// A reader: the client side of a read.
    Reader(ReaderId),
}

impl Party {
    /// The audience a reply to this party is addressed to.
    #[must_use]
    pub(crate) fn audience(self) -> Audience {
        match self {
            Party::Node(node) => Audience::Node(node),
            Party::Proxy(proxy) => Audience::Proxy(proxy),
            Party::Reader(reader) => Audience::Reader(reader),
        }
    }

    /// The node this party is, if it is one.
    #[must_use]
    pub fn node(self) -> Option<NodeId> {
        match self {
            Party::Node(node) => Some(node),
            Party::Proxy(_) | Party::Reader(_) => None,
        }
    }
}

impl fmt::Display for Party {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Party::Node(node) => write!(f, "node:{}", node.0),
            Party::Proxy(proxy) => write!(f, "proxy:{}", proxy.0),
            Party::Reader(reader) => write!(f, "reader:{}", reader.0),
        }
    }
}

/// **Who a message is addressed to**, in the protocol's own terms rather
/// than in addresses.
///
/// The core decides *audiences*; the driver holds the deployment map that
/// turns one into a list of nodes ([`Audience::resolve`]). That split is what
/// keeps the batch small — a heartbeat to a six-node pool is one entry, not
/// six clones of the same bytes — and it is what a compartmentalized
/// deployment needs, where "the acceptors of this configuration" is a column
/// of a grid rather than a membership the sender enumerates, and "the proxy
/// this slot is delegated to" is an identity outside the pool altogether.
///
/// There is no "the proposer of ballot `b`" audience: since `Prepare` and
/// `Accept` carry an explicit `reply_to`, a reply is addressed to the party
/// the request named ([`Audience::Node`], or [`Audience::Proxy`] for a
/// delegated round), which is exactly what lets a proxied request be
/// answered without the acceptor knowing who the leader is.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Audience {
    /// One node, by id: every reply and every targeted request.
    Node(NodeId),
    /// One proxy leader, by id (#142): the delegated `Accept` a leader hands
    /// it, and the `Accepted` or `Nack` an acceptor answers it with. The
    /// variant exists because a proxy has its own identity namespace, so
    /// [`Audience::Node`] cannot name it; the driver's deployment map
    /// resolves the id to a process exactly as it resolves
    /// [`Audience::Learners`] from the pool.
    Proxy(ProxyId),
    /// One reader, by id: the answers to its `PreRead` and `Read`
    /// (`PreReadAck`, `ReadRefused`, and the reads a replica surfaces). A
    /// reader has its own namespace, as a proxy has: the driver resolves it
    /// to the address of the reader.
    Reader(ReaderId),
    /// The Phase-2 addressees of `config` in `column`
    /// ([`AcceptorConfig::phase2_addressees`]) — an `Accept`'s fan-out. A
    /// removed node is never contacted for a new ballot's accepts. The
    /// column is the one the core resolved for the round (`None` under a
    /// majority), carried here so the driver's deployment map never re-derives
    /// it: a grid addresses that one column and nothing else.
    AcceptorsOf {
        /// The configuration the round runs under.
        config: AcceptorConfig,
        /// The column the round was opened against.
        column: Option<usize>,
    },
    /// Every node of the pool — the learner fan-out (commits, beats,
    /// catch-up), which reaches spares and removed members too so every
    /// replica keeps the chosen log.
    Learners,
}

impl Audience {
    /// The nodes this audience names, given the deployment's `pool` and the
    /// sender's own id (which is never addressed: a node does not send to
    /// itself). In pool / membership order, so a batch's sends keep the order
    /// the core queued them in.
    ///
    /// A proxy audience names **no node**: a proxy lives in its own
    /// namespace, and the driver's deployment map resolves it through
    /// [`Audience::proxy`] instead.
    ///
    /// ```
    /// use paros_consensus::contract::Audience;
    /// use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
    /// use paros_consensus::NodeId;
    ///
    /// let pool = [NodeId(0), NodeId(1), NodeId(2), NodeId(3)];
    /// let me = NodeId(0);
    /// // A reply goes to one node. A beat goes to each other node of the pool.
    /// assert_eq!(Audience::Node(NodeId(2)).resolve(&pool, me), [NodeId(2)]);
    /// assert_eq!(Audience::Learners.resolve(&pool, me), [NodeId(1), NodeId(2), NodeId(3)]);
    ///
    /// // An `Accept` goes to the acceptors of its round. On a 2 x 2 grid that
    /// // is one column: slots of column 1 never reach nodes 0 and 2.
    /// let config = AcceptorConfig::new(pool.to_vec(), QuorumSystem::grid(2, 2));
    /// let column = Audience::AcceptorsOf { config, column: Some(1) };
    /// assert_eq!(column.resolve(&pool, me), [NodeId(1), NodeId(3)]);
    /// ```
    #[must_use]
    pub fn resolve(&self, pool: &[NodeId], me: NodeId) -> Vec<NodeId> {
        self.resolve_excluding(pool, Some(me))
    }

    /// [`Audience::resolve`] as a **proxy leader** sends: a proxy is
    /// nobody's peer, so nothing is filtered out — an `Accept` it fans out
    /// reaches every addressee of the column, the leader included when it
    /// sits in it, and a `Commit` reaches the whole pool.
    #[must_use]
    pub fn resolve_from_proxy(&self, pool: &[NodeId]) -> Vec<NodeId> {
        self.resolve_excluding(pool, None)
    }

    fn resolve_excluding(&self, pool: &[NodeId], me: Option<NodeId>) -> Vec<NodeId> {
        let resolved = self.resolve_unfiltered(pool, me);
        // A proxy or reader audience names no node, and a broadcast never
        // loops back.
        if self.proxy().is_some() {
            assert!(resolved.is_empty(), "a proxy audience resolves to no node");
        }
        if self.reader().is_some() {
            assert!(resolved.is_empty(), "a reader audience resolves to no node");
        }
        if let (Some(me), false) = (me, matches!(self, Audience::Node(_))) {
            assert!(
                !resolved.contains(&me),
                "a fan-out never addresses its sender"
            );
        }
        resolved
    }

    /// [`Audience::resolve_excluding`]'s answer, before its postconditions.
    fn resolve_unfiltered(&self, pool: &[NodeId], me: Option<NodeId>) -> Vec<NodeId> {
        match self {
            Audience::Node(to) => vec![*to],
            Audience::Proxy(_) | Audience::Reader(_) => Vec::new(),
            Audience::AcceptorsOf { config, column } => config
                .phase2_addressees(*column)
                .into_iter()
                .filter(|p| Some(*p) != me)
                .collect(),
            Audience::Learners => pool.iter().copied().filter(|p| Some(*p) != me).collect(),
        }
    }

    /// The proxy this audience names, if it is a proxy audience.
    #[must_use]
    pub fn proxy(&self) -> Option<ProxyId> {
        match self {
            Audience::Proxy(proxy) => Some(*proxy),
            Audience::Node(_)
            | Audience::Reader(_)
            | Audience::AcceptorsOf { .. }
            | Audience::Learners => None,
        }
    }

    /// The reader this audience names, if it is a reader audience.
    #[must_use]
    pub fn reader(&self) -> Option<ReaderId> {
        match self {
            Audience::Reader(reader) => Some(*reader),
            Audience::Node(_)
            | Audience::Proxy(_)
            | Audience::AcceptorsOf { .. }
            | Audience::Learners => None,
        }
    }
}

/// What a client asks of a replica with a [`crate::Message::Read`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ReadAt {
    /// A linearizable read (§3.4): the row answered whole on the basis
    /// bound to `since`, and `index` is the maximum of its watermarks and of
    /// the basis's fence. A replica whose own basis is newer refuses it.
    Linearizable {
        /// The read index.
        index: Option<Slot>,
        /// The ballot of the basis the reader read on.
        since: Ballot,
    },
    /// A sequential read (§3.6): at least the highest index the client
    /// wrote or read; an eventual read asks for `None`.
    AtLeast(Option<Slot>),
    /// No read: the reader asks for the replica's basis
    /// ([`crate::Message::ReadRefused`] answers it).
    Basis,
}

/// Every protocol stimulus the core understands. Peer RPCs and tick-injected
/// self-events all enter through the single [`crate::ColocatedNode::step`] router.
///
/// `#[non_exhaustive]` so later stages can add variants (e.g. a trim point,
/// reconfiguration) without a breaking change.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub enum Message {
    // ---- Phase 1 (prepare / promise), per ballot, covering a whole log suffix ----
    /// Proposer → acceptors: "promise not to accept anything below `ballot`, for
    /// every slot at or after `from_slot`." One Phase 1 per ballot covers the
    /// whole log suffix (the stable-leader optimization).
    Prepare {
        /// Where the `Promise` (or `Nack`) is addressed. The **reply address**
        /// alone: it says nothing about who owns the ballot.
        reply_to: NodeId,
        /// The ballot being prepared. Its [`Ballot::node`](crate::Ballot::node)
        /// is the candidate running this campaign, and there is deliberately
        /// no separate `leader` field beside it: Phase 1 is always run by the
        /// ballot's owner — Compartmentalized Paxos's proxy leaders take over
        /// Phase 2 only (§3.1 of the paper) — so the owner is fully determined
        /// by the ballot and an acceptor checks ownership against it.
        ballot: Ballot,
        /// First slot this prepare covers (the candidate's `chosen_index + 1`).
        from_slot: Slot,
        /// The acceptor configuration the candidate registered for `ballot`
        /// (`C_b`), so every acceptor it reaches — the members of every prior
        /// configuration and of `C_b` itself — learns the latest configuration
        /// and can register it on its own next campaign. **`None` on plain
        /// Multi-Paxos**, whose `Prepare` is exactly today's; a plain node
        /// ignores the field.
        #[cfg_attr(feature = "serde", serde(default))]
        config: Option<AcceptorConfig>,
    },
    /// Acceptor → proposer: a promise covering every slot at or after `from_slot`,
    /// reporting all previously accepted `(ballot, entry)` in that suffix so the
    /// new leader can re-propose in-flight values (gap fill).
    ///
    /// An acceptor whose floor is above `from_slot` answers a `Nack`
    /// instead: it truncated the accepted entries for `[from_slot, first_slot)`, so
    /// a Promise could not report them, and the candidate would treat those
    /// already-chosen slots as free. A candidate that far behind must recover the
    /// compacted prefix out of band.
    Promise {
        /// Sender.
        from: NodeId,
        /// The ballot promised.
        ballot: Ballot,
        /// First slot this promise covers (echoes the prepare's `from_slot`).
        from_slot: Slot,
        /// All accepted commands for slots `>= from_slot`. Empty if none.
        accepted: BTreeMap<Slot, (Ballot, Command)>,
        /// The **tri-state's third answer** (Stage 8, CTRL): slots in this page's
        /// range whose accepted value this acceptor *lost* to storage corruption
        /// but whose identity `(slot, accepted_ballot)` survived. `faulty` means
        /// silence toward the none-tally, never denial: the candidate must not
        /// treat these slots as "nothing accepted here" (a unanimous-`none`
        /// no-op fill over a misreported faulty copy is the CTRL Figure-2 bug
        /// class), and must not count this acceptor toward the full-Q1-of-`none`
        /// threshold at these slots. Disjoint from `accepted` by construction.
        #[cfg_attr(feature = "serde", serde(default))]
        faulty: BTreeMap<Slot, Ballot>,
        /// Cursor for the next bounded suffix page. `None` marks the terminal
        /// page; only then may the candidate count this acceptor in its Phase-1
        /// quorum.
        next_from_slot: Option<Slot>,
        /// The sender's **owner testimony** (the gone-node gap, PR #1064): the
        /// highest ballot at which it won Phase 1, durable
        /// ([`crate::contract::WriteOp::Phase2Opened`]). A ballot `j` of the
        /// sender above this value never opened Phase 2, and never will: the
        /// sender now promised a higher ballot, and a node wins only at its
        /// own promise. Such a ballot sent no `Accept` and holds no vote, so a
        /// candidate need not cover a configuration that only such ballots
        /// registered (`301b57d:specs/tla/abandoned-ballot/`, `Skip = "phase2"`).
        /// `None` on plain Multi-Paxos.
        #[cfg_attr(feature = "serde", serde(default))]
        won: Option<Ballot>,
    },

    // ---- Phase 2 (accept / accepted / nack) ----
    /// Proposer → acceptors, or leader → proxy leader: "accept `command` for
    /// `slot` at `ballot`."
    ///
    /// The same message plays two parts (#142). Addressed to the acceptors
    /// of a column it is the Phase-2 request itself; addressed to a proxy
    /// ([`Audience::Proxy`], `reply_to` naming that proxy) it is the
    /// **delegation** — the proxy fans exactly this message out to the
    /// column, folds the `Accepted`s the acceptors send to `reply_to`, and
    /// emits the `Commit`. A proxy ignores a delegation of a round it
    /// holds; the leader re-delegates nothing (a stalled slot gets a new
    /// round, `node/recover.rs`).
    Accept {
        /// Where the `Accepted` is addressed: the leader on a colocated
        /// round, the proxy on a delegated one. A `Nack` always goes to
        /// `leader` (frankenpaxos: the acceptor refuses to the leader).
        reply_to: Party,
        /// The node exercising `ballot`'s Phase-2 authority — the **leader
        /// hint** an acceptor adopts and a client is redirected to. It equals
        /// [`Ballot::node`](crate::Ballot::node): only the node that won a
        /// ballot drives its Phase 2. It is deliberately not `reply_to`: on a
        /// delegated round the reply party is the proxy collecting the
        /// `Accepted`s while this field still names the leader an acceptor
        /// adopts — proxy leaders are the reason the two are separate
        /// fields. On a deployment without proxies `reply_to` is
        /// `Party::Node(leader)` on every `Accept`.
        leader: NodeId,
        /// The ballot under which the command is proposed.
        ballot: Ballot,
        /// The target slot.
        slot: Slot,
        /// The proposed command (an opaque client entry or a control command).
        command: Command,
        /// The acceptor configuration `ballot` was registered with (`C_b`),
        /// on the **delegation** a matchmaker deployment's leader hands a
        /// proxy: the proxy fans out to `C_b`'s addressees and judges the
        /// decision over it, and it has no other way to learn a
        /// configuration (it takes part in no Phase 1).
        /// **`None` on plain Multi-Paxos** and on every acceptor-bound
        /// `Accept`, whose wire is unchanged; an acceptor ignores it.
        #[cfg_attr(feature = "serde", serde(default))]
        config: Option<AcceptorConfig>,
        /// On a **delegation**, the leader's chosen watermark: every slot
        /// below it is chosen, so the proxy forgets its rounds below it.
        /// `Slot(0)` (nothing to forget) on every acceptor-bound `Accept`;
        /// an acceptor ignores it.
        #[cfg_attr(feature = "serde", serde(default))]
        chosen: Slot,
        /// On a **delegation** under a grid, the column of the round: the
        /// proxy fans out to it and judges the decision over it. The leader
        /// picks it past a late column (`node/columns.rs`), and
        /// the proxy cannot derive that. `None` under a majority and on every
        /// acceptor-bound `Accept`; an acceptor ignores it.
        #[cfg_attr(feature = "serde", serde(default))]
        column: Option<usize>,
    },
    /// Acceptor → proposer: durably accepted the proposal for `slot` at `ballot`.
    Accepted {
        /// Sender.
        from: NodeId,
        /// The accepted ballot.
        ballot: Ballot,
        /// The accepted slot.
        slot: Slot,
        /// Fingerprint of the complete command accepted at `(ballot, slot)`.
        vhash: u64,
    },
    /// Acceptor → proposer: rejection of a `Prepare` or `Accept`.
    Nack {
        /// Sender.
        from: NodeId,
        /// The rejected ballot, echoed from the `Prepare`/`Accept` that was
        /// refused (matches the proposer's in-flight campaign or accept round).
        /// The winning promise does not travel with it: a `Nack` ends the
        /// refused campaign or round, and teaches only the sender's acceptor
        /// floor (`floor`). The next campaign opens above the
        /// highest ballot this node promised and above the round floor that
        /// the matchmakers taught (`round_floor`). Both rules are the trust
        /// rule (decision 30): a pooled peer is correct, so a ballot that it
        /// names is a ballot it saw, and a candidate may open above it.
        ballot: Ballot,
        /// The contested slot: the `Accept`'s slot, or the `Prepare`'s
        /// `from_slot` when a `Prepare` is refused.
        slot: Slot,
        /// The sender's acceptor floor: a floor point it heard. Below it every
        /// slot is chosen, and `f + 1` learners hold it and serve it
        /// (catch-up or `TrimmedTo`): a fact at any ballot. The receiver
        /// raises its own acceptor floor to it, so a refused candidate asks
        /// its next Phase 1 from a higher point (`301b57d:specs/tla/replica-watermark/`, `AskAgain`).
        /// Slot 0 teaches nothing. The wire formats are not frozen: peers
        /// run the same version (postcard is positional, so `serde(default)`
        /// serves only a self-describing format).
        #[cfg_attr(feature = "serde", serde(default))]
        floor: Slot,
    },

    // ---- Learning ----
    /// Any → any: `command` is chosen for `slot` (decided at `ballot`). The
    /// leader's decision on its own tally, or a proxy leader's on the
    /// delegated round it folded (#142) — a learner treats the two alike,
    /// and a leader that delegated the round closes it on this message.
    Commit {
        /// Sender: the deciding leader, or the proxy that folded the round.
        from: Party,
        /// The ballot at which the command was chosen.
        ballot: Ballot,
        /// The chosen slot.
        slot: Slot,
        /// The chosen command (an opaque client entry or a control command).
        command: Command,
    },

    // ---- Catch-up (commit replay) ----
    /// Lagging node → an up-to-date peer: "I am behind; send me every decided slot
    /// at or after `from_slot`." A follower emits this when a `Heartbeat.commit`
    /// (or a `Commit` it received out of order) reveals decided slots beyond its
    /// own contiguous chosen prefix — the hole a missed `Accept`+`Commit` pair
    /// leaves that no re-send would otherwise fill.
    CatchUpRequest {
        /// Sender (where the response is addressed).
        from: NodeId,
        /// First slot the requester still needs (its `chosen_index + 1`).
        from_slot: Slot,
        /// The first client of the client table that the requester still
        /// needs from a trim point that it takes in pages
        /// ([`Message::TrimmedTo::next`]); `None` asks from the first row.
        /// A server whose floor is at or below `from_slot` ignores it.
        table_from: Option<ClientId>,
    },
    /// An up-to-date peer → the lagging requester: the decided `(ballot, entry)`
    /// per slot for a bounded range at or after the request's `from_slot`. Every
    /// entry is already **chosen** on the server (quorum-decided, durable), so the
    /// requester may learn it directly — the same safety `Commit` relies on. The
    /// choosing `ballot` is carried so the learner records it authoritatively
    /// (mirroring [`Message::Promise`]'s `accepted`).
    ///
    /// Pages cut small by their byte budget cross several to one request
    /// ([`CATCHUP_ANSWER`](crate::contract::limits::CATCHUP_ANSWER)): the
    /// requester asks for the next ones when it holds the last.
    CatchUpResponse {
        /// Sender (the serving peer).
        from: NodeId,
        /// Decided commands by slot, contiguous from the request's `from_slot`.
        entries: BTreeMap<Slot, (Ballot, Command)>,
        /// On the page that ends the answer, the `from_slot` of the request
        /// that it answers (or the first slot of a push that nobody asked for).
        /// `None` on a page that another one of the same answer follows.
        ends: Option<Slot>,
    },

    // ---- Below the trim point (#186) ----
    /// An up-to-date peer → a requester whose needed prefix sits **below the
    /// server's trim point** (it was trimmed, so no
    /// [`CatchUpResponse`](Message::CatchUpResponse) can replay it): "the log
    /// below `point` is gone here." The requester jumps its chosen index to
    /// `point - 1` and its floor to `point`, drops what it held below, seals
    /// the ledger it is handed, and catches up from `point` like any laggard.
    ///
    /// It carries **no bytes and no ballot**, and the requester's promise does
    /// not move (#180's rule): everything below the trim point is chosen, the
    /// application that folded it lives in the client, and a trim point is
    /// replicated by consensus (a decided `Truncate`), so the only facts a
    /// laggard needs are where the retained log starts and the journal
    /// state sealed over what it will never walk.
    TrimmedTo {
        /// Sender (the serving peer).
        from: NodeId,
        /// The serving peer's trim point: its first retained slot. Everything
        /// below it is chosen.
        point: Slot,
        /// The journal state the serving peer's log folded to below `point`
        /// (#204): those slots never reach the requester, so without this its
        /// journal fold would restart from nothing and judge every later write
        /// against the wrong writer and the wrong next position. Its client
        /// table holds one page: the rows from `start` on, at most
        /// [`Limits::table_page`](crate::contract::limits::Limits::table_page)
        /// of them. A requester ignores a page of more than
        /// [`TABLE_PAGE`](crate::contract::limits::TABLE_PAGE) rows.
        state: JournalState,
        /// The first client of this page: `None` for the first page.
        start: Option<ClientId>,
        /// The first client of the next page, `None` on the last page. One
        /// request brings several small pages
        /// ([`Limits::table_answer`](crate::contract::limits::Limits::table_answer)): the
        /// requester asks for the next ones after the last of them
        /// ([`Message::CatchUpRequest::table_from`]), and jumps only once it holds every page of one point.
        next: Option<ClientId>,
    },

    // ---- Liveness ----
    /// Leader → peers: a liveness beat carrying the leader's commit index so
    /// followers advance their chosen prefix. Broadcast on the leader's tick
    /// cadence, never received by its sender. The leader also sends it to
    /// each proxy: its ballot and commit index let a proxy forget rounds.
    Heartbeat {
        /// The leader heartbeating.
        from: NodeId,
        /// The leader's current ballot (lets a follower adopt or refuse it).
        ballot: Ballot,
        /// The leader's highest contiguous chosen slot, or `None` when it has
        /// chosen nothing at all. The `Option` is load-bearing: `Slot(0)` is a
        /// real log position, so it cannot double as "no log position". Encoding
        /// the empty prefix as a bare `Slot(0)` made a leader that had chosen its
        /// *first* slot indistinguishable on the wire from a leader with nothing,
        /// and a follower missing exactly that slot read the beat as "no lag" and
        /// never pulled (#56).
        commit: Option<Slot>,
        /// The configuration the leader's ballot runs with, so a follower that
        /// missed the `Prepare` (down or partitioned through the election)
        /// still learns the latest configuration from ordinary beats.
        /// **`None` on plain Multi-Paxos**; a plain node ignores the field.
        #[cfg_attr(feature = "serde", serde(default))]
        config: Option<AcceptorConfig>,
        /// The leadership's fence ([`crate::quorum_read::ReadBasis::fence`], #260): with
        /// `config`, the read basis a follower judges its quorum reads over.
        /// Meaningful only beside a `config`; **`None` on plain
        /// Multi-Paxos**.
        #[cfg_attr(feature = "serde", serde(default))]
        fence: Option<Slot>,
        /// The GC floor this leadership made effective at a matchmaker
        /// quorum ([`crate::node::ColocatedNode::gc_effective`]), once it has
        /// one: the evidence a removed member needs to stop answering
        /// ([`crate::node::ColocatedNode::may_retire`]), carried to the whole
        /// pool on the beat as the configuration is. **`None` on plain
        /// Multi-Paxos**, and until the floor is effective.
        #[cfg_attr(feature = "serde", serde(default))]
        gc_floor: Option<Ballot>,
        /// The leader's **floor point** (`crate::replica::report`): the
        /// lowest watermark of the `f + 1` replicas that reported highest.
        /// Every slot below it is chosen and held by one of them, so an
        /// acceptor raises its floor to it and drops its votes below
        /// (`301b57d:specs/tla/replica-watermark/`, `RaiseFloor`). `Slot(0)` until
        /// `f + 1` replicas reported.
        #[cfg_attr(feature = "serde", serde(default))]
        floor: Slot,
        /// The number of this beat: how many beats its sender broadcast
        /// since it booted, this one included. A replica of the tier echoes
        /// it with the ballot ([`Message::ChosenWatermark`]), so the leader
        /// orders the answers of a place of the tier. A learner answers a copy
        /// of a beat, and starts no catch-up for it. Zero is no number.
        #[cfg_attr(feature = "serde", serde(default))]
        beat: u64,
    },

    // ---- Leaderless reads (Paxos Quorum Reads, #143) ----
    /// Reader → a **Phase-1 quorum** of acceptors (a row of a grid; the
    /// whole membership under a majority): "what is the highest slot you
    /// have voted in?" — the first half of a **quorum read**
    /// (Compartmentalized Paxos §3.4, [`crate::reader::Reader`]).
    /// Fire-and-forget, never re-sent: a round whose row does not answer
    /// within the read window is dropped, and the client asks again.
    /// Carries no ballot and no configuration: the reader tallies the
    /// answers over the configuration of its basis, and does not count an
    /// answer that names a newer ballot.
    PreRead {
        /// The reader the `PreReadAck` is addressed to.
        reply_to: ReaderId,
        /// The reader's correlation token, echoed by the ack.
        ctx: u64,
    },
    /// Acceptor → the reader: its **vote watermark**
    /// (`crate::acceptor::Acceptor::vote_watermark`) — the highest slot
    /// it has voted in, `None` on a log that never voted. No durable
    /// obligation: the ack claims "I have voted this high", a fact the
    /// durable log already holds, and a replica serves the read only once
    /// it executed the maximum over the quorum.
    PreReadAck {
        /// The answering acceptor.
        from: NodeId,
        /// The read's correlation token, echoed.
        ctx: u64,
        /// The acceptor's vote watermark.
        watermark: Option<Slot>,
        /// The read fence of the answering node, on a matchmaker
        /// deployment: its durable promise, or the ballot of the
        /// configuration it believes in force when that is higher. The
        /// reader does not count an answer when this is above the basis of
        /// its round: a campaign above the basis reached this node,
        /// and its leadership may have chosen a write under a configuration
        /// whose columns the read's row need not meet. `None` on plain
        /// Multi-Paxos, whose configuration never moves.
        #[cfg_attr(feature = "serde", serde(default))]
        config_since: Option<Ballot>,
    },
    /// Reader → a replica (a `ReplicaNode`, or a node through its own
    /// replica): `Read<x, i>` of Compartmentalized Paxos §3.4, for the reads
    /// `ctxs` of one batch. The replica holds them until it executed the
    /// index `at` names, then surfaces each as a
    /// [`crate::quorum_read::ReadState`], and its driver answers the reader.
    /// A replica whose basis is newer than a linearizable read's answers
    /// [`Message::ReadRefused`] instead, and so does every replica with a
    /// basis to a [`ReadAt::Basis`] ask.
    Read {
        /// The reader that sent it.
        reply_to: ReaderId,
        /// The reader's tokens, one for each read of the batch.
        ctxs: Vec<u64>,
        /// What the reader asks.
        at: ReadAt,
    },
    /// Replica → the reader: the replica's read basis
    /// ([`crate::quorum_read::ReadBasis`]), newer than the basis of the reads
    /// `ctxs` (empty: the answer to a [`ReadAt::Basis`] ask). The reader
    /// learns it and reads again on it.
    ReadRefused {
        /// The answering replica.
        from: NodeId,
        /// The refused reads.
        ctxs: Vec<u64>,
        /// The configuration of the basis.
        config: AcceptorConfig,
        /// The won ballot the configuration is bound to.
        since: Ballot,
        /// The fence of that leadership.
        fence: Option<Slot>,
    },

    /// Follower → leader: acknowledges a [`Message::Heartbeat`] whose ballot the
    /// follower accepts (its promise is at or below it), echoing its ballot.
    /// The acks at the leader's current ballot refill its `CheckQuorum` window,
    /// report the follower's vote watermark to the leader's `Noop` fill and,
    /// on a matchmaker deployment, feed its GC fence. Carries no durable
    /// obligation: the ack claims only "my promise is at or below `ballot`
    /// right now" and facts that the follower's durable log already holds.
    HeartbeatAck {
        /// The acknowledging follower.
        from: NodeId,
        /// The heartbeat's ballot, echoed.
        ballot: Ballot,
        /// The follower's acceptor floor, on a matchmaker deployment: what
        /// the leader's garbage collection (#123, MMP §3.5 scenario 3)
        /// counts toward "a Phase-2 quorum of `C_b` refuses a Phase 1 below
        /// my fence". Absent on plain Multi-Paxos, which has no GC.
        #[cfg_attr(feature = "serde", serde(default))]
        floor: Option<Slot>,
        /// The follower's vote watermark
        /// (`crate::acceptor::Acceptor::vote_watermark`), `None` on a log
        /// that never voted. A vote at or past the leader's frontier is an
        /// orphan of an earlier ballot that the leader's Phase-1 quorum did
        /// not hold, and a leaderless read that counts it waits until the
        /// slot is chosen: the leader fills it with a `Noop` (#1709 (orphan
        /// vote blocks reads); the replica report of frankenpaxos's
        /// `ChosenWatermark`).
        #[cfg_attr(feature = "serde", serde(default))]
        watermark: Option<Slot>,
        /// The watermark of the follower's replica (frankenpaxos's
        /// `ChosenWatermark`): every slot below it is learned, readable and
        /// on disk there, synced before the ack left (`WriteOp::Report`).
        /// The leader's floor point counts it when the configuration in
        /// force has no replica tier.
        #[cfg_attr(feature = "serde", serde(default))]
        chosen_watermark: Slot,
        /// What the disk of the follower carried so far, while the follower
        /// waits for it and it still works. The core sends `None`: only the
        /// driver knows its disk, and sets it on a copy of the ack that leaves
        /// in such a wait. The leader counts that disk as a link behind the
        /// one of the follower ([`crate::links`]).
        #[cfg_attr(feature = "serde", serde(default))]
        disk: Option<Moving>,
        /// The heartbeat's number, echoed: how far the follower heard. The
        /// leader sends no slot to a grid column with a member that is behind
        /// the others (`node/columns.rs`).
        #[cfg_attr(feature = "serde", serde(default))]
        beat: u64,
    },

    /// A replica of the tier → the leader whose beat it heard: its
    /// watermark (frankenpaxos's `ChosenWatermark`, Compartmentalized Paxos
    /// §3.3). Every slot below `watermark` is learned, readable and on disk
    /// at the replica, synced before this message left
    /// (`WriteOp::Report`). The leader's floor point counts the reports of
    /// the tier of the configuration in force that answer its own beats, and
    /// keeps the answer to the latest beat of each place: a place of the
    /// tier can get a new store, which holds less than the lost one. No
    /// durable obligation at the leader.
    ChosenWatermark {
        /// The replica's address (outside the pool).
        from: NodeId,
        /// The replica's place in the tier.
        replica: ReplicaId,
        /// The ballot of the beat it answers, echoed.
        ballot: Ballot,
        /// The number of the beat it answers, echoed.
        beat: u64,
        /// The replica's watermark.
        watermark: Slot,
    },

    // ---- Recovery (the `Recover` of frankenpaxos's Compartmentalized MultiPaxos) ----
    /// A learner → the leader it follows: "my log has stalled at `slot`;
    /// run a new round." A learner sends it when its first unchosen slot
    /// stays put for one election timeout while it knows a chosen slot
    /// above it (a hole). The leader at `ballot` answers with a fresh
    /// ballot: its Phase 1 reports what any acceptor voted at `slot` and
    /// its gap fill proposes a `Noop` where nothing was voted, so the hole
    /// closes with no `Accept` re-send. The leader ignores a `Recover`
    /// below its own first unchosen slot: the learner pulls that range
    /// from a peer instead (`301b57d:specs/tla/grid-recover/`, rule 2).
    Recover {
        /// Sender: the stalled learner.
        from: NodeId,
        /// The leader ballot the learner follows. A `Recover` at any other
        /// ballot is stale and ignored.
        ballot: Ballot,
        /// The learner's first unchosen slot.
        slot: Slot,
    },

    /// Proxy leader → the leader whose beat it heard: it runs, and `beat` is
    /// how far it heard. In half of the rounds the leader hands no slot to
    /// a proxy leader that is behind the others (`node/proxies.rs`). No durable obligation: a proxy
    /// leader holds nothing durable.
    ProxyHeartbeatAck {
        /// The proxy leader.
        from: ProxyId,
        /// The heartbeat's ballot, echoed.
        ballot: Ballot,
        /// The heartbeat's number, echoed.
        beat: u64,
        /// The links between the proxy leader and the acceptors of its open
        /// rounds on which data still moves, each by its acceptor
        /// ([`crate::links`]). The leader does not see those links.
        moving: BTreeMap<NodeId, Moving>,
    },
}

impl Message {
    /// The party that sent this message: the `from` of a reply, the
    /// `reply_to` of a request (a `Prepare`, an `Accept` or a `PreRead`
    /// names its sender as the place its answer goes). A delegated `Accept`
    /// and a proxy's `Commit` name a proxy, a `PreRead` and a `Read` name a
    /// reader, and every other message names a node.
    ///
    /// ```
    /// use paros_consensus::contract::Party;
    /// use paros_consensus::membership::ReaderId;
    /// use paros_consensus::Message;
    ///
    /// let message = Message::PreRead { reply_to: ReaderId(1), ctx: 7 };
    /// assert_eq!(message.sender(), Party::Reader(ReaderId(1)));
    /// ```
    #[must_use]
    pub fn sender(&self) -> Party {
        match self {
            Message::Prepare { reply_to, .. } => Party::Node(*reply_to),
            Message::PreRead { reply_to, .. } | Message::Read { reply_to, .. } => {
                Party::Reader(*reply_to)
            }
            Message::Accept { reply_to, .. } => *reply_to,
            Message::Commit { from, .. } => *from,
            Message::ProxyHeartbeatAck { from, .. } => Party::Proxy(*from),
            Message::Promise { from, .. }
            | Message::Accepted { from, .. }
            | Message::Nack { from, .. }
            | Message::Recover { from, .. }
            | Message::CatchUpRequest { from, .. }
            | Message::CatchUpResponse { from, .. }
            | Message::TrimmedTo { from, .. }
            | Message::Heartbeat { from, .. }
            | Message::PreReadAck { from, .. }
            | Message::ReadRefused { from, .. }
            | Message::HeartbeatAck { from, .. }
            | Message::ChosenWatermark { from, .. } => Party::Node(*from),
        }
    }

    /// The acceptor configuration that this message carries, if any: the
    /// `C_b` of a `Prepare`, the configuration of a delegated `Accept` and
    /// of a `Heartbeat` on a matchmaker deployment, and the basis of a
    /// `ReadRefused`. A driver reads the endpoints of its members here
    /// ([`AcceptorConfig::endpoints`]) to learn where they are, and admits
    /// them to the pool before it steps the message (#1869 (pool refills)).
    ///
    /// ```
    /// use paros_consensus::membership::ReaderId;
    /// use paros_consensus::Message;
    ///
    /// let message = Message::PreRead { reply_to: ReaderId(1), ctx: 7 };
    /// assert_eq!(message.config(), None);
    /// ```
    #[must_use]
    pub fn config(&self) -> Option<&AcceptorConfig> {
        match self {
            Message::Prepare { config, .. }
            | Message::Accept { config, .. }
            | Message::Heartbeat { config, .. } => config.as_ref(),
            Message::ReadRefused { config, .. } => Some(config),
            Message::Promise { .. }
            | Message::Accepted { .. }
            | Message::Nack { .. }
            | Message::Commit { .. }
            | Message::Recover { .. }
            | Message::CatchUpRequest { .. }
            | Message::CatchUpResponse { .. }
            | Message::TrimmedTo { .. }
            | Message::PreRead { .. }
            | Message::PreReadAck { .. }
            | Message::Read { .. }
            | Message::HeartbeatAck { .. }
            | Message::ProxyHeartbeatAck { .. }
            | Message::ChosenWatermark { .. } => None,
        }
    }

    /// The name of the variant, for a trace, a log line or a metric label:
    /// `"Prepare"`, `"Accept"`, `"Commit"`, and so on. One name for each
    /// variant, and the name never changes with the fields.
    ///
    /// ```
    /// use paros_consensus::membership::ReaderId;
    /// use paros_consensus::Message;
    ///
    /// let message = Message::PreRead { reply_to: ReaderId(1), ctx: 7 };
    /// assert_eq!(message.kind(), "PreRead");
    /// ```
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Message::Prepare { .. } => "Prepare",
            Message::Promise { .. } => "Promise",
            Message::Accept { .. } => "Accept",
            Message::Accepted { .. } => "Accepted",
            Message::Nack { .. } => "Nack",
            Message::Commit { .. } => "Commit",
            Message::Recover { .. } => "Recover",
            Message::CatchUpRequest { .. } => "CatchUpRequest",
            Message::CatchUpResponse { .. } => "CatchUpResponse",
            Message::TrimmedTo { .. } => "TrimmedTo",
            Message::Heartbeat { .. } => "Heartbeat",
            Message::PreRead { .. } => "PreRead",
            Message::PreReadAck { .. } => "PreReadAck",
            Message::Read { .. } => "Read",
            Message::ReadRefused { .. } => "ReadRefused",
            Message::HeartbeatAck { .. } => "HeartbeatAck",
            Message::ProxyHeartbeatAck { .. } => "ProxyHeartbeatAck",
            Message::ChosenWatermark { .. } => "ChosenWatermark",
        }
    }
}

#[cfg(test)]
mod tests;
