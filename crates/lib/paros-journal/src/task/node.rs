//! The loop of a node: a `ColocatedNode` of paros-consensus, its storage,
//! its network and its clock, and what the node does with the matchmaker
//! set, which a journal controller owns ([`handover`]).

mod handover;
mod passes;
mod patience;
pub(super) mod repeat;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use moonpool_buggify::{buggify_fault_with_prob, buggify_with_prob, hint};
use paros_consensus::contract::feedback::MatchmakerFeedback;
use paros_consensus::contract::limits::READ_TTL_TICKS;
use paros_consensus::contract::message::{Audience, Party};
use paros_consensus::contract::write::Bound;
use paros_consensus::journal::{ClientId, Command, Op, Request, RequestId};
use paros_consensus::matchmaker::ToMatchmaker;
use paros_consensus::membership::{AcceptorConfig, QuorumSystem, ReaderId};
use paros_consensus::node::{AdoptResult, OrderResult, ProposeResult, ReconfigureRefusal};
use paros_consensus::replica::Committed;
use paros_consensus::{Ballot, ColocatedNode, Message, NodeId, Slot, WriteOp};
use paros_metrics::Metrics;

use self::patience::Patience;
use self::repeat::LastBeat;
use crate::config::{Address, AddressBook, JournalConfig, Replication, Role};
use crate::numbers::{Holds, NodeNumbers};
use crate::ports::{Clock, LearnedStorage, Network, Random};
use crate::race::{First, first};
use crate::shard;
use crate::task::counted::Counted;
use crate::task::disk_wait::{Around, DiskWait, is_full_batch, learn_places};
use crate::task::pages::Pages;
use crate::task::reads::{Reads, Taken, page, page_in_memory};
use crate::task::relaxed::Relaxed;
use crate::task::rests::Rests;
use crate::task::underway::{self, Wanted};
use crate::task::{
    TAKE_AT_ONCE, TaskError, announce_to, ask_for_members, next_beat_after, send_results,
};
use crate::wire::{
    ChangeRefusal, ClientAnswer, ClientCall, Feedback, Members, Packet, PageAsk, RetireWait,
};
use passes::Passes;

/// Runs `$work`, a call of the storage of `$node`, as [`DiskWait::during`] does, with
/// the calls `$held`. A macro, because the call borrows the storage and the wait
/// borrows the rest of the node.
macro_rules! in_disk_wait {
    ($node:ident, $held:expr, $work:expr) => {{
        let held = $held;
        let around = Around {
            alive: || None,
            book: &mut $node.book,
            network: &$node.network,
            clock: &$node.clock,
            config: $node.config,
            progress: $node.storage.progress(),
        };
        let last_beat = $node.last_beat.held_by(&$node.core);
        $node.disk_wait.during(around, last_beat, held, $work).await
    }};
}

/// What a leader declared ([`Node::declare`]): the hosts of each
/// configuration in force, oldest first, and last the configuration it
/// leads with or the target of its move.
type Declared = Vec<Vec<shard::Placed>>;

/// A batch that this node proposed, until its replica applies the slot or for
/// [`Tunables::pending_ticks`](crate::config::Tunables::pending_ticks).
struct Proposed {
    command: Command,
    /// The members of the configuration in force when the batch came: a
    /// slot chosen under other members crossed a move. (A new ballot with
    /// the same members is an election, not a move.)
    members: Vec<NodeId>,
    /// The tick of the node when the batch came.
    since: u64,
    /// The time of the node when the batch came.
    at: Duration,
    /// The ballot that this node led at when it proposed the batch.
    ballot: Ballot,
    /// The grid column that the leader picked for the slot at `ballot`.
    column: Option<usize>,
}

/// The requests of `requests` that no slot of `proposed` at or above
/// `unchosen`, the first slot this node does not know chosen, holds at
/// `ballot`, the ballot that the node leads at now. A handle sends a
/// request again after `Tunables::resend` with no reply, and a batcher
/// sends each copy on: a leader that proposed each copy in a new slot
/// would fill its pipeline with copies when a persist is slower than the
/// resend, and each write would wait behind the copies of the others. A
/// request of a slot that this node proposed at its current ballot is in
/// flight: the slot is chosen with it or the node leaves that ballot (a
/// new round of `node/recover.rs` of paros-consensus is a new ballot), so
/// its reply comes from that slot. A slot below `unchosen` is chosen, and
/// this node may never walk it (a `TrimmedTo` jumps past it), so its
/// requests go on and the client table answers a copy. A request of no client
/// ([`paros_consensus::journal::ClientId::UNSET`]) has no identity and
/// always goes on.
fn not_in_flight(
    proposed: &BTreeMap<Slot, Proposed>,
    ballot: Ballot,
    unchosen: Slot,
    requests: Vec<Request>,
) -> Vec<Request> {
    let in_flight: BTreeSet<(ClientId, RequestId)> = proposed
        .range(unchosen..)
        .map(|(_, proposed)| proposed)
        .filter(|proposed| proposed.ballot == ballot)
        .flat_map(|proposed| proposed.command.requests())
        .map(|request| (request.client, request.id))
        .collect();
    requests
        .into_iter()
        .filter(|request| {
            request.client == ClientId::UNSET || !in_flight.contains(&(request.client, request.id))
        })
        .collect()
}

/// A move that this leader started for an operator: its answer waits
/// until a matchmaker quorum registered the move's ballot.
struct Moving {
    /// Where the answer goes: the handle.
    reply_to: Address,
    /// The id of the call.
    id: u64,
    /// The ballot of the move: the next step of the leader's ballot, or
    /// the fresh round of the campaign that moves.
    ballot: Ballot,
    /// The tick of the node when the call came.
    since: u64,
}

/// The most ticks for which a simulation holds the garbage collection of
/// one ballot of a node ([`Node::holds_gc`]): 10 s at the default tick.
const GC_HOLD_TICKS: u64 = 200;

/// Where a move started at `moving` stands for a node at `ballot` that
/// leads or not ([`Node::answer_moves`]).
#[derive(Debug, PartialEq, Eq)]
enum MoveState {
    /// The node runs at the move's round, and no matchmaker quorum
    /// registered the move yet.
    Waits,
    /// The node leads at the move's round, at its step or later.
    Registered,
    /// The node runs at another round: a later leader deposed it.
    Deposed,
}

fn move_state(ballot: Ballot, leads: bool, moving: Ballot) -> MoveState {
    if (ballot.round, ballot.node) != (moving.round, moving.node) {
        MoveState::Deposed
    } else if leads && ballot.step >= moving.step {
        MoveState::Registered
    } else {
        MoveState::Waits
    }
}

/// Where a node stands to the configuration of its next campaign, for the
/// range of its election timeout ([`Node::election_range`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// In it, leader or not.
    Member,
    /// Outside it, and it does not lead.
    Spare,
    /// Outside it, and it leads: a move took it out, or it won an election.
    LeaderOutside,
}

/// The node, and the calls that wait on it.
struct Node<'a, S, N, C, M: Metrics> {
    id: NodeId,
    config: &'a JournalConfig,
    /// Where each node is: the nodes of `config`, and each node that a
    /// configuration this node saw names with its address (#1869 (pool
    /// refills)). Each node that the book learns joins the pool of the
    /// core.
    book: AddressBook,
    core: ColocatedNode,
    storage: S,
    /// The learned slots that wait for the next sync.
    relaxed: Relaxed,
    network: N,
    clock: C,
    /// The last beat that this node sent as a leader, or its last answer to
    /// one.
    last_beat: LastBeat,
    /// What the node says and hears while it waits for its disk.
    disk_wait: DiskWait,
    /// The calls proposed in a slot, by slot.
    proposed: BTreeMap<Slot, Proposed>,
    /// The client calls that this node took, by sender and call id, with
    /// the tick when each came ([`Node::take_once`]).
    taken: BTreeMap<(Address, u64), u64>,
    /// The readers (Compartmentalized Paxos §3.4) that sent this node a
    /// `PreRead` or a `Read`, and the reads that wait, for the core or for the
    /// disk: the core answers a reader by its name, and the node sends the
    /// answer to the address the reader last sent from.
    reads: Reads,
    /// The moves whose answer waits on their registration.
    moving: Vec<Moving>,
    /// The pages of the chosen log on their way to each peer.
    pages: Pages,
    /// The configurations that this node last declared to a simulation as
    /// the leader ([`Declared`]).
    declared: Option<Declared>,
    /// On a grid journal, the columns that this node picked as the leader for
    /// writes that it then learned chosen: the probe of a grid that spreads its
    /// slots over every column. The probe fires once the count reaches the
    /// number of columns, and every configuration of a grid journal has
    /// the same columns.
    grid_columns: BTreeSet<usize>,
    /// The floors at which an operator's retirement asked the matchmakers
    /// to check this node. The node retires on its own once `may_retire`
    /// holds on one of them: the controller orders no more `Retire` once
    /// the matchmakers checked the node, so the node decides.
    retiring: BTreeSet<Ballot>,
    /// The passes of the scrub that must still end before the node reports
    /// its store whole.
    passes: Passes,
    /// The rests of the scrub. A node that owes a pass does not rest after
    /// a whole one.
    rests: Rests,
    /// The storage read nothing at the last scrub, although a pass was due
    /// soon: it waits for a write, and keeps the pace of a member.
    waits: bool,
    /// For each controller and each node, by its address, the tick of its
    /// last ask for feedback (a controller), or of the last announcement
    /// to it ([`Node::announce`]).
    asked: BTreeMap<Address, u64>,
    /// For each matchmaker and each controller, by its address, the tick
    /// when this node last asked it where the members are
    /// ([`Node::announce`]).
    guided: BTreeMap<Address, u64>,
    /// The ballot of the configuration in force that the book last learned
    /// the addresses of ([`Node::learn_from_core`]).
    learned: Option<Ballot>,
    /// For each node that announced itself to this node, the leader that
    /// this node passed the announcement on to last, and the ballot this
    /// node followed then ([`Node::admit`]). A node that the journal took
    /// into a configuration leaves it ([`Node::learn_addresses`]).
    relayed_to: BTreeMap<NodeId, (Address, Ballot)>,
    /// How long this node waits for a leader before it campaigns.
    patience: Patience,
    /// Whether a leader lasted since the last draw of a timeout, after this
    /// node waited longer than the first range.
    lasts: bool,
    /// The place of this node when it last drew a timeout; `None` before
    /// the first draw.
    drawn: Option<Place>,
    /// The ballot at which a simulation last drew whether this node holds
    /// its garbage collection, the draw, and the tick of the draw; `None`
    /// before the first.
    gc_hold: Option<(Ballot, bool, u64)>,
    /// Whether there may be more to do with no packet and no beat
    /// ([`Node::drain_and_open_page`]): the node drained a batch or read old
    /// records since it last opened a page, so the core may have one more, or a
    /// reader waits for a page from the disk.
    drained: bool,
    numbers: NodeNumbers<M>,
    /// The round of the last campaign in `numbers`.
    counted: u64,
}

/// What the loop does after an input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flow {
    /// Take the next input.
    Go,
    /// The node retired: the task ends.
    Retired,
}

/// Runs node `id` of the journal until it retires, or its storage or its
/// network fails.
///
/// The node boots from `storage`: a storage that holds only its identity
/// mark is a new node of the pool (a member of the first configuration, or a spare),
/// a storage that a crash left is the same node again. It then takes one
/// input at a time and beats every
/// [`Tunables::tick`](crate::config::Tunables::tick).
///
/// **The identity mark.** The program formats the storage of a node once,
/// when it creates the node: the storage then holds the `Config` of the
/// node, with its id and its journal. A storage that holds no mark (a wiped disk, or one
/// that was never formatted) loads as `None`, and the node does not run:
/// [`TaskError::Blank`]. A node that lost its disk forgot its promises and
/// its votes, so its old id would break the safety of the journal. The
/// program then runs [`run_lost_node`] under the old id, so that a journal
/// controller learns at once that the node is lost and replaces it first
/// ([`crate::task::run_controller`]), and it may give the machine a new
/// id, as a spare. A store that refuses on evidence of damage lost the
/// node the same way.
/// The core never books a removed id again, so the new id is the only way
/// back.
///
/// It returns `Ok(())` when it retired ([`ClientCall::Retire`]): no
/// configuration needs it any more, and the matchmakers refuse every later
/// one that names it. A program does not run a retired node again. One
/// that does gets a node that boots from the retired storage: it can still
/// send messages, but no configuration takes it as a member again.
///
/// It records its numbers into `metrics` ([`crate::numbers`]): give
/// [`NoMetrics`](paros_metrics::NoMetrics) to have none.
///
/// # Errors
///
/// The storage or the network failed ([`TaskError`]): a storage I/O that
/// takes more than
/// [`Tunables::storage_timeout`](crate::config::Tunables::storage_timeout)
/// fails ([`Storage`](crate::ports::Storage)). Or the journal has no node `id`, or the storage holds no
/// identity mark, or the mark of another node or of another journal.
///
/// # Panics
///
/// When a tunable is below its floor
/// ([`Tunables::assert_valid`](crate::config::Tunables::assert_valid)).
pub async fn run_node<S, I, N, C, R, M>(
    config: &JournalConfig,
    id: NodeId,
    mut storage: S,
    network: N,
    clock: C,
    random: R,
    metrics: M,
) -> Result<(), TaskError>
where
    S: LearnedStorage<Image = Option<I>>,
    I: paros_consensus::Storage,
    N: Network,
    C: Clock,
    R: Random,
    M: Metrics + Clone,
{
    if !config.nodes.contains_key(&id) {
        return Err(TaskError::NotInJournal(Role::Node(id)));
    }
    config.tunables.assert_valid();
    storage.keep_recent(config.core_limits().window_bytes);
    let Some(image) = storage.load().await.map_err(TaskError::Storage)? else {
        probe!(reachable, "paros-journal: a node refuses a blank storage");
        return Err(TaskError::Blank(id));
    };
    let (holds, of) = {
        let mark = image.initial_state().1;
        (mark.id, mark.journal)
    };
    if holds != id || of != config.journal {
        return Err(TaskError::NotItsStorage {
            id,
            journal: config.journal,
            holds,
            of,
        });
    }
    // The format marker records no count: the core boots with the counts
    // of the journal now.
    let counted = Counted {
        image: &image,
        proxy_count: config.proxy_leaders.len(),
        replica_count: config.replicas.len(),
    };
    let core = ColocatedNode::new(&counted, config.core_limits())
        .with_unbatcher_count(config.unbatchers.len());
    drop(image);
    shard::boot_node(config, id, core.acceptor().promised());
    let spare = !core.is_acceptor();
    let started = core.ballot().round;
    let patience = Patience::new(
        config.tunables.election_ticks,
        config.tunables.election_doublings,
        core.ballot(),
    );
    let mut node = Node {
        id,
        config,
        book: AddressBook::new(config),
        core,
        storage,
        relaxed: Relaxed::default(),
        network,
        clock,
        last_beat: LastBeat::default(),
        disk_wait: DiskWait::default(),
        proposed: BTreeMap::new(),
        taken: BTreeMap::new(),
        reads: Reads::default(),
        moving: Vec::new(),
        pages: Pages::default(),
        declared: None,
        grid_columns: BTreeSet::new(),
        retiring: BTreeSet::new(),
        passes: Passes::after_load(spare),
        rests: Rests::default(),
        waits: false,
        asked: BTreeMap::new(),
        guided: BTreeMap::new(),
        learned: None,
        relayed_to: BTreeMap::new(),
        patience,
        lasts: false,
        drawn: None,
        gc_hold: None,
        drained: false,
        counted: started,
        numbers: NodeNumbers::new(metrics, config.tunables.held_calls),
    };
    // The configurations that the node stores name the nodes that joined
    // after the journal started: the pool of the core admits them again at
    // each boot (`ColocatedNode::restore_stored`), and the book learns
    // where they are.
    node.learn_from_core();
    // The caller can give a configuration that is newer than the store: its new
    // nodes and matchmakers are in the book already, so no announcement admits
    // them.
    let nodes: Vec<_> = config.nodes.keys().copied().collect();
    node.core.extend_pool(&nodes);
    let matchmakers: Vec<_> = config.matchmakers.keys().copied().collect();
    node.core.extend_matchmaker_pool(&matchmakers);
    node.run(random).await
}

/// Runs the answer of node `id` of the journal of `config` whose store is
/// lost ([`TaskError::Blank`], or a store that refused on damage), until
/// its network fails: it answers each ask of a journal controller with
/// [`Feedback::Lost`], and drops every other packet. It holds no promise
/// and no vote, so it takes no part in the journal. Without it the node is
/// only silent, and a controller cannot tell it from a node that restarts:
/// it would replace whichever silent member comes first, and a spare that
/// healed a restart is no longer there for the lost node. A program that runs
/// a new node on the same machine first says that this one is lost
/// ([`crate::shard::lose_node`]).
///
/// # Errors
///
/// The network failed ([`TaskError::Network`]), or the journal has no node
/// `id`.
pub async fn run_lost_node<N: Network>(
    config: &JournalConfig,
    id: NodeId,
    network: N,
) -> Result<(), TaskError> {
    if !config.nodes.contains_key(&id) {
        return Err(TaskError::NotInJournal(Role::Node(id)));
    }
    loop {
        if let Packet::AskFeedback { reply_to, ask } =
            network.receive().await.map_err(TaskError::Network)?
        {
            probe!(reachable, "paros-journal: a lost node answers it is lost");
            let lost = Packet::Feedback {
                ask,
                feedback: Feedback::Lost(id),
            };
            let _ = network.send(&reply_to, lost).await;
        }
    }
}

impl<S, N, C, M> Node<'_, S, N, C, M>
where
    S: LearnedStorage,
    N: Network,
    C: Clock,
    M: Metrics + Clone,
{
    /// Steps into the node the packets that already wait, up to
    /// [`TAKE_AT_ONCE`] with the packet that woke it, so that one persist
    /// covers them all ([`Self::drain`]): a group commit. Under load the
    /// leader then opens many slots in one persist, not one slot in each,
    /// and a disk that is slow on each call keeps up.
    ///
    /// A peer message and a batch only step the core, and what the core
    /// sends leaves after the persist. (A node that does not lead gives a
    /// batch back at once, with its hint of the leader, which it keeps only
    /// in memory: it never waits for a persist.) The word of a replica that
    /// moved gets no answer, and what the persist sends must go to the new
    /// place, so the node reads it first. Any other packet answers
    /// at once from the state of the node (a read, a call, a feedback), so
    /// the node first persists what it took before it (its learned slots can
    /// wait, [`Relaxed`]: what they hold is chosen, and stays so).
    ///
    /// A batch is bounded in bytes too ([`is_full_batch`]): the disk works on it as one
    /// call, and the rest waits for the next one.
    async fn take_waiting(&mut self) -> Result<Flow, TaskError> {
        let mut bytes = 0;
        for _ in 1..TAKE_AT_ONCE {
            if is_full_batch(bytes, &self.config.tunables) {
                break;
            }
            let packet = self.disk_wait.receive(&self.network);
            let First::Left(packet) = first(packet, std::future::ready(())).await else {
                break;
            };
            let packet = packet.map_err(TaskError::Network)?;
            if matches!(
                packet,
                Packet::Peer { .. }
                    | Packet::FromProxy { .. }
                    | Packet::Propose { .. }
                    | Packet::Feedback {
                        feedback: Feedback::ReplicaAnnounce { .. },
                        ..
                    }
            ) {
                probe!(
                    reachable,
                    "paros-journal: a node persists the packets that wait at once"
                );
            } else {
                self.drain().await?;
                bytes = 0;
            }
            bytes += packet.record_bytes();
            if self.take(packet).await? == Flow::Retired {
                return Ok(Flow::Retired);
            }
        }
        Ok(Flow::Go)
    }

    /// Steps one message of the core into the node.
    fn step(&mut self, message: Message) {
        if let Some(config) = message.config() {
            self.learn_addresses(config);
        }
        let beat = match &message {
            Message::Heartbeat { from, ballot, .. } => Some((*from, *ballot)),
            _ => None,
        };
        self.core.step(message);
        // A beat below the ballot of this node counts too. It comes
        // from a leader that the campaign of this node did not
        // reach: this node refuses that leader until it campaigns
        // again, so it must not wait long.
        if let Some((from, ballot)) = beat
            && (self.core.leader() == Some(from) || ballot < self.core.ballot())
        {
            self.lasts |= self.patience.led(ballot, self.core.ticks());
        }
        // A node learns the configuration in force from messages
        // that carry no configuration too (a spare from the beats
        // of the leader): it learns where the members are, so that
        // its pool holds them and a controller may move the
        // journal onto it.
        if self.learned != Some(self.core.acceptors_since()) {
            self.learn_from_core();
        }
    }

    /// Steps one packet into the node.
    async fn take(&mut self, packet: Packet) -> Result<Flow, TaskError> {
        learn_places(self.config, &mut self.book, &packet);
        // One packet can take the node into its configuration and the next one
        // out of it, before the next scrub.
        self.passes.stands(!self.core.is_acceptor());
        // The clock or the packet before this one can open a campaign, and this
        // packet can end it.
        self.count_campaign();
        match packet {
            Packet::Peer { message, .. } | Packet::FromProxy { message, .. } => {
                let led = self.core.is_leader();
                self.step(message);
                if !led && self.core.is_leader() {
                    // A write that waits would join the batch of the win, and the
                    // followers would hear their new leader only once it is durable.
                    probe!(
                        reachable,
                        "paros-journal: a new leader sends its beat before it takes a write"
                    );
                    self.drain().await?;
                }
            }
            Packet::Read {
                reply_to,
                message,
                pages,
            } => self.take_read(reply_to, message, pages).await,
            Packet::FromMatchmaker(reply) => self.take_matchmaker_answer(reply),
            Packet::Call { reply_to, id, call } => {
                if self.taken.len() >= self.config.tunables.held_calls
                    && !self.taken.contains_key(&(reply_to.clone(), id))
                {
                    probe!(
                        reachable,
                        "paros-journal: a node at its call bound refuses a call"
                    );
                    self.answer(&reply_to, id, ClientAnswer::Busy).await;
                    return Ok(Flow::Go);
                }
                if !self.take_once(&reply_to, id) {
                    return Ok(Flow::Go);
                }
                if matches!(call, ClientCall::Retire) {
                    return Ok(self.retire(&reply_to, id).await);
                }
                self.call(reply_to, id, call).await?;
            }
            Packet::Propose { reply_to, requests } => self.propose(reply_to, requests).await,
            Packet::AskFeedback { reply_to, ask } => {
                self.asked.insert(reply_to.clone(), self.core.ticks());
                // The declaration follows the feedback it answers with.
                self.declare();
                let feedback = Packet::Feedback {
                    ask,
                    feedback: Feedback::Node {
                        node: Box::new(self.core.feedback()),
                        whole: self.whole(),
                    },
                };
                let _ = self.network.send(&reply_to, feedback).await;
            }
            // A node that joined the journal after the `JournalConfig` of
            // this node, and that knows no leader or is a spare, tells it
            // where it is.
            Packet::Feedback {
                feedback: Feedback::Announce { node, at, relayed },
                ..
            } => self.admit(node, at, relayed).await,
            // The answer to a node that knew no leader and asked.
            Packet::Feedback {
                feedback: Feedback::Matchmaker(feedback),
                ..
            } => self.learn_from_matchmaker(&feedback),
            // A matchmaker request, an answer to a handle or any other
            // feedback has no business at a node: a correct peer does not
            // send it here.
            Packet::ToMatchmaker { .. }
            | Packet::Answer { .. }
            | Packet::Feedback { .. }
            | Packet::Submit { .. }
            | Packet::NotLeader { .. }
            | Packet::Results(_)
            | Packet::Reply(_)
            | Packet::FormerHolds { .. }
            | Packet::ReplicaHolds { .. }
            | Packet::Underway { .. } => {}
        }
        Ok(Flow::Go)
    }

    /// Scrubs a part of the store at a beat ([`Storage::scrub`]), and counts
    /// the passes over the whole store that the node still owes. A node that
    /// leaves its configuration owes a new pass: rot that strikes it while it
    /// is out stays unread until a pass reads it.
    ///
    /// After a call that read, the node rests
    /// ([`Tunables::scrub_rest`](crate::config::Tunables::scrub_rest)). Only a
    /// spare that owes a pass does not, unless its store waits for a write.
    ///
    /// After a whole pass that found no damage, the node also waits before it
    /// reads its store again
    /// ([`Tunables::scrub_pass_rest`](crate::config::Tunables::scrub_pass_rest)):
    /// an idle journal has a small store, and would read all of it at each
    /// scrub, for ever. A node that owes a pass does not wait.
    async fn scrub(&mut self) -> Result<(), TaskError> {
        self.passes.stands(!self.core.is_acceptor());
        let soon = self.passes.soon();
        let start = self.clock.now();
        if (!soon || self.waits) && self.rests.scrub_rest_at(start) {
            probe!(reachable, "paros-journal: a node rests from its scrub");
            return Ok(());
        }
        if !self.passes.owes() && self.rests.pass_rest_at(start) {
            probe!(reachable, "paros-journal: a node rests after a whole scrub");
            return Ok(());
        }
        let scrub = in_disk_wait!(self, self.held(), self.storage.scrub(soon));
        let scrub = scrub.map_err(TaskError::Storage)?;
        self.passes.end(scrub.found);
        self.waits = soon && !scrub.read;
        let end = self.clock.now();
        self.rests.end((start, end), scrub, &self.config.tunables);
        Ok(())
    }

    /// The store of this node is whole: a scrub read all of it since the
    /// load and since the node last joined or left its configuration, and the store knows of no damage since that pass began
    /// ([`crate::ports::Scrubbed`]). The core agrees: it holds no faulty
    /// accepted record and no hole under its chosen prefix, which a storage
    /// that checks nothing cannot know. A controller offers only a node
    /// with a whole store as a spare, so a move never makes a node a member
    /// while damage that it never read sits in its store.
    fn whole(&self) -> bool {
        !self.passes.owes()
            && self.core.acceptor().faulty().is_empty()
            && self.core.replica().fold_hole().is_none()
    }

    /// Where this node stands to the configuration of its next campaign. The
    /// core asks the same to double its election window: the configuration
    /// it stores, else the one it believes.
    fn place(&self) -> Place {
        let member = self.core.stored_config().map_or_else(
            || self.core.is_acceptor(),
            |stored| stored.config.contains(self.id),
        );
        match (member, self.core.is_leader()) {
            (true, _) => Place::Member,
            (false, false) => Place::Spare,
            (false, true) => Place::LeaderOutside,
        }
    }

    /// The range of the election timeout to draw now, in ticks: when the
    /// core needs a new one, when a leader lasted after this node waited
    /// longer than the first range ([`Patience`]), or when this node went
    /// into or out of the configuration of its next campaign since its last
    /// draw (a spare that a move makes a member gives up the widest range).
    ///
    /// The widest range of a node outside the configuration leaves the
    /// campaign to the members. A leader does not wait for a campaign: its
    /// timeout is how long it waits for a stalled slot, for an open move and
    /// for a quorum of beats. So a leader outside its configuration waits
    /// the range of a member, and the node draws again when it wins or
    /// resigns: with the widest range, one lost message of its last slot
    /// would keep the journal without a leader that takes a write for as
    /// long as that range.
    fn election_range(&mut self) -> Option<(u64, u64)> {
        let ballot = self.core.ballot();
        self.count_campaign();
        if ballot.node == self.id {
            self.patience.campaigned(ballot);
        }
        if self.core.is_leader() {
            self.lasts |= self.patience.led(ballot, self.core.ticks());
        }
        let lasts = std::mem::take(&mut self.lasts);
        let place = self.place();
        let moved = self.drawn.is_some_and(|drawn| drawn != place);
        if moved && place == Place::LeaderOutside {
            probe!(
                reachable,
                "paros-journal: a leader outside waits like a member"
            );
        }
        if moved && (self.drawn == Some(Place::Member) || place == Place::Member) {
            probe!(
                reachable,
                "paros-journal: a node draws a timeout as it joins or leaves"
            );
        }
        (lasts || moved || self.core.needs_election_timeout()).then(|| {
            self.drawn = Some(place);
            self.patience.range(place == Place::Spare)
        })
    }

    /// Counts the campaign that this node opened, if it is a new one: a round
    /// of its own.
    fn count_campaign(&mut self) {
        let ballot = self.core.ballot();
        if ballot.node == self.id && ballot.round > self.counted {
            self.counted = ballot.round;
            self.numbers.campaigned();
        }
    }

    /// Declares to a simulation the configurations in force, when this
    /// node leads and they changed since its last declaration
    /// ([`crate::shard`]); and the configuration of its campaign, if it has
    /// one, leader or not. A node that does not lead declares no view: it
    /// forgets the view it declared, so that it declares again when it
    /// leads again.
    fn declare(&mut self) {
        self.end_passed_registrations();
        self.end_passed_bookings();
        self.declare_view();
        self.declare_campaign();
    }

    /// Ends the shard of each call that only this node could start and that
    /// it never starts now: a call fenced at a ballot of its own below its
    /// promise ([`shard::Bookings::end_passed_by_owner`]). A node that does
    /// not lead ends them too: it may never lead again.
    fn end_passed_bookings(&self) {
        shard::Bookings::end_passed_by_owner(self.config, self.id, self.core.acceptor().promised());
    }

    /// Declares the view of this leader when it changed. The simulation
    /// drops the view of a leader that a leader of a higher ballot deposed
    /// ([`shard::declare_nodes`]): this node then keeps trying, and stops
    /// once it hears that it does not lead.
    fn declare_view(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        if !self.core.is_leader() {
            self.declared = None;
            return;
        }
        // Every prior configuration, not the page of the feedback.
        let Some((prior, _)) = self.core.configs_in_force() else {
            return;
        };
        let host = |address: &Address| self.network.host(address);
        // Every configuration in force is a set of the shard of the nodes,
        // oldest first ([`crate::shard`]).
        let mut view: Declared = prior
            .iter()
            .map(|config| shard::placed(&self.book, config.members(), &host))
            .collect();
        // A grid leader with a prior configuration in force: its Phase 1
        // held a seal of each one (`AcceptorConfig::has_phase1_seal`).
        if matches!(self.config.quorum, QuorumSystem::Grid { .. })
            && prior
                .iter()
                .any(|config| config.members() != self.core.acceptors().members())
        {
            probe!(
                reachable,
                "paros-journal: a grid leader leads with a prior configuration"
            );
        }
        view.push(shard::placed(
            &self.book,
            self.core.acceptors().members(),
            &host,
        ));
        if let Some(moving) = self.core.matchmaking_role() {
            // A leader that moves to the next step of its ballot (MMP §4.4)
            // leads on the configuration in force while it registers its
            // target: the target is the next configuration, as for a
            // campaign that reconfigures ([`Self::declare_reconfiguration`]).
            view.push(shard::placed(&self.book, moving.config().members(), &host));
            probe!(
                reachable,
                "paros-journal: a moving leader declares its target"
            );
        }
        // A simulation sometimes declares an unchanged view again, so that a
        // deposed leader that does not know it yet calls late more often.
        if self.declared.as_ref() == Some(&view) && !buggify_with_prob!(0.05) {
            return;
        }
        if !shard::declare_nodes(self.config, &view, Some(self.core.ballot())) {
            probe!(
                reachable,
                "paros-journal: a deposed leader's view is dropped"
            );
            return;
        }
        self.declared = Some(view);
    }

    /// Declares to a simulation the move from `from` to `target` that this
    /// node just started ([`crate::shard`]). The registration of `target`
    /// has not left yet: once it reaches a matchmaker quorum, every later
    /// leader needs a Phase-1 quorum of `target` until the registration
    /// ends, so the simulation must hold on `target` from now on, while this
    /// node is a candidate and declares no view. It forgets what it declared
    /// as the leader, so that it declares again when it leads.
    ///
    /// The call keeps every configuration in force (the view this node
    /// declared last as the leader, and the prior configurations of its
    /// core), then `from`, then `target`. The
    /// simulation drops the call when a leader of a ballot above `led`,
    /// the ballot that this node led at when it took the call, declared
    /// ([`shard::declare_nodes`]). The fence takes `led`, never `ballot`:
    /// `ballot` is a later step of `led` (a Phase 1 bypass) or a fresh
    /// round that no Phase 1 won yet (a campaign), and a round that never
    /// wins must not hide the view of the leader that wins instead. The
    /// target also gets the shard of a registration at `ballot`
    /// ([`Self::declare_registration`]), also when the call is dropped. The
    /// call comes before the persist of the move: a crash can leave the move
    /// on the disk before the persist returns, and this node then campaigns
    /// with the target after its boot. When the disk does not hold a move at
    /// a fresh round, that boot ends the shard ([`shard::boot_node`]). A move
    /// at the next step of `led` ends with the floor of the next leader.
    fn declare_reconfiguration(
        &mut self,
        led: Ballot,
        ballot: Ballot,
        from: &[NodeId],
        target: &[NodeId],
    ) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let host = |address: &Address| self.network.host(address);
        let from = shard::placed(&self.book, from, &host);
        let target_nodes = shard::placed(&self.book, target, &host);
        // Every configuration in force stays: the view this node declared
        // last as the leader, and each prior configuration that its core
        // still holds in force (the view can be missing or older).
        let mut sets = self.declared.take().unwrap_or_default();
        if let Some((prior, _)) = self.core.configs_in_force() {
            for prior in prior {
                let prior = shard::placed(&self.book, prior.members(), &host);
                if !sets.contains(&prior) {
                    sets.push(prior);
                }
            }
        }
        // Then `from`, the configuration it leaves, and last the target: the
        // node pool stands on the last two sets.
        sets.retain(|set| *set != from);
        sets.push(from);
        sets.push(target_nodes);
        shard::declare_nodes(self.config, &sets, Some(led));
        self.declare_registration(ballot, None, target);
    }

    /// Declares the configuration of the campaign of this node, if it has
    /// one ([`Self::declare_registration`]). The loop declares after the
    /// persist of a batch and before its send, so the registration of the
    /// campaign leaves only once the simulation holds on it, or once every
    /// matchmaker refuses it.
    fn declare_campaign(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let Some(campaign) = self.core.matchmaking_role() else {
            return;
        };
        let (ballot, members) = (campaign.ballot(), campaign.config().members().to_vec());
        let bound = match campaign.bound() {
            Bound::Order => None,
            Bound::Heard(bound) => Some(bound),
        };
        self.declare_registration(ballot, bound, &members);
    }

    /// Declares the configuration `members` that this node registers at
    /// `ballot`, in a shard of its own, until a garbage-collection floor
    /// above the highest ballot that registered it is effective
    /// ([`Self::end_passed_registrations`]), or until every matchmaker
    /// refuses its stale campaigns as released and a floor passed each
    /// order that registered it ([`shard::report_matchmaker`]). A boot ends
    /// an order that the disk never held ([`shard::boot_node`]). Until then
    /// each later campaign that meets the registration at one matchmaker
    /// needs a majority of `members` (MMP §3.2), whoever leads: the shard of
    /// the nodes names only what the leader knows is in force. A stale campaign (a node
    /// outside the configuration in force, with an old stored
    /// configuration) can register an old configuration above the floor of
    /// the leader, so a configuration is needed again after the leader
    /// dropped it.
    fn declare_registration(&self, ballot: Ballot, bound: Option<Ballot>, members: &[NodeId]) {
        let host = |address: &Address| self.network.host(address);
        let at = (ballot, bound);
        if shard::declare_registration(self.config, &self.book, self.id, at, members, &host) {
            probe!(
                reachable,
                "paros-journal: a node declares the shard of its registration"
            );
        }
    }

    /// The highest garbage-collection floor this node knows is effective:
    /// the one it made effective as the leader, or the highest one a
    /// leader's beat carried.
    fn floor(&self) -> Option<Ballot> {
        self.core
            .gc_effective()
            .map(|(floor, _)| floor)
            .max(self.core.gc_floor_heard())
    }

    /// Ends the shard of each registration that the garbage-collection
    /// floor this node knows passed, whichever node declared it: a node
    /// that restarted, retired or lost its disk leaves its registrations
    /// behind ([`shard::pass_floor`]).
    fn end_passed_registrations(&self) {
        let Some(floor) = self.floor() else {
            return;
        };
        if shard::pass_floor(self.config, floor) > 0 {
            probe!(
                reachable,
                "paros-journal: a floor ends the shard of a registration"
            );
        }
    }

    /// The operator asks this node to retire. It retires when
    /// `may_retire` holds on the garbage-collection floor that a leader's
    /// beat carried: no configuration in force names it, and every
    /// matchmaker agreed that no later registration does. Else it asks the
    /// matchmakers, when it may, and answers why it waits.
    async fn retire(&mut self, reply_to: &Address, id: u64) -> Flow {
        if self.core.may_retire_heard() || self.may_retire_checked() {
            hint!("paros-journal: a node retires").await;
            self.declare_retiring();
            self.answer(reply_to, id, ClientAnswer::Retired).await;
            return Flow::Retired;
        }
        let floor = self.core.gc_floor_heard();
        let wait = if self.core.is_leader() {
            RetireWait::Leader
        } else if self.core.is_acceptor() {
            RetireWait::Member
        } else if self.core.check_retirement_heard() {
            self.retiring.extend(floor);
            self.declare_retiring();
            RetireWait::Checking
        } else {
            RetireWait::NoFloor
        };
        self.answer(reply_to, id, ClientAnswer::RetireWaits(wait))
            .await;
        Flow::Go
    }

    /// Whether `may_retire` holds on a floor at which a retirement asked
    /// the matchmakers to check this node.
    fn may_retire_checked(&self) -> bool {
        self.retiring
            .iter()
            .any(|floor| self.core.may_retire(*floor))
    }

    /// Writes `writes` as one batch, and repeats the last beat, or the last
    /// answer to one, while the disk is slow. Whether there was something to write.
    async fn persist(&mut self, writes: &[WriteOp]) -> Result<bool, TaskError> {
        if writes.is_empty() {
            return Ok(false);
        }
        let done = in_disk_wait!(self, self.held(), self.storage.persist(writes));
        done.map_err(TaskError::Storage)?;
        Ok(true)
    }

    /// What each beat does, and whether the node retired at it.
    async fn beat_and_scrub(&mut self) -> Result<Flow, TaskError> {
        self.beat();
        self.tell_underway().await;
        self.announce().await;
        // The beat leaves before the node waits for its disk.
        self.drain().await?;
        let wait = self.config.tunables.learned_wait;
        let waited = self.relaxed.beat(self.clock.now(), wait);
        self.persist(&waited).await?;
        self.scrub().await?;
        if self.retires_on_its_own().await {
            return Ok(Flow::Retired);
        }
        Ok(Flow::Go)
    }

    /// After a beat: a node that a retirement asked to check retires once
    /// the matchmakers checked it and `may_retire` holds on that floor,
    /// with no further call. Whether it retires.
    async fn retires_on_its_own(&mut self) -> bool {
        if !self.may_retire_checked() {
            return false;
        }
        assert!(
            self.core.retire_mark().checked,
            "a node retires only once the matchmakers checked it"
        );
        hint!("paros-journal: a node retires on its own").await;
        self.declare_retiring();
        true
    }

    /// This node asks the matchmakers to check it, or retires: in a
    /// simulation, the node pool never counts its machine again
    /// ([`shard::retiring`]). Each matchmaker that agrees with the check
    /// refuses every later registration that names this node, so from the
    /// start of the check it may heal no wiped member. The core proved
    /// the node outside every configuration in force, so the declaration
    /// skips no member. A caller that asks through
    /// [`crate::Handle::retire`] declares it before; the controller's rule
    /// 6 sends its call straight to the node.
    fn declare_retiring(&self) {
        if let Some(address) = self.book.get(self.id) {
            shard::retiring(self.config, (self.network.host(&address), self.id));
        }
    }

    /// The address of the node that this node believes leads, if it knows
    /// both.
    fn leader_address(&self) -> Option<Address> {
        self.book.get(self.core.leader()?)
    }

    /// Learns where the members of `config` are, and admits each node that
    /// the book did not know to the pool of the core (#1869 (pool
    /// refills)), before the core steps a message that carries `config`. The
    /// answer is whether it learned one.
    pub(super) fn learn_addresses(&mut self, config: &AcceptorConfig) -> bool {
        for member in config.members() {
            self.relayed_to.remove(member);
        }
        let joined = self.book.learn(config);
        if !joined.is_empty() {
            self.core.extend_pool(&joined);
        }
        !joined.is_empty()
    }

    /// Learns from the feedback of a matchmaker where the members of its
    /// newest registration and of its newest reconfiguration are
    /// ([`crate::task::learn_members`] says why it needs both), and admits
    /// them to the pool of the core. The node announces itself to them at its
    /// next beat. The core learns no configuration from it.
    fn learn_from_matchmaker(&mut self, feedback: &MatchmakerFeedback) {
        for set in std::iter::once(&feedback.set).chain(&feedback.successor) {
            if self.admit_matchmakers(set) {
                probe!(
                    reachable,
                    "paros-journal: a matchmaker tells a node where a matchmaker is"
                );
            }
        }
        for (_, config) in feedback.registered.iter().chain(&feedback.reconfigured) {
            if self.learn_addresses(config) {
                probe!(
                    reachable,
                    "paros-journal: a matchmaker tells a node where a member is"
                );
            }
        }
    }

    /// Learns where the members of each configuration that the core holds
    /// are: the configuration it believes in force, and the one it stores.
    fn learn_from_core(&mut self) {
        self.learned = Some(self.core.acceptors_since());
        let believed = self.core.acceptors().clone();
        self.learn_addresses(&believed);
        if let Some(stored) = self.core.stored_config() {
            let stored = stored.config.clone();
            self.learn_addresses(&stored);
        }
    }

    /// The configuration in force, if this node leads.
    fn members(&self) -> Result<Members, ClientAnswer> {
        if !self.core.is_leader() {
            return Err(ClientAnswer::NotLeader(
                self.core.leader(),
                self.leader_address(),
            ));
        }
        let moving = self
            .core
            .configs_in_force()
            .is_some_and(|(prior, _)| !prior.is_empty());
        let matchmakers = self
            .core
            .matchmaker_set()
            .expect("every journal has matchmakers")
            .clone();
        let addresses = self
            .core
            .pool()
            .iter()
            .filter_map(|node| self.book.get(*node).map(|at| (*node, at)))
            .collect();
        Ok(Members {
            since: self.core.acceptors_since(),
            members: self.core.acceptors().members().to_vec(),
            pool: self.core.pool().to_vec(),
            moving,
            matchmakers,
            addresses,
        })
    }

    /// The owner's order (an operator or a controller, #1778 (the
    /// controller orders acceptor configurations)): this leader takes
    /// `members` as the configuration of its next rounds, if the
    /// configuration in force is still bound to `since` and no move is
    /// under way. The core stores the order durably once the move starts
    /// (`ColocatedNode::order_configuration`), so a leader that restarts in
    /// the middle of the move campaigns with it; a refused order stores
    /// nothing, so the refusal still means that nothing changed.
    fn reconfigure(
        &mut self,
        since: Ballot,
        members: Vec<NodeId>,
        addresses: BTreeMap<NodeId, Address>,
    ) -> ClientAnswer {
        let now = match self.members() {
            Ok(now) => now,
            Err(answer) => return answer,
        };
        if now.since != since {
            return ClientAnswer::ChangeRefused(ChangeRefusal::Stale);
        }
        if now.moving {
            return ClientAnswer::ChangeRefused(ChangeRefusal::Moving);
        }
        // Every configuration of the journal has its quorum system and names
        // its proxy leaders.
        let Ok(config) = self.config.configuration(members) else {
            return ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember);
        };
        // The call names where each member is. A member that this node did
        // not know joins its pool, and the new configuration carries the
        // address of each member (#1869 (pool refills)).
        let joined: Vec<NodeId> = addresses
            .into_iter()
            .filter(|(node, _)| config.contains(*node))
            .filter_map(|(node, address)| self.book.admit(node, address).then_some(node))
            .collect();
        if !joined.is_empty() {
            self.core.extend_pool(&joined);
        }
        let Some(config) = self.book.endpoints_of(config) else {
            return ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember);
        };
        match replication_refusal(self.config.replication(), &now.members, config.members()) {
            Some(ReplicationRefusal::Single) => {
                probe!(
                    reachable,
                    "paros-journal: a node refuses a change: a single journal"
                );
                return ClientAnswer::ChangeRefused(ChangeRefusal::Replication);
            }
            Some(ReplicationRefusal::BelowThree) => {
                probe!(
                    reachable,
                    "paros-journal: a node refuses a change: below three nodes"
                );
                return ClientAnswer::ChangeRefused(ChangeRefusal::Replication);
            }
            None => {}
        }
        let from = now.members;
        let led = self.core.ballot();
        match self.core.order_configuration(&config) {
            OrderResult::Started(ballot) => {
                self.declare_reconfiguration(led, ballot, &from, config.members());
                ClientAnswer::Reconfiguring(ballot)
            }
            // A leader that already runs the configuration has nothing to
            // move.
            OrderResult::Stored => ClientAnswer::ChangeRefused(ChangeRefusal::Unchanged),
            OrderResult::Refused(refusal) => ClientAnswer::ChangeRefused(match refusal {
                ReconfigureRefusal::Unchanged => ChangeRefusal::Unchanged,
                ReconfigureRefusal::Retired => ChangeRefusal::Retired,
                // The journal builds every configuration with no replica
                // tier, so a tier change is as unknown to it as a
                // malformed configuration.
                ReconfigureRefusal::UnknownMember
                | ReconfigureRefusal::Malformed
                | ReconfigureRefusal::TierChange
                | ReconfigureRefusal::NoMatchmakers => ChangeRefusal::UnknownMember,
                ReconfigureRefusal::RoundExhausted => ChangeRefusal::RoundExhausted,
                ReconfigureRefusal::Moving => ChangeRefusal::Moving,
            }),
        }
    }

    /// Takes `config`, which a matchmaker keeps registered at `at`, for the
    /// next campaign ([`ClientCall::Adopt`], rule 1b of the controller).
    fn adopt(&mut self, bound: Bound, at: Ballot, config: &AcceptorConfig) -> ClientAnswer {
        // The call carries where each member is: a member that this node
        // did not know joins its pool first, as in a reconfiguration.
        let joined = self.book.learn(config);
        if !joined.is_empty() {
            self.core.extend_pool(&joined);
        }
        match self.core.adopt_registered(bound, at, config) {
            AdoptResult::Stored => ClientAnswer::Adopted,
            AdoptResult::Stale => ClientAnswer::ChangeRefused(ChangeRefusal::Stale),
            AdoptResult::Refused(ReconfigureRefusal::Retired) => {
                ClientAnswer::ChangeRefused(ChangeRefusal::Retired)
            }
            // A journal names matchmakers, and every configuration that a
            // matchmaker keeps has the journal's shape: anything else is a
            // configuration this node cannot run.
            AdoptResult::Refused(_) => ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember),
        }
    }

    /// Stop leading, if this node leads at `ballot`. A step-down writes and
    /// sends nothing: the core keeps every durable promise and record.
    fn step_down(&mut self, ballot: Ballot, above: Option<Ballot>) -> ClientAnswer {
        if !self.core.is_leader() {
            return ClientAnswer::NotLeader(self.core.leader(), self.leader_address());
        }
        if self.core.ballot() != ballot {
            return ClientAnswer::ChangeRefused(ChangeRefusal::Stale);
        }
        self.core.step_down();
        assert!(
            !self.core.is_leader(),
            "a node that stepped down does not lead"
        );
        if let Some(seen) = above {
            self.core.campaign_above(seen);
        }
        ClientAnswer::SteppedDown
    }

    /// Whether this node holds its garbage collection now. A simulation
    /// draws it once for each ballot of the node, and only while the faults
    /// run: the registrations of the campaigns stay above the watermark for
    /// at most [`GC_HOLD_TICKS`] ticks of that ballot, so that a handover of
    /// the matchmakers can hand over a registry of many pages. A late
    /// collection is inside the contract (it is liveness only), and the core
    /// asks again at each `resend_gc`. The hold ends on its own, so a
    /// leadership that lasts for ever still ends the move it started.
    fn holds_gc(&mut self) -> bool {
        let (ballot, now) = (self.core.ballot(), self.core.ticks());
        let (held, since) = match self.gc_hold {
            Some((drawn, held, since)) if drawn == ballot => (held, since),
            _ => {
                let held = buggify_fault_with_prob!(0.3);
                self.gc_hold = Some((ballot, held, now));
                (held, now)
            }
        };
        held && now.saturating_sub(since) < GC_HOLD_TICKS
            && !moonpool_buggify::buggify_is_recovering()
    }

    /// Tells the handles whose calls this node holds that they are on their
    /// way, while the data that the node waits for moves
    /// ([`ColocatedNode::stands`]).
    async fn tell_underway(&mut self) {
        let now = self.clock.now();
        if !self.core.stands() || !self.disk_wait.underway.is_due(now, &self.config.tunables) {
            return;
        }
        underway::tell(&self.network, self.held()).await;
    }

    /// What the handles wait for at this node: the batches that it proposed at its
    /// ballot, the reads that wait for its log, and the moves.
    fn held(&self) -> BTreeSet<(Address, Wanted)> {
        let ballot = self.core.ballot();
        let leads = self.core.is_leader();
        let proposed = self
            .proposed
            .values()
            .filter(|proposed| leads && proposed.ballot == ballot)
            .flat_map(|proposed| proposed.command.requests())
            .filter_map(underway::asked);
        let moves = self.moving.iter();
        let moves = moves.map(|moving| (moving.reply_to.clone(), Wanted::Call(moving.id)));
        proposed.chain(moves).chain(self.reads.waiting()).collect()
    }

    /// The beat: one tick of the core, with the re-sends around it (the
    /// contract of a driver in paros-consensus), and the end of the calls
    /// that waited too long.
    fn beat(&mut self) {
        self.core.resend_matchmaking();
        self.core.resend_gc();
        self.last_beat.age(&self.core);
        let (network, book, config) = (&self.network, &self.book, self.config);
        self.core.tick_over(|peer| match peer {
            Party::Node(node) => network.moving(&book.get(node)?),
            Party::Proxy(proxy) => {
                let index = usize::try_from(proxy.0).ok()?;
                network.moving(&config.place(Role::ProxyLeader(index))?.address)
            }
            Party::Reader(_) => None,
        });
        let now = self.core.ticks();
        let keep = self.config.tunables.pending_ticks;
        let fresh = |since: u64| now.saturating_sub(since) <= keep;
        let waited = self.proposed.len();
        self.proposed.retain(|_, proposed| fresh(proposed.since));
        self.numbers.dropped(waited - self.proposed.len());
        self.moving.retain(|moving| fresh(moving.since));
        // The core holds a read for one read window: its page and its
        // reader's address stay as long, whatever `pending_ticks` is.
        let read_window = keep.max(READ_TTL_TICKS);
        self.reads.expire(now, read_window);
        self.taken
            .retain(|_, since| now.saturating_sub(*since) <= keep);
        // An announcement or an ask older than the announce period is the
        // same as none ([`announce_to`]): it is dropped, so each map holds
        // only the addresses of one period.
        let every = self.config.tunables.announce_ticks();
        for asked in [&mut self.asked, &mut self.guided] {
            asked.retain(|_, since| now.saturating_sub(*since) < every);
        }
        // A tick can end a CheckQuorum window, so the members that hold the
        // log can change with no batch to persist.
        self.declare();
    }

    /// Tells each controller that did not ask this node for feedback for
    /// [`Tunables::announce_ticks`](crate::config::Tunables::announce_ticks)
    /// ticks where this node is: a node that joined the journal after the
    /// `JournalConfig` of a controller is not one that it asks (#1869 (pool
    /// refills)). A controller that knows a node asks it at each beat, so a
    /// node announces itself to a controller only while that controller is
    /// down or does not know it. While it knows no leader or is a spare,
    /// it announces itself to each node it knows too, which admits it to
    /// its pool.
    ///
    /// A node that knows no leader asks the matchmakers for their feedback at
    /// the same pace ([`Node::learn_from_matchmaker`]): each node it knows
    /// may be lost, and then its announcements reach no live node. A refusal
    /// of its campaign is not enough: one below the floor names no
    /// configuration. Each matchmaker it knows may be lost too, so it asks
    /// the controllers with them ([`AddressBook::guides`]).
    async fn announce(&mut self) {
        let now = self.core.ticks();
        if self.core.leader().is_none() {
            let every = self.config.tunables.announce_ticks();
            let guides = announce_to(&self.book.guides(), &self.guided, now, every);
            if let Some(me) = self.book.get(self.id)
                && !guides.is_empty()
            {
                for address in &guides {
                    self.guided.insert(address.clone(), now);
                }
                probe!(
                    reachable,
                    "paros-journal: a node that knows no leader asks the matchmakers"
                );
                ask_for_members(&self.network, guides, &me).await;
            }
        }
        let controllers = announce_to(
            self.config.controllers.values(),
            &self.asked,
            now,
            self.config.tunables.announce_ticks(),
        );
        let mut nodes = Vec::new();
        if self.core.leader().is_none() || !self.core.acceptors().contains(self.id) {
            // A node that knows no leader, or that is a spare, tells the
            // nodes that it knows too: a leader that does not have it in
            // its pool sends it nothing, so it would never learn the
            // leader, and a controller moves the journal onto a spare only
            // once the leader and each member have it in their pool. A
            // spare learns the members from the configuration in force.
            let me = self.book.get(self.id);
            let known: Vec<Address> = self
                .book
                .nodes()
                .values()
                .filter(|address| Some(*address) != me.as_ref())
                .cloned()
                .collect();
            nodes = announce_to(
                &known,
                &self.asked,
                now,
                self.config.tunables.announce_ticks(),
            );
        }
        if controllers.is_empty() && nodes.is_empty() {
            return;
        }
        let at = self
            .book
            .get(self.id)
            .expect("a node knows its own address: run_node refuses an id outside the journal");
        if !controllers.is_empty() {
            probe!(
                reachable,
                "paros-journal: a node announces itself to the controllers"
            );
        }
        let packet = Packet::Feedback {
            ask: 0,
            feedback: Feedback::Announce {
                node: self.id,
                at,
                relayed: false,
            },
        };
        for address in controllers.into_iter().chain(nodes) {
            self.asked.insert(address.clone(), now);
            let _ = self.network.send(&address, packet.clone()).await;
        }
    }

    /// Admits `node`, at `at`, which announced itself, to the pool of the
    /// core: a leader then sends it what it sends every node of the pool,
    /// and the new node learns the leader instead of campaigning outside
    /// the pool (#1869 (pool refills)). A node that does not lead passes an
    /// announcement that came from the new node itself on to the leader it
    /// knows, whose address the new node may not know: once for each
    /// leadership, since a new leader, or a leader that restarted, does not
    /// know the new node.
    async fn admit(&mut self, node: NodeId, at: Address, relayed: bool) {
        if node == self.id {
            return;
        }
        if self.book.admit(node, at.clone()) {
            probe!(
                reachable,
                "paros-journal: a node admits a node that announced itself"
            );
            self.core.extend_pool(&[node]);
        }
        if relayed || self.core.is_leader() {
            return;
        }
        let leadership = self
            .leader_address()
            .filter(|leader| *leader != at)
            .map(|leader| (leader, self.core.ballot()));
        if let Some(leadership) = leadership
            && self.relayed_to.get(&node) != Some(&leadership)
        {
            let leader = leadership.0.clone();
            self.relayed_to.insert(node, leadership);
            probe!(
                reachable,
                "paros-journal: a node passes an announcement on to the leader"
            );
            let packet = Packet::Feedback {
                ask: 0,
                feedback: Feedback::Announce {
                    node,
                    at,
                    relayed: true,
                },
            };
            let _ = self.network.send(&leader, packet).await;
        }
    }

    /// Does the node take the call `id` of `reply_to`? Only its first copy.
    /// The network delivers a packet at most once (the contract of
    /// [`Network`]) and a handle never sends a call again under the same id,
    /// so a second copy does not come; the check keeps the node safe if one
    /// does. The calls are reads and operator calls (writes, set leaders and
    /// truncates are requests of the client table, which runs each once). A
    /// read changes nothing; an operator call is a compare-and-set (a
    /// reconfigure on its `since`, a step down on its ballot). But a copy
    /// that the node takes after it answered the first one (for example
    /// "not the leader") can still apply, so the caller would see a refusal
    /// of a call that took effect. The node
    /// remembers a call as long as it keeps a call that waits
    /// (`pending_ticks`). A copy that comes later (a cut held it back) or
    /// after a restart of the node is taken again: known limit L25.
    fn take_once(&mut self, reply_to: &Address, id: u64) -> bool {
        let key = (reply_to.clone(), id);
        if self.taken.contains_key(&key) {
            return false;
        }
        self.taken.insert(key, self.core.ticks());
        true
    }

    /// Runs a call of an operator or a controller that changes or reads
    /// the members of the journal: its answer, or the call back when it is
    /// a call of the data plane.
    async fn change(
        &mut self,
        call: ClientCall,
    ) -> Result<Result<ClientAnswer, ClientCall>, TaskError> {
        let answer = match call {
            ClientCall::Members => self.members().map_or_else(
                |refused| refused,
                |members| ClientAnswer::Members(Box::new(members)),
            ),
            ClientCall::Reconfigure {
                since,
                members,
                addresses,
            } => {
                let answer = self.reconfigure(since, members, addresses);
                if matches!(answer, ClientAnswer::Reconfiguring(_)) {
                    hint!("paros-journal: a reconfiguration is declared, not durable").await;
                    // The round of the move is durable before the operator
                    // hears that it started.
                    self.drain().await?;
                    hint!("paros-journal: a reconfiguration starts").await;
                }
                answer
            }
            ClientCall::Publish { set } => self.learn(&set),
            ClientCall::StepDown { ballot, above } => self.step_down(ballot, above),
            ClientCall::Adopt { bound, at, config } => self.adopt(bound, at, &config),
            call => return Ok(Err(call)),
        };
        Ok(Ok(answer))
    }

    /// One call of a handle.
    async fn call(
        &mut self,
        reply_to: Address,
        id: u64,
        call: ClientCall,
    ) -> Result<(), TaskError> {
        let call = match self.change(call).await? {
            Ok(ClientAnswer::Reconfiguring(ballot)) => {
                // The operator hears that the move started only once a
                // matchmaker quorum registered its ballot: before that, a
                // leader that a later leader deposed can take the call, and
                // its move never takes effect ([`Self::answer_moves`]).
                let since = self.core.ticks();
                self.moving.push(Moving {
                    reply_to,
                    id,
                    ballot,
                    since,
                });
                self.answer_moves().await;
                return Ok(());
            }
            Ok(answer) => {
                self.answer(&reply_to, id, answer).await;
                return Ok(());
            }
            Err(call) => call,
        };
        match call {
            // `take` answers a retirement, and `change` the calls that
            // change or read the members. A handover is a call to a journal
            // controller, the one owner of the matchmaker set: a node
            // answers nothing to it.
            ClientCall::Retire
            | ClientCall::Members
            | ClientCall::Reconfigure { .. }
            | ClientCall::Publish { .. }
            | ClientCall::StepDown { .. }
            | ClientCall::Adopt { .. }
            | ClientCall::HandOver { .. } => {}
        }
        Ok(())
    }

    /// A `PreRead` or a `Read` of the reader of a handle at `reply_to`
    /// (Compartmentalized Paxos §3.4): the node keeps the reader's address
    /// and the page that each read asks for, and steps the core. Any other
    /// message, or more pages than a `Read` holds, is not a reader's: a
    /// correct handle never sends it, and the node drops it.
    ///
    /// Past the read bound of the node ([`Reads::take`]), it answers each
    /// page of a `Read` [`ClientAnswer::Busy`] and does not step the core.
    async fn take_read(&mut self, reply_to: Address, message: Message, pages: Vec<PageAsk>) {
        let held = self.config.tunables.held_calls;
        match self
            .reads
            .take(reply_to.clone(), message, pages, self.core.ticks(), held)
        {
            Taken::Step(message) => self.core.step(message),
            Taken::Busy(pages) => {
                probe!(
                    reachable,
                    "paros-journal: a node at its read bound refuses a read"
                );
                for page in pages {
                    self.answer(&reply_to, page.ctx, ClientAnswer::Busy).await;
                }
            }
            Taken::Drop => {}
        }
    }

    /// A batch of a batcher or of a handle: the leader proposes it as one
    /// slot, and its results go out with the slot's apply
    /// ([`Self::drain`]); a node that does not lead gives it back. A batch
    /// above the limits is dropped: a correct sender never sends one, and
    /// its slot could not fit a frame of the network.
    async fn propose(&mut self, reply_to: Address, requests: Vec<Request>) {
        if !self.config.tunables.fits_batch(&requests) {
            return;
        }
        let requests = if self.core.is_leader() {
            let count = requests.len();
            let requests = not_in_flight(
                &self.proposed,
                self.core.ballot(),
                self.core.replica().first_unchosen(),
                requests,
            );
            if requests.len() < count {
                probe!(
                    reachable,
                    "paros-journal: a leader drops a copy of a request in flight"
                );
            }
            if requests.is_empty() {
                return;
            }
            requests
        } else {
            requests
        };
        let command = Command::Batch(requests.clone());
        match self.core.propose(requests.clone()) {
            ProposeResult::Accepted(slot) => {
                probe!(reachable, "paros-journal: a leader proposes a batch");
                let before = self.proposed.insert(
                    slot,
                    Proposed {
                        command,
                        members: self.core.acceptors().members().to_vec(),
                        since: self.core.ticks(),
                        at: self.clock.now(),
                        ballot: self.core.ballot(),
                        column: self.core.round_column(slot),
                    },
                );
                self.numbers.dropped(usize::from(before.is_some()));
            }
            ProposeResult::NotLeader(hint) => {
                probe!(reachable, "paros-journal: a node gives a batch back");
                let packet = Packet::NotLeader {
                    from: self.id,
                    hint,
                    at: hint.and_then(|hint| self.book.get(hint)),
                    requests,
                };
                let _ = self.network.send(&reply_to, packet).await;
            }
        }
    }

    /// Sends the messages of one batch, and keeps the beat, or the answer to one,
    /// among them: the node repeats it while it waits for its disk ([`repeat`]).
    async fn send(&mut self, pool: &[NodeId], messages: Vec<(Audience, Message)>) {
        for (audience, message) in messages {
            let packet = Packet::Peer {
                from: self.id,
                message: message.clone(),
            };
            for to in self.addresses(pool, &audience) {
                let moving = self.network.moving(&to);
                if self.pages.goes(&to, &message, moving) {
                    let _ = self.network.send(&to, packet.clone()).await;
                }
            }
            match (message, &audience) {
                (Message::Heartbeat { ballot, .. }, Audience::Learners) => {
                    let said = (self.receivers(pool, &audience), packet);
                    self.last_beat = LastBeat::new(ballot, said, self.clock.now());
                }
                (Message::HeartbeatAck { ballot, .. }, _) => {
                    let said = (self.receivers(pool, &audience), packet);
                    self.last_beat = LastBeat::answer(ballot, said, self.clock.now());
                }
                _ => {}
            }
        }
    }

    /// Where a message of the core to `audience` goes: to a reader at the
    /// address it last sent from, to a proxy leader by its id, and else to the
    /// [`receivers`](Self::receivers).
    fn addresses(&self, pool: &[NodeId], audience: &Audience) -> Vec<Address> {
        if let Some(reader) = audience.reader() {
            // An answer to a reader goes to the address it last sent from.
            self.reads.address(reader).cloned().into_iter().collect()
        } else if let Some(proxy) = audience.proxy() {
            // A delegated `Accept`, or an acceptor's answer to a proxy
            // leader, goes to the proxy leader by its id.
            let index = usize::try_from(proxy.0).unwrap_or(usize::MAX);
            let place = self.config.place(Role::ProxyLeader(index));
            place.into_iter().map(|place| place.address).collect()
        } else {
            let to = self.receivers(pool, audience).into_iter();
            to.filter_map(|to| self.book.get(to)).collect()
        }
    }

    /// The nodes of `pool` that `audience` names, and the replicas of the tier when it
    /// is the learners: no pool names them.
    fn receivers(&self, pool: &[NodeId], audience: &Audience) -> Vec<NodeId> {
        let replicas = (*audience == Audience::Learners).then(|| self.book.replicas());
        let nodes = audience.resolve(pool, self.id).into_iter();
        nodes.chain(replicas.into_iter().flatten()).collect()
    }

    /// The main loop of [`run_node`]: drain the core, then a beat when one is
    /// due, or the packets that wait, until the node retires or fails.
    async fn run(&mut self, random: impl Random) -> Result<(), TaskError> {
        let tick = self.config.tunables.tick;
        let mut next_beat = self.clock.now() + tick;
        loop {
            if let Some((low, high)) = self.election_range() {
                self.core
                    .set_election_timeout(random.between(low, high.max(low + 1)));
            }
            self.drain_and_open_page().await?;
            self.declare();
            self.numbers.holds(&Holds {
                waiting: self.proposed.len(),
                reads: self.reads.held(),
                remembered: self.taken.len(),
                leads: self.core.is_leader(),
            });
            let wait = next_beat.saturating_sub(self.clock.now());
            // A due beat goes first: `first` polls the network before the clock,
            // so steady traffic would otherwise starve the beats (heartbeats,
            // resends, election timeouts, the expiry of calls).
            if wait.is_zero() {
                let flow = self.beat_and_scrub().await?;
                next_beat = next_beat_after(next_beat, tick, self.clock.now());
                if flow == Flow::Retired {
                    return Ok(());
                }
                // The packets that wait go before the next beat, also when each
                // persist takes longer than a beat: the election clock must not
                // run while the beats of a live leader stay unread.
                if self.take_waiting().await? == Flow::Retired {
                    return Ok(());
                }
                continue;
            }
            // A long recovery runs over many pages, and so do the readers of old
            // records: between two pages the node takes the packets that already
            // wait, and it sleeps only once no page is left.
            let more = self.drained;
            let packet = self.disk_wait.receive(&self.network);
            let woken = if more {
                first(packet, std::future::ready(())).await
            } else {
                first(packet, self.clock.sleep(wait)).await
            };
            match woken {
                First::Left(packet) => {
                    let packet = packet.map_err(TaskError::Network)?;
                    if self.take(packet).await? == Flow::Retired {
                        return Ok(());
                    }
                    if self.take_waiting().await? == Flow::Retired {
                        return Ok(());
                    }
                }
                First::Right(()) if more => {}
                First::Right(()) => {
                    let flow = self.beat_and_scrub().await?;
                    next_beat = next_beat_after(next_beat, tick, self.clock.now());
                    if flow == Flow::Retired {
                        return Ok(());
                    }
                }
            }
        }
    }

    /// Drains the core, then opens the next page of a recovery or of an
    /// apply walk, if one runs, and drains it.
    ///
    /// One page, not all of them: a new leader proposes the log that its
    /// Phase 1 found again, page by page, and each page is a persist. A node
    /// that drains them all in one call sends no beat and counts no vote
    /// until the last one. Its followers then see a log that does not move,
    /// ask for a new round (`Recover`), and the leader drops the round that
    /// was about to decide the log.
    ///
    /// The page is drained at once, so what the node answers between two
    /// pages comes from a durable state, or from slots that a quorum chose.
    async fn drain_and_open_page(&mut self) -> Result<(), TaskError> {
        self.drain().await?;
        if std::mem::take(&mut self.drained) {
            self.core.advance_recovery();
        }
        self.drain().await?;
        self.recall().await?;
        self.drain().await?;
        self.answer_from_disk().await
    }

    /// Reads one page from the disk for the readers that wait for it, and answers
    /// them. The packets that wait go before the next page: a page is many disk
    /// calls, and the votes and the commits of the writes wait for the same task.
    /// All pages in a row would hold each write back for as long as all readers
    /// take together.
    async fn answer_from_disk(&mut self) -> Result<(), TaskError> {
        let Some(due) = self.reads.next_page() else {
            return Ok(());
        };
        let (core, tunables) = (&self.core, &self.config.tunables);
        let mut held = self.held();
        held.extend(due.wanted());
        let answer = in_disk_wait!(
            self,
            held,
            page(tunables, &due, &mut self.storage, |old, max, bytes| {
                core.read_log_with(old, due.from, max, bytes)
            })
        );
        let answer = answer.map_err(TaskError::Storage)?;
        for (reply_to, ctx) in &due.to {
            self.answer(reply_to, *ctx, answer.clone()).await;
        }
        if self.reads.has_page() {
            probe!(
                reachable,
                "paros-journal: packets go between two pages of readers"
            );
            self.drained = true;
        }
        Ok(())
    }

    /// Reads from the disk the old learned records that the core waits for, a
    /// bounded part of them, and steps them in. The node then takes the packets
    /// that wait before it reads the next part, as between two pages of a
    /// recovery.
    async fn recall(&mut self) -> Result<(), TaskError> {
        let slots = self.core.recalls();
        if slots.is_empty() {
            return Ok(());
        }
        let budget = self.config.core_limits().answer_bytes();
        let records = in_disk_wait!(self, self.held(), self.storage.recall(&slots, budget));
        let records = records.map_err(TaskError::Storage)?;
        probe!(
            reachable,
            "paros-journal: a node reads old records from its disk"
        );
        self.core.recalled(records);
        self.drained = true;
        Ok(())
    }

    /// Drains the batches of the core until it has nothing more to do: for
    /// each batch, persist, then send, then answer.
    ///
    /// The batch is copied out of the core and released before the first
    /// await, as the contract of `Ready` asks of an async driver ("Async
    /// drivers"). The core then holds the flight rule itself: it panics on
    /// any input until [`ColocatedNode::durable`] gives the flight back,
    /// and the loop gives it back only after the persist, or at once for a
    /// batch that needs none ([`Relaxed`]).
    async fn drain(&mut self) -> Result<(), TaskError> {
        loop {
            // The set that the core believes in force names where its
            // members are: a matchmaker that joined under a new id is in
            // no `JournalConfig` (#1869 (pool refills)).
            if let Some(set) = self.core.matchmaker_set() {
                self.book.learn_matchmakers(set);
            }
            let pool = self.core.pool().to_vec();
            let ready = self.core.ready();
            if ready.is_empty() {
                ready.advance();
                return Ok(());
            }
            self.drained = true;
            let writes = ready.writes().to_vec();
            let messages = ready.messages().to_vec();
            let to_matchmakers = ready.to_matchmakers();
            let committed = ready.committed().to_vec();
            let results = ready.results().to_vec();
            let served: Vec<(ReaderId, u64)> = ready
                .read_states()
                .iter()
                .map(|read| (read.reader, read.ctx))
                .collect();
            let flight = ready.release();
            // 1. Persist. From here the batch survives a crash.
            //    Learned slots alone wait for the next sync ([`Relaxed`]).
            if !writes.is_empty() {
                let writes = self.relaxed.join(writes, self.clock.now());
                if self.persist(&writes).await? {
                    hint!("paros-journal: a node batch is durable, not sent").await;
                } else {
                    hint!("paros-journal: the learned slots of a node wait for a sync").await;
                }
            }
            self.core.durable(flight);
            // A move or a campaign that this batch started, and a view
            // that it changed, are declared before any message of the
            // batch leaves.
            self.declare();
            // 2. Send.
            self.send(&pool, messages).await;
            let me = self.book.get(self.id);
            for (to, request) in to_matchmakers {
                if matches!(request, ToMatchmaker::Gc(_)) && self.holds_gc() {
                    continue;
                }
                if let (Some(address), Some(me)) = (self.book.matchmaker(to), &me) {
                    let packet = Packet::ToMatchmaker {
                        request,
                        reply_to: me.clone(),
                    };
                    let _ = self.network.send(address, packet).await;
                }
            }
            // 3. Learn: the slots that this batch decided, their results,
            //    and the reads that it served. A page that is not in memory
            //    waits for [`Self::answer_from_disk`].
            self.learn_committed(committed);
            for batch in results {
                send_results(&self.network, self.config, batch).await;
            }
            for read in served {
                let (core, tunables) = (&self.core, &self.config.tunables);
                let in_memory = |from, max| {
                    page_in_memory(tunables, (from, max), |old, max, bytes| {
                        core.read_log_with(old, from, max, bytes)
                    })
                };
                if let Some((reply_to, answer)) = self.reads.serve(read, in_memory) {
                    self.answer(&reply_to, read.1, answer).await;
                }
            }
            self.answer_moves().await;
        }
    }

    /// Ends the wait for each batch of this node whose slot is in `committed`,
    /// chosen or not.
    fn learn_committed(&mut self, committed: Vec<Committed>) {
        for committed in committed {
            if let QuorumSystem::Grid { cols, .. } = self.config.quorum
                && let Some(proposed) = self.proposed.get(&committed.slot)
                && proposed.ballot == committed.ballot
                && committed
                    .command
                    .requests()
                    .iter()
                    .any(|request| matches!(request.op, Op::Write(_)))
                && let Some(column) = proposed.column
                && self.grid_columns.insert(column)
                && self.grid_columns.len() == cols
            {
                probe!(
                    reachable,
                    "paros-journal: a grid journal chooses writes in every column"
                );
            }
            let Some(proposed) = self.proposed.remove(&committed.slot) else {
                continue;
            };
            if committed.command != proposed.command {
                self.numbers.dropped(1);
                continue;
            }
            let took = self.clock.now().saturating_sub(proposed.at);
            self.numbers.chosen(&proposed.command, took);
            if proposed
                .command
                .requests()
                .iter()
                .any(|request| matches!(request.op, Op::Write(_)))
                && proposed.members != self.core.acceptors().members()
            {
                probe!(reachable, "paros-journal: a write is applied across a move");
            }
        }
    }

    /// Answers each move whose ballot a matchmaker quorum registered. A
    /// leader that may bypass Phase 1 moves at the next step of its ballot,
    /// and leads at that step once a matchmaker quorum registered it (MMP
    /// §4.4). Another leader moves by a campaign at a fresh round, and
    /// leads at it once a matchmaker quorum registered it and its Phase 1
    /// won. Either way the node answers once it leads at the move's round
    /// and at its step or later. While the node is a candidate at the
    /// move's round, the move waits. A move whose node no longer runs at
    /// its round gets no answer: a later leader deposed it before the
    /// registration reached a quorum, so the move never takes effect, and
    /// the handle hears nothing, as when a call is lost.
    async fn answer_moves(&mut self) {
        let ballot = self.core.ballot();
        let leads = self.core.is_leader();
        let mut answers = Vec::new();
        self.moving
            .retain(|moving| match move_state(ballot, leads, moving.ballot) {
                MoveState::Waits => true,
                MoveState::Registered => {
                    answers.push((moving.reply_to.clone(), moving.id, moving.ballot));
                    false
                }
                MoveState::Deposed => false,
            });
        for (reply_to, id, ballot) in answers {
            probe!(
                reachable,
                "paros-journal: a node answers a move once it is registered"
            );
            self.answer(&reply_to, id, ClientAnswer::Reconfiguring(ballot))
                .await;
        }
    }

    async fn answer(&self, reply_to: &Address, id: u64, answer: ClientAnswer) {
        mark_answer(&answer);
        let _ = self
            .network
            .send(reply_to, Packet::Answer { id, answer })
            .await;
    }
}

/// Marks each kind of answer that a node sends: the simulation must reach
/// every answer and every refusal of a read and of the calls of an
/// operator.
fn mark_answer(answer: &ClientAnswer) {
    match answer {
        ClientAnswer::Records { .. } => {
            probe!(
                reachable,
                "paros-journal: a node answers a read with records"
            );
        }
        ClientAnswer::Truncated(_) => {
            probe!(reachable, "paros-journal: a node answers a read truncated");
        }
        ClientAnswer::NotLeader(..) => {
            probe!(reachable, "paros-journal: a node answers not leader");
        }
        // A node serves a read only once its fold reaches the read's index.
        // By then it applied every `Truncate` chosen at or below the index,
        // so a read below them is `Truncated`. A `Truncate` chosen before
        // the `PreRead` lies at or below the index (the row meets its write
        // quorum), and a read after a reboot has an index past every chosen
        // slot. `NotServed` needs a trim-point jump that carries a lagging
        // replica past the index of a read it holds, while a `Truncate`
        // chosen after the `PreRead` sits unfolded above the jump point, or
        // a jump that comes while a served read waits for the disk: races
        // inside one read window that no steer of the walk aims at. It has
        // no mark. The two places that refuse a call or a read past
        // the bound of a node mark `Busy` themselves. consensus-sim judges
        // an adoption (`retiring`): no journal walk builds a
        // matchmaker that holds a named node retired.
        ClientAnswer::NotServed | ClientAnswer::Busy | ClientAnswer::Adopted => {}
        ClientAnswer::Members(_) => {
            probe!(reachable, "paros-journal: a node answers the members");
        }
        ClientAnswer::Reconfiguring(_) => {
            probe!(reachable, "paros-journal: a node answers a move started");
        }
        ClientAnswer::HandingOver(_) => {
            probe!(
                reachable,
                "paros-journal: a node answers the set it believes"
            );
        }
        ClientAnswer::ChangeRefused(refusal) => mark_change_refused(*refusal),
        ClientAnswer::Retired => {
            probe!(reachable, "paros-journal: a node answers retired");
        }
        ClientAnswer::RetireWaits(wait) => mark_retire_wait(*wait),
        ClientAnswer::SteppedDown => {
            probe!(reachable, "paros-journal: a node answers stepped down");
        }
    }
}

/// Marks each reason why a node waits to retire.
fn mark_retire_wait(wait: RetireWait) {
    match wait {
        RetireWait::Member => {
            probe!(
                reachable,
                "paros-journal: a node answers a retire waits: member"
            );
        }
        RetireWait::Leader => {
            probe!(
                reachable,
                "paros-journal: a node answers a retire waits: leader"
            );
        }
        RetireWait::NoFloor => {
            probe!(
                reachable,
                "paros-journal: a node answers a retire waits: no floor"
            );
        }
        RetireWait::Checking => {
            probe!(
                reachable,
                "paros-journal: a node answers a retire waits: checking"
            );
        }
    }
}

/// Why a move from the nodes `now` onto the nodes `target` (sorted, with no
/// repeat) leaves the journal with no failure to survive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplicationRefusal {
    /// A single journal keeps its one node.
    Single,
    /// A replicated journal never moves to fewer than
    /// [`Replication::LEAST`] nodes: such a set keeps no copy to heal a
    /// hidden damage from once the old members retire.
    BelowThree,
}

/// The refusal of a move from `now` onto `target` for the replication of
/// the journal, if any. A target equal to `now` moves nothing, so the core
/// answers it (`Unchanged`). The first configuration of the journal decides
/// the replication (a first configuration of two nodes is replicated), so
/// every node gives the same answer. The check comes after the shape check
/// (`UnknownMember`) and before the core.
fn replication_refusal(
    replication: Replication,
    now: &[NodeId],
    target: &[NodeId],
) -> Option<ReplicationRefusal> {
    if target == now {
        return None;
    }
    match replication {
        Replication::Single => Some(ReplicationRefusal::Single),
        Replication::Replicated if target.len() < Replication::LEAST => {
            Some(ReplicationRefusal::BelowThree)
        }
        Replication::Replicated => None,
    }
}

/// Marks each refusal of a change of the operator or of the controller.
fn mark_change_refused(refusal: ChangeRefusal) {
    match refusal {
        ChangeRefusal::Stale => {
            probe!(reachable, "paros-journal: a node refuses a change: stale");
        }
        ChangeRefusal::Moving => {
            probe!(reachable, "paros-journal: a node refuses a change: moving");
        }
        ChangeRefusal::Unchanged => {
            probe!(
                reachable,
                "paros-journal: a node refuses a change: unchanged"
            );
        }
        ChangeRefusal::UnknownMember => {
            probe!(
                reachable,
                "paros-journal: a node refuses a change: unknown member"
            );
        }
        // A node refuses a move as `Retired` only when the move names a
        // node that left and forgot it while a matchmaker holds it retired:
        // a controller that restarted offers such a node as a spare, or
        // the settle tail books it before a `MatchmakerReport` shows the
        // retirement. No steer of the walk aims at these races, so
        // `Retired` has no mark. Only a leader whose round counter reached
        // its last value meets `RoundExhausted`: no run opens that many
        // rounds. Only a journal controller refuses a handover while it
        // runs one (`HandingOver`), or before it heard which matchmaker set
        // is in force (`Unproven`); a node never answers them. `reconfigure` marks each case of
        // `Replication` where it refuses.
        ChangeRefusal::Retired
        | ChangeRefusal::RoundExhausted
        | ChangeRefusal::HandingOver
        | ChangeRefusal::Unproven
        | ChangeRefusal::Replication => {}
    }
}

#[cfg(test)]
mod tests {
    use crate::ports::{DiskProgress, Records, Scrub, Scrubbed, Storage};
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;
    use std::future::Future;
    use std::io;
    use std::pin::{Pin, pin};
    use std::rc::Rc;
    use std::sync::Mutex;
    use std::task::{Context, Poll, Waker};

    use paros_consensus::Value;
    use paros_consensus::contract::{AcceptorWrite, MemStorage, Party};
    use paros_consensus::journal::{ClientAddress, Control, Entry, JournalId, LeaderUuid, Seq};
    use paros_consensus::matchmaker::{
        FromMatchmaker, MatchOutcome, MatchRefusal, MatchReply, Registration, RegistrationKind,
        ToMatchmaker,
    };
    use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet, ProxyId};
    use paros_metrics::{MemoryMetrics, NoMetrics};

    use super::*;
    use crate::config::{Place, REPLY_ADDRESS_BYTES, endpoint_of};
    use crate::numbers::{CAMPAIGNS, LEADS};
    use crate::task::tests::{catch_up_pages, feedback_naming_node_9, recall_from};

    /// A node storage: its writes are the writes of the core.
    struct NodeDisk(Option<MemStorage>);

    impl Storage for NodeDisk {
        type Image = Option<MemStorage>;
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
            std::future::ready(Ok(self.0.take()))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Err(io::Error::other("this test boots only")))
        }
        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            std::future::ready(Ok(Scrub::UNCHECKED))
        }
    }

    impl LearnedStorage for NodeDisk {
        fn progress(&self) -> DiskProgress {
            DiskProgress::default()
        }

        fn keep_recent(&mut self, _bytes: u64) {}

        fn recall(
            &mut self,
            _slots: &[Slot],
            _max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            std::future::ready(Err(io::Error::other("this test reads no old record")))
        }
    }

    /// A network, a clock and random values that a refused boot never uses.
    struct Unused;

    impl Network for Unused {
        fn send(&self, _to: &Address, _packet: Packet) -> impl Future<Output = io::Result<()>> {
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
    }

    impl Clock for Unused {
        fn now(&self) -> Duration {
            Duration::ZERO
        }

        fn sleep(&self, _duration: Duration) -> impl Future<Output = ()> {
            std::future::pending()
        }
    }

    impl Random for Unused {
        fn between(&self, low: u64, _high: u64) -> u64 {
            low
        }
    }

    fn journal(id: u64) -> JournalConfig {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        JournalConfig::new(JournalId(id), nodes, matchmakers)
    }

    /// Boots node 1 of `config` on `image`; the boot must end at once.
    fn boot(config: &JournalConfig, image: Option<MemStorage>) -> Result<(), TaskError> {
        let run = run_node(
            config,
            NodeId(1),
            NodeDisk(image),
            Unused,
            Unused,
            Unused,
            NoMetrics,
        );
        match pin!(run)
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(result) => result,
            Poll::Pending => panic!("node 1 ran on a storage that is not its own"),
        }
    }

    /// The shards that ended.
    struct Gone(Rc<RefCell<Vec<String>>>);

    impl moonpool_buggify::shard::Sink for Gone {
        fn declare(&self, declaration: moonpool_buggify::shard::Declaration) {
            if declaration.sets.is_none() {
                self.0.borrow_mut().push(declaration.name);
            }
        }
    }

    /// Node 1 declared an order at round 2, and crashed. Its next boot ends
    /// the shard when the disk holds no promise of round 2, and only then.
    #[test]
    fn a_boot_ends_the_shard_of_an_order_that_the_disk_lost() {
        let config = journal(1);
        let target = nodes(&[1, 2]);
        let ballot = Ballot {
            round: 2,
            node: NodeId(1),
            step: 0,
        };
        let ended = |writes: &[WriteOp]| {
            let gone = Rc::new(RefCell::new(Vec::new()));
            let _clear = shard::tests::ClearSink::install(Box::new(Gone(Rc::clone(&gone))));
            let host = |address: &Address| address.0.clone();
            let book = AddressBook::new(&config);
            let at = (ballot, None);
            assert!(shard::declare_registration(
                &config,
                &book,
                NodeId(1),
                at,
                &target,
                &host
            ));
            let mut disk = MemStorage::new(config.node_config(NodeId(1)));
            disk.apply(writes);
            let run = run_node(
                &config,
                NodeId(1),
                NodeDisk(Some(disk)),
                Unused,
                Unused,
                Unused,
                NoMetrics,
            );
            let poll = pin!(run)
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
            assert!(poll.is_pending(), "node 1 runs: {poll:?}");
            gone.take()
        };
        let shard = shard::registration(config.journal, NodeId(1), &target);
        assert_eq!(ended(&[]), vec![shard]);
        assert_eq!(
            ended(&[WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot))]),
            Vec::<String>::new()
        );
    }

    /// A network that delivers one controller's ask for feedback, then
    /// nothing, and records what the node sends.
    struct AskOnce {
        ask: Mutex<Option<Packet>>,
        sent: Mutex<Vec<Packet>>,
    }

    impl Network for &AskOnce {
        fn send(&self, _to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.sent.lock().expect("one thread").push(packet);
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            let next = self.ask.lock().expect("one thread").take();
            match next {
                Some(packet) => Ok(packet),
                None => std::future::pending().await,
            }
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// A store keeps the format marker, which records no count: a node
    /// boots on it with the proxy leaders of its journal, and reports a
    /// configuration that names them.
    #[test]
    fn a_node_boots_on_its_marker_with_the_proxy_leaders_of_its_journal() {
        let config = journal(1)
            .with_controllers([(NodeId(100), Address::from("controller"))])
            .with_proxy_leaders([Address::from("proxy-0"), Address::from("proxy-1")]);
        let marker = config.node_config(NodeId(1)).recorded();
        assert_eq!(marker.proxy_count, 0, "the marker records no count");
        let network = AskOnce {
            ask: Mutex::new(Some(Packet::AskFeedback {
                reply_to: Address::from("controller"),
                ask: 1,
            })),
            sent: Mutex::new(Vec::new()),
        };
        let run = run_node(
            &config,
            NodeId(1),
            NodeDisk(Some(MemStorage::new(marker))),
            &network,
            Unused,
            Unused,
            NoMetrics,
        );
        let poll = pin!(run)
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        assert!(poll.is_pending(), "node 1 runs: {poll:?}");
        let sent = network.sent.lock().expect("one thread");
        let acceptors = sent
            .iter()
            .find_map(|packet| match packet {
                Packet::Feedback {
                    feedback: Feedback::Node { node, .. },
                    ..
                } => Some(node.acceptors.clone()),
                _ => None,
            })
            .expect("node 1 answers the ask");
        assert_eq!(
            acceptors.proxy_count(),
            2,
            "the configuration in force names the proxy leaders"
        );
    }

    /// A storage whose I/O passes its time limit: a disk that hangs.
    struct Hung;

    impl Storage for Hung {
        type Image = Option<MemStorage>;
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
            std::future::ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "a storage I/O took more than 30s",
            )))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            std::future::pending()
        }

        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            std::future::pending()
        }
    }

    impl LearnedStorage for Hung {
        fn progress(&self) -> DiskProgress {
            DiskProgress::default()
        }

        fn keep_recent(&mut self, _bytes: u64) {}

        fn recall(
            &mut self,
            _slots: &[Slot],
            _max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            std::future::ready(Err(io::Error::other("this test reads no old record")))
        }
    }

    /// A clock whose every wait is over at once.
    struct Elapsed;

    impl Clock for Elapsed {
        fn now(&self) -> Duration {
            Duration::ZERO
        }

        fn sleep(&self, _duration: Duration) -> impl Future<Output = ()> {
            std::future::ready(())
        }
    }

    #[test]
    fn a_node_whose_storage_times_out_stops() {
        let config = journal(1);
        let run = run_node(&config, NodeId(1), Hung, Unused, Elapsed, Unused, NoMetrics);
        let Poll::Ready(result) = pin!(run)
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("node 1 waits for a hung disk");
        };
        match result {
            Err(TaskError::Storage(error)) => {
                assert_eq!(error.kind(), io::ErrorKind::TimedOut, "a device failure");
            }
            other => panic!("node 1 stopped with {other:?}, not a timed-out load"),
        }
    }

    /// A node storage that keeps nothing, never fails, and counts its
    /// persists.
    struct Sink<'a> {
        image: Option<MemStorage>,
        persists: &'a Cell<usize>,
    }

    impl Storage for Sink<'_> {
        type Image = Option<MemStorage>;
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
            std::future::ready(Ok(self.image.take()))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            self.persists.set(self.persists.get() + 1);
            std::future::ready(Ok(()))
        }

        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            std::future::ready(Ok(Scrub::UNCHECKED))
        }
    }

    impl LearnedStorage for Sink<'_> {
        fn progress(&self) -> DiskProgress {
            DiskProgress::default()
        }

        fn keep_recent(&mut self, _bytes: u64) {}

        fn recall(
            &mut self,
            _slots: &[Slot],
            _max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            std::future::ready(Err(io::Error::other("this test reads no old record")))
        }
    }

    /// A packet that the node sent: where, what, and the persists done
    /// before it left.
    type Sent = (Address, Packet, usize);

    /// A network that hands out its packets once, then waits for ever, and
    /// keeps every packet that the node sends, with the persists of its
    /// [`Sink`] done before it. A packet arrives only after as many persists
    /// as its number says.
    struct Script<'a> {
        inbox: Mutex<VecDeque<(usize, Packet)>>,
        sent: Mutex<Vec<Sent>>,
        persists: &'a Cell<usize>,
    }

    impl Network for &Script<'_> {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            let done = self.persists.get();
            self.sent.lock().unwrap().push((to.clone(), packet, done));
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            let done = self.persists.get();
            let next = self
                .inbox
                .lock()
                .unwrap()
                .pop_front_if(|(after, _)| *after <= done);
            match next {
                Some((_, packet)) => Ok(packet),
                None => std::future::pending().await,
            }
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// Node 1 of `config` takes `packets`, which all wait when it starts:
    /// the number of its persists, and the packets that it sent.
    fn run_on(config: &JournalConfig, packets: Vec<Packet>) -> (usize, Vec<Sent>) {
        let packets = packets.into_iter().map(|packet| (0, packet));
        run_script(config, Duration::ZERO, packets)
    }

    /// A clock that only a persist moves, by the time that one takes.
    struct Working<'a> {
        persists: &'a Cell<usize>,
        persist: Duration,
    }

    impl Clock for Working<'_> {
        fn now(&self) -> Duration {
            self.persist * u32::try_from(self.persists.get()).expect("few persists")
        }

        fn sleep(&self, _duration: Duration) -> impl Future<Output = ()> {
            std::future::pending()
        }
    }

    /// Like [`run_on`], where each packet arrives after its number of
    /// persists, and each persist takes `persist`.
    fn run_script(
        config: &JournalConfig,
        persist: Duration,
        packets: impl IntoIterator<Item = (usize, Packet)>,
    ) -> (usize, Vec<Sent>) {
        let persists = Cell::new(0);
        let storage = Sink {
            image: Some(MemStorage::new(config.node_config(NodeId(1)))),
            persists: &persists,
        };
        run_storage(config, persist, (storage, &persists), packets)
    }

    /// Like [`run_script`], on `storage`, which counts its persists in
    /// `persists`.
    fn run_storage(
        config: &JournalConfig,
        persist: Duration,
        (storage, persists): (
            impl LearnedStorage<Image = Option<MemStorage>>,
            &Cell<usize>,
        ),
        packets: impl IntoIterator<Item = (usize, Packet)>,
    ) -> (usize, Vec<Sent>) {
        let script = Script {
            inbox: Mutex::new(packets.into_iter().collect()),
            sent: Mutex::default(),
            persists,
        };
        let clock = Working { persists, persist };
        let run = run_node(
            config,
            NodeId(1),
            storage,
            &script,
            clock,
            Unused,
            NoMetrics,
        );
        let mut run = pin!(run);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..8 {
            assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
        }
        assert!(
            script.inbox.lock().unwrap().is_empty(),
            "the node took every packet"
        );
        let sent = std::mem::take(&mut *script.sent.lock().unwrap());
        (persists.get(), sent)
    }

    /// The answer that node 1 of `config` sends to a handle for `call`.
    fn answer_of(config: &JournalConfig, call: ClientCall) -> Option<ClientAnswer> {
        let handle = Address::from("handle");
        let packet = Packet::Call {
            reply_to: handle.clone(),
            id: 7,
            call,
        };
        sent_after(config, packet)
            .into_iter()
            .find_map(|(to, packet)| match packet {
                Packet::Answer { id: 7, answer } if to == handle => Some(answer),
                _ => None,
            })
    }

    /// The packets that node 1 of `config` sends after it takes `packet`.
    fn sent_after(config: &JournalConfig, packet: Packet) -> Vec<(Address, Packet)> {
        let (_, sent) = run_on(config, vec![packet]);
        sent.into_iter()
            .map(|(to, packet, _)| (to, packet))
            .collect()
    }

    /// A `Prepare` of node 2 at `round`, on nodes 1, 2 and 3: node 1
    /// promises it, a write.
    fn prepare(round: u64) -> Packet {
        prepare_on(&[1, 2, 3], round)
    }

    /// A `Prepare` of node 2 at `round`, on `members`.
    fn prepare_on(members: &[u64], round: u64) -> Packet {
        Packet::Peer {
            from: NodeId(2),
            message: Message::Prepare {
                reply_to: NodeId(2),
                ballot: Ballot {
                    round,
                    node: NodeId(2),
                    step: 0,
                },
                from_slot: Slot(1),
                config: Some(
                    AcceptorConfig::try_new(nodes(members), QuorumSystem::Majority)
                        .expect("a configuration"),
                ),
            },
        }
    }

    /// An acceptor whose list names the old place of a proxy leader votes at
    /// the place that the `Accept` names. A message of an older place that
    /// comes late does not take the vote back.
    #[test]
    fn a_vote_goes_to_the_place_that_the_proxy_leader_names() {
        let accept = |generation, address: &str| Packet::FromProxy {
            from: ProxyId(1),
            at: Place {
                generation,
                address: Address::from(address),
            },
            message: Message::Accept {
                reply_to: Party::Proxy(ProxyId(1)),
                leader: NodeId(2),
                ballot: Ballot {
                    round: 2,
                    node: NodeId(2),
                    step: 0,
                },
                slot: Slot(1),
                command: Command::Noop,
                config: Some(
                    AcceptorConfig::try_new(nodes(&[1, 2, 3]), QuorumSystem::Majority)
                        .expect("a configuration"),
                ),
                chosen: Slot(0),
                column: None,
            },
        };
        let votes = |packets| {
            let config = journal(1).with_proxy_leaders(["old-0", "old-1"].map(Address::from));
            let (_, sent) = run_on(&config, packets);
            let votes = sent.into_iter().filter_map(|(to, packet, _)| match packet {
                Packet::Peer {
                    message: Message::Accepted { .. },
                    ..
                } => Some(to.0),
                _ => None,
            });
            votes.collect::<BTreeSet<_>>()
        };
        let new = BTreeSet::from(["new-1".to_owned()]);
        assert_eq!(votes(vec![accept(2, "new-1")]), new);
        assert_eq!(votes(vec![accept(2, "new-1"), accept(1, "old-1")]), new);
    }

    #[test]
    fn the_packets_that_wait_share_one_persist() {
        let config = journal(1);
        assert_eq!(run_on(&config, vec![prepare(1)]).0, 1);
        let (persists, sent) = run_on(&config, vec![prepare(1), prepare(2), prepare(3)]);
        assert_eq!(persists, 1);
        // Each promise leaves, after the one persist.
        let promises: Vec<usize> = sent
            .iter()
            .filter(|(_, packet, _)| {
                matches!(
                    packet,
                    Packet::Peer {
                        message: Message::Promise { .. },
                        ..
                    }
                )
            })
            .map(|(_, _, done)| *done)
            .collect();
        assert_eq!(promises, [1, 1, 1]);
    }

    /// The word of a replica that moved is read before the persist: what leaves
    /// after it goes to the new place.
    #[test]
    fn a_node_reads_where_a_replica_moved_before_its_persist() {
        let moved = Packet::Feedback {
            ask: 0,
            feedback: Feedback::ReplicaAnnounce {
                index: 0,
                place: Place {
                    generation: 2,
                    address: Address::from("new"),
                },
            },
        };
        let packets = vec![prepare(1), moved, prepare(2)];
        assert_eq!(run_on(&journal(1), packets).0, 1);
    }

    /// A node storage that ends its first pass at the third scrub, then one at
    /// each scrub, and keeps what each one was asked. The scrub `damage`,
    /// counted from 1, finds damage.
    struct Passes<'a> {
        image: Option<MemStorage>,
        soon: &'a Mutex<Vec<bool>>,
        damage: Option<usize>,
    }

    impl Storage for Passes<'_> {
        type Image = Option<MemStorage>;
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
            std::future::ready(Ok(self.image.take()))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn scrub(&mut self, soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            let mut asked = self.soon.lock().unwrap();
            asked.push(soon);
            let found = match asked.len() {
                scrub if Some(scrub) == self.damage => Scrubbed::Damage,
                0..3 => Scrubbed::Part,
                _ => Scrubbed::Pass,
            };
            std::future::ready(Ok(Scrub {
                read: true,
                found,
                stores: 1,
            }))
        }
    }

    impl LearnedStorage for Passes<'_> {
        fn progress(&self) -> DiskProgress {
            DiskProgress::default()
        }

        fn keep_recent(&mut self, _bytes: u64) {}

        fn recall(
            &mut self,
            _slots: &[Slot],
            _max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            std::future::ready(Err(io::Error::other("this test reads no old record")))
        }
    }

    /// A clock whose every wait ends at the next poll.
    struct NextPoll;

    impl Clock for NextPoll {
        fn now(&self) -> Duration {
            Duration::ZERO
        }

        async fn sleep(&self, _duration: Duration) {
            let mut waited = false;
            std::future::poll_fn(|_| {
                if std::mem::replace(&mut waited, true) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
        }
    }

    /// Polls the node `run`, which must not end, until `done`.
    fn poll_until<R>(mut run: Pin<&mut impl Future<Output = R>>, done: impl Fn() -> bool) {
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..100_000 {
            if done() {
                return;
            }
            assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
        }
        panic!("the node does not get there");
    }

    /// A spare asks for the end of a pass soon until the pass that it owes
    /// ended, and no more after it. A member never does.
    #[test]
    fn a_spare_scrubs_at_the_pace_of_a_member_once_its_pass_ended() {
        let mut config = journal(1).with_members([2, 3].map(NodeId));
        // The passes follow each other: the test looks at several.
        config.tunables.scrub_pass_rest = Duration::ZERO;
        for (node, first) in [(1, true), (2, false)] {
            let node = NodeId(node);
            let soon = Mutex::default();
            let storage = Passes {
                image: Some(MemStorage::new(config.node_config(node))),
                soon: &soon,
                damage: None,
            };
            let run = run_node(&config, node, storage, Unused, NextPoll, Unused, NoMetrics);
            let mut run = pin!(run);
            poll_until(run.as_mut(), || soon.lock().unwrap().len() >= 6);
            let soon = soon.lock().unwrap();
            assert_eq!(soon[..3], [first; 3], "node {node:?} until its pass ended");
            assert_eq!(soon[3..6], [false; 3], "node {node:?} after its pass");
        }
    }

    /// The matchmakers of [`journal`], and nodes 2 and 3, which lead no more.
    /// They answer node 1 at once: node 2 led at [`LED`] and node 3 voted for
    /// slot 1 there. Each `Accept` of node 1 is lost.
    #[derive(Default)]
    struct LostAccepts {
        inbox: Mutex<VecDeque<Packet>>,
        /// The ballot of each `Heartbeat` to node 2, in order.
        beats: Mutex<Vec<Ballot>>,
    }

    impl LostAccepts {
        /// What the matchmaker or the node at `to` answers to `packet`.
        fn answer(&self, to: &Address, packet: Packet) -> Option<Packet> {
            let id = to.0.rsplit('-').next()?.parse().ok()?;
            let message = match packet {
                Packet::ToMatchmaker {
                    request: ToMatchmaker::Match(request),
                    ..
                } => {
                    let led = Registration {
                        config: request.config,
                        kind: RegistrationKind::Belief,
                    };
                    return Some(Packet::FromMatchmaker(FromMatchmaker::Match(MatchReply {
                        matchmaker: MatchmakerId(id),
                        to: request.from,
                        ballot: request.ballot,
                        generation: request.generation,
                        outcome: MatchOutcome::Registered {
                            from_ballot: request.from_ballot.unwrap_or_default(),
                            history: BTreeMap::from([(LED, led)]),
                            next_from_ballot: None,
                            gc_watermark: Ballot::default(),
                        },
                    })));
                }
                Packet::Peer { message, .. } => message,
                _ => return None,
            };
            let from = NodeId(id);
            let message = match message {
                Message::Prepare {
                    ballot, from_slot, ..
                } => Message::Promise {
                    from,
                    ballot,
                    from_slot,
                    accepted: (from == NodeId(3))
                        .then_some((Slot(1), (LED, Command::Noop)))
                        .into_iter()
                        .collect(),
                    faulty: BTreeMap::new(),
                    next_from_slot: None,
                    won: (from == LED.node).then_some(LED),
                },
                Message::Heartbeat { ballot, .. } => {
                    if from == NodeId(2) {
                        self.beats.lock().unwrap().push(ballot);
                    }
                    Message::HeartbeatAck {
                        disk: None,
                        from,
                        ballot,
                        floor: None,
                        watermark: None,
                        chosen_watermark: Slot(0),
                        beat: 0,
                    }
                }
                _ => return None,
            };
            Some(Packet::Peer { from, message })
        }
    }

    impl Network for &LostAccepts {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            let answer = self.answer(to, packet);
            self.inbox.lock().unwrap().extend(answer);
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            let next = self.inbox.lock().unwrap().pop_front();
            match next {
                Some(packet) => Ok(packet),
                None => std::future::pending().await,
            }
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// The matchmakers of [`journal`] hold two configurations below each
    /// ballot that node 1 asks at, and nodes 2 and 3 promise at once.
    #[derive(Default)]
    struct TwoPriors {
        inbox: Mutex<VecDeque<Packet>>,
    }

    impl TwoPriors {
        /// What the matchmaker or the node at `to` answers to `packet`.
        fn answer(to: &Address, packet: Packet) -> Option<Packet> {
            let id = to.0.rsplit('-').next()?.parse().ok()?;
            let message = match packet {
                Packet::ToMatchmaker {
                    request: ToMatchmaker::Match(request),
                    ..
                } => {
                    let prior = |node: u64, members: &[u64]| {
                        let ballot = Ballot {
                            round: 0,
                            node: NodeId(node),
                            step: 0,
                        };
                        let config =
                            AcceptorConfig::try_new(nodes(members), QuorumSystem::Majority)
                                .expect("a configuration");
                        let kind = RegistrationKind::Belief;
                        (ballot, Registration { config, kind })
                    };
                    return Some(Packet::FromMatchmaker(FromMatchmaker::Match(MatchReply {
                        matchmaker: MatchmakerId(id),
                        to: request.from,
                        ballot: request.ballot,
                        generation: request.generation,
                        outcome: MatchOutcome::Registered {
                            from_ballot: request.from_ballot.unwrap_or_default(),
                            history: BTreeMap::from([prior(2, &[1, 2]), prior(3, &[2, 3])]),
                            next_from_ballot: None,
                            gc_watermark: Ballot::default(),
                        },
                    })));
                }
                Packet::Peer { message, .. } => message,
                _ => return None,
            };
            let Message::Prepare {
                ballot, from_slot, ..
            } = message
            else {
                return None;
            };
            let from = NodeId(id);
            Some(Packet::Peer {
                from,
                message: Message::Promise {
                    from,
                    ballot,
                    from_slot,
                    accepted: BTreeMap::new(),
                    faulty: BTreeMap::new(),
                    next_from_slot: None,
                    won: None,
                },
            })
        }
    }

    impl Network for &TwoPriors {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            let answer = TwoPriors::answer(to, packet);
            self.inbox.lock().unwrap().extend(answer);
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            let next = self.inbox.lock().unwrap().pop_front();
            match next {
                Some(packet) => Ok(packet),
                None => std::future::pending().await,
            }
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// A client's write of `bytes` bytes.
    fn write_of(bytes: usize) -> Request {
        Request::anonymous(Op::Write(Entry {
            leader: LeaderUuid::UNSET,
            seq: Seq(0),
            records: vec![Value::from(vec![7; bytes])],
        }))
    }

    /// The votes for large commands that wait share a persist only up to a bound: a
    /// disk that is slow never gets a batch without end.
    #[test]
    fn a_persist_holds_a_few_large_writes() {
        let accept = |slot| {
            let message = Message::Accept {
                reply_to: Party::Node(NodeId(2)),
                leader: NodeId(2),
                ballot: Ballot {
                    round: 2,
                    node: NodeId(2),
                    step: 0,
                },
                slot: Slot(slot),
                command: Command::single(write_of(100)),
                config: Some(
                    AcceptorConfig::try_new(nodes(&[1, 2, 3]), QuorumSystem::Majority)
                        .expect("a configuration"),
                ),
                chosen: Slot(0),
                column: None,
            };
            let from = NodeId(2);
            Packet::Peer { from, message }
        };
        let persists = |write_bytes| {
            let mut config = journal(1);
            config.tunables.write_bytes = write_bytes;
            run_on(&config, (1..=9).map(accept).collect()).0
        };
        // The one that wakes the node, and two more.
        assert_eq!(persists(100), 3);
        assert_eq!(persists(10_000), 1);
    }

    /// The peers of [`TwoPriors`], where a client's write waits behind each promise, and
    /// the persists of node 1 done before its first beat and before its first `Accept`.
    struct WriteBehindWin<'a> {
        peers: TwoPriors,
        persists: &'a Cell<usize>,
        beat: Cell<Option<usize>>,
        accept: Cell<Option<usize>>,
    }

    impl Network for &WriteBehindWin<'_> {
        async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
            if let Packet::Peer { message, .. } = &packet {
                let done = match message {
                    Message::Heartbeat { .. } => Some(&self.beat),
                    Message::Accept { .. } => Some(&self.accept),
                    _ => None,
                };
                if let Some(done) = done {
                    done.set(done.get().or(Some(self.persists.get())));
                }
            }
            let promises = matches!(
                packet,
                Packet::Peer {
                    message: Message::Prepare { .. },
                    ..
                }
            );
            (&self.peers).send(to, packet).await?;
            if promises {
                let reply_to = Address::from("handle");
                let requests = vec![write_of(100)];
                let write = Packet::Propose { reply_to, requests };
                self.peers.inbox.lock().unwrap().push_back(write);
            }
            Ok(())
        }

        async fn receive(&self) -> io::Result<Packet> {
            (&self.peers).receive().await
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// The followers hear their new leader before its disk takes a client's write,
    /// which can be long.
    #[test]
    fn a_new_leader_beats_before_it_writes() {
        let config = journal(1);
        let persists = Cell::new(0);
        let network = WriteBehindWin {
            peers: TwoPriors::default(),
            persists: &persists,
            beat: Cell::default(),
            accept: Cell::default(),
        };
        let storage = Sink {
            image: Some(MemStorage::new(config.node_config(NodeId(1)))),
            persists: &persists,
        };
        let run = run_node(
            &config,
            NodeId(1),
            storage,
            &network,
            NextPoll,
            Unused,
            NoMetrics,
        );
        let mut run = pin!(run);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..1000 {
            if network.accept.get().is_some() {
                break;
            }
            assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
        }
        let (beat, accept) = (network.beat.get(), network.accept.get());
        let (beat, accept) = beat.zip(accept).expect("node 1 leads and writes");
        assert!(
            beat < accept,
            "the beat leaves after {beat} persists, the write after {accept}"
        );
    }

    /// The sets of each declaration of a shard of the nodes, in order.
    struct NodeViews(Rc<RefCell<Vec<Vec<Vec<String>>>>>);

    impl moonpool_buggify::shard::Sink for NodeViews {
        fn declare(&self, declaration: moonpool_buggify::shard::Declaration) {
            if declaration.name != shard::nodes(JournalId(1)) {
                return;
            }
            let sets = declaration.sets.unwrap_or_default();
            let sets = sets
                .iter()
                .map(|set| set.iter().map(ToString::to_string).collect())
                .collect();
            self.0.borrow_mut().push(sets);
        }
    }

    /// A leader with more prior configurations in force than one page of
    /// its feedback holds declares each one of them to the simulation: the
    /// fault engine must keep a quorum of every configuration that a later
    /// Phase 1 needs, not only of the ones that the feedback names.
    #[test]
    fn a_leader_declares_every_prior_configuration_past_its_feedback_page() {
        let mut config = journal(1);
        config.limits.registry_page = 1;
        let views = Rc::new(RefCell::new(Vec::new()));
        let _clear = shard::tests::ClearSink::install(Box::new(NodeViews(Rc::clone(&views))));
        let network = TwoPriors::default();
        let storage = Sink {
            image: Some(MemStorage::new(config.node_config(NodeId(1)))),
            persists: &Cell::new(0),
        };
        let run = run_node(
            &config,
            NodeId(1),
            storage,
            &network,
            NextPoll,
            Unused,
            NoMetrics,
        );
        let mut run = pin!(run);
        let mut cx = Context::from_waker(Waker::noop());
        let led = |views: &Vec<Vec<Vec<String>>>| views.iter().any(|sets| sets.len() > 1);
        for _ in 0..1000 {
            if led(&views.borrow()) {
                break;
            }
            assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
        }
        let views = views.borrow();
        let hosts =
            |ids: &[u64]| -> Vec<String> { ids.iter().map(|id| format!("node-{id}")).collect() };
        let view = views
            .iter()
            .find(|sets| sets.len() > 1)
            .expect("node 1 led");
        assert_eq!(
            *view,
            vec![hosts(&[1, 2]), hosts(&[2, 3]), hosts(&[1, 2, 3])],
            "every configuration in force, oldest first"
        );
    }

    /// A controller makes the leader campaign again, and the `Prepare` of a rival
    /// waits behind that call: it ends the campaign before the node takes its next
    /// turn. The campaign still counts.
    #[test]
    fn a_campaign_that_the_next_packet_ends_counts() {
        let config = journal(1);
        let network = TwoPriors::default();
        let metrics = MemoryMetrics::new();
        let storage = Sink {
            image: Some(MemStorage::new(config.node_config(NodeId(1)))),
            persists: &Cell::new(0),
        };
        let run = run_node(
            &config,
            NodeId(1),
            storage,
            &network,
            NextPoll,
            Unused,
            &metrics,
        );
        let mut run = pin!(run);
        let mut cx = Context::from_waker(Waker::noop());
        let polls = (0..1000).take_while(|_| {
            assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
            metrics.total(LEADS.definition()) == 0
        });
        assert!(polls.count() < 1000, "node 1 leads");
        assert_eq!(metrics.total(CAMPAIGNS.definition()), 1);
        let ballot = Ballot {
            round: 1,
            node: NodeId(1),
            step: 0,
        };
        let again = Packet::Call {
            reply_to: Address::from("controller"),
            id: 1,
            call: ClientCall::StepDown {
                ballot,
                above: Some(ballot),
            },
        };
        network.inbox.lock().unwrap().extend([again, prepare(9)]);
        assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
        assert_eq!(metrics.total(LEADS.definition()), 0, "it stepped down");
        assert_eq!(metrics.total(CAMPAIGNS.definition()), 2);
    }

    /// A spare wins an election, and the messages of its open slot are lost.
    /// It resigns after the timeout of a member, not after the widest one,
    /// and it then leaves the next campaign to the members. A hole that it
    /// knew before it won does not make it resign sooner: its own rounds get
    /// the full timeout.
    #[test]
    fn a_leader_outside_its_configuration_waits_no_longer_than_a_member() {
        const POLLS: u64 = 1000;
        let config = journal(1).with_members([2, 3].map(NodeId));
        let (first, widest) = (
            config.tunables.election_ticks.0,
            config.tunables.election_ticks.0 << config.tunables.election_doublings,
        );
        // Node 1 campaigns after two of its widest timeouts, and the polls
        // that are left are fewer than two more.
        assert!(2 * widest < POLLS && POLLS < 4 * widest, "one campaign");
        for hole in [false, true] {
            let network = LostAccepts {
                inbox: Mutex::new(VecDeque::from([prepare_on(&[2, 3], LED.round)])),
                ..LostAccepts::default()
            };
            let storage = Sink {
                image: Some(MemStorage::new(config.node_config(NodeId(1)))),
                persists: &Cell::new(0),
            };
            let run = run_node(
                &config,
                NodeId(1),
                storage,
                &network,
                NextPoll,
                Unused,
                NoMetrics,
            );
            let mut run = pin!(run);
            let mut cx = Context::from_waker(Waker::noop());
            for poll in 0..POLLS {
                // Node 1 counts its stall from the first decision, and its wait
                // for a leader from the last one, so it wins between two ends
                // of the stall count.
                if hole && [100, 200].contains(&poll) {
                    network.inbox.lock().unwrap().push_back(decided(poll));
                }
                assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
            }
            let beats = network.beats.lock().unwrap();
            assert!(!beats.is_empty(), "node 1 led (hole: {hole})");
            assert!(
                beats.iter().all(|ballot| *ballot == beats[0]),
                "node 1 left the next campaign to the members (hole: {hole}): {beats:?}"
            );
            assert_eq!(
                u64::try_from(beats.len()),
                Ok(1 + first),
                "node 1 beat once as it won, then led for the timeout of a member (hole: {hole})"
            );
        }
    }

    /// A network that asks the node for its feedback before its first scrub
    /// and after each one, and keeps what each answer says of the store,
    /// with the scrubs done before it.
    struct Asks<'a> {
        scrubs: &'a Mutex<Vec<bool>>,
        asked: Cell<usize>,
        whole: Mutex<Vec<(usize, bool)>>,
    }

    impl Network for &Asks<'_> {
        fn send(&self, _to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            if let Packet::Feedback {
                feedback: Feedback::Node { whole, .. },
                ..
            } = packet
            {
                let scrubs = self.scrubs.lock().unwrap().len();
                self.whole.lock().unwrap().push((scrubs, whole));
            }
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            if self.asked.get() > self.scrubs.lock().unwrap().len() {
                return std::future::pending().await;
            }
            self.asked.set(self.asked.get() + 1);
            Ok(Packet::AskFeedback {
                reply_to: Address::from("controller"),
                ask: 0,
            })
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// A node reports its store whole only once a scrub ended a pass over all
    /// of it since the load, and no more once the store knows of damage: a
    /// move counts on that report (departure M12).
    #[test]
    fn a_node_reports_a_whole_store_once_a_pass_ended() {
        let mut config = journal(1).with_members([2, 3].map(NodeId));
        // The passes follow each other: the test looks at several.
        config.tunables.scrub_pass_rest = Duration::ZERO;
        for (node, damage) in [(1, None), (2, None), (1, Some(5)), (2, Some(5))] {
            let node = NodeId(node);
            let scrubs = Mutex::default();
            let storage = Passes {
                image: Some(MemStorage::new(config.node_config(node))),
                soon: &scrubs,
                damage,
            };
            let network = Asks {
                scrubs: &scrubs,
                asked: Cell::new(0),
                whole: Mutex::default(),
            };
            let run = run_node(
                &config, node, storage, &network, NextPoll, Unused, NoMetrics,
            );
            let mut run = pin!(run);
            poll_until(run.as_mut(), || scrubs.lock().unwrap().len() >= 6);
            // The storage ends its first pass at the third scrub.
            let whole = network.whole.lock().unwrap();
            for (scrubs, whole) in whole.iter() {
                let known = Some(*scrubs) == damage;
                assert_eq!(
                    *whole,
                    *scrubs >= 3 && !known,
                    "node {node:?} after {scrubs} scrubs, damage at {damage:?}"
                );
            }
            for whole_or_not in [false, true] {
                assert!(whole.iter().any(|(_, whole)| *whole == whole_or_not));
            }
        }
    }

    /// The network of node 1, a spare. When its first pass ended, one `Prepare`
    /// makes it a member and the next one a spare again, with no scrub in
    /// between. A controller asks it for its feedback before that and after it.
    struct JoinsAndLeaves<'a> {
        scrubs: &'a Mutex<Vec<bool>>,
        inbox: Mutex<VecDeque<Packet>>,
        /// For each answer, the scrubs done before it and what it says.
        whole: Mutex<Vec<(usize, bool)>>,
    }

    impl Network for &JoinsAndLeaves<'_> {
        fn send(&self, _to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            if let Packet::Feedback {
                feedback: Feedback::Node { whole, .. },
                ..
            } = packet
            {
                let scrubs = self.scrubs.lock().unwrap().len();
                self.whole.lock().unwrap().push((scrubs, whole));
            }
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            std::future::poll_fn(|_| {
                let passed = self.scrubs.lock().unwrap().len() >= 3;
                let packet = passed.then(|| self.inbox.lock().unwrap().pop_front());
                packet
                    .flatten()
                    .map_or(Poll::Pending, |one| Poll::Ready(Ok(one)))
            })
            .await
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// A spare that joins its configuration and leaves it between two scrubs
    /// reports a whole store only after a pass that began since.
    #[test]
    fn a_node_that_joins_and_leaves_between_two_scrubs_owes_a_new_pass() {
        let mut config = journal(1).with_members([2, 3].map(NodeId));
        config.tunables.scrub_pass_rest = Duration::ZERO;
        let scrubs = Mutex::default();
        let storage = Passes {
            image: Some(MemStorage::new(config.node_config(NodeId(1)))),
            soon: &scrubs,
            damage: None,
        };
        let ask = || Packet::AskFeedback {
            reply_to: Address::from("controller"),
            ask: 0,
        };
        let joins = prepare_on(&[1, 2, 3], 5);
        let leaves = prepare_on(&[2, 3], 6);
        let network = JoinsAndLeaves {
            scrubs: &scrubs,
            inbox: Mutex::new([ask(), joins, leaves, ask()].into()),
            whole: Mutex::default(),
        };
        let run = run_node(
            &config,
            NodeId(1),
            storage,
            &network,
            NextPoll,
            Unused,
            NoMetrics,
        );
        let mut run = pin!(run);
        poll_until(run.as_mut(), || network.whole.lock().unwrap().len() >= 2);
        let whole = network.whole.lock().unwrap().clone();
        let [(before, true), (after, false)] = whole[..] else {
            panic!("a whole store, then one that owes a pass: {whole:?}");
        };
        assert_eq!(before, after, "no scrub between the two answers");
    }

    /// A time that the scrub and the clock of one node share. Each wait passes
    /// at once.
    #[derive(Default)]
    struct SharedTime(Mutex<Duration>);

    impl SharedTime {
        fn pass(&self, time: Duration) {
            *self.0.lock().unwrap() += time;
        }
    }

    impl Clock for &SharedTime {
        fn now(&self) -> Duration {
            *self.0.lock().unwrap()
        }

        async fn sleep(&self, duration: Duration) {
            NextPoll.sleep(duration).await;
            self.pass(duration);
        }
    }

    /// The stores on the disk of [`SlowScrub`].
    const STORES: u32 = 4;

    /// A node storage that scrubs at each eighth call, or at once for a spare
    /// that owes a pass. Each of its scrubs takes `takes`, and it keeps when
    /// each one began. A call that reads nothing takes `idle`, as when a
    /// clock jumps during it. One that `waits` for a write keeps the pace of a
    /// member.
    struct SlowScrub<'a> {
        image: Option<MemStorage>,
        takes: Duration,
        idle: Duration,
        waits: bool,
        calls: u32,
        elapsed: &'a SharedTime,
        began: &'a Mutex<Vec<Duration>>,
    }

    impl Storage for SlowScrub<'_> {
        type Image = Option<MemStorage>;
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
            std::future::ready(Ok(self.image.take()))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn scrub(&mut self, soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            self.calls += 1;
            let soon = soon && !self.waits;
            if !soon && !self.calls.is_multiple_of(8) {
                self.elapsed.pass(self.idle);
                return std::future::ready(Ok(Scrub {
                    read: false,
                    found: if self.waits {
                        Scrubbed::Damage
                    } else {
                        Scrubbed::Part
                    },
                    stores: STORES,
                }));
            }
            let start = self.elapsed.now();
            self.elapsed.pass(self.takes);
            // Each second scrub of a member ends a pass, and the spare
            // owes its pass for the whole test.
            let mut began = self.began.lock().unwrap();
            began.push(start);
            let found = if self.waits {
                Scrubbed::Damage
            } else if !soon && began.len().is_multiple_of(2) {
                Scrubbed::Pass
            } else {
                Scrubbed::Part
            };
            std::future::ready(Ok(Scrub {
                read: true,
                found,
                stores: STORES,
            }))
        }
    }

    impl LearnedStorage for SlowScrub<'_> {
        fn progress(&self) -> DiskProgress {
            DiskProgress::default()
        }

        fn keep_recent(&mut self, _bytes: u64) {}

        fn recall(
            &mut self,
            _slots: &[Slot],
            _max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            std::future::ready(Err(io::Error::other("this test reads no old record")))
        }
    }

    /// The times from the start of a scrub of `node` to the next one, when each
    /// scrub takes `takes` and each call that reads nothing `idle`. Node 1 is a
    /// spare, node 2 a member. The storage of a spare `waits` for a write or not.
    fn between_scrubs(node: u64, takes: Duration, idle: Duration, waits: bool) -> Vec<Duration> {
        let config = journal(1).with_members([2, 3].map(NodeId));
        let node = NodeId(node);
        let (elapsed, began) = (SharedTime::default(), Mutex::default());
        let storage = SlowScrub {
            image: Some(MemStorage::new(config.node_config(node))),
            takes,
            idle,
            waits,
            calls: 0,
            elapsed: &elapsed,
            began: &began,
        };
        let run = run_node(&config, node, storage, Unused, &elapsed, Unused, NoMetrics);
        let mut run = pin!(run);
        poll_until(run.as_mut(), || began.lock().unwrap().len() >= 6);
        let began = began.lock().unwrap();
        let next = |two: &[Duration]| two[1].saturating_sub(two[0]);
        began.windows(2).map(next).collect()
    }

    #[test]
    fn the_scrub_leaves_a_slow_disk_to_the_journal() {
        let crate::config::Tunables {
            tick,
            scrub_rest_most,
            scrub_pass_rest,
            ..
        } = journal(1).tunables;
        let ms = Duration::from_millis;
        let rests = |takes: Duration, idle: Duration, rest: Duration| {
            // A member rests for each store on its disk. A spare whose store
            // waits for a write rests for itself: a move can wait for it.
            let member = between_scrubs(2, takes, idle, false);
            let waits = between_scrubs(1, takes, idle, true);
            // Each second scrub of the member ends a pass: the node reads
            // its store again after the rest of a pass, or the longer one.
            let shared = rest * STORES;
            let after = [shared, shared.max(scrub_pass_rest)];
            let member = member.into_iter().zip(after.into_iter().cycle());
            let waits = waits.into_iter().map(|between| (between, rest));
            for (between, rest) in member.chain(waits) {
                let rested = between.saturating_sub(takes);
                assert!(rested >= rest, "{takes:?}: it rested {rested:?}, {rest:?}");
                // A pass ends in a bounded time, also on the slowest disk: the
                // rest, and then the calls to the next scrub.
                let most = rest + 10 * (tick + idle);
                assert!(rested <= most, "{takes:?}: it rested {rested:?}, {rest:?}");
            }
        };
        rests(Duration::ZERO, Duration::ZERO, Duration::ZERO);
        rests(ms(200), Duration::ZERO, ms(3_000));
        rests(ms(2_000), Duration::ZERO, scrub_rest_most);
        // Only a call that read says how slow the disk is.
        rests(Duration::ZERO, ms(75), Duration::ZERO);
        // A move waits for the pass of a spare.
        for between in between_scrubs(1, ms(200), Duration::ZERO, false) {
            assert!(between <= ms(200) + 2 * tick, "a spare rested {between:?}");
        }
    }

    /// A node whose store a pass found whole reads it again only after a
    /// while, but at once when it leaves its configuration: a move may name
    /// it again only once two passes ended.
    #[test]
    fn a_node_that_owes_a_pass_does_not_wait_for_it() {
        let config = journal(1);
        let scrubs = Mutex::default();
        let storage = Passes {
            image: Some(MemStorage::new(config.node_config(NodeId(1)))),
            soon: &scrubs,
            damage: None,
        };
        let network = OnlyMatchmakers::default();
        let run = run_node(
            &config,
            NodeId(1),
            storage,
            &network,
            NextPoll,
            Unused,
            NoMetrics,
        );
        let mut run = pin!(run);
        let mut cx = Context::from_waker(Waker::noop());
        let mut follow = |members: &[u64], round| {
            for _ in 0..50 {
                let beat = heartbeat_on(members, 2, round);
                network.inbox.lock().unwrap().push_back(beat);
                assert!(run.as_mut().poll(&mut cx).is_pending(), "node 1 runs");
            }
            scrubs.lock().unwrap().len()
        };
        assert_eq!(follow(&[1, 2, 3], 1), 3, "the first pass, and no other");
        assert_eq!(follow(&[2, 3], 2), 5, "two passes since it left");
    }

    /// The decision of `slot`, from node 2 at round 1.
    fn decided(slot: u64) -> Packet {
        Packet::Peer {
            from: NodeId(2),
            message: Message::Commit {
                from: Party::Node(NodeId(2)),
                ballot: LED,
                slot: Slot(slot),
                command: Command::Noop,
            },
        }
    }

    /// The decision of `op` in `slot`, from node 2 at round 1.
    fn decided_op(slot: u64, op: Op) -> Packet {
        let mut packet = decided(slot);
        if let Packet::Peer {
            message: Message::Commit { command, .. },
            ..
        } = &mut packet
        {
            *command = Command::single(Request::anonymous(op));
        }
        packet
    }

    /// The ballot that node 2 leads at.
    const LED: Ballot = Ballot {
        round: 1,
        node: NodeId(2),
        step: 0,
    };

    /// A clock that moves only when the node sleeps, by the time that it asked.
    struct Sleeper<'a>(&'a Cell<Duration>);

    impl Clock for Sleeper<'_> {
        fn now(&self) -> Duration {
            self.0.get()
        }

        async fn sleep(&self, duration: Duration) {
            NextPoll.sleep(duration).await;
            self.0.set(self.0.get() + duration);
        }
    }

    /// The learned slots of a quiet journal wait for no vote: the node writes
    /// them once they waited for `learned_wait`, and not before.
    #[test]
    fn a_quiet_node_writes_its_learned_slots_after_their_wait() {
        let mut config = journal(1);
        // The node does not campaign: a promise would bring a sync.
        config.tunables.election_ticks = (1000, 1000);
        let (persists, now) = (Cell::new(0), Cell::new(Duration::ZERO));
        let script = Script {
            inbox: Mutex::new((0..3).map(|slot| (0, decided(slot))).collect()),
            sent: Mutex::default(),
            persists: &persists,
        };
        let storage = Sink {
            image: Some(MemStorage::new(config.node_config(NodeId(1)))),
            persists: &persists,
        };
        let run = run_node(
            &config,
            NodeId(1),
            storage,
            &script,
            Sleeper(&now),
            Unused,
            NoMetrics,
        );
        let mut run = pin!(run);
        let wait = config.tunables.learned_wait;
        poll_until(run.as_mut(), || now.get() >= wait / 2);
        assert!(script.inbox.lock().unwrap().is_empty(), "it took the slots");
        assert_eq!(persists.get(), 0, "the slots wait for a sync");
        poll_until(run.as_mut(), || {
            now.get() >= wait + 2 * config.tunables.tick
        });
        assert_eq!(persists.get(), 1, "one write holds them");
    }

    /// A walk over many pages, here the apply of 4096 slots that the decision
    /// of the first one releases, does not keep a packet waiting until its
    /// last page.
    #[test]
    fn a_packet_goes_between_two_pages_of_a_recovery() {
        // Learned slots alone go to the disk after 16 batches: four
        // persists store the slots, and the walk makes four more.
        let packets = (0..4096).rev().map(|slot| (0, decided(slot)));
        let (persists, sent) = run_script(
            &journal(1),
            Duration::ZERO,
            packets.chain([(5, prepare(3))]),
        );
        let promised = sent
            .iter()
            .find(|(_, packet, _)| {
                matches!(
                    packet,
                    Packet::Peer {
                        message: Message::Promise { .. },
                        ..
                    }
                )
            })
            .map(|(_, _, done)| *done)
            .expect("the node promises");
        assert!(
            promised < persists,
            "the promise left after persist {promised} of {persists}"
        );
    }

    /// A node storage that keeps what the node writes, and counts each persist
    /// and each read of old records as one.
    struct Shelf<'a> {
        disk: MemStorage,
        calls: &'a Cell<usize>,
    }

    impl Storage for Shelf<'_> {
        type Image = Option<MemStorage>;
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
            std::future::ready(Ok(Some(self.disk.clone())))
        }

        fn persist(&mut self, writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            self.disk.apply(writes);
            self.calls.set(self.calls.get() + 1);
            std::future::ready(Ok(()))
        }

        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            std::future::ready(Ok(Scrub::UNCHECKED))
        }
    }

    impl LearnedStorage for Shelf<'_> {
        fn progress(&self) -> DiskProgress {
            DiskProgress::default()
        }

        fn keep_recent(&mut self, bytes: u64) {
            self.disk.keep_recent(bytes);
        }

        fn recall(
            &mut self,
            slots: &[Slot],
            max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            self.calls.set(self.calls.get() + 1);
            std::future::ready(recall_from(&self.disk, slots, max_bytes))
        }
    }

    /// Node 1 with no room in memory, and one record in each page of its
    /// answers, learned two slots. Then it takes `asks`.
    fn two_old_slots(asks: impl IntoIterator<Item = (usize, Packet)>) -> Vec<Sent> {
        let mut config = journal(1);
        config.limits.window_bytes = 0;
        config.limits.page_bytes = 1;
        let leader = LeaderUuid(7);
        let ops = [
            Op::Control(Control::SetLeader {
                new: Some(leader),
                old: None,
            }),
            Op::Write(Entry {
                leader,
                seq: Seq(0),
                records: vec![Value::from(vec![1]), Value::from(vec![2])],
            }),
        ];
        let learned = (0..).zip(ops).map(|(slot, op)| (0, decided_op(slot, op)));
        // The leader says that both slots are decided and that every member may
        // drop its votes there: then the node keeps their records on the disk
        // only.
        let beats = [1, 2].map(|beat| {
            let message = Message::Heartbeat {
                from: NodeId(2),
                ballot: LED,
                commit: Some(Slot(1)),
                config: None,
                fence: None,
                gc_floor: None,
                floor: Slot(2),
                beat,
            };
            let from = NodeId(2);
            (0, Packet::Peer { from, message })
        });
        let calls = Cell::new(0);
        let shelf = Shelf {
            disk: MemStorage::new(config.node_config(NodeId(1))),
            calls: &calls,
        };
        let packets = learned.chain(beats).chain(asks);
        run_storage(&config, Duration::ZERO, (shelf, &calls), packets).1
    }

    /// Three readers ask for two pages of a node that reads them from its disk.
    /// Then `late` arrives after its number of disk calls.
    fn three_readers(late: Option<(usize, Packet)>) -> Vec<Sent> {
        use paros_consensus::contract::message::ReadAt;
        let reads = [(1, 0), (2, 1), (3, 0)].map(|(reader, from)| {
            let handle = Address(format!("handle-{reader}"));
            let mut packet = read_packet(&handle, reader, vec![reader], ReadAt::AtLeast(None));
            if let Packet::Read { pages, .. } = &mut packet {
                pages[0].from = Seq(from);
            }
            (0, packet)
        });
        two_old_slots(reads.into_iter().chain(late))
    }

    /// One read of the disk gives a member that is behind a whole answer, also
    /// when a page holds one record.
    #[test]
    fn one_read_of_the_disk_gives_a_whole_answer() {
        let ask = Message::CatchUpRequest {
            from: NodeId(3),
            from_slot: Slot(0),
            table_from: None,
        };
        let from = NodeId(3);
        // The first disk call wrote the slots, so the answer needs the disk.
        let sent = two_old_slots([(1, Packet::Peer { from, message: ask })]);
        let sent: Vec<Packet> = sent.into_iter().map(|(_, packet, _)| packet).collect();
        assert_eq!(catch_up_pages(&sent), [[Slot(0)], [Slot(1)]]);
    }

    /// Two readers of one position share a page, and a packet that waits goes
    /// before the page of the next position.
    #[test]
    fn a_packet_goes_between_two_pages_of_readers() {
        let pages = |sent: &[Sent]| -> Vec<(usize, u64, usize)> {
            let page = |(at, (_, packet, calls)): (usize, &Sent)| match packet {
                Packet::Answer {
                    id,
                    answer: ClientAnswer::Records { records, .. },
                } => {
                    assert_eq!(records.len(), 1, "a page of one record");
                    Some((at, *id, *calls))
                }
                _ => None,
            };
            sent.iter().enumerate().filter_map(page).collect()
        };
        let alone = pages(&three_readers(None));
        let [(_, 1, first), (_, 3, shared), (_, 2, second)] = alone[..] else {
            panic!("the pages went as {alone:?}");
        };
        assert_eq!(first, shared, "one read of the disk for both");
        assert!(first < second, "the other page is on the disk too");

        let ask = Packet::AskFeedback {
            reply_to: Address::from("controller"),
            ask: 7,
        };
        let sent = three_readers(Some((first, ask)));
        let is_feedback = |(_, packet, _): &Sent| matches!(packet, Packet::Feedback { ask: 7, .. });
        let told = sent.iter().position(is_feedback).expect("it answers");
        let last = pages(&sent).last().expect("the pages go").0;
        assert!(told < last, "the packet waited for each page");
    }

    /// A truncate that comes while a read waits for the disk: the read gets no
    /// record that is gone, and its answer says so.
    #[test]
    fn a_read_that_waits_for_the_disk_sees_a_truncate() {
        let truncate = Op::Control(Control::Truncate {
            leader: LeaderUuid(7),
            up_to: Seq(2),
            seen: Seq(2),
        });
        let answers = |late| {
            let sent = three_readers(late);
            let answer = |(_, packet, calls): &Sent| match packet {
                Packet::Answer { id, answer } => Some((*id, answer.clone(), *calls)),
                _ => None,
            };
            sent.iter().filter_map(answer).collect::<Vec<_>>()
        };
        let first = answers(None)[0].2;
        let answers = answers(Some((first, decided_op(2, truncate))));
        let [(1, one, _), (3, three, _), (2, two, _)] = &answers[..] else {
            panic!("the answers went as {answers:?}");
        };
        assert_eq!(one, three);
        assert!(matches!(one, ClientAnswer::Records { records, .. } if records.len() == 1));
        assert!(matches!(two, ClientAnswer::Truncated(view) if view.first_seq == Seq(2)));
    }

    /// A persist that takes longer than a beat makes a beat due after each
    /// page. The node still reads the beats of its leader between two pages:
    /// it does not campaign against it.
    #[test]
    fn a_long_walk_on_a_slow_disk_does_not_campaign() {
        const BEATS: usize = 58;
        let config = journal(1);
        let beat = || Packet::Peer {
            from: NodeId(2),
            message: Message::Heartbeat {
                from: NodeId(2),
                ballot: LED,
                commit: None,
                config: None,
                fence: None,
                gc_floor: None,
                floor: Slot(0),
                beat: 1,
            },
        };
        // The node stores the decisions in a few persists, since learned slots
        // wait for a sync, then applies them in 60 pages: a page of slots brings
        // a report, so a page is a persist. The leader beats once in each of the
        // first `BEATS` persists, so until then the node may not campaign.
        let slots = 60 * 64;
        let packets = (0..slots).rev().flat_map(|slot| {
            let beat = (slot % 32 == 0).then(|| (0, beat()));
            std::iter::once((0, decided(slot))).chain(beat)
        });
        // Two more beats let the walk pass that point.
        let beats = (0..BEATS + 2).map(|persists| (persists, beat()));
        let slow = config.tunables.tick + Duration::from_millis(10);
        let (persists, sent) = run_script(&config, slow, packets.chain(beats));

        assert!(persists > BEATS, "only {persists} persists");
        let campaign = sent.iter().find(|(_, packet, done)| {
            *done <= BEATS
                && matches!(
                    packet,
                    Packet::ToMatchmaker { .. }
                        | Packet::Peer {
                            message: Message::Prepare { .. },
                            ..
                        }
                )
        });
        assert!(campaign.is_none(), "the node campaigned: {campaign:?}");
    }

    /// A node learns a node of no `JournalConfig` of its own from a
    /// configuration that names it with its address: it admits it to the
    /// pool of its core and answers it there (#1869 (pool refills)).
    #[test]
    fn a_node_announces_itself_to_each_controller_that_did_not_ask_it() {
        let controllers = [Address::from("ctrl-0"), Address::from("ctrl-1")];
        let mut asked = BTreeMap::new();
        // No controller asked yet: both get the announcement.
        assert_eq!(
            announce_to(&controllers, &asked, 0, 4),
            controllers.to_vec()
        );
        // Controller 0 asks at each beat; controller 1 restarted and does
        // not know the node.
        asked.insert(controllers[0].clone(), 9);
        asked.insert(controllers[1].clone(), 6);
        assert_eq!(
            announce_to(&controllers, &asked, 9, 4),
            Vec::<Address>::new()
        );
        assert_eq!(
            announce_to(&controllers, &asked, 10, 4),
            vec![controllers[1].clone()],
            "the controller that did not ask gets it, the other does not"
        );
    }

    /// The Phase 1 request of node 9, which campaigns with `config`.
    fn prepare_of_node_9(config: AcceptorConfig) -> Packet {
        Packet::Peer {
            from: NodeId(9),
            message: Message::Prepare {
                reply_to: NodeId(9),
                ballot: Ballot {
                    round: 1,
                    node: NodeId(9),
                    step: 0,
                },
                from_slot: Slot(1),
                config: Some(config),
            },
        }
    }

    /// Nodes 1, 2 and 9, with no endpoint: nothing says where node 9 is.
    fn bare_config() -> AcceptorConfig {
        AcceptorConfig::new(nodes(&[1, 2, 9]), QuorumSystem::Majority)
    }

    /// Nodes 1, 2 and 9, each with its endpoint.
    fn config_with_endpoints() -> AcceptorConfig {
        bare_config().with_endpoints(
            [1, 2, 9]
                .map(|n| (NodeId(n), endpoint_of(&Address(format!("node-{n}")))))
                .into(),
        )
    }

    /// Whether node 1 answers the Phase 1 request of node 9, the last of
    /// `packets`: it does once node 9 is in its pool.
    fn promises_to_node_9(packets: Vec<Packet>) -> bool {
        run_on(&journal(1), packets)
            .1
            .iter()
            .any(|(to, packet, _)| {
                to.0 == "node-9"
                    && matches!(
                        packet,
                        Packet::Peer {
                            message: Message::Promise { .. },
                            ..
                        }
                    )
            })
    }

    #[test]
    fn a_node_learns_a_new_node_from_a_configuration() {
        // With no endpoint, node 9 is a stranger: no promise leaves.
        assert!(!promises_to_node_9(vec![prepare_of_node_9(bare_config())]));
        assert!(promises_to_node_9(vec![prepare_of_node_9(
            config_with_endpoints()
        )]));
    }

    /// A matchmaker that refuses a released belief names the newest
    /// configuration it keeps: a node whose `JournalConfig` names no live
    /// node learns its members there. (A refusal for a retired node names
    /// none: the controller's adoption carries the members then.)
    #[test]
    fn a_node_learns_the_members_that_a_refusal_names() {
        let refused = |refusal| {
            Packet::FromMatchmaker(FromMatchmaker::Match(MatchReply {
                matchmaker: MatchmakerId(0),
                to: NodeId(1),
                ballot: Ballot {
                    round: 1,
                    node: NodeId(1),
                    step: 0,
                },
                generation: MatchmakerGeneration(0),
                outcome: MatchOutcome::Refused(refusal),
            }))
        };
        let newest = Some((
            Ballot {
                round: 3,
                node: NodeId(9),
                step: 0,
            },
            config_with_endpoints(),
        ));
        let released = MatchRefusal::Released {
            watermark: Ballot::default(),
            newest,
        };
        assert!(
            promises_to_node_9(vec![refused(released), prepare_of_node_9(bare_config())]),
            "node 9 is a stranger after a released refusal"
        );
        for refusal in [
            MatchRefusal::Inactive,
            MatchRefusal::Retired { node: NodeId(3) },
        ] {
            assert!(
                !promises_to_node_9(vec![
                    refused(refusal.clone()),
                    prepare_of_node_9(bare_config())
                ]),
                "node 9 is known after {refusal:?}"
            );
        }
    }

    /// A heartbeat of the node `leader` at `round`, with nodes 1, 2 and 3 in
    /// force.
    fn heartbeat(leader: u64, round: u64) -> Packet {
        heartbeat_on(&[1, 2, 3], leader, round)
    }

    /// A heartbeat of the node `leader` at `round`, with `members` in force.
    fn heartbeat_on(members: &[u64], leader: u64, round: u64) -> Packet {
        Packet::Peer {
            from: NodeId(leader),
            message: Message::Heartbeat {
                from: NodeId(leader),
                ballot: Ballot {
                    round,
                    node: NodeId(leader),
                    step: 0,
                },
                beat: 1,
                commit: None,
                config: Some(AcceptorConfig::new(nodes(members), QuorumSystem::Majority)),
                fence: None,
                gc_floor: None,
                floor: Slot(1),
            },
        }
    }

    /// A journal whose nodes of the `JournalConfig` are all lost: only the
    /// matchmakers answer. They refuse each campaign below their floor, with
    /// no configuration in the refusal, and their feedback names node 9 and
    /// matchmaker 5, which joined later.
    #[derive(Default)]
    struct OnlyMatchmakers {
        inbox: Mutex<VecDeque<Packet>>,
        /// Who got an announcement of the node.
        told: Mutex<Vec<Address>>,
        /// Whom the node asked for the feedback of the matchmakers.
        asked: Mutex<Vec<Address>>,
        /// The matchmakers are lost too, and only the controller answers.
        no_matchmaker: bool,
    }

    impl Network for &OnlyMatchmakers {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            let answer = match packet {
                Packet::ToMatchmaker {
                    request: ToMatchmaker::Match(request),
                    ..
                } => Some(Packet::FromMatchmaker(FromMatchmaker::Match(MatchReply {
                    matchmaker: MatchmakerId(
                        to.0.trim_start_matches("mm-").parse().expect("an index"),
                    ),
                    to: request.from,
                    ballot: request.ballot,
                    generation: request.generation,
                    outcome: MatchOutcome::Refused(MatchRefusal::BelowWatermark {
                        watermark: Ballot {
                            round: request.ballot.round + 1,
                            node: NodeId(9),
                            step: 0,
                        },
                    }),
                }))),
                Packet::AskFeedback { .. } => {
                    self.asked.lock().unwrap().push(to.clone());
                    Some(feedback_of_a_later_set())
                }
                Packet::Feedback {
                    feedback: Feedback::Announce { .. },
                    ..
                } => {
                    self.told.lock().unwrap().push(to.clone());
                    None
                }
                _ => None,
            };
            let answer = answer.filter(|_| {
                let controller = to.0 == "controller";
                controller == self.no_matchmaker
            });
            self.inbox.lock().unwrap().extend(answer);
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            let next = self.inbox.lock().unwrap().pop_front();
            match next {
                Some(packet) => Ok(packet),
                None => std::future::pending().await,
            }
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// The feedback of matchmaker 0 that names node 9, and matchmaker 5 in
    /// its set.
    fn feedback_of_a_later_set() -> Packet {
        let Packet::Feedback {
            ask,
            feedback: Feedback::Matchmaker(mut feedback),
        } = feedback_naming_node_9()
        else {
            unreachable!("the feedback of a matchmaker");
        };
        let members = [0, 1, 5].map(MatchmakerId);
        let endpoints = members.map(|id| (id, endpoint_of(&Address(format!("mm-{}", id.0)))));
        feedback.set = MatchmakerSet::new(MatchmakerGeneration(1), members.to_vec())
            .with_endpoints(endpoints.into());
        let feedback = Feedback::Matchmaker(feedback);
        Packet::Feedback { ask, feedback }
    }

    /// Runs node 1, which joins as a spare, on `network` for 100 polls. Before each one, a
    /// heartbeat of node 2 arrives if it leads.
    fn run_spare(network: &OnlyMatchmakers, led: bool) {
        let config = journal(1)
            .with_members([2, 3].map(NodeId))
            .with_controllers([(NodeId(100), Address::from("controller"))]);
        let storage = Sink {
            image: Some(MemStorage::new(config.node_config(NodeId(1)))),
            persists: &Cell::new(0),
        };
        let run = run_node(
            &config,
            NodeId(1),
            storage,
            network,
            NextPoll,
            Unused,
            NoMetrics,
        );
        let mut run = pin!(run);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..100 {
            let beat = led.then(|| heartbeat(2, 1));
            network.inbox.lock().unwrap().extend(beat);
            assert!(run.as_mut().poll(&mut cx).is_pending(), "node 1 runs");
        }
    }

    /// Every node that a new node knows is lost, and each refusal of its
    /// campaign names no configuration: it learns from the feedback of the
    /// matchmakers where the members are, and announces itself to them. It
    /// asks a matchmaker that joined later too.
    #[test]
    fn a_node_that_knows_only_lost_nodes_finds_the_members_through_the_matchmakers() {
        let network = OnlyMatchmakers::default();
        run_spare(&network, false);
        let told = network.told.lock().unwrap();
        assert!(
            told.contains(&Address::from("node-9")),
            "node 1 announced itself to {told:?}"
        );
        let asked = network.asked.lock().unwrap();
        assert!(
            asked.contains(&Address::from("mm-5")),
            "node 1 asked {asked:?}"
        );
    }

    /// Every node and every matchmaker that a new node knows is lost: it
    /// learns from the controller where the members are.
    #[test]
    fn a_node_that_knows_only_lost_matchmakers_asks_the_controllers() {
        let network = OnlyMatchmakers {
            no_matchmaker: true,
            ..OnlyMatchmakers::default()
        };
        run_spare(&network, false);
        let told = network.told.lock().unwrap();
        assert!(
            told.contains(&Address::from("node-9")),
            "node 1 announced itself to {told:?}"
        );
        // The node still announces itself to the controller, and it asks it
        // once in each period, not at each beat.
        let controller = Address::from("controller");
        assert!(
            told.contains(&controller),
            "node 1 announced itself to {told:?}"
        );
        let asked = network.asked.lock().unwrap();
        let asked = asked.iter().filter(|to| **to == controller).count();
        let told = told.iter().filter(|to| **to == controller).count();
        assert_eq!(asked, told, "one ask and one announcement in each period");
    }

    /// A node that follows a leader asks no matchmaker, so a quiet journal
    /// costs the matchmakers nothing.
    #[test]
    fn a_node_that_knows_a_leader_asks_no_matchmaker() {
        let network = OnlyMatchmakers::default();
        run_spare(&network, true);
        let told = network.told.lock().unwrap();
        assert!(
            told.contains(&Address::from("controller")),
            "node 1 ran its beats"
        );
        assert!(network.asked.lock().unwrap().is_empty());
    }

    #[test]
    fn a_node_admits_a_node_that_announced_itself() {
        let announce = Packet::Feedback {
            ask: 0,
            feedback: Feedback::Announce {
                node: NodeId(9),
                at: Address::from("node-9"),
                relayed: false,
            },
        };
        // A configuration with no endpoint: only the announcement tells
        // node 1 where node 9 is.
        assert!(
            promises_to_node_9(vec![announce, prepare_of_node_9(bare_config())]),
            "the node that announced itself is in the pool: it gets an answer"
        );
    }

    #[test]
    fn a_node_passes_an_announcement_on_once_to_each_leadership() {
        let config = journal(1);
        let announce = Packet::Feedback {
            ask: 0,
            feedback: Feedback::Announce {
                node: NodeId(9),
                at: Address::from("node-9"),
                relayed: false,
            },
        };
        let relays = |sent: &[(Address, Packet, usize)], to: &str| {
            sent.iter()
                .filter(|(address, packet, _)| {
                    address.0 == to
                        && matches!(
                            packet,
                            Packet::Feedback {
                                feedback: Feedback::Announce { relayed: true, .. },
                                ..
                            }
                        )
                })
                .count()
        };
        let (_, sent) = run_on(
            &config,
            vec![
                heartbeat(2, 1),
                announce.clone(),
                announce.clone(),
                heartbeat(3, 2),
                announce.clone(),
                heartbeat(2, 3),
                announce,
            ],
        );
        assert_eq!(
            relays(&sent, "node-2"),
            2,
            "once to the first leader, and once again when it leads again"
        );
        assert_eq!(
            relays(&sent, "node-3"),
            1,
            "once to the next leader, which does not know node 9"
        );
    }

    #[test]
    fn a_call_waits_for_the_persist_of_the_packets_before_it() {
        let config = journal(1);
        let call = Packet::Call {
            reply_to: Address::from("handle"),
            id: 7,
            call: ClientCall::Members,
        };
        let (persists, sent) = run_on(&config, vec![prepare(1), call, prepare(2)]);
        assert_eq!(persists, 2);
        let answered = sent.iter().find_map(|(_, packet, done)| {
            matches!(packet, Packet::Answer { id: 7, .. }).then_some(*done)
        });
        assert_eq!(
            answered,
            Some(1),
            "the call is answered after the first persist"
        );
    }

    fn nodes(ids: &[u64]) -> Vec<NodeId> {
        let config = AcceptorConfig::try_new(
            ids.iter().copied().map(NodeId).collect(),
            QuorumSystem::Majority,
        )
        .expect("a configuration");
        config.members().to_vec()
    }

    #[test]
    fn a_move_is_answered_once_its_round_leads_at_its_step() {
        let at = |round, node, step| Ballot {
            round,
            node: NodeId(node),
            step,
        };
        // A leader that bypasses Phase 1 moves at the next step.
        let bypass = at(2, 1, 1);
        assert_eq!(move_state(at(2, 1, 0), true, bypass), MoveState::Waits);
        assert_eq!(move_state(at(2, 1, 1), true, bypass), MoveState::Registered);
        assert_eq!(move_state(at(2, 1, 2), true, bypass), MoveState::Registered);
        // A leader that cannot bypass campaigns at a fresh round.
        let campaign = at(3, 1, 0);
        assert_eq!(move_state(at(3, 1, 0), false, campaign), MoveState::Waits);
        assert_eq!(
            move_state(at(3, 1, 0), true, campaign),
            MoveState::Registered
        );
        // A later leader deposed it: the move never takes effect.
        assert_eq!(move_state(at(2, 5, 0), false, bypass), MoveState::Deposed);
        assert_eq!(move_state(at(4, 1, 0), true, campaign), MoveState::Deposed);
    }

    #[test]
    fn a_single_journal_refuses_every_move() {
        let now = nodes(&[1]);
        for target in [nodes(&[2]), nodes(&[1, 2, 3])] {
            assert_eq!(
                replication_refusal(Replication::Single, &now, &target),
                Some(ReplicationRefusal::Single)
            );
        }
    }

    #[test]
    fn a_single_journal_moved_onto_its_own_node_moves_nothing() {
        let now = nodes(&[1]);
        assert_eq!(
            replication_refusal(Replication::Single, &now, &nodes(&[1, 1])),
            None
        );
    }

    #[test]
    fn a_replicated_journal_refuses_fewer_than_three_nodes() {
        let now = nodes(&[1, 2, 3]);
        for target in [nodes(&[1]), nodes(&[1, 2]), nodes(&[4, 4, 5])] {
            assert_eq!(
                replication_refusal(Replication::Replicated, &now, &target),
                Some(ReplicationRefusal::BelowThree),
                "{target:?}"
            );
        }
        assert_eq!(
            replication_refusal(Replication::Replicated, &now, &nodes(&[2, 3, 4])),
            None
        );
        // A first configuration of two nodes is replicated: a move onto
        // itself moves nothing, so the core answers it.
        let two = nodes(&[1, 2]);
        assert_eq!(
            replication_refusal(Replication::Replicated, &two, &two),
            None
        );
    }

    #[test]
    fn a_node_drops_a_batch_above_the_limits_whoever_sends_it() {
        let mut config = journal(1);
        config.tunables.write_records = 2;
        config.tunables.write_bytes = 4;
        config.tunables.batch_requests = 2;
        let write = |records: Vec<Value>| {
            Request::anonymous(Op::Write(Entry {
                leader: LeaderUuid(1),
                seq: Seq(0),
                records,
            }))
        };
        let record = |len: usize| Value::new(vec![1; len]);
        let batcher = Address::from("batcher");
        let given_back = |requests: Vec<Request>| {
            let packet = Packet::Propose {
                reply_to: batcher.clone(),
                requests,
            };
            sent_after(&config, packet)
                .into_iter()
                .any(|(to, packet)| to == batcher && matches!(packet, Packet::NotLeader { .. }))
        };
        assert!(
            !given_back(vec![write(vec![record(3), record(2)])]),
            "one byte too many"
        );
        assert!(
            !given_back(vec![write(vec![record(0)]), write(vec![record(0); 2])]),
            "one record too many, over two writes"
        );
        assert!(!given_back(vec![write(vec![]); 3]), "one request too many");
        assert!(!given_back(vec![]), "no request");
        let mut far = write(vec![record(0)]);
        far.reply_to = ClientAddress(vec![b'a'; REPLY_ADDRESS_BYTES + 1]);
        assert!(!given_back(vec![far.clone()]), "a reply address too long");
        far.reply_to.0.pop();
        assert!(given_back(vec![far]), "the longest reply address");
        // A batch inside the limits is proposed: this node does not lead,
        // so it gives the batch back.
        assert!(given_back(vec![
            write(vec![record(2)]),
            write(vec![record(2)])
        ]));
    }

    #[test]
    fn a_node_skips_the_beats_it_missed() {
        let tick = Duration::from_millis(10);
        let ms = Duration::from_millis;
        assert_eq!(next_beat_after(ms(100), tick, ms(100)), ms(110), "on time");
        assert_eq!(
            next_beat_after(ms(100), tick, ms(105)),
            ms(110),
            "a bit late"
        );
        assert_eq!(
            next_beat_after(ms(100), tick, ms(170)),
            ms(180),
            "six beats missed: none is run again"
        );
    }

    #[test]
    fn a_published_set_moves_the_belief_and_an_older_one_does_not() {
        let config = journal(1);
        let set = |generation, members: [u64; 3]| {
            MatchmakerSet::new(
                MatchmakerGeneration(generation),
                members.map(MatchmakerId).to_vec(),
            )
        };
        // A controller tells the node of a later set: the node believes it.
        assert_eq!(
            answer_of(
                &config,
                ClientCall::Publish {
                    set: set(1, [0, 1, 2])
                }
            ),
            Some(ClientAnswer::HandingOver(MatchmakerGeneration(1)))
        );
        // The set the node boots on is generation 0; a publish of it keeps
        // the belief where it is.
        assert_eq!(
            answer_of(
                &config,
                ClientCall::Publish {
                    set: set(0, [0, 1, 2])
                }
            ),
            Some(ClientAnswer::HandingOver(MatchmakerGeneration(0)))
        );
    }

    #[test]
    fn a_leader_proposes_no_copy_of_a_request_in_flight_at_its_ballot() {
        let at = |round: u64| Ballot {
            round,
            node: NodeId(1),
            step: 0,
        };
        let write = |client: u64, id: u64| Request {
            client: ClientId(client),
            id: RequestId(id),
            reply_to: Address::from("handle").to_client(),
            op: Op::Write(Entry {
                leader: LeaderUuid(1),
                seq: Seq(0),
                records: vec![Value::new(vec![1])],
            }),
        };
        let anonymous = Request::anonymous(Op::Write(Entry {
            leader: LeaderUuid(1),
            seq: Seq(0),
            records: vec![Value::new(vec![2])],
        }));
        let mut proposed = BTreeMap::new();
        proposed.insert(
            Slot(4),
            Proposed {
                column: None,
                command: Command::Batch(vec![write(7, 1), anonymous.clone()]),
                members: nodes(&[1, 2, 3]),
                since: 0,
                at: Duration::ZERO,
                ballot: at(2),
            },
        );
        // The copy of request 1 of client 7 is in flight; its next request
        // and the request of another client go on, and so does a request
        // of no client.
        assert_eq!(
            not_in_flight(
                &proposed,
                at(2),
                Slot(4),
                vec![write(7, 1), write(7, 2), write(8, 1), anonymous.clone()]
            ),
            vec![write(7, 2), write(8, 1), anonymous.clone()]
        );
        // At a later ballot this node cannot tell that the slot still
        // carries it: the copy goes on.
        assert_eq!(
            not_in_flight(&proposed, at(3), Slot(4), vec![write(7, 1)]),
            vec![write(7, 1)]
        );
        // The slot is chosen and this node may never walk it: the copy goes
        // on, and the client table answers it.
        assert_eq!(
            not_in_flight(&proposed, at(2), Slot(5), vec![write(7, 1)]),
            vec![write(7, 1)]
        );
    }

    #[test]
    fn a_call_that_comes_two_times_is_taken_once() {
        let config = journal(1);
        let handle = Address::from("handle");
        let members = Packet::Call {
            reply_to: handle.clone(),
            id: 7,
            call: ClientCall::Members,
        };
        // The same call comes two times, then one more call.
        let next = Packet::Call {
            reply_to: handle.clone(),
            id: 8,
            call: ClientCall::Members,
        };
        let (_, sent) = run_on(&config, vec![members.clone(), members, next]);
        let answers = |of| {
            sent.iter()
                .filter(|(to, packet, _)| {
                    *to == handle && matches!(packet, Packet::Answer { id, .. } if *id == of)
                })
                .count()
        };
        // This node does not lead: it answers the call once, and the
        // next call still gets its answer.
        assert_eq!(answers(7), 1, "one answer to the call: {sent:?}");
        assert_eq!(answers(8), 1, "the next call is taken: {sent:?}");
    }

    /// The answers that node 1 of `config` sends to `to`, by call id.
    fn answers_to(sent: &[Sent], to: &Address) -> Vec<(u64, ClientAnswer)> {
        sent.iter()
            .filter_map(|(at, packet, _)| match packet {
                Packet::Answer { id, answer } if at == to => Some((*id, answer.clone())),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_node_that_remembers_as_many_calls_as_it_keeps_answers_busy() {
        let mut config = journal(1);
        config.tunables.held_calls = 2;
        let handle = Address::from("handle");
        let call = |id| Packet::Call {
            reply_to: handle.clone(),
            id,
            call: ClientCall::Members,
        };
        // Two calls fill the memory of the node; the third is refused, and
        // a second copy of a call it remembers is still dropped once.
        let (_, sent) = run_on(&config, vec![call(1), call(2), call(3), call(2)]);
        let answers = answers_to(&sent, &handle);
        assert_eq!(
            answers.len(),
            3,
            "one answer per call taken or refused: {sent:?}"
        );
        assert!(
            answers[..2]
                .iter()
                .all(|(_, answer)| *answer != ClientAnswer::Busy),
            "the first two calls are taken: {answers:?}"
        );
        assert_eq!(answers[2], (3, ClientAnswer::Busy), "the third is refused");
    }

    /// A `Read` of `reader` at `at`, sent from `handle`, with a page for
    /// each of `ctxs`.
    fn read_packet(
        handle: &Address,
        reader: u64,
        ctxs: Vec<u64>,
        at: paros_consensus::contract::message::ReadAt,
    ) -> Packet {
        Packet::Read {
            reply_to: handle.clone(),
            message: Message::Read {
                reply_to: ReaderId(reader),
                ctxs: ctxs.clone(),
                at,
            },
            pages: ctxs
                .into_iter()
                .map(|ctx| PageAsk {
                    ctx,
                    from: Seq(0),
                    max: 1,
                })
                .collect(),
        }
    }

    /// The ids of the `Busy` answers to `handle`.
    fn busy_to(sent: &[Sent], handle: &Address) -> Vec<u64> {
        answers_to(sent, handle)
            .into_iter()
            .filter(|(_, answer)| *answer == ClientAnswer::Busy)
            .map(|(id, _)| id)
            .collect()
    }

    #[test]
    fn a_node_that_holds_as_many_reads_as_it_keeps_answers_busy() {
        use paros_consensus::contract::message::ReadAt;
        let mut config = journal(1);
        config.tunables.held_calls = 2;
        let handle = Address::from("handle");
        // Each read waits for a slot that the node has not executed.
        let ahead = ReadAt::AtLeast(Some(Slot(100)));
        // One read is held; a read of two more pages would pass the bound
        // and is refused whole; a later read that fits is taken.
        let (_, sent) = run_on(
            &config,
            vec![
                read_packet(&handle, 1, vec![1], ahead),
                read_packet(&handle, 2, vec![2, 3], ahead),
                read_packet(&handle, 3, vec![4], ahead),
            ],
        );
        assert_eq!(busy_to(&sent, &handle), vec![2, 3], "{sent:?}");
    }

    #[test]
    fn a_node_that_holds_no_read_takes_a_read_of_more_pages_than_it_keeps() {
        use paros_consensus::contract::message::ReadAt;
        let mut config = journal(1);
        config.tunables.held_calls = 2;
        let handle = Address::from("handle");
        let ahead = ReadAt::AtLeast(Some(Slot(100)));
        // A reader sends up to `READ_BATCH` pages in one `Read`: a node that
        // holds none takes it whole, and refuses the next one.
        let (_, sent) = run_on(
            &config,
            vec![
                read_packet(&handle, 1, vec![1, 2, 3], ahead),
                read_packet(&handle, 2, vec![4], ahead),
            ],
        );
        assert_eq!(busy_to(&sent, &handle), vec![4], "{sent:?}");
    }

    #[test]
    fn a_node_that_keeps_as_many_readers_as_it_holds_answers_busy() {
        use paros_consensus::contract::message::ReadAt;
        let mut config = journal(1);
        config.tunables.held_calls = 2;
        let handle = Address::from("handle");
        // Each read is served at once, but the node keeps the address of
        // its reader for a read window: a third reader is refused.
        let now = ReadAt::AtLeast(None);
        let (_, sent) = run_on(
            &config,
            vec![
                read_packet(&handle, 1, vec![1], now),
                read_packet(&handle, 2, vec![2], now),
                read_packet(&handle, 3, vec![3], now),
                read_packet(&handle, 1, vec![4], now),
            ],
        );
        assert_eq!(busy_to(&sent, &handle), vec![3], "{sent:?}");
    }

    #[test]
    fn a_wiped_storage_does_not_run() {
        assert!(matches!(
            boot(&journal(1), None),
            Err(TaskError::Blank(NodeId(1)))
        ));
    }

    #[test]
    fn the_storage_of_another_node_does_not_run() {
        let config = journal(1);
        let other = MemStorage::new(config.node_config(NodeId(2)));
        assert!(matches!(
            boot(&config, Some(other)),
            Err(TaskError::NotItsStorage {
                id: NodeId(1),
                holds: NodeId(2),
                ..
            })
        ));
    }

    #[test]
    fn the_storage_of_another_journal_does_not_run() {
        let config = journal(1);
        let other = MemStorage::new(journal(2).node_config(NodeId(1)));
        assert!(matches!(
            boot(&config, Some(other)),
            Err(TaskError::NotItsStorage {
                journal: JournalId(1),
                of: JournalId(2),
                ..
            })
        ));
    }
}
