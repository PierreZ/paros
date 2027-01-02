//! The [`ColocatedNode`] handle: the sans-IO Multi-Paxos state machine and the
//! `step`/`tick`/`ready`/`advance` contract.
//!
//! This file holds the protocol entry points (`new`, `step`, `tick`,
//! `propose*`, `compact`, `repair_record`, `ready`). The driver-policy
//! methods are in `policy.rs`, the read-only accessors in `view.rs` and the
//! observability counters in `counters.rs`.

mod acceptor;
mod authority;
mod boot;
mod catch_up;
mod columns;
mod counters;
mod election;
mod feedback;
mod gc;
mod helpers;
mod invariants;
mod learn;
mod links;
mod matchmaking;
mod phase2;
mod policy;
mod proxies;
mod query;
mod quorum_reads;
pub mod ready;
mod reconfigure;
mod recover;
mod replication;
mod view;
mod watermark;

use crate::replica::Committed;
use std::collections::BTreeMap;

pub use self::columns::LATE_BEATS;
pub use self::counters::{MembershipCounters, NodeCounters, RepairCounters};
pub use self::matchmaking::{MatchStep, MatchmakerStep};
pub use self::ready::{Flight, Ready};
pub use self::reconfigure::{AdoptResult, OrderResult, ReconfigureRefusal, ReconfigureResult};
use self::recover::RecoverClock;
pub use self::replication::HEARTBEAT_TICKS;
use crate::acceptor::Acceptor;
use crate::belief::Belief;
use crate::collector::Collector;
use crate::contract::config::Config;
use crate::contract::hard_state::HardState;
use crate::contract::limits::Limits;
use crate::contract::message::{Audience, Message, Party};
use crate::contract::reply::ResultBatch;
use crate::contract::storage::Storage;
use crate::contract::write::{MustSync, RetireMark, StoredConfig, WriteOp};
use crate::journal::{Command, Request, Seq, command_fingerprint};
use crate::links::{Links, Moving, Pace};
use crate::matchmaker::{GcRequest, MatchRequest};
use crate::matchmaking::Matchmaking;
use crate::matchmaking::RetiredHeard;
use crate::membership::{AcceptorConfig, MatchmakerId, MatchmakerSet, ProxyId};
use crate::proposer::Proposer;
use crate::quorum_read::{HeldReads, ReadBasis, ReadState};
use crate::replica::catch_up::CatchUp;
use crate::replica::learned::LearnedLog;
use crate::replica::report::{Reports, TierReport};
use crate::replica::window::OldPulls;
use crate::replica::{ChosenLog, Replica, UnbatcherTurn};
use crate::types::{Ballot, NodeId, Slot};

/// Election timeouts a leader's blocked repair probe may stay open before the
/// leader resigns (CTRL §4.2): a leader that cannot finish recovery — e.g.
/// partitioned from the only holder of a faulty slot's value — steps down so
/// another node can try. Multiplies the driver-supplied randomized election
/// timeout, so the effective window inherits its per-seed jitter.
pub const REPAIR_TIMEOUT_ELECTIONS: u64 = 3;

// A zero budget would resign every leader that opens a probe on its first tick.
const _: () = assert!(REPAIR_TIMEOUT_ELECTIONS > 0);

/// The fewest beats a follower pulls its decided-prefix gap from the beat's
/// sender alone before it asks the whole pool; the driver's election timeout
/// sets the count when it is longer. A pull only the leader can answer fails
/// for good when the follower's lane to the leader is dead (a renamed machine
/// at an address the follower never learned, #349) while the leader's beats
/// still arrive: the election clock never fires its own broadcast probe, so
/// a pull stalled for one election timeout asks the pool as that probe does.
/// At most one beat of a batch pulls, so on a slow disk the count is of
/// batches that pull, and the fallback comes later than one election timeout.
/// A slow pull that crosses the count costs a pool-wide page, never safety.
const PULL_FALLBACK_BEATS: u64 = 3;

// A zero fallback would broadcast every pull, a fan-out per beat.
const _: () = assert!(PULL_FALLBACK_BEATS > 0);

/// This node's role in the cluster. A read-only view for drivers / oracles.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NodeRole {
    /// Following a (believed) leader; resets its election clock on leader traffic.
    #[default]
    Follower,
    /// Ran out of election timeout, bumped its ballot, gathering a Phase-1 quorum.
    Candidate,
    /// Holds a Phase-1 quorum for its ballot; streams Phase-2 `Accept`s per slot.
    Leader,
}

/// The outcome of [`ColocatedNode::propose`], telling the driver how to answer the
/// client: redirect on `NotLeader`, or hold the reply for `Accepted` until the
/// slot is applied and answer from its [`crate::journal::Outcome`]s (#204) — a
/// proposal is never judged here, only at apply. A request of a client
/// ([`Request::client`] set) is answered by a replica instead
/// ([`crate::replica_node`]): its proposer holds nothing.
///
/// A held reply belongs to the command, not to the slot (#1232 (held writes)).
/// After a leader change, the slot of a deposed leader can choose another command
/// or a `Noop`. So the driver answers a held reply from the outcome only when the
/// command applied at the slot is the command it proposed there
/// (`Ready::committed` gives the command of each applied slot). Else it answers
/// `Unknown`, and it may answer `Unknown` at any time. It never answers
/// `NotLeader` for a command that holds a slot: a resend of that command can land
/// two times. A single writer resolves an `Unknown` with a resend at the same
/// `expected_seq`. TLC checks the rule in `301b57d:specs/tla/compartments/`
/// (`AckedChosen`, controls `held_slot` and `held_notleader`).
///
/// ```
/// use paros_consensus::contract::MemStorage;
/// use paros_consensus::journal::{Control, JournalId, LeaderUuid, Op, Request};
/// use paros_consensus::node::ProposeResult;
/// use paros_consensus::{ColocatedNode, Config, Limits, NodeId, Slot};
///
/// let config = Config::new(NodeId(1), JournalId::UNSET).with_peers([NodeId(1)]);
/// let mut node = ColocatedNode::new(&MemStorage::new(config), Limits::DEFAULT);
///
/// let set_leader = || {
///     vec![Request::anonymous(Op::Control(Control::SetLeader {
///         new: Some(LeaderUuid(7)),
///         old: None,
///     }))]
/// };
/// // A follower admits nothing, and this one knows no leader yet.
/// assert_eq!(node.propose(set_leader()), ProposeResult::NotLeader(None));
///
/// // A leader gives the batch the next slot.
/// node.campaign();
/// assert_eq!(node.propose(set_leader()), ProposeResult::Accepted(Slot(0)));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProposeResult {
    /// This node is not the leader, or it leads from outside its
    /// configuration and is about to resign; the client should retry the
    /// hinted node (`None` if no next leader is known).
    NotLeader(Option<NodeId>),
    /// Admitted at this slot; answer from the slot's outcome once applied, when
    /// the command applied there is this one (else `Unknown`).
    Accepted(Slot),
}

/// **Where a proposal's Phase 2 runs** (#142): on the leader itself, or
/// handed to a proxy leader that fans the `Accept` out, folds the
/// `Accepted`s and emits the `Commit`. The driver names it at the
/// delegation call ([`ColocatedNode::propose_in`]); production passes
/// [`Delegation::Auto`] and the core's pure function decides, the
/// deterministic simulation overrides from the node loop to reach the proxy
/// mixes the modulus alone never would. Every choice is **always safe**: a
/// proxy contributes nothing to the decision, and two fan-outs of one
/// `(slot, ballot, command)` are P2b-idempotent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Delegation {
    /// The core's own rule: the proxy of the pair rule for the slot and the
    /// leader's round ([`AcceptorConfig::proxy_of`]), or another one when that
    /// one is behind; colocated on a deployment without proxies.
    #[default]
    Auto,
    /// Run this round on the leader whatever the deployment's proxy count
    /// — the driver's "skip the delegation" choice.
    Colocated,
    /// Hand this round to this proxy (a round inside the leader's own chosen
    /// prefix still runs colocated).
    To(ProxyId),
}

/// Where a node's belief about the acceptor configuration in force came
/// from (#173).
///
/// A belief is volatile: every incarnation boots believing the bootstrap
/// configuration, whatever it believed before. That default is right on a
/// cluster that never reconfigured and wrong after any reconfiguration, and
/// a node cannot tell which from the default alone. It can tell whether it
/// has *heard* anything since it booted, and that is the whole distinction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BeliefSource {
    /// The bootstrap configuration this incarnation booted with, and no
    /// stored configuration; nothing heard since. A node in this state
    /// campaigns with the bootstrap configuration: any configuration is
    /// safe to campaign with (MMP §4.2), and the matchmakers refuse every
    /// registration that names a node they hold retired.
    Bootstrap,
    /// Heard since boot: a configuration adopted through
    /// `ColocatedNode::adopt_configuration`, or restored from the stored
    /// configuration.
    Heard,
}

/// When a member with no leader campaigns next. It goes back to `OnTimeout`
/// when the clock fires, when the node opens a campaign or hears a leader or
/// a campaign that restarts its clock, and at each step down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextCampaign {
    /// After its election timeout.
    OnTimeout,
    /// After its election timeout, or `SOON_TICKS` after it learns a later
    /// matchmaker set: a handover of the matchmakers stopped its campaign.
    OnNewSet,
    /// After `SOON_TICKS`. The node ended its own work and knows how the
    /// next campaign does better: from a higher floor (`end_past_floor`,
    /// `on_nack`), or at a later matchmaker set (`learn_matchmakers`).
    Soon,
}

/// **The deployment that colocates all three Paxos roles on one node**, and
/// the wiring between them.
///
/// `paros-consensus` is not one state machine but a small set of roles — the
/// [`Acceptor`] (the durable promise, the accepted
/// log, the compaction floor, the CTRL tri-state), the
/// [`Proposer`] (the Phase-1 election, its repair
/// probe, the Phase-2 rounds, the bounded recovery, the allocator and the
/// leadership's standing authority) and the
/// [`Replica`] (the chosen prefix, the apply walk,
/// the journal fold). Each is its own type and decides its own
/// questions. This is the deployment Multi-Paxos names: all three on every
/// node, plus what only a colocation can own —
///
/// - the **role transitions** (Follower / Candidate / Leader) the roles
///   themselves know nothing about,
/// - the **timers**: the election clock, the heartbeat, the repair
///   deadline,
/// - the **message construction**: every role hands back a decision, and this
///   is where it becomes a [`Message`] addressed to somebody,
/// - the **persist-before-send batch**: one ordered [`WriteOp`] sequence per
///   [`Ready`], the roles' writes and the node's retention ops in one place,
/// - and the **cross-role invariants** no single role can state
///   (`ColocatedNode::assert_invariants`).
///
/// It holds **no protocol tally of its own**: every quorum question goes to a
/// role, and every role's answer comes back as data. A second deployment is
/// a different wiring over the same roles, not a different core — and the
/// first one exists: the compartmentalized **proxy leader**
/// ([`crate::proxy_leader::ProxyLeader`], #142) is the proposer's Phase-2
/// tally ([`crate::proposer::Rounds`]) plus routing, on a process that is
/// neither an acceptor nor a replica; the replica tier
/// ([`crate::replica_node::ReplicaNode`], #144) is the third.
///
/// Pure, synchronous and single-threaded: no I/O, no clock, no randomness.
/// Inputs arrive via [`ColocatedNode::step`] (peer messages and
/// tick-injected self-events), [`ColocatedNode::tick`] (logical time), and
/// [`ColocatedNode::propose`] (a client value). Output is drained via
/// [`ColocatedNode::ready`] and acknowledged via [`Ready::advance`]. The name
/// mirrors etcd-raft's `RawNode`/`Node` split: this is the `RawNode`, and
/// the program that drives it is the `Node`.
pub struct ColocatedNode {
    /// This node's static identity, bootstrap membership, pool and matchmaker
    /// set.
    config: Config,
    /// The **belief** ([`Belief`]): the acceptor configuration bound to the
    /// highest ballot this node has seen registered, and the read basis.
    /// On a leader, the configuration is the one its own ballot was
    /// registered with (what Phase 2 quorums are counted over); on a
    /// follower, its belief about the latest configuration (what its next
    /// campaign registers). Learned from `Prepare`/`Heartbeat` on a
    /// deployment with matchmakers; on plain Multi-Paxos it is the bootstrap
    /// configuration for the node's whole life. Never edited underneath a
    /// live ballot: a configuration is bound to a ballot, and a change is a
    /// round change ([`ColocatedNode::reconfigure`]). The **read basis**
    /// (#260, [`ReadBasis`]) is the configuration this node's quorum reads
    /// are judged over, learned only from a leadership that won its ballot
    /// (this node's own election, or a leader's beat)
    /// with that leadership's fence. Never a `Prepare`'s configuration: a
    /// campaign may never finish, and the configurations it must cover hold
    /// slots its own quorums never voted. Volatile (`None` at boot, until
    /// the first beat), and only ever stored on a matchmaker deployment:
    /// plain Multi-Paxos reads over its static configuration.
    belief: Belief,
    /// Where the belief's configuration came from: the bootstrap default every incarnation
    /// boots with, or something this incarnation **heard** — a leader's
    /// wire, its own election, or its stored configuration. Volatile, like
    /// the belief itself; see [`BeliefSource`].
    belief_source: BeliefSource,
    /// The nodes the matchmakers were heard to hold retired, and which
    /// matchmakers (`MatchRefusal::Retired`, #1692 (no leader after a check
    /// of a named node)). A leader refuses a reconfiguration, and a node
    /// refuses an owner's order, onto a configuration that no matchmaker
    /// quorum can take by them ([`RetiredHeard::blocks`]), and a candidate
    /// drops their registrations from `H_b` only as the abandoned-ballot
    /// rule allows. Of the believed matchmaker set only
    /// ([`ColocatedNode::learn_matchmakers`] empties it). Volatile: a restart
    /// learns it again from the next refusals.
    retired_heard: RetiredHeard,
    /// The highest ballot at which a configuration this node **belonged to**
    /// was in force here, or at which this node **registered** one that
    /// names it: `acceptors_since` restricted to the assignments that left
    /// this node inside `acceptors` (boot, `learn_config`,
    /// `try_become_leader`, an adopted effective
    /// configuration), and the ballot of every campaign this node opened
    /// with a configuration naming it (`open_campaign`: the
    /// registration stays in the matchmakers' histories whether or not the
    /// campaign went on, and every later Phase 1 covers it). Monotone,
    /// volatile, and the whole of what [`ColocatedNode::may_retire`] needs: a
    /// GC watermark strictly above it means no surviving configuration can
    /// ask this node for a Phase-1 promise, because every configuration it
    /// was ever a member of or registered is forgotten.
    last_member_ballot: Ballot,
    /// The **registration fence** (#1002 (retire fence gaps)): the highest
    /// ballot of a matchmaker registration this node knows names it — the
    /// ballot of every campaign it opened with a configuration naming it,
    /// and the `named` ballot of every retirement check answer
    /// ([`crate::matchmaker::MatchOutcome::Probed`]). Durable
    /// ([`WriteOp::RegistrationFence`], written in the batch that raises it,
    /// before the registration is sent) and read back at boot, so a restart
    /// never forgets a registration that still names this node.
    /// `last_member_ballot` covers it. Zero on plain Multi-Paxos.
    registration_fence: Ballot,
    /// The **owner testimony** (the gone-node gap, PR #1064): the highest
    /// ballot at which this node won Phase 1. Raised when a campaign wins,
    /// and written durably in that batch ([`WriteOp::Phase2Opened`]), before
    /// its first `Accept` leaves; read back at boot. A `Promise` carries it on
    /// a matchmaker deployment, so a candidate learns that a ballot of this
    /// node above it never opened Phase 2 (and never will: a node wins only
    /// at its own promise). Zero on plain Multi-Paxos.
    phase2_opened: Ballot,
    /// The floor every matchmaker of the set agreed this node may retire
    /// on (#1002 (retire fence gaps)): a retirement check under its belief
    /// bound to this ballot, each matchmaker finding no registration at or
    /// above it naming this node and recording the node as retired.
    /// [`ColocatedNode::may_retire`] needs it to equal the watermark.
    /// Volatile: `None` at boot and on plain Multi-Paxos.
    registrations_checked: Option<Ballot>,
    /// The durable retire mark (#1002 (retire fence gaps),
    /// [`WriteOp::RetireMark`]): whether every matchmaker agreed this node
    /// may retire. Read back at boot; unchecked on plain Multi-Paxos.
    retire_mark: RetireMark,
    /// The **stored configuration** (#1777 (campaign with the stored
    /// configuration)): the last acceptor configuration this node received,
    /// from an owner order ([`ColocatedNode::order_configuration`]) or a
    /// belief it heard ([`ColocatedNode::adopt_configuration`]). Durable
    /// ([`WriteOp::StoredConfig`], written in the batch that changes it) and
    /// read back at boot, where it becomes the belief: a restarted node
    /// campaigns with it. Every campaign
    /// registers it (MMP §4.2: an outside service picks `C_i`, and the
    /// proposer need not be a member of it). `None` on plain Multi-Paxos, and
    /// on a node that never received one.
    stored: Option<StoredConfig>,
    /// The highest GC floor a followed leadership's beat carried
    /// ([`Message::Heartbeat::gc_floor`]): evidence this node heard from a
    /// leader, never a belief of its own, for [`ColocatedNode::may_retire_heard`].
    /// Volatile; `None` at boot and on plain Multi-Paxos.
    gc_floor_heard: Option<Ballot>,
    /// The **addressable pool** in force (#189): every node this one follows,
    /// counts and answers — `Config::pool` at boot, grown at runtime by
    /// [`ColocatedNode::extend_pool`] as the deployment's node registry
    /// admits nodes, and by the members of a campaign's prior
    /// configurations (`H_b`, MMP §3.2), which its Phase 1 must address.
    /// Grow-only, sorted and deduplicated, a superset of every
    /// configuration this node has adopted. Volatile: a restart boots from
    /// `Config::pool` again and the driver extends it anew.
    pool: Vec<NodeId>,
    /// The **acceptor** component ([`crate::acceptor::Acceptor`]): the
    /// durable promise, the per-slot accepted log, the compaction floor and
    /// the CTRL tri-state's faulty entries. Rebuilt on boot from the durable
    /// log (see [`ColocatedNode::new`]); persisted one delta at a time through the
    /// [`WriteOp`]s it emits into this node's batch.
    acceptor: Acceptor<Command>,
    /// The replica's **learned log** ([`crate::replica::learned::LearnedLog`]):
    /// the records of the slots this node learned chosen, apart from the
    /// acceptor's votes (Compartmentalized Paxos §3.3). The replica reads the
    /// chosen commands through it, and catch-up is served from it.
    learned: LearnedLog,
    /// The **replica** component ([`crate::replica::Replica`]): the chosen
    /// log, the durable chosen index, the contiguous apply walk and the
    /// journal state it folds.
    replica: Replica,

    // ---- pending output buckets: filled by the protocol logic, drained by
    // ---- `ready`, cleared by `advance`.
    /// Semantic durable write deltas produced this batch, in apply order.
    pending_writes: Vec<WriteOp>,
    pending_messages: Vec<(Audience, Message)>,
    /// The result batches this node's replica answers clients with this
    /// batch (Compartmentalized Paxos §3.3, [`crate::contract::reply`]):
    /// only the leader, and only on a deployment with no replica tier.
    pending_results: Vec<ResultBatch>,
    /// The turn over the unbatchers that the result batches follow.
    unbatcher_turn: UnbatcherTurn,
    /// The reads this node's replica holds (`Read<x, i>`, #143,
    /// [`crate::quorum_read`]): each waits until the chosen prefix covers
    /// its index, is dropped by TTL, and surfaces once through
    /// [`Ready::read_states`] after the batch's committed entries are
    /// applied. Volatile and independent of the leadership.
    held_reads: HeldReads,
    /// `(started, gap_fills, remaining)` for this Ready's recovery chunk.
    /// Reported through [`Ready::recovery_batch`] and, while set, the pacing
    /// gate: `pump_leader_recovery` starts no further page until
    /// [`Ready::advance`] clears it and [`ColocatedNode::advance_recovery`]
    /// schedules the next.
    pending_recovery_batch: Option<(usize, usize, usize)>,
    /// The page sizes this node runs under (#330, #338), fixed at boot
    /// ([`ColocatedNode::new`]).
    limits: Limits,

    /// Logical clock, advanced by [`ColocatedNode::tick`].
    tick_count: u64,
    /// The links to the peers that this node waits for, while they carry
    /// data ([`crate::links`]): the link to a peer itself, or the one from a
    /// proxy leader to an acceptor. Volatile.
    links: Links<(Party, Option<NodeId>)>,
    /// The pace of the last tick.
    pace: Pace,

    // ---- leadership / election (all volatile) ----
    /// Current role.
    role: NodeRole,
    /// The node we currently believe is leader (`None` = unknown / electing).
    leader: Option<NodeId>,
    /// The ballot this node operates under as Candidate/Leader (and the highest
    /// leader ballot it has adopted as a Follower).
    ballot: Ballot,
    /// Ticks since the last leader contact (reset on `Prepare`/`Accept`/
    /// `Heartbeat`/`Commit` at a ballot `>=` ours, and on becoming Leader).
    election_elapsed: u64,
    /// When a member with no leader campaigns next ([`NextCampaign`]).
    next_campaign: NextCampaign,
    /// Ticks since a leader opened its move (MMP §4.4) while the move is
    /// still open: its matchmaking, or its fence Phase 1. A move open for
    /// an election timeout ends the leadership, so a fresh campaign runs
    /// with a full Phase 1 (`tick`).
    move_elapsed: u64,
    /// The chosen index of this node's last beat-triggered pull, and how
    /// many beats in a row pulled from it with no progress (at most one beat
    /// of a batch pulls)
    /// ([`PULL_FALLBACK_BEATS`]). `0` beats is a fresh pull.
    pull_index: Option<Slot>,
    pull_beats: u64,
    /// The recover clock (`node/recover.rs`): the first unchosen slot of
    /// the stall this node watches, and the ticks it has stalled there.
    /// Volatile: a restart watches afresh.
    recover: RecoverClock,
    /// The open pull of this node's learner: a `TrimmedTo` is taken only
    /// when it answers a request below its point (#1100 (contract and
    /// assertions)). Volatile.
    catch_up: CatchUp,
    /// The highest watermark this node's replica reported this
    /// incarnation, synced before it left (`WriteOp::Report`). Volatile: a
    /// restart reports again, with a sync.
    reported: Slot,
    /// The requests of learners that wait for records below the window.
    /// Volatile: a learner asks again.
    old_pulls: OldPulls,
    /// The reports of the learners this node heard ([`Reports`]): what its
    /// floor point counts while it leads.
    reports: Reports,
    /// How many beats this node broadcast since it booted: the number of its
    /// last one. A node that restarts leads again only at a new ballot, so
    /// `(ballot, number)` names one beat. Volatile.
    beats: u64,
    /// The newest beat that each proxy leader answered (`node/proxies.rs`). It
    /// outlives a leadership. Volatile.
    answered: proxies::Answered,
    /// The proxy leaders whose links to the acceptors carry data
    /// (`node/links.rs`). Volatile.
    relays: links::Relays,
    /// The disks of the members that work for this leader (`node/links.rs`).
    /// Volatile.
    disks: links::Disks,
    /// The newest beat that each member of the configuration answered
    /// (`node/columns.rs`). It outlives a leadership. Volatile.
    heard: columns::Heard,
    /// Driver-supplied randomized election timeout, in ticks. `0` disables the
    /// election clock (the sentinel until the driver seeds one).
    election_timeout: u64,
    /// Set when the election clock resets (fired or stepped down); the driver
    /// reads it to feed a fresh randomized `election_timeout`. Jitter is drawn in
    /// the driver, never here (the core stays zero-dep).
    needs_election_timeout: bool,
    /// The monotone observability counters of this incarnation
    /// ([`NodeCounters`]): what the driver's audit report reads, never a
    /// decision. `repair.repaired` and `blocked_repairs` stay zero here:
    /// [`ColocatedNode::counters`] reads them from the acceptor and the
    /// proposer.
    counters: NodeCounters,

    // ---- proposer (multi-decree) ----
    /// The proposer component: the open Phase 1, the CTRL repair probe, the
    /// in-flight Phase-2 rounds, the bounded recovery, the allocator frontier
    /// and the leadership's standing authority — its fence and its
    /// `CheckQuorum` window
    /// ([`crate::proposer`]). Volatile; dies whole with the
    /// leadership.
    proposer: Proposer<NodeId, Command>,
    /// The **matchmaking phase** while a Candidate registers its ballot's
    /// configuration with the matchmakers (#120) — the campaign state that
    /// precedes `election`, and never coexists with it. `None` on a plain
    /// deployment, always.
    matchmaking: Option<Matchmaking>,
    /// What this node asks the matchmakers outside a campaign
    /// ([`query::MatchQuery`]): the **retirement check** that
    /// [`ColocatedNode::check_retirement`] opens on a tag of its own (#1002
    /// (retire fence gaps)), and the clock that asks it again. Never
    /// coexists with a campaign; idle on a plain deployment, always.
    query: query::MatchQuery,
    /// Matchmaking requests to send this batch, drained via
    /// [`Ready::match_requests`]. A separate wire from `pending_messages`:
    /// the matchmaker contract is its own RPC service, spoken only by a
    /// deployment that names matchmakers.
    pending_match_requests: Vec<(MatchmakerId, MatchRequest)>,
    /// Garbage-collection requests to send this batch (#123), drained via
    /// [`Ready::gc_requests`] over the same matchmaker wire.
    pending_gc_requests: Vec<(MatchmakerId, GcRequest)>,
    /// The matchmaker set this node believes authoritative (#125): the
    /// bootstrap set at generation 0 on boot, moved forward by a refusal
    /// naming a successor, by a matchmaker-set reconfiguration this node
    /// drove, or by a reply from a later generation. Volatile: a fresh
    /// incarnation walks the successor chain from the bootstrap set again.
    /// `None` on plain Multi-Paxos, always — the static-membership case is
    /// the `None` arm of the same state machine, never an empty set.
    matchmakers: Option<MatchmakerSet>,
    /// The **matchmaker pool** in force (#501 (matchmaker sets off the
    /// founders)): `Config::matchmaker_pool` at boot, grown at runtime by
    /// [`ColocatedNode::extend_matchmaker_pool`] as the deployment's node
    /// registry admits machines that may host a matchmaker. Grow-only,
    /// sorted and deduplicated, a superset of every set this node learned.
    /// Volatile: a restart boots from `Config::matchmaker_pool` again and
    /// the driver extends it anew.
    matchmaker_pool: Vec<MatchmakerId>,
    /// The leader's open garbage-collection campaign (#123, `node/gc.rs`).
    /// Leader-only, volatile, `None` on plain Multi-Paxos.
    gc: Option<Collector>,
    /// The round every later campaign opens strictly above, raised by a
    /// `Stale` matchmaking refusal to the refuser's highest registered round.
    /// Volatile: a restart starts from the durable promise again. Without it
    /// a candidate refused at round `r` re-registers at `r + 1`, is refused
    /// again by the same higher registration, and leapfrogs one round per
    /// election timeout behind a rival that never has to move — the
    /// matchmaking cousin of the dueling-proposer livelock, seen in the
    /// hunt as two hundred registrations for three completed campaigns.
    round_floor: u64,
    /// The batch in flight ([`Ready::release`]): its number while the driver
    /// flushes it, `None` once [`ColocatedNode::durable`] took it back. No
    /// input arrives while a batch flies (`assert_invariants`).
    flight: Option<u64>,
    /// The batches this incarnation released: the number of the next
    /// [`Flight`].
    flights: u64,
}

impl ColocatedNode {
    /// The single wire entry point: every peer message is a [`Message`],
    /// routed by variant and role. The clock is a separate input
    /// ([`ColocatedNode::tick`]).
    ///
    /// # Panics
    ///
    /// Panics if processing exposes a broken internal invariant (a programmer
    /// error, never an operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0)))]
    pub fn step(&mut self, msg: Message) {
        self.assert_landed();
        let marks = self.durable_marks();
        let ticks = self.tick_count;
        // A transport echo changes nothing: it is dropped whole.
        if self.is_own_echo(&msg) {
            return;
        }
        match msg {
            Message::Prepare {
                reply_to,
                ballot,
                from_slot,
                config,
                ..
            } => self.on_prepare(reply_to, ballot, from_slot, config),
            Message::Promise {
                from,
                ballot,
                from_slot,
                accepted,
                faulty,
                next_from_slot: next,
                won,
            } => self.on_promise(from, ballot, from_slot, accepted, faulty, next, won),
            Message::Accept {
                reply_to,
                leader,
                ballot,
                slot,
                command,
                config,
                ..
            } => self.on_accept(reply_to, leader, ballot, slot, command, config),
            Message::Accepted {
                from,
                ballot,
                slot,
                vhash,
                ..
            } => self.on_accepted(from, ballot, slot, vhash),
            Message::Nack {
                from,
                ballot,
                slot,
                floor,
            } => self.on_nack(from, ballot, slot, floor),
            Message::Commit {
                from,
                ballot,
                slot,
                command,
            } => self.on_commit(from, ballot, slot, &command),
            Message::Recover { ballot, slot, .. } => self.on_recover(ballot, slot),
            msg @ (Message::CatchUpRequest { .. }
            | Message::CatchUpResponse { .. }
            | Message::TrimmedTo { .. }) => self.step_catch_up(msg),
            Message::Heartbeat {
                from,
                ballot,
                commit,
                config,
                fence,
                gc_floor,
                floor,
                beat,
            } => {
                self.hear_floor_point(from, floor);
                self.on_heartbeat(from, ballot, commit, (config, fence), gc_floor, beat);
            }
            msg @ Message::HeartbeatAck { .. } => self.on_heartbeat_ack(&msg),
            msg @ Message::ProxyHeartbeatAck { .. } => self.on_proxy_heartbeat_ack(&msg),
            Message::ChosenWatermark {
                from,
                replica,
                ballot,
                beat,
                watermark,
            } => {
                let report = TierReport::new(ballot, beat, watermark);
                self.on_chosen_watermark(from, replica, report);
            }
            Message::PreRead { reply_to, ctx } => self.on_pre_read(reply_to, ctx),
            Message::Read { reply_to, ctxs, at } => self.on_read(reply_to, &ctxs, at),
            // A reader's answers go to the reader, never to a node.
            Message::PreReadAck { .. } | Message::ReadRefused { .. } => {}
        }
        // A message moves no clock, and lowers no durable watermark.
        assert!(
            self.tick_count == ticks,
            "a message never advances logical time"
        );
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// Client entry point (#204; Compartmentalized Paxos §4.1): get the
    /// `batch` of requests decided into the next slot, each request judged
    /// alone at apply. Only the leader admits it, and not once it is
    /// settled outside its configuration; any other node returns
    /// [`ProposeResult::NotLeader`] with a redirect hint, and a batcher sends
    /// the batch again to the next leader ([`crate::batcher`]). Nothing about
    /// a request is judged here — not its writer, not its position, not
    /// whether it repeats an earlier one: every rule is the client table's
    /// and the journal state machine's, at apply, in slot order
    /// ([`crate::journal::state`]).
    ///
    /// # Panics
    ///
    /// If `batch` is empty (a batcher never flushes an empty lane: a
    /// programmer error), if a batch is still in flight (the driver has not
    /// called [`ColocatedNode::durable`]), or an internal invariant is
    /// broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, requests = batch.len())))]
    pub fn propose(&mut self, batch: Vec<Request>) -> ProposeResult {
        self.propose_in(batch, None, Delegation::Auto)
    }

    /// [`ColocatedNode::propose`] with the driver naming the **column** the
    /// proposal's Phase 2 is addressed to (#141) and the **proxy** it is
    /// delegated to (#142): `Some(c)` overrides the core's own column
    /// (`node/columns.rs`) for this one round, and
    /// `delegation` overrides its proxy (`node/proxies.rs`); `None` and
    /// [`Delegation::Auto`] are exactly [`ColocatedNode::propose`].
    ///
    /// **Always safe, which is why these are methods and not faults.** Every
    /// full column of a grid is a Phase-2 quorum of it, and every Phase-1
    /// quorum (a row) meets every column, so a value chosen through any
    /// column is learned by every later election; which column a slot uses
    /// is a load-spreading choice, never a safety one. The round records
    /// the column it was opened against, so its decision stays on that
    /// column; a new round that re-proposes the slot derives its pair afresh, and two fan-outs
    /// of one `(slot, ballot, command)` to two columns are P2b-idempotent.
    /// A proxy contributes nothing to the decision, so which proxy runs a
    /// round — or whether the leader runs it itself — is the same kind of
    /// choice. Production never overrides; the deterministic simulation
    /// does, from the node loop, to reach the column and proxy mixes the
    /// modulus alone never would.
    ///
    /// # Panics
    ///
    /// If `column` names a column the active configuration does not have —
    /// one at or past its `cols`, or any column at all under a majority,
    /// which names none — or `delegation` names a proxy at
    /// or past the deployment's `proxy_count`. The driver derives both
    /// overrides from [`ColocatedNode::acceptors`] and
    /// [`ColocatedNode::config`], so this is a programmer error, never an
    /// operating condition. Also if `batch` is empty, if a batch is still
    /// in flight, or an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, requests = batch.len(), column = ?column, delegation = ?delegation)))]
    pub fn propose_in(
        &mut self,
        batch: Vec<Request>,
        column: Option<usize>,
        delegation: Delegation,
    ) -> ProposeResult {
        assert!(!batch.is_empty(), "a proposed batch holds a request");
        if self.leaves_once_drained() {
            self.assert_landed();
            probe!(
                reachable,
                "reconfiguration: a leader outside its configuration refuses a batch"
            );
            // No hint: this node is the only leader it knows.
            return ProposeResult::NotLeader(None);
        }
        self.propose_command(Command::Batch(batch), column, delegation)
    }

    /// The one proposal path: a node that does not lead refuses; a leader
    /// allocates the next
    /// slot and opens `command`'s Phase-2 round in `column` (the
    /// configuration's own for the slot when `None`), delegated under
    /// `delegation`.
    fn propose_command(
        &mut self,
        command: Command,
        column: Option<usize>,
        delegation: Delegation,
    ) -> ProposeResult {
        self.assert_landed();
        if self.role != NodeRole::Leader {
            assert!(
                self.proposer.rounds().by_slot().is_empty(),
                "a refusing non-leader holds no round"
            );
            return ProposeResult::NotLeader(self.leader);
        }
        // The allocator invariant (`assert_leadership_state_invariants`):
        // the frontier sits at or past the chosen prefix, hence at or past
        // the floor.
        let marks = self.durable_marks();
        let frontier = self.proposer.next_slot();
        let slot = self.proposer.allocate();
        // The allocator hands out exactly its frontier, which no chosen or
        // compacted slot ever reaches below.
        assert!(slot == frontier, "a proposal takes the allocator frontier");
        assert!(
            slot >= self.settled_floor(),
            "a proposal never lands below the floor"
        );
        let column = column.or_else(|| self.pick_column(slot));
        self.start_accept_round_in(slot, command, column, delegation);
        assert!(
            self.proposer.next_slot() > slot,
            "the frontier moved past the proposal"
        );
        self.assert_marks_monotone(marks);
        self.assert_invariants();
        ProposeResult::Accepted(slot)
    }

    /// Decided log compaction (a journal `Truncate`, #204): drop every
    /// retained slot at or below `up_to`, raising the truncation floor.
    /// Returns the new floor (the first slot still retained).
    ///
    /// `up_to` is the last slot the caller permits dropping (inclusive); the
    /// floor stored in the log is the first slot *retained*. The request is
    /// clamped to what the journal fold lets go
    /// ([`Replica::compaction_floor`]: every slot below the one holding the
    /// journal's first retained record, never an undecided or unfolded one,
    /// and never a record that a retained retry at or above the new floor
    /// reads),
    /// which makes the call safe to over-request and idempotent (a floor never
    /// moves backward). When the floor would not rise it is a no-op that emits
    /// no [`WriteOp::Truncate`]. One that needs records below the window
    /// ([`Replica::window`]) waits for them.
    ///
    /// The journal state the dropped slots folded to is **sealed** on the
    /// [`WriteOp::Truncate`] and read back through [`Storage::sealed_state`]
    /// on the next boot, so a restart folds the retained log from the same
    /// state a node that never restarted holds.
    ///
    /// The clamp is `FloorChosen` of `301b57d:specs/tla/truncation/`: a node that
    /// compacts past its chosen prefix drops a slot that is not chosen.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition): the floor must rise monotonically and stay
    /// clamped inside the chosen prefix.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, up_to = up_to.0)))]
    pub(crate) fn compact(&mut self, up_to: Slot) -> Slot {
        self.assert_landed();
        let Some(highest_drop) = self.replica.compaction_floor(&self.learned, up_to) else {
            return self.learned.floor();
        };
        let old_floor = self.learned.floor();
        let first = Slot(highest_drop.0 + 1).max(old_floor);
        if first <= old_floor {
            return old_floor;
        }
        // A faulty entry below the floor is dropped with the prefix: only
        // chosen slots are dropped, and a trim is decided, so no peer will
        // ever need this node's copy of a slot below it.
        if !self.replica.may_cut(&self.learned, first) {
            return old_floor;
        }
        let sealed = self.replica.truncate(&self.learned, first);
        self.learned.drop_below(first);
        self.pending_writes
            .push(WriteOp::Truncate { first, sealed });
        // The acceptor floor stays: only a floor point moves it. The votes
        // below `first` are needed until `f + 1` learners hold the slots, and
        // here one learner is known to.
        self.drop_work_below(first);
        self.answer_old_pulls();
        // Postconditions: the floor strictly rose (the no-op path returned
        // above) and stayed clamped inside the chosen prefix.
        assert!(
            self.learned.floor() > old_floor,
            "compaction raised the floor"
        );
        assert!(
            self.learned.floor() <= self.first_unchosen(),
            "compaction never drops an undecided slot"
        );
        self.assert_invariants();
        self.learned.floor()
    }

    /// A scrub found this node's durable copy of `slot` damaged (#362
    /// (background scrubbing)): its store's record failed its checksum on a
    /// read that no protocol path asked for. The acceptor writes the record
    /// it holds again (`crate::acceptor::Acceptor::rewrite`), so the next
    /// sync replaces the damaged copy and a later boot finds it whole. The
    /// write rides the next [`ColocatedNode::ready`] batch, like every
    /// durable change.
    ///
    /// Returns the ballot rewritten, or `None` when the node holds no
    /// readable record at `slot` (nothing to repair from here: a slot the
    /// boot already reported faulty heals by CTRL's catch-up or election).
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0, slot = slot.0)))]
    pub fn repair_record(&mut self, slot: Slot) -> Option<Ballot> {
        self.assert_landed();
        let marks = self.durable_marks();
        let writes_before = self.pending_writes.len();
        let chosen = self.replica.chosen_index();
        let rewritten = self.acceptor.rewrite(slot, &mut self.pending_writes);
        probe!(
            sometimes,
            rewritten.is_some(),
            "scrub: a damaged record is written again from the node's own copy"
        );
        assert!(
            self.pending_writes.len() == writes_before + usize::from(rewritten.is_some()),
            "a repair writes the record once, or nothing"
        );
        assert!(
            self.replica.chosen_index() == chosen,
            "a repair never moves the chosen prefix"
        );
        self.assert_marks_monotone(marks);
        self.assert_invariants();
        rewritten
    }

    /// [`Self::tick_over`] links that carry no data: the tick counts.
    ///
    /// # Panics
    ///
    /// As [`Self::tick_over`].
    pub fn tick(&mut self) {
        self.tick_over(|_| None);
    }

    /// Advance logical time by one tick: a leader beats and a non-leader
    /// checks on its leader when the heartbeat / election counters cross their
    /// thresholds.
    ///
    /// `moving` gives the link to a peer while data moves on it, and `None`
    /// while nothing does. While data
    /// moves between this node and a peer that it waits for
    /// ([`Self::waits_for`]), its clocks stand still and it sends nothing
    /// again ([`crate::links`]): only the beats go on.
    ///
    /// A leader never sends an `Accept` again. When the log stalls for an
    /// election timeout at the same first unchosen slot, a leader opens a new
    /// round and a follower sends [`Message::Recover`] to its leader
    /// (`node/recover.rs`).
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0)))]
    pub fn tick_over(&mut self, moving: impl Fn(Party) -> Option<Moving>) {
        self.assert_landed();
        let marks = self.durable_marks();
        let ticks = self.tick_count;
        self.pace = self.next_pace(moving);
        if !self.pace.counts() {
            self.stand_still();
            assert!(
                self.tick_count == ticks,
                "the clocks stand still while data moves"
            );
            self.assert_marks_monotone(marks);
            self.assert_invariants();
            return;
        }
        self.tick_count += 1;
        self.replica.tick_held_points();
        if self.role == NodeRole::Leader {
            // A leader beats on every tick ([`HEARTBEAT_TICKS`] is the
            // cadence the audit's oracle assumes, not a tunable). The beat
            // carries no `Accept`: a stalled slot heals by a new round.
            self.broadcast_heartbeat(false);
            self.assert_invariants();
            self.tick_check_quorum();
            self.tick_move();
            // A leader its own reconfiguration removed from the acceptor set
            // (#122): it drives the change to completion (its recovery, its
            // repair and its fence closed), then admits no batch
            // (`propose_in`), and resigns once its open rounds are decided,
            // so an ordinary election lands leadership inside the new
            // configuration (a node outside its configuration waits two
            // election timeouts, so a member campaigns first).
            if self.leaves_once_drained() && self.proposer.rounds().by_slot().is_empty() {
                probe!(
                    reachable,
                    "reconfiguration: a leader its own reconfiguration removed resigns"
                );
                self.counters.membership.step_downs =
                    self.counters.membership.step_downs.saturating_add(1);
                self.become_follower(None);
            }
        } else {
            self.election_elapsed += 1;
            if self.election_timeout == 0 {
                // No clock: the node campaigns only on `campaign()`. Count
                // it, so a driver that forgot `set_election_timeout` sees it.
                self.counters.ticks_without_election_timeout = self
                    .counters
                    .ticks_without_election_timeout
                    .saturating_add(1);
            }
            if self.election_timeout != 0 && self.election_elapsed >= self.election_window() {
                self.election_elapsed = 0;
                self.next_campaign = NextCampaign::OnTimeout;
                self.needs_election_timeout = true;
                if self.matchmaking.is_some() && self.round_floor >= self.ballot.round {
                    // A `Stale` or `BelowWatermark` refusal raised the round
                    // floor to this campaign's round or above: that
                    // matchmaker never registers this ballot, so a quorum
                    // needs every other one (#1677 (wait for f + 1
                    // `MatchB`)). The paper's proposer timeout applies: the
                    // campaign is abandoned, and the next one opens above
                    // the floor. Without it, one matchmaker down and one
                    // refusal leave the campaign waiting for good.
                    probe!(
                        reachable,
                        "matchmaking: a timeout ends a campaign that a matchmaker refused for good"
                    );
                    self.become_follower(None);
                    assert!(
                        self.matchmaking.is_none(),
                        "a refused campaign ends at the timeout"
                    );
                    self.on_check_leader();
                    self.assert_invariants();
                } else if self.matchmaking.is_some() {
                    // A campaign still waiting on its matchmakers, with no
                    // refusal that rules its ballot out, is not abandoned by
                    // the clock: its ballot is promised and registered, and
                    // only refusals that leave no quorum of the others, or a
                    // higher ballot on the wire, retire it. The timeout is
                    // the retry cadence — re-ask every matchmaker that has
                    // not answered — never a new round. Abandoning here made
                    // a matchmaker link slower than one election timeout an
                    // unwinnable deployment: every campaign re-registered a
                    // round higher and none ever reached Phase 1 (the hunt
                    // saw 203 registrations at one matchmaker for 3
                    // completed campaigns and no leader in a 50 s tail).
                    let ballot = self.ballot;
                    self.counters.matchmaking_timeouts =
                        self.counters.matchmaking_timeouts.saturating_add(1);
                    // The timeout's re-ask also asks the pool outside the
                    // believed set (#858): the set may have moved on with
                    // every member of it gone.
                    self.queue_match_requests(true);
                    // Postconditions: the clock moved nothing — same ballot,
                    // same open phase, still a candidate — and only re-asked.
                    assert!(
                        self.ballot == ballot,
                        "an election timeout never moves a pending matchmaking's ballot"
                    );
                    assert!(
                        self.role == NodeRole::Candidate && self.matchmaking.is_some(),
                        "an election timeout keeps a pending matchmaking open"
                    );
                    assert!(
                        self.proposer.election().is_none(),
                        "a re-asked matchmaking opens no Phase 1"
                    );
                } else {
                    self.on_check_leader();
                    self.assert_invariants();
                }
            }
            // A campaign that pages a long `Promise` suffix keeps the peers
            // that already answered from campaigning over it (#428 (paging
            // livelock)), on the leader's beat cadence.
            self.keep_paging_promisers();
            // An open retirement check is asked again on its own clock
            // (#1002 (retire fence gaps)).
            self.tick_check();
        }
        self.tick_repair();
        // A log stalled for an election timeout asks for a new round.
        self.tick_recover();
        // Quorum reads: expire what outlived the window, serve the rest.
        self.tick_held_reads();
        // The GC preconditions can become true without a message (the last
        // inherited round decided on this tick's re-send): re-check per tick.
        self.try_gc();
        assert!(
            self.tick_count == ticks + 1,
            "a tick advances logical time by one"
        );
        self.assert_marks_monotone(marks);
        self.assert_invariants();
    }

    /// Per-tick repair upkeep (Stage 8): drive the leader's open repair probe
    /// (straggler re-query + the CTRL §4.2 recovery-timeout resignation) and
    /// pull a faulty chosen record's range from peers.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    fn tick_repair(&mut self) {
        // The leader's blocked-slot probe: re-send `Prepare` at our ballot to
        // every peer that has not yet answered its full suffix, once per tick
        // (the heartbeat cadence — a straggler that was down or partitioned
        // when the campaign's Prepare went out only ever answers a re-send). A
        // probe that stays blocked for a full recovery timeout resigns: another
        // node — possibly one holding the missing copy — gets to try.
        if self.role == NodeRole::Leader
            && let Some(elapsed) = self.proposer.tick_probe()
        {
            let timeout = self
                .election_timeout
                .saturating_mul(REPAIR_TIMEOUT_ELECTIONS);
            if self.election_timeout != 0 && elapsed >= timeout {
                self.counters.repair.step_downs += 1;
                self.become_follower(None);
                // Resigning takes the probe, and its clock, with it.
                assert!(
                    self.proposer.probe().is_none(),
                    "a resigned leader holds no probe"
                );
            } else if self.pace == Pace::Silent {
                let query = {
                    let probe = self.proposer.probe().expect("checked above");
                    let query = probe.requery(self.config.id);
                    // The caller's restatement of the straggler set (#343):
                    // every member of the prior configurations the election
                    // covered — the Phase-1 addressee union — that has not
                    // answered its full suffix is asked again, and nobody
                    // else. A probe that stopped re-asking would sit blocked
                    // until the repair timeout resigns the leadership.
                    let me = self.config.id;
                    let prior = probe.prior();
                    assert!(
                        !prior.is_empty(),
                        "a repair probe covers some prior configuration"
                    );
                    // The leader's own answer is folded when the probe opens.
                    assert!(
                        probe.answered().contains(&me),
                        "a repair probe holds its leader's own answer"
                    );
                    for member in prior.iter().flat_map(|c| c.members().iter()) {
                        if !probe.answered().contains(member) {
                            assert!(
                                query.to.iter().any(|(to, _)| to == member),
                                "a repair probe re-asks every unanswered prior member"
                            );
                        }
                    }
                    for (to, _) in &query.to {
                        assert!(
                            !probe.answered().contains(to),
                            "a repair probe never re-asks a member that answered"
                        );
                        assert!(
                            prior.iter().any(|c| c.contains(*to)),
                            "a repair probe asks only members of a prior configuration"
                        );
                    }
                    query
                };
                // The probe runs the leadership's own Phase 1, never another.
                assert!(
                    query.ballot == self.ballot,
                    "a repair probe queries at the leader's ballot"
                );
                let config = self.phase1_wire_config();
                for (to, from_slot) in query.to {
                    self.send_prepare([to], query.ballot, from_slot, config.clone());
                }
            }
        }
        // The fold's hole covers every faulty slot under the chosen prefix
        // (`assert_invariants`, #343): a faulty chosen record is a slot the
        // fold does not hold, so the fold stops at or below it.
        if self.pace == Pace::Silent
            && let Some(first_faulty) = self.replica.fold_hole()
        {
            // The hole is inside the retained, chosen-or-faulty prefix.
            assert!(
                first_faulty >= self.learned.floor(),
                "a repair hole is retained"
            );
            // A faulty **chosen** record leaves a hole in the servable log
            // (catch-up replay stops at it — per-slot attribution — and the
            // journal fold stops at it, holding the walk). Pull the decided
            // range from peers so the record
            // itself heals; a peer that has it chosen serves it, one that
            // trimmed past it answers `TrimmedTo`, and this node's own next
            // election covers it either way (the campaign range starts at the
            // first faulty slot). Once per tick — the same cadence
            // heartbeat-driven catch-up uses.
            let request = self.catch_up_request(first_faulty);
            self.broadcast(request);
        }
    }

    /// Borrow the node to drain one batch of work. The returned [`Ready`] holds
    /// the unique `&mut` borrow, so a second `ready()` before [`Ready::advance`]
    /// is a **compile error**.
    ///
    /// # Panics
    ///
    /// If a batch is still in flight ([`Ready::release`]): a driver bug.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    pub fn ready(&mut self) -> Ready<'_> {
        assert!(
            self.flight.is_none(),
            "no batch is drained while an earlier batch is in flight"
        );
        Ready::new(self)
    }

    /// Take back a batch that [`Ready::release`] put in flight: every write
    /// of that batch is durable, so the node takes inputs again.
    ///
    /// # Panics
    ///
    /// If `flight` is not the batch in flight of this node: a driver that
    /// gives back a token twice, a token of another node, or a token that
    /// was never released.
    ///
    /// ```
    /// use paros_consensus::contract::MemStorage;
    /// use paros_consensus::journal::JournalId;
    /// use paros_consensus::{ColocatedNode, Config, Limits, NodeId};
    ///
    /// let config = Config::new(NodeId(1), JournalId::UNSET).with_peers([NodeId(1)]);
    /// let mut disk = MemStorage::new(config);
    /// let mut node = ColocatedNode::new(&disk, Limits::DEFAULT);
    /// node.campaign();
    /// let ready = node.ready();
    /// let writes = ready.writes().to_vec();
    /// let flight = ready.release();
    /// assert!(node.in_flight());
    /// // An async driver awaits its flush here; nothing steps the node.
    /// disk.apply(&writes);
    /// node.durable(flight);
    /// assert!(!node.in_flight());
    /// ```
    #[expect(
        clippy::needless_pass_by_value,
        reason = "the token is taken by value so that a driver cannot give one flight back twice"
    )]
    pub fn durable(&mut self, flight: Flight) {
        // The token is consumed here: a driver cannot give it back twice.
        let Flight {
            node,
            journal,
            batch,
        } = flight;
        assert!(
            node == self.config.id,
            "a flight is given back to the node that released it"
        );
        assert!(
            journal == self.config.journal,
            "a flight is given back to the journal that released it"
        );
        assert!(
            self.flight == Some(batch),
            "a flight is given back once, while it is in flight"
        );
        self.flight = None;
        assert!(self.flight.is_none(), "a durable batch ends its flight");
        self.shrink_window();
        self.assert_invariants();
    }

    /// Whether a batch is in flight: released by [`Ready::release`] and not
    /// yet given back with [`ColocatedNode::durable`].
    #[must_use]
    pub fn in_flight(&self) -> bool {
        self.flight.is_some()
    }

    /// Put the drained batch in flight ([`Ready::release`]).
    pub(crate) fn begin_flight(&mut self) -> Flight {
        assert!(self.flight.is_none(), "one batch is in flight at a time");
        self.clear_pending();
        let batch = self.flights;
        self.flights += 1;
        self.flight = Some(batch);
        assert!(self.flights > batch, "each flight has its own number");
        Flight {
            node: self.config.id,
            journal: self.config.journal,
            batch,
        }
    }

    // ---- crate-internal accessors used by `Ready` (not public API) ----

    pub(crate) fn pending_writes(&self) -> &[WriteOp] {
        &self.pending_writes
    }

    pub(crate) fn pending_messages(&self) -> &[(Audience, Message)] {
        let me = self.config.id;
        // A node speaks only in its own name.
        assert!(
            self.pending_messages.iter().all(|(_, m)| match m {
                Message::Prepare { reply_to, .. } => *reply_to == me,
                Message::Promise { from, .. }
                | Message::Accepted { from, .. }
                | Message::Nack { from, .. }
                | Message::Recover { from, .. }
                | Message::CatchUpRequest { from, .. }
                | Message::CatchUpResponse { from, .. }
                | Message::TrimmedTo { from, .. }
                | Message::Heartbeat { from, .. }
                | Message::HeartbeatAck { from, .. }
                | Message::PreReadAck { from, .. }
                | Message::ReadRefused { from, .. } => *from == me,
                Message::Commit { from, .. } => *from == Party::Node(me),
                Message::Accept { leader, .. } => *leader == me,
                // Only a replica of the tier sends its report alone, and
                // only a reader asks for a read. A proxy leader answers a
                // beat in its own name.
                Message::ChosenWatermark { .. }
                | Message::ProxyHeartbeatAck { .. }
                | Message::PreRead { .. }
                | Message::Read { .. } => false,
            }),
            "a node sends only in its own name"
        );
        // A reader's answer goes to the reader, and only there.
        assert!(
            self.pending_messages.iter().all(|(audience, m)| {
                matches!(m, Message::PreReadAck { .. } | Message::ReadRefused { .. })
                    == matches!(audience, Audience::Reader(_))
            }),
            "a node answers a reader in the reader's own name"
        );
        &self.pending_messages
    }

    pub(crate) fn pending_results(&self) -> &[ResultBatch] {
        // A node answers clients only with no replica tier, as the leader.
        assert!(
            self.pending_results.is_empty() || self.belief.config().replica_count() == 0,
            "a node answers no client beside a replica tier"
        );
        &self.pending_results
    }

    pub(crate) fn pending_committed(&self) -> &[Committed] {
        let committed = self.replica.committed();
        // Persist-before-apply: every surfaced entry is inside the chosen
        // index this same batch makes durable.
        assert!(
            committed.last().is_none_or(|Committed { slot, .. }| self
                .replica
                .chosen_index()
                .is_some_and(|ci| *slot <= ci)),
            "an applied entry lies inside the chosen index"
        );
        // The walk's ballot, read back: a record still retained only rose
        // since the walk read it (a compacted one is gone).
        assert!(
            committed.iter().all(|Committed { slot, ballot, .. }| self
                .learned
                .record(*slot)
                .is_none_or(|(recorded, _)| recorded >= *ballot)),
            "an applied entry's record ballot never falls after the walk"
        );
        committed
    }

    pub(crate) fn pending_read_states(&self) -> &[ReadState] {
        // The apply condition, read back as the batch surfaces: the fold
        // covers every read it answers.
        assert!(
            self.held_reads
                .served()
                .iter()
                .all(|r| self.replica.covers(r.index)),
            "a surfaced read is covered by the fold"
        );
        self.held_reads.served()
    }

    /// The matchmaking requests of the batch. The one place their shape is
    /// asserted: the plain path never speaks to a matchmaker.
    pub(crate) fn pending_match_requests(&self) -> &[(MatchmakerId, MatchRequest)] {
        if !self.pending_match_requests.is_empty() {
            assert!(
                self.config.has_matchmakers(),
                "only a matchmaker deployment registers"
            );
        }
        assert!(
            self.pending_match_requests
                .iter()
                .all(|(_, r)| r.from == self.config.id),
            "a registration leaves in this node's name"
        );
        &self.pending_match_requests
    }

    pub(crate) fn pending_gc_requests(&self) -> &[(MatchmakerId, GcRequest)] {
        if !self.pending_gc_requests.is_empty() {
            assert!(
                self.config.has_matchmakers(),
                "only a matchmaker deployment collects"
            );
        }
        assert!(
            self.pending_gc_requests
                .iter()
                .all(|(_, r)| r.from == self.config.id),
            "a GC request leaves in this node's name"
        );
        &self.pending_gc_requests
    }

    pub(crate) fn pending_recovery_batch(&self) -> Option<(usize, usize, usize)> {
        if let Some((started, gap_fills, _)) = self.pending_recovery_batch {
            assert!(
                gap_fills <= started,
                "a recovery page fills only rounds it started"
            );
            assert!(
                started <= self.limits.recovery_page,
                "a recovery page is bounded"
            );
        }
        self.pending_recovery_batch
    }

    pub(crate) fn clear_pending(&mut self) {
        self.catch_up.end_batch();
        // The batch of a win may leave the learned records before it behind.
        if MustSync::for_batch(&self.pending_writes) == MustSync::Sync
            && !WriteOp::is_win(&self.pending_writes)
        {
            self.learned.note_synced();
        }
        self.pending_writes.clear();
        self.pending_messages.clear();
        self.pending_results.clear();
        self.replica.clear_committed();
        self.held_reads.clear_served();
        self.pending_match_requests.clear();
        self.pending_gc_requests.clear();
        self.pending_recovery_batch = None;
        // An acknowledged batch leaves nothing to persist, send or apply.
        assert!(
            self.pending_writes.is_empty(),
            "an advanced batch has no write left"
        );
        assert!(
            self.pending_messages.is_empty(),
            "an advanced batch has no message left"
        );
        assert!(
            self.replica.committed().is_empty(),
            "an advanced batch has nothing to apply"
        );
    }
}

#[cfg(test)]
mod tests;
