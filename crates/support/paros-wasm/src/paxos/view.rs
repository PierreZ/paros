//! The world as the recorder reads it.
//!
//! Every type here derives `Serialize`. The step-through diagrams of the
//! site's `/paxos/` pages read these structs through a recorded
//! [`crate::paxos::trace::Trace`]; the game's web app that also read them is
//! gone (#966 (delete the game)). Nothing here is stateful: a [`WorldView`]
//! is derived from the world on every read.
//!
//! Three rendering conventions, fixed here so every surface agrees.
//!
//! A **ballot** is `round.node` ([`show_ballot`]). A **value is plain text
//! everywhere** — in a narration line and in the view
//! ([`show_command`] and [`value_text`] agree, and neither ever prints Rust's
//! `Debug` quoting): the frontend sets a value in its monospace face, which is
//! what tells the reader "this is the client's bytes", and a caption that said
//! `Accept "alpha"` beside a slot box that said `alpha` was reading as two
//! different things. A **control command names itself in words** (`Noop`,
//! `Truncate up to 3`), and the view carries that name beside the control's own
//! discriminant ([`control_kind`]) so the renderer styles a `Truncate`
//! differently from a client's `alpha` without parsing either.

use paros_consensus::contract::message::ReadAt;
use paros_consensus::journal::{Command, Control, Op};
use paros_consensus::membership::QuorumSystem;
use paros_consensus::node::NodeRole;
use paros_consensus::{Ballot, Slot};
use serde::{Deserialize, Serialize};

use crate::paxos::action::Seam;
use crate::paxos::narration::NarrationKind;

/// A ballot as `round.node`, and `round.node.step` for a step of a move
/// (MMP §4.4): the notation the book and the levels use.
#[must_use]
pub fn show_ballot(ballot: Ballot) -> String {
    ballot.to_string()
}

/// A command **in prose**, as a narration line says it.
///
/// The same plain text the view carries ([`value_text`]): a client value is its
/// UTF-8 bytes as written, and a control command names itself in words. There
/// is one convention, and this function exists only to say where a value is
/// being read rather than rendered.
#[must_use]
pub fn show_command(command: &Command) -> String {
    value_text(command)
}

/// A command **in the view**: plain text, never Rust's `Debug` quoting. A
/// client entry is its UTF-8 bytes as written; a control command is the label
/// the stage prints inside its slot box.
#[must_use]
pub fn value_text(command: &Command) -> String {
    match command {
        Command::Noop => "Noop".to_string(),
        Command::Batch(requests) => requests
            .iter()
            .map(|request| op_text(&request.op))
            .collect::<Vec<_>>()
            .join("; "),
    }
}

/// One request of a slot's batch, as [`value_text`] prints it.
fn op_text(op: &Op) -> String {
    match op {
        Op::Write(entry) => entry
            .records
            .iter()
            .map(|record| String::from_utf8_lossy(record).into_owned())
            .collect::<Vec<_>>()
            .join(", "),
        Op::Control(Control::Truncate { up_to, .. }) => {
            format!("Truncate before {}", up_to.0)
        }
        Op::Control(Control::SetLeader { new, old }) => match old {
            Some(old) => format!("SetLeader {new} after {old}"),
            None => format!("SetLeader {new}"),
        },
    }
}

/// Which control command this is, or `None` for client entries — the
/// discriminant the renderer colours by, so it never has to read
/// [`value_text`]. A batch of one control request is that control.
#[must_use]
pub fn control_kind(command: &Command) -> Option<String> {
    match command {
        Command::Noop => Some("noop".to_string()),
        Command::Batch(requests) => match requests.as_slice() {
            [request] => match &request.op {
                Op::Write(_) => None,
                Op::Control(Control::Truncate { .. }) => Some("truncate".to_string()),
                Op::Control(Control::SetLeader { .. }) => Some("set_leader".to_string()),
            },
            _ => None,
        },
    }
}

/// One narration line: the game saying what just happened, in Paxos.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NarrationView {
    /// What it is about — the caption's colour, and the log's grouping.
    pub kind: NarrationKind,
    /// The sentence, with this transition's own numbers in it.
    pub text: String,
}

/// Which world a level runs in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorldFlavour {
    /// Act I: bare `Proposer` + `Acceptor` roles over slot 0.
    Decree,
    /// Act II onward: `ColocatedNode`s with disks and a clock.
    Log,
}

/// The world.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorldView {
    /// Which world kind this is.
    pub flavour: WorldFlavour,
    /// Logical time: how many ticks the player has spent.
    pub clock: u64,
    /// Every node, in id order.
    pub nodes: Vec<NodeView>,
    /// Everything in flight, oldest first.
    pub wire: Vec<MessageView>,
    /// The clients and what they are waiting for.
    pub clients: Vec<ClientView>,
    /// The matchmakers (Act IV; empty until then).
    pub matchmakers: Vec<MatchmakerView>,
    /// The single-decree world's decision, if it has one.
    pub chosen: Option<ChosenView>,
    /// The single-decree world's phase reach sets — which acceptors a
    /// `Prepare` and an `Accept` currently get to. `None` in the log world,
    /// which has no reach: a partition there is the player not delivering.
    pub reach: Option<ReachView>,
}

/// Which acceptors each phase's messages reach (the Act I world's only
/// network).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReachView {
    /// The acceptors a `Prepare` reaches.
    pub one: Vec<u64>,
    /// The acceptors an `Accept` reaches.
    pub two: Vec<u64>,
}

/// The single-decree world's one decision.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChosenView {
    /// The chosen value's plain text (see [`value_text`]).
    pub value: String,
    /// Which control command it is, or `None` for a client entry.
    pub control: Option<String>,
    /// The ballot it was chosen at, as `round.node`.
    pub ballot: String,
}

/// What a node is: an acceptor, a proposer, or a node that colocates both.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeFlavour {
    /// A bare `Acceptor` role (Act I).
    Acceptor,
    /// A bare `Proposer` role (Act I).
    Proposer,
    /// A `ColocatedNode`.
    Colocated,
}

/// A log node's role in the current ballot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoleView {
    /// It follows whoever it believes leads.
    Follower,
    /// Its Phase 1 is in flight.
    Candidate,
    /// It won a promise quorum and runs Phase 2 alone.
    Leader,
}

/// Where a single-decree proposer's attempt has got to. The Act I world's
/// proposers hold no role in the log sense, so this is what the stage prints
/// under them instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptView {
    /// It has not opened a ballot yet.
    Idle,
    /// Phase 1 is in flight.
    Phase1,
    /// Phase 2 is in flight.
    Phase2,
    /// An acceptor refused it: a higher ballot is promised somewhere.
    Preempted,
    /// Its value was chosen.
    Won,
}

/// One node.
///
/// The four flags are four independent facts the stage draws, and they cross to
/// TypeScript as fields: a node is running or not, it holds accepts it could
/// re-send or not, an operator retired it or not, its disk was erased or not. A
/// state machine over them would have to name states no node is ever in.
#[expect(
    clippy::struct_excessive_bools,
    reason = "four independent facts that cross to TypeScript as flat fields"
)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeView {
    /// The node's id.
    pub id: u64,
    /// Which roles it holds.
    pub flavour: NodeFlavour,
    /// False while it is crashed (its disk survives).
    pub alive: bool,
    /// Its role in the current ballot; `None` for a crashed node and for the
    /// Act I world's bare roles, whose [`NodeView::flavour`] already says what
    /// they are.
    pub role: Option<RoleView>,
    /// Where a single-decree proposer's attempt has got to; `None` for every
    /// other node.
    pub attempt: Option<AttemptView>,
    /// Its operating ballot, as `round.node`.
    pub ballot: Option<String>,
    /// The node it believes is leader.
    pub leader: Option<u64>,
    /// Its durable promise, as `round.node`.
    pub promised: Option<String>,
    /// Its log, from the compaction floor: the newest record of each slot.
    /// The acceptor can still keep votes below the floor, and they are not
    /// shown.
    pub accepted: Vec<SlotView>,
    /// The contiguous chosen prefix's last slot.
    pub chosen_index: Option<u64>,
    /// The first slot outside the contiguous chosen prefix.
    pub first_unchosen: Option<u64>,
    /// The allocator frontier.
    pub next_slot: Option<u64>,
    /// A chosen slot stranded above a hole: `(hole, highest)`.
    pub chosen_gap: Option<GapView>,
    /// The compaction floor: the first slot the learned log still keeps.
    pub floor: Option<u64>,
    /// The election clock.
    pub election: Option<ElectionView>,
    /// Slots with an in-flight Phase-2 round.
    pub open_rounds: Vec<u64>,
    /// Whether this leader has accepts it could re-send.
    pub pending_accepts: bool,
    /// Slots the fresh leadership has still to recover.
    pub recovery_remaining: usize,
    /// The acceptor configuration in force here.
    pub acceptors: Vec<u64>,
    /// Its quorum system, e.g. `majority`.
    pub quorum_system: String,
    /// The same quorum system, as numbers the stage can draw.
    pub quorum: QuorumSystemView,
    /// Where this acceptor sits in the grid, when the configuration runs one.
    pub grid_cell: Option<GridCellView>,
    /// A one-line summary of what this node's application has applied.
    pub applied: Vec<SlotView>,
    /// An armed durability seam, if the player set one.
    pub armed_seam: Option<Seam>,
    /// The ballot the acceptor configuration in force here was bound to, as
    /// `round.node`. A configuration is never edited: it belongs to one
    /// ballot, and this is that ballot.
    pub acceptors_since: Option<String>,
    /// The matchmaker set this node believes authoritative. `None` on a plain
    /// deployment, which names no matchmakers at all.
    pub matchmakers: Option<MatchmakerSetView>,
    /// The open matchmaking phase, if this node is a candidate that has not
    /// finished registering.
    pub matchmaking: Option<MatchmakingView>,
    /// The garbage-collection floor this leadership made effective.
    pub gc: Option<GcView>,
    /// Which step of a matchmaker-set handover this node is driving.
    pub handover: Option<HandoverPhaseView>,
    /// Whether an operator retired this node: it answered the evidence, shut
    /// down, and it never comes back.
    pub retired: bool,
    /// Whether this node's disk was erased and the node is not back. An empty
    /// disk and a new disk look alike from inside, so this is the operator's
    /// own record: the identity was provisioned once, and the store no longer
    /// carries the marker that says so. The library refuses such a boot.
    pub wiped: bool,
}

/// Which family of quorums a configuration counts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuorumKindView {
    /// Any group of more than half the acceptors, in both phases.
    Majority,
    /// A grid: a full row answers Phase 1 and a full column votes in
    /// Phase 2.
    Grid,
}

/// The quorum system a configuration runs, as a structure rather than a
/// sentence: the renderer draws a grid from `rows` and `cols`, and never parses
/// [`NodeView::quorum_system`](NodeView::quorum_system).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuorumSystemView {
    /// Which family this is.
    pub kind: QuorumKindView,
    /// The grid's rows: how many Phase-1 quorums there are.
    pub rows: Option<u64>,
    /// The grid's columns: how many Phase-2 quorums there are.
    pub cols: Option<u64>,
}

/// Where one acceptor sits in a grid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GridCellView {
    /// The row this acceptor is in. Its row is a Phase-1 quorum.
    pub row: u64,
    /// The column this acceptor is in. Its column is a Phase-2 quorum.
    pub column: u64,
}

/// A count for the view. Every count here is a configuration size, so the
/// saturation is unreachable; it exists so no cast can truncate one.
fn as_u64(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

/// The structured form of `system`. Every number is a fact the configuration
/// itself carries; nothing here is a threshold the game computed.
#[must_use]
pub fn quorum_view(system: QuorumSystem) -> QuorumSystemView {
    match system {
        QuorumSystem::Majority => QuorumSystemView {
            kind: QuorumKindView::Majority,
            rows: None,
            cols: None,
        },
        QuorumSystem::Grid { rows, cols, .. } => QuorumSystemView {
            kind: QuorumKindView::Grid,
            rows: Some(as_u64(rows)),
            cols: Some(as_u64(cols)),
        },
    }
}

/// A chosen slot stranded above a hole in the contiguous prefix.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct GapView {
    /// The first slot missing from the prefix.
    pub hole: u64,
    /// The highest slot above it already known chosen.
    pub highest: u64,
}

/// The election clock.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct ElectionView {
    /// The timeout in ticks.
    pub timeout: u64,
    /// Ticks since the clock last reset, read off the core
    /// (`ColocatedNode::election_elapsed`): how far toward `timeout` it has
    /// run.
    pub elapsed: u64,
    /// Whether the timeout is the no-check-quorum sentinel a hand-stepped
    /// leader holds (see [`crate::paxos::world::NO_CHECK_QUORUM`]).
    pub held: bool,
}

/// One slot of a node's log.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SlotView {
    /// The slot number.
    pub slot: u64,
    /// The ballot the record was accepted at, as `round.node`.
    pub ballot: Option<String>,
    /// The command's plain text (see [`value_text`]) — no Rust quoting.
    pub value: String,
    /// Which control command it is (`noop`, `truncate`), or `None` for
    /// an opaque client entry.
    pub control: Option<String>,
    /// Whether this node knows the slot is chosen.
    pub chosen: bool,
    /// Whether this node has applied it.
    pub applied: bool,
}

/// Which tier a message's endpoint belongs to. Node ids and matchmaker ids are
/// **different identity spaces**, so a renderer must be told which one a number
/// names before it can draw the link.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartyView {
    /// A node of the acceptor pool.
    Node,
    /// A matchmaker of the registry tier.
    Matchmaker,
}

/// One message in flight.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MessageView {
    /// The id an action names.
    pub id: u64,
    /// The `Message` variant's name, e.g. `Prepare`.
    pub kind: String,
    /// The sender.
    pub from: u64,
    /// Which tier [`MessageView::from`] names.
    pub from_party: PartyView,
    /// The addressee.
    pub to: u64,
    /// Which tier [`MessageView::to`] names.
    pub to_party: PartyView,
    /// The ballot it carries, as `round.node`.
    pub ballot: Option<String>,
    /// The slot it names.
    pub slot: Option<u64>,
    /// The column an `Accept` (or the `Accepted` that answers it) was
    /// addressed to, when the sender runs a grid. Every full column is a
    /// Phase-2 quorum, and the column of a slot at a ballot is
    /// `(slot + round) % cols` (the worlds that draw columns run no proxy
    /// leader).
    pub column: Option<u64>,
    /// A one-line description for the wire list.
    pub summary: String,
    /// The render family: `prepare`, `promise`, `accept`, `accepted`, `nack`,
    /// `commit`, `heartbeat`, `catchup`, `read`,
    /// `match`, `gc`, `reconfigure`.
    pub phase: String,
    /// Whether this message **answers** one (a `Promise`, an `Accepted`, a
    /// `Nack`, an ack, a catch-up reply or a trim point) rather than asking
    /// something. The stage draws the two directions differently, and this is
    /// the fact it draws from — never the variant's name.
    pub reply: bool,
    /// The clock reading when it was queued.
    pub sent_at: u64,
}

/// A client and what it is waiting for.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClientView {
    /// The client's id.
    pub id: u64,
    /// Its writes.
    pub proposals: Vec<ProposalView>,
    /// Its reads.
    pub reads: Vec<ReadView>,
}

/// One client write.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProposalView {
    /// The client's sequence number.
    pub seq: u64,
    /// The command's text, exactly as the client wrote it — no Rust quoting.
    pub value: String,
    /// The node it was sent to.
    pub node: u64,
    /// The slot it was admitted at.
    pub slot: Option<u64>,
    /// Whether that node has applied it (the write is acknowledged).
    pub acked: bool,
    /// Whether the client may send this write again.
    ///
    /// Always true for a write, and that is a property of the protocol rather
    /// than of this write's state: a retry repeats the same
    /// `(client, sequence number, bytes)`, and the leader answers it from two
    /// ledgers in a fixed order — applied here (ack the slot it executed at),
    /// chosen or in flight at a slot (wait on **that** slot), never seen (take
    /// the next free slot). So a write that was acknowledged, one still
    /// waiting, and one whose answer was lost are all safe to ask for again,
    /// and none of them can be executed twice.
    pub retryable: bool,
}

/// One client read.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReadView {
    /// The correlation token.
    pub ctx: u64,
    /// The node it was sent to.
    pub node: u64,
    /// The index it was served at, once served.
    pub index: Option<u64>,
    /// Whether it has been served.
    pub served: bool,
    /// Always false: a read carries no identity the cluster remembers, so
    /// asking again is a **new** read at a new watermark, not a retry. The
    /// field is here so the frontend has one rule for every client operation.
    pub retryable: bool,
}

/// Where a matchmaker stands in the generation it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchmakerPhaseView {
    /// A fresh store: nothing has ever been written here.
    Fresh,
    /// Authoritative for no generation: a spare, or a proposed member whose
    /// decree has not been decided yet.
    Inactive,
    /// Serving matchmaking for its generation.
    Active,
    /// Frozen for its generation: it registers nothing more, it still votes in
    /// the successor decree, and it points late candidates at the successor.
    Stopped,
}

/// Why a registration was made: what a candidate believed, or what an operator
/// changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RegistrationKindView {
    /// A candidate registered the configuration it believed was in force.
    Belief,
    /// A leader registered an operator's explicit change.
    Reconfiguration,
}

/// One matchmaker set: which generation, and who is in it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchmakerSetView {
    /// The generation number. Generation 0 is the deployment's bootstrap set.
    pub generation: u64,
    /// The matchmakers in it, in id order.
    pub members: Vec<u64>,
}

/// One `ballot -> configuration` record in a matchmaker's registry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrationView {
    /// The ballot the configuration was registered under, as `round.node`.
    pub ballot: String,
    /// The acceptors of that configuration, in id order.
    pub members: Vec<u64>,
    /// Whether the record is a belief or a reconfiguration.
    pub kind: RegistrationKindView,
}

/// One matchmaker: a registry, never an acceptor.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MatchmakerView {
    /// The matchmaker's id.
    pub id: u64,
    /// False while it is crashed (its registry survives).
    pub alive: bool,
    /// The generation it holds.
    pub generation: u64,
    /// Where it stands in that generation.
    pub phase: MatchmakerPhaseView,
    /// The floor below which it has forgotten its registrations for good, as
    /// `round.node`.
    pub gc_watermark: String,
    /// Its registry, in ballot order.
    pub registrations: Vec<RegistrationView>,
    /// The chosen successor of its generation, once it has learned one.
    pub successor: Option<MatchmakerSetView>,
}

/// A candidate's open matchmaking phase: what it is registering, and how many
/// matchmakers still have to answer.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MatchmakingView {
    /// The ballot being registered, as `round.node`.
    pub ballot: String,
    /// The acceptor configuration this campaign intends to run the ballot
    /// with, in id order.
    pub config: Vec<u64>,
    /// Whether the campaign registers a belief or a reconfiguration.
    pub kind: RegistrationKindView,
    /// How many more matchmakers must answer before the quorum holds.
    pub remaining: usize,
}

/// A leader's garbage-collection floor, once a matchmaker quorum has made it
/// effective. `None` before that: nothing is retirable until the acks are in.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GcView {
    /// The floor a matchmaker quorum durably acked, as `round.node`.
    pub effective_watermark: String,
    /// The acceptors this floor released: they answer no future Phase 1.
    pub retirable: Vec<u64>,
}

/// Which step of a matchmaker-set handover a node is driving.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoverPhaseView {
    /// Freezing a quorum of the current generation.
    Stopping,
    /// Handing the reconstructed registry to every proposed member.
    Bootstrapping,
    /// Running the successor decree over the current generation.
    Deciding,
    /// Telling both generations which set was chosen.
    Publishing,
}

// ---- builders ---------------------------------------------------------------

impl SlotView {
    /// A slot of an accepted log.
    #[must_use]
    pub fn accepted(
        slot: Slot,
        ballot: Ballot,
        command: &Command,
        chosen: bool,
        applied: bool,
    ) -> Self {
        Self {
            slot: slot.0,
            ballot: Some(show_ballot(ballot)),
            value: value_text(command),
            control: control_kind(command),
            chosen,
            applied,
        }
    }

    /// A slot of an application's applied log.
    #[must_use]
    pub fn applied_entry(slot: Slot, command: &Command) -> Self {
        Self {
            slot: slot.0,
            ballot: None,
            value: value_text(command),
            control: control_kind(command),
            chosen: true,
            applied: true,
        }
    }
}

/// A matchmaker set, rendered.
#[must_use]
pub fn matchmaker_set_view(set: &paros_consensus::membership::MatchmakerSet) -> MatchmakerSetView {
    MatchmakerSetView {
        generation: set.generation.0,
        members: set.members().iter().map(|m| m.0).collect(),
    }
}

/// The [`RegistrationKindView`] for a core registration kind.
#[must_use]
pub fn registration_kind_view(
    kind: paros_consensus::matchmaker::RegistrationKind,
) -> RegistrationKindView {
    match kind {
        paros_consensus::matchmaker::RegistrationKind::Belief => RegistrationKindView::Belief,
        paros_consensus::matchmaker::RegistrationKind::Reconfiguration => {
            RegistrationKindView::Reconfiguration
        }
    }
}

/// One registry record, rendered.
#[must_use]
pub fn registration_view(
    ballot: Ballot,
    registration: &paros_consensus::matchmaker::Registration,
) -> RegistrationView {
    RegistrationView {
        ballot: show_ballot(ballot),
        members: registration.config.members().iter().map(|n| n.0).collect(),
        kind: registration_kind_view(registration.kind),
    }
}

/// The [`MatchmakerPhaseView`] for a core matchmaker phase.
#[must_use]
pub fn matchmaker_phase_view(
    phase: paros_consensus::matchmaker::MatchmakerPhase,
) -> MatchmakerPhaseView {
    match phase {
        paros_consensus::matchmaker::MatchmakerPhase::Fresh => MatchmakerPhaseView::Fresh,
        paros_consensus::matchmaker::MatchmakerPhase::Inactive => MatchmakerPhaseView::Inactive,
        paros_consensus::matchmaker::MatchmakerPhase::Active => MatchmakerPhaseView::Active,
        paros_consensus::matchmaker::MatchmakerPhase::Stopped => MatchmakerPhaseView::Stopped,
    }
}

/// The [`RoleView`] for a [`NodeRole`].
#[must_use]
pub fn show_role(role: NodeRole) -> RoleView {
    match role {
        NodeRole::Follower => RoleView::Follower,
        NodeRole::Candidate => RoleView::Candidate,
        NodeRole::Leader => RoleView::Leader,
    }
}

/// What [`message_view`] draws of a message: its kind, its render family,
/// its ballot, its slot and its summary line.
type Shape = (
    &'static str,
    &'static str,
    Option<paros_consensus::Ballot>,
    Option<paros_consensus::Slot>,
    String,
);

/// The shape of a Phase-1 or Phase-2 message; `None` for every other one.
fn phase_shape(message: &paros_consensus::Message) -> Option<Shape> {
    use paros_consensus::Message as M;
    Some(match message {
        M::Prepare {
            ballot, from_slot, ..
        } => (
            "Prepare",
            "prepare",
            Some(*ballot),
            Some(*from_slot),
            format!(
                "Prepare at {} for slots from {}",
                show_ballot(*ballot),
                from_slot.0
            ),
        ),
        M::Promise {
            ballot,
            from_slot,
            accepted,
            faulty,
            next_from_slot,
            ..
        } => (
            "Promise",
            "promise",
            Some(*ballot),
            Some(*from_slot),
            format!(
                "Promise {} from slot {}: {} accepted, {} faulty{}",
                show_ballot(*ballot),
                from_slot.0,
                accepted.len(),
                faulty.len(),
                next_from_slot.map_or(String::new(), |s| format!(", more from {}", s.0))
            ),
        ),
        M::Accept {
            ballot,
            slot,
            command,
            ..
        } => (
            "Accept",
            "accept",
            Some(*ballot),
            Some(*slot),
            format!(
                "Accept {} at {} for slot {}",
                show_command(command),
                show_ballot(*ballot),
                slot.0
            ),
        ),
        M::Accepted { ballot, slot, .. } => (
            "Accepted",
            "accepted",
            Some(*ballot),
            Some(*slot),
            format!("Accepted slot {} at {}", slot.0, show_ballot(*ballot)),
        ),
        M::Nack { ballot, slot, .. } => (
            "Nack",
            "nack",
            Some(*ballot),
            Some(*slot),
            format!("Nack {} at slot {}", show_ballot(*ballot), slot.0),
        ),
        M::Commit {
            ballot,
            slot,
            command,
            ..
        } => (
            "Commit",
            "commit",
            Some(*ballot),
            Some(*slot),
            format!(
                "Commit slot {} = {} at {}",
                slot.0,
                show_command(command),
                show_ballot(*ballot)
            ),
        ),
        _ => return None,
    })
}

/// The shape of a catch-up, heartbeat or read message.
fn other_shape(message: &paros_consensus::Message) -> Shape {
    use paros_consensus::Message as M;
    match message {
        M::CatchUpRequest { from_slot, .. } => (
            "CatchUpRequest",
            "catchup",
            None,
            Some(*from_slot),
            format!("Catch me up from slot {}", from_slot.0),
        ),
        M::CatchUpResponse { entries, .. } => (
            "CatchUpResponse",
            "catchup",
            None,
            entries.keys().next().copied(),
            format!("Catch-up: {} decided slot(s)", entries.len()),
        ),
        M::TrimmedTo { point, .. } => (
            "TrimmedTo",
            "catchup",
            None,
            Some(*point),
            format!("My log starts at slot {}", point.0),
        ),
        M::Heartbeat { ballot, commit, .. } => (
            "Heartbeat",
            "heartbeat",
            Some(*ballot),
            *commit,
            format!(
                "Heartbeat {}, commit {}",
                show_ballot(*ballot),
                commit.map_or_else(|| "nothing".to_string(), |s| s.0.to_string())
            ),
        ),
        M::HeartbeatAck { ballot, .. } => (
            "HeartbeatAck",
            "heartbeat",
            Some(*ballot),
            None,
            format!("HeartbeatAck {}", show_ballot(*ballot)),
        ),
        M::ProxyHeartbeatAck { ballot, .. } => (
            "ProxyHeartbeatAck",
            "heartbeat",
            Some(*ballot),
            None,
            format!("ProxyHeartbeatAck {}", show_ballot(*ballot)),
        ),
        M::ChosenWatermark { watermark, .. } => (
            "ChosenWatermark",
            "heartbeat",
            None,
            Some(*watermark),
            format!("ChosenWatermark below slot {}", watermark.0),
        ),
        M::PreRead { ctx, .. } => (
            "PreRead",
            "read",
            None,
            None,
            format!("PreRead ctx {ctx}: how high have you voted?"),
        ),
        M::PreReadAck { ctx, watermark, .. } => (
            "PreReadAck",
            "read",
            None,
            *watermark,
            format!(
                "PreReadAck ctx {ctx}: voted up to {}",
                watermark.map_or_else(|| "nothing".to_string(), |s| s.0.to_string())
            ),
        ),
        M::Read { ctxs, at, .. } => {
            let (index, text) = match at {
                ReadAt::Linearizable { index, .. } => (
                    *index,
                    format!("Read {}: serve at {}", ctxs_text(ctxs), read_index(*index)),
                ),
                ReadAt::AtLeast(index) => (
                    *index,
                    format!(
                        "Read {}: serve at least at {}",
                        ctxs_text(ctxs),
                        read_index(*index)
                    ),
                ),
                ReadAt::Basis => (None, "Read: which basis do you read on?".to_string()),
            };
            ("Read", "read", None, index, text)
        }
        M::ReadRefused { since, .. } => (
            "ReadRefused",
            "read",
            Some(*since),
            None,
            format!("ReadRefused: read on basis {}", show_ballot(*since)),
        ),
        _ => ("Other", "other", None, None, "a message".to_string()),
    }
}

/// The index of a `Read`, as `slot 4` or `the empty log`.
fn read_index(index: Option<paros_consensus::Slot>) -> String {
    index.map_or_else(|| "the empty log".to_string(), |s| format!("slot {}", s.0))
}

/// The tokens of a `Read`, as `#1, #2`.
fn ctxs_text(ctxs: &[u64]) -> String {
    ctxs.iter()
        .map(|ctx| format!("#{ctx}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Render one in-flight message.
///
/// `phase` is the render family the SVG stage colours by, and it is
/// deliberately coarser than the variant: `CatchUpRequest` and
/// `CatchUpResponse` are one family, and so is the `TrimmedTo` that answers a
/// catch-up below the floor.
#[must_use]
pub fn message_view(
    id: u64,
    from: u64,
    to: u64,
    sent_at: u64,
    message: &paros_consensus::Message,
    system: QuorumSystem,
) -> MessageView {
    use paros_consensus::Message as M;
    let (kind, phase, ballot, slot, summary) =
        phase_shape(message).unwrap_or_else(|| other_shape(message));
    // The column is a Phase-2 fact, so only the two Phase-2 messages carry
    // one, and only under a grid: `QuorumSystem::column_of` answers `None`
    // for every other system, which is exactly "the whole membership".
    let column = match message {
        M::Accept { slot, ballot, .. } | M::Accepted { slot, ballot, .. } => {
            system.column_of(slot.0.wrapping_add(ballot.round))
        }
        _ => None,
    };
    MessageView {
        id,
        kind: kind.to_string(),
        from,
        from_party: PartyView::Node,
        to,
        to_party: PartyView::Node,
        ballot: ballot.map(show_ballot),
        slot: slot.map(|s| s.0),
        column: column.map(as_u64),
        summary,
        phase: phase.to_string(),
        reply: is_reply(message),
        sent_at,
    }
}

/// Whether a message answers one. Stated over the variants rather than over
/// their names, so a renderer never has to guess from a string.
fn is_reply(message: &paros_consensus::Message) -> bool {
    use paros_consensus::Message as M;
    matches!(
        message,
        M::Promise { .. }
            | M::Accepted { .. }
            | M::Nack { .. }
            | M::HeartbeatAck { .. }
            | M::ProxyHeartbeatAck { .. }
            | M::CatchUpResponse { .. }
            | M::ChosenWatermark { .. }
            | M::TrimmedTo { .. }
            | M::PreReadAck { .. }
            | M::ReadRefused { .. }
    )
}
