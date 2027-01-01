//! The commands of a cell: the records of the control journal.
//!
//! Only the controller writes one. The fold judges each command again
//! where it lands, and refuses it as data: a command is never a reason to stop
//! a machine. A record that holds no command that this version reads is one
//! (`READS_ALL` of [`Cell`](super::Cell)).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, Seq};
use paros_consensus::membership::MatchmakerId;

use super::bytes::{Reader, Writer};
use super::id::{JournalName, MachineId, NamespaceName, RequestId, TenantId, TenantName};
use super::machine::{read_role, write_role};
use super::placement::{Booking, Fault};
use super::plan::WriteLimits;
use super::shape::IndexSeat;
use paros_journal::config::Role;

/// A command of the cell.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "a command lives for one write or one fold, never in a collection"
)]
pub enum Command {
    /// A machine joins the cell at `socket`. Safe to repeat. The controller
    /// builds it with [`Cell::join`](super::Cell::join).
    Register {
        /// The id of the machine.
        machine: MachineId,
        /// The address of its one network runtime.
        socket: SocketAddr,
        /// The machine in service at `socket` when the controller wrote the
        /// record. The new machine takes its place. The fold refuses the
        /// record when another one is there, so a late record never puts a
        /// newer machine out of service.
        replaces: Option<MachineId>,
    },
    /// The tenant `name` is born with the id that the controller drew, and
    /// with the namespace `default`. Safe to repeat under the same `request`.
    CreateTenant {
        /// The name of the tenant.
        name: TenantName,
        /// The request of the client.
        request: RequestId,
        /// The id. The fold refuses one that the cell used before.
        tenant: TenantId,
    },
    /// The namespace `name` is born in `tenant`. Safe to repeat under the same
    /// `request`.
    CreateNamespace {
        /// The name of the namespace in its tenant.
        name: NamespaceName,
        /// The request of the client.
        request: RequestId,
        /// The tenant.
        tenant: TenantId,
    },
    /// The journal `name` is born in `namespace` of the tenant of `booking`, on
    /// its machines. Safe to repeat under the same `request`.
    ///
    /// The controller draws the id of the journal and places it, and the
    /// record carries the result: a later version may place in another way, and the fold of
    /// an old record stays the same.
    Create {
        /// The namespace of the journal.
        namespace: NamespaceName,
        /// The name of the journal in its namespace.
        name: JournalName,
        /// The request of the client.
        request: RequestId,
        /// The tenant, the ids of the journal and the machines that carry it.
        booking: Booking,
    },
    /// The machine `on` takes the seats of the lost machine that it replaced,
    /// in one journal. The controller builds it with
    /// [`Cell::seat`](super::Cell::seat).
    ///
    /// The new node and the new matchmaker are spares: the controllers of the
    /// journal move it onto them. A task with an index is the same task as
    /// before, at the same address.
    Seat {
        /// The tenant of the journal.
        tenant: TenantId,
        /// The journal.
        journal: JournalId,
        /// The machine that takes the seats.
        on: MachineId,
        /// The id of its node, if it takes the seat of a node.
        node: Option<NodeId>,
        /// The id of its matchmaker, if it takes the seat of one.
        matchmaker: Option<MatchmakerId>,
        /// The id of its controller, if it takes the seat of one.
        controller: Option<NodeId>,
        /// The tasks with an index that it takes.
        places: BTreeSet<IndexSeat>,
    },
    /// Other machines take the seats of silent machines: one [`Move`] for each
    /// journal and each silent machine. The fold takes all of them or none. The
    /// controller builds it with [`Cell::replace`](super::Cell::replace).
    Replace {
        /// The moves, in the order of the fold. A move sees the cell after the ones
        /// before it.
        moves: Vec<Move>,
    },
    /// A node or a matchmaker that another machine replaced leaves the booking of its
    /// journal: its machine stops it and deletes its store. The controller builds it
    /// with [`Cell::withdraw`](super::Cell::withdraw), once the machine said that the
    /// task retired: no leader needs the votes of the node, and no matchmaker set needs
    /// the store of the matchmaker, then or later.
    Withdraw {
        /// The tenant of the journal.
        tenant: TenantId,
        /// The journal.
        journal: JournalId,
        /// The node or the matchmaker. The fold refuses the record when no other
        /// machine has its seat. The bytes hold no other role.
        role: Role,
        /// The machine that runs it. The fold refuses the record when it is another one.
        on: MachineId,
    },
    /// Machines that answer give helpers to other ones, so that all carry the same. The
    /// fold takes all of the moves or none. It refuses a move of a task that keeps
    /// something on disk. The controller builds it with
    /// [`Cell::balance`](super::Cell::balance).
    ///
    /// It is not [`Command::Replace`]: that record says that a machine is silent.
    Balance {
        /// The moves, in the order of the fold.
        moves: Vec<Move>,
    },
}

/// Other machines take the seats of the machine `from`, in one journal. `from` stops the
/// tasks with no vote when it reads the record. In a [`Command::Replace`] it does not
/// answer, and reads the record when it comes back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Move {
    /// The tenant of the journal.
    pub tenant: TenantId,
    /// The journal.
    pub journal: JournalId,
    /// The machine that has the tasks. The fold refuses the record when another one
    /// has them by then.
    pub from: MachineId,
    /// The new machine of each task with an index that moves.
    pub places: BTreeMap<IndexSeat, MachineId>,
    /// The spare node that takes the seat of the node of `from`, with a new id, and
    /// its machine.
    pub node: Option<(NodeId, MachineId)>,
    /// The same for a matchmaker.
    pub matchmaker: Option<(MatchmakerId, MachineId)>,
    /// The controller that takes the place of the one of `from`, with a new id, and
    /// its machine.
    pub controller: Option<(NodeId, MachineId)>,
}

impl From<Move> for Command {
    /// The [`Command::Replace`] of one move alone.
    fn from(one: Move) -> Self {
        Self::Replace { moves: vec![one] }
    }
}

/// Something that a record created.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Created<I> {
    /// Its id.
    pub id: I,
    /// The position of the record. A copy of the cell that read it knows
    /// what was created.
    pub at: Seq,
}

/// What a command did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Done {
    /// The machine is in the cell.
    Registered,
    /// The tenant exists. A repeat gets the same answer.
    CreatedTenant(Created<TenantId>),
    /// The namespace exists. It has no id of its own. A repeat gets the same
    /// answer.
    CreatedNamespace(Created<()>),
    /// The journal exists. A repeat gets the same answer.
    Created(Created<JournalId>),
    /// The machine has the seats.
    Seated,
    /// The seats have their new machines.
    Moved,
    /// The node is out of the booking.
    Withdrawn,
}

/// Why a command changed nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Another request already created a tenant, a namespace of the same tenant
    /// or a journal of the same namespace, with this name.
    NameTaken,
    /// The name is for Paros alone ([`TenantName::is_reserved`]).
    ReservedName,
    /// The tenant belongs to Paros: a person creates nothing in it.
    OfParos,
    /// The cell has no such tenant.
    UnknownTenant,
    /// The tenant has no such namespace.
    UnknownNamespace,
    /// The namespace has no such journal.
    UnknownJournal,
    /// The id of the new tenant or journal is not new, or is zero: draw
    /// another one.
    UsedId,
    /// Fewer machines answer than a journal has members.
    TooFewMachines,
    /// The booking does not fit the cell.
    BadBooking(Fault),
    /// The cell does not know this machine.
    UnknownMachine(MachineId),
    /// The machine registered at another address before. The address of a
    /// machine never changes.
    Moved,
    /// Another machine registered at the same address later: the machine
    /// lost its disk, and never comes back.
    Replaced,
    /// The machine in service at the address, or the one that has the task, is not
    /// the one that the record replaces: another record landed before. Look at the
    /// cell again.
    Stale,
    /// A [`Command::Balance`] moves a task that keeps something on disk.
    HasAStore,
    /// The machine misses no such seat: it has one already, or no lost
    /// machine had one at its address.
    Seated,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReservedName => f.write_str("the name is for paros alone"),
            Self::OfParos => f.write_str("the tenant belongs to paros"),
            Self::NameTaken => f.write_str("another request took this name"),
            Self::UnknownTenant => f.write_str("the cell has no such tenant"),
            Self::UnknownJournal => f.write_str("the namespace has no such journal"),
            Self::UnknownNamespace => f.write_str("the tenant has no such namespace"),
            Self::UsedId => f.write_str("the id is not new"),
            Self::TooFewMachines => f.write_str("too few machines answer to carry a journal"),
            Self::BadBooking(fault) => write!(f, "the booking does not fit the cell: {fault}"),
            Self::UnknownMachine(machine) => write!(f, "the cell does not know {machine}"),
            Self::Moved => f.write_str("the machine registered at another address before"),
            Self::Replaced => f.write_str("another machine took the address of this one"),
            Self::Stale => f.write_str("another machine took the place before this record"),
            Self::HasAStore => f.write_str("the task keeps something on disk"),
            Self::Seated => f.write_str("the machine misses no such seat"),
        }
    }
}

impl std::error::Error for Refusal {}

const REGISTER: u8 = 1;
const CREATE: u8 = 2;
const CREATE_TENANT: u8 = 3;
const SEAT: u8 = 4;
const CREATE_NAMESPACE: u8 = 5;
const REPLACE: u8 = 6;
const WITHDRAW: u8 = 7;
const BALANCE: u8 = 8;

impl Command {
    /// The bytes of the command in a record.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        match self {
            Self::Register {
                machine,
                socket,
                replaces,
            } => {
                out.u8(REGISTER);
                out.u64(machine.0);
                out.socket(*socket);
                out.optional(replaces.map(|one| one.0));
            }
            Self::CreateTenant {
                name,
                request,
                tenant,
            } => {
                out.u8(CREATE_TENANT);
                out.text(name.as_str());
                out.u128(request.0);
                out.u64(tenant.0);
            }
            Self::CreateNamespace {
                name,
                request,
                tenant,
            } => {
                out.u8(CREATE_NAMESPACE);
                out.text(name.as_str());
                out.u128(request.0);
                out.u64(tenant.0);
            }
            Self::Create {
                namespace,
                name,
                request,
                booking,
            } => {
                out.u8(CREATE);
                out.text(namespace.as_str());
                out.text(name.as_str());
                out.u128(request.0);
                out.booking(booking);
            }
            Self::Seat {
                tenant,
                journal,
                on,
                node,
                matchmaker,
                controller,
                places,
            } => {
                out.u8(SEAT);
                out.u64(tenant.0);
                out.u64(journal.0);
                out.u64(on.0);
                out.optional(node.map(|id| id.0));
                out.optional(matchmaker.map(|id| id.0));
                out.optional(controller.map(|id| id.0));
                out.index_seats(places);
            }
            Self::Replace { moves } => {
                out.u8(REPLACE);
                write_moves(&mut out, moves);
            }
            Self::Balance { moves } => {
                out.u8(BALANCE);
                write_moves(&mut out, moves);
            }
            Self::Withdraw {
                tenant,
                journal,
                role,
                on,
            } => {
                out.u8(WITHDRAW);
                out.u64(tenant.0);
                out.u64(journal.0);
                write_role(&mut out, *role);
                out.u64(on.0);
            }
        }
        out.finish()
    }

    /// The command in `bytes`, or `None` when they hold no command.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let command = match input.u8()? {
            REGISTER => Self::Register {
                machine: MachineId(input.u64()?),
                socket: input.socket()?,
                replaces: input.optional(MachineId)?,
            },
            CREATE_TENANT => Self::CreateTenant {
                name: TenantName::new(input.text()?)?,
                request: RequestId(input.u128()?),
                tenant: TenantId(input.u64()?),
            },
            CREATE_NAMESPACE => Self::CreateNamespace {
                name: NamespaceName::new(input.text()?)?,
                request: RequestId(input.u128()?),
                tenant: TenantId(input.u64()?),
            },
            CREATE => Self::Create {
                namespace: NamespaceName::new(input.text()?)?,
                name: JournalName::new(input.text()?)?,
                request: RequestId(input.u128()?),
                booking: input.booking()?,
            },
            SEAT => Self::Seat {
                tenant: TenantId(input.u64()?),
                journal: JournalId(input.u64()?),
                on: MachineId(input.u64()?),
                node: input.optional(NodeId)?,
                matchmaker: input.optional(MatchmakerId)?,
                controller: input.optional(NodeId)?,
                places: input.index_seats()?,
            },
            REPLACE => Self::Replace {
                moves: read_moves(&mut input)?,
            },
            BALANCE => Self::Balance {
                moves: read_moves(&mut input)?,
            },
            WITHDRAW => Self::Withdraw {
                tenant: TenantId(input.u64()?),
                journal: JournalId(input.u64()?),
                role: read_role(&mut input)
                    .filter(|role| matches!(role, Role::Node(_) | Role::Matchmaker(_)))?,
                on: MachineId(input.u64()?),
            },
            _ => return None,
        };
        input.end()?;
        Some(command)
    }
}

/// The room of one record for moves: a write above the limits of the cell never lands. The
/// controller writes the moves that do not fit in the next record.
pub(super) struct Room(usize);

impl Room {
    /// What a record holds beside its moves: the tag, the count, and the header of a record
    /// of the state machine.
    const HEADER: usize = 64;

    /// The room of a new record in a cell with `limits`.
    pub(super) fn new(limits: WriteLimits) -> Self {
        Self(limits.tunables().write_bytes.saturating_sub(Self::HEADER))
    }

    /// Takes the room of `one`. `false` when it does not fit.
    pub(super) fn takes(&mut self, one: &Move) -> bool {
        let mut out = Writer::new();
        write_move(&mut out, one);
        let left = self.0.checked_sub(out.finish().len());
        self.0 = left.unwrap_or(0);
        left.is_some()
    }
}

fn write_move(out: &mut Writer, one: &Move) {
    out.u64(one.tenant.0);
    out.u64(one.journal.0);
    out.u64(one.from.0);
    out.new_places(&one.places);
    out.seat(one.node);
    out.seat(one.matchmaker);
    out.seat(one.controller);
}

fn write_moves(out: &mut Writer, moves: &[Move]) {
    out.count(moves.len());
    for one in moves {
        write_move(out, one);
    }
}

fn read_moves(input: &mut Reader<'_>) -> Option<Vec<Move>> {
    input.list(|input| {
        Some(Move {
            tenant: TenantId(input.u64()?),
            journal: JournalId(input.u64()?),
            from: MachineId(input.u64()?),
            places: input.new_places()?,
            node: input.seat()?,
            matchmaker: input.seat()?,
            controller: input.seat()?,
        })
    })
}
