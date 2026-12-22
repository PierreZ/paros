//! The commands of a cell: the records of the control journal.
//!
//! Only the controller writes one. The fold judges each command again
//! where it lands, and refuses it as data: a record of the control journal
//! is never a reason to stop a machine.

use std::fmt;
use std::net::SocketAddr;

use paros_consensus::journal::{JournalId, Seq};

use super::bytes::{Reader, Writer};
use super::id::{JournalName, MachineId, RequestId, TenantId, TenantName};
use super::placement::{Booking, Fault};

/// A command of the cell.
#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// The tenant `name` is born with the id that the controller drew. Safe
    /// to repeat under the same `request`.
    CreateTenant {
        /// The name of the tenant.
        name: TenantName,
        /// The request of the client.
        request: RequestId,
        /// The id. The fold refuses one that the cell used before.
        tenant: TenantId,
    },
    /// The journal `name` is born in the tenant of `booking`, on its
    /// machines. Safe to repeat under the same `request`.
    ///
    /// The controller draws the id of the journal and places it, and the
    /// record carries the result: a later version may place in another way, and the fold of
    /// an old record stays the same.
    Create {
        /// The name of the journal in its tenant.
        name: JournalName,
        /// The request of the client.
        request: RequestId,
        /// The tenant, the ids of the journal and the machines that carry it.
        booking: Booking,
    },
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
    /// The journal exists. A repeat gets the same answer.
    Created(Created<JournalId>),
}

/// Why a command changed nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Another request already created a tenant, or a journal of the same
    /// tenant, with this name.
    NameTaken,
    /// The cell has no such tenant.
    UnknownTenant,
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
    /// The machine in service at the address is not the one that the record
    /// replaces: another record landed before. Look at the cell again.
    Stale,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NameTaken => f.write_str("another request took this name"),
            Self::UnknownTenant => f.write_str("the cell has no such tenant"),
            Self::UsedId => f.write_str("the id is not new"),
            Self::TooFewMachines => f.write_str("too few machines answer to carry a journal"),
            Self::BadBooking(fault) => write!(f, "the booking does not fit the cell: {fault}"),
            Self::UnknownMachine(machine) => write!(f, "the cell does not know {machine}"),
            Self::Moved => f.write_str("the machine registered at another address before"),
            Self::Replaced => f.write_str("another machine took the address of this one"),
            Self::Stale => f.write_str("another machine took the address before this record"),
        }
    }
}

impl std::error::Error for Refusal {}

const REGISTER: u8 = 1;
const CREATE: u8 = 2;
const CREATE_TENANT: u8 = 3;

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
                out.machine(*replaces);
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
            Self::Create {
                name,
                request,
                booking,
            } => {
                out.u8(CREATE);
                out.text(name.as_str());
                out.u128(request.0);
                out.booking(booking);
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
                replaces: if input.flag()? {
                    Some(MachineId(input.u64()?))
                } else {
                    None
                },
            },
            CREATE_TENANT => Self::CreateTenant {
                name: TenantName::new(input.text()?)?,
                request: RequestId(input.u128()?),
                tenant: TenantId(input.u64()?),
            },
            CREATE => Self::Create {
                name: JournalName::new(input.text()?)?,
                request: RequestId(input.u128()?),
                booking: input.booking()?,
            },
            _ => return None,
        };
        input.end()?;
        Some(command)
    }
}
