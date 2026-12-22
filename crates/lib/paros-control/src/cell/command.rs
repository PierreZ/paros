//! The commands of a cell: the records of the control journal.
//!
//! Only the controller writes one. The fold judges each command again
//! where it lands, and refuses it as data: a record of the control journal
//! is never a reason to stop a machine.

use std::fmt;
use std::net::SocketAddr;

use paros_consensus::journal::JournalId;

use super::bytes::{Reader, Writer};
use super::id::{JournalName, MachineId, RequestId, Service};
use super::placement::{Booking, Fault};

/// A command of the cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// A machine joins the cell at `socket`. Safe to repeat.
    Register {
        /// The id of the machine.
        machine: MachineId,
        /// The address of its one network runtime.
        socket: SocketAddr,
    },
    /// The journal `name` is born on the machines of `booking`. Safe to
    /// repeat under the same `request`.
    ///
    /// The controller places the journal, and the record carries the
    /// result: a later version may place in another way, and the fold of
    /// an old record stays the same.
    Create {
        /// The name of the journal.
        name: JournalName,
        /// The request of the client.
        request: RequestId,
        /// The ids of the journal and the machines that carry it.
        booking: Booking,
    },
    /// The controller is alive and answers at `service`. It writes one as
    /// its first record, then one at a fixed interval.
    Renew {
        /// The machine that the controller runs on.
        machine: MachineId,
        /// Where the controller answers calls.
        service: Service,
    },
}

/// What a command did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Done {
    /// The machine is in the cell.
    Registered,
    /// The journal exists, with this id. A repeat gets the same id.
    Created(JournalId),
    /// The cell knows where its controller answers.
    Renewed,
}

/// Why a command changed nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Another request already created a journal with this name.
    NameTaken,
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
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NameTaken => f.write_str("another request created a journal with this name"),
            Self::BadBooking(fault) => write!(f, "the booking does not fit the cell: {fault}"),
            Self::UnknownMachine(machine) => write!(f, "the cell does not know {machine}"),
            Self::Moved => f.write_str("the machine registered at another address before"),
            Self::Replaced => f.write_str("another machine took the address of this one"),
        }
    }
}

impl std::error::Error for Refusal {}

const REGISTER: u8 = 1;
const CREATE: u8 = 2;
const RENEW: u8 = 3;

impl Command {
    /// The bytes of the command in a record.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        match self {
            Self::Register { machine, socket } => {
                out.u8(REGISTER);
                out.u64(machine.0);
                out.socket(*socket);
            }
            Self::Create {
                name,
                request,
                booking,
            } => {
                out.u8(CREATE);
                out.name(name);
                out.u128(request.0);
                out.booking(booking);
            }
            Self::Renew { machine, service } => {
                out.u8(RENEW);
                out.u64(machine.0);
                out.bytes(&service.0);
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
            },
            CREATE => Self::Create {
                name: input.name()?,
                request: RequestId(input.u128()?),
                booking: input.booking()?,
            },
            RENEW => Self::Renew {
                machine: MachineId(input.u64()?),
                service: Service(input.bytes()?.to_vec()),
            },
            _ => return None,
        };
        input.end()?;
        Some(command)
    }
}
