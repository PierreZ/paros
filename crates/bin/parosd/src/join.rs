//! How a machine comes in the cell.

use std::fmt;
use std::net::SocketAddr;

use moonpool_rpc::RpcProviders;
use paros_client::{CallError, Calls};
use paros_control::cell::{Booking, Description, MachineId, Plan};
use paros_protocol::{PlanRequest, RegisterRequest, Status};

/// Why a machine is not in the cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinError {
    /// The machine registered at another address before.
    Moved,
    /// Another machine took the address of this one.
    Replaced,
    /// The call has no answer to use.
    Call(CallError),
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Moved => f.write_str("the machine registered at another address before"),
            Self::Replaced => f.write_str("another machine took the address of this one"),
            Self::Call(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for JoinError {}

/// What a machine knows of its cell from its disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Known {
    /// The plan of the cell.
    pub plan: Plan,
    /// The newest descriptions of the control journal and of the journal of the
    /// election.
    pub journals: [Description; 2],
}

/// What a machine of the cell knows. A new machine takes it first: it is
/// enough to read the control journal, also when the cell has no controller, or
/// when it lost each machine of the plan one after the other.
///
/// # Errors
///
/// [`CallError`]
pub async fn known<P: RpcProviders>(calls: &Calls<P>) -> Result<Known, CallError> {
    let reply = calls.catalog(|at| at.plan(), &PlanRequest {}).await?;
    let plan = Plan::from_bytes(&reply.plan).ok_or(CallError::Version)?;
    let read = |bytes: &[u8], first: &Booking| {
        let journal = Description::from_bytes(bytes)?;
        let booking = journal.booking();
        let is_same = (booking.tenant, booking.journal) == (first.tenant, first.journal);
        is_same.then_some(journal)
    };
    let journals = [
        read(&reply.control, plan.control()).ok_or(CallError::Version)?,
        read(&reply.election, plan.election()).ok_or(CallError::Version)?,
    ];
    Ok(Known { plan, journals })
}

/// The plan of the cell.
///
/// # Errors
///
/// [`CallError`]
pub async fn plan<P: RpcProviders>(calls: &Calls<P>) -> Result<Plan, CallError> {
    known(calls).await.map(|known| known.plan)
}

/// Registers `machine` in the cell. A machine calls it once it read that the
/// cell does not know its id, until it has an answer: the same machine gets
/// the same answer.
///
/// # Errors
///
/// [`JoinError`]
pub async fn register<P: RpcProviders>(
    calls: &Calls<P>,
    machine: MachineId,
    socket: SocketAddr,
) -> Result<(), JoinError> {
    let request = RegisterRequest {
        machine: machine.0,
        socket: socket.to_string(),
    };
    let reply = calls.controller(|at| at.register(), &request).await;
    reply.map(|_| ()).map_err(|error| match error {
        CallError::Refused(Status::Moved) => JoinError::Moved,
        CallError::Refused(Status::Replaced) => JoinError::Replaced,
        error => JoinError::Call(error),
    })
}
