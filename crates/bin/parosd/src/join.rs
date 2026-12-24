//! How a machine comes in the cell.

use std::fmt;
use std::net::SocketAddr;

use moonpool_rpc::RpcProviders;
use paros_client::{CallError, Calls};
use paros_control::cell::{MachineId, Plan};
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

/// The plan of the cell. A new machine takes it first: the plan is enough to
/// read the control journal, also when the cell has no controller.
///
/// # Errors
///
/// [`CallError`]
pub async fn plan<P: RpcProviders>(calls: &Calls<P>) -> Result<Plan, CallError> {
    let reply = calls.catalog(|at| at.plan(), &PlanRequest {}).await?;
    Plan::from_bytes(&reply.plan).ok_or(CallError::Version)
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
