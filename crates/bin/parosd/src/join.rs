//! How a machine comes in the cell.

use std::fmt;
use std::net::SocketAddr;

use moonpool_rpc::RpcProviders;
use paros_client::{CallError, Calls};
use paros_control::cell::{MachineId, Plan};
use paros_protocol::{RegisterRequest, Status};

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

/// Brings `machine` in the cell, and answers the plan of the cell. A machine
/// calls it at each start: the same machine gets the same answer.
///
/// # Errors
///
/// [`JoinError`]
pub async fn join<P: RpcProviders>(
    calls: &Calls<P>,
    machine: MachineId,
    socket: SocketAddr,
) -> Result<Plan, JoinError> {
    let request = RegisterRequest {
        machine: machine.0,
        socket: socket.to_string(),
    };
    let reply = calls.controller(|at| at.register(), &request).await;
    let reply = reply.map_err(|error| match error {
        CallError::Refused(Status::Moved) => JoinError::Moved,
        CallError::Refused(Status::Replaced) => JoinError::Replaced,
        error => JoinError::Call(error),
    })?;
    Plan::from_bytes(&reply.plan).ok_or(JoinError::Call(CallError::Version))
}
