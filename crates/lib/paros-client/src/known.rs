//! What the machines of a cell know of it from their disks. It needs no
//! controller.

use moonpool_rpc::RpcProviders;
use paros_control::cell::{Booking, Description, Plan};
use paros_protocol::PlanRequest;

use crate::calls::{CallError, Calls};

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
    let reply = calls
        .catalog(|at| at.plan(), &PlanRequest::default())
        .await?;
    let plan = Plan::from_bytes(&reply.plan).ok_or(CallError::Version)?;
    if calls.cell() != Some(plan.cell()) {
        return Err(CallError::Version);
    }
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
