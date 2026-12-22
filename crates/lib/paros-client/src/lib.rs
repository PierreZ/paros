//! **paros-client**: the client of a parosd cell.
//!
//! - [`client`]: [`Client`], with the tenants of a cell, and [`Tenant`], with
//!   `create`, `list`, `describe` and `open` for its journals.
//! - [`calls`]: [`Calls`], the calls of a cell, repeated until a machine
//!   answers.
//! - [`election`]: [`Election`], one leader among many candidates, on a
//!   journal with many writers.

pub mod calls;
pub mod client;
pub mod election;

pub use calls::{CallError, Calls, Patience};
pub use client::{Client, ClientError, JournalHandle, JournalReceiver, Tenant, rpc_config};
pub use election::{Election, Leader, Lease, Lost, Term, TermNumber};
pub use paros_consensus::journal::JournalId;
pub use paros_control::cell::{
    Description, JournalName, MachineId, RequestId, TenantId, TenantName, WriteLimits,
};
