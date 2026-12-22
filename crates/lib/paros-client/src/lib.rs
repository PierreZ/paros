//! **paros-client**: the client of a parosd cell.
//!
//! - [`client`]: [`Client`], with `create`, `list`, `describe` and `open`.
//! - [`calls`]: [`Calls`], the calls of a cell, repeated until a machine
//!   answers.

pub mod calls;
pub mod client;

pub use calls::{CallError, Calls, Patience};
pub use client::{Client, ClientError, JournalHandle, JournalReceiver, rpc_config};
pub use paros_consensus::journal::JournalId;
pub use paros_control::cell::{Description, JournalName, MachineId, RequestId, WriteLimits};
