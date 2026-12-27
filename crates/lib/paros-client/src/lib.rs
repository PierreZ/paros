//! **paros-client**: the client of a parosd cell.
//!
//! - [`client`]: [`Client`], with the tenants of a cell, and [`Namespace`], with
//!   `create`, `list`, `describe`, `journal` and `open` for its journals.
//! - [`journal`]: [`Journal`], one open journal: it appends beside other
//!   programs, or claims the journal and writes alone, and reads.
//! - [`calls`]: [`Calls`], the calls of a cell, repeated until a machine
//!   answers.
//! - [`connect`](mod@connect): how a program reaches a cell.
//! - [`election`]: [`Election`], one leader among many candidates, on a
//!   journal with many writers.
//! - [`init`]: how [`Client::init`] forms a cell.
//! - [`known`](mod@known): the plan and the two journals of a cell, from any machine.
//! - [`forming`]: what a cell or a journal that is being formed declares to a simulation.
//! - [`universe`]: [`Universe`], the client of a namespace in any cell of a universe.
//! - [`variables`]: the environment variables of the programs of a cell.

pub mod calls;
pub mod client;
pub mod connect;
pub mod decided;
pub mod election;
mod follower;
pub mod forming;
pub mod init;
pub mod journal;
pub mod known;
pub mod load;
pub mod universe;
pub mod variables;

pub use calls::{CallError, Calls, Named, Patience, Who};
pub use client::{
    Client, ClientError, JournalHandle, JournalReceiver, ListedNamespace, ListedTenant, Namespace,
    rpc_config,
};
pub use connect::connect;
pub use election::{Election, Leader, Lease, Lost, Term, TermNumber};
pub use init::{Formed, InitError};
pub use journal::{Journal, JournalError, Receiving};
pub use paros_consensus::Value;
pub use paros_consensus::journal::{JournalId, JournalView, LeaderUuid, Seq};
pub use paros_control::cell::{
    BadId, CellId, Description, JournalName, MachineId, NamespaceName, NamespacePath, Owner,
    RequestId, TenantId, TenantName, UniverseId, WriteLimits,
};
pub use universe::Universe;
