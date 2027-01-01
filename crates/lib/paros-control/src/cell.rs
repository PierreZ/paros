//! A cell: a group of machines that serves journals by name. The names are
//! those of a namespace of a tenant: two namespaces can both have a journal `orders`.
//!
//! The state of a cell is one paros journal, the **control journal**. One
//! machine at a time writes it, the **controller**; every machine folds it
//! into the same [`Cell`]:
//!
//! ```text
//! client -- create("acme/default", "orders") --> controller -- Command::Create --> control journal
//!                                                                    |
//!            every machine reads the control journal  <--------------+
//!            and starts what the fold books on it (work)
//! ```
//!
//! Nobody sends an order to a machine. A machine compares the fold with
//! its own [`Manifest`] and starts what it does not run yet.
//!
//! - [`command`]: what the controller writes, and the answers.
//! - [`state`]: the fold, [`Cell`].
//! - [`tenant`]: the namespaces of a tenant and their journals, [`Tenant`].
//! - [`placement`]: which machines carry a new journal, [`Booking`].
//! - [`shape`]: the quorum system of a journal and the count of each role,
//!   [`Shape`].
//! - [`team`]: the copysets that the journals share.
//! - [`machine`]: what one machine keeps on its disk and what it must run,
//!   [`work`] and [`lost`].
//! - [`description`]: how to reach a journal, and its configuration.
//! - [`health`]: which machines answer, [`View`].
//! - [`load`]: how busy a machine is, [`Load`].
//! - [`replace`]: where the tasks of a silent machine go, [`Cell::replace`].
//! - [`withdraw`]: when a node leaves its journal for good, [`Cell::withdraw`].
//! - [`balance`]: which task goes to another machine so that the machines carry the
//!   same, [`Balancer`](balance::Balancer).
//! - [`reign`]: when the controller may write, [`Reign`].
//! - [`plan`]: what a cell is formed from, [`Plan`].
//! - [`id`]: the names and the ids.
//!
//! Every type here is data. The example `examples/cell.rs` runs a cell on
//! a journal in memory.

pub mod balance;
pub(crate) mod bytes;
pub mod command;
pub mod description;
pub mod health;
pub mod id;
mod index;
pub mod load;
pub mod machine;
pub mod placement;
pub mod plan;
pub mod reign;
pub mod replace;
pub mod shape;
pub mod state;
pub mod team;
pub mod tenant;
#[cfg(test)]
mod tests;
pub mod withdraw;

pub use command::{Command, Created, Done, Move, Refusal};
pub use description::Description;
pub use health::{Decided, Health, Report, View};
pub use id::{
    BadId, CellId, JournalName, MachineId, NamespaceName, NamespacePath, RequestId, TenantId,
    TenantName, UniverseId,
};
pub use load::{Load, Room};
pub use machine::{Entry, Manifest, News, Open, Start, Task, Work, lost, open, stops, work};
pub use placement::{Booking, Seats};
pub use plan::{CellIds, Plan, WriteLimits};
pub use reign::{Answer, Reign, Step, Turn};
pub use shape::{IndexRole, IndexSeat, Shape};
pub use state::{Cell, Creation, Machine, Missing};
pub use tenant::{Birth, JournalEntry, Namespace, Owner, Tenant};
