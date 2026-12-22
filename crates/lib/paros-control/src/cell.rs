//! A cell: a group of machines that serves journals by name.
//!
//! The state of a cell is one paros journal, the **control journal**. One
//! machine at a time writes it, the **controller**; every machine folds it
//! into the same [`Cell`]:
//!
//! ```text
//! client -- create("orders") --> controller -- Command::Create --> control journal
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
//! - [`placement`]: which machines carry a new journal, [`Booking`].
//! - [`team`]: the copysets that the journals share.
//! - [`machine`]: what one machine must run, [`work`].
//! - [`description`]: how to reach a journal, and its configuration.
//! - [`plan`]: what a cell is formed from, [`Plan`].
//! - [`id`]: the names and the ids.
//!
//! Every type here is data. The example `examples/cell.rs` runs a cell on
//! a journal in memory.

mod bytes;
pub mod command;
pub mod description;
pub mod id;
pub mod machine;
pub mod placement;
pub mod plan;
pub mod state;
pub mod team;

pub use command::{Command, Done, Refusal};
pub use description::Description;
pub use id::{JournalName, MachineId, RequestId, Service};
pub use machine::{Manifest, Start, Task, Work, work};
pub use placement::{Booking, Seats};
pub use plan::{Plan, WriteLimits};
pub use state::{Cell, Creation, JournalEntry, Machine, Renewal};
