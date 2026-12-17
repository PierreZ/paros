//! A **journal**: the identifiers that name one, the command it decides into
//! a slot, and the state machine that judges each
//! command at apply.

pub mod command;
pub mod ids;
pub mod state;

pub use command::{Command, Control, Entry, Op, Request, command_fingerprint};
pub use ids::{ClientAddress, ClientId, JournalId, LeaderUuid, RequestId, Seq};
pub use state::{JournalState, JournalView, Outcome, WriterMode};
