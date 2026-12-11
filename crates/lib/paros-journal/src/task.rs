//! The tasks of a journal: one plain loop for each kind of role.
//!
//! A program runs each task of [`JournalConfig::tasks`] once, with its own
//! storage and network, and runs it again from the same storage after a
//! restart. Each loop has the same shape:
//!
//! 1. take one input: a packet from the network, or a beat of the clock;
//! 2. step the role of paros-consensus with it;
//! 3. write the batch of the role to the storage, and wait until it is
//!    durable;
//! 4. then send the messages of the batch, and answer the calls that it
//!    decides.
//!
//! A role holds its inputs while a batch is in flight: the loop takes the
//! next input only once the batch is durable and sent (plan of stage 1,
//! decision 5 of the morning). So a promise or a vote never leaves before
//! the storage holds it, and the core never sees an input while a batch is
//! open.
//!
//! [`JournalConfig::tasks`]: crate::config::JournalConfig::tasks

mod matchmaker;
mod node;

pub use matchmaker::run_matchmaker;
pub use node::run_node;

use std::io;

use crate::config::Role;

/// Why a task stopped.
#[derive(Debug)]
pub enum TaskError {
    /// The storage failed: the task does not know what it holds.
    Storage(io::Error),
    /// The network of the task stopped.
    Network(io::Error),
    /// The journal has no such task.
    NotInJournal(Role),
}

impl std::fmt::Display for TaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TaskError::Storage(error) => write!(f, "the storage failed: {error}"),
            TaskError::Network(error) => write!(f, "the network stopped: {error}"),
            TaskError::NotInJournal(role) => write!(f, "{role:?} is not a task of the journal"),
        }
    }
}

impl std::error::Error for TaskError {}
