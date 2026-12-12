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
//! A node also runs the handover of the matchmaker set when an operator
//! asks for one, or when it meets a set that a handover stopped and did
//! not finish. The handover keeps one value on a storage of its own: the
//! round of its decree ([`HandoverRound`]).
//!
//! A role holds its inputs while a batch is in flight: the loop takes the
//! next input only once the batch is durable and sent (the flight rule
//! of the journal plan). So a promise or a vote never leaves before
//! the storage holds it, and the core never sees an input while a batch is
//! open.
//!
//! [`JournalConfig::tasks`]: crate::config::JournalConfig::tasks

mod matchmaker;
mod node;

pub use matchmaker::run_matchmaker;
pub use node::run_node;

/// The durable state of the handover of the matchmaker set at one node:
/// the last round of its decree (`MatchmakerReconfigurer`). A node keeps
/// it in a storage of its own, `Storage<Image = HandoverRound, Write =
/// HandoverRound>`: a fresh storage reads round 0, and each write replaces
/// the round. A node writes a round before any request of that round
/// leaves, so a node that restarts never opens the decree at a round that
/// it used before (`specs/tla/decree-restart/`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HandoverRound(pub u64);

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
