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
//! A journal controller ([`run_controller`]) is one more task that a
//! program may run: it asks each node and each matchmaker for its
//! feedback, and replaces a node that stays silent with a spare.
//!
//! A node also runs the handover of the matchmaker set when an operator or
//! a journal controller orders one, toward the target of the order. The
//! handover keeps nothing on disk: each run draws a new run id, which its
//! decree ballots carry, so a restart never reuses a decree ballot
//! (`specs/tla/decree-restart/`, `Bind = "run"`). A node never finishes a
//! stopped set on its own: the controller orders the finish toward its own
//! target.
//!
//! A role holds its inputs while a batch is in flight: the loop takes the
//! next input only once the batch is durable and sent (the flight rule
//! of the journal plan). So a promise or a vote never leaves before
//! the storage holds it, and the core never sees an input while a batch is
//! open.
//!
//! [`JournalConfig::tasks`]: crate::config::JournalConfig::tasks

mod controller;
mod matchmaker;
mod node;

pub use controller::run_controller;
pub use matchmaker::run_matchmaker;
pub use node::run_node;
pub use paros_controller::Policy;


use std::io;

use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;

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
    /// The storage of the node holds no identity mark: it was wiped, or
    /// never formatted. The node does not run under this id again: it
    /// forgot what it promised and voted. The program gives the machine a
    /// new id.
    Blank(NodeId),
    /// The storage of node `id` of journal `journal` holds the identity
    /// mark of node `holds` of journal `of`: the program gave a node the
    /// storage of another.
    NotItsStorage {
        /// The node that the program runs.
        id: NodeId,
        /// The journal of the node that the program runs.
        journal: JournalId,
        /// The node whose mark the storage holds.
        holds: NodeId,
        /// The journal of that mark.
        of: JournalId,
    },
}

impl std::fmt::Display for TaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TaskError::Storage(error) => write!(f, "the storage failed: {error}"),
            TaskError::Network(error) => write!(f, "the network stopped: {error}"),
            TaskError::NotInJournal(role) => write!(f, "{role:?} is not a task of the journal"),
            TaskError::Blank(id) => write!(
                f,
                "the storage of node {id} holds no identity mark: it was wiped or never formatted"
            ),
            TaskError::NotItsStorage {
                id,
                journal,
                holds,
                of,
            } => write!(
                f,
                "node {id} of journal {journal:?} was given the storage of node {holds} of journal {of:?}"
            ),
        }
    }
}

impl std::error::Error for TaskError {}
