//! When a node leaves the booking of its journal for good.
//!
//! Another machine has its seat ([`Seats::left`](super::placement::Seats::left)), so the
//! controllers of the journal replace the node when it is a member, although it works, and
//! then retire it ([`JournalConfig::leave_node`](paros_journal::config::JournalConfig::leave_node)).
//! A node retires only when no leader can need its votes, then or later: it is outside every
//! configuration in force, and the garbage collection of Matchmaker Paxos passed every older
//! one. Its machine reports that ([`TaskHealth::Retired`]).
//!
//! The fold cannot see a retirement, because the journal and its matchmakers hold it. So
//! the controller of the cell is the one that waits for the report. The fold refuses
//! the record only when the node still has its seat, or runs on another machine.
//!
//! A node whose store is lost never retires: it stays in the booking.

use super::command::Command;
use super::health::{Seen, TaskHealth, View};
use super::machine::Task;
use super::state::Cell;
use paros_journal::config::Role;

impl Cell {
    /// The record that takes out the first node that retired and whose seat another
    /// machine has, as `view` shows the machines. `None` when there is none.
    ///
    /// The controller writes one, then looks again.
    #[must_use]
    pub fn withdraw(&self, view: &View) -> Option<Command> {
        self.bookings().find_map(|booking| {
            let mut nodes = booking.nodes.all();
            let retired = nodes.find(|(id, on)| {
                let task = Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role: Role::Node(*id),
                };
                let report = view.machines().get(on).and_then(Seen::last);
                let health = report.and_then(|report| report.tasks.get(&task.name()));
                booking.nodes.left.contains(id) && health == Some(&TaskHealth::Retired)
            });
            retired.map(|(node, on)| Command::Withdraw {
                tenant: booking.tenant,
                journal: booking.journal,
                node,
                on,
            })
        })
    }
}
