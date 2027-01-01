//! When a node or a matchmaker leaves the booking of its journal for good.
//!
//! Another machine has its seat ([`Seats::left`](super::placement::Seats::left)), so the
//! controllers of the journal replace it when it is a member, although it works, and then
//! let it go ([`JournalConfig::leave_node`](paros_journal::config::JournalConfig::leave_node),
//! [`JournalConfig::leave_matchmaker`](paros_journal::config::JournalConfig::leave_matchmaker)).
//!
//! - A node retires only when no leader can need its votes, then or later: it is outside
//!   every configuration in force, and the garbage collection of Matchmaker Paxos passed
//!   every older one.
//! - A matchmaker ends only when no matchmaker set can need its store: it serves no set,
//!   and every member of the set in force serves that set, so each one holds its
//!   bootstrap (Matchmaker Paxos §5).
//!
//! Its machine reports that ([`TaskHealth::Retired`]). The fold cannot see it, because
//! the journal and its matchmakers hold it. So the controller of the cell is the one
//! that waits for the report. The fold refuses the record only when the task still has
//! its seat, or runs on another machine.
//!
//! A node or a matchmaker whose store is lost never retires: it stays in the booking.

use super::command::Command;
use super::health::{Seen, TaskHealth, View};
use super::machine::Task;
use super::state::Cell;
use paros_journal::config::Role;

impl Cell {
    /// The record that takes out the first node, then the first matchmaker, that
    /// retired and whose seat another machine has, as `view` shows the machines. `None`
    /// when there is none.
    ///
    /// The controller writes one, then looks again.
    #[must_use]
    pub fn withdraw(&self, view: &View) -> Option<Command> {
        self.bookings().find_map(|booking| {
            let mut tasks = booking.tasks();
            let retired = tasks.find(|(role, on)| {
                let task = Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role: *role,
                };
                let report = view.machines().get(on).and_then(Seen::last);
                let health = report.and_then(|report| report.tasks.get(&task.name()));
                matches!(role, Role::Node(_) | Role::Matchmaker(_))
                    && booking.was_left(*role)
                    && health == Some(&TaskHealth::Retired)
            });
            retired.map(|(role, on)| Command::Withdraw {
                tenant: booking.tenant,
                journal: booking.journal,
                role,
                on,
            })
        })
    }
}
