//! The tasks that move: the controller gives the seats of a silent machine to other
//! machines. When there is no such task, it moves helpers between the machines that
//! answer, so that all carry the same.
//!
//! The rules are pure, in [`paros_control::cell::replace`] and
//! [`paros_control::cell::balance`]. The controller looks after
//! each record, and again and again. One record moves several tasks, in every journal, as
//! many as one write carries, and the controller looks again at once. As for a seat (`controller/seats.rs`), it sends nothing to a
//! machine: the new one reads the record and starts the tasks, and the old one stops
//! the ones with no vote when it reads it.
//!
//! A node or a matchmaker that a new one replaced goes later, once it retired
//! ([`paros_control::cell::withdraw`]). The controller looks for one only when no task
//! of a silent machine must move, and before it looks for a move to balance.

use std::time::Duration;

use moonpool_buggify::hint;
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::RpcProviders;
use paros_control::cell::balance::EvenHelpers;
use paros_control::cell::{Answer, Command, Done, Step, View};
use paros_journal::config::Role;
use paros_replicated_state_machine::journal::Journal;

use super::Reigning;
use crate::events;
use crate::machine::MachineError;
use crate::watch::Watch;

impl<P: RpcProviders, W: Watch, J: Journal> Reigning<'_, P, W, J> {
    /// The next record that moves tasks, or that takes a retired node out: a heal first, and
    /// the balance last. It looks at every journal, so when there is none, it looks again
    /// only after the next record or [`Settings::health`] later.
    ///
    /// [`Settings::health`]: crate::machine::Settings::health
    pub(super) fn move_of(&mut self) -> Option<Command> {
        let settings = self.on.settings;
        let (position, pause) = (self.member.position(), settings.health);
        let now = self.on.providers.time().now();
        let again = |(at, looked): (_, Duration)| at != position || now >= looked + pause;
        if !self.still_at.is_none_or(again) {
            return None;
        }
        let cell = self.cell()?;
        let next = |view: &View| {
            let heal = || cell.replace(view).or_else(|| cell.withdraw(view));
            let balance = || cell.balance(&EvenHelpers::default(), view, now);
            let heal = settings.replaces.then(heal).flatten();
            heal.or_else(|| settings.balances.then(balance).flatten())
        };
        let command = self.checks.look(next);
        let command = command.flatten();
        if command.is_none() {
            self.still_at = Some((position, now));
        }
        command
    }

    /// Writes the record of [`Reigning::move_of`]. `false` when there is none. After `true`,
    /// also when it could not write, the step can be another one: ask for it again before
    /// the next write.
    pub(super) async fn moves(&mut self) -> Result<bool, MachineError> {
        if self.move_of().is_none() {
            return Ok(false);
        }
        if !self.reads().await? {
            return Ok(true);
        }
        // Time passed since the last step.
        let (Some(command), Step::Serve) = (self.move_of(), self.step()) else {
            return Ok(true);
        };
        let written = self.member.propose(&command).await;
        hint!("parosd: the cell controller moved tasks and stops", 0.5).await;
        if self.ended(&written).await? != Answer::Done {
            return Ok(true);
        }
        match written.map(|applied| applied.outcome) {
            Ok(Ok(Done::Moved)) => {
                let (moves, why) = match command {
                    Command::Replace { moves } => (moves, events::Why::Silent),
                    Command::Balance { moves } => (moves, events::Why::Uneven),
                    _ => return Ok(true),
                };
                if let Some(cell) = self.cell() {
                    for one in moves {
                        let new = [
                            one.node.map(|(id, _)| Role::Node(id)),
                            one.matchmaker.map(|(id, _)| Role::Matchmaker(id)),
                            one.controller.map(|(id, _)| Role::Controller(id)),
                        ];
                        let new = new.into_iter().flatten().map(Role::name);
                        let roles = one.places.keys().map(|seat| seat.role.name());
                        let roles: Vec<_> = roles.chain(new).collect();
                        events::moved(cell, why, &one, &roles);
                    }
                }
                Ok(true)
            }
            Ok(Ok(Done::Withdrawn)) => {
                if let (
                    Command::Withdraw {
                        journal, role, on, ..
                    },
                    Some(cell),
                ) = (command, self.cell())
                {
                    events::withdrew(cell, journal, role, on);
                }
                Ok(true)
            }
            // No other record came between the read and this write: the journal
            // would have refused it.
            outcome => Err(MachineError::Broken(format!(
                "the cell refuses the record that it asks for: {outcome:?}"
            ))),
        }
    }
}
