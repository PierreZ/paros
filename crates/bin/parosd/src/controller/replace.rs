//! The seats of a silent machine: the controller gives them to other machines.
//!
//! The rules are pure, in [`paros_control::cell::replace`]. The controller looks after
//! each record, and again and again. It writes one record at a time, each for one journal
//! and one silent machine, and looks again at once. As for a seat (`controller/seats.rs`), it sends nothing to a
//! machine: the new one reads the record and starts the tasks, and the old one stops
//! the ones with no vote when it reads it.

use std::time::Duration;

use moonpool_buggify::hint;
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::RpcProviders;
use paros_control::cell::{Answer, Command, Done, Step};
use paros_journal::config::Role;
use paros_replicated_state_machine::journal::Journal;

use super::Reigning;
use crate::events;
use crate::machine::MachineError;
use crate::watch::Watch;

impl<P: RpcProviders, W: Watch, J: Journal> Reigning<'_, P, W, J> {
    /// The next record that moves tasks. It looks at every journal, so when there is
    /// none, it looks again only after the next record or [`Settings::health`] later.
    ///
    /// [`Settings::health`]: crate::machine::Settings::health
    pub(super) fn move_of(&mut self) -> Option<Command> {
        if !self.on.settings.replaces {
            return None;
        }
        let (position, pause) = (self.member.position(), self.on.settings.health);
        let now = self.on.providers.time().now();
        let again = |(at, looked): (_, Duration)| at != position || now >= looked + pause;
        if !self.still_at.is_none_or(again) {
            return None;
        }
        let cell = self.cell()?;
        let command = self.checks.look(|view| cell.replace(view));
        let command = command.flatten();
        if command.is_none() {
            self.still_at = Some((position, now));
        }
        command
    }

    /// Moves the tasks of one silent machine in one journal. `false` when none must
    /// move. After `true`, also when it could not write, the step can be another
    /// one: ask for it again before the next write.
    pub(super) async fn replace(&mut self) -> Result<bool, MachineError> {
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
                if let Command::Replace {
                    journal,
                    gone,
                    places,
                    node,
                    matchmaker,
                    controller,
                    ..
                } = command
                    && let Some(cell) = self.cell()
                {
                    let new = [
                        node.map(|(id, _)| Role::Node(id)),
                        matchmaker.map(|(id, _)| Role::Matchmaker(id)),
                        controller.map(|(id, _)| Role::Controller(id)),
                    ];
                    let new = new.into_iter().flatten().map(Role::name);
                    let roles = places.keys().map(|seat| seat.role.name());
                    let roles: Vec<_> = roles.chain(new).collect();
                    events::moved(cell, journal, gone, &roles);
                }
                Ok(true)
            }
            // No other record came between the read and this write: the journal
            // would have refused it.
            outcome => Err(MachineError::Broken(format!(
                "the cell refuses the move that it asks for: {outcome:?}"
            ))),
        }
    }
}
