//! The control journal stays short: the controller writes a checkpoint of the
//! cell, then truncates the journal to it.
//!
//! A machine that starts reads from the last checkpoint on. It does not need
//! the records below: the checkpoint holds the whole state, with the request
//! id of each creation.
//!
//! After a truncate or a checkpoint that did not end well, the controller takes
//! requests for `Settings::truncate_again` before the next try. So a journal that answers
//! reads and no truncate cannot stop the creations. And when it takes no write
//! either, the write of a request has no answer, and the controller gives its
//! turn up (rule R4 of the reign).

use std::time::Duration;

use moonpool_buggify::hint;
use moonpool_rpc::RpcProviders;
use paros_consensus::journal::Seq;
use paros_control::cell::{Answer, Cell};
use paros_replicated_state_machine::journal::Journal;
use paros_replicated_state_machine::{StateMachine, Tunables, record};

use super::{Reigning, busy};
use crate::events;
use crate::machine::MachineError;
use crate::watch::Watch;

/// How many records a checkpoint of `cell` has.
fn length(cell: &Cell) -> u64 {
    let run = record::run(Seq(0), &cell.checkpoint(), Tunables::DEFAULT.chunk_bytes);
    run.len() as u64
}

/// Whether a checkpoint is due, `since` records after the start of the last
/// one, which has `run` records. These do not count: a large cell has many, and
/// the next checkpoint would be due at once.
fn is_due(since: u64, run: u64, every: u64) -> bool {
    since.saturating_sub(run) >= every
}

impl<P: RpcProviders, W: Watch, J: Journal> Reigning<'_, P, W, J> {
    /// Writes a checkpoint when the journal is long, or truncates to the one
    /// that the state holds. `false` when it does neither now.
    pub(super) async fn compact(&mut self) -> Result<bool, MachineError> {
        if self.compact_at.is_some_and(|at| self.now() < at) {
            return Ok(false);
        }
        self.compact_at = None;
        let floor = self.member.view().map(|view| view.first_seq);
        let taken = self.member.checkpoint_taken();
        if taken > floor {
            let truncated = busy(self.on, self.server, self.member.truncate()).await?;
            let is_done = self.ended(&truncated).await? == Answer::Done;
            self.compact_at = self.pause_unless(is_done);
            if is_done && let Ok(view) = &truncated {
                events::truncated(view.first_seq);
            }
            return Ok(true);
        }
        let last = taken.or(floor).unwrap_or_default();
        let since = self.member.position().0.saturating_sub(last.0);
        let every = self.on.settings.checkpoint_every;
        if since < every {
            return Ok(false);
        }
        let run = match self.last_run {
            Some((start, run)) if start == last => run,
            _ => self.cell().map_or(0, length),
        };
        self.last_run = Some((last, run));
        if !is_due(since, run, every) {
            return Ok(false);
        }
        let written = busy(self.on, self.server, self.member.checkpoint()).await?;
        let is_done = self.ended(&written).await? == Answer::Done;
        self.compact_at = self.pause_unless(is_done);
        if is_done {
            hint!("parosd: the cell controller wrote a checkpoint and did not truncate").await;
        }
        Ok(true)
    }

    /// When the next checkpoint or truncate may go: `Settings::truncate_again` from
    /// now, unless the last one `is_done`.
    fn pause_unless(&self, is_done: bool) -> Option<Duration> {
        (!is_done).then(|| self.now() + self.on.settings.truncate_again)
    }
}

#[cfg(test)]
mod tests {
    use super::is_due;

    #[test]
    fn the_records_of_a_checkpoint_do_not_make_the_next_one_due() {
        assert!(!is_due(300, 300, 256));
        assert!(!is_due(555, 300, 256));
        assert!(is_due(556, 300, 256));
    }
}
