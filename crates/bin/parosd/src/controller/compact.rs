//! The control journal stays short: the controller writes a checkpoint of the
//! cell, then truncates the journal to it.
//!
//! A machine that starts reads from the last checkpoint on. It does not need
//! the records below: the checkpoint holds the whole state, with the request
//! id of each creation.
//!
//! After a truncate with no answer, the controller takes requests for one lease
//! before the next try. So a journal that answers reads and no truncate cannot
//! stop the creations. And when it takes no write either, the write of a
//! request has no answer, and the controller gives its turn up (rule R4 of the
//! reign).

use moonpool_buggify::hint;
use moonpool_rpc::RpcProviders;
use paros_consensus::journal::Seq;
use paros_control::cell::{Answer, Cell};
use paros_replicated_state_machine::journal::Journal;
use paros_replicated_state_machine::{StateMachine, Tunables, record};

use super::Reigning;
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
        let floor = self.member.view().map(|view| view.first_seq);
        let taken = self.member.checkpoint_taken();
        if taken > floor {
            if self.truncate_at.is_some_and(|at| self.now() < at) {
                return Ok(false);
            }
            let truncated = self.member.truncate().await;
            let is_done = self.ended(&truncated).await? == Answer::Done;
            let next = self.now() + self.on.settings.election.lease;
            self.truncate_at = (!is_done).then_some(next);
            return Ok(true);
        }
        // The last truncate landed, also when its answer was lost.
        self.truncate_at = None;
        let last = taken.or(floor).unwrap_or_default();
        let since = self.member.position().0.saturating_sub(last.0);
        let every = self.on.settings.checkpoint_every;
        if !(self.cell()).is_some_and(|cell| since >= every && is_due(since, length(cell), every)) {
            return Ok(false);
        }
        let written = self.member.checkpoint().await;
        if self.ended(&written).await? == Answer::Done {
            hint!("parosd: the cell controller wrote a checkpoint and did not truncate").await;
        }
        Ok(true)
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
