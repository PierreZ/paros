//! The control journal stays short: the controller writes a checkpoint of the
//! cell, then truncates the journal to it.
//!
//! A machine that starts reads from the last checkpoint on. It does not need
//! the records below: the checkpoint holds the whole state, with the request
//! id of each creation.

use moonpool_buggify::hint;
use moonpool_rpc::RpcProviders;
use paros_control::cell::Answer;
use paros_replicated_state_machine::journal::Journal;

use super::Reigning;
use crate::machine::MachineError;
use crate::watch::Watch;

/// Whether a checkpoint is due, `since` records after the start of the last
/// one, which has `run` records. The checkpoint of a large cell has many, and
/// they do not count: else the next one would be due at once.
fn is_due(since: u64, run: u64, every: u64) -> bool {
    since.saturating_sub(run) >= every
}

impl<P: RpcProviders, W: Watch, J: Journal> Reigning<'_, P, W, J> {
    /// Writes a checkpoint when the journal is long, or truncates to the one
    /// that the state holds. `false` when the journal needs neither.
    pub(super) async fn compact(&mut self) -> Result<bool, MachineError> {
        let floor = self.member.view().map(|view| view.first_seq);
        let taken = self.member.checkpoint_taken();
        // A truncate with no answer goes again: it needs no new checkpoint.
        if taken > floor {
            let truncated = self.member.truncate().await;
            self.ended(&truncated).await?;
            return Ok(true);
        }
        let last = taken.or(floor).unwrap_or_default();
        let since = self.member.position().0.saturating_sub(last.0);
        if !is_due(since, self.run, self.on.settings.checkpoint_every) {
            return Ok(false);
        }
        let written = self.member.checkpoint().await;
        if let Ok(covers) = &written {
            self.run = self.member.position().0.saturating_sub(covers.0);
        }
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
        // A new controller does not know the length of the last one.
        assert!(is_due(300, 0, 256));
    }
}
