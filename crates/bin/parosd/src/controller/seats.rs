//! The seats of the lost machines: the controller gives them to the machines
//! that replaced them.
//!
//! A machine that lost its disk comes back with a new id, and registers. The
//! old id is lost for good, so each journal that had a task on it misses a
//! seat ([`Cell::missing`]). The controller writes one record for each such
//! journal, the control journal first. It sends nothing to the machine: the
//! machine reads the record, and starts the new tasks as it starts every
//! booked task. The journal then moves to them by itself.
//!
//! A write with no answer needs no care: the rules of the reign settle it, and
//! the state then shows whether the seat is still missing. A controller that
//! stops leaves nothing behind for the same reason.
//!
//! [`Cell::missing`]: paros_control::cell::Cell::missing

use moonpool_buggify::hint;
use moonpool_rpc::RpcProviders;
use paros_control::cell::{Answer, Done, Missing, Step};
use paros_replicated_state_machine::journal::Journal;

use super::Reigning;
use crate::events;
use crate::machine::MachineError;
use crate::watch::Watch;

impl<P: RpcProviders, W: Watch, J: Journal> Reigning<'_, P, W, J> {
    /// The first seat that a journal misses. It looks at every journal, so it
    /// does that once for each state.
    pub(super) fn missing(&mut self) -> Option<Missing> {
        let position = self.member.position();
        if self.whole_at == Some(position) {
            return None;
        }
        let missing = self.cell()?.missing().into_iter().next();
        if missing.is_none() {
            self.whole_at = Some(position);
            events::seated(std::mem::take(&mut self.seated).len());
        }
        missing
    }

    /// Gives the seats that one journal misses. `false` when none does. After
    /// `true`, also when it could not write, the step can be another one: ask
    /// for it again before the next write.
    pub(super) async fn seat(&mut self) -> Result<bool, MachineError> {
        if self.missing().is_none() {
            return Ok(false);
        }
        if !self.reads().await? {
            return Ok(true);
        }
        let Some(missing) = self.missing() else {
            return Ok(true);
        };
        let command = self.cell().map(|cell| cell.seat(&missing));
        // Time passed since the last step.
        let (Some(command), Step::Serve) = (command, self.step()) else {
            return Ok(true);
        };
        let written = self.member.propose(&command).await;
        hint!("parosd: the cell controller gave a seat and stops", 0.5).await;
        if self.ended(&written).await? != Answer::Done {
            return Ok(true);
        }
        match written.map(|applied| applied.outcome) {
            Ok(Ok(Done::Seated)) => {
                self.seated.insert(missing.journal);
                Ok(true)
            }
            // No other record came between the read and this write: the journal
            // would have refused it.
            outcome => Err(MachineError::Broken(format!(
                "the cell refuses the seat that it misses: {outcome:?}"
            ))),
        }
    }
}
