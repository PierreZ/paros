//! The judge **whole**: after the faults stop, the cell is whole again on the
//! machines that run.
//!
//! It has six parts, and the quiet tail runs them in turn. The report counts how
//! often each part held (`whole: one controller`). A part that does not hold gives
//! its name to the error, before the cause that the judge under it found.
//!
//! A machine that is gone for good ([`crate::departure`]) stays away: a cell of
//! five is then whole with four.

use std::collections::BTreeMap;
use std::time::Duration;

use moonpool_sim::{SimulationError, SimulationResult};

use crate::failed;
use crate::record::Record;

/// The longest time of each step of the quiet tail. The report prints it, so that a
/// cell that gets slower to heal shows before it reaches a limit.
pub(crate) type Longest = BTreeMap<&'static str, Duration>;

/// Keeps `time` for `what` when it is longer than the one that `all` has.
pub(crate) fn keep_longest(all: &mut Longest, what: &'static str, time: Duration) {
    let longest = all.entry(what).or_default();
    *longest = time.max(*longest);
}

/// A part of the judge ([module docs](self)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    /// One controller serves, and stays.
    Controller,
    /// Each journal has its members on machines that run, and takes a write.
    Journals,
    /// The cell creates a tenant and a journal, which opens by its name.
    Creation,
    /// Each journal gives every record that a client got an answer for.
    Records,
    /// Each machine gives the same plan, tenants and journals.
    State,
    /// The controller and `status` say the truth of each machine.
    Health,
}

impl Part {
    /// The line of the part in the report.
    #[must_use]
    pub const fn line(self) -> &'static str {
        match self {
            Self::Controller => "whole: one controller",
            Self::Journals => "whole: every journal",
            Self::Creation => "whole: a new journal",
            Self::Records => "whole: every record",
            Self::State => "whole: one state",
            Self::Health => "whole: true health",
        }
    }

    /// The error of a part that does not hold.
    pub(crate) fn fails(self, why: &str) -> SimulationError {
        failed(format!("{}: {why}", self.line()))
    }

    /// Runs `judge`, a piece of this part, and counts the part. Pieces that run
    /// later, after a machine starts again, still fail under its name.
    pub(crate) async fn of<T>(
        self,
        record: &Record,
        judge: impl Future<Output = SimulationResult<T>>,
    ) -> SimulationResult<T> {
        let value = self.piece(judge).await?;
        record.count(self.line());
        Ok(value)
    }

    /// Runs `judge`, a piece of this part that the report does not count. A piece of
    /// another part that `judge` holds keeps its own name.
    pub(crate) async fn piece<T>(
        self,
        judge: impl Future<Output = SimulationResult<T>>,
    ) -> SimulationResult<T> {
        match judge.await {
            Err(SimulationError::InvalidState(why)) if !why.starts_with("whole: ") => {
                Err(self.fails(&why))
            }
            ended => ended,
        }
    }
}
