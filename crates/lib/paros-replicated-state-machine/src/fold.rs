//! The fold: the records of a journal, in order, into the state of a
//! [`StateMachine`]. Pure: no journal, no clock.
//!
//! A [`Fold`] takes each record at its position, once, in order. A command
//! goes to [`StateMachine::apply`]. A checkpoint run (`crate::record`)
//! replaces the state at its [`Record::End`], under four rules
//! (`docs/knowledge/concepts/state-on-a-journal.md`):
//!
//! 1. The run counts only when its `Begin` lands at `covers_up_to`: a run
//!    behind other records would skip them.
//! 2. A command can land inside a run, when the journal has many writers. It
//!    does not end the run: the fold applies it, and applies it once more to
//!    the state of the run at its `End`. A new `Begin` at its own
//!    `covers_up_to` drops the open run. A `Chunk` or an `End` that names
//!    the open run counts as its own, also when another writer covers up to
//!    the same position: its run is then not whole (rule 3). Any other
//!    record is void.
//! 3. A run whose `End` gives another count of chunks or another checksum,
//!    or whose state does not restore, is never taken.
//! 4. A fold that starts at the floor of a truncated journal holds no state
//!    until it takes the run that begins at the floor. Only the state
//!    machine truncates its journal, and only to a run that its fold took,
//!    so the first record above the floor begins a whole run, and the run
//!    ends before the journal takes the truncate.
//!
//! A fold that folded the whole journal and meets a run takes it too: the
//! state of the run is the one it holds, when the state machine keeps its
//! rules.

use paros_consensus::journal::Seq;

use crate::machine::StateMachine;
use crate::record::{Record, crc32c};

/// What one record did to the fold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Folded<O> {
    /// The record was a command, and this is its outcome.
    Applied(O),
    /// The record changed nothing: no record of this format, a command that
    /// does not decode, or a record of a run that the fold does not take.
    Void,
    /// The record is part of an open run, or it landed inside one while the
    /// fold holds no state: a command then applies at the end of the run.
    InRun,
    /// The record ended a run, and the fold took its state.
    Restored {
        /// The run covers every position below this one.
        covers_up_to: Seq,
    },
}

/// Why the fold cannot take a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FoldError {
    /// The fold started at the floor of a truncated journal, and the records
    /// up to `at` hold no whole run that begins at the floor: the
    /// journal was truncated to a position that no taken checkpoint covers.
    NoCheckpointAtFloor {
        /// The position that the fold did not pass.
        at: Seq,
    },
}

/// An open checkpoint run.
#[derive(Clone, Debug)]
struct Run {
    covers_up_to: Seq,
    chunks: u64,
    state: Vec<u8>,
    /// The commands that landed inside the run, with their positions.
    commands: Vec<(Seq, Vec<u8>)>,
}

/// The fold of one journal into the state of `S`.
#[derive(Debug)]
pub struct Fold<S> {
    /// `None` until a fold that started at a floor takes its first run.
    state: Option<S>,
    /// The next position to fold.
    next: Seq,
    /// While the fold holds no state: the run at the floor ends below this
    /// position.
    run_below: Seq,
    run: Option<Run>,
    /// The `covers_up_to` of the last run that the fold took.
    checkpoint: Option<Seq>,
}

impl<S: StateMachine> Fold<S> {
    /// The fold of a journal that was never truncated, from `initial` at
    /// position 0.
    #[must_use]
    pub fn new(initial: S) -> Self {
        Self {
            state: Some(initial),
            next: Seq(0),
            run_below: Seq(0),
            run: None,
            checkpoint: None,
        }
    }

    /// The fold of a journal whose first position is `first_seq`: it holds
    /// no state until it takes the run that begins there. `next_seq` is the
    /// end of the journal in a view that has this floor. The run was whole
    /// before the truncate, so it ends below `next_seq`.
    #[must_use]
    pub fn from_floor(first_seq: Seq, next_seq: Seq) -> Self {
        Self {
            state: None,
            next: first_seq,
            run_below: next_seq,
            run: None,
            checkpoint: None,
        }
    }

    /// The next position to fold: every record below it is folded.
    #[must_use]
    pub fn next(&self) -> Seq {
        self.next
    }

    /// The state, or `None` while a fold from a floor took no run.
    #[must_use]
    pub fn state(&self) -> Option<&S> {
        self.state.as_ref()
    }

    /// The end of the records that a fold with no state must read: it takes
    /// the run at the floor below this position. `None` once it holds a
    /// state.
    #[must_use]
    pub fn run_below(&self) -> Option<Seq> {
        self.state.is_none().then_some(self.run_below)
    }

    /// The `covers_up_to` of the last run that the fold took: the one
    /// position to which the state machine may truncate its journal.
    #[must_use]
    pub fn checkpoint(&self) -> Option<Seq> {
        self.checkpoint
    }

    /// Whether the open run is the run of `covers_up_to`.
    fn in_run(&self, covers_up_to: Seq) -> bool {
        self.run
            .as_ref()
            .is_some_and(|run| run.covers_up_to == covers_up_to)
    }

    /// Folds `record`, the record of the journal at `at`.
    ///
    /// # Errors
    ///
    /// [`FoldError::NoCheckpointAtFloor`] when the fold holds no state and
    /// the record is not part of a run that begins at the floor, or that run
    /// does not end where it must ([`Fold::from_floor`]). The fold does not
    /// move.
    ///
    /// # Panics
    ///
    /// When `at` is not [`Fold::next`]: the caller folds each record once,
    /// in order.
    pub fn apply(&mut self, at: Seq, record: &[u8]) -> Result<Folded<S::Outcome>, FoldError> {
        assert_eq!(at, self.next, "the fold takes each record once, in order");
        let folded = match Record::decode(record) {
            Some(Record::Begin { covers_up_to }) if covers_up_to == at => {
                self.run = Some(Run {
                    covers_up_to,
                    chunks: 0,
                    state: Vec::new(),
                    commands: Vec::new(),
                });
                Folded::InRun
            }
            Some(Record::Chunk {
                covers_up_to,
                bytes,
            }) if self.in_run(covers_up_to) => {
                let run = self.run.as_mut().expect("a run is open");
                run.chunks += 1;
                run.state.extend_from_slice(&bytes);
                Folded::InRun
            }
            Some(Record::End {
                covers_up_to,
                chunks,
                checksum,
            }) if self.in_run(covers_up_to) => {
                let run = self.run.take().expect("a run is open");
                match S::restore(&run.state) {
                    Some(mut state)
                        if run.chunks == chunks && crc32c(0, &run.state) == checksum =>
                    {
                        for (at, bytes) in run.commands {
                            apply_to(&mut state, at, &bytes);
                        }
                        self.state = Some(state);
                        self.checkpoint = Some(run.covers_up_to);
                        Folded::Restored {
                            covers_up_to: run.covers_up_to,
                        }
                    }
                    _ => Folded::Void,
                }
            }
            Some(Record::Command(bytes)) => {
                let folded = match &mut self.state {
                    Some(state) => {
                        apply_to(state, at, &bytes).map_or(Folded::Void, Folded::Applied)
                    }
                    None => Folded::InRun,
                };
                if let Some(run) = &mut self.run {
                    run.commands.push((at, bytes));
                }
                folded
            }
            _ if self.state.is_none() => Folded::InRun,
            _ => Folded::Void,
        };
        // Rule 4: before its first run, a fold from a floor takes only the
        // records from the `Begin` to the `End` of the run at the floor.
        if self.state.is_none() && (self.run.is_none() || at.0 + 1 >= self.run_below.0) {
            self.run = None;
            return Err(FoldError::NoCheckpointAtFloor { at });
        }
        self.next = Seq(at.0 + 1);
        Ok(folded)
    }
}

/// Applies the command in `bytes` to `state`. `None` when they hold none.
fn apply_to<S: StateMachine>(state: &mut S, at: Seq, bytes: &[u8]) -> Option<S::Outcome> {
    S::decode(bytes).map(|command| state.apply(at, command))
}

#[cfg(test)]
mod tests;
