//! The fold: the records of a journal, in order, into the state of a
//! [`StateMachine`]. Pure: no journal, no clock.
//!
//! A [`Fold`] takes each record at its position, once, in order. A command
//! goes to [`StateMachine::apply`]. A checkpoint run (`crate::record`) is all
//! the records that name one `covers_up_to`, from a [`Record::Begin`] to a
//! [`Record::End`], under four rules
//! (`docs/knowledge/concepts/state-on-a-journal.md`):
//!
//! 1. The `Begin` lands at `covers_up_to` or later. With many writers, other
//!    records can land before it and inside the run: they are not part of
//!    the state of the run. A `Begin` below its `covers_up_to` is void: it
//!    names records that did not land yet.
//! 2. Runs that cover up to different positions do not touch each other, so
//!    several can be open, at most [`OPEN_RUNS`]: one more drops the run for
//!    the lowest position. The `Begin`s of the others all land above that
//!    position, so every fold that can take the run drops it too. A `Chunk`
//!    counts when its run is open and holds not all of its bytes yet, in any
//!    order (`crate::pieces`), and an `End` when the run holds each byte of
//!    the length that it names, and no other. Every other record of a run is
//!    void, a copy too. So a member that does not know what landed sends the
//!    rest again ([`Fold::landed`]), and two members that write the same run
//!    help each other: a checkpoint is a function of the state only.
//! 3. The fold takes a run at that `End`, when the checksum is right and the
//!    state restores; else it drops the run. Only the records of the run
//!    decide that, so every fold that sees them all decides the same. The
//!    checkpoint of the fold only rises: a run that covers no more than the
//!    last one that the fold took is void.
//! 4. A fold that holds a state keeps it: the run holds a part of the same
//!    state. A fold that starts at the floor of a truncated journal holds no
//!    state until it takes a run. It keeps the commands from the floor on,
//!    restores the state of the run, and applies the ones from
//!    `covers_up_to` on, once. Only the state machine truncates its journal,
//!    and only to the `covers_up_to` of a run that its fold took. So the run
//!    for the floor is above the floor, and it ends before the journal takes
//!    the truncate.
//!
//! A record that the fold cannot read is void, or it stops the fold: the state
//! machine chooses ([`StateMachine::READS_ALL`]).

use std::collections::BTreeMap;
use std::fmt;

use paros_consensus::journal::Seq;

use crate::machine::StateMachine;
use crate::pieces::Pieces;
use crate::record::{Record, crc32c};

/// What one record did to the fold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Folded<O> {
    /// The record was a command, and this is its outcome.
    Applied(O),
    /// The record changed nothing: a record of a run that the fold does not
    /// take, or one that it cannot read, when the state machine permits that
    /// ([`StateMachine::READS_ALL`]).
    Void,
    /// The record is part of an open run, or the fold holds no state yet: a
    /// command then applies when the fold takes a run.
    InRun,
    /// The record ended a run, and the fold took it.
    Taken {
        /// The run covers every position below this one.
        covers_up_to: Seq,
    },
}

/// Why the fold cannot take a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FoldError {
    /// The fold started at the floor of a truncated journal, and the records
    /// up to `at` hold no whole run: the journal was truncated to a position
    /// that no taken checkpoint covers.
    NoCheckpointAtFloor {
        /// The position that the fold did not pass.
        at: Seq,
    },
    /// The state machine reads every record ([`StateMachine::READS_ALL`]), and
    /// the one at `at` is not of this format, holds no command, or ends a
    /// checkpoint with the right checksum and no state: a newer program wrote
    /// it.
    Unreadable {
        /// The position that the fold did not pass.
        at: Seq,
    },
}

impl fmt::Display for FoldError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoCheckpointAtFloor { at } => write!(
                f,
                "the journal was truncated, and its records up to position {} hold no whole checkpoint",
                at.0
            ),
            Self::Unreadable { at } => write!(
                f,
                "this version cannot read the record at position {}",
                at.0
            ),
        }
    }
}

impl std::error::Error for FoldError {}

/// The most runs that a fold keeps open. A run whose writer stopped never
/// ends, and its bytes stay until a run for a higher position is taken, or one
/// run too many begins. The number is a part of the format: with another one,
/// two folds of one journal can take different runs.
pub const OPEN_RUNS: usize = 4;

/// The fold of one journal into the state of `S`.
#[derive(Debug)]
pub struct Fold<S> {
    /// `None` until a fold that started at a floor takes its first run.
    state: Option<S>,
    /// The first position that this fold folded.
    floor: Seq,
    /// The next position to fold.
    next: Seq,
    /// While the fold holds no state: the run for the floor ends below this
    /// position.
    run_below: Seq,
    /// While the fold holds no state: the commands from the floor on.
    waiting: Vec<(Seq, Vec<u8>)>,
    /// The bytes of the open runs, by their `covers_up_to`: each one covers
    /// more than the last one that the fold took.
    runs: BTreeMap<Seq, Pieces>,
    /// The highest `covers_up_to` of a run that the fold dropped.
    dropped: Option<Seq>,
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
            floor: Seq(0),
            next: Seq(0),
            run_below: Seq(0),
            waiting: Vec::new(),
            runs: BTreeMap::new(),
            dropped: None,
            checkpoint: None,
        }
    }

    /// The fold of a journal whose first position is `first_seq`: it holds
    /// no state until it takes a run, and keeps every command until then.
    /// `next_seq` is the end of the journal in a view that has this floor. The
    /// run was whole before the truncate, so it ends below `next_seq`.
    #[must_use]
    pub fn from_floor(first_seq: Seq, next_seq: Seq) -> Self {
        Self {
            state: None,
            floor: first_seq,
            next: first_seq,
            run_below: next_seq,
            waiting: Vec::new(),
            runs: BTreeMap::new(),
            dropped: None,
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
    /// a run below this position. `None` once it holds a state.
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

    /// The bytes of the open run for `covers_up_to` that landed. `None` when
    /// the fold holds no such run: it never began, or the fold took it or
    /// dropped it.
    #[must_use]
    pub fn landed(&self, covers_up_to: Seq) -> Option<&Pieces> {
        self.runs.get(&covers_up_to)
    }

    /// Can a run for `covers_up_to` that did not land still begin at the end
    /// of the journal and stay open? Not when the fold dropped it, or one
    /// that covers more, and not when [`OPEN_RUNS`] runs that cover more are
    /// open.
    #[must_use]
    pub fn has_room(&self, covers_up_to: Seq) -> bool {
        self.dropped < Some(covers_up_to) && self.runs.range(covers_up_to..).count() < OPEN_RUNS
    }

    /// Whether the fold can take a run for `covers_up_to` that begins at
    /// `at`: it folded every record from there on, and its checkpoint rises.
    fn can_take(&self, covers_up_to: Seq, at: Seq) -> bool {
        (self.floor..=at).contains(&covers_up_to) && self.checkpoint < Some(covers_up_to)
    }

    /// Takes the run for `covers_up_to`, whose state is `restored`.
    fn take(&mut self, covers_up_to: Seq, mut restored: S) {
        if self.state.is_none() {
            for (at, bytes) in std::mem::take(&mut self.waiting) {
                if at >= covers_up_to
                    && let Some(command) = S::decode(&bytes)
                {
                    restored.apply(at, command);
                }
            }
            self.state = Some(restored);
        }
        self.checkpoint = Some(covers_up_to);
        self.runs.retain(|open, _| *open > covers_up_to);
    }

    /// Folds `record`, the record of the journal at `at`.
    ///
    /// # Errors
    ///
    /// [`FoldError::NoCheckpointAtFloor`] when the fold holds no state and
    /// no run ended where one must ([`Fold::from_floor`]), and
    /// [`FoldError::Unreadable`]. The fold does not move.
    ///
    /// # Panics
    ///
    /// When `at` is not [`Fold::next`]: the caller folds each record once,
    /// in order.
    pub fn apply(&mut self, at: Seq, record: &[u8]) -> Result<Folded<S::Outcome>, FoldError> {
        assert_eq!(at, self.next, "the fold takes each record once, in order");
        let folded = match Record::decode(record) {
            None if S::READS_ALL => return Err(FoldError::Unreadable { at }),
            Some(Record::Begin { covers_up_to })
                if self.can_take(covers_up_to, at) && !self.runs.contains_key(&covers_up_to) =>
            {
                self.runs.insert(covers_up_to, Pieces::default());
                if self.runs.len() > OPEN_RUNS {
                    let lowest = self.runs.pop_first().map(|(covers, _)| covers);
                    self.dropped = self.dropped.max(lowest);
                }
                Folded::InRun
            }
            Some(Record::Chunk {
                covers_up_to,
                offset,
                bytes,
            }) if let Some(run) = self.runs.get_mut(&covers_up_to)
                && run.insert(offset, &bytes) =>
            {
                Folded::InRun
            }
            Some(Record::End {
                covers_up_to,
                length,
                checksum,
            }) if self
                .landed(covers_up_to)
                .is_some_and(|landed| landed.are_whole(length)) =>
            {
                let run = self.runs.remove(&covers_up_to).unwrap_or_default();
                let is_right = crc32c(0, run.prefix()) == checksum;
                if is_right && let Some(restored) = S::restore(run.prefix()) {
                    self.take(covers_up_to, restored);
                    Folded::Taken { covers_up_to }
                } else if is_right && S::READS_ALL {
                    // The next call with this record finds the run again.
                    self.runs.insert(covers_up_to, run);
                    return Err(FoldError::Unreadable { at });
                } else {
                    self.dropped = self.dropped.max(Some(covers_up_to));
                    Folded::Void
                }
            }
            Some(Record::Command(bytes)) => match (S::decode(&bytes), &mut self.state) {
                (None, _) if S::READS_ALL => return Err(FoldError::Unreadable { at }),
                (Some(command), Some(state)) => Folded::Applied(state.apply(at, command)),
                (None, Some(_)) => Folded::Void,
                (_, None) => {
                    self.waiting.push((at, bytes));
                    Folded::InRun
                }
            },
            _ if self.state.is_none() => Folded::InRun,
            _ => Folded::Void,
        };
        // Rule 4: the run for the floor ended before the truncate.
        if self.state.is_none() && at.0 + 1 >= self.run_below.0 {
            self.runs.clear();
            self.waiting.clear();
            return Err(FoldError::NoCheckpointAtFloor { at });
        }
        self.next = Seq(at.0 + 1);
        Ok(folded)
    }
}

#[cfg(test)]
mod tests;
