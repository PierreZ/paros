//! A journal in memory, in one process, that keeps the rules of the four
//! calls: for the tests and the examples of the libraries that run on a
//! journal.
//!
//! [`MemJournal`] judges each call at once, in the order of the calls, with
//! the rules of the journal state of paros-consensus
//! (`journal::JournalState`): it is the journal as one correct node with no
//! fault would answer it. It replicates nothing, loses nothing and always
//! answers, so it never gives [`CallError::Unknown`]: a test that needs a
//! lost answer wraps it. It shares no code with paros-consensus, whose
//! journal state is internal to the core.

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::{Future, ready};

use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq, WriterMode};

use crate::{CallError, Journal, Page, Written};

/// The write limits of a [`MemJournal`]: a larger write is
/// [`CallError::TooLarge`], and a page holds at most one write's worth.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The most records one write carries. Floor: above zero.
    pub write_records: usize,
    /// The most bytes of records one write carries. Floor: above zero.
    pub write_bytes: usize,
}

impl Limits {
    /// The limits of a journal of paros-journal by default: 1,024 records
    /// and 10 MB for each write.
    pub const DEFAULT: Self = Self {
        write_records: 1024,
        write_bytes: 10_000_000,
    };

    /// Whether `records` fit one write.
    #[must_use]
    pub fn fits(&self, records: &[Value]) -> bool {
        let bytes = records
            .iter()
            .fold(0_usize, |sum, record| sum.saturating_add(record.len()));
        records.len() <= self.write_records && bytes <= self.write_bytes
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// A journal in memory. Its calls are async to fit [`Journal`], and each
/// one is ready at its first poll.
#[derive(Debug)]
pub struct MemJournal {
    mode: WriterMode,
    limits: Limits,
    state: RefCell<State>,
}

#[derive(Debug, Default)]
struct State {
    leader: Option<LeaderUuid>,
    next_seq: Seq,
    first_seq: Seq,
    /// The records at `first_seq..next_seq`, in order.
    records: VecDeque<Value>,
    /// Each write taken in the mode with one writer, by its first position,
    /// at or above `first_seq`: what a retry is compared with.
    writes: BTreeMap<Seq, (LeaderUuid, Vec<Value>)>,
}

impl State {
    fn view(&self) -> JournalView {
        JournalView {
            leader: self.leader,
            next_seq: self.next_seq,
            first_seq: self.first_seq,
        }
    }

    /// Takes `records` at `next_seq`.
    fn append(&mut self, records: &[Value]) -> Written {
        let seq = self.next_seq;
        let count = records.len() as u64;
        self.records.extend(records.iter().cloned());
        self.next_seq = Seq(seq.0 + count);
        Written {
            seq,
            count,
            duplicate: false,
        }
    }

    /// Raises `first_seq` to `up_to`, clamped to `seen` and to `next_seq`,
    /// never lowered.
    fn trim(&mut self, up_to: Seq, seen: Seq) -> JournalView {
        let floor = self.first_seq.max(up_to.min(seen).min(self.next_seq));
        while self.first_seq < floor {
            self.records.pop_front();
            self.first_seq = Seq(self.first_seq.0 + 1);
        }
        self.writes = self.writes.split_off(&self.first_seq);
        self.view()
    }
}

impl MemJournal {
    /// An empty journal in `mode`, with the write limits of
    /// [`Limits::DEFAULT`].
    #[must_use]
    pub fn new(mode: WriterMode) -> Self {
        Self::with_limits(mode, Limits::DEFAULT)
    }

    /// An empty journal in `mode`, with `limits`.
    ///
    /// # Panics
    ///
    /// When a limit is zero: a programmer error.
    #[must_use]
    pub fn with_limits(mode: WriterMode, limits: Limits) -> Self {
        assert!(limits.write_records > 0, "a write carries a record");
        assert!(limits.write_bytes > 0, "a write carries a byte");
        Self {
            mode,
            limits,
            state: RefCell::new(State::default()),
        }
    }

    /// The journal now.
    #[must_use]
    pub fn view(&self) -> JournalView {
        self.state.borrow().view()
    }
}

impl MemJournal {
    fn judge_write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        if !self.limits.fits(&records) {
            return Err(CallError::TooLarge);
        }
        let mut state = self.state.borrow_mut();
        let unset = leader == LeaderUuid::UNSET;
        match self.mode {
            WriterMode::Multi if !unset => Err(CallError::WrongMode(state.view())),
            WriterMode::Multi if records.is_empty() => Err(CallError::Refused(state.view())),
            WriterMode::Multi => Ok(state.append(&records)),
            WriterMode::Single if unset => Err(CallError::WrongMode(state.view())),
            WriterMode::Single if seq < state.first_seq => Err(CallError::Truncated(state.view())),
            WriterMode::Single if seq < state.next_seq => {
                // A retry is answered from the journal itself: exactly the
                // write taken at this position, under the same writer, is a
                // duplicate; anything else lost the position.
                match state.writes.get(&seq) {
                    Some((taken, original)) if *taken == leader && *original == records => {
                        Ok(Written {
                            seq,
                            count: records.len() as u64,
                            duplicate: true,
                        })
                    }
                    _ => Err(CallError::Refused(state.view())),
                }
            }
            WriterMode::Single
                if state.leader != Some(leader) || seq != state.next_seq || records.is_empty() =>
            {
                Err(CallError::Refused(state.view()))
            }
            WriterMode::Single => {
                let written = state.append(&records);
                state.writes.insert(seq, (leader, records));
                Ok(written)
            }
        }
    }

    fn judge_read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        let state = self.state.borrow();
        if from < state.first_seq {
            return Err(CallError::Truncated(state.view()));
        }
        let skip = usize::try_from(from.0 - state.first_seq.0).unwrap_or(usize::MAX);
        let mut records = Vec::new();
        let mut bytes = 0_usize;
        for record in state.records.iter().skip(skip) {
            let next = bytes.saturating_add(record.len());
            let full = records.len() == max.min(self.limits.write_records)
                || (next > self.limits.write_bytes && !records.is_empty());
            if full {
                break;
            }
            bytes = next;
            records.push(record.clone());
        }
        Ok(Page {
            from,
            records,
            view: state.view(),
        })
    }

    fn judge_set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        let mut state = self.state.borrow_mut();
        if self.mode == WriterMode::Multi {
            return Err(CallError::WrongMode(state.view()));
        }
        // The unset uuid never leads, and the current writer cannot win its
        // own term again.
        if old != state.leader || new == LeaderUuid::UNSET || Some(new) == state.leader {
            return Err(CallError::LeaderRefused(state.view()));
        }
        state.leader = Some(new);
        Ok(state.view())
    }

    fn judge_truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        let mut state = self.state.borrow_mut();
        let unset = leader == LeaderUuid::UNSET;
        match self.mode {
            WriterMode::Multi if !unset => Err(CallError::WrongMode(state.view())),
            WriterMode::Single if unset => Err(CallError::WrongMode(state.view())),
            WriterMode::Single if state.leader != Some(leader) => {
                Err(CallError::TruncateRefused(state.view()))
            }
            WriterMode::Single | WriterMode::Multi => Ok(state.trim(up_to, seen)),
        }
    }
}

/// Each call is judged at once: its future is ready at its first poll.
impl Journal for MemJournal {
    fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> impl Future<Output = Result<Written, CallError>> {
        ready(self.judge_write(leader, seq, records))
    }

    fn read(&self, from: Seq, max: usize) -> impl Future<Output = Result<Page, CallError>> {
        ready(self.judge_read(from, max))
    }

    fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> impl Future<Output = Result<JournalView, CallError>> {
        ready(self.judge_set_leader(new, old))
    }

    fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> impl Future<Output = Result<JournalView, CallError>> {
        ready(self.judge_truncate(leader, up_to, seen))
    }
}

#[cfg(test)]
mod tests;
