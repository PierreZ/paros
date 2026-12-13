//! **paros-journal-port**: the four calls of a paros journal as one trait.
//!
//! A library that runs on a journal (paros-replicated-state-machine, and later paros-election)
//! depends on the trait [`Journal`], never on the type of one client. The
//! handle of paros-journal implements it now; a client of parosd can
//! implement it later, and the libraries above and their simulations do
//! not change.
//!
//! The trait has the four calls of the data plane
//! (`docs/architecture/02-2-journal-calls.md`): [`Journal::write`],
//! [`Journal::read`], [`Journal::set_leader`] and [`Journal::truncate`].
//! No call waits for records to come: a library that follows the journal
//! reads again on the clock of its program.
//!
//! [`mem::MemJournal`] is a journal in one process, in memory, that keeps
//! the rules of the four calls in both writer modes. It is for the tests
//! and the examples of the libraries above; it replicates nothing.
//!
//! The crate is pure: no runtime, no I/O, and no dependency but
//! paros-consensus, for the scalars of a journal.

// The trait asks no `Send` of its futures, on purpose: a program on a
// single-threaded executor (a simulation, a browser) needs none. A future of
// a program's own type is `Send` when that type's is.
#![expect(
    async_fn_in_trait,
    reason = "the futures of the calls are Send exactly when the program's are"
)]

pub mod mem;

use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};

pub use paros_consensus::journal::WriterMode;

/// A write that the journal took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Written {
    /// The position of the first record.
    pub seq: Seq,
    /// How many records.
    pub count: u64,
    /// The write was a retry of one that the journal took before at `seq`:
    /// nothing moved.
    pub duplicate: bool,
}

/// The records of a read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    /// The position of the first record.
    pub from: Seq,
    /// The records, in order, from `from`: every record up to the end of the
    /// journal at the point of the read, or fewer when the page is full. A
    /// page holds at most the `max` of the read, and the journal may cut it
    /// shorter (a page of paros-journal holds at most one write's worth), so
    /// a short page is not the end: the caller reads on from
    /// `from + records.len()` until it reaches `view.next_seq`.
    pub records: Vec<Value>,
    /// The journal at the point of the read.
    pub view: JournalView,
}

/// Why one of the four calls did not do what it asked. Each refusal names
/// the journal as it judged the call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallError {
    /// A write was refused: a stale writer, a position that is not the
    /// next one, or records that differ from the ones taken there.
    Refused(JournalView),
    /// The call names a position below `first_seq`: those records are
    /// gone.
    Truncated(JournalView),
    /// A set leader lost: `old` is not the current writer, or `new` already
    /// is.
    LeaderRefused(JournalView),
    /// A truncate was refused: its writer is not the current one.
    TruncateRefused(JournalView),
    /// The call is shaped for the other writer mode of the journal.
    WrongMode(JournalView),
    /// The write carries more records or more bytes than the write limits
    /// of the journal. Nothing was taken: split the write.
    TooLarge,
    /// No answer came in time. The call may be applied later, or never.
    Unknown,
    /// The journal answered with an answer that does not fit the call. A
    /// correct journal never does this.
    Unexpected,
}

/// The four calls of one journal.
///
/// The rules are those of `docs/architecture/02-2-journal-calls.md` and of
/// the journal state of paros-consensus (`journal::JournalState`). In the
/// mode with one writer, `write` and `truncate` are fenced by the leader
/// uuid that `set_leader` installed, and a write sent again unchanged at
/// the same position is answered as a duplicate. In the mode with many
/// writers, a call names [`LeaderUuid::UNSET`], a write takes the next
/// position whatever `seq` it names, nothing is deduplicated, and
/// `set_leader` is refused.
pub trait Journal {
    /// Appends `records` at `seq`, under the writer `leader`. The journal
    /// takes the whole write, or none of it.
    ///
    /// # Errors
    ///
    /// A refusal, [`CallError::TooLarge`], or [`CallError::Unknown`] when
    /// no answer came in time.
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError>;

    /// Reads at most `max` records from `from`, at a linearizable point: the
    /// view, and the records up to the end of the page, hold every write
    /// that the journal took before the call.
    ///
    /// # Errors
    ///
    /// [`CallError::Truncated`] when `from` is below `first_seq`, or
    /// [`CallError::Unknown`] when no answer came in time.
    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError>;

    /// Makes `new` the writer, if `old` is the current one (`None` on a
    /// journal that never had one).
    ///
    /// # Errors
    ///
    /// [`CallError::LeaderRefused`] when `old` is not the current writer,
    /// [`CallError::WrongMode`] on a journal with many writers, or
    /// [`CallError::Unknown`] when no answer came in time.
    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError>;

    /// Lets every record below `up_to` go, under the writer `leader`, but
    /// none at or above `seen`: the `next_seq` of the latest view the caller
    /// saw. The network may deliver the call two times, and the journal
    /// clamps each copy to `seen`, so a copy that comes after more writes
    /// trims none of them.
    ///
    /// # Errors
    ///
    /// [`CallError::TruncateRefused`] when `leader` is not the current
    /// writer, or [`CallError::Unknown`] when no answer came in time.
    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError>;
}

/// A shared reference to a journal is a journal: many members of one
/// program can use one handle.
impl<J: Journal + ?Sized> Journal for &J {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        (**self).write(leader, seq, records).await
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        (**self).read(from, max).await
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        (**self).set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        (**self).truncate(leader, up_to, seen).await
    }
}
