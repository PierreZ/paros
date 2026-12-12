//! What the three stores share: the id of each moonpool journal, the
//! format of a directory, and the errors.

use std::fmt::Display;
use std::io;

use moonpool_core::LocalStorageProvider;
use moonpool_journal::{CommitError, Journal, JournalId};
use paros_consensus::journal::JournalId as ParosJournal;

use super::{MERGE_ABOVE, MERGE_BUDGET};

/// The kind of a store, a part of the id of its moonpool journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum StoreKind {
    /// The store of a node.
    Node = 1,
    /// The store of the round of a node's handover.
    Round = 2,
    /// The store of a matchmaker.
    Matchmaker = 3,
}

/// The id of the moonpool journal of store `kind` of task `task` of
/// journal `journal`. moonpool seeds every checksum with it, so the bytes
/// of another store never read as valid in this one.
///
/// # Panics
///
/// `task` is not below 2^56: it would reach the bits of the kind.
#[must_use]
pub fn journal_id(journal: ParosJournal, kind: StoreKind, task: u64) -> JournalId {
    assert!(
        task < 1 << 56,
        "a task id leaves the bits of the kind alone"
    );
    JournalId(u128::from(journal.0) << 64 | u128::from(kind as u8) << 56 | u128::from(task))
}

/// An I/O error that says what failed.
pub(super) fn error(what: &str, error: impl Display) -> io::Error {
    io::Error::other(format!("{what}: {error}"))
}

/// Deletes every file of `dir`, so that a format starts from nothing: a
/// format that a crash interrupted left a part of a journal there.
pub(super) async fn clear<P: LocalStorageProvider>(provider: &P, dir: &str) -> io::Result<()> {
    if provider.exists(dir).await? {
        for name in provider.list_dir(dir).await? {
            provider.delete(&format!("{dir}/{name}")).await?;
        }
        provider.sync_dir(dir).await?;
    }
    Ok(())
}

/// Merges the oldest file pairs of `journal` when it holds more than
/// [`MERGE_ABOVE`] of them. A copy that changed in memory refuses the merge
/// with nothing written; the next commit tries again.
///
/// # Errors
///
/// The merge failed after a write: the journal is poisoned.
pub(super) async fn merge<P: LocalStorageProvider>(journal: &mut Journal<P>) -> io::Result<()> {
    if journal.pairs().len() <= MERGE_ABOVE {
        return Ok(());
    }
    match journal.merge(MERGE_BUDGET).await {
        Ok(_) | Err(CommitError::CopyChanged { .. }) => Ok(()),
        Err(failed) => Err(error("a merge failed", failed)),
    }
}
