//! What the three stores share: the id of each moonpool journal, the
//! format of a directory, and the errors.

use std::fmt::Display;
use std::io;

use moonpool_core::LocalStorageProvider;
use moonpool_journal::{CommitError, Journal, JournalId, OpenError, ReadError};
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

/// An operating failure that says what failed: the device or the provider
/// did not do a call. Its kind is never [`io::ErrorKind::InvalidData`], so
/// [`refuses`] is false: what the disk holds is still true, and a load that
/// runs again (after the process restarts) reads it.
pub(super) fn failed(what: &str, error: impl Display) -> io::Error {
    io::Error::other(format!("{what}: {error}"))
}

/// A refusal that says why: the store holds evidence of damage that it
/// does not guess about, or a caller broke a rule of the store. Its kind
/// is [`io::ErrorKind::InvalidData`] ([`refuses`]): on a device whose
/// damage stays, to load the same store again gives the same refusal.
pub(super) fn refused(what: &str, error: impl Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{what}: {error}"))
}

/// The error of an open: a failure of the provider, or a refusal for every
/// other cause (evidence of damage, another journal, another version, a
/// bad configuration).
pub(super) fn open_failed(what: &str, error: OpenError) -> io::Error {
    match error {
        OpenError::Io(_) => failed(what, error),
        _ => refused(what, error),
    }
}

/// The error of a commit: a failure when the provider failed (the journal
/// is poisoned, and the next load reads what the disk holds), a refusal
/// when the store asked for a batch that moonpool refuses.
pub(super) fn commit_failed(what: &str, error: CommitError) -> io::Error {
    match error {
        CommitError::Io { .. } | CommitError::Poisoned | CommitError::CopyChanged { .. } => {
            failed(what, error)
        }
        CommitError::BelowFloor { .. }
        | CommitError::MetaTooLarge { .. }
        | CommitError::BatchTooLarge => refused(what, error),
    }
}

/// The error of a read: a failure when the provider failed, a refusal when
/// the record is damaged or gone.
pub(super) fn read_failed(what: &str, error: ReadError) -> io::Error {
    match error {
        ReadError::Io(_) => failed(what, error),
        ReadError::Damaged { .. } | ReadError::Empty { .. } => refused(what, error),
    }
}

/// Does `error` of a store of this crate refuse the store, so that, on a
/// device whose damage stays, a load that runs again gives the same
/// error? A store refuses on evidence of damage that it does not guess about, and on a broken rule of the store.
/// Any other error is an operating failure: the program stops the task (a
/// task never writes again after a failed write, fsyncgate) and loads the
/// store again, which reads only what the disk holds.
#[must_use]
pub fn refuses(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::InvalidData
}

/// Deletes every file of `dir`, so that a format starts from nothing: a
/// format that a crash interrupted left a part of a journal there.
pub(super) async fn clear<P: LocalStorageProvider>(provider: &P, dir: &str) -> io::Result<()> {
    let device = |e: io::Error| failed("a format does not clear its directory", e);
    if provider.exists(dir).await.map_err(device)? {
        for name in provider.list_dir(dir).await.map_err(device)? {
            provider
                .delete(&format!("{dir}/{name}"))
                .await
                .map_err(device)?;
        }
        provider.sync_dir(dir).await.map_err(device)?;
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
        Err(failed) => Err(commit_failed("a merge failed", failed)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eio() -> io::Error {
        io::Error::from_raw_os_error(5)
    }

    #[test]
    fn a_failed_device_call_does_not_refuse() {
        assert!(!refuses(&open_failed("open", OpenError::Io(eio()))));
        assert!(!refuses(&commit_failed(
            "commit",
            CommitError::Io {
                error: eio(),
                durable: moonpool_journal::Durable::Unknown,
            }
        )));
        assert!(!refuses(&commit_failed("commit", CommitError::Poisoned)));
        assert!(!refuses(&read_failed("read", ReadError::Io(eio()))));
        assert!(!refuses(&failed("replay", eio())));
    }

    #[test]
    fn evidence_of_damage_refuses() {
        assert!(refuses(&open_failed("open", OpenError::MetaLost)));
        assert!(refuses(&open_failed(
            "open",
            OpenError::LostBatch { batch: 3 }
        )));
        assert!(refuses(&open_failed(
            "open",
            OpenError::DoubleFault { batch: 3, index: 0 }
        )));
        assert!(refuses(&read_failed(
            "read",
            ReadError::Empty { position: 7 }
        )));
    }

    #[test]
    fn a_broken_rule_of_the_store_refuses() {
        assert!(refuses(&commit_failed(
            "commit",
            CommitError::BatchTooLarge
        )));
        assert!(refuses(&commit_failed(
            "commit",
            CommitError::BelowFloor {
                position: 1,
                floor: 2
            }
        )));
        assert!(refuses(&refused("a store", "it persists before a load")));
    }
}
