//! A short list of entries that a program keeps whole or loses whole: the
//! manifest of a machine is one.
//!
//! The list only grows. An entry is at the position of its rank, and each
//! batch sets the metainfo to the count of the entries. The open so knows
//! how many entries [`EntryList::append`] returned for, and refuses the
//! list as damaged ([`is_damage`](super::is_damage)) when one is not there
//! or does not read: it never gives an older list.
//!
//! The list keeps its entries in memory, so a running list repairs its
//! disk: [`EntryList::scrub`] writes a damaged entry again.
//!
//! The list names no shard and no family of a simulation. moonpool then
//! counts a damage of its bytes as the loss of every copy on the machine,
//! which is what a program needs that can run no task without its list.

use std::io;

use moonpool_core::LocalStorageProvider;
use moonpool_journal::{Batch, ID_SIZE, Journal, JournalConfig, JournalId, ScrubError};

use super::SCRUB_BUDGET;
use super::files::{
    clear, commit, damaged, device_failed, failed, merge, open_failed, read_failed,
};

/// The id of the moonpool journal of a list. It is no store of a task: the
/// bits of its kind are zero ([`journal_id`](super::journal_id)).
const LIST: JournalId = JournalId(0x6c69_7374);

/// The open list in one directory.
pub struct EntryList<P: LocalStorageProvider> {
    journal: Journal<P>,
    entries: Vec<Vec<u8>>,
}

impl<P: LocalStorageProvider> EntryList<P> {
    /// Opens the list in `dir`. `None` when `dir` holds none, or one whose
    /// [`EntryList::format`] did not return. Give it a provider in
    /// [`Bounded`](crate::Bounded), else a hung device hangs the caller.
    ///
    /// # Errors
    ///
    /// The provider failed, or the list lost an entry
    /// ([`is_damage`](super::is_damage)).
    pub async fn open(provider: P, dir: &str, config: JournalConfig) -> io::Result<Option<Self>> {
        let opened = Journal::open(provider, dir, LIST, config).await;
        let opened = opened.map_err(|e| open_failed("a list does not open", e))?;
        let Some((mut journal, _recovery)) = opened else {
            return Ok(None);
        };
        let written = <[u8; 8]>::try_from(journal.meta())
            .map(u64::from_le_bytes)
            .map_err(|_| super::files::refused("a list", "its metainfo is no count"))?;
        let mut entries = Vec::new();
        // An entry after the count is of a batch that did not return: it is
        // whole, and the next append writes the count above it.
        for rank in 0.. {
            if rank >= written && matches!(journal.state(rank), moonpool_journal::State::Empty) {
                break;
            }
            let entry = journal.read(rank).await;
            entries.push(
                entry
                    .map_err(|e| read_failed("an entry of a list", e))?
                    .payload,
            );
        }
        Ok((!entries.is_empty()).then_some(Self { journal, entries }))
    }

    /// Makes a new list in `dir` with one entry, after it deleted what
    /// `dir` holds. The list exists once this returns.
    ///
    /// # Errors
    ///
    /// The provider failed.
    pub async fn format(
        provider: P,
        dir: &str,
        config: JournalConfig,
        first: Vec<u8>,
    ) -> io::Result<Self> {
        clear(&provider, dir).await?;
        let none = 0_u64.to_le_bytes();
        let journal = Journal::create(provider, dir, LIST, config, &none).await;
        let mut list = Self {
            journal: journal.map_err(|e| open_failed("a list cannot be formatted", e))?,
            entries: Vec::new(),
        };
        list.append(first).await?;
        Ok(list)
    }

    /// The entries, the oldest first.
    #[must_use]
    pub fn entries(&self) -> &[Vec<u8>] {
        &self.entries
    }

    /// Adds `entry` at the end. It is durable when this returns.
    ///
    /// # Errors
    ///
    /// The provider failed. The entry can be on the disk or not, so the
    /// caller opens the list again before it uses it.
    pub async fn append(&mut self, entry: Vec<u8>) -> io::Result<()> {
        self.entries.push(entry);
        self.write(&[self.entries.len() - 1]).await
    }

    /// Writes the entries of `ranks` from memory in one batch, with the
    /// count.
    async fn write(&mut self, ranks: &[usize]) -> io::Result<()> {
        let mut batch = Batch::new();
        let stamp = self.journal.last_batch() + 1;
        for &rank in ranks {
            batch.put(rank as u64, stamp, [0; ID_SIZE], self.entries[rank].clone());
        }
        batch.set_meta((self.entries.len() as u64).to_le_bytes());
        commit(&mut self.journal, batch, "a list does not take an entry").await
    }

    /// Checks a part of the list against the device, the next part at each
    /// call, and writes a damaged entry again from memory.
    ///
    /// # Errors
    ///
    /// The provider failed, or the disk holds a damage that only an open
    /// judges.
    pub async fn scrub(&mut self) -> io::Result<()> {
        let bad = match self.journal.scrub(SCRUB_BUDGET).await {
            Ok(scrub) => scrub.damaged,
            Err(error @ ScrubError::DoubleFault { .. }) => return Err(damaged("a list", error)),
            Err(ScrubError::Io(ref io)) => return Err(device_failed("a list", io, io)),
            Err(error) => return Err(failed("a list", error)),
        };
        // One batch: a failure leaves no entry repaired and another not.
        let bad: Vec<usize> = (0..self.entries.len())
            .filter(|rank| bad.iter().any(|(damaged, _)| *damaged == *rank as u64))
            .collect();
        if bad.is_empty() {
            return merge(&mut self.journal, 0).await;
        }
        self.write(&bad).await
    }
}

#[cfg(test)]
mod tests;
