//! The store of the round of a node's handover: [`RoundStore`].

use std::io;

use moonpool_core::LocalStorageProvider;
use moonpool_journal::{Batch, Journal, JournalConfig, JournalId};
use paros_journal::ports::Storage;
use paros_journal::task::HandoverRound;

use super::files::{clear, commit_failed, open_failed, publish, refused};

/// The round of the decree of a node's handover, in the metainfo of a
/// moonpool journal of its own in directory `dir`: eight bytes,
/// little-endian. Each write replaces it.
pub struct RoundStore<P: LocalStorageProvider> {
    provider: P,
    dir: String,
    id: JournalId,
    config: JournalConfig,
    /// The open journal, from the last load.
    open: Option<Journal<P>>,
}

impl<P: LocalStorageProvider> RoundStore<P> {
    /// The store in `dir`, with the moonpool journal `id`. It reads nothing
    /// before [`Storage::load`].
    #[must_use]
    pub fn new(provider: P, dir: &str, id: JournalId, config: JournalConfig) -> Self {
        Self {
            provider,
            dir: dir.to_string(),
            id,
            config,
            open: None,
        }
    }

    /// Formats the store of a new node: it deletes what `dir` holds, then
    /// creates the journal at round 0. The store is formatted when this
    /// returns.
    ///
    /// # Errors
    ///
    /// The provider failed.
    pub async fn format(
        provider: P,
        dir: &str,
        id: JournalId,
        config: JournalConfig,
    ) -> io::Result<()> {
        clear(&provider, dir).await?;
        Journal::create(provider, dir, id, config, &0_u64.to_le_bytes())
            .await
            .map_err(|e| open_failed("the round store of a node cannot be formatted", e))?;
        Ok(())
    }
}

impl<P: LocalStorageProvider> Storage for RoundStore<P> {
    type Image = HandoverRound;
    type Write = HandoverRound;

    async fn load(&mut self) -> io::Result<HandoverRound> {
        self.open = None;
        let opened = Journal::open(self.provider.clone(), &self.dir, self.id, self.config)
            .await
            .map_err(|e| open_failed("the round store of a node does not open", e))?;
        let Some((mut journal, _recovery)) = opened else {
            return Err(refused(
                "the round store of a node",
                "it was never formatted",
            ));
        };
        publish(&mut journal, self.id);
        let bytes: [u8; 8] = journal
            .meta()
            .try_into()
            .map_err(|e| refused("the round store of a node", e))?;
        self.open = Some(journal);
        Ok(HandoverRound(u64::from_le_bytes(bytes)))
    }

    async fn persist(&mut self, writes: &[HandoverRound]) -> io::Result<()> {
        let Some(journal) = &mut self.open else {
            return Err(refused("a round store", "it persists before a load"));
        };
        let Some(HandoverRound(round)) = writes.last() else {
            return Ok(());
        };
        let mut batch = Batch::new();
        batch.set_meta(round.to_le_bytes().to_vec());
        let committed = journal.commit(batch).await;
        if let Err(failed) = committed {
            // The journal is poisoned: the next load opens it again.
            self.open = None;
            return Err(commit_failed("the round of a node did not commit", failed));
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests;
