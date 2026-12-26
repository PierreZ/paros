//! The journal as a load sees it. A test puts a broken one in its place.

use moonpool_rpc::RpcProviders;
use paros_client::{Journal, JournalError, JournalView, Seq, Value};

/// The calls of a journal that a load makes, with the rules of [`Journal`].
#[expect(
    async_fn_in_trait,
    reason = "each role runs on the one thread of the program"
)]
pub trait Target {
    /// Makes this program the one writer.
    ///
    /// # Errors
    ///
    /// As [`Journal::take_over`].
    async fn take_over(&mut self) -> Result<JournalView, JournalError>;

    /// Writes `records` at the end, and answers the position of the first one.
    ///
    /// # Errors
    ///
    /// As [`Journal::write`].
    async fn write(&mut self, records: Vec<Value>) -> Result<Seq, JournalError>;

    /// The records from `from` that one answer carries. None is there at the end.
    ///
    /// # Errors
    ///
    /// As [`Journal::read_page`].
    async fn read(&mut self, from: Seq) -> Result<Vec<Value>, JournalError>;
}

impl<P: RpcProviders> Target for Journal<'_, P> {
    async fn take_over(&mut self) -> Result<JournalView, JournalError> {
        Journal::take_over(self).await
    }

    async fn write(&mut self, records: Vec<Value>) -> Result<Seq, JournalError> {
        Journal::write(self, records).await
    }

    async fn read(&mut self, from: Seq) -> Result<Vec<Value>, JournalError> {
        self.read_page(from, Seq(u64::MAX)).await
    }
}
