//! The control journal of a reign: it takes a write only while the controller
//! has the turn.
//!
//! One step of the reign can make several calls, and the lease can run out
//! between two of them. So the check of rule R1 is here, just before each call
//! that changes the journal. A call that is not sent is a call with no answer:
//! the reign tries it again when the lease holds again.

use std::sync::{Mutex, MutexGuard, PoisonError};

use moonpool_core::LocalTimeProvider;
use paros_client::Lease;
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_control::cell::Turn;
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};

/// The lease of the term, a new one each time that the election gives the
/// same term again.
pub(super) struct Holding<T>(Mutex<Lease<T>>);

impl<T: LocalTimeProvider> Holding<T> {
    pub(super) fn new(lease: Lease<T>) -> Self {
        Self(Mutex::new(lease))
    }

    fn lease(&self) -> MutexGuard<'_, Lease<T>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn goes_on(&self, lease: Lease<T>) {
        *self.lease() = lease;
    }

    pub(super) fn turn(&self) -> Turn {
        let lease = self.lease();
        Turn {
            held: lease.held(),
            sent: lease.sent(),
        }
    }

    fn check(&self) -> Result<(), CallError> {
        if self.lease().held() {
            Ok(())
        } else {
            Err(CallError::Unknown)
        }
    }
}

/// `journal`, for the controller that has the turn of `holding`.
pub(super) struct Held<'a, J, T> {
    pub(super) journal: &'a J,
    pub(super) holding: &'a Holding<T>,
}

impl<J: Journal, T: LocalTimeProvider> Journal for Held<'_, J, T> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        self.holding.check()?;
        self.journal.write(leader, seq, records).await
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        self.journal.read(from, max).await
    }

    async fn set_leader(
        &self,
        new: Option<LeaderUuid>,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.holding.check()?;
        self.journal.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.holding.check()?;
        self.journal.truncate(leader, up_to, seen).await
    }
}
