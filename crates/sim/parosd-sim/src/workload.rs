//! The one workload: a few clients make random calls, with swarm testing.
//!
//! Each seed draws which operations the clients use (moonpool's swarm of
//! operations), so a seed with only writes and leader changes happens as
//! often as a seed with every operation. The clients:
//!
//! - draw a fresh leader uuid and call `SetLeader` with the leader they last
//!   saw;
//! - write small batches at the `next_seq` they last saw, under the leader
//!   they believe current, so that many writes are refused, and some are
//!   accepted;
//! - read from a random position at or after the `first_seq` they last saw;
//! - truncate to a random position below the `next_seq` they last saw;
//! - send a call again with the same call id when its answer was
//!   [`Answer::Unknown`] ([`Fault::Repeat`]).
//!
//! The clients run while the faults run. Then the workload emits
//! [`Event::Quiet`] and makes the last reads: it reads the whole journal
//! from `first_seq`, and retries each read until it has an answer, so that
//! the judges can finish. A system that never answers in the quiet check
//! fails the seed: the quiet check is where liveness is judged.
//!
//! Every call and every answer is an event of the stream ([`Event::emit`]).
//!
//! [`Answer::Unknown`]: crate::operation::Answer::Unknown
//! [`Fault::Repeat`]: crate::fault::Fault::Repeat
//! [`Event::Quiet`]: crate::event::Event::Quiet
//! [`Event::emit`]: crate::event::Event::emit

use async_trait::async_trait;
use moonpool_sim::{SimContext, SimulationResult, Workload};

use crate::system::SystemUnderTest;

/// The operations the swarm draws from. Each seed turns on a subset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OperationKind {
    /// `Write` a small batch.
    Write,
    /// `Read` from a position.
    Read,
    /// `Truncate` below the last seen `next_seq`.
    Truncate,
    /// `SetLeader` to a fresh uuid.
    SetLeader,
    /// Send a call again after an [`Unknown`](crate::operation::Answer::Unknown) answer.
    Retry,
}

impl OperationKind {
    /// Every kind, in the order of this enum.
    pub const ALL: [Self; 5] = [
        Self::Write,
        Self::Read,
        Self::Truncate,
        Self::SetLeader,
        Self::Retry,
    ];
}

/// The workload that drives a [`SystemUnderTest`] and writes the event
/// stream.
pub struct JournalWorkload<S: SystemUnderTest> {
    system: std::sync::Arc<S>,
    clients: u32,
}

impl<S: SystemUnderTest> JournalWorkload<S> {
    /// A workload with `clients` clients of `system`.
    #[must_use]
    pub fn new(system: std::sync::Arc<S>, clients: u32) -> Self {
        todo!()
    }
}

#[async_trait]
impl<S: SystemUnderTest> Workload for JournalWorkload<S> {
    fn name(&self) -> &'static str {
        "parosd workload"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        todo!()
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        todo!()
    }
}
