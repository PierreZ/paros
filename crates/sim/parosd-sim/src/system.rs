//! What a system under test implements to be judged.
//!
//! A system is a set of machines that moonpool-sim boots, kills and
//! restarts, and a client that the workload calls. This crate knows nothing
//! else of it. Gate 1 implements it once, with the reference journal
//! ([`crate::reference`]). Gate 4 implements it with one journal of parosd.
//!
//! The machines run the production code on the moonpool providers that
//! [`SimContext`] gives them: the same code as outside the simulation, with
//! no variant for it. They report their votes as `tracing` events
//! ([`crate::event`]). The client is the one client of the journal, wrapped
//! so that each call returns an [`Answer`].

use async_trait::async_trait;
use moonpool_sim::{Process, SimContext};

use crate::fault::Contract;
use crate::operation::{Answer, Operation};

/// A journal service that the simulation runs and judges.
pub trait SystemUnderTest: Send + Sync + 'static {
    /// The name of the system, as the report and the live page show it.
    fn name(&self) -> &'static str;

    /// The faults the system survives. Every other fault stays off.
    fn contract(&self) -> Contract;

    /// How many machines the system runs on.
    fn machines(&self) -> usize;

    /// A fresh machine, for its first boot and for each boot after a kill
    /// or a restart. A machine keeps nothing in memory across boots: only
    /// its simulated disk.
    fn machine(&self) -> Box<dyn Process>;

    /// A fresh client. Each client of the workload gets its own.
    fn client(&self) -> Box<dyn JournalClient>;
}

/// The client of one journal, as the workload calls it.
#[async_trait]
pub trait JournalClient: Send + Sync + 'static {
    /// Sends one call and waits for its answer.
    ///
    /// The client gives up after its own timeout and returns
    /// [`Answer::Unknown`]. It never retries a call by itself: the workload
    /// decides when a call is sent again ([`crate::fault::Fault::Repeat`]),
    /// so that each send is an event of the stream. A retry has the same
    /// operation, and the system must see it as the same call.
    async fn call(&mut self, ctx: &SimContext, op: &Operation) -> Answer;
}
