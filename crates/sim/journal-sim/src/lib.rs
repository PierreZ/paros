//! **journal-sim**: the simulation that judges the journal of paros.
//!
//! It runs one journal under moonpool-sim: clients make the four calls
//! (`Write`, `Read`, `Truncate`, `SetLeader`), faults stay on while they
//! run, and four judges read one event stream. The writers write one hash
//! chain, so a hole, a swap or a lost block breaks the chain that a reader
//! folds.
//!
//! - [`operation`]: the four calls a client makes and every answer a call
//!   can get. These are the simulation's own types.
//! - [`event`]: the one event stream of a run, held in a [`event::Registry`]
//!   in memory that survives every reboot.
//! - [`judge`]: the four judges. Each reads the event stream and gives a
//!   [`judge::Verdict`].
//! - [`level`]: the fault levels, from no fault to every fault family.
//! - [`system`]: what a system under test gives the simulation.
//! - [`topology`] and [`runner`]: the tasks that a seed draws, where they
//!   run, and the [`runner::Recorder`] that the wrappers of a task call.
//! - [`workload`] and [`campaign`]: the one workload with swarm testing,
//!   and the run of many seeds at one level.
//!
//! The judges and the operations depend on no paros crate: they share no
//! code with what they judge. The judges are tested on hand-written
//! histories (`tests/judges.rs`). The system under test, one journal of
//! `paros-journal` on the moonpool adapter, comes in step 3 of the plan.

pub mod campaign;
pub mod event;
pub mod judge;
pub mod level;
pub mod operation;
pub mod runner;
pub mod system;
pub mod topology;
pub mod workload;
