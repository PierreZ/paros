//! **journal-sim**: the simulation that judges the journal of paros.
//!
//! It runs one journal, or several on the same machines, under
//! moonpool-sim: clients make the four calls
//! (`Write`, `Read`, `Truncate`, `SetLeader`), faults stay on while they
//! run, and the judges read the event stream of each journal alone. With one writer the
//! writers write one hash chain, so a hole, a swap or a lost block breaks
//! the chain that a reader folds. A seed in three of eight runs a journal
//! with many writers, where each block names its writer and its write.
//!
//! - [`operation`]: the four calls a client makes and every answer a call
//!   can get. These are the simulation's own types.
//! - [`event`]: the event stream of each journal of a run, held in a [`event::Registry`]
//!   in memory that survives every reboot.
//! - [`judge`]: the judges. Each reads the event stream and gives a
//!   [`judge::Verdict`].
//! - [`level`]: the fault levels, from no fault to every fault family.
//! - [`system`]: what a system under test gives the simulation.
//! - [`topology`] and [`runner`]: the tasks that a seed draws, where they
//!   run, and the [`runner::Recorder`] that the wrappers of a task call.
//! - [`writes`]: the write limits of a seed and the size of its blocks.
//! - [`edges`]: the calls that a careful client never makes, and the
//!   weights of the calls of a seed.
//! - [`inputs`]: the input classes of the calls and the changes, which a
//!   campaign counts to show what a run tried.
//! - [`workload`] and [`campaign`]: the one workload with swarm testing,
//!   and the run of many seeds at one level.
//! - [`end`]: the one check of the end of a run, for this simulation and for those of the
//!   libraries above the journal.
//! - [`must_reach`]: the rare paths that the nightly run must reach on
//!   some seed, each with the rule it proves.
//! - [`night`]: how many seeds of each night reached each entry, and the
//!   entries that the fewest reached.
//! - [`under_test`]: the system under test, one journal of `paros-journal`,
//!   or several on the same machines ([`under_test::journals`]), on the storage and the network of paros-journal-moonpool.
//!
//! The judges and the operations use no paros crate: they share no code
//! with what they judge. The judges are tested on hand-written histories
//! (`tests/judges.rs`, `tests/stores.rs`).

pub mod campaign;
pub mod edges;
pub mod end;
pub mod event;
pub mod helix;
pub mod inputs;
pub mod judge;
pub mod level;
pub mod longest;
pub mod must_reach;
pub mod night;
pub mod operation;
pub mod runner;
pub mod system;
pub mod topology;
pub mod under_test;
pub mod watch;
pub mod workload;
pub mod writes;
