//! Clients of a cell of five real machines ([`parosd::run`]), on the simulated
//! network and disks of moonpool-sim.
//!
//! - [`bench`]: the load generator `paros-bench`.
//! - [`cell`]: the machines, their faults and how a seed runs.
//! - [`journal_calls`]: two clients that write and read one journal.
//! - [`scenarios`]: the scenarios of `docs/design/cell.md` that belong to the
//!   client.
//! - [`slow_disk`]: a machine whose disk is slow to make a store.

mod bench;
mod cell;
mod journal_calls;
mod scenarios;
mod slow_disk;
