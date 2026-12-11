//! **paros-journal**: a replicated journal as a library.
//!
//! A program that is not paros adds this crate, runs a few tasks, and has a
//! durable, ordered, fenced journal with four calls: write, read, set
//! leader and truncate. The journal is Matchmaker Paxos from
//! paros-consensus, as the core builds it.
//!
//! - [`config`]: the configuration of one journal: its id, the address of
//!   each task, the tunables.
//! - [`task`]: the tasks to run, one plain loop for each kind of role
//!   (a node, a matchmaker). Each loop steps its role, writes the batch,
//!   and only then sends.
//! - [`handle`]: the four calls, with their answers and refusals.
//! - [`ports`]: the four traits through which the journal reaches the
//!   outside: [`ports::Storage`], [`ports::Network`], [`ports::Clock`] and
//!   [`ports::Random`]. The library does no I/O and starts no runtime.
//! - [`wire`]: the eight calls of the protocol between the tasks and the
//!   handles.
//!
//! The example `examples/journal.rs` runs three nodes, three matchmakers
//! and one handle in one process, on a storage and a network in memory and
//! a small executor of its own.
//!
//! This version is for the simulation only: one journal, a single writer,
//! a majority, no change of members. The only crate outside the workspace is
//! `moonpool-buggify`: its `hint!` marks name the moments where a
//! simulation may crash a task, and do nothing outside a simulation.

pub mod config;
pub mod handle;
pub mod ports;
mod race;
pub mod task;
pub mod wire;
