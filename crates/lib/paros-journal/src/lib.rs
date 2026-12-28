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
//! - [`measured`]: a storage and a network that count what a task does, for
//!   any output of `paros-metrics`.
//! - [`numbers`]: what a node and a controller count of themselves.
//! - [`wire`]: the calls of the protocol between the tasks and the
//!   handles.
//! - [`shard`]: what the journal declares to a simulation with `shard!`:
//!   which nodes hold its data now, and during a move.
//!
//! The example `examples/journal.rs` runs three nodes, three matchmakers
//! and one handle in one process, on a storage and a network in memory and
//! a small executor of its own.
//!
//! The leader of the journal says who writes it: one writer that claimed it
//! ([`handle::Handle::set_leader`]), or anyone while nobody leads, as on a
//! new journal.
//!
//! This version is for the simulation only: one journal, a majority, and a
//! fixed set of matchmakers. The nodes change: an
//! operator moves the journal onto spare nodes and retires the nodes that
//! left ([`handle::Handle::reconfigure`], [`handle::Handle::retire`]). The
//! only crate outside the workspace is `moonpool-buggify`: its `hint!`
//! marks name the moments where a simulation may crash a task, and its
//! `shard!` declarations tell a simulation which tasks hold the data. Both
//! do nothing outside a simulation. With the `assertions` feature (on by
//! default), `moonpool-assertions` marks the paths that a simulation must
//! reach (`probe!`); a mark only observes.

#[macro_use]
mod probe;

pub mod config;
pub mod handle;
pub mod measured;
pub mod numbers;
pub mod ports;
mod race;
pub mod shard;
mod silence;
pub mod task;
pub mod wire;
