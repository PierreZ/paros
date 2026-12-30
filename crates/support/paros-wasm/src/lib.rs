//! `paros-wasm`: the site's wasm tools in one crate (#540), one cargo
//! feature per tool.
//!
//! - [`paxos`] (feature `paxos`): the engine of the step-through diagrams
//!   of the site's `/paxos/` pages. It drives `paros-consensus` by hand and
//!   depends on nothing else.
//! - [`cell`] (feature `cell`): a live cell. Five to nine nodes of `parosd` and the
//!   commands of `parosctl` run on the simulated world of moonpool.
//!
//! Each tool is built alone into its own `.wasm` bundle
//! (`scripts/build-wasm.sh`), and adds no wasm-only protocol path: the code it runs is the code
//! paros ships.

#[cfg(feature = "cell")]
pub mod cell;

#[cfg(feature = "paxos")]
pub mod steps;

#[cfg(feature = "paxos")]
pub mod paxos;
