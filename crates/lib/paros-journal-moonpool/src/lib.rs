//! **paros-journal-moonpool**: the moonpool side of paros-journal.
//!
//! paros-journal reaches the outside through four traits. This crate
//! implements three of them on moonpool:
//!
//! - [`network`]: the network on moonpool-rpc. The program owns its
//!   runtime and gives its handle to [`JournalRpc::register`]; each task
//!   gets an [`RpcNetwork`]. The eight calls of the journal are protobuf
//!   messages ([`methods`]) on well-known endpoints, so a task keeps its
//!   address across a restart.
//! - [`time`]: the clock and the random values on the moonpool providers.
//! - [`address`](mod@address): the address of a task, `ip:port/task`.
//!
//! The storage on moonpool-journal comes next (plan of stage 1, step 3).
//! This version is for the simulation only.

pub mod address;
pub mod methods;
pub mod network;
pub mod time;

pub use address::address;
pub use network::{JournalRpc, RpcNetwork};
pub use time::{MoonpoolClock, MoonpoolRandom};
