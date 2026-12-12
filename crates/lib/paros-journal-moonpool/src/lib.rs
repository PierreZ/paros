//! **paros-journal-moonpool**: the moonpool side of paros-journal.
//!
//! paros-journal reaches the outside through four traits. This crate
//! implements three of them on moonpool:
//!
//! - [`network`]: the network on moonpool-rpc. The program owns its
//!   runtime and gives its handle to [`JournalRpc::register`]; each task
//!   gets an [`RpcNetwork`]. Each kind of packet of the journal has its
//!   one-way method ([`methods`], thirteen of them) on a well-known endpoint, so
//!   a task keeps its address across a restart. A request is one protobuf
//!   `Envelope` (journal, task, body); the body is the packet in postcard.
//! - [`time`]: the clock and the random values on the moonpool providers.
//! - [`address`](mod@address): the address of a task, `ip:port/task`.
//! - [`frame`]: the largest frame of a packet of a journal
//!   ([`frame_bytes`]). Every runtime that carries the journal runs with a
//!   `max_frame_bytes` at or above it ([`rpc_config`]), and every packet
//!   fits it.
//!
//! The storage on moonpool-journal comes next (plan of stage 1, step 3).
//! This version is for the simulation only.

pub mod address;
pub mod frame;
pub mod methods;
pub mod network;
pub mod time;

pub use address::address;
pub use frame::{frame_bytes, rpc_config};
pub use network::{JournalRpc, PacketTooLarge, RpcNetwork};
pub use time::{MoonpoolClock, MoonpoolRandom};
