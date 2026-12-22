//! **paros-control-moonpool**: the calls of a cell on moonpool-rpc, and
//! the client.
//!
//! - [`service`]: the calls that a machine serves, as typed interfaces, and
//!   the one call at a fixed endpoint, [`WhereIs`].
//! - [`answer`]: the answer to each call, a pure function of the cell.
//! - [`client`]: [`Client`], with `create`, `open` and `list`.
//!
//! The rules of a cell are in `paros_control::cell`. The crate runs no
//! machine: the program that serves the calls comes later.

pub mod answer;
pub mod client;
pub mod service;

pub use client::{Client, ClientError, Patience, rpc_config};
pub use service::{Catalog, Controller, WHERE_IS, WhereIs};
