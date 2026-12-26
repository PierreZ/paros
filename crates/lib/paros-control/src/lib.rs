//! **paros-control**: the control level of parosd, one module for each
//! level.
//!
//! - [`cell`]: a group of machines that serves journals by name.
//! - [`universe`]: which cell has a namespace, and the tenants.
//! - [`catalog`]: the journals of a namespace, by name.
//!
//! [`creation`] has the rules of a name that is written at one level and gets its
//! machines at another one.
//!
//! The crate is pure: no runtime, no I/O, no clock and no random value. A
//! program brings those. The calls of a cell are in paros-protocol.

pub mod catalog;
pub mod cell;
pub mod creation;
pub mod universe;
