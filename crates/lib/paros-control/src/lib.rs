//! **paros-control**: the control level of parosd, one module for each
//! level.
//!
//! - [`cell`]: a group of machines that serves journals by name.
//! - [`universe`]: which cell has a namespace.
//!
//! The crate is pure: no runtime, no I/O, no clock and no random value. A
//! program brings those. The calls of a cell are in paros-protocol.

pub mod cell;
pub mod universe;
