//! **paros-control**: the control level of parosd, one module for each
//! level.
//!
//! - [`cell`]: a group of machines that serves journals by name.
//!
//! The crate is pure: no runtime, no I/O, no clock and no random value. A
//! program brings those, and paros-control-moonpool brings the calls of a
//! cell on moonpool-rpc.

pub mod cell;
