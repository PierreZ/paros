//! **parosd**: the machine of a cell.
//!
//! - [`machine`]: what one process does, [`machine::run`].
//! - [`flags`]: the command line of the program `parosd`.
//! - [`answer`]: the answer to each call of `paros_protocol`, a pure
//!   function of the cell.
//! - [`join`]: the two calls that bring a machine in the cell.
//! - [`watch`]: what a program sees of the tasks of its machine.
//!
//! The machine runs the two journals of the cell. It does not read the
//! control journal yet, so it answers "not ready" to a call that needs the
//! state of the cell.

pub mod answer;
mod disk;
pub mod flags;
pub mod join;
pub mod machine;
mod tasks;
pub mod watch;

pub use machine::{MachineError, Settings, run};
pub use watch::{Unwatched, Watch};
