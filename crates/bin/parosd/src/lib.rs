//! **parosd**: the machine of a cell.
//!
//! - [`machine`]: what one process does, [`machine::run`].
//! - [`flags`]: the command line of the program `parosd`.
//! - [`answer`]: the answer to each call of `paros_protocol`, a pure
//!   function of the cell.
//! - [`join`]: the two calls that bring a machine in the cell.
//! - [`controller`]: the controller of the cell, which one elected machine
//!   runs.
//! - [`metrics`]: the numbers of a machine.
//! - [`place`]: which namespaces the cell of the machine has.
//! - `follow`: the reader of the control journal.
//! - [`watch`]: what a program sees of the disk and of the tasks of its
//!   machine.
//!
//! The machine runs the two journals of the cell and every journal that the
//! control journal books on it. One machine is also the controller.

pub mod answer;
pub mod controller;
mod copied;
mod copies;
mod decisions;
mod disk;
mod events;
pub mod flags;
mod follow;
mod helpers;
pub mod join;
mod journal;
pub mod load;
pub mod machine;
pub mod metrics;
mod parked;
pub mod place;
mod register;
mod shown;
mod tasks;
pub mod watch;

pub use controller::{Machinery, run_cell_controller};
pub use machine::{MachineError, Settings, run};
pub use watch::{CellJournal, Found, Reports, Watch};
