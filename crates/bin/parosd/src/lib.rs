//! **parosd**: the machine of a cell.
//!
//! - [`answer`]: the answer to each call of `paros_protocol`, a pure
//!   function of the cell.
//! - [`join`]: the two calls that bring a machine in the cell.
//!
//! The crate runs nothing yet: the loop of a machine and the program come
//! later.

pub mod answer;
pub mod join;
