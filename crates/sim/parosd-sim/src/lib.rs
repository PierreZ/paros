//! **parosd-sim**: the simulation of a cell.
//!
//! Five machines run [`parosd::run`] on the simulated network and disks,
//! under the fault levels of journal-sim. A program runs `cell init`, stops
//! it in the middle and runs it again. Then it asks the controller of the
//! cell for journals and writes to them, while the machines crash, lose power
//! together and lose their disks.
//!
//! - [`record`]: what a run did, in memory outside the machines, and the
//!   judges that read it while the run goes on.
//! - [`watch`]: stands between the tasks of a machine and their ports.
//! - [`machine`]: the process of one machine.
//! - [`program`]: the program that forms the cell and writes to it, and the
//!   quiet tail.
//! - `chain`: the clients of a created journal, which write one hash chain, or
//!   append beside each other and claim it at times (`chain/open.rs`), and its judge.
//! - `calls`: the calls of each journal, as its machines see them, and the judges of
//!   its writers.
//! - `creator`: the part of the program that asks the controller, and the
//!   judge of its answers.
//! - [`reigns`]: what the machines did with the two journals of the cell, and
//!   the judge of the controller.
//! - [`line`]: stands between a machine and these two journals.
//! - [`beats`]: stands between a machine and the registers of the election.
//! - `journals`: the judges of journal-sim on each journal of the cell.
//! - [`neighbour`]: a second cell in the same run, and the judge that no machine serves
//!   a call for another cell.
//! - `one_universe`: the two cells in one universe, and the judge that a client finds the
//!   cell of a namespace.
//! - `newer`: the judge of a machine that reads a record of a newer version.
//! - [`numbers`]: the judge of the numbers that a machine records.
//! - `wall`: the judge of what a tenant sees of the other ones.
//! - [`ledger`]: what somebody wrote to a journal, and its judge.
//! - [`planted`]: the breaks that a judge must turn red.
//! - `status`: the judge of `parosctl status`.
//! - [`seats`]: the judge of the seats of the lost machines.
//! - [`replacements`]: every first machine loses its disk, in turn.
//! - [`rot`]: ruins one store, where the fault engine allows it.
//! - [`campaign`]: many seeds at one level.

pub mod beats;
mod calls;
pub mod campaign;
mod chain;
mod creator;
pub mod departure;
mod guest;
mod issues;
mod journals;
pub mod large_files;
pub mod ledger;
pub mod line;
mod load;
pub mod machine;
pub mod must_reach;
pub mod neighbour;
mod newer;
pub mod numbers;
mod one_universe;
pub mod planted;
pub mod program;
pub mod record;
pub mod reigns;
pub mod replacements;
pub mod rot;
pub mod seats;
pub mod shape;
mod status;
pub mod terms;
mod wall;
pub mod watch;
pub mod whole;

use std::net::SocketAddr;

use moonpool_sim::SimulationError;
use paros_control::cell::WriteLimits;

/// How many machines form the cell, if a campaign gives no other number: the
/// four members of the grid of each journal, and one spare.
pub const MACHINES: usize = 5;

/// The name of the group of the machines.
pub(crate) const GROUP: &str = "machine";

/// The write limits of the cell. The writes of the program are small.
pub(crate) const LIMITS: WriteLimits = WriteLimits {
    records: 64,
    bytes: 64 * 1024,
};

/// The address of the runtime of the machine at `ip`.
pub(crate) fn socket(ip: &str) -> SocketAddr {
    let ip = ip.parse().expect("moonpool gives each process an ip");
    SocketAddr::new(ip, 4500)
}

pub(crate) fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}
