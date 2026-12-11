//! **parosd-sim**: the simulation that judges parosd, gate 1 of the parosd plan.
//!
//! It holds no service code. It says what a journal service must do and how a
//! run of it is judged, before any layer of parosd exists:
//!
//! - [`operation`]: the four calls a client makes (`Write`, `Read`,
//!   `Truncate`, `SetLeader`) and every answer a call can get.
//! - [`fault`]: the faults the simulation injects, and the [`fault::Contract`]
//!   in which a system says which faults it survives.
//! - [`event`]: the one event stream of a run. The workload, the faults and the
//!   system under test write it; the judges and the live page read it.
//! - [`judge`]: the five judges. Each reads the event stream and gives a
//!   [`judge::Verdict`].
//! - [`system`]: the two traits a system under test implements to be judged.
//! - [`workload`] and [`campaign`]: the one workload with swarm testing, and
//!   the run of many seeds under moonpool-sim.
//! - [`reference`](mod@reference): a reference journal that is plainly right, and its broken
//!   copies. The judges are tested on them before any layer of parosd exists.
//!
//! The crate depends on no paros crate. The production code of parosd will
//! depend on `tracing` to report its votes ([`event`]), never on this crate.
//!
//! Every body is `todo!()`: this is a surface that Pierre reads before the
//! code is written. `README.md` gives the reading order.

// The surface branch only: every body is `todo!()`, so the arguments and the
// fields are not read yet. The build of gate 1 removes this line.
#![expect(
    unused_variables,
    dead_code,
    clippy::needless_pass_by_value,
    reason = "a surface: every body is todo!() until Pierre approves it"
)]

pub mod campaign;
pub mod event;
pub mod fault;
pub mod judge;
pub mod operation;
pub mod reference;
pub mod system;
pub mod workload;
