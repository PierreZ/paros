//! **replicated-state-machine-sim**: the simulation that judges a state
//! kept on a paros journal.
//!
//! Two to four members of `paros-replicated-state-machine` run on the whole
//! journal of journal-sim (Paxos nodes, matchmakers, controllers, batchers,
//! the simulated disk and network), under the fault levels of journal-sim.
//! The journal has one writer. Each member runs in a process of its own and
//! keeps nothing on a disk: a crash loses it, and the next boot starts a new
//! member from the journal.
//!
//! - [`ledger`]: the state machine of the members: accounts, transfers, and
//!   the whole history of the transfers.
//! - [`event`]: the event stream of a run, in memory outside the processes.
//! - [`judge`]: the five judges, pure functions of the stream.
//! - [`member`]: the program of one member: its moves while the faults run,
//!   and its part of the quiet tail.
//! - [`foreign`]: the writes of a program that is no member: records that a
//!   fold must void.
//! - [`line`]: the line between a member and its handle: it loses answers.
//! - [`planted`]: the planted breaks, each of which a judge must turn red.
//! - [`workload`]: the phases of a run, and the new member at its end.
//! - [`system`]: the journal and the members, as one system of journal-sim.

pub mod event;
pub mod foreign;
pub mod judge;
pub mod ledger;
pub mod line;
pub mod member;
pub mod planted;
pub mod system;
pub mod workload;

use journal_sim::campaign::Report;
use journal_sim::level::Level;

/// What the members must do on some seed of a campaign, at every level.
const MOVES: [&str; 13] = [
    "applied",
    "refused by the ledger",
    "led",
    "deposed",
    "checkpoint",
    "truncate",
    "new member from a checkpoint",
    "foreign records",
    "proposal with no writer",
    "record too large",
    "checkpoint cut by another writer",
    "settled as refused",
    "outcome jumped",
];

/// What the members must do on some seed, at every level that takes
/// processes down.
const FAULTY_MOVES: [&str; 6] = [
    "write with no answer",
    "settled",
    "settled a checkpoint write",
    "settled with no outcome",
    "proposal while a write waits",
    "checkpoint write with no answer",
];

/// How a member restarts on some seed, at every level that takes processes
/// down. From level longdown on, the power of a whole group goes too, so a
/// fault of the process restarts a member on most seeds. The faults of the
/// levels below restart few, so there a member also stops by itself.
fn restart(level: Level) -> &'static str {
    if level >= Level::LongDown {
        "member restarted"
    } else {
        "member stopped by itself"
    }
}

/// The moves that no seed of the campaign `report` did: a judge that reads
/// no such move proves nothing about it.
#[must_use]
pub fn unreached(report: &Report) -> Vec<&'static str> {
    let faulty = FAULTY_MOVES
        .into_iter()
        .filter(|_| report.level >= Level::Reboot);
    let restart = (report.level >= Level::Reboot).then(|| restart(report.level));
    MOVES
        .into_iter()
        .chain(faulty)
        .chain(restart)
        .filter(|kind| report.answered(kind) == 0)
        .collect()
}
