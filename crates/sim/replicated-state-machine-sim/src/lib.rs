//! **replicated-state-machine-sim**: the simulation that judges a state
//! kept on a paros journal.
//!
//! Two to four members of `paros-replicated-state-machine` run on the whole
//! journal of journal-sim (Paxos nodes, matchmakers, controllers, batchers,
//! the simulated disk and network), under the fault levels of journal-sim.
//! The journal has one writer, or many. Each member runs in a process of its own and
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
//! - [`line`]: the line between a member and its handle: it loses writes and
//!   answers.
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
pub mod reading;
pub mod system;
pub mod workload;

use journal_sim::campaign::Report;
use journal_sim::level::Level;
use journal_sim::operation::Writers;

/// A member learned that its transfer applied before the faults stopped.
const APPLIED_UNDER_FAULTS: &str = "applied while the faults run";

/// A call of a member wrote a checkpoint, or found one that the fold took.
const CHECKPOINT: &str = "checkpoint";

/// The members did all the work of the run before the faults stopped.
const DONE_UNDER_FAULTS: &str = "all of the work done while the faults run";

/// What the members must do on some seed of a campaign, at every level and
/// in both writer modes.
const MOVES: [&str; 15] = [
    APPLIED_UNDER_FAULTS,
    DONE_UNDER_FAULTS,
    "applied",
    "refused by the ledger",
    CHECKPOINT,
    "truncate",
    "truncate found by a read",
    "truncate with no answer",
    "new member from a checkpoint",
    "foreign records",
    "record too large",
    "outcome jumped",
    "transfer of a turn found later",
    "checkpoint of a turn found later",
    "checkpoint went on after a lost answer",
];

/// The same, on a journal with one writer.
const ONE_MOVES: [&str; 10] = [
    "led",
    "deposed",
    "proposal with no writer",
    "checkpoint cut by another writer",
    "settled as refused",
    "lead found again",
    "led with a late fold",
    "checkpoint of a deposed member that read on",
    "checkpoint ended after a depose",
    "settled by a read",
];

/// The same, on a journal with many writers.
const MANY_MOVES: [&str; 11] = [
    "command inside a checkpoint",
    "checkpoint behind another record",
    "checkpoint across another one",
    "end of an older checkpoint",
    "run dropped by one too many",
    "checkpoint dropped",
    "checkpoint taken after a dropped one",
    "truncate to a checkpoint behind another record",
    "new member from a checkpoint behind a command",
    "lead with many writers",
    "checkpoint write landed after a read",
];

/// What the members must do on some seed, at every level that takes
/// processes down, in both writer modes.
const FAULTY_MOVES: [&str; 1] = ["write with no answer"];

/// The same, on a journal with one writer.
const ONE_FAULTY_MOVES: [&str; 8] = [
    "settled",
    "settled a checkpoint write",
    "settled a write that had not landed",
    "settled with no outcome",
    "proposal while a write waits",
    "truncate while a write waits",
    "checkpoint write with no answer",
    "found after a depose",
];

/// The same, on a journal with many writers.
const MANY_FAULTY_MOVES: [&str; 3] = [
    "sent again, applied now",
    "sent again, applied before",
    "checkpoint with no answer",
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

/// The moves that some seed of a campaign must do at `level`, on a journal in the
/// writer mode `writers`.
#[must_use]
pub fn must_reach(level: Level, writers: Writers) -> Vec<&'static str> {
    let (moves, faulty): (&[_], &[_]) = match writers {
        Writers::One => (&ONE_MOVES, &ONE_FAULTY_MOVES),
        Writers::Many => (&MANY_MOVES, &MANY_FAULTY_MOVES),
    };
    let mut must = [&MOVES, moves].concat();
    if level >= Level::Reboot {
        must.extend(FAULTY_MOVES.iter().chain(faulty));
        must.push(restart(level));
    }
    must
}

/// The moves that no seed of the campaign `report` did, on a journal in the
/// writer mode `writers`: a judge that reads no such move proves nothing
/// about it.
#[must_use]
pub fn unreached(report: &Report, writers: Writers) -> Vec<&'static str> {
    let mut must = must_reach(report.level, writers);
    must.retain(|kind| report.answered(kind) == 0);
    must
}
