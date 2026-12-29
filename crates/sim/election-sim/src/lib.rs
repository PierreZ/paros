//! **election-sim**: the simulation that judges the election of
//! `paros-client`.
//!
//! Three to five members run on the whole journal of journal-sim (Paxos
//! nodes, matchmakers, controllers, batchers, the simulated disk and
//! network), under the fault levels of journal-sim. The journal has many
//! writers. Each member and each register runs in a process of its own and
//! keeps nothing on a disk.
//!
//! - [`event`]: the event stream of a run, in memory outside the processes.
//! - [`truth`]: the rules of the election, written a second time.
//! - [`judge`]: the eleven judges, pure functions of the stream.
//! - [`candidate`]: the program of one member: a candidate and an observer.
//! - [`register`]: the registers, each in a process of its own.
//! - [`line`]: the line between a member, its handle and the registers: lost
//!   answers, late writes, slow checkpoints, cuts, members that cannot read, lost
//!   and old beats.
//! - [`planted`]: the planted breaks, each of which a judge must turn red.
//! - [`settled`]: what a settled election is, for the end of a run.
//! - [`workload`]: the phases of a run, and the new candidate at its end.
//! - [`system`]: the journal and the members, as one system of journal-sim.

pub mod candidate;
pub mod event;
pub mod judge;
pub mod line;
pub mod planted;
pub mod register;
pub mod settled;
pub mod system;
pub mod truth;
pub mod workload;

use journal_sim::campaign::Report;
use journal_sim::level::Level;

/// A candidate won the turn before the faults stopped.
const WON_UNDER_FAULTS: &str = "won while the faults run";

/// The journal let records go before the faults stopped.
const CUT_UNDER_FAULTS: &str = "truncate landed while the faults run";

/// The members did all the work of the run before the faults stopped.
const DONE_UNDER_FAULTS: &str = "all of the work done while the faults run";

/// The journal held a small set of registers from before the run.
const SMALL_SET: &str = "small set of registers from before";

/// What the members and the journal must do on some seed of a campaign, at
/// every level.
const MOVES: [&str; 40] = [
    WON_UNDER_FAULTS,
    CUT_UNDER_FAULTS,
    DONE_UNDER_FAULTS,
    // The candidates.
    "won",
    "leader resigned",
    "resigned while it waited",
    "gave up a wait",
    "forgot its session",
    "gone for good",
    "term ended by another",
    "term lost by silence",
    "question with no answer",
    candidate::STOPPED,
    // The records.
    "joined",
    "second join",
    "resigned",
    "ended by another",
    "record of an ended session",
    // The line and the nemesis.
    "leader cut",
    "leader cut from the registers",
    "read of a blind member",
    "leader ended while cut",
    "answer lost",
    "late write landed",
    // The beats and the registers.
    "beat lost",
    "old beat came again",
    register::AGAIN,
    "beat of the nemesis",
    "register away",
    "register gone for good",
    "registers taken out",
    "registers taken in",
    SMALL_SET,
    "write of the nemesis",
    // The checkpoints.
    "checkpoint at its place",
    "checkpoint behind another record",
    "checkpoint taken",
    "checkpoint taken behind another record",
    "truncate",
    "truncate with no answer",
];

/// The moves that some seed of a campaign must do at `level`.
#[must_use]
pub fn must_reach(level: Level) -> Vec<&'static str> {
    // From level longdown on, the power of a whole group goes too, so a fault
    // restarts a candidate on most seeds. The faults of the levels below
    // restart few.
    let restarts = (level >= Level::LongDown).then_some("candidate restarted");
    MOVES.into_iter().chain(restarts).collect()
}

/// The moves that no seed of the campaign `report` did: a judge that reads
/// no such move proves nothing about it.
#[must_use]
pub fn unreached(report: &Report) -> Vec<&'static str> {
    let mut must = must_reach(report.level);
    must.retain(|kind| report.answered(kind) == 0);
    must
}
