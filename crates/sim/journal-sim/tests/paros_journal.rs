//! One journal of paros-journal under journal-sim, level by level: the four
//! calls work on every drawn topology, and every judge stays green, also
//! while an operator moves the journal onto spare nodes, retires the nodes
//! that left, and hands the matchmakers over to spare matchmakers.
//!
//! The network is paros-journal-moonpool on moonpool-rpc, so the faults of
//! the moonpool network reach the journal. The storage is the stand-in in
//! memory (`journal_sim::under_test::stand_in`), which is honest up to the
//! long-down level: the levels with storage faults come with the storage of
//! paros-journal-moonpool.

use journal_sim::campaign::{Campaign, Report};
use journal_sim::level::Level;
use journal_sim::under_test::ParosJournal;

/// The seeds of each level.
const SEEDS: usize = 20;

/// Runs [`SEEDS`] seeds at `level`, and checks that every seed is green and
/// that the seeds did each kind of call and each change of the operator:
/// the judges read runs that did something. A move or a handover must also
/// reach the simulation as a `shard!` move that starts and ends, and a
/// handover must end with the leader on a later matchmaker set.
fn green_at(level: Level) -> Report {
    let report = Campaign::new(ParosJournal, level).seeds(SEEDS).run();
    assert!(report.is_green(), "{report:#?}");
    for kind in [
        "written",
        "records",
        "leader",
        "trimmed",
        "move started",
        "retired",
        "handover started",
        "members after a handover",
        "shard move started",
        "shard move done",
    ] {
        assert!(
            report.answered(kind) > 0,
            "no seed got a {kind:?} answer at {level:?}: {:?}",
            report.answers
        );
    }
    report
}

/// The calm level, where the nodes booted, promised and voted through the
/// recording wrappers.
#[test]
fn the_journal_is_green_with_no_fault() {
    let report = green_at(Level::Calm);
    for kind in ["boot", "promise", "vote", "promise sent", "vote sent"] {
        assert!(
            report.recorded(kind) > 0,
            "no node recorded a {kind:?} event: {:?}",
            report.answers
        );
    }
}

/// Clean reboots and crashes of the processes.
#[test]
fn the_journal_is_green_across_reboots() {
    green_at(Level::Reboot);
}

/// Slow, lost and delayed messages, failed connects, flipped bits, and the
/// workload sends a call again. The repeated and reordered packets of the
/// fault points of paros-journal-moonpool fire at every level, this one
/// included: moonpool-sim turns `buggify!` on for each iteration.
#[test]
fn the_journal_is_green_when_messages_fail() {
    green_at(Level::Messages);
}

/// Cuts of the network and clocks that drift.
#[test]
fn the_journal_is_green_across_cuts() {
    green_at(Level::Cuts);
}

/// A process that stays down for a long time, then comes back with its
/// data.
#[test]
fn the_journal_is_green_when_a_process_stays_down() {
    green_at(Level::LongDown);
}
