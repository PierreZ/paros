//! One journal of paros-journal under journal-sim, level by level: the four
//! calls work on every drawn topology, and every judge stays green, also
//! while an operator moves the journal onto spare nodes, retires the nodes
//! that left, and hands the matchmakers over to spare matchmakers.
//!
//! The network is paros-journal-moonpool on moonpool-rpc, so the faults of
//! the moonpool network reach the journal. The storage is the stand-in in
//! memory (`journal_sim::under_test::stand_in`), which is honest up to the
//! wipe level: the levels with storage faults come with the storage of
//! paros-journal-moonpool. From the wipe level on, moonpool wipes the disk
//! of a process that runs Paxos nodes, and the journal must heal onto a
//! spare with nobody watching.

use journal_sim::campaign::{Campaign, Report};
use journal_sim::level::Level;
use journal_sim::under_test::ParosJournal;

/// The seeds of each level.
const SEEDS: usize = 20;

/// The seeds of the wipe level: only a seed whose swarm turns wipes on
/// wipes a disk (about half), and the operator of such a seed neither moves
/// nor retires, so the level runs more seeds to see every kind of answer.
const WIPE_SEEDS: usize = 60;

/// The seeds of the reboot level: about one seed in eight leaves an orphan
/// vote at a member and reaches its fill (5 of 40 seeds when measured), so 20
/// seeds miss it about one run in fourteen and 60 seeds about one run in
/// three thousand.
const REBOOT_SEEDS: usize = 60;

/// Runs [`SEEDS`] seeds at `level` ([`WIPE_SEEDS`] and [`REBOOT_SEEDS`] at
/// their levels), and checks that every seed is green and
/// that the seeds did each kind of call and each change of the operator:
/// the judges read runs that did something. A move or a handover must also
/// reach the simulation as a `shard!` move that starts and ends, and a
/// handover must end with the leader on a later matchmaker set.
fn green_at(level: Level) -> Report {
    let seeds = match level {
        Level::Reboot => REBOOT_SEEDS,
        _ if level >= Level::Wipe => WIPE_SEEDS,
        _ => SEEDS,
    };
    let report = Campaign::new(ParosJournal::default(), level)
        .seeds(seeds)
        .run();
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

/// Clean reboots and crashes of the processes. A leader that crashes after
/// it voted a slot alone leaves an orphan vote, and a node that holds one
/// reports it on its beat ack, so the next leader fills the slot and a read
/// at that node is served (#1709 (orphan vote blocks reads)).
#[test]
fn the_journal_is_green_across_reboots() {
    let report = green_at(Level::Reboot);
    let orphan = "beat ack: a member reports a vote past the leader's frontier";
    assert!(report.reached(orphan), "no seed reached {orphan:?}");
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

/// The disk of a process that runs Paxos nodes (never matchmakers) is
/// wiped. Its nodes never run again under their ids, and the journal
/// controller moves the journal onto a spare: the quiet tail waits until
/// the configuration in force names no wiped node.
#[test]
fn the_journal_heals_a_wiped_node() {
    let report = green_at(Level::Wipe);
    assert!(
        report.recorded("wiped") > 0,
        "no seed wiped a node: {:?}",
        report.answers
    );
}

/// The planted break: a node whose disk was wiped runs again under its old
/// id, on a disk formatted again. The judge of votes turns red, and for no
/// other reason.
#[test]
fn a_wiped_node_that_comes_back_under_its_id_turns_red() {
    let report = Campaign::new(ParosJournal::rebooking_wiped(), Level::Wipe)
        .seeds(WIPE_SEEDS)
        .run();
    assert!(
        !report.red.is_empty(),
        "no seed turned red: {:?}",
        report.answers
    );
    for red in &report.red {
        assert!(
            red.cause.contains("judge votes:")
                && red
                    .cause
                    .contains("came back under its id after its disk was wiped"),
            "red for another reason: {}",
            red.cause
        );
    }
}
