//! One journal of paros-journal under journal-sim, level by level: the four
//! calls work on every drawn topology, and every judge stays green, also
//! while an operator moves the journal onto spare nodes and hands the
//! matchmakers over to spare matchmakers, and the journal controller
//! retires the nodes that left.
//!
//! The network is paros-journal-moonpool on moonpool-rpc, and the storage
//! is paros-journal-moonpool on moonpool-journal on the simulated disk, so
//! the faults of the moonpool network, every reboot and every fault of the
//! disk reach the journal. From the wipe level on, moonpool wipes the disk
//! of a process that runs Paxos nodes, and the journal must heal onto a
//! spare with nobody watching. From the torn-write level on, the disk tears
//! writes at a crash and fails calls: a task whose disk fails stops, its
//! process crashes and restarts, and the task loads what its disk holds.
//! From the rot level on, the disk rots what the journal can lose: a node or
//! a matchmaker whose store refuses on damage never runs again under its
//! id, and the journal heals without it.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use journal_sim::campaign::{Campaign, RedSeed, Report};
use journal_sim::event::{CallId, Event, Registry};
use journal_sim::inputs::{CLASSES, OUTSIDE_THE_CONTRACT};
use journal_sim::level::Level;
use journal_sim::operation::{Answer, LeaderUuid, Operation, Seq, Writers};
use journal_sim::system::{Connection, JournalClient, System};
use journal_sim::under_test::crossed::Crossing;
use journal_sim::under_test::held::Late;
use journal_sim::under_test::journals::ParosJournals;
use journal_sim::under_test::lossy::Loss;
use journal_sim::under_test::planted::Break;
use journal_sim::under_test::slow_watermarks::Watermarks;
use journal_sim::under_test::writers::WriterBreak;
use journal_sim::under_test::{Aim, ParosJournal};
use journal_sim::workload::JournalWorkload;
use moonpool_sim::{SimContext, SimulationError, SimulationResult, TimeProvider, Workload, select};

/// The seeds of the calm level and of the cuts. The rarest answer is
/// "retired": about one seed in four has one at both (122 of 464 when
/// measured), so 60 seeds miss it about one run in a hundred million.
const SEEDS: usize = 60;

/// The seeds of the wipe level: only a seed whose swarm turns wipes on
/// wipes a disk (about half), so the level runs more seeds to see every
/// kind of answer and a wipe during a move of the operator.
const WIPE_SEEDS: usize = 60;

/// The seeds of the long-down level: about half its seeds start no
/// handover, since the swarm turns the operator's handovers off (23 and 20
/// of two runs of 40 seeds started none), and a handover that starts may
/// not end, so 20 seeds can end with no answer after a handover. 60 seeds
/// see one as the wipe level does.
const LONG_DOWN_SEEDS: usize = 60;

/// The seeds of the reboot level: about one seed in ten leaves an orphan
/// vote at a member and reaches its fill (8 of 80 seeds when measured, before
/// every seed of the level moved), so 20
/// seeds miss it about one run in eight, and 100 seeds about one run in
/// thirty thousand.
const REBOOT_SEEDS: usize = 100;

/// The seeds of the level with message faults, where a call is also sent
/// again: the level that asks for every input class
/// ([`journal_sim::inputs::CLASSES`]). The rarest class shows up in about
/// one seed in eight (measured on two runs of 150 seeds: at least 18 seeds
/// each), so 150 seeds miss a class about one run in two hundred million.
const MESSAGES_SEEDS: usize = 150;

/// Runs [`SEEDS`] seeds at `level` ([`WIPE_SEEDS`], [`LONG_DOWN_SEEDS`],
/// [`REBOOT_SEEDS`] and [`MESSAGES_SEEDS`] at their levels), and checks that every seed is green and that the seeds
/// did each kind of call (a write refused as too large too) and each change
/// of the operator:
/// the judges read runs that did something. A move or a handover must also
/// reach the simulation as a `shard!` move that starts and ends, and a
/// handover must end with the leader on a later matchmaker set.
fn green_at(level: Level) -> Report {
    let seeds = match level {
        Level::Reboot => REBOOT_SEEDS,
        Level::LongDown => LONG_DOWN_SEEDS,
        Level::Messages => MESSAGES_SEEDS,
        _ if level >= Level::Wipe => WIPE_SEEDS,
        _ => SEEDS,
    };
    let report = Campaign::new(ParosJournal::default(), level)
        .seeds(seeds)
        .run();
    assert!(report.is_green(), "{}\n{report:#?}", report.red_lines());
    // The judge of the quiet tail reads the reports of the tasks: a
    // campaign whose tasks report nothing judges no change.
    for kind in ["node report", "matchmaker report"] {
        assert!(
            report.recorded(kind) > 0,
            "no task recorded a {kind:?} at {level:?}: {:?}",
            report.answers
        );
    }
    // The check that every configuration in force is declared reads a
    // leader after the faults stop: a higher promise that a lost campaign
    // left behind does not turn it off.
    let declared = "journal-sim: the declared check reads a quiet leader";
    assert!(
        report.reached(declared),
        "no seed reached {declared:?} at {level:?}"
    );
    for kind in [
        "written",
        "too large",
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

/// Clean reboots and crashes of the processes, near the limit: moonpool's
/// fault engine chooses each reboot from what the shards of the journal
/// allow, and takes a majority of a set down at times, so a shard spends
/// time with room for no more loss (its edge). A leader that
/// crashes after it voted a slot alone leaves an orphan vote, and a node
/// that holds one reports it on its beat ack, so the next leader fills the
/// slot and a read at that node is served (#1709 (orphan vote blocks
/// reads)).
#[test]
fn the_journal_is_green_across_reboots() {
    let report = green_at(Level::Reboot);
    assert!(
        report.answered("shard at its edge") > 0,
        "no shard met its edge: {:?}",
        report.answers
    );
    let orphan = "beat ack: a member reports a vote past the leader's frontier";
    assert!(report.reached(orphan), "no seed reached {orphan:?}");
}

/// Slow, lost and delayed messages, failed connects, flipped bits, and the
/// workload sends a call again.
///
/// Every input class is drawn, the edges and the inputs that a careful
/// client never sends among them, and the journal gives each refusal that
/// those inputs ask for (the judge of inputs holds each one to its exact
/// refusal).
#[test]
fn the_journal_is_green_when_messages_fail() {
    let report = green_at(Level::Messages);
    let missing: Vec<&str> = CLASSES
        .iter()
        .copied()
        .filter(|class| report.answered(class) == 0)
        .collect();
    assert!(
        missing.is_empty(),
        "no seed drew the input classes {missing:?}: {:?}",
        report.answers
    );
    // The inputs outside the contract are never sent: the list names
    // them, it never excuses them.
    let drawn: Vec<&str> = OUTSIDE_THE_CONTRACT
        .iter()
        .copied()
        .filter(|class| report.answered(class) > 0)
        .collect();
    assert!(
        drawn.is_empty(),
        "seeds drew inputs outside the contract {drawn:?}: {:?}",
        report.answers
    );
    for kind in [
        "truncate refused",
        "truncated",
        "leader refused",
        "change refused: stale",
        "change refused: unchanged",
        "change refused: unknown member",
        "change refused: handing over",
        "retire waits: member",
    ] {
        assert!(
            report.answered(kind) > 0,
            "no seed got a {kind:?} answer: {:?}",
            report.answers
        );
    }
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
/// the configuration in force names no wiped node. The controllers restart
/// with no memory, and two of them act at one time, while the journal
/// heals.
///
/// No budget counts the wipes: moonpool's fault engine allows every wipe
/// that leaves each configuration that the journal declares a majority of
/// clean copies, so a seed loses more than one process.
#[test]
fn the_journal_heals_a_wiped_node() {
    let report = green_at(Level::Wipe);
    for kind in ["wiped", "seed with many wiped processes"] {
        assert!(
            report.recorded(kind) > 0,
            "no {kind:?} at the wipe level: {:?}",
            report.answers
        );
    }
    // The controllers restart (their process, or the task alone) and come
    // back with no memory, the move that heals the journal comes
    // from a controller run that started after the last wipe, and two controllers order a
    // move in the same beat: the journal still heals and no judge turns
    // red.
    for mark in [
        "journal-sim: a controller task restarted",
        "journal-sim: controllers restarted, then a heal ended",
        "journal-sim: two controllers ordered a move in the same beat",
    ] {
        assert!(report.reached(mark), "no seed reached {mark:?}");
    }
}

/// The planted break of a fault rule past the edge: the shards of the nodes
/// need no copy, so the fault engine may wipe a majority of a configuration,
/// or every spare. The journal itself does not change. A seed turns red in
/// the judge of the chain (acknowledged blocks lost) or in liveness (the
/// journal stops for good). As many seeds of the same level with the
/// journal's declarations stay green (`the_journal_heals_a_wiped_node`), so
/// the reds come from the rule.
#[test]
fn a_wipe_past_the_edge_turns_red() {
    assert_past_the_edge_turns_red(ParosJournal::past_the_edge());
}

/// Runs [`WIPE_SEEDS`] seeds of `journal`, a journal with the planted break
/// past the edge, and asserts that a seed turns red, each one in a judge
/// of the chain or of liveness.
fn assert_past_the_edge_turns_red(journal: ParosJournal) {
    let report = Campaign::new(journal, Level::Wipe).seeds(WIPE_SEEDS).run();
    assert!(
        !report.red.is_empty(),
        "no seed turned red: {:?}",
        report.answers
    );
    for red in &report.red {
        assert!(
            red.cause.contains("judge chain:") || red.cause.contains("liveness:"),
            "red for another reason, seed {} (replay it with Campaign::replay): {}",
            red.seed,
            red.cause
        );
    }
}

/// The planted break one store past the edge, on acceptor grids only: the
/// shards of each configuration need one copy fewer than the grid keeps
/// (`Keep::AllBut(f + 1)`), the node pool keeps its rule, and every seed
/// runs a grid with two spares or more. The wipes follow each other fast, so a
/// second one often comes before the grid healed the first, and a nemesis asks
/// for wipes of a whole column of the grid at one instant
/// (`under_test::column_wipe`). The fault engine may then take more stores of a
/// configuration than the grid heals, and a judge of the chain or of liveness
/// turns red (#1868 (roles in the journal), step 2). Its twin without the
/// break, [`a_grid_journal_heals_its_wipes`], is green.
#[test]
fn a_wipe_past_the_edge_turns_red_on_a_grid() {
    assert_past_the_edge_turns_red(
        ParosJournal::one_past_the_edge()
            .on_a_grid()
            .under_fast_wipes(),
    );
}

/// As many seeds of grid journals as
/// [`a_wipe_past_the_edge_turns_red_on_a_grid`], with the same nemesis and
/// without the break: every seed is green, so the red of the control comes from the rule of the
/// grid configurations.
#[test]
fn a_grid_journal_heals_its_wipes() {
    let journal = ParosJournal::default().on_a_grid().under_fast_wipes();
    let report = Campaign::new(journal, Level::Wipe).seeds(WIPE_SEEDS).run();
    assert!(report.red.is_empty(), "{:?}", report.red);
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
            "red for another reason, seed {} (replay it with Campaign::replay): {}",
            red.seed,
            red.cause
        );
    }
}

/// Torn writes at a crash, failed disk calls and a slow disk, on top of the
/// wipes.
/// A task whose disk fails never goes on: its process crashes itself and
/// restarts (fsyncgate), and every judge stays green. A refusal of a store
/// (evidence of damage) is red: no fault of this level damages what a sync
/// covered.
#[test]
fn the_journal_is_green_when_the_disk_fails() {
    let report = green_at(Level::TornWrite);
    disks_failed(&report);
}

/// Rotted, misdirected and phantom writes, and reads that fail with a
/// latent sector error, on top of the torn writes and the wipes. The node
/// stores declare each entry as a record of the shard of the nodes
/// (`record!`), so moonpool's fault engine places damage only where a
/// majority of clean copies of each entry stays. A record whose bytes rotted
/// and whose ballot survived is a faulty record of the core (CTRL): the
/// node reports it at its boot, and a leader heals it from its peers. Any
/// other damage loses the state of the task: a node never runs again under
/// its id and the controller replaces it with a spare; a matchmaker too,
/// and its owner replaces it with a spare matchmaker. Every judge stays
/// green, and the journal heals.
#[test]
fn the_journal_survives_rot() {
    let report = green_at(Level::Rot);
    disks_failed(&report);
    assert!(
        report.recorded("damaged") > 0,
        "no node lost its state to rot: {:?}",
        report.answers
    );
    for mark in [
        "journal-sim: a node store refused on damage",
        "journal-sim: a node boots with a faulty record",
    ] {
        assert!(report.reached(mark), "no seed reached {mark:?}");
    }
}

/// Every fault family, a subset drawn for each seed, with a busy CPU, a
/// slow machine and moonpool's buggify knobs: stage 1 is done when this
/// level is green.
#[test]
fn the_journal_is_green_with_every_fault() {
    let report = green_at(Level::Top);
    disks_failed(&report);
}

/// The seeds of `report` met failed disks, and wipes: a level with storage
/// faults that never failed a disk tests nothing new.
fn disks_failed(report: &Report) {
    for kind in ["disk failed", "wiped"] {
        assert!(
            report.recorded(kind) > 0,
            "no {kind:?} at {:?}: {:?}",
            report.level,
            report.answers
        );
    }
}

/// The seeds of the planted stale accept: most seeds take a stale accept at
/// the reboot level (55 of 60 seeds when measured).
const STALE_SEEDS: usize = 60;

/// The planted break of a stale accept: a node holds back one accept in two
/// from its core, at most one of each slot, and takes it late, once its durable
/// promise is above it: it writes the vote and answers it. The reboot level gives the elections
/// that raise the promise. The judge of votes turns red at the write, and
/// for no other reason.
#[test]
fn a_stale_accept_turns_red() {
    let report = Campaign::new(ParosJournal::stale_accepts(), Level::Reboot)
        .seeds(STALE_SEEDS)
        .run();
    for red in &report.red {
        assert!(
            red.cause.contains("judge votes:") && red.cause.contains("a stale accept"),
            "red for another reason, seed {} (replay it with Campaign::replay): {}",
            red.seed,
            red.cause
        );
    }
    assert!(
        !report.red.is_empty(),
        "no seed turned red at a stale accept"
    );
}

/// Runs the journal whose nodes and replicas report slots before they are
/// durable, and checks that the judge of the watermarks turns red with `rule`,
/// and that no seed turns red for another reason. Every seed of the first batch
/// was red when measured, for each of the two breaks.
fn an_early_report_turns_red(late: Late, rule: &str) {
    let red = red_until(
        ParosJournal::reports_early(late),
        Level::Reboot,
        (LOSS_SEEDS, BATCH),
        rule,
    );
    assert!(!red.is_empty(), "no seed turned red at an early report");
    for red in &red {
        assert!(
            red.cause.contains(rule),
            "red for another reason, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The planted break of a report that is durable before its slots.
#[test]
fn a_store_that_holds_a_report_before_its_slots_turns_red() {
    an_early_report_turns_red(
        Late::Learned,
        "a store holds a report above its learned slots",
    );
}

/// The planted break of a report that leaves before it is durable.
#[test]
fn a_report_that_leaves_before_its_slots_are_durable_turns_red() {
    an_early_report_turns_red(
        Late::Report,
        "a learner reports a slot that its disk does not hold",
    );
}

/// The seeds of each planted break of the stores: a seed is red when a node
/// or a matchmaker that wrote such a record boots again. Between 20 and 37
/// seeds of 100 were red when measured, so all of these are green in about
/// one run in a million. They run in batches ([`BATCH`]).
const LOSS_SEEDS: usize = 60;

/// The seeds of one batch of a control that is red on a part of its seeds:
/// it stops after the first batch with a red seed of its judge.
const BATCH: usize = 12;

/// Runs `journal` on at most `seeds` seeds, in batches of `batch`, until a
/// batch has a red seed with `cause`. Returns every red seed of the batches
/// that ran, also those with another cause: the control judges them too.
fn red_until(
    journal: ParosJournal,
    level: Level,
    (seeds, batch): (usize, usize),
    cause: &str,
) -> Vec<RedSeed> {
    let mut red = Vec::new();
    for _ in 0..seeds / batch {
        red.extend(Campaign::new(journal, level).seeds(batch).run().red);
        if red.iter().any(|red: &RedSeed| red.cause.contains(cause)) {
            break;
        }
    }
    red
}

/// Runs the journal whose stores lose the writes of kind `loss`, and checks
/// that a seed turns red in the judge of the stores, and that no seed turns
/// red without it: the judge names the loss at the boot, before it does
/// harm.
fn a_loss_of_a_store_turns_red(loss: Loss, level: Level) {
    a_loss_turns_red(ParosJournal::losing(loss), level);
}

/// As [`a_loss_of_a_store_turns_red`], for a `journal` whose stores lose writes.
fn a_loss_turns_red(journal: ParosJournal, level: Level) {
    let red = red_until(journal, level, (LOSS_SEEDS, BATCH), "judge stores:");
    assert!(
        !red.is_empty(),
        "no seed turned red on a store that loses writes: {journal:?}"
    );
    for red in &red {
        assert!(
            red.cause.contains("judge stores:") && red.cause.contains("took back"),
            "red without the judge of the stores, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The planted break of a node store that loses the promise.
#[test]
fn a_node_that_loses_its_promise_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Promise, Level::Reboot);
}

/// The planted break of a node store that loses the floor of the acceptor.
#[test]
fn a_node_that_loses_its_acceptor_floor_turns_red() {
    a_loss_of_a_store_turns_red(Loss::AcceptorFloor, Level::Reboot);
}

/// The planted break of a node store that loses the trimmed state. The rot
/// level boots a node after a trim more often than the reboot level.
#[test]
fn a_node_that_loses_its_trimmed_state_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Trimmed, Level::Rot);
}

/// The planted break of a matchmaker store that loses the GC watermark.
#[test]
fn a_matchmaker_that_loses_its_watermark_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Watermark, Level::Reboot);
}

/// The planted break of a node store that loses each vote.
#[test]
fn a_node_that_loses_its_votes_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Votes, Level::Reboot);
}

/// The planted break of a node store that loses the registration fence: no
/// client sees it.
#[test]
fn a_node_that_loses_its_fence_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Fence, Level::Reboot);
}

/// The planted break of a node store that loses the stored configuration:
/// no client sees it.
#[test]
fn a_node_that_loses_its_configuration_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Config, Level::Reboot);
}

/// The planted break of a node store that loses each learned record.
#[test]
fn a_node_that_loses_its_learned_records_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Learned, Level::Reboot);
}

/// What the core says when it stops a node or a replica that learns a chosen slot
/// again with another value (`learn` of `ColocatedNode` and of `ReplicaNode`).
const RELEARNED: &str = "is relearned with the same value";

/// The planted break of a store that gives old records back with other bytes. A
/// reader of the chain gets them, or a learner gets them first from a peer, and
/// the right bytes before or after them: the core then stops it. The seeds with a small window
/// read them.
#[test]
fn a_store_that_gives_old_records_back_with_other_bytes_turns_red() {
    let red = red_until(
        ParosJournal::losing(Loss::OldBytes),
        Level::Calm,
        (LOSS_SEEDS, BATCH),
        "judge chain:",
    );
    let by_reader = |red: &RedSeed| red.cause.contains("judge chain:");
    assert!(
        red.iter().any(by_reader),
        "no reader found the wrong old records: {red:?}"
    );
    for red in &red {
        assert!(
            by_reader(red) || red.cause.contains(RELEARNED),
            "red without the judge of the chain or the core, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The seeds of a journal on hard disks: each one takes about half a minute of
/// one core.
const HARD_DISK_SEEDS: usize = 12;

/// Disks of 100 operations each second, and no old record in memory: readers
/// read the journal while a program writes one block after the other
/// (#2311 (reads on slow disks)).
#[test]
fn readers_beside_a_writer_get_their_pages_from_hard_disks() {
    let report = Campaign::new(ParosJournal::default().on_hard_disks(), Level::Top)
        .seeds(HARD_DISK_SEEDS)
        .run();
    assert!(report.is_green(), "{}\n{report:#?}", report.red_lines());
    let mark = "journal-sim: a reader reads the journal while a program writes";
    assert!(report.reached(mark), "no seed reached {mark:?}");
}

/// A store that reads each old record with a disk call of its own: a page takes
/// longer than the call timeout, but the disk moves all that time, so each reader
/// waits for it and gets it.
#[test]
fn a_page_read_one_record_at_a_time_still_comes() {
    let journal = ParosJournal::losing(Loss::OneByOne).on_hard_disks();
    let report = Campaign::new(journal, Level::Top)
        .seeds(HARD_DISK_SEEDS)
        .run();
    assert!(report.is_green(), "{}\n{report:#?}", report.red_lines());
    let mark = "journal-sim: a read gets its answer after the call timeout";
    assert!(report.reached(mark), "no seed reached {mark:?}");
}

/// Stores with the file sizes that parosd ships: the journal loses nothing and
/// settles on them too (#2291 (extra seeds with the store sizes that ship)). Only
/// the calm runs check that a file grows: few runs at top write that much.
#[test]
fn the_journal_runs_on_the_stores_that_parosd_ships() {
    let run = |level| {
        let journal = ParosJournal::default().with_shipped_stores();
        let report = Campaign::new(journal, level).seeds(BATCH).run();
        assert!(report.is_green(), "{}\n{report:#?}", report.red_lines());
        report
    };
    let mark = "journal-sim: a store writes a file of 1 MiB";
    assert!(run(Level::Calm).reached(mark), "no seed reached {mark:?}");
    run(Level::Top);
}

/// The planted break of a node store with the file sizes that parosd ships: it
/// loses each vote.
#[test]
fn a_loss_on_the_stores_that_parosd_ships_turns_red() {
    a_loss_turns_red(
        ParosJournal::losing(Loss::Votes).with_shipped_stores(),
        Level::Reboot,
    );
}

/// Every acceptor answers a reader after the read window: the reads still end in
/// their call.
#[test]
fn watermarks_that_come_after_the_read_window_serve_the_reads() {
    let journal = ParosJournal::with_watermarks(Watermarks::Slow);
    let report = Campaign::new(journal, Level::Calm).seeds(BATCH).run();
    assert!(report.is_green(), "{}\n{report:#?}", report.red_lines());
}

/// The planted break of a handle that forgets its question after the read
/// window: no read of the quiet tail gets a page, so every seed is red.
#[test]
fn a_handle_that_forgets_a_late_watermark_turns_red() {
    let seeds = 2;
    let journal = ParosJournal::with_watermarks(Watermarks::Forgotten);
    let red = Campaign::new(journal, Level::Calm).seeds(seeds).run().red;
    assert_eq!(red.len(), seeds, "a read got its page: {red:#?}");
    for red in &red {
        assert!(
            red.cause.contains("judge answered: "),
            "red without the judge of prompt answers, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The planted break of a node store that loses the chosen index.
#[test]
fn a_node_that_loses_its_chosen_index_turns_red() {
    a_loss_of_a_store_turns_red(Loss::ChosenIndex, Level::Reboot);
}

/// The planted break of a node store that loses the highest ballot that the
/// node won: no client sees it.
#[test]
fn a_node_that_loses_its_won_ballot_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Won, Level::Reboot);
}

/// The planted break of a matchmaker store that loses its scalars.
#[test]
fn a_matchmaker_that_loses_its_scalars_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Scalars, Level::Reboot);
}

/// The planted break of a matchmaker store that loses each registration.
#[test]
fn a_matchmaker_that_loses_its_registrations_turns_red() {
    a_loss_of_a_store_turns_red(Loss::Registrations, Level::Reboot);
}

/// The planted break of a node store whose scrub knows of no damaged record
/// and says at each call that it ended a pass: the judge of the reports of a
/// whole store turns red on each seed where rot stands under such a report.
/// The rot level needs no aimed rot for it: 55 of 200 seeds were
/// red when measured, so all the batches of a red-less run come about once in
/// 10^8.
#[test]
fn a_node_whose_scrub_hides_damage_turns_red() {
    let red = red_until(
        ParosJournal::losing(Loss::Scrub),
        Level::Rot,
        (LOSS_SEEDS, BATCH),
        "reports whole over damage it never read",
    );
    assert!(
        !red.is_empty(),
        "no seed turned red for a report of a whole store"
    );
    for red in &red {
        assert!(
            red.cause
                .contains("reports whole over damage it never read"),
            "red without the judge of the reports, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The planted break of a node that lacks the base that damage took from it,
/// and whose scrub hides that: it reports its store whole below the floor that
/// it lost. The break needs no older state from a peer. That such a state ends
/// no loss is the unit test `an_older_state_ends_no_loss` of the judge, since
/// the break of that rule alone (#2068) is red on 3 seeds of 200. This one
/// is red on 29 seeds of 200, so nine batches have none less than once in ten
/// million runs.
#[test]
fn a_node_that_hides_its_lost_floor_turns_red() {
    let judge = "reports whole below the floor it lost";
    let red = red_until(
        ParosJournal::losing(Loss::LostFloor),
        Level::Rot,
        (9 * BATCH, BATCH),
        judge,
    );
    assert!(
        red.iter().any(|red| red.cause.contains(judge)),
        "no seed turned red for a report below the lost floor"
    );
    for red in &red {
        // The scrub also hides the damaged records of a node that lacks its
        // base: the other rule of the same judge.
        assert!(
            red.cause.contains("a node reports whole"),
            "red without the judge of the reports, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The seeds of each planted break of a change: about one seed in three
/// draws the change that a break keeps from ending (6 of 20 seeds for the
/// handover and 35 of 96 for the move when measured), so 40 seeds miss it
/// in one run in a million at most.
const PLANTED_SEEDS: usize = 40;

/// Runs the planted break `planted` at the calm level, and checks that a
/// seed turns red in the judge of the quiet tail for `rule`, and that no
/// seed turns red without that judge. A seed that does not draw the change
/// that the break keeps from ending stays green.
fn a_change_that_never_ends_turns_red(planted: Break, rule: &str) {
    a_change_turns_red_in(planted, PLANTED_SEEDS, &[rule]);
}

/// Runs the planted break `planted` at the calm level over `seeds` seeds, and
/// checks that a seed turns red in the judge of the quiet tail for one of
/// `rules`, and that no seed turns red without that judge.
fn a_change_turns_red_in(planted: Break, seeds: usize, rules: &[&str]) {
    let report = Campaign::new(ParosJournal::planted(planted), Level::Calm)
        .seeds(seeds)
        .run();
    assert!(
        report
            .red
            .iter()
            .any(|red| rules.iter().any(|rule| red.cause.contains(rule))),
        "no seed turned red for {rules:?}: {:?}",
        report.red
    );
    for red in &report.red {
        assert!(
            red.cause.contains("judge settle:"),
            "red without the judge of the quiet tail: {}",
            red.cause
        );
    }
}

/// The planted break of a move that never ends: the leader's garbage
/// collection never reaches a matchmaker, so the configuration before the
/// move stays in force.
#[test]
fn a_move_that_never_ends_turns_red() {
    a_change_that_never_ends_turns_red(Break::StuckMove, "a move did not end");
}

/// The planted break of a retirement that answers "checking" for ever: the
/// check of the registrations never reaches a matchmaker, so a node that
/// the operator asked to retire never retires.
#[test]
fn a_retirement_that_never_ends_turns_red() {
    a_change_that_never_ends_turns_red(Break::EndlessCheck, "asked to retire, and did not retire");
}

/// The planted break of a controller that ignores the ask to leave. Rule 11 of
/// the judge of the quiet tail has two signs of it: the node is still a member
/// although a spare can take its place, or a move of the operator took it out
/// of the members and nothing retires it (the controller counts it as a spare).
/// In a journal whose operator moves the members, the second sign is the
/// common one.
#[test]
fn a_member_that_never_leaves_turns_red() {
    a_change_turns_red_in(
        Break::DeafToLeaves,
        LEAVE_SEEDS,
        &["must leave, and spares", "had to leave, and did not retire"],
    );
}

/// The seeds of the planted break of a member that never leaves. The operator
/// asks a member to leave only while a spare to retire stays (the change edge
/// `LeaveMember` of the workload): 21 of 160 calm seeds turned red when measured,
/// so 100 seeds miss it in about one run in a million.
const LEAVE_SEEDS: usize = 100;

/// The planted break of a controller that ignores the ask of a matchmaker to leave:
/// no controller releases it, so it never ends.
#[test]
fn a_matchmaker_that_never_leaves_turns_red() {
    a_change_that_never_ends_turns_red(
        Break::DeafToMatchmakerLeaves,
        "had to leave, and did not end on a release",
    );
}

/// The planted break of a matchmaker that ends as soon as its program wants it out,
/// before the set in force went on without it.
#[test]
fn a_matchmaker_that_ends_while_a_set_needs_it_turns_red() {
    let report = Campaign::new(ParosJournal::planted(Break::EndsWhenAsked), Level::Calm)
        .seeds(PLANTED_SEEDS)
        .run();
    assert!(
        report
            .red
            .iter()
            .any(|red| red.cause.contains("ended on a release, and the set chosen")),
        "no seed turned red in the judge of the released matchmakers: {:?}",
        report.red
    );
}

/// The seeds of a controller that hears silent nodes, at most: 3 of 60 seeds were red
/// when measured, so 240 seeds miss it about once in 200 000 runs.
const HEARS_SEEDS: usize = 240;

/// The planted break of a controller that takes a silent node for one that answers: it
/// replaces a member that works while another one is silent. Every seed has five
/// members and three spares, so that a member can leave.
#[test]
fn a_member_that_leaves_while_another_is_silent_turns_red() {
    let cause = "gives up a member that works only while";
    let red = red_until(
        ParosJournal::planted(Break::HearsTheSilent).of_five(Aim::SlowLeaver),
        Level::Cuts,
        (HEARS_SEEDS, BATCH),
        cause,
    );
    assert!(
        red.iter().any(|red| red.cause.contains(cause)),
        "no seed turned red for {cause:?}: {red:?}"
    );
}

/// The planted break of a handover left half done: the decree of the
/// successor never reaches a matchmaker, so the set stays stopped with no
/// successor.
#[test]
fn a_handover_left_half_done_turns_red() {
    a_change_that_never_ends_turns_red(Break::HalfHandover, "a handover was left half done");
}

/// The planted break of lost pages: a handover hands over the first page of
/// its bootstrap and no later one, with a registry page of one, so no
/// target of a registry of more than one page holds the bootstrap. Without
/// the pages that come after the first (#1873 (page the handover
/// registry)), the handover is left half done.
#[test]
fn a_handover_whose_pages_are_lost_turns_red() {
    a_change_that_never_ends_turns_red(Break::LostPage, "a handover was left half done");
}

/// The seeds of a leader that keeps its old list, at most: 27 of 96 seeds were
/// red when measured, so 60 seeds miss it about once in a hundred million runs.
const OLD_LIST_SEEDS: usize = 5 * BATCH;

/// The seeds of a leader that keeps the old replicas, at most: 19 of 240 seeds were
/// red when measured, so 120 seeds miss it about once in 20 000 runs.
const OLD_REPLICAS_SEEDS: usize = 10 * BATCH;

/// Runs the journal with `planted`, a node that knows a new place and goes on with
/// the old one: a seed turns red in the judge of the places, and none without it.
fn a_node_that_keeps_an_old_place_turns_red(planted: Break, level: Level, seeds: usize) {
    let red = red_until(
        ParosJournal::planted(planted),
        level,
        (seeds, BATCH),
        "judge places:",
    );
    assert!(
        red.iter().any(|red| red.cause.contains("judge places:")),
        "no seed turned red for {planted:?}: {red:?}"
    );
    for red in &red {
        assert!(
            red.cause.contains("judge places:"),
            "red without the judge of the places, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The planted break of a node that keeps its old list of the proxy leaders:
/// it hears that a proxy leader has a new place, and it goes on handing slots
/// to the old one (#2286 (replace dead roles)).
#[test]
fn a_leader_that_keeps_the_old_list_turns_red() {
    a_node_that_keeps_an_old_place_turns_red(Break::KeepsOldList, Level::Reboot, OLD_LIST_SEEDS);
}

/// The planted break of a node that does not hear where a replica says that it is:
/// a leader goes on with the old store of the replica.
#[test]
fn a_leader_that_keeps_the_old_replicas_turns_red() {
    a_node_that_keeps_an_old_place_turns_red(
        Break::KeepsOldReplicas,
        Level::Top,
        OLD_REPLICAS_SEEDS,
    );
}

/// The seeds of a member that never learns the log. The judge named it in 10
/// of 48 seeds when measured, so 60 seeds miss it about one run in a million.
/// A seed that moves the member is red for the move instead: the old
/// configuration ends only once `f + 1` nodes and the leader learned the log.
const LAG_SEEDS: usize = 60;

/// The seeds of one batch of that member. A red seed runs its whole quiet
/// tail, so the batch is small.
const LAG_BATCH: usize = 4;

/// The planted break of a member that never learns the log: node 1 never
/// hears what was chosen. It votes and follows the leader, so only the quiet
/// tail shows it.
#[test]
fn a_member_that_never_learns_the_log_turns_red() {
    let red = red_until(
        ParosJournal::planted(Break::Lag),
        Level::Calm,
        (LAG_SEEDS, LAG_BATCH),
        "did not learn the log",
    );
    assert!(
        red.iter()
            .any(|red| red.cause.contains("did not learn the log")),
        "no seed turned red for a member that never learns the log: {red:?}"
    );
    for red in &red {
        assert!(
            red.cause.contains("judge settle:"),
            "red without the judge of the quiet tail: {}",
            red.cause
        );
    }
}

/// The planted break of a replica that never learns the log: replica 0 hears no
/// chosen slot. The other replicas answer each client that sends again, so
/// only the quiet tail shows it. The judge named it in 45 of 48 seeds when
/// measured, so a batch with no such seed is under one in a billion.
#[test]
fn a_replica_that_never_learns_the_log_turns_red() {
    let red = red_until(
        ParosJournal::planted(Break::ReplicaLag),
        Level::Calm,
        (BATCH, BATCH),
        "judge settle:",
    );
    let named = |red: &RedSeed| red.cause.contains("did not learn the log up to");
    assert!(
        red.iter()
            .any(|red| red.cause.contains("replicas [(") && named(red)),
        "no seed turned red for a replica that never learns the log: {red:?}"
    );
    for red in &red {
        assert!(
            red.cause.contains("judge settle:"),
            "red without the judge of the quiet tail: {}",
            red.cause
        );
    }
}

/// The seeds of the control of a replica tier that never has its copies. The
/// wait of the quiet tail named it in 23 of 48 seeds when measured, so 60 seeds
/// miss it about one run in 10^17. The others have no replica tier, or the tail
/// looked just after the journal declared its true replicas.
const EMPTY_REPLICA_SEEDS: usize = 60;

/// The planted break of a replica tier that never has its clean copies: it
/// also names machines that hold no replica. Each rule of the judge holds, so
/// only the wait of the quiet tail for the copies names it, before the check of
/// moonpool at the end of the run.
#[test]
fn a_replica_tier_that_never_has_its_copies_turns_red() {
    let short = "shard `journal 1 replicas` keeps";
    let red = red_until(
        ParosJournal::planted(Break::EmptyReplica),
        Level::Calm,
        (EMPTY_REPLICA_SEEDS, BATCH),
        short,
    );
    let named = |red: &RedSeed| {
        red.cause.contains(short) && red.cause.contains("liveness: the run did not settle")
    };
    assert!(
        red.iter().any(named),
        "no seed turned red for a replica tier with a copy missing: {red:?}"
    );
    for red in &red {
        // The journal can declare its true replicas just before the check of
        // moonpool, which then passes on a seed that the tail named.
        assert!(
            named(red) || red.cause.contains("every shard is back within its rule"),
            "red for another cause than the missing copies, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The seeds of the green twins of the aimed loss and of the late move, and the
/// seeds of one batch of a control. In 21 of 80 seeds of the first twin, a strike
/// took the only two learners of a slot when measured, so 60 seeds miss it about
/// one run in eighty million.
const LEARNER_SEEDS: usize = 60;
const LEARNER_BATCH: usize = 20;

/// The planted break of a floor point that asks for two learners, whatever
/// the size of the configuration (#1968 (the floor point uses f = 1)). The
/// aimed loss lets two members of five alone learn new slots, then wipes
/// both. The members that stay have dropped their votes, so the slots are on
/// no node: acknowledged blocks are missing, or the next leader never ends
/// its recovery. Its twin without the break,
/// [`a_slot_outlives_its_two_learners`], is green.
#[test]
fn a_floor_point_of_two_learners_turns_red() {
    let red = red_until(
        ParosJournal::planted(Break::TwoLearners).of_five(Aim::Learners),
        Level::Wipe,
        (TWO_LEARNERS_SEEDS, LEARNER_BATCH),
        "is missing from",
    );
    assert!(
        red.iter().any(|red| red.cause.contains("is missing from")),
        "no seed lost an acknowledged block of its two learners: {red:?}"
    );
    for red in &red {
        assert!(
            red.cause.contains("did not settle") || red.cause.contains("is missing from"),
            "red for another reason, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// A journal of five members under the strike of its control
/// [`a_floor_point_of_two_learners_turns_red`], without the break: the
/// strike wipes the only two learners of a slot, and every seed is green.
#[test]
fn a_slot_outlives_its_two_learners() {
    let report = Campaign::new(ParosJournal::default().of_five(Aim::Learners), Level::Wipe)
        .seeds(LEARNER_SEEDS)
        .run();
    assert!(report.red.is_empty(), "{:?}", report.red);
    let mark = "journal-sim: the only two learners of a slot lose their disks";
    assert!(report.reached(mark), "no seed reached {mark:?}");
}

/// The most seeds of the control of the aimed loss. 5 of 80 seeds named a lost
/// block when measured, so 240 seeds miss it about one run in five million. The
/// control stops at the first batch that has one.
const TWO_LEARNERS_SEEDS: usize = 240;

/// The most seeds of the control of the late move. 8 of 80 seeds named a lost
/// block when measured, so 160 seeds miss it about one run in twenty
/// million. The control stops at the first batch that has one.
const LATE_SEEDS: usize = 160;

/// The planted break of a leader that takes an acceptor floor for a proof
/// that the slots below it are learned (#1962 (GC forgets the learners of the
/// prefix)). The late move makes the journal move onto nodes that lag, so
/// the move ends too early, and the strike then wipes the nodes that hold
/// the prefix. Acknowledged blocks are missing, and a later move may never
/// end. Its twin without the break, [`a_move_waits_for_members_that_lag`],
/// is green.
#[test]
fn a_floor_taken_for_learned_slots_turns_red() {
    let red = red_until(
        ParosJournal::planted(Break::FloorIsLearned).of_five(Aim::LateMove),
        Level::Wipe,
        (LATE_SEEDS, LEARNER_BATCH),
        "is missing from",
    );
    assert!(
        red.iter().any(|red| red.cause.contains("is missing from")),
        "no seed lost an acknowledged block of the prefix: {red:?}"
    );
    for red in &red {
        assert!(
            red.cause.contains("did not settle") || red.cause.contains("is missing from"),
            "red for another reason, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// A journal of five members under the strike of its control
/// [`a_floor_taken_for_learned_slots_turns_red`], without the break: each
/// move waits for its members, and every seed is green.
/// 18 of 80 seeds made the last wipe when measured, so [`LEARNER_SEEDS`] seeds
/// miss it about one run in four million.
#[test]
fn a_move_waits_for_members_that_lag() {
    let report = Campaign::new(ParosJournal::default().of_five(Aim::LateMove), Level::Wipe)
        .seeds(LEARNER_SEEDS)
        .run();
    assert!(report.red.is_empty(), "{:?}", report.red);
    for mark in [
        "journal-sim: a move waits for members that lag",
        "journal-sim: the nodes that did not lag lose their disks",
    ] {
        assert!(report.reached(mark), "no seed reached {mark:?}");
    }
}

/// The planted break of a controller that takes the whole store that a node
/// reports as a member for the one of a spare (departure M12). The strike
/// makes the journal need a spare while a node that left does not know it yet
/// (`slow_leaver`). The judge of the moves (`offers`) turns red: 1 seed of 4
/// when measured. Its twin without the break is
/// [`a_controller_passes_over_a_node_that_does_not_know_that_it_left`].
#[test]
fn a_member_taken_for_a_spare_turns_red() {
    let cause = "moves the journal only onto a node that said";
    let red = red_until(
        ParosJournal::planted(Break::MemberIsSpare).of_five(Aim::SlowLeaver),
        Level::Wipe,
        (LEARNER_SEEDS, LEARNER_BATCH),
        cause,
    );
    assert!(!red.is_empty(), "no seed turned red");
    for red in &red {
        assert!(
            red.cause.contains(cause),
            "red for another reason, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The journal under the strike of its control
/// [`a_member_taken_for_a_spare_turns_red`], without the break: the
/// controller waits for the node that left, or takes another spare.
#[test]
fn a_controller_passes_over_a_node_that_does_not_know_that_it_left() {
    let report = Campaign::new(
        ParosJournal::default().of_five(Aim::SlowLeaver),
        Level::Wipe,
    )
    .seeds(LEARNER_SEEDS)
    .run();
    assert!(report.red.is_empty(), "{:?}", report.red);
    let mark = "journal-sim: a node unaware that it left is not taken back";
    assert!(report.reached(mark), "no seed reached {mark:?}");
}

/// The seeds of each planted break of a writer rule. Every seed has many
/// writers.
const WRITER_SEEDS: usize = 40;

/// The cause of the red seed `seed` names the chain only for blocks missing
/// from the last reads of a seed that stalled, or for `effect`, what the
/// break does to the chain.
fn assert_chain_red_only_by(effect: Option<&str>, seed: u64, cause: &str) {
    let stalled = cause.contains("liveness:");
    for line in cause
        .split("; journal ")
        .filter(|line| line.contains("chain:"))
    {
        assert!(
            effect.is_some_and(|effect| line.contains(effect))
                || (stalled && line.contains("is missing from the last reads")),
            "red in the judge chain, seed {seed}: {cause}"
        );
    }
}

/// The planted break of a re-send under a new id: the handle's network
/// sends each copy of a write or a truncate after the first under a new
/// client of the table, so the journal runs it again (`301b57d:specs/tla/many-writers/`, control
/// `retry_new`). The message level makes the handle send copies. The judge
/// of the writers turns red. The break also costs liveness: a batcher moves
/// on from a node that does not answer only when a client sends the same
/// request again (#1844), so a seed may stall too. A stalled seed fails
/// its last reads, and the chain then misses the blocks acknowledged in the
/// quiet tail from those reads: that red comes only with the liveness
/// error of the stall. A truncate runs twice too: the first copy trims the
/// journal, another writer takes the lead, and the second copy is refused. The
/// caller hears only the refusal, and the chain then sees a `first_seq` that no
/// accepted truncate explains. No other judge of safety turns red.
#[test]
fn a_write_sent_again_under_a_new_id_turns_red() {
    let report = Campaign::new(
        ParosJournal::writer_break(WriterBreak::ResendNewId),
        Level::Messages,
    )
    .seeds(WRITER_SEEDS)
    .run();
    assert!(
        report
            .red
            .iter()
            .any(|red| red.cause.contains("lands twice, or in pieces")),
        "no seed turned red on a write that lands twice: {:?}",
        report.red
    );
    let twice = "and no truncate up to it was sent";
    for red in &report.red {
        assert_chain_red_only_by(Some(twice), red.seed, &red.cause);
        for judge in ["fence", "fresh reads", "inputs", "votes", "once"] {
            assert!(
                !red.cause.contains(&format!("judge {judge}:")),
                "red in the judge {judge}, seed {}: {}",
                red.seed,
                red.cause
            );
        }
    }
}

/// The planted break of a claim sent again under a new id: the handle's
/// network sends each copy of a `SetLeader` after the first under a new
/// client of the table, so a late copy of a claim wins again after a
/// release. The judges of the leader turn red: a leader that ended leads
/// again. Every red seed names that, or stalled as in
/// [`a_write_sent_again_under_a_new_id_turns_red`], and no write lands twice.
#[test]
fn a_claim_sent_again_under_a_new_id_turns_red() {
    let report = Campaign::new(
        ParosJournal::writer_break(WriterBreak::ReclaimNewId),
        Level::Messages,
    )
    .seeds(WRITER_SEEDS)
    .run();
    let rule = "was replaced";
    assert!(
        report.red.iter().any(|red| red.cause.contains(rule)),
        "no seed turned red on a leader that leads again: {:?}",
        report.red
    );
    for red in &report.red {
        assert!(
            red.cause.contains(rule) || red.cause.contains("liveness:"),
            "red for another reason, seed {}: {}",
            red.seed,
            red.cause
        );
        assert_chain_red_only_by(None, red.seed, &red.cause);
        for judge in ["writers", "votes", "once"] {
            assert!(
                !red.cause.contains(&format!("judge {judge}:")),
                "red in the judge {judge}, seed {}: {}",
                red.seed,
                red.cause
            );
        }
    }
}

/// The planted break of two requests in flight: the handle's network
/// speaks for all its pseudonyms as one client of the table, so the table
/// drops a request that a later one overtook, and nobody answers it
/// (`301b57d:specs/tla/many-writers/`, control `live_pipeline`). The judge of the
/// writers sees two requests of one client in flight, and every red seed
/// names that rule.
#[test]
fn two_requests_in_flight_turn_red() {
    let report = Campaign::new(
        ParosJournal::writer_break(WriterBreak::Pipeline),
        Level::Calm,
    )
    .seeds(WRITER_SEEDS)
    .run();
    let rule = "one request in flight for each client";
    assert!(
        report.red.iter().any(|red| red.cause.contains(rule)),
        "no seed turned red on two requests of one client in flight: {:?}",
        report.red
    );
    for red in &report.red {
        assert!(
            red.cause.contains(rule),
            "red for another reason, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The seeds of the control of a handle that forgets a silent batcher: about
/// one seed in six is red (14 of 80 measured), so all of these are green in
/// about one run of five million.
const SILENT_SEEDS: usize = 80;

/// The planted break of a handle that forgets which batchers are silent: each
/// copy goes to the next batcher in turn. A machine that stays down then
/// costs a re-send period on every second write. The judge of the
/// silent batchers turns red, and no other judge does: the break costs time
/// only.
#[test]
fn a_handle_that_forgets_a_silent_batcher_turns_red() {
    let report = Campaign::new(
        ParosJournal::writer_break(WriterBreak::ForgetsSilence),
        Level::LongDown,
    )
    .seeds(SILENT_SEEDS)
    .run();
    let rule = "judge silent batchers:";
    let ruled = report.red.iter().any(|red| red.cause.contains(rule));
    assert!(
        ruled,
        "no seed turned red on a copy to a silent batcher: {:?}",
        report.red
    );
    for red in &report.red {
        assert!(
            red.cause.contains(rule),
            "red for another reason, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The planted break of a handle that never gives up: it believes that data moves
/// for ever, and its replies are lost once the faults stopped. The client counts
/// the silence by itself, so the judge of prompt answers turns red.
#[test]
fn a_handle_that_waits_for_ever_turns_red() {
    let report = Campaign::new(
        ParosJournal::writer_break(WriterBreak::WaitsForEver),
        Level::Calm,
    )
    .seeds(CERTAIN_SEEDS)
    .run();
    let rule = "judge answered:";
    assert!(
        report.red.iter().any(|red| red.cause.contains(rule)),
        "no seed turned red on a call that never ends: {:?}",
        report.red
    );
}

/// The seeds of a control where the break turns almost every seed red (24 of
/// 24 measured for two requests in flight, 22 of 24 for the stale accepts), so
/// all of these are green in less than one run of 10,000.
const CERTAIN_SEEDS: usize = 4;

/// The seeds of the control of a lossy store in the second journal: about
/// one seed in four is red (6 of 24 measured), so all of these are green in
/// about one run in a million.
const SECOND_LOSS_SEEDS: usize = 48;

/// The seeds of the controls of a record that crosses two journals.
const CROSSED_SEEDS: usize = 24;

/// Two journals on the same machines, with every fault: one wipe, one crash
/// or one failed disk hits both. Each one heals, and the judges of each one
/// stay green.
#[test]
fn two_journals_on_the_same_machines_are_green() {
    let report = ParosJournals::two().campaign(Level::Top).seeds(SEEDS).run();
    assert!(report.is_green(), "{}\n{report:#?}", report.red_lines());
    disks_failed(&report);
}

/// Runs a correct journal beside `broken`, on the same machines, and checks
/// that a seed turns red for `rule` in the second journal, and that no line
/// of a red seed names the first one. A break can turn a seed red for
/// another rule too, so `seeds` follows from the share of the seeds that are
/// red for `rule`, and not from the share of all red seeds.
fn only_the_broken_journal_turns_red(broken: ParosJournal, level: Level, seeds: usize, rule: &str) {
    let mut left = seeds;
    let mut others = 0;
    while left > 0 {
        let batch = left.min(BATCH);
        left -= batch;
        let red = ParosJournals::new([ParosJournal::default(), broken])
            .campaign(level)
            .seeds(batch)
            .run()
            .red;
        for red in &red {
            assert!(
                red.cause.contains("journal 2: ") && !red.cause.contains("journal 1: "),
                "red for the correct journal, seed {}: {}",
                red.seed,
                red.cause
            );
        }
        let ruled = |cause: &str| cause.contains("journal 2: judge ") && cause.contains(rule);
        if red.iter().any(|red| ruled(&red.cause)) {
            return;
        }
        others += red.len();
    }
    panic!(
        "no seed of {seeds} turned red for {rule:?} in the second journal, and {others} for \
         another rule"
    );
}

/// The planted break of two requests in flight, in the second journal only:
/// the judge of the writers.
#[test]
fn two_requests_in_flight_in_the_second_journal_turn_it_red() {
    only_the_broken_journal_turns_red(
        ParosJournal::writer_break(WriterBreak::Pipeline),
        Level::Calm,
        CERTAIN_SEEDS,
        "one request in flight for each client",
    );
}

/// The planted break of a stale accept that answers, in the second journal
/// only: the judge of votes. The acceptors of both journals have the same
/// ids.
#[test]
fn a_stale_accept_in_the_second_journal_turns_it_red() {
    only_the_broken_journal_turns_red(
        ParosJournal::stale_accepts(),
        Level::Reboot,
        CERTAIN_SEEDS,
        "judge votes:",
    );
}

/// The planted break of a store that loses the stored configuration, in the
/// second journal only: the judge of the stores.
#[test]
fn a_loss_of_a_store_in_the_second_journal_turns_it_red() {
    only_the_broken_journal_turns_red(
        ParosJournal::losing(Loss::Config),
        Level::Reboot,
        SECOND_LOSS_SEEDS,
        "judge stores:",
    );
}

/// Runs a correct journal beside one that gets a record of it by `crossing`.
/// A tenant then sees the data of another one, so every seed where a
/// reader got such a record is red: one that stays green has a record that no
/// judge can tell from one of the journal itself. In a few seeds the first
/// journal sends no write in time, and nothing can cross.
fn every_crossing_turns_red(crossing: Crossing) {
    let report = ParosJournals::new([ParosJournal::default(), ParosJournal::crossed(crossing)])
        .campaign(Level::Calm)
        .seeds(CROSSED_SEEDS)
        .run();
    let crossed = report.recorded("seed with a crossed record");
    assert_eq!(report.red.len() as u64, crossed, "{:?}", report.red);
    assert!(
        crossed * 2 > CROSSED_SEEDS as u64,
        "a record crossed in only {crossed} seeds"
    );
    for red in &report.red {
        assert!(
            red.cause.contains("journal 2: judge chain:") && !red.cause.contains("journal 1: "),
            "red for another reason, seed {}: {}",
            red.seed,
            red.cause
        );
    }
}

/// The planted break of a read that gives a record of the first journal to a
/// reader of the second one. It looks for a record that differs only by its
/// journal (`under_test::crossed`), so a nonce that does not name the
/// journal leaves seeds green.
#[test]
fn a_read_that_gives_a_record_of_another_journal_turns_red() {
    every_crossing_turns_red(Crossing::Read);
}

/// The planted break of a write that stores a record of the first journal in
/// the second one.
#[test]
fn a_write_that_stores_a_record_of_another_journal_turns_red() {
    every_crossing_turns_red(Crossing::Write);
}

/// The planted break of a move that never ends, in the second journal only:
/// the judge of the quiet tail.
#[test]
fn a_move_that_never_ends_in_the_second_journal_turns_it_red() {
    only_the_broken_journal_turns_red(
        ParosJournal::planted(Break::StuckMove),
        Level::Calm,
        PLANTED_SEEDS,
        "a move did not end",
    );
}

/// The control of "every journal of a run is judged": the workload of one
/// journal, on processes that run two. Every seed is red for the second
/// one.
#[test]
fn a_journal_that_no_workload_judges_turns_red() {
    let report = Campaign::new(ParosJournals::two(), Level::Calm)
        .workload(|_, level, tally| {
            let mut first = ParosJournal::default();
            first.at_level(level);
            Box::new(JournalWorkload::new(Arc::new(first), level, tally))
        })
        .seeds(CERTAIN_SEEDS)
        .run();
    assert_eq!(report.red.len(), report.seeds, "{:?}", report.red);
    for red in &report.red {
        assert_eq!(red.cause.matches("journal 1: ").count(), 0, "{}", red.cause);
        assert!(
            red.cause.contains("journal 2: no workload judges it"),
            "{}",
            red.cause
        );
    }
}

/// The seeds of a run in waves. Each seed runs three windows of faults and
/// two quiet gaps, so it costs about four seeds of one window.
const WAVES_SEEDS: usize = 16;

/// A run in waves at the top level: three windows of every fault, and the
/// journal settles in each quiet gap between two, by the judge of the
/// quiet tail. Each later window strikes the journal that the last gap
/// healed.
#[test]
fn the_journal_settles_between_waves_of_faults() {
    let report = Campaign::new(ParosJournal::default(), Level::Top)
        .waves()
        .seeds(WAVES_SEEDS)
        .run();
    // The times of the gaps over all the seeds. nextest shows them with `--no-capture`, or
    // when the test fails.
    println!("{}", report.longest);
    assert!(report.is_green(), "{}\n{report:#?}", report.red_lines());
    let settled = "journal-sim: the journal settles in a quiet gap";
    assert!(report.reached(settled), "no seed reached {settled:?}");
}

/// The control of the judge of a quiet gap: with a move that never ends
/// ([`Break::StuckMove`]), a seed in waves that draws a move in its first
/// window turns red in the gap after it, before the quiet tail.
#[test]
fn a_move_that_never_ends_turns_red_in_a_quiet_gap() {
    let report = Campaign::new(ParosJournal::planted(Break::StuckMove), Level::Calm)
        .waves()
        .seeds(WAVES_SEEDS)
        .run();
    assert!(
        report
            .red
            .iter()
            .any(|red| red.cause.contains("in the quiet gap after window")
                && red.cause.contains("a move did not end")),
        "no seed turned red in a quiet gap: {:?}",
        report.red
    );
}

/// Two calls with equal operations: the first one gets no answer in time, and
/// the workload can still send it again.
struct EqualWrites(Arc<dyn System>);

impl EqualWrites {
    async fn calls(&self, ctx: &SimContext, client: &dyn JournalClient) {
        let empty = Operation::Write {
            leader: LeaderUuid(0),
            seq: Seq(0),
            blocks: Vec::new(),
        };
        // The caller gives up at once.
        let first = client.call(CallId(1), &empty);
        let first = ctx.time().timeout(Duration::from_micros(1), first).await;
        assert!(first.is_err(), "no journal answers so fast");
        // The second call is a new request, and the first one stays the same.
        for call in [CallId(2), CallId(1)] {
            while client.call(call, &empty).await == Answer::Unknown {}
            assert_eq!(self.requests(ctx), 2, "one request for each call");
        }
    }

    /// How many requests the client sent.
    fn requests(&self, ctx: &SimContext) -> usize {
        let events = Registry::of(ctx.state(), self.0.journal()).since(0);
        let sent = events.iter().filter_map(|event| match event.event {
            Event::Sent { handle, .. } => Some(handle),
            _ => None,
        });
        sent.collect::<BTreeSet<_>>().len()
    }
}

#[async_trait]
impl Workload for EqualWrites {
    fn name(&self) -> &'static str {
        "equal writes"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let Connection { client, driver } = self.0.connect(ctx).await?;
        select! {
            () = driver => Err(SimulationError::IoError("the network runtime stopped".into())),
            () = self.calls(ctx, client.as_ref()) => Ok(()),
        }
    }
}

/// The client of the simulation sends a call again as the same request, and
/// another call as another one, also when both write nothing. Else the second
/// call hears the outcome of the first one, which can name a leader that was
/// replaced before the second call was sent.
#[test]
fn two_calls_with_equal_writes_are_two_requests() {
    let report = Campaign::new(ParosJournal::of_program(Writers::Many, 1), Level::Calm)
        .workload(|system, _, _| Box::new(EqualWrites(system)))
        .seeds(CERTAIN_SEEDS)
        .run();
    assert!(report.red.is_empty(), "{:?}", report.red);
}
