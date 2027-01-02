//! The campaigns of the cell: five machines, level by level, some
//! levels also with four, with six and with eight, and the machines that break a rule.
//!
//! The seeds are new at each run. A level draws them in rounds of
//! [`ROUND`], until its runs did what the level is for, at most [`ROUNDS`]
//! rounds. A red seed of any round fails the test. A control draws rounds until a
//! seed is red for its reason, most of them rounds of [`CONTROL_ROUND`].

use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::panic::resume_unwind;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread::{self, ScopedJoinHandle};
use std::time::Duration;

use journal_sim::level::Level;
use journal_sim::watch::SEEDS_FILE;
use parosd_sim::MACHINES;
use parosd_sim::campaign::{Campaign, Report};
use parosd_sim::large_files::LARGE_FILE;
use parosd_sim::must_reach;
use parosd_sim::neighbour;
use parosd_sim::planted::Break;

/// The seeds of one round.
const ROUND: usize = 6;

/// The most rounds of a test. The rarest thing that a test waits for (a
/// power loss of the whole cell, a machine that loses its disk after the
/// cell formed) happens in about one seed in eight: 60 seeds miss it about
/// one run in three thousand.
const ROUNDS: usize = 10;

/// The seeds of one round of a control. Most breaks are red on almost every
/// seed, and a seed after the red one proves nothing more. A control still draws
/// [`ROUND`] times [`ROUNDS`] seeds at most, so it seldom misses a rare break.
const CONTROL_ROUND: usize = 2;

/// Runs green rounds at `level` until each count of [`must_reach::of`] was
/// reached. Where machines restart, a controller seldom serves under faults that
/// never pause, so few of the rare cases come. There, two
/// more seeds of each round have their faults in waves. At level reboot, two aimed
/// ones come too.
fn holds(level: Level) {
    holds_with(MACHINES, level);
}

/// [`holds`], in a cell of `machines` machines.
fn holds_with(machines: usize, level: Level) {
    let round = || {
        let seeds = |count| Campaign::new(level, count).machines(machines);
        let mut campaigns = vec![seeds(ROUND)];
        if level != Level::Calm {
            campaigns.push(seeds(2).in_waves());
        }
        // The timed restarts of this level leave few creations and checkpoints.
        if level == Level::Reboot {
            campaigns.push(seeds(2).aimed());
        }
        campaigns
    };
    reaches(round, &must_reach::of(level, machines));
}

/// Runs green rounds at `level` with the faults in waves, until a wave took the
/// turn from a controller that served when it began, and a cell, maybe of
/// another seed, answered a creation in a later wave, and what
/// [`must_reach::waves`] asks of the level.
fn holds_in_waves(level: Level) {
    // A seed in waves is long, so a round has few of them.
    let wanted = must_reach::waves(level);
    let round = || {
        vec![
            Campaign::new(level, 4).in_waves(),
            Campaign::new(level, 2).aimed(),
        ]
    };
    reaches(round, &wanted);
}

/// Runs green rounds of `campaigns` until each of `wanted` happened. The campaigns
/// of a round run side by side: two seeds alone leave half of the cores idle.
fn reaches(campaigns: impl Fn() -> Vec<Campaign>, wanted: &[&str]) {
    let mut seen = BTreeMap::new();
    for _ in 0..ROUNDS {
        let ended: Vec<thread::Result<Report>> = thread::scope(|scope| {
            let running = campaigns().into_iter();
            let running = running.map(|campaign| scope.spawn(move || campaign.run()));
            let running: Vec<_> = running.collect();
            running.into_iter().map(ScopedJoinHandle::join).collect()
        });
        // Every red seed of the round, before the first one ends the test.
        for report in ended.iter().flatten() {
            println!("{}", report.text());
        }
        for report in ended {
            let report = report.unwrap_or_else(|panic| resume_unwind(panic));
            assert!(report.is_green(), "{}", report.text());
            for (what, count) in report.counts {
                *seen.entry(what).or_insert(0) += count;
            }
        }
        if wanted.iter().all(|what| seen.contains_key(what)) {
            return;
        }
    }
    panic!("the runs did not do all of {wanted:?}: {seen:?}");
}

/// Runs rounds at `level` with machines that break a rule, until a
/// seed is red with a cause that names each of `rules`.
fn turns_red(level: Level, planted: Break, rules: &[&str]) {
    turns_red_with(MACHINES, level, planted, rules);
}

/// [`turns_red`], in a cell of `machines` machines.
fn turns_red_with(machines: usize, level: Level, planted: Break, rules: &[&str]) {
    let campaign = || Campaign::new(level, CONTROL_ROUND).machines(machines);
    let rounds = ROUND * ROUNDS / CONTROL_ROUND;
    turn_red_in(rounds, campaign, planted, rules);
}

/// [`turns_red`] with rounds of `campaign`. Answers each red cause.
fn turn_red(campaign: impl Fn() -> Campaign, planted: Break, rules: &[&str]) -> Vec<String> {
    turn_red_in(ROUNDS, campaign, planted, rules)
}

/// [`turn_red`], with `rounds` rounds at most.
fn turn_red_in(
    rounds: usize,
    campaign: impl Fn() -> Campaign,
    planted: Break,
    rules: &[&str],
) -> Vec<String> {
    let mut red = Vec::new();
    for _ in 0..rounds {
        let report = campaign().plant(planted).run();
        println!("{}", report.text());
        red.extend(report.red);
        let named = |rule: &&str| red.iter().any(|(_, cause)| cause.contains(*rule));
        if rules.iter().all(named) {
            return red.into_iter().map(|(_, cause)| cause).collect();
        }
    }
    panic!("{planted:?} did not turn {rules:?} red: {red:?}");
}

#[test]
fn a_cell_holds_on_a_calm_network() {
    holds(Level::Calm);
}

#[test]
fn a_cell_comes_back_when_every_machine_restarts() {
    holds(Level::Reboot);
}

#[test]
fn a_cell_holds_under_message_faults() {
    holds(Level::Messages);
}

#[test]
fn a_cell_holds_under_partitions() {
    holds(Level::Cuts);
}

#[test]
fn a_cell_holds_with_long_down_times() {
    holds(Level::LongDown);
}

#[test]
fn a_cell_heals_from_a_lost_disk() {
    holds(Level::Wipe);
}

/// With two spare nodes, a journal lives through the loss of two machines, one
/// after the other.
#[test]
fn a_cell_of_six_goes_on_without_two_machines() {
    holds_with(6, Level::Wipe);
}

/// Two machines have no node of a journal, so another one takes the place of a machine
/// that is gone, and the journal has its spares again.
#[test]
fn a_cell_of_eight_gives_new_spares() {
    holds_with(8, Level::Calm);
}

/// The smallest cell. A journal has no spare node, so no fault takes the store
/// of a node: only one of a matchmaker or of a replica. The machines restart, the network and the disks fail, and one
/// machine is down at the end: the journals go on short of a node, and settle
/// when it comes back.
#[test]
fn a_cell_of_four_holds_under_every_fault() {
    holds_with(4, Level::Top);
}

#[test]
fn a_cell_holds_on_failing_disks() {
    holds(Level::TornWrite);
}

#[test]
fn a_cell_holds_on_rotting_disks() {
    holds(Level::Rot);
}

#[test]
fn a_cell_holds_under_every_fault() {
    holds(Level::Top);
}

#[test]
fn restarts_strike_a_controller_that_serves() {
    holds_in_waves(Level::Reboot);
}

#[test]
fn every_fault_strikes_a_controller_that_serves() {
    holds_in_waves(Level::Top);
}

/// Every first machine loses its disk, one after the other, and then the whole
/// cell restarts. A journal loses more machines than it had spares.
#[test]
fn a_cell_outlives_every_first_machine() {
    // Two seeds: such a seed is long.
    reaches(
        || vec![Campaign::new(Level::Calm, 2).replaces()],
        &must_reach::REPLACES,
    );
}

/// Two cells in one run, under every fault. Each judge holds for both, no machine
/// serves a call for the other cell, and a machine that lost its disk finds its own
/// cell in a list with the machines of both.
#[test]
fn two_cells_live_beside_each_other() {
    // Two seeds: such a seed costs the CPU of two.
    let campaigns = || {
        [Level::Wipe, Level::Top]
            .map(|level| Campaign::new(level, 2).beside())
            .to_vec()
    };
    reaches(campaigns, &neighbour::MUST);
}

/// The cell runs on stores with the file sizes that parosd ships. A calm cell writes a
/// file past 1 MiB, which shows that the sizes are in force. At top the faults leave
/// too few writes for it.
#[test]
fn a_cell_holds_on_the_stores_that_parosd_ships() {
    // Two seeds: the night runs more, at each level.
    let campaigns = || {
        [Level::Calm, Level::Top]
            .map(|level| Campaign::new(level, 2).on_shipped_stores())
            .to_vec()
    };
    reaches(campaigns, &[LARGE_FILE]);
}

#[test]
fn a_lost_store_on_the_sizes_that_parosd_ships_turns_red() {
    turn_red(
        || Campaign::new(Level::Reboot, CONTROL_ROUND).on_shipped_stores(),
        Break::LosesStore,
        &["format:"],
    );
}

#[test]
fn a_machine_that_serves_a_call_for_another_cell_turns_red() {
    turn_red(
        || Campaign::new(Level::Calm, 2).beside(),
        Break::ServesAnyCell,
        // One call of the catalog, and one of the controller.
        &["to `plan`", "to `create`"],
    );
}

#[test]
fn a_machine_that_forgets_the_map_of_the_universe_turns_red() {
    turn_red(
        || Campaign::new(Level::Calm, 2).beside(),
        Break::ForgetsTheMap,
        &["of the other cell: Err(Refused(UnknownTenant))"],
    );
}

#[test]
fn a_controller_that_creates_for_the_other_cell_turns_red() {
    turn_red(
        || Campaign::new(Level::Calm, 2).beside(),
        Break::CreatesForAnyCell,
        &["place: the controller of "],
    );
}

#[test]
fn a_client_that_keeps_its_map_turns_red() {
    turn_red(
        || Campaign::new(Level::Calm, 2).beside(),
        Break::KeepsItsMap,
        &["for a client: the namespace is in another cell"],
    );
}

#[test]
fn an_empty_machine_with_no_cell_id_that_enters_the_other_cell_turns_red() {
    turn_red(
        || Campaign::new(Level::Wipe, 2).beside(),
        Break::NamesNoCell,
        &["is a machine of the other cell"],
    );
}

#[test]
fn a_status_that_mistakes_a_cell_turns_red() {
    // The id of its own cell, and the one of a machine of the other cell.
    turn_red(
        || Campaign::new(Level::Calm, 2).beside(),
        Break::StatusMistakesTheCell,
        &["it says the cell", "is in the cell"],
    );
}

#[test]
fn a_status_that_forgets_another_cell_turns_red() {
    turn_red(
        || Campaign::new(Level::Calm, 2).beside(),
        Break::StatusForgetsAnotherCell,
        &["status: the truth is"],
    );
}

#[test]
fn a_seed_in_waves_replays() {
    let report = Campaign::new(Level::Top, 2)
        .in_waves()
        .check_determinism()
        .run();
    assert!(report.is_green(), "{}", report.text());
}

#[test]
fn a_seed_replays() {
    let report = Campaign::new(Level::Top, 4).check_determinism().run();
    assert!(report.is_green(), "{}", report.text());
}

#[test]
fn a_machine_that_formats_again_after_a_wipe_turns_red() {
    turns_red(Level::Wipe, Break::FormatAgain, &["lost task"]);
}

#[test]
fn a_manifest_that_lost_its_last_record_turns_red() {
    turns_red(Level::Reboot, Break::OlderManifest, &["format:", "votes:"]);
}

#[test]
fn a_machine_that_loses_its_manifest_with_no_fault_turns_red() {
    turns_red(Level::Reboot, Break::LosesManifest, &["one id:"]);
}

#[test]
fn a_machine_that_loses_a_matchmaker_store_with_no_fault_turns_red() {
    turns_red(Level::Reboot, Break::LosesStore, &["format:"]);
}

#[test]
fn a_machine_that_starts_no_diskless_task_again_turns_red() {
    turns_red(Level::Reboot, Break::NoDiskless, &["whole again:"]);
}

#[test]
fn an_empty_machine_that_waits_for_its_seats_turns_red() {
    turns_red(
        Level::Wipe,
        Break::WaitsForSeat,
        &["in the cell with no seat"],
    );
}

#[test]
fn a_journal_with_two_proxy_leaders_turns_red_when_it_loses_both() {
    turns_red_with(
        6,
        Level::Wipe,
        Break::TwoProxyLeaders,
        &["only proxy leader 0 of"],
    );
}

#[test]
fn a_machine_that_formats_a_replica_again_turns_red() {
    let rule = "says that the store of a replica is lost before it formats a new one";
    turns_red(Level::Reboot, Break::ReplicaFormatsAgain, &[rule]);
}

#[test]
fn a_journal_with_a_replica_that_learns_nothing_turns_red() {
    turns_red(
        Level::Calm,
        Break::TwoReplicas,
        &["did not settle:", "did not learn the log"],
    );
}

#[test]
fn a_journal_that_loses_two_members_of_its_grid_turns_red() {
    // With two free spares, only the lost quorum stops the heal.
    turns_red_with(
        6,
        Level::Calm,
        Break::PastTheEdge,
        &["are no quorum for", "and 2 spare nodes run"],
    );
}

#[test]
fn an_init_that_says_ready_for_a_dead_cell_turns_red() {
    turns_red(
        Level::Calm,
        Break::InitTrustsMachines,
        &["nodes in force", "matchmakers in force"],
    );
}

#[test]
fn an_init_that_refuses_a_healed_cell_turns_red() {
    // One seed: such a seed is long.
    turn_red(
        || Campaign::new(Level::Calm, 1).replaces(),
        Break::InitTrustsPlan,
        &["refuses a cell that runs"],
    );
}

#[test]
fn a_journal_that_keeps_its_matchmakers_on_a_dead_machine_turns_red() {
    // With four machines, no node can heal: only the matchmakers move.
    turns_red_with(
        4,
        Level::Calm,
        Break::MatchmakersStay,
        &["does not move its matchmakers off"],
    );
}

#[test]
fn a_journal_that_retires_its_nodes_turns_red() {
    turns_red(Level::Calm, Break::RetiresNodes, &["was asked to retire"]);
}

#[test]
fn a_machine_that_stops_reading_the_control_journal_turns_red() {
    // A question makes it read, so only the tasks of a created journal show it.
    turns_red(
        Level::Calm,
        Break::StopsReading,
        &["whole: every journal: "],
    );
}

#[test]
fn a_machine_that_lists_an_old_state_turns_red() {
    turns_red(Level::Calm, Break::ListsAnOldState, &["whole: one state: "]);
}

#[test]
fn a_machine_that_takes_the_control_journal_with_no_turn_turns_red() {
    // The turn, and the last step of the machine.
    turns_red(
        Level::Calm,
        Break::LeadsWithoutTerm,
        &["and the turn is", "its last step is"],
    );
}

#[test]
fn a_takeover_that_goes_on_after_the_lease_turns_red() {
    turns_red(Level::Calm, Break::LeadsLate, &["ran out"]);
}

#[test]
fn a_controller_that_goes_on_with_no_beat_turns_red() {
    turns_red(Level::Calm, Break::LeadsWithNoBeat, &["ran out"]);
}

#[test]
fn a_controller_that_stops_on_a_refusal_turns_red() {
    turns_red(
        Level::Calm,
        Break::StopsOnRefusal,
        &["whole: one controller: "],
    );
}

#[test]
fn a_controller_that_gives_no_seat_turns_red() {
    turns_red(
        Level::Wipe,
        Break::NeverSeats,
        &["whole: every journal: seats:"],
    );
}

/// A machine that was away and comes back gets no helper.
#[test]
fn a_controller_that_never_evens_out_the_machines_turns_red() {
    turns_red(
        Level::Calm,
        Break::NeverBalances,
        &["whole: every journal: uneven:"],
    );
}

/// The machine that stops at the end keeps its helpers and its controllers of
/// journals for ever.
#[test]
fn a_controller_that_replaces_no_silent_task_turns_red() {
    turns_red(
        Level::Calm,
        Break::NeverReplaces,
        &[
            "whole: every journal: whole again:",
            "has no machine that runs",
        ],
    );
}

#[test]
fn a_controller_that_gives_no_new_spare_turns_red() {
    turns_red_with(
        8,
        Level::Calm,
        Break::GivesNoSpare,
        &["on machines that run, and"],
    );
}

/// The program of a newer version writes a record at the end of each run.
#[test]
fn a_machine_that_passes_over_a_record_of_a_newer_version_turns_red() {
    turns_red(
        Level::Calm,
        Break::PassesOverARecord,
        &[
            "read a record of a newer version, and go on",
            "newer: a controller wrote position",
            "the cell created a tenant after a record of a newer version",
        ],
    );
}

/// On four machines a journal is short of a node without one of them, so the machine that
/// stopped comes back with its disk, and starts the tasks that moved.
#[test]
fn a_machine_that_keeps_the_tasks_that_moved_turns_red() {
    turns_red_with(
        4,
        Level::Calm,
        Break::KeepsMovedTasks,
        &["whole again:", "runs on, and another machine has its place"],
    );
}

/// The machine of a replica that moved comes back, and the new replica did not copy the
/// log yet.
#[test]
fn a_machine_that_deletes_a_former_store_at_once_turns_red() {
    turns_red(
        Level::Calm,
        Break::DeletesFormerStores,
        &[
            "former store:",
            "and heard of no other one that holds as much",
        ],
    );
}

#[test]
fn a_controller_that_books_no_journal_turns_red() {
    turns_red(Level::Calm, Break::NeverBooks, &["whole: a new journal: "]);
}

/// A cell whose controller gets no record after the last window of faults is red.
#[test]
fn a_cell_that_never_heals_after_the_faults_turns_red() {
    let campaign = || Campaign::new(Level::Calm, CONTROL_ROUND).in_waves();
    let rules = ["whole: one controller: liveness: no controller creates a tenant"];
    turn_red(campaign, Break::StopsAfterTheFaults, &rules);
}

#[test]
fn a_controller_that_takes_the_journal_again_at_once_turns_red() {
    turns_red(Level::Calm, Break::TakesAgainAtOnce, &["on a call of"]);
}

#[test]
fn a_controller_that_serves_before_it_settles_turns_red() {
    turns_red(
        Level::Calm,
        Break::NeverSettles,
        &["serves before it settles"],
    );
}

#[test]
fn a_controller_that_never_resigns_turns_red() {
    turns_red(Level::Cuts, Break::NeverResigns, &["and keeps its turn"]);
}

#[test]
fn a_request_with_two_records_turns_red() {
    turns_red(Level::Calm, Break::TwoRecords, &["has a second record"]);
}

#[test]
fn a_node_that_is_taken_out_too_early_turns_red() {
    // With five machines, no machine is free for a new node.
    turns_red_with(
        8,
        Level::Calm,
        Break::TakesOutTooEarly,
        &["names it in a configuration in force"],
    );
}

#[test]
fn a_journal_that_never_lets_a_node_go_turns_red() {
    turns_red_with(
        8,
        Level::Calm,
        Break::NeverLetsGo,
        &[
            "whole again:",
            "keeps its store, and another task has its seat",
        ],
    );
}

#[test]
fn a_journal_that_never_releases_a_matchmaker_turns_red() {
    turns_red_with(
        8,
        Level::Calm,
        Break::NeverReleases,
        &[
            "whole again:",
            "keeps its store, and another task has its seat",
        ],
    );
}

#[test]
fn a_matchmaker_that_is_taken_out_too_early_turns_red() {
    turns_red_with(
        8,
        Level::Calm,
        Break::TakesOutMatchmakerTooEarly,
        &["had to leave, and did not end on a release"],
    );
}

#[test]
fn a_machine_that_deletes_the_store_of_a_node_too_early_turns_red() {
    turns_red_with(
        8,
        Level::Calm,
        Break::DeletesRetiredStores,
        &["and the cell did not take it out"],
    );
}

#[test]
fn a_name_with_two_journals_turns_red() {
    turns_red(
        Level::Calm,
        Break::SharesNames,
        &["two requests for one name"],
    );
}

#[test]
fn a_journal_on_too_few_machines_turns_red() {
    turns_red_with(
        4,
        Level::Top,
        Break::PlacesTooEarly,
        &["a journal on too few machines"],
    );
}

#[test]
fn a_journal_that_stays_declared_turns_red() {
    turns_red(Level::Calm, Break::LeavesDeclared, &["still wait for"]);
}

#[test]
fn a_controller_that_books_no_spares_turns_red() {
    turns_red(Level::Calm, Break::FewSpares, &["spare nodes, and"]);
}

#[test]
fn a_controller_that_books_a_lost_machine_turns_red() {
    turns_red(
        Level::Wipe,
        Break::BooksLost,
        &["lost its disk before the controller looked"],
    );
}

#[test]
fn a_machine_that_opens_a_journal_as_it_was_turns_red() {
    // Each first machine is replaced, so each journal gets new seats.
    turn_red(
        || Campaign::new(Level::Calm, 2).replaces(),
        Break::OpensOld,
        &["opens as"],
    );
}

#[test]
fn a_controller_that_never_says_silent_turns_red() {
    turns_red(
        Level::Calm,
        Break::NeverSilent,
        &["whole: true health: health: "],
    );
}

#[test]
fn a_controller_that_hides_a_task_turns_red() {
    turns_red(
        Level::Calm,
        Break::HealthHidesTask,
        &["whole: true health: health: "],
    );
}

#[test]
fn a_controller_that_trusts_an_address_turns_red() {
    // A controller must serve while a machine is back on a new disk and did not
    // register. That is rare, except where every machine loses its disk in turn.
    turn_red(
        || Campaign::new(Level::Calm, 2).replaces(),
        Break::HealthTrustsAddress,
        &[
            "whose disk is lost, and does not say",
            "is dead, and does not say",
        ],
    );
}

#[test]
fn a_status_that_mixes_the_namespaces_turns_red() {
    let rule = ["status: namespace "];
    turns_red(Level::Calm, Break::StatusMixesNamespaces, &rule);
}

#[test]
fn a_status_that_trusts_silence_turns_red() {
    turns_red(Level::Reboot, Break::StatusTrustsSilence, &["status:"]);
}

#[test]
fn a_status_that_trusts_an_address_turns_red() {
    turns_red(
        Level::Wipe,
        Break::StatusTrustsAddress,
        &["it was a new machine"],
    );
}

#[test]
fn a_status_that_keeps_an_old_controller_turns_red() {
    turns_red(Level::Calm, Break::StatusKeepsController, &["status:"]);
}

#[test]
fn a_status_that_keeps_old_members_turns_red() {
    turns_red(Level::Reboot, Break::StatusKeepsMembers, &["status:"]);
}

#[test]
fn a_status_that_forgets_a_lost_store_turns_red() {
    turns_red(Level::Rot, Break::StatusForgetsLostTasks, &["status:"]);
}

#[test]
fn a_status_that_forgets_the_roles_with_an_index_turns_red() {
    // A journal that is falsely healthy, and one that is short of a role and does
    // not name it. The cell soon gives the role to another machine, so the judge
    // beside the faults must see both.
    let rules = [
        "is healthy, and the machine of its",
        "is down, and its machine was",
    ];
    turns_red(Level::Wipe, Break::StatusForgetsRoles, &rules);
}

#[test]
fn a_status_that_keeps_the_spares_of_a_lost_disk_turns_red() {
    let rule = ["status: the truth is"];
    turns_red(Level::Wipe, Break::StatusKeepsLostSpares, &rule);
}

#[test]
fn a_status_that_keeps_an_old_number_of_records_turns_red() {
    let rule = ["records, and a write at"];
    turns_red(Level::Calm, Break::StatusKeepsRecords, &rule);
}

#[test]
fn a_status_that_miscounts_the_records_turns_red() {
    let rules = ["status said no records", "status said the positions"];
    turns_red(Level::Calm, Break::StatusMiscountsRecords, &rules);
}

#[test]
fn a_status_that_mistakes_the_writer_turns_red() {
    let rules = ["status said the wrong writer"];
    turns_red(Level::Calm, Break::StatusMistakesTheWriter, &rules);
}

#[test]
fn a_status_with_no_time_limit_turns_red() {
    turns_red(Level::LongDown, Break::StatusHasNoLimit, &["is the limit"]);
}

#[test]
fn a_creation_under_a_new_request_id_turns_red() {
    turns_red(Level::Calm, Break::NewIdOnRepeat, &["create:"]);
}

#[test]
fn a_controller_that_registers_a_lost_machine_turns_red() {
    turns_red(Level::Calm, Break::RegistersUnasked, &["service:"]);
}

#[test]
fn a_client_that_links_to_an_old_block_turns_red() {
    turns_red(Level::Calm, Break::ChainKeepsItsEnd, &["does not link"]);
}

#[test]
fn a_client_that_takes_silence_for_an_answer_turns_red() {
    turns_red(
        Level::Calm,
        Break::ChainTrustsSilence,
        &["ledger: position"],
    );
}

/// The clients see it in a read, and the judge of the machines in the calls.
#[test]
fn a_client_that_appends_again_after_no_answer_turns_red() {
    turns_red(
        Level::Calm,
        Break::AppendsAgain,
        &["and is there again", "lands twice"],
    );
}

#[test]
fn a_client_that_claims_with_one_id_turns_red() {
    turns_red(Level::Calm, Break::ClaimsWithOneId, &["one lead: journal"]);
}

#[test]
fn a_node_that_forgets_a_claim_turns_red() {
    turns_red(
        Level::Calm,
        Break::ForgetsTheClaim,
        &["fence: journal", "views: journal"],
    );
}

#[test]
fn a_machine_that_opens_by_the_name_alone_turns_red() {
    turns_red(
        Level::Calm,
        Break::OpensByNameAlone,
        &["which it does not have"],
    );
}

#[test]
fn a_state_that_ignores_the_namespace_turns_red() {
    turns_red(
        Level::Calm,
        Break::ForgetsTheNamespace,
        &["one state: 10.0.1.", "wall: tenant-"],
    );
}

#[test]
fn a_controller_that_ignores_the_owner_turns_red() {
    turns_red(
        Level::Calm,
        Break::ServesAnyOwner,
        &["paros: a person creates a namespace of paros"],
    );
}

#[test]
fn a_client_that_ignores_the_owner_turns_red() {
    turns_red(
        Level::Calm,
        Break::WritesToAnyOwner,
        &["paros: a person writes to"],
    );
}

#[test]
fn an_init_that_changes_the_plan_turns_red() {
    turns_red(Level::Calm, Break::InitChangesThePlan, &["one plan:"]);
}

#[test]
fn a_journal_that_forgets_a_record_turns_red() {
    turns_red(
        Level::Calm,
        Break::ForgetsARecord,
        &["whole: every record: the journal acknowledged"],
    );
}

#[test]
fn a_machine_that_does_not_count_a_store_turns_red() {
    // Every seed shows it.
    let campaign = || Campaign::new(Level::Calm, 2);
    let rules = &["paros.store.writes", "and the harness saw"];
    turn_red(campaign, Break::ForgetsAStore, rules);
}

#[test]
fn a_call_that_stays_in_the_numbers_turns_red() {
    // Every seed shows both: a cell that never settles, and, where machines restart while the
    // faults run, a call that is left at the end of a life of a machine.
    let rules = &["whole: true health: numbers:", "paros.cell.calls.active"];
    turn_red(|| Campaign::new(Level::Calm, 2), Break::KeepsACall, rules);
    let rules = &["paros.cell.calls.active", "after the end of the machine"];
    turn_red(|| Campaign::new(Level::Reboot, 2), Break::KeepsACall, rules);
}

#[test]
fn numbers_with_no_controller_turn_red() {
    let campaign = || Campaign::new(Level::Calm, 2);
    let rules = &["numbers: 0 machines say that they are the controller"];
    turn_red(campaign, Break::HidesTheController, rules);
}

#[test]
fn a_node_that_leads_for_ever_in_the_numbers_turns_red() {
    let campaign = || Campaign::new(Level::Calm, 2);
    turn_red(campaign, Break::KeepsALead, &["numbers:", "nodes lead"]);
}

#[test]
fn a_wait_that_the_numbers_hide_turns_red() {
    // Four machines: no journal has a spare, and one machine stops.
    let campaign = || Campaign::new(Level::Calm, 2).machines(4);
    let rules = &["numbers:", "0 controllers wait"];
    turn_red(campaign, Break::HidesAWait, rules);
}

#[test]
fn a_status_that_mistakes_a_wait_turns_red() {
    // Four machines, as above.
    let campaign = || Campaign::new(Level::Calm, 2).machines(4);
    let rules = &["status: the wait of "];
    turn_red(campaign, Break::StatusMistakesTheWait, rules);
}

#[test]
fn a_status_whose_time_stands_still_turns_red() {
    let campaign = || Campaign::new(Level::Calm, 2).machines(4);
    let rules = &["its controllers wait since"];
    turn_red(campaign, Break::StatusForgetsTheTime, rules);
}

#[test]
fn a_load_over_the_wrong_time_turns_red() {
    // Every seed shows it: a formed cell writes on each disk.
    let campaign = || Campaign::new(Level::Calm, 2);
    turn_red(
        campaign,
        Break::LoadOfTwoWindows,
        &["load:", "its readings do not"],
    );
}

#[test]
fn a_zero_for_a_load_that_nobody_knows_turns_red() {
    let campaign = || Campaign::new(Level::Calm, 2);
    let rules = &["load:", "process_cpu: Some(0)"];
    turn_red(campaign, Break::LoadSaysZero, rules);
}

#[test]
fn a_status_with_no_load_turns_red() {
    let campaign = || Campaign::new(Level::Calm, 2);
    turn_red(
        campaign,
        Break::StatusHidesTheLoad,
        &["status gives no load of"],
    );
}

#[test]
fn a_status_with_an_old_load_turns_red() {
    let campaign = || Campaign::new(Level::Calm, 2);
    let rules = &["status: load:", "the controller had no such load"];
    turn_red(campaign, Break::StatusKeepsTheLoad, rules);
}

#[test]
fn a_controller_that_writes_the_load_turns_red() {
    let campaign = || Campaign::new(Level::Calm, 2);
    let rules = &["the control journal grows in an idle cell"];
    turn_red(campaign, Break::WritesTheLoad, rules);
}

/// Runs new seeds at `level` with the numbers and without them. Gives, for each
/// seed whose two runs did not go the same way up to their quiet end, where they part.
fn parted(level: Level, planted: Option<Break>) -> Vec<String> {
    let part = |n: usize| {
        let campaign = Campaign::new(level, 1);
        let campaign = planted.into_iter().fold(campaign, Campaign::plant);
        let parted = campaign.parts(RandomState::new().hash_one(n));
        parted.unwrap_or_else(|why| panic!("{why}"))
    };
    thread::scope(|scope| {
        let runs = (0..2).map(|n| scope.spawn(move || part(n)));
        let runs: Vec<_> = runs.collect();
        let runs = runs.into_iter().map(ScopedJoinHandle::join);
        runs.filter_map(|run| run.unwrap_or_else(|panic| resume_unwind(panic)))
            .collect()
    })
}

#[test]
fn a_machine_does_the_same_with_its_numbers_and_without() {
    let parted = parted(Level::Calm, None);
    assert!(parted.is_empty(), "{parted:?}");
}

/// Apart from the test above, so that the two can run at one time.
#[test]
fn a_machine_does_the_same_with_its_numbers_and_without_under_every_fault() {
    let parted = parted(Level::Top, None);
    assert!(parted.is_empty(), "{parted:?}");
}

#[test]
fn numbers_that_draw_change_the_run() {
    let parted = parted(Level::Calm, Some(Break::RecordingDraws));
    assert_eq!(parted.len(), 2, "{parted:?}");
}

/// The judges of one journal turn red, and the ones of the other journals of the
/// cell, on the same machines, stay green.
#[test]
fn a_store_that_holds_another_value_turns_its_own_journal_red() {
    // A whole round: each seed must keep the other journals green.
    let campaign = || Campaign::new(Level::Calm, ROUND);
    let broken = "agreement: control journal";
    let red = turn_red(campaign, Break::StoresAnotherValue, &[broken]);
    for judge in ["votes", "stores", "agreement"] {
        for other in ["journal", "election journal"] {
            let other = format!("{judge}: {other} ");
            assert!(!red.iter().any(|cause| cause.contains(&other)), "{red:?}");
        }
    }
}

#[test]
fn a_control_journal_that_never_gets_shorter_turns_red() {
    turns_red(
        Level::Calm,
        Break::NeverTruncates,
        &["the control journal stays long"],
    );
}

#[test]
fn a_controller_that_truncates_again_at_once_turns_red() {
    turns_red(
        Level::Calm,
        Break::TruncatesAtOnce,
        &["no creation lands while the truncate has no answer"],
    );
}

#[test]
fn a_machine_that_stops_with_no_fault_of_its_disk_turns_red() {
    // The disks fail at this level, so the judge must tell the two apart.
    turns_red(
        Level::Rot,
        Break::StopsWithNoFault,
        &["stopped with no fault of its disk"],
    );
}

/// The limit of a seed in [`a_campaign_that_never_ends`].
const NEVER: Duration = Duration::from_secs(30);

#[test]
#[ignore = "ends its process, run by the tests of the names of the seeds"]
fn a_campaign_that_never_ends() {
    let campaign = Campaign::new(Level::Calm, 1).beside().machines(4);
    let report = campaign.plant(Break::NeverEnds).far_limit(NEVER).run();
    unreachable!("the campaign ended: {}", report.text());
}

/// The process of [`a_campaign_that_never_ends`], which adds its seeds to `file`.
fn never_ends(file: &Path) -> Command {
    let mut command = Command::new(std::env::current_exe().expect("this test binary"));
    command
        .args(["--exact", "a_campaign_that_never_ends", "--ignored"])
        .arg("--nocapture")
        .env(SEEDS_FILE, file);
    command
}

/// A new file for the seeds of the test `name`.
fn seeds_file(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("parosd-sim-{name}-{}", std::process::id()))
}

/// The seed that `line` says starts.
fn started(line: &str) -> Option<&str> {
    line.strip_prefix("parosd-sim: seed ")?
        .strip_suffix(" starts (beside calm, 4 machines, NeverEnds)")
}

/// A campaign with a seed that never ends turns red, and names the seed: one line
/// at its start, also with two cells in the run, none at its end, and the red line
/// with the last thing of each cell. The file of the seeds holds the same lines.
#[test]
fn a_seed_that_never_ends_turns_red_and_has_a_name() {
    let file = seeds_file("endless");
    let output = never_ends(&file).output().expect("the campaign starts");
    let text = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "the campaign is green: {text}");
    let kept = std::fs::read_to_string(&file).expect("the file of the seeds");
    std::fs::remove_file(&file).expect("the file of the seeds goes");
    let lines: Vec<_> = kept.lines().collect();
    let [start, red] = lines[..] else {
        panic!("not a start and a red line: {kept}");
    };
    let seed = started(start).expect("the line of the start names the seed");
    let named = format!("parosd-sim red seed: beside calm {seed}: it did not end in {NEVER:?}: ");
    assert!(red.starts_with(&named), "{red}");
    for cell in ["machine", neighbour::NEIGHBOUR] {
        let last = format!("the last of {cell:?} is ");
        assert!(red.contains(&last), "nothing of {cell}: {red}");
        let nothing = format!("{last}nothing");
        assert!(!red.contains(&nothing), "no story of {cell}: {red}");
    }
    for line in [start, red] {
        assert!(text.lines().any(|one| one == line), "no {line}: {text}");
    }
}

/// A campaign that is killed leaves the name of the seed that it ran.
#[test]
fn a_campaign_that_is_killed_leaves_the_name_of_its_seed() {
    let file = seeds_file("killed");
    let mut campaign = never_ends(&file)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("the campaign starts");
    // The watch ends the campaign when no line comes.
    let mut kept = String::new();
    while !kept.ends_with('\n') && campaign.try_wait().expect("its state").is_none() {
        thread::sleep(Duration::from_millis(10));
        kept = std::fs::read_to_string(&file).unwrap_or_default();
    }
    campaign.kill().expect("the campaign is killed");
    campaign.wait().expect("the campaign ends");
    let kept = std::fs::read_to_string(&file).expect("the file of the seeds");
    std::fs::remove_file(&file).expect("the file of the seeds goes");
    assert!(started(kept.trim_end()).is_some(), "no seed: {kept}");
}
