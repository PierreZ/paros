//! The campaigns of the cell: five machines, level by level, some
//! levels also with four and with six, and the machines that break a rule.
//!
//! The seeds are new at each run. A level draws them in rounds of
//! [`ROUND`], until its runs did what the level is for, at most [`ROUNDS`]
//! rounds. A red seed of any round fails the test.

use std::collections::BTreeMap;

use journal_sim::level::Level;
use parosd_sim::MACHINES;
use parosd_sim::campaign::Campaign;
use parosd_sim::planted::Break;

/// The seeds of one round.
const ROUND: usize = 6;

/// The most rounds of a test. The rarest thing that a test waits for (a
/// power loss of the whole cell, a machine that loses its disk after the
/// cell formed) happens in about one seed in eight: 60 seeds miss it about
/// one run in three thousand.
const ROUNDS: usize = 10;

/// What every level must do.
const ALWAYS: [&str; 33] = [
    "chain: a client lost its place",
    "chain: a client left in a write",
    "chain: a write with no answer was there",
    "chain: a write with no answer was not there",
    "chain: range read",
    "chain: truncate",
    "cell formed",
    "journal created",
    "task of a created journal",
    "created journal opened by name",
    "two tenants use one name",
    "control write",
    "election write",
    "whole read",
    "two inits at the same time",
    "truncate",
    "late call of an old controller",
    "holder of the turn refused by a late call",
    "controller gave its turn up",
    "create during a takeover",
    "create sent again after a lost answer",
    "create sent again by a client that left",
    "created journal read by name after the faults",
    "health showed a machine that is down",
    "health showed a whole cell",
    "status showed a machine that is down",
    "status showed a whole cell",
    "status with no controller",
    "status of a journal short of a role after the faults",
    "late register of a lost machine",
    "control journal truncated",
    "read starts at a checkpoint",
    "creation while the truncate waits",
];

/// What `status` must say of a journal with a member that is down, in a cell of
/// `machines` machines: while the faults run, and after them. With four, a
/// journal has no spare node.
fn with_a_member_down(machines: usize) -> [&'static str; 2] {
    if machines == 4 {
        [
            "status of a journal that cannot heal",
            "status of a journal that cannot heal after the faults",
        ]
    } else {
        [
            "status of a healing journal",
            "status of a healing journal after the faults",
        ]
    }
}

/// Runs green rounds at `level` until each of [`ALWAYS`], of `wanted` and of
/// [`with_a_member_down`] happened, and a write of a chain while the faults run. A
/// calm level has no faults, so it needs only the second one of
/// [`with_a_member_down`]. Where machines restart, a controller seldom serves
/// under faults that never pause, so few journals are created before the quiet
/// tail. There, two more seeds of each round have their faults in waves.
fn holds(level: Level, wanted: &[&'static str]) {
    holds_with(MACHINES, level, wanted);
}

/// [`holds`], in a cell of `machines` machines.
fn holds_with(machines: usize, level: Level, wanted: &[&'static str]) {
    let [under_faults, after] = with_a_member_down(machines);
    let mut must = [&ALWAYS[..], &[after], wanted].concat();
    if level != Level::Calm {
        must.extend([under_faults, "chain: write while the faults run"]);
    }
    let mut seen = BTreeMap::new();
    for _ in 0..ROUNDS {
        let seeds = |count| Campaign::new(level, count).machines(machines);
        let waves = (level != Level::Calm).then(|| seeds(2).in_waves());
        for round in [seeds(ROUND)].into_iter().chain(waves) {
            let report = round.run();
            println!("{}", report.text());
            assert!(report.is_green(), "{}", report.text());
            for (what, count) in report.counts {
                *seen.entry(what).or_insert(0) += count;
            }
        }
        if must.iter().all(|w| seen.contains_key(w)) {
            return;
        }
    }
    panic!("{level:?}: the runs did not do all of {must:?}: {seen:?}");
}

/// Runs green rounds at `level` with the faults in waves, until a wave took the
/// turn from a controller that served when it began, and a cell, maybe of
/// another seed, answered a creation in a later wave, and each of `more`
/// happened.
fn holds_in_waves(level: Level, more: &[&str]) {
    let mut wanted = vec![
        "faults take the turn from a controller that served",
        "creation answered in a later wave",
    ];
    wanted.extend(more);
    // One seed for each core: such a seed is long.
    reaches(|| Campaign::new(level, 4).in_waves(), &wanted);
}

/// Runs green rounds of `campaign` until each of `wanted` happened.
fn reaches(campaign: impl Fn() -> Campaign, wanted: &[&str]) {
    let mut seen = BTreeMap::new();
    for _ in 0..ROUNDS {
        let report = campaign().run();
        println!("{}", report.text());
        assert!(report.is_green(), "{}", report.text());
        for (what, count) in report.counts {
            *seen.entry(what).or_insert(0) += count;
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
    let campaign = || Campaign::new(level, ROUND).machines(machines);
    turn_red(campaign, planted, rules);
}

/// [`turns_red`] with rounds of `campaign`.
fn turn_red(campaign: impl Fn() -> Campaign, planted: Break, rules: &[&str]) {
    let mut red = Vec::new();
    for _ in 0..ROUNDS {
        let report = campaign().plant(planted).run();
        println!("{}", report.text());
        red.extend(report.red);
        let named = |rule: &&str| red.iter().any(|(_, cause)| cause.contains(*rule));
        if rules.iter().all(named) {
            return;
        }
    }
    panic!("{planted:?} did not turn {rules:?} red: {red:?}");
}

#[test]
fn a_cell_holds_on_a_calm_network() {
    holds(
        Level::Calm,
        &[
            "init stopped in the middle",
            "reign goes on in the same term",
            "takeover that outlives its lease",
            "late register refused while faults ran",
        ],
    );
}

#[test]
fn a_cell_comes_back_when_every_machine_restarts() {
    holds(
        Level::Reboot,
        &[
            "whole cell restarted",
            "controller stopped before its answer",
            "truncate to the checkpoint of another controller",
        ],
    );
}

#[test]
fn a_cell_holds_under_message_faults() {
    holds(Level::Messages, &["init stopped in the middle"]);
}

#[test]
fn a_cell_holds_under_partitions() {
    holds(
        Level::Cuts,
        &[
            "init stopped in the middle",
            "takeover that outlives its lease",
        ],
    );
}

#[test]
fn a_cell_holds_with_long_down_times() {
    holds(Level::LongDown, &["init gave up", "status in a move"]);
}

#[test]
fn a_cell_heals_from_a_lost_disk() {
    holds(
        Level::Wipe,
        &[
            "machine lost its disk",
            "journal got the seats of a lost machine",
            "empty machine ran a task of the machine before it",
            "lost node answers",
            "lost node of a created journal answers",
            "journals went on without one machine",
            "journals went on without two machines",
            "health of a machine that did not register",
            "status showed a machine that did not register",
            "health showed a replaced machine and one that is down",
            "status showed a replaced machine and one that is down",
            "machine registered",
            "machine with a new id starts at a checkpoint",
            "one more machine held down after the journals healed",
            "late register refused while faults ran",
            "machine with a matchmaker in force held down",
            "cell settled with its machine back",
        ],
    );
}

/// With two spare nodes, a journal lives through the loss of two machines, one
/// after the other.
#[test]
fn a_cell_of_six_goes_on_without_two_machines() {
    holds_with(
        6,
        Level::Wipe,
        &[
            "machine lost its disk",
            "journals went on without two machines",
            "one more machine held down after the journals healed",
            "journal went on with one proxy leader",
            "health showed a replaced machine and one that is down",
            "status showed a replaced machine and one that is down",
            "machine registered",
        ],
    );
}

/// The smallest cell. A journal has no spare node, so no fault takes the store
/// of a node: only one of a matchmaker or of a replica. The machines restart, the network and the disks fail, and one
/// machine is down at the end: the journals go on short of a node, and settle
/// when it comes back.
#[test]
fn a_cell_of_four_holds_under_every_fault() {
    holds_with(
        4,
        Level::Top,
        &[
            "machine asked for a restart",
            "status with no answer",
            "journal went on short of a node",
            "machine with a matchmaker in force held down",
            "cell settled with its machine back",
        ],
    );
}

#[test]
fn a_cell_holds_on_failing_disks() {
    holds(Level::TornWrite, &["machine asked for a restart"]);
}

#[test]
fn a_cell_holds_on_rotting_disks() {
    holds(
        Level::Rot,
        &[
            "machine lost its disk",
            "node store refused on damage",
            "lost node found no store",
            "machine came back without the store of a node",
            "machine came back without the store of a matchmaker",
            "machine came back without the store of a replica",
            "replica store refused on damage",
            "lost replica starts empty",
            "lost replica holds again what it reported",
            "status with a lost store on a machine that answers",
        ],
    );
}

#[test]
fn a_cell_holds_under_every_fault() {
    holds(
        Level::Top,
        &["machine asked for a restart", "status with no answer"],
    );
}

#[test]
fn restarts_strike_a_controller_that_serves() {
    holds_in_waves(Level::Reboot, &[]);
}

#[test]
fn every_fault_strikes_a_controller_that_serves() {
    holds_in_waves(Level::Top, &["register of a replaced machine"]);
}

/// Every first machine loses its disk, one after the other, and then the whole
/// cell restarts. A journal loses more machines than it had spares.
#[test]
fn a_cell_outlives_every_first_machine() {
    let wanted = [
        "journal got the seats of a lost machine",
        "first member of the control journal lost its disk",
        "control journal lost more machines than its first spares",
        "created journal lost more machines than its first spares",
        "controller stopped after it gave seats",
        "register of a replaced machine",
        "journal opened at its newest description",
        "whole cell restarted with no first machine",
        "init found a cell that healed",
        "init said ready after a lost disk",
        "two machines lost at one address",
        "machine crashed while a journal healed",
    ];
    // Two seeds: such a seed is long.
    reaches(|| Campaign::new(Level::Calm, 2).replaces(), &wanted);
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

/// With one replica left of two, the move off the dead machine never ends.
#[test]
fn a_journal_with_two_replicas_turns_red_when_it_loses_one() {
    turns_red(
        Level::Calm,
        Break::TwoReplicas,
        &["status:", "changes its members"],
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
    turns_red(Level::Calm, Break::StopsReading, &["liveness:"]);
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
fn a_controller_that_stops_on_a_refusal_turns_red() {
    turns_red(Level::Calm, Break::StopsOnRefusal, &["liveness:"]);
}

#[test]
fn a_controller_that_gives_no_seat_turns_red() {
    turns_red(Level::Wipe, Break::NeverSeats, &["seats:"]);
}

#[test]
fn a_controller_that_books_no_spares_turns_red() {
    turns_red(Level::Calm, Break::FewSpares, &["spare nodes, and"]);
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
    turns_red(Level::Calm, Break::NeverSilent, &["health:"]);
}

#[test]
fn a_controller_that_hides_a_task_turns_red() {
    turns_red(Level::Calm, Break::HealthHidesTask, &["health:"]);
}

#[test]
fn a_controller_that_trusts_an_address_turns_red() {
    // In waves a controller serves for longer, so it sees such a machine more
    // often.
    turn_red(
        || Campaign::new(Level::Wipe, 4).in_waves(),
        Break::HealthTrustsAddress,
        &["and its disk is lost"],
    );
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
    // A journal that is falsely healthy, and one whose roles that are down have
    // no name: each of the two judges must see its own.
    let rules = ["is healthy, and the machine of its", "status: the truth is"];
    turns_red(Level::Wipe, Break::StatusForgetsRoles, &rules);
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
