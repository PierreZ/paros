//! The members at each fault level, and each planted break against its
//! judge. The runner draws the seeds: no test names one.

use journal_sim::level::Level;
use replicated_state_machine_sim::planted::Break;
use replicated_state_machine_sim::system::campaign;
use replicated_state_machine_sim::unreached;

/// The seeds of each level.
const SEEDS: usize = 30;

/// The seeds of a planted break.
const PLANTED_SEEDS: usize = 12;

/// The seeds of the deaf member: the break strikes every seed, and each one
/// runs its quiet tail to the last second.
const DEAF_SEEDS: usize = 4;

/// Runs [`SEEDS`] seeds at `level`: every seed is green, and the members
/// did each move on some seed.
fn green_at(level: Level) {
    let report = campaign(level, None).seeds(SEEDS).run();
    assert!(report.is_green(), "{}\n{report:#?}", report.red_lines());
    let missing = unreached(&report);
    assert!(
        missing.is_empty(),
        "no seed did {missing:?} at {level:?}: {:?}",
        report.answers
    );
}

/// The judge `judge` turns red on some seed with the break `planted` at
/// `level`.
fn red_with(planted: Break, level: Level, judge: &str) {
    let seeds = if planted == Break::Deaf {
        DEAF_SEEDS
    } else {
        PLANTED_SEEDS
    };
    let report = campaign(level, Some(planted)).seeds(seeds).run();
    assert!(
        report.turned_red(judge),
        "the judge {judge} stayed green with {planted:?}: {report:#?}"
    );
}

#[test]
fn members_agree_with_no_fault() {
    green_at(Level::Calm);
}

#[test]
fn members_agree_across_reboots() {
    green_at(Level::Reboot);
}

#[test]
fn members_agree_across_message_faults() {
    green_at(Level::Messages);
}

#[test]
fn members_agree_across_cuts() {
    green_at(Level::Cuts);
}

#[test]
fn members_agree_across_long_downs() {
    green_at(Level::LongDown);
}

#[test]
fn members_agree_across_wipes() {
    green_at(Level::Wipe);
}

#[test]
fn members_agree_across_torn_writes() {
    green_at(Level::TornWrite);
}

#[test]
fn members_agree_across_rot() {
    green_at(Level::Rot);
}

#[test]
fn members_agree_with_every_fault() {
    green_at(Level::Top);
}

#[test]
fn a_lost_command_turns_agreement_red() {
    red_with(Break::LostCommand, Level::Calm, "agreement");
}

#[test]
fn a_checkpoint_that_forgets_turns_once_red() {
    red_with(Break::LossyCheckpoint, Level::Calm, "once");
}

#[test]
fn a_blind_resend_turns_once_red() {
    red_with(Break::BlindResend, Level::Calm, "once");
}

#[test]
fn a_stale_read_turns_fresh_red() {
    red_with(Break::StaleRead, Level::Calm, "fresh");
}

#[test]
fn a_truncate_into_a_run_turns_the_contract_red() {
    red_with(Break::TruncateIntoRun, Level::Calm, "contract");
}

#[test]
fn a_deaf_member_turns_converge_red() {
    red_with(Break::Deaf, Level::Calm, "converge");
}
