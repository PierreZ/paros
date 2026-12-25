//! The members at each fault level, with one writer and with many, and each
//! planted break against its judge. The runner draws the seeds: no test names one.

use journal_sim::level::Level;
use journal_sim::operation::Writers;
use replicated_state_machine_sim::planted::Break;
use replicated_state_machine_sim::system::campaign;
use replicated_state_machine_sim::unreached;

/// The seeds of each level and writer mode.
const SEEDS: usize = 30;

/// The seeds that a planted break runs at once.
const PLANTED_ROUND: usize = 4;

/// The most seeds of a planted break.
const PLANTED_SEEDS: usize = 12;

/// The seeds of the deaf member, of the one that forgets its run and of the ones
/// that only read: the break strikes nearly every seed, and each one runs to the
/// last second of a limit.
const STUCK_SEEDS: usize = 4;

/// The most seeds of the member that waits for each part. About one seed in
/// five turns red, so all of them miss less than once in a million runs.
const EACH_PART_SEEDS: usize = 64;

/// Runs [`SEEDS`] seeds at `level` in the writer mode `writers`: every seed
/// is green, and the members did each move on some seed.
fn green_at(level: Level, writers: Writers) {
    let report = campaign(level, writers, None).seeds(SEEDS).run();
    assert!(report.is_green(), "{}\n{report:#?}", report.red_lines());
    let missing = unreached(&report, writers);
    assert!(
        missing.is_empty(),
        "no seed did {missing:?} at {level:?} with {writers:?}: {:?}",
        report.answers
    );
}

/// The judge `judge` turns red on some seed with the break `planted` at
/// level calm. The first round with such a seed is the last one.
fn red_with(planted: Break, writers: Writers, judge: &str) {
    let most = match planted {
        Break::Deaf | Break::ForgetsRun | Break::OnlyReads => STUCK_SEEDS,
        Break::WaitsForEachPart => EACH_PART_SEEDS,
        _ => PLANTED_SEEDS,
    };
    let mut answers = Vec::new();
    for _ in 0..most / PLANTED_ROUND {
        let report = campaign(Level::Calm, writers, Some(planted))
            .seeds(PLANTED_ROUND)
            .run();
        if report.turned_red(judge) {
            return;
        }
        answers.push(format!("{report:#?}"));
    }
    panic!("the judge {judge} stayed green with {planted:?}: {answers:#?}");
}

#[test]
fn members_agree_with_no_fault() {
    green_at(Level::Calm, Writers::One);
}

#[test]
fn members_agree_across_reboots() {
    green_at(Level::Reboot, Writers::One);
}

#[test]
fn members_agree_across_message_faults() {
    green_at(Level::Messages, Writers::One);
}

#[test]
fn members_agree_across_cuts() {
    green_at(Level::Cuts, Writers::One);
}

#[test]
fn members_agree_across_long_downs() {
    green_at(Level::LongDown, Writers::One);
}

#[test]
fn members_agree_across_wipes() {
    green_at(Level::Wipe, Writers::One);
}

#[test]
fn members_agree_across_torn_writes() {
    green_at(Level::TornWrite, Writers::One);
}

#[test]
fn members_agree_across_rot() {
    green_at(Level::Rot, Writers::One);
}

#[test]
fn members_agree_with_every_fault() {
    green_at(Level::Top, Writers::One);
}

#[test]
fn many_writers_agree_with_no_fault() {
    green_at(Level::Calm, Writers::Many);
}

#[test]
fn many_writers_agree_across_reboots() {
    green_at(Level::Reboot, Writers::Many);
}

#[test]
fn many_writers_agree_across_message_faults() {
    green_at(Level::Messages, Writers::Many);
}

#[test]
fn many_writers_agree_across_cuts() {
    green_at(Level::Cuts, Writers::Many);
}

#[test]
fn many_writers_agree_across_long_downs() {
    green_at(Level::LongDown, Writers::Many);
}

#[test]
fn many_writers_agree_across_wipes() {
    green_at(Level::Wipe, Writers::Many);
}

#[test]
fn many_writers_agree_across_torn_writes() {
    green_at(Level::TornWrite, Writers::Many);
}

#[test]
fn many_writers_agree_across_rot() {
    green_at(Level::Rot, Writers::Many);
}

#[test]
fn many_writers_agree_with_every_fault() {
    green_at(Level::Top, Writers::Many);
}

#[test]
fn a_lost_command_turns_agreement_red() {
    red_with(Break::LostCommand, Writers::One, "agreement");
}

#[test]
fn a_command_lost_inside_a_checkpoint_turns_agreement_red() {
    red_with(Break::LostInRun, Writers::Many, "agreement");
}

#[test]
fn a_command_lost_before_a_checkpoint_turns_agreement_red() {
    red_with(Break::LostBeforeRun, Writers::Many, "agreement");
}

#[test]
fn a_checkpoint_that_forgets_turns_once_red() {
    red_with(Break::LossyCheckpoint, Writers::One, "once");
}

#[test]
fn a_blind_resend_turns_once_red() {
    red_with(Break::BlindResend, Writers::One, "once");
}

#[test]
fn a_ledger_that_forgets_ids_turns_once_red() {
    red_with(Break::ForgetsIds, Writers::Many, "once");
}

#[test]
fn a_stale_read_turns_fresh_red() {
    red_with(Break::StaleRead, Writers::One, "fresh");
}

#[test]
fn a_truncate_into_a_run_turns_the_contract_red() {
    red_with(Break::TruncateIntoRun, Writers::One, "contract");
}

#[test]
fn a_member_that_forgets_a_waiting_write_turns_the_contract_red() {
    red_with(Break::ForgetsWaiting, Writers::One, "contract");
}

#[test]
fn a_member_that_never_sends_a_lost_write_again_turns_the_contract_red() {
    red_with(Break::AssumesLanded, Writers::One, "contract");
}

#[test]
fn a_member_that_leads_again_with_its_uuid_turns_the_contract_red() {
    red_with(Break::LeadsAgain, Writers::One, "contract");
}

#[test]
fn a_member_that_forgets_its_checkpoint_run_turns_converge_red() {
    red_with(Break::ForgetsRun, Writers::Many, "converge");
}

#[test]
fn a_member_that_waits_for_each_part_turns_converge_red() {
    red_with(Break::WaitsForEachPart, Writers::Many, "converge");
}

#[test]
fn members_that_only_read_turn_work_red() {
    red_with(Break::OnlyReads, Writers::One, "work");
}

#[test]
fn a_deaf_member_turns_converge_red() {
    red_with(Break::Deaf, Writers::One, "converge");
}
