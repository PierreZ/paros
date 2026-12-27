//! The election at each fault level, and each planted break against its
//! judge. The runner draws the seeds: no test names one.

use election_sim::planted::Break;
use election_sim::system::campaign;
use election_sim::unreached;
use journal_sim::level::Level;

/// The seeds of each level.
const SEEDS: usize = 30;

/// The seeds that a planted break runs at once.
const PLANTED_ROUND: usize = 4;

/// The most seeds of a planted break.
const PLANTED_SEEDS: usize = 12;

/// The seeds of a planted break that strikes every seed: each one runs its
/// quiet tail to the last second.
const SLOW_SEEDS: usize = 4;

/// The most seeds of a break that its judge sees in some seeds only: a run must
/// meet the fault that shows it, or ask for the work that does. More than one seed in five turns red, so all of
/// them miss less than once in a million runs.
const RARE_SEEDS: usize = 64;

/// Runs [`SEEDS`] seeds at `level`: every seed is green, and the members did
/// each move on some seed.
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

/// The judge `judge` turns red on some seed with the break `planted`, with
/// no fault of the journal. The first round with such a seed is the last one.
fn red_with(planted: Break, judge: &str) {
    let most = match (planted, judge) {
        (Break::NoneComesBack | Break::OneRegister, _)
        | (Break::LongLease, "alone")
        | (Break::NoTruncate, "work") => RARE_SEEDS,
        (
            Break::TruncateIntoRun
            | Break::Mute
            | Break::NoNewSet
            | Break::NoEnd
            | Break::NoTruncate,
            _,
        ) => SLOW_SEEDS,
        _ => PLANTED_SEEDS,
    };
    let mut answers = Vec::new();
    for _ in 0..most / PLANTED_ROUND {
        let report = campaign(Level::Calm, Some(planted))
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
fn one_leader_with_no_fault() {
    green_at(Level::Calm);
}

#[test]
fn one_leader_across_reboots() {
    green_at(Level::Reboot);
}

#[test]
fn one_leader_across_message_faults() {
    green_at(Level::Messages);
}

#[test]
fn one_leader_across_cuts() {
    green_at(Level::Cuts);
}

#[test]
fn one_leader_across_long_downs() {
    green_at(Level::LongDown);
}

#[test]
fn one_leader_across_wipes() {
    green_at(Level::Wipe);
}

#[test]
fn one_leader_across_torn_writes() {
    green_at(Level::TornWrite);
}

#[test]
fn one_leader_across_rot() {
    green_at(Level::Rot);
}

#[test]
fn one_leader_with_every_fault() {
    green_at(Level::Top);
}

#[test]
fn a_lost_command_turns_agreement_red() {
    red_with(Break::LostCommand, "agreement");
}

#[test]
fn members_blind_to_the_end_of_a_session_turn_truth_red() {
    red_with(Break::BlindToEnds, "truth");
}

#[test]
fn a_stale_read_turns_terms_red() {
    red_with(Break::StaleRead, "terms");
}

#[test]
fn a_candidate_that_takes_any_term_turns_terms_red() {
    red_with(Break::TakesAnyTerm, "terms");
}

#[test]
fn a_lease_longer_than_the_timeout_turns_learns_red() {
    red_with(Break::LongLease, "learns");
}

#[test]
fn a_truncate_into_a_checkpoint_turns_the_contract_red() {
    red_with(Break::TruncateIntoRun, "contract");
}

#[test]
fn a_leader_whose_beats_are_lost_turns_stays_red() {
    red_with(Break::Mute, "stays");
}

#[test]
fn a_dead_leader_that_nobody_ends_turns_stays_red() {
    red_with(Break::NoExpiry, "stays");
}

#[test]
fn registers_that_follow_no_loss_turn_stays_red() {
    red_with(Break::NoNewSet, "stays");
}

#[test]
fn a_register_that_never_comes_back_turns_whole_red() {
    red_with(Break::NoneComesBack, "whole");
}

#[test]
fn a_member_with_a_short_timeout_turns_patient_red() {
    red_with(Break::Hasty, "patient");
}

#[test]
fn a_member_that_trusts_one_register_turns_patient_red() {
    red_with(Break::OneRegister, "patient");
}

#[test]
fn a_lease_longer_than_the_timeout_turns_alone_red() {
    red_with(Break::LongLease, "alone");
}

#[test]
fn a_blind_member_that_sends_beats_turns_reads_red() {
    red_with(Break::BlindAndSure, "reads");
}

#[test]
fn a_checkpoint_that_never_ends_turns_short_red() {
    red_with(Break::NoEnd, "short");
}

#[test]
fn a_journal_that_nobody_truncates_turns_short_red() {
    red_with(Break::NoTruncate, "short");
}

#[test]
fn a_journal_that_nobody_truncates_turns_work_red() {
    red_with(Break::NoTruncate, "work");
}
