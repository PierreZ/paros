//! Runs seeds of the simulation by hand, and every night
//! (`.github/workflows/journal-sim-nightly.yml`).
//!
//! - `campaign run <level> <writers> <seeds>`: runs new seeds at a level of
//!   journal-sim (`calm`, `reboot`...) on a journal with `one` writer or
//!   `many`, prints each red seed and how often
//!   the members did each move, and fails on a red seed or on a move that
//!   no seed did.
//! - `campaign replay <level> <writers> <seed>`: runs one seed that a report named.

use std::process::ExitCode;

use journal_sim::level::Level;
use journal_sim::operation::Writers;
use replicated_state_machine_sim::system::campaign;
use replicated_state_machine_sim::unreached;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let [mode @ ("run" | "replay"), level, writers, number] = args.as_slice() else {
        eprintln!("usage: campaign <run|replay> <level> <one|many> <seeds|seed>");
        return ExitCode::FAILURE;
    };
    let named = Level::ALL
        .into_iter()
        .find(|known| format!("{known:?}").to_lowercase() == *level);
    let writers = [Writers::One, Writers::Many]
        .into_iter()
        .find(|known| format!("{known:?}").to_lowercase() == *writers);
    let (Some(level), Some(writers), Ok(number)) = (named, writers, number.parse::<u64>()) else {
        eprintln!(
            "no level {level:?} (one of {:?}), no writer mode, or no number",
            Level::ALL
        );
        return ExitCode::FAILURE;
    };
    let campaign = campaign(level, writers, None);
    let replays = *mode == "replay";
    let report = if replays {
        campaign.replay(number).run()
    } else {
        campaign
            .seeds(usize::try_from(number).expect("a count of seeds"))
            .run()
    };
    println!(
        "{level:?} {writers:?}: {} seeds, {:?}",
        report.seeds, report.answers
    );
    // One seed does not do every move.
    let missing = if replays {
        Vec::new()
    } else {
        unreached(&report, writers)
    };
    for kind in &missing {
        println!("UNREACHED {level:?} {writers:?}: {kind}");
    }
    if report.is_green() && missing.is_empty() {
        ExitCode::SUCCESS
    } else {
        println!("{}", report.red_lines());
        ExitCode::FAILURE
    }
}
