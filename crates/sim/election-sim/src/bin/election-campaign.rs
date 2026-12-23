//! Runs seeds of the simulation by hand, and every night
//! (`.github/workflows/journal-sim-nightly.yml`).
//!
//! - `election-campaign run <level> <seeds>`: runs new seeds at a level of
//!   journal-sim (`calm`, `reboot`...), prints each red seed and how often
//!   the candidates did each move, and fails on a red seed or on a move that
//!   no seed did.
//! - `election-campaign replay <level> <seed>`: runs one seed that a report named.

use std::process::ExitCode;

use election_sim::system::campaign;
use election_sim::unreached;
use journal_sim::level::Level;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let [mode @ ("run" | "replay"), level, number] = args.as_slice() else {
        eprintln!(
            "usage: election-campaign run <level> <seeds> | election-campaign replay <level> <seed>"
        );
        return ExitCode::FAILURE;
    };
    let named = Level::ALL
        .into_iter()
        .find(|known| format!("{known:?}").to_lowercase() == *level);
    let (Some(level), Ok(number)) = (named, number.parse::<u64>()) else {
        eprintln!("no level {level:?} (one of {:?}), or no number", Level::ALL);
        return ExitCode::FAILURE;
    };
    let campaign = campaign(level, None);
    let replays = *mode == "replay";
    let report = if replays {
        campaign.replay(number).run()
    } else {
        campaign
            .seeds(usize::try_from(number).expect("a count of seeds"))
            .run()
    };
    println!("{level:?}: {} seeds, {:?}", report.seeds, report.answers);
    // One seed does not do every move.
    let missing = if replays {
        Vec::new()
    } else {
        unreached(&report)
    };
    for kind in &missing {
        println!("UNREACHED {level:?}: {kind}");
    }
    if report.is_green() && missing.is_empty() {
        ExitCode::SUCCESS
    } else {
        println!("{}", report.red_lines());
        ExitCode::FAILURE
    }
}
