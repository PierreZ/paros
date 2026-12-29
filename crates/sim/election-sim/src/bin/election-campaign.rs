//! Runs seeds of the simulation by hand, and every night
//! (`.github/workflows/journal-sim-nightly.yml`).
//!
//! - `election-campaign run <level> <seeds> [<reach>]`: runs new seeds at a level of
//!   journal-sim (`calm`, `reboot`...), prints each red seed and how often
//!   the candidates did each move, and fails on a red seed or on a move that
//!   no seed did. It writes how many seeds did each move to the file `reach`,
//!   for `nightly history` of journal-sim.
//! - `election-campaign replay <level> <seed>`: runs one seed that a report named.

use std::process::ExitCode;

use election_sim::system::campaign;
use election_sim::{must_reach, unreached};
use journal_sim::level::Level;
use journal_sim::night;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let (args, reach) = match args.as_slice() {
        [args @ .., reach] if args.len() == 3 && args[0] == "run" => (args, Some(*reach)),
        args => (args, None),
    };
    let [mode @ ("run" | "replay"), level, number] = args else {
        eprintln!(
            "usage: election-campaign run <level> <seeds> [<reach>] | election-campaign replay <level> <seed>"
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
    print!("{}", report.longest);
    if let Some(path) = reach {
        let run = format!("{level:?}").to_lowercase();
        let reach = report.reach_of(&run, &must_reach(level));
        if let Err(why) = night::write(path, &reach) {
            eprintln!("{why}");
            return ExitCode::FAILURE;
        }
    }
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
