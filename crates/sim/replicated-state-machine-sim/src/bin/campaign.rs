//! Runs seeds of the simulation by hand, and every night
//! (`.github/workflows/journal-sim-nightly.yml`).
//!
//! - `campaign run <level> <writers> <seeds> [<reach>]`: runs new seeds at a level of
//!   journal-sim (`calm`, `reboot`...) on a journal with `one` writer or
//!   `many`, prints each red seed and how often
//!   the members did each move, and fails on a red seed or on a move that
//!   no seed did. It writes how many seeds did each move to the file `reach`,
//!   for `nightly history` of journal-sim.
//! - `campaign replay <level> <writers> <seed>`: runs one seed that a report named.

use std::process::ExitCode;

use journal_sim::level::Level;
use journal_sim::night;
use journal_sim::operation::Writers;
use replicated_state_machine_sim::system::campaign;
use replicated_state_machine_sim::{must_reach, unreached};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let (args, reach) = match args.as_slice() {
        [args @ .., reach] if args.len() == 4 && args[0] == "run" => (args, Some(*reach)),
        args => (args, None),
    };
    let [mode @ ("run" | "replay"), level, writers, number] = args else {
        eprintln!(
            "usage: campaign run <level> <one|many> <seeds> [<reach>] \
             | campaign replay <level> <one|many> <seed>"
        );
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
    print!("{}", report.longest);
    if let Some(path) = reach {
        let run = format!("{level:?} {writers:?}").to_lowercase();
        let reach = report.reach_of(&run, &must_reach(level, writers));
        if let Err(why) = night::write(path, &reach) {
            eprintln!("{why}");
            return ExitCode::FAILURE;
        }
    }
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
