//! The nightly run of journal-sim (`.github/workflows/journal-sim-nightly.yml`).
//!
//! - `nightly run <level> <seeds> <hits>`: runs `seeds` seeds of the journal
//!   at `level` (a name of [`Level::ALL`], in lower case: `calm`,
//!   `longdown`...), and writes what they reached to the file `hits`, one
//!   line each ([`must_reach::hits`]). It prints each red or stalled seed,
//!   to replay with `Campaign::replay`, and fails when there is one, or when
//!   a seed drew an input outside the contract of the journal
//!   ([`OUTSIDE_THE_CONTRACT`]). The runner draws the seeds: each night runs
//!   new ones.
//! - `nightly replay-run <level> <base> <seeds>`: runs the seeds of one
//!   thread of a campaign again, in order (the `journal-sim run:` lines of
//!   a red report), for a red seed that its replay alone keeps green.
//! - `nightly canary <level> <seeds>`: runs `seeds` seeds at `level`, each
//!   twice, and fails when a seed does not replay the same draws
//!   (moonpool's determinism canary) or is red.
//! - `nightly judge <hits>...`: reads the hits of every run of the night,
//!   and fails when an entry of the must-reach list held on no seed of any
//!   run ([`must_reach::unreached`]).
//!
//! The night records only what failed: the red seeds and the unreached
//! entries. Nothing starts a fix by itself.

use std::collections::BTreeSet;
use std::process::ExitCode;

use journal_sim::campaign::{Campaign, Run};
use journal_sim::inputs::OUTSIDE_THE_CONTRACT;
use journal_sim::level::Level;
use journal_sim::must_reach::{self, MUST_REACH, Seen};
use journal_sim::under_test::ParosJournal;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["run", level, seeds, hits] => run(level, seeds, hits),
        ["canary", level, seeds] => canary(level, seeds),
        ["judge", files @ ..] if !files.is_empty() => judge(files),
        ["replay", level, seed] => replay(level, seed),
        ["replay-run", level, base, seeds] => replay_run(level, base, seeds),
        _ => {
            eprintln!(
                "usage: nightly run <level> <seeds> <hits> | nightly judge <hits>... \
                 | nightly replay <level> <seed> | nightly replay-run <level> <base> <seeds> \
                 | nightly canary <level> <seeds>"
            );
            ExitCode::FAILURE
        }
    }
}

fn level_named(name: &str) -> Option<Level> {
    Level::ALL
        .into_iter()
        .find(|level| format!("{level:?}").to_lowercase() == name)
}

/// Runs one seed at one level, to debug a red seed that a report named.
fn replay(level: &str, seed: &str) -> ExitCode {
    let Some(level) = level_named(level) else {
        eprintln!("no level {level:?}: one of {:?}", Level::ALL);
        return ExitCode::FAILURE;
    };
    let Ok(seed) = seed.parse::<u64>() else {
        eprintln!("seed {seed:?} is not a number");
        return ExitCode::FAILURE;
    };
    let report = Campaign::new(ParosJournal::default(), level)
        .replay(seed)
        .run();
    for red in &report.red {
        println!("red seed {}: {}", red.seed, red.cause);
    }
    if report.red.is_empty() {
        println!("seed {seed} is green at {level:?}");
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Runs the seeds of one thread of a campaign again, in order.
fn replay_run(level: &str, base: &str, seeds: &str) -> ExitCode {
    let Some(level) = level_named(level) else {
        eprintln!("no level {level:?}: one of {:?}", Level::ALL);
        return ExitCode::FAILURE;
    };
    let (Ok(base), Ok(seeds)) = (base.parse::<u64>(), seeds.parse::<usize>()) else {
        eprintln!("the base {base:?} and the count {seeds:?} are numbers");
        return ExitCode::FAILURE;
    };
    let report = Campaign::new(ParosJournal::default(), level)
        .replay_run(Run { base, seeds })
        .run();
    for red in &report.red {
        println!("red seed {}: {}", red.seed, red.cause);
    }
    for seed in &report.stalled {
        println!("stalled seed {seed}");
    }
    if report.is_green() {
        println!("the {seeds} seeds of base {base} are green at {level:?}");
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Runs `seeds` seeds at one level, each twice, and fails when a seed
/// does not replay the same draws (or is red).
fn canary(level: &str, seeds: &str) -> ExitCode {
    let Some(level) = level_named(level) else {
        eprintln!("no level {level:?}: one of {:?}", Level::ALL);
        return ExitCode::FAILURE;
    };
    let Ok(seeds) = seeds.parse::<usize>() else {
        eprintln!("seeds {seeds:?} is not a count");
        return ExitCode::FAILURE;
    };
    let report = Campaign::new(ParosJournal::default(), level)
        .seeds(seeds)
        .check_determinism()
        .run();
    println!(
        "{level:?} canary: {} seeds, {} red, {} stalled",
        report.seeds,
        report.red.len(),
        report.stalled.len()
    );
    for red in &report.red {
        println!("RED {level:?} canary seed {}: {}", red.seed, red.cause);
    }
    for seed in &report.stalled {
        println!("STALLED {level:?} canary seed {seed}");
    }
    if report.is_green() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn run(level: &str, seeds: &str, hits: &str) -> ExitCode {
    let Some(level) = level_named(level) else {
        eprintln!("no level {level:?}: one of {:?}", Level::ALL);
        return ExitCode::FAILURE;
    };
    let Ok(seeds) = seeds.parse::<usize>() else {
        eprintln!("seeds {seeds:?} is not a count");
        return ExitCode::FAILURE;
    };
    let report = Campaign::new(ParosJournal::default(), level)
        .seeds(seeds)
        .run();
    let lines: Vec<String> = must_reach::hits(&report).into_iter().collect();
    if let Err(error) = std::fs::write(hits, lines.join("\n") + "\n") {
        eprintln!("cannot write {hits}: {error}");
        return ExitCode::FAILURE;
    }
    println!(
        "{level:?}: {} seeds, {} red, {} stalled, {} opens of a whole store that the fault engine \
         priced lost",
        report.seeds,
        report.red.len(),
        report.stalled.len(),
        report.recorded("copy priced lost, opened clean"),
    );
    for red in &report.red {
        println!("RED {level:?} seed {}: {}", red.seed, red.cause);
    }
    for seed in &report.stalled {
        println!("STALLED {level:?} seed {seed}");
    }
    if !report.is_green() {
        let name = format!("{level:?}").to_lowercase();
        for run in &report.runs {
            println!(
                "RUN {level:?}: nightly replay-run {name} {} {}",
                run.base, run.seeds
            );
        }
    }
    // The inputs outside the contract are never sent: the list names
    // them, it never excuses them.
    let outside: Vec<&str> = OUTSIDE_THE_CONTRACT
        .iter()
        .copied()
        .filter(|class| report.answered(class) > 0)
        .collect();
    for class in &outside {
        println!("OUTSIDE THE CONTRACT {level:?}: {class}");
    }
    if report.is_green() && outside.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn judge(files: &[&str]) -> ExitCode {
    let mut hits = BTreeSet::new();
    for file in files {
        match std::fs::read_to_string(file) {
            Ok(text) => hits.extend(text.lines().filter(|l| !l.is_empty()).map(str::to_owned)),
            Err(error) => {
                eprintln!("cannot read {file}: {error}");
                return ExitCode::FAILURE;
            }
        }
    }
    let unreached = must_reach::unreached(&hits);
    let total = MUST_REACH.len() + journal_sim::inputs::CLASSES.len();
    println!("must-reach: {} of {total} reached", total - unreached.len());
    for seen in &unreached {
        let proves = MUST_REACH
            .iter()
            .find(|must| must.seen == *seen)
            .map_or("an input class of the workload (src/inputs.rs)", |must| {
                must.proves
            });
        match seen {
            Seen::Mark(message) => println!("UNREACHED mark {message:?}: {proves}"),
            Seen::Count(kind) => println!("UNREACHED count {kind:?}: {proves}"),
        }
    }
    if unreached.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
