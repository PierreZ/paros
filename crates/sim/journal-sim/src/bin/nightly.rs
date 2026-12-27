//! The nightly run of journal-sim (`.github/workflows/journal-sim-nightly.yml`).
//!
//! - `nightly run <level> <seeds> <hits>`: runs `seeds` seeds of the journal
//!   at `level` (a name of [`Level::ALL`], in lower case: `calm`,
//!   `longdown`...), and writes what they reached to the file `hits`, one
//!   line each ([`must_reach::hits`]), after each part of the seeds. After
//!   the last part it writes the file `<hits>.done`: a level without it did
//!   not finish. It prints each red or stalled seed, to replay with
//!   `Campaign::replay`, and fails when there is one, or when
//!   a seed drew an input outside the contract of the journal
//!   ([`OUTSIDE_THE_CONTRACT`]). The runner draws the seeds: each night runs
//!   new ones.
//! - `nightly canary <level> <seeds>`: runs `seeds` seeds at `level`, each
//!   twice, and fails when a seed does not replay the same draws
//!   (moonpool's determinism canary) or is red.
//! - `nightly two <level> <seeds>`: runs `seeds` seeds of two journals on
//!   the same machines ([`ParosJournals`]) at `level`, and fails when one is
//!   red or stalled. `nightly replay-two <level> <seed>` replays one.
//! - `nightly replay-learners <level> <seed>`: replays a seed of a journal
//!   of five members whose only two learners of a slot lose their disks
//!   ([`Aim::Learners`]).
//! - `nightly old-base <level> <seeds> <hits>`: as `run`, for the strike that
//!   needs some hundred seeds of its own ([`Aim::OldBase`]).
//!   `nightly replay-old-base <level> <seed>` replays one.
//! - `nightly hard-disks <level> <seeds> <hits>`: as `run`, for a journal on
//!   hard disks that readers read while a program writes
//!   ([`ParosJournal::on_hard_disks`]), at a level with storage faults.
//!   `nightly replay-hard-disks <level> <seed>` replays one.
//! - `nightly replay-waves <level> <seed>`: replays a seed of a campaign in
//!   waves ([`Campaign::waves`]).
//! - `nightly judge <hits>...`: reads the hits of every run of the night,
//!   and fails when an entry of the must-reach list held on no seed of any
//!   run ([`must_reach::unreached`]).
//!
//! The night records only what failed: the red seeds and the unreached
//! entries. Nothing starts a fix by itself.

use std::collections::BTreeSet;
use std::process::ExitCode;

use journal_sim::campaign::Campaign;
use journal_sim::inputs::OUTSIDE_THE_CONTRACT;
use journal_sim::level::Level;
use journal_sim::must_reach::{self, MUST_REACH, Seen};
use journal_sim::under_test::journals::ParosJournals;
use journal_sim::under_test::{Aim, ParosJournal};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["run", level, seeds, hits] => run(level, seeds, hits, ParosJournal::default),
        ["old-base", level, seeds, hits] => run(level, seeds, hits, old_base),
        ["hard-disks", level, seeds, hits] => run(level, seeds, hits, hard_disks),
        ["canary", level, seeds] => canary(level, seeds),
        ["judge", files @ ..] if !files.is_empty() => judge(files),
        ["two", level, seeds] => two(level, seeds),
        ["replay", level, seed] => replay(level, seed, |level| {
            Campaign::new(ParosJournal::default(), level)
        }),
        ["replay-learners", level, seed] => replay(level, seed, |level| {
            Campaign::new(ParosJournal::default().of_five(Aim::Learners), level)
        }),
        ["replay-old-base", level, seed] => {
            replay(level, seed, |level| Campaign::new(old_base(), level))
        }
        ["replay-hard-disks", level, seed] => {
            replay(level, seed, |level| Campaign::new(hard_disks(), level))
        }
        ["replay-waves", level, seed] => replay(level, seed, |level| {
            Campaign::new(ParosJournal::default(), level).waves()
        }),
        ["replay-two", level, seed] => {
            replay(level, seed, |level| ParosJournals::two().campaign(level))
        }
        _ => {
            eprintln!(
                "usage: nightly run <level> <seeds> <hits> | nightly judge <hits>... \
                 | nightly replay <level> <seed> | nightly canary <level> <seeds> \
                 | nightly two <level> <seeds> | nightly replay-two <level> <seed> \
                 | nightly replay-learners <level> <seed> \
                 | nightly old-base <level> <seeds> <hits> \
                 | nightly replay-old-base <level> <seed> \
                 | nightly hard-disks <level> <seeds> <hits> \
                 | nightly replay-hard-disks <level> <seed> \
                 | nightly replay-waves <level> <seed>"
            );
            ExitCode::FAILURE
        }
    }
}

/// A journal of five members where a node boots with an old base above cleared
/// slots, in a few of a hundred seeds.
fn old_base() -> ParosJournal {
    ParosJournal::default().of_five(Aim::OldBase)
}

/// A journal on hard disks, read while a program writes.
fn hard_disks() -> ParosJournal {
    ParosJournal::default().on_hard_disks()
}

fn level_named(name: &str) -> Option<Level> {
    Level::ALL
        .into_iter()
        .find(|level| format!("{level:?}").to_lowercase() == name)
}

/// Runs one seed at one level, to debug a red seed that a report named.
fn replay(level: &str, seed: &str, campaign: impl Fn(Level) -> Campaign) -> ExitCode {
    let Some(level) = level_named(level) else {
        eprintln!("no level {level:?}: one of {:?}", Level::ALL);
        return ExitCode::FAILURE;
    };
    let Ok(seed) = seed.parse::<u64>() else {
        eprintln!("seed {seed:?} is not a number");
        return ExitCode::FAILURE;
    };
    let report = campaign(level).replay(seed).run();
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

/// Runs `seeds` seeds of two journals on the same machines at one level.
fn two(level: &str, seeds: &str) -> ExitCode {
    let Some(level) = level_named(level) else {
        eprintln!("no level {level:?}: one of {:?}", Level::ALL);
        return ExitCode::FAILURE;
    };
    let Ok(seeds) = seeds.parse::<usize>() else {
        eprintln!("seeds {seeds:?} is not a count");
        return ExitCode::FAILURE;
    };
    let report = ParosJournals::two().campaign(level).seeds(seeds).run();
    println!(
        "{level:?} two journals: {} seeds, {} red, {} stalled",
        report.seeds,
        report.red.len(),
        report.stalled.len()
    );
    if report.is_green() {
        ExitCode::SUCCESS
    } else {
        // Not ready for `nightly replay`, which runs one journal.
        println!(
            "two journals, replay with `nightly replay-two`:\n{}",
            report.red_lines()
        );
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

/// How many seeds one part of a level runs ([`run`]): the parts keep each
/// core busy, and a level that runs out of time loses one part at most.
const PART: usize = 150;

/// Runs `seeds` seeds at one level, in parts of [`PART`] seeds. Each part
/// prints its red and stalled seeds and adds what it reached to the file
/// `hits` when it ends, so a level that the workflow stops keeps every part
/// before.
fn run(level: &str, seeds: &str, hits: &str, system: fn() -> ParosJournal) -> ExitCode {
    let Some(level) = level_named(level) else {
        eprintln!("no level {level:?}: one of {:?}", Level::ALL);
        return ExitCode::FAILURE;
    };
    let Ok(seeds) = seeds.parse::<usize>() else {
        eprintln!("seeds {seeds:?} is not a count");
        return ExitCode::FAILURE;
    };
    let done = format!("{hits}.done");
    if let Err(error) = std::fs::remove_file(&done)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        eprintln!("cannot remove {done}: {error}");
        return ExitCode::FAILURE;
    }
    let mut reached = BTreeSet::new();
    let mut green = true;
    let (mut ran, mut red, mut stalled, mut priced_lost) = (0, 0, 0, 0);
    while ran < seeds {
        let report = Campaign::new(system(), level)
            .seeds(PART.min(seeds - ran))
            .run();
        reached.extend(must_reach::hits(&report));
        let lines: Vec<&str> = reached.iter().map(String::as_str).collect();
        if let Err(error) = std::fs::write(hits, lines.join("\n") + "\n") {
            eprintln!("cannot write {hits}: {error}");
            return ExitCode::FAILURE;
        }
        for red in &report.red {
            println!("RED {level:?} seed {}: {}", red.seed, red.cause);
        }
        for seed in &report.stalled {
            println!("STALLED {level:?} seed {seed}");
        }
        // The inputs outside the contract are never sent: the list names
        // them, it never excuses them.
        for class in OUTSIDE_THE_CONTRACT {
            if report.answered(class) > 0 {
                println!("OUTSIDE THE CONTRACT {level:?}: {class}");
                green = false;
            }
        }
        green &= report.is_green();
        ran += PART.min(seeds - ran);
        red += report.red.len();
        stalled += report.stalled.len();
        priced_lost += report.recorded("copy priced lost, opened clean");
        println!(
            "{level:?}: {ran} of {seeds} seeds, {red} red, {stalled} stalled, {priced_lost} opens \
             of a whole store that the fault engine priced lost"
        );
    }
    if let Err(error) = std::fs::write(&done, "") {
        eprintln!("cannot write {done}: {error}");
        return ExitCode::FAILURE;
    }
    if green {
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
