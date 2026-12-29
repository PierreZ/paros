//! The nightly run of journal-sim (`.github/workflows/journal-sim-nightly.yml`).
//!
//! - `nightly run <level> <seeds> <hits>`: runs `seeds` seeds of the journal
//!   at `level` (a name of [`Level::ALL`], in lower case: `calm`,
//!   `longdown`...), and writes how many of them reached each thing
//!   ([`Report::reach`](journal_sim::campaign::Report::reach)) to the file
//!   `hits`, after each part of the seeds. After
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
//! - `nightly shipped-stores <level> <seeds> <hits>`: as `run`, for a journal on
//!   stores with the file sizes of parosd
//!   ([`ParosJournal::with_shipped_stores`]).
//!   `nightly replay-shipped-stores <level> <seed>` replays one.
//! - `nightly waves <level> <seeds>`: as `two`, for a campaign in waves
//!   ([`Campaign::waves`]). `nightly replay-waves <level> <seed>` replays one.
//! - `nightly judge <hits>...`: reads the hits of every run of the night,
//!   and fails when an entry of the must-reach list held on no seed of any
//!   run ([`must_reach::seeds_of`]). `nightly judge --sum <sum> <hits>...` also
//!   writes how many seeds reached each entry to the file `sum`.
//! - `nightly history <history> <night> <list>=<sum>...`: adds a night to the
//!   file `history`, and prints the entries of each list that the fewest seeds
//!   reached, beside the nights before ([`night`]).
//!
//! The night records what failed, the red seeds and the unreached entries, and
//! what it nearly missed. Nothing starts a fix by itself.

use std::collections::BTreeMap;
use std::process::ExitCode;

use journal_sim::campaign::Campaign;
use journal_sim::inputs::OUTSIDE_THE_CONTRACT;
use journal_sim::level::Level;
use journal_sim::longest::Longest;
use journal_sim::must_reach::{self, MUST_REACH, Seen};
use journal_sim::night::{self, History};
use journal_sim::under_test::journals::ParosJournals;
use journal_sim::under_test::{Aim, ParosJournal};
use moonpool_sim::SeedReach;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["run", level, seeds, hits] => run(level, seeds, hits, ParosJournal::default),
        ["old-base", level, seeds, hits] => run(level, seeds, hits, old_base),
        ["hard-disks", level, seeds, hits] => run(level, seeds, hits, hard_disks),
        ["shipped-stores", level, seeds, hits] => run(level, seeds, hits, shipped_stores),
        ["canary", level, seeds] => canary(level, seeds),
        ["judge", "--sum", sum, files @ ..] if !files.is_empty() => judge(files, Some(sum)),
        ["judge", files @ ..] if !files.is_empty() => judge(files, None),
        ["history", nights, name, lists @ ..] if !lists.is_empty() => {
            match history(nights, name, lists) {
                Ok(()) => ExitCode::SUCCESS,
                Err(why) => {
                    eprintln!("{why}");
                    ExitCode::FAILURE
                }
            }
        }
        ["two", level, seeds] => few(level, seeds, "two", |level| {
            ParosJournals::two().campaign(level)
        }),
        ["waves", level, seeds] => few(level, seeds, "waves", waves),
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
        ["replay-shipped-stores", level, seed] => {
            replay(level, seed, |level| Campaign::new(shipped_stores(), level))
        }
        ["replay-waves", level, seed] => replay(level, seed, waves),
        ["replay-two", level, seed] => {
            replay(level, seed, |level| ParosJournals::two().campaign(level))
        }
        _ => {
            eprintln!(
                "usage: nightly run <level> <seeds> <hits> | nightly judge [--sum <sum>] <hits>... \
                 | nightly history <history> <night> <list>=<sum>... \
                 | nightly replay <level> <seed> | nightly canary <level> <seeds> \
                 | nightly two <level> <seeds> | nightly replay-two <level> <seed> \
                 | nightly replay-learners <level> <seed> \
                 | nightly old-base <level> <seeds> <hits> \
                 | nightly replay-old-base <level> <seed> \
                 | nightly hard-disks <level> <seeds> <hits> \
                 | nightly replay-hard-disks <level> <seed> \
                 | nightly shipped-stores <level> <seeds> <hits> \
                 | nightly replay-shipped-stores <level> <seed> \
                 | nightly waves <level> <seeds> | nightly replay-waves <level> <seed>"
            );
            ExitCode::FAILURE
        }
    }
}

/// A journal under several windows of faults.
fn waves(level: Level) -> Campaign {
    Campaign::new(ParosJournal::default(), level).waves()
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

/// A journal on stores with the file sizes of parosd.
fn shipped_stores() -> ParosJournal {
    ParosJournal::default().with_shipped_stores()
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
    print!("{}", report.longest);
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

/// Runs `seeds` seeds of the campaign `name` at one level. It writes no hits.
fn few(level: &str, seeds: &str, name: &str, campaign: fn(Level) -> Campaign) -> ExitCode {
    let Some(level) = level_named(level) else {
        eprintln!("no level {level:?}: one of {:?}", Level::ALL);
        return ExitCode::FAILURE;
    };
    let Ok(seeds) = seeds.parse::<usize>() else {
        eprintln!("seeds {seeds:?} is not a count");
        return ExitCode::FAILURE;
    };
    let report = campaign(level).seeds(seeds).run();
    println!(
        "{level:?} {name}: {} seeds, {} red, {} stalled",
        report.seeds,
        report.red.len(),
        report.stalled.len()
    );
    print!("{}", report.longest);
    if report.is_green() {
        ExitCode::SUCCESS
    } else {
        // Not ready for `nightly replay`, which runs the ordinary campaign.
        println!(
            "{name}, replay with `nightly replay-{name}`:\n{}",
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
    print!("{}", report.longest);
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
    let mut reach = SeedReach::default();
    let mut longest = Longest::default();
    let mut green = true;
    let (mut ran, mut red, mut stalled, mut priced_lost) = (0, 0, 0, 0);
    while ran < seeds {
        let report = Campaign::new(system(), level)
            .seeds(PART.min(seeds - ran))
            .run();
        reach.absorb(&report.reach);
        longest.absorb(&report.longest);
        if let Err(why) = night::write(hits, &reach) {
            eprintln!("{why}");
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
        print!("{longest}");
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

/// Judges the sum of the runs whose hits are in `files`, and writes how many
/// seeds reached each entry to `sum` when it is given.
fn judge(files: &[&str], sum: Option<&str>) -> ExitCode {
    let reach = match night::read_all(files.iter().copied()) {
        Ok(reach) => reach,
        Err(why) => {
            eprintln!("{why}");
            return ExitCode::FAILURE;
        }
    };
    let entries = must_reach::seeds_of(&reach);
    if let Some(sum) = sum {
        let sites = entries
            .iter()
            .map(|(seen, seeds)| (must_reach::line(*seen), *seeds));
        let entries = SeedReach {
            seeds: reach.seeds,
            sites: sites.collect(),
        };
        if let Err(why) = night::write(sum, &entries) {
            eprintln!("{why}");
            return ExitCode::FAILURE;
        }
    }
    let unreached: Vec<Seen> = entries
        .iter()
        .filter_map(|(seen, seeds)| (*seeds == 0).then_some(*seen))
        .collect();
    let total = entries.len();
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

/// Adds the night `name` to the history in the file `history`, a new one when
/// there is no such file, and prints the thinnest entries of the night. Each of
/// `lists` is `<list>=<file>`; the files of one list add up.
fn history(history: &str, name: &str, lists: &[&str]) -> Result<(), String> {
    let mut nights = match std::fs::read_to_string(history) {
        Ok(text) => History::parse(&text)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => History::default(),
        Err(error) => return Err(format!("cannot read {history}: {error}")),
    };
    let mut files: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for one in lists {
        let (list, file) = one
            .split_once('=')
            .ok_or_else(|| format!("{one:?} is not <list>=<file>"))?;
        files.entry(list).or_default().push(file);
    }
    for (list, files) in files {
        nights.add(name, list, night::read_all(files)?);
    }
    let text = nights.text()?;
    std::fs::write(history, text).map_err(|error| format!("cannot write {history}: {error}"))?;
    print!("{}", nights.thinnest(name));
    Ok(())
}
