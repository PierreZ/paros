//! A campaign: many seeds of one system at one fault level, under
//! moonpool-sim.
//!
//! A campaign builds the simulation of a system:
//!
//! - the processes of the system;
//! - the workload ([`crate::workload::JournalWorkload`]), with swarm testing
//!   of its kinds of call;
//! - the faults of the level ([`Level::apply`]), on while the workload
//!   runs, then a quiet tail on the live processes, where the workload
//!   reads the journal back and the judges decide.
//!
//! The runner draws the seeds. No campaign names a seed, and no test
//! depends on one (Pierre, 2026-12-03: no pinned seed). A red seed is a
//! finding: the report names it, so that a person can replay it with
//! [`Campaign::replay`], and a campaign never runs it again. A seed that
//! turns red only after the seeds before it in its thread is a finding too:
//! the report names the run of each thread ([`Run`]), and
//! [`Campaign::replay_run`] runs the same sequence again. The CI of a pull
//! request runs the pull request merged with `main`: a red seed of it
//! replays on that merge.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use moonpool_sim::SimulationBuilder;

use crate::level::Level;
use crate::system::System;
use crate::workload::{JournalWorkload, RUN_FOR, Tally};

/// The run of many seeds of one system at one level.
pub struct Campaign {
    system: Arc<dyn System>,
    level: Level,
    seeds: usize,
    replay: Option<Replay>,
    canary: bool,
}

/// What a campaign replays.
#[derive(Clone, Copy)]
enum Replay {
    /// One seed alone.
    Seed(u64),
    /// The seeds of one thread of a campaign, in order.
    Run(Run),
}

/// The run of one thread of a campaign: its base seed and how many seeds
/// it drew from it. [`Campaign::replay_run`] runs the same seeds again, in
/// the same order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Run {
    /// The base seed of the thread (moonpool's `base_seed`).
    pub base: u64,
    /// How many seeds the thread ran.
    pub seeds: usize,
}

impl Campaign {
    /// A campaign of `system` at `level`, with 20 seeds.
    #[must_use]
    pub fn new(mut system: impl System, level: Level) -> Self {
        system.at_level(level);
        Self {
            system: Arc::new(system),
            level,
            seeds: 20,
            replay: None,
            canary: false,
        }
    }

    /// Runs `seeds` seeds. The runner draws them.
    #[must_use]
    pub fn seeds(mut self, seeds: usize) -> Self {
        self.seeds = seeds;
        self
    }

    /// Runs each seed twice and turns it red when the two runs draw
    /// differently (moonpool's determinism canary,
    /// `SimulationBuilder::check_determinism`): a state that outlives a
    /// run, a map iterated in random order or a wall clock read breaks the
    /// replay of a seed.
    #[must_use]
    pub fn check_determinism(mut self) -> Self {
        self.canary = true;
        self
    }

    /// Runs only `seed`, to debug a red seed that a report named.
    #[must_use]
    pub fn replay(mut self, seed: u64) -> Self {
        self.replay = Some(Replay::Seed(seed));
        self
    }

    /// Runs the seeds of one thread of a campaign again, in the same order
    /// ([`Report::runs`]), to debug a red seed that its replay alone keeps
    /// green.
    #[must_use]
    pub fn replay_run(mut self, run: Run) -> Self {
        self.replay = Some(Replay::Run(run));
        self
    }

    /// Runs every seed and returns what the judges said.
    ///
    /// The seeds run on one thread for each core, each thread with a
    /// simulation of its own and its share of the seeds: moonpool keeps the
    /// state of a simulation in its thread. Each thread derives its seeds
    /// from a base seed of its own, a bijection of one base drawn from the
    /// clock and of the thread's index, so no two threads run the same
    /// sequence. The report holds every seed of every thread.
    ///
    /// # Panics
    ///
    /// When moonpool refuses the configuration of the simulation: a bug of
    /// this crate.
    #[must_use]
    pub fn run(self) -> Report {
        let tally = Tally::default();
        let parts = match self.replay {
            Some(_) => 1,
            None => std::thread::available_parallelism()
                .map_or(1, std::num::NonZero::get)
                .clamp(1, self.seeds.max(1)),
        };
        let shares: Vec<usize> = match self.replay {
            Some(Replay::Run(run)) => vec![run.seeds],
            _ => (0..parts)
                .map(|part| self.seeds / parts + usize::from(part < self.seeds % parts))
                .collect(),
        };
        let base = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| {
                u64::try_from(since.as_nanos() & u128::from(u64::MAX)).unwrap_or(0)
            });
        let runs: Vec<Part> = std::thread::scope(|scope| {
            let handles: Vec<_> = shares
                .iter()
                .zip(0_u64..)
                .map(|(&seeds, part)| {
                    let tally = tally.clone();
                    let campaign = &self;
                    let base = match campaign.replay {
                        Some(Replay::Run(run)) => run.base,
                        _ => mix(base.wrapping_add(part)),
                    };
                    std::thread::Builder::new()
                        .stack_size(STACK)
                        .spawn_scoped(scope, move || campaign.run_part(seeds, base, tally))
                        .expect("a thread of the campaign starts")
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                })
                .collect()
        });
        let mut report = Report {
            system: self.system.name(),
            level: self.level,
            seeds: 0,
            red: Vec::new(),
            stalled: Vec::new(),
            answers: BTreeMap::new(),
            reached: BTreeSet::new(),
            runs: Vec::new(),
        };
        for part in runs {
            report.runs.push(part.run);
            report.seeds += part.seeds;
            report.red.extend(part.red);
            report.stalled.extend(part.stalled);
            report.reached.extend(part.reached);
        }
        report.answers = tally.counts();
        report
    }

    /// Runs `seeds` seeds drawn from `base` in one simulation (the replayed
    /// seed alone when [`Campaign::replay`] names one), counting the answers
    /// in `tally`.
    fn run_part(&self, seeds: usize, base: u64, tally: Tally) -> Part {
        let system = Arc::clone(&self.system);
        let level = self.level;
        let builder = self.system.processes(SimulationBuilder::new());
        let builder = level
            .apply(self.system.as_ref(), builder)
            .workload_factory(move || {
                Box::new(JournalWorkload::new(
                    Arc::clone(&system),
                    level,
                    tally.clone(),
                ))
            })
            .swarm_operations()
            .chaos_duration(RUN_FOR + Duration::from_secs(10))
            .chaos_until_run_ends();
        let builder = if self.canary {
            builder.check_determinism()
        } else {
            builder
        };
        let builder = match self.replay {
            Some(Replay::Seed(seed)) => builder.set_debug_seeds(vec![seed]).set_iterations(1),
            _ => builder.base_seed(base).set_iterations(seeds),
        };
        let report = builder.run().expect("the simulation is configured");
        let red = report
            .seeds_failing
            .iter()
            .map(|seed| RedSeed {
                seed: *seed,
                cause: report
                    .failure_causes
                    .get(seed)
                    .cloned()
                    .unwrap_or_else(|| "no cause reported".into()),
            })
            .collect();
        Part {
            run: Run { base, seeds },
            seeds: report.iterations,
            red,
            stalled: report.seeds_stalled.clone(),
            reached: reached(&report),
        }
    }
}

/// The stack of a thread of a campaign: the size of the main thread's
/// stack on Linux.
const STACK: usize = 8 << 20;

/// The finalizer of `SplitMix64`: a bijection of `u64`, so distinct inputs
/// give distinct base seeds.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// What the seeds of one thread of a campaign found.
struct Part {
    run: Run,
    seeds: usize,
    red: Vec<RedSeed>,
    stalled: Vec<u64>,
    reached: BTreeSet<String>,
}

/// The marks that `report` reached: each mark of the must-reach list that
/// moonpool reached, found by its whole message, and the name of every
/// other slot that held.
fn reached(report: &moonpool_sim::SimulationReport) -> BTreeSet<String> {
    let listed = crate::must_reach::MUST_REACH
        .iter()
        .filter_map(|must| match must.seen {
            crate::must_reach::Seen::Mark(message) => Some(message),
            crate::must_reach::Seen::Count(_) => None,
        })
        .filter(|message| report.reached(message))
        .map(str::to_owned);
    let others = report
        .assertion_results
        .iter()
        .filter(|(_, stats)| stats.successes > 0)
        .map(|(message, _)| message.clone());
    listed.chain(others).collect()
}

/// What a campaign found.
#[derive(Clone, Debug)]
pub struct Report {
    /// The name of the system.
    pub system: &'static str,
    /// The fault level.
    pub level: Level,
    /// How many seeds ran.
    pub seeds: usize,
    /// Each red seed, with its cause.
    pub red: Vec<RedSeed>,
    /// The seeds that made no progress.
    pub stalled: Vec<u64>,
    /// How many answers of each kind the seeds got, and how many events of
    /// each kind the system under test recorded, across all seeds.
    pub answers: BTreeMap<&'static str, u64>,
    /// The message of each coverage mark that held at least once across the
    /// seeds: the `assert_sometimes!` of journal-sim and the `probe!` of
    /// paros-journal and paros-consensus, which share moonpool's table. A
    /// mark of the must-reach list is here by its whole message; another
    /// mark by the name of its slot in the table.
    pub reached: BTreeSet<String>,
    /// The run of each thread, to replay its seeds in order.
    pub runs: Vec<Run>,
}

/// One seed that failed.
#[derive(Clone, Debug)]
pub struct RedSeed {
    /// The seed, to replay it with [`Campaign::replay`].
    pub seed: u64,
    /// Why it failed: the first red judge and its reason, or the error of
    /// the run.
    pub cause: String,
}

impl Report {
    /// Did every seed run, and every judge stay green on every seed?
    #[must_use]
    pub fn is_green(&self) -> bool {
        self.red.is_empty() && self.stalled.is_empty() && self.seeds > 0
    }

    /// One line for each seed that did not stay green, `<level> <seed>:
    /// <cause>`, ready for `nightly replay`, and a line when no seed ran. A failed check prints these
    /// first: the seeds of a campaign are new on each run, and the whole
    /// report is long enough that a cut or filtered output loses them.
    #[must_use]
    pub fn red_lines(&self) -> String {
        let level = format!("{:?}", self.level).to_lowercase();
        let red = self.red.iter().map(|red| {
            let cause = red.cause.replace('\n', " ");
            format!("journal-sim red seed: {level} {}: {cause}", red.seed)
        });
        let stalled = self
            .stalled
            .iter()
            .map(|seed| format!("journal-sim red seed: {level} {seed}: stalled"));
        let empty = (self.seeds == 0).then(|| format!("journal-sim: no seed ran at {level}"));
        // A seed that its replay alone keeps green replays with the seeds
        // before it in its thread.
        let not_green = !self.red.is_empty() || !self.stalled.is_empty();
        let runs = self.runs.iter().filter(|_| not_green).map(|run| {
            format!(
                "journal-sim run: nightly replay-run {level} {} {}",
                run.base, run.seeds
            )
        });
        red.chain(stalled)
            .chain(empty)
            .chain(runs)
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// How many answers of `kind` the seeds got ([`Answer::kind`](crate::operation::Answer::kind)).
    #[must_use]
    pub fn answered(&self, kind: &str) -> u64 {
        self.answers.get(kind).copied().unwrap_or_default()
    }

    /// How many events of `kind` the system under test recorded
    /// ([`Event::system_kind`](crate::event::Event::system_kind)).
    #[must_use]
    pub fn recorded(&self, kind: &str) -> u64 {
        self.answered(kind)
    }

    /// Did the coverage mark `message` hold on at least one seed?
    #[must_use]
    pub fn reached(&self, message: &str) -> bool {
        self.reached.contains(message)
    }

    /// Did `judge` turn red on at least one seed?
    #[must_use]
    pub fn turned_red(&self, judge: &str) -> bool {
        let prefix = format!("judge {judge}:");
        self.red.iter().any(|red| red.cause.contains(&prefix))
    }
}
