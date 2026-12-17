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
//! [`Campaign::replay`], and a campaign never runs it again.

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
    replay: Option<u64>,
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
        }
    }

    /// Runs `seeds` seeds. The runner draws them.
    #[must_use]
    pub fn seeds(mut self, seeds: usize) -> Self {
        self.seeds = seeds;
        self
    }

    /// Runs only `seed`, to debug a red seed that a report named.
    #[must_use]
    pub fn replay(mut self, seed: u64) -> Self {
        self.replay = Some(seed);
        self
    }

    /// Runs every seed and returns what the judges said.
    ///
    /// # Panics
    ///
    /// When moonpool refuses the configuration of the simulation: a bug of
    /// this crate.
    #[must_use]
    pub fn run(self) -> Report {
        let system = Arc::clone(&self.system);
        let level = self.level;
        let tally = Tally::default();
        let answers = tally.clone();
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
        let builder = match self.replay {
            Some(seed) => builder.set_debug_seeds(vec![seed]).set_iterations(1),
            None => builder.set_iterations(self.seeds),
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
        Report {
            system: self.system.name(),
            level,
            seeds: report.iterations,
            red,
            stalled: report.seeds_stalled.clone(),
            answers: answers.counts(),
            reached: report
                .assertion_results
                .iter()
                .filter(|(_, stats)| stats.successes > 0)
                .map(|(message, _)| message.clone())
                .collect(),
        }
    }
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
    /// paros-consensus, which share moonpool's table.
    pub reached: BTreeSet<String>,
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
        red.chain(stalled)
            .chain(empty)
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
        self.reached
            .contains(&crate::must_reach::mark_name(message))
    }

    /// Did `judge` turn red on at least one seed?
    #[must_use]
    pub fn turned_red(&self, judge: &str) -> bool {
        let prefix = format!("judge {judge}:");
        self.red.iter().any(|red| red.cause.contains(&prefix))
    }
}
