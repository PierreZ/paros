//! A campaign: many seeds of one system at one fault level, under
//! moonpool-sim.
//!
//! A campaign builds the simulation of a system:
//!
//! - the processes of the system;
//! - the workload ([`crate::workload::JournalWorkload`], or the one of
//!   [`Campaign::workload`]), with swarm testing of its kinds of call;
//! - the faults of the level ([`Level::apply`]), on while the workload
//!   runs, then a quiet tail on the live processes, where the workload
//!   reads the journal back and the judges decide.
//!
//! The runner draws the seeds. No campaign names a seed, and no test
//! depends on one (Pierre, 2026-12-03: no pinned seed). A red seed is a
//! finding: the report names it, so that a person can replay it with
//! [`Campaign::replay`], and a campaign never runs it again. The CI of a
//! pull request runs the pull request merged with `main`: a red seed of it
//! replays on that merge.
//!
//! The campaign also names each seed when it starts and when it ends, and a
//! seed that never ends turns it red ([`crate::watch`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use moonpool_sim::{SeedReach, SimulationBuilder, Workload};

use crate::event::Registry;
use crate::level::Level;
use crate::longest::Longest;
use crate::must_reach::{Seen, line};
use crate::system::System;
use crate::watch::{FAR_LIMIT, Names, Seat, Watch};
use crate::workload::{JournalWorkload, RUN_FOR, Tally, waves};

/// The run of many seeds of one system at one level.
pub struct Campaign {
    system: Arc<dyn System>,
    level: Level,
    seeds: usize,
    replay: Option<u64>,
    canary: bool,
    faults_for: Duration,
    workload: Factory,
    /// The run comes in waves ([`Campaign::waves`]).
    in_waves: bool,
    /// The workload is one of [`Campaign::workload`].
    custom: bool,
    /// The limit of one seed on the wall clock ([`Campaign::far_limit`]).
    far_limit: Duration,
}

/// What makes the workload of a seed: the system, the level, and the tally
/// that the workload adds the counts of the seed to.
type Factory = Arc<dyn Fn(Arc<dyn System>, Level, Tally) -> Box<dyn Workload> + Send + Sync>;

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
            faults_for: RUN_FOR + Duration::from_secs(10),
            workload: Arc::new(|system, level, tally| {
                Box::new(JournalWorkload::new(system, level, tally))
            }),
            in_waves: false,
            custom: false,
            far_limit: FAR_LIMIT,
        }
    }

    /// Runs each seed in waves ([`waves`]): [`waves::COUNT`] windows of the
    /// faults of the level, of [`RUN_FOR`] each, with a quiet gap between
    /// two, where the journal must settle before the next window
    /// (moonpool's `SimulationBuilder::chaos_rounds`). Each window runs
    /// every fault of the level for [`RUN_FOR`]; a campaign without waves
    /// runs its one window until its clients end, at most 10 s longer. Only the
    /// [`JournalWorkload`] runs in waves.
    ///
    /// # Panics
    ///
    /// When the campaign runs a workload of [`Campaign::workload`].
    #[must_use]
    pub fn waves(mut self) -> Self {
        assert!(!self.custom, "only the journal workload runs in waves");
        self.in_waves = true;
        self.workload = Arc::new(|system, level, tally| {
            Box::new(JournalWorkload::new(system, level, tally).in_waves())
        });
        self
    }

    /// Runs the workload that `workload` makes, in place of the
    /// [`JournalWorkload`]: the simulation of a library above the journal
    /// keeps the levels, the faults and the report of this crate.
    ///
    /// # Panics
    ///
    /// When the campaign runs in waves ([`Campaign::waves`]).
    #[must_use]
    pub fn workload(
        mut self,
        workload: impl Fn(Arc<dyn System>, Level, Tally) -> Box<dyn Workload> + Send + Sync + 'static,
    ) -> Self {
        assert!(!self.in_waves, "only the journal workload runs in waves");
        self.workload = Arc::new(workload);
        self.custom = true;
        self
    }

    /// Stops the faults after `faults_for` at the latest. They stop before
    /// that when the workload ends its run.
    #[must_use]
    pub fn faults_for(mut self, faults_for: Duration) -> Self {
        self.faults_for = faults_for;
        self
    }

    /// Ends the program, with the red line of the seed, when a seed runs for
    /// longer than `limit` ([`crate::watch`]). [`FAR_LIMIT`] by default. Only
    /// the control of the watch needs another one.
    #[must_use]
    pub fn far_limit(mut self, limit: Duration) -> Self {
        self.far_limit = limit;
        self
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
        self.replay = Some(seed);
        self
    }

    /// Runs every seed and returns what the judges said.
    ///
    /// The seeds run on every core ([`spread`]), each thread with a
    /// simulation of its own. The report holds every seed of every thread.
    ///
    /// # Panics
    ///
    /// When moonpool refuses the configuration of the simulation: a bug of
    /// this crate.
    #[must_use]
    pub fn run(self) -> Report {
        let tally = Tally::default();
        let watch = Watch::new(self.names(), self.far_limit);
        let run_part = |seeds, base| self.run_part(seeds, base, tally.clone(), &watch.seat());
        let runs: Vec<Part> = watch.over(|| match self.replay {
            Some(_) => vec![run_part(1, 0)],
            None => spread(self.seeds, run_part),
        });
        let mut report = Report {
            system: self.system.name(),
            level: self.level,
            seeds: 0,
            red: Vec::new(),
            stalled: Vec::new(),
            answers: BTreeMap::new(),
            longest: tally.longest(),
            reach: SeedReach::default(),
        };
        for part in runs {
            report.seeds += part.seeds;
            report.red.extend(part.red);
            report.stalled.extend(part.stalled);
            report.reach.seeds += part.reach.seeds;
            for (mark, seeds) in part.reach.sites {
                *report
                    .reach
                    .sites
                    .entry(format!("mark {mark}"))
                    .or_default() += seeds;
            }
        }
        report.answers = tally.counts();
        let counts = tally.seeds();
        let counts = counts.map(|(kind, seeds)| (format!("count {kind}"), seeds));
        report.reach.sites.extend(counts);
        report
    }

    /// How the watch names this campaign.
    fn names(&self) -> Names {
        let level = format!("{:?}", self.level).to_lowercase();
        let waves = if self.in_waves { " in waves" } else { "" };
        // Only the campaign in waves has one command, whatever its system.
        let replay = format!("nightly replay-waves {level} <seed>");
        Names {
            simulation: "journal-sim",
            campaign: format!("{level}{waves}"),
            level,
            replay: self.in_waves.then_some(replay),
            last: Registry::last_of_all,
        }
    }

    /// Runs `seeds` seeds drawn from `base` in one simulation (the replayed
    /// seed alone when [`Campaign::replay`] names one), counting the answers
    /// in `tally`. The watch sees each seed at `seat`.
    fn run_part(&self, seeds: usize, base: u64, tally: Tally, seat: &Seat) -> Part {
        let system = Arc::clone(&self.system);
        let level = self.level;
        let workload = Arc::clone(&self.workload);
        let builder = self.system.processes(SimulationBuilder::new());
        let builder = level
            .apply(self.system.as_ref(), builder)
            .workload_factory({
                let seat = seat.clone();
                move || seat.starts(workload(Arc::clone(&system), level, tally.clone()))
            })
            .swarm_operations();
        let builder = if self.in_waves {
            builder
                .chaos_duration(RUN_FOR)
                .chaos_rounds(waves::COUNT..=waves::COUNT, waves::GAP[0]..=waves::GAP[1])
        } else {
            builder
                .chaos_duration(self.faults_for)
                .chaos_until_run_ends()
        };
        let builder = if self.canary {
            builder.check_determinism()
        } else {
            builder
        };
        let builder = match self.replay {
            Some(seed) => builder.set_debug_seeds(vec![seed]).set_iterations(1),
            None => builder.base_seed(base).set_iterations(seeds),
        };
        let report = builder.run().expect("the simulation is configured");
        seat.ends();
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
            seeds: report.iterations,
            red,
            stalled: report.seeds_stalled.clone(),
            reach: report.reach,
        }
    }
}

/// Runs `seeds` seeds on one thread for each core, and returns what each
/// thread found. `run` gets the share of its thread and a base seed.
///
/// moonpool keeps the state of a simulation in its thread. The base seeds
/// are a bijection of one base drawn from the clock and of the index of the
/// thread, so no two threads run the same sequence.
///
/// # Panics
///
/// When a thread does not start, or panics.
pub fn spread<T: Send>(seeds: usize, run: impl Fn(usize, u64) -> T + Sync) -> Vec<T> {
    let parts = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .clamp(1, seeds.max(1));
    let base = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_nanos() & u128::from(u64::MAX)).unwrap_or(0)
        });
    let run = &run;
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..parts)
            .zip(0_u64..)
            .map(|(part, index)| {
                let share = seeds / parts + usize::from(part < seeds % parts);
                let base = mix(base.wrapping_add(index));
                std::thread::Builder::new()
                    .stack_size(STACK)
                    .spawn_scoped(scope, move || run(share, base))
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
    })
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
    seeds: usize,
    red: Vec<RedSeed>,
    stalled: Vec<u64>,
    /// The marks alone, each by its message.
    reach: SeedReach,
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
    /// The longest value of each measure of the end of a run, with its seed.
    pub longest: Longest,
    /// How many seeds reached each thing, by the name that [`line`] gives:
    /// each coverage mark (the `assert_sometimes!` of journal-sim and the
    /// `probe!` of paros-journal and paros-consensus) by its whole message,
    /// and each kind of `answers`.
    pub reach: SeedReach,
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
    pub fn reached(&self, message: &'static str) -> bool {
        self.reach.of(&line(Seen::Mark(message))) > 0
    }

    /// How many seeds did each of `kinds`, 0 included, each named
    /// `<run>: <kind>`: for the table of a night ([`crate::night`]).
    #[must_use]
    pub fn reach_of(&self, run: &str, kinds: &[&'static str]) -> SeedReach {
        let sites = kinds.iter().map(|kind| {
            let seeds = self.reach.of(&line(Seen::Count(kind)));
            (format!("{run}: {kind}"), seeds)
        });
        SeedReach {
            seeds: self.reach.seeds,
            sites: sites.collect(),
        }
    }

    /// Did `judge` turn red on at least one seed?
    #[must_use]
    pub fn turned_red(&self, judge: &str) -> bool {
        let prefix = format!("judge {judge}:");
        self.red.iter().any(|red| red.cause.contains(&prefix))
    }
}
