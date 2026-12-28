//! A campaign: many seeds of the cell at one fault level.
//!
//! The runner draws the seeds. A red seed is a finding: replay it with
//! [`Campaign::replay`].

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use journal_sim::campaign::spread;
use journal_sim::level::Level;
use journal_sim::watch::{Names, Seat, Watch};
use moonpool_sim::engine::Kind;
use moonpool_sim::{GroupFaults, SimulationBuilder, current_sim_seed};

use crate::departure::Departure;
use crate::large_files::LargeFiles;
use crate::load::DiskSizes;
use crate::machine::Machine;
use crate::must_reach;
use crate::neighbour::NEIGHBOUR;
use crate::numbers::Keeps;
use crate::planted::Break;
use crate::program::{FAULTS_FOR, Program, waves};
use crate::record::Record;
use crate::replacements::{self, Replacements};
use crate::rot::StoreRot;
use crate::whole::{Longest, keep_longest};
use crate::{GROUP, MACHINES};

type Counts = BTreeMap<&'static str, u64>;

/// How often each thing happened, over all the seeds, and the story of the
/// last one.
#[derive(Clone, Default)]
pub(crate) struct Tally(Arc<Mutex<All>>);

/// What all the seeds did.
#[derive(Clone, Default)]
struct All {
    counts: Counts,
    /// The seeds that did each thing of `counts`. Two cells of one run have one seed.
    seeds: BTreeMap<&'static str, BTreeSet<u64>>,
    longest: Longest,
    /// The one of the last seed.
    story: Vec<String>,
    seals: Vec<u64>,
}

impl Tally {
    pub(crate) fn add(&self, record: &Record) {
        let mut all = self.lock();
        for (what, count) in record.counts() {
            *all.counts.entry(what).or_default() += count;
            if count > 0 {
                all.seeds
                    .entry(what)
                    .or_default()
                    .insert(current_sim_seed());
            }
        }
        for (what, time) in record.longest() {
            keep_longest(&mut all.longest, what, time);
        }
        all.story = record.story();
        all.seals.extend(record.sealed());
    }

    fn lock(&self) -> MutexGuard<'_, All> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// How the faults of a run come.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// In one long window.
    Long,
    /// In [`waves`] ([`Campaign::in_waves`]).
    Waves,
    /// In waves, with no timed restart ([`Campaign::aimed`]).
    Aimed,
    /// In one long window, and every first machine loses its disk
    /// ([`Campaign::replaces`]).
    Replaces,
    /// In one long window, with a second cell in the run ([`Campaign::beside`]).
    Beside,
    /// In one long window, on the file sizes that parosd ships
    /// ([`Campaign::on_shipped_stores`]).
    ShippedStores,
}

impl Mode {
    fn is_in_waves(self) -> bool {
        matches!(self, Self::Waves | Self::Aimed)
    }

    /// The mode and `level`, as the lines of a report name them.
    fn at(self, level: Level) -> String {
        let mode = match self {
            Self::Long => "",
            Self::Waves => "waves ",
            Self::Aimed => "aimed ",
            Self::Replaces => "replaces ",
            Self::Beside => "beside ",
            Self::ShippedStores => "shipped-stores ",
        };
        format!("{mode}{}", name(level))
    }

    /// The command of `cell` that replays a seed.
    fn replay(self) -> &'static str {
        match self {
            Self::Long => "replay",
            Self::Waves => "replay-waves",
            Self::Aimed => "replay-aimed",
            Self::Replaces => "replay-replaces",
            Self::Beside => "replay-beside",
            Self::ShippedStores => "replay-shipped-stores",
        }
    }
}

fn name(level: Level) -> String {
    format!("{level:?}").to_lowercase()
}

/// The limit of one seed on the wall clock ([`journal_sim::watch`]). It is
/// longer than the one of journal-sim: a seed takes one to seven minutes on a core of
/// its own, and in CI two of the controls, or a control and other campaigns, share the
/// cores (`.config/nextest.toml`).
pub const FAR_LIMIT: Duration = Duration::from_mins(30);

/// The run of many seeds at one level.
#[derive(Clone, Copy, Debug)]
pub struct Campaign {
    level: Level,
    machines: usize,
    seeds: usize,
    replay: Option<u64>,
    canary: bool,
    mode: Mode,
    planted: Option<Break>,
    keeps: Keeps,
    /// The limit of one seed on the wall clock ([`Campaign::far_limit`]).
    far_limit: Duration,
}

/// What a campaign found.
#[derive(Clone, Debug)]
pub struct Report {
    /// The fault level.
    pub level: Level,
    /// How the faults came.
    pub mode: Mode,
    /// How many seeds ran.
    pub seeds: usize,
    /// Each seed that failed or stalled, with the cause.
    pub red: Vec<(u64, String)>,
    /// How often each thing happened, over all the seeds.
    pub counts: Counts,
    /// How many seeds did each thing of `counts` at least once.
    pub seeds_of: Counts,
    /// The longest time of each step of the quiet tail, over all the seeds.
    pub longest: BTreeMap<&'static str, Duration>,
    /// What happened in the replayed seed, in order.
    pub story: Vec<String>,
    /// One number for each seed that came to its end. Two runs of one seed with one
    /// number went the same way.
    pub seals: Vec<u64>,
}

impl Campaign {
    /// A campaign of `seeds` seeds at `level`.
    #[must_use]
    pub fn new(level: Level, seeds: usize) -> Self {
        Self {
            level,
            machines: MACHINES,
            seeds,
            replay: None,
            canary: false,
            mode: Mode::Long,
            planted: None,
            keeps: Keeps::Judged,
            far_limit: FAR_LIMIT,
        }
    }

    /// Ends the program, with the red line of the seed, when a seed runs for
    /// longer than `limit` ([`journal_sim::watch`]). [`FAR_LIMIT`] by default.
    /// Only the control of the watch needs another one.
    #[must_use]
    pub fn far_limit(mut self, limit: Duration) -> Self {
        self.far_limit = limit;
        self
    }

    /// Forms the cell of `machines` machines, and not of [`MACHINES`].
    #[must_use]
    pub fn machines(mut self, machines: usize) -> Self {
        self.machines = machines;
        self
    }

    /// Runs only `seed`, which a report named.
    #[must_use]
    pub fn replay(mut self, seed: u64) -> Self {
        self.replay = Some(seed);
        self
    }

    /// Runs the faults in [`waves`], so that they strike a controller that
    /// serves. Such a seed costs more CPU than another one,
    /// because the cell works between two windows.
    #[must_use]
    pub fn in_waves(mut self) -> Self {
        self.mode = Mode::Waves;
        self
    }

    /// Runs the faults in [`waves`], and the fault engine restarts and wipes no
    /// machine: no timed restart, no power loss, no crash at a hint or after
    /// rot. A machine stops only when `line.rs` aims at the controller, or when
    /// its own disk failed. The faults of the network, the disks, the clocks and
    /// the CPU stay as the level gives them. With timed restarts the
    /// journal of the election seldom has a quorum for long, so no other machine
    /// takes the turn of a controller that stopped. These seeds come beside
    /// those of [`Campaign::in_waves`], which have every fault.
    #[must_use]
    pub fn aimed(mut self) -> Self {
        self.mode = Mode::Aimed;
        self
    }

    /// Every first machine loses its disk, one after the other, beside the
    /// faults of the level ([`replacements`]). Such a seed is long too.
    #[must_use]
    pub fn replaces(mut self) -> Self {
        self.mode = Mode::Replaces;
        self
    }

    /// Puts a second cell in the run, and brings the two together
    /// ([`crate::neighbour`]). Such a seed costs the CPU of two.
    #[must_use]
    pub fn beside(mut self) -> Self {
        self.mode = Mode::Beside;
        self
    }

    /// Runs machines whose stores have the file sizes that parosd ships
    /// ([`crate::large_files`]). The machines of every other run write small files, so that
    /// a run fills many.
    #[must_use]
    pub fn on_shipped_stores(mut self) -> Self {
        self.mode = Mode::ShippedStores;
        self
    }

    /// Runs each seed two times. A seed that draws differently is red.
    #[must_use]
    pub fn check_determinism(mut self) -> Self {
        self.canary = true;
        self
    }

    /// Plants `planted` in every machine.
    #[must_use]
    pub fn plant(mut self, planted: Break) -> Self {
        self.planted = Some(planted);
        self
    }

    /// Runs `seed` two times: the machines keep their numbers,
    /// then they drop them. Gives where the two runs part before their quiet end, or
    /// `None` when they go the same way.
    ///
    /// # Errors
    ///
    /// Why one of the two runs has no quiet end.
    pub fn parts(self, seed: u64) -> Result<Option<String>, String> {
        let run = |keeps| {
            let report = Self { keeps, ..self }.replay(seed).run();
            if report.is_green() && report.seals.len() == 1 {
                Ok(report)
            } else {
                Err(report.text())
            }
        };
        let (with, without) = (run(Keeps::Compared)?, run(Keeps::Nothing)?);
        if with.seals == without.seals {
            return Ok(None);
        }
        let mut lines = with.story.iter().zip(&without.story);
        // No line, or one after the quiet end: only a count or the time differs.
        let first = lines.find(|(with, without)| with != without);
        let level = self.level;
        Ok(Some(format!(
            "{level:?} {seed} parts at (with, without): {first:?}"
        )))
    }

    /// Runs every seed.
    #[must_use]
    pub fn run(self) -> Report {
        let tally = Tally::default();
        let watch = Watch::new(self.names(), self.far_limit);
        let part = |seeds, base| self.part(seeds, base, &tally, &watch.seat());
        let parts = watch.over(|| match self.replay {
            Some(_) => vec![part(1, 0)],
            None => spread(self.seeds, part),
        });
        let mut report = Report {
            level: self.level,
            mode: self.mode,
            seeds: 0,
            red: Vec::new(),
            counts: Counts::new(),
            seeds_of: Counts::new(),
            longest: Longest::new(),
            story: Vec::new(),
            seals: Vec::new(),
        };
        for (seeds, red) in parts {
            report.seeds += seeds;
            report.red.extend(red);
        }
        let all = tally.lock().clone();
        report.longest = all.longest;
        report.counts = all.counts;
        let seeds = all.seeds.iter();
        report.seeds_of = seeds
            .map(|(what, seeds)| (*what, seeds.len() as u64))
            .collect();
        report.seals = all.seals;
        if self.replay.is_some() {
            report.story = all.story;
        }
        report
    }

    /// How the watch names this campaign.
    fn names(&self) -> Names {
        let level = self.mode.at(self.level);
        let mut campaign = level.clone();
        let mut replay = format!("cell {} {} <seed>", self.mode.replay(), name(self.level));
        if self.machines != MACHINES {
            let _ = write!(campaign, ", {} machines", self.machines);
            let _ = write!(replay, " {}", self.machines);
        }
        if let Some(planted) = self.planted {
            let _ = write!(campaign, ", {planted:?}");
        }
        Names {
            simulation: "parosd-sim",
            level,
            campaign,
            // `cell` replays no seed with a planted break.
            replay: self.planted.is_none().then_some(replay),
            last: Record::last_of_all,
        }
    }

    /// Does one machine stop for good? A run that replaces every first machine needs
    /// each of them back. An aimed run has only the stops that hit the controller.
    fn departs(&self) -> bool {
        let stops = !matches!(self.mode, Mode::Aimed | Mode::Replaces);
        self.level >= Level::LongDown && stops
    }

    /// What the fault engine may do to a machine.
    fn kinds(&self) -> Vec<Kind> {
        // At every level a machine loses its disk in this mode.
        let level = if self.mode == Mode::Replaces {
            self.level.max(Level::Wipe)
        } else {
            self.level
        };
        let mut kinds = level.kinds();
        if self.departs() {
            kinds.push(Kind::Stop);
        }
        if self.mode == Mode::Aimed {
            kinds.retain(|kind| !matches!(kind, Kind::Reboot | Kind::Wipe));
        }
        kinds
    }

    /// The program of the cell whose machines are `group`.
    fn program(&self, group: &str, tally: &Tally) -> Program {
        Program {
            neighbour: group == NEIGHBOUR,
            tally: tally.clone(),
            waves: self.mode.is_in_waves(),
            level: self.level,
            replaces: self.mode == Mode::Replaces,
            planted: self.planted,
            early: None,
            last_attack: None,
            waited: Duration::ZERO,
        }
    }

    /// Runs `seeds` seeds drawn from `base` in this thread. The watch sees each
    /// seed at `seat`.
    fn part(
        &self,
        seeds: usize,
        base: u64,
        tally: &Tally,
        seat: &Seat,
    ) -> (usize, Vec<(u64, String)>) {
        let Self {
            level,
            planted,
            mode,
            keeps,
            ..
        } = *self;
        let (waves, replaces) = (mode.is_in_waves(), mode == Mode::Replaces);
        let shipped_stores = mode == Mode::ShippedStores;
        let (kinds, departs) = (self.kinds(), self.departs());
        let faults_for = if replaces {
            replacements::FAULTS_FOR
        } else {
            FAULTS_FOR
        };
        let groups: &[&'static str] = if mode == Mode::Beside {
            &[GROUP, NEIGHBOUR]
        } else {
            &[GROUP]
        };
        let builder = groups
            .iter()
            .fold(SimulationBuilder::new(), |builder, group| {
                builder
                    .processes(self.machines, move || {
                        Box::new(Machine {
                            group,
                            level,
                            planted,
                            keeps,
                            shipped_stores,
                        })
                    })
                    .faults(GroupFaults::Dynamic)
                    .only(&kinds)
            });
        let builder = builder
            // Each seed has some of the moves of `line.rs`: two attacks can hide
            // each other.
            .swarm_operations();
        let builder = level.apply_to(true, groups, None, builder);
        let builder = groups.iter().fold(builder, |builder, group| {
            let (campaign, tally, seat) = (*self, tally.clone(), seat.clone());
            builder.workload_factory(move || {
                let program = Box::new(campaign.program(group, &tally));
                // A seed makes one program for each group, this one first.
                if *group == GROUP {
                    seat.starts(program)
                } else {
                    program
                }
            })
        });
        let builder = if waves {
            builder
                .chaos_duration(waves::EACH)
                .chaos_rounds(waves::COUNT..=waves::COUNT, waves::GAP[0]..=waves::GAP[1])
        } else {
            builder.chaos_duration(faults_for).chaos_until_run_ends()
        };
        let builder = if replaces {
            builder.fault_factory(|| Box::new(Replacements))
        } else {
            builder
        };
        let builder = builder.fault_factory(|| Box::new(DiskSizes));
        let builder = if shipped_stores {
            builder.fault_factory(|| Box::new(LargeFiles))
        } else {
            builder
        };
        let builder = if departs {
            groups.iter().fold(builder, |builder, group| {
                builder.fault_factory(|| Box::new(Departure { group }))
            })
        } else {
            builder
        };
        let builder = if level >= Level::Rot {
            builder.fault_factory(|| Box::new(StoreRot))
        } else {
            builder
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
        let failed = report.seeds_failing.iter().map(|seed| {
            let cause = report.failure_causes.get(seed).cloned();
            (*seed, cause.unwrap_or_else(|| "no cause".to_owned()))
        });
        let stalled = report.seeds_stalled.iter();
        let stalled = stalled.map(|seed| (*seed, "stalled".to_owned()));
        (report.iterations, failed.chain(stalled).collect())
    }
}

impl Report {
    /// Did every seed run and stay green?
    #[must_use]
    pub fn is_green(&self) -> bool {
        self.red.is_empty() && self.seeds > 0
    }

    /// Did a seed turn red with a cause that names `rule`?
    #[must_use]
    pub fn turned_red(&self, rule: &str) -> bool {
        self.red.iter().any(|(_, cause)| cause.contains(rule))
    }

    /// How often `what` happened.
    #[must_use]
    pub fn count(&self, what: &str) -> u64 {
        self.counts.get(what).copied().unwrap_or_default()
    }

    /// The report as text: one line for each red seed, then the counts.
    #[must_use]
    pub fn text(&self) -> String {
        let level = self.mode.at(self.level);
        let mut text = String::new();
        for line in &self.story {
            let _ = writeln!(text, "{line}");
        }
        for (seed, cause) in &self.red {
            let cause = cause.replace('\n', " ");
            let _ = writeln!(text, "parosd-sim red seed: {level} {seed}: {cause}");
        }
        let red = self.red.len();
        let _ = writeln!(text, "{level}: {} seeds, {red} red", self.seeds);
        for (what, count) in &self.counts {
            let seeds = self.seeds_of.get(what).copied().unwrap_or_default();
            let _ = writeln!(text, "{}", must_reach::line(what, *count, seeds));
        }
        for (what, time) in &self.longest {
            let _ = writeln!(text, "  longest {:>5.1} s: {what}", time.as_secs_f64());
        }
        let _ = writeln!(text, "{}", must_reach::END);
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names of a campaign, and the commands of `cell` that replay its seeds.
    #[test]
    fn each_campaign_has_its_name_and_its_replay() {
        let new = || Campaign::new(Level::LongDown, 1);
        let named = |campaign: Campaign| {
            let names = campaign.names();
            (names.campaign, names.replay.unwrap_or_default())
        };
        for (campaign, name, replay) in [
            (new(), "longdown", "replay longdown <seed>"),
            (
                new().in_waves().machines(4),
                "waves longdown, 4 machines",
                "replay-waves longdown <seed> 4",
            ),
            (
                new().aimed(),
                "aimed longdown",
                "replay-aimed longdown <seed>",
            ),
            (
                new().replaces(),
                "replaces longdown",
                "replay-replaces longdown <seed>",
            ),
            (
                new().beside(),
                "beside longdown",
                "replay-beside longdown <seed>",
            ),
            (
                new().on_shipped_stores(),
                "shipped-stores longdown",
                "replay-shipped-stores longdown <seed>",
            ),
        ] {
            assert_eq!(named(campaign), (name.to_owned(), format!("cell {replay}")));
        }
        let planted = named(new().plant(Break::NeverEnds));
        assert_eq!(planted, ("longdown, NeverEnds".to_owned(), String::new()));
    }
}
