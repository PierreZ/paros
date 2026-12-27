//! Names each seed of a campaign while it runs, and ends the campaign when
//! one never ends.
//!
//! The seeds of a campaign are new on each run, and its report comes at the
//! end. So a seed that never ends would take every name with it: the job is
//! cut at its limit, and nobody can replay what it ran. A [`Watch`] prints a
//! line when a seed starts and when it ends, with the time it took. Past one
//! far limit it prints the red line of the seed, with the last thing that its
//! journals recorded, and ends the program: a thread that never gives back
//! control cannot be stopped in another way.
//!
//! A test runner that is stopped shows nothing of a test that still runs. So
//! the lines also go to the end of the file that [`SEEDS_FILE`] names, and a
//! CI job prints that file whatever its tests did.
//!
//! The limit is on the wall clock and no simulation reads it, so it changes
//! no seed. It is no budget for a slow seed: a seed near it is a finding.

use std::io::Write as _;
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use moonpool_sim::{SimContext, SimulationResult, StateHandle, Workload};

use crate::event::Registry;
use crate::level::Level;

/// The limit of one seed. A seed in waves, the longest of all, takes some
/// minutes at most.
pub const FAR_LIMIT: Duration = Duration::from_mins(20);

/// The variable that names the file with the lines of the seeds.
pub const SEEDS_FILE: &str = "JOURNAL_SIM_SEEDS_FILE";

/// Prints `line`, and adds it to the file of [`SEEDS_FILE`].
fn say(line: &str) {
    eprintln!("{line}");
    keep(line).expect("the file of the seeds takes a line");
}

fn keep(line: &str) -> std::io::Result<()> {
    let Some(path) = std::env::var_os(SEEDS_FILE) else {
        return Ok(());
    };
    // Many tests write here at once: one write for the whole line keeps the
    // lines apart.
    let mut file = std::fs::File::options()
        .append(true)
        .create(true)
        .open(path)?;
    file.write_all(format!("{line}\n").as_bytes())
}

/// The seeds that a campaign runs now.
pub(crate) struct Watch {
    level: String,
    in_waves: bool,
    limit: Duration,
    seats: Mutex<Vec<Seat>>,
}

/// The place of one thread of a campaign: the seed that it runs now.
#[derive(Clone)]
pub(crate) struct Seat {
    /// The level, and `in waves` for a campaign in waves.
    campaign: String,
    running: Arc<Mutex<Option<Running>>>,
}

struct Running {
    seed: u64,
    since: Instant,
    /// The state of the run, once its workload is set up.
    state: Option<StateHandle>,
}

impl Watch {
    pub(crate) fn new(level: Level, in_waves: bool, limit: Duration) -> Self {
        Self {
            in_waves,
            level: format!("{level:?}").to_lowercase(),
            limit,
            seats: Mutex::default(),
        }
    }

    /// A seat for one more thread.
    pub(crate) fn seat(&self) -> Seat {
        let waves = if self.in_waves { " in waves" } else { "" };
        let seat = Seat {
            campaign: format!("{}{waves}", self.level),
            running: Arc::default(),
        };
        self.seats
            .lock()
            .expect("the seats lock: a prior thread panicked")
            .push(seat.clone());
        seat
    }

    /// Runs `campaign`, and ends the program when one of its seeds goes past
    /// the limit.
    pub(crate) fn over<T>(&self, campaign: impl FnOnce() -> T) -> T {
        std::thread::scope(|scope| {
            // The end of the campaign, or its panic, drops the sender.
            let (_running, ended) = channel();
            scope.spawn(move || self.look(&ended));
            campaign()
        })
    }

    fn look(&self, ended: &Receiver<()>) {
        let pause = (self.limit / 20).min(Duration::from_secs(5));
        while ended.recv_timeout(pause) == Err(RecvTimeoutError::Timeout) {
            if let Some(line) = self.endless() {
                // Not `eprintln!`: the harness of `cargo test` keeps that for
                // the end of the test, which does not come.
                let _ = writeln!(std::io::stderr(), "{line}");
                // The program ends also when a write fails.
                let _ = keep(&line);
                std::process::exit(1);
            }
        }
    }

    /// The red line of a seed past the limit.
    fn endless(&self) -> Option<String> {
        let seats = self
            .seats
            .lock()
            .expect("the seats lock: a prior thread panicked");
        seats.iter().find_map(|seat| {
            let seat = seat.lock();
            let running = seat
                .as_ref()
                .filter(|run| run.since.elapsed() > self.limit)?;
            let last = running.state.as_ref().map_or_else(
                || "its workload never started".to_owned(),
                Registry::last_of_all,
            );
            // Other campaigns have a command each, which the watch cannot know.
            let waves = if self.in_waves {
                " (nightly replay-waves)"
            } else {
                ""
            };
            Some(format!(
                "journal-sim red seed: {} {}: it did not end in {:?}{waves}: {last}",
                self.level, running.seed, self.limit,
            ))
        })
    }
}

impl Seat {
    fn lock(&self) -> MutexGuard<'_, Option<Running>> {
        self.running
            .lock()
            .expect("the seat lock: a prior thread panicked")
    }

    /// The thread starts the seed that moonpool set, after the end of the one
    /// before it. `workload` is the workload of the seed.
    pub(crate) fn starts(&self, workload: Box<dyn Workload>) -> Box<dyn Workload> {
        self.ends();
        let seed = moonpool_sim::current_sim_seed();
        say(&format!(
            "journal-sim: seed {seed} starts ({})",
            self.campaign
        ));
        *self.lock() = Some(Running {
            seed,
            since: Instant::now(),
            state: None,
        });
        Box::new(Watched {
            workload,
            seat: self.clone(),
        })
    }

    /// The seed of the thread, if it runs one, ended.
    pub(crate) fn ends(&self) {
        if let Some(Running { seed, since, .. }) = self.lock().take() {
            let took = since.elapsed().as_secs_f64();
            say(&format!("journal-sim: seed {seed} ended after {took:.1} s"));
        }
    }
}

/// The workload of a seed. It shows the state of the run to the watch.
struct Watched {
    workload: Box<dyn Workload>,
    seat: Seat,
}

#[async_trait]
impl Workload for Watched {
    fn name(&self) -> &str {
        self.workload.name()
    }

    async fn setup(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        if let Some(running) = self.seat.lock().as_mut() {
            running.state = Some(ctx.state().clone());
        }
        self.workload.setup(ctx).await
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        self.workload.run(ctx).await
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        self.workload.check(ctx).await
    }
}
