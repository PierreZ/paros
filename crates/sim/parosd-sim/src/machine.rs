//! The process of one machine: [`parosd::run`], and the supervisor that
//! starts it again when it asks for a restart.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use journal_sim::level::Level;
use journal_sim::runner::disk_failed;
use moonpool_sim::{
    Process, RandomProvider, RebootKind, SimContext, SimulationResult, StorageProvider,
    TimeProvider,
};
use paros_client::Patience;
use paros_client::election::Config;
use paros_control::cell::health::SILENT_AFTER;
use paros_control::cell::reign::Rules;
use paros_control::cell::replace::CONTROLLER_SILENT_AFTER;
use paros_journal::config::Tunables;
use paros_journal_moonpool::storage::{JournalConfig, clear};
use paros_replicated_state_machine::Tunables as Reads;
use parosd::{MachineError, Settings};

use crate::neighbour;
use crate::newer;
use crate::numbers::{Keeps, Numbers};
use crate::one_universe;
use crate::planted::Break;
use crate::record::{Record, disk_explains_restart, disk_faults};
use crate::watch::Watched;
use crate::{LIMITS, socket};

/// The directory of the disk of a machine.
pub(crate) const DIR: &str = "parosd";

/// Longer than a run.
const NEVER: Duration = Duration::from_hours(24);

/// How long the supervisor waits before it starts a machine again, in
/// milliseconds.
const RESTART_MS: std::ops::Range<u64> = 50..1_000;

/// How long this machine stays down after a crash of its own.
pub(crate) fn restart_delay(ctx: &SimContext) -> Duration {
    Duration::from_millis(ctx.random().random_range(RESTART_MS))
}

/// One machine of the cell. moonpool creates a fresh one at each start.
pub struct Machine {
    /// The group of the machines of its cell.
    pub(crate) group: &'static str,
    pub(crate) level: Level,
    pub(crate) planted: Option<Break>,
    /// What becomes of its numbers.
    pub(crate) keeps: Keeps,
    /// Do its stores have the file sizes that parosd ships?
    pub(crate) shipped_stores: bool,
}

impl Machine {
    /// How each store writes its files: small ones, so that a run fills many, or
    /// the ones that parosd ships ([`crate::large_files`]).
    fn store(&self) -> JournalConfig {
        if self.shipped_stores {
            JournalConfig::default()
        } else {
            JournalConfig::small()
        }
    }
}

/// The times of the machines and of the program, which each run draws one time.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Pace {
    pub(crate) election: Config,
    pub(crate) reign: Rules,
    /// See `Settings::checkpoint_every`.
    pub(crate) checkpoint_every: u64,
    /// See `Settings::slow_read`. On half of the seeds it is above the call
    /// timeout of a journal, so that a request waits for a read that fails.
    /// `parosctl status` keeps its own shorter wait: while faults run, such a
    /// machine can then look silent to it.
    slow_read: Duration,
    /// How long one call of the program waits.
    pub(crate) patience: Patience,
}

impl Pace {
    pub(crate) fn draw(ctx: &SimContext) -> Self {
        let random = ctx.random();
        let millis = |range| Duration::from_millis(random.random_range(range));
        let poll = millis(100..400);
        // The rule of `Config::DEFAULT`, which the machine asserts: a term
        // outlives slow calls and one lost answer.
        let call = Tunables::DEFAULT.call_timeout;
        let lease = Config::lease_for(poll, call) + millis(0..2_000);
        // Above one call with no answer, and the time to take the journal and
        // to read it. Half of the runs give up after the lease, so a takeover
        // can also outlive it.
        let takeover = lease.mul_f64(random.random_range(0.5..1.5));
        // Small pages: a member then reads several of them at once, and a later one
        // can show first.
        let read_max = if random.random_bool(0.5) {
            Config::DEFAULT.member.read_max
        } else {
            random.random_range(1..9)
        };
        let slow_read = if random.random_bool(0.5) {
            call + millis(200..1_500)
        } else {
            Patience::DEFAULT.call / 3
        };
        Self {
            election: Config {
                poll,
                lease,
                // The clocks of two machines run up to 5 % fast or slow.
                timeout: lease + lease / 8 + millis(300..1_500),
                checkpoint_every: random.random_range(16..64),
                member: Reads {
                    read_max,
                    ..Config::DEFAULT.member
                },
            },
            reign: Rules {
                takeover,
                ..Rules::DEFAULT
            },
            checkpoint_every: random.random_range(1..16),
            slow_read,
            // A request waits for two reads at most.
            patience: Patience {
                call: 3 * slow_read,
                ..Patience::DEFAULT
            },
        }
    }
}

/// The settings of the machine of `ctx`.
fn settings(
    ctx: &SimContext,
    record: &Record,
    planted: Option<Break>,
    store: JournalConfig,
) -> Settings {
    let Pace {
        election,
        mut reign,
        mut checkpoint_every,
        slow_read,
        ..
    } = record.pace(ctx);
    if planted == Some(Break::NeverTruncates) {
        checkpoint_every = u64::MAX;
    }
    if planted == Some(Break::NeverResigns) {
        reign.takeover = NEVER;
    }
    if planted == Some(Break::StopsOnRefusal) {
        reign = Rules {
            takeover: NEVER,
            pause: NEVER,
        };
    }
    let me = ctx.my_ip();
    let machines = neighbour::machines(ctx);
    let others = machines.iter().filter(|ip| ip.as_str() != me);
    let mut others: Vec<_> = others.map(|ip| socket(ip)).collect();
    let near = neighbour::others(ctx);
    // The operator knows the id once `cell init` ended. A list with the machines of
    // two cells needs it: with no id, an empty machine enters the first cell that
    // gives it a plan.
    let names_cell = !near.is_empty() || ctx.random().random_bool(0.5);
    let cell = record.plan().filter(|_| names_cell).map(|plan| plan.cell());
    if cell.is_some() {
        // In any order: the first machines that answer can be of the other cell.
        for one in near {
            others.insert(ctx.random().random_range(0..others.len() + 1), one);
        }
    }
    Settings {
        maps: one_universe::first(ctx, planted),
        cell: cell.filter(|_| planted != Some(Break::NamesNoCell)),
        limits: LIMITS,
        store,
        scrub: Duration::from_secs(2),
        election,
        reign,
        checkpoint_every,
        truncate_again: match planted {
            Some(Break::TruncatesAtOnce) => Duration::ZERO,
            _ => election.lease,
        },
        slow_read,
        follow: match planted {
            Some(Break::StopsReading) => NEVER,
            _ => Settings::new(socket(me), DIR, Vec::new()).follow,
        },
        silent_after: match planted {
            Some(Break::NeverSilent) => u32::MAX,
            _ => SILENT_AFTER,
        },
        // Else a journal that lost both proxy leaders gets a new one.
        replace_after: match planted {
            Some(Break::NeverReplaces | Break::TwoProxyLeaders) => None,
            _ => Some(CONTROLLER_SILENT_AFTER),
        },
        ..Settings::new(socket(me), DIR, others)
    }
}

/// Waits until the harness holds this machine down (`held`), or gives it back.
async fn until_held(ctx: &SimContext, record: &Record, held: bool) {
    while record.is_held(ctx.my_ip()) != held {
        if ctx.time().sleep(Duration::from_millis(100)).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        self.group
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let record = Record::of(ctx);
        // A machine that is held down runs no parosd until it comes back.
        if record.is_held(ctx.my_ip()) {
            moonpool_sim::select! {
                () = ctx.shutdown().cancelled() => return Ok(()),
                () = until_held(ctx, &record, false) => {}
            }
        }
        let faults = disk_faults(ctx);
        let life = async {
            if let Some(planted) = self.planted {
                planted.before_start(ctx, &record, self.store()).await?;
            }
            if let Some(task) = record.takes_doomed(ctx.my_ip()) {
                let dir = format!("{DIR}/tasks/{}", task.name());
                clear(ctx.storage(), &dir).await?;
                record.lose(task, ctx.my_ip(), ctx);
            }
            if record.takes_doomed_disk(ctx.my_ip()) {
                clear(ctx.storage(), &format!("{DIR}/manifest")).await?;
                let tasks = format!("{DIR}/tasks");
                for store in ctx.storage().list_dir(&tasks).await? {
                    clear(ctx.storage(), &format!("{tasks}/{store}")).await?;
                }
                record.lose_disk(ctx);
            }
            let numbers = Arc::new(Numbers::new(ctx, self.keeps, self.planted));
            let watch = Watched::new(ctx, &record, self.level, self.planted, numbers);
            let settings = settings(ctx, &record, self.planted, self.store());
            let run = parosd::run(ctx.providers().clone(), &settings, &watch);
            let learns = one_universe::learns(ctx, &settings.maps, self.planted);
            let run = Box::pin(async {
                moonpool_sim::select! {
                    error = run => error,
                    () = learns => unreachable!("it never returns"),
                }
            });
            if self.planted != Some(Break::StopsWithNoFault) {
                return Err::<(), _>(run.await);
            }
            let moment = Duration::from_millis(ctx.random().random_range(500..20_000));
            moonpool_sim::select! {
                error = run => Err(error),
                _ = ctx.time().sleep(moment) => {
                    record.count("planted break");
                    Err(MachineError::Failed(std::io::Error::other("a planted stop")))
                }
            }
        };
        let ended = moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => return Ok(()),
            ended = life => ended,
            () = until_held(ctx, &record, true) => {
                ctx.crash_self(RebootKind::Crash, Some(restart_delay(ctx)))
                    .expect("a machine crashes itself");
                ctx.shutdown().cancelled().await;
                return Ok(());
            }
        };
        let me = ctx.my_ip();
        if let Err(error) = &ended {
            record.note(ctx, format_args!("stops: {error}"));
        }
        match ended {
            Ok(()) => unreachable!("a machine ends on an error"),
            // Only a failed disk hangs. The time limit of an I/O is above
            // the slowest I/O of a disk that works.
            Err(MachineError::Failed(error))
                if error.kind() == std::io::ErrorKind::TimedOut && !disk_failed(ctx, me) =>
            {
                panic!("an I/O of {me} passed its time limit on a disk that works: {error}")
            }
            Err(MachineError::Failed(_))
                if self.level.damages_disks() && disk_explains_restart(ctx, faults) =>
            {
                record.count("machine asked for a restart");
                ctx.crash_self(RebootKind::Crash, Some(restart_delay(ctx)))
                    .expect("a machine crashes itself");
                // The kill lands at the next tick of the scheduler.
                ctx.shutdown().cancelled().await;
                Ok(())
            }
            // Another start would read the same record.
            Err(MachineError::Broken(why)) if record.newer(|newer| newer.stops(me, &why)) => {
                record.count(newer::STOPPED);
                ctx.shutdown().cancelled().await;
                Ok(())
            }
            Err(error) => panic!("{me} stopped with no fault of its disk: {error}"),
        }
    }
}
