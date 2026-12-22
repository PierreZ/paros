//! The process of one machine: [`parosd::run`], and the supervisor that
//! starts it again when it asks for a restart.

use std::time::Duration;

use async_trait::async_trait;
use journal_sim::level::Level;
use journal_sim::runner::disk_failed;
use moonpool_sim::{Process, RandomProvider, RebootKind, SimContext, SimulationResult};
use paros_client::election::Config;
use paros_control::cell::reign::Rules;
use paros_journal::config::Tunables;
use paros_journal_moonpool::storage::JournalConfig;
use parosd::{MachineError, Settings};

use crate::planted::Break;
use crate::record::Record;
use crate::watch::Watched;
use crate::{GROUP, LIMITS, socket};

/// The directory of the disk of a machine.
pub(crate) const DIR: &str = "parosd";

/// How each store writes its files: small ones, so that a run fills many.
pub(crate) fn store() -> JournalConfig {
    JournalConfig::small()
}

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
    pub(crate) level: Level,
    pub(crate) planted: Option<Break>,
}

/// The times of the controller, which each run draws one time.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Pace {
    pub(crate) election: Config,
    reign: Rules,
}

impl Pace {
    pub(crate) fn draw(ctx: &SimContext) -> Self {
        let random = ctx.random();
        let millis = |range| Duration::from_millis(random.random_range(range));
        let (poll, heartbeat) = (millis(100..400), millis(300..1_000));
        // The floor of `Config::lease`: the time between two renewals with a
        // checkpoint in between, which is six calls (read, write, read,
        // truncate, then read and write). A call that the journal answers
        // takes less than the re-send period. On half of the seeds the lease is
        // just above it, so that a cell whose machines crash often has a
        // controller between two crashes. On the other half it also lives
        // through two calls with no answer.
        let Tunables {
            call_timeout: call,
            resend,
            ..
        } = Tunables::DEFAULT;
        let floor = 6 * resend;
        let more = if random.random_bool(0.5) {
            floor + millis(0..1_000)
        } else {
            floor.max(2 * call) + millis(0..2_000)
        };
        let lease = heartbeat + 2 * poll + more;
        Self {
            election: Config {
                poll,
                heartbeat,
                lease,
                // The clocks of two machines run up to 5 % fast or slow.
                timeout: lease + lease / 8 + millis(300..1_500),
                checkpoint_every: random.random_range(16..64),
                ..Config::DEFAULT
            },
            reign: Rules {
                // Above one call with no answer, and the time to take the
                // journal and to read it.
                takeover: call + millis(1_000..9_000),
                ..Rules::DEFAULT
            },
        }
    }
}

/// The settings of the machine of `ctx`.
fn settings(ctx: &SimContext, record: &Record, planted: Option<Break>) -> Settings {
    let Pace {
        election,
        mut reign,
    } = record.pace(ctx);
    if planted == Some(Break::StopsOnRefusal) {
        reign = Rules {
            takeover: NEVER,
            pause: NEVER,
        };
    }
    let me = ctx.my_ip();
    let machines = ctx.topology().ips_in_group(GROUP);
    let others = machines.iter().filter(|ip| ip.as_str() != me);
    let others = others.map(|ip| socket(ip)).collect();
    Settings {
        limits: LIMITS,
        store: store(),
        scrub: Duration::from_secs(2),
        election,
        reign,
        follow: match planted {
            Some(Break::StopsReading) => NEVER,
            _ => Settings::new(socket(me), DIR, Vec::new()).follow,
        },
        ..Settings::new(socket(me), DIR, others)
    }
}

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        GROUP
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let record = Record::of(ctx);
        let life = async {
            if let Some(planted) = self.planted {
                planted.before_start(ctx, &record).await?;
            }
            let watch = Watched::new(ctx, &record, self.level, self.planted);
            Err::<(), _>(
                parosd::run(
                    ctx.providers().clone(),
                    &settings(ctx, &record, self.planted),
                    &watch,
                )
                .await,
            )
        };
        let ended = moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => return Ok(()),
            ended = life => ended,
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
            Err(MachineError::Failed(_)) if self.level.damages_disks() => {
                record.count("machine asked for a restart");
                ctx.crash_self(RebootKind::Crash, Some(restart_delay(ctx)))
                    .expect("a machine crashes itself");
                // The kill lands at the next tick of the scheduler.
                ctx.shutdown().cancelled().await;
                Ok(())
            }
            Err(error) => panic!("{me} stopped with no fault of its disk: {error}"),
        }
    }
}
