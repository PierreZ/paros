//! The program of one member, in a process of its own.
//!
//! Until its attacks stop ([`Event::Finish`]), a member draws its moves: it reads to the end of
//! the journal, proposes transfers, settles a write with no answer, takes
//! the writer from another member, writes checkpoints and truncates. It
//! also makes the calls that must be refused (a proposal of a member that
//! does not hold the writer, a proposal while a write waits, a record above
//! the write limit), and it lets a foreign program write
//! ([`crate::foreign`]). In the quiet tail it does its turn (with many writers
//! it also proposes transfers in the turns of the others), and then reads
//! to the end of the journal ([`crate::workload`]).
//!
//! These are the moves on a journal with one writer. `many` holds those that
//! differ on a journal with many writers.
//!
//! A member keeps nothing on a disk: each boot starts a new one from
//! position 0, or from the checkpoint at the floor of the journal. A
//! transfer whose member crashed has no known fate, as for any client.

use std::collections::BTreeSet;
use std::time::Duration;

use async_trait::async_trait;
use journal_sim::level::Level;
use journal_sim::operation::Writers;
use journal_sim::under_test::{JournalHandle, Opened, ParosJournal};
use moonpool_sim::{
    Process, RandomProvider, SimContext, SimulationResult, TimeProvider, in_chaos, swarm_op_enabled,
};
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_replicated_state_machine::journal::{CallError, Journal};
use paros_replicated_state_machine::record::Record;
use paros_replicated_state_machine::{
    Applied, Error, Member, Settled, StateMachine, Tunables, WriterMode,
};

use crate::APPLIED_UNDER_FAULTS;
use crate::event::{Event, Kind, MemberId, Outcome, Registry, Transfer, Work};
use crate::foreign;
use crate::ledger::{ACCOUNTS, Command, ENTRY as ENTRY_BYTES, Ledger, START, STATE_BYTES};
use crate::line::Line;
use crate::planted::{Break, Planted};
use crate::reading::BEHIND;

mod many;

/// The group of the processes of the members, and the name of each one.
pub const GROUP: &str = "member";

/// The least size of a record that every seed must be able to write: a
/// transfer, and a chunk of a checkpoint run with a few entries.
pub const RECORD_FLOOR: u64 = 128;

/// The bytes of a chunk record that are not the state: the format of a
/// record, the run that the chunk names, and its offset.
const CHUNK_HEADER: usize = 22;

/// The odds that a move of a member that can write is one that the work of the
/// run needs next.
const WORKS: f64 = 0.2;

/// The longest pause between two moves of a member, in milliseconds.
const PAUSE_MS: u64 = 200;

/// The swarm ids of the moves that a seed may turn off, after the ids of
/// journal-sim (0 to 7).
const CHECKPOINT: u8 = 8;
const TRUNCATE: u8 = 9;
const FOREIGN: u8 = 10;
const ODD: u8 = 11;

/// The key of the pace of a seed in its state.
const PACE: &str = "replicated-state-machine-sim pace";

/// How the members of a seed run, drawn once per seed. Only the size of the
/// chunks is drawn once per member ([`Pace::of_member`]).
#[derive(Clone, Copy, Debug)]
pub struct Pace {
    tunables: Tunables,
    /// The odds that a member that does not hold the writer takes it.
    lead: f64,
    checkpoint: f64,
    truncate: f64,
    foreign: f64,
    /// The odds of a call that must be refused.
    odd: f64,
    /// Whether each checkpoint run is as many writes as it can be, and no
    /// write of one in the quiet tail gets an answer.
    pub slowest_runs: bool,
    /// The members keep the history short enough for their turns
    /// ([`Program::is_full`]). With one writer a member sends a chunk only when it
    /// knows the fate of the one before, so a long history takes too long.
    shortens: bool,
}

/// The odds of [`Pace::slowest_runs`], and the bytes of a chunk then.
const SLOWEST_RUNS: f64 = 0.25;
const SMALLEST_CHUNK: usize = 48;

/// The most transfers that the work of such a seed asks for with one writer.
const SHORT_WORK: u64 = 12;

/// How long the turns of all the members may take in such a seed with one
/// writer, by the estimate of [`turns`]: near the budget of the end of a run
/// (105 s when no work was left). It is an estimate and no bound.
const TURNS: Duration = Duration::from_secs(80);

/// An estimate of the time that the turns of `members` members take when each
/// chunk of a state with `transfers` transfers is a write with no answer, and an
/// answered write takes `write`. The member sends each one a second time, reads,
/// and pauses in between. It fits what the runs of the slowest seeds take.
fn turns(members: usize, transfers: u64, write: Duration) -> Duration {
    let state = STATE_BYTES + ENTRY_BYTES * usize::try_from(transfers).unwrap_or(usize::MAX / 64);
    // The first and the last record of a run are writes too.
    let writes = members * (2 + state.div_ceil(SMALLEST_CHUNK));
    (Duration::from_millis(700) + 3 * write) * u32::try_from(writes).unwrap_or(u32::MAX)
}

impl Pace {
    /// The pace of the seed of `ctx`.
    #[must_use]
    pub fn of(ctx: &SimContext, writers: Writers, planted: Option<Break>) -> Self {
        if let Some(pace) = ctx.state().get::<Self>(PACE) {
            return pace;
        }
        let random = ctx.random();
        // The first break shows only where a run is many writes, the second one
        // only where a member gets no answer to any write of its run.
        let forced = matches!(planted, Some(Break::WaitsForEachPart | Break::ForgetsRun));
        let slowest_runs = random.random_bool(SLOWEST_RUNS) || forced;
        let odds = |id: u8, most: f64| {
            if swarm_op_enabled(id) {
                most * random.random::<f64>()
            } else {
                0.0
            }
        };
        let pace = Self {
            tunables: Tunables {
                read_max: if random.random_bool(0.5) {
                    Tunables::DEFAULT.read_max
                } else {
                    random.random_range(1..9usize)
                },
                chunk_bytes: SMALLEST_CHUNK,
            },
            // Most seeds let a writer reign for a while.
            lead: 0.01 + 0.3 * random.random::<f64>() * random.random::<f64>(),
            checkpoint: 0.05 + odds(CHECKPOINT, 0.3),
            truncate: odds(TRUNCATE, 0.3),
            foreign: odds(FOREIGN, 0.1),
            odd: 0.05 + odds(ODD, 0.3),
            slowest_runs,
            shortens: slowest_runs && writers == Writers::One,
        };
        ctx.state().publish(PACE, pace);
        pace
    }

    /// The work of the seed of `ctx`: little on half of the seeds, so that
    /// members under the most faults can end it before the faults stop. A seed
    /// that turns the truncates off asks for none.
    #[must_use]
    pub fn work(&self, ctx: &SimContext) -> Work {
        let random = ctx.random();
        let most = if self.shortens { SHORT_WORK } else { u64::MAX };
        let tens = random.random_range(0..4u64).saturating_sub(1);
        Work {
            transfers: random.random_range(1..4 + 10 * tens).min(most),
            checkpoints: random.random_range(1..2 + tens),
            truncates: if self.truncate > 0.0 {
                random.random_range(1..2 + tens)
            } else {
                0
            },
        }
    }

    /// The pace of one member, on a journal whose writes hold `write_bytes` at
    /// most: with no slowest runs, each member cuts its state into chunks of
    /// its own size.
    fn of_member(
        ctx: &SimContext,
        write_bytes: usize,
        writers: Writers,
        planted: Option<Break>,
    ) -> Self {
        let mut pace = Self::of(ctx, writers, planted);
        if !pace.slowest_runs {
            let most = write_bytes.min(8 * 1024 + CHUNK_HEADER) - CHUNK_HEADER;
            // A state of the longest run fits in about a hundred chunks.
            pace.tunables.chunk_bytes = ctx.random().random_range(64..most + 1);
        }
        pace
    }
}

/// The key of the call timeout of a seed in its state.
const CALL_TIMEOUT: &str = "replicated-state-machine-sim call timeout";

/// How long the handle of a member waits for an answer: the default of the
/// journal on half of the seeds, and on the others from the floor of
/// `Tunables::call_timeout` (just above the re-send period) to twice that,
/// so that more calls end with no answer.
#[must_use]
pub fn call_timeout(ctx: &SimContext) -> Option<Duration> {
    if let Some(timeout) = ctx.state().get::<Option<Duration>>(CALL_TIMEOUT) {
        return timeout;
    }
    let random = ctx.random();
    let timeout = random.random_bool(0.5).then(|| {
        let resend = paros_journal::config::Tunables::DEFAULT.resend;
        let above = u64::try_from(resend.as_millis()).unwrap_or(u64::MAX);
        resend + Duration::from_millis(random.random_range(1..above))
    });
    ctx.state().publish(CALL_TIMEOUT, timeout);
    timeout
}

/// The odds that a member stops by itself some time after its start and
/// loses everything, at the levels whose faults restart few processes.
const STOPS: f64 = 0.4;

/// The longest life of such a member, in milliseconds.
const LIFE_MS: u64 = 40_000;

/// The process of one member. moonpool creates a new one at each boot.
pub struct MemberProcess {
    journal: ParosJournal,
    level: Level,
    writers: Writers,
    planted: Option<Break>,
}

impl MemberProcess {
    /// A process that keeps its state on `journal`, in the writer mode
    /// `writers`, under the faults of `level`, with a planted break or none.
    #[must_use]
    pub fn new(
        journal: ParosJournal,
        level: Level,
        writers: Writers,
        planted: Option<Break>,
    ) -> Self {
        Self {
            journal,
            level,
            writers,
            planted,
        }
    }
}

#[async_trait]
impl Process for MemberProcess {
    fn name(&self) -> &str {
        GROUP
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let mut ips = ctx.topology().ips_in_group(GROUP);
        ips.sort();
        let me = ips
            .iter()
            .position(|ip| ip == ctx.my_ip())
            .expect("a member runs in a process of its group");
        loop {
            let opened = self.journal.open(ctx, call_timeout(ctx)).await?;
            moonpool_sim::select! {
                () = ctx.shutdown().cancelled() => return Ok(()),
                () = run(ctx, opened, self.writers, self.planted, me) => {},
                () = life(ctx, self.level, me) => {},
            }
        }
    }
}

/// The life of a member. It ends only before the attacks stop: the member then
/// starts again with an empty memory and a new handle, as after a crash of
/// its process. The faults of the low levels crash few processes, so this
/// makes a restart frequent there.
async fn life(ctx: &SimContext, level: Level, me: MemberId) {
    let random = ctx.random();
    if (Level::Reboot..Level::LongDown).contains(&level) && random.random_bool(STOPS) {
        let life = Duration::from_millis(random.random_range(1_000..LIFE_MS));
        let _ = ctx.time().sleep(life).await;
        let registry = Registry::of(ctx.state());
        if !registry.phase().finishes {
            registry.record(Event::Ends(me));
            return;
        }
    }
    std::future::pending::<()>().await;
}

/// Runs member `me` on `opened`, for ever.
///
/// # Panics
///
/// When the network of the handle stops: the seed is red.
async fn run(
    ctx: &SimContext,
    opened: Opened,
    writers: Writers,
    planted: Option<Break>,
    me: MemberId,
) {
    let Opened {
        handle,
        config,
        driver,
        ..
    } = opened;
    let limits = Limits {
        records: config.tunables.write_records,
        bytes: config.tunables.write_bytes,
    };
    let slowest_runs = Pace::of(ctx, writers, planted).slowest_runs;
    let line = Line::new(handle, me, limits, slowest_runs, ctx);
    let journal = Planted::new(line, planted, me, ctx);
    let mut program = Program::new(ctx, &journal, limits, writers, planted, me);
    program.registry.record(Event::Boot(me));
    moonpool_sim::select! {
        () = driver => panic!("the network runtime of member {me} stopped"),
        () = program.live() => {},
    }
}

/// The write limits of the journal.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The most records of one write.
    pub records: usize,
    /// The most bytes of one write.
    pub bytes: usize,
}

/// A step of the turn of a member in the quiet tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Propose,
    Checkpoint,
    Truncate,
}

/// One member, and what it waits for.
pub struct Program<'a> {
    ctx: &'a SimContext,
    registry: Registry,
    me: MemberId,
    journal: &'a Planted<Line<JournalHandle>>,
    limits: Limits,
    pace: Pace,
    writers: Writers,
    planted: Option<Break>,
    member: Member<&'a Planted<Line<JournalHandle>>, Ledger>,
    /// The write with no answer: the end of the journal where it goes, and
    /// the transfer that it carries (none for a checkpoint run).
    waits: Option<(u64, Option<u64>)>,
    /// The uuid of a [`Member::lead`] with no answer: it goes again.
    leading: Option<LeaderUuid>,
    /// What it waits for on a journal with many writers.
    many: many::Many,
    /// The next step of its turn.
    step: Step,
    /// It proposed a new transfer in its turn: a transfer that it learns
    /// later to have applied ends the step. One from before the turn does
    /// not.
    proposed: bool,
    /// The checkpoint that it did not end before its turn: it ends that one
    /// first, and then writes the one of the turn.
    earlier: Option<Seq>,
    /// The checkpoint that it did not end when another member took the
    /// writer.
    cut: Option<Seq>,
    /// The last position at which it recorded the digest of its state.
    recorded: Option<u64>,
    /// The last checkpoint that its fold took, as it recorded it.
    taken: Option<Seq>,
    /// It recorded its state at the tail.
    ended: bool,
}

/// An empty member on `journal`, in the writer mode `writers`.
fn member_of<J: Journal>(
    journal: J,
    writers: Writers,
    planted: Option<Break>,
    pace: Pace,
) -> Member<J, Ledger> {
    let ledger = Ledger::new(planted == Some(Break::LossyCheckpoint));
    let (mode, ledger) = match writers {
        Writers::One => (WriterMode::Single, ledger),
        Writers::Many if planted == Some(Break::ForgetsIds) => (WriterMode::Multi, ledger),
        Writers::Many => (WriterMode::Multi, ledger.by_id()),
    };
    Member::new(journal, mode, ledger, pace.tunables)
}

impl<'a> Program<'a> {
    /// Member `me` on `journal`, in the writer mode `writers`, at position 0.
    pub fn new(
        ctx: &'a SimContext,
        journal: &'a Planted<Line<JournalHandle>>,
        limits: Limits,
        writers: Writers,
        planted: Option<Break>,
        me: MemberId,
    ) -> Self {
        let pace = Pace::of_member(ctx, limits.bytes, writers, planted);
        Self {
            ctx,
            registry: Registry::of(ctx.state()),
            me,
            journal,
            limits,
            pace,
            writers,
            planted,
            member: member_of(journal, writers, planted, pace),
            waits: None,
            leading: None,
            many: many::Many::default(),
            step: Step::Propose,
            proposed: false,
            earlier: None,
            cut: None,
            recorded: None,
            taken: None,
            ended: false,
        }
    }

    fn draws(&self, odds: f64) -> bool {
        self.ctx.random().random_bool(odds)
    }

    async fn pause(&self) {
        let pause = Duration::from_millis(self.ctx.random().random_range(0..PAUSE_MS));
        // The sleep fails only when the process stops, which drops this
        // future.
        let _ = self.ctx.time().sleep(pause).await;
    }

    fn count(&self, kind: &'static str) {
        self.registry.record(Event::Count(kind));
    }

    /// Records that `call` ended in a way that its contract excludes.
    fn broken(&self, call: &str, error: &impl std::fmt::Debug) {
        self.registry
            .record(Event::Broken(self.me, format!("{call} ended {error:?}")));
    }

    /// Lives until the process stops.
    async fn live(&mut self) {
        loop {
            self.pause().await;
            let phase = self.registry.phase();
            if !phase.quiet && self.planted == Some(Break::OnlyReads) {
                self.sync().await;
            } else if !phase.finishes {
                self.any_move().await;
            } else if !phase.quiet {
                self.finish().await;
            } else if phase.turn == Some(self.me) {
                self.turn().await;
            } else if self.waits.is_some() {
                self.settle().await;
            } else if self.writers == Writers::Many && phase.turn.is_some() && self.draws(0.3) {
                // The member that has the turn is not alone.
                self.registry.record(Event::Joins(self.me, true));
                self.propose(0).await;
                self.registry.record(Event::Joins(self.me, false));
            } else {
                self.sync().await;
                if let Some(tail) = phase.tail {
                    self.end_at(tail);
                }
            }
            self.record_state();
        }
    }

    /// One move before the attacks stop.
    async fn any_move(&mut self) {
        if self.draws(self.pace.foreign) {
            let per_write = self.journal.inner().part();
            // The program has its own handle: its reads are not the member's.
            let journal = self.journal.inner();
            journal.set_foreign(true);
            let answer = foreign::write(self.ctx, journal, self.writers, per_write).await;
            journal.set_foreign(false);
            self.foreign_wrote(&answer);
        } else if self.writers == Writers::Many {
            self.many_move().await;
        } else if self.draws(self.pace.odd) {
            self.odd().await;
        } else if self.waits.is_some() {
            match self.ctx.random().random_range(0..10u8) {
                0..4 => {
                    self.settle().await;
                }
                4..8 => {
                    self.sync().await;
                }
                // Refused: the write that waits comes first.
                8 => {
                    self.propose(0).await;
                }
                _ => {
                    self.truncate().await;
                }
            }
        } else if self.another_stopped() && self.draws(0.5) {
            // Another member stopped after a write: this one takes the
            // writer, and moves the floor above the write.
            if self.member.writer().is_none() {
                self.lead().await;
            } else if self.checkpoint().await {
                self.truncate().await;
            }
        } else if self.deposed_unaware() && self.draws(0.6) {
            // It reads what the new writer wrote, and then writes a
            // checkpoint that the journal refuses.
            if self.sync().await {
                self.checkpoint().await;
            }
        } else if self.member.open_checkpoint().is_some() && self.draws(0.2) {
            // It goes on with its checkpoint, also after a depose.
            if self.member.writer().is_none() {
                self.lead().await;
            } else {
                self.checkpoint().await;
            }
        } else if self.member.writer().is_none() {
            if self.draws(self.pace.lead) {
                self.lead().await;
            } else {
                self.sync().await;
            }
        } else if self.has_work() && self.draws(WORKS) {
            self.work().await;
        } else if self.draws(self.pace.checkpoint) {
            self.checkpoint().await;
        } else if self.draws(self.pace.truncate) {
            self.truncate().await;
        } else if self.draws(0.1) {
            self.sync().await;
        } else {
            self.propose_or_read().await;
        }
    }

    /// Is the history as long as the members can write it in their turns?
    fn is_full(&self) -> bool {
        self.pace.shortens
            && self.registry.write_time().is_some_and(|write| {
                let members = self.ctx.topology().ips_in_group(GROUP).len();
                let transfers = self.registry.phase().work.transfers();
                turns(members, transfers, write) > TURNS
            })
    }

    /// Proposes a transfer with some padding, or reads when the history is full.
    async fn propose_or_read(&mut self) {
        if self.is_full() {
            self.sync().await;
        } else {
            let pad = self.ctx.random().random_range(0..64usize);
            self.propose(pad).await;
        }
    }

    /// One move after the attacks stopped: the member does the work that is
    /// left, and takes the writer from no member that holds it.
    async fn finish(&mut self) {
        let led = self.registry.phase().led;
        if self.waits.is_some() {
            self.settle().await;
        } else if self.writers == Writers::Many || self.member.writer().is_some() {
            self.work().await;
        } else if led.is_none() || led == Some(self.me) {
            self.lead().await;
        } else {
            self.sync().await;
        }
    }

    /// Is work left in the run?
    fn has_work(&self) -> bool {
        self.registry.phase().work.next().is_some()
    }

    /// One step of the work that is left in the run.
    async fn work(&mut self) {
        match self.registry.phase().work.next() {
            Some(Kind::Checkpoint) => {
                self.checkpoint().await;
            }
            // The member may not know the checkpoint of another one, or lost
            // its memory since it wrote one: only a read tells it.
            Some(Kind::Truncate) if self.member.checkpoint_taken().is_none() => {
                self.sync().await;
            }
            Some(Kind::Truncate) => {
                self.truncate().await;
            }
            Some(Kind::Transfer) => {
                self.propose(0).await;
            }
            None => self.propose_or_read().await,
        }
    }

    /// Does another member hold the writer, and this one does not know it?
    fn deposed_unaware(&self) -> bool {
        self.member.writer().is_some() && self.registry.phase().led != Some(self.me)
    }

    /// Records how the writes of a foreign program ended.
    fn foreign_wrote(&self, answer: &Result<(), CallError>) {
        match answer {
            Ok(()) => self.count("foreign records"),
            Err(CallError::Unexpected | CallError::TooLarge) => {
                self.broken("a foreign write", &"in a refusal of its shape");
            }
            Err(_) => {}
        }
    }

    /// Did another member stop?
    fn another_stopped(&self) -> bool {
        self.registry
            .phase()
            .stopped
            .is_some_and(|stopped| stopped != self.me)
    }

    /// A call that a careful program never makes: a proposal with no
    /// writer or while a write waits, a record around the write limit, and
    /// a lead by the member that holds the writer.
    async fn odd(&mut self) {
        let lands = self.member.writer().is_some() && self.waits.is_none();
        if lands && self.is_full() {
            self.sync().await;
            return;
        }
        match self.ctx.random().random_range(0..4u8) {
            0 | 1 => {
                let pad = self.pad_at_the_limit();
                self.propose(pad).await;
            }
            2 => self.lead().await,
            _ => {
                self.propose(0).await;
            }
        }
    }

    /// The padding of a record from one byte below the write limit to one
    /// above it. A record at a large limit is a load on the network that
    /// proves no more, so there it goes above only: the handle refuses it
    /// and sends nothing.
    fn pad_at_the_limit(&self) -> usize {
        let small = self.limits.bytes <= 64 * 1024;
        let plain = Record::Command(Ledger::encode(&self.command(0))).encode();
        let edge = self.limits.bytes - plain.len() + 1;
        let under = if small {
            self.ctx.random().random_range(0..3usize)
        } else {
            0
        };
        edge - under
    }

    /// Is the record of `command` above the write limit?
    fn above_the_limit(&self, command: &Command) -> bool {
        Record::Command(Ledger::encode(command)).encode().len() > self.limits.bytes
    }

    /// Its turn in the quiet tail: one step for each call. A call can end
    /// with no answer in a quiet journal too: the journal answers more
    /// slowly than the member waits. So a write that the member learns
    /// later to have landed ends its step.
    async fn turn(&mut self) {
        if self.waits.is_some() {
            if self.settle().await && self.step == Step::Propose && self.proposed {
                self.count("transfer of a turn found later");
                self.transferred();
            }
        } else if self.writers == Writers::One && self.member.writer().is_none() {
            self.lead().await;
        } else {
            match self.step {
                Step::Propose => {
                    if self.many_found().await {
                        if self.proposed {
                            self.count("transfer of a turn found later");
                            self.transferred();
                        }
                        return;
                    }
                    // With many writers, a transfer from before the turn
                    // goes again first.
                    self.proposed |= !self.many_waits();
                    if self.propose(0).await && self.proposed {
                        self.transferred();
                    }
                }
                Step::Checkpoint => {
                    if self.earlier.is_some() && self.earlier == self.member.open_checkpoint() {
                        self.checkpoint().await;
                    } else if self.run_found().await {
                        self.count("checkpoint of a turn found later");
                        self.step = Step::Truncate;
                    } else if self.checkpoint().await {
                        self.step = Step::Truncate;
                    }
                }
                Step::Truncate => {
                    if self.truncate().await {
                        self.registry.record(Event::TurnDone(self.me));
                    }
                }
            }
        }
    }

    /// The transfer of its turn applied: the checkpoint is next.
    fn transferred(&mut self) {
        self.step = Step::Checkpoint;
        self.earlier = self.member.open_checkpoint();
    }

    /// Reads to the end of the journal, and says whether the fold took the
    /// last checkpoint of this member that got no answer.
    async fn run_found(&mut self) -> bool {
        let Some(covers) = self.member.open_checkpoint() else {
            return false;
        };
        self.sync().await && self.member.checkpoint_taken() >= Some(covers)
    }

    fn command(&self, pad: usize) -> Command {
        let random = self.ctx.random();
        let account = || {
            // An account that does not exist, at times.
            random.random_range(0..u32::try_from(ACCOUNTS).expect("a few accounts") + 1)
        };
        Command {
            transfer: Transfer {
                id: self.registry.new_id(),
                from: account(),
                to: account(),
                amount: if random.random_bool(0.05) {
                    u64::MAX
                } else {
                    random.random_range(0..START)
                },
            },
            pad,
        }
    }

    /// Reads to the end of the journal. True when it did.
    pub async fn sync(&mut self) -> bool {
        let since = self.registry.len();
        match self.member.sync().await {
            Ok(position) => {
                self.registry.record(Event::Synced {
                    member: self.me,
                    since,
                    position: position.0,
                });
                true
            }
            Err(Error::Journal(CallError::Unknown)) => false,
            Err(error) => {
                self.broken("a sync", &error);
                false
            }
        }
    }

    /// Takes the writer. A lead with no answer goes again with the same
    /// uuid until the member holds the journal: each win has a uuid that
    /// wrote nothing before.
    async fn lead(&mut self) {
        let since = self.registry.len();
        let new = self
            .leading
            .take()
            .unwrap_or_else(|| LeaderUuid(self.ctx.random().random::<u128>().max(1)));
        let held = self.member.writer();
        match self.member.lead(new).await {
            Ok(_) => {
                if self.planted == Some(Break::LeadsAgain) {
                    self.leading = Some(new);
                }
                self.count("led");
                self.registry.record(Event::Led {
                    member: self.me,
                    since,
                    position: self.member.position().0,
                });
            }
            // It won, and only its fold is late: the next call goes on
            // with it.
            Err(Error::Journal(CallError::Unknown)) if self.member.writer() == Some(new) => {
                self.count("led with a late fold");
            }
            Err(Error::Journal(CallError::Unknown)) => self.leading = Some(new),
            Err(Error::Journal(CallError::LeaderRefused(_))) => self.count("lead refused"),
            Err(Error::Deposed(view)) => self.deposed(held, &view),
            Err(Error::Unsettled { .. }) if self.waits.is_some() => {}
            Err(error) => self.broken("a lead", &error),
        }
    }

    /// Checks a `Deposed` answer: the member held the writer `held`, `view`
    /// names another one, and the member let the writer go.
    fn deposed(&mut self, held: Option<LeaderUuid>, view: &JournalView) {
        self.count("deposed");
        if held.is_none() || view.leader == held || self.member.writer().is_some() {
            self.broken("a call of a deposed member", view);
        }
    }

    /// Records that the transfer `id` applied.
    fn applied(&self, id: u64, applied: &Settled<Outcome>) {
        if in_chaos() {
            self.count(APPLIED_UNDER_FAULTS);
        }
        self.registry.record(Event::Applied {
            member: self.me,
            id,
            seq: applied.seq.0,
            outcome: applied.outcome,
        });
    }

    /// Records what a write of the transfer `id` that was sent for the
    /// position `at` or above learned from the refusal of another writer.
    /// A refusal says that the write never lands, unless the floor of the
    /// journal passed its position: then nobody can know.
    fn refused(&mut self, held: Option<LeaderUuid>, id: Option<u64>, at: u64, view: &JournalView) {
        self.deposed(held, view);
        if let Some(id) = id
            && view.first_seq.0 <= at
        {
            self.registry.record(Event::NeverApplies(self.me, id));
        }
    }

    /// Proposes a transfer whose record carries `pad` bytes of padding.
    /// True when it applied.
    async fn propose(&mut self, pad: usize) -> bool {
        if self.writers == Writers::Many {
            return self.many_propose(pad).await;
        }
        let command = self.command(pad);
        let id = command.transfer.id;
        self.registry
            .record(Event::Proposed(self.me, command.transfer));
        let held = self.member.writer();
        let at = self.member.position().0;
        let started = self.ctx.time().now();
        let proposed = self.member.propose(&command).await;
        if proposed.is_ok() {
            let took = self.ctx.time().now().saturating_sub(started);
            self.registry.wrote_in(took);
        }
        match proposed {
            Ok(Applied { seq, outcome }) => {
                self.count(if outcome.taken {
                    "applied"
                } else {
                    "refused by the ledger"
                });
                self.applied(
                    id,
                    &Settled {
                        seq,
                        outcome: Some(outcome),
                    },
                );
                return true;
            }
            Err(Error::NotWriter) if held.is_none() => {
                self.count("proposal with no writer");
                self.registry.record(Event::NeverApplies(self.me, id));
            }
            Err(Error::Unsettled { seq }) => {
                if self.waits.is_some() {
                    self.count("proposal while a write waits");
                    self.registry.record(Event::NeverApplies(self.me, id));
                } else {
                    self.count("write with no answer");
                    self.waits = Some((seq.0, Some(id)));
                }
            }
            Err(Error::Deposed(view)) => self.refused(held, Some(id), at, &view),
            // The write landed, and a checkpoint above it came first.
            Err(Error::Jumped { seq }) => {
                self.count("outcome jumped");
                self.applied(id, &Settled { seq, outcome: None });
            }
            // The write landed, and the read of its outcome got no answer:
            // the member does not say where.
            Err(Error::Journal(CallError::Unknown)) => {
                self.count("outcome not read");
                self.registry.record(Event::Landed(self.me, id));
            }
            Err(Error::Journal(CallError::TooLarge)) if self.above_the_limit(&command) => {
                self.count("record too large");
                self.registry.record(Event::NeverApplies(self.me, id));
            }
            Err(error) => self.broken("a proposal", &error),
        }
        false
    }

    /// Sends the write that waits again. True when it was a transfer, and
    /// it applied.
    async fn settle(&mut self) -> bool {
        let Some((at, id)) = self.waits.take() else {
            return false;
        };
        let held = self.member.writer();
        let settled = self.member.settle().await;
        if self.journal.inner().is_silent() && matches!(settled, Ok(Some(_))) {
            self.count("settled by a read");
        }
        match (settled, id) {
            (Ok(Some(settled)), Some(id)) if settled.outcome.is_some() => {
                self.count("settled");
                self.applied(id, &settled);
                return true;
            }
            (Ok(Some(settled)), None) if settled.outcome.is_none() => {
                self.count("settled a checkpoint write");
            }
            (Err(Error::Unsettled { .. }), id) => self.waits = Some((at, id)),
            // Each transfer has its own id, so the record at `seq` is the
            // one of this write.
            (Err(Error::Found { seq, view }), id) => {
                self.count("found after a depose");
                if let Some(id) = id {
                    self.applied(id, &Settled { seq, outcome: None });
                }
                self.deposed(held, &view);
            }
            (Err(Error::Deposed(view)), id) => {
                self.count("settled as refused");
                self.refused(held, id, at, &view);
            }
            // The write landed, and a read of another call folded it.
            (Err(Error::Jumped { seq }), Some(id)) => {
                self.count("settled with no outcome");
                self.applied(id, &Settled { seq, outcome: None });
            }
            // The write landed at its first position, and the read of its
            // outcome got no answer.
            (Err(Error::Journal(CallError::Unknown)), Some(id)) => {
                self.count("outcome not read");
                let landed = Settled {
                    seq: Seq(at),
                    outcome: None,
                };
                self.applied(id, &landed);
            }
            (other, _) => self.broken("a settle", &other),
        }
        false
    }

    /// Writes a checkpoint. True when the fold took it.
    async fn checkpoint(&mut self) -> bool {
        let held = self.member.writer();
        let open = self.member.open_checkpoint();
        let answer = self.member.checkpoint().await;
        // No other checkpoint begins in the turn of the member, so nothing
        // makes the fold drop the run that it began there.
        if self.step == Step::Checkpoint
            && open > self.earlier
            && answer.is_err()
            && self.member.open_checkpoint() != open
            && self.member.writer() == held
        {
            self.broken("a checkpoint that left its open run", &answer);
        }
        match answer {
            Ok(taken) => {
                self.count(crate::CHECKPOINT);
                if self.cut.take() == Some(taken) {
                    self.count("checkpoint ended after a depose");
                }
                self.many_taken();
                return true;
            }
            Err(Error::Unsettled { seq }) => {
                self.count("checkpoint write with no answer");
                self.waits = Some((seq.0, None));
            }
            Err(Error::Deposed(view)) => {
                self.count("checkpoint cut by another writer");
                self.cut = self.member.open_checkpoint();
                self.deposed(held, &view);
            }
            Err(Error::NotTaken) if self.writers == Writers::Many => self.many_dropped(),
            Err(Error::Journal(CallError::Unknown)) => {
                self.count("checkpoint with no answer");
                self.forget_run();
            }
            Err(error) => self.broken("a checkpoint", &error),
        }
        false
    }

    /// [`Break::ForgetsRun`]: the member starts again, with no run.
    fn forget_run(&mut self) {
        if self.planted == Some(Break::ForgetsRun) {
            self.member = member_of(self.journal, self.writers, self.planted, self.pace);
        }
    }

    /// Truncates to the last checkpoint. True when the journal did.
    async fn truncate(&mut self) -> bool {
        let taken = self.member.checkpoint_taken();
        let held = self.member.writer();
        if self.planted == Some(Break::ForgetsWaiting) && self.waits.is_some() {
            self.forget_if_refused(held, taken).await;
            return false;
        }
        match self.member.truncate().await {
            Ok(_) => {
                self.count("truncate");
                if taken.is_some_and(|covers| self.journal.orders(covers).contains(BEHIND)) {
                    self.count("truncate to a checkpoint behind another record");
                }
                if self.journal.inner().is_silent() {
                    self.count("truncate found by a read");
                }
                self.registry.record(Event::Truncated(self.me));
                return true;
            }
            Err(Error::Unsettled { .. }) if self.waits.is_some() => {
                self.count("truncate while a write waits");
            }
            Err(Error::NoCheckpoint) if taken.is_none() => {}
            Err(Error::Deposed(view)) => self.deposed(held, &view),
            Err(Error::Journal(CallError::Unknown)) => self.count("truncate with no answer"),
            Err(error) => self.broken("a truncate", &error),
        }
        false
    }

    /// [`Break::ForgetsWaiting`]: the truncate goes to the journal while a
    /// write waits, and the refusal of another writer empties the member.
    async fn forget_if_refused(&mut self, held: Option<LeaderUuid>, taken: Option<Seq>) {
        let (Some(held), Some(up_to)) = (held, taken) else {
            return;
        };
        let end = Seq(self.position());
        if let Err(CallError::TruncateRefused(view)) = self.journal.truncate(held, up_to, end).await
            && view.leader != Some(held)
        {
            self.member = member_of(self.journal, self.writers, self.planted, self.pace);
        }
    }

    /// Records the digest of the state, once at each position, and the orders
    /// of the records of each checkpoint that the fold took.
    fn record_state(&mut self) {
        let taken = self.member.checkpoint_taken();
        if taken != self.taken {
            self.taken = taken;
            for order in taken.map_or_else(BTreeSet::new, |covers| self.journal.orders(covers)) {
                self.count(order);
            }
        }
        let position = self.position();
        if self.recorded == Some(position) {
            return;
        }
        let Some(digest) = self.member.state().map(Ledger::digest) else {
            return;
        };
        self.registry.record(Event::State {
            member: self.me,
            position,
            digest,
        });
        self.recorded = Some(position);
    }

    /// The next position to fold.
    #[must_use]
    pub fn position(&self) -> u64 {
        self.member.position().0
    }

    /// Did the member start from a checkpoint: does the journal it read no
    /// longer hold its first record?
    #[must_use]
    pub fn started_from_a_checkpoint(&self) -> bool {
        self.member.state().is_some() && self.member.view().is_some_and(|view| view.first_seq.0 > 0)
    }

    /// Records the whole state, once, when the member reached `tail`.
    pub fn end_at(&mut self, tail: u64) {
        if self.ended || self.position() < tail {
            return;
        }
        let Some(state) = self.member.state().map(Ledger::snapshot) else {
            return;
        };
        self.ended = true;
        self.record_state();
        self.registry.record(Event::Final {
            member: self.me,
            position: self.position(),
            state,
        });
    }
}
