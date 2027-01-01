//! The end of a run, one check for the simulations of a journal and of the libraries
//! above it.
//!
//! The faults stopped. The run now ends its work, and must reach a state that stays. One
//! [`Budget`] covers all of it, from the last fault: no step gets a time of its own, and
//! time that a slow disk works is not counted. A
//! simulation gives its conditions ([`Settled`]), and [`End`] does the rest:
//!
//! - [`End::settle`] waits until [`LOOKS`] looks in a row, one [`Settled::pace`] apart, find
//!   nothing open. One look that finds something open starts the count again.
//! - [`End::reaches`] waits until one look finds nothing open. It proves nothing: a run that
//!   starts its last work there is settled only by the looks after the last write.
//! - [`End::writes`] and [`End::reads`] run the last work, and look beside it, so the count
//!   goes on while it runs. But after [`End::reaches`] no look beside the writes counts: the
//!   count starts when they end.
//!
//! A run that ends its last step with [`End::settle`] is settled at its very end. When the
//! budget is spent, the error names each thing that is open. A judge that is red does not
//! end the wait: the run goes to its real end, and the simulation then runs every judge on
//! all of it.

pub mod journals;

use std::collections::BTreeMap;
use std::fmt::Display;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{SimContext, SimulationError, SimulationResult, TimeProvider, chaos_ended_at};

/// How long the end of a run may be not settled or silent, from the last fault
/// ([`Budget`]). A simulation of a whole cell has its own value ([`Budget::new`]).
/// It is a stall detector, and no limit of the whole end: the last
/// work of a healthy run on hard disks takes many minutes, and each of its actors gets an
/// answer again and again.
pub const QUIET_FOR: Duration = Duration::from_secs(120);

/// How many looks in a row must find a run settled.
pub const LOOKS: u32 = 3;

/// The time between a look that found something open and the next one, and the longest
/// time between two notes in the stream of a journal ([`Settled::rest`]). It is the
/// default re-send period of the handle (`Tunables::resend` of paros-journal).
pub const AGAIN: Duration = Duration::from_millis(500);

/// One condition that is not true now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Open {
    /// The name of the condition. It does not change from one look to the next.
    pub name: &'static str,
    /// What is open.
    pub detail: String,
}

impl Open {
    /// The condition `name` is open, for `detail`.
    pub fn new(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            detail: detail.into(),
        }
    }
}

/// What the run does while [`End`] looks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum During {
    /// It only waits until it is settled.
    Wait,
    /// Its last work writes.
    Write,
    /// Its last work only reads.
    Read,
}

/// What a simulation gives to the check of its end.
#[async_trait]
pub trait Settled: Send {
    /// Each condition that is not true now, read again at each look. A change since the
    /// last look (a new leader, a new configuration) is a condition too. Empty when the run
    /// is settled.
    ///
    /// A look that asks the system takes time. The end of the last work can drop such a
    /// look: a change that it found must then be open at the next one.
    async fn look(&mut self, ctx: &SimContext, during: During) -> Vec<Open>;

    /// The time that the last look speaks of, when it began at `now`. It is `now`, except
    /// for a system that shows its state only from time to time.
    fn speaks_of(&self, now: Duration) -> Duration {
        now
    }

    /// The time between two looks that count: the time after which the system of this run
    /// acts on a silent member. The failure detector of a machine can take longer
    /// (`docs/design/timers.md`): what it changes later is open at the next look.
    fn pace(&self) -> Duration;

    /// Does what an operator or a client does for what the last look found open. It starts
    /// nothing new after `end`. Never runs beside the last work.
    async fn help(&mut self, ctx: &SimContext, end: Duration) {
        let _ = (ctx, end);
    }

    /// Waits for `time`, and notes on the way what a look needs to see each change since
    /// the look before it.
    async fn rest(&mut self, ctx: &SimContext, time: Duration, during: During) {
        let _ = during;
        let _ = ctx.time().sleep(time).await;
    }
}

/// The one budget of the end of a run, or of a quiet gap between two windows of faults:
/// a limit from the last fault, with one clock. A machine that a test itself stops or brings
/// back after the run settled is a change too, and has a budget of its own.
///
/// "Settled" is asked only of a system that the last work does not write to:
///
/// - **Nobody writes** (each wait, and the last reads). While the run is not settled, the
///   clock always runs, and that time is spent for good. It is so from the last fault until
///   [`LOOKS`] looks in a row find nothing open, and again from each later look that finds
///   something open until as many looks do. While the run is settled, the clock counts only
///   silence.
/// - **The last work writes** ([`End::writes`]). The replicas follow the writes, so a condition
///   is open again and again on a healthy system. The clock counts only silence, once the run
///   was settled. Before that, as after [`End::reaches`], the clock always runs here too.
///
/// Silence is counted for each actor of the last work (a reader, a writer) that still has
/// something to do ([`Left::says`]): the time since its own last answer ([`Left::advances`]).
/// A disk that is slow and works is not silent, and an actor that gets no answer is not hidden
/// by the others that do. The longest silence is the one that counts. While no actor has
/// something to do, the silence goes on from the last answer of the last one.
///
/// So the end of a run is finite. The last writes are a fixed number, but for the ones that
/// only keep the disk busy beside the readers: those end with the reads, which are a fixed
/// number. Each change of the system
/// during the last reads costs at least the looks that prove it settled again, so a system that
/// changes for ever spends the budget, also when its reads advance all the time.
#[derive(Debug)]
pub struct Budget(Mutex<Clock>);

#[derive(Clone, Debug)]
struct Clock {
    /// How long the run may be not settled or silent.
    limit: Duration,
    /// Up to when the time is counted below.
    counted: Duration,
    /// The run is settled since the last look that says so.
    is_settled: bool,
    /// The run was settled at least once.
    was_settled: bool,
    /// The last work writes to the system.
    writes: bool,
    /// The time in which the run was not settled. The time of the writes is in it only until
    /// the run was settled once.
    unsettled: Duration,
    /// Each actor that still has something to do.
    actors: BTreeMap<String, Actor>,
    /// The silence of a run in which no actor has something to do.
    silent: Duration,
    /// The longest silence that ended.
    longest: Duration,
}

/// An actor of the last work.
#[derive(Clone, Debug)]
struct Actor {
    /// What it still has to do.
    left: String,
    /// The other time since its last answer.
    silent: Duration,
}

impl Clock {
    /// Counts the time up to `now`.
    fn count(&mut self, now: Duration) {
        let passed = now.saturating_sub(self.counted);
        // A run that never settled has no proof that the writes alone open its conditions.
        if !self.is_settled && (!self.writes || !self.was_settled) {
            self.unsettled += passed;
        } else if self.actors.is_empty() {
            self.silent += passed;
        } else {
            for actor in self.actors.values_mut() {
                actor.silent += passed;
            }
        }
        self.counted = self.counted.max(now);
        self.longest = self.longest.max(self.silence().1);
    }

    /// The longest silence now, and the actor that it is of.
    fn silence(&self) -> (&str, Duration) {
        let actors = self.actors.iter();
        let actors = actors.map(|(who, actor)| (who.as_str(), actor.silent));
        let longest = actors.max_by_key(|(_, silent)| *silent);
        longest.unwrap_or(("the run", self.silent))
    }
}

impl Budget {
    /// [`QUIET_FOR`] from the last fault, or from now in a run that had no faults.
    #[must_use]
    pub fn from_last_fault(ctx: &SimContext) -> Self {
        let from = chaos_ended_at().unwrap_or_else(|| ctx.time().now());
        Self::new(QUIET_FOR, from)
    }

    /// `limit` from the last fault, which was at `from`.
    #[must_use]
    pub fn new(limit: Duration, from: Duration) -> Self {
        Self(Mutex::new(Clock {
            limit,
            counted: from,
            is_settled: false,
            was_settled: false,
            writes: false,
            unsettled: Duration::ZERO,
            actors: BTreeMap::new(),
            silent: Duration::ZERO,
            longest: Duration::ZERO,
        }))
    }

    /// When it is spent if nothing advances from now on, in simulated time.
    #[must_use]
    pub fn end(&self) -> Duration {
        let clock = self.clock();
        (clock.counted + clock.limit).saturating_sub(clock.unsettled + clock.silence().1)
    }

    /// Is it spent now?
    #[must_use]
    pub fn is_spent(&self, ctx: &SimContext) -> bool {
        ctx.time().now() > self.end()
    }

    /// How much of it is spent now.
    #[must_use]
    pub fn used(&self, ctx: &SimContext) -> Duration {
        let mut clock = self.clock().clone();
        clock.count(ctx.time().now());
        clock.unsettled + clock.silence().1
    }

    /// The longest silence of one actor, the one now included.
    #[must_use]
    pub fn longest_silence(&self, ctx: &SimContext) -> Duration {
        let mut clock = self.clock().clone();
        clock.count(ctx.time().now());
        clock.longest
    }

    /// A look at `now` proves the run settled, or finds something open.
    fn looked(&self, now: Duration, is_settled: bool) {
        let mut clock = self.clock();
        clock.count(now);
        clock.is_settled = is_settled;
        clock.was_settled |= is_settled;
    }

    /// The last work writes from `now` on, or writes no more.
    fn writes(&self, now: Duration, writes: bool) {
        let mut clock = self.clock();
        clock.count(now);
        clock.writes = writes;
    }

    /// How the budget was spent.
    fn spent(&self, now: Duration) -> String {
        let mut clock = self.clock().clone();
        clock.count(now);
        let limit = clock.limit;
        if clock.was_settled {
            let (who, silent) = clock.silence();
            format!(
                "after it was settled once: of the {limit:?} from the last fault, it was \
                 not settled for {:.1} s (the writes count only before it was settled once), \
                 and {who} got no answer for {:.1} s",
                clock.unsettled.as_secs_f64(),
                silent.as_secs_f64()
            )
        } else {
            format!("within {limit:?} after the last fault")
        }
    }

    fn clock(&self) -> MutexGuard<'_, Clock> {
        self.0
            .lock()
            .expect("the lock of the budget: a prior task panicked")
    }
}

/// The actors of the last work of a run, and what each one still has to do.
#[derive(Clone, Copy)]
pub struct Left<'a> {
    ctx: &'a SimContext,
    budget: &'a Budget,
}

impl<'a> Left<'a> {
    /// The work of a run within `budget`.
    #[must_use]
    pub fn new(ctx: &'a SimContext, budget: &'a Budget) -> Self {
        Self { ctx, budget }
    }

    /// `who` still has to do `what`. The silence of a new actor starts with the one of the
    /// run before it.
    pub fn says(&self, who: impl Display, what: impl Display) {
        let mut clock = self.now();
        let silent = clock.silent;
        let actor = clock.actors.entry(who.to_string()).or_insert(Actor {
            left: String::new(),
            silent,
        });
        actor.left = what.to_string();
    }

    /// `who` did its work, and is not silent any more.
    pub fn done(&self, who: impl Display) {
        let mut clock = self.now();
        if let Some(actor) = clock.actors.remove(&who.to_string()) {
            clock.silent = actor.silent;
        }
    }

    /// One more operation of `who` got its answer. Work that can repeat for ever on a
    /// settled run, as a call that is refused or a second read of a block in one pass,
    /// advances nothing.
    ///
    /// # Panics
    ///
    /// `who` has nothing to do ([`Self::says`]).
    pub fn advances(&self, who: impl Display) {
        let mut clock = self.now();
        let actor = clock.actors.get_mut(&who.to_string());
        actor.expect("an actor with work").silent = Duration::ZERO;
    }

    /// The run did its work, and only waits for another one: it is not silent.
    pub fn waits(&self) {
        self.now().silent = Duration::ZERO;
    }

    /// The clock, with the time counted up to now.
    fn now(&self) -> MutexGuard<'a, Clock> {
        let mut clock = self.budget.clock();
        clock.count(self.ctx.time().now());
        clock
    }

    fn all(&self) -> String {
        let clock = self.budget.clock();
        let left = clock.actors.iter();
        let left = left.map(|(who, actor)| format!("{who}: {}", actor.left));
        left.collect::<Vec<_>>().join("; ")
    }
}

/// Looks in a row that found the run settled. The time of a look is the one at which it
/// began.
#[derive(Clone, Copy, Debug)]
struct Series {
    /// The time of its first look.
    since: Duration,
    /// How many of its looks count: each one a [`Settled::pace`] after the one before.
    seen: u32,
    /// The time of the last look that counts, and the time that it speaks of.
    last: (Duration, Duration),
}

/// The check of the end of a run ([module docs](self)).
pub struct End<'a> {
    ctx: &'a SimContext,
    what: &'a mut dyn Settled,
    budget: &'a Budget,
    series: Option<Series>,
    /// The last work started with no proof ([`End::reaches`]): only looks after its writes
    /// prove the run settled.
    proves_after_writes: bool,
    /// The longest series so far.
    most: u32,
    /// What the last look found open.
    open: Vec<Open>,
    /// What the last look that was not settled found open, and when.
    missed: Option<(Duration, Vec<Open>)>,
}

impl<'a> End<'a> {
    /// The end of the run of `ctx`, which `what` watches, within `budget`.
    ///
    /// # Panics
    ///
    /// `what` has no time between two looks: a system that forgets its window of beats.
    pub fn new(ctx: &'a SimContext, what: &'a mut dyn Settled, budget: &'a Budget) -> Self {
        assert!(
            !what.pace().is_zero(),
            "a system with no window of beats has no time between two looks"
        );
        Self {
            ctx,
            what,
            budget,
            series: None,
            proves_after_writes: false,
            most: 0,
            open: Vec::new(),
            missed: None,
        }
    }

    /// Waits until the run is settled now, and stayed so for [`LOOKS`] looks in a row. The
    /// looks beside the work before it count, but for the ones that [`Self::reaches`] excludes.
    ///
    /// # Errors
    ///
    /// The budget is spent. The error names each open condition.
    pub async fn settle(&mut self) -> SimulationResult<()> {
        self.sees(LOOKS).await
    }

    /// Waits until one look finds the run settled, so that the last work can start. It proves
    /// nothing, and the clock of the [`Budget`] runs on, also while the work writes. The proof
    /// comes after the writes: [`Self::settle`] then counts no look from before their end.
    ///
    /// # Errors
    ///
    /// The budget is spent. The error names each open condition.
    pub async fn reaches(&mut self) -> SimulationResult<()> {
        self.proves_after_writes = true;
        self.sees(1).await
    }

    /// Waits until `looks` looks in a row found the run settled.
    async fn sees(&mut self, looks: u32) -> SimulationResult<()> {
        loop {
            self.look(During::Wait).await;
            // A look after the end proves nothing: the run was not settled in time.
            if self.budget.is_spent(self.ctx) {
                return Err(self.stall());
            }
            if self.series.is_some_and(|series| series.seen >= looks) {
                return Ok(());
            }
            if !self.open.is_empty() {
                self.what.help(self.ctx, self.budget.end()).await;
            }
            let rest = self.next_look();
            self.what.rest(self.ctx, rest, During::Wait).await;
        }
    }

    /// Runs `work`, which writes to the system, and looks beside it. `left` says what it still
    /// has to do.
    ///
    /// # Errors
    ///
    /// `work` failed, or the budget is spent. The error then names what is
    /// left of the work and each open condition.
    pub async fn writes(
        &mut self,
        left: &Left<'_>,
        work: impl Future<Output = SimulationResult<()>>,
    ) -> SimulationResult<()> {
        let (ctx, budget) = (self.ctx, self.budget);
        budget.writes(ctx.time().now(), true);
        let ended = self.beside(left, During::Write, work).await;
        budget.writes(ctx.time().now(), false);
        if self.proves_after_writes {
            self.series = None;
        }
        ended
    }

    /// Runs `work`, which does not write to the system, as [`Self::writes`] does.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::writes`].
    pub async fn reads(
        &mut self,
        left: &Left<'_>,
        work: impl Future<Output = SimulationResult<()>>,
    ) -> SimulationResult<()> {
        self.beside(left, During::Read, work).await
    }

    async fn beside(
        &mut self,
        left: &Left<'_>,
        during: During,
        work: impl Future<Output = SimulationResult<()>>,
    ) -> SimulationResult<()> {
        let (ctx, budget) = (self.ctx, self.budget);
        let looks = async {
            loop {
                let rest = self.next_look();
                self.what.rest(ctx, rest, during).await;
                self.look(during).await;
            }
        };
        // Each advance of the work moves the end.
        let spent = async {
            while let Some(left) = budget.end().checked_sub(ctx.time().now())
                && !left.is_zero()
            {
                let _ = ctx.time().sleep(left).await;
            }
        };
        // An answer that comes at the very end of the budget is in time.
        let ended = moonpool_sim::select! {
            biased;
            ended = work => Some(ended),
            () = looks => None,
            () = spent => None,
        };
        if let Some(ended) = ended
            && (ended.is_err() || !budget.is_spent(ctx))
        {
            return ended;
        }
        self.look(during).await;
        Err(SimulationError::InvalidState(format!(
            "liveness: the last work of the run did not end {}: {}; open: {}",
            budget.spent(ctx.time().now()),
            left.all(),
            self.open_now()
        )))
    }

    /// The time of the first look of the looks in a row that found the run settled, or none
    /// when the last look found something open. Nothing changed since then.
    #[must_use]
    pub fn settled_since(&self) -> Option<Duration> {
        self.series.map(|series| series.since)
    }

    /// Looks now, and counts the look.
    async fn look(&mut self, during: During) {
        let now = self.ctx.time().now();
        self.open = self.what.look(self.ctx, during).await;
        let ended = self.ctx.time().now();
        if !self.open.is_empty() {
            self.series = None;
            self.budget.looked(ended, false);
            self.missed = Some((ended, self.open.clone()));
            return;
        }
        let last = (now, self.what.speaks_of(now));
        let pace = self.what.pace();
        let series = self.series.get_or_insert(Series {
            since: now,
            seen: 1,
            last,
        });
        if last.0 >= series.last.0 + pace && last.1 >= series.last.1 + pace {
            series.seen += 1;
            series.last = last;
        }
        let seen = series.seen;
        self.most = self.most.max(seen);
        let proves = !(self.proves_after_writes && during == During::Write);
        if seen >= LOOKS && proves {
            self.budget.looked(ended, true);
        }
    }

    /// The time until the next look: a look that would not count yet is of no use.
    fn next_look(&self) -> Duration {
        let Some(series) = self.series else {
            return AGAIN;
        };
        let now = self.ctx.time().now();
        let (looked, of) = (now, self.what.speaks_of(now));
        let passed = (looked.saturating_sub(series.last.0)).min(of.saturating_sub(series.last.1));
        self.what.pace().saturating_sub(passed).max(AGAIN)
    }

    /// The run is not settled, and the budget is spent.
    fn stall(&self) -> SimulationError {
        SimulationError::InvalidState(format!(
            "liveness: the run did not settle and stay settled {} (seen settled {} of {LOOKS} \
             times in a row): {}",
            self.budget.spent(self.ctx.time().now()),
            self.most.min(LOOKS),
            self.open_now()
        ))
    }

    /// What the last look found open, or else what the last one that was not settled did.
    fn open_now(&self) -> String {
        match &self.missed {
            Some((at, missed)) if self.open.is_empty() => {
                let at = at.as_secs_f64();
                format!("nothing now, and at {at:.1} s {}", named(missed))
            }
            _ => named(&self.open),
        }
    }
}

/// Each condition of `open`, by its name.
fn named(open: &[Open]) -> String {
    if open.is_empty() {
        return "nothing".into();
    }
    let all: Vec<String> = open
        .iter()
        .map(|Open { name, detail }| format!("{name}: {detail}"))
        .collect();
    all.join("; ")
}
