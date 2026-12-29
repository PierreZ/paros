//! The end of a run, one check for the simulations of a journal and of the libraries
//! above it.
//!
//! The faults stopped. The run now ends its work, and must reach a state that stays. One
//! [`Budget`] covers all of it, from the last fault: no step gets a time of its own. A
//! simulation gives its conditions ([`Settled`]), and [`End`] does the rest:
//!
//! - [`End::settle`] waits until [`LOOKS`] looks in a row, one [`Settled::pace`] apart, find
//!   nothing open. One look that finds something open starts the count again.
//! - [`End::beside`] runs the last work or the last reads, and looks beside them, so the
//!   count goes on while they run.
//!
//! A run that ends its last step with [`End::settle`] is settled at its very end. When the
//! budget is spent, the error names each thing that is open. A judge that is red
//! ([`Settled::broken`]) ends the wait at once.

pub mod journals;

use std::collections::BTreeMap;
use std::fmt::Display;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{SimContext, SimulationError, SimulationResult, TimeProvider, chaos_ended_at};

/// How long a run may take from the last fault until its end, the last work and the last
/// reads included. It is a stall detector: a healthy run ends far before it.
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
    /// Its last work or its last reads run.
    Work,
}

/// What a simulation gives to the check of its end.
#[async_trait]
pub trait Settled: Send {
    /// Each condition that is not true now, read again at each look. A change since the
    /// last look (a new leader, a new configuration) is a condition too. Empty when the run
    /// is settled.
    fn look(&mut self, ctx: &SimContext, during: During) -> Vec<Open>;

    /// The time that the last look speaks of. It is `now`, except for a system that shows
    /// its state only from time to time.
    fn speaks_of(&self, now: Duration) -> Duration {
        now
    }

    /// Why a judge is red after the last look. It is never tried again.
    ///
    /// # Errors
    ///
    /// A judge is red.
    fn broken(&self) -> Result<(), String>;

    /// The time between two looks that count: the longest time after which a detector of
    /// the system of this run acts.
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

/// The one budget of the end of a run, or of a quiet gap between two windows of faults.
#[derive(Clone, Copy, Debug)]
pub struct Budget {
    end: Duration,
}

impl Budget {
    /// [`QUIET_FOR`] from the last fault, or from now in a run that had no faults.
    #[must_use]
    pub fn from_last_fault(ctx: &SimContext) -> Self {
        let last_fault = chaos_ended_at().unwrap_or_else(|| ctx.time().now());
        Self {
            end: last_fault + QUIET_FOR,
        }
    }

    /// When it is spent, in simulated time.
    #[must_use]
    pub fn end(self) -> Duration {
        self.end
    }

    /// Is it spent now?
    #[must_use]
    pub fn is_spent(self, ctx: &SimContext) -> bool {
        ctx.time().now() > self.end
    }
}

/// What the last work of a run still has to do, for the error of a run that does not end.
#[derive(Debug, Default)]
pub struct Left(Mutex<BTreeMap<String, String>>);

impl Left {
    /// `who` still has to do `what`.
    pub fn says(&self, who: impl Display, what: impl Display) {
        self.lock().insert(who.to_string(), what.to_string());
    }

    /// `who` did its work.
    pub fn done(&self, who: impl Display) {
        self.lock().remove(&who.to_string());
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, String>> {
        self.0
            .lock()
            .expect("the lock of the work left: a prior task panicked")
    }

    fn all(&self) -> Vec<String> {
        let left = self.lock();
        left.iter()
            .map(|(who, what)| format!("{who}: {what}"))
            .collect()
    }
}

/// Looks in a row that found the run settled.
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
    budget: Budget,
    series: Option<Series>,
    /// The longest series so far.
    most: u32,
    /// What the last look found open.
    open: Vec<Open>,
    /// What the last look that was not settled found open, and when.
    missed: Option<(Duration, Vec<Open>)>,
}

impl<'a> End<'a> {
    /// The end of the run of `ctx`, which `what` watches, within `budget`.
    pub fn new(ctx: &'a SimContext, what: &'a mut dyn Settled, budget: Budget) -> Self {
        assert!(
            !what.pace().is_zero(),
            "a system with no window of beats has no time between two looks"
        );
        Self {
            ctx,
            what,
            budget,
            series: None,
            most: 0,
            open: Vec::new(),
            missed: None,
        }
    }

    /// Waits until the run is settled now, and stayed so for [`LOOKS`] looks in a row. The
    /// looks beside the work before it count.
    ///
    /// # Errors
    ///
    /// A judge is red, or the budget is spent. The error names each open condition.
    pub async fn settle(&mut self) -> SimulationResult<()> {
        loop {
            self.look(During::Wait)?;
            // A look after the end proves nothing: the run was not settled in time.
            if self.budget.is_spent(self.ctx) {
                return Err(self.stall());
            }
            if self.series.is_some_and(|series| series.seen >= LOOKS) {
                return Ok(());
            }
            if !self.open.is_empty() {
                self.what.help(self.ctx, self.budget.end).await;
            }
            let rest = self.next_look();
            self.what.rest(self.ctx, rest, During::Wait).await;
        }
    }

    /// Runs `work`, and looks beside it. `left` says what it still has to do.
    ///
    /// # Errors
    ///
    /// `work` failed, a judge is red, or the budget is spent. The error then names what is
    /// left of the work and each open condition.
    pub async fn beside(
        &mut self,
        left: &Left,
        work: impl Future<Output = SimulationResult<()>>,
    ) -> SimulationResult<()> {
        let (ctx, end) = (self.ctx, self.budget.end);
        let looks = async {
            loop {
                let rest = self.next_look();
                self.what.rest(self.ctx, rest, During::Work).await;
                if let Err(red) = self.look(During::Work) {
                    return red;
                }
            }
        };
        let ended = moonpool_sim::select! {
            ended = work => Some(ended),
            red = looks => Some(Err(red)),
            // At the end and not before it: a sleep of no time also ends.
            _ = ctx.time().sleep(end.saturating_sub(ctx.time().now())) => None,
        };
        if let Some(ended) = ended
            && (ended.is_err() || !self.budget.is_spent(ctx))
        {
            return ended;
        }
        self.look(During::Work)?;
        Err(SimulationError::InvalidState(format!(
            "liveness: the last work of the run did not end within {QUIET_FOR:?} after the last \
             fault: {}; open: {}",
            left.all().join("; "),
            named(&self.open)
        )))
    }

    /// The time of the first look of the looks in a row that found the run settled, or none
    /// when the last look found something open. Nothing changed since then.
    #[must_use]
    pub fn settled_since(&self) -> Option<Duration> {
        self.series.map(|series| series.since)
    }

    /// Looks now, and counts the look.
    fn look(&mut self, during: During) -> SimulationResult<()> {
        self.open = self.what.look(self.ctx, during);
        self.what.broken().map_err(SimulationError::InvalidState)?;
        let now = self.ctx.time().now();
        if !self.open.is_empty() {
            self.series = None;
            self.missed = Some((now, self.open.clone()));
            return Ok(());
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
        self.most = self.most.max(series.seen);
        Ok(())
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
        let open = match (&self.missed, self.open.is_empty()) {
            (_, false) => named(&self.open),
            (Some((at, missed)), true) => format!(
                "nothing now, and at {:.1} s {}",
                at.as_secs_f64(),
                named(missed)
            ),
            (None, true) => "nothing, but the looks started too late".into(),
        };
        SimulationError::InvalidState(format!(
            "liveness: the run did not settle and stay settled within {QUIET_FOR:?} after the \
             last fault (seen settled {} of {LOOKS} times in a row): {open}",
            self.most.min(LOOKS)
        ))
    }
}

/// Each condition of `open`, by its name.
fn named(open: &[Open]) -> String {
    let all: Vec<String> = open
        .iter()
        .map(|Open { name, detail }| format!("{name}: {detail}"))
        .collect();
    all.join("; ")
}
