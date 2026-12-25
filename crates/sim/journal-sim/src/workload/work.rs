//! The run of a library above the journal: it does not end before the
//! library did its work.
//!
//! The faults run beside the work for [`FAULTS_FOR`], and the library goes on
//! for [`ATTACKS_FOR`] at least after them. A system that did not end its work
//! by then does the rest with no fault. A system that does not end it at all is
//! red, and the error names what is left.

use std::time::Duration;

use moonpool_sim::{
    SimContext, SimulationError, SimulationResult, TimeProvider, chaos_ended_at, in_chaos,
};

use super::{QUIET_FOR, record_quiet};
use crate::event::Registry;
use crate::system::System;

/// When the faults of a run stop, also when its work is done before: a short
/// run meets few faults ([`Campaign::faults_for`](crate::campaign::Campaign::faults_for)).
pub const FAULTS_FOR: Duration = Duration::from_secs(45);

/// The least time that the library goes on after the faults stopped. A journal
/// under the highest fault levels answers few calls, so the
/// moves and the attacks of a library that need many calls happen here.
pub const ATTACKS_FOR: Duration = Duration::from_secs(15);

/// How much longer than its limit the quiet tail runs.
const LATE: Duration = Duration::from_secs(10);

/// The time between two looks at the work.
const POLL: Duration = Duration::from_millis(200);

/// Waits until `left` names no more work. True when the work was done while
/// the faults ran. The quiet tail of the journal of `system` starts when the
/// faults stop, also when work is left then.
///
/// # Errors
///
/// Work is left at the far limit: [`QUIET_FOR`] after the faults stopped.
pub async fn until_done(
    ctx: &SimContext,
    system: &dyn System,
    left: impl Fn() -> Vec<String>,
) -> SimulationResult<bool> {
    let mut under_faults = false;
    let mut stopped = None;
    loop {
        let faults = in_chaos();
        let now = ctx.time().now();
        if !faults && stopped.is_none() {
            record_quiet(ctx, system);
            stopped = Some(now);
        }
        let open = left();
        under_faults |= faults && open.is_empty();
        if open.is_empty() && stopped.is_some_and(|stopped| now >= stopped + ATTACKS_FOR) {
            return Ok(under_faults);
        }
        if stopped.is_some_and(|stopped| now > stopped + QUIET_FOR) {
            return Err(SimulationError::InvalidState(format!(
                "liveness: the work did not end within {QUIET_FOR:?} after the faults stopped: {}",
                open.join(", ")
            )));
        }
        let _ = ctx.time().sleep(POLL).await;
    }
}

/// Starts the quiet tail of the journal of `system`, if the faults did not
/// stop before the run ended.
pub fn quiet(ctx: &SimContext, system: &dyn System) {
    if !Registry::of(ctx.state(), system.journal()).quiet() {
        record_quiet(ctx, system);
    }
}

/// The far limit of the quiet tail that starts now, in milliseconds of simulated
/// time: [`QUIET_FOR`] after the faults stopped. The work that was left then costs
/// a part of it. After a run that `failed` to end its work the library still gets
/// the time of a whole tail, so the judges say more: the seed is red all the
/// same.
#[must_use]
pub fn tail_end(ctx: &SimContext, failed: bool) -> u64 {
    let end = if failed {
        ctx.time().now() + QUIET_FOR.saturating_sub(ATTACKS_FOR)
    } else {
        chaos_ended_at().map_or(Duration::MAX, |stopped| stopped + QUIET_FOR)
    };
    u64::try_from(end.as_millis()).unwrap_or(u64::MAX)
}

/// How long a tail with the far limit `end` runs at most: a little past it, so
/// that the last calls of a journal that did not settle end.
#[must_use]
pub fn tail_for(ctx: &SimContext, end: u64) -> Duration {
    Duration::from_millis(end).saturating_sub(ctx.time().now()) + LATE
}
