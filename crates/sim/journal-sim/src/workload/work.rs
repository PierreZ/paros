//! The run of a library above the journal: it does not end before the
//! library did its work.
//!
//! The faults run beside the work for [`FAULTS_FOR`], and the library goes on
//! for [`ATTACKS_FOR`] at least after them. A system that did not end its work
//! by then does the rest with no fault, within the [`Budget`] of the end of the run. A
//! system that does not end it at all is red, and the error names what is left.

use std::time::Duration;

use moonpool_sim::{SimContext, SimulationError, SimulationResult, TimeProvider, in_chaos};

use super::record_quiet;
use crate::end::{Budget, QUIET_FOR};
use crate::event::Registry;
use crate::system::System;

/// When the faults of a run stop, also when its work is done before: a short
/// run meets few faults ([`Campaign::faults_for`](crate::campaign::Campaign::faults_for)).
pub const FAULTS_FOR: Duration = Duration::from_secs(45);

/// The least time that the library goes on after the faults stopped. A journal
/// under the highest fault levels answers few calls, so the
/// moves and the attacks of a library that need many calls happen here.
pub const ATTACKS_FOR: Duration = Duration::from_secs(15);

/// The time between two looks at the work.
const POLL: Duration = Duration::from_millis(200);

/// Waits until `left` names no more work. True when the work was done while
/// the faults ran. The quiet tail of the journal of `system` starts when the
/// faults stop, also when work is left then.
///
/// # Errors
///
/// Work is left at the end of the budget of the run: [`QUIET_FOR`] after the last fault.
pub async fn until_done(
    ctx: &SimContext,
    system: &dyn System,
    left: impl Fn() -> Vec<String>,
) -> SimulationResult<bool> {
    let mut under_faults = false;
    let mut quiet: Option<(Duration, Budget)> = None;
    loop {
        let faults = in_chaos();
        let now = ctx.time().now();
        if !faults && quiet.is_none() {
            record_quiet(ctx, system);
            quiet = Some((now, Budget::from_last_fault(ctx)));
        }
        let open = left();
        under_faults |= faults && open.is_empty();
        if let Some((stopped, budget)) = &quiet {
            if budget.is_spent(ctx) {
                return Err(SimulationError::InvalidState(format!(
                    "liveness: the work did not end within {QUIET_FOR:?} after the last fault: {}",
                    open.join(", ")
                )));
            }
            if open.is_empty() && now >= *stopped + ATTACKS_FOR {
                return Ok(under_faults);
            }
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
