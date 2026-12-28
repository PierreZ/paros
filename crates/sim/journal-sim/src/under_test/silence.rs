//! The silence that a client of the simulation measures by itself.
//!
//! A handle gives up a call after a time in which nothing of the call moves
//! (`Tunables::call_timeout` of paros-journal), and the judge `answered` is red
//! on a call that ends so while the journal is steady. A handle that counts no
//! silence at all would never give up, so the client does not take its word:
//! it hears from the network, below the handle and below each planted break,
//! when data moves, and ends the call itself.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use moonpool_sim::{SimTimeProvider, TimeProvider};
use paros_journal::config::Tunables;

/// The silence after which a client gives up a call.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(3);

/// When data of a connection was last seen to move.
#[derive(Clone, Debug)]
pub struct Progress {
    time: SimTimeProvider,
    /// Data counts as moving until this time.
    until: Arc<Mutex<Duration>>,
}

impl Progress {
    pub(super) fn new(time: SimTimeProvider) -> Self {
        Self {
            time,
            until: Arc::default(),
        }
    }

    fn moves_for(&self, time: Duration) {
        let mut until = self.until.lock().unwrap_or_else(PoisonError::into_inner);
        *until = (*until).max(self.time.now() + time);
    }

    /// A link of the client carries data now. A handle looks at each tick, and
    /// its looks and those of the client are not at one time: two ticks.
    pub(super) fn link_moves(&self) {
        self.moves_for(2 * Tunables::DEFAULT.tick);
    }

    /// A task said that a call of the client is on its way. It says so again
    /// within each re-send period.
    pub(super) fn is_underway(&self) {
        self.moves_for(Tunables::DEFAULT.resend);
    }

    /// Ends once nothing moved for [`CALL_TIMEOUT`] in all since it started.
    pub(super) async fn silent(&self) {
        let tick = Tunables::DEFAULT.tick;
        let mut silent = Duration::ZERO;
        while silent < CALL_TIMEOUT {
            let start = self.time.now();
            if self.time.sleep(tick).await.is_err() {
                return;
            }
            let until = *self.until.lock().unwrap_or_else(PoisonError::into_inner);
            if until <= start {
                silent += self.time.now().saturating_sub(start);
            }
        }
    }
}
