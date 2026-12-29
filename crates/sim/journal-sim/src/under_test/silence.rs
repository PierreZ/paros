//! The silence that a client of the simulation measures by itself.
//!
//! A handle gives up a call after a time in which nothing of the call moves
//! (`Tunables::call_timeout` of paros-journal), and the judge `answered` is red
//! on a call that ends so while the journal is steady. A handle that counts no
//! silence at all would never give up, so the client does not take its word:
//! it hears from the network, below the handle and below each planted break,
//! when data moves on its links or when a task says that the call is on its way
//! (its own links or its disk move), and ends the call itself. It cannot tell steady traffic
//! that hides a lost message from data of the call: on a link that never rests,
//! only the handle ends the call (its links carried their share,
//! `paros_consensus::links`).
//!
//! The judge of the silent batchers reads the same silence at each copy
//! ([`crate::judge::silent_batchers`]).

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use moonpool_sim::{SimTimeProvider, TimeProvider};
use paros_journal::config::Tunables;

/// The silence after which a client gives up a call.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(3);

/// The silence of a connection.
#[derive(Clone, Debug)]
pub struct Progress {
    time: SimTimeProvider,
    seen: Arc<Mutex<Seen>>,
}

#[derive(Debug, Default)]
struct Seen {
    /// Data counts as moving until this time.
    until: Duration,
    /// The silence before the last move.
    quiet: Duration,
}

impl Progress {
    pub(super) fn new(time: SimTimeProvider) -> Self {
        Self {
            time,
            seen: Arc::default(),
        }
    }

    pub(super) fn now(&self) -> Duration {
        self.time.now()
    }

    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn moves_for(&self, time: Duration) {
        let now = self.time.now();
        let quiet = self.quiet();
        let mut seen = self.seen();
        seen.quiet = quiet;
        seen.until = seen.until.max(now + time);
    }

    /// How long nothing moved, in all, since the connection opened.
    pub(super) fn quiet(&self) -> Duration {
        let now = self.time.now();
        let seen = self.seen();
        seen.quiet + now.saturating_sub(seen.until)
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
        let end = self.quiet() + CALL_TIMEOUT;
        while self.quiet() < end {
            if self.time.sleep(Tunables::DEFAULT.tick).await.is_err() {
                return;
            }
        }
    }
}
