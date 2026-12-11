//! The clock and the random values of a task, on the moonpool providers.

use std::time::Duration;

use moonpool_core::{LocalTimeProvider, RandomProvider};
use paros_journal::ports::{Clock, Random};

/// The clock of a task on a moonpool time provider.
///
/// [`Clock::now`] is the application clock of moonpool (`timer`), which a
/// simulation lets drift; the waits run on the scheduling clock.
#[derive(Clone)]
pub struct MoonpoolClock<T>(pub T);

impl<T: LocalTimeProvider> Clock for MoonpoolClock<T> {
    fn now(&self) -> Duration {
        self.0.timer()
    }

    async fn sleep(&self, duration: Duration) {
        // The runtime is shutting down: the task waits for its end, and
        // never takes another beat.
        if self.0.sleep(duration).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// The random values of a task on a moonpool random provider.
#[derive(Clone)]
pub struct MoonpoolRandom<R>(pub R);

impl<R: RandomProvider> Random for MoonpoolRandom<R> {
    fn between(&self, low: u64, high: u64) -> u64 {
        self.0.random_range(low..high)
    }
}
