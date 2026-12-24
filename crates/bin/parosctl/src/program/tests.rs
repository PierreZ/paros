use std::future::ready;
use std::sync::Arc;

use futures::executor::block_on;
use moonpool_core::TimeError;

use super::*;

/// A clock that a sleep moves on at once.
#[derive(Clone, Default)]
struct Clock(Arc<Mutex<Duration>>);

impl Clock {
    fn pass(&self, long: Duration) {
        *self.0.lock().expect("no panic") += long;
    }
}

impl LocalTimeProvider for Clock {
    fn sleep(&self, long: Duration) -> impl Future<Output = Result<(), TimeError>> {
        self.pass(long);
        ready(Ok(()))
    }

    fn now(&self) -> Duration {
        *self.0.lock().expect("no panic")
    }

    fn wall_clock(&self) -> Duration {
        self.now()
    }

    async fn timeout<F, T>(&self, _: Duration, future: F) -> Result<T, TimeError>
    where
        F: Future<Output = T>,
    {
        Ok(future.await)
    }
}

/// An output whose reader takes one minute for each text.
#[derive(Default)]
struct Slow {
    clock: Clock,
    notes: Mutex<String>,
}

const MINUTE: Duration = Duration::from_mins(1);

impl Terminal for Slow {
    fn print(&self, _: &str) -> io::Result<()> {
        self.clock.pass(MINUTE);
        Ok(())
    }

    fn note(&self, text: &str) {
        self.notes.lock().expect("no panic").push_str(text);
    }

    fn poll_record(&self, _: &mut Context<'_>) -> Poll<Option<io::Result<Vec<u8>>>> {
        Poll::Ready(None)
    }
}

/// The time of a slow reader is not the time of the cell: the limit starts
/// again when the print ends. The note says the whole seconds that are left,
/// and never 0.
#[test]
fn a_slow_reader_does_not_use_the_time_of_the_cell() {
    let slow = Slow::default();
    let watched = Watched {
        inner: &slow,
        time: &slow.clock,
        state: Mutex::new((Duration::ZERO, false)),
    };
    watched.print("a page").expect("it prints");
    let limit = SILENCE + Duration::from_millis(500);
    block_on(watched.limit(limit, true));
    assert_eq!(slow.clock.now(), MINUTE + limit);
    let note = "No answer yet. The command waits 1 s more at most.\n";
    assert_eq!(*slow.notes.lock().expect("no panic"), note);
}
