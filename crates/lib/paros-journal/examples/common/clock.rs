//! The clock and the random values of `paros_journal::ports`: a time that
//! the executor moves, and a small seeded source.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use paros_journal::ports::{Clock, Random};

/// The time of the program: the executor moves it to the next timer when
/// every task waits.
#[derive(Clone, Default)]
pub struct VirtualClock(Rc<Timers>);

#[derive(Default)]
struct Timers {
    now: Cell<Duration>,
    waiting: RefCell<Vec<(Duration, Waker)>>,
}

impl Clock for VirtualClock {
    fn now(&self) -> Duration {
        self.0.now.get()
    }

    async fn sleep(&self, duration: Duration) {
        let deadline = self.now() + duration;
        std::future::poll_fn(|cx| {
            if self.now() >= deadline {
                Poll::Ready(())
            } else {
                self.0
                    .waiting
                    .borrow_mut()
                    .push((deadline, cx.waker().clone()));
                Poll::Pending
            }
        })
        .await;
    }
}

impl VirtualClock {
    /// Moves the time to the next timer and wakes it. False when no task
    /// waits on the clock.
    pub fn advance(&self) -> bool {
        let mut waiting = self.0.waiting.borrow_mut();
        let Some(next) = waiting.iter().map(|(at, _)| *at).min() else {
            return false;
        };
        self.0.now.set(self.0.now.get().max(next));
        let now = self.0.now.get();
        let (due, later): (Vec<_>, Vec<_>) = waiting.drain(..).partition(|(at, _)| *at <= now);
        *waiting = later;
        drop(waiting);
        for (_, waker) in due {
            waker.wake();
        }
        true
    }
}

/// A small random source (xorshift): it draws election timeouts and the first
/// call id of the handle. A fixed seed keeps the example the same at each run;
/// a program draws from a source that differs at each start.
pub struct Draws(pub Cell<u64>);

impl Random for Draws {
    fn between(&self, low: u64, high: u64) -> u64 {
        let mut x = self.0.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0.set(x);
        low + x % (high - low)
    }
}
