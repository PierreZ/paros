//! The time limit of a task's storage calls.
//!
//! A disk can hang: it never answers a read, a write or a sync. A task that
//! waits for it with no limit never stops, so its program never restarts it
//! and the journal never gets the member back. So each call of a task to
//! its storage has a time limit ([`Tunables::storage_timeout`]). A call past
//! the limit fails with [`io::ErrorKind::TimedOut`]: a failure of the
//! device, after which the task stops and the program restarts it, as after
//! any other failed call. `FoundationDB` bounds a storage commit the same way
//! (`ioTimeoutError`, `MAX_STORAGE_COMMIT_TIME`).
//!
//! The limit drops the future of the call. A call that the limit drops may
//! still land, since the device does not stop a call it took: the program
//! must restart the whole process (or wait until the device ends its calls)
//! before the next load, never the task alone ([`Storage`]).
//!
//! [`Tunables::storage_timeout`]: crate::config::Tunables::storage_timeout

use std::future::Future;
use std::io;
use std::time::Duration;

use crate::ports::{Clock, Storage};
use crate::race::{First, first};

/// A storage whose calls each end within `limit` ([module docs](self)).
pub(crate) struct Limited<'a, S, C> {
    inner: S,
    clock: &'a C,
    limit: Duration,
}

impl<'a, S, C: Clock> Limited<'a, S, C> {
    pub(crate) fn new(inner: S, clock: &'a C, limit: Duration) -> Self {
        Self {
            inner,
            clock,
            limit,
        }
    }

    async fn within<T>(
        clock: &C,
        limit: Duration,
        call: impl Future<Output = io::Result<T>>,
    ) -> io::Result<T> {
        match first(call, clock.sleep(limit)).await {
            First::Left(result) => result,
            First::Right(()) => {
                probe!(
                    reachable,
                    "paros-journal: a storage call passes its time limit"
                );
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("a storage call took more than {limit:?}"),
                ))
            }
        }
    }
}

impl<S: Storage, C: Clock> Storage for Limited<'_, S, C> {
    type Image = S::Image;
    type Write = S::Write;

    async fn load(&mut self) -> io::Result<Self::Image> {
        Self::within(self.clock, self.limit, self.inner.load()).await
    }

    async fn persist(&mut self, writes: &[Self::Write]) -> io::Result<()> {
        Self::within(self.clock, self.limit, self.inner.persist(writes)).await
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<bool> {
        Self::within(self.clock, self.limit, self.inner.scrub(spare)).await
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use super::*;

    /// A clock whose sleep ends at once, or never.
    struct Instant(bool);

    impl Clock for Instant {
        fn now(&self) -> Duration {
            Duration::ZERO
        }

        async fn sleep(&self, _: Duration) {
            if !self.0 {
                std::future::pending::<()>().await;
            }
        }
    }

    /// A storage that answers at once, or hangs, and counts its calls.
    struct Disk {
        hangs: bool,
        calls: Cell<u32>,
    }

    impl Disk {
        async fn answer(&self) -> io::Result<()> {
            self.calls.set(self.calls.get() + 1);
            if self.hangs {
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }

    impl Storage for Disk {
        type Image = ();
        type Write = ();

        async fn load(&mut self) -> io::Result<()> {
            self.answer().await
        }

        async fn persist(&mut self, _: &[()]) -> io::Result<()> {
            self.answer().await
        }

        async fn scrub(&mut self, _spare: bool) -> io::Result<bool> {
            self.answer().await.map(|()| true)
        }
    }

    fn now<T>(future: impl Future<Output = T>) -> T {
        let mut future = pin!(future);
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("the call parks"),
        }
    }

    #[test]
    fn a_hung_disk_fails_each_call_at_the_limit() {
        let clock = Instant(true);
        let disk = Disk {
            hangs: true,
            calls: Cell::new(0),
        };
        let mut storage = Limited::new(disk, &clock, Duration::from_secs(30));
        for result in [
            now(storage.load()),
            now(storage.persist(&[()])),
            now(storage.scrub(false)).map(|_| ()),
        ] {
            let error = result.expect_err("a hung disk fails at the limit");
            assert_eq!(error.kind(), io::ErrorKind::TimedOut, "a device failure");
        }
        assert_eq!(storage.inner.calls.get(), 3, "each call reached the disk");
    }

    #[test]
    fn a_disk_that_answers_wins_the_tie() {
        let clock = Instant(true);
        let disk = Disk {
            hangs: false,
            calls: Cell::new(0),
        };
        let mut storage = Limited::new(disk, &clock, Duration::from_secs(30));
        now(storage.load()).expect("the disk answered");
        now(storage.persist(&[()])).expect("the disk answered");
        now(storage.scrub(false)).expect("the disk answered");
    }

    #[test]
    fn a_disk_that_answers_before_the_limit_is_not_cut() {
        let clock = Instant(false);
        let disk = Disk {
            hangs: false,
            calls: Cell::new(0),
        };
        let mut storage = Limited::new(disk, &clock, Duration::from_secs(30));
        now(storage.persist(&[()])).expect("the disk answered");
    }
}
