//! The time limit of each I/O of a store.
//!
//! A disk can hang: it never answers a read, a write or a sync. A task that
//! waits for it with no limit never stops, so its program never restarts it
//! and the journal never gets the member back. So each I/O that a store
//! makes ([`Bounded`]) has a time limit: one read, one write, one sync, one
//! call on a directory. An I/O past the limit fails with
//! [`io::ErrorKind::TimedOut`]: a failure of the device, after which the
//! task stops and the program restarts it, as after any other failed I/O.
//! `FoundationDB` bounds its storage I/O the same way (`ioTimeoutError`).
//!
//! The limit is on one I/O, never on a whole call of the task: a load scans
//! the whole store, and its length grows with the store, while one I/O of a
//! healthy disk ends within a bound that the store size does not move (a
//! stall or a throttle episode of a slow disk lasts seconds).
//!
//! The limit drops the future of the I/O. An I/O that the limit drops may
//! still land, since the device does not stop an I/O it took: the program
//! must restart the whole process (or wait until the device ends its I/O)
//! before the next load, never the task alone.

use std::future::Future;
use std::io;
use std::time::Duration;

use moonpool_core::{
    AlignedBuf, IoConstraints, LocalStorageFile, LocalStorageProvider, LocalTimeProvider,
    OpenOptions,
};

/// A storage provider whose every I/O ends within `limit`, on the clock
/// `time` ([module docs](self)).
#[derive(Clone, Debug)]
pub struct Bounded<P, T> {
    inner: P,
    time: T,
    limit: Duration,
}

impl<P, T> Bounded<P, T> {
    /// The provider `inner`, with each I/O bounded by `limit` on `time`.
    ///
    /// # Panics
    ///
    /// When `limit` is zero: no I/O ends in no time.
    pub fn new(inner: P, time: T, limit: Duration) -> Self {
        assert!(!limit.is_zero(), "an I/O has a time limit above zero");
        Self { inner, time, limit }
    }
}

/// A file of a [`Bounded`] provider.
#[derive(Debug)]
pub struct BoundedFile<F, T> {
    inner: F,
    time: T,
    limit: Duration,
}

/// Runs `io`, which `what` names, within `limit` on `time`, or fails it as
/// a hung device.
async fn within<T: LocalTimeProvider, R>(
    time: &T,
    limit: Duration,
    what: impl std::fmt::Display,
    io: impl Future<Output = io::Result<R>>,
) -> io::Result<R> {
    time.timeout(limit, io).await.unwrap_or_else(|_| {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("a storage I/O ({what}) took more than {limit:?}"),
        ))
    })
}

impl<P: LocalStorageProvider, T: LocalTimeProvider> LocalStorageProvider for Bounded<P, T> {
    type File = BoundedFile<P::File, T>;

    async fn open(&self, path: &str, options: OpenOptions) -> io::Result<Self::File> {
        let inner = within(
            &self.time,
            self.limit,
            "open",
            self.inner.open(path, options),
        )
        .await?;
        Ok(BoundedFile {
            inner,
            time: self.time.clone(),
            limit: self.limit,
        })
    }

    async fn exists(&self, path: &str) -> io::Result<bool> {
        within(&self.time, self.limit, "exists", self.inner.exists(path)).await
    }

    async fn delete(&self, path: &str) -> io::Result<()> {
        within(&self.time, self.limit, "delete", self.inner.delete(path)).await
    }

    async fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        within(
            &self.time,
            self.limit,
            "rename",
            self.inner.rename(from, to),
        )
        .await
    }

    async fn create_dir_all(&self, path: &str) -> io::Result<()> {
        within(
            &self.time,
            self.limit,
            "create_dir_all",
            self.inner.create_dir_all(path),
        )
        .await
    }

    async fn list_dir(&self, path: &str) -> io::Result<Vec<String>> {
        within(
            &self.time,
            self.limit,
            "list_dir",
            self.inner.list_dir(path),
        )
        .await
    }

    async fn sync_dir(&self, path: &str) -> io::Result<()> {
        within(
            &self.time,
            self.limit,
            "sync_dir",
            self.inner.sync_dir(path),
        )
        .await
    }
}

impl<F: LocalStorageFile, T: LocalTimeProvider> LocalStorageFile for BoundedFile<F, T> {
    async fn sync_all(&self) -> io::Result<()> {
        within(&self.time, self.limit, "sync_all", self.inner.sync_all()).await
    }

    async fn sync_data(&self) -> io::Result<()> {
        within(&self.time, self.limit, "sync_data", self.inner.sync_data()).await
    }

    fn constraints(&self) -> IoConstraints {
        self.inner.constraints()
    }

    fn is_direct_io(&self) -> bool {
        self.inner.is_direct_io()
    }

    async fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        within(
            &self.time,
            self.limit,
            format!("read_at of {} bytes", buf.len()),
            self.inner.read_at(offset, buf),
        )
        .await
    }

    async fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<usize> {
        within(
            &self.time,
            self.limit,
            format!("write_at of {} bytes", buf.len()),
            self.inner.write_at(offset, buf),
        )
        .await
    }

    async fn write_at_durable(&self, offset: u64, buf: &[u8]) -> io::Result<usize> {
        within(
            &self.time,
            self.limit,
            format!("write_at_durable of {} bytes", buf.len()),
            self.inner.write_at_durable(offset, buf),
        )
        .await
    }

    async fn read_at_aligned(
        &self,
        offset: u64,
        buf: AlignedBuf,
    ) -> io::Result<(usize, AlignedBuf)> {
        within(
            &self.time,
            self.limit,
            format!("read_at_aligned of {} bytes", buf.len()),
            self.inner.read_at_aligned(offset, buf),
        )
        .await
    }

    async fn write_at_aligned(
        &self,
        offset: u64,
        buf: AlignedBuf,
    ) -> io::Result<(usize, AlignedBuf)> {
        within(
            &self.time,
            self.limit,
            format!("write_at_aligned of {} bytes", buf.len()),
            self.inner.write_at_aligned(offset, buf),
        )
        .await
    }

    async fn write_at_durable_aligned(
        &self,
        offset: u64,
        buf: AlignedBuf,
    ) -> io::Result<(usize, AlignedBuf)> {
        within(
            &self.time,
            self.limit,
            format!("write_at_durable_aligned of {} bytes", buf.len()),
            self.inner.write_at_durable_aligned(offset, buf),
        )
        .await
    }

    async fn size(&self) -> io::Result<u64> {
        within(&self.time, self.limit, "size", self.inner.size()).await
    }

    async fn set_len(&self, size: u64) -> io::Result<()> {
        within(&self.time, self.limit, "set_len", self.inner.set_len(size)).await
    }

    async fn allocate(&self, len: u64) -> io::Result<()> {
        within(&self.time, self.limit, "allocate", self.inner.allocate(len)).await
    }

    async fn drop_cache(&self) -> io::Result<()> {
        within(
            &self.time,
            self.limit,
            "drop_cache",
            self.inner.drop_cache(),
        )
        .await
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use moonpool_core::{TimeError, TokioStorageProvider};

    /// A clock on which every limit has passed while it is late, and none
    /// ever does while it is on time: both of its ways to wait agree. Its
    /// clones share the switch. It is a [`LocalTimeProvider`] by itself: the
    /// one that moonpool makes of a `TimeProvider` polls the I/O before the
    /// timer, and an I/O that is fast enough then wins over a late clock.
    #[derive(Clone, Default)]
    pub(crate) struct Clock {
        late: Arc<AtomicBool>,
    }

    impl Clock {
        pub(crate) fn late() -> Self {
            let clock = Self::default();
            clock.set_late(true);
            clock
        }

        pub(crate) fn set_late(&self, late: bool) {
            self.late.store(late, Ordering::SeqCst);
        }

        fn is_late(&self) -> bool {
            self.late.load(Ordering::SeqCst)
        }
    }

    impl LocalTimeProvider for Clock {
        async fn sleep(&self, _duration: Duration) -> Result<(), TimeError> {
            if !self.is_late() {
                std::future::pending::<()>().await;
            }
            Ok(())
        }

        fn now(&self) -> Duration {
            Duration::ZERO
        }

        fn wall_clock(&self) -> Duration {
            Duration::ZERO
        }

        async fn timeout<F, R>(&self, _duration: Duration, future: F) -> Result<R, TimeError>
        where
            F: Future<Output = R>,
        {
            if self.is_late() {
                Err(TimeError::Elapsed)
            } else {
                Ok(future.await)
            }
        }
    }

    fn directory(name: &str) -> String {
        std::env::temp_dir()
            .join(format!("paros-bounded-{name}-{}", std::process::id()))
            .to_string_lossy()
            .into_owned()
    }

    #[tokio::test]
    async fn an_io_past_its_limit_fails_as_a_hung_device() {
        let bounded = Bounded::new(
            TokioStorageProvider::new(),
            Clock::late(),
            Duration::from_secs(1),
        );
        let error = bounded
            .create_dir_all(&directory("late"))
            .await
            .expect_err("the clock passed the limit");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(
            error
                .to_string()
                .contains("a storage I/O (create_dir_all) took more than 1s")
        );
    }

    #[tokio::test]
    async fn an_io_within_its_limit_answers() {
        let path = directory("on-time");
        let bounded = Bounded::new(
            TokioStorageProvider::new(),
            Clock::default(),
            Duration::from_secs(30),
        );
        bounded
            .create_dir_all(&path)
            .await
            .expect("a healthy disk answers");
        assert!(bounded.exists(&path).await.expect("a healthy disk answers"));
        std::fs::remove_dir_all(&path).expect("the test removes its directory");
    }
}
