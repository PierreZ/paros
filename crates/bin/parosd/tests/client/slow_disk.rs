//! A machine whose disk is slow to make a directory: the first step of each
//! new store.

use std::io;
use std::time::Duration;

use moonpool_core::{LocalProviders, LocalStorageProvider, OpenOptions};
use moonpool_sim::{SimProviders, SimTimeProvider, TimeProvider};
use paros_client::election::Config;
use paros_journal::config::Tunables;

use crate::cell::Machines;

/// How long a slow machine takes to make one directory: longer than the
/// timeout of the election, so that a candidate that waits for it loses its
/// term, and shorter than the storage timeout, which stops the machine.
pub const SLOW: Duration = Duration::from_secs(25);

const _: () = assert!(
    SLOW.as_millis() > Config::DEFAULT.timeout.as_millis()
        && SLOW.as_millis() < Tunables::DEFAULT.storage_timeout.as_millis()
);

/// The providers of a machine, with its disk behind [`SlowStorage`].
#[derive(Clone)]
pub struct SlowDisk {
    inner: SimProviders,
    storage: SlowStorage,
}

impl SlowDisk {
    pub fn new(inner: SimProviders, machines: Machines, me: &str) -> Self {
        let storage = SlowStorage {
            inner: LocalProviders::storage(&inner).clone(),
            time: LocalProviders::time(&inner).clone(),
            machines,
            me: me.to_owned(),
        };
        Self { inner, storage }
    }
}

impl LocalProviders for SlowDisk {
    type Network = <SimProviders as LocalProviders>::Network;
    type Time = <SimProviders as LocalProviders>::Time;
    type Random = <SimProviders as LocalProviders>::Random;
    type Storage = SlowStorage;
    type System = <SimProviders as LocalProviders>::System;

    fn network(&self) -> &Self::Network {
        LocalProviders::network(&self.inner)
    }

    fn time(&self) -> &Self::Time {
        LocalProviders::time(&self.inner)
    }

    fn random(&self) -> &Self::Random {
        LocalProviders::random(&self.inner)
    }

    fn storage(&self) -> &SlowStorage {
        &self.storage
    }

    fn system(&self) -> &Self::System {
        LocalProviders::system(&self.inner)
    }
}

/// The disk of the machine `me`, which [`crate::cell::Faults::slow`] makes slow.
#[derive(Clone)]
pub struct SlowStorage {
    inner: <SimProviders as LocalProviders>::Storage,
    time: SimTimeProvider,
    machines: Machines,
    me: String,
}

impl LocalStorageProvider for SlowStorage {
    type File = <<SimProviders as LocalProviders>::Storage as LocalStorageProvider>::File;

    async fn open(&self, path: &str, options: OpenOptions) -> io::Result<Self::File> {
        LocalStorageProvider::open(&self.inner, path, options).await
    }

    async fn exists(&self, path: &str) -> io::Result<bool> {
        LocalStorageProvider::exists(&self.inner, path).await
    }

    async fn delete(&self, path: &str) -> io::Result<()> {
        LocalStorageProvider::delete(&self.inner, path).await
    }

    async fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        LocalStorageProvider::rename(&self.inner, from, to).await
    }

    async fn create_dir_all(&self, path: &str) -> io::Result<()> {
        if self.machines.lock().slow.as_ref() == Some(&self.me) {
            self.machines.lock().waits_for_disk = true;
            let slept = self.time.sleep(SLOW).await;
            let mut faults = self.machines.lock();
            faults.waits_for_disk = false;
            faults.waited += 1;
            slept.map_err(io::Error::other)?;
        }
        LocalStorageProvider::create_dir_all(&self.inner, path).await
    }

    async fn list_dir(&self, path: &str) -> io::Result<Vec<String>> {
        LocalStorageProvider::list_dir(&self.inner, path).await
    }

    async fn sync_dir(&self, path: &str) -> io::Result<()> {
        LocalStorageProvider::sync_dir(&self.inner, path).await
    }
}
