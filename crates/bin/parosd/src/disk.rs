//! The disk of a machine: its manifest, and the directory of each store.
//!
//! ```text
//! <dir>/manifest         the random id of the machine, its plan, its formatted stores
//! <dir>/tasks/<task>     the store of one task
//! ```
//!
//! **A machine that loses its manifest is a new machine.** It draws a new
//! id, and it deletes every store first. A store without the manifest that
//! names it is the store of a machine that is gone: a task never runs from
//! it again.
//!
//! Only a blank or damaged manifest is lost. A disk that fails, or that does
//! not answer in time, is not: the machine stops, and it reads the manifest
//! again when it restarts.

use std::io;

use moonpool_core::{LocalStorageProvider, RandomProvider};
use paros_control::cell::{Description, Entry, MachineId, Manifest, Plan, Task};
use paros_journal::config::Role;
use paros_journal_moonpool::storage::{self, EntryList, JournalConfig, StoreKind, journal_id};
use paros_journal_moonpool::{MatchmakerStore, NodeStore};

use crate::machine::{MachineError, Settings};

/// The open manifest of a machine, and where its stores are.
pub(crate) struct Disk<S: LocalStorageProvider> {
    storage: S,
    dir: String,
    store: JournalConfig,
    list: EntryList<S>,
    manifest: Manifest,
}

impl<S: LocalStorageProvider> Disk<S> {
    /// Opens the disk of the machine of `settings`, or makes it the disk of
    /// a new machine when it holds no manifest.
    pub(crate) async fn open(
        storage: S,
        settings: &Settings,
        random: &impl RandomProvider,
    ) -> Result<Self, MachineError> {
        let dir = settings.dir.clone();
        let store = settings.store.clone();
        let at = manifest_dir(&dir);
        let kept = match EntryList::open(storage.clone(), &at, store.clone()).await {
            Ok(kept) => kept,
            Err(error) if storage::is_damage(&error) => {
                tracing::warn!("the manifest of {} is damaged: {error}", settings.socket);
                None
            }
            Err(error) => return Err(error.into()),
        };
        let (list, manifest) = if let Some(list) = kept {
            let entries: Option<Vec<Entry>> = list
                .entries()
                .iter()
                .map(|bytes| Entry::from_bytes(bytes))
                .collect();
            let manifest = entries.and_then(Manifest::replay);
            let manifest = manifest.ok_or_else(|| {
                MachineError::Broken("the manifest is of another version".to_owned())
            })?;
            tracing::info!("the machine {} starts again in {dir}", manifest.socket());
            (list, manifest)
        } else {
            paros_client::forming::lost(settings.socket);
            forget(&storage, &dir).await?;
            tracing::info!("{} is a new machine in {dir}", settings.socket);
            let new = Entry::New {
                machine: MachineId(random.random()),
                socket: settings.socket,
            };
            let made = EntryList::format(storage.clone(), &at, store.clone(), new.to_bytes());
            let list = made.await?;
            let manifest = Manifest::replay([new]).expect("the first entry of a machine");
            (list, manifest)
        };
        if manifest.socket() != settings.socket {
            return Err(MachineError::Broken(format!(
                "the machine moved from {} to {}",
                manifest.socket(),
                settings.socket
            )));
        }
        Ok(Self {
            storage,
            dir,
            store,
            list,
            manifest,
        })
    }

    pub(crate) fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Takes `plan`, durably. The caller checked that the machine holds no
    /// other one.
    pub(crate) async fn take(&mut self, plan: Plan) -> Result<(), MachineError> {
        let entry = Entry::Plan(plan.clone());
        self.list.append(entry.to_bytes()).await?;
        self.manifest.take(plan).expect("the caller checked it");
        Ok(())
    }

    /// Formats the store of `task`, then writes it in the manifest. The task
    /// may run once this returns.
    pub(crate) async fn format(
        &mut self,
        task: Task,
        journal: Description,
    ) -> Result<(), MachineError> {
        let (storage, store) = (self.storage.clone(), self.store.clone());
        let dir = store_dir(&self.dir, task);
        match task.role {
            Role::Node(id) => {
                let of = journal_id(task.journal, StoreKind::Node, id.0);
                let node = journal.config().node_config(id);
                NodeStore::format(storage, &dir, of, store, node).await?;
            }
            Role::Matchmaker(id) => {
                let of = journal_id(task.journal, StoreKind::Matchmaker, id.0);
                MatchmakerStore::format(storage, &dir, of, store).await?;
            }
            // A controller keeps nothing.
            _ => {}
        }
        let entry = Entry::Formatted {
            role: task.role,
            journal: journal.clone(),
        };
        self.list.append(entry.to_bytes()).await?;
        self.manifest.formatted(task.role, journal);
        Ok(())
    }

    /// Checks and repairs a part of the manifest.
    pub(crate) async fn scrub(&mut self) -> Result<(), MachineError> {
        Ok(self.list.scrub().await?)
    }
}

fn manifest_dir(dir: &str) -> String {
    format!("{dir}/manifest")
}

fn tasks_dir(dir: &str) -> String {
    format!("{dir}/tasks")
}

/// The directory of the store of `task`.
pub(crate) fn store_dir(dir: &str, task: Task) -> String {
    format!("{}/{}", tasks_dir(dir), task.name())
}

/// Deletes every store of the machine, and says so before.
async fn forget<S: LocalStorageProvider>(storage: &S, dir: &str) -> io::Result<()> {
    let tasks = tasks_dir(dir);
    if storage.exists(&tasks).await? {
        let stores = storage.list_dir(&tasks).await?;
        if !stores.is_empty() {
            tracing::warn!(
                "no manifest names the {} stores in {tasks}: the machine deletes them",
                stores.len()
            );
        }
        for task in stores {
            storage::clear(storage, &format!("{tasks}/{task}")).await?;
        }
    }
    Ok(())
}
