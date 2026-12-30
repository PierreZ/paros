//! The disk of a machine: its manifest, and the directory of each store.
//!
//! ```text
//! <dir>/manifest         the random id of the machine, its plan, its formatted stores,
//!                        the newest description of a journal that grew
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
use crate::watch::Found;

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
    /// a new machine when it holds no manifest. It tells `opened` which one,
    /// before it deletes a store.
    pub(crate) async fn open(
        storage: S,
        settings: &Settings,
        random: &impl RandomProvider,
        opened: impl FnOnce(MachineId, Found),
    ) -> Result<Self, MachineError> {
        let dir = settings.dir.clone();
        let store = settings.store.clone();
        let at = manifest_dir(&dir);
        let (kept, damaged) = match EntryList::open(storage.clone(), &at, store.clone()).await {
            Ok(kept) => (kept, false),
            Err(error) if storage::is_damage(&error) => (None, true),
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
            opened(manifest.machine(), Found::Manifest);
            (list, manifest)
        } else {
            paros_client::forming::lost(settings.socket);
            let machine = MachineId(random.random());
            let left = stores(&storage, &dir).await?;
            let mut stores = 0;
            for store in &left {
                stores += usize::from(!storage.list_dir(store).await?.is_empty());
            }
            opened(machine, Found::New { damaged, stores });
            for store in left {
                storage::clear(&storage, &store).await?;
            }
            let new = Entry::New {
                machine,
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
        let entry = Entry::Plan(Box::new(plan.clone()));
        self.list.append(entry.to_bytes()).await?;
        self.manifest.take(plan).expect("the caller checked it");
        Ok(())
    }

    /// Keeps the newest description of a journal, durably.
    pub(crate) async fn grew(&mut self, journal: Description) -> Result<(), MachineError> {
        let entry = Entry::Seats(journal.clone());
        self.list.append(entry.to_bytes()).await?;
        self.manifest.grew(journal);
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
                // Another machine can have the seat already, when this one was silent
                // since it got it.
                let config = journal.config_of(task.role);
                let node = config.expect("a task of its journal").node_config(id);
                NodeStore::format(storage, &dir, of, store, node).await?;
            }
            Role::Matchmaker(id) => {
                let of = journal_id(task.journal, StoreKind::Matchmaker, id.0);
                MatchmakerStore::format(storage, &dir, of, store).await?;
            }
            Role::Replica(index) => {
                let config = journal.config();
                if journal.generation(task.role) > 1 {
                    // A lost machine at this address can have held the log. The new
                    // store is no copy until it caught up, so the simulation hears
                    // first that the old one is lost.
                    let here = self.manifest.socket().to_string();
                    paros_journal::shard::lose_replica(&config, index, &here);
                }
                Box::pin(format_replica(storage, &dir, store, task, &config, index)).await?;
            }
            // These keep nothing.
            Role::Controller(_) | Role::ProxyLeader(_) | Role::Batcher(_) | Role::Unbatcher(_) => {}
        }
        let entry = Entry::Formatted {
            role: task.role,
            journal: journal.clone(),
        };
        self.list.append(entry.to_bytes()).await?;
        self.manifest.formatted(task.role, journal);
        Ok(())
    }

    /// Deletes the store of the replica `task`, which has another machine now, then
    /// writes that in the manifest.
    pub(crate) async fn leave(&mut self, task: Task, index: usize) -> Result<(), MachineError> {
        storage::clear(&self.storage, &store_dir(&self.dir, task)).await?;
        let entry = Entry::Left {
            tenant: task.tenant,
            journal: task.journal,
            replica: u32::try_from(index).expect("a booking counts its replicas in 32 bits"),
        };
        self.list.append(entry.to_bytes()).await?;
        assert!(self.manifest.left(&task), "the manifest names each store");
        Ok(())
    }

    /// Checks and repairs a part of the manifest.
    pub(crate) async fn scrub(&mut self) -> Result<(), MachineError> {
        Ok(self.list.scrub().await?)
    }
}

/// Formats the store in `dir` of the replica `task`, with the index `index` in
/// the journal of `config`.
///
/// When an earlier store of this index is lost, the caller says that first
/// ([`paros_journal::shard::lose_replica`]).
pub(crate) async fn format_replica<S: LocalStorageProvider>(
    storage: S,
    dir: &str,
    store: JournalConfig,
    task: Task,
    config: &paros_journal::config::JournalConfig,
    index: usize,
) -> io::Result<()> {
    let replica = config.replica_config(index);
    let of = journal_id(task.journal, StoreKind::Replica, index as u64);
    NodeStore::format(storage, dir, of, store, replica).await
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

/// The directory of each store on the disk.
async fn stores<S: LocalStorageProvider>(storage: &S, dir: &str) -> io::Result<Vec<String>> {
    let tasks = tasks_dir(dir);
    if !storage.exists(&tasks).await? {
        return Ok(Vec::new());
    }
    let names = storage.list_dir(&tasks).await?;
    Ok(names.iter().map(|name| format!("{tasks}/{name}")).collect())
}
