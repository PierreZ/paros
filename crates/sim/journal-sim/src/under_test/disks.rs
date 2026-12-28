//! The disks of the tasks: the stores of paros-journal-moonpool on the
//! simulated disk of each process (moonpool-journal on
//! `SimStorageProvider`).
//!
//! A task keeps its stores in directories of its own on the disk of its
//! process, one store for each node and each matchmaker. A crash, a reboot and a wipe of the process
//! act on these files, as on a real disk.
//!
//! [`Disks`] is what the program knows outside the processes, in the state
//! of the iteration: which stores it formatted. The program formats the
//! stores of a task once, at the first boot of the task; a format that a
//! crash interrupted is done again at the next boot. A store formatted
//! before a wipe of its process is lost ([`Disks::wiped`]): moonpool
//! deletes every file of a process that it wipes. The task is then blank
//! ([`Disks::wipe`]): its store holds no identity mark, and the task never
//! runs again under its id (a matchmaker too: #1766 (matchmaker failure:
//! one owner), rule 1). Only the planted break formats a blank node again
//! ([`Disks::format_again`]). When a store of a task refused on evidence of
//! damage (`paros_journal_moonpool::storage::is_damage`), the task is
//! damaged ([`Disks::damage`]): it lost its state as on a wiped disk, and
//! it never runs again under its id. Its stores are never formatted again.
//! A node whose every location of one record the record rot damaged is
//! ruined ([`Disks::ruin`]) from the strike on: it refuses once it reads the
//! record, so it is lost for good before it reads the damage.
//!
//! A replica of the replica tier is the one exception: it holds no promise
//! and no vote, so a replica whose store a wipe or damage took gets a new
//! store under the same index ([`Disks::replica`]), and learns again.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use moonpool_sim::{SimContext, SimStorageProvider, SimTimeProvider, StateHandle};
use paros_consensus::Config;
use paros_consensus::journal::JournalId;
use paros_journal_moonpool::storage::{JournalConfig, StoreKind, clear, journal_id};
use paros_journal_moonpool::{Bounded, MatchmakerStore, NodeStore, SharedDisk};

use crate::event::{JournalRef, of_journal};
use crate::topology::TaskId;

/// The key of the disks in the state of the iteration.
const DISKS: &str = "journal-sim disks";

/// The first part of the key of the disk of one machine ([`machine_disk`]).
const MACHINE_DISK: &str = "journal-sim disk of ";

/// What the program knows of the disk of one task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Disk {
    /// The stores of the node task, or the store of the replica task, are
    /// formatted, when its process had had `wipes` wipes ([`wipes`]).
    Formatted { wipes: usize },
    /// The store of the matchmaker task is formatted, when its process
    /// had had `wipes` wipes.
    Matchmaker { wipes: usize },
    /// The disk of a task after a wipe: its store holds no identity mark.
    Blank,
    /// A store of the task refused on evidence of damage: the task lost
    /// its state.
    Damaged,
}

/// What the program knows of the disks of the tasks of one journal in one
/// iteration: the state of each disk, and the nodes whose disk the record rot ruined
/// before their store read the damage ([`Disks::ruin`]).
#[derive(Clone)]
pub struct Disks {
    journal: JournalRef,
    stores: Stores,
    /// How each store writes its files: files that roll every 64 KiB, so a run rolls
    /// and merges its stores, unless [`Disks::with_files`] gives others.
    files: JournalConfig,
}

/// The part of [`Disks`] in the state of the iteration.
#[derive(Clone, Default)]
struct Stores {
    disks: Arc<Mutex<BTreeMap<TaskId, Disk>>>,
    ruined: Arc<Mutex<BTreeSet<TaskId>>>,
}

/// The store of a node on the simulated disk.
pub type NodeDisk = NodeStore<Provider>;

/// The store of a matchmaker on the simulated disk.
pub type MatchmakerDisk = MatchmakerStore<Provider>;

pub(super) fn node_dir(journal: JournalRef, task: TaskId) -> String {
    format!("journal-{}/node-{}", journal.0, task.0)
}

fn matchmaker_dir(journal: JournalRef, task: TaskId) -> String {
    format!("journal-{}/{MATCHMAKER_PREFIX}{}", journal.0, task.0)
}

/// The first part of the name of the directory of a matchmaker store.
const MATCHMAKER_PREFIX: &str = "matchmaker-";

/// How many times moonpool wiped the disk of the process at `ip` so far
/// (every file of the process deleted), from moonpool's fault history.
#[must_use]
pub fn wipes(ctx: &SimContext, ip: &str) -> usize {
    ip.parse().map_or(0, |ip| ctx.faults().wipes(ip))
}

/// The simulated time, in milliseconds, of the last wipe of any process
/// at or before `until_ms`, from moonpool's fault history; `None` when
/// none struck by then.
#[must_use]
pub fn last_wipe_ms(ctx: &SimContext, until_ms: u64) -> Option<u64> {
    ctx.faults().last_wipe_ms(until_ms)
}

/// The disk of the process of `ctx`: the nodes and the replicas of every journal
/// share it.
fn machine_disk(ctx: &SimContext) -> SharedDisk {
    let key = format!("{MACHINE_DISK}{}", ctx.my_ip());
    if let Some(disk) = ctx.state().get::<SharedDisk>(&key) {
        return disk;
    }
    let disk = SharedDisk::default();
    ctx.state().publish(&key, disk.clone());
    disk
}

/// The provider of the stores of the process of `ctx`: each I/O ends
/// within the time limit of the journal (`Tunables::storage_timeout`), so a
/// format or a load on a hung disk fails as a failure of the device, and
/// the process crashes and restarts.
fn provider(ctx: &SimContext) -> Provider {
    Bounded::new(
        ctx.storage().clone(),
        ctx.time().clone(),
        paros_journal::config::Tunables::DEFAULT.storage_timeout,
    )
}

/// The storage provider of a store on the simulated disk.
pub type Provider = Bounded<SimStorageProvider, SimTimeProvider>;

impl Disks {
    /// The disks of the tasks of `journal` in this iteration.
    #[must_use]
    pub fn of(state: &StateHandle, journal: JournalRef) -> Self {
        Self {
            journal,
            stores: of_journal(state, DISKS, journal),
            files: JournalConfig::small(),
        }
    }

    /// The same disks, with stores that write their files as `files` says.
    #[must_use]
    pub fn with_files(self, files: JournalConfig) -> Self {
        Self { files, ..self }
    }

    /// The id of the journal, for the ids of its stores.
    fn journal_id(&self) -> JournalId {
        JournalId(self.journal.0)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<TaskId, Disk>> {
        self.stores
            .disks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Are the stores of node or replica `task` formatted?
    fn formatted(&self, task: TaskId) -> bool {
        matches!(self.lock().get(&task), Some(Disk::Formatted { .. }))
    }

    /// The stores of node `task`: its store and the store of its handover
    /// round, formatted with `config` at its first boot.
    ///
    /// # Errors
    ///
    /// The simulated disk failed.
    pub async fn node(
        &self,
        ctx: &SimContext,
        task: TaskId,
        config: Config,
    ) -> io::Result<NodeDisk> {
        // A blank disk is never formatted again here: the node finds no
        // identity mark on it and refuses to run (only the planted break
        // formats it again, with [`Disks::format_again`]).
        if !self.formatted(task) && !self.blank(task) && !self.damaged(task) {
            self.format_node(ctx, task, config).await?;
        }
        let provider = provider(ctx);
        let node = journal_id(self.journal_id(), StoreKind::Node, u64::from(task.0));
        Ok(NodeStore::new(
            provider,
            &node_dir(self.journal, task),
            node,
            self.files.clone(),
            &machine_disk(ctx),
        ))
    }

    /// The store of replica `task` of the replica tier, at `index`.
    /// A replica holds no promise and no vote: when its store is new, wiped
    /// or `lost` (it refused on damage), the program deletes its files and
    /// formats a new store, and the replica starts empty under the same
    /// index. The shard of the tier learns of the loss first
    /// (`paros_journal::shard::lose_replica`). Returns the store, and
    /// whether it is a new store that took the place of a lost one.
    ///
    /// # Errors
    ///
    /// The simulated disk failed.
    ///
    /// # Panics
    ///
    /// `index` does not fit a `u64`.
    pub async fn replica(
        &self,
        ctx: &SimContext,
        task: TaskId,
        index: usize,
        journal: &paros_journal::config::JournalConfig,
        lost: bool,
    ) -> io::Result<(NodeDisk, bool)> {
        let id = journal_id(
            self.journal_id(),
            StoreKind::Replica,
            u64::try_from(index).expect("a replica index fits a u64"),
        );
        let dir = node_dir(self.journal, task);
        let again = lost || (self.formatted(task) && self.wiped(ctx, task, ctx.my_ip()));
        if again || !self.formatted(task) {
            // A crash before the new store is whole formats it again at
            // the next boot.
            self.lock().remove(&task);
            let host = paros_journal_moonpool::address::host(&journal.replicas[index]);
            paros_journal::shard::lose_replica(journal, index, &host);
            self.clear_node(ctx, task).await?;
            let config = journal.replica_config(index);
            NodeStore::format(provider(ctx), &dir, id, self.files.clone(), config).await?;
            let wipes = wipes(ctx, ctx.my_ip());
            self.lock().insert(task, Disk::Formatted { wipes });
        }
        Ok((
            NodeStore::new(
                provider(ctx),
                &dir,
                id,
                self.files.clone(),
                &machine_disk(ctx),
            ),
            again,
        ))
    }

    /// Did a wipe take the store of replica `task`, at an old place of the replica?
    #[must_use]
    pub fn loses_replica(&self, ctx: &SimContext, task: TaskId) -> bool {
        !self.formatted(task) || self.wiped(ctx, task, ctx.my_ip())
    }

    /// The store of replica `task` is lost, at an old place of replica `index`, where
    /// `journal` has its address: nothing formats it again.
    ///
    /// # Errors
    ///
    /// The simulated disk failed.
    pub async fn drop_replica(
        &self,
        ctx: &SimContext,
        task: TaskId,
        index: usize,
        journal: &paros_journal::config::JournalConfig,
    ) -> io::Result<()> {
        self.lock().remove(&task);
        let host = paros_journal_moonpool::address::host(&journal.replicas[index]);
        paros_journal::shard::lose_replica(journal, index, &host);
        self.clear_node(ctx, task).await
    }

    /// Deletes the files of the lost store of `task`, as an operator
    /// clears a machine before it runs a new node there. moonpool reads the
    /// copies of a machine from every file on its disk: the damaged files
    /// of the lost store would keep the copy of the new node damaged.
    ///
    /// # Errors
    ///
    /// The error of the disk when a list, a delete or a sync fails.
    pub async fn clear_node(&self, ctx: &SimContext, task: TaskId) -> io::Result<()> {
        clear(&provider(ctx), &node_dir(self.journal, task)).await
    }

    /// Deletes every file of the store of matchmaker `task`, whose store is
    /// lost, before its machine runs a new matchmaker: moonpool reads the
    /// copies of a machine from every file on its disk.
    ///
    /// # Errors
    ///
    /// The error of the disk when a list, a delete or a sync fails.
    pub async fn clear_matchmaker(&self, ctx: &SimContext, task: TaskId) -> io::Result<()> {
        clear(&provider(ctx), &matchmaker_dir(self.journal, task)).await
    }

    async fn format_node(&self, ctx: &SimContext, task: TaskId, node: Config) -> io::Result<()> {
        let provider = provider(ctx);
        NodeStore::format(
            provider,
            &node_dir(self.journal, task),
            journal_id(self.journal_id(), StoreKind::Node, u64::from(task.0)),
            self.files.clone(),
            node,
        )
        .await?;
        let wipes = wipes(ctx, ctx.my_ip());
        self.lock().insert(task, Disk::Formatted { wipes });
        Ok(())
    }

    /// Did moonpool wipe the disk of `task`, on the process at `ip`, since
    /// the program formatted its store? A wipe deletes every file of the
    /// process. A task that the program did not format yet lost nothing:
    /// it formats its store at its first boot, as a fresh machine does.
    #[must_use]
    pub fn wiped(&self, ctx: &SimContext, task: TaskId, ip: &str) -> bool {
        let formatted = match self.lock().get(&task) {
            Some(Disk::Formatted { wipes } | Disk::Matchmaker { wipes }) => *wipes,
            Some(Disk::Blank | Disk::Damaged) | None => return false,
        };
        wipes(ctx, ip) > formatted
    }

    /// Is node `task`, on the process at `ip`, lost for good: wiped (the
    /// wipe may not have reached its next boot yet), blank, damaged, or
    /// ruined (the node may not have read the damage yet)?
    #[must_use]
    pub fn gone(&self, ctx: &SimContext, task: TaskId, ip: &str) -> bool {
        self.blank(task) || self.damaged(task) || self.ruined(task) || self.wiped(ctx, task, ip)
    }

    /// Records that the record rot damaged every location of one record of
    /// node `task`. The node has not read the damage yet: it refuses on it
    /// at its next load, or before when it needs the record, and loses its
    /// state ([`Disks::damage`]). Until then
    /// the node still runs and answers, but [`Disks::gone`] counts it: an
    /// operator that books it would move the
    /// journal onto a copy that the fault engine already counts as lost.
    /// A node that runs on can also write the record again, or drop it below
    /// a floor, and keep its store. It stays counted here: the operator then
    /// books one node less than it could, and no judge accepts more.
    pub fn ruin(&self, task: TaskId) {
        self.stores
            .ruined
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(task);
    }

    /// Did the record rot ruin the disk of node `task` ([`Disks::ruin`])?
    #[must_use]
    pub fn ruined(&self, task: TaskId) -> bool {
        self.stores
            .ruined
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&task)
    }

    /// Records that moonpool wiped the disk of `task` ([`Disks::wiped`]):
    /// the task is blank now, and it never runs under its id again. Returns
    /// whether the task lost its disk now (`false` when it was blank
    /// already), so that the loss is recorded once: the judges must know
    /// every task that is gone for good.
    #[must_use]
    pub fn wipe(&self, task: TaskId) -> bool {
        self.lock().insert(task, Disk::Blank) != Some(Disk::Blank)
    }

    /// Is the disk of `task` blank: wiped?
    #[must_use]
    pub fn blank(&self, task: TaskId) -> bool {
        self.lock().get(&task) == Some(&Disk::Blank)
    }

    /// Records that a store of `task` refused on
    /// evidence of damage: the task lost its state and never runs again
    /// under its id. Returns whether it was not damaged before.
    #[must_use]
    pub fn damage(&self, task: TaskId) -> bool {
        self.lock().insert(task, Disk::Damaged) != Some(Disk::Damaged)
    }

    /// Did a store of `task` refuse on evidence of damage?
    #[must_use]
    pub fn damaged(&self, task: TaskId) -> bool {
        self.lock().get(&task) == Some(&Disk::Damaged)
    }

    /// Formats the blank disk of node `task` again with `config`. Only a
    /// planted break does it: it gives the wiped node its old id back.
    ///
    /// # Panics
    ///
    /// When the disk is not blank.
    ///
    /// # Errors
    ///
    /// The simulated disk failed.
    pub async fn format_again(
        &self,
        ctx: &SimContext,
        task: TaskId,
        config: Config,
    ) -> io::Result<()> {
        assert!(self.blank(task), "only a blank disk is formatted again");
        self.format_node(ctx, task, config).await
    }

    /// The store of matchmaker `task`: formatted at its first boot, for a
    /// member of the bootstrap set and a spare alike. A blank or damaged
    /// store stays as it is: it refuses to load.
    ///
    /// # Errors
    ///
    /// The simulated disk failed.
    pub async fn matchmaker(&self, ctx: &SimContext, task: TaskId) -> io::Result<MatchmakerDisk> {
        let provider = provider(ctx);
        let id = journal_id(self.journal_id(), StoreKind::Matchmaker, u64::from(task.0));
        // A blank or damaged store is never formatted again: it holds no
        // identity mark, and its matchmaker never serves under its id
        // again (#1766 (matchmaker failure: one owner), rule 1).
        if self.lock().get(&task).is_none() {
            let wipes = wipes(ctx, ctx.my_ip());
            MatchmakerStore::format(
                provider.clone(),
                &matchmaker_dir(self.journal, task),
                id,
                self.files.clone(),
            )
            .await?;
            self.lock().insert(task, Disk::Matchmaker { wipes });
        }
        Ok(MatchmakerStore::new(
            provider,
            &matchmaker_dir(self.journal, task),
            id,
            self.files.clone(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use moonpool_sim::StateHandle;

    use super::{Disk, Disks};
    use crate::event::JournalRef;
    use crate::topology::TaskId;

    #[test]
    fn a_wipe_counts_once() {
        let disks = Disks::of(&StateHandle::new(), JournalRef::default());
        disks.lock().insert(TaskId(2), Disk::Formatted { wipes: 0 });
        assert!(
            disks.wipe(TaskId(2)),
            "a wipe of a formatted disk is a loss"
        );
        assert!(disks.blank(TaskId(2)));
        assert!(!disks.wipe(TaskId(2)), "a blank disk is lost once");
    }

    #[test]
    fn each_journal_has_disks_of_its_own() {
        let state = StateHandle::new();
        let (one, two) = (JournalRef(1), JournalRef(2));
        assert!(Disks::of(&state, two).damage(TaskId(2)));
        assert!(
            Disks::of(&state, two).damaged(TaskId(2)),
            "every process sees the same disks of a journal"
        );
        assert!(
            !Disks::of(&state, one).damaged(TaskId(2)),
            "the node of the other journal with the same task id lost nothing"
        );
    }

    #[test]
    fn a_ruined_disk_is_lost_before_its_node_reads_it() {
        let disks = Disks::of(&StateHandle::new(), JournalRef::default());
        disks.lock().insert(TaskId(2), Disk::Formatted { wipes: 0 });
        assert!(!disks.ruined(TaskId(2)));
        disks.ruin(TaskId(2));
        assert!(
            disks.ruined(TaskId(2)),
            "a strike that ruins the disk is a loss"
        );
        assert!(
            disks.formatted(TaskId(2)) && !disks.damaged(TaskId(2)),
            "the node still boots and reads the damage itself"
        );
        assert!(!disks.ruined(TaskId(3)), "a ruin names one node");
    }
}
