//! The disks of the tasks: the stores of paros-journal-moonpool on the
//! simulated disk of each process (moonpool-journal on
//! `SimStorageProvider`).
//!
//! A task keeps its stores in directories of its own on the disk of its
//! process: a node has its store and the store of its handover round, a
//! matchmaker has its store. A crash, a reboot and a wipe of the process
//! act on these files, as on a real disk.
//!
//! [`Disks`] is what the program knows outside the processes, in the state
//! of the iteration: which stores it formatted. The program formats the
//! stores of a task once, at the first boot of the task; a format that a
//! crash interrupted is done again at the next boot. When moonpool wiped
//! the disk of a process, each of its nodes is blank ([`Disks::wipe`]): its
//! store holds no identity mark, and the node never runs again under its
//! id. Only the planted break formats a blank node again
//! ([`Disks::format_again`]). When a store of a task refused on evidence of
//! damage (`paros_journal_moonpool::storage::is_damage`), the task is
//! damaged ([`Disks::damage`]): it lost its state as on a wiped disk, and
//! it never runs again under its id. Its stores are never formatted again.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use moonpool_sim::{SimContext, SimStorageProvider, StateHandle};
use paros_consensus::Config;
use paros_journal_moonpool::storage::{JournalConfig, StoreKind, journal_id};
use paros_journal_moonpool::{MatchmakerStore, NodeStore, RoundStore};

use crate::topology::TaskId;

/// The key of the disks in the state of the iteration.
const DISKS: &str = "journal-sim disks";

/// The journal of every seed (`super::JOURNAL`), for the ids of the stores.
use super::JOURNAL;

/// What the program knows of the disk of one task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Disk {
    /// The stores of the node task are formatted.
    Formatted,
    /// The store of the matchmaker task is formatted.
    Matchmaker,
    /// The disk of a node after a wipe: its store holds no identity mark.
    Blank,
    /// A store of the task refused on evidence of damage: the task lost
    /// its state.
    Damaged,
}

/// What the program knows of the disks of the tasks of one iteration.
#[derive(Clone, Default)]
pub struct Disks(Arc<Mutex<BTreeMap<TaskId, Disk>>>);

/// The store of a node on the simulated disk.
pub type NodeDisk = NodeStore<SimStorageProvider>;

/// The store of the round of a node's handover on the simulated disk.
pub type RoundDisk = RoundStore<SimStorageProvider>;

/// The store of a matchmaker on the simulated disk.
pub type MatchmakerDisk = MatchmakerStore<SimStorageProvider>;

/// The configuration of each moonpool journal: files that roll every
/// 64 KiB, so a run rolls and merges its stores.
fn store_config() -> JournalConfig {
    JournalConfig::small()
}

pub(super) fn node_dir(task: TaskId) -> String {
    format!("journal/node-{}", task.0)
}

fn round_dir(task: TaskId) -> String {
    format!("journal/round-{}", task.0)
}

fn matchmaker_dir(task: TaskId) -> String {
    format!("journal/{MATCHMAKER_PREFIX}{}", task.0)
}

/// The first part of the name of the directory of a matchmaker store.
const MATCHMAKER_PREFIX: &str = "matchmaker-";

/// Is `path` a file of a matchmaker store, or its directory?
///
/// Matchmaker stores take no storage fault: the behaviour of a matchmaker
/// whose store fails is not decided (L28 of
/// `docs/architecture/12-known-limits-v1.md`), so its files are exempt
/// from every storage fault family, at every level. A matchmaker still
/// reboots, and its unsynced writes still resolve to old or new on a
/// crash. The test is on a whole component of the path, so a file that the
/// store writes and renames in its directory is exempt too. moonpool also
/// guards each directory that holds an exempt entry, so the `journal`
/// directory of a process that runs a matchmaker never fails a directory
/// sync, also for the nodes of that process.
#[must_use]
pub fn is_matchmaker_path(path: &str) -> bool {
    path.split('/').any(|part| {
        part.strip_prefix(MATCHMAKER_PREFIX)
            .is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
    })
}

impl Disks {
    /// The disks of this iteration.
    #[must_use]
    pub fn of(state: &StateHandle) -> Self {
        if let Some(disks) = state.get::<Disks>(DISKS) {
            return disks;
        }
        let disks = Self::default();
        state.publish(DISKS, disks.clone());
        disks
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<TaskId, Disk>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Are the stores of node `task` formatted?
    fn formatted(&self, task: TaskId) -> bool {
        self.lock().get(&task) == Some(&Disk::Formatted)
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
    ) -> io::Result<(NodeDisk, RoundDisk)> {
        // A blank disk is never formatted again here: the node finds no
        // identity mark on it and refuses to run (only the planted break
        // formats it again, with [`Disks::format_again`]).
        if !self.formatted(task) && !self.blank(task) && !self.damaged(task) {
            self.format_node(ctx, task, config).await?;
        }
        let provider = ctx.storage().clone();
        let node = journal_id(JOURNAL, StoreKind::Node, u64::from(task.0));
        let round = journal_id(JOURNAL, StoreKind::Round, u64::from(task.0));
        Ok((
            NodeStore::new(provider.clone(), &node_dir(task), node, store_config()),
            RoundStore::new(provider, &round_dir(task), round, store_config()),
        ))
    }

    async fn format_node(&self, ctx: &SimContext, task: TaskId, node: Config) -> io::Result<()> {
        let provider = ctx.storage().clone();
        let at = u64::from(task.0);
        NodeStore::format(
            provider.clone(),
            &node_dir(task),
            journal_id(JOURNAL, StoreKind::Node, at),
            store_config(),
            node,
        )
        .await?;
        RoundStore::format(
            provider,
            &round_dir(task),
            journal_id(JOURNAL, StoreKind::Round, at),
            store_config(),
        )
        .await?;
        self.lock().insert(task, Disk::Formatted);
        Ok(())
    }

    /// Records that moonpool wiped the disk of node `task`: the node is
    /// blank now. A disk that the node did not format yet is blank too: the
    /// machine lost it, and the node never runs under its id. Returns
    /// whether the node lost its disk now (`false` when it was blank
    /// already), so that the loss is recorded once, also for a node that
    /// never ran: the judges must know every node that is gone for good.
    #[must_use]
    pub fn wipe(&self, task: TaskId) -> bool {
        self.lock().insert(task, Disk::Blank) != Some(Disk::Blank)
    }

    /// Is the disk of node `task` blank: wiped?
    #[must_use]
    pub fn blank(&self, task: TaskId) -> bool {
        self.lock().get(&task) == Some(&Disk::Blank)
    }

    /// Records that a store of node `task` refused on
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

    /// The store of matchmaker `task`: at its first boot, formatted for a
    /// member of the bootstrap set (`member`), fresh for a spare.
    ///
    /// # Errors
    ///
    /// The simulated disk failed.
    pub async fn matchmaker(
        &self,
        ctx: &SimContext,
        task: TaskId,
        member: bool,
    ) -> io::Result<MatchmakerDisk> {
        let provider = ctx.storage().clone();
        let id = journal_id(JOURNAL, StoreKind::Matchmaker, u64::from(task.0));
        if self.lock().get(&task) != Some(&Disk::Matchmaker) {
            MatchmakerStore::format(
                provider.clone(),
                &matchmaker_dir(task),
                id,
                store_config(),
                member,
            )
            .await?;
            self.lock().insert(task, Disk::Matchmaker);
        }
        Ok(MatchmakerStore::new(
            provider,
            &matchmaker_dir(task),
            id,
            store_config(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{Disk, Disks, is_matchmaker_path, matchmaker_dir, node_dir, round_dir};
    use crate::topology::TaskId;

    #[test]
    fn only_the_matchmaker_stores_are_exempt_from_storage_faults() {
        let matchmaker = matchmaker_dir(TaskId(7));
        assert!(is_matchmaker_path(&matchmaker));
        assert!(is_matchmaker_path(&format!(
            "{matchmaker}/00000000000000000004.data"
        )));
        assert!(is_matchmaker_path(&format!("/sim/{matchmaker}/meta.tmp")));
        assert!(!is_matchmaker_path(&node_dir(TaskId(7))));
        assert!(!is_matchmaker_path(&format!(
            "{}/x.data",
            node_dir(TaskId(7))
        )));
        assert!(!is_matchmaker_path(&round_dir(TaskId(7))));
        assert!(!is_matchmaker_path("journal"));
        assert!(!is_matchmaker_path("journal/matchmaker-"));
        assert!(!is_matchmaker_path("journal/matchmaker-7x/a.data"));
    }

    #[test]
    fn a_wipe_counts_once_also_before_the_first_format() {
        let disks = Disks::default();
        // A node that never formatted its disk loses it all the same.
        assert!(
            disks.wipe(TaskId(1)),
            "a wipe before the first format is a loss"
        );
        assert!(disks.blank(TaskId(1)));
        assert!(!disks.wipe(TaskId(1)), "a blank disk is lost once");
        disks.lock().insert(TaskId(2), Disk::Formatted);
        assert!(disks.wipe(TaskId(2)));
        assert!(!disks.wipe(TaskId(2)));
    }
}
