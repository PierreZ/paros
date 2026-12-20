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
//! ruined ([`Disks::ruin`]) from the strike on: it refuses at its next
//! load, so it is lost for good before it reads the damage.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use moonpool_sim::{
    SIM_FAULT_EVENT_NAME, SimContext, SimStorageProvider, SimulationLayerHandle, StateHandle,
    TraceEvent, TraceQuery,
};
use paros_consensus::Config;
use paros_journal_moonpool::storage::{JournalConfig, StoreKind, journal_id};
use paros_journal_moonpool::{MatchmakerStore, NodeStore};

use crate::topology::TaskId;

/// The key of the disks in the state of the iteration.
const DISKS: &str = "journal-sim disks";

/// The journal of every seed (`super::JOURNAL`), for the ids of the stores.
use super::JOURNAL;

/// What the program knows of the disk of one task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Disk {
    /// The stores of the node task are formatted, when its process had
    /// had `wipes` wipes ([`wipes`]).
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

/// What the program knows of the disks of the tasks of one iteration: the
/// state of each disk, and the nodes whose disk the record rot ruined
/// before their store read the damage ([`Disks::ruin`]).
#[derive(Clone, Default)]
pub struct Disks(
    Arc<Mutex<BTreeMap<TaskId, Disk>>>,
    Arc<Mutex<BTreeSet<TaskId>>>,
);

/// The store of a node on the simulated disk.
pub type NodeDisk = NodeStore<SimStorageProvider>;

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

fn matchmaker_dir(task: TaskId) -> String {
    format!("journal/{MATCHMAKER_PREFIX}{}", task.0)
}

/// The first part of the name of the directory of a matchmaker store.
const MATCHMAKER_PREFIX: &str = "matchmaker-";

/// How many times moonpool wiped the disk of the process at `ip` so far:
/// its crashes that deleted every file of the process, from the faults of
/// the timeline.
#[must_use]
pub fn wipes(ctx: &SimContext, ip: &str) -> usize {
    wipes_in(ctx.observability(), ip)
}

/// How many wipes of the process at `ip` the timeline of `obs` holds.
fn wipes_in(obs: &SimulationLayerHandle, ip: &str) -> usize {
    obs.snapshot(SIM_FAULT_EVENT_NAME)
        .iter()
        .filter(|event| {
            event.str("kind") == Some("process_force_kill")
                && event.str("ip") == Some(ip)
                && event.str("cause") == Some("crash_and_wipe")
        })
        .count()
}

/// How many times the disk of the process at `ip` failed so far: each
/// failure parks every later call of the process until it reboots onto a
/// replacement disk, from the faults of the timeline.
#[must_use]
pub fn failures(ctx: &SimContext, ip: &str) -> usize {
    faults_of(ctx, ip, |event| {
        event.str("kind") == Some("storage_disk_failure")
    })
}

/// How many writes of the process at `ip` found its disk full so far
/// (`ENOSPC`), from the faults of the timeline.
#[must_use]
pub fn full_writes(ctx: &SimContext, ip: &str) -> usize {
    faults_of(ctx, ip, |event| {
        event.str("kind") == Some("storage_write_fault") && event.str("write_kind") == Some("full")
    })
}

/// How many faults of the timeline on the process at `ip` match `kind`.
fn faults_of(ctx: &SimContext, ip: &str, kind: impl Fn(&TraceEvent) -> bool) -> usize {
    ctx.observability()
        .snapshot(SIM_FAULT_EVENT_NAME)
        .iter()
        .filter(|event| event.str("ip") == Some(ip) && kind(event))
        .count()
}

/// Runs a format of a store within the time limit of a storage call of the
/// journal (`Tunables::storage_timeout`): a format on a hung disk fails as
/// a failure of the device, and the process crashes and restarts, as a task
/// whose storage call takes too long does.
async fn within(
    ctx: &SimContext,
    format: impl Future<Output = io::Result<()>> + Send,
) -> io::Result<()> {
    let limit = paros_journal::config::Tunables::DEFAULT.storage_timeout;
    moonpool_sim::TimeProvider::timeout(ctx.time(), limit, format)
        .await
        .unwrap_or_else(|_| {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("a format took more than {limit:?}"),
            ))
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
        let provider = ctx.storage().clone();
        let node = journal_id(JOURNAL, StoreKind::Node, u64::from(task.0));
        Ok(NodeStore::new(
            provider,
            &node_dir(task),
            node,
            store_config(),
        ))
    }

    async fn format_node(&self, ctx: &SimContext, task: TaskId, node: Config) -> io::Result<()> {
        let provider = ctx.storage().clone();
        let at = u64::from(task.0);
        within(
            ctx,
            NodeStore::format(
                provider,
                &node_dir(task),
                journal_id(JOURNAL, StoreKind::Node, at),
                store_config(),
                node,
            ),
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
    /// ruined (the damage may not have reached its next load yet)?
    #[must_use]
    pub fn gone(&self, ctx: &SimContext, task: TaskId, ip: &str) -> bool {
        self.blank(task) || self.damaged(task) || self.ruined(task) || self.wiped(ctx, task, ip)
    }

    /// Records that the record rot damaged every location of one record of
    /// node `task`. The node has not read the damage yet: it refuses on it
    /// at its next load and loses its state ([`Disks::damage`]). Until then
    /// the node still runs and answers, but its disk is gone for good, so
    /// [`Disks::gone`] counts it: an operator that books it would move the
    /// journal onto a copy that the fault engine already counts as lost.
    pub fn ruin(&self, task: TaskId) {
        self.1
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(task);
    }

    /// Did the record rot ruin the disk of node `task` ([`Disks::ruin`])?
    #[must_use]
    pub fn ruined(&self, task: TaskId) -> bool {
        self.1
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
        let provider = ctx.storage().clone();
        let id = journal_id(JOURNAL, StoreKind::Matchmaker, u64::from(task.0));
        // A blank or damaged store is never formatted again: it holds no
        // identity mark, and its matchmaker never serves under its id
        // again (#1766 (matchmaker failure: one owner), rule 1).
        if self.lock().get(&task).is_none() {
            let wipes = wipes(ctx, ctx.my_ip());
            within(
                ctx,
                MatchmakerStore::format(
                    provider.clone(),
                    &matchmaker_dir(task),
                    id,
                    store_config(),
                ),
            )
            .await?;
            self.lock().insert(task, Disk::Matchmaker { wipes });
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
    use moonpool_sim::{ProcessKillKind, SimFaultEvent, SimulationLayer};

    use super::{Disk, Disks, wipes_in};
    use crate::topology::TaskId;

    /// The wipes are read from the faults that moonpool records, in the
    /// words moonpool writes them: a crash is no wipe, and a wipe of
    /// another process is not this one's.
    #[test]
    fn a_wipe_is_read_from_the_timeline() {
        let (obs, _guard) = SimulationLayer::new().install();
        let kill = |ip: &str, cause| SimFaultEvent::ProcessForceKill {
            ip: ip.to_owned(),
            cause,
        };
        obs.record_sim_fault(1, &kill("10.0.1.1", ProcessKillKind::Crash));
        assert_eq!(wipes_in(&obs, "10.0.1.1"), 0, "a crash is no wipe");
        obs.record_sim_fault(2, &kill("10.0.1.1", ProcessKillKind::CrashAndWipe));
        obs.record_sim_fault(3, &kill("10.0.1.2", ProcessKillKind::CrashAndWipe));
        obs.record_sim_fault(4, &kill("10.0.1.1", ProcessKillKind::CrashAndWipe));
        assert_eq!(wipes_in(&obs, "10.0.1.1"), 2);
        assert_eq!(wipes_in(&obs, "10.0.1.2"), 1);
    }

    #[test]
    fn a_wipe_counts_once() {
        let disks = Disks::default();
        disks.lock().insert(TaskId(2), Disk::Formatted { wipes: 0 });
        assert!(
            disks.wipe(TaskId(2)),
            "a wipe of a formatted disk is a loss"
        );
        assert!(disks.blank(TaskId(2)));
        assert!(!disks.wipe(TaskId(2)), "a blank disk is lost once");
    }

    #[test]
    fn a_ruined_disk_is_lost_before_its_node_reads_it() {
        let disks = Disks::default();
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
