//! Which task of a cell goes to another machine so that the machines carry the same.
//!
//! A cell becomes uneven when a machine joins it, and when a machine that was silent
//! comes back: its helpers left it ([`replace`](super::replace)). A **helper** is a task
//! that keeps nothing on disk: a batcher, an unbatcher, a proxy leader or a controller of
//! a journal.
//!
//! ```text
//! Snapshot -- Balancer::next --> Some(Move) -- Snapshot::after --> Snapshot -- next --> ... None
//! ```
//!
//! - A [`Balancer`] is a policy and nothing else. It reads a [`Snapshot`], which is only
//!   numbers, so a test describes a cell of any size with no data.
//! - The papers leave the policy open: Matchmaker Paxos lets a leader take any set of
//!   acceptors at any time, and the tasks of a helper role hold no state.
//! - [`EvenHelpers`] is the first one. Nothing calls it yet.

mod even;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use paros_consensus::journal::JournalId;
use paros_journal::config::Role;

use super::id::{MachineId, TenantId};
use super::shape::IndexSeat;

pub use even::EvenHelpers;

/// The key of a journal in a cell.
pub type JournalKey = (TenantId, JournalId);

/// What a balancer needs to know about one machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MachineLoad {
    /// Since when the machine answers without a break, on the clock of
    /// [`Snapshot::new`]. `None`: it is silent.
    pub answers_since: Option<Duration>,
}

/// What a balancer needs to know about one journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalLoad {
    /// Its key.
    pub journal: JournalKey,
    /// Each task and its machine now. No machine has two tasks of one role.
    pub tasks: Vec<(Role, MachineId)>,
    /// Whether each task runs at its place. A journal that heals is not whole.
    pub whole: bool,
}

/// One task of one journal goes from one machine to another. Both answer: the tasks of
/// a silent machine move with [`Command::Replace`](super::Command::Replace).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Move {
    /// The journal.
    pub journal: JournalKey,
    /// The task.
    pub role: Role,
    /// The machine that has the task.
    pub from: MachineId,
    /// The machine that gets it.
    pub to: MachineId,
}

/// A policy that evens out a cell. It is pure: the same snapshot gives the same answer.
pub trait Balancer {
    /// The next move, or `None` when the cell is even enough.
    fn next(&self, cell: &Snapshot) -> Option<Move>;
}

/// The helpers of one machine.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Helpers {
    count: usize,
    /// The ones of the journals that are whole.
    movable: BTreeSet<(JournalKey, Role)>,
}

/// What a balancer sees of a cell: plain numbers at one time.
///
/// It keeps the machines in the order of their helpers, and finds the helpers of a machine
/// without a look at every journal, because a balancer asks again for each move.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    now: Duration,
    machines: BTreeMap<MachineId, MachineLoad>,
    journals: BTreeMap<JournalKey, JournalLoad>,
    /// Made from `journals`.
    helpers: BTreeMap<MachineId, Helpers>,
    /// The machines that answer, by the count of their helpers.
    by_count: BTreeMap<usize, BTreeSet<MachineId>>,
    /// How many machines and tasks the methods of the snapshot looked at.
    #[cfg(test)]
    looks: std::cell::Cell<usize>,
}

impl Snapshot {
    /// The cell at `now`. The time is data: a balancer reads no clock.
    #[must_use]
    pub fn new(
        now: Duration,
        machines: BTreeMap<MachineId, MachineLoad>,
        journals: impl IntoIterator<Item = JournalLoad>,
    ) -> Self {
        let journals = journals.into_iter().map(|one| (one.journal, one));
        let mut cell = Self {
            now,
            machines,
            journals: journals.collect(),
            helpers: BTreeMap::new(),
            by_count: BTreeMap::new(),
            #[cfg(test)]
            looks: std::cell::Cell::default(),
        };
        for one in cell.journals.values() {
            for (role, on) in one.tasks.iter().filter(|(role, _)| is_helper(*role)) {
                let helpers = cell.helpers.entry(*on).or_default();
                helpers.count += 1;
                if one.whole {
                    helpers.movable.insert((one.journal, *role));
                }
            }
        }
        let machines = cell.machines.iter();
        for (id, _) in machines.filter(|(_, load)| load.answers_since.is_some()) {
            let count = cell.helpers.get(id).map_or(0, |one| one.count);
            cell.by_count.entry(count).or_default().insert(*id);
        }
        cell
    }

    /// The machines that answer with the count of their helpers, the highest count first,
    /// then the lowest id. A helper of a journal that heals counts too.
    pub fn fullest_first(&self) -> impl Iterator<Item = (MachineId, usize)> + '_ {
        self.counted(self.by_count.iter().rev())
    }

    /// The same machines, the lowest count first, then the lowest id.
    pub fn emptiest_first(&self) -> impl Iterator<Item = (MachineId, usize)> + '_ {
        self.counted(self.by_count.iter())
    }

    fn counted<'a>(
        &'a self,
        counts: impl Iterator<Item = (&'a usize, &'a BTreeSet<MachineId>)> + 'a,
    ) -> impl Iterator<Item = (MachineId, usize)> + 'a {
        let counted = counts.flat_map(|(count, ids)| ids.iter().map(|id| (*id, *count)));
        counted.inspect(|_| self.looks_at_one())
    }

    /// Whether `machine` answers for `window` or longer, without a break.
    #[must_use]
    pub fn steady(&self, machine: MachineId, window: Duration) -> bool {
        let load = self.machines.get(&machine);
        let since = load.and_then(|load| load.answers_since);
        since.is_some_and(|since| self.now.saturating_sub(since) >= window)
    }

    /// The first helper of `from` that `to` can run, by the order of the journals, then
    /// of the roles: its journal is whole, and has no task of the same role on `to`.
    #[must_use]
    pub fn movable(&self, from: MachineId, to: MachineId) -> Option<(JournalKey, Role)> {
        let movable = self.helpers.get(&from)?.movable.iter();
        movable.copied().find(|(journal, role)| {
            // Whether `to` has a task of the same role.
            let mut tasks = self.journals[journal].tasks.iter();
            !tasks.any(|(other, on)| {
                self.looks_at_one();
                *on == to && other.name() == role.name()
            })
        })
    }

    /// The cell after `one`.
    ///
    /// # Panics
    ///
    /// When the task is not on `from`. The snapshot that gave the move has it there.
    pub fn after(&mut self, one: &Move) {
        let journal = self.journals.get_mut(&one.journal);
        let tasks = journal.map(|journal| &mut journal.tasks);
        let mut tasks = tasks.into_iter().flatten();
        let task = tasks
            .find(|task| **task == (one.role, one.from))
            .expect("a move takes a task from the machine that has it");
        task.1 = one.to;
        if !is_helper(one.role) {
            return;
        }
        let task = (one.journal, one.role);
        let movable = self.recount(one.from, |helpers| {
            helpers.count -= 1;
            helpers.movable.remove(&task)
        });
        self.recount(one.to, |helpers| {
            helpers.count += 1;
            movable && helpers.movable.insert(task)
        });
    }

    /// Does `change` to the helpers of `machine`, and puts the machine at its new count.
    fn recount(&mut self, machine: MachineId, change: impl FnOnce(&mut Helpers) -> bool) -> bool {
        let mut helpers = self.helpers.remove(&machine).unwrap_or_default();
        let before = helpers.count;
        let changed = change(&mut helpers);
        let now = helpers.count;
        if now > 0 {
            self.helpers.insert(machine, helpers);
        }
        if let Some(ids) = self.by_count.get_mut(&before)
            && ids.remove(&machine)
        {
            if ids.is_empty() {
                self.by_count.remove(&before);
            }
            self.by_count.entry(now).or_default().insert(machine);
        }
        changed
    }

    /// Counts one machine or one task.
    #[cfg_attr(not(test), expect(clippy::unused_self, reason = "only a test counts"))]
    fn looks_at_one(&self) {
        #[cfg(test)]
        self.looks.set(self.looks.get() + 1);
    }
}

/// Whether the task `role` keeps nothing on disk.
fn is_helper(role: Role) -> bool {
    match IndexSeat::of(role) {
        Some(seat) => seat.role.keeps_nothing(),
        None => matches!(role, Role::Controller(_)),
    }
}
