//! Which task of a cell goes to another machine so that the machines carry the same.
//!
//! A cell becomes uneven when a machine joins it, and when a machine that was silent
//! comes back: its helpers left it ([`replace`](super::replace)). A **helper** is a task
//! that keeps nothing on disk: a batcher, an unbatcher, a proxy leader or a controller of
//! a journal. A task with a **store** (a node, a matchmaker or a replica) does not move
//! alone: its journal goes to another [`Team`], so that the cell keeps few copysets.
//!
//! ```text
//! Snapshot -- Balancer::next --> Some(Move) -- Snapshot::after --> Snapshot -- next --> ... None
//! ```
//!
//! - A [`Balancer`] is a policy and nothing else. It reads a [`Snapshot`], which is only
//!   numbers, so a test describes a cell of any size with no data.
//! - The papers leave the policy open: Matchmaker Paxos lets a leader take any set of
//!   acceptors at any time, and the tasks of a helper role hold no state.
//! - [`EvenHelpers`] moves the helpers: the controller of the cell asks it for a record with
//!   [`Cell::balance`](super::Cell::balance). [`EvenStores`] moves the journals. Nothing
//!   calls it yet.

mod carry;
mod even;
mod of_cell;
mod stores;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use paros_consensus::journal::JournalId;
use paros_journal::config::Role;

use super::id::{MachineId, TenantId};
use super::shape::IndexSeat;

pub use super::team::Team;
pub use even::EvenHelpers;
pub use of_cell::Balance;
pub use stores::EvenStores;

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
    /// Whether each helper and each replica runs at its place, and the controllers of the
    /// journal have nothing to do. A journal that heals is not whole.
    pub whole: bool,
    /// The machines of its nodes now: the ones that vote, and the spares. A heal can put a
    /// replica or a matchmaker on another machine.
    pub team: Team,
    /// The team that it goes to, while a [`Move::Journal`] is not at its end.
    pub target: Option<Team>,
}

/// One step that makes a cell more even. Each machine of it answers: the tasks of a silent
/// machine move with [`Command::Replace`](super::Command::Replace).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Move {
    /// One helper goes from one machine to another: in a record, a
    /// [`Command::Balance`](super::Command::Balance).
    Task {
        /// The journal.
        journal: JournalKey,
        /// The task.
        role: Role,
        /// The machine that has the task.
        from: MachineId,
        /// The machine that gets it.
        to: MachineId,
    },
    /// The stores of a journal go to another team. A machine of both teams keeps its
    /// tasks, and the helpers of the journal stay where they are. The team can be the one
    /// that the journal has: then only its stores on machines outside the team move.
    Journal {
        /// The journal.
        journal: JournalKey,
        /// Its next team, or the one that it has.
        to: Team,
    },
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

/// The journals of one team.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Journals {
    count: usize,
    whole: BTreeSet<JournalKey>,
    /// The ones that are whole and have a store on a machine outside the team.
    strays: BTreeSet<JournalKey>,
}

/// What a balancer sees of a cell: plain numbers at one time.
///
/// It keeps the machines in the order of their helpers, and finds the helpers of a machine
/// and the journals of a team without a look at every journal, because a balancer asks
/// again for each move.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    now: Duration,
    machines: BTreeMap<MachineId, MachineLoad>,
    journals: BTreeMap<JournalKey, JournalLoad>,
    /// Made from `journals`.
    helpers: BTreeMap<MachineId, Helpers>,
    /// The machines that answer, by the count of their helpers.
    by_count: BTreeMap<usize, BTreeSet<MachineId>>,
    /// The count of the stores of each machine that has one. Made from `journals`.
    stores: BTreeMap<MachineId, usize>,
    /// The teams that carry a journal. Made from `journals`.
    teams: BTreeMap<Team, Journals>,
    /// The journals that have a target.
    targets: usize,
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
            stores: BTreeMap::new(),
            teams: BTreeMap::new(),
            targets: 0,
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
            for (_, on) in one.tasks.iter().filter(|(role, _)| !is_helper(*role)) {
                *cell.stores.entry(*on).or_default() += 1;
            }
            let journals = cell.teams.entry(one.team.clone()).or_default();
            journals.count += 1;
            if one.whole {
                journals.whole.insert(one.journal);
            }
            if one.whole && one.strays() {
                journals.strays.insert(one.journal);
            }
            cell.targets += usize::from(one.target.is_some());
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

    /// The cell after `one`: a [`Move::Journal`] is at its end.
    ///
    /// # Panics
    ///
    /// When the cell has no such journal, or the task is not on `from`. The snapshot that
    /// gave the move has them.
    pub fn after(&mut self, one: &Move) {
        match one {
            Move::Task {
                journal,
                role,
                from,
                to,
            } => self.after_task((*journal, *role), *from, *to),
            Move::Journal { journal, to } => self.after_journal(*journal, to),
        }
    }

    fn after_task(&mut self, task: (JournalKey, Role), from: MachineId, to: MachineId) {
        assert!(
            is_helper(task.1),
            "a task with a store moves with its journal"
        );
        let journal = self.journals.get_mut(&task.0);
        let mut tasks = journal.into_iter().flat_map(|one| &mut one.tasks);
        let place = tasks
            .find(|place| **place == (task.1, from))
            .expect("a move takes a task from the machine that has it");
        place.1 = to;
        let movable = self.recount(from, |helpers| {
            helpers.count -= 1;
            helpers.movable.remove(&task)
        });
        self.recount(to, |helpers| {
            helpers.count += 1;
            movable && helpers.movable.insert(task)
        });
    }

    /// The cell once each machine that answers is steady, and each journal is whole. A
    /// move that a balancer gives here and not in `self` waits for that. Its time is
    /// [`Duration::MAX`]: only [`Snapshot::steady`] reads the time, with a subtraction that
    /// saturates.
    #[must_use]
    pub fn settled(&self) -> Self {
        let journals = self.journals.values().cloned();
        let journals = journals.map(|one| JournalLoad { whole: true, ..one });
        Self::new(Duration::MAX, self.machines.clone(), journals)
    }

    /// Each task of the role `role` of `journal` keeps its place from now on.
    fn keeps(&mut self, journal: JournalKey, role: Role) {
        let tasks = self.journals.get(&journal).map(|one| &one.tasks);
        let same = tasks.into_iter().flatten();
        for (other, on) in same.filter(|(other, _)| other.name() == role.name()) {
            if let Some(helpers) = self.helpers.get_mut(on) {
                helpers.movable.remove(&(journal, *other));
            }
        }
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
