//! The topology of one seed: which tasks run, and in which process.
//!
//! Each seed draws its own topology (plan, "The simulation of one
//! journal"). moonpool draws how many processes the seed has
//! ([`PROCESSES`], or the range of the system). The system under test draws its tasks ([`Shape`]). The
//! runner then draws where each task runs: all tasks in one process, each
//! task alone as far as the processes go, or a random spread. A shape that
//! keeps some roles apart ([`Shape::kept`]) is always split instead: those
//! roles in the first process, the others on the rest. No topology is
//! fixed by hand, and no test names a seed.
//!
//! The topology is drawn once per seed, by the first process or workload
//! that asks, and kept in the state of the iteration. So every process sees
//! the same topology, and a process that reboots finds its tasks again.

use moonpool_sim::{RandomProvider, SimContext, StateHandle};

/// The group of the runner's processes, as moonpool names it.
pub const GROUP: &str = "journal";

/// How many processes a seed may have: moonpool draws a count in this range.
pub const PROCESSES: std::ops::RangeInclusive<usize> = 1..=5;

/// The first port of a task. Task `n` listens on `PORT + n` of its process.
const PORT: u16 = 4500;

/// The key of the topology in the state of the iteration.
const TOPOLOGY: &str = "journal-sim topology";

/// One task of the journal, named by its id in the topology.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId(pub u16);

/// The tasks that a system under test runs, as it draws them for one seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shape {
    /// The role of each task, by task id: the name of the consensus role.
    pub roles: Vec<&'static str>,
    /// The tasks that hold the data of the journal, when the runner
    /// declares them for the system with `shard!`. Empty for a system that
    /// declares its own shards: one whose holders change during a run.
    pub holders: Vec<TaskId>,
    /// How many holders the journal may lose at one time and still serve
    /// and keep its data. The runner reads it only with `holders`: a
    /// system that declares its own shards gives its tolerance in them.
    pub tolerates: usize,
    /// The roles that must never share a process with the other roles,
    /// for a seed whose faults can destroy the disk of a process: the
    /// roles that may not lose their disk run together in the first
    /// process ([`Placement::Split`]). Empty: the runner draws the
    /// placement.
    pub kept: Vec<&'static str>,
}

/// Where the tasks of a seed run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Placement {
    /// Every task in the first process.
    Together,
    /// Task `n` in process `n` modulo the count of processes.
    Apart,
    /// Each task in a process drawn at random.
    Spread,
    /// The tasks of the kept roles ([`Shape::kept`]) in the first process,
    /// and the other tasks apart on the other processes: the `k`-th of them
    /// in process `1 + k` modulo their count. With one process, every task
    /// in it.
    Split,
}

/// One task as the runner starts it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Task {
    /// Its id.
    pub id: TaskId,
    /// Its role.
    pub role: &'static str,
    /// The index of its process in [`Topology::processes`].
    pub process: usize,
    /// The address it listens on: `ip:port` of its process.
    pub address: String,
}

/// The topology of one seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Topology {
    /// The IP of each process, sorted.
    pub processes: Vec<String>,
    /// How the tasks were placed.
    pub placement: Placement,
    /// Every task, by id.
    pub tasks: Vec<Task>,
    /// The tasks that hold the data of the journal.
    pub holders: Vec<TaskId>,
    /// How many holders the journal may lose at one time.
    pub tolerates: usize,
}

impl Topology {
    /// The topology of this seed, drawn on the first call with `draw` for
    /// the tasks.
    ///
    /// # Panics
    ///
    /// When moonpool started no process of [`GROUP`]: a bug of the runner.
    #[must_use]
    pub fn of(ctx: &SimContext, draw: impl FnOnce(&SimContext) -> Shape) -> Self {
        if let Some(topology) = ctx.state().get::<Topology>(TOPOLOGY) {
            return topology;
        }
        let mut processes = ctx.topology().ips_in_group(GROUP);
        processes.sort();
        assert!(
            !processes.is_empty(),
            "the seed has no process of {GROUP:?}"
        );
        let topology = Self::place(processes, draw(ctx), ctx.random());
        ctx.state().publish(TOPOLOGY, topology.clone());
        topology
    }

    /// The topology of this seed, when a process or the workload drew it.
    #[must_use]
    pub fn drawn(state: &StateHandle) -> Option<Self> {
        state.get::<Topology>(TOPOLOGY)
    }

    /// Places the tasks of `shape` on `processes`.
    fn place(processes: Vec<String>, shape: Shape, random: &impl RandomProvider) -> Self {
        let placement = if shape.kept.is_empty() {
            match random.random_range(0..3u8) {
                0 => Placement::Together,
                1 => Placement::Apart,
                _ => Placement::Spread,
            }
        } else {
            Placement::Split
        };
        let count = processes.len();
        // The index of each task among the tasks that are not kept.
        let mut other = 0usize;
        let tasks = (0u16..)
            .zip(&shape.roles)
            .map(|(id, role)| {
                let process = match placement {
                    Placement::Together => 0,
                    Placement::Apart => usize::from(id) % count,
                    Placement::Spread => random.random_range(0..count),
                    Placement::Split if count == 1 || shape.kept.contains(role) => 0,
                    Placement::Split => {
                        other += 1;
                        1 + (other - 1) % (count - 1)
                    }
                };
                Task {
                    id: TaskId(id),
                    role,
                    process,
                    address: format!("{}:{}", processes[process], PORT + id),
                }
            })
            .collect();
        Self {
            processes,
            placement,
            tasks,
            holders: shape.holders,
            tolerates: shape.tolerates,
        }
    }

    /// The index of the process at `ip`.
    #[must_use]
    pub fn process_of(&self, ip: &str) -> Option<usize> {
        self.processes.iter().position(|process| process == ip)
    }

    /// The tasks that run in process `process`.
    pub fn tasks_in(&self, process: usize) -> impl Iterator<Item = &Task> {
        self.tasks
            .iter()
            .filter(move |task| task.process == process)
    }

    /// The task `id`.
    #[must_use]
    pub fn task(&self, id: TaskId) -> Option<&Task> {
        self.tasks.get(usize::from(id.0))
    }

    /// The addresses of the tasks that hold the data.
    #[must_use]
    pub fn holder_addresses(&self) -> Vec<String> {
        self.holders
            .iter()
            .filter_map(|id| self.task(*id))
            .map(|task| task.address.clone())
            .collect()
    }
}
