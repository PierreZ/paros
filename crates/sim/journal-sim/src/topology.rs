//! The topology of one seed: which tasks run, and in which process.
//!
//! Each seed draws its own topology (plan, "The simulation of one
//! journal"). moonpool draws how many processes the seed has
//! ([`PROCESSES`], or the range of the system). The system under test draws its tasks ([`Shape`]). The
//! runner then draws how much the tasks share processes ([`collocation`]):
//! a degree from all the tasks piled in one process to the tasks spread
//! evenly, drawn from a normal spread around the middle and with as much
//! weight near each extreme. Each process gets one task first, in a drawn
//! order that starts with the roles that hold data ([`Shape::first`]):
//! moonpool draws the victim of a kill or a wipe among all the processes,
//! and a fault on a process with no task tests nothing. A process is idle
//! only when the seed has more processes than tasks to place. The degree
//! then gives how many of the other tasks pile up on one process
//! ([`piled`]); the rest go round-robin over all of them. A shape that keeps some roles apart ([`Shape::kept`]) puts those
//! roles in the first process, and the degree places the others on the
//! rest. No topology is fixed by hand, and no test names a seed.
//!
//! The topology is drawn once per seed, by the first process or workload
//! that asks, and kept in the state of the iteration. So every process sees
//! the same topology, and a process that reboots finds its tasks again.

use moonpool_sim::{RandomProvider, SimContext, StateHandle};

/// The group of the runner's processes, as moonpool names it.
pub const GROUP: &str = "journal";

/// How many processes a seed may have: moonpool draws a count in this range.
/// A shape of the journal has at least six tasks (three nodes and three
/// matchmakers), so at most two of its processes stay idle, and each task
/// of a small shape can still run alone. A system with fewer tasks gives
/// its own range ([`crate::runner::Tasks::process_count`]).
pub const PROCESSES: std::ops::RangeInclusive<usize> = 1..=8;

/// The spread of the normal draws of [`collocation`]: around the middle,
/// and from each extreme.
const MIDDLE_SPREAD: f64 = 0.2;
const EDGE_SPREAD: f64 = 0.1;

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
    /// process ([`Placement::split`]). Empty: the runner draws the
    /// placement.
    pub kept: Vec<&'static str>,
    /// The roles whose tasks take the processes first, one task each: the
    /// roles that hold data, so that a kill hits them as often as it can.
    /// Empty: every role is drawn alike.
    pub first: Vec<&'static str>,
}

/// Where the tasks of a seed run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Placement {
    /// The tasks of the kept roles ([`Shape::kept`]) run in the first
    /// process, and the other tasks on the other processes.
    pub split: bool,
    /// How many processes the tasks that are not kept use: each of them
    /// runs at least one such task.
    pub used: usize,
    /// How many tasks, beyond one for each process, pile up on the first
    /// process that the tasks that are not kept use ([`piled`]).
    pub piled: usize,
}

/// Draws how much the tasks of a seed share processes: `0.0` piles every
/// task it can on one process, `1.0` spreads the tasks evenly. A third of the seeds
/// draw from a normal spread around the middle, a third near all together
/// and a third near all apart, so that both extremes come as often as the
/// mix between them.
pub fn collocation(random: &impl RandomProvider) -> f64 {
    let normal = || {
        // Irwin-Hall: twelve uniforms less six is close to the standard
        // normal law, with only `+`, so a seed draws the same degree on
        // every platform (`ln` and `cos` come from the platform's libm).
        (0..12).map(|_| random.random::<f64>()).sum::<f64>() - 6.0
    };
    let degree = match random.random_range(0..3u8) {
        0 => (normal() * EDGE_SPREAD).abs(),
        1 => 1.0 - (normal() * EDGE_SPREAD).abs(),
        _ => 0.5 + normal() * MIDDLE_SPREAD,
    };
    degree.clamp(0.0, 1.0)
}

/// How many of `extra` tasks (the tasks beyond one for each process) pile
/// up on one process at the degree `degree` of [`collocation`]: all of them
/// at `0.0`, none at `1.0`.
#[must_use]
pub fn piled(degree: f64, extra: usize) -> usize {
    // `extra` is at most a few tens of tasks: the cast to f64 and back is
    // exact, and the degree in 0..=1 keeps the product in 0..=extra.
    #[expect(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a count of at most a few tens of tasks, rounded from a degree in 0..=1"
    )]
    let piled = ((1.0 - degree) * extra as f64).round() as usize;
    piled.min(extra)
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

    /// Places the tasks of `shape` on `processes`, at a degree of
    /// [`collocation`] drawn for the seed.
    fn place(processes: Vec<String>, shape: Shape, random: &impl RandomProvider) -> Self {
        let count = processes.len();
        let split = !shape.kept.is_empty() && count > 1;
        let moving: Vec<u16> = (0u16..)
            .zip(&shape.roles)
            .filter(|(_, role)| !split || !shape.kept.contains(role))
            .map(|(id, _)| id)
            .collect();
        let first = usize::from(split);
        let used = (count - first).min(moving.len()).max(1);
        let piled = piled(collocation(random), moving.len().saturating_sub(used));
        // A drawn order, so that the roles mix in each process, with the
        // roles of `Shape::first` ahead. The first `used` tasks give each
        // process one; the next `piled` go to the first of them; the rest
        // go round-robin over all of them.
        let mut order = moving.clone();
        for at in (1..order.len()).rev() {
            order.swap(at, random.random_range(0..at + 1));
        }
        order.sort_by_key(|id| !shape.first.contains(&shape.roles[usize::from(*id)]));
        let slot = |rank: usize| {
            if rank < used {
                rank
            } else if rank < used + piled {
                0
            } else {
                (rank - used - piled) % used
            }
        };
        let tasks = (0u16..)
            .zip(&shape.roles)
            .map(|(id, role)| {
                let process = match order.iter().position(|moved| *moved == id) {
                    Some(rank) => first + slot(rank),
                    None => 0,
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
            placement: Placement { split, used, piled },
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use moonpool_sim::{SimRandomProvider, reset_sim_rng, set_sim_seed};

    use super::*;

    /// Runs `draw` on the random values of each of `runs` seeds in a row.
    fn each_run<T>(runs: u64, mut draw: impl FnMut(&SimRandomProvider) -> T) -> Vec<T> {
        let out = (0..runs)
            .map(|run| {
                set_sim_seed(run);
                draw(&SimRandomProvider::new())
            })
            .collect();
        reset_sim_rng();
        out
    }

    #[test]
    fn the_degree_piles_every_extra_task_or_none() {
        assert_eq!(piled(0.0, 7), 7);
        assert_eq!(piled(1.0, 7), 0);
        assert_eq!(piled(0.5, 8), 4);
        assert_eq!(piled(0.25, 4), 3);
        assert_eq!(piled(0.0, 0), 0, "no task beyond one for each process");
    }

    #[test]
    fn the_degrees_reach_both_extremes_and_the_middle() {
        let degrees = each_run(3000, collocation);
        assert!(degrees.iter().all(|d| (0.0..=1.0).contains(d)));
        let share = |range: std::ops::Range<f64>| {
            let hits = degrees.iter().filter(|d| range.contains(d)).count();
            hits * 100 / degrees.len()
        };
        // A third of the draws near each extreme, two thirds of them
        // within one spread of it: about 23% of all draws.
        assert!(
            share(0.0..0.1) >= 20,
            "all together is rare: {}%",
            share(0.0..0.1)
        );
        assert!(
            share(0.9..1.01) >= 20,
            "all apart is rare: {}%",
            share(0.9..1.01)
        );
        assert!(
            share(0.3..0.7) >= 20,
            "the middle is rare: {}%",
            share(0.3..0.7)
        );
    }

    fn shape(kept: Vec<&'static str>) -> Shape {
        let mut roles = vec!["node"; 5];
        roles.extend(["spare"; 3]);
        roles.extend(["matchmaker"; 3]);
        Shape {
            roles,
            holders: Vec::new(),
            tolerates: 1,
            kept,
            first: vec!["node", "spare"],
        }
    }

    #[test]
    fn every_process_runs_a_task_and_the_degree_piles_the_rest() {
        let mut piles = BTreeSet::new();
        for count in 1..=12 {
            let processes: Vec<String> = (1..=count).map(|p| format!("10.0.1.{p}")).collect();
            for kept in [Vec::new(), vec!["matchmaker"]] {
                for topology in each_run(200, |random| {
                    Topology::place(processes.clone(), shape(kept.clone()), random)
                }) {
                    let split = topology.placement.split;
                    assert_eq!(split, !kept.is_empty() && count > 1);
                    let first = usize::from(split);
                    let moving: Vec<&Task> = topology
                        .tasks
                        .iter()
                        .filter(|task| !split || !kept.contains(&task.role))
                        .collect();
                    let used = topology.placement.used;
                    assert_eq!(used, (count - first).min(moving.len()), "{topology:?}");
                    for process in 0..count {
                        let runs = topology.tasks_in(process).next().is_some();
                        assert_eq!(
                            runs,
                            process < first + used,
                            "process {process} of {count}: {topology:?}"
                        );
                    }
                    for task in &topology.tasks {
                        if split && kept.contains(&task.role) {
                            assert_eq!(task.process, 0, "a kept role runs in the first process");
                        } else if split {
                            assert_ne!(
                                task.process, 0,
                                "a moving task leaves the kept roles alone"
                            );
                        }
                        assert!(task.address.starts_with(&topology.processes[task.process]));
                    }
                    // The roles that hold data take the processes first.
                    let data = moving
                        .iter()
                        .filter(|task| task.role != "matchmaker")
                        .count();
                    let with_data = (first..first + used)
                        .filter(|p| topology.tasks_in(*p).any(|task| task.role != "matchmaker"))
                        .count();
                    assert_eq!(with_data, used.min(data), "{topology:?}");
                    let extra = moving.len() - used;
                    let heap = topology.placement.piled;
                    let rest = extra - heap;
                    for process in first..first + used {
                        let tasks = topology
                            .tasks_in(process)
                            .filter(|task| !split || !kept.contains(&task.role))
                            .count();
                        let round = rest / used + usize::from(process - first < rest % used);
                        let pile = if process == first { heap } else { 0 };
                        assert_eq!(tasks, 1 + pile + round, "process {process}: {topology:?}");
                    }
                    if extra > 1 {
                        let bucket = if heap == 0 {
                            0
                        } else if heap == extra {
                            2
                        } else {
                            1
                        };
                        piles.insert((split, bucket));
                    }
                }
            }
        }
        // Each placement reaches all piled, none piled and a mix.
        for split in [false, true] {
            for pile in 0..=2 {
                assert!(
                    piles.contains(&(split, pile)),
                    "never {pile} for split {split}: {piles:?}"
                );
            }
        }
    }
}
