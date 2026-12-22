//! The topology of one seed: which tasks run, and in which process.
//!
//! Each seed draws its own topology (plan, "The simulation of one
//! journal"). A system puts its roles in groups of processes ([`Group`]):
//! moonpool gives each group its own machines, draws how many processes
//! each group has, and gives each group the faults it may take (its fault
//! engine, `GroupFaults`). The system under test draws its tasks
//! ([`Shape`]). The runner then draws how much the tasks of a group share
//! its processes ([`collocation`]): a degree from all the tasks piled in
//! one process to the tasks spread evenly, drawn from a normal spread
//! around the middle and with as much weight near each extreme. In each
//! group, each process gets one task first, in a drawn order that starts
//! with the roles that hold data ([`Shape::first`]): a fault on a process
//! with no task tests nothing. A process is idle only when its group has
//! more processes than tasks to place. The degree then gives how many of
//! the other tasks pile up on one process ([`piled`]); the rest go
//! round-robin over all of them. No topology is fixed by hand, and no test
//! names a seed.
//!
//! The topology is drawn once per seed, by the first process or workload
//! that asks, and kept in the state of the iteration. So every process sees
//! the same topology, and a process that reboots finds its tasks again.

use moonpool_sim::{GroupFaults, RandomProvider, SimContext, StateHandle};

use crate::event::JournalRef;

/// The group of the runner's processes, as moonpool names it, for a
/// system with one group ([`Group::all`]).
pub const GROUP: &str = "journal";

/// One group of processes: moonpool gives it machines of its own, and the
/// faults that [`Group::faults`] and the level allow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Group {
    /// The name of the group, as moonpool names it.
    pub name: &'static str,
    /// The roles whose tasks run in the group. Empty: every role that no
    /// other group takes.
    pub roles: &'static [&'static str],
    /// How many processes a seed may give the group: moonpool draws a
    /// count in this range.
    pub processes: std::ops::RangeInclusive<usize>,
    /// Who gives the rule of the group's faults (moonpool's fault engine).
    pub faults: GroupFaults,
    /// Each task of the group runs on a machine of its own. The system
    /// under test draws no more tasks of a spread group than the group has
    /// processes ([`Topology::processes_in`]). A shard keeps its copies on
    /// machines, so two copies of one journal on one machine are one copy
    /// for the fault engine, and one fault of that machine takes both.
    pub spread: bool,
}

impl Group {
    /// The one group of a system that puts every role in [`GROUP`], on
    /// `processes` processes: its tasks hold data, and they declare it
    /// (`shard!`).
    #[must_use]
    pub fn all(processes: std::ops::RangeInclusive<usize>) -> Self {
        Self {
            name: GROUP,
            roles: &[],
            processes,
            faults: GroupFaults::Dynamic,
            spread: false,
        }
    }

    /// Does the group run tasks of `role`, among `groups`?
    fn takes(&self, role: &str, groups: &[Group]) -> bool {
        if self.roles.is_empty() {
            !groups.iter().any(|group| group.roles.contains(&role))
        } else {
            self.roles.contains(&role)
        }
    }
}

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

/// The ports of two journals next to each other are this far apart
/// ([`Topology::of_journal`]): more than the tasks of any seed.
const JOURNAL_PORTS: u16 = 256;

/// How many journals one run may have: the ports of all of them stay below
/// the ports of the later nodes of a machine
/// (`crate::under_test`, 1,024 above those of the first ones).
pub const MOST_JOURNALS: u16 = 4;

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
    /// declares them for the system with `shard!`, with the rule "keep a
    /// majority". Empty for a system that declares its own shards: one
    /// whose holders change during a run.
    pub holders: Vec<TaskId>,
    /// The roles whose tasks take the processes first, one task each: the
    /// roles that hold data, so that a kill hits them as often as it can.
    /// Empty: every role is drawn alike.
    pub first: Vec<&'static str>,
}

/// Where the tasks of one group of a seed run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Placement {
    /// How many processes of the group the tasks use: each of them runs at
    /// least one task.
    pub used: usize,
    /// How many tasks, beyond one for each process, pile up on the first
    /// process of the group ([`piled`]).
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
    /// The IP of each process: the processes of each group, sorted, in the
    /// order of the groups.
    pub processes: Vec<String>,
    /// How the tasks of each group were placed, in the order of the
    /// groups.
    pub placement: Vec<Placement>,
    /// Every task, by id.
    pub tasks: Vec<Task>,
    /// The tasks that hold the data of the journal.
    pub holders: Vec<TaskId>,
}

impl Topology {
    /// The topology of this seed, drawn on the first call with `draw` for
    /// the tasks, in `groups`.
    ///
    /// # Panics
    ///
    /// When moonpool started no process of a group that a task needs: a
    /// bug of the runner.
    #[must_use]
    pub fn of(ctx: &SimContext, groups: &[Group], draw: impl FnOnce(&SimContext) -> Shape) -> Self {
        if let Some(topology) = ctx.state().get::<Topology>(TOPOLOGY) {
            return topology;
        }
        let processes: Vec<Vec<String>> = groups
            .iter()
            .map(|group| {
                let mut ips = ctx.topology().ips_in_group(group.name);
                ips.sort();
                ips
            })
            .collect();
        let topology = Self::place(groups, processes, draw(ctx), ctx.random());
        ctx.state().publish(TOPOLOGY, topology.clone());
        topology
    }

    /// How many processes moonpool started in the group `name` for this
    /// seed: a shape draws no more tasks of a spread group
    /// ([`Group::spread`]).
    #[must_use]
    pub fn processes_in(ctx: &SimContext, name: &str) -> usize {
        ctx.topology().ips_in_group(name).len()
    }

    /// The topology of this seed, when a process or the workload drew it.
    #[must_use]
    pub fn drawn(state: &StateHandle) -> Option<Self> {
        state.get::<Topology>(TOPOLOGY)
    }

    /// Places the tasks of `shape` on the processes of each group
    /// (`processes`, in the order of `groups`), at a degree of
    /// [`collocation`] drawn for the seed.
    fn place(
        groups: &[Group],
        processes: Vec<Vec<String>>,
        shape: Shape,
        random: &impl RandomProvider,
    ) -> Self {
        let degree = collocation(random);
        let mut process_of = vec![0; shape.roles.len()];
        let mut placement = Vec::new();
        let mut base = 0;
        for (group, ips) in groups.iter().zip(&processes) {
            let moving: Vec<u16> = (0u16..)
                .zip(&shape.roles)
                .filter(|(_, role)| group.takes(role, groups))
                .map(|(id, _)| id)
                .collect();
            if moving.is_empty() {
                placement.push(Placement { used: 0, piled: 0 });
                base += ips.len();
                continue;
            }
            assert!(
                !ips.is_empty(),
                "the seed has no process of group {:?}",
                group.name
            );
            assert!(
                !group.spread || moving.len() <= ips.len(),
                "the shape puts two tasks of the spread group {:?} on one process",
                group.name
            );
            let used = ips.len().min(moving.len());
            let piled = piled(degree, moving.len() - used);
            // A drawn order, so that the roles mix in each process, with
            // the roles of `Shape::first` ahead. The first `used` tasks give
            // each process one; the next `piled` go to the first of them;
            // the rest go round-robin over all of them.
            let mut order = moving;
            for at in (1..order.len()).rev() {
                order.swap(at, random.random_range(0..at + 1));
            }
            order.sort_by_key(|id| !shape.first.contains(&shape.roles[usize::from(*id)]));
            for (rank, id) in order.iter().enumerate() {
                let slot = if rank < used {
                    rank
                } else if rank < used + piled {
                    0
                } else {
                    (rank - used - piled) % used
                };
                process_of[usize::from(*id)] = base + slot;
            }
            placement.push(Placement { used, piled });
            base += ips.len();
        }
        let processes: Vec<String> = processes.into_iter().flatten().collect();
        let tasks = (0u16..)
            .zip(&shape.roles)
            .map(|(id, role)| {
                let process = process_of[usize::from(id)];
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
        }
    }

    /// The same tasks on the same processes, as `journal` runs them: each
    /// task listens on a port of its journal. The tasks of two journals so
    /// share their machines, their disks and their ids, and no socket.
    ///
    /// # Panics
    ///
    /// When the run has more than [`MOST_JOURNALS`] journals, or a seed
    /// more tasks than a journal has ports.
    #[must_use]
    pub fn of_journal(mut self, journal: JournalRef) -> Self {
        let index = journal
            .0
            .checked_sub(1)
            .and_then(|index| u16::try_from(index).ok())
            .filter(|index| *index < MOST_JOURNALS)
            .expect("the journals of a run count up from one, to a few");
        assert!(
            self.tasks.len() <= usize::from(JOURNAL_PORTS),
            "each task of a journal has a port of its own"
        );
        for task in &mut self.tasks {
            let ip = &self.processes[task.process];
            task.address = format!("{ip}:{}", PORT + index * JOURNAL_PORTS + task.id.0);
        }
        self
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

    fn shape() -> Shape {
        let mut roles = vec!["node"; 5];
        roles.extend(["spare"; 3]);
        roles.extend(["matchmaker"; 3]);
        Shape {
            roles,
            holders: Vec::new(),
            first: vec!["node", "spare"],
        }
    }

    fn groups() -> Vec<Group> {
        vec![
            Group {
                name: "nodes",
                roles: &["node", "spare"],
                processes: 1..=12,
                faults: GroupFaults::Dynamic,
                spread: false,
            },
            Group {
                name: "matchmakers",
                roles: &["matchmaker"],
                processes: 1..=4,
                faults: GroupFaults::Dynamic,
                spread: false,
            },
        ]
    }

    #[test]
    fn every_process_of_a_group_runs_a_task_and_the_degree_piles_the_rest() {
        let mut piles = BTreeSet::new();
        let groups = groups();
        for nodes in 1..=12 {
            for matchmakers in 1..=4 {
                let processes: Vec<Vec<String>> = vec![
                    (1..=nodes).map(|p| format!("10.0.1.{p}")).collect(),
                    (1..=matchmakers).map(|p| format!("10.0.2.{p}")).collect(),
                ];
                for topology in each_run(50, |random| {
                    Topology::place(&groups, processes.clone(), shape(), random)
                }) {
                    let mut base = 0;
                    for (group, ips) in groups.iter().zip(&processes) {
                        let tasks: Vec<&Task> = topology
                            .tasks
                            .iter()
                            .filter(|task| group.roles.contains(&task.role))
                            .collect();
                        let range = base..base + ips.len();
                        for task in &tasks {
                            assert!(range.contains(&task.process), "{topology:?}");
                            assert!(task.address.starts_with(&topology.processes[task.process]));
                        }
                        let at = groups.iter().position(|g| g == group).expect("a group");
                        let Placement { used, piled: heap } = topology.placement[at];
                        assert_eq!(used, ips.len().min(tasks.len()), "{topology:?}");
                        for process in range.clone() {
                            let runs = topology.tasks_in(process).next().is_some();
                            assert_eq!(runs, process < base + used, "{topology:?}");
                        }
                        let extra = tasks.len() - used;
                        let rest = extra - heap;
                        for process in base..base + used {
                            let count = topology.tasks_in(process).count();
                            let round = rest / used + usize::from(process - base < rest % used);
                            let pile = if process == base { heap } else { 0 };
                            assert_eq!(count, 1 + pile + round, "{topology:?}");
                        }
                        if extra > 1 {
                            let bucket = if heap == 0 {
                                0
                            } else if heap == extra {
                                2
                            } else {
                                1
                            };
                            piles.insert(bucket);
                        }
                        base += ips.len();
                    }
                }
            }
        }
        // The placements reach all piled, none piled and a mix.
        for pile in 0..=2 {
            assert!(piles.contains(&pile), "never {pile}: {piles:?}");
        }
    }
}
