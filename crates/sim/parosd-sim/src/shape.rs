//! The judges of the shape of a journal: where a cell books its nodes, and
//! whether the replicas and the tasks that keep nothing on disk run again.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use paros_control::cell::{Booking, Cell, MachineId, Task};
use paros_journal::config::{Address, JournalConfig, Role};
use paros_journal_moonpool::address::host;

/// Whether a task of `role` keeps nothing on disk. No store and no other
/// judge says that its machine runs it.
#[must_use]
pub fn diskless(role: Role) -> bool {
    match role {
        Role::Node(_) | Role::Matchmaker(_) | Role::Replica(_) => false,
        Role::Controller(_) | Role::ProxyLeader(_) | Role::Batcher(_) | Role::Unbatcher(_) => true,
    }
}

/// Why the tasks of one role of `config`, the spares included, are not each
/// at their own address. The loss of one machine must take one acceptor at
/// most, and one task of each other role.
///
/// # Panics
///
/// When an address of `config` names no socket: a cell writes each one.
#[must_use]
pub fn shared(config: &JournalConfig) -> Option<String> {
    let roles: [(&str, Vec<&Address>); 7] = [
        ("nodes", config.nodes.values().collect()),
        ("matchmakers", config.matchmakers.values().collect()),
        ("controllers", config.controllers.values().collect()),
        ("replicas", config.replicas.iter().collect()),
        ("proxy leaders", config.proxy_leaders.iter().collect()),
        ("batchers", config.batchers.iter().collect()),
        ("unbatchers", config.unbatchers.iter().collect()),
    ];
    roles.into_iter().find_map(|(name, tasks)| {
        let sockets = tasks.iter().map(|at| {
            let socket: SocketAddr = host(at).parse().expect("an address of a machine");
            socket
        });
        let machines = sockets.collect::<BTreeSet<SocketAddr>>().len();
        let (count, id) = (tasks.len(), config.journal.0);
        (machines < count)
            .then(|| format!("shape: {count} {name} of {id:x} on {machines} machines"))
    })
}

/// Each diskless task and each replica of `cell` that must run and does not. `now` gives the id
/// of the machine at an address, and whether it runs a task. A task is booked
/// on an id, so a machine with another id does not run it.
pub fn stopped<'a>(
    cell: &'a Cell,
    now: impl Fn(SocketAddr, &Task) -> Option<(MachineId, bool)> + 'a,
) -> impl Iterator<Item = Task> + 'a {
    let tasks = cell.bookings().flat_map(|booking: &Booking| {
        let (tenant, journal) = (booking.tenant, booking.journal);
        booking.tasks().map(move |(role, on)| {
            let task = Task {
                tenant,
                journal,
                role,
            };
            (task, on)
        })
    });
    let again = |role| diskless(role) || matches!(role, Role::Replica(_));
    let tasks = tasks.filter(move |(task, _)| again(task.role));
    tasks.filter_map(move |(task, on)| {
        let (id, runs) = now(cell.machines()[&on].socket, &task)?;
        (id == on && !runs).then_some(task)
    })
}

#[cfg(test)]
mod tests {
    use paros_consensus::journal::JournalId;
    use paros_control::cell::{CellIds, Plan, TenantId, WriteLimits};

    use super::*;

    fn socket(n: u64) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, u8::try_from(n).expect("small")], 4500))
    }

    fn cell() -> Cell {
        let ids = CellIds {
            tenant: TenantId(1),
            control: JournalId(2),
            election: JournalId(3),
        };
        let machines = (1..=5).map(|n| (MachineId(n), socket(n)));
        Cell::formed(&Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan"))
    }

    #[test]
    fn two_tasks_of_one_role_on_one_machine_are_red() {
        let cell = cell();
        let mut config = cell.describe(cell.control()).config();
        assert_eq!(shared(&config), None);
        let member = config.nodes.values().next().expect("a member").clone();
        *config.nodes.values_mut().last().expect("a spare") = member;
        let why = shared(&config).expect("a red");
        assert!(why.starts_with("shape: 5 nodes"), "{why}");

        let mut config = cell.describe(cell.control()).config();
        config.proxy_leaders[1] = config.proxy_leaders[0].clone();
        let why = shared(&config).expect("a red");
        assert!(why.starts_with("shape: 3 proxy leaders"), "{why}");
    }

    #[test]
    fn a_task_that_starts_again_and_does_not_run_is_red() {
        let cell = cell();
        let booked = |n: u64| {
            let on = move |one: &Booking| {
                let (tenant, journal) = (one.tenant, one.journal);
                let mine = one.tasks().filter(move |(_, on)| *on == MachineId(n));
                let task = move |(role, _)| Task {
                    tenant,
                    journal,
                    role,
                };
                mine.map(task).collect::<Vec<_>>()
            };
            cell.bookings().flat_map(on).collect::<BTreeSet<Task>>()
        };
        let mut runs: Vec<_> = (1..=5).map(|n| (MachineId(n), booked(n))).collect();
        let red = |runs: &[(MachineId, BTreeSet<Task>)]| {
            let at = |at: SocketAddr, task: &Task| {
                let n = (1..=5).position(|n| socket(n) == at)?;
                Some((runs[n].0, runs[n].1.contains(task)))
            };
            stopped(&cell, at).collect::<Vec<_>>()
        };
        assert_eq!(red(&runs), []);
        let again: [fn(Role) -> bool; 2] = [diskless, |role| matches!(role, Role::Replica(_))];
        for again in again {
            let on = runs
                .iter()
                .position(|(_, on)| on.iter().any(|one| again(one.role)));
            let on = on.expect("a machine runs one");
            let whole = runs[on].clone();
            runs[on].1.retain(|task| !again(task.role));
            assert_eq!(red(&runs).len(), whole.1.len() - runs[on].1.len());
            // Another machine at the address: the tasks are booked on the lost one.
            runs[on].0 = MachineId(9);
            assert_eq!(red(&runs), []);
            runs[on] = whole;
        }
    }
}
