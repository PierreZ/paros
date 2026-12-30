//! The judges of the shape of a journal: where a cell books its nodes, and
//! whether the replicas and the tasks that keep nothing on disk run again.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_control::cell::{Booking, Cell, Description, MachineId, Task};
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

/// Whether a task of `role` gets another machine when its own one is gone. A replica
/// has a store, and the new one learns the log again.
#[must_use]
pub fn moves(role: Role) -> bool {
    diskless(role) || matches!(role, Role::Replica(_))
}

/// Each task of `booking`, with the machine that carries it now. A new machine
/// takes the seat of a lost one under the same index, and the booking names both
/// ([`Booking::places`]). A node or a matchmaker gets a new id instead.
pub fn now(booking: &Booking) -> impl Iterator<Item = (Role, MachineId)> + '_ {
    let newest: BTreeMap<Role, MachineId> = booking.tasks().collect();
    newest.into_iter()
}

/// Whether `journal` gives the task `role` to the machine at `at` now.
#[must_use]
pub fn is_on(journal: &Description, role: Role, at: SocketAddr) -> bool {
    let mut tasks = now(journal.booking());
    tasks.any(|(one, on)| one == role && journal.machines()[&on] == at)
}

/// Whether `journal` gives the task `role` to the machine at `at`, now or before.
#[must_use]
pub fn was_on(journal: &Description, role: Role, at: SocketAddr) -> bool {
    let mut tasks = journal.booking().tasks();
    tasks.any(|(one, on)| one == role && journal.machines()[&on] == at)
}

/// [`shared`], for the tasks of `booking` whose machine is in service. A lost
/// machine and the one that replaced it have one address.
#[must_use]
pub fn crowded(cell: &Cell, booking: &Booking) -> Option<String> {
    let mut config = cell.describe(booking).config();
    let lost = booking.tasks();
    for (role, _) in lost.filter(|(_, on)| !cell.machines()[on].in_service) {
        match role {
            Role::Node(id) => drop(config.nodes.remove(&id)),
            Role::Matchmaker(id) => drop(config.matchmakers.remove(&id)),
            Role::Controller(id) => drop(config.controllers.remove(&id)),
            // The one that replaced it runs the same task.
            Role::ProxyLeader(_) | Role::Batcher(_) | Role::Unbatcher(_) | Role::Replica(_) => {}
        }
    }
    shared(&config)
}

/// Why the tasks of one role of `config`, the spares included, are not each
/// at their own address. The loss of one machine must take one acceptor at
/// most, and one task of each other role.
fn shared(config: &JournalConfig) -> Option<String> {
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
/// on an id. A machine with another id has no seat for it: [`crate::seats`]
/// judges what it runs.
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
    let tasks = tasks.filter(move |(task, _)| moves(task.role));
    tasks.filter_map(move |(task, on)| {
        let (id, runs) = now(cell.machines()[&on].socket, &task)?;
        (id == on && !runs).then_some(task)
    })
}

#[cfg(test)]
mod tests {
    use paros_consensus::journal::{JournalId, Seq};
    use paros_control::cell::{CellId, CellIds, Plan, TenantId, UniverseId, WriteLimits};
    use paros_replicated_state_machine::StateMachine;

    use super::*;

    fn socket(n: u64) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, u8::try_from(n).expect("small")], 4500))
    }

    fn cell() -> Cell {
        let ids = CellIds {
            universe: UniverseId(0x0A11),
            cell: CellId(0xCE),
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

    /// A new machine takes the address of the lost one, and its seats.
    #[test]
    fn a_lost_machine_and_the_new_one_are_no_crowd() {
        let mut cell = cell();
        let command = cell.join(MachineId(9), socket(1)).expect("a new id");
        cell.apply(Seq(0), command.expect("a record"))
            .expect("in service");
        let missing = cell.missing();
        let control = missing.first().expect("the control journal misses seats");
        let command = cell.seat(control);
        cell.apply(Seq(0), command).expect("seated");
        // By the addresses alone, two nodes are on one machine.
        let config = cell.describe(cell.control()).config();
        assert_eq!(crowded(&cell, cell.control()), None, "{config:?}");
        // The new machine carries each task with an index of the lost one.
        let index = |role| !matches!(role, Role::Node(_) | Role::Matchmaker(_));
        let index = |role| index(role) && !matches!(role, Role::Controller(_));
        let on = |n| {
            let tasks = now(cell.control()).filter(move |(role, on)| index(*role) && *on == n);
            tasks.count()
        };
        assert_eq!(on(MachineId(1)), 0);
        assert!(on(MachineId(9)) > 0);
    }

    /// The judge of a settled journal hears of no task of the write path in a cell (rule 8 of
    /// `journal_sim::judge::settle`): [`stopped`] finds each one that is down.
    #[test]
    fn each_task_of_the_write_path_that_does_not_run_is_red() {
        let cell = cell();
        let roles: BTreeSet<Role> = (cell.bookings())
            .flat_map(|booking| booking.tasks().map(|(role, _)| role))
            .collect();
        let mut kinds = BTreeSet::new();
        for down in roles {
            kinds.insert(match down {
                Role::Batcher(_) => "batcher",
                Role::Unbatcher(_) => "unbatcher",
                Role::ProxyLeader(_) => "proxy leader",
                Role::Replica(_) => "replica",
                _ => continue,
            });
            let runs = |at: SocketAddr, task: &Task| {
                let mut on = cell.machines().iter();
                let id = *on.find(|(_, machine)| machine.socket == at)?.0;
                Some((id, task.role != down))
            };
            let red: Vec<Role> = stopped(&cell, runs).map(|task| task.role).collect();
            assert!(!red.is_empty(), "{down:?}");
            assert!(red.iter().all(|role| *role == down), "{red:?}");
        }
        assert_eq!(kinds.len(), 4);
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
