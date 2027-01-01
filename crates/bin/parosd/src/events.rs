//! What a machine says in its log: one line for each fact, with names and
//! addresses. The machine calls these functions, and the program prints the
//! lines (`src/main.rs`).

use moonpool_health::Health;
use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;

use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::{Booking, Cell, MachineId, Manifest, Move, Task};
use paros_journal::config::Role;

/// Why a task ended while its machine goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ended {
    /// Its journal replaced it: a node retired, or a journal controller released a
    /// matchmaker.
    Retired,
    /// It is a node or a matchmaker that retired, and the cell withdrew it. The machine
    /// deletes its store.
    Withdrawn,
    /// Another machine has its place. When this machine has it under a new
    /// generation, the task starts again.
    Moved,
    /// Its store is gone.
    Lost,
    /// Its store is damaged, and the machine deleted what was left.
    Damaged,
    /// Its store is lost, or `damaged`, and it runs again with an empty one.
    StartsEmpty { damaged: bool },
    /// It is a replica, and another machine has its place. That one holds as much as
    /// the store here, or this store is `lost`. The machine deletes what is left of it.
    Left { lost: bool },
}

impl fmt::Display for Ended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Retired => "the journal replaced it",
            Self::Withdrawn => "the cell took it out of the journal",
            Self::Moved => "the cell gave it a new place",
            Self::Lost => "its store is lost",
            Self::Damaged => "its store is damaged",
            Self::StartsEmpty { damaged: false } => {
                "it lost its store, and starts again with an empty one"
            }
            Self::StartsEmpty { damaged: true } => {
                "its store is damaged, and it starts again with an empty one"
            }
            Self::Left { lost: false } => {
                "another machine has its place and holds as much, so its old store is deleted"
            }
            Self::Left { lost: true } => "another machine has its place, and its old store is lost",
        })
    }
}

/// The name of the journal of `task`. The disk of a machine keeps no name, so
/// a machine that did not read the control journal yet knows only the two
/// journals of the cell.
pub(crate) fn journal(manifest: &Manifest, cell: Option<&Cell>, task: Task) -> Option<String> {
    let is = |booking: &Booking| booking.tenant == task.tenant && booking.journal == task.journal;
    if let Some(plan) = manifest.plan() {
        if is(plan.control()) {
            return Some("the control journal".to_owned());
        }
        if is(plan.election()) {
            return Some("the election journal".to_owned());
        }
    }
    named(cell?, is)
}

/// The name of the journal that `cell` books as `is` says.
fn named(cell: &Cell, is: impl Fn(&Booking) -> bool) -> Option<String> {
    if is(cell.control()) {
        return Some("the control journal".to_owned());
    }
    if is(cell.election()) {
        return Some("the election journal".to_owned());
    }
    cell.tenants().iter().find_map(|(tenant, held)| {
        let (_, name, _) = held.journals().find(|(_, _, entry)| is(&entry.booking))?;
        Some(format!("{tenant}/{name}"))
    })
}

/// The machine starts `tasks`. A `lost` one only answers that the store of an
/// earlier machine at this address is lost. It gives back the tasks of the
/// journals that have no name yet: call it again with them after the next read
/// of the control journal.
pub(crate) fn starts(
    manifest: &Manifest,
    cell: Option<&Cell>,
    tasks: impl IntoIterator<Item = Task>,
    lost: bool,
) -> Vec<Task> {
    let mut roles: BTreeMap<String, BTreeMap<&str, usize>> = BTreeMap::new();
    let mut unnamed = Vec::new();
    for task in tasks {
        let Some(name) = journal(manifest, cell, task) else {
            unnamed.push(task);
            continue;
        };
        let of = roles.entry(name).or_default();
        *of.entry(task.role.name()).or_default() += 1;
    }
    for (name, roles) in roles {
        let roles = roles.into_iter().map(|(role, count)| match count {
            1 => role.to_owned(),
            count => format!("{count} {role}s"),
        });
        let roles = roles.collect::<Vec<_>>().join(", ");
        if lost {
            tracing::info!("tells {name} that an earlier disk of this machine is lost: {roles}");
        } else {
            tracing::info!("runs for {name}: {roles}");
        }
    }
    unnamed
}

/// `task` ended.
pub(crate) fn ended(manifest: &Manifest, cell: Option<&Cell>, task: Task, why: Ended) {
    let name = journal(manifest, cell, task);
    let name = name.unwrap_or_else(|| "a journal whose name it did not read yet".to_owned());
    let role = task.role.name();
    match why {
        Ended::Retired | Ended::Withdrawn | Ended::Moved | Ended::Left { lost: false } => {
            tracing::info!("the {role} of {name} ended: {why}");
        }
        Ended::Lost | Ended::Damaged | Ended::StartsEmpty { .. } | Ended::Left { lost: true } => {
            tracing::warn!("the {role} of {name} ended: {why}");
        }
    }
}

/// This machine has a new id, and starts to ask for its place in the cell.
pub(crate) fn registers() {
    tracing::info!("asks the controller to take this new machine into the cell");
}

/// The controller took this new machine.
pub(crate) fn registered() {
    tracing::info!("this machine is in the cell now: new journals can use it");
}

/// This controller took the new machine at `socket`.
pub(crate) fn took(socket: SocketAddr) {
    tracing::info!("the new machine at {socket} is in the cell now");
}

/// This controller gave the places of the lost machines in `journals` journals
/// to the machines that replaced them.
pub(crate) fn seated(journals: usize) {
    match journals {
        0 => {}
        1 => tracing::info!("the new machines take the places of the lost ones in 1 journal"),
        _ => tracing::info!(
            "the new machines take the places of the lost ones in {journals} journals"
        ),
    }
}

/// Why the controller moves tasks.
#[derive(Clone, Copy)]
pub(crate) enum Why {
    /// Their machine is silent.
    Silent,
    /// Their machine carries more than others.
    Uneven,
}

/// The name of `journal` of `cell`, for a person.
pub(crate) fn journal_name(cell: &Cell, journal: JournalId) -> String {
    let name = named(cell, |booking| booking.journal == journal);
    name.unwrap_or_else(|| "a journal with no name".to_owned())
}

/// This controller gave the tasks `roles` of the journal of `one` to other machines, because
/// of `why`.
pub(crate) fn moved(cell: &Cell, why: Why, one: &Move, roles: &[&str]) {
    let at = |on: MachineId| cell.machines().get(&on).map(|one| one.socket);
    let from = at(one.from).map_or_else(String::new, |at| format!(" at {at}"));
    let name = journal_name(cell, one.journal);
    let roles = roles.join(", ");
    match why {
        Why::Silent => tracing::info!(
            "the machine{from} is silent: other machines run its tasks for {name}: {roles}"
        ),
        Why::Uneven => {
            let to = one.places.values().copied();
            let to = to.chain(one.controller.map(|(_, on)| on)).filter_map(at);
            let to = to.map(|at| at.to_string()).collect::<Vec<_>>().join(", ");
            tracing::info!(
                "evens out the machines: the {roles} of {name} goes from the machine{from} to {to}"
            );
        }
    }
}

/// This controller took `role` of `journal` on the machine `on` out: another machine has its
/// seat, and no leader needs its votes any more.
pub(crate) fn withdrew(cell: &Cell, journal: JournalId, role: Role, on: MachineId) {
    let on = cell.machines().get(&on);
    let on = on.map_or_else(String::new, |one| format!(" at {}", one.socket));
    let name = journal_name(cell, journal);
    let kind = role.name();
    tracing::info!("the old {kind} of {name}{on} left the journal: the machine can take a new one");
}

/// This machine deletes the store of the node or the matchmaker `task`, which the cell
/// withdrew.
pub(crate) fn deletes(manifest: &Manifest, cell: Option<&Cell>, task: Task) {
    let name = journal(manifest, cell, task);
    let name = name.unwrap_or_else(|| "a journal whose name it did not read yet".to_owned());
    let why = match task.role {
        Role::Matchmaker(_) => "no matchmaker set needs it",
        _ => "no leader needs it",
    };
    tracing::info!(
        "the old store of the {} of {name} goes: {why}",
        task.role.name()
    );
}

/// This controller truncated the control journal to its last checkpoint, at
/// `first`.
pub(crate) fn truncated(first: Seq) {
    tracing::info!(
        "the control journal starts at its checkpoint now: record {}",
        first.0
    );
}

/// Says that this machine is the controller of the cell, and when it stops
/// being it: the value goes away with the reign, and gives back what it `counts`.
pub(crate) struct Office<H> {
    _counts: H,
    /// What the balance of the cell does: only the controller in office speaks for the cell.
    balance: Health,
}

impl<H> Office<H> {
    pub(crate) fn take(counts: H, balance: Health) -> Self {
        tracing::info!("this machine is now the controller of the cell");
        Self {
            _counts: counts,
            balance,
        }
    }

    /// The part `cell balancer` of the health of the machine, while it is in office.
    pub(crate) fn balance(&self) -> &Health {
        &self.balance
    }
}

impl<H> Drop for Office<H> {
    fn drop(&mut self) {
        tracing::info!("this machine is no longer the controller of the cell");
    }
}
