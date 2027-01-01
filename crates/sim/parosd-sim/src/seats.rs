//! The judge **seats**: a journal keeps its spares, however many machines lose
//! their disks.
//!
//! - A journal is born with every spare that the machines in service can give.
//!   A controller that just took over knows little of the machines, and must
//!   book them all the same.
//! - A journal is born with no member on a machine that lost its disk before the
//!   controller looked at the machines ([`crate::reigns::Reigns::books`]).
//! - A machine that lost its disk runs the proxy leaders, the batchers and the
//!   unbatchers that the machine before it had, with no controller of the cell. It asks for its place in
//!   the cell after it started them, so each of them ran before the control
//!   journal names the machine.
//! - After the faults stop, a journal has as many nodes, and as many matchmakers, on
//!   machines that run as at its birth, or one on each machine that runs when
//!   there are fewer ([`short`]). They can leave their first address.
//! - Each batcher, unbatcher, proxy leader and replica of a journal has its place on a machine
//!   in service then, and the journal has three controllers there. They can leave
//!   their first address. `Record::homeless` asks that these machines also run.
//!
//! The judge of the end ("the cell settles") looks at the members in force.
//!
//! The judge reads the state of the cell that the harness folds from the
//! records, and does not ask the rule of the controller (`Cell::missing`).

use std::collections::BTreeSet;

use paros_control::cell::{Booking, Cell, MachineId, Owner, Shape, Task};
use paros_journal::config::Role;

use crate::shape::diskless;

/// The count of the tasks that a machine ran with no seat.
pub const INHERITS: &str = "empty machine ran a task of the machine before it";

/// The count of the runs where a journal got a new spare in place of a node on a silent
/// machine: only a cell of more machines than a journal has nodes can give one.
pub const NEW_SPARE: &str = "journal got a new spare for a silent machine";

/// Why `booking`, a new one, has too few spares in `cell`.
#[must_use]
pub fn few_spares(cell: &Cell, booking: &Booking) -> Option<String> {
    let in_service = cell.machines().values().filter(|one| one.in_service);
    let in_service = in_service.count();
    let kinds = [
        (
            "nodes",
            &booking.nodes.members.len(),
            booking.nodes.spares.len(),
        ),
        (
            "matchmakers",
            &booking.matchmakers.members.len(),
            booking.matchmakers.spares.len(),
        ),
    ];
    kinds.into_iter().find_map(|(name, members, spares)| {
        let wanted = Shape::SPARES.min(in_service.saturating_sub(*members));
        let id = booking.journal.0;
        (spares != wanted).then(|| {
            format!("seats: {id:x} is born with {spares} spare {name}, and {wanted} can be")
        })
    })
}

/// A member of `booking` on one of the machines `lost`. A spare can be on a
/// machine that is silent, when no other one is left.
#[must_use]
pub fn member_on(booking: &Booking, lost: &BTreeSet<MachineId>) -> Option<String> {
    let nodes = booking.nodes.members.values().map(|on| ("node", *on));
    let matchmakers = booking.matchmakers.members.values();
    let mut members = nodes.chain(matchmakers.map(|on| ("matchmaker", *on)));
    let (kind, on) = members.find(|(_, on)| lost.contains(on))?;
    Some(format!("a {kind} on {:x}", on.0))
}

/// Each journal of `cell` with too few nodes or matchmakers on the machines that run,
/// as `runs` says: fewer than it had at its birth, and a machine that runs has none. A
/// node that lost only its store counts: its machine gets no other one.
#[must_use]
pub fn short(cell: &Cell, runs: impl Fn(MachineId) -> bool) -> Vec<String> {
    let up = cell.machines().keys().filter(|on| runs(**on)).count();
    let journals = cell.bookings().flat_map(|booking| {
        let nodes: BTreeSet<MachineId> = booking.nodes.all().map(|(_, on)| on).collect();
        let matchmakers: BTreeSet<_> = booking.matchmakers.all().map(|(_, on)| on).collect();
        let kinds = [
            ("nodes", booking.nodes.members.len(), nodes),
            (
                "matchmakers",
                booking.matchmakers.members.len(),
                matchmakers,
            ),
        ];
        let id = booking.journal.0;
        kinds.map(|(name, members, on)| {
            let on = on.into_iter().filter(|on| runs(*on)).count();
            let wanted = up.min(members + Shape::SPARES);
            (on < wanted)
                .then(|| format!("{id:x} has {on} {name} on machines that run, and {wanted} can"))
        })
    });
    journals.flatten().collect()
}

/// Each journal of `cell` without three controllers on machines in service, and each
/// place of its tasks with an index that no machine in service has.
#[must_use]
pub fn missed(cell: &Cell) -> Vec<String> {
    let mut missed = Vec::new();
    for booking in cell.bookings() {
        let id = booking.journal.0;
        let serves = |on: &MachineId| cell.machines()[on].in_service;
        // A controller on a lost machine stays in the booking, beside the new one.
        let controllers = booking.controllers.values().filter(|on| serves(on)).count();
        if controllers != Shape::CONTROLLERS {
            missed.push(format!("{id:x} has {controllers} controllers"));
        }
        let lost = booking.holders().filter(|(_, on, _)| !serves(on));
        missed.extend(lost.map(|(seat, ..)| format!("{id:x} has no {:?}", seat.task())));
    }
    missed
}

/// The tasks of the two journals of the cell that keep nothing on disk, that an
/// earlier machine at `ip` had, and that the machine `id` there has no seat for.
/// It must run them from the moment when it has the plan, so that the journal of
/// the election is whole while the cell has no controller. The controllers of a
/// journal are not among them: a seat gives them a new id.
#[must_use]
pub fn inherited(cell: &Cell, id: MachineId, ip: &str) -> BTreeSet<Task> {
    let of = |booking: &Booking| {
        let (tenant, journal) = (booking.tenant, booking.journal);
        let tasks: Vec<(Role, MachineId)> = booking.tasks().collect();
        let here = |(role, on): &(Role, MachineId)| {
            let is_here = cell.machines()[on].socket.ip().to_string() == ip;
            let index = diskless(*role) && !matches!(role, Role::Controller(_));
            index && is_here && !tasks.contains(&(*role, id))
        };
        let here = tasks.iter().filter(|one| here(one));
        let task = |(role, _): &(Role, MachineId)| Task {
            tenant,
            journal,
            role: *role,
        };
        here.map(task).collect::<Vec<_>>()
    };
    [cell.control(), cell.election()]
        .into_iter()
        .flat_map(of)
        .collect()
}

/// Did a machine that replaced another one lose its disk too?
#[must_use]
pub fn lost_again(cell: &Cell) -> bool {
    let lost = cell.machines().values().filter(|one| !one.in_service);
    let mut at = BTreeSet::new();
    lost.map(|one| one.socket).any(|socket| !at.insert(socket))
}

/// What the losses of the run did to the seats of `cell`, for the counts.
#[must_use]
pub fn seen(cell: &Cell) -> Vec<&'static str> {
    let lost = |on: MachineId| !cell.machines()[&on].in_service;
    let losses = |booking: &Booking| booking.nodes.all().filter(|(_, on)| lost(*on)).count();
    let more = |booking: &Booking| losses(booking) > Shape::SPARES;
    let mut created = cell
        .tenants_of(Owner::Person)
        .flat_map(|(_, tenant)| tenant.journals())
        .map(|(_, _, entry)| entry);
    let seen = [
        (
            cell.bookings().any(|one| losses(one) > 0),
            "journal got the seats of a lost machine",
        ),
        (
            cell.control().nodes.members.iter().any(|(_, on)| lost(*on)),
            "first member of the control journal lost its disk",
        ),
        (
            more(cell.control()),
            "control journal lost more machines than its first spares",
        ),
        (
            created.any(|one| more(&one.booking)),
            "created journal lost more machines than its first spares",
        ),
        (lost_again(cell), "two machines lost at one address"),
    ];
    let seen = seen.into_iter().filter(|(did, _)| *did);
    seen.map(|(_, what)| what).collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;
    use std::net::SocketAddr;

    use paros_consensus::NodeId;
    use paros_consensus::journal::{JournalId, Seq};
    use paros_consensus::membership::MatchmakerId;
    use paros_control::cell::{
        CellId, CellIds, Command, Move, Plan, TenantId, UniverseId, WriteLimits,
    };
    use paros_replicated_state_machine::StateMachine;

    use super::*;

    fn socket(n: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, n], 4500))
    }

    pub(crate) fn cell(count: u8) -> Cell {
        let ids = CellIds {
            universe: UniverseId(0x0A11),
            cell: CellId(0xCE),
            tenant: TenantId(1),
            control: JournalId(2),
            election: JournalId(3),
        };
        let machines = (1..=count).map(|n| (MachineId(u64::from(n)), socket(n)));
        Cell::formed(&Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan"))
    }

    #[test]
    fn a_journal_with_a_spare_less_is_red() {
        let cell = cell(5);
        let mut booking = cell.control().clone();
        assert_eq!(few_spares(&cell, &booking), None);
        booking.nodes.spares.pop_last().expect("a spare");
        let why = few_spares(&cell, &booking).expect("a red");
        assert!(why.ends_with("0 spare nodes, and 1 can be"), "{why}");
    }

    #[test]
    fn a_new_machine_inherits_the_tasks_with_an_index() {
        let mut cell = cell(5);
        let ip = "10.0.0.1";
        assert_eq!(inherited(&cell, MachineId(1), ip), BTreeSet::new());
        let command = cell.join(MachineId(9), socket(1)).expect("a new id");
        cell.apply(Seq(0), command.expect("a record"))
            .expect("in service");
        let tasks = inherited(&cell, MachineId(9), ip);
        assert_ne!(tasks, BTreeSet::new());
        let index = ["proxy leader", "batcher", "unbatcher"];
        assert!(tasks.iter().all(|one| index.contains(&one.role.name())));
        while let Some(missing) = cell.missing().first() {
            let command = cell.seat(missing);
            cell.apply(Seq(0), command).expect("seated");
        }
        assert_eq!(inherited(&cell, MachineId(9), ip), BTreeSet::new());
    }

    #[test]
    fn a_silent_machine_is_red_until_another_one_has_its_spares() {
        let mut cell = cell(8);
        let everyone = |_| true;
        assert_eq!(short(&cell, everyone), Vec::<String>::new());
        let gone = *cell.control().nodes.members.values().next().expect("one");
        let runs = |on| on != gone;
        assert_ne!(short(&cell, runs), Vec::<String>::new());
        // Fewer machines than nodes: each one that runs has a node.
        let few: BTreeSet<_> = cell.control().nodes.all().map(|(_, on)| on).collect();
        let of_control = format!("{:x} has", cell.control().journal.0);
        let short_of_few = short(&cell, |on| few.contains(&on) && on != gone);
        let of_nodes = |why: &String| why.starts_with(&of_control) && why.contains("nodes");
        assert!(!short_of_few.iter().any(of_nodes), "{short_of_few:?}");
        let bookings: Vec<Booking> = cell.bookings().cloned().collect();
        for (at, booking) in (0..).zip(bookings) {
            let free = |held: BTreeSet<MachineId>| {
                let mut all = cell.machines().keys();
                all.find(|on| !held.contains(on)).copied().expect("free")
            };
            let nodes: BTreeSet<_> = booking.nodes.all().map(|(_, on)| on).collect();
            let matchmakers: BTreeSet<_> = booking.matchmakers.all().map(|(_, on)| on).collect();
            let id = 1000 + 2 * at;
            let node = nodes.contains(&gone);
            let matchmaker = matchmakers.contains(&gone);
            if !node && !matchmaker {
                continue;
            }
            let command = Command::Replace {
                moves: vec![Move {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    from: gone,
                    places: BTreeMap::new(),
                    node: node.then(|| (NodeId(id), free(nodes))),
                    matchmaker: matchmaker.then(|| (MatchmakerId(id + 1), free(matchmakers))),
                    controller: None,
                }],
            };
            cell.apply(Seq(at), command).expect("moved");
        }
        assert_eq!(short(&cell, runs), Vec::<String>::new());
    }

    #[test]
    fn a_lost_machine_is_red_until_the_new_one_has_every_seat() {
        let mut cell = cell(5);
        let red = |cell: &Cell| {
            let short = short(cell, |on| cell.machines()[&on].in_service);
            [missed(cell), short].concat()
        };
        assert_eq!(red(&cell), Vec::<String>::new());
        let command = cell.join(MachineId(9), socket(1)).expect("a new id");
        cell.apply(Seq(0), command.expect("a record"))
            .expect("in service");
        let mut left = red(&cell).len();
        assert_ne!(left, 0);
        while let Some(missing) = cell.missing().first() {
            let command = cell.seat(missing);
            cell.apply(Seq(0), command).expect("seated");
            let now = red(&cell).len();
            assert!(now < left, "{now} of {left}");
            left = now;
        }
        assert_eq!(left, 0);
    }
}
