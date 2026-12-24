//! The judge **seats**: a journal keeps its spares, however many machines lose
//! their disks.
//!
//! - A journal is born with every spare that the machines in service can give.
//!   A controller that just took over knows little of the machines, and must
//!   book them all the same.
//! - After the faults stop, each address that ever carried a task of a journal
//!   has a machine in service that carries a task of the same role. So the
//!   journal has three controllers, and as many nodes and matchmakers that can
//!   run as at its birth.
//!
//! The judge of the end ("the cell settles") looks at the members in force.
//!
//! The judge reads the state of the cell that the harness folds from the
//! records, and does not ask the rule of the controller (`Cell::missing`).

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_control::cell::{Booking, Cell, MachineId, Shape};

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

/// Each role of a journal of `cell` that an address carried, and that no machine
/// in service carries there now.
#[must_use]
pub fn missed(cell: &Cell) -> Vec<String> {
    let mut missed = Vec::new();
    for booking in cell.bookings() {
        let mut runs: BTreeMap<(&str, SocketAddr), bool> = BTreeMap::new();
        for (role, on) in booking.tasks() {
            let machine = &cell.machines()[&on];
            *runs.entry((role.name(), machine.socket)).or_default() |= machine.in_service;
        }
        let gone = runs.into_iter().filter(|(_, runs)| !runs);
        let id = booking.journal.0;
        missed.extend(gone.map(|((role, at), _)| format!("{id:x} has no {role} at {at}")));
    }
    missed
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
        .tenants()
        .values()
        .flat_map(|one| one.journals.values());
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
mod tests {
    use paros_consensus::journal::{JournalId, Seq};
    use paros_control::cell::{CellIds, Plan, TenantId, WriteLimits};
    use paros_replicated_state_machine::StateMachine;

    use super::*;

    fn socket(n: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, n], 4500))
    }

    fn cell() -> Cell {
        let ids = CellIds {
            tenant: TenantId(1),
            control: JournalId(2),
            election: JournalId(3),
        };
        let machines = (1..=5).map(|n| (MachineId(u64::from(n)), socket(n)));
        Cell::formed(&Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan"))
    }

    #[test]
    fn a_journal_with_a_spare_less_is_red() {
        let cell = cell();
        let mut booking = cell.control().clone();
        assert_eq!(few_spares(&cell, &booking), None);
        booking.nodes.spares.pop_last().expect("a spare");
        let why = few_spares(&cell, &booking).expect("a red");
        assert!(why.ends_with("0 spare nodes, and 1 can be"), "{why}");
    }

    #[test]
    fn a_lost_machine_is_red_until_the_new_one_has_every_seat() {
        let mut cell = cell();
        assert_eq!(missed(&cell), Vec::<String>::new());
        let command = cell.join(MachineId(9), socket(1)).expect("a new id");
        cell.apply(Seq(0), command.expect("a record"))
            .expect("in service");
        let mut left = missed(&cell).len();
        assert_ne!(left, 0);
        while let Some(missing) = cell.missing().first() {
            let command = cell.seat(missing);
            cell.apply(Seq(0), command).expect("seated");
            let now = missed(&cell).len();
            assert!(now < left, "{now} of {left}");
            left = now;
        }
        assert_eq!(left, 0);
    }
}
