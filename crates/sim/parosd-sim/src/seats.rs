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

use std::collections::BTreeMap;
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

/// What the losses of the run did to the seats of `cell`, for the counts.
#[must_use]
pub fn seen(cell: &Cell) -> Vec<&'static str> {
    let lost = |on: MachineId| !cell.machines()[&on].in_service;
    let losses = |booking: &Booking| booking.nodes.all().filter(|(_, on)| lost(*on)).count();
    let more = |booking: &Booking| losses(booking) > Shape::SPARES;
    let mut at: BTreeMap<SocketAddr, usize> = BTreeMap::new();
    for machine in cell.machines().values().filter(|one| !one.in_service) {
        *at.entry(machine.socket).or_default() += 1;
    }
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
            more(cell.control()),
            "control journal lost more machines than its first spares",
        ),
        (
            created.any(|one| more(&one.booking)),
            "created journal lost more machines than its first spares",
        ),
        (
            at.values().any(|lost| *lost > 1),
            "two machines lost at one address",
        ),
    ];
    let seen = seen.into_iter().filter(|(did, _)| *did);
    seen.map(|(_, what)| what).collect()
}
