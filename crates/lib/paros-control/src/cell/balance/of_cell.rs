//! The [`Snapshot`] of a real cell, and the record that evens it out.

use std::collections::BTreeMap;
use std::time::Duration;

use paros_consensus::NodeId;
use paros_journal::config::Role;
use paros_journal::task::Kind;

use super::super::command::{Command, Move as Seats, Room};
use super::super::health::{Report, TaskHealth, View};
use super::super::id::MachineId;
use super::super::machine::Task;
use super::super::placement::Booking;
use super::super::shape::IndexSeat;
use super::super::state::Cell;
use super::super::team::Team;
use super::{Balancer, JournalKey, JournalLoad, MachineLoad, Move, Snapshot, is_helper};

impl Snapshot {
    /// The snapshot of `cell`, whose machines `view` shows at `now`, on the clock of the
    /// view.
    #[must_use]
    pub fn of(cell: &Cell, view: &View, now: Duration) -> Self {
        let machines = view.machines().iter();
        let machines = machines.map(|(id, seen)| {
            let answers_since = seen.answers_since();
            (*id, MachineLoad { answers_since })
        });
        Self::booked(now, machines.collect(), cell, |one| is_whole(one, view))
    }

    /// The snapshot at `now` of the journals of `cell` on `machines`. `whole` says which
    /// journals need no heal.
    ///
    /// The team of a journal is the one that the placement of a new journal sees. A spare
    /// that votes since a heal is still a spare there: only the reports of the journal
    /// say who votes.
    #[must_use]
    pub fn booked(
        now: Duration,
        machines: BTreeMap<MachineId, MachineLoad>,
        cell: &Cell,
        whole: impl Fn(&Booking) -> bool,
    ) -> Self {
        let current = cell.now();
        let journals = cell.bookings().map(|booking| JournalLoad {
            journal: (booking.tenant, booking.journal),
            tasks: booking.tasks().collect(),
            whole: whole(booking),
            team: Team::of(booking, &current),
            target: None,
        });
        Self::new(now, machines, journals)
    }
}

/// What the balance of a cell does now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Balance {
    /// The record that evens out the cell now.
    Moves(Box<Command>),
    /// A helper of the last record does not run at its place yet: the next record waits
    /// for it.
    OnItsWay,
    /// The balancer has this move, and does it once each machine that answers is steady
    /// and each journal is whole ([`Snapshot::settled`]). A move that a record does not
    /// carry waits here too.
    Waits(Move),
    /// No move is left.
    Even,
}

impl Cell {
    /// What the balance of the cell does as `balancer` says, with the machines as `view`
    /// shows them at `now`: a record, or why there is none. While a helper of the cell is
    /// on its way to a machine that answers, there is no record: the moves of one record
    /// end before the next one.
    ///
    /// The record has several moves, because each write of the control journal waits for
    /// the disks of its nodes, and no more than one write carries. It moves at most one task
    /// of each role of a journal, so the other ones go on. A heal goes first: ask
    /// [`Cell::missing`], [`Cell::replace`] and [`Cell::withdraw`] before. A balancer that promises the fewest moves
    /// does not promise it here, because the other tasks of that role stay for one record.
    #[must_use]
    pub fn balance(&self, balancer: &impl Balancer, view: &View, now: Duration) -> Balance {
        if self
            .bookings()
            .any(|booking| has_one_on_its_way(booking, view))
        {
            return Balance::OnItsWay;
        }
        let mut snapshot = Snapshot::of(self, view, now);
        let Some(first) = balancer.next(&snapshot) else {
            let waits = balancer.next(&snapshot.settled());
            return waits.map_or(Balance::Even, Balance::Waits);
        };
        let mut next = Some(first.clone());
        let (mut after, mut moves) = (self.clone(), Vec::new());
        let mut room = Room::new(self.limits);
        while let Some(one) = next {
            // A journal goes to its target in many steps, and never in this record.
            let Move::Task {
                journal,
                role,
                from,
                to,
            } = one
            else {
                break;
            };
            let seats = after.seats_of(journal, role, from, to);
            // The view can be older than the cell.
            if !room.takes(&seats) || after.take_places(&seats).is_err() {
                break;
            }
            moves.push(seats);
            snapshot.after(&one);
            snapshot.keeps(journal, role);
            next = balancer.next(&snapshot);
        }
        if moves.is_empty() {
            return Balance::Waits(first);
        }
        Balance::Moves(Box::new(Command::Balance { moves }))
    }

    /// The seats that `from` gives when `to` gets its task `role`. A controller gets a new id: the old one can still run
    /// when the new one starts.
    fn seats_of(
        &self,
        (tenant, journal): JournalKey,
        role: Role,
        from: MachineId,
        to: MachineId,
    ) -> Seats {
        let places = IndexSeat::of(role).map(|seat| (seat, to));
        let controller = matches!(role, Role::Controller(_));
        Seats {
            tenant,
            journal,
            from,
            places: BTreeMap::from_iter(places),
            node: None,
            matchmaker: None,
            controller: controller.then_some((NodeId(self.next_id), to)),
        }
    }
}

/// The report of the last ask of the machine `on`. An older word moves nothing.
fn report(view: &View, on: MachineId) -> Option<&Report> {
    let seen = view.machines().get(&on);
    seen.and_then(|seen| seen.answers_since().and(seen.last()))
}

/// Whether the machine `on` says that the task `role` of `booking` runs. `None` when it
/// does not answer.
fn runs(booking: &Booking, view: &View, role: Role, on: MachineId) -> Option<bool> {
    let tasks = &report(view, on)?.tasks;
    Some(tasks.get(&task(booking, role).name()) == Some(&TaskHealth::Runs))
}

/// Whether a machine that answers does not run a helper that it has.
fn has_one_on_its_way(booking: &Booking, view: &View) -> bool {
    let mut helpers = booking.tasks().filter(|(role, _)| is_helper(*role));
    helpers.any(|(role, on)| runs(booking, view, role, on) == Some(false))
}

/// Whether the journal of `booking` needs no heal: each of its helpers and replicas runs at
/// its place, and each of its controllers has nothing to do. A node or a matchmaker that the journal
/// replaced does not run any more, so only the controllers judge these two. A controller of
/// a machine that lost its disk never runs again, and another one has its seat.
fn is_whole(booking: &Booking, view: &View) -> bool {
    let tasks = booking.tasks();
    let mut in_service = tasks.filter(|(_, on)| view.machines().contains_key(on));
    in_service.all(|(role, on)| match role {
        Role::Node(_) | Role::Matchmaker(_) => true,
        Role::Controller(_) => {
            let decided = report(view, on).map(|report| &report.decided);
            let decided = decided.and_then(|all| all.get(&task(booking, role).name()));
            decided.is_some_and(|decided| decided.kind == Kind::Steady)
        }
        _ => runs(booking, view, role, on) == Some(true),
    })
}

fn task(booking: &Booking, role: Role) -> Task {
    Task {
        tenant: booking.tenant,
        journal: booking.journal,
        role,
    }
}
