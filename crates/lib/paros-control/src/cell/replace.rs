//! Where the tasks of a machine that is silent for long go (#2286 (replace dead
//! roles)).
//!
//! A batcher, an unbatcher, a proxy leader and a controller of a journal keep
//! nothing on disk, so another machine can run them at once. A replica starts there
//! with an empty store, and learns the log again. The machine can come
//! back later: it reads the record ([`Command::Replace`]) and stops them. It keeps
//! the store of a replica until the new one holds as much ([`Start::Former`]).
//!
//! A node and a matchmaker vote, so nobody takes their place: the journal moves its
//! votes to its spares. The new machine runs a spare with a new id, so the journal has
//! as many copies as before. The machine that comes back goes on with the old
//! task, which can still be a member in force
//! ([`Seats::left`](super::placement::Seats::left)), and takes no other seat of that role in
//! the journal. The journal replaces an old node that works, and the cell then withdraws it
//! ([`Cell::withdraw`]).
//!
//! - **Two witnesses for each task but a controller.** A controller of the journal
//!   finds the task silent ([`Decided::silent`](super::Decided::silent)), and the controller of the
//!   cell finds the machine silent. A slow machine, or a cut between two machines
//!   alone, moves nothing.
//! - **The controller of the cell alone when another machine has the address.** That
//!   machine answers, so the failure detector of a journal never says that the address is dead. The
//!   new machine takes the seats itself when it registers
//!   ([`Command::Seat`]). When it did not for
//!   [`Tunables::replica_silence`], the tasks move.
//! - **The controller of the cell alone for a controller of a journal.** No other
//!   task judges it. It keeps nothing, so it moves as soon as its machine is silent.
//! - **One record for every task that can move now**, because each write of the
//!   control journal waits for the disks of its nodes. It has one move for each
//!   journal and each silent machine, as many as one write carries, the control journal first, then the journal of
//!   the election. A machine reads all the moves at one position, and no move needs
//!   the tasks of another one to be written: the record goes through the tasks of the
//!   control journal that answer.
//! - The new machine answers, and has no task of the same role in the journal. A
//!   machine that carries the journal goes first, then the one with the fewest
//!   tasks. When there is no such machine, the task waits.
//!
//! A task with a store waits for longer than a helper
//! ([`Tunables::replica_silence`]):
//! a new replica copies the whole log.
//!
//! [`Start::Former`]: super::Start::Former
//!
//! `Free::take` is the one place that chooses a machine for a task here.

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::{Role, Tunables};

use super::command::{Command, Move, Room};
use super::health::{Seen, View};
use super::id::MachineId;
use super::machine::Task;
use super::placement::Booking;
use super::shape::IndexSeat;
use super::state::Cell;
use super::team::{Loads, Now};

impl Cell {
    /// The record that gives the tasks of the silent machines to others, as `view`
    /// shows the machines: see the module. `None` when no task must move, or when no
    /// machine is free for one.
    ///
    /// The controller writes one, then looks again.
    #[must_use]
    pub fn replace(&self, view: &View) -> Option<Command> {
        let first = self.move_one(view)?;
        let (mut after, mut moves) = (self.clone(), Vec::new());
        let (mut next, mut room) = (Some(first), Room::new(self.limits));
        // Each move sees the cell after the ones before it, as the fold does. It takes
        // a task off a silent machine and puts it on one that answers, so the loop ends.
        while let Some(one) = next {
            // The view can be older than the cell: the fold of the record says so.
            let fits = room.takes(&one) && after.take_places(&one).is_ok();
            if !fits && !moves.is_empty() {
                break;
            }
            moves.push(one);
            next = after.move_one(view);
        }
        Some(Command::Replace { moves })
    }

    /// The move of one journal and one silent machine.
    fn move_one(&self, view: &View) -> Option<Move> {
        let machines = view.machines().iter();
        let silent: Vec<(MachineId, Duration)> = machines
            .filter_map(|(id, seen)| Some((*id, seen.found_silent()?)))
            .collect();
        if silent.is_empty() {
            return None;
        }
        // Few journals have a task to move, and the loads look at every journal.
        let (current, loads) = (self.now(), OnceCell::new());
        let loads = || {
            loads.get_or_init(|| {
                let answer = view.machines().keys().map(|id| (*id, view.answers(*id)));
                Loads::new(answer, self.bookings(), &current)
            })
        };
        let of = |booking: &Booking| {
            let mut silent = silent.iter();
            silent.find_map(|(gone, since)| {
                let tasks = self.tasks_to_move(booking, *gone, *since, view);
                if tasks.is_empty() {
                    return None;
                }
                let mut free = Free {
                    booking,
                    loads: loads(),
                    now: &current,
                    taken: BTreeMap::new(),
                };
                let mut places = BTreeMap::new();
                let (mut node, mut matchmaker, mut controller) = (None, None, None);
                let mut any = false;
                for role in tasks {
                    let Some(on) = free.take(role) else {
                        continue;
                    };
                    any = true;
                    match role {
                        Role::Node(id) => node = Some((id, on)),
                        Role::Matchmaker(id) => matchmaker = Some((id, on)),
                        Role::Controller(id) => controller = Some((id, on)),
                        _ => places.extend(IndexSeat::of(role).map(|seat| (seat, on))),
                    }
                }
                any.then_some(Move {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    from: *gone,
                    places,
                    node,
                    matchmaker,
                    controller,
                })
            })
        };
        self.bookings().find_map(of)
    }

    /// The tasks of `booking` that must run in place of the ones of the machine `gone`:
    /// for each one that a controller of the journal finds silent, or for each one when
    /// another machine has the address for long, the same one, or a
    /// node or a matchmaker with a new id. And a new controller. The machine is silent
    /// `since` then.
    fn tasks_to_move(
        &self,
        booking: &Booking,
        gone: MachineId,
        since: Duration,
        view: &View,
    ) -> Vec<Role> {
        let seen = view.machines().get(&gone);
        let taken = seen.and_then(Seen::taken_for);
        let is_taken = taken.is_some_and(|taken| taken >= Tunables::DEFAULT.replica_silence);
        let is_silent =
            |role, generation| is_taken || is_silent(booking, view, since, role, generation);
        let silent = booking
            .holders()
            .filter(|(seat, on, generation)| *on == gone && is_silent(seat.task(), *generation));
        let mut nodes = booking.nodes.held();
        let node = nodes.any(|(id, on)| on == gone && is_silent(Role::Node(id), 1));
        let mut matchmakers = booking.matchmakers.held();
        let matchmaker =
            matchmakers.any(|(id, on)| on == gone && is_silent(Role::Matchmaker(id), 1));
        let controller = booking.controllers.values().any(|on| *on == gone);
        let new = [
            node.then_some(Role::Node(NodeId(self.next_id))),
            matchmaker.then_some(Role::Matchmaker(MatchmakerId(self.next_id + 1))),
            controller.then_some(Role::Controller(NodeId(self.next_id + 2))),
        ];
        let silent = silent.map(|(seat, ..)| seat.task());
        silent.chain(new.into_iter().flatten()).collect()
    }
}

/// Whether a controller of the journal of `booking`, on a machine that answers now,
/// finds the task `silent` at the place of `generation`. The machine of the task is silent
/// `since` then, and an older word does not count: it can be of another silence.
fn is_silent(
    booking: &Booking,
    view: &View,
    since: Duration,
    silent: Role,
    generation: u64,
) -> bool {
    booking.controllers.iter().any(|(id, on)| {
        let task = Task {
            tenant: booking.tenant,
            journal: booking.journal,
            role: Role::Controller(*id),
        };
        let seen = view.machines().get(on);
        let report = seen.and_then(|seen| seen.fresh(since));
        let decided = report.and_then(|report| report.decided.get(&task.name()));
        decided.is_some_and(|decided| decided.silent.get(&silent) == Some(&generation))
    })
}

/// The machines that can take a task of one journal.
struct Free<'a> {
    booking: &'a Booking,
    loads: &'a Loads,
    now: &'a Now,
    /// How many tasks of the record each machine takes.
    taken: BTreeMap<MachineId, usize>,
}

impl Free<'_> {
    /// The machine for the task `role` of a silent one: see the module. A rule that
    /// some machines carry only some roles is one more condition here.
    fn take(&mut self, role: Role) -> Option<MachineId> {
        let tasks = || self.booking.carried(self.now);
        let same = tasks().filter(|(other, _)| other.name() == role.name());
        let has_one: BTreeSet<MachineId> = same.map(|(_, on)| on).collect();
        let carries: BTreeSet<MachineId> = tasks().map(|(_, on)| on).collect();
        let free = self.loads.answering().filter(|on| !has_one.contains(on));
        let on = free.min_by_key(|on| {
            let taken = self.taken.get(on).copied().unwrap_or(0);
            (!carries.contains(on), self.loads.tasks(*on) + taken, *on)
        })?;
        *self.taken.entry(on).or_default() += 1;
        Some(on)
    }
}
