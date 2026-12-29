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
//! ([`Seats::left`](super::placement::Seats::left)). It is then a spare more, and takes
//! no other seat of that role in the journal.
//!
//! - **Two witnesses for each task but a controller.** A controller of the journal
//!   finds the task silent ([`Decided::silent`](super::Decided::silent)), and the controller of the
//!   cell finds the machine silent. A slow machine, or a cut between two machines
//!   alone, moves nothing.
//! - **The controller of the cell alone for a controller of a journal.** No other
//!   task judges it, so its machine must miss more rounds
//!   ([`CONTROLLER_SILENT_AFTER`]).
//! - **One record for a journal and a lost machine**, the control journal first,
//!   then the journal of the election: the others need both.
//! - The new machine answers, and has no task of the same role in the journal. A
//!   machine that carries the journal goes first, then the one with the fewest
//!   tasks. When there is no such machine, the task waits.
//!
//! A task with a store waits for longer than a helper
//! ([`Tunables::replica_silence`](paros_journal::config::Tunables::replica_silence)):
//! a new replica copies the whole log.
//!
//! [`Start::Former`]: super::Start::Former
//!
//! `Free::take` is the one place that chooses a machine for a task here.

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet};

use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;
use paros_journal::config::Role;

use super::command::Command;
use super::health::{Health, View};
use super::id::MachineId;
use super::machine::Task;
use super::placement::Booking;
use super::shape::IndexSeat;
use super::state::Cell;
use super::team::{Loads, Now};

/// A machine loses its controllers of journals after this many rounds with no
/// answer, one after the other. With a round each second, it is the window in which
/// a journal calls a helper silent
/// ([`Tunables::helper_silence`](paros_journal::config::Tunables::helper_silence)).
pub const CONTROLLER_SILENT_AFTER: u32 = 10;

impl Cell {
    /// The record that gives the tasks of a silent machine to others, as `view`
    /// shows the machines: see the module. A machine loses its controllers after
    /// `rounds` with no answer, [`CONTROLLER_SILENT_AFTER`] in a cell. `None` when
    /// no task must move, or when no machine is free for one.
    ///
    /// The controller writes one, then looks again.
    #[must_use]
    pub fn replace(&self, view: &View, rounds: u32) -> Option<Command> {
        let machines = view.machines().iter();
        let silent: Vec<(MachineId, bool)> = machines
            .filter(|(_, seen)| seen.health() == Health::Silent)
            .map(|(id, seen)| (*id, seen.missed() >= rounds))
            .collect();
        if silent.is_empty() {
            return None;
        }
        // Few journals have a task to move, and the loads look at every journal.
        let (now, loads) = (self.now(), OnceCell::new());
        let loads = || {
            loads.get_or_init(|| {
                let answer = view.machines().keys().map(|id| (*id, view.answers(*id)));
                Loads::new(answer, self.bookings(), &now)
            })
        };
        let of = |booking| {
            let mut silent = silent.iter();
            silent.find_map(|(gone, is_long)| {
                let tasks = self.tasks_to_move(booking, *gone, *is_long, view);
                if tasks.is_empty() {
                    return None;
                }
                let mut free = Free {
                    booking,
                    loads: loads(),
                    now: &now,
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
                any.then_some(Command::Replace {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    gone: *gone,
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
    /// for each one that a controller of the journal finds silent, the same one, or a
    /// node or a matchmaker with a new id. And a new controller when `gone` `is_long`
    /// silent.
    fn tasks_to_move(
        &self,
        booking: &Booking,
        gone: MachineId,
        is_long: bool,
        view: &View,
    ) -> Vec<Role> {
        let is_silent = |role, generation| is_silent(booking, view, role, generation);
        let silent = booking
            .holders()
            .filter(|(seat, on, generation)| *on == gone && is_silent(seat.task(), *generation));
        let mut nodes = booking.nodes.held();
        let node = nodes.any(|(id, on)| on == gone && is_silent(Role::Node(id), 1));
        let mut matchmakers = booking.matchmakers.held();
        let matchmaker =
            matchmakers.any(|(id, on)| on == gone && is_silent(Role::Matchmaker(id), 1));
        let controller = is_long && booking.controllers.values().any(|on| *on == gone);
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
/// finds the task `silent` at the place of `generation`.
fn is_silent(booking: &Booking, view: &View, silent: Role, generation: u64) -> bool {
    booking.controllers.iter().any(|(id, on)| {
        let task = Task {
            tenant: booking.tenant,
            journal: booking.journal,
            role: Role::Controller(*id),
        };
        let seen = view.machines().get(on);
        let report = seen.filter(|seen| seen.missed() == 0);
        let report = report.and_then(|seen| seen.last());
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
