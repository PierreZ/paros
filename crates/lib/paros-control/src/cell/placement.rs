//! The placement of a journal: which machine carries which of its tasks.
//!
//! The [`Shape`] of the journal gives the count of each role. When a machine
//! loses its disk, the machine that replaces it at the same address takes its
//! seats ([`Cell::missing`](super::Cell::missing)). So a booking gets more
//! spares and more controllers during its life. When a machine is silent for long,
//! another machine takes its seats
//! ([`Command::Replace`](super::Command::Replace)). A node or a matchmaker votes, so
//! the new one is a spare with a new id. The old node stays in the booking until no leader
//! can need its votes any more, and the old matchmaker until no matchmaker set can need
//! its store ([`Command::Withdraw`](super::Command::Withdraw)).
//!
//! The rules of the placement:
//!
//! - Two nodes of one journal are never on one machine, spares included: the
//!   loss of a machine takes one acceptor at most.
//! - The same holds for each other role. Tasks of different roles share
//!   machines.
//! - Every task is on a machine of the team of the journal.
//! - The matchmakers are on the members that carry the fewest members of
//!   other journals. The spare matchmakers are on the other machines of the
//!   team, the spares of the team last.
//! - The replicas, the controllers and the other tasks with an index go, role
//!   by role, to the machines of the team that answer and have the fewest
//!   tasks. Of two such machines, a replica goes to the later one of the team,
//!   and a spare comes after the members: a member also keeps its votes, and
//!   a spare node has none.
//!
//! A journal lives on one team of machines, as a key range of
//! `FoundationDB` lives on one server team. A team is a copyset: when enough
//! machines of one team lose their disks at the same time, its journals are
//! lost. So the cell keeps few teams, and many journals share each one
//! ("Copysets: Reducing the Frequency of Data Loss in Cloud Storage", Cidon
//! et al., 2013, and `DDTeamCollection` of `FoundationDB`). The module `team`
//! holds the rules.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::{MatchmakerId, QuorumSystem};
use paros_journal::config::Role;
use paros_journal::wire::Members;

use super::health::{Report, TaskHealth};
use super::id::{MachineId, TaskId, TenantId};
use super::machine::Task;
use super::shape::{IndexRole, IndexSeat, Shape};
use super::team::{Loads, Now, choose};

/// The machines of one kind of task of a journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seats<I> {
    /// The first members.
    pub members: BTreeMap<I, MachineId>,
    /// The tasks that wait to take the place of a lost member. The ones that
    /// came after the birth have the higher ids.
    pub spares: BTreeMap<I, MachineId>,
    /// The members and the spares whose seat another machine has now, under a new
    /// id ([`Command::Replace`](super::Command::Replace)). A machine that comes back
    /// still runs such a task, which can be a member in force.
    pub left: BTreeSet<I>,
    /// The first members that the cell withdrew
    /// ([`Command::Withdraw`](super::Command::Withdraw)). No machine runs them. Their ids and
    /// their addresses stay, because the first members are a part of the
    /// configuration of the journal for ever.
    pub withdrawn: BTreeSet<I>,
}

impl<I: Copy + Ord> Seats<I> {
    /// The seats of a journal at its birth.
    pub(super) fn born(members: BTreeMap<I, MachineId>, spares: BTreeMap<I, MachineId>) -> Self {
        Self {
            members,
            spares,
            left: BTreeSet::new(),
            withdrawn: BTreeSet::new(),
        }
    }

    /// The seats that no other machine took: [`Seats::all`] without the ones that
    /// were left.
    pub fn held(&self) -> impl Iterator<Item = (I, MachineId)> + '_ {
        self.all().filter(|(id, _)| !self.left.contains(id))
    }

    /// Gives the seats of the machines `gone` to the task `id` on the machine `on`.
    pub(super) fn give(&mut self, (id, on): (I, MachineId), gone: impl Fn(MachineId) -> bool) {
        let left: Vec<I> = self
            .held()
            .filter(|(_, on)| gone(*on))
            .map(|(id, _)| id)
            .collect();
        self.left.extend(left);
        self.spares.insert(id, on);
    }

    /// Takes the task `id` out: no machine runs it any more. `false`, with nothing
    /// changed, when no other machine has its seat.
    pub(super) fn withdraw(&mut self, id: I) -> bool {
        if !self.left.remove(&id) {
            return false;
        }
        if self.spares.remove(&id).is_none() {
            self.withdrawn.insert(id);
        }
        true
    }

    /// Whether each task that was left is one of the journal, and each one that was
    /// withdrawn is a first member that nothing else names.
    fn valid(&self) -> bool {
        let known = |id| self.members.contains_key(id) || self.spares.contains_key(id);
        self.left.iter().all(known)
            && self
                .withdrawn
                .iter()
                .all(|id| self.members.contains_key(id))
            && self.withdrawn.is_disjoint(&self.left)
    }

    /// The first members that the cell did not withdraw.
    pub(super) fn first(&self) -> impl Iterator<Item = (I, MachineId)> + '_ {
        let members = self.members.iter();
        let members = members.filter(|(id, _)| !self.withdrawn.contains(id));
        members.map(|(id, machine)| (*id, *machine))
    }

    /// The members, then the spares, also the ones that were left. The ones that the
    /// cell withdrew are not there.
    pub fn all(&self) -> impl Iterator<Item = (I, MachineId)> + '_ {
        let spares = self.spares.iter();
        self.first().chain(spares.map(|(id, on)| (*id, *on)))
    }

    /// Whether the cell gave the id `id` before this booking, also when it withdrew the
    /// task since. An id above every one of the booking is newer than the booking.
    #[must_use]
    pub fn gave(&self, id: I) -> bool {
        self.ids().max() >= Some(id)
    }

    /// The ids of the booking, also the ones of the first members that are withdrawn.
    fn ids(&self) -> impl Iterator<Item = I> + '_ {
        self.members.keys().chain(self.spares.keys()).copied()
    }
}

/// The ids of a journal, and the machine of each of its tasks.
///
/// The cell never gives an id again. It withdraws a node only once no leader can need
/// its votes, and a matchmaker only once no matchmaker set can need its store
/// ([`Command::Withdraw`](super::Command::Withdraw)).
/// Another machine can take the seat of a silent one
/// ([`Command::Replace`](super::Command::Replace)): with a new id for a node, a
/// matchmaker or a controller. [`Booking::version`] grows with each change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Booking {
    /// The tenant of the journal. With the id of the journal, it is the key
    /// of the journal everywhere above paros-journal.
    pub tenant: TenantId,
    /// The id of the journal, a random value.
    pub journal: JournalId,
    /// The quorum system and the count of each role, for ever.
    pub shape: Shape,
    /// The nodes.
    pub nodes: Seats<NodeId>,
    /// The matchmakers.
    pub matchmakers: Seats<MatchmakerId>,
    /// The controllers of the journal, which heal it.
    pub controllers: BTreeMap<NodeId, MachineId>,
    /// The machines of each task with an index, in the order in which they
    /// came: each one replaced the one before it. The last one has the place, and
    /// their number is the generation of the place
    /// ([`Place::generation`](paros_journal::config::Place::generation)).
    pub places: BTreeMap<IndexSeat, Vec<MachineId>>,
    /// How many nodes the cell withdrew.
    pub withdrawals: u64,
}

/// The last id that a cell gives to a task. The placement never comes near it.
pub(super) const LAST_ID: u64 = u64::MAX / 2;

/// Why a booking does not fit a cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// An id is below the next free one, is there two times, or is above
    /// the last id of a cell.
    UsedId,
    /// The shape is not valid, or the tasks are not the ones that the shape
    /// asks for.
    WrongCount,
    /// Two tasks of one role share a machine.
    SharedMachine,
    /// A machine is not in service in the cell.
    NotInService(MachineId),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UsedId => f.write_str("an id is not new"),
            Self::WrongCount => f.write_str("the number of tasks is wrong"),
            Self::SharedMachine => f.write_str("two tasks of one role share a machine"),
            Self::NotInService(machine) => write!(f, "{machine} is not in service"),
        }
    }
}

impl Booking {
    /// How new the booking is: of two bookings of one journal, the later one
    /// has the higher version. Each change gives a new id or a new machine for a
    /// place, or withdraws a node or a matchmaker. The newest id of a kind is never withdrawn: a task
    /// was left only for one with a higher id.
    #[must_use]
    pub fn version(&self) -> u64 {
        let places: usize = self.places.values().map(Vec::len).sum();
        let places = u64::try_from(places).unwrap_or(u64::MAX);
        let changes = places.saturating_add(self.withdrawals);
        self.ids().max().unwrap_or(0).saturating_add(changes)
    }

    /// The machine of each task with an index now, and the generation of its place.
    pub fn holders(&self) -> impl Iterator<Item = (IndexSeat, MachineId, u64)> + '_ {
        let places = self.places.iter();
        places.filter_map(|(seat, on)| Some((*seat, *on.last()?, on.len() as u64)))
    }

    /// Every task, with its machine. A task with an index is there only with the
    /// machine that has its place now ([`Booking::formers`] gives the others).
    pub fn tasks(&self) -> impl Iterator<Item = (Role, MachineId)> + '_ {
        let nodes = self.nodes.all().map(|(id, on)| (Role::Node(id), on));
        let matchmakers = self
            .matchmakers
            .all()
            .map(|(id, on)| (Role::Matchmaker(id), on));
        let controllers = self
            .controllers
            .iter()
            .map(|(id, on)| (Role::Controller(*id), *on));
        let places = self.holders().map(|(seat, on, _)| (seat.task(), on));
        nodes.chain(matchmakers).chain(controllers).chain(places)
    }

    /// Takes the node or the matchmaker `role` out. `false`, with nothing changed, when
    /// no other machine has its seat, or `role` is of another kind.
    pub(super) fn withdraw(&mut self, role: Role) -> bool {
        let is_out = match role {
            Role::Node(id) => self.nodes.withdraw(id),
            Role::Matchmaker(id) => self.matchmakers.withdraw(id),
            _ => false,
        };
        self.withdrawals += u64::from(is_out);
        is_out
    }

    /// The machine of each first node and first matchmaker that was withdrawn: the
    /// configuration of the journal names its address.
    pub(super) fn former_members(&self) -> impl Iterator<Item = MachineId> + '_ {
        let nodes = self.nodes.withdrawn.iter();
        let nodes = nodes.map(|id| self.nodes.members[id]);
        let matchmakers = self.matchmakers.withdrawn.iter();
        nodes.chain(matchmakers.map(|id| self.matchmakers.members[id]))
    }

    /// Whether another machine has the seat of the node or of the matchmaker `role`
    /// now.
    #[must_use]
    pub fn was_left(&self, role: Role) -> bool {
        match role {
            Role::Node(id) => self.nodes.left.contains(&id),
            Role::Matchmaker(id) => self.matchmakers.left.contains(&id),
            _ => false,
        }
    }

    /// Each task that the machine at an address of the journal has or must take, with
    /// the machine in service there: [`Booking::tasks`], without a node or a matchmaker
    /// that was left and whose machine lost its disk. Nobody runs this one again.
    pub(super) fn carried<'a>(
        &'a self,
        now: &'a Now,
    ) -> impl Iterator<Item = (Role, MachineId)> + 'a {
        let ends = |role, on| self.was_left(role) && now.replaces(on).is_some();
        let tasks = self.tasks().filter(move |(role, on)| !ends(*role, *on));
        tasks.map(|(role, on)| (role, now.at(on)))
    }

    /// Each replica with each machine that had its place before another one: that
    /// machine can still hold a store of it.
    pub fn formers(&self) -> impl Iterator<Item = (Role, MachineId)> + '_ {
        let replicas = self.places.iter();
        let replicas = replicas.filter(|(seat, _)| !seat.role.keeps_nothing());
        replicas.flat_map(|(seat, on)| {
            let now = on.last();
            let before = on.iter().filter(move |on| Some(*on) != now);
            before.map(|on| (seat.task(), *on))
        })
    }

    /// Whether the journal needs none of the disks that its cell lost, as its
    /// leader (`members`) and the machines (`reports`) show it now:
    ///
    /// - It is not in a move: until a move ends, a new leader needs the nodes
    ///   before it too.
    /// - Most matchmakers in force run. Without them no node can lead the
    ///   journal any more, and no other set can take their place.
    /// - No more nodes in force are lost than the quorum system tolerates. An
    ///   acceptor grid that lost one column still answers its leader, and no
    ///   other node can lead it.
    ///
    /// It says nothing about the leader: a read shows that there is one.
    #[must_use]
    pub fn healed(&self, members: &Members, reports: &[Report]) -> bool {
        let runs = |role: Role, on: MachineId| {
            let task = Task {
                tenant: self.tenant,
                journal: self.journal,
                role,
            };
            let name = task.name();
            reports.iter().any(|report| {
                report.machine == on && report.tasks.get(&name) == Some(&TaskHealth::Runs)
            })
        };
        let set = members.matchmakers.members();
        let matchmakers = self.matchmakers.all();
        let matchmakers = matchmakers
            .filter(|(id, on)| set.contains(id) && runs(Role::Matchmaker(*id), *on))
            .count();
        let nodes = self.nodes.all();
        let nodes = nodes
            .filter(|(id, on)| members.members.contains(id) && runs(Role::Node(*id), *on))
            .count();
        let holds = |quorum: QuorumSystem, all: usize, left: usize| {
            all.saturating_sub(left) <= quorum.tolerated_failures(all)
        };
        !members.moving
            && holds(QuorumSystem::Majority, set.len(), matchmakers)
            && holds(self.shape.quorum, members.members.len(), nodes)
    }

    /// The ids of the tasks that have one.
    pub(super) fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        let nodes = self.nodes.ids().map(TaskId::raw);
        let matchmakers = self.matchmakers.ids().map(TaskId::raw);
        let controllers = self.controllers.keys().map(|id| id.raw());
        nodes.chain(matchmakers).chain(controllers)
    }

    /// The first free id after this booking, when each of its ids is new:
    /// not below `next`, there once, and not above [`LAST_ID`].
    pub(super) fn ids_from(&self, next: u64) -> Result<u64, Fault> {
        free_after(self.ids(), next)
    }

    /// Checks a booking at its birth: [`Booking::check`], with at most
    /// [`Shape::SPARES`] spares of each kind, [`Shape::CONTROLLERS`]
    /// controllers, and one machine for each task with an index.
    pub(super) fn check_birth(&self, usable: impl Fn(MachineId) -> bool) -> Result<(), Fault> {
        let spares = self.nodes.spares.len().max(self.matchmakers.spares.len());
        if spares > Shape::SPARES
            || !self.nodes.left.is_empty()
            || !self.matchmakers.left.is_empty()
            || self.withdrawals != 0
            || self.controllers.len() != Shape::CONTROLLERS
            || self.places.values().any(|on| on.len() != 1)
        {
            return Err(Fault::WrongCount);
        }
        self.check(usable)
    }

    /// Checks the counts that hold for the whole life of a booking, and that
    /// tasks of one role are on different machines that are all `usable`.
    pub(super) fn check(&self, usable: impl Fn(MachineId) -> bool) -> Result<(), Fault> {
        if !self.shape.valid()
            || self.nodes.members.len() != self.shape.members()
            || self.matchmakers.members.len() != Shape::MATCHMAKERS
            || !self.nodes.valid()
            || !self.matchmakers.valid()
            || self.withdrawals
                < (self.nodes.withdrawn.len() + self.matchmakers.withdrawn.len()) as u64
            || self.controllers.len() < Shape::CONTROLLERS
            || !self.places.keys().copied().eq(self.shape.index_seats())
            || self.places.values().any(Vec::is_empty)
        {
            return Err(Fault::WrongCount);
        }
        let mut roles = BTreeSet::new();
        for (role, machine) in self.tasks() {
            if !roles.insert((role.name(), machine)) {
                return Err(Fault::SharedMachine);
            }
            if !usable(machine) {
                return Err(Fault::NotInService(machine));
            }
        }
        if let Some(machine) = self.former_members().find(|on| !usable(*on)) {
            return Err(Fault::NotInService(machine));
        }
        Ok(())
    }
}

/// The first free id after `ids`, when each of them is new: not below `next`,
/// there once, and not above [`LAST_ID`].
pub(super) fn free_after(ids: impl Iterator<Item = u64>, next: u64) -> Result<u64, Fault> {
    let mut seen = BTreeSet::new();
    for id in ids {
        if !(next..=LAST_ID).contains(&id) || !seen.insert(id) {
            return Err(Fault::UsedId);
        }
    }
    Ok(seen.last().map_or(next, |last| last + 1))
}

/// What a new journal is, before it has a place.
#[derive(Clone, Copy)]
pub(super) struct Wanted {
    pub(super) tenant: TenantId,
    pub(super) journal: JournalId,
    pub(super) shape: Shape,
}

/// Books the journal `wanted` on a team of `machines`, next to the journals
/// of `booked`, with task ids from `next`. `None` when fewer machines answer
/// than the journal has members: `machines` says it for each one. `now` names
/// the machines in service.
///
/// The module gives the rules. The nodes and the matchmakers are on the same
/// team, so a journal has one copyset, not two.
pub(super) fn place<'a>(
    wanted: Wanted,
    machines: impl Iterator<Item = (MachineId, bool)>,
    booked: impl Iterator<Item = &'a Booking> + Clone,
    now: &Now,
    next: u64,
) -> Option<Booking> {
    let loads = Loads::new(machines, booked.clone(), now);
    let team = choose(&loads, booked, now, wanted.shape.members())?;
    let mut members = team.members().to_vec();
    members.sort_by_key(|on| (loads.members(*on), *on));
    let (first, others) = members.split_at(Shape::MATCHMAKERS);
    let others = others.iter().chain(team.spares());
    let mut ids = next..;
    let mut id = || ids.next().expect("a cell never uses every u64");
    let nodes = Seats::born(
        seats(team.members(), || NodeId(id())),
        seats(team.spares(), || NodeId(id())),
    );
    let matchmakers = Seats::born(
        seats(first, || MatchmakerId(id())),
        seats(others.take(Shape::SPARES), || MatchmakerId(id())),
    );
    let mut quiet = Quiet {
        machines: team
            .machines()
            .enumerate()
            .map(|(at, on)| (loads.silent(on), loads.tasks(on), on, at))
            .collect(),
    };
    let with_data = nodes.all().map(|(_, on)| on);
    quiet.add(with_data.chain(matchmakers.all().map(|(_, on)| on)));
    let mut places = BTreeMap::new();
    let mut place = |(role, count): (IndexRole, u32), on: Vec<MachineId>| {
        let on = (0..count).zip(on);
        places.extend(on.map(|(index, on)| (IndexSeat { role, index }, vec![on])));
    };
    let (replicas, others): (Vec<_>, Vec<_>) =
        (wanted.shape.counts()).partition(|(role, _)| *role == IndexRole::Replica);
    for (role, count) in replicas {
        place((role, count), quiet.last(usize::try_from(count).ok()?));
    }
    let controllers = seats(&quiet.take(Shape::CONTROLLERS), || NodeId(id()));
    for (role, count) in others {
        place((role, count), quiet.take(usize::try_from(count).ok()?));
    }
    Some(Booking {
        tenant: wanted.tenant,
        journal: wanted.journal,
        shape: wanted.shape,
        nodes,
        matchmakers,
        controllers,
        places,
        withdrawals: 0,
    })
}

/// A new task on each of `machines`. The spares keep the order of the team:
/// the controller of a journal takes the first spare first, so the journals
/// of a team heal on the same machine and stay one copyset. The new spares after that
/// can be on different machines ([`Command::Replace`](super::Command::Replace)).
fn seats<'a, I: Ord>(
    machines: impl IntoIterator<Item = &'a MachineId>,
    mut id: impl FnMut() -> I,
) -> BTreeMap<I, MachineId> {
    machines.into_iter().map(|on| (id(), *on)).collect()
}

/// The machines of a team, to find the ones with the fewest tasks.
struct Quiet {
    /// Whether the machine is silent, its tasks, its id, and its place in the
    /// team.
    machines: Vec<(bool, usize, MachineId, usize)>,
}

impl Quiet {
    /// Counts one more task on each of `on`.
    fn add(&mut self, on: impl Iterator<Item = MachineId>) {
        for on in on {
            let mut machines = self.machines.iter_mut();
            if let Some((_, tasks, ..)) = machines.find(|(_, _, one, _)| *one == on) {
                *tasks += 1;
            }
        }
    }

    /// The machines for `count` tasks of one role: the ones that answer first,
    /// then the ones with the fewest tasks. It counts the new tasks.
    fn take(&mut self, count: usize) -> Vec<MachineId> {
        self.machines.sort_unstable();
        self.first(count)
    }

    /// As [`Quiet::take`], with the later ones of the team first on a tie.
    fn last(&mut self, count: usize) -> Vec<MachineId> {
        self.machines
            .sort_unstable_by_key(|(silent, tasks, _, at)| (*silent, *tasks, Reverse(*at)));
        self.first(count)
    }

    fn first(&mut self, count: usize) -> Vec<MachineId> {
        let taken = self.machines.iter_mut().take(count);
        taken
            .map(|(_, tasks, on, _)| {
                *tasks += 1;
                *on
            })
            .collect()
    }
}
