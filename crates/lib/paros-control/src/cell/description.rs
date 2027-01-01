//! The description of a journal: what `open` answers, and the
//! configuration that each of its tasks runs with.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_journal::config::{Address, JournalConfig, Place, Role};

use super::bytes::{Reader, Writer};
use super::id::MachineId;
use super::machine::Task;
use super::placement::{Booking, Seats};
use super::plan::WriteLimits;
use super::shape::{IndexRole, IndexSeat};

/// A booking with the addresses of its machines: enough to run a task of
/// the journal, or to open a handle on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description {
    booking: Booking,
    sockets: BTreeMap<MachineId, SocketAddr>,
    /// The machines that lost their disk: another one has their address.
    gone: BTreeSet<MachineId>,
    limits: WriteLimits,
}

impl Description {
    /// The description, or `None` when `booking` has a wrong shape or a
    /// machine with no address, or when `limits` are not valid.
    pub(super) fn new(
        booking: Booking,
        sockets: BTreeMap<MachineId, SocketAddr>,
        limits: WriteLimits,
    ) -> Option<Self> {
        booking.check(|on| sockets.contains_key(&on)).ok()?;
        booking.ids_from(1).ok()?;
        limits.valid().then_some(Self {
            booking,
            sockets,
            gone: BTreeSet::new(),
            limits,
        })
    }

    /// The same description, with the machines that are out of service.
    pub(super) fn with_gone(mut self, gone: impl IntoIterator<Item = MachineId>) -> Self {
        self.gone = gone.into_iter().collect();
        self
    }

    /// Whether this describes the same journal as `other` at a later time
    /// ([`Booking::version`]).
    #[must_use]
    pub fn is_newer(&self, other: &Self) -> bool {
        self.booking.version() > other.booking.version()
    }

    /// The ids of the journal and the machines that carry it.
    #[must_use]
    pub fn booking(&self) -> &Booking {
        &self.booking
    }

    /// The address of each machine that carries the journal, and of each one that
    /// can hold a former store of a replica ([`Booking::formers`]).
    #[must_use]
    pub fn machines(&self) -> &BTreeMap<MachineId, SocketAddr> {
        &self.sockets
    }

    /// The configuration of the journal. This is the one place that builds
    /// a configuration from the state of a cell.
    ///
    /// The address of a task is `ip:port/task`, on the one runtime of its
    /// machine (the form of `address` in paros-journal-moonpool), with
    /// [`Task::name`].
    ///
    /// It names the first members, and each other seat on a machine that is in
    /// service. The machine of a seat that it leaves out lost its disk, so the
    /// task never runs again, or another machine has the seat. A task of this kind
    /// that still runs announces itself, as each node that joins later does. So the
    /// configuration does not grow with each loss, as the booking does: it has at most [`Shape::most_nodes`] nodes and
    /// [`Shape::MOST_MATCHMAKERS`] matchmakers, and the frame of the network has
    /// room for that number.
    ///
    /// [`Shape::most_nodes`]: super::Shape::most_nodes
    /// [`Shape::MOST_MATCHMAKERS`]: super::Shape::MOST_MATCHMAKERS
    #[must_use]
    pub fn config(&self) -> JournalConfig {
        let booking = &self.booking;
        let at = |role, machine| self.address(role, machine);
        let runs = |machine: MachineId| !self.gone.contains(&machine);
        // The last machine of a task has its place.
        let places = |wanted: IndexRole| {
            let places = booking.places.iter();
            let places = places.filter(move |(seat, _)| seat.role == wanted);
            places.filter_map(|(seat, on)| Some(at(seat.task(), *on.last()?)))
        };
        let nodes = named(&booking.nodes, runs);
        let matchmakers = named(&booking.matchmakers, runs);
        let controllers = booking.controllers.iter().filter(|(_, on)| runs(**on));
        let mut config = JournalConfig::new(
            booking.journal,
            nodes.map(|(id, on)| (id, at(Role::Node(id), on))),
            matchmakers.map(|(id, on)| (id, at(Role::Matchmaker(id), on))),
        )
        .with_members(booking.nodes.members.keys().copied())
        .with_quorum(booking.shape.quorum)
        .with_matchmaker_members(booking.matchmakers.members.keys().copied())
        .with_controllers(controllers.map(|(id, on)| (*id, at(Role::Controller(*id), *on))))
        .with_replicas(places(IndexRole::Replica))
        .with_proxy_leaders(places(IndexRole::ProxyLeader))
        .with_batchers(places(IndexRole::Batcher), places(IndexRole::Unbatcher));
        config.tunables = self.limits.tunables();
        self.tell(&config);
        config
    }

    /// Tells `config`, a configuration of this journal, where each task with an
    /// index is now, each node and each matchmaker that a machine in service has, and
    /// each node that must leave, because another machine has its seat.
    /// Every task and every handle that shares its places
    /// ([`JournalConfig::places`]) goes on with the new ones. A place that `config`
    /// knows from a newer description stays.
    pub fn tell(&self, config: &JournalConfig) {
        for (seat, on, generation) in self.booking.holders() {
            let role = seat.task();
            let address = self.address(role, on);
            let place = Place {
                generation,
                address,
            };
            // `false` for a place that `config` knows already.
            let _ = config.move_task(role, place);
        }
        let runs = |machine: MachineId| !self.gone.contains(&machine);
        let nodes = named(&self.booking.nodes, runs).map(|(id, on)| (Role::Node(id), on));
        let matchmakers = named(&self.booking.matchmakers, runs);
        let matchmakers = matchmakers.map(|(id, on)| (Role::Matchmaker(id), on));
        for (role, on) in nodes.chain(matchmakers) {
            config.add_task(role, self.address(role, on));
        }
        for node in &self.booking.nodes.left {
            config.leave_node(*node);
        }
        // A withdrawn first matchmaker keeps its address: it stays out, so that no
        // controller takes it for a spare.
        let matchmakers = &self.booking.matchmakers;
        for matchmaker in matchmakers.left.iter().chain(&matchmakers.withdrawn) {
            config.leave_matchmaker(*matchmaker);
        }
    }

    /// The generation of the place of the task `role`. A task with an id has one
    /// place for ever.
    #[must_use]
    pub fn generation(&self, role: Role) -> u64 {
        let place = IndexSeat::of(role).and_then(|seat| self.booking.places.get(&seat));
        place.map_or(1, |on| on.len() as u64)
    }

    /// The configuration that the task `role` runs with: [`Self::config`], and
    /// the task itself when that leaves it out. A machine answers for the nodes
    /// and the matchmakers that an earlier life of it lost, a machine that was replaced runs its
    /// tasks until it knows, and a machine that was silent goes on with a node whose
    /// seat another one has.
    ///
    /// `None` when the journal has no such task.
    #[must_use]
    pub fn config_of(&self, role: Role) -> Option<JournalConfig> {
        let mut config = self.config();
        if config.address(role).is_none() {
            let (_, on) = self.booking.tasks().find(|(one, _)| *one == role)?;
            let at = self.address(role, on);
            match role {
                Role::Node(id) => drop(config.nodes.insert(id, at)),
                Role::Matchmaker(id) => drop(config.matchmakers.insert(id, at)),
                Role::Controller(id) => drop(config.controllers.insert(id, at)),
                // `config` names each task with an index that a cell books.
                Role::Batcher(_) | Role::Unbatcher(_) | Role::ProxyLeader(_) | Role::Replica(_) => {
                    return None;
                }
            }
        }
        Some(config)
    }

    /// The configuration that the replica `index` runs with on `machine`, which
    /// can have a former store of it: the replica starts at its own address, and
    /// finds the other one in [`JournalConfig::place`].
    ///
    /// `None` when the journal has no such replica, or when `machine` never had it.
    #[must_use]
    pub fn replica_config(&self, index: usize, machine: MachineId) -> Option<JournalConfig> {
        let role = Role::Replica(index);
        let mut had = self.booking.tasks().chain(self.booking.formers());
        if !self.sockets.contains_key(&machine) || !had.any(|one| one == (role, machine)) {
            return None;
        }
        let mut config = self.config();
        config.replicas[index] = self.address(role, machine);
        Some(config)
    }

    fn address(&self, role: Role, machine: MachineId) -> Address {
        let task = Task {
            tenant: self.booking.tenant,
            journal: self.booking.journal,
            role,
        };
        Address(format!("{}/{}", self.sockets[&machine], task.name()))
    }

    /// The description in bytes.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.limits(self.limits);
        out.booking(&self.booking);
        out.sockets(&self.sockets);
        out.machines(&self.gone);
        out.finish()
    }

    /// The description in `bytes`, or `None` when they hold none.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let limits = input.limits()?;
        let (booking, sockets) = (input.booking()?, input.sockets()?);
        let gone = input.machines()?;
        input.end()?;
        if !gone.iter().all(|machine| sockets.contains_key(machine)) {
            return None;
        }
        Some(Self::new(booking, sockets, limits)?.with_gone(gone))
    }
}

/// The seats that a configuration names: see [`Description::config`].
fn named<I: Copy + Ord>(
    seats: &Seats<I>,
    runs: impl Fn(MachineId) -> bool,
) -> impl Iterator<Item = (I, MachineId)> {
    let spares = seats.spares.iter();
    let spares = spares.filter(move |(id, on)| runs(**on) && !seats.left.contains(id));
    let named = seats.members.iter().chain(spares);
    named.map(|(id, on)| (*id, *on))
}
