//! The description of a journal: what `open` answers, and the
//! configuration that each of its tasks runs with.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use paros_journal::config::{Address, JournalConfig, Role};

use super::bytes::{Reader, Writer};
use super::id::MachineId;
use super::machine::Task;
use super::placement::Booking;
use super::plan::WriteLimits;
use super::shape::IndexRole;

/// A booking with the addresses of its machines: enough to run a task of
/// the journal, or to open a handle on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description {
    booking: Booking,
    sockets: BTreeMap<MachineId, SocketAddr>,
    limits: WriteLimits,
}

impl Description {
    /// The description, or `None` when `booking` has a wrong shape or a
    /// machine with no address, when a task with an index has two addresses, or
    /// when `limits` are not valid.
    pub(super) fn new(
        booking: Booking,
        sockets: BTreeMap<MachineId, SocketAddr>,
        limits: WriteLimits,
    ) -> Option<Self> {
        booking.check(|on| sockets.contains_key(&on)).ok()?;
        booking.ids_from(1).ok()?;
        let one_address = |on: &Vec<MachineId>| {
            let mut pairs = on.windows(2);
            pairs.all(|pair| sockets.get(&pair[0]) == sockets.get(&pair[1]))
        };
        if !booking.places.values().all(one_address) {
            return None;
        }
        limits.valid().then_some(Self {
            booking,
            sockets,
            limits,
        })
    }

    /// The ids of the journal and the machines that carry it.
    #[must_use]
    pub fn booking(&self) -> &Booking {
        &self.booking
    }

    /// The address of each machine that carries the journal.
    #[must_use]
    pub fn machines(&self) -> &BTreeMap<MachineId, SocketAddr> {
        &self.sockets
    }

    /// The configuration of the journal. This is the one place that builds
    /// a configuration from the state of a cell.
    ///
    /// It carries no quorum system: paros-journal runs each journal on a
    /// majority, and [`Shape::CELL`](super::Shape::CELL) is one.
    ///
    /// The address of a task is `ip:port/task`, on the one runtime of its
    /// machine (the form of `address` in paros-journal-moonpool), with
    /// [`Task::name`].
    #[must_use]
    pub fn config(&self) -> JournalConfig {
        let booking = &self.booking;
        let at = |role: Role, machine: MachineId| {
            let task = Task {
                tenant: booking.tenant,
                journal: booking.journal,
                role,
            };
            Address(format!("{}/{}", self.sockets[&machine], task.name()))
        };
        // Each machine of a task with an index has the same address, so the last
        // one names the task as well as the others.
        let places = |wanted: IndexRole| {
            let places = booking.places.iter();
            let places = places.filter(move |(seat, _)| seat.role == wanted);
            places.filter_map(|(seat, on)| Some(at(seat.task(), *on.last()?)))
        };
        let nodes = booking.nodes.all();
        let matchmakers = booking.matchmakers.all();
        let controllers = booking.controllers.iter();
        let mut config = JournalConfig::new(
            booking.journal,
            nodes.map(|(id, on)| (id, at(Role::Node(id), on))),
            matchmakers.map(|(id, on)| (id, at(Role::Matchmaker(id), on))),
        )
        .with_writer_mode(booking.writers)
        .with_members(booking.nodes.members.keys().copied())
        .with_matchmaker_members(booking.matchmakers.members.keys().copied())
        .with_controllers(controllers.map(|(id, on)| (*id, at(Role::Controller(*id), *on))))
        .with_proxy_leaders(places(IndexRole::ProxyLeader))
        .with_batchers(places(IndexRole::Batcher), places(IndexRole::Unbatcher));
        config.tunables = self.limits.tunables();
        config
    }

    /// The description in bytes.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.limits(self.limits);
        out.booking(&self.booking);
        out.sockets(&self.sockets);
        out.finish()
    }

    /// The description in `bytes`, or `None` when they hold none.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let limits = input.limits()?;
        let (booking, sockets) = (input.booking()?, input.sockets()?);
        input.end()?;
        Self::new(booking, sockets, limits)
    }
}
