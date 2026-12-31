//! The bytes of every value of a cell that leaves a machine: a version,
//! then little-endian fields. The format is version 4: it is not frozen.
//!
//! A reader is total: bytes that hold no value give `None`, never a panic.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr, SocketAddrV6};

use paros_consensus::journal::JournalId;
use paros_consensus::membership::QuorumSystem;

use super::id::{MachineId, TaskId, TenantId};
use super::placement::{Booking, Seats};
use super::plan::WriteLimits;
use super::shape::{IndexRole, IndexSeat, Shape};

const VERSION: u8 = 4;

pub(crate) struct Writer(Vec<u8>);

impl Writer {
    pub(crate) fn new() -> Self {
        Self(vec![VERSION])
    }

    pub(crate) fn finish(self) -> Vec<u8> {
        self.0
    }

    pub(crate) fn u8(&mut self, value: u8) {
        self.0.push(value);
    }

    pub(crate) fn u32(&mut self, value: u32) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    pub(crate) fn u64(&mut self, value: u64) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    pub(crate) fn u128(&mut self, value: u128) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    /// A count, before that many values.
    pub(crate) fn count(&mut self, count: usize) {
        self.u32(u32::try_from(count).expect("a count of a cell fits a u32"));
    }

    pub(crate) fn bytes(&mut self, bytes: &[u8]) {
        self.count(bytes.len());
        self.0.extend_from_slice(bytes);
    }

    pub(crate) fn socket(&mut self, socket: SocketAddr) {
        match socket {
            SocketAddr::V4(socket) => {
                self.u8(4);
                self.0.extend_from_slice(&socket.ip().octets());
            }
            SocketAddr::V6(socket) => {
                self.u8(6);
                self.0.extend_from_slice(&socket.ip().octets());
                self.u32(socket.flowinfo());
                self.u32(socket.scope_id());
            }
        }
        self.0.extend_from_slice(&socket.port().to_le_bytes());
    }

    /// An id, or none.
    pub(crate) fn optional(&mut self, id: Option<u64>) {
        self.u8(u8::from(id.is_some()));
        if let Some(id) = id {
            self.u64(id);
        }
    }

    pub(crate) fn text(&mut self, text: &str) {
        self.bytes(text.as_bytes());
    }

    pub(crate) fn limits(&mut self, limits: WriteLimits) {
        self.u32(limits.records);
        self.u32(limits.bytes);
    }

    pub(crate) fn machines(&mut self, machines: &BTreeSet<MachineId>) {
        self.count(machines.len());
        for machine in machines {
            self.u64(machine.0);
        }
    }

    pub(crate) fn sockets(&mut self, sockets: &BTreeMap<MachineId, SocketAddr>) {
        self.count(sockets.len());
        for (machine, socket) in sockets {
            self.u64(machine.0);
            self.socket(*socket);
        }
    }

    fn seats<I: TaskId>(&mut self, seats: &BTreeMap<I, MachineId>) {
        self.count(seats.len());
        for (id, machine) in seats {
            self.u64(id.raw());
            self.u64(machine.0);
        }
    }

    fn kind<I: TaskId>(&mut self, seats: &Seats<I>) {
        self.seats(&seats.members);
        self.seats(&seats.spares);
        self.ids(&seats.left);
        self.ids(&seats.withdrawn);
    }

    fn ids<I: TaskId>(&mut self, ids: &BTreeSet<I>) {
        self.count(ids.len());
        for id in ids {
            self.u64(id.raw());
        }
    }

    /// The id and the machine of a new task, or none.
    pub(super) fn seat<I: TaskId>(&mut self, seat: Option<(I, MachineId)>) {
        self.optional(seat.map(|(id, _)| id.raw()));
        if let Some((_, on)) = seat {
            self.u64(on.0);
        }
    }

    pub(crate) fn booking(&mut self, booking: &Booking) {
        self.u64(booking.tenant.0);
        self.u64(booking.journal.0);
        self.shape(&booking.shape);
        self.kind(&booking.nodes);
        self.kind(&booking.matchmakers);
        self.seats(&booking.controllers);
        self.count(booking.places.values().map(Vec::len).sum());
        for (seat, on) in &booking.places {
            for machine in on {
                self.index_seat(*seat);
                self.u64(machine.0);
            }
        }
        self.u64(booking.withdrawals);
    }

    fn shape(&mut self, shape: &Shape) {
        match shape.quorum {
            QuorumSystem::Majority => self.u8(0),
            QuorumSystem::Grid { rows, cols } => {
                self.u8(1);
                self.count(rows);
                self.count(cols);
            }
        }
        self.count(shape.counts().count());
        for (role, count) in shape.counts() {
            self.u8(role.tag());
            self.u32(count);
        }
    }

    fn index_seat(&mut self, seat: IndexSeat) {
        self.u8(seat.role.tag());
        self.u32(seat.index);
    }

    /// Tasks with an index, in order.
    pub(crate) fn index_seats(&mut self, seats: &BTreeSet<IndexSeat>) {
        self.count(seats.len());
        for seat in seats {
            self.index_seat(*seat);
        }
    }

    /// The new machine of each task with an index, in order.
    pub(crate) fn new_places(&mut self, places: &BTreeMap<IndexSeat, MachineId>) {
        self.count(places.len());
        for (seat, on) in places {
            self.index_seat(*seat);
            self.u64(on.0);
        }
    }
}

pub(crate) struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    /// A reader after the version of `bytes`.
    pub(crate) fn new(bytes: &'a [u8]) -> Option<Self> {
        let mut reader = Self(bytes);
        (reader.u8()? == VERSION).then_some(reader)
    }

    /// `Some` when nothing is left.
    pub(crate) fn end(&self) -> Option<()> {
        self.0.is_empty().then_some(())
    }

    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }

    pub(crate) fn u8(&mut self) -> Option<u8> {
        self.take::<1>().map(|[byte]| byte)
    }

    /// A byte that is 0 or 1.
    pub(crate) fn flag(&mut self) -> Option<bool> {
        match self.u8()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    pub(crate) fn u32(&mut self) -> Option<u32> {
        self.take().map(u32::from_le_bytes)
    }

    pub(crate) fn u64(&mut self) -> Option<u64> {
        self.take().map(u64::from_le_bytes)
    }

    pub(crate) fn u128(&mut self) -> Option<u128> {
        self.take().map(u128::from_le_bytes)
    }

    pub(crate) fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = usize::try_from(self.u32()?).ok()?;
        let (head, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(head)
    }

    pub(crate) fn text(&mut self) -> Option<&'a str> {
        std::str::from_utf8(self.bytes()?).ok()
    }

    pub(crate) fn socket(&mut self) -> Option<SocketAddr> {
        let port = |input: &mut Self| input.take().map(u16::from_le_bytes);
        match self.u8()? {
            4 => {
                let ip = IpAddr::from(self.take::<4>()?);
                Some(SocketAddr::new(ip, port(self)?))
            }
            6 => {
                let ip = self.take::<16>()?.into();
                let (flow, scope) = (self.u32()?, self.u32()?);
                Some(SocketAddrV6::new(ip, port(self)?, flow, scope).into())
            }
            _ => None,
        }
    }

    /// An id, or none.
    #[expect(
        clippy::option_option,
        reason = "as in every reader, the outer option says whether the bytes hold a value"
    )]
    pub(crate) fn optional<I>(&mut self, id: impl Fn(u64) -> I) -> Option<Option<I>> {
        if self.flag()? {
            Some(Some(id(self.u64()?)))
        } else {
            Some(None)
        }
    }

    pub(crate) fn limits(&mut self) -> Option<WriteLimits> {
        let limits = WriteLimits {
            records: self.u32()?,
            bytes: self.u32()?,
        };
        limits.valid().then_some(limits)
    }

    pub(crate) fn sockets(&mut self) -> Option<BTreeMap<MachineId, SocketAddr>> {
        self.map(|input| Some((MachineId(input.u64()?), input.socket()?)))
    }

    /// The values that a count announces, each read by `one`. A repeated
    /// key is no value.
    pub(crate) fn map<K: Ord, V>(
        &mut self,
        mut one: impl FnMut(&mut Self) -> Option<(K, V)>,
    ) -> Option<BTreeMap<K, V>> {
        let mut map = BTreeMap::new();
        for _ in 0..self.u32()? {
            let (key, value) = one(self)?;
            if map.insert(key, value).is_some() {
                return None;
            }
        }
        Some(map)
    }

    /// The values that a count announces, each read by `one`, in their order.
    pub(crate) fn list<V>(
        &mut self,
        mut one: impl FnMut(&mut Self) -> Option<V>,
    ) -> Option<Vec<V>> {
        (0..self.u32()?).map(|_| one(self)).collect()
    }

    pub(crate) fn machines(&mut self) -> Option<BTreeSet<MachineId>> {
        let machines = self.map(|input| Some((MachineId(input.u64()?), ())))?;
        Some(machines.into_keys().collect())
    }

    fn seats<I: TaskId>(&mut self) -> Option<BTreeMap<I, MachineId>> {
        self.map(|input| Some((I::from_raw(input.u64()?), MachineId(input.u64()?))))
    }

    fn kind<I: TaskId>(&mut self) -> Option<Seats<I>> {
        let (members, spares) = (self.seats()?, self.seats()?);
        let (left, withdrawn) = (self.ids()?, self.ids()?);
        Some(Seats {
            members,
            spares,
            left,
            withdrawn,
        })
    }

    fn ids<I: TaskId>(&mut self) -> Option<BTreeSet<I>> {
        let ids = self.map(|input| Some((I::from_raw(input.u64()?), ())))?;
        Some(ids.into_keys().collect())
    }

    /// The id and the machine of a new task, or none.
    #[expect(
        clippy::option_option,
        reason = "as in every reader, the outer option says whether the bytes hold a value"
    )]
    pub(super) fn seat<I: TaskId>(&mut self) -> Option<Option<(I, MachineId)>> {
        match self.optional(I::from_raw)? {
            Some(id) => Some(Some((id, MachineId(self.u64()?)))),
            None => Some(None),
        }
    }

    pub(crate) fn booking(&mut self) -> Option<Booking> {
        Some(Booking {
            tenant: TenantId(self.u64()?),
            journal: JournalId(self.u64()?),
            shape: self.shape()?,
            nodes: self.kind()?,
            matchmakers: self.kind()?,
            controllers: self.seats()?,
            places: self.places()?,
            withdrawals: self.u64()?,
        })
    }

    fn shape(&mut self) -> Option<Shape> {
        let size = |input: &mut Self| usize::try_from(input.u32()?).ok();
        let quorum = match self.u8()? {
            0 => QuorumSystem::Majority,
            1 => QuorumSystem::grid(size(self)?, size(self)?),
            _ => return None,
        };
        let mut shape = Shape::new(quorum);
        let mut last = None;
        for _ in 0..self.u32()? {
            let role = IndexRole::from_tag(self.u8()?)?;
            let count = self.u32()?;
            if count == 0 || last >= Some(role) {
                return None;
            }
            last = Some(role);
            shape = shape.with(role, count);
        }
        Some(shape)
    }

    fn index_seat(&mut self) -> Option<IndexSeat> {
        Some(IndexSeat {
            role: IndexRole::from_tag(self.u8()?)?,
            index: self.u32()?,
        })
    }

    /// Tasks with an index. A repeated one, or one out of order, is no value.
    pub(crate) fn index_seats(&mut self) -> Option<BTreeSet<IndexSeat>> {
        let mut seats = BTreeSet::new();
        for _ in 0..self.u32()? {
            let seat = self.index_seat()?;
            if seats.last() >= Some(&seat) {
                return None;
            }
            seats.insert(seat);
        }
        Some(seats)
    }

    /// The new machine of each task with an index. A repeated task, or one out
    /// of order, is no value.
    pub(crate) fn new_places(&mut self) -> Option<BTreeMap<IndexSeat, MachineId>> {
        let mut places = BTreeMap::new();
        for _ in 0..self.u32()? {
            let (seat, on) = (self.index_seat()?, MachineId(self.u64()?));
            if places
                .last_key_value()
                .is_some_and(|(last, _)| *last >= seat)
            {
                return None;
            }
            places.insert(seat, on);
        }
        Some(places)
    }

    /// The machines of the tasks with an index, in the order of the tasks.
    fn places(&mut self) -> Option<BTreeMap<IndexSeat, Vec<MachineId>>> {
        let mut places: BTreeMap<IndexSeat, Vec<MachineId>> = BTreeMap::new();
        for _ in 0..self.u32()? {
            let (seat, machine) = (self.index_seat()?, MachineId(self.u64()?));
            if places
                .last_key_value()
                .is_some_and(|(last, _)| *last > seat)
            {
                return None;
            }
            places.entry(seat).or_default().push(machine);
        }
        Some(places)
    }
}
