//! The bytes of every value of a cell that leaves a machine: a version,
//! then little-endian fields. The format is version 0: it is not frozen.
//!
//! A reader is total: bytes that hold no value give `None`, never a panic.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use paros_consensus::journal::JournalId;

use super::id::{JournalName, MachineId, TaskId};
use super::placement::{Booking, Seats};
use super::plan::WriteLimits;

const VERSION: u8 = 0;

pub(super) struct Writer(Vec<u8>);

impl Writer {
    pub(super) fn new() -> Self {
        Self(vec![VERSION])
    }

    pub(super) fn finish(self) -> Vec<u8> {
        self.0
    }

    pub(super) fn u8(&mut self, value: u8) {
        self.0.push(value);
    }

    pub(super) fn u32(&mut self, value: u32) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    pub(super) fn u64(&mut self, value: u64) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    pub(super) fn u128(&mut self, value: u128) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    /// A count, before that many values.
    pub(super) fn count(&mut self, count: usize) {
        self.u32(u32::try_from(count).expect("a count of a cell fits a u32"));
    }

    pub(super) fn bytes(&mut self, bytes: &[u8]) {
        self.count(bytes.len());
        self.0.extend_from_slice(bytes);
    }

    pub(super) fn socket(&mut self, socket: SocketAddr) {
        self.bytes(socket.to_string().as_bytes());
    }

    pub(super) fn name(&mut self, name: &JournalName) {
        self.bytes(name.as_str().as_bytes());
    }

    pub(super) fn limits(&mut self, limits: WriteLimits) {
        self.u32(limits.records);
        self.u32(limits.bytes);
    }

    pub(super) fn sockets(&mut self, sockets: &BTreeMap<MachineId, SocketAddr>) {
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

    pub(super) fn booking(&mut self, booking: &Booking) {
        self.u64(booking.journal.0);
        self.seats(&booking.nodes.members);
        self.seats(&booking.nodes.spares);
        self.seats(&booking.matchmakers.members);
        self.seats(&booking.matchmakers.spares);
        self.seats(&booking.controllers);
    }
}

pub(super) struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    /// A reader after the version of `bytes`.
    pub(super) fn new(bytes: &'a [u8]) -> Option<Self> {
        let mut reader = Self(bytes);
        (reader.u8()? == VERSION).then_some(reader)
    }

    /// `Some` when nothing is left.
    pub(super) fn end(&self) -> Option<()> {
        self.0.is_empty().then_some(())
    }

    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }

    pub(super) fn u8(&mut self) -> Option<u8> {
        self.take::<1>().map(|[byte]| byte)
    }

    /// A byte that is 0 or 1.
    pub(super) fn flag(&mut self) -> Option<bool> {
        match self.u8()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    pub(super) fn u32(&mut self) -> Option<u32> {
        self.take().map(u32::from_le_bytes)
    }

    pub(super) fn u64(&mut self) -> Option<u64> {
        self.take().map(u64::from_le_bytes)
    }

    pub(super) fn u128(&mut self) -> Option<u128> {
        self.take().map(u128::from_le_bytes)
    }

    pub(super) fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = usize::try_from(self.u32()?).ok()?;
        let (head, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(head)
    }

    fn text(&mut self) -> Option<&'a str> {
        std::str::from_utf8(self.bytes()?).ok()
    }

    pub(super) fn socket(&mut self) -> Option<SocketAddr> {
        self.text()?.parse().ok()
    }

    pub(super) fn name(&mut self) -> Option<JournalName> {
        JournalName::new(self.text()?)
    }

    pub(super) fn limits(&mut self) -> Option<WriteLimits> {
        let limits = WriteLimits {
            records: self.u32()?,
            bytes: self.u32()?,
        };
        limits.valid().then_some(limits)
    }

    pub(super) fn sockets(&mut self) -> Option<BTreeMap<MachineId, SocketAddr>> {
        self.map(|input| Some((MachineId(input.u64()?), input.socket()?)))
    }

    /// The values that a count announces, each read by `one`. A repeated
    /// key is no value.
    pub(super) fn map<K: Ord, V>(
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

    fn seats<I: TaskId>(&mut self) -> Option<BTreeMap<I, MachineId>> {
        self.map(|input| Some((I::from_raw(input.u64()?), MachineId(input.u64()?))))
    }

    pub(super) fn booking(&mut self) -> Option<Booking> {
        Some(Booking {
            journal: JournalId(self.u64()?),
            nodes: Seats {
                members: self.seats()?,
                spares: self.seats()?,
            },
            matchmakers: Seats {
                members: self.seats()?,
                spares: self.seats()?,
            },
            controllers: self.seats()?,
        })
    }
}
