//! The plan of a cell: what `cell init` gives to each first machine.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;

use paros_journal::config::Tunables;

use super::bytes::{Reader, Writer};
use super::id::MachineId;
use super::placement::MEMBERS;

/// The size of the largest write, the same for every journal of the cell.
///
/// The cell chooses it once, when it is formed: the network of a machine
/// sizes its frames from it, and refuses a journal with a larger write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteLimits {
    /// The most records of one write.
    pub records: u32,
    /// The most bytes of the records of one write.
    pub bytes: u32,
}

impl WriteLimits {
    /// 1,024 records and 10 MB, the default limits of a journal.
    pub const DEFAULT: Self = Self {
        records: 1024,
        bytes: 10_000_000,
    };

    /// The largest limits that a cell takes. A page of a journal holds many
    /// writes, and it must fit one frame of the network.
    pub const MOST: Self = Self {
        records: 16_384,
        bytes: 100_000_000,
    };

    /// Whether a write can carry a record and a byte, inside
    /// [`WriteLimits::MOST`].
    #[must_use]
    pub fn valid(&self) -> bool {
        (1..=Self::MOST.records).contains(&self.records)
            && (1..=Self::MOST.bytes).contains(&self.bytes)
    }

    /// The tunables of a journal with these limits.
    #[must_use]
    pub fn tunables(&self) -> Tunables {
        let size = |limit: u32| usize::try_from(limit).unwrap_or(usize::MAX);
        Tunables {
            write_records: size(self.records),
            write_bytes: size(self.bytes),
            ..Tunables::DEFAULT
        }
    }
}

/// The plan of a cell: its first machines and its write limits.
///
/// Every machine holds the same plan. It gives the control journal and the
/// first state of the fold ([`Cell::formed`](super::Cell::formed)), so a
/// machine finds the control journal without a call.
///
/// The plan names each first machine by its **id**, not only by its
/// address. A first machine that loses its disk comes back with a new id:
/// the plan does not name it, so it can never format an empty copy of the
/// control journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    machines: BTreeMap<MachineId, SocketAddr>,
    limits: WriteLimits,
}

/// Why a list of machines is no plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanError {
    /// The plan names fewer than [`MEMBERS`] machines.
    TooFewMachines,
    /// Two machines have the same id or the same address.
    Repeated,
    /// A write limit is zero or above [`WriteLimits::MOST`].
    WriteLimits,
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooFewMachines => write!(f, "a cell starts with {MEMBERS} machines or more"),
            Self::Repeated => f.write_str("two machines have the same id or the same address"),
            Self::WriteLimits => f.write_str("a write limit is zero or too large"),
        }
    }
}

impl std::error::Error for PlanError {}

impl Plan {
    /// The plan of a cell that starts with `machines`.
    ///
    /// # Errors
    ///
    /// `machines` or `limits` give no cell: see [`PlanError`].
    pub fn new(
        machines: impl IntoIterator<Item = (MachineId, SocketAddr)>,
        limits: WriteLimits,
    ) -> Result<Self, PlanError> {
        let named: Vec<(MachineId, SocketAddr)> = machines.into_iter().collect();
        let sockets: BTreeSet<SocketAddr> = named.iter().map(|(_, socket)| *socket).collect();
        let count = named.len();
        let machines: BTreeMap<MachineId, SocketAddr> = named.into_iter().collect();
        if machines.len() != count || sockets.len() != count {
            return Err(PlanError::Repeated);
        }
        if count < MEMBERS {
            return Err(PlanError::TooFewMachines);
        }
        if !limits.valid() {
            return Err(PlanError::WriteLimits);
        }
        Ok(Self { machines, limits })
    }

    /// The first machines, with their addresses.
    #[must_use]
    pub fn machines(&self) -> &BTreeMap<MachineId, SocketAddr> {
        &self.machines
    }

    /// The write limits of every journal of the cell.
    #[must_use]
    pub fn limits(&self) -> WriteLimits {
        self.limits
    }

    /// The plan in bytes: the answer to a machine that registers.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.limits(self.limits);
        out.sockets(&self.machines);
        out.finish()
    }

    /// The plan in `bytes`, or `None` when they hold no plan.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let (limits, machines) = (input.limits()?, input.sockets()?);
        input.end()?;
        Self::new(machines, limits).ok()
    }
}
