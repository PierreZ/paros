//! The plan of a cell: what `cell init` gives to each first machine.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;

use paros_consensus::journal::JournalId;
use paros_journal::config::Tunables;

use super::bytes::{Reader, Writer};
use super::id::{CellId, MachineId, TenantId, UniverseId};
use super::placement::{self, Booking, Wanted};
use super::shape::Shape;
use super::team::Now;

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

    /// The smallest limits that a cell takes. The control journal has the
    /// limits of the cell, so one write must carry its largest command and
    /// one chunk of a checkpoint, 8 KiB by default.
    pub const LEAST: Self = Self {
        records: 1,
        bytes: 16 * 1024,
    };

    /// Whether the limits are between [`WriteLimits::LEAST`] and
    /// [`WriteLimits::MOST`].
    #[must_use]
    pub fn valid(&self) -> bool {
        (Self::LEAST.records..=Self::MOST.records).contains(&self.records)
            && (Self::LEAST.bytes..=Self::MOST.bytes).contains(&self.bytes)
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

/// The first id that a cell gives to a task. Zero is no id.
pub(super) const FIRST_ID: u64 = 1;

/// The random ids of a new cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellIds {
    /// The universe of the cell.
    pub universe: UniverseId,
    /// The cell.
    pub cell: CellId,
    /// The tenant `paros`.
    pub tenant: TenantId,
    /// The control journal.
    pub control: JournalId,
    /// The journal of the election.
    pub election: JournalId,
    /// The catalog of the namespace of the cell. Nothing books this journal yet: it
    /// is the identity of the namespace.
    pub catalog: JournalId,
}

/// The plan of a cell: its id and the one of its universe, its first machines, its
/// write limits and its own two journals.
///
/// - The **control journal** has one writer, the controller.
/// - The **journal of the election** has many writers: its
///   candidates (`election` of `paros-client`).
///
/// Every machine holds the same plan. It gives the first state of the fold
/// ([`Cell::formed`](super::Cell::formed)), so a machine finds the two
/// journals without a call.
///
/// The plan holds the bookings of the two journals, not only the machines:
/// a later version that places in another way must never move the tasks of a
/// cell that runs.
///
/// The two journals are `control` and `election` of the namespace
/// `cell-<cell id>` of the tenant `paros`.
///
/// The plan also says whether the cell **makes its universe**
/// ([`Cell::begin_universe`](super::Cell::begin_universe)). A cell that joins one
/// has a plan with the same id of the universe, so nothing else tells the two apart.
///
/// The plan names each first machine by its **id**, not only by its
/// address. A first machine that loses its disk comes back with a new id:
/// the plan does not name it, so it can never format an empty copy of the
/// control journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    universe: UniverseId,
    cell: CellId,
    machines: BTreeMap<MachineId, SocketAddr>,
    limits: WriteLimits,
    control: Booking,
    election: Booking,
    catalog: JournalId,
    makes_universe: bool,
}

/// Why a list of machines is no plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanError {
    /// The plan names fewer machines than a journal has members.
    TooFewMachines,
    /// Two machines have the same id or the same address.
    Repeated,
    /// A write limit is below [`WriteLimits::LEAST`] or above
    /// [`WriteLimits::MOST`].
    WriteLimits,
    /// An id is zero, or two journals have the same one.
    BadIds,
    /// A journal of the cell does not fit its machines.
    BadBooking,
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooFewMachines => {
                let least = Shape::CELL.members();
                write!(f, "a cell starts with {least} machines or more")
            }
            Self::Repeated => f.write_str("two machines have the same id or the same address"),
            Self::WriteLimits => f.write_str("a write limit is too small or too large"),
            Self::BadIds => f.write_str("an id of the cell is zero or there two times"),
            Self::BadBooking => f.write_str("a journal of the cell does not fit its machines"),
        }
    }
}

impl std::error::Error for PlanError {}

impl Plan {
    /// The plan of a cell that starts with `machines`. `ids` are random
    /// values.
    ///
    /// `cell init` calls it once and gives the same plan to each machine. The cell
    /// makes the universe of `ids`: see [`Plan::joining`] for one that does not.
    ///
    /// # Errors
    ///
    /// The arguments give no cell: see [`PlanError`].
    pub fn new(
        ids: CellIds,
        machines: impl IntoIterator<Item = (MachineId, SocketAddr)>,
        limits: WriteLimits,
    ) -> Result<Self, PlanError> {
        let named: Vec<(MachineId, SocketAddr)> = machines.into_iter().collect();
        let count = named.len();
        let machines: BTreeMap<MachineId, SocketAddr> = named.into_iter().collect();
        if machines.len() != count {
            return Err(PlanError::Repeated);
        }
        let place = |journal, booked: &[Booking], next| {
            let wanted = Wanted {
                tenant: ids.tenant,
                journal,
                shape: Shape::CELL,
            };
            placement::place(
                wanted,
                machines.keys().map(|id| (*id, true)),
                booked.iter(),
                &Now::default(),
                next,
            )
            .ok_or(PlanError::TooFewMachines)
        };
        let control = place(ids.control, &[], FIRST_ID)?;
        let next = control
            .ids_from(FIRST_ID)
            .map_err(|_| PlanError::BadBooking)?;
        let booked = std::slice::from_ref(&control);
        let election = place(ids.election, booked, next)?;
        let plan = Self {
            universe: ids.universe,
            cell: ids.cell,
            machines,
            limits,
            control,
            election,
            catalog: ids.catalog,
            makes_universe: true,
        };
        plan.check().map(|()| plan)
    }

    /// The same plan, for a cell that joins a universe that is there already.
    #[must_use]
    pub fn joining(self) -> Self {
        Self {
            makes_universe: false,
            ..self
        }
    }

    /// Whether the parts of the plan fit together.
    fn check(&self) -> Result<(), PlanError> {
        let sockets: BTreeSet<&SocketAddr> = self.machines.values().collect();
        if sockets.len() != self.machines.len() {
            return Err(PlanError::Repeated);
        }
        if !self.limits.valid() {
            return Err(PlanError::WriteLimits);
        }
        let (control, election) = (&self.control, &self.election);
        let zero = self.universe == UniverseId(0)
            || self.cell == CellId(0)
            || control.tenant == TenantId(0)
            || control.journal == JournalId(0)
            || election.journal == JournalId(0)
            || self.catalog == JournalId(0);
        let journals = BTreeSet::from([control.journal, election.journal, self.catalog]);
        if zero || journals.len() < 3 || control.tenant != election.tenant {
            return Err(PlanError::BadIds);
        }
        self.next_id().map(|_| ())
    }

    /// The first id that the two journals leave free.
    fn next_id(&self) -> Result<u64, PlanError> {
        let mut next = FIRST_ID;
        for booking in [&self.control, &self.election] {
            next = booking
                .check_birth(|machine| self.machines.contains_key(&machine))
                .and_then(|()| booking.ids_from(next))
                .map_err(|_| PlanError::BadBooking)?;
        }
        Ok(next)
    }

    /// The first id that the tasks of the two journals leave free.
    pub(super) fn free_id(&self) -> u64 {
        self.next_id().expect("a plan was checked")
    }

    /// The id of the universe of the cell.
    #[must_use]
    pub fn universe(&self) -> UniverseId {
        self.universe
    }

    /// The id of the cell.
    #[must_use]
    pub fn cell(&self) -> CellId {
        self.cell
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

    /// The booking of the control journal. Its tenant is `paros`.
    #[must_use]
    pub fn control(&self) -> &Booking {
        &self.control
    }

    /// The booking of the journal of the election.
    #[must_use]
    pub fn election(&self) -> &Booking {
        &self.election
    }

    /// The id of the catalog of the namespace of the cell.
    #[must_use]
    pub fn catalog(&self) -> JournalId {
        self.catalog
    }

    /// Whether the cell makes its universe.
    #[must_use]
    pub fn makes_universe(&self) -> bool {
        self.makes_universe
    }

    /// The plan in bytes, as every machine of the cell serves it.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.u64(self.universe.0);
        out.u64(self.cell.0);
        out.limits(self.limits);
        out.sockets(&self.machines);
        out.booking(&self.control);
        out.booking(&self.election);
        out.u64(self.catalog.0);
        out.u8(u8::from(self.makes_universe));
        out.finish()
    }

    /// The plan in `bytes`, or `None` when they hold no plan.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let plan = Self {
            universe: UniverseId(input.u64()?),
            cell: CellId(input.u64()?),
            limits: input.limits()?,
            machines: input.sockets()?,
            control: input.booking()?,
            election: input.booking()?,
            catalog: JournalId(input.u64()?),
            makes_universe: input.flag()?,
        };
        input.end()?;
        plan.check().ok()?;
        Some(plan)
    }
}
