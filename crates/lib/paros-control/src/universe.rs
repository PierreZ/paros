//! The level above a cell: which cell has a namespace.
//!
//! A universe is a group of cells. Each namespace is in one of them, and the
//! [`Map`] says in which. A client holds the map and calls the cell itself: no
//! proxy is on the path of a call.
//!
//! The map holds no list of the namespaces. A namespace falls in one of
//! [`Bucket::COUNT`] buckets by its name, and a table gives the cell of each
//! bucket. So the map does not grow with the tenants.
//!
//! The [`Directory`] is the fold of the directory journal: the map, and each tenant
//! with its namespaces.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use crate::cell::bytes::{Reader, Writer};
use crate::cell::{CellId, NamespaceName, NamespacePath, TenantName, UniverseId};

pub mod command;
pub mod directory;

pub use command::{Command, Origin, Refusal};
pub use directory::Directory;

/// CRC16-XMODEM, the hash of Redis Cluster.
fn crc16(bytes: &[u8]) -> u16 {
    bytes.iter().fold(0, |crc, byte| {
        (0..8).fold(crc ^ (u16::from(*byte) << 8), |crc, _| {
            let shifted = crc << 1;
            if crc & 0x8000 == 0 {
                shifted
            } else {
                shifted ^ 0x1021
            }
        })
    })
}

/// A part of the namespaces of a universe.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Bucket(u16);

impl Bucket {
    /// How many buckets a universe has. It never changes.
    pub const COUNT: u16 = 16_384;

    /// The first bucket.
    pub const FIRST: Self = Self(0);

    /// The bucket `number`, or `None` when it is not below [`Bucket::COUNT`].
    #[must_use]
    pub fn new(number: u16) -> Option<Self> {
        (number < Self::COUNT).then_some(Self(number))
    }

    /// The bucket of a namespace: the CRC16-XMODEM of the bytes of
    /// `tenant/namespace`, modulo [`Bucket::COUNT`]. This never changes: another
    /// hash loses every namespace.
    #[must_use]
    pub fn of(path: &NamespacePath) -> Self {
        Self(crc16(path.to_string().as_bytes()) % Self::COUNT)
    }

    /// The number of the bucket.
    #[must_use]
    pub fn number(self) -> u16 {
        self.0
    }
}

/// Why a namespace is in a cell that its bucket does not choose.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Reason {
    /// The cell is for this namespace.
    Dedicated,
    /// The cell gets a new version before the others.
    Canary,
    /// The namespace harms the others.
    Quarantine,
    /// The namespace holds journals of Paros itself.
    OfParos,
}

impl Reason {
    const ALL: [Self; 4] = [
        Self::Dedicated,
        Self::Canary,
        Self::Quarantine,
        Self::OfParos,
    ];

    fn tag(self) -> u8 {
        match self {
            Self::Dedicated => 0,
            Self::Canary => 1,
            Self::Quarantine => 2,
            Self::OfParos => 3,
        }
    }

    fn from_tag(tag: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|reason| reason.tag() == tag)
    }
}

/// Which cell has each namespace of a universe, and where the cells are.
///
/// Every cell that the map names has at least one address. The addresses are
/// hints for a first call: a machine of the cell gives the others.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Map {
    universe: UniverseId,
    version: u64,
    /// The first bucket of each run of buckets with one cell. The first run starts
    /// at [`Bucket::FIRST`], and two runs side by side have different cells.
    buckets: BTreeMap<Bucket, CellId>,
    overrides: BTreeMap<NamespacePath, (CellId, Reason)>,
    cells: BTreeMap<CellId, BTreeSet<SocketAddr>>,
}

impl Map {
    /// The map of a `universe` with one `cell`, which has every namespace. Its
    /// version is zero, below the one of each map with a change.
    ///
    /// # Panics
    ///
    /// When there is no address, or an id is zero: a programmer error.
    #[must_use]
    pub fn of_one(
        universe: UniverseId,
        cell: CellId,
        addresses: impl IntoIterator<Item = SocketAddr>,
    ) -> Self {
        let addresses: BTreeSet<SocketAddr> = addresses.into_iter().collect();
        let map = Self {
            universe,
            version: 0,
            buckets: BTreeMap::from([(Bucket::FIRST, cell)]),
            overrides: BTreeMap::from([(NamespacePath::of_cell(cell), (cell, Reason::OfParos))]),
            cells: BTreeMap::from([(cell, addresses)]),
        };
        assert!(map.fits(), "a cell has an id and an address");
        map
    }

    /// The map after one more `cell`, which has no bucket yet and only its own
    /// namespace of the tenant `paros`. `None` when the map has the cell, or when
    /// the cell has no address or no id.
    #[must_use]
    pub fn with_cell(
        &self,
        cell: CellId,
        addresses: impl IntoIterator<Item = SocketAddr>,
    ) -> Option<Self> {
        let mut next = self.next();
        let own = (cell, Reason::OfParos);
        next.overrides.insert(NamespacePath::of_cell(cell), own);
        let addresses = addresses.into_iter().collect();
        let is_new = next.cells.insert(cell, addresses).is_none();
        (is_new && next.fits()).then_some(next)
    }

    /// The map after the namespace of the directory went to `cell`. `None` when the map
    /// has no such cell.
    #[must_use]
    pub fn with_universe(&self, cell: CellId) -> Option<Self> {
        if !self.cells.contains_key(&cell) {
            return None;
        }
        let mut next = self.next();
        let home = (cell, Reason::OfParos);
        next.overrides.insert(NamespacePath::of_universe(), home);
        Some(next)
    }

    /// The map after the buckets from `first` to `last`, both included, went to
    /// `cell`. `None` when the map has no such cell, or `last` is below `first`.
    #[must_use]
    pub fn with_buckets(&self, first: Bucket, last: Bucket, cell: CellId) -> Option<Self> {
        if last < first || !self.cells.contains_key(&cell) {
            return None;
        }
        let mut next = self.next();
        if let Some(after) = Bucket::new(last.0 + 1) {
            next.buckets.insert(after, self.cell_of_bucket(after));
        }
        next.buckets.retain(|at, _| *at < first || *at > last);
        next.buckets.insert(first, cell);
        let mut before = None;
        next.buckets
            .retain(|_, cell| before.replace(*cell) != Some(*cell));
        Some(next)
    }

    /// The map after `path` went to `cell` for this `reason`, whatever its bucket
    /// says. `None` when the map has no such cell, or `path` belongs to Paros.
    #[must_use]
    pub fn with_override(&self, path: NamespacePath, cell: CellId, reason: Reason) -> Option<Self> {
        if path.tenant.is_reserved() || !self.cells.contains_key(&cell) {
            return None;
        }
        let mut next = self.next();
        next.overrides.insert(path, (cell, reason));
        Some(next)
    }

    /// The same map, with other `addresses` of `cell`. The version stays, because no
    /// namespace changes its cell. `None` when nothing changes, when there is no
    /// address, or when the map has no such cell.
    #[must_use]
    pub fn with_addresses(&self, cell: CellId, addresses: BTreeSet<SocketAddr>) -> Option<Self> {
        let held = self.cells.get(&cell)?;
        if addresses.is_empty() || *held == addresses {
            return None;
        }
        let mut next = self.clone();
        next.cells.insert(cell, addresses);
        Some(next)
    }

    fn next(&self) -> Self {
        Self {
            version: self.version + 1,
            ..self.clone()
        }
    }

    /// The universe of the map.
    #[must_use]
    pub fn universe(&self) -> UniverseId {
        self.universe
    }

    /// The version. A map with a higher one is newer.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }

    /// The cells, each with the addresses of some of its machines.
    #[must_use]
    pub fn cells(&self) -> &BTreeMap<CellId, BTreeSet<SocketAddr>> {
        &self.cells
    }

    /// The cell that has the namespace `path`, if it exists. The map does not know
    /// whether it does.
    #[must_use]
    pub fn cell_of(&self, path: &NamespacePath) -> CellId {
        let chosen = self.override_of(path);
        chosen.unwrap_or_else(|| self.cell_of_bucket(Bucket::of(path)))
    }

    /// The cell that an override gives to the namespace `path`, if there is one.
    #[must_use]
    pub fn override_of(&self, path: &NamespacePath) -> Option<CellId> {
        self.overrides.get(path).map(|(cell, _)| *cell)
    }

    fn cell_of_bucket(&self, bucket: Bucket) -> CellId {
        let mut runs = self.buckets.range(..=bucket);
        let (_, cell) = runs.next_back().expect("a run starts at the first bucket");
        *cell
    }

    /// Whether the parts fit together.
    fn fits(&self) -> bool {
        let named = self.buckets.values();
        let named = named.chain(self.overrides.values().map(|(cell, _)| cell));
        let runs = self.buckets.values().zip(self.buckets.values().skip(1));
        let mut cells = self.cells.iter();
        self.universe != UniverseId(0)
            && self.buckets.contains_key(&Bucket::FIRST)
            && runs.into_iter().all(|(one, next)| one != next)
            && named.into_iter().all(|cell| self.cells.contains_key(cell))
            && cells.all(|(cell, at)| {
                let own = self.overrides.get(&NamespacePath::of_cell(*cell));
                *cell != CellId(0) && !at.is_empty() && own == Some(&(*cell, Reason::OfParos))
            })
    }

    /// The bytes of the map.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.u64(self.universe.0);
        out.u64(self.version);
        out.count(self.buckets.len());
        for (first, cell) in &self.buckets {
            out.u32(u32::from(first.0));
            out.u64(cell.0);
        }
        out.count(self.overrides.len());
        for (path, (cell, reason)) in &self.overrides {
            out.text(path.tenant.as_str());
            out.text(path.namespace.as_str());
            out.u64(cell.0);
            out.u8(reason.tag());
        }
        out.count(self.cells.len());
        for (cell, addresses) in &self.cells {
            out.u64(cell.0);
            out.count(addresses.len());
            for address in addresses {
                out.socket(*address);
            }
        }
        out.finish()
    }

    /// The map in `bytes`, or `None` when they hold none.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let map = Self {
            universe: UniverseId(input.u64()?),
            version: input.u64()?,
            buckets: input.map(|input| {
                let first = Bucket::new(u16::try_from(input.u32()?).ok()?)?;
                Some((first, CellId(input.u64()?)))
            })?,
            overrides: input.map(|input| {
                let path = NamespacePath {
                    tenant: TenantName::new(input.text()?)?,
                    namespace: NamespaceName::new(input.text()?)?,
                };
                let cell = CellId(input.u64()?);
                Some((path, (cell, Reason::from_tag(input.u8()?)?)))
            })?,
            cells: input.map(|input| {
                let cell = CellId(input.u64()?);
                let addresses = input.map(|input| Some((input.socket()?, ())))?;
                Some((cell, addresses.into_keys().collect()))
            })?,
        };
        input.end()?;
        map.fits().then_some(map)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_hash_is_the_one_of_redis_cluster() {
        assert_eq!(crc16(b"123456789"), 0x31c3);
        assert_eq!(crc16(b""), 0);
        // The slot of the key `foo` in the documentation of Redis Cluster.
        assert_eq!(crc16(b"foo") % Bucket::COUNT, 12_182);
    }
}
