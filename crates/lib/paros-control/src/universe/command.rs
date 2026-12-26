//! The commands of a universe: the records of the directory journal.

use std::collections::BTreeSet;
use std::fmt;
use std::net::SocketAddr;

use paros_consensus::journal::JournalId;

use crate::cell::bytes::{Reader, Writer};
use crate::cell::{
    Cell, CellId, NamespaceName, NamespacePath, RequestId, TenantId, TenantName, UniverseId,
};
use crate::creation;

/// What the first record of a directory says: the universe with one cell, and the
/// tenant `paros` with its two namespaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Origin {
    /// The universe, from the plan of the cell.
    pub universe: UniverseId,
    /// The cell. It gets every bucket.
    pub cell: CellId,
    /// The addresses of some of its machines.
    pub addresses: BTreeSet<SocketAddr>,
    /// The id of the tenant `paros`, from the plan of the cell.
    pub paros: TenantId,
    /// The catalog of the namespace of the cell.
    pub of_cell: JournalId,
    /// The catalog of `paros/universe`.
    pub of_universe: JournalId,
}

impl Origin {
    /// What the first record of the directory says when `cell` made the universe, or
    /// `None` when the cell does not hold `paros/universe`.
    #[must_use]
    pub fn of(cell: &Cell) -> Option<Self> {
        let catalog = |path| Some(cell.namespace(&path).ok()?.catalog);
        let machines = cell.machines().values();
        let in_service = machines.filter(|one| one.in_service);
        Some(Self {
            universe: cell.universe(),
            cell: cell.id(),
            addresses: in_service.map(|one| one.socket).collect(),
            paros: cell.control().tenant,
            of_cell: catalog(NamespacePath::of_cell(cell.id()))?,
            of_universe: catalog(NamespacePath::of_universe())?,
        })
    }
}

/// A record of the directory journal. Only the controller of the universe writes
/// one, and the fold judges it again where it lands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// The universe is born. The first record, and never another one.
    Begin(Origin),
    /// `request` takes the name `name` for a tenant with the namespace `default`.
    /// Safe to repeat.
    CreateTenant {
        /// The name.
        name: TenantName,
        /// The request of the client.
        request: RequestId,
        /// The id that the controller drew.
        tenant: TenantId,
        /// The id that the controller drew for the catalog of `default`.
        catalog: JournalId,
    },
    /// `request` takes the name `namespace` in a tenant. Safe to repeat.
    CreateNamespace {
        /// The tenant.
        tenant: TenantId,
        /// The name.
        namespace: NamespaceName,
        /// The request of the client.
        request: RequestId,
        /// The id that the controller drew for the catalog.
        catalog: JournalId,
    },
    /// The cell gave the id `from` to another journal before, so the catalog of the
    /// namespace gets the id `to`.
    Change {
        /// The tenant.
        tenant: TenantId,
        /// The namespace.
        namespace: NamespaceName,
        /// The id that the catalog has.
        from: JournalId,
        /// The new id.
        to: JournalId,
    },
    /// The cell holds the namespace: the name is live.
    Finish {
        /// The tenant.
        tenant: TenantId,
        /// The namespace.
        namespace: NamespaceName,
        /// The id of the catalog that the cell booked.
        catalog: JournalId,
    },
    /// The map gives other addresses for a cell. No namespace changes its cell.
    SetAddresses {
        /// The cell.
        cell: CellId,
        /// The addresses that the map has. The fold refuses the record when it has
        /// other ones, so a late record never brings old addresses back.
        from: BTreeSet<SocketAddr>,
        /// The addresses of some of its machines.
        to: BTreeSet<SocketAddr>,
    },
}

/// Why a record changed nothing in the directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The directory has no first record yet.
    Unborn,
    /// The directory has its first record already.
    Born,
    /// The first record has an id that is zero, one id twice, or no address.
    BadOrigin,
    /// The name is for Paros alone.
    ReservedName,
    /// The tenant belongs to Paros: a person creates nothing in it.
    OfParos,
    /// The universe has no such tenant.
    UnknownTenant,
    /// The record gives a cell the addresses that it has, or none.
    SamePlace,
    /// The rules of a creation refuse it.
    Creation(creation::Refusal),
}

impl From<creation::Refusal> for Refusal {
    fn from(refusal: creation::Refusal) -> Self {
        Self::Creation(refusal)
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unborn => "the universe is not born yet",
            Self::Born => "the universe is born already",
            Self::BadOrigin => "the birth of the universe has a bad id or no address",
            Self::ReservedName => "the name is for paros alone",
            Self::OfParos => "the tenant belongs to paros",
            Self::UnknownTenant => "the universe has no such tenant",
            Self::SamePlace => "the cell is at no new address",
            Self::Creation(refusal) => return refusal.fmt(f),
        })
    }
}

impl std::error::Error for Refusal {}

const BEGIN: u8 = 1;
const CREATE_TENANT: u8 = 2;
const CREATE_NAMESPACE: u8 = 3;
const CHANGE: u8 = 4;
const FINISH: u8 = 5;
const SET_ADDRESSES: u8 = 6;

fn write_addresses(out: &mut Writer, addresses: &BTreeSet<SocketAddr>) {
    out.count(addresses.len());
    for address in addresses {
        out.socket(*address);
    }
}

fn read_addresses(input: &mut Reader<'_>) -> Option<BTreeSet<SocketAddr>> {
    let addresses = input.map(|input| Some((input.socket()?, ())))?;
    Some(addresses.into_keys().collect())
}

impl Command {
    /// The bytes of the command in a record.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        match self {
            Self::Begin(origin) => {
                out.u8(BEGIN);
                out.u64(origin.universe.0);
                out.u64(origin.cell.0);
                write_addresses(&mut out, &origin.addresses);
                out.u64(origin.paros.0);
                out.u64(origin.of_cell.0);
                out.u64(origin.of_universe.0);
            }
            Self::CreateTenant {
                name,
                request,
                tenant,
                catalog,
            } => {
                out.u8(CREATE_TENANT);
                out.text(name.as_str());
                out.u128(request.0);
                out.u64(tenant.0);
                out.u64(catalog.0);
            }
            Self::CreateNamespace {
                tenant,
                namespace,
                request,
                catalog,
            } => {
                out.u8(CREATE_NAMESPACE);
                out.u64(tenant.0);
                out.text(namespace.as_str());
                out.u128(request.0);
                out.u64(catalog.0);
            }
            Self::Change {
                tenant,
                namespace,
                from,
                to,
            } => {
                out.u8(CHANGE);
                out.u64(tenant.0);
                out.text(namespace.as_str());
                out.u64(from.0);
                out.u64(to.0);
            }
            Self::Finish {
                tenant,
                namespace,
                catalog,
            } => {
                out.u8(FINISH);
                out.u64(tenant.0);
                out.text(namespace.as_str());
                out.u64(catalog.0);
            }
            Self::SetAddresses { cell, from, to } => {
                out.u8(SET_ADDRESSES);
                out.u64(cell.0);
                write_addresses(&mut out, from);
                write_addresses(&mut out, to);
            }
        }
        out.finish()
    }

    /// The command in `bytes`, or `None` when they hold no command.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let command = match input.u8()? {
            BEGIN => Self::Begin(Origin {
                universe: UniverseId(input.u64()?),
                cell: CellId(input.u64()?),
                addresses: read_addresses(&mut input)?,
                paros: TenantId(input.u64()?),
                of_cell: JournalId(input.u64()?),
                of_universe: JournalId(input.u64()?),
            }),
            CREATE_TENANT => Self::CreateTenant {
                name: TenantName::new(input.text()?)?,
                request: RequestId(input.u128()?),
                tenant: TenantId(input.u64()?),
                catalog: JournalId(input.u64()?),
            },
            CREATE_NAMESPACE => Self::CreateNamespace {
                tenant: TenantId(input.u64()?),
                namespace: NamespaceName::new(input.text()?)?,
                request: RequestId(input.u128()?),
                catalog: JournalId(input.u64()?),
            },
            CHANGE => Self::Change {
                tenant: TenantId(input.u64()?),
                namespace: NamespaceName::new(input.text()?)?,
                from: JournalId(input.u64()?),
                to: JournalId(input.u64()?),
            },
            FINISH => Self::Finish {
                tenant: TenantId(input.u64()?),
                namespace: NamespaceName::new(input.text()?)?,
                catalog: JournalId(input.u64()?),
            },
            SET_ADDRESSES => Self::SetAddresses {
                cell: CellId(input.u64()?),
                from: read_addresses(&mut input)?,
                to: read_addresses(&mut input)?,
            },
            _ => return None,
        };
        input.end()?;
        Some(command)
    }
}
