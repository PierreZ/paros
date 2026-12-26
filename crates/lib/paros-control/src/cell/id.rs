//! The names and the ids of a cell.
//!
//! A name is for a person, an id is for a machine and a protocol. An id is
//! an address, never an authority: who knows an id gains no right.
//!
//! The ids of a universe, a cell, a tenant, a journal, a machine and a request are random. The
//! ids of the tasks come from one counter of the cell.

use std::fmt;
use std::str::FromStr;

use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;

/// The most bytes of a [`TenantName`], a [`NamespaceName`] or a [`JournalName`].
pub const NAME_BYTES: usize = 64;

/// Whether `text` is a name: 1 to [`NAME_BYTES`] ASCII letters, digits, `-`,
/// `_` and `.`. A name holds no `/`, so `tenant/namespace/journal`
/// reads one way.
fn is_name(text: &str) -> bool {
    let good = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte);
    (1..=NAME_BYTES).contains(&text.len()) && text.bytes().all(good)
}

macro_rules! name {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(String);

        impl $name {
            /// The name in `text`, or `None` when `text` is not a name.
            #[must_use]
            pub fn new(text: &str) -> Option<Self> {
                is_name(text).then(|| Self(text.to_owned()))
            }

            /// The name as text.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

name! {
    /// The name of a tenant, unique in its cell: 1 to [`NAME_BYTES`] ASCII
    /// letters, digits, `-`, `_` and `.`.
    TenantName
}

impl TenantName {
    /// `paros`, the tenant of the journals that Paros keeps for itself.
    #[must_use]
    pub fn paros() -> Self {
        Self("paros".to_owned())
    }

    /// Whether the name is for Paros alone: `paros`, or one that starts with
    /// `paros-`. No person gets a tenant with it.
    #[must_use]
    pub fn is_reserved(&self) -> bool {
        self.0 == "paros" || self.0.starts_with("paros-")
    }
}

name! {
    /// The name of a namespace, unique in its tenant: 1 to [`NAME_BYTES`]
    /// ASCII letters, digits, `-`, `_` and `.`.
    NamespaceName
}

impl Default for NamespaceName {
    /// `default`, the namespace that each tenant is born with.
    fn default() -> Self {
        Self("default".to_owned())
    }
}

impl NamespaceName {
    /// `cell-<cell id>`, the namespace of the tenant `paros` for the journals
    /// of `cell` itself.
    #[must_use]
    pub fn of_cell(cell: CellId) -> Self {
        Self(format!("cell-{cell}"))
    }

    /// `universe`, the namespace of the tenant `paros` for the journals of the
    /// universe.
    #[must_use]
    pub fn universe() -> Self {
        Self("universe".to_owned())
    }
}

name! {
    /// The name of a journal, unique in its namespace: 1 to [`NAME_BYTES`]
    /// ASCII letters, digits, `-`, `_` and `.`.
    JournalName
}

impl JournalName {
    /// `control`, the control journal of a cell.
    #[must_use]
    pub fn control() -> Self {
        Self("control".to_owned())
    }

    /// `election`, the journal of the election of a cell.
    #[must_use]
    pub fn election() -> Self {
        Self("election".to_owned())
    }

    /// `directory`, the journal of the tenants and of the map of a universe.
    #[must_use]
    pub fn directory() -> Self {
        Self("directory".to_owned())
    }
}

/// The whole name of a namespace. Its text is `tenant/namespace`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NamespacePath {
    /// The tenant.
    pub tenant: TenantName,
    /// The namespace of the tenant.
    pub namespace: NamespaceName,
}

impl NamespacePath {
    /// The namespace `default` of `tenant`.
    #[must_use]
    pub fn default_of(tenant: TenantName) -> Self {
        Self {
            tenant,
            namespace: NamespaceName::default(),
        }
    }

    /// The namespace of the journals of `cell` itself, `paros/cell-<cell id>`.
    #[must_use]
    pub fn of_cell(cell: CellId) -> Self {
        Self {
            tenant: TenantName::paros(),
            namespace: NamespaceName::of_cell(cell),
        }
    }

    /// The namespace of the journals of the universe, `paros/universe`.
    #[must_use]
    pub fn of_universe() -> Self {
        Self {
            tenant: TenantName::paros(),
            namespace: NamespaceName::universe(),
        }
    }
}

impl fmt::Display for NamespacePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.tenant, self.namespace)
    }
}

macro_rules! hex_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        ///
        /// Its text is 16 hexadecimal digits.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(pub u64);

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{:016x}", self.0)
            }
        }

        impl FromStr for $name {
            type Err = BadId;

            fn from_str(text: &str) -> Result<Self, BadId> {
                let digits = text.len() == 16 && text.bytes().all(|b| b.is_ascii_hexdigit());
                let raw = u64::from_str_radix(text, 16).ok();
                raw.filter(|raw| digits && *raw != 0).map(Self).ok_or(BadId)
            }
        }
    };
}

/// A text that is no id of a cell or of a universe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BadId;

impl fmt::Display for BadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an id is 16 hexadecimal digits, as `parosctl status cell' prints it")
    }
}

impl std::error::Error for BadId {}

hex_id! {
    /// The id of a universe, the cells that work together: a random value that
    /// `cell init` draws. Zero is no universe.
    UniverseId
}

hex_id! {
    /// The id of a cell: a random value that `cell init` draws, and that the
    /// cell keeps for ever. Each call to the catalog and to the controller of a
    /// cell carries it. Zero is no cell.
    CellId
}

/// The id of a tenant: a random value that the controller draws, so it stays
/// unique when a tenant moves to another cell. Zero is no tenant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TenantId(pub u64);

/// The id of a machine: a random value that the machine draws once and
/// keeps in its [`Manifest`](super::Manifest). A machine that lost its disk
/// lost its id too: it is a new machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MachineId(pub u64);

impl fmt::Display for MachineId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "machine-{:016x}", self.0)
    }
}

/// The id of one request to create a tenant, a namespace or a journal: a random value that
/// the client draws once, and keeps for each repeat of the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(pub u128);

/// An id of a task inside a journal, as the bytes keep it.
pub(super) trait TaskId: Copy + Ord {
    fn from_raw(raw: u64) -> Self;
    fn raw(self) -> u64;
}

impl TaskId for NodeId {
    fn from_raw(raw: u64) -> Self {
        Self(raw)
    }
    fn raw(self) -> u64 {
        self.0
    }
}

impl TaskId for MatchmakerId {
    fn from_raw(raw: u64) -> Self {
        Self(raw)
    }
    fn raw(self) -> u64 {
        self.0
    }
}
