//! The names and the ids of a cell.
//!
//! A name is for a person, an id is for a machine and a protocol. An id is
//! an address, never an authority: who knows an id gains no right.

use std::fmt;

use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;

/// The most bytes of a [`JournalName`].
pub const NAME_BYTES: usize = 64;

/// The name of a journal: 1 to [`NAME_BYTES`] ASCII letters, digits, `-`,
/// `_` and `.`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JournalName(String);

impl JournalName {
    /// The name in `text`, or `None` when `text` is not a name.
    #[must_use]
    pub fn new(text: &str) -> Option<Self> {
        let good = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte);
        let fits = (1..=NAME_BYTES).contains(&text.len());
        (fits && text.bytes().all(good)).then(|| Self(text.to_owned()))
    }

    /// The name as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for JournalName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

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

/// The id of one request to create a journal: a random value that the
/// client draws once, and keeps for each repeat of the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(pub u128);

/// Where the controller answers calls: the bytes of a reference of the
/// network, which this crate never reads. The reference dies with the
/// process that made it, so it never reaches a later process at the same
/// address.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Service(pub Vec<u8>);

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
