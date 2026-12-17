//! The identifiers of a journal: journal, leader uuid, client, request, position.

/// The identity of one **journal** (#184, #1402 (remove the tenant from
/// the core)): an independent ordered log with its own ballots, its own
/// chosen prefix and its own store. The core knows no tenant: a crate that
/// wraps the core and serves many owners adds the owner to its own key, and
/// the core names one journal id.
///
/// Random, drawn by the journal's creator (§3.8). **No id is fixed**, and
/// none has a default: `0` means *unset* ([`JournalId::is_set`]). The core
/// never makes a protocol decision on the id: a [`crate::ColocatedNode`]
/// carries it in its [`crate::Config`] for assertions and tracing only, and
/// a batcher keeps one lane per id; routing a message to its journal is the
/// driver's envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JournalId(pub u64);

impl JournalId {
    /// The unset id: refused wherever a journal must be named.
    pub const UNSET: Self = Self(0);

    /// Whether this id names a journal at all (`0` does not).
    #[must_use]
    pub const fn is_set(self) -> bool {
        self.0 != 0
    }
}

// No id has a default and `0` is the only value with a meaning: unset.
const _: () = assert!(!JournalId::UNSET.is_set());
const _: () = assert!(!LeaderUuid::UNSET.is_set());
const _: () = assert!(JournalId(1).is_set());
const _: () = assert!(!ClientId::UNSET.is_set());

/// A single-writer journal's **leader uuid** (#241, `docs/knowledge/concepts/writer-fence.md`):
/// the one fence a `Write` and a `Truncate` are judged against. A
/// 128-bit random value the leader draws for one leadership term, never per
/// process, so a process that wins again fences its own older in-flight
/// writes. Not a secret. Like every id it has no default: `0` is unset and
/// never a leader (§3.8). Invisible to Paxos — the ballot says which
/// *machine* runs a journal's consensus leader, the leader uuid which
/// *client* may write, and the two never meet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct LeaderUuid(pub u128);

impl LeaderUuid {
    /// No leader: what a multi-writer call carries (#241), and what never
    /// leads a single-writer journal.
    pub const UNSET: Self = Self(0);

    /// Whether this names a leader: `0` is unset.
    #[must_use]
    pub(crate) const fn is_set(self) -> bool {
        self.0 != 0
    }
}

impl core::fmt::Display for LeaderUuid {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

/// A **client** of a journal (Compartmentalized Paxos §3.3): the key of the
/// client table, and the party a replica's reply names. Random, drawn by
/// the client for its own life, like a frankenpaxos client pseudonym. `0`
/// is unset: a request of no client, which skips the client table and gets
/// no reply from a replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ClientId(pub u64);

impl ClientId {
    /// No client.
    pub const UNSET: Self = Self(0);

    /// Whether this names a client: `0` is unset.
    #[must_use]
    pub const fn is_set(self) -> bool {
        self.0 != 0
    }
}

/// Where a **client listens** for its replies: opaque bytes that only the
/// driver reads (a network address), carried in each request and in its
/// [`Reply`](crate::contract::reply::Reply). A reply can so reach its client
/// from a replica or an unbatcher that never saw the client's packet, as
/// frankenpaxos carries `clientAddress` in each command id. Empty for a
/// request of no client.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ClientAddress(pub Vec<u8>);

/// A client's id for one request: it grows with each new request of the
/// client, and a re-sent request keeps it. The client table keeps the
/// highest one executed for each client.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RequestId(pub u64);

/// A **position** in a journal (#204): the dense index of an accepted
/// record, assigned at apply. A batch of `n` records accepted at `seq`
/// occupies `[seq, seq + n)`, in one Paxos slot; a refused write, a `Noop`,
/// a control command and a leadership change consume a slot and no `Seq`,
/// so a reader never sees a hole. Slots stay internal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Seq(pub u64);

#[cfg(test)]
mod tests;
