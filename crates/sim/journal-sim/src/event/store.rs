//! What the store of a node or of a matchmaker writes and reads back, as
//! the event stream holds it.
//!
//! The wrappers of the runner translate each write and each boot image of
//! the system under test into these types, and the judge of the stores
//! ([`crate::judge::stores`]) compares the two. A value with no order (a
//! command, a folded state, a configuration) is a fingerprint: two equal
//! ones are the same value.

use std::collections::BTreeMap;

use super::{Ballot, DamagedRecord, VoteRecord};

/// One write of a node to its store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeWrite {
    /// The promise of the acceptor.
    Promise(Ballot),
    /// A vote of the acceptor at a slot, over any vote it held there.
    Vote(VoteRecord),
    /// The value that the replica learned at a slot.
    Learned(VoteRecord),
    /// The floor of the acceptor: it keeps no vote below this slot.
    AcceptorFloor(u64),
    /// The chosen index of the replica.
    ChosenIndex(u64),
    /// The replica drops its learned records below `floor`, and keeps what
    /// they folded to.
    Trim {
        /// The first slot whose learned record it keeps.
        floor: u64,
        /// A fingerprint of the state that the slots below fold to, `None`
        /// for the state of a new journal.
        state: Option<u64>,
        /// The replica took the state from a peer, so each slot below the
        /// floor is chosen too.
        jump: bool,
    },
    /// The registration fence.
    Fence(Ballot),
    /// The highest ballot that the node won.
    Won(Ballot),
    /// The retire mark.
    Retire(bool),
    /// A fingerprint of the stored configuration.
    Config(u64),
}

/// What a node read back from its store at a boot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeImage {
    /// A fingerprint of the identity mark: what the program formatted the
    /// store with.
    pub identity: u64,
    /// The id of the node in the ballots that it owns, in a journal with
    /// matchmakers. `None` without them: no node then notes the ballot it won.
    pub owner: Option<u64>,
    /// The promise.
    pub promise: Ballot,
    /// The floor of the acceptor.
    pub acceptor_floor: u64,
    /// The votes that it read.
    pub votes: Vec<VoteRecord>,
    /// The votes that it reports damaged.
    pub damaged_votes: Vec<DamagedRecord>,
    /// The floor of the replica.
    pub floor: u64,
    /// A fingerprint of the state that the slots below the floor of the
    /// replica fold to, `None` for the state of a new journal.
    pub state: Option<u64>,
    /// The node reports that state damaged.
    pub state_damaged: bool,
    /// The floor that the scalars hold, when the node reports the state that
    /// it wrote at that floor damaged: `state` is then the one below it that
    /// the node learned again, or damaged too.
    pub lost: Option<u64>,
    /// The learned records that it read.
    pub learned: Vec<VoteRecord>,
    /// The slots whose learned record it reports damaged.
    pub damaged_learned: Vec<u64>,
    /// The chosen index.
    pub chosen: Option<u64>,
    /// The registration fence.
    pub fence: Ballot,
    /// The highest ballot that the node won.
    pub won: Ballot,
    /// The retire mark.
    pub retire: bool,
    /// A fingerprint of the stored configuration.
    pub config: Option<u64>,
}

/// The scalars of a matchmaker.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MatchmakerScalars {
    /// The generation of its set.
    pub generation: u64,
    /// Its GC watermark.
    pub watermark: Ballot,
    /// A fingerprint of its other scalars: the phase, the successor, the
    /// decree, the bootstraps and the retired nodes.
    pub rest: u64,
}

/// One write of a matchmaker to its store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MatchmakerWrite {
    /// The registration at a ballot, with a fingerprint of its record.
    Register(Ballot, u64),
    /// The GC watermark: the matchmaker keeps no registration below it.
    Watermark(Ballot),
    /// The scalars.
    Scalars(MatchmakerScalars),
    /// The registry of a new generation, in the place of the one before.
    Install {
        /// The scalars after the install.
        scalars: MatchmakerScalars,
        /// The registrations, each with a fingerprint of its record.
        registrations: BTreeMap<Ballot, u64>,
    },
}

/// What a matchmaker holds in its store.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MatchmakerImage {
    /// Its scalars.
    pub scalars: MatchmakerScalars,
    /// Its registrations, each with a fingerprint of its record.
    pub registrations: BTreeMap<Ballot, u64>,
}
