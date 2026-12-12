//! The four calls of a journal and their answers, as a client of the
//! simulation sees them.
//!
//! These types are the simulation's own. They copy no type of
//! `paros-consensus` or `paros-journal`, so a judge cannot agree with a bug
//! because it shares the code of the bug. The system under test converts
//! them in its client.
//!
//! A journal is a durable, ordered, fenced log. Each record has a position
//! ([`Seq`]). Positions are dense: the next accepted record takes
//! [`View::next_seq`]. One leader writes at a time, named by its
//! [`LeaderUuid`]; `SetLeader` moves it by a compare-and-set. `Truncate`
//! raises [`View::first_seq`], and the records below it may go.
//!
//! The simulation judges a single-writer journal only.

/// A position in the journal: the first record is at `Seq(0)`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Seq(pub u64);

/// The writer fence: the uuid of the leader that may write. The workload
/// draws a fresh one before each `SetLeader`, and never draws zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LeaderUuid(pub u128);

/// A digest of the hash chain: `H` after `N` blocks. The empty chain has
/// [`Digest::EMPTY`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Digest(pub u64);

impl Digest {
    /// `H` of the empty chain, before the first block.
    pub const EMPTY: Self = Self(0);
}

/// One block of the hash chain, as the workload writes it. A journal record
/// holds one block.
///
/// The workload writes one chain: block `N` (at position `N - 1`) carries
/// its `N` ([`Block::n`]) and links to `H` after the `N - 1` blocks before
/// it ([`Block::prev`]); `H` after it is `hash(H, b)` ([`Block::digest`]).
/// So each block carries the whole state of the chain: a reader that starts
/// after a truncate starts from the first block it reads, and a writer that
/// becomes the leader rebuilds `N` and `H` from the last block. A reader
/// that folds the blocks finds every hole, every swap, every block of
/// another chain and every block written twice: an `N` that is not its
/// position plus one, or a link that does not match. The nonce is unique
/// in a run and names the client that wrote the block.
///
/// A system under test sees 24 opaque bytes ([`Block::to_bytes`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Block {
    /// `N` of the chain with this block: its position plus one.
    pub n: u64,
    /// `H` of the chain before this block.
    pub prev: Digest,
    /// The content of the block: unique in the run.
    pub nonce: u64,
}

impl Block {
    /// The size of a block in a record.
    pub const SIZE: usize = 24;

    /// `H` of the chain after this block: `hash(prev, b)`.
    #[must_use]
    pub fn digest(self) -> Digest {
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        for byte in self.to_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        Digest(hash)
    }

    /// The bytes that the system under test stores.
    #[must_use]
    pub fn to_bytes(self) -> [u8; Self::SIZE] {
        let mut bytes = [0; Self::SIZE];
        bytes[..8].copy_from_slice(&self.n.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.prev.0.to_le_bytes());
        bytes[16..].copy_from_slice(&self.nonce.to_le_bytes());
        bytes
    }

    /// The block that `bytes` hold, or `None` when they are not
    /// [`Block::SIZE`] bytes: a system under test that returns other bytes
    /// changed a record.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let bytes: [u8; Self::SIZE] = bytes.try_into().ok()?;
        let (n, rest) = bytes.split_at(8);
        let (prev, nonce) = rest.split_at(8);
        Some(Self {
            n: u64::from_le_bytes(n.try_into().ok()?),
            prev: Digest(u64::from_le_bytes(prev.try_into().ok()?)),
            nonce: u64::from_le_bytes(nonce.try_into().ok()?),
        })
    }
}

/// What a client learns of a journal with each answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct View {
    /// The current leader, `None` while the journal never had one.
    pub leader: Option<LeaderUuid>,
    /// The position the next accepted record takes.
    pub next_seq: Seq,
    /// The first position a read may start at.
    pub first_seq: Seq,
}

/// A call that a client makes. A retry sends the same operation again under
/// the same call id ([`crate::event::CallId`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Operation {
    /// Append `blocks` at `seq`, under `leader`. Accepted whole, or refused
    /// whole.
    Write {
        /// The leader the client writes under.
        leader: LeaderUuid,
        /// The position the first record asks for.
        seq: Seq,
        /// The blocks, in order. Never empty.
        blocks: Vec<Block>,
    },
    /// Read at most `max` records from position `from`.
    Read {
        /// The first position to read.
        from: Seq,
        /// The most records to return. At least one.
        max: u32,
    },
    /// Let every record below `up_to` go, under `leader`.
    Truncate {
        /// The leader the client truncates under.
        leader: LeaderUuid,
        /// The first position the client still needs.
        up_to: Seq,
    },
    /// Make `new` the leader, if `old` is the current one.
    SetLeader {
        /// The leader from the next term.
        new: LeaderUuid,
        /// The leader the client believes current, `None` for none.
        old: Option<LeaderUuid>,
    },
}

impl Operation {
    /// The name of the kind of call, as the report shows it.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Operation::Write { .. } => "write",
            Operation::Read { .. } => "read",
            Operation::Truncate { .. } => "truncate",
            Operation::SetLeader { .. } => "set leader",
        }
    }
}

/// The answer to one call.
///
/// A refusal is a value and names the view it was judged against. A call
/// with no answer is [`Answer::Unknown`]: it may have been applied or not,
/// and the judges accept both.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// The write was accepted: its records are at `[seq, seq + count)`.
    Written {
        /// The position of the first record.
        seq: Seq,
        /// How many records.
        count: u64,
    },
    /// The write is a retry of the one accepted at `seq`: nothing moved.
    Duplicate {
        /// The position the first send was accepted at.
        seq: Seq,
        /// How many records it holds.
        count: u64,
    },
    /// The write was refused: a stale leader, a position that is not the
    /// next one, or records that differ from the ones accepted there.
    Refused(View),
    /// The call names a position below `first_seq`: those records are gone.
    Truncated(View),
    /// The records from `from`, in order, and the view the read saw. A read
    /// returns `min(max, next_seq - from)` records: every record up to the
    /// end of its view, or `max` of them.
    Records {
        /// The position of the first record returned.
        from: Seq,
        /// The records.
        blocks: Vec<Block>,
        /// The view the read was answered from.
        view: View,
    },
    /// The `SetLeader` won: the view after it.
    Leader(View),
    /// The `SetLeader` lost: `old` is not the current leader.
    LeaderRefused(View),
    /// The `Truncate` applied: the view after it.
    Trimmed(View),
    /// The `Truncate` was refused: its leader is not the current one.
    TruncateRefused(View),
    /// No answer came before the client gave up. The call may be applied
    /// later, or never.
    Unknown,
}

impl Answer {
    /// The view that the answer names, if it names one.
    #[must_use]
    pub fn view(&self) -> Option<View> {
        match self {
            Answer::Refused(view)
            | Answer::Truncated(view)
            | Answer::Leader(view)
            | Answer::LeaderRefused(view)
            | Answer::Trimmed(view)
            | Answer::TruncateRefused(view)
            | Answer::Records { view, .. } => Some(*view),
            Answer::Written { .. } | Answer::Duplicate { .. } | Answer::Unknown => None,
        }
    }

    /// The name of the kind of answer, as the report shows it.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Answer::Written { .. } => "written",
            Answer::Duplicate { .. } => "duplicate",
            Answer::Refused(_) => "refused",
            Answer::Truncated(_) => "truncated",
            Answer::Records { .. } => "records",
            Answer::Leader(_) => "leader",
            Answer::LeaderRefused(_) => "leader refused",
            Answer::Trimmed(_) => "trimmed",
            Answer::TruncateRefused(_) => "truncate refused",
            Answer::Unknown => "unknown",
        }
    }
}

/// A configuration of the journal, as the leader reports it: the opaque
/// tag that it is bound to (a ballot), and its nodes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConfigTag(pub u64, pub u64);

/// A call of the operator that changes the members of the journal or its
/// matchmakers. The nodes and the matchmakers are named by their task in
/// the topology.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// Read the configuration in force.
    Members,
    /// Move the journal onto `members`, if the configuration in force is
    /// still bound to `since`.
    Reconfigure {
        /// The tag of the configuration that the operator read.
        since: ConfigTag,
        /// The nodes of the new configuration.
        members: Vec<crate::topology::TaskId>,
    },
    /// Ask a node to stop for good.
    Retire(crate::topology::TaskId),
    /// Replace the matchmaker set of `generation` with `matchmakers`, if
    /// that set is still in force.
    HandOver {
        /// The generation of the set that the operator read.
        generation: u64,
        /// The matchmakers of the new set.
        matchmakers: Vec<crate::topology::TaskId>,
    },
}

/// The answer to a [`Change`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeAnswer {
    /// The configuration in force.
    Members {
        /// Its tag.
        since: ConfigTag,
        /// Its nodes.
        members: Vec<crate::topology::TaskId>,
        /// Every node that a configuration may name.
        pool: Vec<crate::topology::TaskId>,
        /// A configuration before it is still in force.
        moving: bool,
        /// The generation of the matchmaker set in force.
        generation: u64,
        /// The matchmakers of that set.
        matchmakers: Vec<crate::topology::TaskId>,
        /// Every matchmaker that a set may name.
        matchmaker_pool: Vec<crate::topology::TaskId>,
        /// A handover of the matchmaker set runs.
        handing_over: bool,
    },
    /// The move started, at this tag.
    Started(ConfigTag),
    /// The handover of the matchmaker set of this generation started.
    HandingOver(u64),
    /// The move was refused, for this reason.
    Refused(&'static str),
    /// The node retired.
    Retired,
    /// The node does not retire yet, for this reason.
    Waits(&'static str),
    /// No answer came in time.
    Unknown,
}

impl ChangeAnswer {
    /// The name of the kind of answer, as the report shows it.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            ChangeAnswer::Members { moving: true, .. } => "members moving",
            ChangeAnswer::Members {
                handing_over: true, ..
            } => "members handing over",
            ChangeAnswer::Members { generation: 0, .. } => "members",
            ChangeAnswer::Members { .. } => "members after a handover",
            ChangeAnswer::Started(_) => "move started",
            ChangeAnswer::HandingOver(_) => "handover started",
            ChangeAnswer::Refused(_) => "change refused",
            ChangeAnswer::Retired => "retired",
            ChangeAnswer::Waits("member") => "retire waits: member",
            ChangeAnswer::Waits("leader") => "retire waits: leader",
            ChangeAnswer::Waits("checking") => "retire waits: checking",
            ChangeAnswer::Waits(_) => "retire waits: no floor",
            ChangeAnswer::Unknown => "change unknown",
        }
    }
}
