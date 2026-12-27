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
//! [`View::next_seq`]. A journal has one leader value: a [`LeaderUuid`], and
//! then only that leader writes, or none, and then anyone writes under
//! [`LeaderUuid`] zero: such a write names no position, takes the next one,
//! and its answer names it. `SetLeader` moves the leader value by a
//! compare-and-set: it claims the journal, takes it over, or releases it.
//! `Truncate` raises [`View::first_seq`], and the records below it may go.
//!
//! The clients of a seed use a journal in one of two ways ([`Writers`]).

use crate::event::{ClientId, JournalRef};

/// How the clients of a seed write its journal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Writers {
    /// One leader writes at a time, fenced by its uuid, at the position it
    /// names. Clients take the journal from one another, and nobody
    /// releases it: once it had a leader, it always has one. The writes
    /// build one hash chain.
    #[default]
    One,
    /// Many writers at once while the journal has no leader: each write
    /// takes the next position, and only the client table runs a request
    /// once. At times a client claims the journal, writes alone, and a
    /// client releases it.
    Many,
}

/// A position in the journal: the first record is at `Seq(0)`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Seq(pub u64);

/// The writer fence: the uuid of the leader that may write. The workload
/// draws a fresh one before each claim. Zero is the unset uuid: a call under
/// it is a call under no leader, and it never leads.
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
/// in a run, over all of its journals: it names the journal, the client that
/// wrote the block and the place of the block among those of the client
/// ([`Block::nonce_of`]). So no two journals of a run hold equal bytes, and a
/// block of one journal shows inside another one.
///
/// A system under test sees opaque bytes ([`Block::to_bytes`]): the 24
/// bytes of the block, then [`Block::pad`] bytes of padding that the nonce
/// draws, so a block can be as large as a write may be. The digest covers
/// the length of the padding, and [`Block::from_bytes`] checks every byte
/// of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Block {
    /// `N` of the chain with this block: its position plus one.
    pub n: u64,
    /// `H` of the chain before this block.
    pub prev: Digest,
    /// The content of the block: unique in the run.
    pub nonce: u64,
    /// The bytes of padding after the block in its record.
    pub pad: u32,
}

impl Block {
    /// The size of a block in a record, without its padding.
    pub const SIZE: usize = 24;

    /// The bits of a nonce that count the blocks of one client. The client
    /// takes the 32 bits above them, and the journal the last 8.
    const COUNT_BITS: u32 = 24;

    /// The bits of a nonce below the number of the journal.
    const JOURNAL_SHIFT: u32 = Self::COUNT_BITS + u32::BITS;

    /// The nonce of block `count` of `client` in `journal`: no other block of
    /// the run has it.
    ///
    /// # Panics
    ///
    /// When the number of the journal or the count does not fit its bits: two
    /// blocks could then be equal.
    #[must_use]
    pub fn nonce_of(journal: JournalRef, client: ClientId, count: u64) -> u64 {
        assert!(
            journal.0 >> (u64::BITS - Self::JOURNAL_SHIFT) == 0 && count >> Self::COUNT_BITS == 0,
            "block {count} of {client:?} in {journal:?} fits no nonce"
        );
        journal.0 << Self::JOURNAL_SHIFT | u64::from(client.0) << Self::COUNT_BITS | count
    }

    /// Is `other` this block, but for the journal that the nonce names? Only
    /// that number tells the two apart.
    #[must_use]
    pub fn differs_only_by_journal(self, other: Self) -> bool {
        let without = |block: Self| Self {
            nonce: block.nonce & ((1 << Self::JOURNAL_SHIFT) - 1),
            ..block
        };
        without(self) == without(other)
    }

    /// The size of the record of this block: the block and its padding.
    #[must_use]
    pub fn record_len(self) -> usize {
        Self::SIZE + self.pad as usize
    }

    /// `H` of the chain after this block: `hash(prev, b)`, over the block
    /// and the length of its padding (the padding is a function of the
    /// nonce).
    #[must_use]
    pub fn digest(self) -> Digest {
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        for byte in self.header().into_iter().chain(self.pad.to_le_bytes()) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        Digest(hash)
    }

    /// The 24 bytes of the block.
    fn header(self) -> [u8; Self::SIZE] {
        let mut bytes = [0; Self::SIZE];
        bytes[..8].copy_from_slice(&self.n.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.prev.0.to_le_bytes());
        bytes[16..].copy_from_slice(&self.nonce.to_le_bytes());
        bytes
    }

    /// The byte of padding at `index`: drawn from the nonce, so a byte
    /// changed or moved in the padding shows.
    fn pad_byte(nonce: u64, index: usize) -> u8 {
        let mixed = nonce
            .wrapping_add(index as u64)
            .wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (mixed >> 56) as u8
    }

    /// The bytes that the system under test stores.
    #[must_use]
    pub fn to_bytes(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.record_len());
        bytes.extend_from_slice(&self.header());
        bytes.extend((0..self.pad as usize).map(|index| Self::pad_byte(self.nonce, index)));
        bytes
    }

    /// The block that `bytes` hold, or `None` when they are shorter than
    /// [`Block::SIZE`] or their padding is not the padding of the nonce: a
    /// system under test that returns other bytes changed a record.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (header, padding) = bytes.split_at_checked(Self::SIZE)?;
        let (n, rest) = header.split_at(8);
        let (prev, nonce) = rest.split_at(8);
        let nonce = u64::from_le_bytes(nonce.try_into().ok()?);
        let pad = u32::try_from(padding.len()).ok()?;
        padding
            .iter()
            .enumerate()
            .all(|(index, byte)| *byte == Self::pad_byte(nonce, index))
            .then_some(Self {
                n: u64::from_le_bytes(n.try_into().ok()?),
                prev: Digest(u64::from_le_bytes(prev.try_into().ok()?)),
                nonce,
                pad,
            })
    }
}

/// What a client learns of a journal with each answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct View {
    /// The current leader, `None` while anyone may write.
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
        /// The blocks, in order. Empty only on purpose: the journal refuses
        /// a write with no record.
        blocks: Vec<Block>,
    },
    /// Read at most `max` records from position `from`.
    Read {
        /// The first position to read.
        from: Seq,
        /// The most records to return. Zero asks for an empty page.
        max: u32,
    },
    /// Let every record below `up_to` go, under `leader`, but none at or
    /// above `seen`.
    Truncate {
        /// The leader the client truncates under.
        leader: LeaderUuid,
        /// The first position the client still needs.
        up_to: Seq,
        /// The end the client saw: the `next_seq` of its last view. A copy
        /// of the call that the network delivers later trims no record at
        /// or above it.
        seen: Seq,
    },
    /// Make `new` the leader, if `old` is the current one.
    SetLeader {
        /// The leader from the next term, `None` to release the journal.
        new: Option<LeaderUuid>,
        /// The leader the client believes current, `None` for none.
        old: Option<LeaderUuid>,
    },
}

/// The leader value that a call under `leader` needs: none for the unset
/// uuid.
#[must_use]
pub fn under(leader: LeaderUuid) -> Option<LeaderUuid> {
    (leader.0 != 0).then_some(leader)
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
    /// returns `min(max, next_seq - from, page)` records: every record up
    /// to the end of its view, `max` of them, or a page of the write limits
    /// ([`crate::writes::WriteLimits::page`]).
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
    /// The write carries more blocks or more bytes than the write limits
    /// of the journal: nothing happened.
    TooLarge,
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
            Answer::Written { .. }
            | Answer::Duplicate { .. }
            | Answer::TooLarge
            | Answer::Unknown => None,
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
            Answer::TooLarge => "too large",
            Answer::Unknown => "unknown",
        }
    }
}

/// A configuration of the journal, as the leader reports it: the opaque
/// tag that it is bound to (a ballot: its round, node and step), and its
/// nodes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConfigTag(pub u64, pub u64, pub u64);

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
            ChangeAnswer::Members { generation: 0, .. } => "members",
            ChangeAnswer::Members { .. } => "members after a handover",
            ChangeAnswer::Started(_) => "move started",
            ChangeAnswer::HandingOver(_) => "handover started",
            ChangeAnswer::Refused("stale") => "change refused: stale",
            ChangeAnswer::Refused("moving") => "change refused: moving",
            ChangeAnswer::Refused("unchanged") => "change refused: unchanged",
            ChangeAnswer::Refused("unknown member") => "change refused: unknown member",
            ChangeAnswer::Refused("retired member") => "change refused: retired member",
            ChangeAnswer::Refused("handing over") => "change refused: handing over",
            ChangeAnswer::Refused("replication") => "change refused: replication",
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The same block of the same client in two journals: only the number of
    /// the journal differs, and the bytes differ.
    #[test]
    fn the_blocks_of_two_journals_are_never_equal() {
        for client in [ClientId(0), ClientId(u32::MAX)] {
            let block = |journal, count| Block {
                n: 1,
                prev: Digest::EMPTY,
                nonce: Block::nonce_of(JournalRef(journal), client, count),
                pad: 8,
            };
            let (one, two) = (block(1, 0), block(2, 0));
            assert_ne!(one.to_bytes(), two.to_bytes());
            assert!(one.differs_only_by_journal(two));
            assert!(!one.differs_only_by_journal(block(2, 1)));
        }
    }

    #[test]
    #[should_panic(expected = "fits no nonce")]
    fn a_count_that_reaches_the_bits_of_the_client_is_refused() {
        let _ = Block::nonce_of(JournalRef(1), ClientId(0), 1 << Block::COUNT_BITS);
    }
}
