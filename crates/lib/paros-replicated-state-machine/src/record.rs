//! The records that a member writes to its journal, and their bytes.
//!
//! Every record of the journal of a state machine is one [`Record`]: a
//! command, or a record of a checkpoint run (`docs/knowledge/concepts/state-on-a-journal.md`). A
//! checkpoint is a run of records in the journal that it checkpoints, never
//! one large record:
//!
//! - [`Record::Begin`], at position `covers_up_to` or later: the state
//!   covers every position below `covers_up_to`.
//! - [`Record::Chunk`]s: the state, cut into pieces. Each one names the
//!   offset of its first byte, so chunks count in any order, and a copy of
//!   one changes nothing.
//! - [`Record::End`], the commit point: the length of the state and its
//!   CRC-32C.
//!
//! A `Chunk` and an `End` name their run by its `covers_up_to`. With many
//! writers, the records of two runs can mix, and each one goes to the run
//! that it names.
//!
//! The bytes of a record are [`MAGIC`], the format version and a kind, then
//! the fields in little-endian. The format is version 0: it changes with no
//! upgrade path until the real components freeze it.

use std::ops::Range;

use paros_consensus::Value;
use paros_consensus::journal::Seq;

/// The first bytes of every record of a state machine.
pub const MAGIC: [u8; 4] = *b"prsm";

/// The version of the format.
pub const VERSION: u8 = 0;

const COMMAND: u8 = 0;
const BEGIN: u8 = 1;
const CHUNK: u8 = 2;
const END: u8 = 3;

/// The length of the header: magic, version, kind.
const HEADER: usize = MAGIC.len() + 2;

/// One record of the journal of a state machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    /// The bytes of a command ([`crate::StateMachine::encode`]).
    Command(Vec<u8>),
    /// The first record of a checkpoint run. It counts at position
    /// `covers_up_to` or later: the records between them are not part of the
    /// state.
    Begin {
        /// The state of the run covers every position below this one.
        covers_up_to: Seq,
    },
    /// A piece of the state ([`crate::StateMachine::checkpoint`]).
    Chunk {
        /// The run of the chunk: the `covers_up_to` of its `Begin`.
        covers_up_to: Seq,
        /// How many bytes of the state stand before this piece.
        offset: u64,
        /// The bytes.
        bytes: Vec<u8>,
    },
    /// The last record of a run: its commit point.
    End {
        /// The run that it ends: the `covers_up_to` of its `Begin`.
        covers_up_to: Seq,
        /// How many bytes the state holds.
        length: u64,
        /// The CRC-32C of the chunks, put end to end.
        checksum: u32,
    },
}

impl Record {
    /// The record in bytes.
    #[must_use]
    pub fn encode(&self) -> Value {
        let mut bytes = Vec::with_capacity(HEADER + 12);
        bytes.extend_from_slice(&MAGIC);
        bytes.push(VERSION);
        match self {
            Self::Command(command) => {
                bytes.push(COMMAND);
                bytes.extend_from_slice(command);
            }
            Self::Begin { covers_up_to } => {
                bytes.push(BEGIN);
                bytes.extend_from_slice(&covers_up_to.0.to_le_bytes());
            }
            Self::Chunk {
                covers_up_to,
                offset,
                bytes: chunk,
            } => {
                bytes.push(CHUNK);
                bytes.extend_from_slice(&covers_up_to.0.to_le_bytes());
                bytes.extend_from_slice(&offset.to_le_bytes());
                bytes.extend_from_slice(chunk);
            }
            Self::End {
                covers_up_to,
                length,
                checksum,
            } => {
                bytes.push(END);
                bytes.extend_from_slice(&covers_up_to.0.to_le_bytes());
                bytes.extend_from_slice(&length.to_le_bytes());
                bytes.extend_from_slice(&checksum.to_le_bytes());
            }
        }
        Value::from(bytes)
    }

    /// The record in `bytes`, or `None` when they hold no record of this
    /// format: another magic, another version, an unknown kind, or fields
    /// of the wrong length. Records are the input of any writer, so a
    /// record that does not decode is data, never a panic.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (header, body) = bytes.split_at_checked(HEADER)?;
        if header[..MAGIC.len()] != MAGIC || header[MAGIC.len()] != VERSION {
            return None;
        }
        match header[MAGIC.len() + 1] {
            COMMAND => Some(Self::Command(body.to_vec())),
            BEGIN => Some(Self::Begin {
                covers_up_to: Seq(u64::from_le_bytes(body.try_into().ok()?)),
            }),
            CHUNK => {
                let (run, rest) = body.split_at_checked(8)?;
                let (offset, chunk) = rest.split_at_checked(8)?;
                Some(Self::Chunk {
                    covers_up_to: Seq(u64::from_le_bytes(run.try_into().ok()?)),
                    offset: u64::from_le_bytes(offset.try_into().ok()?),
                    bytes: chunk.to_vec(),
                })
            }
            END => {
                let (run, rest) = body.split_at_checked(8)?;
                let (length, checksum) = rest.split_at_checked(8)?;
                Some(Self::End {
                    covers_up_to: Seq(u64::from_le_bytes(run.try_into().ok()?)),
                    length: u64::from_le_bytes(length.try_into().ok()?),
                    checksum: u32::from_le_bytes(checksum.try_into().ok()?),
                })
            }
            _ => None,
        }
    }
}

/// The records of a checkpoint run of `state` at `covers_up_to`, with
/// chunks of at most `chunk_bytes` bytes. An empty state has no chunk.
///
/// # Panics
///
/// When `chunk_bytes` is zero: a programmer error.
#[must_use]
pub fn run(covers_up_to: Seq, state: &[u8], chunk_bytes: usize) -> Vec<Record> {
    let mut records = vec![Record::Begin { covers_up_to }];
    let whole = std::iter::once(0..state.len());
    records.extend(rest(covers_up_to, state, whole, chunk_bytes));
    records
}

/// The records of [`run`] that are left when the journal holds every byte of
/// `state` but the ones of `gaps`: the chunks of the gaps, and the `End`.
///
/// # Panics
///
/// When `chunk_bytes` is zero, or a gap ends past `state`: a programmer error.
#[must_use]
pub fn rest(
    covers_up_to: Seq,
    state: &[u8],
    gaps: impl IntoIterator<Item = Range<usize>>,
    chunk_bytes: usize,
) -> Vec<Record> {
    assert!(chunk_bytes > 0, "a chunk holds a byte");
    let chunks = gaps.into_iter().flat_map(|gap| {
        let offsets = (gap.start as u64..).step_by(chunk_bytes);
        offsets.zip(state[gap].chunks(chunk_bytes))
    });
    let end = Record::End {
        covers_up_to,
        length: state.len() as u64,
        checksum: crc32c(0, state),
    };
    chunks
        .map(|(offset, bytes)| Record::Chunk {
            covers_up_to,
            offset,
            bytes: bytes.to_vec(),
        })
        .chain([end])
        .collect()
}

/// The CRC-32C (Castagnoli, reflected polynomial `0x82F6_3B78`) of `bytes`,
/// continued from `crc`, the CRC of the bytes before them (0 at the start).
#[must_use]
pub fn crc32c(crc: u32, bytes: &[u8]) -> u32 {
    let mut crc = !crc;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
        }
    }
    !crc
}

#[cfg(test)]
mod tests;
