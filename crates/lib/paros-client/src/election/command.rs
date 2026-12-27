//! The commands of the election, and their bytes.
//!
//! The bytes of a command are a kind, then the fields in little-endian. A
//! command that does not decode is data: the fold voids it.

use std::collections::BTreeSet;
use std::ops::RangeInclusive;

use paros_consensus::journal::Seq;

/// A candidate: the random value that names one [`Election`] of one
/// process. A restart draws a new one.
///
/// [`Election`]: super::Election
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CandidateId(pub u128);

/// A session: the time from one join of a candidate to its end. Its name is
/// the position of the record of that join, so no name is used twice.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Session(pub Seq);

/// The registers whose majority counts, by their places ([`Registers::beat`]). It
/// has one at least.
///
/// [`Registers::beat`]: super::Registers::beat
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisterSet(BTreeSet<u32>);

impl RegisterSet {
    /// The set of `places`, or `None` when there is none.
    #[must_use]
    pub fn new(places: impl IntoIterator<Item = u32>) -> Option<Self> {
        let places: BTreeSet<_> = places.into_iter().collect();
        (!places.is_empty()).then_some(Self(places))
    }

    /// The places, in order.
    pub fn places(&self) -> impl Iterator<Item = u32> + '_ {
        self.0.iter().copied()
    }

    /// The count, then each place.
    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.0.len() as u64).to_le_bytes());
        for place in &self.0 {
            out.extend_from_slice(&u64::from(*place).to_le_bytes());
        }
    }

    pub(super) fn decode(input: &mut Input<'_>) -> Option<Self> {
        let count = input.u64()?;
        let mut places = BTreeSet::new();
        for _ in 0..count {
            let place = u32::try_from(input.u64()?).ok()?;
            // One set has one encoding.
            if places.last() >= Some(&place) {
                return None;
            }
            places.insert(place);
        }
        Self::new(places)
    }
}

/// What one record asks of the election.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// The candidate opens a session, and waits for its turn behind the
    /// ones that are open.
    Join {
        /// The candidate.
        candidate: CandidateId,
        /// When it sent this record, in microseconds on its own clock: its session
        /// counts from then. It says nothing to the others.
        sent: u64,
        /// What the others learn about it: its address, for example.
        data: Vec<u8>,
    },
    /// The session ends, by its own candidate.
    Resign {
        /// The session.
        session: Session,
    },
    /// The session ends, because another candidate saw it silent.
    Expire {
        /// The session.
        session: Session,
        /// The other candidate. The state does not read it: it is there for a
        /// person, or a judge, who asks who ended the session.
        by: CandidateId,
    },
    /// The leader hands its turn on, with a new set of registers. Every session ends,
    /// so each session has one set for its whole life.
    Hand {
        /// The session of the leader.
        session: Session,
        /// The places of the registers in force from here on.
        set: RegisterSet,
    },
}

const JOIN: u8 = 0;
const RESIGN: u8 = 1;
const EXPIRE: u8 = 2;
const HAND: u8 = 3;

/// The kinds of a command.
const KINDS: RangeInclusive<u8> = JOIN..=HAND;

impl Command {
    /// The command in bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Join {
                candidate,
                sent,
                data,
            } => {
                out.push(JOIN);
                out.extend_from_slice(&candidate.0.to_le_bytes());
                out.extend_from_slice(&sent.to_le_bytes());
                out.extend_from_slice(data);
            }
            Self::Resign { session } => {
                out.push(RESIGN);
                out.extend_from_slice(&session.0.0.to_le_bytes());
            }
            Self::Expire { session, by } => {
                out.push(EXPIRE);
                out.extend_from_slice(&session.0.0.to_le_bytes());
                out.extend_from_slice(&by.0.to_le_bytes());
            }
            Self::Hand { session, set } => {
                out.push(HAND);
                out.extend_from_slice(&session.0.0.to_le_bytes());
                set.encode(&mut out);
            }
        }
        out
    }

    /// The command in `bytes`, or `None` when they hold none.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut input = Input(bytes);
        let kind = input.byte()?;
        if !KINDS.contains(&kind) {
            return None;
        }
        if kind == JOIN {
            return Some(Self::Join {
                candidate: CandidateId(input.u128()?),
                sent: input.u64()?,
                data: input.0.to_vec(),
            });
        }
        let session = Session(Seq(input.u64()?));
        let command = match kind {
            RESIGN => Self::Resign { session },
            HAND => Self::Hand {
                session,
                set: RegisterSet::decode(&mut input)?,
            },
            _ => Self::Expire {
                session,
                by: CandidateId(input.u128()?),
            },
        };
        input.end()?;
        Some(command)
    }
}

/// Bytes that are read from the start. Each call answers `None` when too
/// few are left.
pub(super) struct Input<'a>(pub(super) &'a [u8]);

impl<'a> Input<'a> {
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }

    pub(super) fn byte(&mut self) -> Option<u8> {
        self.array::<1>().map(|[byte]| byte)
    }

    pub(super) fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_le_bytes)
    }

    pub(super) fn u128(&mut self) -> Option<u128> {
        self.array().map(u128::from_le_bytes)
    }

    /// The next `len` bytes.
    pub(super) fn bytes(&mut self, len: u64) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(usize::try_from(len).ok()?)?;
        self.0 = rest;
        Some(head)
    }

    /// Succeeds when every byte is read.
    pub(super) fn end(&self) -> Option<()> {
        self.0.is_empty().then_some(())
    }
}

#[cfg(test)]
mod tests;
