//! The commands of the election, and their bytes.
//!
//! The bytes of a command are a kind, then the fields in little-endian. A
//! command that does not decode is data: the fold voids it.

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

/// What one record asks of the election.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// The candidate opens a session, and waits for its turn behind the
    /// ones that are open.
    Join {
        /// The candidate.
        candidate: CandidateId,
        /// What the others learn about it: its address, for example.
        data: Vec<u8>,
    },
    /// The session is alive.
    Renew {
        /// The session.
        session: Session,
        /// The number of this renewal. It grows with each one, so a renewal
        /// that lands late does nothing.
        number: u64,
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
        /// The position of the last record of the session that the other
        /// candidate saw. A newer one saves the session.
        last: Seq,
    },
}

const JOIN: u8 = 0;
const RENEW: u8 = 1;
const RESIGN: u8 = 2;
const EXPIRE: u8 = 3;

/// The kinds of a command.
const KINDS: RangeInclusive<u8> = JOIN..=EXPIRE;

impl Command {
    /// The command in bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Join { candidate, data } => {
                out.push(JOIN);
                out.extend_from_slice(&candidate.0.to_le_bytes());
                out.extend_from_slice(data);
            }
            Self::Renew { session, number } => {
                out.push(RENEW);
                out.extend_from_slice(&session.0.0.to_le_bytes());
                out.extend_from_slice(&number.to_le_bytes());
            }
            Self::Resign { session } => {
                out.push(RESIGN);
                out.extend_from_slice(&session.0.0.to_le_bytes());
            }
            Self::Expire { session, last } => {
                out.push(EXPIRE);
                out.extend_from_slice(&session.0.0.to_le_bytes());
                out.extend_from_slice(&last.0.to_le_bytes());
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
            let candidate = CandidateId(input.u128()?);
            let data = input.0.to_vec();
            return Some(Self::Join { candidate, data });
        }
        let session = Session(Seq(input.u64()?));
        let command = match kind {
            RENEW => Self::Renew {
                session,
                number: input.u64()?,
            },
            RESIGN => Self::Resign { session },
            _ => Self::Expire {
                session,
                last: Seq(input.u64()?),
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
