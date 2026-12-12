//! The write limits of one seed, and the size of its blocks.
//!
//! A journal refuses a write above its limits (a count of records and a
//! count of bytes) and answers a read with at most one page of them. Each
//! seed draws its limits once, and the system under test runs its journal
//! with them. Every block of a seed has one size ([`WriteLimits::block`]),
//! so a judge knows how many blocks a page holds without the bytes of the
//! blocks that a read did not return.
//!
//! Half of the seeds run the limits that paros uses (1,024 records and
//! 10 MB) with small blocks. The other half draw small limits and large
//! blocks, so that the writes and the pages reach the limits: a write at
//! the limits, and a write one block above them.

use moonpool_sim::{RandomProvider, SimContext};

use crate::operation::Block;

/// The key of the limits in the state of the iteration.
const LIMITS: &str = "journal-sim write limits";

/// The write limits of a journal, and the size of the blocks of a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteLimits {
    /// The most records of one write, and of one read page.
    pub records: u64,
    /// The most bytes of records of one write, and of one read page.
    pub bytes: u64,
    /// The size of the record of every block of the run, at least
    /// [`Block::SIZE`] and at most [`WriteLimits::bytes`].
    pub block: u64,
}

impl Default for WriteLimits {
    fn default() -> Self {
        Self::NONE
    }
}

impl WriteLimits {
    /// No limit: a stream that records none.
    pub const NONE: Self = Self {
        records: u64::MAX,
        bytes: u64::MAX,
        block: Block::SIZE as u64,
    };

    /// The limits of paros: 1,024 records and 10 MB.
    pub const PAROS: Self = Self {
        records: 1024,
        bytes: 10_000_000,
        block: Block::SIZE as u64,
    };

    /// The limits of this seed, drawn on the first call.
    #[must_use]
    pub fn of(ctx: &SimContext) -> Self {
        if let Some(limits) = ctx.state().get::<Self>(LIMITS) {
            return limits;
        }
        let limits = Self::draw(ctx.random());
        ctx.state().publish(LIMITS, limits);
        limits
    }

    fn draw(random: &impl RandomProvider) -> Self {
        if random.random_bool(0.5) {
            return Self::PAROS;
        }
        let block = random.random_range(Block::SIZE as u64..4097);
        let records = random.random_range(1..9u64);
        // `m` blocks fill the bytes, and the bytes stop at the last one or
        // one byte before the next one.
        let m = random.random_range(1..records + 1);
        let spare = if random.random_bool(0.5) {
            0
        } else {
            block - 1
        };
        Self {
            records,
            bytes: block * m + spare,
            block,
        }
    }

    /// The padding of every block of the run.
    ///
    /// # Panics
    ///
    /// When a block is larger than a `u32` of padding: limits that no seed
    /// draws.
    #[must_use]
    pub fn pad(&self) -> u32 {
        u32::try_from(self.block - Block::SIZE as u64).expect("a block fits a u32 of padding")
    }

    /// The most blocks of one write, and of one read page.
    #[must_use]
    pub fn page(&self) -> u64 {
        self.records.min((self.bytes / self.block).max(1))
    }

    /// Does a write of `blocks` blocks fit the limits?
    #[must_use]
    pub fn fits(&self, blocks: usize) -> bool {
        let count = blocks as u64;
        count <= self.records && count.saturating_mul(self.block) <= self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_is_the_most_blocks_that_fit_a_write() {
        let limits = WriteLimits {
            records: 4,
            bytes: 100,
            block: 30,
        };
        assert_eq!(limits.page(), 3);
        assert!(limits.fits(3));
        assert!(!limits.fits(4), "120 bytes");
        let few = WriteLimits {
            records: 2,
            ..limits
        };
        assert_eq!(few.page(), 2);
        assert!(!few.fits(3), "three records");
        assert_eq!(WriteLimits::PAROS.page(), 1024);
    }
}
