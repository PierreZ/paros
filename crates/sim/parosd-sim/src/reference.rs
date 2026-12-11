//! The reference journal, and its broken copies.
//!
//! The judges must be right before they judge parosd. So gate 1 tests them
//! on a journal that is plainly right, and on copies of it with one bug
//! each. The reference must stay green with its faults on, and each broken
//! copy must turn its judge red (the table of [`crate::judge`]).
//!
//! The reference is one machine, about one page of code (decision 2 of
//! `README.md`):
//!
//! - it holds the journal in memory: the leader, the term, `first_seq` and
//!   the records;
//! - it serves the four calls over the simulated network, one call at a
//!   time, in the order they arrive;
//! - before it answers a call that changes the journal, it appends the call
//!   to a log file on its simulated disk and syncs it;
//! - at boot, it reads the log file back and applies each whole entry. An
//!   entry with a bad checksum or a short tail is the torn end of the log:
//!   it is cut there, and no answer was sent for it.
//!
//! It is also the one acceptor of its own votes, so the judge of votes has
//! something to judge: the term is its promise (`Ballot { round: term,
//! node: 0 }`), and each call it applies is a vote at the next slot under the
//! current term. It emits `parosd.boot` after it reads the log back, and
//! `parosd.promise` and `parosd.vote` after the sync.
//!
//! One copy on one disk cannot survive the loss or the rot of that disk, so
//! its contract is every fault but [`Fault::Rot`] and [`Fault::LostDisk`].
//! Those two are judged first at gate 4, on three machines.
//!
//! [`Fault::Rot`]: crate::fault::Fault::Rot
//! [`Fault::LostDisk`]: crate::fault::Fault::LostDisk

use moonpool_sim::Process;

use crate::fault::Contract;
use crate::system::{JournalClient, SystemUnderTest};

/// One bug planted in a copy of the reference journal. Each one must turn
/// one judge red.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Break {
    /// It answers a write before the sync. A kill then loses an
    /// acknowledged write. Judge: durability.
    AnswerBeforeSync,
    /// It answers reads from a copy of the journal that it refreshes only
    /// now and then. Judge: fresh reads.
    StaleRead,
    /// After a boot it takes `next_seq` from the last synced truncate, not
    /// from the end of the log, and gives a position a second time. Judge:
    /// order.
    TwoOrders,
    /// It checks the leader of a write against the leader before the last
    /// `SetLeader`. Judge: fence.
    DeposedLeaderWrites,
    /// It syncs a `SetLeader` with the term of the term before. A kill then
    /// takes back the promise. Judge: votes.
    PromiseNotSynced,
    /// After a boot it votes again at a slot it already voted, under the
    /// same term, for another call. Judge: votes.
    VoteOverwritten,
}

impl Break {
    /// Every break, in the order of this enum.
    pub const ALL: [Self; 6] = [
        Self::AnswerBeforeSync,
        Self::StaleRead,
        Self::TwoOrders,
        Self::DeposedLeaderWrites,
        Self::PromiseNotSynced,
        Self::VoteOverwritten,
    ];

    /// The name of the judge this break must turn red.
    #[must_use]
    pub fn judge(self) -> &'static str {
        todo!()
    }
}

/// The reference journal, right or with one [`Break`].
#[derive(Clone, Copy, Debug, Default)]
pub struct ReferenceJournal {
    planted: Option<Break>,
}

impl ReferenceJournal {
    /// The reference journal, with no bug.
    #[must_use]
    pub fn new() -> Self {
        todo!()
    }

    /// A copy of the reference journal with one bug.
    #[must_use]
    pub fn broken(planted: Break) -> Self {
        todo!()
    }
}

impl SystemUnderTest for ReferenceJournal {
    fn name(&self) -> &'static str {
        "reference journal"
    }

    fn contract(&self) -> Contract {
        todo!()
    }

    fn machines(&self) -> usize {
        1
    }

    fn machine(&self) -> Box<dyn Process> {
        todo!()
    }

    fn client(&self) -> Box<dyn JournalClient> {
        todo!()
    }
}
