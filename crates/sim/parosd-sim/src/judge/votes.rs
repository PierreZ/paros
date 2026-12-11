//! The judge of votes: an acceptor never takes back what it promised or
//! voted.
//!
//! It reads only the events of the system under test (`Boot`, `Promise`,
//! `Vote`) and holds each acceptor to three rules:
//!
//! - its promise never goes down: each `Promise`, and the promise of each
//!   `Boot`, is at or above the highest promise it reported before;
//! - it votes at or above its promise: a `Vote` has a ballot at or above the
//!   highest promise it reported;
//! - one value per slot and ballot: two `Vote` events at one slot and one
//!   ballot name one value.
//!
//! The agreement judges above can miss a broken flight rule: a crash takes
//! back a promise, and no read sees it until another fault meets it. This
//! judge sees it at the boot. An acceptor whose disk was lost comes back
//! under a new acceptor id; the system says so by the id it reports.

use crate::event::Stamped;
use crate::judge::{Judge, Verdict};

/// Turns red when an acceptor takes back a promise or a vote.
#[derive(Debug, Default)]
pub struct Votes {
    /// The highest promise each acceptor reported.
    promised: std::collections::BTreeMap<u64, crate::event::Ballot>,
    /// The value of each vote, by acceptor, slot and ballot.
    voted: std::collections::BTreeMap<(u64, u64, crate::event::Ballot), u64>,
}

impl Judge for Votes {
    fn name(&self) -> &'static str {
        "votes"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        todo!()
    }

    fn finish(&mut self) -> Verdict {
        todo!()
    }
}
