//! The judge of the writer fence: a deposed leader writes nothing.
//!
//! When a `SetLeader` that replaced leader L is acknowledged, no `Write` or
//! `Truncate` under L is accepted after it. The judge keeps, for each
//! leader, the event at which a `SetLeader` away from it was acknowledged.
//! A `Written` or `Trimmed` answer under L to a call sent after that event
//! turns it red. A call sent before it may still win: it can be ordered
//! before the `SetLeader`, and the order judge checks where it landed.
//!
//! A `Duplicate` answer is not a new acceptance: it acks a write accepted
//! before.

use crate::event::Stamped;
use crate::judge::{Judge, Verdict};

/// Turns red when a deposed leader's write or truncate is accepted.
#[derive(Debug, Default)]
pub struct Fence {
    /// For each leader, the event at which a `SetLeader` away from it was
    /// acknowledged.
    deposed: std::collections::BTreeMap<u128, u64>,
}

impl Judge for Fence {
    fn name(&self) -> &'static str {
        "fence"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        todo!()
    }

    fn finish(&mut self) -> Verdict {
        todo!()
    }
}
