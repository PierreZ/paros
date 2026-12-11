//! The judge of fresh reads: a read sees every call acknowledged before it
//! was sent.
//!
//! When a call is acknowledged at event e (a `Written`, `Leader` or
//! `Trimmed` answer), a read sent after e answers from a view that holds
//! it: its `next_seq` is past the written records, its leader is the new
//! leader or a later one, its `first_seq` is at or past the truncate. A read
//! sent before e, or still in flight at e, may see either side.
//!
//! This is linearizability for the order of acknowledgements, read from
//! real time: the simulated clock of the workload.

use crate::event::Stamped;
use crate::judge::{Judge, Verdict};

/// Turns red when a read misses a call acknowledged before the read was sent.
#[derive(Debug, Default)]
pub struct FreshReads {
    /// The view that every read sent from now on must reach.
    floor: crate::operation::View,
}

impl Judge for FreshReads {
    fn name(&self) -> &'static str {
        "fresh reads"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        todo!()
    }

    fn finish(&mut self) -> Verdict {
        todo!()
    }
}
