//! The judge of durability: an acknowledged write stays.
//!
//! A write is acknowledged when its answer is `Written` or `Duplicate`.
//! From then on, every read that covers one of its positions at or above
//! the `first_seq` of its view returns that write's record there. At the
//! quiet check the workload reads the whole journal from `first_seq`: each
//! acknowledged record at or above it must be there.
//!
//! A write answered `Unknown` is not acknowledged: it may be there or not.
//! If a read shows it, the order judge holds it to that position.

use crate::event::Stamped;
use crate::judge::{Judge, Verdict};

/// Turns red when an acknowledged record above `first_seq` is not read back.
#[derive(Debug, Default)]
pub struct Durability {
    /// The acknowledged records, by position.
    acknowledged: std::collections::BTreeMap<u64, u64>,
    /// The highest `first_seq` that an answer named.
    first_seq: u64,
}

impl Judge for Durability {
    fn name(&self) -> &'static str {
        "durability"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        todo!()
    }

    fn finish(&mut self) -> Verdict {
        todo!()
    }
}
