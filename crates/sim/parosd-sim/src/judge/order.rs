//! The judge of order: one record at each position, for every reader.
//!
//! Each answer that names records at positions (`Written`, `Duplicate`,
//! `Records`) is a claim: "the record at position p is r". The judge keeps
//! the first claim at each position and turns red when a later claim names
//! another record at the same position. A truncate does not free a
//! position: a record below `first_seq` is gone, and no other record ever
//! takes its place.
//!
//! It also checks that positions are dense: a read that returns records
//! returns them at consecutive positions from `from`, and a `Written`
//! answer names as many positions as its call had records.

use crate::event::Stamped;
use crate::judge::{Judge, Verdict};

/// Turns red when two answers put two different records at one position.
#[derive(Debug, Default)]
pub struct Order {
    /// The first record claimed at each position.
    claimed: std::collections::BTreeMap<u64, u64>,
}

impl Judge for Order {
    fn name(&self) -> &'static str {
        "order"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        todo!()
    }

    fn finish(&mut self) -> Verdict {
        todo!()
    }
}
