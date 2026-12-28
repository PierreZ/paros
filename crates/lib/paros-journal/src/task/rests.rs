//! The rests between two scrubs of one store: a machine runs the stores of
//! many journals on one disk, and the votes wait behind the reads of a scrub.

use std::time::Duration;

use crate::config::Tunables;
use crate::ports::{Scrub, Scrubbed};

/// When a node or a replica scrubs its store again
/// ([`Tunables::scrub_rest`], [`Tunables::scrub_pass_rest`]).
#[derive(Default)]
pub(super) struct Rests {
    /// The end of the rest after the last call that read.
    until: Duration,
    /// The end of the rest after the last pass that found no damage.
    next_pass: Duration,
}

impl Rests {
    /// Whether the task still rests at `now` from the last call that read.
    pub(super) fn scrub_rest_at(&self, now: Duration) -> bool {
        now < self.until
    }

    /// Whether the task still rests at `now` after a whole pass.
    pub(super) fn pass_rest_at(&self, now: Duration) -> bool {
        now < self.next_pass
    }

    /// The scrub from `start` to `end` answered `scrub`. A call that read
    /// nothing says nothing about the disk. A store that knows of damage rests
    /// for itself alone: only a later scrub learns that the damage is repaired,
    /// and a move can wait for it.
    pub(super) fn end(
        &mut self,
        (start, end): (Duration, Duration),
        scrub: Scrub,
        tunables: &Tunables,
    ) {
        if !scrub.read {
            return;
        }
        let stores = match scrub.found {
            Scrubbed::Damage => 1,
            Scrubbed::Part | Scrubbed::Pass => scrub.stores,
        };
        let rest = tunables.rest_after(end.saturating_sub(start), stores);
        self.until = end.saturating_add(rest);
        if scrub.found == Scrubbed::Pass {
            self.next_pass = end.saturating_add(tunables.scrub_pass_rest);
        }
    }
}
