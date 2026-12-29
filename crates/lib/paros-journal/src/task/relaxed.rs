//! The learned slots of a node or a replica wait for the next write that needs
//! a sync.
//!
//! A batch with no write that [`WriteOp::needs_sync`] names holds only learned
//! records and the chosen index. The core lets a crash lose them as a suffix:
//! the votes of a quorum hold each chosen value, and the role learns a lost
//! slot again. A sync for them alone costs the disk as much as the sync of a
//! vote, so the task keeps them in memory and writes them, in order, in front
//! of the next batch that needs a sync, except a win (below).
//!
//! What another role counts on stays durable first: a report of a learner
//! ([`WriteOp::Report`]) needs a sync, so the learned records that it names are
//! in its batch or in a batch before it.
//!
//! One batch does not flush them: the one of a win goes to the disk alone, and they go
//! on waiting ([`WriteOp::is_win`]). The followers must hear their new leader before a
//! slow disk wrote large records.

use std::time::Duration;

use moonpool_buggify::buggify;
use paros_consensus::WriteOp;

/// The number of writes that wait before they go to the disk on their own (a
/// learned slot makes two at most). It bounds the records of the batch that the
/// next vote waits for. The bytes have no bound of their own: the core holds
/// the values anyway, and a report or the end of the wait writes them soon.
const MOST_WRITES: usize = 1024;

/// The learned slots that wait for the next sync.
#[derive(Default)]
pub(super) struct Relaxed {
    held: Vec<WriteOp>,
    /// When the first of them came.
    since: Duration,
}

impl Relaxed {
    /// What to write now for the batch `writes`: nothing while it can wait,
    /// else every write that waited, then `writes`, as one batch.
    pub(super) fn join(&mut self, mut writes: Vec<WriteOp>, now: Duration) -> Vec<WriteOp> {
        if writes.is_empty() {
            return writes;
        }
        let syncs = writes.iter().any(WriteOp::needs_sync);
        if self.held.is_empty() {
            self.since = now;
        }
        if WriteOp::is_win(&writes) {
            let (first, waits) = writes.into_iter().partition(WriteOp::needs_sync);
            self.held.extend::<Vec<WriteOp>>(waits);
            return first;
        }
        self.held.append(&mut writes);
        if syncs {
            return self.take();
        }
        // So many writes seldom wait, so a simulation lowers the number at times.
        let most = if buggify!() { 1 } else { MOST_WRITES };
        if self.held.len() < most {
            return Vec::new();
        }
        probe!(
            reachable,
            "paros-journal: many learned slots go to the disk with no sync"
        );
        self.take()
    }

    /// What to write at a beat: the writes, when the first of them waited for
    /// `wait` ([`Tunables::learned_wait`](crate::config::Tunables::learned_wait)).
    pub(super) fn beat(&mut self, now: Duration, wait: Duration) -> Vec<WriteOp> {
        if self.held.is_empty() || now.saturating_sub(self.since) < wait {
            return Vec::new();
        }
        probe!(
            reachable,
            "paros-journal: learned slots waited their whole time"
        );
        self.take()
    }

    fn take(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.held)
    }
}

#[cfg(test)]
mod tests {
    use paros_consensus::Slot;

    use super::*;

    const WAIT: Duration = Duration::from_secs(1);

    fn chosen(slot: u64) -> WriteOp {
        WriteOp::SetChosenIndex(Slot(slot))
    }

    fn report(slot: u64) -> WriteOp {
        WriteOp::Report(Slot(slot))
    }

    #[test]
    fn learned_slots_wait_and_go_in_front_of_the_next_sync() {
        let mut relaxed = Relaxed::default();
        assert_eq!(relaxed.join(vec![chosen(0)], WAIT), []);
        assert_eq!(relaxed.join(vec![chosen(1)], WAIT), []);
        assert_eq!(
            relaxed.join(vec![chosen(2), report(2)], WAIT),
            [chosen(0), chosen(1), chosen(2), report(2)],
            "a report never leaves the learned slots below it behind"
        );
        assert_eq!(
            relaxed.join(vec![report(3)], WAIT),
            [report(3)],
            "nothing waits"
        );
    }

    /// A win does not wait for the learned slots, unless its batch reports them.
    #[test]
    fn a_win_goes_before_the_learned_slots() {
        let win = || WriteOp::Phase2Opened(paros_consensus::Ballot::zero());
        let mut relaxed = Relaxed::default();
        assert_eq!(relaxed.join(vec![chosen(0)], WAIT), []);
        assert_eq!(relaxed.join(vec![chosen(1), win()], WAIT), [win()]);
        assert_eq!(
            relaxed.join(vec![report(1)], WAIT),
            [chosen(0), chosen(1), report(1)]
        );
        assert_eq!(relaxed.join(vec![chosen(2)], WAIT), []);
        assert_eq!(
            relaxed.join(vec![report(2), win()], WAIT),
            [chosen(2), report(2), win()]
        );
    }

    /// The wait counts from the first slot that waits, not from the last one.
    #[test]
    fn learned_slots_do_not_wait_for_ever() {
        let mut relaxed = Relaxed::default();
        assert_eq!(relaxed.beat(5 * WAIT, WAIT), [], "nothing waits");
        assert_eq!(relaxed.join(vec![chosen(0)], 5 * WAIT), []);
        assert_eq!(relaxed.join(vec![chosen(1)], 5 * WAIT + WAIT / 2), []);
        assert_eq!(relaxed.beat(5 * WAIT + WAIT / 2, WAIT), []);
        assert_eq!(relaxed.beat(6 * WAIT, WAIT), [chosen(0), chosen(1)]);
        assert_eq!(relaxed.beat(9 * WAIT, WAIT), []);
    }

    #[test]
    fn the_writes_that_wait_are_bounded() {
        let mut relaxed = Relaxed::default();
        let most = u64::try_from(MOST_WRITES).unwrap();
        for slot in 1..most {
            assert_eq!(relaxed.join(vec![chosen(slot)], WAIT), []);
        }
        assert_eq!(relaxed.join(vec![chosen(most)], WAIT).len(), MOST_WRITES);
    }
}
