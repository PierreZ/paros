//! When a writer sends each record. The loop is open: the times come from the
//! rate alone, so a journal that stops makes no record late in the plan. The
//! latency of a record counts from its planned time.

use std::time::Duration;

use crate::record::{mix, share};

/// What chooses the next planned time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Pace {
    /// The rate.
    #[default]
    Open,
    /// The last answer: the writer plans a record when the one before has its
    /// answer, so it hides each stop of the journal. Only for the test that shows
    /// it: no command line has it.
    Closed,
}

/// The planned times of one writer, from the start of the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Plan {
    pace: Pace,
    /// The time of the first record, below the time between two records.
    first: u128,
    /// The writers, and the records of a second of all of them: the time between two
    /// records of one writer, as a fraction of a second.
    writers: u128,
    rate: u128,
    end: Duration,
}

const SECOND: u128 = 1_000_000_000;

impl Plan {
    /// The plan of `writer`, one of `writers` that send `rate` records a second
    /// together until `end`. `seed` chooses its first time.
    #[must_use]
    pub fn new(
        pace: Pace,
        seed: u64,
        writer: u32,
        (writers, rate): (u32, u32),
        end: Duration,
    ) -> Self {
        let (writers, rate) = (u128::from(writers.max(1)), u128::from(rate.max(1)));
        let between = writers * SECOND / rate;
        let first = u128::from(mix(share(seed, writer))) % between.max(1);
        Self {
            pace,
            first,
            writers,
            rate,
            end,
        }
    }

    /// The planned time of the record `index`, or `None` when it is not before the
    /// end. `now` is the time.
    #[must_use]
    pub fn at(&self, index: u64, now: Duration) -> Option<Duration> {
        let at = match self.pace {
            Pace::Open => {
                let nanos = self.first + u128::from(index) * self.writers * SECOND / self.rate;
                Duration::from_nanos(u64::try_from(nanos).ok()?)
            }
            Pace::Closed => now,
        };
        (at < self.end).then_some(at)
    }

    /// The planned times of the records from `index` that wait at `now`, `most` of
    /// them at most.
    #[must_use]
    pub fn due(&self, index: u64, now: Duration, most: usize) -> Vec<Duration> {
        let most = match self.pace {
            Pace::Open => most,
            Pace::Closed => 1,
        };
        let times = (index..).map_while(|index| self.at(index, now).filter(|at| *at <= now));
        times.take(most).collect()
    }

    /// How many records the plan has from the time `from` on.
    #[must_use]
    pub fn left_from(&self, from: Duration) -> u64 {
        let before = Self { end: from, ..*self };
        self.left(before.left(0))
    }

    /// How many records the plan has from `index` on.
    #[must_use]
    pub fn left(&self, index: u64) -> u64 {
        match self.pace {
            Pace::Open => {
                let all = self.end.as_nanos().saturating_sub(self.first);
                // The records whose time is below `all`.
                let all = (all * self.rate).div_ceil(self.writers * SECOND);
                u64::try_from(all).unwrap_or(u64::MAX).saturating_sub(index)
            }
            Pace::Closed => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const END: Duration = Duration::from_secs(3);

    fn all(seed: u64, writer: u32, shared: (u32, u32)) -> Vec<Duration> {
        Plan::new(Pace::Open, seed, writer, shared, END).due(0, END, usize::MAX)
    }

    #[test]
    fn the_writers_share_the_rate() {
        for (writers, rate) in [(1, 1000), (3, 1000), (4, 7), (2, 1)] {
            let times: Vec<_> = (0..writers)
                .map(|one| all(7, one, (writers, rate)))
                .collect();
            let records: usize = times.iter().map(Vec::len).sum();
            let (wanted, spread) = (3 * rate, writers);
            let records = u32::try_from(records).expect("few records");
            assert!(records.abs_diff(wanted) <= spread, "{records} of {wanted}");
            for (one, times) in (0..).zip(&times) {
                assert!(times.is_sorted_by(|a, b| a < b) && times.iter().all(|at| *at < END));
                let plan = Plan::new(Pace::Open, 7, one, (writers, rate), END);
                let count = times.len() as u64;
                assert_eq!((plan.left(0), plan.left(count)), (count, 0));
                let from = Duration::from_millis(1700);
                let late = times.iter().filter(|at| **at >= from).count();
                assert_eq!(plan.left_from(from), late as u64);
            }
        }
    }

    #[test]
    fn the_seed_and_the_writer_choose_the_times() {
        let one = all(7, 0, (2, 1000));
        assert_eq!(all(7, 0, (2, 1000)), one);
        assert_ne!(all(8, 0, (2, 1000)), one);
        assert_ne!(all(7, 1, (2, 1000)), one);
    }

    #[test]
    fn a_stop_leaves_every_record_that_waits() {
        let plan = Plan::new(Pace::Open, 7, 0, (1, 1000), END);
        let waits = plan.due(100, Duration::from_millis(2100), usize::MAX);
        assert_eq!(waits.len(), 2000);
        assert_eq!(Some(waits[0]), plan.at(100, Duration::ZERO));
        assert_eq!(plan.due(100, Duration::from_millis(2100), 64).len(), 64);
        assert_eq!(plan.due(100, Duration::from_millis(99), 64), []);
    }

    #[test]
    fn a_closed_loop_plans_one_record_at_each_answer() {
        let plan = Plan::new(Pace::Closed, 7, 0, (1, 1000), END);
        let now = Duration::from_millis(2100);
        assert_eq!(plan.due(5, now, 64), [now]);
        assert_eq!(plan.due(5, END, 64), []);
    }
}
