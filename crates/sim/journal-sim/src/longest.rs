//! How long the end of a run takes, in simulated time: the longest value of each
//! measure over the seeds of a campaign, and the seed that has it. The report prints
//! them, so that a system that gets slower to settle shows before it reaches a
//! limit. A measure judges nothing.
//!
//! [`SETTLED`] and [`GAP_SETTLED`] are kept when the journal settled, also when the run
//! fails later. [`WHOLE_END`] and [`SILENCE`] are kept when no part of the quiet tail gave an
//! error, also when a judge then turns the seed red. parosd-sim also keeps each step of its quiet
//! tail, red or green.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

/// From the last fault until the check of the end of the run first found the journal
/// settled and steady.
pub const SETTLED: &str = "from the last fault to a settled journal";

/// From the last fault until the last write, read and wait of the run ended, in a run
/// whose end is not red.
pub const WHOLE_END: &str = "from the last fault to the end of the run";

/// The longest time with no answer to the last work of the run, once the journals settled
/// for the first time, with the wait for the last looks
/// ([`Budget::longest_silence`](crate::end::Budget::longest_silence)).
pub const SILENCE: &str = "the longest silence after a settled journal";

/// In a run in waves, from the end of a window of faults until the journal was
/// settled and steady in the quiet gap after it.
pub const GAP_SETTLED: &str = "from the end of a window of faults to a settled journal";

/// One value of a measure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Took {
    time: Duration,
    /// The seed that took this time.
    seed: u64,
}

/// The longest value of each measure, by its name ([module docs](self)).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Longest(BTreeMap<&'static str, Took>);

impl Longest {
    /// Keeps `time`, which `seed` took for `what`, when it is longer than the one
    /// known so far.
    pub fn keep(&mut self, what: &'static str, time: Duration, seed: u64) {
        let new = Took { time, seed };
        let longest = self.0.entry(what).or_insert(new);
        if time > longest.time {
            *longest = new;
        }
    }

    /// Keeps each value of `other` that is longer than the one known so far.
    pub fn absorb(&mut self, other: &Self) {
        for (what, took) in &other.0 {
            self.keep(what, took.time, took.seed);
        }
    }
}

/// One line for each measure.
impl fmt::Display for Longest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (what, Took { time, seed }) in &self.0 {
            let time = time.as_secs_f64();
            writeln!(f, "  longest {time:>5.1} s: {what} (seed {seed})")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_longest_time_keeps_its_seed() {
        let mut one = Longest::default();
        for (seconds, seed) in [(4, 7), (9, 8), (9, 9), (2, 10)] {
            one.keep(SETTLED, Duration::from_secs(seconds), seed);
        }
        let mut other = Longest::default();
        other.keep(SETTLED, Duration::from_secs(5), 11);
        other.keep(WHOLE_END, Duration::from_millis(12_340), 11);
        one.absorb(&other);
        assert_eq!(
            one.to_string(),
            "  longest   9.0 s: from the last fault to a settled journal (seed 8)\n  \
             longest  12.3 s: from the last fault to the end of the run (seed 11)\n"
        );
    }
}
