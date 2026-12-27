//! The silence of a wait: the time that passed while nothing moved on the
//! links that the wait is on ([`paros_consensus::links`]).
//!
//! A handle ends a call after [`Tunables::call_timeout`] of silence, and sends
//! a request again after [`Tunables::resend`] of it. A batcher forgets a
//! request the same way. The task that answers may wait itself, on links that
//! the caller does not see: it says so with a
//! [`Packet::Underway`](crate::wire::Packet::Underway), and the silence stands.

use std::time::Duration;

use paros_consensus::links::{Links, Moving};

use crate::config::{Address, Tunables};

/// The silence of one wait since it began.
#[derive(Debug)]
pub(crate) struct Silence {
    links: Links<Address>,
    /// The time of the last look that counted or that saw data move.
    seen: Duration,
    /// The time that counted.
    counted: Duration,
    stands: bool,
}

impl Silence {
    pub(crate) fn new(now: Duration) -> Self {
        Self {
            links: Links::default(),
            seen: now,
            counted: Duration::ZERO,
            stands: false,
        }
    }

    /// Whether data moved at the last look, so that its time did not count.
    pub(crate) fn stands(&self) -> bool {
        self.stands
    }

    /// How long to wait before the next look, for something that is due at a
    /// silence of `due`: a tick at most, and nothing once it is due. While
    /// data moves only a whole tick can change the silence, so a shorter wait
    /// would look again and again at the same time.
    pub(crate) fn next_look(&self, due: Duration, tunables: &Tunables) -> Duration {
        let left = due.saturating_sub(self.counted);
        if self.stands && !left.is_zero() {
            return tunables.tick;
        }
        left.min(tunables.tick)
    }

    /// The silence at `now`. `moving` gives each link of the wait that
    /// carries data now; `told` says
    /// that the task that answers said not long ago that its own data moves.
    /// The caller looks at each tick: the time since the last look counts whole
    /// or not at all.
    pub(crate) fn at(
        &mut self,
        now: Duration,
        told: bool,
        moving: Vec<(Address, Moving)>,
        tunables: &Tunables,
    ) -> Duration {
        let passed = now.saturating_sub(self.seen);
        if !told && !moving.is_empty() && passed < tunables.tick {
            // The share of a link is for a whole tick.
            self.stands = true;
            return self.counted;
        }
        let pace = self.links.pace(moving, tunables.call_ticks());
        self.seen = now;
        self.stands = told || !pace.counts();
        if self.stands {
            probe!(
                reachable,
                "paros-journal: a wait does not count the time while data moves"
            );
        } else {
            self.counted += passed;
        }
        self.counted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TICK: Duration = Tunables::DEFAULT.tick;

    fn at(silence: &mut Silence, ticks: u32, told: bool, bytes: Option<u64>) -> Duration {
        let moving = bytes.map(|carried| {
            let most = 40 << 20;
            (Address::from("node-1"), Moving { carried, most })
        });
        let moving = moving.into_iter().collect();
        silence.at(TICK * ticks, told, moving, &Tunables::DEFAULT)
    }

    #[test]
    fn a_silent_wait_counts_all_its_time() {
        let mut silence = Silence::new(Duration::ZERO);
        assert_eq!(at(&mut silence, 1, false, None), TICK);
        assert_eq!(at(&mut silence, 60, false, None), TICK * 60);
    }

    #[test]
    fn the_time_stands_while_data_moves_and_goes_on_after() {
        let mut silence = Silence::new(Duration::ZERO);
        assert_eq!(at(&mut silence, 2, false, None), TICK * 2);
        for tick in 3..100 {
            assert_eq!(
                at(&mut silence, tick, false, Some(u64::from(tick) * 100)),
                TICK * 2
            );
        }
        assert_eq!(at(&mut silence, 100, false, None), TICK * 3);
    }

    #[test]
    fn the_time_stands_while_the_task_that_answers_says_that_its_data_moves() {
        let mut silence = Silence::new(Duration::ZERO);
        assert_eq!(at(&mut silence, 50, true, None), Duration::ZERO);
        assert_eq!(at(&mut silence, 51, false, None), TICK);
    }

    #[test]
    fn a_link_that_never_rests_still_ends_the_wait() {
        // A lost request behind steady traffic: 1 MB in each tick.
        let mut silence = Silence::new(Duration::ZERO);
        let limit = Tunables::DEFAULT.call_timeout;
        let ends = (1..1000)
            .find(|tick| at(&mut silence, *tick, false, Some(u64::from(*tick) << 20)) >= limit);
        assert!(ends.is_some(), "the wait ends");
    }

    #[test]
    fn a_wait_that_stands_never_looks_before_a_tick() {
        let tunables = Tunables::DEFAULT;
        let nanosecond = Duration::from_nanos(1);
        let mut silence = Silence::new(Duration::ZERO);
        assert_eq!(at(&mut silence, 1, false, None), TICK);
        let due = TICK + nanosecond;
        assert_eq!(silence.next_look(due, &tunables), nanosecond);
        // The rest of the silence is short, and data moves.
        assert_eq!(at(&mut silence, 1, false, Some(10)), TICK);
        assert_eq!(silence.next_look(due, &tunables), TICK);
        assert_eq!(silence.next_look(TICK, &tunables), Duration::ZERO);
    }
}
