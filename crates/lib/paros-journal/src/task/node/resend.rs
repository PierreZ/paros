//! The wait between two re-sends of the open rounds of a leader.
//!
//! A re-send costs each acceptor a durable vote for each round of the page,
//! and a re-send on each beat can come faster than a slow disk writes the
//! votes again: the queue of each acceptor then grows for ever and no round
//! ends. So the wait doubles at each re-send, up to a cap
//! ([`Tunables::resend_max_ticks`](crate::config::Tunables::resend_max_ticks)),
//! and halves at each beat that decides a slot. With no open round the wait
//! is gone: the first loss of a new round is re-sent at the next beat.
//! Every open round is re-sent at least once each `cap + 1` beats, so a lost
//! `Accept` is never left unsent.

/// The wait between two re-sends of the open rounds.
#[derive(Debug)]
pub(super) struct Resend {
    /// The beats before the next re-send.
    wait: u64,
    /// The beats between this re-send and the next.
    gap: u64,
    /// The largest gap.
    cap: u64,
}

impl Resend {
    /// A wait with no open round, and gaps of at most `cap` beats.
    ///
    /// # Panics
    ///
    /// When `cap` is zero.
    pub(super) fn new(cap: u64) -> Self {
        assert!(cap > 0, "a re-send waits at most a beat or more");
        Self {
            wait: 0,
            gap: 1,
            cap,
        }
    }

    /// One beat: does the node re-send its open rounds now? `open` says
    /// whether it has an open round.
    pub(super) fn beat(&mut self, open: bool) -> bool {
        if !open {
            self.wait = 0;
            self.gap = 1;
            return false;
        }
        if self.wait > 0 {
            self.wait -= 1;
            return false;
        }
        self.wait = self.gap;
        self.gap = (self.gap * 2).min(self.cap);
        true
    }

    /// A slot was decided: the acceptors keep up, at least in part. The gap
    /// halves, and the wait is never longer than the gap.
    pub(super) fn decided(&mut self) {
        self.gap = (self.gap / 2).max(1);
        self.wait = self.wait.min(self.gap);
    }
}

#[cfg(test)]
mod tests {
    use super::Resend;

    /// The beats, from the first, at which `resend` re-sends in `beats`
    /// beats with an open round.
    fn sends(resend: &mut Resend, beats: u64) -> Vec<u64> {
        (0..beats).filter(|_| resend.beat(true)).collect()
    }

    #[test]
    fn the_gap_doubles_up_to_the_cap() {
        let mut resend = Resend::new(4);
        // Waits of 1, 2, 4, then 4 beats between two re-sends.
        assert_eq!(sends(&mut resend, 22), vec![0, 2, 5, 10, 15, 20]);
    }

    #[test]
    fn no_open_round_resets_the_wait() {
        let mut resend = Resend::new(64);
        assert_eq!(sends(&mut resend, 8), vec![0, 2, 5]);
        assert!(!resend.beat(false));
        assert_eq!(
            sends(&mut resend, 3),
            vec![0, 2],
            "a new round starts at one beat"
        );
    }

    #[test]
    fn a_decision_halves_the_gap_and_clamps_the_wait() {
        let mut resend = Resend::new(64);
        // Re-sends at 0, 2, 5, 10, 19: the gap is 32 now, the wait 16.
        assert_eq!(sends(&mut resend, 20), vec![0, 2, 5, 10, 19]);
        resend.decided();
        // The gap is 16 and the wait at most 16: the next re-send comes
        // within 17 beats, the one after within 16 more.
        let next = sends(&mut resend, 34);
        assert_eq!(next.len(), 2, "{next:?}");
        assert!(next[0] <= 16, "{next:?}");
        assert_eq!(next[1] - next[0], 17);
    }

    #[test]
    fn steady_decisions_keep_the_gap_from_one_beat() {
        // A decision at every beat keeps the gap at one: re-sends every
        // other beat at most, never each beat.
        let mut resend = Resend::new(64);
        let mut sent = 0;
        for _ in 0..10 {
            if resend.beat(true) {
                sent += 1;
            }
            resend.decided();
        }
        assert_eq!(sent, 5);
    }

    #[test]
    fn an_open_round_is_resent_within_the_cap() {
        let mut resend = Resend::new(8);
        let at = sends(&mut resend, 200);
        assert!(at.windows(2).all(|pair| pair[1] - pair[0] <= 9), "{at:?}");
    }

    #[test]
    #[should_panic(expected = "a re-send waits at most a beat")]
    fn a_cap_is_above_zero() {
        let _ = Resend::new(0);
    }
}
