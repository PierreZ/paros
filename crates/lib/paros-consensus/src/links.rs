//! **Slow is not dead**: a wait counts only silence.
//!
//! A task that waits for a peer counts its ticks and acts when they run out:
//! it campaigns, opens a new round, resigns, or asks again. Two machines
//! share one connection, and its messages arrive in order. So on a slow link
//! the answer waits behind the large values sent before it, and the ticks run
//! out while the data still moves. Each new round then puts one more copy
//! of every open value behind the earlier ones, and ends before its own copy
//! arrives: the link carries copies of rounds that ended, for ever.
//!
//! So a tick counts only when nothing moves between the task and the peers
//! that it waits for ([`Pace::Silent`]). This is the rule of the connections
//! of `FoundationDB` (`connectionMonitor`): a connection fails only when no
//! byte came within its timeout, and a request on it has no timer. While data
//! moves, the clocks stand still, and nothing goes a second time.
//!
//! **A lost message ends the wait too.** Steady traffic could hide a lost
//! message for ever. The messages arrive in order, so the answer to a
//! message is behind at most what waited on the link, in each direction. Once
//! a link carried more than that, the message or its answer is lost. So a tick
//! counts again each time that every link that moves carried its share
//! ([`Pace::Passed`]), and a whole wait takes all that can wait on the link in
//! both directions ([`Moving::most`]).

use std::collections::BTreeMap;

/// A link on which data moves now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Moving {
    /// The bytes that it carried so far, both ways. The count starts again with
    /// a new connection.
    pub carried: u64,
    /// The most bytes that can wait on it, both ways together: a message and
    /// its answer are through, or lost, once the link carried as many.
    pub most: u64,
}

impl Moving {
    /// The link that `self` and `next` make, one after the other.
    #[must_use]
    pub fn then(self, next: Self) -> Self {
        Self {
            carried: self.carried.saturating_add(next.carried),
            most: self.most.saturating_add(next.most),
        }
    }
}

/// What one tick of a wait is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Pace {
    /// Nothing moves on the links that the wait is on: the tick counts, and
    /// what got no answer goes again.
    #[default]
    Silent,
    /// Data still moves: the tick does not count, and nothing goes again.
    Stands,
    /// Data still moves, and each link that moves carried its share since the
    /// last tick that counted: the tick counts, and nothing goes again.
    Passed,
}

impl Pace {
    /// Whether the clocks of the wait go on by this tick.
    #[must_use]
    pub fn counts(self) -> bool {
        self != Self::Stands
    }
}

/// The links of one task that carry data now, by the peer at their other end,
/// each with the bytes that it had carried at the last tick that counted.
#[derive(Clone, Debug)]
pub struct Links<K> {
    counted: BTreeMap<K, u64>,
}

impl<K> Default for Links<K> {
    fn default() -> Self {
        Self {
            counted: BTreeMap::new(),
        }
    }
}

impl<K: Ord> Links<K> {
    /// The pace of the next tick of a wait of `ticks` ticks. `moving` gives
    /// each peer that the wait is on whose link carries data now. A count that
    /// fell is a new connection: it starts again.
    pub fn pace(&mut self, moving: impl IntoIterator<Item = (K, Moving)>, ticks: u64) -> Pace {
        let now: BTreeMap<K, Moving> = moving.into_iter().collect();
        if now.is_empty() {
            self.counted.clear();
            return Pace::Silent;
        }
        let mut passed = true;
        for (peer, Moving { carried, most }) in now {
            let counted = self.counted.entry(peer).or_insert(carried);
            *counted = (*counted).min(carried);
            passed &= carried - *counted >= (most / ticks.max(1)).max(1);
        }
        if !passed {
            return Pace::Stands;
        }
        // The shares of the next tick start here. A peer that moves nothing
        // now has no part in it.
        self.counted.clear();
        Pace::Passed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Ten ticks and links of 400 bytes: a share is 40 bytes.
    fn pace(links: &mut Links<u8>, moving: &[(u8, u64)]) -> Pace {
        let most = 400;
        let moving = moving.iter();
        links.pace(
            moving.map(|(peer, carried)| {
                (
                    *peer,
                    Moving {
                        carried: *carried,
                        most,
                    },
                )
            }),
            10,
        )
    }

    #[test]
    fn a_silent_link_counts_each_tick() {
        let mut links = Links::default();
        for _ in 0..3 {
            assert_eq!(pace(&mut links, &[]), Pace::Silent);
        }
        assert!(Pace::Silent.counts());
    }

    #[test]
    fn a_link_that_moves_counts_one_tick_for_each_share() {
        let mut links = Links::default();
        assert_eq!(pace(&mut links, &[(1, 1000)]), Pace::Stands);
        assert_eq!(pace(&mut links, &[(1, 1039)]), Pace::Stands);
        assert_eq!(pace(&mut links, &[(1, 1040)]), Pace::Passed);
        // The next share starts at the next tick.
        assert_eq!(pace(&mut links, &[(1, 1045)]), Pace::Stands);
        assert_eq!(pace(&mut links, &[(1, 1085)]), Pace::Passed);
        assert!(!Pace::Stands.counts());
        assert!(Pace::Passed.counts());
    }

    #[test]
    fn the_slowest_link_that_moves_holds_the_tick() {
        let mut links = Links::default();
        assert_eq!(pace(&mut links, &[(1, 0), (2, 0)]), Pace::Stands);
        assert_eq!(pace(&mut links, &[(1, 500), (2, 30)]), Pace::Stands);
        // The link of 2 is done: 1 alone decides.
        assert_eq!(pace(&mut links, &[(1, 510)]), Pace::Passed);
    }

    #[test]
    fn a_new_connection_starts_its_share_again() {
        let mut links = Links::default();
        assert_eq!(pace(&mut links, &[(1, 900)]), Pace::Stands);
        assert_eq!(pace(&mut links, &[(1, 10)]), Pace::Stands);
        assert_eq!(pace(&mut links, &[(1, 49)]), Pace::Stands);
        assert_eq!(pace(&mut links, &[(1, 50)]), Pace::Passed);
    }
}
