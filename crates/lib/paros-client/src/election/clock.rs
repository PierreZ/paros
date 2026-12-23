//! What a candidate measures on its own clock: how long the others are
//! silent, and how long its own renewals keep its turn. Pure: the caller
//! gives the time.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use paros_consensus::journal::Seq;

use super::Config;
use super::command::Session;
use super::state::State;

/// The sessions of the others, and since when each one is silent.
#[derive(Debug, Default)]
pub(super) struct Silence {
    /// The last record of each session, and when this candidate first saw
    /// it.
    seen: BTreeMap<Session, (Seq, Duration)>,
}

impl Silence {
    /// Looks at `state`, which was read before `now`.
    pub(super) fn look(&mut self, state: &State, now: Duration) {
        let before = std::mem::take(&mut self.seen);
        for (session, row) in state.sessions() {
            let since = match before.get(&session) {
                Some((last, since)) if *last == row.last => *since,
                _ => now,
            };
            self.seen.insert(session, (row.last, since));
        }
    }

    /// The first session but `own` that was silent for `timeout`, and its
    /// last record.
    pub(super) fn over(
        &self,
        own: Option<Session>,
        now: Duration,
        timeout: Duration,
    ) -> Option<(Session, Seq)> {
        self.seen
            .iter()
            .find(|(session, (_, since))| {
                Some(**session) != own && now.saturating_sub(*since) >= timeout
            })
            .map(|(session, (last, _))| (*session, *last))
    }
}

/// The time between two renewals of a session.
///
/// Only the leader needs a fresh lease. A candidate that `waits` only shows
/// that it is alive, so it writes less often. This also leaves room on a slow
/// journal: a candidate that reads less than the others write never comes to
/// the end.
pub(super) fn heartbeat(config: &Config, waits: bool) -> Duration {
    if waits {
        config.heartbeat.max(config.lease / 2)
    } else {
        config.heartbeat
    }
}

/// What this candidate wrote to keep one session of its own alive.
#[derive(Debug, Default)]
pub(super) struct Renewals {
    /// The renewals that the fold did not show yet: the number of each one,
    /// and the time just before it was sent. One that was sent a lease ago
    /// keeps nothing alive any more, and leaves.
    sent: VecDeque<(u64, Duration)>,
    /// The number of the last renewal, and the time just before it was sent.
    last: Option<(u64, Duration)>,
    /// The time just before the newest write that the fold showed was sent.
    landed: Option<Duration>,
}

impl Renewals {
    /// The renewals of a session whose own join was sent just after `sent`.
    /// `None` when the candidate does not know which of its joins opened the
    /// session: then only a renewal says that it is alive.
    pub(super) fn of_join(sent: Option<Duration>) -> Self {
        Self {
            sent: VecDeque::new(),
            last: None,
            landed: sent,
        }
    }

    /// Takes a number for the next renewal, sent just after `now`. `landed`
    /// is the last number that the fold shows.
    pub(super) fn send(&mut self, landed: u64, now: Duration, lease: Duration) -> u64 {
        let number = self.last.map_or(landed, |(sent, _)| landed.max(sent)) + 1;
        self.sent.retain(|(_, at)| now.saturating_sub(*at) < lease);
        self.sent.push_back((number, now));
        self.last = Some((number, now));
        number
    }

    /// The fold shows the renewal `number`.
    pub(super) fn land(&mut self, number: u64) {
        while let Some((sent, at)) = self.sent.front().copied()
            && sent <= number
        {
            if sent == number {
                self.landed = Some(at);
            }
            self.sent.pop_front();
        }
    }

    /// Is it time to write again, one `heartbeat` after the last write?
    pub(super) fn due(&self, now: Duration, heartbeat: Duration) -> bool {
        let last = self.last.map(|(_, at)| at).or(self.landed);
        last.is_none_or(|last| now.saturating_sub(last) >= heartbeat)
    }

    /// The time just before the newest write that landed was sent.
    pub(super) fn landed(&self) -> Option<Duration> {
        self.landed
    }

    /// Until when the session is alive for its own candidate.
    pub(super) fn until(&self, lease: Duration) -> Option<Duration> {
        self.landed.map(|landed| landed + lease)
    }
}

#[cfg(test)]
mod tests;
