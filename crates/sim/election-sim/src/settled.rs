//! What a settled election is, for the check of the end of a run
//! ([`journal_sim::end`]): the journal is settled, and nothing is open in the election
//! ([`judge::unsettled`]).
//!
//! The members show who leads only when an observer gets an answer. So a look speaks of
//! the time of the last answer, and the looks that count are one timeout of a session
//! apart in both times. Three of them span the time for which the judge `stays` asks for
//! one leader.

use std::time::Duration;

use async_trait::async_trait;
use journal_sim::end::journals::Journals;
use journal_sim::end::{During, LOOKS, Open, Settled};
use moonpool_sim::SimContext;

use crate::event::Registry;
use crate::judge::{self, Reign, Run};

const _: () = assert!(LOOKS as u64 - 1 == judge::STEADY);

/// The election and the journal below it.
pub struct Elected<'a> {
    journals: Journals<'a>,
    registry: &'a Registry,
    /// The timeout of a session of this run.
    timeout: Duration,
    /// The leader at the last look, if one led.
    last: Option<Reign>,
    red: Result<(), String>,
}

impl<'a> Elected<'a> {
    /// The election of `registry` on `journals`, with sessions of `timeout`.
    #[must_use]
    pub fn new(journals: Journals<'a>, registry: &'a Registry, timeout: Duration) -> Self {
        Self {
            journals,
            registry,
            timeout,
            last: None,
            red: Ok(()),
        }
    }
}

/// Why the leader `now` is no proof that the election did not change since the last look,
/// which found `last`, or that the members still learn who leads.
fn changed(last: Option<Reign>, now: Reign, silent: Duration, timeout: Duration) -> Vec<Open> {
    let mut open = Vec::new();
    if let Some(last) = last
        && (last.turn != now.turn || now.since > last.until)
    {
        open.push(Open::new(
            "changed",
            format!("{:?} leads only since {} ms", now.turn, now.since),
        ));
    }
    if silent > timeout {
        open.push(Open::new(
            "silent",
            format!("no member learned who leads for {silent:?}"),
        ));
    }
    open
}

#[async_trait]
impl Settled for Elected<'_> {
    fn look(&mut self, ctx: &SimContext, during: During) -> Vec<Open> {
        let mut open = self.journals.look(ctx, during);
        let (events, records) = (self.registry.events(), self.registry.records());
        let seen = self.registry.seen();
        let run = Run {
            events: &events,
            records: &records,
            seen: &seen,
        };
        let election = judge::unsettled(run).into_iter();
        open.extend(election.map(|(name, why)| Open::new(name, why)));
        let now = judge::reign(run).ok();
        if let Some(now) = now {
            let silent = Duration::from_millis(self.registry.now().saturating_sub(now.until));
            open.extend(changed(self.last, now, silent, self.timeout));
        }
        self.last = now;
        self.red = judge::broken(run);
        open
    }

    fn speaks_of(&self, now: Duration) -> Duration {
        self.last
            .map_or(now, |last| Duration::from_millis(last.until))
    }

    fn broken(&self) -> Result<(), String> {
        self.journals.broken()?;
        self.red.clone()
    }

    /// The timeout of a session, after which a candidate ends a silent leader, or the pace
    /// of the journal when that is longer.
    fn pace(&self) -> Duration {
        self.timeout.max(self.journals.pace())
    }

    async fn help(&mut self, ctx: &SimContext, end: Duration) {
        self.journals.help(ctx, end).await;
    }

    async fn rest(&mut self, ctx: &SimContext, time: Duration, during: During) {
        self.journals.rest(ctx, time, during).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_leader_that_changed_between_two_looks_is_named() {
        let reign = |term, since, until| Reign {
            turn: (term, 1),
            since,
            until,
        };
        let names = |last, now, silent| -> Vec<&'static str> {
            let silent = Duration::from_millis(silent);
            changed(last, now, silent, Duration::from_millis(1_000))
                .iter()
                .map(|open| open.name)
                .collect()
        };
        let last = Some(reign(4, 100, 2_000));
        assert_eq!(names(None, reign(4, 100, 2_000), 0), [""; 0]);
        assert_eq!(names(last, reign(4, 100, 3_000), 1_000), [""; 0]);
        assert_eq!(names(last, reign(5, 2_100, 3_000), 0), ["changed"]);
        // The same leader leads again: another one led between the looks.
        assert_eq!(names(last, reign(4, 2_500, 3_000), 0), ["changed"]);
        assert_eq!(names(last, reign(4, 100, 3_000), 1_001), ["silent"]);
    }
}
