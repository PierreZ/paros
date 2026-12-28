//! The judge of the silent batchers: a handle does not go back at once to a
//! batcher that does not answer, while another one does.
//!
//! A handle sends each copy of a request to a batcher ([`Event::Copy`]). A
//! copy with no reply after a re-send period, whose request the handle then
//! sends again, shows that its batcher (or the tasks after it) is silent. For
//! [`SILENT_PERIODS`] re-send periods after that, a copy to this batcher is
//! red while another batcher is live. Else every write that meets the dead
//! batcher waits for a re-send, for as long as the machine is down.
//!
//! The judge sees the wire, on the clock of the simulation, and the clock
//! of the handle drifts. So it takes only what holds on both:
//!
//! - It calls a batcher live only when every copy that the handle sent to
//!   it had a reply within a quarter of a period (the shortest wait after
//!   which the handle calls a batcher silent is half of one), or when the
//!   wait of the copy ended more than [`LIVE_PERIODS`] periods ago.
//! - A wait counts only silence, so it can last longer than a period while
//!   data moves. It ends at the latest with the next copy of the request, its
//!   reply, or the next request of the same client.
//! - It judges half of the time for which the handle passes over a silent
//!   batcher.
//! - A copy shows no silence when a caller may have dropped its wait, or
//!   when two waits send copies of one request at once.
//! - A reply to a request ends the silence of the batcher of its last copy,
//!   and of each batcher that got a copy when two waits sent them.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use crate::event::{Event, Stamped};
use crate::judge::{Judge, Verdict, red};

/// For how many re-send periods after the copy that shows a silence the
/// judge asks the handle to pass over the batcher: half of `SILENT_RESENDS`
/// of the handle of paros-journal.
const SILENT_PERIODS: u32 = 5;

/// For how many re-send periods after the wait of an unanswered copy its
/// batcher can still be silent for the handle: the ten periods of
/// `SILENT_RESENDS`, and one for the drift of its clock.
const LIVE_PERIODS: u32 = 11;

/// A request in flight.
#[derive(Clone, Debug)]
struct Flight {
    connection: u64,
    /// The batcher of its last copy.
    batcher: usize,
    /// The generation of its place.
    generation: u64,
    /// The time of its last copy.
    sent: Duration,
    resend: Duration,
    /// How many times the workload waited on a ticket again before its
    /// last copy.
    waits: u64,
    /// Two waits send copies of the request at once.
    shared: bool,
    /// Each batcher that got a copy.
    asked: BTreeSet<(usize, u64)>,
}

/// What a handle knows of one batcher, as the wire shows it.
#[derive(Debug, Default)]
struct Seen {
    /// The generation of the place that the copies went to.
    generation: u64,
    /// The copies with no reply within a quarter of a period, by the time of
    /// the copy and its request, each with the end of its wait, if it ended.
    open: BTreeMap<(Duration, (u64, u64)), Option<Duration>>,
    /// The time at which a copy showed that the batcher is silent, until a
    /// reply.
    silent: Option<Duration>,
}

/// Turns red when a handle sends a copy to a silent batcher while another
/// one is live.
#[derive(Debug, Default)]
pub struct SilentBatchers {
    /// Each request in flight, by its client and id.
    flights: BTreeMap<(u64, u64), Flight>,
    /// Each batcher of each connection.
    seen: BTreeMap<(u64, usize), Seen>,
    verdict: Option<Verdict>,
}

impl Seen {
    /// Whether no copy can still make this batcher silent for the handle.
    fn is_live(&self, now: Duration, resend: Duration) -> bool {
        self.open.iter().all(|((sent, _), end)| {
            end.is_some_and(|end| {
                let end = end.max(*sent + resend);
                now.saturating_sub(end) > resend * LIVE_PERIODS
            })
        })
    }
}

impl SilentBatchers {
    /// The waits of the open copies that `ended` names end at `now`. With
    /// `shared`, another wait of the request may have ended before: the later
    /// end counts.
    fn end_waits(&mut self, now: Duration, shared: bool, ended: impl Fn((u64, u64)) -> bool) {
        for seen in self.seen.values_mut() {
            for ((_, wire), end) in &mut seen.open {
                if ended(*wire) && (shared || end.is_none()) {
                    *end = Some(now);
                }
            }
        }
    }

    fn copy(&mut self, at: u64, wire: (u64, u64), mut copy: Flight, batchers: usize) -> Verdict {
        let (connection, batcher) = (copy.connection, copy.batcher);
        let (now, resend, generation) = (copy.sent, copy.resend, copy.generation);
        if let Some(before) = self.flights.remove(&wire) {
            let apart = now.saturating_sub(before.sent);
            copy.shared = before.shared || apart < resend / 2;
            copy.asked.extend(&before.asked);
            if !copy.shared && before.waits == copy.waits && apart >= resend {
                let seen = self.seen.entry((connection, before.batcher)).or_default();
                if seen.generation == before.generation {
                    seen.silent = Some(now);
                }
            }
        }
        self.end_waits(now, copy.shared, |open| open == wire);
        self.end_waits(now, false, |(client, id)| client == wire.0 && id < wire.1);
        // A batcher at a new place is another machine, which left no copy
        // with no reply yet.
        let seen = self.seen.entry((connection, batcher)).or_default();
        if seen.generation != generation {
            *seen = Seen {
                generation,
                ..Seen::default()
            };
        }
        self.flights.insert(wire, copy);
        let live = |other: &usize| {
            let seen = self.seen.get(&(connection, *other));
            seen.is_none_or(|seen| seen.is_live(now, resend))
        };
        let silent = self.seen.get(&(connection, batcher)).and_then(|s| s.silent);
        let verdict = silent
            .filter(|since| now.saturating_sub(*since) < resend * SILENT_PERIODS)
            .and_then(|since| {
                let other = (0..batchers).filter(|one| *one != batcher).find(live)?;
                Some(red(
                    at,
                    format!(
                        "connection {connection} sent a copy to batcher {batcher} at {now:?}: its \
                         copy before {since:?} had no reply, and batcher {other} answers"
                    ),
                ))
            });
        let seen = self.seen.entry((connection, batcher)).or_default();
        seen.open.insert((now, wire), None);
        verdict.unwrap_or(Verdict::Green)
    }

    fn replied(&mut self, now: Duration, wire: (u64, u64)) {
        let Some(flight) = self.flights.remove(&wire) else {
            return;
        };
        // Two waits: the reply can go to the wait of any of the copies.
        // A batcher that moved got no part of the reply to an old copy.
        let mut answers = BTreeSet::from([(flight.batcher, flight.generation)]);
        if flight.shared {
            answers.extend(&flight.asked);
        }
        for (batcher, generation) in &answers {
            if let Some(seen) = self.seen.get_mut(&(flight.connection, *batcher))
                && seen.generation == *generation
            {
                seen.silent = None;
            }
        }
        if let Some(seen) = self.seen.get_mut(&(flight.connection, flight.batcher))
            && seen.generation == flight.generation
            && now.saturating_sub(flight.sent) < flight.resend / 4
        {
            seen.open.remove(&(flight.sent, wire));
        }
        self.end_waits(now, flight.shared, |open| open == wire);
    }
}

impl Judge for SilentBatchers {
    fn name(&self) -> &'static str {
        "silent batchers"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if let Some(verdict) = &self.verdict {
            return verdict.clone();
        }
        match event.event {
            Event::Copy {
                connection,
                wire,
                batcher,
                generation,
                batchers,
                resend,
                at,
                waits,
            } => {
                let copy = Flight {
                    connection,
                    batcher,
                    generation,
                    sent: at,
                    resend,
                    waits,
                    shared: false,
                    asked: BTreeSet::from([(batcher, generation)]),
                };
                let verdict = self.copy(event.seq, wire, copy, batchers);
                if verdict.is_red() {
                    self.verdict = Some(verdict.clone());
                }
                verdict
            }
            Event::Replied { wire } => {
                self.replied(Duration::from_millis(event.time_ms), wire);
                Verdict::Green
            }
            _ => Verdict::Green,
        }
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
