//! The judge of the silent batchers: a handle does not go back at once to a
//! batcher that does not answer, while another one does.
//!
//! A handle sends each copy of a request to a batcher ([`Event::Copy`]). A
//! copy with no reply after a re-send period, whose request the handle then
//! sends again, shows that its batcher (or the tasks after it) is silent. For
//! some re-send periods after that, a copy to this batcher is
//! red while another batcher is live. Else every write that meets the dead
//! batcher waits for a re-send, for as long as the machine is down.
//!
//! The judge sees the wire, on the clock of the simulation, and the clock
//! of the handle drifts. So it takes only what holds on both:
//!
//! - It calls a batcher live only when every copy that the handle sent to
//!   it had a reply within a quarter of a period (the shortest wait after
//!   which the handle calls a batcher silent is half of one), or when the
//!   wait of the copy ended so long ago that the handle passes over the
//!   batcher no more ([`Flight::forgotten`]).
//! - The wait of a copy ends after one period of silence, which can take
//!   longer than a period while data moves. Each copy says how much silence
//!   the connection had ([`Event::Copy`]), measured below the handle. So the
//!   end needs no word of the handle, also for a call that got no reply. The
//!   judge works it out at the next copy of the connection, so data that moves
//!   after the end, for another call, can put it later. While data never
//!   rests, a wait has no end that the judge knows: its batcher is not live.
//! - It judges half of the time for which the handle passes over a silent
//!   batcher ([`Flight::passed_over`]).
//! - A copy shows no silence when a caller may have dropped its wait, or
//!   when two waits send copies of one request at once.
//! - A reply to a request ends the silence of the batcher of its last copy,
//!   and of each batcher that got a copy when two waits sent them.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use crate::event::{Event, Stamped};
use crate::judge::{Judge, Verdict, red};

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
    /// The silence of the connection until its last copy.
    quiet: Duration,
    resend: Duration,
    /// For how many re-send periods the handle passes over a silent batcher.
    passes_over: u32,
    /// How many times the workload waited on a ticket again before its
    /// last copy.
    waits: u64,
    /// Two waits send copies of the request at once.
    shared: bool,
    /// Each batcher that got a copy.
    asked: BTreeSet<(usize, u64)>,
}

impl Flight {
    /// For how long after the copy that shows a silence the judge asks the
    /// handle to pass over the batcher: half of the time of the handle.
    fn passed_over(&self) -> Duration {
        self.resend * (self.passes_over / 2)
    }

    /// For how long after the wait of an unanswered copy its batcher can still
    /// be silent for the handle: the time of the handle, and one period for
    /// the drift of its clock.
    fn forgotten(&self) -> Duration {
        self.resend * (self.passes_over + 1)
    }
}

/// Copies that left at one time with no reply within a quarter of a period.
#[derive(Debug)]
struct Open {
    copies: usize,
    /// The silence of the connection until then.
    quiet: Duration,
    /// The latest time at which their wait can have ended, once it did.
    ended: Option<Duration>,
}

/// What a handle knows of one batcher, as the wire shows it.
#[derive(Debug, Default)]
struct Seen {
    /// The generation of the place that the copies went to.
    generation: u64,
    /// The copies whose wait can still make the batcher silent, by the time
    /// of the copy.
    open: BTreeMap<Duration, Open>,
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
    /// `copy` leaves the connection. A copy whose wait ended long before it
    /// makes the batcher silent no more.
    fn pass(&mut self, copy: &Flight) {
        let (now, resend) = (copy.sent, copy.resend);
        self.open.retain(|_, open| {
            let silence = copy.quiet.saturating_sub(open.quiet);
            if open.ended.is_none()
                && let Some(since) = silence.checked_sub(resend)
            {
                open.ended = Some(now.saturating_sub(since));
            }
            let ago = open.ended.map(|end| now.saturating_sub(end));
            ago.is_none_or(|ago| ago <= copy.forgotten())
        });
    }
}

impl SilentBatchers {
    fn copy(&mut self, at: u64, wire: (u64, u64), mut copy: Flight, batchers: usize) -> Verdict {
        let (connection, batcher) = (copy.connection, copy.batcher);
        let (now, resend, generation) = (copy.sent, copy.resend, copy.generation);
        let (quiet, passed_over) = (copy.quiet, copy.passed_over());
        for ((of, _), seen) in &mut self.seen {
            if *of == connection {
                seen.pass(&copy);
            }
        }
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
            seen.is_none_or(|seen| seen.open.is_empty())
        };
        let silent = self.seen.get(&(connection, batcher)).and_then(|s| s.silent);
        let verdict = silent
            .filter(|since| now.saturating_sub(*since) < passed_over)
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
        let open = seen.open.entry(now).or_insert(Open {
            copies: 0,
            quiet,
            ended: None,
        });
        open.copies += 1;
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
            && let Some(open) = seen.open.get_mut(&flight.sent)
        {
            open.copies -= 1;
            if open.copies == 0 {
                seen.open.remove(&flight.sent);
            }
        }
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
                passes_over,
                at,
                quiet,
                waits,
            } => {
                let copy = Flight {
                    connection,
                    batcher,
                    generation,
                    sent: at,
                    quiet,
                    resend,
                    passes_over,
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
