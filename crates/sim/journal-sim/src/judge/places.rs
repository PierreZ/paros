//! The judge of the places: a task that knows where a helper or a replica runs now sends
//! it no work and no ask at an old place (#2286 (replace dead roles)).
//!
//! A batcher, an unbatcher or a proxy leader whose machine is gone runs again
//! on another machine, at a place of the next generation
//! ([`Event::HelperMoved`]). Each program learns of it at a time of its own
//! ([`Event::HelperTold`]), and until then its packets go to the old place.
//! From then on, a packet of the program to an older place
//! ([`Event::ToHelper`]) is red: a leader that keeps its old list hands slots
//! to a proxy leader that never answers, for as long as it leads.
//!
//! A replica moves the same way, and says itself where it is to the nodes when it
//! hears no leader: a leader that goes on with its old store never ends a change of
//! members. The pull of the new replica from the former store of its place goes to
//! the old place on purpose, and is no such packet.
//!
//! An answer is not such a packet: it goes to the address that its question
//! named, and a helper that was replaced can still run and ask.
//!
//! The generations of one helper count up by one, so no two controllers
//! replace it twice for one loss: another order is red too.

use std::collections::BTreeMap;

use crate::event::{Event, HelperRef, Stamped};
use crate::judge::{Judge, Verdict, red};

/// Turns red when a program sends a packet to a place of a helper that it
/// knows is old.
#[derive(Debug, Default)]
pub struct Places {
    /// The generation of each helper that moved.
    moved: BTreeMap<HelperRef, u64>,
    /// The highest generation that each program knows of each helper.
    told: BTreeMap<(u64, HelperRef), u64>,
    verdict: Option<Verdict>,
}

impl Places {
    fn read(&mut self, event: &Stamped) -> Option<Verdict> {
        match &event.event {
            Event::HelperMoved { helper, generation } => {
                let before = self.moved.insert(*helper, *generation).unwrap_or(1);
                (*generation != before + 1).then(|| {
                    red(
                        event.seq,
                        format!("{helper} moved to generation {generation} after {before}"),
                    )
                })
            }
            Event::HelperTold {
                program,
                helper,
                generation,
            } => {
                let told = self.told.entry((*program, *helper)).or_default();
                *told = (*told).max(*generation);
                let booked = self.moved.get(helper).copied().unwrap_or(1);
                (*generation > booked).then(|| {
                    red(
                        event.seq,
                        format!(
                            "program {program} knows generation {generation} of {helper}, which \
                             is booked at {booked}"
                        ),
                    )
                })
            }
            Event::ToHelper {
                program,
                helper,
                generation,
            } => {
                let told = self.told.get(&(*program, *helper))?;
                (generation < told).then(|| {
                    red(
                        event.seq,
                        format!(
                            "program {program} sent a packet to the old place {generation} of \
                             {helper}: it knows the place {told}"
                        ),
                    )
                })
            }
            _ => None,
        }
    }
}

impl Judge for Places {
    fn name(&self) -> &'static str {
        "places"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if self.verdict.is_none() {
            self.verdict = self.read(event);
        }
        self.finish()
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
