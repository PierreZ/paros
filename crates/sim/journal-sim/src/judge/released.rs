//! The judge of the matchmakers that ended on a release ([`Event::MatchmakerReleased`]):
//! each one was asked to leave ([`Event::MatchmakerLeaves`]), and the newest chosen set
//! does not name it, then or later. A set is chosen once a
//! matchmaker found it chosen ([`Event::SetChosen`]), or once a member serves it
//! ([`Event::MatchmakerReport`]): the first set of a journal is chosen by its
//! configuration, and only a report shows it.
//!
//! A machine deletes the store of a released matchmaker. Matchmaker Paxos shuts the old
//! matchmakers down once the new set is chosen (MMP §5): from then on, no handover and
//! no node asks the old set. A set that names a released matchmaker after its release
//! needs a store that is gone, and a set chosen before it that is still the newest one
//! needs it too.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{Event, MatchmakerRef, MatchmakerReport, Stamped};
use crate::judge::{Judge, Verdict, red};

/// Turns red when a matchmaker ends on a release that it was not asked for, or while a
/// chosen set at or after the newest one names it.
#[derive(Debug, Default)]
pub struct Released {
    /// The matchmakers that the program wants out.
    leaving: BTreeSet<MatchmakerRef>,
    /// The matchmakers that ended on a release.
    ended: BTreeSet<MatchmakerRef>,
    /// The members of each chosen set, by generation.
    chosen: BTreeMap<u64, BTreeSet<MatchmakerRef>>,
    verdict: Option<Verdict>,
}

impl Released {
    fn read(&mut self, event: &Stamped) -> Option<Verdict> {
        match &event.event {
            Event::MatchmakerLeaves { matchmaker } => {
                self.leaving.insert(*matchmaker);
                None
            }
            Event::MatchmakerReleased { matchmaker } => {
                self.ended.insert(*matchmaker);
                if !self.leaving.contains(matchmaker) {
                    let why = format!(
                        "matchmaker {} ended on a release, and nobody asked it to leave",
                        matchmaker.0
                    );
                    return Some(red(event.seq, why));
                }
                let (generation, members) = self.chosen.last_key_value()?;
                members.contains(matchmaker).then(|| {
                    let why = format!(
                        "matchmaker {} ended on a release, and the set chosen at generation \
                         {generation} names it",
                        matchmaker.0
                    );
                    red(event.seq, why)
                })
            }
            Event::SetChosen {
                generation,
                members,
                ..
            }
            | Event::MatchmakerReport {
                report:
                    MatchmakerReport {
                        generation,
                        members,
                        active: true,
                        ..
                    },
                ..
            } => {
                let members: BTreeSet<MatchmakerRef> = members.iter().copied().collect();
                // A boot can find an old set again, and a member that missed a stop still
                // serves an old set: only the newest set counts.
                let newest = self
                    .chosen
                    .last_key_value()
                    .is_none_or(|(g, _)| generation >= g);
                let gone = members.intersection(&self.ended).next().copied();
                let gone = gone.filter(|_| newest);
                self.chosen.insert(*generation, members);
                gone.map(|matchmaker| {
                    let why = format!(
                        "the set chosen at generation {generation} names matchmaker {}, which \
                         ended on a release",
                        matchmaker.0
                    );
                    red(event.seq, why)
                })
            }
            _ => None,
        }
    }
}

impl Judge for Released {
    fn name(&self) -> &'static str {
        "released"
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
