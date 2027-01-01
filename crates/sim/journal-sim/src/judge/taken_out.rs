//! The judge of the nodes that a cell took out of a journal: from then on, no
//! configuration in force names one ([`Event::TakenOut`]).
//!
//! A cell takes a node out for ever: its machine stops it and deletes its store, with
//! every promise and vote that it held. That is safe only when no leader needs them, then
//! or later. The garbage collection of Matchmaker Paxos gives that moment: the
//! matchmakers dropped each configuration that names the node, and they refuse every
//! later one.
//!
//! The configurations in force are those that the leader with the highest ballot names:
//! its own, and each prior one whose garbage collection is not effective
//! ([`crate::event::LeadReport::prior`]). A deposed leader can report an old one for a while: it
//! needs nothing from the nodes, because every quorum refuses its ballot.

use std::collections::BTreeSet;

use crate::event::{AcceptorId, Ballot, Event, Stamped};
use crate::judge::{Judge, Verdict, red};

/// Turns red when a configuration in force names a node that the cell took out.
#[derive(Debug, Default)]
pub struct TakenOut {
    out: BTreeSet<AcceptorId>,
    /// The highest ballot of a leader that reported, and each node that its
    /// configurations in force name.
    in_force: Option<(Ballot, BTreeSet<AcceptorId>)>,
    verdict: Option<Verdict>,
}

impl TakenOut {
    fn read(&mut self, event: &Stamped) -> Option<Verdict> {
        match &event.event {
            Event::TakenOut { acceptor } => {
                self.out.insert(*acceptor);
            }
            Event::NodeReport { report, .. } => {
                let lead = report.leading.as_ref()?;
                let highest = self.in_force.as_ref().map(|(ballot, _)| *ballot);
                if highest > Some(report.ballot) {
                    return None;
                }
                let prior = lead.prior.iter().flatten();
                let named = report.members.iter().chain(prior).copied().collect();
                self.in_force = Some((report.ballot, named));
            }
            _ => return None,
        }
        let (ballot, named) = self.in_force.as_ref()?;
        let node = named.intersection(&self.out).next()?;
        let why = format!(
            "the cell took node {} out, and the leader of {ballot:?} names it in a \
             configuration in force",
            node.0
        );
        Some(red(event.seq, why))
    }
}

impl Judge for TakenOut {
    fn name(&self) -> &'static str {
        "taken out"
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
