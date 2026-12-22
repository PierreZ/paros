//! The judge of agreement: what the protocol lets two tasks hold is one
//! thing, never two.
//!
//! The judge of votes holds each acceptor to its own past. This judge holds
//! the tasks against each other, on four rules:
//!
//! - **one value per slot and ballot**: a proposer sends one value at a slot
//!   in a ballot, so the votes of all the acceptors there name one value. A
//!   vote is a durable `Vote` or one that a `Boot` reads back;
//! - **one chosen value per slot**: every learned record that a node writes
//!   at a slot holds one value, on every node. The stream names no learned
//!   record that a boot reads back;
//! - **one configuration per ballot**: a leader registers one configuration
//!   at a ballot, so two nodes that report configurations bound to one ballot
//!   name the same members. The first ballot (round zero) binds nothing: a
//!   node that heard no leader believes its first configuration at it, and
//!   an order of the owner may name another one there;
//! - **one matchmaker set per generation**: the handover of a generation
//!   chooses one successor (Matchmaker Paxos §5), so each set found chosen,
//!   and each set that an active matchmaker serves, is the only one of its
//!   generation.
//!
//! A break of these rules can stay hidden from the clients: a read asks one
//! node, and the diverged one may never answer.

use std::collections::BTreeMap;

use crate::event::{AcceptorId, Ballot, Event, MatchmakerRef, Stamped};
use crate::judge::{Judge, Verdict, red};

/// Turns red when two tasks hold two things where the protocol allows one.
#[derive(Debug, Default)]
pub struct Agreement {
    /// The first vote at each slot and ballot: its acceptor and its value.
    votes: BTreeMap<(u64, Ballot), (AcceptorId, u64)>,
    /// The first learned record of each slot: its node and its value.
    learned: BTreeMap<u64, (AcceptorId, u64)>,
    /// The first configuration reported at each ballot, sorted, with its
    /// node.
    configurations: BTreeMap<Ballot, (AcceptorId, Vec<AcceptorId>)>,
    /// The first set seen of each generation, sorted, with its matchmaker.
    sets: BTreeMap<u64, (MatchmakerRef, Vec<MatchmakerRef>)>,
    verdict: Option<Verdict>,
}

impl Agreement {
    fn vote(
        &mut self,
        acceptor: AcceptorId,
        slot: u64,
        ballot: Ballot,
        value: u64,
    ) -> Option<String> {
        let (other, first) = *self
            .votes
            .entry((slot, ballot))
            .or_insert((acceptor, value));
        (first != value).then(|| {
            format!(
                "acceptors {} and {} vote two values at slot {slot} and ballot {ballot:?}",
                other.0, acceptor.0
            )
        })
    }

    fn learn(&mut self, node: AcceptorId, slot: u64, value: u64) -> Option<String> {
        let (other, first) = *self.learned.entry(slot).or_insert((node, value));
        (first != value).then(|| {
            format!(
                "nodes {} and {} learned two values at slot {slot}",
                other.0, node.0
            )
        })
    }

    fn configuration(
        &mut self,
        node: AcceptorId,
        since: Ballot,
        members: &[AcceptorId],
    ) -> Option<String> {
        if since.round == 0 {
            return None;
        }
        let members = sorted(members);
        let (other, first) = self
            .configurations
            .entry(since)
            .or_insert_with(|| (node, members.clone()));
        (*first != members).then(|| {
            format!(
                "nodes {} and {} bind two configurations to ballot {since:?}: {first:?} and {members:?}",
                other.0, node.0
            )
        })
    }

    fn set(
        &mut self,
        matchmaker: MatchmakerRef,
        generation: u64,
        members: &[MatchmakerRef],
    ) -> Option<String> {
        let members = sorted(members);
        let (other, first) = self
            .sets
            .entry(generation)
            .or_insert_with(|| (matchmaker, members.clone()));
        (*first != members).then(|| {
            format!(
                "matchmakers {} and {} hold two sets of generation {generation}: {first:?} and {members:?}",
                other.0, matchmaker.0
            )
        })
    }

    fn judge(&mut self, event: &Event) -> Option<String> {
        match event {
            Event::Vote {
                acceptor,
                slot,
                ballot,
                value,
            } => self.vote(*acceptor, *slot, *ballot, *value),
            Event::Boot {
                acceptor, votes, ..
            } => votes
                .iter()
                .find_map(|vote| self.vote(*acceptor, vote.slot, vote.ballot, vote.value)),
            Event::Learned {
                acceptor,
                slot,
                value,
            } => self.learn(*acceptor, *slot, *value),
            Event::NodeReport { acceptor, report } => {
                self.configuration(*acceptor, report.since, &report.members)
            }
            Event::MatchmakerReport { matchmaker, report } if report.active => {
                self.set(*matchmaker, report.generation, &report.members)
            }
            Event::SetChosen {
                matchmaker,
                generation,
                members,
            } => self.set(*matchmaker, *generation, members),
            _ => None,
        }
    }
}

/// `members` in order: a set has no order of its own.
fn sorted<T: Copy + Ord>(members: &[T]) -> Vec<T> {
    let mut members = members.to_vec();
    members.sort_unstable();
    members
}

impl Judge for Agreement {
    fn name(&self) -> &'static str {
        "agreement"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if self.verdict.is_none() {
            self.verdict = self.judge(&event.event).map(|why| red(event.seq, why));
        }
        self.verdict.clone().unwrap_or(Verdict::Green)
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
