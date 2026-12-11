//! The judge of votes: an acceptor never takes back what it promised or
//! voted.
//!
//! It reads only the events of the system under test (`Boot`, `Promise`,
//! `Vote`, `PromiseSent`, `VoteSent`) and holds each acceptor to four
//! rules:
//!
//! - its promise never goes down: each `Promise`, and the promise of each
//!   `Boot`, is at or above the highest promise it reported before;
//! - it votes at or above its promise: a `Vote` has a ballot at or above the
//!   highest promise it reported;
//! - one value per slot and ballot: two `Vote` events, or a `Vote` and a
//!   vote that a `Boot` reads back, at one slot and one ballot name one
//!   value;
//! - write before send: a `PromiseSent` comes after a durable promise at or
//!   above its ballot, and a `VoteSent` after the durable `Vote` of the same
//!   slot, ballot and value. A promise or a vote that leaves before it is
//!   durable can be taken back by a crash.
//!
//! The judges of the answers can miss a broken flight rule: a crash takes
//! back a promise, and no read sees it until another fault meets it. This
//! judge sees it at the boot.

use std::collections::BTreeMap;

use crate::event::{AcceptorId, Ballot, Event, Stamped};
use crate::judge::{Judge, Verdict, red};

/// Turns red when an acceptor takes back a promise or a vote.
#[derive(Debug, Default)]
pub struct Votes {
    /// The highest promise each acceptor reported.
    promised: BTreeMap<AcceptorId, Ballot>,
    /// The value of each vote, by acceptor, slot and ballot.
    voted: BTreeMap<(AcceptorId, u64, Ballot), u64>,
    verdict: Option<Verdict>,
}

impl Votes {
    /// The promise of `acceptor` is `promise` now: red when it went down.
    fn promise(
        &mut self,
        at: u64,
        acceptor: AcceptorId,
        promise: Ballot,
        what: &str,
    ) -> Option<Verdict> {
        let highest = self.promised.entry(acceptor).or_default();
        if promise < *highest {
            return Some(red(
                at,
                format!(
                    "acceptor {} {what} {promise:?} after it promised {highest:?}",
                    acceptor.0
                ),
            ));
        }
        *highest = promise;
        None
    }

    /// `acceptor` holds a durable vote: red when it holds another value at
    /// the same slot and ballot.
    fn vote_once(
        &mut self,
        at: u64,
        acceptor: AcceptorId,
        slot: u64,
        ballot: Ballot,
        value: u64,
    ) -> Option<Verdict> {
        let first = *self.voted.entry((acceptor, slot, ballot)).or_insert(value);
        (first != value).then(|| {
            red(
                at,
                format!(
                    "acceptor {} voted two values at slot {slot} under {ballot:?}: \
                     {first:#x} and {value:#x}",
                    acceptor.0
                ),
            )
        })
    }

    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        let at = event.seq;
        match &event.event {
            Event::Boot {
                acceptor,
                promise,
                votes,
            } => self
                .promise(at, *acceptor, *promise, "booted with")
                .or_else(|| {
                    votes.iter().find_map(|vote| {
                        self.vote_once(at, *acceptor, vote.slot, vote.ballot, vote.value)
                    })
                }),
            Event::Promise { acceptor, ballot } => self.promise(at, *acceptor, *ballot, "promised"),
            Event::Vote {
                acceptor,
                slot,
                ballot,
                value,
            } => {
                let promised = self.promised.get(acceptor).copied().unwrap_or_default();
                if *ballot < promised {
                    return Some(red(
                        at,
                        format!(
                            "acceptor {} voted at slot {slot} under {ballot:?}, below its \
                             promise {promised:?}",
                            acceptor.0
                        ),
                    ));
                }
                self.vote_once(at, *acceptor, *slot, *ballot, *value)
            }
            Event::PromiseSent { acceptor, ballot } => {
                let durable = self.promised.get(acceptor).copied();
                durable.is_none_or(|durable| durable < *ballot).then(|| {
                    red(
                        at,
                        format!(
                            "acceptor {} sent a promise of {ballot:?} before it was durable \
                             (durable promise {durable:?})",
                            acceptor.0
                        ),
                    )
                })
            }
            Event::VoteSent {
                acceptor,
                slot,
                ballot,
                value,
            } => {
                let durable = self.voted.get(&(*acceptor, *slot, *ballot)).copied();
                (durable != Some(*value)).then(|| {
                    red(
                        at,
                        format!(
                            "acceptor {} sent a vote at slot {slot} under {ballot:?} for \
                             {value:#x} before it was durable (durable vote {durable:?})",
                            acceptor.0
                        ),
                    )
                })
            }
            _ => None,
        }
    }
}

impl Judge for Votes {
    fn name(&self) -> &'static str {
        "votes"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if self.verdict.is_none() {
            self.verdict = self.judge(event);
        }
        self.verdict.clone().unwrap_or(Verdict::Green)
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
