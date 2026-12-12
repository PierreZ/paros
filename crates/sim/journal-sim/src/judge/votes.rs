//! The judge of votes: an acceptor never takes back what it promised or
//! voted, and never answers with a vote that its promise forbade.
//!
//! It reads only the events of the system under test (`Boot`, `Promise`,
//! `Vote`, `PromiseSent`, `VoteSent`, `Wiped`) and holds each acceptor to
//! six rules:
//!
//! - its promise never goes down: each `Promise`, and the promise of each
//!   `Boot`, is at or above the highest promise it reported before;
//! - it votes at or above its promise. A record below the promise is
//!   allowed in three cases only, each tied to one slot and one ballot:
//!   - a catch-up: another acceptor holds a durable vote for the same value
//!     at the same slot and ballot. A catch-up writes a value that was
//!     chosen, at the ballot that chose it; a chosen value has the votes of
//!     a quorum, so at least one other acceptor voted it;
//!   - a rewrite: the acceptor writes again the record that it holds at
//!     the slot in this incarnation (its last write there since its boot,
//!     or the record read back at its boot), with the same ballot and
//!     value. A scrub repairs a damaged copy so, and changes no vote. An
//!     older vote that a higher one replaced is not held;
//!   - a write-back of a damaged record: the disk reported the slot and
//!     ballot as damaged at the last boot, the acceptor wrote no record at
//!     the slot since, and no other acceptor holds another value there. An acceptor that learns a chosen value at a
//!     slot whose record it lost writes it at the higher of the choosing
//!     ballot and the lost ballot, so that it never lowers a vote it cast;
//!     a vote above the choosing ballot carries the chosen value.
//!
//!   A read-back vote that the boot makes known, and that the acceptor
//!   wrote below the promise of its last incarnation, is held to the same
//!   rule;
//! - it never answers with a vote that it wrote below its promise: a
//!   `VoteSent` of a vote that a catch-up, a write-back or a forbidden
//!   write put below the promise is red. A rewrite marks nothing: the vote
//!   was already there, and the promise that rose above it reported it. An acceptor answers a proposer's accept only once it
//!   promised that ballot, so such an answer is a stale accept, and it can
//!   complete a majority that a newer leader did not see. The promise is
//!   judged at the time of the write, never at the send: one batch can
//!   persist a vote at its ballot and then a higher promise, before the
//!   vote leaves;
//! - one value per slot and ballot: two `Vote` events, or a `Vote` and a
//!   vote that a `Boot` reads back, at one slot and one ballot name one
//!   value;
//! - write before send: a `PromiseSent` comes after a durable promise at or
//!   above its ballot, and a `VoteSent` after the durable `Vote` of the same
//!   slot, ballot and value. A promise or a vote that leaves before it is
//!   durable can be taken back by a crash;
//! - a wiped acceptor never runs again under its id: after `Wiped` (or
//!   `Damaged`: a store that refused on damage), any event of that
//!   acceptor is red. Its disk lost its promises and votes,
//!   so under its old id it could vote against what it promised. It may
//!   come back only as a new node.
//!
//! The judges of the answers can miss a broken flight rule: a crash takes
//! back a promise, and no read sees it until another fault meets it. This
//! judge sees it at the boot.
//!
//! The limit of these rules: a stale accept below the promise, of a value
//! that a peer holds at that slot and ballot, that the acceptor writes and
//! never answers, looks like a catch-up and is green. It adds no vote to a
//! majority, so it cannot make a second value chosen: a later leader meets
//! the majority that chose, and its higher vote.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{AcceptorId, Ballot, DamagedRecord, Event, Stamped, VoteRecord};
use crate::judge::{Judge, Verdict, red};

/// One vote of one acceptor: the acceptor, the slot and the ballot.
type Key = (AcceptorId, u64, Ballot);

/// Why a record below the promise is allowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Below {
    /// Another acceptor holds the same vote.
    CatchUp,
    /// The acceptor writes again the record that it holds.
    Rewrite,
    /// The acceptor writes back a record that its disk lost.
    WriteBack,
}

/// Turns red when an acceptor takes back a promise or a vote, or answers
/// with a vote that its promise forbade.
#[derive(Debug, Default)]
pub struct Votes {
    /// The highest promise each acceptor reported.
    promised: BTreeMap<AcceptorId, Ballot>,
    /// The value of each vote, by acceptor, slot and ballot.
    voted: BTreeMap<Key, u64>,
    /// The record that each acceptor holds at each slot in its
    /// incarnation, as a ballot and a value: its last write there since its
    /// last boot, or the record read back at it.
    held: BTreeMap<(AcceptorId, u64), (Ballot, u64)>,
    /// The records that the disk of each acceptor reported as damaged at
    /// its last boot, at a slot where it wrote no record since.
    damaged: BTreeSet<Key>,
    /// The votes that a write put below the promise of their acceptor.
    written_below: BTreeSet<Key>,
    /// The acceptors that hold a durable vote, by slot, ballot and value.
    holders: BTreeMap<(u64, Ballot, u64), BTreeSet<AcceptorId>>,
    /// The acceptors whose disk was wiped, or whose store refused on
    /// damage.
    wiped: BTreeSet<AcceptorId>,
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
        if first == value {
            self.holders
                .entry((slot, ballot, value))
                .or_default()
                .insert(acceptor);
            self.held.insert((acceptor, slot), (ballot, value));
        }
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

    /// An acceptor other than `acceptor` holds a durable vote for `value`
    /// at `slot` and `ballot`: a record of `acceptor` there is a catch-up of
    /// a chosen value.
    fn voted_elsewhere(&self, acceptor: AcceptorId, slot: u64, ballot: Ballot, value: u64) -> bool {
        self.holders
            .get(&(slot, ballot, value))
            .is_some_and(|holders| holders.iter().any(|&other| other != acceptor))
    }

    /// An acceptor other than `acceptor` holds a durable vote for a value
    /// other than `value` at `slot` and `ballot`.
    fn other_value_elsewhere(
        &self,
        acceptor: AcceptorId,
        slot: u64,
        ballot: Ballot,
        value: u64,
    ) -> bool {
        let from = (slot, ballot, 0);
        let to = (slot, ballot, u64::MAX);
        self.holders
            .range(from..=to)
            .filter(|((_, _, held), _)| *held != value)
            .any(|(_, holders)| holders.iter().any(|&other| other != acceptor))
    }

    /// Why a record of `acceptor` below its promise is allowed, or `None`
    /// when no rule allows it.
    fn allowed_below(
        &self,
        acceptor: AcceptorId,
        slot: u64,
        ballot: Ballot,
        value: u64,
    ) -> Option<Below> {
        if self.held.get(&(acceptor, slot)) == Some(&(ballot, value)) {
            Some(Below::Rewrite)
        } else if self.voted_elsewhere(acceptor, slot, ballot, value) {
            Some(Below::CatchUp)
        } else if self.damaged.contains(&(acceptor, slot, ballot))
            && !self.other_value_elsewhere(acceptor, slot, ballot, value)
        {
            Some(Below::WriteBack)
        } else {
            None
        }
    }

    /// A record of `acceptor` at `slot` and `ballot`, of `value`, written
    /// under the promise `promised`: red when it lies below the promise and
    /// no rule allows it. A record below the promise that is not a rewrite
    /// is marked, so that a later send of it is red. Any record at the slot
    /// ends the write-back of the damaged records there, as it ends their
    /// repair in the acceptor.
    fn record(
        &mut self,
        at: u64,
        acceptor: AcceptorId,
        promised: Ballot,
        vote: VoteRecord,
    ) -> Option<Verdict> {
        let VoteRecord {
            slot,
            ballot,
            value,
        } = vote;
        let key = (acceptor, slot, ballot);
        if ballot < promised {
            let Some(why) = self.allowed_below(acceptor, slot, ballot, value) else {
                return Some(red(
                    at,
                    format!(
                        "acceptor {} voted {value:#x} at slot {slot} under {ballot:?}, \
                         below its promise {promised:?}: no other acceptor voted it, it \
                         held no such vote, and its disk lost no record there",
                        acceptor.0
                    ),
                ));
            };
            if why != Below::Rewrite {
                self.written_below.insert(key);
            }
        }
        self.damaged
            .retain(|&(held, at, _)| (held, at) != (acceptor, slot));
        self.vote_once(at, acceptor, slot, ballot, value)
    }

    /// `acceptor` booted with `promise`, `votes` and `damaged` records.
    fn boot(
        &mut self,
        at: u64,
        acceptor: AcceptorId,
        promise: Ballot,
        votes: &[VoteRecord],
        damaged: &[DamagedRecord],
    ) -> Option<Verdict> {
        let before = self.promised.get(&acceptor).copied().unwrap_or_default();
        if let Some(red) = self.promise(at, acceptor, promise, "booted with") {
            return Some(red);
        }
        // A vote that the boot makes known was synced, and a crash came
        // before its `Vote` event: it is judged as that event, under the
        // promise of the last incarnation and its damaged records.
        for vote in votes {
            let key = (acceptor, vote.slot, vote.ballot);
            if !self.voted.contains_key(&key)
                && let Some(red) = self.record(at, acceptor, before, *vote)
            {
                return Some(red);
            }
        }
        // A new incarnation holds what it read back, and its disk reports
        // its damaged records again.
        self.held.retain(|(held, _), _| *held != acceptor);
        self.damaged.retain(|(held, ..)| *held != acceptor);
        self.damaged.extend(
            damaged
                .iter()
                .map(|record| (acceptor, record.slot, record.ballot)),
        );
        votes
            .iter()
            .find_map(|vote| self.vote_once(at, acceptor, vote.slot, vote.ballot, vote.value))
    }

    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        let at = event.seq;
        let acting = match &event.event {
            Event::Boot { acceptor, .. }
            | Event::Promise { acceptor, .. }
            | Event::Vote { acceptor, .. }
            | Event::PromiseSent { acceptor, .. }
            | Event::VoteSent { acceptor, .. } => Some(*acceptor),
            _ => None,
        };
        if let Some(acceptor) = acting.filter(|acceptor| self.wiped.contains(acceptor)) {
            return Some(red(
                at,
                format!(
                    "acceptor {} came back under its id after its disk was wiped",
                    acceptor.0
                ),
            ));
        }
        match &event.event {
            Event::Wiped { acceptor } | Event::Damaged { acceptor } => {
                self.wiped.insert(*acceptor);
                None
            }
            Event::Boot {
                acceptor,
                promise,
                votes,
                damaged,
            } => self.boot(at, *acceptor, *promise, votes, damaged),
            Event::Promise { acceptor, ballot } => self.promise(at, *acceptor, *ballot, "promised"),
            Event::Vote {
                acceptor,
                slot,
                ballot,
                value,
            } => {
                let promised = self.promised.get(acceptor).copied().unwrap_or_default();
                let vote = VoteRecord {
                    slot: *slot,
                    ballot: *ballot,
                    value: *value,
                };
                self.record(at, *acceptor, promised, vote)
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
                let key = (*acceptor, *slot, *ballot);
                let durable = self.voted.get(&key).copied();
                if durable != Some(*value) {
                    return Some(red(
                        at,
                        format!(
                            "acceptor {} sent a vote at slot {slot} under {ballot:?} for \
                             {value:#x} before it was durable (durable vote {durable:?})",
                            acceptor.0
                        ),
                    ));
                }
                self.written_below.contains(&key).then(|| {
                    red(
                        at,
                        format!(
                            "acceptor {} sent a vote at slot {slot} under {ballot:?} for \
                             {value:#x} that it wrote below its promise: a stale accept",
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
