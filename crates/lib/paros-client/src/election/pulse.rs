//! What a candidate knows from the registers, on its own clock: from when its
//! own beats count, and which other sessions are silent. Pure: the caller gives
//! the time.
//!
//! **A beat counts from `s`** when a majority of the registers each answered a beat
//! of the session that was sent at `s` or later. The join counts as one that each
//! register answered: the session is new then.
//!
//! **A lapse is final.** When the beats of its session did not count for one lease,
//! the session is over for its candidate, and no late answer brings it back.
//!
//! **A session is silent** when a majority of the registers each show the same
//! beat of it, and the same [birth](paros_protocol::BeatReply::birth), over one
//! common window of the timeout. Any two majorities share a register. So when the
//! window ends, the last beat that counted was sent before it began, and the
//! session had lapsed: the timeout is longer than the lease.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use paros_consensus::membership::QuorumSystem;

use super::command::{RegisterSet, Session};

/// The fewest registers that a leader puts in force: a majority of fewer ones lives
/// through no loss.
const LEAST: usize = 3;

/// For how many timeouts a leader hears a register, in its own term, before it takes
/// the register in. Each new set changes the leader. So one that comes and goes, or
/// that only some candidates reach, must not cost many.
const BACK: u32 = 4;

/// What one register answered to one call.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Shown {
    /// When the call was sent.
    pub(super) sent: Duration,
    /// The session whose beat the call carried.
    pub(super) beat: Option<Session>,
    /// The number of the start of the register.
    pub(super) birth: u64,
    /// The highest beat of each session that the register holds.
    pub(super) beats: BTreeMap<Session, u64>,
}

/// What one register showed of a session of another candidate.
#[derive(Clone, Copy, Debug)]
struct Look {
    /// The birth of the register, and the highest beat: `None` before the first.
    pair: (u64, Option<u64>),
    /// When the first answer with this pair came.
    since: Duration,
    /// When the last call that showed this pair was sent.
    last: Duration,
}

/// The first and the last of some calls, by the time when each was sent.
#[derive(Clone, Copy, Debug)]
struct Calls {
    first: Duration,
    last: Duration,
}

impl Calls {
    /// These calls, or none, and the one of `sent`.
    fn and(calls: Option<Self>, sent: Duration) -> Self {
        let Self { first, last } = calls.unwrap_or(Self {
            first: sent,
            last: sent,
        });
        Self {
            first: first.min(sent),
            last: last.max(sent),
        }
    }

    fn long(self) -> Duration {
        self.last.saturating_sub(self.first)
    }
}

/// What a candidate remembers of one register.
#[derive(Clone, Debug, Default)]
struct Seen {
    /// The calls that it answered, each one less than the timeout after the one before.
    answered: Option<Calls>,
    /// The calls with no answer that were sent after the last one that it answered. An
    /// answer that comes late, of an older call, clears them too: the register lives.
    missed: Option<Calls>,
    looks: BTreeMap<Session, Look>,
}

impl Seen {
    fn answers(&mut self, sent: Duration, timeout: Duration) {
        let goes_on = |calls: &Calls| sent.saturating_sub(calls.last) < timeout;
        self.answered = Some(Calls::and(self.answered.filter(goes_on), sent));
        self.missed = None;
    }
}

/// The session of the candidate itself.
#[derive(Clone, Debug)]
struct Own {
    session: Session,
    /// When its join was sent.
    joined: Duration,
    /// The number of the last beat.
    number: u64,
    /// When the last beat that each register answered was sent.
    answered: Vec<Option<Duration>>,
    /// The candidate gave it up, or its beats lapsed.
    is_over: bool,
}

/// See the module.
#[derive(Clone, Debug)]
pub(super) struct Pulse {
    lease: Duration,
    timeout: Duration,
    seen: Vec<Seen>,
    /// The places of the registers in force.
    set: BTreeSet<usize>,
    /// The sessions of the others.
    others: Vec<Session>,
    own: Option<Own>,
    /// The better registers that the leader asks before it puts them in force, and since
    /// when.
    asked: Option<(BTreeSet<usize>, Duration)>,
}

impl Pulse {
    /// The pulse of a candidate that knows nothing yet, with this many `registers`.
    pub(super) fn new(registers: usize, lease: Duration, timeout: Duration) -> Self {
        assert!(registers > 0, "an election has registers");
        Self {
            lease,
            timeout,
            seen: vec![Seen::default(); registers],
            set: (0..registers).collect(),
            others: Vec::new(),
            own: None,
            asked: None,
        }
    }

    fn majority(&self) -> usize {
        QuorumSystem::Majority.phase1_quorum_size(self.set.len())
    }

    /// The registers in force that this candidate knows.
    fn in_force(&self) -> impl Iterator<Item = &Seen> {
        self.set.iter().filter_map(|place| self.seen.get(*place))
    }

    /// The journal shows these `open` sessions, and the `registers` in force: `None`
    /// for every one. `own` is the session of the candidate, and when its join was
    /// sent. No session is open across a change of the registers.
    pub(super) fn follow(
        &mut self,
        open: impl IntoIterator<Item = Session>,
        own: Option<(Session, Duration)>,
        registers: Option<&RegisterSet>,
    ) {
        if let Some(set) = registers {
            let places = set.places();
            self.set = places.filter_map(|one| usize::try_from(one).ok()).collect();
        }
        let mine = own.map(|(session, _)| session);
        self.others = open.into_iter().filter(|one| Some(*one) != mine).collect();
        for seen in &mut self.seen {
            seen.looks.retain(|one, _| self.others.contains(one));
        }
        if self.own.as_ref().map(|own| own.session) != mine {
            self.asked = None;
            self.own = own.map(|(session, joined)| Own {
                session,
                joined,
                number: 0,
                answered: vec![None; self.seen.len()],
                is_over: false,
            });
        }
    }

    /// The next beat of the own session, sent just after `now`. `None` when there
    /// is no session to keep.
    pub(super) fn beat(&mut self, now: Duration) -> Option<(Session, u64)> {
        if self.is_over(now) {
            return None;
        }
        let own = self.own.as_mut()?;
        own.number += 1;
        Some((own.session, own.number))
    }

    /// `register` answered `shown`, and the answer came `now`.
    pub(super) fn answers(&mut self, now: Duration, register: usize, shown: &Shown) {
        // An answer that comes after the lapse counts for nothing.
        let is_over = self.is_over(now);
        let seen = &mut self.seen[register];
        seen.answers(shown.sent, self.timeout);
        if let Some(own) = &mut self.own
            && !is_over
            && shown.beat == Some(own.session)
            // A higher number is not from this candidate, and it hides each next beat
            // from the others.
            && shown.beats.get(&own.session).is_some_and(|number| *number <= own.number)
        {
            let answered = &mut own.answered[register];
            *answered = (*answered).max(Some(shown.sent));
        }
        for session in &self.others {
            let pair = (shown.birth, shown.beats.get(session).copied());
            let look = seen.looks.entry(*session).or_insert(Look {
                pair,
                since: now,
                last: shown.sent,
            });
            if look.pair == pair {
                look.last = look.last.max(shown.sent);
            } else {
                *look = Look {
                    pair,
                    since: now,
                    last: shown.sent,
                };
            }
        }
    }

    /// No answer came from `register` to a call of `sent`. An answer to a later call
    /// says more.
    pub(super) fn misses(&mut self, register: usize, sent: Duration) {
        let seen = &mut self.seen[register];
        if seen.answered.is_some_and(|calls| calls.last >= sent) {
            return;
        }
        seen.missed = Some(Calls::and(seen.missed, sent));
    }

    /// The registers that the leader puts in force `now`, or `None` while the ones in
    /// force are good, or while it still asks.
    ///
    /// A register counts as lost only after the timeout, so the
    /// [better set](Self::better_set) can name some that just stopped, in place of others
    /// that run and that only this leader does not reach. With no majority of them left, no
    /// leader could write another set. So the leader asks each one again: it counts when
    /// it answers a call sent after the better set was found. The new set is the ones that
    /// answer. With too few of them, or when one of a larger set does not answer, the
    /// leader asks again.
    pub(super) fn next_set(&mut self, now: Duration, leads_from: Duration) -> Option<RegisterSet> {
        let better = self.better_set(leads_from);
        let asked = self
            .asked
            .take()
            .filter(|(set, _)| Some(set) == better.as_ref());
        let better = better?;
        let since = asked.map_or(now, |(_, since)| since);
        let mut answer = BTreeSet::new();
        for &place in &better {
            let seen = &self.seen[place];
            let after = |calls: Option<Calls>| calls.is_some_and(|calls| calls.last >= since);
            if after(seen.missed) {
                continue;
            }
            // An old call says nothing.
            if seen.missed.is_some() || !after(seen.answered) {
                self.asked = Some((better, since));
                return None;
            }
            answer.insert(place);
        }
        let is_larger = !better.is_subset(&self.set);
        if answer.len() < LEAST || (is_larger && answer != better) {
            self.asked = Some((better, now));
            return None;
        }
        RegisterSet::new(
            answer
                .into_iter()
                .filter_map(|place| u32::try_from(place).ok()),
        )
    }

    /// The registers that are better than the ones in force, or `None` while those are
    /// good.
    ///
    /// A register is **gone** when it answered no call for the timeout. The leader
    /// takes the gone ones out when just a majority is left: one more loss would stop
    /// the election. It takes in each other register that was never gone for
    /// [`BACK`] timeouts since `leads_from`, the start of its term, all in one new set.
    fn better_set(&self, leads_from: Duration) -> Option<BTreeSet<usize>> {
        let lasts = |calls: Option<Calls>, long| calls.is_some_and(|calls| calls.long() >= long);
        let is_gone = |place: &usize| {
            let seen = self.seen.get(*place);
            seen.is_none_or(|seen| lasts(seen.missed, self.timeout))
        };
        let stay: BTreeSet<usize> = self
            .set
            .iter()
            .copied()
            .filter(|one| !is_gone(one))
            .collect();
        let others = (0..self.seen.len()).filter(|place| !self.set.contains(place));
        let there: BTreeSet<usize> = others.filter(|place| !is_gone(place)).collect();
        let is_back = |place: &usize| {
            self.seen[*place].answered.is_some_and(|calls| {
                let first = calls.first.max(leads_from);
                calls.last.saturating_sub(first) >= BACK * self.timeout
            })
        };
        // Two that come back one after the other make one new set.
        let back = if there.iter().all(is_back) {
            there
        } else {
            BTreeSet::new()
        };
        let next = &stay | &back;
        let is_due =
            !back.is_empty() || (stay.len() < self.set.len() && stay.len() <= self.majority());
        (is_due && next.len() >= LEAST).then_some(next)
    }

    /// From when the beats of the own session count.
    pub(super) fn counts_from(&self) -> Option<Duration> {
        let own = self.own.as_ref()?;
        let places = self.set.iter();
        let mut answered: Vec<_> = places
            .map(|place| own.answered.get(*place).copied().flatten())
            .collect();
        answered.sort_unstable_by(|one, other| other.cmp(one));
        // The register that completes the majority, the newest ones first.
        let newest = answered[self.majority() - 1];
        Some(newest.map_or(own.joined, |newest| newest.max(own.joined)))
    }

    /// Is the own session over for its candidate? True also when there is none.
    pub(super) fn is_over(&mut self, now: Duration) -> bool {
        let (Some(from), Some(own)) = (self.counts_from(), &mut self.own) else {
            return true;
        };
        own.is_over |= now.saturating_sub(from) >= self.lease;
        own.is_over
    }

    /// The candidate gives its session up: no beat keeps it any more.
    pub(super) fn give_up(&mut self) {
        if let Some(own) = &mut self.own {
            own.is_over = true;
        }
    }

    /// Did a majority of the registers answer a call of the last lease? A candidate
    /// that they do not answer opens no session: it would lapse.
    pub(super) fn is_heard(&self, now: Duration) -> bool {
        let recent = |seen: &&Seen| {
            seen.answered
                .is_some_and(|calls| now.saturating_sub(calls.last) < self.lease)
        };
        self.in_force().filter(recent).count() >= self.majority()
    }

    /// The first session of another candidate that is silent.
    pub(super) fn silent(&self) -> Option<Session> {
        let is_silent = |session: &&Session| {
            let looks = || self.in_force().filter_map(|seen| seen.looks.get(session));
            // Each window can end at the last call of one of its registers.
            looks().any(|end| {
                let Some(start) = end.last.checked_sub(self.timeout) else {
                    return false;
                };
                let window = |look: &&Look| look.since <= start && look.last >= end.last;
                looks().filter(window).count() >= self.majority()
            })
        };
        self.others.iter().find(is_silent).copied()
    }
}

#[cfg(test)]
mod tests;
