//! The judges of a run.
//!
//! A judge reads the event stream ([`crate::event`]) one event at a time and
//! keeps a verdict. It is a pure state machine: no clock, no random draw, no
//! moonpool type. So the same judge runs at the end of a seed of
//! moonpool-sim, on a hand-written history in a unit test, and in the
//! browser on the live page.
//!
//! | Judge | It turns red when |
//! |---|---|
//! | [`chain::Chain`] | the blocks of the hash chain have a hole, a swap or two versions at one position, an acknowledged block is lost, or a read gives a block that no write of the journal sent |
//! | [`fresh_reads::FreshReads`] | a read sent after an answer was received sees a journal older than that answer |
//! | [`fence::Fence`] | a write or a truncate is accepted under a leader after the stream proved that every lead of that leader ended |
//! | [`inputs::Inputs`] | an input that the journal must refuse (a call under no leader while one leads, an empty write, a change with no member or outside the pool, and more) gets another answer than its refusal |
//! | [`votes::Votes`] | an acceptor takes back a promise across a boot, votes below its promise, votes two values at one slot and ballot, or sends a promise or a vote before it is durable |
//! | [`stores::Stores`] | a store reads back at a boot something else than what its writes left there: a durable record or scalar is gone, and the boot reports no damage of it |
//! | [`once::Once`] | two results of one request of the client table name two outcomes: the request ran two times |
//! | [`writers::Writers`] | with many writers, a block shows that no write of the journal sent, or a write lands twice, in pieces, after its refusal, or before a write acknowledged ahead of it; in every mode, a client of the table has two requests in flight |
//! | [`settle::Settle`] | after the faults stop, a change of members that started never ends (a move, a retirement, a handover of the matchmakers, the heal of a wiped node), the journal does not settle in one leader and one configuration, or no write is acknowledged any more |
//! | [`agreement::Agreement`] | two tasks hold two things where the protocol allows one: the value of a slot and ballot, the chosen value of a slot, the configuration of a ballot, the matchmaker set of a generation |
//! | [`views::Views`] | an answer does not agree with the view that it carries: a truncate that trimmed nothing, a refusal with no reason, a refused write that lands, a journal that forgot that it has a leader |
//! | [`places::Places`] | a task sends work or an ask to an old place of a batcher, an unbatcher or a proxy leader, once it knows the new one |
//! | [`silent_batchers::SilentBatchers`] | a handle sends a copy to a batcher that just left one with no reply, while another batcher answers |
//! | [`answered::Answered`] | a write or a read sent while the journal is settled in one leadership gets no answer before the call timeout, or before the run ends |
//! | [`released::Released`] | a matchmaker ends on a release that nobody asked for, or while the newest chosen set names it, or a later chosen set names a matchmaker that ended on a release |
//! | [`taken_out::TakenOut`] | a configuration in force names a node that the cell took out of the journal. Only a cell takes a node out, so parosd-sim runs it, and [`all`] does not hold it |
//!
//! Each judge has tests on hand-written histories (`tests/judges.rs`, `tests/stores.rs`): a
//! correct history stays green, and each planted break turns its judge red
//! at the event that breaks the rule.
//!
//! [`Answer::Unknown`](crate::operation::Answer::Unknown) is judged as
//! "maybe": the call may land at any later time, or never. A judge never
//! turns red on a case that it cannot decide from the stream.
//!
//! **Time is the order of the stream.** The registry holds the events in
//! the order in which they happened, so "a call sent after an answer" means
//! "its first [`Event::Call`] comes after that [`Event::Answer`]". A retry
//! sends the same call again; a judge always takes the first send, because
//! the call may have been applied at its first send. A later send may
//! apply again.
//!
//! **Each journal is judged alone.** A run with several journals has one
//! stream for each, and [`reds_of_run`] gives every one of them fresh judges. Two journals use the same numbers for their calls, acceptors,
//! slots and ballots, so one judge over both streams would compare events
//! that have nothing in common.
//!
//! A later step adds a judge, and never makes one less strict.

pub mod agreement;
pub mod answered;
pub mod chain;
pub mod fence;
pub mod fresh_reads;
pub mod inputs;
pub mod once;
pub mod places;
pub mod released;
pub mod settle;
pub mod silent_batchers;
pub mod stores;
pub mod taken_out;
pub mod views;
pub mod votes;
pub mod writers;

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{CallId, Event, JournalRef, Stamped};
use crate::operation::{Answer, LeaderUuid, Operation};

/// What a judge says about the run so far.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Nothing is wrong so far.
    Green,
    /// The run broke a rule. A red verdict never turns green again.
    Red {
        /// The event at which the judge saw it ([`Stamped::seq`]).
        at: u64,
        /// The rule, and the calls or votes that break it.
        why: String,
    },
}

impl Verdict {
    /// Is the verdict red?
    #[must_use]
    pub fn is_red(&self) -> bool {
        matches!(self, Verdict::Red { .. })
    }
}

/// One judge of the event stream.
pub trait Judge: Send {
    /// The name of the judge, as the report and the live page show it.
    fn name(&self) -> &'static str;

    /// Reads the next event of the run, and returns the verdict after it.
    fn observe(&mut self, event: &Stamped) -> Verdict;

    /// The verdict at the end of the run, after [`Event::Quiet`] and the
    /// last reads.
    fn finish(&mut self) -> Verdict;
}

/// Every judge of a journal alone, fresh, in the order of the table above.
#[must_use]
pub fn all() -> Vec<Box<dyn Judge>> {
    vec![
        Box::new(chain::Chain::default()),
        Box::new(fresh_reads::FreshReads::default()),
        Box::new(fence::Fence::default()),
        Box::new(inputs::Inputs::default()),
        Box::new(votes::Votes::default()),
        Box::new(stores::Stores::default()),
        Box::new(once::Once::default()),
        Box::new(silent_batchers::SilentBatchers::default()),
        Box::new(places::Places::default()),
        Box::new(writers::Writers::default()),
        Box::new(settle::Settle::default()),
        Box::new(agreement::Agreement::default()),
        Box::new(views::Views::default()),
        Box::new(answered::Answered::default()),
        Box::new(released::Released::default()),
    ]
}

/// Runs `judges` over `events` and then finishes them. Returns the name and
/// the verdict of each judge, in order. A judge stops reading at its first
/// red verdict.
#[must_use]
pub fn judge(judges: Vec<Box<dyn Judge>>, events: &[Stamped]) -> Vec<(&'static str, Verdict)> {
    judges
        .into_iter()
        .map(|mut judge| {
            let red = events
                .iter()
                .map(|event| judge.observe(event))
                .find(Verdict::is_red);
            (judge.name(), red.unwrap_or_else(|| judge.finish()))
        })
        .collect()
}

/// Runs every judge over `events`, and returns one line for each red
/// verdict: the judge, the event and the rule. Empty when every judge is
/// green.
#[must_use]
pub fn reds(events: &[Stamped]) -> Vec<String> {
    judge(all(), events)
        .into_iter()
        .filter_map(|(name, verdict)| match verdict {
            Verdict::Red { at, why } => Some(format!("judge {name}: red at event {at}: {why}")),
            Verdict::Green => None,
        })
        .collect()
}

/// Runs every judge over the stream of each journal of a run, each stream
/// with judges of its own, and returns one line for each red verdict: the
/// journal, then the line of [`reds`]. Empty when every judge of every
/// journal is green.
#[must_use]
pub fn reds_of_run(journals: &BTreeMap<JournalRef, Vec<Stamped>>) -> Vec<String> {
    journals
        .iter()
        .flat_map(|(journal, events)| {
            reds(events)
                .into_iter()
                .map(move |red| format!("journal {}: {red}", journal.0))
        })
        .collect()
}

/// A red verdict at `at`, for a judge's sticky state.
fn red(at: u64, why: String) -> Verdict {
    Verdict::Red { at, why }
}

/// The calls of the run, as several judges need them: what each call asks,
/// and when it was first sent.
#[derive(Debug, Default)]
pub(crate) struct Calls {
    calls: BTreeMap<CallId, (Operation, u64)>,
}

impl Calls {
    /// Reads `event`: a first send records its operation and its place.
    pub(crate) fn observe(&mut self, event: &Stamped) {
        if let Event::Call { call, op, .. } = &event.event {
            self.calls.entry(*call).or_insert((op.clone(), event.seq));
        }
    }

    /// The operation of `call`, and the place of its first send.
    pub(crate) fn get(&self, call: CallId) -> Option<(&Operation, u64)> {
        self.calls.get(&call).map(|(op, sent)| (op, *sent))
    }
}

/// A running maximum over the stream: the highest value that events at or
/// before a place reported. Values come in stream order.
#[derive(Debug, Default)]
pub(crate) struct Floor {
    /// `(place, maximum so far)`, with both columns increasing.
    steps: Vec<(u64, u64)>,
}

impl Floor {
    /// The event at `place` reports `value`.
    pub(crate) fn raise(&mut self, place: u64, value: u64) {
        if self.steps.last().is_none_or(|(_, max)| value > *max) {
            self.steps.push((place, value));
        }
    }

    /// The highest value reported strictly before `place`, with the place
    /// that reported it.
    pub(crate) fn before(&self, place: u64) -> Option<(u64, u64)> {
        let index = self.steps.partition_point(|(at, _)| *at < place);
        index.checked_sub(1).map(|i| self.steps[i])
    }
}

/// What the stream proves about the leader value, as the fence, the fresh
/// reads and the inputs need it: which uuids may lead, and when every lead
/// of a uuid had ended. The leader value `None`, under which anyone writes,
/// leads like a uuid: from the start, and again after each release.
///
/// A `SetLeader { new, old }` is a compare-and-set. Each one that applies
/// starts one lead of `new` and ends the lead of `old` that is current, so
/// two calls with the same `old` that both apply end two leads of `old`.
/// A value that led before may lead again: each call that names it as `new`
/// may start one more lead.
///
/// The stream proves that a call applied in two ways: its answer is
/// `Leader`, or a view names the uuid `new` as the leader while every call
/// sent before it that named `new` has the same `old` (then at least one of
/// them applied). Every lead of `old` ended once the leads that the stream
/// proves ended are as many as the leads that `old` may have had. A call
/// sent again may apply again (each send is a new request of the handle),
/// so a call starts at most one lead per send that was not refused, and at
/// most one per lead of its `old`. A judge counts the calls at the event
/// that it judges, so a call that may lead again later counts.
#[derive(Debug, Default)]
pub(crate) struct Leaders {
    /// For each value that a `SetLeader` named as `new`, with `new` not its
    /// `old`: the `old` of each such call.
    olds: BTreeMap<Lead, BTreeSet<Lead>>,
    /// Each call that named a value as `new`, with `new` not its `old`: its
    /// `new`, its `old` and how many of its sends may have applied.
    sends: BTreeMap<CallId, (Lead, Lead, usize)>,
    /// For each value: the calls of [`Self::sends`] that name it as `old`.
    ends: BTreeMap<Lead, BTreeSet<CallId>>,
    /// The most sends that one call ever had.
    most_sends: usize,
    /// For each value: how many leads it may have had, from [`Self::sends`]
    /// ([`Self::grow`]).
    leads: BTreeMap<Lead, usize>,
    /// For each pair (`new`, `old`): the calls answered `Leader`, and
    /// whether a view proved that one of the calls applied.
    applied: BTreeMap<(Lead, Lead), (BTreeSet<CallId>, bool)>,
    /// For each value: the place of the event at which the stream proved
    /// that one, two, ... of its leads ended.
    ended: BTreeMap<Lead, Vec<u64>>,
    /// Each uuid that may lead: named as `new` by a `SetLeader` answered
    /// `Leader` or with no answer (`Unknown`), or shown by a view.
    named: BTreeSet<LeaderUuid>,
}

/// A leader value: a uuid, or `None` while anyone writes.
type Lead = Option<LeaderUuid>;

impl Leaders {
    /// Reads `event`. `calls` must have read it first.
    pub(crate) fn observe(&mut self, event: &Stamped, calls: &Calls) {
        let at = event.seq;
        match &event.event {
            Event::Call {
                call,
                op: Operation::SetLeader { new, old },
                ..
            } if new != old => {
                self.olds.entry(*new).or_default().insert(*old);
                self.send(*call, *new, *old);
            }
            Event::Answer { call, answer, .. } => {
                if let Some((Operation::SetLeader { new, old }, _)) = calls.get(*call)
                    && new != old
                {
                    match answer {
                        Answer::Leader(_) => {
                            self.named.extend(*new);
                            let entry = self.applied.entry((*new, *old)).or_default();
                            entry.0.insert(*call);
                            self.count(*old, at);
                        }
                        Answer::Unknown => self.named.extend(*new),
                        Answer::LeaderRefused(_) => {
                            self.refuse(*call);
                        }
                        _ => {}
                    }
                }
                if let Some(leader) = answer.view().and_then(|view| view.leader) {
                    self.named.insert(leader);
                    if let Some(olds) = self.olds.get(&Some(leader))
                        && let [old] = olds.iter().collect::<Vec<_>>().as_slice()
                    {
                        let old = **old;
                        self.applied.entry((Some(leader), old)).or_default().1 = true;
                        self.count(old, at);
                    }
                }
            }
            _ => {}
        }
    }

    /// How many leads `lead` may have had.
    fn leads_of(&self, lead: Lead) -> usize {
        // Nobody leads a fresh journal, so `None` had one lead at the start.
        let at_start = usize::from(lead.is_none());
        self.leads.get(&lead).copied().unwrap_or(at_start)
    }

    /// One more send of `call`, which may start one more lead of `new`.
    fn send(&mut self, call: CallId, new: Lead, old: Lead) {
        let entry = self.sends.entry(call).or_insert((new, old, 0));
        entry.2 += 1;
        // A call sent again has the operation of its first send.
        let (new, old, sends) = *entry;
        self.most_sends = self.most_sends.max(sends);
        self.ends.entry(old).or_default().insert(call);
        if sends <= self.leads_of(old) {
            self.grow(new, 1);
        }
    }

    /// A send of `call` was refused, so it started no lead.
    fn refuse(&mut self, call: CallId) {
        let Some((_, old, sends)) = self.sends.get_mut(&call) else {
            return;
        };
        let (old, before) = (*old, *sends);
        *sends = before.saturating_sub(1);
        // A send above the leads of `old` counted for none.
        if (1..=self.leads_of(old)).contains(&before) {
            // Two values that led in turn count for each other, so fewer
            // leads are counted again from the start.
            self.leads = BTreeMap::from([(None, 0)]);
            self.grow(None, 1);
        }
    }

    /// `lead` may have had `more` leads than [`Self::leads`] says, and so may
    /// each value that a call put in its place.
    ///
    /// The leads are the least solution of "the leads of `new` are the sum,
    /// over the calls that name it, of the lesser of the sends of the call
    /// and the leads of its `old`", and one more for `None`, which leads a
    /// fresh journal. The real leads, built up in the order of the stream,
    /// never pass it. A new send only makes the solution larger, so the count
    /// goes on from the last one, and looks only at what changed: a journal
    /// can see thousands of calls, each with a value of its own.
    fn grow(&mut self, lead: Lead, more: usize) {
        let mut grown = vec![(lead, more)];
        while let Some((lead, more)) = grown.pop() {
            let before = self.leads_of(lead);
            let after = before + more;
            self.leads.insert(lead, after);
            if before >= self.most_sends {
                continue;
            }
            for call in self.ends.get(&lead).into_iter().flatten() {
                if let Some((new, _, sends)) = self.sends.get(call) {
                    let started = after.min(*sends) - before.min(*sends);
                    if started > 0 {
                        grown.push((*new, started));
                    }
                }
            }
        }
    }

    /// Notes, at the event `at`, every lead of `old` that the stream now
    /// proves ended.
    fn count(&mut self, old: Lead, at: u64) {
        let proved: usize = self
            .applied
            .iter()
            .filter(|((_, of), _)| *of == old)
            .map(|(_, (answered, viewed))| answered.len().max(usize::from(*viewed)))
            .sum();
        let ended = self.ended.entry(old).or_default();
        while ended.len() < proved {
            ended.push(at);
        }
    }

    /// The place of the event that proves that every lead of `leader` had
    /// ended, as the calls that the stream holds now count them, if any.
    pub(crate) fn replaced(&self, leader: Lead) -> Option<u64> {
        let leads = self.leads.get(&leader).copied().unwrap_or(0).max(1);
        self.ended.get(&leader)?.get(leads - 1).copied()
    }

    /// May `leader` lead: did a `SetLeader` that may have applied, or a
    /// view, name it?
    pub(crate) fn named(&self, leader: LeaderUuid) -> bool {
        self.named.contains(&leader)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The definition of the leads in [`Leaders::grow`], read as it stands:
    /// apply it to every call again and again, until nothing changes.
    fn least_solution(leaders: &Leaders) -> BTreeMap<Lead, usize> {
        let mut leads: BTreeMap<Lead, usize> = BTreeMap::new();
        loop {
            let mut next = BTreeMap::from([(None, 1)]);
            for (new, old, sends) in leaders.sends.values() {
                let of_old = leads.get(old).copied().unwrap_or(0);
                *next.entry(*new).or_default() += (*sends).min(of_old);
            }
            if next == leads {
                return leads;
            }
            leads = next;
        }
    }

    /// The numbers of a small generator (`SplitMix64`), so that a failure
    /// comes again.
    fn numbers(seed: u64) -> impl FnMut(u64) -> u64 {
        let mut state = seed;
        move |below| {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let z = (state ^ (state >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (z ^ (z >> 31)) % below
        }
    }

    #[test]
    fn the_leads_are_the_least_solution_after_each_send_and_each_refusal() {
        let mut circles = 0;
        for seed in 0..400 {
            let mut below = numbers(seed);
            let values = 2 + below(5);
            let value = |below: &mut dyn FnMut(u64) -> u64| {
                below(values)
                    .checked_sub(1)
                    .map(|uuid| LeaderUuid(uuid.into()))
            };
            let mut leaders = Leaders::default();
            let mut calls: Vec<(CallId, Lead, Lead)> = Vec::new();
            for id in 0..60 {
                let again = !calls.is_empty() && below(3) == 0;
                if again && below(2) == 0 {
                    let at = usize::try_from(below(calls.len() as u64)).expect("small");
                    leaders.refuse(calls[at].0);
                } else if again {
                    let at = usize::try_from(below(calls.len() as u64)).expect("small");
                    let (call, new, old) = calls[at];
                    leaders.send(call, new, old);
                } else {
                    let (new, old) = (value(&mut below), value(&mut below));
                    if new == old {
                        continue;
                    }
                    let call = CallId(id);
                    calls.push((call, new, old));
                    leaders.send(call, new, old);
                }
                let least = least_solution(&leaders);
                for lead in std::iter::once(None)
                    .chain((0..values).map(|uuid| Some(LeaderUuid(uuid.into()))))
                {
                    let expected = least.get(&lead).copied().unwrap_or(0);
                    assert_eq!(
                        leaders.leads_of(lead),
                        expected,
                        "seed {seed}, call {id}: {lead:?}"
                    );
                    circles += usize::from(expected > 3);
                }
            }
        }
        assert!(circles > 100, "too few values led again: {circles}");
    }

    /// A journal whose leader changes thousands of times, with a refused call
    /// beside each change: the judges read it at the end of a seed.
    #[test]
    fn a_long_chain_of_leaders_is_counted_in_time() {
        let mut leaders = Leaders::default();
        let uuid = |at: u64| at.checked_sub(1).map(|at| LeaderUuid(at.into()));
        for at in 0..2_000 {
            leaders.send(CallId(2 * at), uuid(at + 1), uuid(at));
            leaders.send(CallId(2 * at + 1), uuid(at + 1), uuid(at));
            leaders.refuse(CallId(2 * at + 1));
        }
        assert!((0..=2_000).all(|at| leaders.leads_of(uuid(at)) == 1));
    }
}
