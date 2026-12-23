//! The judge of the inputs that the journal must refuse: each one gets
//! exactly the refusal that the journal promises, never an acceptance and
//! never another answer.
//!
//! The workload sends inputs that a careful client never sends: the unset
//! leader uuid, an empty write, a write at the last position, a change of
//! members with no member or with one outside the pool, a change with a
//! tag or a generation that no configuration can have. Each rule below
//! needs only the call and its answer, never the true state of the
//! journal, so the judge decides it from the stream alone. A call with no
//! answer ([`Answer::Unknown`]) is never red here: liveness is judged in
//! the quiet tail, and a campaign asks that each refusal is seen.
//!
//! - A write or a truncate under the unset uuid (zero) is refused as the
//!   wrong mode (or too large, before any node judges it). An answer
//!   `WrongMode` to any other call is red.
//! - A `SetLeader` to the unset uuid, or whose `new` is its `old`, or
//!   whose `old` no `SetLeader` sent before it named as `new`, is refused.
//! - A `SetLeader` with no `old`, sent after an answer showed a leader, is
//!   refused: a journal never goes back to no leader.
//! - A `SetLeader` sent after the stream proved that every lead of its
//!   `old` ended ([`Leaders`]) is refused: a uuid leads again only through
//!   a call that names it as `new`, and the judge counts every such call
//!   sent before the answer.
//! - A write with no block is refused, or truncated.
//! - A write at position `u64::MAX` is refused: no journal reaches it.
//! - No view names a `first_seq` above its `next_seq`.
//! - A move with no member, or bound to the tag `u64::MAX`, never starts;
//!   a move that names a node outside the pool is refused "unknown member".
//! - A move to fewer than three nodes never starts: a replicated journal
//!   never moves to a set that survives no failure. A first configuration
//!   of one node ([`Event::FirstMembers`]) makes the journal single, and no
//!   move starts at all. A stream with no [`Event::FirstMembers`] takes it
//!   from a `Members` answer that names one member.
//! - A handover to no matchmaker, or of the generation `u64::MAX`, or of
//!   a generation below one that a `Members` answer named before, never
//!   starts (a generation goes up only when a handover is chosen); one that
//!   names a matchmaker outside the matchmaker pool is refused "unknown
//!   member". (A move from a tag below one read before is not judged: a
//!   tag read during a move may belong to a move that never takes effect.)
//! - A node that answered that it retired answers a later retire with
//!   `Retired` again, or not at all: it never runs again.
//! - A move that names a node that answered that it retired never answers
//!   `Started`: every matchmaker holds the node retired and refuses the
//!   registration of the move. (A `Members` answer is not judged for it: a
//!   deposed leader that did not hear of it answers with its old
//!   configuration.)
//! - A retirement of a node outside the pool is refused "unknown member",
//!   never unanswered: the handle refuses it before it leaves.
//! - With many writers ([`Event::Writers`]) the unset uuid is the careful
//!   input: a write or a truncate under any other uuid, and every
//!   `SetLeader`, is refused as the wrong mode, and no other call is; a
//!   write with no block is refused, and every other write and truncate
//!   under the unset uuid is taken. The rules of the leader uuid above do
//!   not apply: no uuid ever leads.
//! - No change is refused "round exhausted": only a leader whose round
//!   counter reached its last value meets it, and no run opens that many
//!   rounds.
//! - The pool of nodes is the one that the topology drew
//!   ([`Event::Pool`]), and grows only by the nodes that joined since
//!   ([`Event::Joined`], #1869 (pool refills)): a `Members` answer whose
//!   pool leaves out a drawn node, or names a node that is neither drawn
//!   nor joined, is red, and the rules above judge a move against that
//!   pool. A stream with no [`Event::Pool`] takes it from the first
//!   `Members` answer.
//! - The pool of matchmakers is the one of the first `Members` answer, and
//!   grows by the matchmakers that joined since
//!   ([`Event::MatchmakerJoined`]): the rule of a handover above judges
//!   against that pool.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{Event, Stamped};
use crate::judge::{Calls, Judge, Leaders, Verdict, red};
use crate::operation::{Answer, Change, ChangeAnswer, LeaderUuid, Operation, Writers};
use crate::topology::TaskId;

/// Turns red when an input that the journal must refuse gets another
/// answer.
#[derive(Debug, Default)]
pub struct Inputs {
    calls: Calls,
    /// The pool of nodes, as the topology drew it ([`Event::Pool`]), and
    /// each node that joined since ([`Event::Joined`]).
    drawn: Option<BTreeSet<TaskId>>,
    /// The nodes that joined the pool so far ([`Event::Joined`]).
    joined: BTreeSet<TaskId>,
    /// The pool of nodes and the pool of matchmakers, as the first
    /// `Members` answer names them.
    pools: Option<(BTreeSet<TaskId>, BTreeSet<TaskId>)>,
    /// The matchmakers that joined the pool so far
    /// ([`Event::MatchmakerJoined`]).
    joined_matchmakers: BTreeSet<TaskId>,
    /// The nodes that answered that they retired.
    retired: BTreeSet<TaskId>,
    /// Every leader uuid that a `SetLeader` named as `new`, with the place
    /// of its first send.
    named: BTreeMap<LeaderUuid, u64>,
    /// The place of the first answer whose view showed a leader.
    led: Option<u64>,
    /// What the stream proves about the leader uuids.
    leaders: Leaders,
    /// The highest matchmaker generation that a `Members` answer named.
    generation: Option<u64>,
    /// Is the journal single, as the first configuration that the topology
    /// drew says ([`Event::FirstMembers`])?
    first: Option<bool>,
    /// A `Members` answer named one member: in a stream with no
    /// [`Event::FirstMembers`], the journal is single, and no move ever
    /// starts.
    single: bool,
    /// The run has many writers ([`Event::Writers`]).
    many: bool,
    verdict: Option<Verdict>,
}

impl Inputs {
    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        self.calls.observe(event);
        // The event is judged before it teaches anything.
        let verdict = self.judge_event(event);
        self.leaders.observe(event, &self.calls);
        verdict
    }

    fn judge_event(&mut self, event: &Stamped) -> Option<Verdict> {
        let at = event.seq;
        if let Event::Call {
            op: Operation::SetLeader { new, .. },
            ..
        } = &event.event
        {
            self.named.entry(*new).or_insert(at);
        }
        if self.learn_pool(&event.event) {
            return None;
        }
        match &event.event {
            Event::FirstMembers(members) => {
                self.first = Some(members.len() == 1);
                None
            }
            Event::Writers(writers) => {
                self.many = *writers == Writers::Many;
                None
            }
            Event::Answer { call, answer, .. } => {
                if let Some(view) = answer.view()
                    && view.first_seq > view.next_seq
                {
                    return Some(red(
                        at,
                        format!("the view {view:?} names a first_seq above its next_seq"),
                    ));
                }
                if answer.view().is_some_and(|view| view.leader.is_some()) {
                    self.led.get_or_insert(at);
                }
                let (op, sent) = self.calls.get(*call)?;
                let op = op.clone();
                if self.many {
                    return many_rule(&op, answer).map(|rule| {
                        red(
                            at,
                            format!(
                                "call {} ({op:?}) was answered {}: {rule}",
                                call.0,
                                answer.kind()
                            ),
                        )
                    });
                }
                if let Some(rule) = self.set_leader_rule(&op, sent, answer) {
                    return Some(red(
                        at,
                        format!(
                            "call {} ({op:?}) was answered {}: {rule}",
                            call.0,
                            answer.kind()
                        ),
                    ));
                }
                let op = &op;
                if let Operation::SetLeader { old: Some(old), .. } = op
                    && self.named.get(old).is_none_or(|first| *first >= sent)
                    && !matches!(answer, Answer::LeaderRefused(_) | Answer::Unknown)
                {
                    return Some(red(
                        at,
                        format!(
                            "call {} ({op:?}) was answered {}: a set leader whose old \
                             leader no set leader named before is refused",
                            call.0,
                            answer.kind()
                        ),
                    ));
                }
                call_rule(op, answer).map(|rule| {
                    red(
                        at,
                        format!(
                            "call {} ({op:?}) was answered {}: {rule}",
                            call.0,
                            answer.kind()
                        ),
                    )
                })
            }
            Event::Change { change, answer } => {
                let rule = self.change_rule(change, answer)?;
                Some(red(
                    at,
                    format!(
                        "the change {change:?} was answered {}: {rule}",
                        answer.kind()
                    ),
                ))
            }
            _ => None,
        }
    }

    /// The rule that `answer` to the `SetLeader` `op`, sent at `sent`,
    /// breaks, if any.
    fn set_leader_rule(&self, op: &Operation, sent: u64, answer: &Answer) -> Option<&'static str> {
        let Operation::SetLeader { new, old } = op else {
            return None;
        };
        let refused = matches!(answer, Answer::LeaderRefused(_) | Answer::Unknown);
        match old {
            None if self.led.is_some_and(|led| led < sent) && !refused => {
                Some("a set leader with no old leader, after a leader was shown, is refused")
            }
            Some(old)
                if old != new
                    && self.leaders.replaced(*old).is_some_and(|by| by < sent)
                    && !refused =>
            {
                Some("a set leader whose old leader was replaced before it was sent is refused")
            }
            _ => None,
        }
    }

    /// Learns the pools from `event`: the drawn pool of nodes and each node
    /// or matchmaker that joined. Returns whether `event` was one of them.
    fn learn_pool(&mut self, event: &Event) -> bool {
        match event {
            Event::Pool(pool) => self.drawn = Some(pool.iter().copied().collect()),
            Event::Joined { acceptor } => {
                let task = TaskId(u16::try_from(acceptor.0).expect("a node is a task"));
                self.joined.insert(task);
            }
            Event::MatchmakerJoined { matchmaker } => {
                let task = TaskId(u16::try_from(matchmaker.0).expect("a matchmaker is a task"));
                self.joined_matchmakers.insert(task);
            }
            _ => return false,
        }
        true
    }

    /// Does `matchmakers` name one outside the pool of matchmakers: the one
    /// of the first `Members` answer and the matchmakers that joined since?
    /// With no `Members` answer yet, none is outside.
    fn outside_matchmaker_pool(&self, matchmakers: &[TaskId]) -> bool {
        self.pools.as_ref().is_some_and(|(_, pool)| {
            matchmakers
                .iter()
                .any(|id| !pool.contains(id) && !self.joined_matchmakers.contains(id))
        })
    }

    /// The pool of nodes: the one that the topology drew and the nodes
    /// that joined since, else the one of the first `Members` answer.
    fn node_pool(&self) -> Option<BTreeSet<TaskId>> {
        match &self.drawn {
            Some(drawn) => Some(drawn.union(&self.joined).copied().collect()),
            None => self.pools.as_ref().map(|(nodes, _)| nodes.clone()),
        }
    }

    /// Is `answered` the pool of nodes: every node that the topology drew,
    /// and no node that is neither drawn nor joined? With no drawn pool,
    /// any pool holds.
    fn pool_holds(&self, answered: &BTreeSet<TaskId>) -> bool {
        self.drawn.as_ref().is_none_or(|drawn| {
            drawn.is_subset(answered)
                && answered
                    .iter()
                    .all(|id| drawn.contains(id) || self.joined.contains(id))
        })
    }

    /// The rule that the answer to `change` breaks, if any.
    fn change_rule(&mut self, change: &Change, answer: &ChangeAnswer) -> Option<&'static str> {
        if let ChangeAnswer::Members {
            members,
            pool,
            matchmaker_pool,
            generation,
            ..
        } = answer
        {
            if self.first.is_none() {
                self.single |= members.len() == 1;
            }
            self.generation = self.generation.max(Some(*generation));
            let answered: BTreeSet<TaskId> = pool.iter().copied().collect();
            if !self.pool_holds(&answered) {
                return Some(
                    "the pool of nodes is the one that the topology drew, and the nodes that joined since",
                );
            }
            self.pools
                .get_or_insert_with(|| (answered, matchmaker_pool.iter().copied().collect()));
        }
        if *answer == ChangeAnswer::Refused("round exhausted") {
            return Some("no run opens enough rounds to exhaust the round space");
        }
        let outside =
            |named: &[TaskId], pool: &BTreeSet<TaskId>| named.iter().any(|id| !pool.contains(id));
        let refused_unknown = matches!(
            answer,
            ChangeAnswer::Refused("unknown member") | ChangeAnswer::Unknown
        );
        match change {
            Change::Reconfigure { since, members } => {
                if let Some(pool) = self.node_pool()
                    && outside(members, &pool)
                    && !refused_unknown
                {
                    return Some(
                        "a move that names a node outside the pool is refused \"unknown member\"",
                    );
                }
                let started = matches!(answer, ChangeAnswer::Started(_));
                if started && members.iter().any(|id| self.retired.contains(id)) {
                    return Some("a move that names a node that retired never starts");
                }
                if started && members.is_empty() {
                    return Some("a move with no member never starts");
                }
                if started && since.0 == u64::MAX {
                    return Some("a move bound to a tag that no configuration has never starts");
                }
                let distinct: BTreeSet<TaskId> = members.iter().copied().collect();
                if started && distinct.len() < 3 {
                    return Some("a move to fewer than three nodes never starts");
                }
                if started && self.first.unwrap_or(self.single) {
                    return Some("a single journal never moves");
                }
                None
            }
            Change::HandOver {
                generation,
                matchmakers,
            } => {
                if self.outside_matchmaker_pool(matchmakers) && !refused_unknown {
                    return Some(
                        "a handover that names a matchmaker outside the matchmaker pool is refused \"unknown member\"",
                    );
                }
                let started = matches!(answer, ChangeAnswer::HandingOver(_));
                if started && matchmakers.is_empty() {
                    return Some("a handover to no matchmaker never starts");
                }
                if started && *generation == u64::MAX {
                    return Some("a handover of a generation that no set has never starts");
                }
                if started && self.generation.is_some_and(|read| *generation < read) {
                    return Some("a handover of a generation below one read before never starts");
                }
                None
            }
            Change::Retire(node) => {
                // The call never leaves the handle: it has an answer.
                if self.node_pool().is_some_and(|pool| !pool.contains(node))
                    && *answer != ChangeAnswer::Refused("unknown member")
                {
                    return Some(
                        "a retirement of a node outside the pool is refused \"unknown member\"",
                    );
                }
                let again = self.retired.contains(node);
                if *answer == ChangeAnswer::Retired {
                    self.retired.insert(*node);
                }
                (again && !matches!(answer, ChangeAnswer::Retired | ChangeAnswer::Unknown))
                    .then_some("a node that retired never runs again: a later retire is answered retired, or not at all")
            }
            Change::Members => None,
        }
    }
}

/// The rule that `answer` to `op` breaks, if any.
fn call_rule(op: &Operation, answer: &Answer) -> Option<&'static str> {
    let wrong_mode = matches!(answer, Answer::WrongMode(_));
    match op {
        Operation::Write { leader, .. } | Operation::Truncate { leader, .. } if leader.0 == 0 => {
            (!matches!(
                answer,
                Answer::WrongMode(_) | Answer::TooLarge | Answer::Unknown
            ))
            .then_some("a call under the unset leader uuid is refused as the wrong mode")
        }
        _ if wrong_mode => Some("only a call under the unset leader uuid is the wrong mode"),
        Operation::SetLeader { new, .. } if new.0 == 0 => {
            (!matches!(answer, Answer::LeaderRefused(_) | Answer::Unknown))
                .then_some("a set leader to the unset uuid is refused")
        }
        Operation::SetLeader { new, old } if Some(*new) == *old => {
            (!matches!(answer, Answer::LeaderRefused(_) | Answer::Unknown))
                .then_some("a set leader whose new leader is its old one is refused")
        }
        Operation::Write { blocks, .. } if blocks.is_empty() => (!matches!(
            answer,
            Answer::Refused(_) | Answer::Truncated(_) | Answer::Unknown
        ))
        .then_some("a write with no block is refused"),
        Operation::Write { seq, .. } if seq.0 == u64::MAX => (!matches!(
            answer,
            Answer::Refused(_) | Answer::TooLarge | Answer::Unknown
        ))
        .then_some("a write at position u64::MAX is refused: no journal reaches it"),
        _ => None,
    }
}

/// The rule that `answer` to `op` breaks on a journal with many writers,
/// if any.
fn many_rule(op: &Operation, answer: &Answer) -> Option<&'static str> {
    let wrong_mode = matches!(answer, Answer::WrongMode(_));
    match op {
        Operation::SetLeader { .. } => (!matches!(answer, Answer::WrongMode(_) | Answer::Unknown))
            .then_some("a set leader on a journal with many writers is refused as the wrong mode"),
        Operation::Write { leader, .. } | Operation::Truncate { leader, .. } if leader.0 != 0 => {
            (!matches!(
                answer,
                Answer::WrongMode(_) | Answer::TooLarge | Answer::Unknown
            ))
            .then_some(
                "a call under a leader uuid on a journal with many writers is refused as the \
                 wrong mode",
            )
        }
        _ if wrong_mode => Some(
            "on a journal with many writers, only a call under a leader uuid or a set leader \
             is the wrong mode",
        ),
        Operation::Write { blocks, .. } if blocks.is_empty() => {
            (!matches!(answer, Answer::Refused(_) | Answer::Unknown))
                .then_some("a write with no block is refused")
        }
        Operation::Write { .. } => matches!(answer, Answer::Refused(_)).then_some(
            "a journal with many writers takes every write with a block under the unset uuid",
        ),
        Operation::Truncate { .. } => (!matches!(answer, Answer::Trimmed(_) | Answer::Unknown))
            .then_some("a journal with many writers applies every truncate under the unset uuid"),
        Operation::Read { .. } => None,
    }
}

impl Judge for Inputs {
    fn name(&self) -> &'static str {
        "inputs"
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
