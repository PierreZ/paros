//! The input classes of the calls and the changes: what a run tried.
//!
//! Each call of a client and each change of the operator falls into one
//! class for each of its arguments: the leader of a write, its position,
//! its size, and so on. The classes cover the whole domain of each
//! argument: the values a careful client sends, the edges (zero, one, the
//! limit, one above it, the largest value), and the values a careful client
//! never sends (an unset leader, a position past the end, an empty write,
//! a set of members outside the pool). The workload records the classes of
//! each call before it sends it ([`crate::event::Event::Input`]), and a
//! campaign counts them, so a test can ask that every class was drawn
//! ([`CLASSES`]): a class that a change of the workload stops drawing
//! fails CI.
//!
//! A class is judged from what the caller knew when it sent the call (the
//! view of its last answer), never from the true state of the journal: the
//! classifier measures the draw. The judges judge the answers.

use std::collections::BTreeSet;

use crate::operation::{Block, Change, ConfigTag, LeaderUuid, Operation, View};
use crate::topology::TaskId;
use crate::writes::WriteLimits;

/// What a client knew when it made a call.
#[derive(Clone, Debug, Default)]
pub struct Belief {
    /// The view of its last answer.
    pub view: View,
    /// Every leader uuid this client saw lead or tried to make the leader.
    pub seen: BTreeSet<LeaderUuid>,
    /// The write limits of the run.
    pub limits: WriteLimits,
    /// The clients write as many writers ([`crate::operation::Writers::Many`]).
    pub many: bool,
}

/// The classes of `op`, a call made with `belief`.
#[must_use]
pub fn of_call(op: &Operation, belief: &Belief) -> Vec<&'static str> {
    if belief.many
        && let Operation::Write { leader, .. } | Operation::Truncate { leader, .. } = op
        && leader.0 == 0
    {
        return of_many(op, belief);
    }
    let mut classes = of_one(op, belief);
    // A call under a uuid while nobody leads, as far as the client knows: on
    // a journal of many writers, a writer that lost its place or that never
    // had one.
    if belief.many && belief.view.leader.is_none() {
        match op {
            Operation::Write { .. } => classes.push(pick("many write", "a leader uuid")),
            Operation::Truncate { .. } => classes.push(pick("many truncate", "a leader uuid")),
            Operation::Read { .. } | Operation::SetLeader { .. } => {}
        }
    }
    classes
}

/// The classes of `op` that do not depend on how the clients write.
fn of_one(op: &Operation, belief: &Belief) -> Vec<&'static str> {
    let view = belief.view;
    match op {
        Operation::Write {
            leader,
            seq,
            blocks,
        } => vec![
            leader_class("write", *leader, belief),
            position("write", seq.0, view),
            size("write", blocks, belief.limits),
        ],
        Operation::Read { from, max } => vec![
            position("read", from.0, view),
            match *max {
                0 => "read: max 0",
                1 => "read: max 1",
                u32::MAX => "read: max u32::MAX",
                max if u64::from(max) > belief.limits.page() => "read: max above a page",
                _ => "read: max inside a page",
            },
        ],
        Operation::Truncate {
            leader,
            up_to,
            seen,
        } => vec![
            leader_class("truncate", *leader, belief),
            if view.next_seq <= view.first_seq {
                "truncate: on an empty journal"
            } else {
                position("truncate", up_to.0, view)
            },
            pick(
                "truncate",
                match seen.cmp(&view.next_seq) {
                    std::cmp::Ordering::Less => "seen below next_seq",
                    std::cmp::Ordering::Equal => "seen at next_seq",
                    std::cmp::Ordering::Greater => "seen past next_seq",
                },
            ),
        ],
        Operation::SetLeader { new, old } => vec![
            match new {
                None if view.leader.is_none() => "set leader: new none, no leader",
                None => "set leader: new none, a leader",
                Some(LeaderUuid(0)) => "set leader: new unset",
                Some(_) if *new == view.leader => "set leader: new is the current leader",
                Some(uuid) if belief.seen.contains(uuid) => "set leader: new led before",
                Some(_) => "set leader: new fresh",
            },
            match old {
                None if view.leader.is_none() => "set leader: old none, no leader",
                None => "set leader: old none, a leader",
                Some(old) if Some(*old) == view.leader => "set leader: old current",
                Some(old) if belief.seen.contains(old) => "set leader: old stale",
                Some(_) => "set leader: old never led",
            },
        ],
    }
}

/// The classes of `op`, a write or a truncate under the unset uuid of one of
/// many writers, made with `belief`: the careful call while nobody leads.
fn of_many(op: &Operation, belief: &Belief) -> Vec<&'static str> {
    let view = belief.view;
    let leader = |call| {
        pick(
            call,
            if view.leader.is_some() {
                "a writer leads"
            } else {
                "nobody leads"
            },
        )
    };
    match op {
        Operation::Write { seq, blocks, .. } => vec![
            leader("many write"),
            pick(
                "many write",
                if seq.0 == 0 {
                    "no position"
                } else {
                    "names a position"
                },
            ),
            size("many write", blocks, belief.limits),
        ],
        Operation::Truncate { up_to, seen, .. } => vec![
            leader("many truncate"),
            pick(
                "many truncate",
                if view.next_seq <= view.first_seq {
                    "on an empty journal"
                } else if *up_to < view.next_seq {
                    "below next_seq"
                } else {
                    "at or past next_seq"
                },
            ),
            pick(
                "many truncate",
                match seen.cmp(&view.next_seq) {
                    std::cmp::Ordering::Less => "seen below next_seq",
                    std::cmp::Ordering::Equal => "seen at next_seq",
                    std::cmp::Ordering::Greater => "seen past next_seq",
                },
            ),
        ],
        Operation::Read { .. } | Operation::SetLeader { .. } => {
            unreachable!("a read and a set leader name no uuid to write under")
        }
    }
}

fn leader_class(call: &'static str, leader: LeaderUuid, belief: &Belief) -> &'static str {
    let class = if leader.0 == 0 {
        "unset leader"
    } else if Some(leader) == belief.view.leader {
        "current leader"
    } else if belief.seen.contains(&leader) {
        "stale leader"
    } else {
        "leader that never led"
    };
    pick(call, class)
}

fn position(call: &'static str, at: u64, view: View) -> &'static str {
    let (first, next) = (view.first_seq.0, view.next_seq.0);
    let class = if at == u64::MAX {
        "position u64::MAX"
    } else if at < first {
        "below first_seq"
    } else if at > next {
        "past next_seq"
    } else if at == next {
        "at next_seq"
    } else if at == first {
        "at first_seq"
    } else {
        "inside the journal"
    };
    pick(call, class)
}

fn size(call: &'static str, blocks: &[Block], limits: WriteLimits) -> &'static str {
    let count = blocks.len() as u64;
    let bytes: u64 = blocks.iter().map(|block| block.record_len() as u64).sum();
    let class = if blocks.is_empty() {
        "empty"
    } else if blocks
        .iter()
        .any(|block| block.record_len() as u64 > limits.bytes)
    {
        "one record above the byte limit"
    } else if count > limits.records {
        "records above the limit"
    } else if bytes > limits.bytes {
        "bytes above the limit"
    } else if count == limits.records || bytes + limits.block > limits.bytes {
        "at the limits"
    } else if count == 1 {
        "one block"
    } else {
        "a few blocks"
    };
    pick(call, class)
}

/// What the operator knew when it made a change: the last configuration
/// that it read, the nodes that left, and the nodes that retired.
#[derive(Clone, Debug, Default)]
pub struct OperatorBelief {
    /// The tag of the configuration in force that it read.
    pub since: ConfigTag,
    /// Its members.
    pub members: Vec<TaskId>,
    /// The pool of nodes.
    pub pool: Vec<TaskId>,
    /// A move ran when it read.
    pub moving: bool,
    /// The generation of the matchmaker set that it read.
    pub generation: u64,
    /// Its matchmakers.
    pub matchmakers: Vec<TaskId>,
    /// The pool of matchmakers.
    pub matchmaker_pool: Vec<TaskId>,
    /// The operator started a handover after its last read of the
    /// members: a members read does not show a handover, since the
    /// controller runs it, not the leader.
    pub handing_over: bool,
    /// The nodes of the pool that are gone: they retired, a matchmaker
    /// holds them retired, or their store is lost. The journal never books
    /// them again.
    pub gone: BTreeSet<TaskId>,
    /// The nodes that retired.
    pub retired: BTreeSet<TaskId>,
}

/// The classes of `change`, made with `belief`.
#[must_use]
pub fn of_change(change: &Change, belief: &OperatorBelief) -> Vec<&'static str> {
    match change {
        Change::Members => vec!["members: read"],
        Change::Reconfigure { since, members } => vec![
            match since.cmp(&belief.since) {
                std::cmp::Ordering::Equal => "move: since read",
                std::cmp::Ordering::Less => "move: since stale",
                std::cmp::Ordering::Greater => "move: since never read",
            },
            set(
                "move",
                members,
                &belief.members,
                &belief.pool,
                belief.moving,
            ),
            if members
                .iter()
                .any(|id| belief.gone.contains(id) && !belief.retired.contains(id))
            {
                "move: names a lost or retiring node"
            } else if members.iter().any(|id| belief.retired.contains(id)) {
                "move: names a retired node"
            } else {
                "move: names no retired or lost node"
            },
        ],
        Change::Retire(node) => vec![if belief.retired.contains(node) {
            "retire: a node that retired"
        } else if belief.members.contains(node) {
            "retire: a member"
        } else if belief.pool.contains(node) {
            "retire: a node outside the configuration"
        } else {
            "retire: outside the pool"
        }],
        Change::HandOver {
            generation,
            matchmakers,
        } => vec![
            match generation.cmp(&belief.generation) {
                std::cmp::Ordering::Equal => "handover: generation read",
                std::cmp::Ordering::Less => "handover: generation stale",
                std::cmp::Ordering::Greater => "handover: generation never read",
            },
            set(
                "handover",
                matchmakers,
                &belief.matchmakers,
                &belief.matchmaker_pool,
                belief.handing_over,
            ),
        ],
    }
}

/// The class of a set of members (or matchmakers) that a change names.
fn set(
    change: &'static str,
    named: &[TaskId],
    now: &[TaskId],
    pool: &[TaskId],
    busy: bool,
) -> &'static str {
    let distinct: BTreeSet<TaskId> = named.iter().copied().collect();
    let class = if named.is_empty() {
        "empty set"
    } else if named.iter().any(|id| !pool.contains(id)) {
        "outside the pool"
    } else if distinct.len() != named.len() {
        "a repeated id"
    } else if busy {
        "while one runs"
    } else if distinct == now.iter().copied().collect() {
        "unchanged"
    } else {
        match distinct.len() {
            1 => "one member",
            n if n % 2 == 0 => "an even set",
            _ => "an odd set",
        }
    };
    pick(change, class)
}

/// The class `class` of the call `call`, as one static name.
fn pick(call: &'static str, class: &'static str) -> &'static str {
    CLASSES
        .iter()
        .chain(OUTSIDE_THE_CONTRACT)
        .copied()
        .find(|name| {
            name.strip_prefix(call)
                .and_then(|rest| rest.strip_prefix(": "))
                == Some(class)
        })
        .unwrap_or_else(|| panic!("no input class {call:?}: {class:?}"))
}

/// Every input class. A campaign that runs enough seeds draws each one.
pub const CLASSES: &[&str] = &[
    "write: unset leader",
    "write: current leader",
    "write: stale leader",
    "write: leader that never led",
    "write: position u64::MAX",
    "write: below first_seq",
    "write: at first_seq",
    "write: inside the journal",
    "write: at next_seq",
    "write: past next_seq",
    "write: empty",
    "write: one block",
    "write: a few blocks",
    "write: at the limits",
    "write: records above the limit",
    "write: bytes above the limit",
    "write: one record above the byte limit",
    "many write: nobody leads",
    "many write: a writer leads",
    "many write: a leader uuid",
    "many write: no position",
    "many write: names a position",
    "many write: empty",
    "many write: one block",
    "many write: a few blocks",
    "many write: at the limits",
    "many write: records above the limit",
    "many write: bytes above the limit",
    "many write: one record above the byte limit",
    "read: position u64::MAX",
    "read: below first_seq",
    "read: at first_seq",
    "read: inside the journal",
    "read: at next_seq",
    "read: past next_seq",
    "read: max 0",
    "read: max 1",
    "read: max inside a page",
    "read: max above a page",
    "read: max u32::MAX",
    "truncate: unset leader",
    "truncate: current leader",
    "truncate: stale leader",
    "truncate: leader that never led",
    "truncate: on an empty journal",
    "truncate: position u64::MAX",
    "truncate: below first_seq",
    "truncate: at first_seq",
    "truncate: inside the journal",
    "truncate: at next_seq",
    "truncate: past next_seq",
    "truncate: seen below next_seq",
    "truncate: seen at next_seq",
    "truncate: seen past next_seq",
    "set leader: new none, no leader",
    "set leader: new none, a leader",
    "set leader: new unset",
    "set leader: new is the current leader",
    "set leader: new fresh",
    "set leader: new led before",
    "set leader: old none, no leader",
    "set leader: old none, a leader",
    "set leader: old current",
    "set leader: old stale",
    "set leader: old never led",
    "many truncate: nobody leads",
    "many truncate: a writer leads",
    "many truncate: a leader uuid",
    "many truncate: on an empty journal",
    "many truncate: below next_seq",
    "many truncate: at or past next_seq",
    "many truncate: seen below next_seq",
    "many truncate: seen at next_seq",
    "many truncate: seen past next_seq",
    "members: read",
    "move: since read",
    "move: since stale",
    "move: since never read",
    "move: empty set",
    "move: outside the pool",
    "move: a repeated id",
    "move: while one runs",
    "move: unchanged",
    "move: one member",
    "move: an even set",
    "move: an odd set",
    "move: names no retired or lost node",
    "move: names a retired node",
    "retire: a member",
    "retire: a node outside the configuration",
    "retire: a node that retired",
    "retire: outside the pool",
    "handover: generation read",
    "handover: generation stale",
    "handover: generation never read",
    "handover: empty set",
    "handover: outside the pool",
    "handover: a repeated id",
    "handover: while one runs",
    "handover: unchanged",
    "handover: one member",
    "handover: an even set",
    "handover: an odd set",
    "a call sent again",
];

/// The classes that the contract of the journal leaves to its caller: the
/// workload never draws them, and a class above never needs them.
///
/// - A move that names a node whose store is lost, or a node that a
///   matchmaker holds retired or that the operator asked to retire but
///   that did not answer that it retired: the handle books its host as a
///   whole copy (`shard::booking`), which moonpool's fault engine counts
///   as one, so a later fault could take the real majority of the target.
///   A node that answered that it retired is in the contract: "move:
///   names a retired node".
pub const OUTSIDE_THE_CONTRACT: &[&str] = &["move: names a lost or retiring node"];
