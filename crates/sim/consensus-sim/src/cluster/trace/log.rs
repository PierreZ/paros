//! The events of a cluster walk as steps of the Quint model of the log,
//! `paros-consensus/models/Log.qnt`.

use std::collections::{BTreeMap, BTreeSet};

use moonpool_machine::{Label, Value, label, record};
use paros_consensus::membership::QuorumSystem;
use paros_consensus::{Ballot, NodeId, Slot};

use super::{ClusterEvent, Cmd, Flavor};

/// The ballots and the commands of one walk as numbers of the model. The
/// numbers of the ballots keep their order, and only the next step of a ballot
/// has the next number: no ballot lies between the two.
struct Names {
    ballots: BTreeMap<Ballot, u64>,
    commands: BTreeMap<Cmd, u64>,
}

impl Names {
    fn new(events: &[ClusterEvent]) -> Self {
        let opened: BTreeSet<Ballot> = events
            .iter()
            .filter_map(|event| match event {
                ClusterEvent::Prepare { ballot, .. } => Some(*ballot),
                _ => None,
            })
            .collect();
        let mut ballots = BTreeMap::new();
        // 0 is "no ballot" in the model.
        let mut next = 1;
        let mut last: Option<Ballot> = None;
        for ballot in opened {
            if last.is_some_and(|last| last.next_step() != ballot) {
                next += 1;
            }
            ballots.insert(ballot, next);
            next += 1;
            last = Some(ballot);
        }
        Self {
            ballots,
            // 0 is the command that changes nothing.
            commands: BTreeMap::from([(Cmd::Noop, 0)]),
        }
    }

    fn ballot(&self, ballot: Ballot) -> u64 {
        *self
            .ballots
            .get(&ballot)
            .expect("a walk opens a ballot before it names it")
    }

    fn command(&mut self, cmd: Cmd) -> u64 {
        let next = self.commands.len() as u64;
        *self.commands.entry(cmd).or_insert(next)
    }

    fn reports(&mut self, votes: &[(Slot, Ballot, Cmd)]) -> Value {
        Value::set(votes.iter().map(|(slot, ballot, cmd)| {
            record! { slot: slot.0, bal: self.ballot(*ballot), cmd: self.command(*cmd) }
        }))
    }
}

fn nodes<'a>(ids: impl IntoIterator<Item = &'a NodeId>) -> Value {
    Value::set(ids.into_iter().map(|id| id.0))
}

/// The acceptors `members` and their quorums. A grid is row-major over them.
fn group(flavor: &Flavor, members: &[NodeId]) -> Value {
    let (rows, cols): (Vec<Value>, Vec<Value>) = match flavor.quorum {
        QuorumSystem::Majority => (Vec::new(), Vec::new()),
        QuorumSystem::Grid { cols, .. } => (
            members.chunks(cols).map(nodes).collect(),
            (0..cols)
                .map(|col| nodes(members.iter().skip(col).step_by(cols)))
                .collect(),
        ),
    };
    record! { members: nodes(members), rows: Value::set(rows), cols: Value::set(cols) }
}

/// The initial state of `Log.qnt` for a walk of `flavor`, then the step of the
/// model for each event that is one. The other events have no step in that
/// model.
#[must_use]
pub fn log_labels(flavor: &Flavor, events: &[ClusterEvent]) -> Vec<Label> {
    let mut names = Names::new(events);
    let pool: Vec<NodeId> = (0..flavor.acceptors + flavor.spares).map(NodeId).collect();
    let members: Vec<NodeId> = (0..flavor.acceptors).map(NodeId).collect();
    let fixed = group(flavor, &members);
    let start = label!("start", names = nodes(&pool), quorums = fixed.clone());
    let start = start.arg("helpers", Value::set(0..flavor.matchmakers));
    let steps = events
        .iter()
        .filter_map(|event| step(&mut names, &fixed, event));
    std::iter::once(start).chain(steps).collect()
}

fn step(names: &mut Names, fixed: &Value, event: &ClusterEvent) -> Option<Label> {
    Some(match event {
        ClusterEvent::Prepare { ballot, from, .. } => {
            let (p, b) = (ballot.node.0, names.ballot(*ballot));
            let prior = Value::set([fixed.clone()]);
            label!("Prepare", p = p, b = b, first = from.0, prior = prior)
        }
        ClusterEvent::Promise {
            acceptor,
            ballot,
            from,
            votes,
        } => {
            let (a, b, told) = (acceptor.0, names.ballot(*ballot), names.reports(votes));
            label!("Promise", a = a, b = b, first = from.0, told = told)
        }
        ClusterEvent::Win {
            ballot,
            who,
            frontier,
            ..
        } => {
            let b = names.ballot(*ballot);
            label!("Win", b = b, who = nodes(who), front = frontier.0)
        }
        ClusterEvent::Propose {
            ballot, slot, cmd, ..
        } => {
            let (b, cmd) = (names.ballot(*ballot), names.command(*cmd));
            label!("Propose", b = b, s = slot.0, cmd = cmd)
        }
        ClusterEvent::Accept {
            acceptor,
            ballot,
            slot,
            cmd,
            ..
        } => {
            let (b, cmd) = (names.ballot(*ballot), names.command(*cmd));
            label!("Accept", a = acceptor.0, b = b, s = slot.0, cmd = cmd)
        }
        ClusterEvent::Learn { node, slot, cmd } => {
            label!("Learn", n = node.0, s = slot.0, cmd = names.command(*cmd))
        }
        ClusterEvent::Restart {
            node, upto, lost, ..
        } => {
            let lost = Value::set(lost.iter().map(|slot| slot.0));
            label!("Restart", n = node.0, upto = upto.0, lost = lost)
        }
        ClusterEvent::StepDown { node } => label!("StepDown", n = node.0),
        _ => return None,
    })
}
