//! The events of a cluster walk as steps of the Quint models of
//! `paros-consensus/models/`: the log (`Log.qnt`), and the handover of the
//! matchmaker set (`Handover.qnt`).

use std::collections::{BTreeMap, BTreeSet};

use moonpool_machine::{Label, Value, label, record};
use paros_consensus::membership::{MatchmakerId, QuorumSystem};
use paros_consensus::{Ballot, NodeId, Slot};

use super::{ClusterEvent, Cmd, Flavor};
use crate::cluster::REPLICA_BASE;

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
                ClusterEvent::Select { ballot, .. } | ClusterEvent::Prepare { ballot, .. } => {
                    Some(*ballot)
                }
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
    let keep = flavor.failures_of(members.len()) + 1;
    let learners = if flavor.replicas == 0 {
        nodes(members)
    } else {
        nodes(&replicas(flavor))
    };
    record! {
        members: nodes(members), rows: Value::set(rows), cols: Value::set(cols),
        learners: learners, keep: keep,
    }
}

fn replicas(flavor: &Flavor) -> Vec<NodeId> {
    let ids = REPLICA_BASE..REPLICA_BASE + flavor.replicas;
    ids.map(NodeId).collect()
}

/// The acceptors of each ballot when there is no matchmaker.
fn fixed(flavor: &Flavor) -> Value {
    let members: Vec<NodeId> = (0..flavor.acceptors).map(NodeId).collect();
    group(flavor, &members)
}

fn groups(flavor: &Flavor, configs: &[Vec<NodeId>]) -> Value {
    Value::set(configs.iter().map(|config| group(flavor, config)))
}

/// The initial state of `Log.qnt` for a walk of `flavor`, then the step of the
/// model for each event that is one. The other events have no step in that
/// model.
#[must_use]
pub fn log_labels(flavor: &Flavor, events: &[ClusterEvent]) -> Vec<Label> {
    let mut names = Names::new(events);
    let pool: Vec<NodeId> = (0..flavor.acceptors + flavor.spares)
        .map(NodeId)
        .chain(replicas(flavor))
        .collect();
    let start = label!("start", names = nodes(&pool), quorums = fixed(flavor));
    let start = start.arg("helpers", Value::set(0..flavor.matchmakers));
    let steps = events
        .iter()
        .filter_map(|event| step(flavor, &mut names, event));
    std::iter::once(start).chain(steps).collect()
}

/// The step of a ballot and of its acceptors, else the one of a matchmaker or of a node.
fn step(flavor: &Flavor, names: &mut Names, event: &ClusterEvent) -> Option<Label> {
    Some(match event {
        ClusterEvent::Prepare {
            ballot,
            from,
            prior,
        } => {
            let (p, b) = (ballot.node.0, names.ballot(*ballot));
            let prior = if flavor.matchmakers == 0 {
                Value::set([fixed(flavor)])
            } else {
                groups(flavor, prior)
            };
            label!("Prepare", p = p, b = b, first = from.0, prior = prior)
        }
        ClusterEvent::Page {
            acceptor,
            ballot,
            from,
            next,
            votes,
            ..
        } => {
            let (a, b, told) = (acceptor.0, names.ballot(*ballot), names.reports(votes));
            // -1 is the end of the log in the model.
            let upto = next.map_or(Value::Int(-1), |slot| Value::from(slot.0));
            label!(
                "Promise",
                a = a,
                b = b,
                first = from.0,
                upto = upto,
                told = told
            )
        }
        ClusterEvent::Win {
            ballot,
            who,
            pages,
            frontier,
            ..
        } => {
            let (b, front) = (names.ballot(*ballot), frontier.0);
            let pages = pages
                .iter()
                .map(|(node, upto)| record! { a: node.0, upto: upto.0 });
            label!(
                "Win",
                b = b,
                who = nodes(who),
                pages = Value::set(pages),
                front = front
            )
        }
        ClusterEvent::Move {
            ballot,
            prior,
            frontier,
            ..
        } => {
            let b = names.ballot(*ballot) - 1;
            label!(
                "Move",
                b = b,
                front = frontier.0,
                prior = groups(flavor, prior)
            )
        }
        ClusterEvent::Cover { ballot } => label!("Cover", b = names.ballot(*ballot)),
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
        _ => return matchmaker_step(flavor, names, event).or_else(|| node_step(names, event)),
    })
}

/// The step of a new ballot at the matchmakers, and of the ballots that they forget.
fn matchmaker_step(flavor: &Flavor, names: &Names, event: &ClusterEvent) -> Option<Label> {
    Some(match event {
        ClusterEvent::Select { ballot, config } => {
            let (p, b) = (ballot.node.0, names.ballot(*ballot));
            label!("Select", p = p, b = b, g = group(flavor, config))
        }
        ClusterEvent::Register { matchmaker, ballot } => {
            label!("Register", m = matchmaker.0, b = names.ballot(*ballot))
        }
        ClusterEvent::MmStop { .. } | ClusterEvent::MmActivate { .. } => {
            return set_step(names, event);
        }
        ClusterEvent::GcAsk { ballot } => label!("Collect", b = names.ballot(*ballot)),
        ClusterEvent::GcAck { matchmaker, ballot } => {
            label!("Forget", m = matchmaker.0, b = names.ballot(*ballot))
        }
        _ => return None,
    })
}

/// The step of a node: what it learned, its floors, and its start and end.
fn node_step(names: &mut Names, event: &ClusterEvent) -> Option<Label> {
    Some(match event {
        ClusterEvent::Retire { node } => label!("Retire", n = node.0),
        ClusterEvent::Report { node, watermark }
        | ClusterEvent::ReplicaReport {
            replica: node,
            watermark,
        } => label!("Hold", n = node.0, upto = watermark.0),
        ClusterEvent::ReplicaLost { replica } => label!("Lose", n = replica.0),
        ClusterEvent::ReplicaFloor {
            replica,
            floor,
            jump: true,
        }
        | ClusterEvent::Trim {
            node: replica,
            floor,
        } => label!("Jump", n = replica.0, upto = floor.0),
        ClusterEvent::FloorRaise { node, floor }
        | ClusterEvent::FloorTaught { node, floor, .. } => {
            label!("Raise", a = node.0, floor = floor.0)
        }
        ClusterEvent::Learn { node, slot, cmd }
        | ClusterEvent::ReplicaLearn {
            replica: node,
            slot,
            cmd,
            ..
        } => {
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

fn matchmakers<'a>(ids: impl IntoIterator<Item = &'a MatchmakerId>) -> Value {
    Value::set(ids.into_iter().map(|id| id.0))
}

/// The initial state of `Handover.qnt` for a walk of `flavor`, then the step of
/// that model for each event that is one.
#[must_use]
pub fn handover_labels(flavor: &Flavor, events: &[ClusterEvent]) -> Vec<Label> {
    let names = Names::new(events);
    // The ballots of the decrees, in their order.
    let votes: BTreeSet<Ballot> = events
        .iter()
        .filter_map(|event| match event {
            ClusterEvent::MmVote { ballot, .. } => Some(*ballot),
            _ => None,
        })
        .collect();
    let votes: BTreeMap<Ballot, u64> = votes.into_iter().zip(1..).collect();
    let all = flavor.matchmakers + flavor.matchmaker_spares;
    let first = Value::set(0..flavor.matchmakers);
    let start = label!("start", names = Value::set(0..all), first = first);
    let steps = events
        .iter()
        .filter_map(|event| handover_step(&names, &votes, event));
    std::iter::once(start).chain(steps).collect()
}

/// The step of a matchmaker in a handover, or between two.
fn handover_step(
    names: &Names,
    votes: &BTreeMap<Ballot, u64>,
    event: &ClusterEvent,
) -> Option<Label> {
    Some(match event {
        ClusterEvent::Register { matchmaker, ballot } => {
            label!("Register", m = matchmaker.0, b = names.ballot(*ballot))
        }
        ClusterEvent::GcAck { matchmaker, ballot } => {
            label!("Forget", m = matchmaker.0, b = names.ballot(*ballot))
        }
        ClusterEvent::MmBoot {
            matchmaker,
            set,
            floor,
            registry,
        } => label!(
            "Boot",
            m = matchmaker.0,
            gen = set.generation.0,
            members = matchmakers(set.members()),
            floor = floor_of(names, floor),
            held = held(names, registry)
        ),
        ClusterEvent::MmVote {
            matchmaker,
            generation,
            ballot,
            set,
        } => label!(
            "Vote",
            m = matchmaker.0,
            gen = *generation,
            b = votes[ballot],
            members = matchmakers(set)
        ),
        _ => return set_step(names, event),
    })
}

/// The end of a matchmaker in one set, and its start in the next one.
fn set_step(names: &Names, event: &ClusterEvent) -> Option<Label> {
    Some(match event {
        ClusterEvent::MmStop {
            matchmaker,
            generation,
        } => label!("Stop", m = matchmaker.0, gen = *generation),
        ClusterEvent::MmActivate {
            matchmaker,
            set,
            floor,
            registry,
        } => label!(
            "Serve",
            m = matchmaker.0,
            gen = set.generation.0,
            members = matchmakers(set.members()),
            floor = floor_of(names, floor),
            held = held(names, registry)
        ),
        _ => return None,
    })
}

/// The number of a floor. A matchmaker that forgot nothing has the floor 0.
fn floor_of(names: &Names, floor: &Ballot) -> u64 {
    if *floor == Ballot::zero() {
        0
    } else {
        names.ballot(*floor)
    }
}

/// The numbers of the ballots that a matchmaker holds.
fn held(names: &Names, ballots: &[Ballot]) -> Value {
    Value::set(ballots.iter().map(|b| names.ballot(*b)))
}
