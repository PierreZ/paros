//! The rules of each trace spec that the checked walks must meet (#1231
//! (traced walks reach the rules)).
//!
//! A trace spec judges only the steps a walk takes. A walk that never fills
//! a gap with a `Noop` leaves the gap-fill guard of the spec unjudged, and
//! TLC accepts it with nothing to say. So each spec names the steps that
//! some checked walk must show: a [`Rule`] is met by one walk, and
//! `tests/traces.rs` fails when no checked walk of a flavor meets a rule of
//! its spec. An empty trace meets no rule.

use std::collections::{BTreeMap, BTreeSet};

use paros_consensus::membership::{MatchmakerId, ProxyId};
use paros_consensus::{Ballot, NodeId, Slot};

use super::{ClusterEvent, Cmd, Spec};

/// A step of a trace spec that some checked walk must take.
#[derive(Clone, Copy, Debug)]
pub struct Rule {
    /// What the step is, in the words of the spec.
    pub name: &'static str,
    met: fn(&[ClusterEvent]) -> bool,
}

impl Rule {
    /// Whether the kept events of one walk take this step.
    #[must_use]
    pub fn met(&self, events: &[ClusterEvent]) -> bool {
        (self.met)(events)
    }
}

/// A rule that one kept event meets: an event that matches the pattern
/// (and its guard).
macro_rules! exists {
    ($name:literal, $pattern:pat $(if $guard:expr)?) => {
        Rule {
            name: $name,
            met: |events| events.iter().any(|e| matches!(e, $pattern $(if $guard)?)),
        }
    };
}

/// Every log spec: Phase 1 with a vote to recover, Phase 2, the learn, the
/// frontier above slot 0, the `Noop` gap fill and the record of a learn.
const LOG: &[Rule] = &[
    exists!(
        "a promise reports a vote",
        ClusterEvent::Promise { votes, .. } | ClusterEvent::Page { votes, .. }
            if !votes.is_empty()
    ),
    exists!("a leader wins with a frontier above slot 0", ClusterEvent::Win { frontier, .. } if frontier.0 > 0),
    Rule {
        name: "three ballots win in one walk",
        met: |events| {
            events
                .iter()
                .filter(|e| matches!(e, ClusterEvent::Win { .. }))
                .count()
                >= 3
        },
    },
    exists!(
        "a leader fills a gap with a Noop",
        ClusterEvent::Propose { cmd: Cmd::Noop, .. }
    ),
    exists!("an acceptor votes", ClusterEvent::Accept { .. }),
    exists!("a node learns a slot chosen", ClusterEvent::Learn { .. }),
    Rule {
        name: "a learn records a chosen value the node did not hold",
        met: |events| (0..events.len()).any(|k| records_new_value(events, k)),
    },
];

/// Whether event `k` is the `Record` of a value that its node did not hold
/// at that slot: the node's last vote there before it (an `Accept` or a
/// `Record`) is of another command, or there is none. A record that only
/// raises the ballot of a held value leaves the value that a learn reads
/// unchanged, so it is not the record a learn needs.
#[must_use]
pub fn records_new_value(events: &[ClusterEvent], k: usize) -> bool {
    let ClusterEvent::Record {
        node, slot, cmd, ..
    } = &events[k]
    else {
        return false;
    };
    let held = events[..k].iter().rev().find_map(|e| match e {
        ClusterEvent::Accept {
            acceptor,
            slot: s,
            cmd: c,
            ..
        } if acceptor == node && s == slot => Some(c),
        ClusterEvent::Record {
            node: n,
            slot: s,
            cmd: c,
            ..
        } if n == node && s == slot => Some(c),
        _ => None,
    });
    held != Some(cmd)
}

/// The log specs that keep the restarts.
/// A raise of the acceptor floor that a `Nack` taught (`TaughtFloor`).
/// Only a lagging candidate takes it, so the flavors whose walks reach it
/// (`multi-paxos`, `disk-faults-3`) ask for it beside the rules of their
/// spec, and the other flavors of the spec do not.
pub const TAUGHT: Rule = exists!(
    "a Nack teaches an acceptor floor",
    ClusterEvent::FloorTaught { .. }
);

const RESTART: Rule = exists!(
    "a node boots again from its disk",
    ClusterEvent::Restart { .. }
);

/// `ProxyLeaderTrace`: a proxy's commit, a commit of a proxy that crashed
/// before and lost its rounds, and a fan-out of a higher ballot while a
/// round of a lower one is pending (the proxy forgets that round: the
/// leader of the higher ballot recovers it).
const PROXY: &[Rule] = &[
    exists!("a proxy commits a round", ClusterEvent::Commit { .. }),
    Rule {
        name: "a proxy commits a round after a crash",
        met: |events| {
            let mut crashed = BTreeSet::new();
            events.iter().any(|e| match e {
                ClusterEvent::Crash { proxy } => {
                    crashed.insert(*proxy);
                    false
                }
                ClusterEvent::Commit { proxy, .. } => crashed.contains(proxy),
                _ => false,
            })
        },
    },
    Rule {
        name: "a proxy fans out a later ballot after an uncommitted fan-out of a lower one",
        met: |events| {
            let mut pending: BTreeSet<(ProxyId, Slot, Ballot)> = BTreeSet::new();
            events.iter().any(|e| match e {
                ClusterEvent::Fanout {
                    proxy,
                    ballot,
                    slot,
                    ..
                } => {
                    let over = pending.iter().any(|(p, _, b)| p == proxy && b < ballot);
                    pending.insert((*proxy, *slot, *ballot));
                    over
                }
                ClusterEvent::Commit {
                    proxy,
                    ballot,
                    slot,
                    ..
                } => {
                    pending.remove(&(*proxy, *slot, *ballot));
                    false
                }
                ClusterEvent::Crash { proxy } => {
                    pending.retain(|(p, _, _)| p != proxy);
                    false
                }
                _ => false,
            })
        },
    },
];

/// `MatchmakerTrace`: a reconfiguration, Phase 1 over two configurations
/// of `H_b`, and a GC request whose guard reads a learned prefix.
const MATCHMAKER: &[Rule] = &[
    Rule {
        name: "a leader selects a second configuration",
        met: |events| {
            events
                .iter()
                .filter_map(|e| match e {
                    ClusterEvent::Select { config, .. } => Some(config),
                    _ => None,
                })
                .collect::<BTreeSet<_>>()
                .len()
                >= 2
        },
    },
    exists!("a candidate prepares over two configurations", ClusterEvent::Prepare { prior, .. } if prior.len() >= 2),
    Rule {
        name: "a leader asks for GC above frontier 0",
        met: |events| {
            let mut frontier: BTreeMap<Ballot, u64> = BTreeMap::new();
            events.iter().any(|e| match e {
                ClusterEvent::Win {
                    ballot,
                    frontier: f,
                    ..
                } => {
                    frontier.insert(*ballot, f.0);
                    false
                }
                ClusterEvent::GcAsk { ballot } => frontier.get(ballot).is_some_and(|f| *f > 0),
                _ => false,
            })
        },
    },
    exists!("a matchmaker acks a GC request", ClusterEvent::GcAck { .. }),
    exists!(
        "the fence Phase 1 of a leader's move is covered",
        ClusterEvent::Cover { .. }
    ),
    Rule {
        name: "a leader asks for GC after its move",
        met: |events| {
            let mut moved: BTreeSet<Ballot> = BTreeSet::new();
            events.iter().any(|e| match e {
                ClusterEvent::Move { ballot, .. } => {
                    moved.insert(*ballot);
                    false
                }
                ClusterEvent::GcAsk { ballot } => moved.contains(ballot),
                _ => false,
            })
        },
    },
];

/// `MatchmakerGridTrace`: a win on a Phase-1 quorum of a grid that is no
/// majority of its configuration (on a `2 × 2` full grid, one acceptor of
/// each column), and a proxy's `Commit` under a configuration that a
/// reconfiguration selected.
const GRID: &[Rule] = &[
    Rule {
        name: "a proxy commits under a second configuration",
        met: |events| {
            let mut first = None;
            let mut config: BTreeMap<Ballot, &Vec<NodeId>> = BTreeMap::new();
            events.iter().any(|e| match e {
                ClusterEvent::Select { ballot, config: c } => {
                    first.get_or_insert(c);
                    config.insert(*ballot, c);
                    false
                }
                ClusterEvent::Commit { ballot, .. } => {
                    config.get(ballot).is_some_and(|c| Some(*c) != first)
                }
                _ => false,
            })
        },
    },
    Rule {
        name: "a ballot wins on half of its grid",
        met: |events| {
            let mut config: BTreeMap<Ballot, usize> = BTreeMap::new();
            let mut promised: BTreeMap<Ballot, BTreeSet<NodeId>> = BTreeMap::new();
            events.iter().any(|e| match e {
                ClusterEvent::Select { ballot, config: c } => {
                    config.insert(*ballot, c.len());
                    false
                }
                ClusterEvent::Promise {
                    acceptor, ballot, ..
                } => {
                    promised.entry(*ballot).or_default().insert(*acceptor);
                    false
                }
                ClusterEvent::Win { ballot, .. } => config.get(ballot).is_some_and(|n| {
                    // The owner promises its own ballot when it prepares.
                    let mut quorum = promised.get(ballot).cloned().unwrap_or_default();
                    quorum.insert(ballot.node);
                    2 * quorum.len() <= *n
                }),
                _ => false,
            })
        },
    },
];

/// `ReadsTrace`: the read basis of a beat, its fence, a round on a basis
/// that a later leadership passed, a read that must see a completed write,
/// and an answer whose read fence ends the round.
const READS: &[Rule] = &[
    exists!("a node learns its read basis from a beat", ClusterEvent::Basis { node, ballot, .. } if *node != ballot.node),
    exists!(
        "a read basis carries a fence",
        ClusterEvent::Basis { fence: Some(_), .. }
    ),
    Rule {
        name: "a reader opens a round on a basis that a later win passed",
        met: |events| {
            let mut won = Ballot::zero();
            events.iter().any(|e| match e {
                ClusterEvent::Win { ballot, .. } => {
                    won = won.max(*ballot);
                    false
                }
                ClusterEvent::ReadStart { ballot, .. } => *ballot < won,
                _ => false,
            })
        },
    },
    Rule {
        name: "a read after a completed write is served",
        met: |events| {
            let mut applied = false;
            let mut after = BTreeSet::new();
            events.iter().any(|e| match e {
                ClusterEvent::Applied { .. } => {
                    applied = true;
                    false
                }
                ClusterEvent::ReadStart { ctx, .. } if applied => {
                    after.insert(*ctx);
                    false
                }
                ClusterEvent::ReadServe { ctx, .. } => after.contains(ctx),
                _ => false,
            })
        },
    },
    Rule {
        name: "an answer above the read basis ends the read",
        met: |events| {
            let mut basis = BTreeMap::new();
            let mut fences = BTreeMap::new();
            events.iter().any(|e| match e {
                ClusterEvent::ReadStart { ctx, ballot, .. } => {
                    basis.insert(*ctx, *ballot);
                    false
                }
                ClusterEvent::ReadAck {
                    acceptor,
                    ctx,
                    fence: Some(fence),
                    ..
                } => {
                    fences.insert((*acceptor, *ctx), *fence);
                    false
                }
                ClusterEvent::ReadFold { acceptor, ctx, .. } => fences
                    .get(&(*acceptor, *ctx))
                    .zip(basis.get(ctx))
                    .is_some_and(|(fence, basis)| fence > basis),
                _ => false,
            })
        },
    },
];

/// The rules of the compaction floor of `truncation/`.
const TRUNCATION: &[Rule] = &[
    exists!("a node compacts its log", ClusterEvent::Compact { .. }),
    Rule {
        name: "a compaction keeps a record at or above first_seq",
        met: |events| {
            events.iter().enumerate().any(|(i, e)| {
                let ClusterEvent::Compact { floor, .. } = e else {
                    return false;
                };
                let folds = events[..i].iter().filter_map(|e| match e {
                    ClusterEvent::Fold { slot, high, first } => Some((*slot, *high, *first)),
                    _ => None,
                });
                let first = folds.clone().next_back().map_or(0, |(_, _, first)| first);
                folds
                    .into_iter()
                    .any(|(slot, high, _)| slot >= *floor && high > first)
            })
        },
    },
    exists!(
        "a node jumps to the trim point of a peer",
        ClusterEvent::Trim { .. }
    ),
    Rule {
        name: "an acceptor promises after it compacted",
        met: |events| {
            events.iter().enumerate().any(|(i, e)| {
                let ClusterEvent::Compact { node, .. } = e else {
                    return false;
                };
                events[i..].iter().any(|e| {
                    matches!(e, ClusterEvent::Promise { acceptor, .. } | ClusterEvent::Page { acceptor, .. }
                        if acceptor == node)
                })
            })
        },
    },
];

/// The rules of the read replica of `compartments/`.
const COMPARTMENTS: &[Rule] = &[
    exists!("a replica learns a slot", ClusterEvent::ReplicaLearn { .. }),
    exists!("a replica folds a slot", ClusterEvent::ReplicaApply { .. }),
    exists!("a replica boots again and folds its prefix again", ClusterEvent::ReplicaBoot { from, .. } if from.0 > 0),
    exists!(
        "a replica moves its floor",
        ClusterEvent::ReplicaFloor { .. }
    ),
    Rule {
        name: "a replica serves a read opened after a completed write",
        met: |events| {
            events.iter().enumerate().any(|(i, e)| {
                let ClusterEvent::ReadStart { ctx, .. } = e else {
                    return false;
                };
                events[..i]
                    .iter()
                    .any(|e| matches!(e, ClusterEvent::Applied { .. }))
                    && events[i..]
                        .iter()
                        .any(|e| matches!(e, ClusterEvent::ReadServe { at, ctx: c, .. } if c == ctx && at.0 >= crate::cluster::REPLICA_BASE))
            })
        },
    },
];

/// The rules of the faulty entries of CTRL of `truncation/`.
const FAULTS: &[Rule] = &[
    exists!("a boot reads a faulty record", ClusterEvent::Rot { .. }),
    exists!(
        "a boot reads a faulty learned record",
        ClusterEvent::RotLearned { .. }
    ),
    exists!("a promise reports a faulty record", ClusterEvent::Page { faulty, .. } if !faulty.is_empty()),
    exists!(
        "a promise comes in pages",
        ClusterEvent::Page { next: Some(_), .. }
    ),
    Rule {
        name: "a leader wins over a faulty report",
        met: |events| {
            let mut faulty = BTreeSet::new();
            events.iter().any(|e| match e {
                ClusterEvent::Page {
                    ballot, faulty: f, ..
                } if !f.is_empty() => {
                    faulty.insert(*ballot);
                    false
                }
                ClusterEvent::Win { ballot, .. } => faulty.contains(ballot),
                _ => false,
            })
        },
    },
];

/// The rules of `RetireTrace`.
const RETIRE: &[Rule] = &[exists!("a node retires", ClusterEvent::Retire { .. })];

/// The rules of `HandoverTrace`.
const HANDOVER: &[Rule] = &[
    exists!("a matchmaker freezes", ClusterEvent::MmStop { .. }),
    exists!("a bootstrap carries a registration", ClusterEvent::MmBoot { registry, .. } if !registry.is_empty()),
    exists!(
        "a matchmaker votes in the successor decree",
        ClusterEvent::MmVote { .. }
    ),
    exists!(
        "a matchmaker activates a later generation",
        ClusterEvent::MmActivate { .. }
    ),
    Rule {
        name: "a matchmaker registers after a handover",
        met: |events| {
            let mut active = BTreeSet::new();
            events.iter().any(|e| match e {
                ClusterEvent::MmActivate { matchmaker, .. } => {
                    active.insert(*matchmaker);
                    false
                }
                ClusterEvent::Register { matchmaker, .. } => active.contains(matchmaker),
                _ => false,
            })
        },
    },
    exists!("two handovers in one walk", ClusterEvent::MmActivate { set, .. } if set.generation.0 >= 2),
    Rule {
        name: "a matchmaker registers above a gc floor",
        // A registration at a matchmaker after its gc ack at a ballot that a
        // lower registration of the walk precedes: the floor ranks above 1,
        // so the edit "register below the floor" has a place.
        met: |events| {
            let mut lowest: Option<Ballot> = None;
            let mut floor: BTreeSet<MatchmakerId> = BTreeSet::new();
            events.iter().any(|e| match e {
                ClusterEvent::Register { matchmaker, ballot } => {
                    let above = floor.contains(matchmaker);
                    lowest = Some(lowest.map_or(*ballot, |l| l.min(*ballot)));
                    above
                }
                ClusterEvent::GcAck { matchmaker, ballot } => {
                    if lowest.is_some_and(|l| l < *ballot) {
                        floor.insert(*matchmaker);
                    }
                    false
                }
                _ => false,
            })
        },
    },
];

impl Spec {
    /// The steps of this spec that some checked walk must take.
    #[must_use]
    pub fn rules(self) -> Vec<Rule> {
        if self == Self::Handover {
            // The handover is the matchmakers' own: no log step is its.
            return HANDOVER.to_vec();
        }
        let mut rules = LOG.to_vec();
        match self {
            Self::Handover => {}
            Self::MultiPaxos => rules.push(RESTART),
            Self::ProxyLeader => rules.extend_from_slice(PROXY),
            Self::Matchmaker => {
                rules.push(RESTART);
                rules.extend_from_slice(MATCHMAKER);
            }
            Self::MatchmakerGrid => {
                rules.push(RESTART);
                rules.extend_from_slice(MATCHMAKER);
                rules.extend_from_slice(GRID);
            }
            Self::Reads => {
                rules.push(RESTART);
                rules.extend_from_slice(MATCHMAKER);
                rules.extend_from_slice(READS);
            }
            Self::Truncation => {
                rules.push(RESTART);
                rules.extend_from_slice(TRUNCATION);
            }
            Self::Compartments => {
                rules.push(RESTART);
                rules.extend_from_slice(COMPARTMENTS);
            }
            Self::Faults => {
                rules.push(RESTART);
                rules.extend_from_slice(FAULTS);
            }
            Self::Retire => {
                rules.push(RESTART);
                rules.extend_from_slice(MATCHMAKER);
                rules.extend_from_slice(RETIRE);
            }
        }
        rules
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_trace_meets_no_rule() {
        for spec in [
            Spec::MultiPaxos,
            Spec::ProxyLeader,
            Spec::Matchmaker,
            Spec::MatchmakerGrid,
            Spec::Reads,
            Spec::Truncation,
            Spec::Compartments,
            Spec::Faults,
            Spec::Retire,
            Spec::Handover,
        ] {
            assert!(spec.rules().iter().all(|rule| !rule.met(&[])), "{spec:?}");
        }
        assert!(!TAUGHT.met(&[]));
    }
}
