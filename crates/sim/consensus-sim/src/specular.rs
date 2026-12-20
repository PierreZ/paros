//! The walks as a Specular trace harness (`docs/specular.md`).
//!
//! [Specular](https://github.com/specular-org/Specular) writes a TLA+ model
//! of the code, a trace spec and a harness that makes the code emit NDJSON
//! traces, and validates the model against the traces. The walks of this
//! crate are that harness already: a seed is a run of the real core, the
//! walk records each step that changes a party's state, and
//! [`moonpool_tla::Trace::to_specular_ndjson`] writes the run in Specular's
//! format. `examples/specular-traces.rs` writes the files; a Specular run
//! takes the folder as its traces.
//!
//! Each [`Harness`] is one view of the walks: a [`Spec`] (the steps it
//! keeps and how it names them) over one [`Flavor`], or the decree and
//! batcher walks. A harness names the rules its traces must meet
//! ([`Spec::rules`]): a promise that reports a vote, a restart, a
//! retirement. [`Harness::traces`] searches the seeds for walks that meet
//! them, so the traces show Specular every step that the rules name.
//!
//! Each [`Control`] is a planted bug of the driver that the oracles miss on
//! some seeds; its traces are the controls of a Specular trace validation:
//! the trace spec must refuse some trace of each.

use moonpool_walk::Walk;
use paros_consensus::decree::Phase1Rule;

use crate::batcher::{self, BatchEvent, BatchModel, BatchMutant};
use crate::cluster::{Cluster, ClusterEvent, Flavor, Mutant, Rule, Spec, Steer, TAUGHT};
use crate::decree::{self, DecreeEvent, DecreeModel, DecreeMutant};
use crate::trace::Trace;

/// The seeds a harness searches for walks that meet its rules, from seed 1.
pub const SEARCH: u64 = 300;

/// The first walks of a harness that it always keeps.
pub const FIRST: u64 = 1;

/// The longest trace a harness keeps, in events.
pub const MAX_EVENTS: usize = 200;

/// The longest trace a harness keeps for a walk of 250 quiet steps (a
/// retiring or a reconfiguring walk), in events.
pub const MAX_EVENTS_LONG_CALM: usize = 400;

/// The chaos steps of a cluster walk.
pub const CHAOS: u64 = 150;

/// The seeds a control searches, from seed 1: one bound for every control,
/// so no control names a seed of its own. A control that finds no walk
/// of its bug within the bound gets a steer of the walk, never a bound of
/// its own.
pub const CONTROL_SEEDS: u64 = 80;

/// The traces a control keeps at most.
pub const CONTROL_TRACES: usize = 10;

/// One view of the walks that writes traces.
#[derive(Clone, Debug)]
pub enum Harness {
    /// Single-decree Paxos under one Phase-1 rule.
    Decree(Phase1Rule),
    /// The batcher's lanes and the unbatcher.
    Batcher,
    /// The walks of `flavor`, as the steps that `spec` keeps, with the
    /// rules `extra` beside the rules of `spec`.
    Cluster {
        /// The steps the trace keeps and how it names them.
        spec: Spec,
        /// The deployment the walks drive.
        flavor: Box<Flavor>,
        /// The rules of this flavor beside the rules of `spec`.
        extra: Vec<Rule>,
    },
}

/// One trace of a harness: the seed of its walk and its events.
#[derive(Clone, Debug)]
pub struct Recorded {
    /// The seed of the walk.
    pub seed: u64,
    /// The walk's steps, in the trace format.
    pub trace: Trace,
}

/// What [`Harness::traces`] found: the kept traces, and the rules that no
/// searched walk met.
#[derive(Clone, Debug)]
pub struct Search {
    /// The kept traces, in seed order.
    pub recorded: Vec<Recorded>,
    /// The names of the rules that no kept walk met.
    pub unmet: Vec<&'static str>,
}

impl Harness {
    /// Every harness: the decree walks under both Phase-1 rules, the
    /// batcher walks, and each flavor under each spec that names its steps.
    #[must_use]
    pub fn all() -> Vec<Self> {
        let cluster = |spec, flavor| Self::Cluster {
            spec,
            flavor: Box::new(flavor),
            extra: Vec::new(),
        };
        vec![
            Self::Decree(Phase1Rule::Quorum),
            Self::Decree(Phase1Rule::EveryAcceptor),
            Self::Batcher,
            Self::Cluster {
                spec: Spec::MultiPaxos,
                flavor: Box::new(Flavor::multi_paxos()),
                extra: vec![TAUGHT],
            },
            cluster(Spec::MultiPaxos, Flavor::grid()),
            cluster(Spec::MultiPaxos, Flavor::proxies()),
            cluster(Spec::ProxyLeader, Flavor::proxies()),
            cluster(Spec::MultiPaxos, Flavor::compartments()),
            cluster(Spec::ProxyLeader, Flavor::compartments()),
            cluster(Spec::MultiPaxos, Flavor::many_writers()),
            cluster(Spec::ProxyLeader, Flavor::many_writers()),
            cluster(Spec::Matchmaker, Flavor::matchmakers()),
            cluster(Spec::Matchmaker, Flavor::healing()),
            cluster(Spec::MatchmakerGrid, Flavor::reconfiguring()),
            cluster(Spec::Reads, Flavor::lagging_reads()),
            cluster(Spec::MultiPaxos, Flavor::compaction()),
            cluster(Spec::Truncation, Flavor::compaction()),
            cluster(Spec::Compartments, Flavor::compartments_compacting()),
            cluster(Spec::Faults, Flavor::disk_faults()),
            Self::Cluster {
                spec: Spec::Faults,
                flavor: Box::new(Flavor::disk_faults_three()),
                extra: vec![TAUGHT],
            },
            cluster(Spec::Faults, Flavor::disk_faults_proxies()),
            cluster(Spec::Retire, Flavor::retiring()),
            cluster(Spec::Handover, Flavor::handover()),
        ]
    }

    /// The name of the harness, in the names of its trace files:
    /// `decree-quorum`, `batcher`, `multi_paxos-proxies`.
    #[must_use]
    pub fn name(&self) -> String {
        match self {
            Self::Decree(Phase1Rule::Quorum) => "decree-quorum".to_owned(),
            Self::Decree(Phase1Rule::EveryAcceptor) => "decree-every".to_owned(),
            Self::Batcher => "batcher".to_owned(),
            Self::Cluster { spec, flavor, .. } => format!("{}-{}", spec.name(), flavor.name),
        }
    }

    /// Walk the seeds `1..=SEARCH` and keep the first [`FIRST`] walks and
    /// each walk that meets a rule that no kept walk met before; skip a walk
    /// longer than its bound of events. Stop once every rule is met.
    ///
    /// # Panics
    ///
    /// When an oracle fails a walk: a harness trace is a run that every
    /// oracle passed.
    #[must_use]
    pub fn traces(&self) -> Search {
        match self {
            Self::Decree(rule) => {
                let rule = *rule;
                search(
                    DECREE_RULES,
                    MAX_EVENTS,
                    |seed| {
                        decree_walk(rule, DecreeMutant::None)
                            .replay(seed)
                            .unwrap_or_else(|failure| panic!("{failure}"))
                            .events()
                            .copied()
                            .collect()
                    },
                    |events| decree::trace(rule, events),
                )
            }
            Self::Batcher => search(
                BATCHER_RULES,
                MAX_EVENTS,
                |seed| {
                    batcher_walk(BatchMutant::None)
                        .replay(seed)
                        .unwrap_or_else(|failure| panic!("{failure}"))
                        .events()
                        .cloned()
                        .collect()
                },
                |events| batcher::trace(events),
            ),
            Self::Cluster {
                spec,
                flavor,
                extra,
            } => {
                let spec = *spec;
                let mut rules = spec.rules();
                rules.extend_from_slice(extra);
                let flavor: &Flavor = flavor;
                let max = if long_calm(flavor) {
                    MAX_EVENTS_LONG_CALM
                } else {
                    MAX_EVENTS
                };
                search(
                    &rules,
                    max,
                    |seed| {
                        cluster_walk(flavor.clone(), CHAOS)
                            .replay(seed)
                            .unwrap_or_else(|failure| panic!("{failure}"))
                            .events()
                            .filter(|e| spec.keeps(e))
                            .cloned()
                            .collect()
                    },
                    |events| spec.trace(flavor, events),
                )
            }
        }
    }
}

/// A planted bug of the driver that the oracles miss on some seeds and
/// that a model must refuse: the control of a Specular trace validation
/// (`docs/specular.md`). A model that accepts every trace of a control
/// judges too little.
#[derive(Clone, Debug)]
pub enum Control {
    /// A decree walk with a planted bug.
    Decree(DecreeMutant),
    /// The batcher sends a merged lane in the reverse of push order.
    BatcherReverseLane,
    /// A cluster walk of `flavor` with `mutant`, of `chaos` chaos steps,
    /// as the steps that `spec` keeps.
    Cluster {
        /// The view of the traces.
        spec: Spec,
        /// The deployment the walks drive.
        flavor: Box<Flavor>,
        /// The planted bug.
        mutant: Mutant,
        /// The chaos steps of a walk.
        chaos: u64,
    },
}

impl Control {
    /// Every control.
    #[must_use]
    pub fn all() -> Vec<Self> {
        let mut all = vec![
            Self::Decree(DecreeMutant::HideVote),
            Self::Decree(DecreeMutant::ForgetPromise),
            Self::BatcherReverseLane,
        ];
        for (spec, flavor, mutants, chaos) in cluster_views() {
            for &mutant in mutants {
                all.push(Self::Cluster {
                    spec,
                    flavor: Box::new(flavor.clone()),
                    mutant,
                    chaos,
                });
            }
        }
        all
    }

    /// The name of the control, in the names of its trace files.
    #[must_use]
    pub fn name(&self) -> String {
        match self {
            Self::Decree(mutant) => format!("decree-{mutant:?}"),
            Self::BatcherReverseLane => "batcher-reverse_lane".to_owned(),
            Self::Cluster {
                spec,
                flavor,
                mutant,
                chaos,
            } => format!("{}-{}-{mutant:?}-{chaos}", spec.name(), flavor.name),
        }
    }

    /// The walks of seeds `1..=CONTROL_SEEDS` that every oracle passes and
    /// in which the planted bug changed a step (a `Planted` event), at most
    /// [`CONTROL_TRACES`] of them: the bug is in each, and the oracles did
    /// not see it.
    #[must_use]
    pub fn traces(&self) -> Vec<Recorded> {
        let walk = |seed: u64| -> Option<Trace> {
            match self {
                Self::Decree(mutant) => {
                    let run = decree_walk(Phase1Rule::Quorum, *mutant).replay(seed).ok()?;
                    let events: Vec<DecreeEvent> = run.events().copied().collect();
                    events
                        .iter()
                        .any(|e| matches!(e, DecreeEvent::Planted))
                        .then(|| decree::trace(Phase1Rule::Quorum, &events))
                }
                Self::BatcherReverseLane => {
                    let run = batcher_walk(BatchMutant::ReverseLane).replay(seed).ok()?;
                    run.events()
                        .any(|e| matches!(e, BatchEvent::Planted))
                        .then(|| batcher::trace(run.events()))
                }
                Self::Cluster {
                    spec,
                    flavor,
                    mutant,
                    chaos,
                } => {
                    let flavor = Flavor::clone(flavor).with(*mutant);
                    let run = cluster_walk(flavor.clone(), *chaos).replay(seed).ok()?;
                    if !run.events().any(|e| matches!(e, ClusterEvent::Planted)) {
                        return None;
                    }
                    let events: Vec<ClusterEvent> =
                        run.events().filter(|e| spec.keeps(e)).cloned().collect();
                    Some(spec.trace(&flavor, &events))
                }
            }
        };
        (1..=CONTROL_SEEDS)
            .filter_map(|seed| walk(seed).map(|trace| Recorded { seed, trace }))
            .take(CONTROL_TRACES)
            .collect()
    }
}

/// The chaos steps of a walk that plants a bug shared by many views.
const SHARED_CHAOS: u64 = 60;

/// Each cluster view with the planted bugs it must refuse, and the chaos
/// steps of its walks: the bug of each view, then the bugs that also break
/// the rules a view shares with another.
fn cluster_views() -> Vec<(Spec, Flavor, &'static [Mutant], u64)> {
    let own: [(Spec, Flavor, &'static [Mutant], u64); 10] = [
        (
            Spec::MultiPaxos,
            Flavor::multi_paxos(),
            &[Mutant::ForgetVotes, Mutant::HideVotes],
            40,
        ),
        (
            Spec::ProxyLeader,
            Flavor::proxies(),
            &[Mutant::KeepProxyRounds],
            200,
        ),
        (
            Spec::Matchmaker,
            Flavor::matchmakers(),
            &[Mutant::EarlyGc],
            40,
        ),
        (
            Spec::MatchmakerGrid,
            Flavor::reconfigured_compartments(),
            &[Mutant::EarlyGc],
            CHAOS,
        ),
        (
            Spec::Reads,
            Flavor::lagging_reads(),
            &[Mutant::BeliefFence, Mutant::HideWatermark],
            CHAOS,
        ),
        (
            Spec::Truncation,
            Flavor::compaction(),
            &[Mutant::CompactPastFold],
            CHAOS,
        ),
        (
            Spec::Compartments,
            Flavor::compartments(),
            &[Mutant::LocalRead],
            CHAOS,
        ),
        (
            Spec::Faults,
            Flavor::disk_faults_three(),
            &[Mutant::HideFaulty],
            CHAOS,
        ),
        (
            Spec::Retire,
            Flavor::retiring(),
            &[Mutant::RetireUnchecked],
            CHAOS,
        ),
        (
            Spec::Handover,
            Flavor::handover(),
            &[Mutant::ShrinkBootstrap],
            CHAOS,
        ),
    ];
    own.into_iter()
        .chain(
            shared_views()
                .into_iter()
                .map(|(spec, flavor, mutants)| (spec, flavor, mutants, SHARED_CHAOS)),
        )
        .collect()
}

/// The bugs that also break the rules a view shares with another view,
/// walked with [`SHARED_CHAOS`] chaos steps.
fn shared_views() -> [(Spec, Flavor, &'static [Mutant]); 8] {
    [
        (
            Spec::MultiPaxos,
            Flavor::multi_paxos(),
            &[Mutant::InflateNackFloor],
        ),
        (Spec::ProxyLeader, Flavor::proxies(), &[Mutant::HideVotes]),
        (
            Spec::Matchmaker,
            Flavor::matchmakers(),
            &[Mutant::HideVotes],
        ),
        (
            Spec::MatchmakerGrid,
            Flavor::reconfiguring(),
            &[Mutant::HideVotes, Mutant::ForgetVotes, Mutant::EarlyGc],
        ),
        (Spec::Truncation, Flavor::compaction(), &[Mutant::HideVotes]),
        (
            Spec::Compartments,
            Flavor::compartments_compacting(),
            &[
                Mutant::HideVotes,
                Mutant::ForgetVotes,
                Mutant::HideWatermark,
                Mutant::LocalRead,
            ],
        ),
        (Spec::Faults, Flavor::disk_faults(), &[Mutant::HideVotes]),
        (
            Spec::Retire,
            Flavor::retiring(),
            &[Mutant::HideVotes, Mutant::EarlyGc],
        ),
    ]
}

/// A rule some kept walk must meet.
trait Met<E> {
    fn name(&self) -> &'static str;
    fn met(&self, events: &[E]) -> bool;
}

impl Met<ClusterEvent> for Rule {
    fn name(&self) -> &'static str {
        self.name
    }

    fn met(&self, events: &[ClusterEvent]) -> bool {
        Rule::met(self, events)
    }
}

/// A rule of the decree or batcher walks: its name, and whether a walk
/// meets it.
struct EventRule<E: 'static>(&'static str, fn(&[E]) -> bool);

impl<E> Met<E> for EventRule<E> {
    fn name(&self) -> &'static str {
        self.0
    }

    fn met(&self, events: &[E]) -> bool {
        (self.1)(events)
    }
}

fn search<E, R: Met<E>>(
    rules: &[R],
    max_events: usize,
    walk: impl Fn(u64) -> Vec<E>,
    trace: impl Fn(&[E]) -> Trace,
) -> Search {
    let mut unmet: Vec<&R> = rules.iter().collect();
    let mut recorded = Vec::new();
    for seed in 1..=SEARCH {
        let kept = recorded.len() as u64;
        if unmet.is_empty() && kept >= FIRST {
            break;
        }
        let events = walk(seed);
        if events.len() > max_events {
            continue;
        }
        let before = unmet.len();
        unmet.retain(|rule| !rule.met(&events));
        if unmet.len() == before && kept >= FIRST {
            continue;
        }
        recorded.push(Recorded {
            seed,
            trace: trace(&events),
        });
    }
    Search {
        recorded,
        unmet: unmet.iter().map(|rule| rule.name()).collect(),
    }
}

/// Short decree walks with many crashes: a trace of a few dozen events.
fn decree_walk(rule: Phase1Rule, mutant: DecreeMutant) -> Walk<DecreeModel> {
    Walk::<DecreeModel>::new()
        .chaos_steps(150)
        .crash_weights(12, 12)
        .env_prefix(None)
        .model(move |_| DecreeModel::build(rule, mutant))
}

/// The steps some decree walk must take.
const DECREE_RULES: &[EventRule<DecreeEvent>] = &[
    EventRule("a value is chosen", |events| {
        events
            .iter()
            .any(|e| matches!(e, DecreeEvent::Chosen { .. }))
    }),
    EventRule("a promise reports a vote", |events| {
        events
            .iter()
            .any(|e| matches!(e, DecreeEvent::Promise { vote: Some(_), .. }))
    }),
];

fn batcher_walk(mutant: BatchMutant) -> Walk<BatchModel> {
    Walk::<BatchModel>::new()
        .chaos_steps(60)
        .env_prefix(None)
        .model(move |_| BatchModel::build(mutant))
}

/// The steps some batcher walk must take.
const BATCHER_RULES: &[EventRule<BatchEvent>] = &[
    EventRule("a merged batch answers a write after another", |events| {
        events.iter().any(|e| {
            let BatchEvent::Answer { token, seq, .. } = e else {
                return false;
            };
            // The write is not the first of its batch.
            events.iter().any(|f| matches!(f, BatchEvent::Flush { writes, .. } if writes.len() > 1 && writes[1..].contains(token)))
                && *seq > 0
        })
    }),
    EventRule("a write goes alone", |events| {
        events.iter().enumerate().any(|(i, e)| {
            matches!(e, BatchEvent::Flush { writes, .. } if writes.len() == 1
                && !events[..i].iter().any(|p| matches!(p, BatchEvent::Push { token } if *token == writes[0])))
        })
    }),
    EventRule("a push flushes its lane first", |events| {
        events.windows(2).any(|w| {
            matches!((&w[0], &w[1]), (BatchEvent::Flush { writes, .. }, BatchEvent::Push { token }) if !writes.contains(token))
        })
    }),
    EventRule("a batch lands twice", |events| {
        let mut ids = std::collections::BTreeSet::new();
        events
            .iter()
            .any(|e| matches!(e, BatchEvent::Land { id, .. } if !ids.insert(*id)))
    }),
    EventRule("the batcher crashes", |events| {
        events.iter().any(|e| matches!(e, BatchEvent::Crash))
    }),
    EventRule("a writer pushes a write again", |events| {
        let mut pushed = std::collections::BTreeSet::new();
        events
            .iter()
            .any(|e| matches!(e, BatchEvent::Push { token } if !pushed.insert(*token)))
    }),
];

/// A cluster walk of `flavor`: `chaos` chaos steps, then a calm long
/// enough for the moves that follow an operator's order.
///
/// A retirement and a proxy round under a new configuration each follow an
/// operator move on a calm cluster: a retirement needs a leader that stands
/// while its GC floor becomes effective and every matchmaker checks the
/// node, and a delegated round needs a leadership of the new configuration
/// that settles (250 quiet steps). A walk with controllers has 120. A
/// lagging-reader walk and any other walk with matchmakers have 40: the
/// lagging pools catch up in the calm, and a leader asks for GC only once
/// the floor point raised the acceptor floors of a Phase-2 quorum past its
/// fence, some beats into the calm.
fn cluster_walk(flavor: Flavor, chaos: u64) -> Walk<Cluster> {
    let quiet = if long_calm(&flavor) {
        250
    } else if flavor.controllers {
        120
    } else if flavor.steer == Steer::LaggingReader || flavor.matchmakers > 0 {
        40
    } else {
        10
    };
    Walk::<Cluster>::new()
        .chaos_steps(chaos)
        .quiet_steps(quiet)
        .env_prefix(None)
        .model(move |cx| Cluster::build(flavor.clone(), cx))
}

/// Whether the walks of `flavor` have 250 quiet steps.
fn long_calm(flavor: &Flavor) -> bool {
    flavor.steer == Steer::Retiring || flavor.steer == Steer::Reconfiguring
}
