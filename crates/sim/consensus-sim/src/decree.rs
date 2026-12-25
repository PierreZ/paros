//! Single-decree Paxos under the walk: the [`Decree`] proposer of
//! `paros-consensus` and its [`Acceptor`]s at [`DECREE_SLOT`], the flavor
//! that the matchmaker handover and `cluster init` run (TLA+ model
//! `301b57d:specs/tla/decree/`).
//!
//! Two proposers compete for one value over three acceptors. A proposer
//! keeps only its round counter on disk; a decree in flight dies with it.
//! An acceptor keeps its promise and its vote on disk. The oracles:
//!
//! - **One value** ([`ONE_VALUE`]): two
//!   durable quorums never choose two values, judged from the disks with
//!   the independent [`Phase2Rule`].
//! - **A decision is a decision**
//!   ([`COMMIT_BACKED`]): a value a
//!   decree reports chosen is backed by a durable quorum at its ballot.
//! - **Persist before send**
//!   ([`PERSIST_BEFORE_SEND`]):
//!   a promise or a vote leaves an acceptor only once its disk holds it.
//!
//! The liveness claim: once the faults stop, one proposer gets a value
//! chosen.
//!
//! **A Quint model follows the walk** ([`DecreeModel::beside`]):
//! `crates/lib/paros-consensus/models/Decree.qnt`, single-decree Paxos as its
//! paper gives it. The model takes each step of the code, with every argument
//! of the step, and after it both must have the same state: the promise and the
//! vote of each acceptor, on its disk and in its memory, and the ballot, the
//! value, the refusal and the open answers of each proposer. So a wrong step is
//! red where it happens. The three oracles above do not depend on the model.
//!
//! The walk records each step of the model `301b57d:specs/tla/decree/Decree.tla`
//! as a [`DecreeEvent`], and [`trace`] writes them as a trace for a
//! model to check (`crate::harness`).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::rc::Rc;

use moonpool_machine::{Follow, Label, Value as Shown, View, label, record, view};
use moonpool_walk::{Cx, Model, Phase, sometimes};
use paros_consensus::acceptor::{AcceptOutcome, Acceptor, PrepareOutcome};
use paros_consensus::contract::write::AcceptorWrite;
use paros_consensus::decree::{AcceptFold, DECREE_SLOT, Decree, DecreePromise, Phase1Rule};
use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
use paros_consensus::types::{Fingerprint, Weigh};
use paros_consensus::{Ballot, NodeId, Slot};

use crate::oracle::ledger::{COMMIT_BACKED, ONE_VALUE, PERSIST_BEFORE_SEND};
use crate::oracle::quorum::Phase2Rule;
use crate::trace::{Ranks, Trace, int, node};

/// The coverage sites of the decree walk.
pub mod reach {
    /// A value was chosen.
    pub const CHOSEN: &str = "decree: a value was chosen";
    /// Phase 1 adopted a vote that an earlier ballot left (P2c).
    pub const ADOPTED: &str = "decree: Phase 1 adopted a prior vote";
    /// A proposal was preempted by a higher promise.
    pub const PREEMPTED: &str = "decree: a proposal was preempted";
    /// A second proposer reached Phase 2 after a value was chosen, and
    /// proposed that value.
    pub const LATE_PROPOSER: &str = "decree: a later ballot proposed the chosen value again";
    /// A proposer heard of a vote after it heard of a higher one, and its
    /// Phase 1 was not done: it must keep the higher one.
    pub const LOWER_LAST: &str = "decree: Phase 1 heard a lower vote after a higher one";
}

/// The definitions of the model that the walks must make true, each with its
/// coverage site.
pub const MODEL_REACH: [(&str, &str); 4] = [
    ("adopted", model_reach::ADOPTED),
    ("preempted", model_reach::PREEMPTED),
    ("learned", model_reach::LEARNED),
    ("split", model_reach::SPLIT),
];

/// The coverage sites of the model that follows the walk.
pub mod model_reach {
    /// A proposer took the value of a vote that it was told.
    pub const ADOPTED: &str = "decree model: a proposer took a reported value";
    /// A refusal stopped a decree.
    pub const PREEMPTED: &str = "decree model: a refusal stopped a decree";
    /// A proposer knows that its value is chosen.
    pub const LEARNED: &str = "decree model: a proposer learned its value is chosen";
    /// Two acceptors hold votes for two values, and none is chosen: the next
    /// proposer must take the value of the higher ballot. No run of
    /// [`Phase1Rule::EveryAcceptor`](super::Phase1Rule::EveryAcceptor) reaches
    /// it, and the model holds that as an invariant.
    pub const SPLIT: &str = "decree model: two values have votes, none is chosen";
}

/// Oracle: the model takes each step of the code, and both have the same state.
pub const FOLLOWED: &str = "the model of the decree follows the code";

/// The model that follows the walks of a campaign: each walk starts it again.
pub type Beside = Rc<RefCell<dyn Follow>>;

/// Acceptors of the walk.
const ACCEPTORS: u64 = 3;
/// Proposers of the walk, `NodeId(PROPOSER_BASE)..`.
const PROPOSERS: u64 = 2;
const PROPOSER_BASE: u64 = 10;

/// A value a proposer wants chosen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pick(pub u64);

impl Weigh for Pick {
    fn weight(&self) -> u64 {
        8
    }
}

impl Fingerprint for Pick {
    fn fingerprint(&self) -> u64 {
        self.0
    }
}

/// A message of single-decree Paxos.
#[derive(Clone, Debug)]
pub enum DecreeMsg {
    /// Phase 1a, to an acceptor.
    Prepare {
        to: NodeId,
        from: NodeId,
        ballot: Ballot,
    },
    /// Phase 1b, to a proposer.
    Promise {
        to: NodeId,
        from: NodeId,
        ballot: Ballot,
        vote: Option<(Ballot, Pick)>,
    },
    /// Phase 2a, to an acceptor.
    Accept {
        to: NodeId,
        from: NodeId,
        ballot: Ballot,
        value: Pick,
    },
    /// Phase 2b, to a proposer.
    Accepted {
        to: NodeId,
        from: NodeId,
        ballot: Ballot,
    },
    /// A refusal, to a proposer.
    Nack { to: NodeId, promised: Ballot },
}

/// The bug of a control run, planted in the driver or the disk, never in
/// the core.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecreeMutant {
    /// No bug.
    None,
    /// A crash loses an acceptor's promise above its vote: the promise was
    /// never synced. The oracle [`ONE_VALUE`] catches it on a rare seed.
    ForgetPromise,
    /// The driver drops the vote from the promise it sends: the proposer
    /// does not see a prior vote. A model checked against the trace refuses
    /// the first such promise.
    HideVote,
    /// The driver drops the vote from the promise it gives to the proposer:
    /// Phase 1 ignores a prior vote. The oracle [`ONE_VALUE`] catches it on a
    /// rare seed.
    IgnoreVote,
    /// The driver gives a vote that came after a higher one as the highest: the
    /// proposer takes the last vote that it was told.
    LastVote,
}

/// A choice of the walk that makes a rare state likely.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecreeSteer {
    /// None.
    None,
    /// Until the faults stop, the network loses each `Accept` of a ballot but
    /// one. So acceptors hold votes of different ballots, no value is chosen,
    /// and a later Phase 1 hears of more than one vote.
    LoneVotes,
}

/// One step of `Decree.tla`, as the walk took it. A step is recorded only
/// when it changes the model's state: a re-sent message is not a step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecreeEvent {
    /// The planted bug ([`DecreeMutant`]) changed what this step did. The
    /// trace leaves it out: it marks the walks of a control of the traces that
    /// hold the bug (`crate::harness::Control`).
    Planted,
    /// A proposer opened `ballot` (`Prepare`).
    Prepare { ballot: Ballot },
    /// An acceptor raised its promise to `ballot` and sent this vote
    /// (`Promise`).
    Promise {
        acceptor: NodeId,
        ballot: Ballot,
        vote: Option<(Ballot, Pick)>,
    },
    /// The driver sent the `Accept`s of `ballot` with `value` (`Propose`).
    Propose { ballot: Ballot, value: Pick },
    /// An acceptor durably voted for `value` at `ballot` (`Accept`).
    Accept {
        acceptor: NodeId,
        ballot: Ballot,
        value: Pick,
    },
    /// A proposer reported `value` chosen at `ballot`.
    Chosen { ballot: Ballot, value: Pick },
}

/// The moves of the decree walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecreeAction {
    /// A proposer opens a new ballot.
    Propose,
    /// Every proposer re-sends to the acceptors that did not answer.
    Retry,
}

/// A party that crashes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Who {
    /// An acceptor.
    Acceptor(NodeId),
    /// A proposer.
    Proposer(NodeId),
}

/// An acceptor's disk: its promise and its vote.
#[derive(Clone, Debug, Default)]
struct AcceptorDisk {
    promised: Ballot,
    vote: Option<(Ballot, Pick)>,
}

struct AcceptorSite {
    id: NodeId,
    disk: AcceptorDisk,
    live: Option<Acceptor<Pick>>,
}

struct ProposerSite {
    id: NodeId,
    /// The highest round this proposer used: on its disk.
    round: u64,
    up: bool,
    decree: Option<Decree<NodeId, Pick>>,
    /// The highest vote that a promise reported to the decree.
    heard: Ballot,
}

/// Single-decree Paxos under walk. See the module documentation.
pub struct DecreeModel {
    config: AcceptorConfig<NodeId>,
    rule: Phase2Rule,
    phase1: Phase1Rule,
    mutant: DecreeMutant,
    steer: DecreeSteer,
    beside: Option<Beside>,
    acceptors: Vec<AcceptorSite>,
    proposers: Vec<ProposerSite>,
    /// Every durable vote: ballot -> (value, voters).
    votes: BTreeMap<Ballot, (Pick, BTreeSet<NodeId>)>,
    /// The value a durable quorum chose, and the ballot.
    chosen: Option<(Ballot, Pick)>,
    /// What each proposer's decree reported chosen.
    reported: Vec<(NodeId, Ballot, Pick)>,
}

impl Model for DecreeModel {
    type Msg = DecreeMsg;
    type Node = Who;
    type Action = DecreeAction;
    type Event = DecreeEvent;

    fn new(_cx: &mut Cx<'_, Self>) -> Self {
        Self::build(Phase1Rule::Quorum, DecreeMutant::None)
    }

    fn actions() -> &'static [DecreeAction] {
        &[DecreeAction::Propose, DecreeAction::Retry]
    }

    fn weight(action: DecreeAction, phase: Phase) -> u32 {
        match (action, phase) {
            (DecreeAction::Propose, Phase::Chaos) => 10,
            (DecreeAction::Retry, Phase::Chaos | Phase::Quiet) => 20,
            (DecreeAction::Propose, Phase::Quiet | Phase::Settle) => 1,
            (DecreeAction::Retry, Phase::Settle) => 2,
        }
    }

    fn act(&mut self, action: DecreeAction, cx: &mut Cx<'_, Self>) {
        match action {
            DecreeAction::Propose => self.propose(cx),
            DecreeAction::Retry => self.retry(cx),
        }
    }

    fn deliver(&mut self, message: DecreeMsg, cx: &mut Cx<'_, Self>) {
        match message {
            DecreeMsg::Prepare { to, from, ballot } => self.on_prepare(to, from, ballot, cx),
            DecreeMsg::Accept {
                to,
                from,
                ballot,
                value,
            } => self.on_accept(to, from, ballot, value, cx),
            DecreeMsg::Promise {
                to,
                from,
                ballot,
                vote,
            } => self.on_promise(to, from, ballot, vote, cx),
            DecreeMsg::Accepted { to, from, ballot } => self.on_accepted(to, from, ballot, cx),
            DecreeMsg::Nack { to, promised } => {
                if self.proposer(to).up {
                    self.took(&label!("CountRefusal", p = to.0, n = rank(promised)));
                }
                let site = self.proposer_mut(to);
                if let (true, Some(decree)) = (site.up, site.decree.as_mut())
                    && promised > decree.ballot()
                {
                    decree.on_nack(promised);
                    sometimes!(true, reach::PREEMPTED);
                }
            }
        }
    }

    fn nodes(&self) -> Vec<Who> {
        let mut parties: Vec<Who> = self.acceptors.iter().map(|a| Who::Acceptor(a.id)).collect();
        parties.extend(self.proposers.iter().map(|p| Who::Proposer(p.id)));
        parties
    }

    fn is_up(&self, who: &Who) -> bool {
        match *who {
            Who::Acceptor(id) => self.acceptor(id).live.is_some(),
            Who::Proposer(id) => self.proposer(id).up,
        }
    }

    fn crash(&mut self, who: &Who, cx: &mut Cx<'_, Self>) {
        let forget = self.mutant == DecreeMutant::ForgetPromise;
        match *who {
            Who::Acceptor(id) => {
                let site = self.acceptor_mut(id);
                site.live = None;
                if forget {
                    // The mutant: the promise was never synced.
                    let voted = site.disk.vote.map_or(Ballot::zero(), |(b, _)| b);
                    if site.disk.promised != voted {
                        cx.record(DecreeEvent::Planted);
                    }
                    site.disk.promised = voted;
                }
                self.took(&label!("CrashAcceptor", a = id.0));
            }
            Who::Proposer(id) => {
                let site = self.proposer_mut(id);
                site.up = false;
                site.decree = None;
                self.took(&label!("CrashProposer", p = id.0));
            }
        }
    }

    fn restart(&mut self, who: &Who, _cx: &mut Cx<'_, Self>) {
        match *who {
            Who::Acceptor(id) => {
                let site = self.acceptor_mut(id);
                if site.live.is_none() {
                    site.live = Some(boot(&site.disk));
                }
            }
            Who::Proposer(id) => self.proposer_mut(id).up = true,
        }
    }

    fn check(&mut self) {
        self.compare();
        for (who, ballot, value) in &self.reported {
            let backed = self
                .votes
                .get(ballot)
                .is_some_and(|(v, voters)| v == value && self.rule.chooses(voters));
            assert!(
                backed,
                "{COMMIT_BACKED}: proposer {} reported {value:?} chosen at {ballot:?}",
                who.0
            );
        }
    }

    fn converged(&self) -> Result<(), String> {
        // Once the faults stop, proposer 0 alone keeps proposing (Paxos
        // liveness needs one distinguished proposer): it must learn the
        // value, whatever a proposer reported during the chaos.
        let distinguished = NodeId(PROPOSER_BASE);
        if self
            .reported
            .iter()
            .any(|(who, _, _)| *who == distinguished)
        {
            Ok(())
        } else {
            Err("the distinguished proposer reported no value chosen".into())
        }
    }

    fn describe(&self) -> String {
        let mut out = format!("chosen {:?}", self.chosen);
        for site in &self.acceptors {
            let _ = write!(
                out,
                "\n  acceptor {}: up={} disk {:?}",
                site.id.0,
                site.live.is_some(),
                site.disk
            );
        }
        for site in &self.proposers {
            let _ = write!(
                out,
                "\n  proposer {}: up={} round {} decree {:?}",
                site.id.0,
                site.up,
                site.round,
                site.decree
                    .as_ref()
                    .map(|d| (d.ballot(), d.value().copied())),
            );
        }
        out
    }
}

impl ProposerSite {
    /// The ballot of its round.
    fn ballot(&self) -> Ballot {
        Ballot {
            round: self.round,
            node: self.id,
            step: 0,
        }
    }
}

/// A ballot of the walk as a number of the model, in the order of the ballots:
/// 0 for the ballot that no proposer opens. No two ballots have one number.
fn rank(ballot: Ballot) -> u64 {
    if ballot == Ballot::zero() {
        0
    } else {
        let proposers = PROPOSER_BASE..PROPOSER_BASE + PROPOSERS;
        assert!(
            ballot.round > 0 && ballot.step == 0 && proposers.contains(&ballot.node.0),
            "{ballot:?} is a ballot of a proposer of the walk"
        );
        ballot.round * PROPOSERS + (ballot.node.0 - PROPOSER_BASE)
    }
}

/// A vote as two numbers of the model: 0 and 0 for no vote.
fn numbers(vote: Option<(Ballot, Pick)>) -> (u64, u64) {
    vote.map_or((0, 0), |(ballot, pick)| (rank(ballot), pick.0))
}

/// A promise that `a` made (`Promise`), or that the proposer `p` took (`Count`).
fn promise_label(
    action: &str,
    p: Option<NodeId>,
    a: NodeId,
    ballot: Ballot,
    vote: Option<(Ballot, Pick)>,
) -> Label {
    let (vb, vv) = numbers(vote);
    let label = Label::new(action)
        .arg("a", a.0)
        .arg("b", rank(ballot))
        .arg("vb", vb)
        .arg("vv", vv);
    match p {
        Some(p) => label.arg("p", p.0),
        None => label,
    }
}

fn refusal_label(a: NodeId, p: NodeId, ballot: Ballot, promised: Ballot) -> Label {
    label!(
        "Refuse",
        a = a.0,
        p = p.0,
        b = rank(ballot),
        n = rank(promised)
    )
}

fn acceptor_view(id: NodeId, promised: Ballot, vote: Option<(Ballot, Pick)>) -> View {
    let (ballot, value) = numbers(vote);
    view! { prom[id.0] = rank(promised), vbal[id.0] = ballot, vval[id.0] = value }
}

/// An acceptor booted from its disk.
fn boot(disk: &AcceptorDisk) -> Acceptor<Pick> {
    let records = disk
        .vote
        .map_or_default(|vote| BTreeMap::from([(DECREE_SLOT, vote)]));
    Acceptor::new(disk.promised, records, Slot(0), BTreeMap::new())
}

impl DecreeModel {
    /// The walk's model under `phase1`, with the planted bug `mutant`.
    #[must_use]
    pub fn build(phase1: Phase1Rule, mutant: DecreeMutant) -> Self {
        let members: Vec<NodeId> = (0..ACCEPTORS).map(NodeId).collect();
        let config = AcceptorConfig::new(members.clone(), QuorumSystem::Majority);
        Self {
            rule: Phase2Rule::new(&members, QuorumSystem::Majority),
            config,
            phase1,
            mutant,
            steer: DecreeSteer::None,
            beside: None,
            acceptors: members
                .iter()
                .map(|id| AcceptorSite {
                    id: *id,
                    disk: AcceptorDisk::default(),
                    live: Some(boot(&AcceptorDisk::default())),
                })
                .collect(),
            proposers: (0..PROPOSERS)
                .map(|i| ProposerSite {
                    id: NodeId(PROPOSER_BASE + i),
                    round: 0,
                    up: true,
                    decree: None,
                    heard: Ballot::zero(),
                })
                .collect(),
            votes: BTreeMap::new(),
            chosen: None,
            reported: Vec::new(),
        }
    }

    /// The walk with `steer`.
    #[must_use]
    pub fn steered(mut self, steer: DecreeSteer) -> Self {
        self.steer = steer;
        self
    }

    /// The walk with the model `beside` it: `Decree.qnt`, started for this run.
    ///
    /// # Panics
    ///
    /// When the model does not start.
    #[must_use]
    pub fn beside(mut self, model: Beside) -> Self {
        let start = label!(
            "start",
            names = Shown::set(self.acceptors.iter().map(|site| site.id.0)),
            proposers = Shown::set(self.proposers.iter().map(|site| site.id.0)),
            all_promise = self.phase1 == Phase1Rule::EveryAcceptor,
        );
        let started = model.borrow_mut().start(&start);
        started.unwrap_or_else(|why| panic!("{FOLLOWED}: {why}"));
        self.beside = Some(model);
        self
    }

    /// The code took the step `label`, and so must the model.
    fn took(&self, label: &Label) {
        if let Some(model) = &self.beside {
            let followed = model.borrow_mut().follow(label);
            followed.unwrap_or_else(|why| panic!("{FOLLOWED}: {why}"));
        }
    }

    /// Oracle: the state of the code is the state of the model.
    fn compare(&self) {
        let Some(model) = &self.beside else {
            return;
        };
        let mut model = model.borrow_mut();
        for view in self.views() {
            let compared = model.compare(&view);
            compared.unwrap_or_else(|why| panic!("{FOLLOWED}: {why}"));
        }
        for (definition, site) in MODEL_REACH {
            let holds = model.holds(definition);
            sometimes!(
                holds.unwrap_or_else(|why| panic!("{FOLLOWED}: {why}")),
                site
            );
        }
    }

    /// What the model has too: each disk, the memory of each acceptor that is
    /// up, and each proposer.
    fn views(&self) -> Vec<View> {
        let mut views = Vec::new();
        for site in &self.acceptors {
            views.push(acceptor_view(site.id, site.disk.promised, site.disk.vote));
            if let Some(live) = &site.live {
                let vote = live.record(DECREE_SLOT).copied();
                views.push(acceptor_view(site.id, live.promised(), vote));
            }
        }
        for site in &self.proposers {
            let id = site.id.0;
            let last = if site.round == 0 {
                0
            } else {
                rank(site.ballot())
            };
            let decree = site.decree.as_ref();
            views.push(view! {
                last[id] = last,
                running[id] = decree.map_or(0, |d| rank(d.ballot())),
                proposing[id] = decree.and_then(Decree::value).map_or(0, |pick| pick.0),
                refused[id] = decree.and_then(Decree::preempted).map_or(0, rank),
                waits[id] = Shown::set(
                    decree.map_or_default(Decree::unanswered).iter().map(|a| a.0)
                ),
            });
        }
        views.push(view! {
            reported = Shown::set(self.reported.iter().map(|(who, ballot, value)| {
                record! { prop: who.0, bal: rank(*ballot), value: value.0 }
            })),
        });
        views
    }

    fn acceptor(&self, id: NodeId) -> &AcceptorSite {
        &self.acceptors[usize::try_from(id.0).expect("small id")]
    }

    fn acceptor_mut(&mut self, id: NodeId) -> &mut AcceptorSite {
        &mut self.acceptors[usize::try_from(id.0).expect("small id")]
    }

    fn proposer(&self, id: NodeId) -> &ProposerSite {
        &self.proposers[usize::try_from(id.0 - PROPOSER_BASE).expect("small id")]
    }

    fn proposer_mut(&mut self, id: NodeId) -> &mut ProposerSite {
        &mut self.proposers[usize::try_from(id.0 - PROPOSER_BASE).expect("small id")]
    }

    fn propose(&mut self, cx: &mut Cx<'_, Self>) {
        let settled = cx.phase() != Phase::Chaos;
        // Once the faults stop, one proposer keeps proposing, so two never
        // duel forever.
        let index = if settled {
            0
        } else {
            usize::try_from(cx.rng().below(PROPOSERS)).expect("small")
        };
        let config = self.config.clone();
        let phase1 = self.phase1;
        let value = Pick(cx.rng().below(1_000) + 1);
        let site = &mut self.proposers[index];
        if !site.up
            || (settled
                && site
                    .decree
                    .as_ref()
                    .is_some_and(|d| d.preempted().is_none()))
        {
            return;
        }
        let floor = site
            .decree
            .as_ref()
            .and_then(Decree::preempted)
            .map_or(0, |b| b.round);
        site.round = site.round.max(floor) + 1;
        let ballot = site.ballot();
        site.decree = Some(Decree::with_rule(ballot, config, value, phase1));
        site.heard = Ballot::zero();
        let from = site.id;
        cx.record(DecreeEvent::Prepare { ballot });
        self.took(&label!("Open", p = from.0, b = rank(ballot), v = value.0));
        for to in self.config.members().to_vec() {
            cx.send(DecreeMsg::Prepare { to, from, ballot });
        }
    }

    fn retry(&mut self, cx: &mut Cx<'_, Self>) {
        let lone = self.steer == DecreeSteer::LoneVotes && cx.phase() == Phase::Chaos;
        for site in &self.proposers {
            let Some(decree) = site.decree.as_ref().filter(|_| site.up) else {
                continue;
            };
            if lone && decree.value().is_some() {
                continue;
            }
            let ballot = decree.ballot();
            for to in decree.unanswered() {
                cx.send(match decree.value() {
                    Some(value) => DecreeMsg::Accept {
                        to,
                        from: site.id,
                        ballot,
                        value: *value,
                    },
                    None => DecreeMsg::Prepare {
                        to,
                        from: site.id,
                        ballot,
                    },
                });
            }
        }
    }

    fn on_prepare(&mut self, to: NodeId, from: NodeId, ballot: Ballot, cx: &mut Cx<'_, Self>) {
        let site = self.acceptor_mut(to);
        let Some(acceptor) = site.live.as_mut() else {
            return;
        };
        let mut writes: Vec<AcceptorWrite<Pick>> = Vec::new();
        let outcome = acceptor.prepare(ballot, DECREE_SLOT, &mut writes);
        let held = acceptor.record(DECREE_SLOT).copied();
        let promised = acceptor.promised();
        self.persist(to, &writes);
        let disk = &self.acceptor(to).disk;
        match outcome {
            PrepareOutcome::Promised { raised } => {
                assert!(
                    disk.promised >= ballot && disk.vote == held,
                    "{PERSIST_BEFORE_SEND}: acceptor {} promised {ballot:?} with {disk:?} on disk",
                    to.0
                );
                let hid = self.mutant == DecreeMutant::HideVote && held.is_some();
                let vote = if self.mutant == DecreeMutant::HideVote {
                    None
                } else {
                    held
                };
                if raised {
                    if hid {
                        cx.record(DecreeEvent::Planted);
                    }
                    cx.record(DecreeEvent::Promise {
                        acceptor: to,
                        ballot,
                        vote,
                    });
                }
                self.took(&promise_label("Promise", None, to, ballot, vote));
                cx.send(DecreeMsg::Promise {
                    to: from,
                    from: to,
                    ballot,
                    vote,
                });
            }
            PrepareOutcome::Refused | PrepareOutcome::BelowFloor => {
                self.took(&refusal_label(to, from, ballot, promised));
                cx.send(DecreeMsg::Nack { to: from, promised });
            }
        }
    }

    fn on_accept(
        &mut self,
        to: NodeId,
        from: NodeId,
        ballot: Ballot,
        value: Pick,
        cx: &mut Cx<'_, Self>,
    ) {
        let site = self.acceptor_mut(to);
        let Some(acceptor) = site.live.as_mut() else {
            return;
        };
        let mut writes: Vec<AcceptorWrite<Pick>> = Vec::new();
        match acceptor.admit(ballot, DECREE_SLOT) {
            AcceptOutcome::Admitted => {
                let fresh = acceptor.record(DECREE_SLOT).copied() != Some((ballot, value));
                acceptor.set_promise(ballot, &mut writes);
                acceptor.record_accepted(DECREE_SLOT, ballot, value, &mut writes);
                self.persist(to, &writes);
                let disk = &self.acceptor(to).disk;
                assert!(
                    disk.vote == Some((ballot, value)),
                    "{PERSIST_BEFORE_SEND}: acceptor {} voted {value:?} at {ballot:?} with {disk:?} on disk",
                    to.0
                );
                if fresh {
                    cx.record(DecreeEvent::Accept {
                        acceptor: to,
                        ballot,
                        value,
                    });
                }
                self.took(&label!("Vote", a = to.0, b = rank(ballot), v = value.0));
                cx.send(DecreeMsg::Accepted {
                    to: from,
                    from: to,
                    ballot,
                });
            }
            AcceptOutcome::Refused | AcceptOutcome::BelowFloor => {
                let promised = acceptor.promised();
                self.took(&refusal_label(to, from, ballot, promised));
                cx.send(DecreeMsg::Nack { to: from, promised });
            }
        }
    }

    /// The disk takes `writes`, and the oracle sees each vote.
    fn persist(&mut self, id: NodeId, writes: &[AcceptorWrite<Pick>]) {
        for write in writes {
            let disk = &mut self.acceptor_mut(id).disk;
            match write {
                AcceptorWrite::SetPromise(ballot) => disk.promised = disk.promised.max(*ballot),
                AcceptorWrite::AppendAccepted {
                    slot,
                    ballot,
                    value,
                } => {
                    assert!(*slot == DECREE_SLOT, "a decree votes at its one slot");
                    disk.vote = Some((*ballot, *value));
                    self.voted(id, *ballot, *value);
                }
            }
        }
    }

    /// Oracle: one value per decree, over the durable votes.
    fn voted(&mut self, id: NodeId, ballot: Ballot, value: Pick) {
        let entry = self
            .votes
            .entry(ballot)
            .or_insert_with(|| (value, BTreeSet::new()));
        assert!(entry.0 == value, "one ballot proposes one value");
        entry.1.insert(id);
        if self.rule.chooses(&entry.1) {
            let known = *self.chosen.get_or_insert((ballot, value));
            assert!(
                known.1 == value,
                "{ONE_VALUE}: {:?} chosen at {:?} and {value:?} at {ballot:?}",
                known.1,
                known.0
            );
            sometimes!(true, reach::CHOSEN);
            sometimes!(known.0 < ballot, reach::LATE_PROPOSER);
        }
    }

    fn on_promise(
        &mut self,
        to: NodeId,
        from: NodeId,
        ballot: Ballot,
        vote: Option<(Ballot, Pick)>,
        cx: &mut Cx<'_, Self>,
    ) {
        if self.proposer(to).up {
            self.took(&promise_label("Count", Some(to), from, ballot, vote));
        }
        let mutant = self.mutant;
        let steer = self.steer;
        let site = self.proposer_mut(to);
        let Some(decree) = site
            .decree
            .as_mut()
            .filter(|d| site.up && d.ballot() == ballot)
        else {
            return;
        };
        let open = decree.value().is_none() && decree.preempted().is_none();
        let lower = open && vote.is_some_and(|(at, _)| at < site.heard);
        sometimes!(lower, reach::LOWER_LAST);
        let told = match mutant {
            DecreeMutant::IgnoreVote => None,
            // One step above the highest vote: no ballot of the walk has it.
            DecreeMutant::LastVote if lower => vote.map(|(_, pick)| {
                let step = site.heard.step + 1;
                (Ballot { step, ..site.heard }, pick)
            }),
            _ => vote,
        };
        if open && told != vote {
            cx.record(DecreeEvent::Planted);
        }
        site.heard = site.heard.max(vote.map_or(Ballot::zero(), |(at, _)| at));
        if let DecreePromise::Quorum(value) = decree.on_promise(from, told) {
            sometimes!(decree.adopted_prior_vote(), reach::ADOPTED);
            cx.record(DecreeEvent::Propose { ballot, value });
            let mut members = decree.acceptors().members().to_vec();
            if steer == DecreeSteer::LoneVotes && cx.phase() == Phase::Chaos {
                let kept = cx
                    .rng()
                    .index(members.len())
                    .expect("a decree has acceptors");
                members = vec![members[kept]];
            }
            for acceptor in members {
                cx.send(DecreeMsg::Accept {
                    to: acceptor,
                    from: to,
                    ballot,
                    value,
                });
            }
        }
    }

    fn on_accepted(&mut self, to: NodeId, from: NodeId, ballot: Ballot, cx: &mut Cx<'_, Self>) {
        if self.proposer(to).up {
            self.took(&label!("CountVote", p = to.0, a = from.0, b = rank(ballot)));
        }
        let site = self.proposer_mut(to);
        let Some(decree) = site
            .decree
            .as_mut()
            .filter(|d| site.up && d.ballot() == ballot)
        else {
            return;
        };
        if let AcceptFold::Chosen(value) = decree.on_accepted(from) {
            cx.record(DecreeEvent::Chosen { ballot, value });
            self.reported.push((to, ballot, value));
        }
    }
}

/// The name of a value in a trace: `"v<n>"`.
fn value(pick: Pick) -> moonpool_tla::Value {
    moonpool_tla::Value::Str(format!("v{}", pick.0))
}

/// The events of one walk under `phase1` as a trace of
/// `301b57d:specs/tla/decree/DecreeTrace.tla`.
#[must_use]
pub fn trace<'a>(phase1: Phase1Rule, events: impl IntoIterator<Item = &'a DecreeEvent>) -> Trace {
    let events: Vec<DecreeEvent> = events.into_iter().copied().collect();
    let ranks = Ranks::new(events.iter().filter_map(|event| match *event {
        DecreeEvent::Prepare { ballot } => Some(ballot),
        _ => None,
    }));
    let mut values = std::collections::BTreeSet::new();
    let mut trace = Trace::new();
    for event in events {
        match event {
            DecreeEvent::Planted => {}
            DecreeEvent::Prepare { ballot } => trace.event("prepare", [("bal", ranks.of(ballot))]),
            DecreeEvent::Promise {
                acceptor,
                ballot,
                vote,
            } => {
                let (ballot_of_vote, value_of_vote) =
                    vote.map_or((int(0), "none".into()), |(at, pick)| {
                        values.insert(pick.0);
                        (ranks.of(at), value(pick))
                    });
                trace.event(
                    "promise",
                    [
                        ("acc", node(acceptor)),
                        ("bal", ranks.of(ballot)),
                        ("vbal", ballot_of_vote),
                        ("vval", value_of_vote),
                    ],
                );
            }
            DecreeEvent::Propose {
                ballot,
                value: pick,
            }
            | DecreeEvent::Chosen {
                ballot,
                value: pick,
            } => {
                values.insert(pick.0);
                let name = if matches!(event, DecreeEvent::Propose { .. }) {
                    "propose"
                } else {
                    "chosen"
                };
                trace.event(name, [("bal", ranks.of(ballot)), ("val", value(pick))]);
            }
            DecreeEvent::Accept {
                acceptor,
                ballot,
                value: pick,
            } => {
                values.insert(pick.0);
                trace.event(
                    "accept",
                    [
                        ("acc", node(acceptor)),
                        ("bal", ranks.of(ballot)),
                        ("val", value(pick)),
                    ],
                );
            }
        }
    }
    trace.define(
        "TraceAcceptors",
        moonpool_tla::Value::Set((0..ACCEPTORS).map(|id| node(NodeId(id))).collect()),
    );
    trace.define(
        "TraceValues",
        moonpool_tla::Value::Set(values.into_iter().map(|v| value(Pick(v))).collect()),
    );
    trace.define("TraceNB", ranks.count());
    trace.define(
        "TracePhase1",
        match phase1 {
            Phase1Rule::Quorum => "quorum",
            Phase1Rule::EveryAcceptor => "every",
        }
        .into(),
    );
    trace
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pick_fingerprints_as_itself() {
        assert_eq!(Pick(7).fingerprint(), 7);
    }

    #[test]
    fn a_fresh_acceptor_promises_and_votes_once_durable() {
        let mut model = DecreeModel::build(Phase1Rule::Quorum, DecreeMutant::None);
        let ballot = Ballot {
            round: 1,
            node: NodeId(PROPOSER_BASE),
            step: 0,
        };
        model.persist(
            NodeId(0),
            &[
                AcceptorWrite::SetPromise(ballot),
                AcceptorWrite::AppendAccepted {
                    slot: DECREE_SLOT,
                    ballot,
                    value: Pick(3),
                },
            ],
        );
        assert_eq!(model.acceptor(NodeId(0)).disk.vote, Some((ballot, Pick(3))));
        assert!(model.chosen.is_none(), "one vote of three");
        model.voted(NodeId(1), ballot, Pick(3));
        assert_eq!(model.chosen, Some((ballot, Pick(3))));
    }
}
