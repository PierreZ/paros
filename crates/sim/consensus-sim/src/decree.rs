//! Single-decree Paxos under the walk: the [`Decree`] proposer of
//! `paros-consensus` and its [`Acceptor`]s at [`DECREE_SLOT`], the flavor
//! that the matchmaker handover and `cluster init` run (TLA+ model
//! `301b57d:specs/tla/decree/`).
//!
//! Two proposers compete for one value over three acceptors, or over as many as
//! [`DecreeWalk::over`] says. Each party is a
//! [`Machine`] around the unchanged core ([`AcceptorRole`], [`ProposerRole`]),
//! and `moonpool-walk` owns the messages, the disks and the crashes: a party
//! may crash between two steps, and inside a step before its writes are on the
//! disk or before its messages leave. A proposer keeps only its round counter
//! on disk; a decree in flight dies with it. An acceptor keeps its promise and
//! its vote on disk. The oracles:
//!
//! - **One value** ([`ONE_VALUE`]): two
//!   durable quorums never choose two values, judged from the writes with
//!   the independent [`Phase2Rule`].
//! - **A decision is a decision**
//!   ([`COMMIT_BACKED`]): a value a
//!   decree reports chosen is backed by a durable quorum at its ballot.
//! - **Persist before send**
//!   ([`PERSIST_BEFORE_SEND`]):
//!   a promise or a vote leaves an acceptor only once a write that the driver
//!   syncs holds it, and the disk of an acceptor that is up holds all that its
//!   memory holds.
//!
//! The liveness claim: once the faults stop, one proposer gets a value
//! chosen.
//!
//! **A Quint model follows the walk** ([`DecreeWalk::followed`]):
//! `crates/lib/paros-consensus/models/Decree.qnt`, single-decree Paxos as its
//! paper gives it. The model takes each step of the code, with every argument
//! of the step, and after it both must have the same state: the promise and the
//! vote of each acceptor, and the ballot, the value, the refusal and the open
//! answers of each proposer. So a wrong step is red where it happens. The three
//! oracles above do not depend on the model.
//!
//! The [`Ledger`] keeps each step of the model
//! `301b57d:specs/tla/decree/Decree.tla` as a [`DecreeEvent`], and [`trace`]
//! writes them as a trace for a model to check (`crate::harness`).

use std::collections::{BTreeMap, BTreeSet};

use moonpool_machine::{
    Done, Durable, Follow, Label, Machine, Modeled, Networked, Step, Value as Shown, View, label,
    view,
};
use moonpool_walk::{Happened, Phase, Run, SimDisk, Stage, System, Weight, World, sometimes};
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

/// The coverage sites of the model that follows the walk: the kit marks one for
/// each definition of `MODEL_REACH` that a state of the model makes true.
pub mod model_reach {
    /// A proposer took the value of a vote that it was told.
    pub const ADOPTED: &str = "the model reached adopted";
    /// A refusal stopped a decree.
    pub const PREEMPTED: &str = "the model reached preempted";
    /// A proposer knows that its value is chosen.
    pub const LEARNED: &str = "the model reached learned";
    /// Two acceptors hold votes for two values, and none is chosen: the next
    /// proposer must take the value of the higher ballot. No run of
    /// [`Phase1Rule::EveryAcceptor`](super::Phase1Rule::EveryAcceptor) reaches
    /// it, and the model holds that as an invariant.
    pub const SPLIT: &str = "the model reached split";
}

/// The definitions of the model that some walk must make true.
const MODEL_REACH: [&str; 4] = ["adopted", "preempted", "learned", "split"];

/// Acceptors of the walk, `NodeId(0)..`.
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

/// The vote of an acceptor.
type Vote = Option<(Ballot, Pick)>;

/// A message of single-decree Paxos.
#[derive(Clone, Debug)]
pub enum DecreeMsg {
    /// Phase 1a, to an acceptor.
    Prepare { from: NodeId, ballot: Ballot },
    /// Phase 1b, to a proposer.
    Promise {
        from: NodeId,
        ballot: Ballot,
        vote: Option<(Ballot, Pick)>,
    },
    /// Phase 2a, to an acceptor.
    Accept {
        from: NodeId,
        ballot: Ballot,
        value: Pick,
    },
    /// Phase 2b, to a proposer.
    Accepted { from: NodeId, ballot: Ballot },
    /// A refusal of `ballot`, to its proposer.
    Nack { ballot: Ballot, promised: Ballot },
}

/// What a step of a party hands to the world.
#[derive(Clone, Debug)]
pub enum Output {
    /// A message on its way to `to`.
    Send { to: NodeId, message: DecreeMsg },
    /// A proposer tells its client that `value` is chosen at `ballot`.
    Chosen { ballot: Ballot, value: Pick },
    /// The planted bug ([`DecreeMutant`]) changed what this step did.
    Planted,
}

/// The bug of a control run, planted in the driver or the disk, never in
/// the core.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecreeMutant {
    /// No bug.
    None,
    /// The store says that it synced a promise and did not, so a crash may lose
    /// it. The oracle [`ONE_VALUE`] sees it in a rare schedule only.
    ForgetPromise,
    /// The driver sends a vote and does not sync it. Caught by
    /// [`PERSIST_BEFORE_SEND`].
    LazyVote,
    /// The driver drops the vote from the promise it sends: the proposer
    /// does not see a prior vote. A model checked against the trace refuses
    /// the first such promise.
    HideVote,
    /// The driver drops the vote from the promise it gives to the proposer:
    /// Phase 1 ignores a prior vote. Caught by [`ONE_VALUE`].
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
    /// A proposer sends its `Accept` to one acceptor, and to the others only
    /// when it sends again after the faults stop. So acceptors hold votes of
    /// different ballots, no value is chosen during the faults, and a later
    /// Phase 1 hears of more than one vote.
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
fn numbers(vote: Vote) -> (u64, u64) {
    vote.map_or((0, 0), |(ballot, pick)| (rank(ballot), pick.0))
}

/// The one message of an answer.
fn answer(to: NodeId, message: DecreeMsg) -> Vec<(u64, DecreeMsg)> {
    vec![(to.0, message)]
}

/// The messages of an output.
fn sent(output: Output) -> Vec<(u64, DecreeMsg)> {
    match output {
        Output::Send { to, message } => answer(to, message),
        Output::Chosen { .. } | Output::Planted => Vec::new(),
    }
}

/// An acceptor's disk: its promise and its vote.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AcceptorDisk {
    promised: Ballot,
    vote: Vote,
}

/// A write of an acceptor.
#[derive(Clone, Debug)]
pub struct Saved {
    write: AcceptorWrite<Pick>,
    /// Whether the driver syncs it before it sends an answer.
    synced: bool,
    /// Whether the store skips that sync ([`DecreeMutant::ForgetPromise`]).
    skipped: bool,
}

impl Durable for AcceptorDisk {
    type Write = Saved;

    fn apply(&mut self, saved: &Saved) {
        match &saved.write {
            AcceptorWrite::SetPromise(ballot) => self.promised = self.promised.max(*ballot),
            AcceptorWrite::AppendAccepted {
                slot,
                ballot,
                value,
            } => {
                assert!(*slot == DECREE_SLOT, "a decree votes at its one slot");
                self.vote = Some((*ballot, *value));
            }
        }
    }

    fn relaxed(saved: &Saved) -> bool {
        !saved.synced || saved.skipped
    }
}

/// What an acceptor of the walk is.
#[derive(Clone, Copy, Debug)]
pub struct AcceptorSetup {
    me: NodeId,
    mutant: DecreeMutant,
}

/// An acceptor of the core as a [`Machine`].
pub struct AcceptorRole {
    setup: AcceptorSetup,
    core: Acceptor<Pick>,
}

impl AcceptorRole {
    /// The promise and the vote in its memory.
    fn holds(&self) -> AcceptorDisk {
        AcceptorDisk {
            promised: self.core.promised(),
            vote: self.core.record(DECREE_SLOT).copied(),
        }
    }

    fn refusal(&self, ballot: Ballot) -> DecreeMsg {
        DecreeMsg::Nack {
            ballot,
            promised: self.core.promised(),
        }
    }
}

impl Machine for AcceptorRole {
    type Config = AcceptorSetup;
    type Input = DecreeMsg;
    type Output = Output;
    type Disk = AcceptorDisk;

    fn boot(setup: &AcceptorSetup, disk: &AcceptorDisk) -> Self {
        let records = disk
            .vote
            .map_or_default(|vote| BTreeMap::from([(DECREE_SLOT, vote)]));
        Self {
            setup: *setup,
            core: Acceptor::new(disk.promised, records, Slot(0), BTreeMap::new()),
        }
    }

    fn step(&mut self, message: DecreeMsg) -> Step<Self> {
        let me = self.setup.me;
        let mut writes: Vec<AcceptorWrite<Pick>> = Vec::new();
        let mut planted = false;
        let (to, message) = match message {
            DecreeMsg::Prepare { from, ballot } => {
                let answer = match self.core.prepare(ballot, DECREE_SLOT, &mut writes) {
                    PrepareOutcome::Promised { raised } => {
                        let held = self.holds().vote;
                        let hide = self.setup.mutant == DecreeMutant::HideVote;
                        planted = raised && hide && held.is_some();
                        DecreeMsg::Promise {
                            from: me,
                            ballot,
                            vote: held.filter(|_| !hide),
                        }
                    }
                    PrepareOutcome::Refused | PrepareOutcome::BelowFloor => self.refusal(ballot),
                };
                (from, answer)
            }
            DecreeMsg::Accept {
                from,
                ballot,
                value,
            } => {
                let answer = match self.core.admit(ballot, DECREE_SLOT) {
                    AcceptOutcome::Admitted => {
                        self.core.set_promise(ballot, &mut writes);
                        self.core
                            .record_accepted(DECREE_SLOT, ballot, value, &mut writes);
                        DecreeMsg::Accepted { from: me, ballot }
                    }
                    AcceptOutcome::Refused | AcceptOutcome::BelowFloor => self.refusal(ballot),
                };
                (from, answer)
            }
            DecreeMsg::Promise { .. } | DecreeMsg::Accepted { .. } | DecreeMsg::Nack { .. } => {
                unreachable!("the walk sends an acceptor the messages of an acceptor")
            }
        };
        let mutant = self.setup.mutant;
        let writes = writes.into_iter().map(|write| {
            let promise = matches!(write, AcceptorWrite::SetPromise(_));
            Saved {
                write,
                synced: promise || mutant != DecreeMutant::LazyVote,
                skipped: promise && mutant == DecreeMutant::ForgetPromise,
            }
        });
        Step::new()
            .persist_all(writes)
            .send(Output::Send { to, message })
            .send_all(planted.then_some(Output::Planted))
    }
}

impl Networked for AcceptorRole {
    type Message = DecreeMsg;

    fn receive(message: DecreeMsg) -> Option<DecreeMsg> {
        Some(message)
    }

    fn send(output: Output) -> Vec<(u64, DecreeMsg)> {
        sent(output)
    }
}

impl Modeled for AcceptorRole {
    fn labels(&self, done: &Done<'_, Self>) -> Vec<Label> {
        let a = self.setup.me.0;
        let label = done.outputs.iter().find_map(|output| {
            let Output::Send { to, message } = output else {
                return None;
            };
            match (message, done.input) {
                (DecreeMsg::Promise { ballot, vote, .. }, _) => {
                    let (vb, vv) = numbers(*vote);
                    let b = rank(*ballot);
                    Some(label!("Promise", a = a, b = b, vb = vb, vv = vv))
                }
                (DecreeMsg::Accepted { ballot, .. }, Some(DecreeMsg::Accept { value, .. })) => {
                    Some(label!("Vote", a = a, b = rank(*ballot), v = value.0))
                }
                (DecreeMsg::Nack { ballot, promised }, _) => {
                    let (b, n) = (rank(*ballot), rank(*promised));
                    Some(label!("Refuse", a = a, p = to.0, b = b, n = n))
                }
                _ => None,
            }
        });
        label.into_iter().collect()
    }

    fn view(&self) -> View {
        let a = self.setup.me.0;
        let AcceptorDisk { promised, vote } = self.holds();
        let (ballot, value) = numbers(vote);
        view! { prom[a] = rank(promised), vbal[a] = ballot, vval[a] = value }
    }

    fn crash(setup: &AcceptorSetup, _disk: &AcceptorDisk) -> Vec<Label> {
        vec![label!("CrashAcceptor", a = setup.me.0)]
    }
}

/// A proposer's disk: the highest round that it used.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Round(u64);

impl Durable for Round {
    type Write = Round;

    fn apply(&mut self, round: &Round) {
        *self = *round;
    }
}

/// What a proposer of the walk is.
#[derive(Clone, Debug)]
pub struct ProposerSetup {
    me: NodeId,
    acceptors: AcceptorConfig<NodeId>,
    walk: DecreeWalk,
}

/// What makes a proposer take a step.
#[derive(Clone, Debug)]
pub enum ProposerInput {
    /// Open a new ballot for this value.
    Open(Pick),
    /// Send again to the acceptors that did not answer.
    Retry,
    /// A message of an acceptor.
    Message(DecreeMsg),
}

/// A proposer of the core as a [`Machine`]: its decree and its round.
pub struct ProposerRole {
    setup: ProposerSetup,
    round: u64,
    decree: Option<Decree<NodeId, Pick>>,
    /// The highest vote that a promise reported to the decree.
    heard: Ballot,
}

impl ProposerRole {
    /// The ballot of its round.
    fn ballot(&self) -> Ballot {
        Ballot {
            round: self.round,
            node: self.setup.me,
            step: 0,
        }
    }

    /// Whether it has a decree that no refusal stopped.
    fn runs(&self) -> bool {
        self.decree
            .as_ref()
            .is_some_and(|d| d.preempted().is_none())
    }

    /// Whether it proposed a value.
    fn proposed(&self) -> bool {
        self.decree.as_ref().is_some_and(|d| d.value().is_some())
    }

    /// The message of its phase to each of `acceptors`.
    fn ask(&self, acceptors: &[NodeId]) -> Vec<Output> {
        let Some(decree) = &self.decree else {
            return Vec::new();
        };
        let (from, ballot) = (self.setup.me, decree.ballot());
        let message = match decree.value() {
            Some(value) => DecreeMsg::Accept {
                from,
                ballot,
                value: *value,
            },
            None => DecreeMsg::Prepare { from, ballot },
        };
        acceptors
            .iter()
            .map(|to| Output::Send {
                to: *to,
                message: message.clone(),
            })
            .collect()
    }

    fn open(&mut self, value: Pick) -> Step<Self> {
        let refused = self.decree.as_ref().and_then(Decree::preempted);
        self.round = self.round.max(refused.map_or(0, |b| b.round)) + 1;
        self.heard = Ballot::zero();
        let ballot = self.ballot();
        let acceptors = self.setup.acceptors.clone();
        let rule = self.setup.walk.rule;
        self.decree = Some(Decree::with_rule(ballot, acceptors, value, rule));
        Step::new()
            .persist(Round(self.round))
            .send_all(self.ask(self.setup.acceptors.members()))
    }

    fn on_promise(&mut self, from: NodeId, ballot: Ballot, vote: Vote) -> Vec<Output> {
        let Some(decree) = self.decree.as_mut().filter(|d| d.ballot() == ballot) else {
            return Vec::new();
        };
        let open = decree.value().is_none() && decree.preempted().is_none();
        let lower = open && vote.is_some_and(|(at, _)| at < self.heard);
        sometimes!(lower, reach::LOWER_LAST);
        let told = match self.setup.walk.mutant {
            DecreeMutant::IgnoreVote => None,
            // One step above the highest vote: no ballot of the walk has it.
            DecreeMutant::LastVote if lower => vote.map(|(_, pick)| {
                let step = self.heard.step + 1;
                (Ballot { step, ..self.heard }, pick)
            }),
            _ => vote,
        };
        let planted = open && told != vote;
        self.heard = self.heard.max(vote.map_or(Ballot::zero(), |(at, _)| at));
        let mut outputs = Vec::new();
        if let DecreePromise::Quorum(_) = decree.on_promise(from, told) {
            sometimes!(decree.adopted_prior_vote(), reach::ADOPTED);
            let mut to = self.setup.acceptors.members();
            if self.setup.walk.steer == DecreeSteer::LoneVotes {
                let value = decree.value().map_or(0, |pick| pick.0);
                let kept = usize::try_from(self.round + value).expect("small") % to.len();
                to = &to[kept..=kept];
            }
            outputs = self.ask(to);
        }
        outputs.extend(planted.then_some(Output::Planted));
        outputs
    }
}

impl Machine for ProposerRole {
    type Config = ProposerSetup;
    type Input = ProposerInput;
    type Output = Output;
    type Disk = Round;

    fn boot(setup: &ProposerSetup, disk: &Round) -> Self {
        Self {
            setup: setup.clone(),
            round: disk.0,
            decree: None,
            heard: Ballot::zero(),
        }
    }

    fn step(&mut self, input: ProposerInput) -> Step<Self> {
        let outputs = match input {
            ProposerInput::Open(value) => return self.open(value),
            ProposerInput::Retry => {
                let to = self.decree.as_ref().map_or_default(Decree::unanswered);
                self.ask(&to)
            }
            ProposerInput::Message(DecreeMsg::Promise { from, ballot, vote }) => {
                self.on_promise(from, ballot, vote)
            }
            ProposerInput::Message(DecreeMsg::Accepted { from, ballot }) => {
                let decree = self.decree.as_mut().filter(|d| d.ballot() == ballot);
                match decree.map(|d| d.on_accepted(from)) {
                    Some(AcceptFold::Chosen(value)) => vec![Output::Chosen { ballot, value }],
                    _ => Vec::new(),
                }
            }
            ProposerInput::Message(DecreeMsg::Nack { promised, .. }) => {
                // The core drops a refusal that is not above its ballot.
                if let Some(decree) = self.decree.as_mut() {
                    decree.on_nack(promised);
                    sometimes!(decree.preempted().is_some(), reach::PREEMPTED);
                }
                Vec::new()
            }
            ProposerInput::Message(DecreeMsg::Prepare { .. } | DecreeMsg::Accept { .. }) => {
                unreachable!("the walk sends a proposer the messages of a proposer")
            }
        };
        Step::new().send_all(outputs)
    }
}

impl Networked for ProposerRole {
    type Message = DecreeMsg;

    fn receive(message: DecreeMsg) -> Option<ProposerInput> {
        Some(ProposerInput::Message(message))
    }

    fn send(output: Output) -> Vec<(u64, DecreeMsg)> {
        sent(output)
    }
}

impl Modeled for ProposerRole {
    fn labels(&self, done: &Done<'_, Self>) -> Vec<Label> {
        let p = self.setup.me.0;
        let label = match done.input {
            None | Some(ProposerInput::Retry) => return Vec::new(),
            Some(ProposerInput::Open(value)) => {
                label!("Open", p = p, b = rank(self.ballot()), v = value.0)
            }
            Some(ProposerInput::Message(message)) => match message {
                DecreeMsg::Promise { from, ballot, vote } => {
                    let (vb, vv) = numbers(*vote);
                    let b = rank(*ballot);
                    label!("Count", p = p, a = from.0, b = b, vb = vb, vv = vv)
                }
                DecreeMsg::Accepted { from, ballot } => {
                    let told = done.outputs.iter().find_map(|output| match output {
                        Output::Chosen { value, .. } => Some(value.0),
                        Output::Send { .. } | Output::Planted => None,
                    });
                    let (b, told) = (rank(*ballot), told.unwrap_or(0));
                    label!("CountVote", p = p, a = from.0, b = b, told = told)
                }
                DecreeMsg::Nack { promised, .. } => {
                    label!("CountRefusal", p = p, n = rank(*promised))
                }
                DecreeMsg::Prepare { .. } | DecreeMsg::Accept { .. } => return Vec::new(),
            },
        };
        vec![label]
    }

    fn view(&self) -> View {
        let p = self.setup.me.0;
        let decree = self.decree.as_ref();
        let last = if self.round == 0 {
            0
        } else {
            rank(self.ballot())
        };
        view! {
            last[p] = last,
            running[p] = decree.map_or(0, |d| rank(d.ballot())),
            proposing[p] = decree.and_then(Decree::value).map_or(0, |pick| pick.0),
            refused[p] = decree.and_then(Decree::preempted).map_or(0, rank),
            waits[p] = Shown::set(decree.map_or_default(Decree::unanswered).iter().map(|a| a.0)),
        }
    }

    fn crash(setup: &ProposerSetup, _disk: &Round) -> Vec<Label> {
        vec![label!("CrashProposer", p = setup.me.0)]
    }
}

/// What the oracles remember of one run.
#[derive(Debug, Default)]
pub struct Ledger {
    /// What each acceptor synced to its disk.
    saved: BTreeMap<NodeId, AcceptorDisk>,
    /// Every durable vote: ballot -> (value, voters).
    votes: BTreeMap<Ballot, (Pick, BTreeSet<NodeId>)>,
    /// The value a durable quorum chose, and the ballot.
    chosen: Option<(Ballot, Pick)>,
    /// What each proposer reported chosen.
    reported: Vec<(NodeId, Ballot, Pick)>,
    /// The first rule that a step broke.
    broken: Option<String>,
    /// The steps of the run, for [`trace`].
    events: Vec<DecreeEvent>,
}

impl Ledger {
    /// The step broke the rule `why`.
    fn breaks(&mut self, why: String) {
        self.broken.get_or_insert(why);
    }

    /// An acceptor's step is on its disk.
    fn on_acceptor(&mut self, id: NodeId, done: &Done<'_, AcceptorRole>, rule: &Phase2Rule) {
        let before = self.saved.entry(id).or_default().clone();
        let mut saved = before.clone();
        let mut raised = false;
        for write in done.writes.iter().filter(|write| write.synced) {
            raised |= matches!(write.write, AcceptorWrite::SetPromise(_));
            saved.apply(write);
        }
        self.saved.insert(id, saved.clone());
        if saved.vote != before.vote
            && let Some((ballot, value)) = saved.vote
        {
            self.events.push(DecreeEvent::Accept {
                acceptor: id,
                ballot,
                value,
            });
            self.voted(id, ballot, value, rule);
        }
        for output in done.outputs {
            let message = match output {
                Output::Send { message, .. } => message,
                Output::Planted => {
                    self.events.push(DecreeEvent::Planted);
                    continue;
                }
                Output::Chosen { .. } => continue,
            };
            let covered = match message {
                DecreeMsg::Promise { ballot, vote, .. } => {
                    if raised {
                        self.events.push(DecreeEvent::Promise {
                            acceptor: id,
                            ballot: *ballot,
                            vote: *vote,
                        });
                    }
                    saved.promised >= *ballot
                }
                // The vote that the acceptor was asked for, with its value.
                DecreeMsg::Accepted { ballot, .. } => {
                    matches!(done.input, Some(DecreeMsg::Accept { value, .. })
                        if saved.vote == Some((*ballot, *value)))
                }
                _ => true,
            };
            if !covered {
                self.breaks(format!(
                    "{PERSIST_BEFORE_SEND}: acceptor {} sent {message:?} and synced {saved:?}",
                    id.0
                ));
            }
        }
    }

    /// Oracle: one value per decree, over the durable votes.
    fn voted(&mut self, id: NodeId, ballot: Ballot, value: Pick, rule: &Phase2Rule) {
        let entry = self
            .votes
            .entry(ballot)
            .or_insert_with(|| (value, BTreeSet::new()));
        let proposed = entry.0;
        entry.1.insert(id);
        let chosen = rule.chooses(&entry.1);
        if proposed != value {
            self.breaks(format!(
                "one ballot proposes one value: {proposed:?} and {value:?} at {ballot:?}"
            ));
        }
        if chosen {
            let known = *self.chosen.get_or_insert((ballot, value));
            if known.1 != value {
                self.breaks(format!(
                    "{ONE_VALUE}: {:?} chosen at {:?} and {value:?} at {ballot:?}",
                    known.1, known.0
                ));
            }
            sometimes!(true, reach::CHOSEN);
            sometimes!(known.0 < ballot, reach::LATE_PROPOSER);
        }
    }

    /// A proposer's step is on its disk.
    fn on_proposer(&mut self, id: NodeId, done: &Done<'_, ProposerRole>) {
        let mut proposed = None;
        for output in done.outputs {
            match (output, done.input) {
                (Output::Planted, _) => self.events.push(DecreeEvent::Planted),
                (Output::Chosen { ballot, value }, _) => {
                    let (ballot, value) = (*ballot, *value);
                    self.events.push(DecreeEvent::Chosen { ballot, value });
                    self.reported.push((id, ballot, value));
                }
                (
                    Output::Send {
                        message: DecreeMsg::Accept { ballot, value, .. },
                        ..
                    },
                    Some(ProposerInput::Message(_)),
                ) => {
                    proposed = Some(DecreeEvent::Propose {
                        ballot: *ballot,
                        value: *value,
                    });
                }
                (
                    Output::Send {
                        message: DecreeMsg::Prepare { ballot, .. },
                        ..
                    },
                    Some(ProposerInput::Open(_)),
                ) => proposed = Some(DecreeEvent::Prepare { ballot: *ballot }),
                (Output::Send { .. }, _) => {}
            }
        }
        self.events.extend(proposed);
    }

    /// Oracle: a durable quorum backs each report.
    fn backed(&self, rule: &Phase2Rule) -> Result<(), String> {
        for (who, ballot, value) in &self.reported {
            let backed = self
                .votes
                .get(ballot)
                .is_some_and(|(v, voters)| v == value && rule.chooses(voters));
            if !backed {
                return Err(format!(
                    "proposer {} reported {value:?} chosen at {ballot:?}",
                    who.0
                ));
            }
        }
        Ok(())
    }

    /// The liveness claim: the distinguished proposer reported a value.
    fn led(&self) -> Result<(), String> {
        if self.reported.iter().any(|(who, _, _)| *who == LEADER) {
            Ok(())
        } else {
            Err("the distinguished proposer reported no value chosen".into())
        }
    }
}

/// Once the faults stop, this proposer alone keeps proposing (Paxos liveness
/// needs one distinguished proposer): it must learn the value, whatever a
/// proposer reported during the chaos.
const LEADER: NodeId = NodeId(PROPOSER_BASE);

/// One run of single-decree Paxos.
pub type DecreeWorld = World<DecreeMsg, Ledger>;

/// The walks of single-decree Paxos: a Phase-1 rule, a planted bug and a steer.
#[derive(Clone, Copy, Debug)]
pub struct DecreeWalk {
    acceptors: u64,
    rule: Phase1Rule,
    mutant: DecreeMutant,
    steer: DecreeSteer,
}

impl DecreeWalk {
    /// The walks of the correct core under `rule`, over three acceptors.
    #[must_use]
    pub fn new(rule: Phase1Rule) -> Self {
        Self {
            acceptors: ACCEPTORS,
            rule,
            mutant: DecreeMutant::None,
            steer: DecreeSteer::None,
        }
    }

    /// The walks over `acceptors` acceptors.
    #[must_use]
    pub fn over(self, acceptors: u64) -> Self {
        Self { acceptors, ..self }
    }

    /// The walks with the planted bug `mutant`.
    #[must_use]
    pub fn with(self, mutant: DecreeMutant) -> Self {
        Self { mutant, ..self }
    }

    /// The walks with `steer`.
    #[must_use]
    pub fn steered(self, steer: DecreeSteer) -> Self {
        Self { steer, ..self }
    }

    /// The parties, the moves and the oracles.
    #[must_use]
    pub fn system(self) -> System<DecreeMsg, Ledger> {
        let mutant = self.mutant;
        let lone = self.steer == DecreeSteer::LoneVotes;
        let acceptors: Vec<NodeId> = (0..self.acceptors).map(NodeId).collect();
        // The oracles have their own quorum rule.
        let voted = Phase2Rule::new(&acceptors, QuorumSystem::Majority);
        let reported = voted.clone();
        System::new()
            .machines::<AcceptorRole>(0..self.acceptors, move |id| AcceptorSetup {
                me: NodeId(id),
                mutant,
            })
            .machines::<ProposerRole>(PROPOSER_BASE..PROPOSER_BASE + PROPOSERS, move |id| {
                ProposerSetup {
                    me: NodeId(id),
                    acceptors: AcceptorConfig::new(acceptors.clone(), QuorumSystem::Majority),
                    walk: self,
                }
            })
            .on("propose", Weight::chaos(10), |stage| {
                let pick = Pick(stage.rng().below(1_000) + 1);
                if let Some(id) = stage.any::<ProposerRole>() {
                    stage.input::<ProposerRole>(id, ProposerInput::Open(pick));
                }
            })
            // Once the faults stop, one proposer keeps proposing, so two never
            // duel forever.
            .on("lead", Weight::quiet(1), |stage| {
                let pick = Pick(stage.rng().below(1_000) + 1);
                let runs = stage.world().role::<ProposerRole>(LEADER.0);
                if !runs.is_some_and(ProposerRole::runs) {
                    stage.input::<ProposerRole>(LEADER.0, ProposerInput::Open(pick));
                }
            })
            .on("retry", Weight::always(20), move |stage| retry(stage, lone))
            .observe::<AcceptorRole>(move |ledger: &mut Ledger, id, done| {
                ledger.on_acceptor(NodeId(id), done, &voted);
            })
            .observe::<ProposerRole>(|ledger: &mut Ledger, id, done| {
                ledger.on_proposer(NodeId(id), done);
            })
            .always("a step keeps the rules", |world: &DecreeWorld| {
                world.ledger().broken.clone().map_or(Ok(()), Err)
            })
            .always(PERSIST_BEFORE_SEND, disks_hold_the_memory)
            .always(COMMIT_BACKED, move |world| world.ledger().backed(&reported))
            .eventually("the walk converges", |world| world.ledger().led())
    }

    /// The system with `model` beside it: `Decree.qnt`.
    #[must_use]
    pub fn followed(self, model: impl Follow + 'static) -> System<DecreeMsg, Ledger> {
        let every = self.rule == Phase1Rule::EveryAcceptor;
        self.system()
            .model(model, move |world| {
                label!(
                    "start",
                    names = Shown::set(world.ids::<AcceptorRole>()),
                    proposers = Shown::set(world.ids::<ProposerRole>()),
                    all_promise = every,
                )
            })
            .must_reach(MODEL_REACH)
    }
}

/// Every proposer sends again to the acceptors that did not answer.
fn retry(stage: &mut Stage<'_, '_, DecreeMsg, Ledger>, lone: bool) {
    let lone = lone && stage.phase() == Phase::Chaos;
    for id in stage.world().ids::<ProposerRole>() {
        let role = stage.world().role::<ProposerRole>(id);
        // The steer: no second vote of a ballot.
        if !(lone && role.is_some_and(ProposerRole::proposed)) {
            stage.input::<ProposerRole>(id, ProposerInput::Retry);
        }
    }
}

/// Oracle: the disk of each acceptor that is up holds what its memory holds.
fn disks_hold_the_memory(world: &DecreeWorld) -> Result<(), String> {
    for id in world.ids::<AcceptorRole>() {
        let role = world.role::<AcceptorRole>(id).map(AcceptorRole::holds);
        let disk = world.disk::<AcceptorRole>(id).map(SimDisk::state);
        if role.is_some() && role != disk {
            return Err(format!(
                "acceptor {id} has {role:?} in memory and {disk:?} on disk"
            ));
        }
    }
    Ok(())
}

/// The steps of a run, for [`trace`].
#[must_use]
pub fn events(run: &Run<DecreeWorld>) -> &[DecreeEvent] {
    &run.model.ledger().events
}

/// Whether the planted bug changed a step of the run: the driver did it, or a
/// crash lost a write that the store did not sync.
#[must_use]
pub fn planted(run: &Run<DecreeWorld>) -> bool {
    events(run).contains(&DecreeEvent::Planted)
        || run
            .events()
            .any(|fact| matches!(fact, Happened::LostBatches(..)))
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
        let ballot = Ballot {
            round: 1,
            node: LEADER,
            step: 0,
        };
        let vote = Some((ballot, Pick(3)));
        let mut ledger = Ledger::default();
        let majority = Phase2Rule::new(&[0, 1, 2].map(NodeId), QuorumSystem::Majority);
        for id in 0..2 {
            let setup = AcceptorSetup {
                me: NodeId(id),
                mutant: DecreeMutant::None,
            };
            let mut role = AcceptorRole::boot(&setup, &AcceptorDisk::default());
            let step = role.step(DecreeMsg::Accept {
                from: LEADER,
                ballot,
                value: Pick(3),
            });
            let done = Done {
                input: None,
                writes: step.writes(),
                outputs: &[],
            };
            ledger.on_acceptor(NodeId(id), &done, &majority);
            assert_eq!(
                ledger.chosen,
                vote.filter(|_| id == 1),
                "two votes of three"
            );
            let mut disk = AcceptorDisk::default();
            let _ = step.save(&mut disk);
            assert_eq!(disk, AcceptorRole::boot(&setup, &disk).holds());
            assert_eq!(disk.vote, vote);
        }
    }
}
