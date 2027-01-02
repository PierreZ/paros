//! The loop of a journal controller: the rules of `paros-controller` over
//! the feedback of the tasks of one journal, and the handover of the
//! matchmaker set, which the controller owns ([`handover`]).
//!
//! At each beat the controller ages its view, asks every node and every
//! matchmaker of the journal for its feedback ([`Packet::AskFeedback`]),
//! and evaluates the rules once. Between two beats it keeps each feedback
//! that arrives ([`Packet::Feedback`]), and answers a task that hears no
//! node with the newest feedback of the matchmakers. An order of the rules becomes the
//! call that an operator makes: a reconfiguration to the leader, a
//! retirement or a step down to the node. A reconfiguration leaves only
//! once all but the failures that its target tolerates answered an ask
//! sent after the controller booked it, a Phase-1 quorum among them
//! (`Controller::configure`), and only while no
//! later fence passed it. The orders of the matchmaker rule
//! are acts of the controller itself: it runs a handover, or tells a
//! matchmaker or a node the set in force. The answer to an order shows only in the next
//! feedback, with one exception: a reconfiguration refused because the
//! matchmakers hold a node of it retired ([`ChangeRefusal::Retired`]). The
//! rules pick the first spare, so without that answer the controller would
//! send the same refused order at every beat, for ever. The controller
//! persists nothing: a controller that restarts knows nothing and holds
//! until feedback arrives, and two controllers at one time are safe
//! (`paros_controller`, "Two controllers at the same time are safe"; two
//! owners of the matchmaker set run one decree). Each run of a controller draws the id of its first call
//! ([`first_call`]): an answer to an order of an earlier run at the same
//! address can still arrive, and it must not match an order of this run.

mod handover;
#[cfg(test)]
mod owners;
mod silence;

use silence::Silence;
pub use silence::Silent;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use paros_consensus::contract::write::Bound;
use paros_consensus::matchmaker::{FromMatchmaker, MatchmakerReconfigurer};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet,
};
use paros_consensus::{Ballot, NodeId};
use paros_controller::{
    Decision, HoldReason, Learner, Order, Policy, Spares, View, evaluate, matchmakers_in_force,
};
use paros_metrics::Metrics;

use crate::config::{Address, AddressBook, JournalConfig, Role};
use crate::numbers::Holding;
use crate::ports::{Clock, Network, Random};
use crate::race::{First, first};
use crate::shard;
use crate::task::{TaskError, learn_matchmaker_sets, next_beat_after};
use crate::wire::{ChangeRefusal, ClientAnswer, ClientCall, Feedback, Packet};

/// Who sees what a controller decides ([`run_controller`]). It changes nothing.
pub struct Observer<M, D> {
    /// What the rules wait for goes to
    /// [`numbers::HOLDING`](crate::numbers::HOLDING).
    pub metrics: M,
    /// Gets the decision of each beat, and the tasks whose machine is dead
    /// ([`Network::is_dead`], [`Tunables::replica_silence`]). The rules do nothing
    /// for these: the program may start each one on another machine, and say so with
    /// [`JournalConfig::move_task`].
    ///
    /// [`Tunables::replica_silence`]: crate::config::Tunables::replica_silence
    pub decided: D,
}

impl<M: Metrics> Observer<M, fn(&Decision, &Silent)> {
    /// One that only records `metrics`.
    pub fn of(metrics: M) -> Self {
        Self {
            metrics,
            decided: |_, _| {},
        }
    }
}

/// Runs the journal controller `id` of the journal of `config`, at its
/// address in [`JournalConfig::controllers`], with the thresholds of
/// `policy`, until its network fails. `random` draws the id of its first
/// call (`first_call` in this module) and the run id of its handovers.
///
/// The controller offers as spares the nodes of the journal that no
/// configuration in force names (their machine holds no member,
/// `Controller::member_hosts`; before any fresh report, the nodes outside
/// the first configuration, [`JournalConfig::spares`]), that no
/// matchmaker holds retired or checked for a retirement, and that no
/// reconfiguration onto it was refused as retired. A node that left is a
/// spare again, whether it voted or not: its store keeps its promises and
/// its votes, and the papers reuse an acceptor across configurations
/// (departure M3 of `docs/design/paper-departures.md`). So the rules retire
/// no node that left: rule 6 of `paros_controller::rules` never retires a
/// spare that the controller offers, or one that waits until its machine holds
/// no member. The exception is a node that the program wants out
/// ([`JournalConfig::leave_node`]): rule 15 replaces it, and rule 6 retires it. A belief below the ballot of a fresh leader and a node's
/// registration fence do not keep a node out for good: a campaign that lost
/// can register a target and leave it in the belief of its candidate, and
/// the node is a spare again once a leader above that campaign reports
/// (#1718 (a spare stays a spare)). Only a
/// matchmaker that holds a node retired keeps it out for good, since it
/// refuses each registration that names it: the controller remembers that
/// node, and rule 6 finishes its retirement. When the matchmakers hold a
/// node of an order retired, the leader
/// refuses the order as retired, and the controller offers the next spare.
/// That costs a lost order at most, never safety (the module doc of
/// `paros_controller::rules`). The rules take a spare only once it answers,
/// so a node that never answers is never a spare. The controller offers
/// its spares to the node pool of a simulation ([`shard::node_pool`]), so
/// that the fault engine keeps a spare for each lost member. A node whose
/// store is lost never runs under its id again ([`super::run_node`]): it answers that
/// it is lost ([`super::run_lost`]), the controller never offers it,
/// and the rules replace it before any member that may only restart.
///
/// `observer` gets what its rules decide, at each beat.
///
/// # Errors
///
/// The network of the controller stopped ([`TaskError::Network`]), or the
/// journal has no controller `id` ([`TaskError::NotInJournal`]).
///
/// # Panics
///
/// When a tunable is below its floor
/// ([`Tunables::assert_valid`](crate::config::Tunables::assert_valid)), or
/// when `policy.silent_windows` is zero.
pub async fn run_controller<N, C, R, M, D>(
    config: &JournalConfig,
    id: NodeId,
    network: N,
    clock: C,
    random: R,
    policy: Policy,
    observer: Observer<M, D>,
) -> Result<(), TaskError>
where
    N: Network,
    C: Clock,
    R: Random,
    M: Metrics + Clone,
    D: Fn(&Decision, &Silent),
{
    let Some(me) = config.controllers.get(&id).cloned() else {
        return Err(TaskError::NotInJournal(Role::Controller(id)));
    };
    config.tunables.assert_valid();
    assert!(
        policy.silent_windows > 0,
        "a member is silent for one window at least"
    );
    let beat = config.tunables.controller_tick;
    let mut controller = Controller::new(config, id, me, network, &random, policy);
    let mut holding = Holding::new(observer.metrics);
    let mut decides = |(decision, silent): (Decision, Silent)| {
        holding.set(decision.kind());
        (observer.decided)(&decision, &silent);
    };
    let mut next_beat = clock.now();
    loop {
        let wait = next_beat.saturating_sub(clock.now());
        // A due beat goes first: `first` polls the network before the clock,
        // so steady feedback would otherwise starve the beats.
        if wait.is_zero() {
            decides(controller.beat(&random).await);
            next_beat = next_beat_after(next_beat, beat, clock.now());
            continue;
        }
        match first(controller.network.receive(), clock.sleep(wait)).await {
            First::Left(packet) => {
                controller.take(packet.map_err(TaskError::Network)?).await;
            }
            First::Right(()) => {
                decides(controller.beat(&random).await);
                next_beat = next_beat_after(next_beat, beat, clock.now());
            }
        }
    }
}

/// The ids that a run of a controller draws its first call id from. The
/// calls of a run count up from it, and the upper half of the ids stays
/// free for them.
const FIRST_CALLS: u64 = u64::MAX / 2;

/// The id of the first call of a run of a controller, drawn from
/// [`FIRST_CALLS`]. A run that restarts at the same address keeps nothing,
/// so an answer to an order of the earlier run can reach it. A refusal as
/// retired of that order would then drop a spare of a newer order, and a
/// journal with one fresh spare left would never heal. Two runs draw the
/// same id with odds of one in [`FIRST_CALLS`] for each late answer.
fn first_call(random: &impl Random) -> u64 {
    random.between(0, FIRST_CALLS)
}

/// A controller, its view and its handover.
struct Controller<'a, N> {
    config: &'a JournalConfig,
    /// Where each node is: the nodes of `config`, each node that announced
    /// itself or that the program added ([`JournalConfig::add_task`]), and each node that a configuration in a feedback names with
    /// its address (#1869 (pool refills)). The controller asks each of them
    /// for feedback, and may move the journal onto any of them.
    addresses: AddressBook,
    /// The id of this controller: the sender of its handover requests.
    id: NodeId,
    me: Address,
    network: N,
    /// The thresholds of the rules.
    policy: Policy,
    view: View,
    /// Every node that a matchmaker reported it holds retired.
    held_retired: BTreeSet<NodeId>,
    /// The spares of each reconfiguration that the leader refused because
    /// the matchmakers hold one of them retired. The refusal does not name
    /// the retired one ([`Controller::refused_spares`]).
    refused: BTreeSet<Vec<NodeId>>,
    /// The nodes whose last feedback said, from outside the configuration that
    /// they believe, that their store is whole ([`Feedback::Node`]): only such
    /// a node is a spare.
    whole: BTreeSet<NodeId>,
    /// The id of the last reconfiguration call and the spares that it adds.
    /// An answer to an older call is late: the rules sent a newer order.
    last_order: Option<(u64, Vec<NodeId>)>,
    /// The id of the last adoption call, with the registration it names
    /// and its members: the answer of the node ends its booking, whatever
    /// it says (rule 1b).
    adopting: Option<(u64, Ballot, Vec<NodeId>)>,
    /// The targets of the adoptions in flight, by the ballot of the
    /// registration and the members. An adoption books no shard: it starts
    /// no move, and it names a configuration that the matchmakers keep
    /// registered, which the Phase 1 of every campaign must already reach
    /// a quorum of, so it asks the fault engine for nothing that the
    /// elections do not need. Its
    /// ballot is that of an old registration, not of a leader, so a
    /// leader fence read above it ends neither its proof nor its call
    /// ([`Self::pass_leader_fence`]); the answer of the node ends it, and
    /// so does a fresh leader that no fresh node is above, which replaces
    /// every campaign configuration. While a fresh node stays above every
    /// fresh leader, only the node's answer ends it, and a later adoption
    /// of the same target reuses its proof (`called`). Nothing waits on
    /// it: the next call replaces `adopting`.
    adoptions: BTreeSet<(Ballot, Vec<NodeId>)>,
    /// The latest fence that this controller booked from its view
    /// ([`shard::Bookings`]). A leader bound to a later configuration ends
    /// the bookings below it: a started move moves the fence, and its
    /// leader declared it.
    bookings: shard::Bookings,
    /// The id of the next call that carries an order, from
    /// [`first_call`] up.
    next_call: u64,
    /// The number of the last ask for feedback, from [`first_call`] up as
    /// the call ids: an answer names its ask.
    asked: u64,
    /// The first ask number of this run: an answer below it is to an ask of
    /// an earlier run at the same address.
    first_ask: u64,
    /// The newest ask that each sender answered: the view keeps the
    /// feedback of a sender in the order of the asks ([`Self::in_order`]).
    answered: BTreeMap<Sender, u64>,
    /// The tasks whose machine is dead.
    silence: Silence,
    /// The move that the rules order since the last beat: only this move
    /// may leave ([`Self::send_proven`]).
    ordered: Option<Move>,
    /// The fence and the target of each move booked and not called yet,
    /// until a later fence passes it, and the ask sent after its booking:
    /// the answers to that ask and the later ones prove that the target
    /// runs ([`Self::configure`]).
    booked: BTreeMap<(Ballot, Vec<NodeId>), u64>,
    /// The fence and the target of each move whose call left, with the
    /// members that proved it, until a later fence passes it: an order of
    /// it again goes at once.
    called: BTreeMap<(Ballot, Vec<NodeId>), BTreeSet<NodeId>>,
    /// The handover of the matchmaker set that this controller runs, if
    /// any ([`handover`]).
    handover: MatchmakerReconfigurer,
    /// The beats before the next re-send of the handover.
    resend_in: u64,
    /// The rounds of the decree that this controller lost to another one
    /// since the matchmakers reported a newer set
    /// ([`handover::wait_after_lost_rounds`]).
    lost_rounds: u32,
    /// A round was lost since the last beat: the next beat draws the wait.
    lost_round: bool,
    /// The chosen set that this controller met as the successor of the
    /// set it stopped, while a member of it does not serve it: the
    /// controller tells its members again on each re-send of the beat
    /// ([`handover`]).
    superseded: Option<paros_consensus::membership::MatchmakerSet>,
    /// The matchmakers that this controller sent a `Chosen` request to after
    /// a refused stop, since the handover started or last re-sent
    /// ([`handover`]): a member of the stopped set that missed that set, or a
    /// member of a later set that another member serves. A member that holds
    /// no bootstrap refuses each `Chosen` again, so the controller sends it
    /// at most one for each re-send.
    told: BTreeSet<MatchmakerId>,
    /// The matchmakers whose answer the handover counted since it started, other
    /// than a refusal ([`handover`]): they hold the set that it replaces, whatever an
    /// older feedback of theirs says.
    counted: BTreeSet<MatchmakerId>,
    /// The operator's handover call that runs and is not answered yet: the
    /// address to answer, the call id and the generation it names
    /// ([`handover`]).
    answering: Option<(Address, u64, MatchmakerGeneration)>,
    /// Whether a member of the old set reported a decree vote in a promise
    /// of the handover that runs: an earlier owner may have chosen a
    /// successor, so the operator's call is answered `Stale` ([`handover`]).
    saw_vote: bool,
    /// The latest matchmaker generation of the view when [`Self::lost_rounds`] started
    /// again.
    rounds_generation: Option<MatchmakerGeneration>,
    /// The chosen set that this controller last declared to a simulation,
    /// the members it named, and whether it declared the set before it too.
    declared: Option<(MatchmakerGeneration, Vec<MatchmakerId>, bool)>,
    /// The generation whose handovers this run booked, while that booking
    /// stands ([`shard::OwnerBooking`]).
    target_booked: Option<MatchmakerGeneration>,
    /// The beats since this run last drove a handover or published a set
    /// it met: only a feedback younger than that tells that a set never
    /// stopped after this run's handover.
    idle_beats: u64,
    /// The chosen set whose pool this run declared last, and its size.
    pool_declared: Option<(MatchmakerGeneration, usize)>,
    /// The generation below which this run ended the target bookings of
    /// every controller: a majority of a later set serves it.
    bookings_passed: MatchmakerGeneration,
    /// The set that serves for which this run last ended its own target
    /// booking while it drove no handover.
    own_ended: Option<MatchmakerGeneration>,
    /// Each matchmaker generation that a feedback reported, and whether
    /// its set shard ended since a feedback last reported it
    /// ([`Self::end_passed_bookings`]).
    reported: BTreeMap<MatchmakerGeneration, bool>,
    /// The operator calls that this run answered, newest last, at most
    /// [`TAKEN_CALLS`]. The network delivers a packet at most once
    /// and a handle never reuses a call id, so this is defence in depth: a
    /// repeated handover call must not get a second answer (a refusal that reaches
    /// the handle first would say that nothing changed while a handover
    /// runs).
    taken: VecDeque<(Address, u64)>,
}

/// How many operator calls a controller remembers ([`Controller::taken`]).
/// An operator sends one call at a time and waits for its answer, so a
/// repeat comes within a few calls of the first copy.
const TAKEN_CALLS: usize = 64;

impl<'a, N: Network> Controller<'a, N> {
    /// A controller that knows nothing. The reconfigurer keeps nothing on
    /// disk: each run draws a new run id, which its decree ballots carry
    /// (#1766 (matchmaker failure: one owner), rule 4).
    fn new(
        config: &'a JournalConfig,
        id: NodeId,
        me: Address,
        network: N,
        random: &impl Random,
        policy: Policy,
    ) -> Self {
        let next_call = first_call(random);
        let first_ask = first_call(random);
        Controller {
            config,
            addresses: AddressBook::new(config),
            id,
            me,
            network,
            policy,
            view: View::new(),
            held_retired: BTreeSet::new(),
            refused: BTreeSet::new(),
            whole: BTreeSet::new(),
            last_order: None,
            adopting: None,
            adoptions: BTreeSet::new(),
            bookings: shard::Bookings::default(),
            next_call,
            asked: first_ask,
            first_ask,
            answered: BTreeMap::new(),
            silence: Silence::default(),
            ordered: None,
            booked: BTreeMap::new(),
            called: BTreeMap::new(),
            // The bootstrap goes in the pages that the matchmakers of the
            // journal use for their own answers.
            handover: MatchmakerReconfigurer::new(id, random.between(1, u64::MAX))
                .with_registry_page(config.core_limits().registry_page),
            resend_in: 0,
            lost_rounds: 0,
            lost_round: false,
            superseded: None,
            told: BTreeSet::new(),
            counted: BTreeSet::new(),
            answering: None,
            saw_vote: false,
            rounds_generation: None,
            declared: None,
            target_booked: None,
            idle_beats: 0,
            pool_declared: None,
            bookings_passed: MatchmakerGeneration(0),
            own_ended: None,
            reported: BTreeMap::new(),
            taken: VecDeque::new(),
        }
    }

    /// Whether the call `id` of `reply_to` is new to this run; it is
    /// remembered from now on.
    fn take_once(&mut self, reply_to: &Address, id: u64) -> bool {
        let key = (reply_to.clone(), id);
        if self.taken.contains(&key) {
            return false;
        }
        if self.taken.len() == TAKEN_CALLS {
            self.taken.pop_front();
        }
        self.taken.push_back(key);
        true
    }

    /// Keeps a feedback, and the spares of a reconfiguration refused as
    /// retired; steps an answer of a matchmaker to the handover; answers
    /// the handover call of an operator; tells a task that hears no node
    /// whom to contact. Every other packet is not for a
    /// controller (the other answers to an order included: the next
    /// feedback shows what it did).
    async fn take(&mut self, packet: Packet) {
        match packet {
            Packet::FromMatchmaker(FromMatchmaker::Reconfigure(reply)) => {
                self.take_handover_reply(reply).await;
            }
            Packet::Call {
                reply_to,
                id,
                call:
                    ClientCall::HandOver {
                        generation,
                        matchmakers,
                    },
            } => {
                // A second copy of the call: the first copy got the
                // answer.
                if !self.take_once(&reply_to, id) {
                    return;
                }
                if let Some(answer) = self.hand_over(&reply_to, id, generation, matchmakers).await {
                    let _ = self
                        .network
                        .send(&reply_to, Packet::Answer { id, answer })
                        .await;
                }
            }
            Packet::Answer { id, .. } if self.answers_the_adoption(id) => self.end_adoption(),
            Packet::Answer {
                id,
                answer: ClientAnswer::ChangeRefused(ChangeRefusal::Retired),
            } => {
                if let Some((_, adds)) = self.last_order.take_if(|(call, _)| *call == id) {
                    self.refused.insert(adds);
                }
            }
            Packet::Feedback {
                ask,
                feedback:
                    Feedback::Node {
                        node: feedback,
                        whole,
                    },
            } if self.addresses.knows(feedback.id) => {
                self.take_node_feedback(ask, *feedback, whole).await;
            }
            Packet::Feedback {
                feedback: Feedback::Announce { node, at, .. },
                ..
            } => {
                self.addresses.admit(node, at);
            }
            Packet::Feedback {
                feedback: Feedback::MatchmakerAnnounce { matchmaker, at },
                ..
            } => {
                if self.addresses.admit_matchmaker(matchmaker, at) {
                    probe!(
                        reachable,
                        "paros-journal: a controller learns a new matchmaker"
                    );
                }
            }
            Packet::Feedback {
                ask,
                feedback: Feedback::Lost(node),
            } if self.addresses.knows(node) => {
                if self.in_order(Sender::Node(node), ask) {
                    self.whole.remove(&node);
                    self.view.observe_lost(node);
                }
            }
            Packet::Feedback {
                ask,
                feedback: Feedback::Proxy(feedback),
            } => {
                let index = usize::try_from(feedback.id.0).unwrap_or(usize::MAX);
                if index < self.config.proxy_leaders.len() && self.sent(ask) {
                    // Rule 2 reads it: a proxy leader that works above the
                    // leader keeps the leader.
                    self.view.observe_proxy(feedback);
                }
            }
            Packet::Feedback {
                ask,
                feedback: Feedback::Matchmaker(feedback),
            } if self.addresses.matchmaker(feedback.id).is_some() => {
                self.take_matchmaker_feedback(ask, *feedback);
            }
            Packet::AskFeedback { reply_to, ask } => self.guide(&reply_to, ask).await,
            // A feedback of a task that the journal does not have, or a
            // packet that is not a feedback.
            _ => {}
        }
    }

    /// Keeps the feedback of a node to the ask `ask`, unless it is older than
    /// the last one that the view took from it. `whole`: the node says that
    /// its store is whole.
    async fn take_node_feedback(
        &mut self,
        ask: u64,
        feedback: paros_consensus::contract::feedback::NodeFeedback,
        whole: bool,
    ) {
        let node = feedback.id;
        if !self.in_order(Sender::Node(node), ask) {
            return;
        }
        self.addresses.learn(&feedback.acceptors);
        for prior in feedback.leading.iter().flat_map(|leading| &leading.prior) {
            self.addresses.learn(prior);
        }
        // The report of a member says nothing of the damage that
        // struck since its last pass. A node that left reports as a
        // member until it hears so, and it owes a new pass then.
        if whole && !feedback.acceptors.contains(node) {
            self.whole.insert(node);
        } else {
            self.whole.remove(&node);
        }
        self.view.observe_node(feedback);
        self.send_proven().await;
    }

    /// Tells the task at `to` where the members are, with the last feedback
    /// of the matchmakers: a handle, a batcher or a node that hears no node,
    /// and that may know only lost matchmakers ([`AddressBook::guides`]).
    ///
    /// The view keeps the feedback of every matchmaker that this run heard,
    /// the lost ones too. So it passes on three at most: the one that names the
    /// newest set, the one with the newest reconfiguration and the one with
    /// the newest registration ([`learn_members`](crate::task::learn_members)).
    /// They are enough, because the newest set lets the task ask the live
    /// matchmakers itself. They tell it whom to contact, and decide nothing.
    ///
    /// A controller that this one knows gets no answer: it would take an old
    /// feedback for a new one.
    async fn guide(&self, to: &Address, ask: u64) {
        if self.addresses.controllers().contains(to) {
            return;
        }
        let heard = || self.view.matchmakers().values().map(|aged| &aged.feedback);
        let ballot = |of: &Option<(Ballot, _)>| of.as_ref().map(|(ballot, _)| *ballot);
        let newest = [
            heard().max_by_key(|feedback| {
                let successor = feedback.successor.as_ref();
                successor.unwrap_or(&feedback.set).generation
            }),
            heard().max_by_key(|feedback| ballot(&feedback.reconfigured)),
            heard().max_by_key(|feedback| ballot(&feedback.registered)),
        ];
        let newest = newest.into_iter().flatten();
        let newest: BTreeMap<_, _> = newest.map(|feedback| (feedback.id, feedback)).collect();
        for feedback in newest.into_values() {
            probe!(
                reachable,
                "paros-journal: a controller tells a task whom to contact"
            );
            let packet = Packet::Feedback {
                ask,
                feedback: Feedback::Matchmaker(Box::new(feedback.clone())),
            };
            let _ = self.network.send(to, packet).await;
        }
    }

    /// Keeps the feedback of a matchmaker to the ask `ask`, unless it is
    /// older than the last one that the view took from it.
    fn take_matchmaker_feedback(
        &mut self,
        ask: u64,
        feedback: paros_consensus::contract::feedback::MatchmakerFeedback,
    ) {
        if !self.in_order(Sender::Matchmaker(feedback.id), ask) {
            return;
        }
        // The set and its successor name where their members are: a
        // matchmaker that joined under a new id is in no `JournalConfig`
        // (#1869 (pool refills)).
        learn_matchmaker_sets(
            &mut self.addresses,
            &feedback.set,
            feedback.successor.as_ref(),
        );
        // A node that a matchmaker holds retired is no spare: rule 6
        // finishes its retirement.
        self.held_retired.extend(feedback.retired.iter().copied());
        self.view.observe_matchmaker(feedback);
    }

    /// Whether this run sent the ask `ask`.
    fn sent(&self, ask: u64) -> bool {
        (self.first_ask..=self.asked).contains(&ask)
    }

    /// Whether the feedback of `sender` to the ask `ask` is no older than
    /// the last one that the view took from it; its ask is remembered. The
    /// network can deliver an answer late, and the view takes the feedback
    /// of each sender in the order of the asks ([`View`]): a late
    /// answer of a node whose store was lost since would offer it as a spare
    /// again. An ask that this run did not send comes from an earlier run at
    /// the same address, and says nothing about now.
    fn in_order(&mut self, sender: Sender, ask: u64) -> bool {
        if !self.sent(ask) {
            return false;
        }
        let newest = self.answered.entry(sender).or_insert(ask);
        if ask < *newest {
            probe!(
                reachable,
                "paros-journal: controller: drops a late feedback"
            );
            return false;
        }
        *newest = ask;
        true
    }

    /// One beat: age the view, ask every task again, and carry the order
    /// of the rules, if any. Returns what the rules decided, and the tasks
    /// that are silent.
    async fn beat(&mut self, random: &impl Random) -> (Decision, Silent) {
        self.view.tick();
        self.end_passed_bookings();
        self.beat_handover(random).await;
        self.asked += 1;
        let ask = Packet::AskFeedback {
            reply_to: self.me.clone(),
            ask: self.asked,
        };
        for (role, at) in self.config.voters() {
            let _ = match role {
                Role::Node(node) => self.addresses.admit(node, at),
                Role::Matchmaker(matchmaker) => self.addresses.admit_matchmaker(matchmaker, at),
                _ => false,
            };
        }
        let nodes = self.addresses.nodes().iter();
        let nodes = nodes.map(|(id, address)| (Role::Node(*id), address));
        let matchmakers = self.addresses.matchmakers().iter();
        let matchmakers = matchmakers.map(|(id, address)| (Role::Matchmaker(*id), address));
        for (role, address) in nodes.chain(matchmakers) {
            let _ = self.network.send(address, ask.clone()).await;
            // The first task known under an id is the one place of it.
            let is_dead = self.network.is_dead(address);
            self.silence.finds(role, 1, is_dead);
        }
        let others = self.config.tasks().into_iter().map(|(role, _)| role);
        for role in others.filter(|role| role.moves()) {
            // A task can move while the packets before this one leave.
            if let Some(place) = self.config.place(role) {
                let _ = self.network.send(&place.address, ask.clone()).await;
                let is_dead = self.network.is_dead(&place.address);
                self.silence.finds(role, place.generation, is_dead);
            }
        }
        let silent = self.silence.silent(&self.config.tunables);
        if silent.keys().any(|role| role.moves()) {
            probe!(
                reachable,
                "paros-journal: controller: finds a helper or a replica silent"
            );
        }
        let spares = self.spares();
        if moonpool_buggify::shard::is_active() {
            let host = |address: &Address| self.network.host(address);
            let stays = |id: &NodeId| !spares.leaving.contains(id);
            let staying: Vec<NodeId> = spares.nodes.iter().copied().filter(stays).collect();
            let (pool, gone) = self.pool_offer(&staying);
            let pool = shard::placed(&self.addresses, &pool, &host);
            let gone = shard::placed(&self.addresses, &gone, &host);
            // Rule 6 can retire a node that leaves at any beat, so it is no slack
            // from now on.
            let leaving: Vec<NodeId> = spares.leaving.iter().copied().collect();
            for node in shard::placed(&self.addresses, &leaving, &host) {
                shard::asked_to_retire(self.config, node);
            }
            shard::matchmakers_leave(self.config, host);
            shard::offer_pool(self.config, &self.me, &pool, &gone);
        }
        let decision = evaluate(&self.view, &spares, &self.policy);
        mark_decision(&decision);
        match replaces_for_campaigns(&self.view, &self.policy, &decision) {
            Some(Campaigns::NoLeader) => probe!(
                reachable,
                "paros-journal: controller: heal the matchmakers with no leader"
            ),
            Some(Campaigns::AboveTheLeader) => probe!(
                reachable,
                "paros-journal: controller: heal the matchmakers for a campaign"
            ),
            None => {}
        }
        self.pass_leader_fence();
        self.follow(decision.clone()).await;
        (decision, silent)
    }

    /// Carries what the rules decided at this beat. The move of an earlier
    /// beat may leave no more, unless `decision` orders it again; its proof
    /// stands ([`Self::configure`]).
    async fn follow(&mut self, decision: Decision) {
        self.ordered = None;
        if let Decision::Order(order) = decision {
            self.carry(order).await;
        }
    }

    /// What the controller offers: the spare nodes of [`Self::spare_nodes`]
    /// whose last feedback said as a spare that their store is whole, the other nodes of
    /// [`Self::usable_nodes`] as spares that wait (departure M12, and
    /// [`Self::member_hosts`]), and every matchmaker that the
    /// controller knows, those outside the first set first: the spare
    /// matchmakers of its `JournalConfig` and each one that announced itself
    /// or that a set named since (#1869 (pool refills)). The rules take the
    /// first one outside the set in force that answers (item M2 of
    /// `paros_controller::rules`). A matchmaker that left an earlier set, or
    /// that a stuck store left inactive, is a spare as a fresh one is: a
    /// handover gives it the state of the set that it joins, whole.
    fn spares(&self) -> Spares {
        // The matchmakers outside the first set first: those of the
        // `JournalConfig` and those that joined later under a new id.
        let (others, spare_matchmakers): (Vec<MatchmakerId>, Vec<MatchmakerId>) = self
            .addresses
            .matchmakers()
            .keys()
            .partition(|id| self.config.matchmaker_members.contains(id));
        let matchmakers = spare_matchmakers.into_iter().chain(others).collect();
        let free = self.spare_nodes();
        let (nodes, waiting) = self
            .usable_nodes()
            .into_iter()
            .partition(|id| free.contains(id) && self.whole.contains(id));
        Spares {
            nodes,
            waiting,
            leaving: self.config.leaving(),
            matchmakers,
            matchmakers_leaving: self.config.matchmakers_leaving(),
        }
    }

    /// What the controller tells the node pool of a simulation
    /// ([`shard::node_pool`]): the spares of `spares` that sent a fresh
    /// feedback (the rules take only those; the caller passes only the
    /// spares with a whole store that stay, so a spare that waits for its scrub, or
    /// that rule 6 can retire at any beat, is not counted), and the nodes it knows gone
    /// for good: a lost store, a checked retirement, or a node that a
    /// matchmaker holds retired. A controller that restarts knows none of
    /// it yet, so it offers no spare until the spares answer, and the pool
    /// remembers what is gone.
    fn pool_offer(&self, spares: &[NodeId]) -> (Vec<NodeId>, Vec<NodeId>) {
        let nodes = self.view.nodes();
        let fresh = spares
            .iter()
            .copied()
            .filter(|id| {
                nodes
                    .get(id)
                    .is_some_and(|aged| aged.age <= self.policy.max_age)
            })
            .collect();
        let checked = nodes
            .values()
            .filter(|aged| aged.feedback.retire_mark.checked)
            .map(|aged| aged.feedback.id);
        let gone: BTreeSet<NodeId> = self
            .view
            .lost()
            .keys()
            .copied()
            .chain(self.held_retired.iter().copied())
            .chain(checked)
            .collect();
        (fresh, gone.into_iter().collect())
    }

    /// The spares that explain every refused reconfiguration
    /// ([`Self::refused`]): a smallest set of nodes with one of each refused
    /// set. A set that holds a node that `out` names is explained by it. So
    /// one retired spare never takes a good one with it for ever: the
    /// retired nodes together explain every refusal, so there are never
    /// more suspects than retired nodes, and at least as many nodes stay
    /// spares as are good. No order repeats a refused set, since one of its
    /// nodes is no spare, so each refusal tells something new.
    fn refused_spares(&self, out: impl Fn(&NodeId) -> bool) -> BTreeSet<NodeId> {
        /// Adds to `suspects` at most `more` nodes, so that each set holds
        /// one. Returns `false`, with `suspects` as it was, when it cannot.
        fn explain(sets: &[&Vec<NodeId>], more: usize, suspects: &mut BTreeSet<NodeId>) -> bool {
            let Some(open) = sets
                .iter()
                .find(|set| set.iter().all(|id| !suspects.contains(id)))
            else {
                return true;
            };
            more > 0
                && open.iter().any(|id| {
                    suspects.insert(*id);
                    let explained = explain(sets, more - 1, suspects);
                    if !explained {
                        suspects.remove(id);
                    }
                    explained
                })
        }
        let sets: Vec<&Vec<NodeId>> = self
            .refused
            .iter()
            .filter(|set| !set.is_empty() && !set.iter().any(&out))
            .collect();
        let mut suspects = BTreeSet::new();
        // One node of each set always explains them all.
        let explained = (0..=sets.len()).any(|size| explain(&sets, size, &mut suspects));
        assert!(explained, "a node of each refused set explains it");
        suspects
    }

    /// The nodes that the controller offers to replace a silent member:
    /// each one of [`Self::usable_nodes`] on a machine that holds no member of
    /// a configuration in force ([`Self::member_hosts`]): a node that left is a
    /// spare again. Only
    /// a spare whose last feedback said as a spare that its store is whole may
    /// replace a member ([`Self::spares`]).
    fn spare_nodes(&self) -> Vec<NodeId> {
        let taken = self.member_hosts();
        let free = |id: &NodeId| {
            self.addresses
                .get(*id)
                .is_some_and(|address| !taken.contains(&self.network.host(&address)))
        };
        let mut nodes = self.usable_nodes();
        nodes.retain(free);
        nodes
    }

    /// The nodes of the journal outside each configuration in force
    /// ([`Self::members`]) that can be a member: those that no
    /// matchmaker holds retired, whose
    /// retirement no check marked, that are not lost (at any age: a lost
    /// store never comes back under its id, unlike rule 7, which counts a
    /// lost answer only while it is fresh), and that no refused
    /// reconfiguration makes suspect ([`Self::refused_spares`]). The rules
    /// retire none of them. One that is no spare now can be a
    /// spare later: a machine that lost its disk runs a new node, and the
    /// controller can hear it before it hears that the member there is lost.
    fn usable_nodes(&self) -> Vec<NodeId> {
        let checked = |id: &NodeId| {
            self.view
                .nodes()
                .get(id)
                .is_some_and(|aged| aged.feedback.retire_mark.checked)
        };
        let retired = |id: &NodeId| self.held_retired.contains(id) || checked(id);
        let refused = self.refused_spares(retired);
        let mut members = self.members();
        if members.is_empty() {
            // Before any fresh report, only the nodes outside the first
            // configuration are known to be outside every configuration.
            members.extend(&self.config.members);
        }
        self.addresses
            .nodes()
            .keys()
            .copied()
            .filter(|id| !members.contains(id))
            .filter(|id| !retired(id) && !refused.contains(id))
            .filter(|id| !self.view.lost().contains_key(id))
            .collect()
    }

    /// The machines ([`Network::host`]) of [`Self::members`]. A journal keeps
    /// one copy on each machine: a
    /// spare on the machine of a member would be a second copy that one
    /// fault of that machine takes with the first, so the journal could
    /// lose more copies than its configuration survives.
    ///
    /// A member whose store is lost takes no machine: that machine holds no
    /// copy, and it can run a new node, which may replace the member.
    fn member_hosts(&self) -> BTreeSet<String> {
        self.members()
            .into_iter()
            .filter(|id| !self.view.lost().contains_key(id))
            .filter_map(|id| self.addresses.get(id))
            .map(|address| self.network.host(&address))
            .collect()
    }

    /// The members of every
    /// configuration in force that a fresh node may report: the
    /// configuration of each fresh node whose ballot is above the ballot
    /// of the highest fresh leader, or equal to it and bound no lower than
    /// the leader's configuration, and the prior configurations of such a
    /// node when it leads (the highest leader itself). Empty before any fresh
    /// report.
    ///
    /// A node whose ballot is below the ballot of a fresh leader reports a
    /// configuration that no campaign of that ballot can put in force: the
    /// leader won its Phase 1 at a higher ballot. So that belief names no
    /// member, and neither does a deposed leader's configuration or prior
    /// configuration: each was registered below the highest leader's
    /// ballot, so it is a prior configuration of that leader while it is in
    /// force. A node that left believes the configuration it left until
    /// it hears a newer one, and names itself in it; without this rule it
    /// would never be a spare again. A node that campaigns again does so at
    /// a ballot above the leader, and its belief counts again.
    ///
    /// A leader's configuration is bound to its own ballot. A node can
    /// follow that ballot and still believe a configuration bound lower:
    /// the fence of a move reaches it with no configuration to learn. That
    /// configuration is a prior configuration of the leader, which the
    /// leader reports while it is in force, so the belief adds nothing,
    /// and a node that left by that move is a spare again.
    /// The feedback of the nodes that reported within the policy's age.
    fn fresh_feedback(
        &self,
    ) -> impl Iterator<Item = &paros_consensus::contract::feedback::NodeFeedback> {
        self.view
            .nodes()
            .values()
            .filter(|aged| aged.age <= self.policy.max_age)
            .map(|aged| &aged.feedback)
    }

    fn members(&self) -> BTreeSet<NodeId> {
        let fresh = || self.fresh_feedback();
        let led = fresh()
            .filter(|node| node.leading.is_some())
            .map(|node| (node.ballot, node.since))
            .max();
        fresh()
            .filter(|node| led.is_none_or(|led| (node.ballot, node.since) >= led))
            .flat_map(|node| {
                let prior = node.leading.iter().flat_map(|leading| leading.prior.iter());
                std::iter::once(&node.acceptors).chain(prior)
            })
            .flat_map(|config| config.members().iter().copied())
            .collect()
    }

    /// Sends the call that carries `order` to the node that carries it.
    ///
    /// A node rebuilds the configuration of a reconfiguration call from its
    /// members (`JournalConfig::configuration`: the quorum system and the
    /// proxy leaders of the journal, [`Self::configure`]), and `since`
    /// alone fences the call.
    async fn carry(&mut self, order: Order) {
        let id = self.next_call;
        let (to, call) = match order {
            Order::Configure {
                leader,
                since,
                config,
                ..
            } => {
                self.configure(Move {
                    carrier: leader,
                    since,
                    config,
                    adopt: None,
                })
                .await;
                return;
            }
            Order::Adopt {
                node,
                bound,
                at,
                config,
            } => {
                self.configure(Move {
                    carrier: node,
                    since: at,
                    config,
                    adopt: Some(bound),
                })
                .await;
                return;
            }
            Order::Retire { node, .. } => (node, ClientCall::Retire),
            Order::StepDown {
                leader,
                ballot,
                above,
            } => (leader, ClientCall::StepDown { ballot, above }),
            Order::RunHandover { set, target } => {
                if self.run_handover(&set, target).await {
                    probe!(
                        reachable,
                        "paros-journal: handover: a controller runs one on its rules"
                    );
                    let members = || {
                        let matchmakers = self.view.matchmakers().values();
                        let reports = matchmakers.map(|aged| &aged.feedback);
                        reports.filter(|feedback| feedback.set == set)
                    };
                    // Item M1 orders for a fresh member that is stopped and
                    // knows no successor, item M2 for a set in force.
                    if members().any(|member| member.successor.is_some())
                        && !members().any(|member| member.stopped)
                    {
                        probe!(
                            reachable,
                            "paros-journal: handover: a chosen set gets its bootstrap again"
                        );
                    }
                }
                return;
            }
            Order::Publish {
                set,
                to: Learner::Matchmaker(matchmaker),
            } => {
                self.publish_to_matchmaker(&set, matchmaker).await;
                return;
            }
            Order::Publish {
                set,
                to: Learner::Node(node),
            } => (node, ClientCall::Publish { set }),
            Order::Release { matchmaker, set } => {
                self.release(matchmaker, set).await;
                return;
            }
        };
        self.call(to, id, call).await;
    }

    /// Tells the matchmaker `matchmaker` that it may end, as every member of the set
    /// in force `set` serves it (item M5): [`ClientCall::Release`].
    async fn release(&mut self, matchmaker: MatchmakerId, set: MatchmakerSet) {
        let Some(address) = self.addresses.matchmaker(matchmaker).cloned() else {
            return;
        };
        let packet = Packet::Call {
            reply_to: self.me.clone(),
            id: self.next_call,
            call: ClientCall::Release { set },
        };
        self.next_call += 1;
        let _ = self.network.send(&address, packet).await;
    }

    /// Sends `call` with the id `id` to the node `to`, and counts the id.
    async fn call(&mut self, to: NodeId, id: u64, call: ClientCall) {
        let Some(address) = self.addresses.get(to) else {
            return;
        };
        let packet = Packet::Call {
            reply_to: self.me.clone(),
            id,
            call,
        };
        self.next_call += 1;
        let _ = self.network.send(&address, packet).await;
    }

    /// Carries an order of a move onto `config`, fenced by `since`, to the
    /// leader `leader`.
    ///
    /// The controller declares the target first ([`crate::shard`]), then
    /// sends the call only once all but the failures that the target
    /// tolerates answered an ask sent after that declaration, each with a
    /// feedback still fresh, a Phase-1 quorum and every node that a
    /// reconfiguration adds among them ([`Self::send_proven`]). The booking
    /// then keeps that many copies among the members that answered, so the
    /// faults after the proof never take more than the silent members
    /// leave. The feedback that chose
    /// the target can be older than a fault: a node whose disk was wiped
    /// never runs again, and stays fresh in the view until its feedback
    /// ages out. A move onto such a target binds every later campaign to a
    /// quorum that can never answer. An answer to a later ask proves that
    /// its node ran after the declaration, so every fault that takes it
    /// later is judged against the target. The silence that the target
    /// tolerates is for its old members only, which hold the data: a silent
    /// spare adds no copy, and a move onto it leaves no room for a damage
    /// of a member that no read found yet. An order of a target whose call
    /// left goes again at once, as each order does at every beat.
    ///
    /// A booking stands until a later fence passes it, and so does what
    /// proves its target. The rules may order another thing meanwhile: with
    /// a short [`Policy::max_age`] the view turns at each late answer
    /// between the move, a hold, another spare and a retirement, and a
    /// proof that started again at each turn would never end in a move, so
    /// a dead member would stay.
    ///
    /// A node rebuilds the configuration of a reconfiguration call from its
    /// members (`JournalConfig::configuration`: the quorum system and the
    /// proxy leaders of the journal), and `since` alone fences the call
    /// (the node refuses it when the configuration in force moved). So the
    /// order must ask for that quorum system with those proxy leaders and
    /// those replicas.
    async fn configure(&mut self, order: Move) {
        let config = &order.config;
        assert_eq!(
            config.quorum_system(),
            self.config.quorum,
            "every configuration of the journal has its quorum system"
        );
        assert_eq!(
            config.proxy_count(),
            self.config.proxy_leaders.len(),
            "every configuration of the journal names its proxy leaders"
        );
        assert_eq!(
            config.replica_count(),
            self.config.replicas.len(),
            "every configuration of the journal names its replicas"
        );
        let since = order.since;
        let target = (since, config.members().to_vec());
        if let Some(proven) = self.called.get(&target).cloned() {
            self.send_move(order, &proven).await;
            return;
        }
        let members = target.1.clone();
        if !self.booked.contains_key(&target) {
            // An adoption books nothing (`Self::adoptions`).
            if order.adopt.is_some() {
                self.adoptions.insert(target.clone());
            } else if !self.book(since, &members, None) {
                return;
            }
            self.asked += 1;
            let ask = Packet::AskFeedback {
                reply_to: self.me.clone(),
                ask: self.asked,
            };
            for id in &members {
                if let Some(address) = self.addresses.get(*id) {
                    let _ = self.network.send(&address, ask.clone()).await;
                }
            }
            self.booked.insert(target, self.asked);
        }
        self.ordered = Some(order);
        self.send_proven().await;
    }

    /// Whether the call `id` is the adoption in flight.
    fn answers_the_adoption(&self, id: u64) -> bool {
        self.adopting
            .as_ref()
            .is_some_and(|(call, _, _)| *call == id)
    }

    /// The node stored the adoption in flight or refused it: either way
    /// the call is over. The rules give the next order from a fresh view.
    fn end_adoption(&mut self) {
        if let Some((_, at, members)) = self.adopting.take() {
            let target = (at, members);
            self.adoptions.remove(&target);
            self.called.remove(&target);
            self.booked.remove(&target);
        }
    }

    /// Passes the latest fence of a leader in the view: a leader bound to a
    /// later configuration refuses every call fenced below it, so the moves
    /// booked below its fence never start there, and this controller books
    /// and sends none of them ([`Self::book`]). The fence is the ballot that
    /// the leader won, and every later leader wins a higher one, so no
    /// move that the journal needs is fenced below it.
    fn pass_leader_fence(&mut self) {
        let fence = self
            .view
            .nodes()
            .values()
            .filter(|aged| aged.feedback.leading.is_some())
            .map(|aged| aged.feedback.since)
            .max();
        if let Some(fence) = fence {
            self.bookings.read(fence);
            shard::Bookings::end_below(self.config, &self.me, fence);
            let adoptions = &self.adoptions;
            let keep =
                |target: &(Ballot, Vec<NodeId>)| target.0 >= fence || adoptions.contains(target);
            self.called.retain(|target, _| keep(target));
            self.booked.retain(|target, _| keep(target));
        }
        // A fresh leader that no fresh node is above replaces every
        // campaign configuration: no adoption is needed any more. A node
        // above it refuses its beats, and rule 1b may still adopt for it.
        let fresh = || self.fresh_feedback();
        let led = fresh()
            .filter(|node| node.leading.is_some())
            .map(|node| node.ballot)
            .max()
            .is_some_and(|top| fresh().all(|node| node.ballot <= top));
        if led {
            for target in std::mem::take(&mut self.adoptions) {
                self.called.remove(&target);
                self.booked.remove(&target);
            }
            self.adopting = None;
        }
    }

    /// Books the move onto `members`, fenced by `since`, and declares it to
    /// a simulation: the target keeps what `shard::keep_of` asks from the
    /// moment this
    /// controller books it, before the call reaches the leader
    /// ([`crate::shard`]). Returns false, and books nothing, when `since`
    /// is below a fence that this controller already ordered at or saw a
    /// leader bound to ([`Self::pass_leader_fence`]): every
    /// leader that knows the later fence refuses the call, and a deposed
    /// leader still bound to `since` could start it with no booking. So
    /// the caller sends no such call; the rules order again from the view.
    #[must_use]
    fn book(
        &mut self,
        since: Ballot,
        members: &[NodeId],
        proven: Option<&BTreeSet<NodeId>>,
    ) -> bool {
        // The fence of an order is the fence of a settled leader in the
        // view: the evidence that a handle reads from a leader.
        self.bookings.read(since);
        if self.bookings.passed(since) {
            return false;
        }
        if moonpool_buggify::shard::is_active() {
            let host = |a: &Address| self.network.host(a);
            let placed = shard::placed(&self.addresses, members, &host);
            let mut counted = placed.clone();
            counted.retain(|(_, id)| proven.is_none_or(|answered| answered.contains(id)));
            if self
                .bookings
                .book(self.config, &self.me, since, members, &placed, &counted)
            {
                probe!(
                    reachable,
                    "paros-journal: controller: declares the move it orders"
                );
            }
        }
        true
    }

    /// Sends the move that the rules order, once its target's answers to
    /// an ask sent after its booking, each with a feedback that is still
    /// fresh in the view, leave silent no more members than the target
    /// tolerates failures, a Phase-1 quorum among them
    /// (`AcceptorConfig::tolerates_silence_of_the_rest`,
    /// [`Self::configure`]), and every node that a reconfiguration adds
    /// answered. The view counts the age of a feedback from its arrival, so
    /// slow answers prove as fast ones do, and it holds none of a node whose
    /// store is lost.
    ///
    /// Each node that a reconfiguration adds must still be one of
    /// [`Self::whole`]: an answer can take back the report that the rules
    /// chose it on. The move then stays booked, and the next beat decides.
    /// Nothing leaves either once the leader reports another configuration
    /// than the one that the move replaces (it would refuse the call), or
    /// answers that its store is lost: nothing then tells which nodes the
    /// move adds.
    async fn send_proven(&mut self) {
        let answered = |ordered: &Move| -> BTreeSet<NodeId> {
            let from = self
                .booked
                .get(&(ordered.since, ordered.config.members().to_vec()));
            let answers = |id: &NodeId| {
                let asked = self.answered.get(&Sender::Node(*id));
                let aged = self.view.nodes().get(id);
                from.is_some_and(|from| asked.is_some_and(|ask| ask >= from))
                    && aged.is_some_and(|aged| aged.age <= self.policy.max_age)
            };
            let members = ordered.config.members().iter().copied();
            members.filter(answers).collect()
        };
        let Some(proven) = self.ordered.as_ref().map(answered) else {
            return;
        };
        let tolerated = |ordered: &Move| ordered.config.tolerates_silence_of_the_rest(&proven);
        if !self.ordered.as_ref().is_some_and(tolerated) {
            return;
        }
        let moves = |ordered: &&Move| ordered.adopt.is_none();
        if let Some(ordered) = self.ordered.as_ref().filter(moves) {
            let leader = self.view.nodes().get(&ordered.carrier);
            if leader.is_none_or(|leader| leader.feedback.since != ordered.since) {
                return;
            }
            let added: Vec<NodeId> = self
                .added(ordered.carrier, ordered.config.members())
                .collect();
            if added.iter().any(|id| !self.whole.contains(id)) {
                probe!(
                    reachable,
                    "paros-journal: controller: a chosen spare takes its report back"
                );
                return;
            }
            // A spare that did not answer since the booking may have lost
            // its store: a move onto it spends the failure that the target
            // tolerates on a node that may hold nothing, and a damage of a
            // member that no read found yet then leaves no quorum.
            if added.iter().any(|id| !proven.contains(id)) {
                return;
            }
        }
        let Some(ordered) = self.ordered.take() else {
            return;
        };
        probe!(
            reachable,
            "paros-journal: controller: a quorum of the target answers"
        );
        let target = (ordered.since, ordered.config.members().to_vec());
        self.booked.remove(&target);
        self.called.insert(target, proven.clone());
        self.send_move(ordered, &proven).await;
    }

    /// The nodes that a move onto `members` adds: those outside the
    /// configuration that `leader` reports in force (with no feedback of the
    /// leader, those outside the first configuration).
    fn added(&self, leader: NodeId, members: &[NodeId]) -> impl Iterator<Item = NodeId> {
        let current = self.view.nodes().get(&leader);
        let current = current.map(|aged| &aged.feedback.acceptors);
        members.iter().copied().filter(move |id| match current {
            Some(config) => !config.contains(*id),
            None => self.config.spares().contains(id),
        })
    }

    /// Sends the call of a move onto `config`, fenced by `since`, to the
    /// leader `leader`, after its proof ([`Self::configure`]). It declares
    /// the booking again first, and sends nothing when `since` is below a
    /// fence that this controller read since: the call never leaves
    /// without its booking.
    async fn send_move(&mut self, order: Move, proven: &BTreeSet<NodeId>) {
        let id = self.next_call;
        let Move {
            carrier: leader,
            since,
            config,
            adopt,
        } = order;
        let members = config.members().to_vec();
        if adopt.is_none() && !self.book(since, &members, Some(proven)) {
            return;
        }
        // An adoption goes to the node whose campaign it replaces, with the
        // configuration whole, endpoints too: the matchmakers compare the
        // configuration that a campaign registers with the one they keep,
        // so the node must not build it again from a list of members.
        if let Some(bound) = adopt {
            let call = ClientCall::Adopt {
                bound,
                at: since,
                config: Box::new(config),
            };
            self.adopting = Some((id, since, members));
            self.call(leader, id, call).await;
            return;
        }
        self.last_order = Some((id, self.added(leader, &members).collect()));
        // The call names where each member is: the leader may not know a
        // node that joined the journal after its configuration.
        let addresses = members
            .iter()
            .filter_map(|id| Some((*id, self.addresses.get(*id)?.clone())))
            .collect();
        let call = ClientCall::Reconfigure {
            since,
            members,
            addresses,
        };
        self.call(leader, id, call).await;
    }
}

/// A move that the rules order ([`Controller::configure`]): a
/// reconfiguration of a leader, or the adoption of a registered
/// configuration by a node with no leader (rule 1b).
#[derive(Debug)]
struct Move {
    /// The node that carries the move: the leader of a reconfiguration, the
    /// node of an adoption.
    carrier: NodeId,
    /// The fence of the move: the ballot that the configuration in force is
    /// bound to; every later leader is bound to a higher ballot, so its
    /// fence ends the booking ([`Controller::pass_leader_fence`]). For an
    /// adoption, the ballot of the registration it names
    /// ([`Controller::adoptions`]).
    since: Ballot,
    /// The target.
    config: AcceptorConfig,
    /// What bound the node's next campaign, for an adoption; `None` for a
    /// reconfiguration.
    adopt: Option<Bound>,
}

/// The task that sent a feedback ([`Controller::in_order`]). A node and the
/// answer that its store is lost are one sender.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Sender {
    Node(NodeId),
    Matchmaker(MatchmakerId),
}

/// Where item M2 of the rules gives an order that a campaign may wait for
/// ([`replaces_for_campaigns`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Campaigns {
    /// No node reports that it leads (rule 1).
    NoLeader,
    /// A node reports a ballot of another leadership above the leader (rule 2);
    /// a later step of the round of the leader is its own move.
    AboveTheLeader,
}

/// Whether `decision` is an order of item M2 that a campaign may wait for:
/// the handover of the set in force while no node reports that it leads, or
/// while a node is above the leader. The handover that finishes a stopped set
/// (item M1) is another order: it can name the set in force too, while a
/// majority still serves it.
fn replaces_for_campaigns(view: &View, policy: &Policy, decision: &Decision) -> Option<Campaigns> {
    let Decision::Order(Order::RunHandover { set, .. }) = decision else {
        return None;
    };
    let fresh = |age: u64| age <= policy.max_age;
    let stopped = view
        .matchmakers()
        .values()
        .any(|aged| fresh(aged.age) && aged.feedback.stopped && aged.feedback.set == *set);
    if stopped || matchmakers_in_force(view, policy).as_ref() != Some(set) {
        return None;
    }
    let nodes = || {
        let fresh = view.nodes().values().filter(|aged| fresh(aged.age));
        fresh.map(|aged| &aged.feedback)
    };
    let leader = nodes().filter(|node| node.leading.is_some());
    let Some(leads) = leader.map(|node| node.ballot).max() else {
        return Some(Campaigns::NoLeader);
    };
    let above = |node: &paros_consensus::contract::feedback::NodeFeedback| {
        (node.ballot.round, node.ballot.node) > (leads.round, leads.node)
    };
    nodes().any(above).then_some(Campaigns::AboveTheLeader)
}

/// Marks each decision of the rules of the controller (`paros-controller`):
/// the simulation must reach every order and every hold.
fn mark_decision(decision: &Decision) {
    match decision {
        Decision::Steady => probe!(reachable, "paros-journal: controller: steady"),
        Decision::Order(Order::Configure { .. }) => {
            probe!(
                reachable,
                "paros-journal: controller: order a move onto a spare"
            );
        }
        Decision::Order(Order::Retire { .. }) => {
            probe!(reachable, "paros-journal: controller: order a retirement");
        }
        Decision::Order(Order::StepDown { .. }) => {
            probe!(reachable, "paros-journal: controller: order a step down");
        }
        Decision::Order(Order::RunHandover { .. }) => {
            probe!(
                reachable,
                "paros-journal: controller: run a matchmaker handover"
            );
        }
        Decision::Order(Order::Release { .. }) => {
            probe!(
                reachable,
                "paros-journal: controller: release a matchmaker that left"
            );
        }
        Decision::Order(Order::Publish {
            to: Learner::Matchmaker(_),
            ..
        }) => {
            probe!(
                reachable,
                "paros-journal: controller: publish the set to a matchmaker"
            );
        }
        Decision::Order(Order::Publish {
            to: Learner::Node(_),
            ..
        }) => {
            probe!(
                reachable,
                "paros-journal: controller: publish the set to a node"
            );
        }
        Decision::Hold(HoldReason::NoLeader) => {
            probe!(reachable, "paros-journal: controller: hold, no leader");
        }
        Decision::Hold(HoldReason::LeadershipMoves) => {
            probe!(
                reachable,
                "paros-journal: controller: hold, the leadership moves"
            );
        }
        Decision::Hold(HoldReason::Matchmakers { .. }) => {
            probe!(
                reachable,
                "paros-journal: controller: hold, the matchmakers"
            );
        }
        Decision::Hold(HoldReason::LeaderBehind { .. }) => {
            probe!(
                reachable,
                "paros-journal: controller: hold, the leader is behind"
            );
        }
        Decision::Hold(HoldReason::Phase1Lost { .. }) => {
            probe!(reachable, "paros-journal: controller: hold, phase 1 lost");
        }
        Decision::Hold(HoldReason::Unsettled) => {
            probe!(reachable, "paros-journal: controller: hold, unsettled");
        }
        Decision::Hold(HoldReason::GcNotEffective { .. }) => {
            probe!(
                reachable,
                "paros-journal: controller: hold, gc not effective"
            );
        }
        Decision::Hold(HoldReason::NoSpare { .. }) => {
            probe!(reachable, "paros-journal: controller: hold, no spare");
        }
        // Rule 13 holds on a grid journal: the configuration with the spare
        // has a column with no fresh member, until the spare or a silent
        // member answers again. On a majority journal it never holds: a
        // majority whose silent member a fresh spare replaces keeps the
        // fresh majority that rule 4 found.
        Decision::Hold(HoldReason::NewConfigurationLost { .. }) => {
            probe!(
                reachable,
                "paros-journal: controller: hold, the target loses a column"
            );
        }
        // Rule 11 holds only for the time that the announcement of a new
        // node takes to reach every member; the move that replaces each
        // silent member asks nothing about the pool of a member that left.
        // The tests of paros-controller reach it with other pools.
        //
        // Item M2 holds only when no matchmaker outside the set in force
        // answers and every stuck member is silent or lost its store: a
        // member that answers gets the set back from a handover of the set
        // to itself. The journal-sim seeds keep a spare matchmaker, so they
        // never hold there. The tests of paros-controller reach the hold.
        // consensus-sim judges an adoption (`retiring`): no journal
        // walk builds a matchmaker that holds a named node retired.
        Decision::Hold(
            HoldReason::SpareNotAdmitted { .. } | HoldReason::NoSpareMatchmaker { .. },
        )
        | Decision::Order(Order::Adopt { .. }) => {}
    }
}

#[cfg(test)]
mod tests {
    use paros_metrics::NoMetrics;
    use std::cell::{Cell, RefCell};
    use std::future::Future;
    use std::io;
    use std::pin::pin;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use paros_consensus::contract::MemStorage;
    use paros_consensus::contract::feedback::{LeaderFeedback, MatchmakerFeedback, NodeFeedback};
    use paros_consensus::journal::JournalId;
    use paros_consensus::membership::{AcceptorConfig, MatchmakerId, MatchmakerSet, QuorumSystem};
    use paros_consensus::{Ballot, ColocatedNode};

    use super::*;

    /// A network that records each packet it sends and delivers nothing.
    /// The host of an address is its part before a `/`.
    #[derive(Default)]
    struct Recording(RefCell<Vec<(Address, Packet)>>, RefCell<BTreeSet<Address>>);

    impl Network for Recording {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.0.borrow_mut().push((to.clone(), packet));
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.split('/').next().unwrap_or_default().to_owned()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }

        fn is_dead(&self, address: &Address) -> bool {
            self.1.borrow().contains(address)
        }
    }

    /// Five nodes, members 1, 2 and 3; nodes 4 and 5 are spares.
    fn journal() -> JournalConfig {
        let nodes = [1, 2, 3, 4, 5].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        JournalConfig::new(JournalId(1), nodes, matchmakers).with_members([1, 2, 3].map(NodeId))
    }

    /// The address of each node of `members`, as a call names them.
    fn addresses(members: &[u64]) -> BTreeMap<NodeId, Address> {
        members
            .iter()
            .map(|n| (NodeId(*n), Address(format!("node-{n}"))))
            .collect()
    }

    const POLICY: Policy = Policy {
        max_age: 4,
        silent_windows: 2,
        install_ticks: 8,
    };

    /// A controller of `config` that heard every node report a whole
    /// store, so that a test of another rule of the spares sees them all.
    fn controller(config: &JournalConfig) -> Controller<'_, Recording> {
        Controller {
            whole: config.nodes.keys().copied().collect(),
            ..fresh_controller(config)
        }
    }

    /// A controller of `config` that heard nothing yet.
    fn fresh_controller(config: &JournalConfig) -> Controller<'_, Recording> {
        Controller {
            next_call: 0,
            ..Controller::new(
                config,
                NodeId(100),
                Address("controller".to_owned()),
                Recording::default(),
                &Counter::default(),
                POLICY,
            )
        }
    }

    /// A random source that counts up from 1.
    #[derive(Default)]
    struct Counter(Cell<u64>);

    impl crate::ports::Random for Counter {
        fn between(&self, low: u64, high: u64) -> u64 {
            self.0.set(self.0.get() + 1);
            low + self.0.get() % (high - low)
        }
    }

    /// The feedback of node `id` just after it booted.
    fn feedback(config: &JournalConfig, id: u64) -> NodeFeedback {
        let storage = MemStorage::new(config.node_config(NodeId(id)));
        ColocatedNode::new(&storage, config.core_limits()).feedback()
    }

    fn majority(members: [u64; 3]) -> AcceptorConfig {
        AcceptorConfig::new(members.map(NodeId).to_vec(), QuorumSystem::Majority)
    }

    /// The first ask number of a controller of a test: the second draw of
    /// [`Counter`].
    const FIRST_ASK: u64 = 2;

    /// The packet of the feedback `feedback` of a node, to the first ask.
    fn node_packet(feedback: NodeFeedback) -> Packet {
        Packet::Feedback {
            ask: FIRST_ASK,
            feedback: Feedback::Node {
                node: Box::new(feedback),
                whole: true,
            },
        }
    }

    /// The packet of the feedback of matchmaker `id` of the first set, which
    /// holds `retired`, to the first ask.
    fn matchmaker_packet(id: u64, retired: &[NodeId]) -> Packet {
        let set = paros_consensus::membership::MatchmakerSet::new(
            paros_consensus::membership::MatchmakerGeneration(0),
            [0, 1, 2].map(MatchmakerId).to_vec(),
        );
        Packet::Feedback {
            ask: FIRST_ASK,
            feedback: Feedback::Matchmaker(Box::new(
                paros_consensus::contract::feedback::MatchmakerFeedback {
                    id: MatchmakerId(id),
                    set,
                    active: true,
                    stopped: false,
                    lost: false,
                    reconfigured: None,
                    registered: None,
                    unretired: None,
                    retired: retired.to_vec(),
                    successor: None,
                },
            )),
        }
    }

    /// Steps `packet` into `controller`.
    fn take(controller: &mut Controller<'_, Recording>, packet: Packet) {
        done(controller.take(packet));
    }

    fn done<F: Future>(future: F) -> F::Output {
        let mut future = pin!(future);
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            std::task::Poll::Ready(output) => output,
            std::task::Poll::Pending => panic!("a send to a recording network is at once"),
        }
    }

    /// A network that shares the record of a [`Recording`] with the test, and
    /// delivers the packets that the test put in `waiting`.
    #[derive(Clone, Default)]
    struct Shared {
        record: Rc<Recording>,
        waiting: Rc<RefCell<Vec<Packet>>>,
    }

    impl Network for Shared {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.record.send(to, packet)
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::poll_fn(|_| match self.waiting.borrow_mut().pop() {
                Some(packet) => Poll::Ready(Ok(packet)),
                None => Poll::Pending,
            })
        }

        fn host(&self, address: &Address) -> String {
            self.record.host(address)
        }

        fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
            self.record.moving(address)
        }

        fn is_dead(&self, address: &Address) -> bool {
            self.record.is_dead(address)
        }
    }

    /// A clock that the test moves by hand.
    #[derive(Clone, Default)]
    struct Hand(Rc<Cell<Duration>>);

    impl Clock for Hand {
        fn now(&self) -> Duration {
            self.0.get()
        }

        fn sleep(&self, duration: Duration) -> impl Future<Output = ()> {
            let end = self.0.get() + duration;
            std::future::poll_fn(move |_| {
                if self.0.get() >= end {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        }
    }

    /// The beats that a controller runs when its task runs again after 100
    /// beats, with a packet that waits in its network or none.
    fn beats_after_a_stall(packet_waits: bool) -> usize {
        let config = journal().with_controllers([(NodeId(100), Address::from("controller"))]);
        let network = Shared::default();
        let clock = Hand::default();
        let mut run = pin!(run_controller(
            &config,
            NodeId(100),
            network.clone(),
            clock.clone(),
            Counter::default(),
            POLICY,
            Observer::of(NoMetrics),
        ));
        let mut poll = || {
            assert!(
                run.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending(),
                "the controller runs until its network stops"
            );
        };
        // Each beat asks each node once.
        let asks_of_node_1 = || {
            let sent = network.record.0.borrow();
            sent.iter()
                .filter(|(to, packet)| {
                    *to == Address::from("node-1") && matches!(packet, Packet::AskFeedback { .. })
                })
                .map(|(_, packet)| packet.clone())
                .collect::<Vec<_>>()
        };
        poll();
        let first = asks_of_node_1();
        assert_eq!(first.len(), 1, "the first beat asks each node once");
        if packet_waits {
            // The controller drops an ask that is for a node.
            network.waiting.borrow_mut().extend(first);
        }
        clock.0.set(config.tunables.controller_tick * 100);
        poll();
        assert!(network.waiting.borrow().is_empty(), "it read its network");
        asks_of_node_1().len() - 1
    }

    /// A controller that stalled (a process that the host paused, a slow
    /// send) skips the beats that it missed, as a node, a matchmaker and a
    /// batcher do (`next_beat_after`). Run in a row, the missed beats age
    /// every feedback of the view and count the patience of a handover
    /// with no read of the network between them.
    #[test]
    fn a_controller_that_stalled_skips_the_beats_that_it_missed() {
        assert_eq!(beats_after_a_stall(false), 1, "the clock wakes it");
        assert_eq!(beats_after_a_stall(true), 1, "a packet wakes it");
    }

    #[test]
    fn a_lost_spare_is_not_offered_until_it_runs_again() {
        let config = journal();
        let mut controller = controller(&config);
        take(
            &mut controller,
            Packet::Feedback {
                ask: FIRST_ASK,
                feedback: Feedback::Lost(NodeId(4)),
            },
        );
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
        // A node that reports as a node again is no longer lost.
        take(&mut controller, node_packet(feedback(&config, 4)));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
    }

    /// A task that knows only lost matchmakers asks the controller, which
    /// passes on the newest that the matchmakers told it, and not the
    /// feedback of each matchmaker that it ever heard.
    #[test]
    fn a_controller_tells_a_task_what_the_matchmakers_said() {
        let config = journal();
        let mut controller = controller(&config);
        let ask = || Packet::AskFeedback {
            reply_to: Address::from("client"),
            ask: 0,
        };
        let answers = |controller: &mut Controller<'_, Recording>| {
            controller.network.0.borrow_mut().clear();
            take(controller, ask());
            let sent = controller.network.0.borrow();
            let to_client = |(to, packet): &(Address, Packet)| match packet {
                Packet::Feedback {
                    ask: 0,
                    feedback: Feedback::Matchmaker(feedback),
                } if *to == Address::from("client") => feedback.id,
                other => panic!("only the feedback of matchmakers: {other:?}"),
            };
            sent.iter().map(to_client).collect::<Vec<_>>()
        };
        assert!(answers(&mut controller).is_empty(), "it heard none yet");
        let at = |round| {
            let config = AcceptorConfig::new(vec![NodeId(1)], QuorumSystem::Majority);
            let ballot = Ballot {
                round,
                ..Ballot::zero()
            };
            Some((ballot, config))
        };
        // Matchmaker 0 has the newest reconfiguration, matchmaker 1 the
        // newest registration, and matchmaker 2 the newest set.
        for (id, generation, reconfigured, registered) in [
            (0, 0, at(5), at(5)),
            (1, 0, at(3), at(9)),
            (2, 1, None, None),
        ] {
            let Packet::Feedback {
                ask,
                feedback: Feedback::Matchmaker(mut feedback),
            } = matchmaker_packet(id, &[])
            else {
                unreachable!("the feedback of a matchmaker");
            };
            feedback.set.generation = MatchmakerGeneration(generation);
            feedback.reconfigured = reconfigured;
            feedback.registered = registered;
            let feedback = Feedback::Matchmaker(feedback);
            take(&mut controller, Packet::Feedback { ask, feedback });
        }
        let each = [0, 1, 2].map(MatchmakerId);
        assert_eq!(answers(&mut controller), each);
        // Matchmaker 0 names the successor of the newest set: matchmaker 2
        // has nothing newer.
        let mut chosen = controller.view.matchmakers()[&MatchmakerId(0)]
            .feedback
            .clone();
        let mut successor = chosen.set.clone();
        successor.generation = MatchmakerGeneration(2);
        chosen.successor = Some(successor);
        controller.view.observe_matchmaker(chosen);
        assert_eq!(answers(&mut controller), [0, 1].map(MatchmakerId));
        // A later answer of matchmaker 2 is the newest in all three.
        let mut newest = controller.view.matchmakers()[&MatchmakerId(2)]
            .feedback
            .clone();
        newest.set.generation = MatchmakerGeneration(3);
        newest.reconfigured = at(10);
        newest.registered = at(10);
        controller.view.observe_matchmaker(newest);
        assert_eq!(answers(&mut controller), [MatchmakerId(2)]);
    }

    /// The answer to a lost task carries old feedback. A controller would
    /// take it for a new one, so it gets none.
    #[test]
    fn a_controller_guides_no_controller() {
        let config = journal().with_controllers([(NodeId(100), Address::from("controller"))]);
        let mut controller = controller(&config);
        take(&mut controller, matchmaker_packet(0, &[]));
        controller.network.0.borrow_mut().clear();
        let ask = Packet::AskFeedback {
            reply_to: Address::from("controller"),
            ask: FIRST_ASK,
        };
        take(&mut controller, ask);
        assert!(controller.network.0.borrow().is_empty());
    }

    /// The controller names the tasks whose machine is dead, those with a store after
    /// a while, also a node and a matchmaker that never announced themselves. A task that
    /// does not answer is not dead.
    #[test]
    fn a_controller_names_the_tasks_whose_machine_is_dead() {
        let mut config = journal()
            .with_batchers(
                ["b-0", "b-1"].map(Address::from),
                ["u-0"].map(Address::from),
            )
            .with_replicas(["r-0", "r-1"].map(Address::from));
        config.tunables.replica_silence = config.tunables.controller_tick * 4;
        let mut controller = controller(&config);
        done(controller.beat(&Counter::default()));
        let new = [Role::Node(NodeId(9)), Role::Matchmaker(MatchmakerId(9))];
        for role in new {
            config.add_task(role, Address::from("dead"));
        }
        controller.network.1 = RefCell::new(["b-1", "r-1", "dead"].map(Address::from).into());
        for beat in 1..=5 {
            let (_, silent) = done(controller.beat(&Counter::default()));
            let mut expected: Silent = [(Role::Batcher(1), 1)].into();
            if beat >= 4 {
                expected.extend([Role::Replica(1), new[0], new[1]].map(|role| (role, 1)));
            }
            assert_eq!(silent, expected, "beat {beat}");
        }
    }

    /// A matchmaker that joined the journal under a new id announces
    /// itself: the controller asks it for feedback from then on, offers it
    /// as a spare matchmaker, and a handover onto it names its address
    /// (#1869 (pool refills)).
    #[test]
    fn a_matchmaker_that_announces_itself_is_asked_and_offered() {
        let config = journal();
        let mut controller = controller(&config);
        let joined = Address::from("mm-9");
        let announce = |at: &Address| Packet::Feedback {
            ask: FIRST_ASK,
            feedback: Feedback::MatchmakerAnnounce {
                matchmaker: MatchmakerId(9),
                at: at.clone(),
            },
        };
        assert!(!controller.spares().matchmakers.contains(&MatchmakerId(9)));
        take(&mut controller, announce(&joined));
        assert_eq!(
            controller.addresses.matchmaker(MatchmakerId(9)),
            Some(&joined)
        );
        // A matchmaker that announces again keeps its address.
        take(&mut controller, announce(&Address::from("elsewhere")));
        assert_eq!(
            controller.addresses.matchmaker(MatchmakerId(9)),
            Some(&joined)
        );
        assert!(controller.spares().matchmakers.contains(&MatchmakerId(9)));
        done(controller.beat(&Counter::default()));
        let asked = controller
            .network
            .0
            .borrow()
            .iter()
            .any(|(to, packet)| *to == joined && matches!(packet, Packet::AskFeedback { .. }));
        assert!(
            asked,
            "the controller asks the matchmaker that announced itself"
        );
    }

    /// A node that joined the journal after the `JournalConfig` of the
    /// controller announces itself: the controller asks it for feedback
    /// from then on, offers it as a spare once it reports a whole store,
    /// and a move onto it names its address (#1869 (pool refills)).
    #[test]
    fn a_node_that_announces_itself_is_asked_and_offered() {
        let config = journal();
        let mut controller = controller(&config);
        let joined = Address::from("node-9");
        take(
            &mut controller,
            Packet::Feedback {
                ask: FIRST_ASK,
                feedback: Feedback::Announce {
                    node: NodeId(9),
                    at: joined.clone(),
                    relayed: false,
                },
            },
        );
        assert_eq!(controller.addresses.get(NodeId(9)), Some(joined.clone()));
        // A node that announces again keeps its address.
        take(
            &mut controller,
            Packet::Feedback {
                ask: FIRST_ASK,
                feedback: Feedback::Announce {
                    node: NodeId(9),
                    at: Address::from("elsewhere"),
                    relayed: false,
                },
            },
        );
        assert_eq!(controller.addresses.get(NodeId(9)), Some(joined.clone()));
        controller.whole.insert(NodeId(9));
        assert!(controller.spare_nodes().contains(&NodeId(9)));
        done(controller.beat(&Counter::default()));
        let asked = controller
            .network
            .0
            .borrow()
            .iter()
            .any(|(to, packet)| *to == joined && matches!(packet, Packet::AskFeedback { .. }));
        assert!(asked, "the controller asks the node that announced itself");
    }

    #[test]
    fn a_spare_replaces_a_member_only_while_it_reports_a_whole_store() {
        let config = journal();
        let mut controller = fresh_controller(&config);
        let offer = |controller: &Controller<'_, Recording>| {
            let spares = controller.spares();
            (spares.nodes, spares.waiting)
        };
        // No node reported a whole store yet: every spare waits, and rule 6
        // retires none of them.
        assert_eq!(offer(&controller), (vec![], vec![NodeId(4), NodeId(5)]));
        take(&mut controller, node_packet(feedback(&config, 4)));
        assert_eq!(offer(&controller), (vec![NodeId(4)], vec![NodeId(5)]));
        // Its scrub found damage: the store opened again, and no pass
        // ended since.
        take(
            &mut controller,
            Packet::Feedback {
                ask: FIRST_ASK,
                feedback: Feedback::Node {
                    node: Box::new(feedback(&config, 4)),
                    whole: false,
                },
            },
        );
        assert_eq!(offer(&controller), (vec![], vec![NodeId(4), NodeId(5)]));
        take(&mut controller, node_packet(feedback(&config, 4)));
        assert_eq!(offer(&controller), (vec![NodeId(4)], vec![NodeId(5)]));
    }

    #[test]
    fn a_spare_that_no_configuration_named_is_offered() {
        let config = journal();
        let mut controller = controller(&config);
        // A spare that hears the floor of the leader reports it like a node
        // that left. It is still a spare.
        let mut spare = feedback(&config, 4);
        spare.retirement_unchecked = Some(Ballot::zero());
        take(&mut controller, node_packet(spare));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
    }

    #[test]
    fn a_spare_on_the_machine_of_a_member_is_not_offered() {
        // Spare 4 shares the machine of member 1; spare 5 has a machine of
        // its own.
        let nodes = [
            (1, "m1/node-1"),
            (2, "m2/node-2"),
            (3, "m3/node-3"),
            (4, "m1/node-4"),
            (5, "m5/node-5"),
        ]
        .map(|(n, address)| (NodeId(n), Address(address.to_owned())));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_members([1, 2, 3].map(NodeId));
        let mut controller = controller(&config);
        // With no fresh feedback, no member is known: both spares stand.
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
        take(&mut controller, node_packet(feedback(&config, 2)));
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
        // A feedback that ages out no longer names the machines.
        for _ in 0..=POLICY.max_age {
            controller.view.tick();
        }
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
    }

    /// The feedback of node `id` leading the configuration `members`.
    fn leader(config: &JournalConfig, id: u64, members: [u64; 3]) -> NodeFeedback {
        let mut leader = feedback(config, id);
        leader.acceptors = majority(members);
        leader.leading = Some(paros_consensus::contract::feedback::LeaderFeedback {
            settled: true,
            prior: Vec::new(),
            prior_cut: 0,
            gc_effective: None,
            missed: Vec::new(),
        });
        leader
    }

    /// The machine of member 3 loses its disk and runs node 9 at the same
    /// address. The controller can hear node 9 first: it must not retire it,
    /// because the machine gets no other node. Once it hears that member 3 is
    /// lost, node 9 may replace it.
    #[test]
    fn a_new_node_on_the_machine_of_a_lost_member_becomes_a_spare() {
        let mut config = journal();
        config
            .nodes
            .insert(NodeId(9), Address("node-3/new".to_owned()));
        let mut controller = controller(&config);
        let floor = Ballot::zero();
        let mut led = leader(&config, 1, [1, 2, 3]);
        if let Some(leading) = &mut led.leading {
            leading.gc_effective = Some(floor);
        }
        take(&mut controller, node_packet(led));
        for member in [2, 3] {
            take(&mut controller, node_packet(feedback(&config, member)));
        }
        for id in [0, 1, 2] {
            take(&mut controller, matchmaker_packet(id, &[]));
        }
        let mut new = feedback(&config, 9);
        new.retirement_unchecked = Some(floor);
        take(&mut controller, node_packet(new));
        assert_eq!(controller.spares().nodes, [NodeId(4), NodeId(5)]);
        assert!(controller.spares().waiting.contains(&NodeId(9)));
        let decision = |controller: &Controller<'_, Recording>| {
            evaluate(&controller.view, &controller.spares(), &controller.policy)
        };
        assert!(
            !matches!(decision(&controller), Decision::Order(Order::Retire { .. })),
            "{:?}",
            decision(&controller)
        );
        take(
            &mut controller,
            Packet::Feedback {
                ask: FIRST_ASK,
                feedback: Feedback::Lost(NodeId(3)),
            },
        );
        assert_eq!(controller.spares().nodes, [4, 5, 9].map(NodeId));
        let Decision::Order(Order::Configure { config, .. }) = decision(&controller) else {
            panic!("{:?}", decision(&controller));
        };
        assert_eq!(config.members(), [1, 2, 9].map(NodeId), "no other answers");
    }

    /// The program wants member 3 out while the controller runs: a spare takes its
    /// place, and the node retires once it is outside.
    #[test]
    fn a_node_that_the_program_wants_out_is_replaced_then_retired() {
        let config = journal();
        let mut controller = fresh_controller(&config);
        let floor = Ballot::zero();
        let led = |members| {
            let mut led = leader(&config, 1, members);
            let leading = led.leading.as_mut().expect("a leader");
            leading.gc_effective = Some(floor);
            led
        };
        let decision = |controller: &Controller<'_, Recording>| {
            evaluate(&controller.view, &controller.spares(), &controller.policy)
        };
        for id in [0, 1, 2] {
            take(&mut controller, matchmaker_packet(id, &[]));
        }
        // The spare says that its store is whole before it is one that can join.
        for id in [2, 3, 4] {
            take(&mut controller, node_packet(feedback(&config, id)));
        }
        take(&mut controller, node_packet(led([1, 2, 3])));
        controller.whole.insert(NodeId(4));
        assert_eq!(decision(&controller), Decision::Steady);
        config.leave_node(NodeId(3));
        let Decision::Order(Order::Configure { config: next, .. }) = decision(&controller) else {
            panic!("{:?}", decision(&controller));
        };
        assert_eq!(next.members(), [1, 2, 4].map(NodeId));
        let mut left = feedback(&config, 3);
        left.acceptors = next;
        left.retirement_unchecked = Some(floor);
        take(&mut controller, node_packet(led([1, 2, 4])));
        take(&mut controller, node_packet(left));
        let retires = Order::Retire {
            node: NodeId(3),
            watermark: floor,
        };
        assert_eq!(decision(&controller), Decision::Order(retires));
    }

    #[test]
    fn a_node_that_left_is_a_spare_again() {
        let config = journal();
        let mut controller = controller(&config);
        take(&mut controller, node_packet(leader(&config, 1, [1, 2, 4])));
        // Node 3 of the first configuration is out of the configuration in
        // force.
        assert_eq!(controller.spare_nodes(), [NodeId(3), NodeId(5)]);
        // Node 4 leaves the configuration: its store is whole, so it is a
        // spare again, whether it voted or not (departure M3).
        take(&mut controller, node_packet(leader(&config, 1, [1, 2, 3])));
        take(&mut controller, node_packet(feedback(&config, 4)));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
    }

    #[test]
    fn a_node_that_left_and_did_not_hear_the_move_is_a_spare_again() {
        let config = journal();
        let mut controller = controller(&config);
        let mut led = leader(&config, 1, [1, 2, 3]);
        led.ballot = Ballot {
            round: 2,
            ..led.ballot
        };
        take(&mut controller, node_packet(led));
        // Node 4 left and still believes the configuration it left, at the
        // lower ballot that it followed.
        let mut left = feedback(&config, 4);
        left.acceptors = majority([1, 2, 4]);
        take(&mut controller, node_packet(left.clone()));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
        // Node 4 campaigns above the leader with that belief: the belief
        // may win, so node 4 is no spare while it campaigns.
        left.ballot = Ballot {
            round: 3,
            ..left.ballot
        };
        take(&mut controller, node_packet(left));
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
    }

    #[test]
    fn a_node_that_left_replaces_no_member_before_it_reports_as_a_spare() {
        let config = journal();
        let mut controller = fresh_controller(&config);
        let mut led = leader(&config, 1, [1, 2, 3]);
        led.ballot = Ballot {
            round: 2,
            ..led.ballot
        };
        led.since = led.ballot;
        let since = led.since;
        take(&mut controller, node_packet(led));
        // Node 4 left and did not hear it: its whole store is the one of a
        // member, and it has read nothing since it left.
        let mut left = feedback(&config, 4);
        left.acceptors = majority([1, 2, 4]);
        take(&mut controller, node_packet(left.clone()));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
        assert_eq!(controller.spares().nodes, []);
        assert_eq!(controller.spares().waiting, [NodeId(4), NodeId(5)]);
        // It hears the configuration in force, and reads its store again.
        left.acceptors = majority([1, 2, 3]);
        left.since = since;
        take(&mut controller, node_packet(left));
        assert_eq!(controller.spares().nodes, [NodeId(4)]);
    }

    #[test]
    fn a_node_that_a_move_of_the_leader_took_out_is_a_spare_again() {
        let config = journal();
        let mut controller = controller(&config);
        let mut led = leader(&config, 1, [1, 2, 3]);
        led.ballot = Ballot {
            step: 2,
            ..led.ballot
        };
        led.since = led.ballot;
        let ballot = led.ballot;
        take(&mut controller, node_packet(led));
        // Node 4 left by a move of the same leader: it follows the
        // leader's ballot and believes the configuration bound before.
        let mut left = feedback(&config, 4);
        left.ballot = ballot;
        left.acceptors = majority([1, 2, 4]);
        left.since = Ballot { step: 1, ..ballot };
        take(&mut controller, node_packet(left.clone()));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
        // A move that the leader started after its feedback reaches node 4
        // at the next step of the ballot: node 4 is a member.
        left.ballot = Ballot { step: 3, ..ballot };
        left.since = left.ballot;
        take(&mut controller, node_packet(left));
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
    }

    #[test]
    fn a_deposed_leader_names_no_spare() {
        let config = journal();
        let mut controller = controller(&config);
        // Node 1 led at round 1 and moved from [1, 2, 4] to [1, 2, 3]: its
        // feedback still reports [1, 2, 4] as a prior configuration.
        let mut deposed = leader(&config, 1, [1, 2, 3]);
        if let Some(leading) = &mut deposed.leading {
            leading.prior = vec![majority([1, 2, 4])];
        }
        take(&mut controller, node_packet(deposed));
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
        // Node 2 leads at round 2 on [1, 2, 3], with the floor past [1, 2, 4].
        let mut led = leader(&config, 2, [1, 2, 3]);
        led.ballot = Ballot {
            round: 2,
            ..led.ballot
        };
        led.since = led.ballot;
        take(&mut controller, node_packet(led));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
    }

    #[test]
    fn a_member_of_the_first_configuration_that_left_is_a_spare_again() {
        let config = journal();
        let mut controller = controller(&config);
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
        let mut led = leader(&config, 2, [2, 3, 4]);
        led.ballot = Ballot {
            round: 2,
            ..led.ballot
        };
        take(&mut controller, node_packet(led));
        // Node 1 left the first configuration and believes it still.
        take(&mut controller, node_packet(feedback(&config, 1)));
        assert_eq!(controller.spare_nodes(), [NodeId(1), NodeId(5)]);
    }

    #[test]
    fn a_spare_that_a_prior_configuration_names_is_not_offered() {
        let config = journal();
        let mut controller = controller(&config);
        let mut moving = leader(&config, 1, [1, 2, 3]);
        if let Some(leading) = &mut moving.leading {
            leading.prior = vec![majority([1, 2, 4])];
        }
        take(&mut controller, node_packet(moving));
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
    }

    #[test]
    fn a_spare_that_only_a_campaign_that_lost_named_stays_a_spare() {
        let config = journal();
        let mut controller = controller(&config);
        // Node 1 campaigned with a target that names node 4 and lost: it
        // believes the target. No leader named node 4 and it never voted
        // (#1718 (a spare stays a spare)).
        let mut candidate = feedback(&config, 1);
        candidate.acceptors = majority([1, 2, 4]);
        take(&mut controller, node_packet(candidate));
        take(&mut controller, node_packet(feedback(&config, 4)));
        // While the candidate believes the target, node 4 shares a machine
        // with a member it reports ([`Controller::member_hosts`]).
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
        // The candidate hears the leader of {1, 2, 3}: node 4 is a spare
        // again.
        take(&mut controller, node_packet(leader(&config, 2, [1, 2, 3])));
        take(&mut controller, node_packet(feedback(&config, 1)));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
    }

    #[test]
    fn a_spare_that_a_matchmaker_holds_retired_is_not_offered() {
        let config = journal();
        let mut controller = controller(&config);
        // Node 4 forgot that a configuration named it, but one matchmaker
        // holds it retired: it is no spare, so rule 6 may finish it.
        take(&mut controller, matchmaker_packet(0, &[NodeId(4)]));
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
    }

    #[test]
    fn a_spare_whose_retirement_was_checked_is_not_offered() {
        let config = journal();
        let mut controller = controller(&config);
        let mut spare = feedback(&config, 5);
        spare.retire_mark.checked = true;
        take(&mut controller, node_packet(spare));
        assert_eq!(controller.spare_nodes(), [NodeId(4)]);
    }

    #[test]
    fn a_feedback_of_a_node_outside_the_journal_is_dropped() {
        let config = journal();
        let mut controller = controller(&config);
        let mut stranger = feedback(&config, 1);
        stranger.id = NodeId(9);
        stranger.acceptors = majority([1, 4, 5]);
        take(&mut controller, node_packet(stranger));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
        assert!(controller.view.nodes().is_empty());
    }

    /// Carries the order of a move onto `members`, fenced at zero, to
    /// node 1.
    fn order(controller: &mut Controller<'_, Recording>, members: [u64; 3]) {
        done(controller.carry(Order::Configure {
            leader: NodeId(1),
            ballot: Ballot::zero(),
            since: Ballot::zero(),
            config: majority(members),
        }));
    }

    /// The asks for feedback that `controller` sent, as (node, ask).
    fn asks(controller: &Controller<'_, Recording>) -> Vec<(String, u64)> {
        controller
            .network
            .0
            .borrow()
            .iter()
            .filter_map(|(to, packet)| match packet {
                Packet::AskFeedback { ask, .. } => Some((to.0.clone(), *ask)),
                _ => None,
            })
            .collect()
    }

    /// The number of the last ask that `controller` sent.
    fn last_ask(controller: &Controller<'_, Recording>) -> u64 {
        asks(controller)
            .last()
            .expect("the booking asks its target")
            .1
    }

    /// The calls that `controller` sent, as (node, id, call).
    fn calls(controller: &Controller<'_, Recording>) -> Vec<(String, u64, ClientCall)> {
        controller
            .network
            .0
            .borrow()
            .iter()
            .filter_map(|(to, packet)| match packet {
                Packet::Call { id, call, .. } => Some((to.0.clone(), *id, call.clone())),
                _ => None,
            })
            .collect()
    }

    /// Steps the feedback of node `id`, to the ask `ask`.
    fn answer(controller: &mut Controller<'_, Recording>, id: u64, ask: u64) {
        let config = controller.config;
        take(
            controller,
            Packet::Feedback {
                ask,
                feedback: Feedback::Node {
                    node: Box::new(feedback(config, id)),
                    whole: true,
                },
            },
        );
    }

    /// Orders a move onto `members`, and answers its ask from every
    /// member: the id of the call that then leaves.
    fn order_proven(controller: &mut Controller<'_, Recording>, members: [u64; 3]) -> u64 {
        order(controller, members);
        let ask = last_ask(controller);
        for id in members {
            answer(controller, id, ask);
        }
        let (to, id, call) = calls(controller).pop().expect("a call");
        assert_eq!(to, "node-1");
        assert_eq!(
            call,
            ClientCall::Reconfigure {
                since: Ballot::zero(),
                members: members.map(NodeId).to_vec(),
                addresses: addresses(&members),
            }
        );
        id
    }

    #[test]
    fn a_move_leaves_once_a_quorum_of_its_target_answered_since_the_booking() {
        let config = journal();
        let mut controller = controller(&config);
        order(&mut controller, [1, 2, 4]);
        // The booking asks each member of the target, and sends no call yet.
        let sent = asks(&controller);
        let targets: Vec<&str> = sent.iter().map(|(to, _)| to.as_str()).collect();
        assert_eq!(targets, ["node-1", "node-2", "node-4"]);
        let ask = sent[0].1;
        assert!(sent.iter().all(|(_, each)| *each == ask), "one ask");
        // The same order again waits for the same answers.
        order(&mut controller, [1, 2, 4]);
        assert_eq!(asks(&controller).len(), 3);
        // A late answer to an ask before the booking, and an answer of a
        // node outside the target, prove nothing.
        answer(&mut controller, 1, ask);
        answer(&mut controller, 2, ask - 1);
        answer(&mut controller, 3, ask);
        assert_eq!(calls(&controller).len(), 0);
        // A second member answers the ask of the booking: a quorum of the
        // target runs, and the call leaves.
        answer(&mut controller, 4, ask);
        assert_eq!(calls(&controller).len(), 1);
        // An order of the proven target again goes at once.
        order(&mut controller, [1, 2, 4]);
        assert_eq!(calls(&controller).len(), 2);
    }

    #[test]
    fn an_answer_to_a_later_beat_ask_proves_and_one_above_the_last_ask_does_not() {
        let config = journal();
        let mut controller = controller(&config);
        order(&mut controller, [1, 2, 4]);
        let ask = last_ask(&controller);
        // A number above every ask this run sent comes from another run.
        answer(&mut controller, 1, ask + 1);
        answer(&mut controller, 2, ask + 1);
        assert_eq!(calls(&controller).len(), 0);
        // The ask of the next beat asks the target again: its answers count.
        controller.asked += 1;
        answer(&mut controller, 1, ask + 1);
        assert_eq!(calls(&controller).len(), 0);
        answer(&mut controller, 4, ask);
        assert_eq!(calls(&controller).len(), 1);
    }

    #[test]
    fn an_answer_to_an_ask_before_the_booking_of_a_target_proves_nothing_for_it() {
        let config = journal();
        let mut controller = controller(&config);
        order(&mut controller, [1, 2, 4]);
        let first = last_ask(&controller);
        // The rules choose another spare before the answers come.
        order(&mut controller, [1, 2, 5]);
        let second = last_ask(&controller);
        assert!(second > first);
        // Answers to the ask of the first target do not count for the second.
        answer(&mut controller, 1, first);
        answer(&mut controller, 2, first);
        assert_eq!(calls(&controller).len(), 0);
        answer(&mut controller, 1, second);
        answer(&mut controller, 5, second);
        let [(_, _, call)] = calls(&controller).try_into().expect("one call");
        assert_eq!(
            call,
            ClientCall::Reconfigure {
                since: Ballot::zero(),
                members: [1, 2, 5].map(NodeId).to_vec(),
                addresses: addresses(&[1, 2, 5]),
            }
        );
    }

    /// The mark of item M2 with no leader does not count item M1, which
    /// names the set in force too while a majority still serves it.
    #[test]
    fn a_handover_that_finishes_a_stopped_set_replaces_no_stuck_member() {
        let set = MatchmakerSet::new(
            MatchmakerGeneration(0),
            [0, 1, 2].map(MatchmakerId).to_vec(),
        );
        let order = Decision::Order(Order::RunHandover {
            set: set.clone(),
            target: [0, 1, 3].map(MatchmakerId).to_vec(),
        });
        let serves = |id: u64, active: bool| MatchmakerFeedback {
            id: MatchmakerId(id),
            set: set.clone(),
            active,
            stopped: !active,
            successor: None,
            lost: false,
            retired: Vec::new(),
            reconfigured: None,
            registered: None,
            unretired: None,
        };
        let mut view = View::new();
        view.observe_matchmaker(serves(0, true));
        view.observe_matchmaker(serves(1, true));
        let replaces =
            |view: &View, decision: &Decision| replaces_for_campaigns(view, &POLICY, decision);
        assert_eq!(replaces(&view, &order), Some(Campaigns::NoLeader));
        let mut led = view.clone();
        led.observe_node(leader(&journal(), 1, [1, 2, 3]));
        assert_eq!(replaces(&led, &order), None, "a leader");
        let mut campaign = leader(&journal(), 2, [1, 2, 3]);
        campaign.leading = None;
        campaign.ballot.round += 1;
        led.observe_node(campaign);
        assert_eq!(replaces(&led, &order), Some(Campaigns::AboveTheLeader));
        assert_eq!(replaces(&view, &Decision::Steady), None);
        view.observe_matchmaker(serves(2, false));
        assert_eq!(replaces(&view, &order), None, "item M1");
    }

    /// The decision that orders the move onto `members`, as [`order`] does.
    fn configure(members: [u64; 3]) -> Decision {
        Decision::Order(Order::Configure {
            leader: NodeId(1),
            ballot: Ballot::zero(),
            since: Ballot::zero(),
            config: majority(members),
        })
    }

    /// Decisions that can take the place of a move for a beat: a hold, a
    /// `Publish`, a retirement, and the move onto another spare.
    fn turns() -> [Decision; 4] {
        let set = MatchmakerSet::new(
            MatchmakerGeneration(1),
            [0, 1, 2].map(MatchmakerId).to_vec(),
        );
        [
            Decision::Hold(HoldReason::NoLeader),
            Decision::Order(Order::Publish {
                set,
                to: Learner::Matchmaker(MatchmakerId(0)),
            }),
            Decision::Order(Order::Retire {
                node: NodeId(5),
                watermark: Ballot::zero(),
            }),
            configure([1, 2, 5]),
        ]
    }

    /// The moves that `controller` called, by target.
    fn moves(controller: &Controller<'_, Recording>) -> Vec<Vec<NodeId>> {
        let target = |(_, _, call)| match call {
            ClientCall::Reconfigure { members, .. } => Some(members),
            _ => None,
        };
        calls(controller).into_iter().filter_map(target).collect()
    }

    #[test]
    fn a_proof_stands_while_the_rules_turn_and_its_move_leaves_at_the_next_order() {
        for turn in turns() {
            let config = journal();
            let mut controller = controller(&config);
            order(&mut controller, [1, 2, 4]);
            let ask = last_ask(&controller);
            done(controller.follow(turn.clone()));
            // The quorum answers meanwhile: the move does not leave.
            answer(&mut controller, 1, ask);
            answer(&mut controller, 4, ask);
            assert_eq!(moves(&controller).len(), 0, "{turn:?}");
            // The rules order the move again: it leaves with no new ask.
            let sent = asks(&controller).len();
            done(controller.follow(configure([1, 2, 4])));
            assert_eq!(moves(&controller), [[1, 2, 4].map(NodeId)], "{turn:?}");
            assert_eq!(asks(&controller).len(), sent, "{turn:?}");
        }
    }

    /// The answer that proves the target can take back the report that chose
    /// the spare: the node says that it is a member, that it knows of damage, or
    /// that its store is lost. The move does not leave on it, and leaves once the
    /// node says again as a spare that its store is whole.
    #[test]
    fn a_move_leaves_only_while_the_spare_reports_a_whole_store() {
        let config = journal();
        let mut member = feedback(&config, 4);
        member.acceptors = majority([1, 2, 4]);
        let says = |node, whole| Feedback::Node {
            node: Box::new(node),
            whole,
        };
        for back in [
            says(member, true),
            says(feedback(&config, 4), false),
            Feedback::Lost(NodeId(4)),
        ] {
            let mut controller = fresh_controller(&config);
            take(&mut controller, node_packet(feedback(&config, 4)));
            order(&mut controller, [1, 2, 4]);
            let ask = last_ask(&controller);
            answer(&mut controller, 1, ask);
            let feedback = back.clone();
            take(&mut controller, Packet::Feedback { ask, feedback });
            answer(&mut controller, 2, ask);
            assert_eq!(moves(&controller).len(), 0, "{back:?}");
            if back == Feedback::Lost(NodeId(4)) {
                continue;
            }
            answer(&mut controller, 4, ask);
            assert_eq!(moves(&controller), [[1, 2, 4].map(NodeId)], "{back:?}");
        }
    }

    /// Node 3, a member of the first configuration, left it. The leader loses its
    /// store before the call leaves, and with it the configuration in force.
    #[test]
    fn a_move_does_not_leave_once_its_leader_lost_its_store() {
        let config = journal();
        let mut controller = controller(&config);
        take(&mut controller, node_packet(leader(&config, 1, [1, 2, 4])));
        order(&mut controller, [1, 2, 3]);
        let ask = last_ask(&controller);
        let lost = Feedback::Lost(NodeId(1));
        let left = Feedback::Node {
            node: Box::new(feedback(&config, 3)),
            whole: false,
        };
        for feedback in [lost, left] {
            take(&mut controller, Packet::Feedback { ask, feedback });
        }
        answer(&mut controller, 2, ask);
        assert_eq!(moves(&controller).len(), 0);
    }

    /// The leader can report a later configuration, or an older one after a
    /// restart: the move is fenced by neither.
    #[test]
    fn a_move_does_not_leave_once_its_leader_reports_another_one() {
        let ballot = |step| Ballot {
            step,
            ..Ballot::zero()
        };
        let config = journal();
        for (step, sent) in [(1, 0), (2, 1), (3, 0)] {
            let mut controller = controller(&config);
            done(controller.carry(Order::Configure {
                leader: NodeId(1),
                ballot: ballot(2),
                since: ballot(2),
                config: majority([1, 2, 4]),
            }));
            let ask = last_ask(&controller);
            let mut led = leader(&config, 1, [1, 2, 3]);
            led.since = ballot(step);
            let feedback = Feedback::Node {
                node: Box::new(led),
                whole: true,
            };
            take(&mut controller, Packet::Feedback { ask, feedback });
            answer(&mut controller, 2, ask);
            answer(&mut controller, 4, ask);
            assert_eq!(moves(&controller).len(), sent, "{step}");
        }
    }

    #[test]
    fn an_answer_that_is_not_fresh_any_more_proves_nothing() {
        let config = journal();
        let mut controller = controller(&config);
        order(&mut controller, [1, 2, 4]);
        let ask = last_ask(&controller);
        answer(&mut controller, 1, ask);
        for _ in 0..=controller.policy.max_age {
            controller.view.tick();
        }
        // Only the answer of node 2 is fresh.
        answer(&mut controller, 2, ask);
        assert_eq!(calls(&controller).len(), 0);
        // The answer of node 2 goes with its store: only node 1 proves.
        let feedback = Feedback::Lost(NodeId(2));
        take(&mut controller, Packet::Feedback { ask, feedback });
        answer(&mut controller, 1, ask);
        assert_eq!(calls(&controller).len(), 0);
        answer(&mut controller, 4, ask);
        assert_eq!(calls(&controller).len(), 1);
    }

    /// Runs 100 beats of a journal whose member 3 is dead. `heard(beat)` names
    /// the nodes whose answer to the ask of `late` beats before arrives after
    /// each beat, besides the leader's. Returns the targets of the moves called.
    fn moves_of(
        max_age: u64,
        late: usize,
        retire: Option<NodeId>,
        heard: impl Fn(usize) -> Vec<u64>,
    ) -> Vec<Vec<NodeId>> {
        let config = journal();
        let mut controller = controller(&config);
        controller.policy.max_age = max_age;
        controller.held_retired.extend(retire);
        let mut sent = Vec::new();
        for beat in 0..100_usize {
            done(controller.beat(&Counter::default()));
            sent.push(controller.asked);
            sees_the_first_set(&mut controller, &config);
            let Some(ask) = beat.checked_sub(late).map(|at| sent[at]) else {
                continue;
            };
            let mut leader = feedback(&config, 1);
            leader.leading = Some(LeaderFeedback {
                settled: true,
                prior: Vec::new(),
                prior_cut: 0,
                gc_effective: Some(Ballot::zero()),
                missed: vec![(NodeId(3), 9)],
            });
            let others = heard(beat).into_iter().map(|id| feedback(&config, id));
            for mut node in std::iter::once(leader).chain(others) {
                node.retirement_unchecked = (retire == Some(node.id)).then(Ballot::zero);
                take(
                    &mut controller,
                    Packet::Feedback {
                        ask,
                        feedback: Feedback::Node {
                            node: Box::new(node),
                            whole: true,
                        },
                    },
                );
            }
        }
        moves(&controller)
    }

    #[test]
    fn slow_answers_prove_a_move() {
        for late in [0, 1, 8, 20] {
            let moves = moves_of(8, late, None, |_| vec![2, 4, 5]);
            assert!(
                moves.contains(&[1, 2, 4].map(NodeId).to_vec()),
                "{late}: {moves:?}"
            );
        }
    }

    #[test]
    fn a_view_that_turns_at_each_beat_still_moves() {
        let spare_4_at_even_beats = |other: &'static [u64]| {
            move |beat: usize| {
                let spare: &[u64] = if beat.is_multiple_of(2) { &[4] } else { other };
                [&[2], spare].concat()
            }
        };
        let first = |moves: Vec<Vec<NodeId>>| moves.first().cloned();
        let [onto_4, onto_5] = [4, 5].map(|spare| Some([1, 2, spare].map(NodeId).to_vec()));
        // The rules turn between the move and a hold.
        assert_eq!(
            first(moves_of(1, 1, None, spare_4_at_even_beats(&[]))),
            onto_4
        );
        // Between two spares.
        assert_eq!(
            first(moves_of(1, 1, None, spare_4_at_even_beats(&[5]))),
            onto_5
        );
        // Between the move and the retirement of node 5.
        let retiring = |beat| [spare_4_at_even_beats(&[])(beat), vec![5]].concat();
        assert_eq!(first(moves_of(1, 1, Some(NodeId(5)), retiring)), onto_4);
    }

    #[test]
    fn a_feedback_older_than_the_last_one_of_its_sender_is_dropped() {
        let config = journal();
        let mut controller = controller(&config);
        controller.asked = FIRST_ASK + 1;
        let lost = |ask| Packet::Feedback {
            ask,
            feedback: Feedback::Lost(NodeId(4)),
        };
        take(&mut controller, lost(FIRST_ASK + 1));
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
        // The answer of node 4 to the ask before, from before its disk was
        // lost, lands after it.
        answer(&mut controller, 4, FIRST_ASK);
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
        // An answer to an ask of another run, below or above this run's,
        // from a node not heard yet.
        answer(&mut controller, 5, FIRST_ASK - 1);
        answer(&mut controller, 5, FIRST_ASK + 2);
        assert!(!controller.view.nodes().contains_key(&NodeId(5)));
        // Another sender keeps its own order.
        answer(&mut controller, 5, FIRST_ASK);
        assert!(controller.view.nodes().contains_key(&NodeId(5)));
    }

    #[test]
    fn a_late_feedback_of_a_matchmaker_is_dropped() {
        let config = journal();
        let mut controller = controller(&config);
        sees_the_first_set(&mut controller, &config);
        controller.asked = FIRST_ASK + 1;
        let id = MatchmakerId(0);
        let serves = controller.view.matchmakers()[&id].feedback.clone();
        assert!(serves.active);
        let mut stopped = serves.clone();
        stopped.active = false;
        stopped.stopped = true;
        for (ask, feedback) in [(FIRST_ASK + 1, stopped.clone()), (FIRST_ASK, serves)] {
            take(
                &mut controller,
                Packet::Feedback {
                    ask,
                    feedback: Feedback::Matchmaker(Box::new(feedback)),
                },
            );
        }
        assert_eq!(controller.view.matchmakers()[&id].feedback, stopped);
    }

    /// A ballot of node 1 at round 2, above the zero fence of [`order`].
    fn later() -> Ballot {
        Ballot {
            round: 2,
            node: NodeId(1),
            step: 0,
        }
    }

    /// Rule 1b, carried: the adoption asks the members of the target,
    /// leaves once a quorum of them answered, goes to the node whose
    /// campaign it replaces with the configuration whole, and is not
    /// dropped by the fence of a leader read above its registration (an
    /// old registration is no leader fence). The node's answer ends it.
    #[test]
    fn an_adoption_is_proven_sent_to_its_node_and_ended_by_the_answer() {
        let config = journal();
        let mut controller = controller(&config);
        // An old leader at a later fence is in the view: it bounds every
        // reconfiguration, not an adoption.
        let mut leader = feedback(&config, 2);
        leader.since = later();
        leader.leading = Some(LeaderFeedback {
            settled: true,
            prior: Vec::new(),
            prior_cut: 0,
            gc_effective: None,
            missed: Vec::new(),
        });
        take(&mut controller, node_packet(leader));
        controller.pass_leader_fence();
        // The old leader goes silent: no fresh leader stands.
        controller.view = View::new();
        let adopted = majority([1, 2, 4]);
        let bound = Bound::Heard(Ballot::zero());
        done(controller.carry(Order::Adopt {
            node: NodeId(3),
            bound,
            at: Ballot::zero(),
            config: adopted.clone(),
        }));
        assert!(calls(&controller).is_empty(), "no call before the proof");
        let ask = last_ask(&controller);
        answer(&mut controller, 1, ask);
        answer(&mut controller, 2, ask);
        let (to, id, call) = calls(&controller).pop().expect("the adoption leaves");
        assert_eq!(to, "node-3");
        assert_eq!(
            call,
            ClientCall::Adopt {
                bound,
                at: Ballot::zero(),
                config: Box::new(adopted.clone()),
            }
        );
        assert!(
            controller
                .adoptions
                .contains(&(Ballot::zero(), adopted.members().to_vec()))
        );
        take(
            &mut controller,
            Packet::Answer {
                id,
                answer: ClientAnswer::Adopted,
            },
        );
        assert!(
            controller.adoptions.is_empty(),
            "the answer ends the adoption"
        );
        assert!(controller.adopting.is_none());
        assert!(
            controller.called.is_empty(),
            "the rules may give the adoption again from a fresh view"
        );
    }

    /// A fresh leader ends an adoption in flight only once no fresh node
    /// is above it: a node above it refuses its beats, so its campaign
    /// configuration is not replaced (rule 1b while rule 2 holds).
    #[test]
    fn a_fresh_leader_below_a_fresh_node_keeps_the_adoption() {
        let config = journal();
        let mut controller = controller(&config);
        let adopted = majority([1, 2, 4]);
        done(controller.carry(Order::Adopt {
            node: NodeId(3),
            bound: Bound::Heard(Ballot::zero()),
            at: Ballot::zero(),
            config: adopted.clone(),
        }));
        let target = (Ballot::zero(), adopted.members().to_vec());
        assert!(controller.adoptions.contains(&target));
        let mut leader = feedback(&config, 1);
        leader.ballot = later();
        leader.leading = Some(LeaderFeedback {
            settled: true,
            prior: Vec::new(),
            prior_cut: 0,
            gc_effective: None,
            missed: Vec::new(),
        });
        take(&mut controller, node_packet(leader));
        let mut above = feedback(&config, 3);
        above.ballot = Ballot {
            round: 9,
            node: NodeId(3),
            step: 0,
        };
        take(&mut controller, node_packet(above));
        controller.pass_leader_fence();
        assert!(
            controller.adoptions.contains(&target),
            "a node above the leader keeps the adoption"
        );
        let mut follows = feedback(&config, 3);
        follows.ballot = later();
        take(&mut controller, node_packet(follows));
        controller.pass_leader_fence();
        assert!(
            controller.adoptions.is_empty(),
            "a leader that no node is above ends it"
        );
    }

    #[test]
    fn a_move_fenced_below_a_fence_ordered_at_is_never_called_again() {
        let config = journal();
        let mut controller = controller(&config);
        // A move fenced at zero is proven, and its call leaves.
        order_proven(&mut controller, [1, 2, 4]);
        let called = calls(&controller).len();
        // The rules order a move at a later fence.
        done(controller.carry(Order::Configure {
            leader: NodeId(1),
            ballot: later(),
            since: later(),
            config: majority([1, 2, 5]),
        }));
        let asked = asks(&controller).len();
        // A stale view orders the move at zero again: its target was
        // called, but the fence is passed, so no call leaves.
        order(&mut controller, [1, 2, 4]);
        assert_eq!(calls(&controller).len(), called, "no call of a passed move");
        // A new target at zero is not booked: it asks nothing.
        order(&mut controller, [1, 2, 3]);
        assert_eq!(asks(&controller).len(), asked, "no ask of a passed move");
    }

    #[test]
    fn a_move_fenced_below_the_fence_of_a_leader_in_the_view_is_never_booked() {
        let config = journal();
        let mut controller = controller(&config);
        // Node 2 leads at a later fence; this controller ordered nothing.
        let mut leader = feedback(&config, 2);
        leader.since = later();
        leader.leading = Some(LeaderFeedback {
            settled: true,
            prior: Vec::new(),
            prior_cut: 0,
            gc_effective: None,
            missed: Vec::new(),
        });
        take(&mut controller, node_packet(leader));
        controller.pass_leader_fence();
        // A deposed leader still reports it leads at zero: a move at zero
        // is not booked, so it asks nothing and sends no call.
        order(&mut controller, [1, 2, 4]);
        assert!(asks(&controller).is_empty(), "no ask of a passed move");
        assert!(calls(&controller).is_empty(), "no call of a passed move");
    }

    #[test]
    fn a_later_fence_ends_the_bookings_below_it() {
        let config = journal();
        let mut controller = controller(&config);
        order_proven(&mut controller, [1, 2, 4]);
        order(&mut controller, [1, 3, 5]);
        let target = |members: [u64; 3]| (Ballot::zero(), members.map(NodeId).to_vec());
        // The move whose call left is not booked any more: it is called.
        assert!(controller.booked.keys().eq([&target([1, 3, 5])]));
        assert!(controller.called.keys().eq([&target([1, 2, 4])]));
        let mut leader = feedback(&config, 3);
        leader.since = later();
        leader.leading = Some(LeaderFeedback {
            settled: true,
            prior: Vec::new(),
            prior_cut: 0,
            gc_effective: None,
            missed: Vec::new(),
        });
        take(&mut controller, node_packet(leader));
        controller.pass_leader_fence();
        assert!(controller.booked.is_empty() && controller.called.is_empty());
    }

    /// On a 2x3 grid a whole row is a Phase-1 quorum, but the target
    /// tolerates one failure only: a move leaves once all but one member
    /// answered, the spare that it adds among them, and a move called again
    /// books with the same answers.
    #[test]
    fn a_grid_move_leaves_once_all_but_the_failures_it_tolerates_answered() {
        let nodes = (1..=8).map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let grid = QuorumSystem::Grid { rows: 2, cols: 3 };
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_members((1..=6).map(NodeId))
            .with_quorum(grid);
        let mut controller = controller(&config);
        let members = [1, 2, 3, 4, 5, 7];
        let target = AcceptorConfig::new(members.map(NodeId).to_vec(), grid);
        let carry = |controller: &mut Controller<'_, Recording>| {
            done(controller.carry(Order::Configure {
                leader: NodeId(1),
                ballot: Ballot::zero(),
                since: Ballot::zero(),
                config: target.clone(),
            }));
        };
        carry(&mut controller);
        let ask = last_ask(&controller);
        // Four answers hold a whole row, but leave two members silent.
        for id in [1, 2, 3, 4] {
            answer(&mut controller, id, ask);
        }
        assert_eq!(calls(&controller).len(), 0, "two silent members of a grid");
        // The answer of the spare leaves one member silent: the call leaves,
        // and the move keeps the members that answered.
        answer(&mut controller, 7, ask);
        assert_eq!(calls(&controller).len(), 1);
        let proven: BTreeSet<NodeId> = [1, 2, 3, 4, 7].map(NodeId).into_iter().collect();
        let key = (Ballot::zero(), members.map(NodeId).to_vec());
        assert_eq!(controller.called.get(&key), Some(&proven));
        // An order of it again goes at once, with no new ask.
        let sent = asks(&controller).len();
        carry(&mut controller);
        assert_eq!(asks(&controller).len(), sent);
        assert_eq!(calls(&controller).len(), 2);
        assert_eq!(controller.called.get(&key), Some(&proven));
    }

    /// A spare that did not answer since the booking may have lost its
    /// store (its disk wiped while its last report is still fresh): a move
    /// onto it waits, also when the rest of the target answered, so that the
    /// failure that the grid tolerates stays for the members.
    #[test]
    fn a_grid_move_waits_for_the_spare_that_it_adds() {
        let nodes = (1..=8).map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let grid = QuorumSystem::Grid { rows: 2, cols: 3 };
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_members((1..=6).map(NodeId))
            .with_quorum(grid);
        let mut controller = controller(&config);
        let members = [1, 2, 3, 4, 5, 7];
        done(controller.carry(Order::Configure {
            leader: NodeId(1),
            ballot: Ballot::zero(),
            since: Ballot::zero(),
            config: AcceptorConfig::new(members.map(NodeId).to_vec(), grid),
        }));
        let ask = last_ask(&controller);
        for id in [1, 2, 3, 4, 5] {
            answer(&mut controller, id, ask);
        }
        assert_eq!(calls(&controller).len(), 0, "the spare 7 is silent");
        answer(&mut controller, 7, ask);
        assert_eq!(calls(&controller).len(), 1);
    }

    #[test]
    fn a_target_whose_call_left_needs_no_new_proof() {
        let config = journal();
        let mut controller = controller(&config);
        order_proven(&mut controller, [1, 2, 4]);
        // A second target is proven, then the rules order the first again.
        order(&mut controller, [1, 2, 5]);
        let ask = last_ask(&controller);
        for id in [1, 2, 5] {
            answer(&mut controller, id, ask);
        }
        assert_eq!(calls(&controller).len(), 2);
        let sent = asks(&controller).len();
        order(&mut controller, [1, 2, 4]);
        assert_eq!(asks(&controller).len(), sent);
        assert_eq!(calls(&controller).len(), 3);
    }

    #[test]
    fn a_reconfiguration_refused_as_retired_drops_its_spare() {
        let config = journal();
        let mut controller = controller(&config);
        let id = order_proven(&mut controller, [1, 2, 4]);
        // Another refusal, or an answer to another call, changes nothing:
        // the next feedback shows what the order did.
        let refusal = |id, refusal| Packet::Answer {
            id,
            answer: ClientAnswer::ChangeRefused(refusal),
        };
        take(&mut controller, refusal(id, ChangeRefusal::Moving));
        take(&mut controller, refusal(id + 1, ChangeRefusal::Retired));
        assert_eq!(controller.spare_nodes(), [NodeId(4), NodeId(5)]);
        // The matchmakers hold node 4 retired: the rules get node 5 next.
        take(&mut controller, refusal(id, ChangeRefusal::Retired));
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
    }

    #[test]
    fn a_refused_move_of_two_spares_drops_the_retired_one_only() {
        let config = journal();
        let mut controller = controller(&config);
        let refuse = |controller: &mut Controller<_>, adds: [u64; 2]| {
            controller.last_order = Some((7, adds.map(NodeId).to_vec()));
            let answer = ClientAnswer::ChangeRefused(ChangeRefusal::Retired);
            take(controller, Packet::Answer { id: 7, answer });
        };
        // The refusal does not say which one is retired: one of them stays.
        refuse(&mut controller, [4, 5]);
        assert_eq!(controller.spare_nodes(), [NodeId(5)]);
        // Node 5 is in both refused sets, so node 4 is a spare again.
        refuse(&mut controller, [5, 6]);
        assert_eq!(controller.spare_nodes(), [NodeId(4)]);
        // A matchmaker holds node 5 retired: that explains both refusals.
        controller.held_retired.insert(NodeId(5));
        let suspects = controller.refused_spares(|id| *id == NodeId(5));
        assert!(suspects.is_empty());
        assert_eq!(controller.spare_nodes(), [NodeId(4)]);
    }

    #[test]
    fn two_retired_spares_never_hide_the_good_one() {
        // Node 4 is good, 5 and 6 are retired, and moves of two and of one
        // come in turn: node 4 is in as many refused sets as each of them.
        let config = journal();
        let mut controller = controller(&config);
        for adds in [&[4, 5][..], &[5], &[4, 6], &[6]] {
            controller
                .refused
                .insert(adds.iter().copied().map(NodeId).collect());
        }
        let retired = [5, 6].map(NodeId).into();
        assert_eq!(controller.refused_spares(|_| false), retired);
        assert_eq!(controller.spare_nodes(), [NodeId(4)]);
    }

    #[test]
    fn a_reconfiguration_refused_as_retired_drops_a_node_of_the_first_configuration() {
        let config = journal();
        let mut controller = controller(&config);
        // Node 3 of the first configuration left: it is a spare again.
        take(&mut controller, node_packet(leader(&config, 1, [1, 2, 4])));
        assert_eq!(controller.spare_nodes(), [NodeId(3), NodeId(5)]);
        let id = order_proven(&mut controller, [1, 2, 3]);
        take(
            &mut controller,
            Packet::Answer {
                id,
                answer: ClientAnswer::ChangeRefused(ChangeRefusal::Retired),
            },
        );
        assert!(!controller.spare_nodes().contains(&NodeId(3)));
    }

    #[test]
    fn a_late_refusal_to_an_order_of_an_earlier_run_drops_no_spare() {
        let config = journal();
        // The first run of the controller sends an order that adds node 4,
        // and stops before the refusal comes back.
        let mut first = Controller {
            next_call: first_call(&Fixed(3)),
            ..controller(&config)
        };
        let old = order_proven(&mut first, [1, 2, 4]);
        // The controller restarts at the same address, with no memory, and
        // orders a move onto node 5.
        let mut second = Controller {
            next_call: first_call(&Fixed(1 << 40)),
            ..controller(&config)
        };
        order_proven(&mut second, [1, 2, 5]);
        // The refusal of the first run's order reaches the second run: it
        // says nothing of node 5.
        take(
            &mut second,
            Packet::Answer {
                id: old,
                answer: ClientAnswer::ChangeRefused(ChangeRefusal::Retired),
            },
        );
        assert_eq!(second.spare_nodes(), [NodeId(4), NodeId(5)]);
    }

    #[test]
    fn each_run_draws_its_first_call_id() {
        // `Fixed` checks that the draw spans the lower half of the ids, so
        // the calls of a run have the upper half to count up into.
        let draws = [7u64, 1 << 41].map(|draw| first_call(&Fixed(draw)));
        assert_eq!(draws, [7, 1 << 41]);
    }

    /// A random source that draws `self.0` and checks that it is asked for
    /// the range of the first call ids.
    struct Fixed(u64);

    impl crate::ports::Random for Fixed {
        fn between(&self, low: u64, high: u64) -> u64 {
            assert_eq!((low, high), (0, FIRST_CALLS), "the range of first ids");
            assert!(self.0 < high, "a draw inside the range");
            self.0
        }
    }

    #[test]
    fn a_retirement_goes_to_the_node() {
        let config = journal();
        let mut controller = controller(&config);
        done(controller.carry(Order::Retire {
            node: NodeId(3),
            watermark: Ballot::zero(),
        }));
        let sent = controller.network.0.borrow();
        let [(to, Packet::Call { call, .. })] = sent.as_slice() else {
            panic!("one call to the node: {sent:?}");
        };
        assert_eq!(to.0, "node-3");
        assert_eq!(*call, ClientCall::Retire);
        assert!(controller.last_order.is_none());
    }

    /// `controller` with the feedback of matchmakers 0, 1 and 2 of the
    /// first set, which serve generation 0.
    fn sees_the_first_set(controller: &mut Controller<'_, Recording>, config: &JournalConfig) {
        for id in [0, 1, 2].map(MatchmakerId) {
            let image = paros_consensus::matchmaker::MemRegistry::formatted();
            let core = paros_consensus::Matchmaker::new(
                &config.matchmaker_config(id),
                &image,
                config.core_limits(),
            );
            controller.view.observe_matchmaker(core.feedback());
        }
    }

    fn hand_over_call(id: u64) -> Packet {
        Packet::Call {
            reply_to: Address::from("operator"),
            id,
            call: ClientCall::HandOver {
                generation: MatchmakerGeneration(0),
                matchmakers: [0, 1, 2].map(MatchmakerId).to_vec(),
            },
        }
    }

    fn answers(controller: &Controller<'_, Recording>) -> Vec<ClientAnswer> {
        controller
            .network
            .0
            .borrow()
            .iter()
            .filter_map(|(_, packet)| match packet {
                Packet::Answer { answer, .. } => Some(answer.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_handover_call_below_a_generation_that_a_node_reported_is_stale() {
        let config = journal();
        let mut controller = controller(&config);
        sees_the_first_set(&mut controller, &config);
        // A node believes generation 1: a handover ran that the feedback of
        // the matchmakers does not show yet.
        controller.view.observe_node(NodeFeedback {
            matchmakers: Some(MatchmakerGeneration(1)),
            ..feedback(&config, 1)
        });
        take(&mut controller, hand_over_call(1));
        assert_eq!(
            answers(&controller),
            [ClientAnswer::ChangeRefused(ChangeRefusal::Stale)]
        );
    }

    #[test]
    fn a_repeated_handover_call_gets_one_answer() {
        let config = journal();
        let mut controller = controller(&config);
        sees_the_first_set(&mut controller, &config);
        take(&mut controller, hand_over_call(1));
        take(&mut controller, hand_over_call(1));
        assert!(
            answers(&controller).is_empty(),
            "a handover that starts is answered once its decree proposes, and the copy gets no \
             refusal that says that nothing runs"
        );
        assert!(
            controller.answering.is_some(),
            "the call waits for its answer"
        );
        // Another call is a new call: one handover runs at a time.
        take(&mut controller, hand_over_call(2));
        assert_eq!(
            answers(&controller),
            [ClientAnswer::ChangeRefused(ChangeRefusal::HandingOver)]
        );
    }
}
