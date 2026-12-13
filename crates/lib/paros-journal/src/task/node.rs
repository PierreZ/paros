//! The loop of a node: a `ColocatedNode` of paros-consensus, its storage,
//! its network and its clock, and the handover of the matchmaker set that
//! the node runs ([`handover`]).

mod handover;
mod resend;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use moonpool_buggify::hint;
use moonpool_buggify::shard::Replication;
use paros_consensus::journal::{Command, Control, Entry, Outcome};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, QuorumSystem,
};
use paros_consensus::node::{ProposeResult, ReconfigureRefusal, ReconfigureResult};
use paros_consensus::quorum_read::ReadOpen;
use paros_consensus::replica::LogRead;
use paros_consensus::{Ballot, ColocatedNode, MatchmakerReconfigurer, NodeId, Slot, WriteOp};

use crate::config::{Address, JournalConfig, Role};
use crate::ports::{Clock, Network, Random, Storage};
use crate::race::{First, first};
use crate::shard;
use crate::task::{HandoverRound, TaskError};
use resend::Resend;

use crate::wire::{ChangeRefusal, ClientAnswer, ClientCall, Feedback, Members, Packet, RetireWait};

/// The re-sends of a slot that a proxy leader did not answer, before the
/// leader runs the slot itself. A journal of this version has no proxy
/// leader, so the call takes back nothing; the beat still makes it.
const TAKE_BACK_AFTER: u64 = 3;

/// A call that waits for its slot or for its read.
struct Waiting {
    reply_to: Address,
    id: u64,
    /// The tick of the node when the call came.
    since: u64,
    /// The members of the configuration in force when the call came: an
    /// answer under other members crossed a move. (A new ballot with the
    /// same members is an election, not a move.)
    members: Vec<NodeId>,
}

/// A write, a set leader or a truncate that waits for its slot.
struct Proposed {
    call: Waiting,
    command: Command,
}

/// A read that waits for its linearizable point.
struct Reading {
    call: Waiting,
    from: paros_consensus::journal::Seq,
    max: usize,
}

/// The node, and the calls that wait on it.
struct Node<'a, S, D, N> {
    id: NodeId,
    config: &'a JournalConfig,
    core: ColocatedNode,
    storage: S,
    /// The storage of the round of the handover's decree.
    rounds: D,
    network: N,
    /// The handover of the matchmaker set that this node runs, if any.
    handover: MatchmakerReconfigurer,
    /// The beats before the next re-send of the handover.
    handover_resend_in: u64,
    /// The beats with no progress after which this node gives up its
    /// handover ([`handover::patience_after_give_up`]).
    handover_patience: u64,
    /// The generation of the believed matchmaker set when the patience was
    /// last set: a newer set starts again at the configured stall.
    patience_generation: Option<MatchmakerGeneration>,
    /// The matchmakers that this node taught the believed set since the
    /// last beat: at most one lesson per matchmaker and beat.
    taught: BTreeSet<MatchmakerId>,
    /// The wait between two re-sends of the open rounds.
    resend: Resend,
    /// The calls proposed in a slot, by slot.
    proposed: BTreeMap<Slot, Proposed>,
    /// The client calls that this node took, by sender and call id, with
    /// the tick when each came ([`Node::take_once`]).
    taken: BTreeMap<(Address, u64), u64>,
    /// The reads open in the core, by their token.
    reading: BTreeMap<u64, Reading>,
    /// The token of the next read.
    next_read: u64,
    /// The configurations that this node last declared to a simulation as
    /// the leader: the hosts of the configurations before the move, and of
    /// the configuration it leads with.
    declared: Option<(Vec<Vec<String>>, Vec<String>)>,
    /// The `current` of the move that this node last declared to a
    /// simulation in this incarnation, while its view still declares that
    /// move, with the ballot of the campaign that started it when the
    /// operator asked for it. The node aborts it once a later ballot
    /// passed it by ([`Node::abort_passed_move`]), or when it retires
    /// ([`Node::withdraw_nodes`]).
    moving_from: Option<(Replication, Option<Ballot>)>,
    /// The matchmaker sets that this node last declared to a simulation:
    /// the hosts of the set it believes, and of the target of the handover
    /// it runs.
    declared_matchmakers: Option<(Vec<String>, Option<Vec<String>>)>,
    /// The floors at which an operator's retirement asked the matchmakers
    /// to check this node. The node retires on its own once `may_retire`
    /// holds on one of them: the controller orders no more `Retire` once
    /// the matchmakers checked the node, so the node decides.
    retiring: BTreeSet<Ballot>,
}

/// What the loop does after an input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flow {
    /// Take the next input.
    Go,
    /// The node retired: the task ends.
    Retired,
}

/// Runs node `id` of the journal until it retires, or its storage or its
/// network fails.
///
/// The node boots from `storage`, and its handover from `rounds`
/// ([`HandoverRound`]): a storage that holds only its identity mark is a
/// new node of the pool (a member of the first configuration, or a spare),
/// a storage that a crash left is the same node again. It then takes one
/// input at a time and beats every
/// [`Tunables::tick`](crate::config::Tunables::tick).
///
/// **The identity mark.** The program formats the storage of a node once,
/// when it creates the node: the storage then holds the `Config` of the
/// node, with its id and its journal. A storage that holds no mark (a wiped disk, or one
/// that was never formatted) loads as `None`, and the node does not run:
/// [`TaskError::Blank`]. A node that lost its disk forgot its promises and
/// its votes, so its old id would break the safety of the journal. The
/// program gives the machine a new id, as a spare, and a journal
/// controller replaces the lost node ([`crate::task::run_controller`]).
/// The core never books a removed id again, so the new id is the only way
/// back.
///
/// It returns `Ok(())` when it retired ([`ClientCall::Retire`]): no
/// configuration needs it any more, and the matchmakers refuse every later
/// one that names it. A program does not run a retired node again. One
/// that does gets a node that boots from the retired storage: it can still
/// send messages, but no configuration takes it as a member again.
///
/// # Errors
///
/// The storage or the network failed ([`TaskError`]), the journal has no
/// node `id`, or the storage holds no identity mark, or the mark of
/// another node or of another journal.
///
/// # Panics
///
/// When a tunable is below its floor
/// ([`Tunables::assert_valid`](crate::config::Tunables::assert_valid)).
pub async fn run_node<S, I, D, N, C, R>(
    config: &JournalConfig,
    id: NodeId,
    mut storage: S,
    mut rounds: D,
    network: N,
    clock: C,
    random: R,
) -> Result<(), TaskError>
where
    S: Storage<Image = Option<I>, Write = WriteOp>,
    I: paros_consensus::Storage,
    D: Storage<Image = HandoverRound, Write = HandoverRound>,
    N: Network,
    C: Clock,
    R: Random,
{
    if !config.nodes.contains_key(&id) {
        return Err(TaskError::NotInJournal(Role::Node(id)));
    }
    config.tunables.assert_valid();
    let Some(image) = storage.load().await.map_err(TaskError::Storage)? else {
        probe!(reachable, "paros-journal: a node refuses a blank storage");
        return Err(TaskError::Blank(id));
    };
    let (holds, of) = {
        let mark = image.initial_state().1;
        (mark.id, mark.journal)
    };
    if holds != id || of != config.journal {
        return Err(TaskError::NotItsStorage {
            id,
            journal: config.journal,
            holds,
            of,
        });
    }
    let core = ColocatedNode::new(&image, config.core_limits());
    drop(image);
    let HandoverRound(round) = rounds.load().await.map_err(TaskError::Storage)?;
    crate::shard::nodes_intact(config);
    let mut node = Node {
        id,
        config,
        core,
        storage,
        rounds,
        network,
        handover: MatchmakerReconfigurer::new(id, round),
        handover_resend_in: 0,
        handover_patience: config.tunables.handover_stall_ticks,
        patience_generation: None,
        taught: BTreeSet::new(),
        resend: Resend::new(config.tunables.resend_max_ticks),
        proposed: BTreeMap::new(),
        taken: BTreeMap::new(),
        reading: BTreeMap::new(),
        next_read: 0,
        declared: None,
        moving_from: None,
        declared_matchmakers: None,
        retiring: BTreeSet::new(),
    };
    // A view that an earlier incarnation declared may hold a move that
    // this one knows nothing of, and would hold it for good.
    node.withdraw_nodes();
    let tick = config.tunables.tick;
    let mut next_beat = clock.now() + tick;
    loop {
        if node.core.needs_election_timeout() {
            let (low, high) = config.tunables.election_ticks;
            node.core
                .set_election_timeout(random.between(low, high.max(low + 1)));
        }
        node.drain().await?;
        node.declare();
        node.declare_matchmakers();
        let wait = next_beat.saturating_sub(clock.now());
        // A due beat goes first: `first` polls the network before the clock,
        // so steady traffic would otherwise starve the beats (heartbeats,
        // resends, election timeouts, the expiry of calls).
        if wait.is_zero() {
            node.beat();
            node.beat_handover(&random).await?;
            next_beat = next_beat_after(next_beat, tick, clock.now());
            if node.retires_on_its_own().await {
                return Ok(());
            }
            continue;
        }
        match first(node.network.receive(), clock.sleep(wait)).await {
            First::Left(packet) => {
                let packet = packet.map_err(TaskError::Network)?;
                if node.take(packet).await? == Flow::Retired {
                    return Ok(());
                }
            }
            First::Right(()) => {
                node.beat();
                node.beat_handover(&random).await?;
                next_beat = next_beat_after(next_beat, tick, clock.now());
                if node.retires_on_its_own().await {
                    return Ok(());
                }
            }
        }
    }
}

/// The time of the beat after the beat due at `due`, at `now`. A node that
/// stalled (a slow disk, a long drain) skips the beats it missed: run in a
/// row, they would tick the election timer past its end before the node
/// reads the heartbeats that wait in its network, and a follower of a
/// healthy leader would campaign.
fn next_beat_after(due: Duration, tick: Duration, now: Duration) -> Duration {
    let next = due + tick;
    if next < now { now + tick } else { next }
}

impl<S, D, N> Node<'_, S, D, N>
where
    S: Storage<Write = WriteOp>,
    D: Storage<Image = HandoverRound, Write = HandoverRound>,
    N: Network,
{
    /// Steps one packet into the node.
    async fn take(&mut self, packet: Packet) -> Result<Flow, TaskError> {
        match packet {
            Packet::Peer { message, .. } => self.core.step(message),
            Packet::FromMatchmaker(reply) => self.take_matchmaker_answer(reply).await?,
            Packet::Call { reply_to, id, call } => {
                if !self.take_once(&reply_to, id) {
                    return Ok(Flow::Go);
                }
                if matches!(call, ClientCall::Retire) {
                    return Ok(self.retire(&reply_to, id).await);
                }
                self.call(reply_to, id, call).await?;
            }
            Packet::AskFeedback { reply_to } => {
                let feedback = Packet::Feedback(Feedback::Node(self.core.feedback()));
                let _ = self.network.send(&reply_to, feedback).await;
            }
            // A matchmaker request, an answer to a handle or a feedback has
            // no business at a node: a correct peer does not send it here.
            Packet::ToMatchmaker(_) | Packet::Answer { .. } | Packet::Feedback(_) => {}
        }
        Ok(Flow::Go)
    }

    /// Declares to a simulation the configurations in force, when this
    /// node leads and they changed since its last declaration
    /// ([`crate::shard`]). A node that does not lead declares nothing: its
    /// last declaration stays, and only makes the simulation stricter. It
    /// forgets what it declared, so that it declares again when it leads
    /// again.
    fn declare(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        if !self.core.is_leader() {
            self.declared = None;
            self.abort_passed_move();
            return;
        }
        let Some(leading) = self.core.feedback().leading else {
            return;
        };
        let host = |address: &Address| self.network.host(address);
        let prior: Vec<Vec<String>> = leading
            .prior
            .iter()
            .map(|config| shard::hosts(self.config, config.members(), &host))
            .collect();
        let now = shard::hosts(self.config, self.core.acceptors().members(), &host);
        let view = (prior, now);
        if self.declared.as_ref() == Some(&view) {
            return;
        }
        let now = shard::replication(std::slice::from_ref(&view.1));
        if view.0.is_empty() {
            self.declare_nodes(now, None);
        } else {
            self.declare_nodes(shard::replication(&view.0), Some(now));
        }
        self.declared = Some(view);
    }

    /// Declares to a simulation the move from `from` to `target` that this
    /// node just started ([`crate::shard`]). The registration of `target`
    /// has not left yet: once it reaches a matchmaker quorum, `target` is
    /// the effective configuration, and every later leader needs a majority
    /// of it, so the simulation must hold on `target` from now on, while
    /// this node is a candidate and declares nothing. It forgets what it
    /// declared as the leader, so that it declares again when it leads.
    fn declare_reconfiguration(&mut self, from: &[NodeId], target: &[NodeId], ballot: Ballot) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let host = |address: &Address| self.network.host(address);
        let from = shard::hosts(self.config, from, &host);
        let target = shard::hosts(self.config, target, &host);
        let from = shard::replication(&[from]);
        self.declare_nodes(from.clone(), Some(shard::replication(&[target])));
        self.moving_from = Some((from, Some(ballot)));
        self.declared = None;
    }

    /// Aborts the move that this node declared for the operator once a
    /// later ballot passed its campaign by, while the node does not lead:
    /// the node no longer runs that move, and a node that does not lead
    /// declares nothing more, so its view would declare the move for good.
    /// The target stays held while it may still take effect: the
    /// registration of the target can make it the effective configuration
    /// only once a matchmaker holds it, and each active matchmaker
    /// declares every configuration of its registry at or above its
    /// watermark. A leader that ends the move declares its target in
    /// force, which ends the move for every view first.
    fn abort_passed_move(&mut self) {
        let Some((from, Some(ballot))) = &self.moving_from else {
            return;
        };
        if self.core.ballot() > *ballot {
            let from = from.clone();
            self.declare_nodes(from, None);
        }
    }

    /// The one place that declares the nodes of the journal: `current`, and
    /// `next` during a move, in the name of this node. A simulation keys
    /// the aim of its faults by the site of the `shard!` that starts a move,
    /// so every move of the nodes starts at this one site. Any leader that
    /// declares the target of a move as `current` ends it; only this node
    /// aborts a move that it declared.
    fn declare_nodes(&mut self, current: Replication, next: Option<Replication>) {
        let name = shard::nodes(self.config.journal);
        let by = shard::declarer(self.id);
        match next {
            None => {
                self.moving_from = None;
                moonpool_buggify::shard!(name, by = by, current = current);
            }
            Some(next) => {
                self.moving_from = Some((current.clone(), None));
                moonpool_buggify::shard!(name, by = by, current = current, next = next);
            }
        }
    }

    /// Takes the view of this node out of what a simulation holds: at
    /// boot, and as the node retires. An earlier incarnation may have left
    /// a view that declares a move, which this incarnation knows nothing
    /// of, and a retired node never declares again: either way the move
    /// would stay in force for good. A withdraw keeps a move (its target
    /// may still take effect without the declarer), so the node first
    /// declares a stable view in its own name, which replaces its last
    /// view: the `current` of the move it declared in this incarnation
    /// (the abort), else the configuration it believes. Then it withdraws.
    /// A node that leads declares again at once. The configurations that
    /// the journal still needs stay held: the leader declares the ones in
    /// force, and each active matchmaker declares every configuration of
    /// its registry at or above its watermark, the target of a move that
    /// may still take effect included.
    fn withdraw_nodes(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let current = self.moving_from.take().map_or_else(
            || {
                let host = |address: &Address| self.network.host(address);
                let believed = shard::hosts(self.config, self.core.acceptors().members(), &host);
                shard::replication(&[believed])
            },
            |(from, _)| from,
        );
        self.declare_nodes(current, None);
        let name = shard::nodes(self.config.journal);
        let by = shard::declarer(self.id);
        moonpool_buggify::shard!(name, by = by, withdraw);
        self.declared = None;
    }

    /// The operator asks this node to retire. It retires when
    /// `may_retire` holds on the garbage-collection floor that a leader's
    /// beat carried: no configuration in force names it, and every
    /// matchmaker agreed that no later registration does. Else it asks the
    /// matchmakers, when it may, and answers why it waits.
    async fn retire(&mut self, reply_to: &Address, id: u64) -> Flow {
        if self.core.may_retire_heard() || self.may_retire_checked() {
            hint!("paros-journal: a node retires").await;
            self.withdraw_nodes();
            self.answer(reply_to, id, ClientAnswer::Retired).await;
            return Flow::Retired;
        }
        let floor = self.core.gc_floor_heard();
        let wait = if self.core.is_leader() {
            RetireWait::Leader
        } else if self.core.is_acceptor() {
            RetireWait::Member
        } else if self.core.check_retirement_heard() {
            self.retiring.extend(floor);
            RetireWait::Checking
        } else {
            RetireWait::NoFloor
        };
        self.answer(reply_to, id, ClientAnswer::RetireWaits(wait))
            .await;
        Flow::Go
    }

    /// Whether `may_retire` holds on a floor at which a retirement asked
    /// the matchmakers to check this node.
    fn may_retire_checked(&self) -> bool {
        self.retiring
            .iter()
            .any(|floor| self.core.may_retire(*floor))
    }

    /// After a beat: a node that a retirement asked to check retires once
    /// the matchmakers checked it and `may_retire` holds on that floor,
    /// with no further call. Whether it retires.
    async fn retires_on_its_own(&mut self) -> bool {
        if !self.may_retire_checked() {
            return false;
        }
        assert!(
            self.core.retire_mark().checked,
            "a node retires only once the matchmakers checked it"
        );
        hint!("paros-journal: a node retires on its own").await;
        self.withdraw_nodes();
        true
    }

    /// The configuration in force, if this node leads.
    fn members(&self) -> Result<Members, ClientAnswer> {
        if !self.core.is_leader() {
            return Err(ClientAnswer::NotLeader(self.core.leader()));
        }
        let moving = self
            .core
            .feedback()
            .leading
            .is_some_and(|leading| !leading.prior.is_empty());
        let matchmakers = self
            .core
            .matchmaker_set()
            .expect("every journal has matchmakers")
            .clone();
        Ok(Members {
            since: self.core.acceptors_since(),
            members: self.core.acceptors().members().to_vec(),
            pool: self.core.pool().to_vec(),
            moving,
            matchmakers,
            handing_over: self.handover.is_busy(),
        })
    }

    /// The operator moves the journal onto `members`, if the configuration
    /// in force is still bound to `since` and no move is under way.
    fn reconfigure(&mut self, since: Ballot, members: Vec<NodeId>) -> ClientAnswer {
        let now = match self.members() {
            Ok(now) => now,
            Err(answer) => return answer,
        };
        if now.since != since {
            return ClientAnswer::ChangeRefused(ChangeRefusal::Stale);
        }
        if now.moving {
            return ClientAnswer::ChangeRefused(ChangeRefusal::Moving);
        }
        let Ok(config) = AcceptorConfig::try_new(members, QuorumSystem::Majority) else {
            return ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember);
        };
        let from = now.members;
        match self.core.reconfigure(&config) {
            ReconfigureResult::Started(ballot) => {
                self.declare_reconfiguration(&from, config.members(), ballot);
                ClientAnswer::Reconfiguring(ballot)
            }
            ReconfigureResult::NotLeader(hint) => ClientAnswer::NotLeader(hint),
            ReconfigureResult::Refused(refusal) => ClientAnswer::ChangeRefused(match refusal {
                ReconfigureRefusal::Unchanged => ChangeRefusal::Unchanged,
                ReconfigureRefusal::Retired => ChangeRefusal::Retired,
                ReconfigureRefusal::UnknownMember
                | ReconfigureRefusal::Malformed
                | ReconfigureRefusal::NoMatchmakers => ChangeRefusal::UnknownMember,
                ReconfigureRefusal::Unproven => ChangeRefusal::Unproven,
                ReconfigureRefusal::RoundExhausted => ChangeRefusal::RoundExhausted,
            }),
        }
    }

    /// Stop leading, if this node leads at `ballot`. A step-down writes and
    /// sends nothing: the core keeps every durable promise and record.
    fn step_down(&mut self, ballot: Ballot) -> ClientAnswer {
        if !self.core.is_leader() {
            return ClientAnswer::NotLeader(self.core.leader());
        }
        if self.core.ballot() != ballot {
            return ClientAnswer::ChangeRefused(ChangeRefusal::Stale);
        }
        self.core.step_down();
        assert!(
            !self.core.is_leader(),
            "a node that stepped down does not lead"
        );
        ClientAnswer::SteppedDown
    }

    /// Re-sends the open rounds when their wait ([`Resend`]) is over.
    fn resend(&mut self) {
        if self.resend.beat(self.core.has_pending_accepts()) {
            self.core.resend_pending();
        }
    }

    /// The beat: one tick of the core, with the re-sends around it (the
    /// contract of a driver in paros-consensus), and the end of the calls
    /// that waited too long.
    fn beat(&mut self) {
        self.core.resend_matchmaking();
        self.core.resend_gc();
        self.core.tick();
        self.resend();
        let _ = self.core.take_back_delegated(TAKE_BACK_AFTER);
        let now = self.core.ticks();
        let keep = self.config.tunables.pending_ticks;
        let fresh = |call: &Waiting| now.saturating_sub(call.since) <= keep;
        self.proposed.retain(|_, proposed| fresh(&proposed.call));
        self.reading.retain(|_, reading| fresh(&reading.call));
        self.taken
            .retain(|_, since| now.saturating_sub(*since) <= keep);
    }

    /// Does the node take the call `id` of `reply_to`? Only its first copy:
    /// the network may deliver a packet two times (the contract of
    /// [`Network`]), and a handle never sends a call again under the same
    /// id. A copy changes no record: a write names its position, a set
    /// leader is a compare-and-set, and a truncate never trims past the end
    /// its caller saw. But a copy that the node takes after it answered the
    /// first one (for example "not the leader") can still apply, so the
    /// caller would see a refusal of a call that took effect. The node
    /// remembers a call as long as it keeps a call that waits
    /// (`pending_ticks`). A copy that comes later (a cut held it back) or
    /// after a restart of the node is taken again: known limit L25.
    fn take_once(&mut self, reply_to: &Address, id: u64) -> bool {
        let key = (reply_to.clone(), id);
        if self.taken.contains_key(&key) {
            return false;
        }
        self.taken.insert(key, self.core.ticks());
        true
    }

    /// Runs a call of an operator or a controller that changes or reads
    /// the members of the journal: its answer, or the call back when it is
    /// a call of the data plane.
    async fn change(
        &mut self,
        call: ClientCall,
    ) -> Result<Result<ClientAnswer, ClientCall>, TaskError> {
        let answer = match call {
            ClientCall::Members => self
                .members()
                .map_or_else(|refused| refused, ClientAnswer::Members),
            ClientCall::Reconfigure { since, members } => {
                let answer = self.reconfigure(since, members);
                if matches!(answer, ClientAnswer::Reconfiguring(_)) {
                    // The round of the move is durable before the operator
                    // hears that it started.
                    self.drain().await?;
                    hint!("paros-journal: a reconfiguration starts").await;
                }
                answer
            }
            ClientCall::HandOver {
                generation,
                matchmakers,
            } => self.hand_over(generation, matchmakers).await?,
            ClientCall::FinishHandover { target, .. }
                if target.is_empty()
                    || !target
                        .iter()
                        .all(|id| self.config.matchmakers.contains_key(id)) =>
            {
                ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember)
            }
            ClientCall::FinishHandover { generation, target } => {
                if self.finish(generation, target).await? {
                    probe!(
                        reachable,
                        "paros-journal: handover: a controller order finishes it"
                    );
                    ClientAnswer::HandingOver(generation)
                } else {
                    ClientAnswer::ChangeRefused(ChangeRefusal::Stale)
                }
            }
            ClientCall::Republish {
                generation,
                matchmaker,
            } => {
                if self.republish_believed(generation, matchmaker).await {
                    ClientAnswer::HandingOver(generation)
                } else {
                    ClientAnswer::ChangeRefused(ChangeRefusal::Stale)
                }
            }
            ClientCall::StepDown { ballot } => self.step_down(ballot),
            call => return Ok(Err(call)),
        };
        Ok(Ok(answer))
    }

    /// One call of a handle.
    async fn call(
        &mut self,
        reply_to: Address,
        id: u64,
        call: ClientCall,
    ) -> Result<(), TaskError> {
        let call = match self.change(call).await? {
            Ok(answer) => {
                self.answer(&reply_to, id, answer).await;
                return Ok(());
            }
            Err(call) => call,
        };
        let command = match call {
            ClientCall::Read { from, max } => {
                let token = self.next_read;
                self.next_read += 1;
                match self.core.quorum_read(token) {
                    ReadOpen::Opened => {
                        let call = self.waiting(reply_to, id);
                        self.reading.insert(token, Reading { call, from, max });
                    }
                    ReadOpen::NoBasis | ReadOpen::TokenInUse => {
                        self.answer(&reply_to, id, ClientAnswer::NotServed).await;
                    }
                }
                return Ok(());
            }
            ClientCall::Write { ref records, .. } if !self.config.tunables.fits(records) => {
                // A larger write would make a page of the core larger than
                // a frame of the network, and that page would be lost on
                // each try.
                self.answer(&reply_to, id, ClientAnswer::TooLarge).await;
                return Ok(());
            }
            ClientCall::Write {
                leader,
                seq,
                records,
            } => Command::Write(Entry {
                leader,
                seq,
                records,
            }),
            ClientCall::SetLeader { new, old } => Command::Control(Control::SetLeader { new, old }),
            ClientCall::Truncate {
                leader,
                up_to,
                seen,
            } => Command::Control(Control::Truncate {
                leader,
                up_to,
                seen,
            }),
            // `take` answers a retirement, and `change` the calls that
            // change or read the members.
            ClientCall::Retire
            | ClientCall::Members
            | ClientCall::Reconfigure { .. }
            | ClientCall::HandOver { .. }
            | ClientCall::FinishHandover { .. }
            | ClientCall::Republish { .. }
            | ClientCall::StepDown { .. } => return Ok(()),
        };
        let proposed = match &command {
            Command::Write(entry) => self.core.propose(entry.clone()),
            Command::Control(control) => self.core.propose_control(control.clone()),
        };
        match proposed {
            ProposeResult::Accepted(slot) => {
                let call = self.waiting(reply_to, id);
                self.proposed.insert(slot, Proposed { call, command });
            }
            ProposeResult::NotLeader(hint) => {
                self.answer(&reply_to, id, ClientAnswer::NotLeader(hint))
                    .await;
            }
        }
        Ok(())
    }

    fn waiting(&self, reply_to: Address, id: u64) -> Waiting {
        Waiting {
            reply_to,
            id,
            since: self.core.ticks(),
            members: self.core.acceptors().members().to_vec(),
        }
    }

    /// Drains the batches of the core until it has nothing more to do: for
    /// each batch, persist, then send, then answer.
    ///
    /// The batch is copied out of the core and released before the first
    /// await, as the contract of `Ready` asks of an async driver ("Async
    /// drivers"). The core then holds the flight rule itself: it panics on
    /// any input until [`ColocatedNode::durable`] gives the flight back,
    /// and the loop gives it back only after the persist.
    async fn drain(&mut self) -> Result<(), TaskError> {
        loop {
            let pool = self.core.pool().to_vec();
            let ready = self.core.ready();
            if ready.is_empty() {
                ready.advance();
                return Ok(());
            }
            let writes = ready.writes().to_vec();
            let messages = ready.messages().to_vec();
            let to_matchmakers = ready.to_matchmakers();
            let committed = ready.committed().to_vec();
            let served: Vec<u64> = ready.read_states().iter().map(|read| read.ctx).collect();
            let flight = ready.release();
            // 1. Persist. From here the batch survives a crash.
            if !writes.is_empty() {
                self.storage
                    .persist(&writes)
                    .await
                    .map_err(TaskError::Storage)?;
                hint!("paros-journal: a node batch is durable, not sent").await;
            }
            self.core.durable(flight);
            // A move that this batch started or ended is declared before
            // any message of the batch leaves.
            self.declare();
            // 2. Send.
            for (audience, message) in messages {
                for to in audience.resolve(&pool, self.id) {
                    if let Some(address) = self.config.nodes.get(&to) {
                        let packet = Packet::Peer {
                            from: self.id,
                            message: message.clone(),
                        };
                        let _ = self.network.send(address, packet).await;
                    }
                }
            }
            for (to, request) in to_matchmakers {
                if let Some(address) = self.config.matchmakers.get(&to) {
                    let packet = Packet::ToMatchmaker(request);
                    let _ = self.network.send(address, packet).await;
                }
            }
            // 3. Learn: the slots that this batch decided, and the reads
            //    that it served.
            let mut answers = Vec::new();
            if !committed.is_empty() {
                self.resend.decided();
            }
            for committed in committed {
                if let Some(proposed) = self.proposed.remove(&committed.slot) {
                    let answer = if committed.command == proposed.command {
                        if matches!(proposed.command, Command::Write(_))
                            && proposed.call.members != self.core.acceptors().members()
                        {
                            probe!(reachable, "paros-journal: a write is applied across a move");
                        }
                        ClientAnswer::Applied(committed.outcome)
                    } else {
                        ClientAnswer::Lost
                    };
                    answers.push((proposed.call, answer));
                }
            }
            self.core.advance_recovery();
            for token in served {
                if let Some(reading) = self.reading.remove(&token) {
                    let answer = self.page(&reading);
                    answers.push((reading.call, answer));
                }
            }
            for (call, answer) in answers {
                self.answer(&call.reply_to, call.id, answer).await;
            }
        }
    }

    /// The page of a read whose linearizable point this node reached. It
    /// carries at most the write limits, so it fits the frame that a write
    /// fits. A lone record above the byte limit cannot exist: every record
    /// came in a write inside the limits.
    fn page(&self, reading: &Reading) -> ClientAnswer {
        let tunables = &self.config.tunables;
        let max = reading.max.min(tunables.write_records);
        match self.core.read_log(reading.from, max, tunables.write_bytes) {
            LogRead::Page(page) => ClientAnswer::Records {
                from: reading.from,
                records: page.records,
                view: page.state,
            },
            LogRead::Truncated(view) => ClientAnswer::Truncated(view),
            LogRead::NotHeld => ClientAnswer::NotServed,
        }
    }

    async fn answer(&self, reply_to: &Address, id: u64, answer: ClientAnswer) {
        mark_answer(&answer);
        let _ = self
            .network
            .send(reply_to, Packet::Answer { id, answer })
            .await;
    }
}

/// Marks each kind of answer that a node sends: the simulation must reach
/// every answer and every refusal of the four calls and of the calls of an
/// operator.
fn mark_answer(answer: &ClientAnswer) {
    match answer {
        ClientAnswer::Applied(outcome) => mark_outcome(outcome),
        ClientAnswer::Records { .. } => {
            probe!(
                reachable,
                "paros-journal: a node answers a read with records"
            );
        }
        ClientAnswer::Truncated(_) => {
            probe!(reachable, "paros-journal: a node answers a read truncated");
        }
        ClientAnswer::NotLeader(_) => {
            probe!(reachable, "paros-journal: a node answers not leader");
        }
        ClientAnswer::NotServed => {
            probe!(reachable, "paros-journal: a node answers a read not served");
        }
        ClientAnswer::Lost => {
            probe!(reachable, "paros-journal: a node answers a call lost");
        }
        ClientAnswer::Members(_) => {
            probe!(reachable, "paros-journal: a node answers the members");
        }
        ClientAnswer::Reconfiguring(_) => {
            probe!(reachable, "paros-journal: a node answers a move started");
        }
        ClientAnswer::HandingOver(_) => {
            probe!(
                reachable,
                "paros-journal: a node answers a handover started"
            );
        }
        ClientAnswer::ChangeRefused(refusal) => mark_change_refused(*refusal),
        ClientAnswer::Retired => {
            probe!(reachable, "paros-journal: a node answers retired");
        }
        ClientAnswer::RetireWaits(wait) => mark_retire_wait(*wait),
        ClientAnswer::SteppedDown => {
            probe!(reachable, "paros-journal: a node answers stepped down");
        }
        // The handle refuses a write above the limits before it sends it,
        // so only a client that is not the handle meets this refusal (the
        // test `a_node_refuses_a_write_above_the_limits_whoever_sends_it`).
        // journal-sim counts the refusal that its client sees ("too large").
        ClientAnswer::TooLarge => {}
    }
}

/// Marks each outcome of a write, a set leader or a truncate that a node
/// answers.
fn mark_outcome(outcome: &Outcome) {
    match outcome {
        Outcome::Accepted { .. } => {
            probe!(reachable, "paros-journal: a node answers a write accepted");
        }
        Outcome::Duplicate { .. } => {
            probe!(reachable, "paros-journal: a node answers a write duplicate");
        }
        Outcome::Refused(_) => {
            probe!(reachable, "paros-journal: a node answers a write refused");
        }
        Outcome::Truncated(_) => {
            probe!(reachable, "paros-journal: a node answers a write truncated");
        }
        Outcome::Leader(_) => {
            probe!(reachable, "paros-journal: a node answers a set leader won");
        }
        Outcome::LeaderRefused(_) => {
            probe!(
                reachable,
                "paros-journal: a node answers a set leader refused"
            );
        }
        Outcome::Trimmed(_) => {
            probe!(
                reachable,
                "paros-journal: a node answers a truncate applied"
            );
        }
        Outcome::TruncateRefused(_) => {
            probe!(
                reachable,
                "paros-journal: a node answers a truncate refused"
            );
        }
        Outcome::WrongMode(_) => {
            probe!(
                reachable,
                "paros-journal: a node answers a call of the wrong mode"
            );
        }
        // A node answers a call only with the outcome of the command that
        // it proposed for it, a write or a control, never a noop.
        Outcome::Noop => {}
    }
}

/// Marks each reason why a node waits to retire.
fn mark_retire_wait(wait: RetireWait) {
    match wait {
        RetireWait::Member => {
            probe!(
                reachable,
                "paros-journal: a node answers a retire waits: member"
            );
        }
        RetireWait::Leader => {
            probe!(
                reachable,
                "paros-journal: a node answers a retire waits: leader"
            );
        }
        RetireWait::NoFloor => {
            probe!(
                reachable,
                "paros-journal: a node answers a retire waits: no floor"
            );
        }
        RetireWait::Checking => {
            probe!(
                reachable,
                "paros-journal: a node answers a retire waits: checking"
            );
        }
    }
}

/// Marks each refusal of a change of the operator or of the controller.
fn mark_change_refused(refusal: ChangeRefusal) {
    match refusal {
        ChangeRefusal::Stale => {
            probe!(reachable, "paros-journal: a node refuses a change: stale");
        }
        ChangeRefusal::Moving => {
            probe!(reachable, "paros-journal: a node refuses a change: moving");
        }
        ChangeRefusal::Unchanged => {
            probe!(
                reachable,
                "paros-journal: a node refuses a change: unchanged"
            );
        }
        ChangeRefusal::UnknownMember => {
            probe!(
                reachable,
                "paros-journal: a node refuses a change: unknown member"
            );
        }
        ChangeRefusal::Retired => {
            probe!(
                reachable,
                "paros-journal: a node refuses a change: retired member"
            );
        }
        ChangeRefusal::Unproven => {
            probe!(
                reachable,
                "paros-journal: a node refuses a change: unproven"
            );
        }
        // Only a leader whose round counter reached its last value meets
        // it: no run opens that many rounds.
        ChangeRefusal::RoundExhausted => {}
        ChangeRefusal::HandingOver => {
            probe!(
                reachable,
                "paros-journal: a node refuses a change: handing over"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::io;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use paros_consensus::Value;
    use paros_consensus::contract::MemStorage;
    use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
    use paros_consensus::matchmaker::{
        FromMatchmaker, MatchOutcome, MatchRefusal, MatchReply, MatchmakerPhase,
        ReconfigureOutcome, ReconfigurePurpose, ReconfigureReply, ReconfigureRequest, ToMatchmaker,
    };
    use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};

    use super::*;

    /// The decree round of a node that never ran a handover.
    struct Rounds;

    impl Storage for Rounds {
        type Image = HandoverRound;
        type Write = HandoverRound;

        fn load(&mut self) -> impl Future<Output = io::Result<HandoverRound>> {
            std::future::ready(Ok(HandoverRound(0)))
        }

        fn persist(&mut self, _writes: &[HandoverRound]) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Err(io::Error::other("this test boots only")))
        }
    }

    /// A node storage: its writes are the writes of the core.
    struct NodeDisk(Option<MemStorage>);

    impl Storage for NodeDisk {
        type Image = Option<MemStorage>;
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
            std::future::ready(Ok(self.0.take()))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Err(io::Error::other("this test boots only")))
        }
    }

    /// A network, a clock and random values that a refused boot never uses.
    struct Unused;

    impl Network for Unused {
        fn send(&self, _to: &Address, _packet: Packet) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }
    }

    impl Clock for Unused {
        fn now(&self) -> Duration {
            Duration::ZERO
        }

        fn sleep(&self, _duration: Duration) -> impl Future<Output = ()> {
            std::future::pending()
        }
    }

    impl Random for Unused {
        fn between(&self, low: u64, _high: u64) -> u64 {
            low
        }
    }

    fn journal(id: u64) -> JournalConfig {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        JournalConfig::new(JournalId(id), nodes, matchmakers)
    }

    /// Boots node 1 of `config` on `image`; the boot must end at once.
    fn boot(config: &JournalConfig, image: Option<MemStorage>) -> Result<(), TaskError> {
        let run = run_node(
            config,
            NodeId(1),
            NodeDisk(image),
            Rounds,
            Unused,
            Unused,
            Unused,
        );
        match pin!(run)
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(result) => result,
            Poll::Pending => panic!("node 1 ran on a storage that is not its own"),
        }
    }

    /// A node storage that keeps nothing and never fails.
    struct Sink(Option<MemStorage>);

    impl Storage for Sink {
        type Image = Option<MemStorage>;
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<Option<MemStorage>>> {
            std::future::ready(Ok(self.0.take()))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }
    }

    /// A network that hands out its packets once, then waits for ever, and
    /// keeps every packet that the node sends.
    #[derive(Default)]
    struct Script {
        inbox: std::sync::Mutex<std::collections::VecDeque<Packet>>,
        sent: std::sync::Mutex<Vec<(Address, Packet)>>,
    }

    impl Network for &Script {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.sent.lock().unwrap().push((to.clone(), packet));
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            let next = self.inbox.lock().unwrap().pop_front();
            match next {
                Some(packet) => Ok(packet),
                None => std::future::pending().await,
            }
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }
    }

    /// The answer that node 1 of `config` sends to a handle for `call`.
    fn answer_of(config: &JournalConfig, call: ClientCall) -> Option<ClientAnswer> {
        let script = Script::default();
        let handle = Address::from("handle");
        script.inbox.lock().unwrap().push_back(Packet::Call {
            reply_to: handle.clone(),
            id: 7,
            call,
        });
        let image = MemStorage::new(config.node_config(NodeId(1)));
        let run = run_node(
            config,
            NodeId(1),
            Sink(Some(image)),
            Rounds,
            &script,
            Unused,
            Unused,
        );
        let mut run = pin!(run);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..4 {
            assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
        }
        let sent = script.sent.lock().unwrap();
        sent.iter().find_map(|(to, packet)| match packet {
            Packet::Answer { id: 7, answer } if *to == handle => Some(answer.clone()),
            _ => None,
        })
    }

    #[test]
    fn a_node_refuses_a_write_above_the_limits_whoever_sends_it() {
        let mut config = journal(1);
        config.tunables.write_records = 2;
        config.tunables.write_bytes = 4;
        let write = |records: Vec<Value>| ClientCall::Write {
            leader: LeaderUuid(1),
            seq: Seq(0),
            records,
        };
        let record = |len: usize| Value::new(vec![1; len]);
        assert_eq!(
            answer_of(&config, write(vec![record(3), record(2)])),
            Some(ClientAnswer::TooLarge),
            "one byte too many"
        );
        assert_eq!(
            answer_of(&config, write(vec![record(0); 3])),
            Some(ClientAnswer::TooLarge),
            "one record too many"
        );
        // A write inside the limits is proposed: this node does not lead,
        // so it answers with no leader known.
        assert_eq!(
            answer_of(&config, write(vec![record(2), record(2)])),
            Some(ClientAnswer::NotLeader(None))
        );
    }

    #[test]
    fn a_node_skips_the_beats_it_missed() {
        let tick = Duration::from_millis(10);
        let ms = Duration::from_millis;
        assert_eq!(next_beat_after(ms(100), tick, ms(100)), ms(110), "on time");
        assert_eq!(
            next_beat_after(ms(100), tick, ms(105)),
            ms(110),
            "a bit late"
        );
        assert_eq!(
            next_beat_after(ms(100), tick, ms(170)),
            ms(180),
            "six beats missed: none is run again"
        );
    }

    #[test]
    fn a_finish_toward_a_matchmaker_outside_the_pool_is_refused() {
        let config = journal(1);
        for target in [vec![], vec![MatchmakerId(0), MatchmakerId(99)]] {
            let finish = ClientCall::FinishHandover {
                generation: MatchmakerGeneration(0),
                target: target.clone(),
            };
            // A stop toward such a target would wait for ever for a member
            // with no address; the node sends none and says why.
            assert_eq!(
                answer_of(&config, finish),
                Some(ClientAnswer::ChangeRefused(ChangeRefusal::UnknownMember)),
                "target {target:?}"
            );
        }
    }

    #[test]
    fn a_call_that_comes_two_times_is_taken_once() {
        let config = journal(1);
        let script = Script::default();
        let handle = Address::from("handle");
        let truncate = Packet::Call {
            reply_to: handle.clone(),
            id: 7,
            call: ClientCall::Truncate {
                leader: LeaderUuid(1),
                up_to: Seq(3),
                seen: Seq(3),
            },
        };
        // The network delivers the call two times, then one more call.
        let next = Packet::Call {
            reply_to: handle.clone(),
            id: 8,
            call: ClientCall::Members,
        };
        script
            .inbox
            .lock()
            .unwrap()
            .extend([truncate.clone(), truncate, next]);
        let image = MemStorage::new(config.node_config(NodeId(1)));
        let run = run_node(
            &config,
            NodeId(1),
            Sink(Some(image)),
            Rounds,
            &script,
            Unused,
            Unused,
        );
        let mut run = pin!(run);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..6 {
            assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
        }
        let sent = script.sent.lock().unwrap();
        let answers = |of| {
            sent.iter()
                .filter(|(to, packet)| {
                    *to == handle && matches!(packet, Packet::Answer { id, .. } if *id == of)
                })
                .count()
        };
        // This node does not lead: it answers the truncate once, and the
        // next call still gets its answer.
        assert_eq!(answers(7), 1, "one answer to the call: {sent:?}");
        assert_eq!(answers(8), 1, "the next call is taken: {sent:?}");
    }

    #[test]
    fn a_wiped_storage_does_not_run() {
        assert!(matches!(
            boot(&journal(1), None),
            Err(TaskError::Blank(NodeId(1)))
        ));
    }

    #[test]
    fn the_storage_of_another_node_does_not_run() {
        let config = journal(1);
        let other = MemStorage::new(config.node_config(NodeId(2)));
        assert!(matches!(
            boot(&config, Some(other)),
            Err(TaskError::NotItsStorage {
                id: NodeId(1),
                holds: NodeId(2),
                ..
            })
        ));
    }

    #[test]
    fn the_storage_of_another_journal_does_not_run() {
        let config = journal(1);
        let other = MemStorage::new(journal(2).node_config(NodeId(1)));
        assert!(matches!(
            boot(&config, Some(other)),
            Err(TaskError::NotItsStorage {
                journal: JournalId(1),
                of: JournalId(2),
                ..
            })
        ));
    }

    /// The `Chosen` lessons that node 1 sends after it learned the set
    /// {0, 1, 2} of generation 1 (the journal starts on {0, 1, 2, 3}) and
    /// then met each refusal of `refusers`, all for generation 0.
    fn lessons_after(refusers: &[u64]) -> Vec<Address> {
        let matchmakers = [0, 1, 2, 3].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers);
        let set_of = |generation, members: &[u64]| {
            MatchmakerSet::new(
                MatchmakerGeneration(generation),
                members.iter().copied().map(MatchmakerId).collect(),
            )
        };
        let newer = set_of(1, &[0, 1, 2]);
        let script = Script::default();
        script
            .inbox
            .lock()
            .unwrap()
            .push_back(Packet::FromMatchmaker(FromMatchmaker::Match(MatchReply {
                matchmaker: MatchmakerId(0),
                to: NodeId(1),
                ballot: Ballot::default(),
                generation: MatchmakerGeneration(0),
                outcome: MatchOutcome::Refused(MatchRefusal::Generation {
                    current: newer.clone(),
                }),
            })));
        for &from in refusers {
            script
                .inbox
                .lock()
                .unwrap()
                .push_back(Packet::FromMatchmaker(FromMatchmaker::Reconfigure(
                    ReconfigureReply {
                        matchmaker: MatchmakerId(from),
                        outcome: ReconfigureOutcome::Refused {
                            current: set_of(0, &[0, 1, 2, 3]),
                            phase: MatchmakerPhase::Stopped,
                            successor: None,
                        },
                    },
                )));
        }
        let image = MemStorage::new(config.node_config(NodeId(1)));
        let run = run_node(
            &config,
            NodeId(1),
            Sink(Some(image)),
            Rounds,
            &script,
            Unused,
            Unused,
        );
        let mut run = pin!(run);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..refusers.len() + 4 {
            assert!(run.as_mut().poll(&mut cx).is_pending(), "the node runs");
        }
        assert!(script.inbox.lock().unwrap().is_empty(), "every packet read");
        let sent = script.sent.lock().unwrap();
        sent.iter()
            .filter_map(|(to, packet)| match packet {
                Packet::ToMatchmaker(ToMatchmaker::Reconfigure(ReconfigureRequest {
                    purpose: ReconfigurePurpose::Chosen { successor, .. },
                    ..
                })) if *successor == newer => Some(to.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_node_teaches_a_stale_member_of_its_set_once_a_beat() {
        assert_eq!(
            lessons_after(&[1, 1, 1]),
            vec![Address::from("mm-1")],
            "one lesson, however often the member refuses in one beat"
        );
    }

    #[test]
    fn a_node_never_teaches_a_matchmaker_outside_its_set() {
        assert_eq!(
            lessons_after(&[3, 3, 1]),
            vec![Address::from("mm-1")],
            "a matchmaker that the set left out cannot apply the lesson; a member can"
        );
    }
}
