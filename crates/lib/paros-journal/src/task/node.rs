//! The loop of a node: a `ColocatedNode` of paros-consensus, its storage,
//! its network and its clock, and what the node does with the matchmaker
//! set, which a journal controller owns ([`handover`]).

mod handover;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use moonpool_buggify::hint;
use paros_consensus::journal::{Command, Control, Entry, Op, Outcome, Request};
use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
use paros_consensus::node::{OrderResult, ProposeResult, ReconfigureRefusal};
use paros_consensus::quorum_read::ReadOpen;
use paros_consensus::reader::Reader;
use paros_consensus::replica::LogRead;
use paros_consensus::{Ballot, ColocatedNode, Message, NodeId, Slot, WriteOp};

use crate::config::{Address, JournalConfig, Replication, Role};
use crate::ports::{Clock, Network, Random, Storage};
use crate::race::{First, first};
use crate::shard;
use crate::task::TaskError;

use crate::wire::{ChangeRefusal, ClientAnswer, ClientCall, Feedback, Members, Packet, RetireWait};

/// What a leader declared ([`Node::declare`]): the hosts of its older prior
/// configurations (oldest first), of its last prior configuration, and of
/// the configuration it leads with.
type Declared = (Vec<Vec<String>>, Option<Vec<String>>, Vec<String>);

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
struct Node<'a, S, N> {
    id: NodeId,
    config: &'a JournalConfig,
    core: ColocatedNode,
    storage: S,
    network: N,
    /// The calls proposed in a slot, by slot.
    proposed: BTreeMap<Slot, Proposed>,
    /// The client calls that this node took, by sender and call id, with
    /// the tick when each came ([`Node::take_once`]).
    taken: BTreeMap<(Address, u64), u64>,
    /// The reader of this node's clients (Compartmentalized Paxos §3.4): it
    /// answers at this node's address and reads through this node's
    /// replica.
    reader: Reader,
    /// The reads open at the reader or held by the core, by their token.
    reading: BTreeMap<u64, Reading>,
    /// The token of the next read.
    next_read: u64,
    /// The configurations that this node last declared to a simulation as
    /// the leader: the hosts of the older prior configurations, of the
    /// last one before the move, and of the configuration it leads with.
    declared: Option<Declared>,
    /// The beats since this node last declared as the leader.
    beats_since_declared: u64,
    /// The configurations that this node registered at the matchmakers in
    /// this run of its task, each with the highest ballot that registered
    /// it, whose shard it declared and did not end yet ([`crate::shard`]).
    registered: BTreeMap<Vec<NodeId>, Ballot>,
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
/// The node boots from `storage`: a storage that holds only its identity
/// mark is a new node of the pool (a member of the first configuration, or a spare),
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
pub async fn run_node<S, I, N, C, R>(
    config: &JournalConfig,
    id: NodeId,
    mut storage: S,
    network: N,
    clock: C,
    random: R,
) -> Result<(), TaskError>
where
    S: Storage<Image = Option<I>, Write = WriteOp>,
    I: paros_consensus::Storage,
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
    let mut node = Node {
        id,
        config,
        core,
        storage,
        network,
        proposed: BTreeMap::new(),
        taken: BTreeMap::new(),
        reader: Reader::new(id, 1),
        reading: BTreeMap::new(),
        next_read: 0,
        declared: None,
        beats_since_declared: 0,
        registered: BTreeMap::new(),
        retiring: BTreeSet::new(),
    };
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
        let wait = next_beat.saturating_sub(clock.now());
        // A due beat goes first: `first` polls the network before the clock,
        // so steady traffic would otherwise starve the beats (heartbeats,
        // resends, election timeouts, the expiry of calls).
        if wait.is_zero() {
            node.beat();
            node.storage.scrub().await.map_err(TaskError::Storage)?;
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
                node.storage.scrub().await.map_err(TaskError::Storage)?;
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

impl<S, N> Node<'_, S, N>
where
    S: Storage<Write = WriteOp>,
    N: Network,
{
    /// Steps one packet into the node.
    async fn take(&mut self, packet: Packet) -> Result<Flow, TaskError> {
        match packet {
            Packet::Peer { message, .. } => match message {
                Message::PreReadAck { .. } | Message::ReadRefused { .. } => {
                    self.reader.step(message);
                }
                message => self.core.step(message),
            },
            Packet::FromMatchmaker(reply) => self.take_matchmaker_answer(reply),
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
                // The declaration follows the feedback it answers with.
                self.declare_now();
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
    /// node leads and they changed since its last declaration, or every
    /// [`shard::RENEW_BEATS`] beats ([`crate::shard`]); and the
    /// configuration of its campaign, if it has one, leader or not. A node
    /// that does not lead declares no view: it forgets the view it
    /// declared, so that it declares again when it leads again.
    fn declare(&mut self) {
        self.declare_view(false);
        self.declare_campaign();
        self.end_passed_registrations();
    }

    /// [`Self::declare`], also when the view did not change: the feedback
    /// that this node sends next tells a controller the configurations in
    /// force, and the simulation must hold on what it says, also when a
    /// deposed leader declared its view since ([`crate::shard`]).
    fn declare_now(&mut self) {
        self.declare_view(true);
        self.declare_campaign();
        self.end_passed_registrations();
    }

    /// Declares the view of this leader: when `always`, or when it changed,
    /// or when [`shard::RENEW_BEATS`] beats passed.
    fn declare_view(&mut self, always: bool) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        if !self.core.is_leader() {
            self.declared = None;
            return;
        }
        let Some(leading) = self.core.feedback().leading else {
            return;
        };
        let host = |address: &Address| self.network.host(address);
        // The last prior configuration goes with the one in force; each
        // older one has a shard of its own ([`crate::shard`]).
        let mut priors: Vec<Vec<String>> = leading
            .prior
            .iter()
            .map(|config| shard::hosts(self.config, config.members(), &host))
            .collect();
        let mut prior = priors.pop();
        let mut now = shard::hosts(self.config, self.core.acceptors().members(), &host);
        if let Some(moving) = self.core.matchmaking_role() {
            // A leader that moves to the next step of its ballot (MMP §4.4)
            // leads on the configuration in force while it registers its
            // target: the target is the next configuration, as for a
            // campaign that reconfigures ([`Self::declare_reconfiguration`]).
            priors.extend(prior.take());
            prior = Some(now);
            now = shard::hosts(self.config, moving.config().members(), &host);
            probe!(
                reachable,
                "paros-journal: a moving leader declares its target"
            );
        }
        let view = (priors, prior, now);
        if !always
            && self.declared.as_ref() == Some(&view)
            && self.beats_since_declared < shard::RENEW_BEATS
        {
            return;
        }
        match &view.1 {
            None => shard::declare_nodes(self.config, &view.2, None),
            Some(prior) => shard::declare_nodes(self.config, prior, Some(&view.2)),
        }
        shard::declare_older(self.config, &view.0);
        self.declared = Some(view);
        self.beats_since_declared = 0;
    }

    /// Declares to a simulation the move from `from` to `target` that this
    /// node just started ([`crate::shard`]). The registration of `target`
    /// has not left yet: once it reaches a matchmaker quorum, every later
    /// leader needs a majority of `target` until a GC floor passes it, so the simulation must hold on `target` from now on, while
    /// this node is a candidate and declares no view. It forgets what it
    /// declared as the leader, so that it declares again when it leads.
    ///
    /// The target also gets the shard of a registration
    /// ([`Self::declare_registration`]).
    fn declare_reconfiguration(&mut self, ballot: Ballot, from: &[NodeId], target: &[NodeId]) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let host = |address: &Address| self.network.host(address);
        let from = shard::hosts(self.config, from, &host);
        let hosts = shard::hosts(self.config, target, &host);
        shard::declare_nodes(self.config, &from, Some(&hosts));
        self.declare_registration(ballot, target);
        self.declared = None;
    }

    /// Declares the configuration of the campaign of this node, if it has
    /// one ([`Self::declare_registration`]). The loop declares after the
    /// persist of a batch and before its send, so the registration of the
    /// campaign leaves only once the simulation holds on it.
    fn declare_campaign(&mut self) {
        if !moonpool_buggify::shard::is_active() {
            return;
        }
        let Some(campaign) = self.core.matchmaking_role() else {
            return;
        };
        let (ballot, members) = (campaign.ballot(), campaign.config().members().to_vec());
        if self.floor().is_some_and(|floor| ballot < floor) {
            // A floor above the campaign hides its registration from every
            // later campaign already (MMP §3.4).
            return;
        }
        self.declare_registration(ballot, &members);
    }

    /// Declares the configuration `members` that this node registers at
    /// `ballot`, in a shard of its own, until a garbage-collection floor
    /// above the highest ballot that registered it is effective
    /// ([`Self::end_passed_registrations`]). Until then each later campaign
    /// that meets the registration at one matchmaker needs a majority of
    /// `members` (MMP §3.2), whoever leads: the shard of the nodes names
    /// only what the leader knows is in force. A stale campaign (a node
    /// outside the configuration in force, with an old stored
    /// configuration) can register an old configuration above the floor of
    /// the leader, so a configuration is needed again after the leader
    /// dropped it.
    fn declare_registration(&mut self, ballot: Ballot, members: &[NodeId]) {
        if let Some(highest) = self.registered.get_mut(members) {
            *highest = (*highest).max(ballot);
            return;
        }
        let host = |address: &Address| self.network.host(address);
        let hosts = shard::hosts(self.config, members, &host);
        shard::declare_registration(self.config, self.id, members, &hosts);
        probe!(
            reachable,
            "paros-journal: a node declares the shard of its registration"
        );
        self.registered.insert(members.to_vec(), ballot);
    }

    /// The highest garbage-collection floor this node knows is effective:
    /// the one it made effective as the leader, or the highest one a
    /// leader's beat carried.
    fn floor(&self) -> Option<Ballot> {
        self.core
            .gc_effective()
            .map(|(floor, _)| floor)
            .max(self.core.gc_floor_heard())
    }

    /// Ends the shard of each configuration that this node registered and
    /// that a garbage-collection floor passed: the one this node made
    /// effective as the leader, or the highest one a leader's beat carried.
    fn end_passed_registrations(&mut self) {
        for members in shard::passed(&self.registered, self.floor()) {
            probe!(
                reachable,
                "paros-journal: a floor ends the shard of a registration"
            );
            shard::end_registration(self.config, self.id, &members);
            self.registered.remove(&members);
        }
    }

    /// The operator asks this node to retire. It retires when
    /// `may_retire` holds on the garbage-collection floor that a leader's
    /// beat carried: no configuration in force names it, and every
    /// matchmaker agreed that no later registration does. Else it asks the
    /// matchmakers, when it may, and answers why it waits.
    async fn retire(&mut self, reply_to: &Address, id: u64) -> Flow {
        if self.core.may_retire_heard() || self.may_retire_checked() {
            hint!("paros-journal: a node retires").await;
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
        })
    }

    /// The owner's order (an operator or a controller, #1778 (the
    /// controller orders acceptor configurations)): this leader takes
    /// `members` as the configuration of its next rounds, if the
    /// configuration in force is still bound to `since` and no move is
    /// under way. The core stores the order durably once the move starts
    /// (`ColocatedNode::order_configuration`), so a leader that restarts in
    /// the middle of the move campaigns with it; a refused order stores
    /// nothing, so the refusal still means that nothing changed.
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
        match replication_refusal(self.config.replication(), &now.members, config.members()) {
            Some(ReplicationRefusal::Single) => {
                probe!(
                    reachable,
                    "paros-journal: a node refuses a change: a single journal"
                );
                return ClientAnswer::ChangeRefused(ChangeRefusal::Replication);
            }
            Some(ReplicationRefusal::BelowThree) => {
                probe!(
                    reachable,
                    "paros-journal: a node refuses a change: below three nodes"
                );
                return ClientAnswer::ChangeRefused(ChangeRefusal::Replication);
            }
            None => {}
        }
        let from = now.members;
        match self.core.order_configuration(&config) {
            OrderResult::Started(ballot) => {
                self.declare_reconfiguration(ballot, &from, config.members());
                ClientAnswer::Reconfiguring(ballot)
            }
            // A leader that already runs the configuration has nothing to
            // move.
            OrderResult::Stored => ClientAnswer::ChangeRefused(ChangeRefusal::Unchanged),
            OrderResult::Refused(refusal) => ClientAnswer::ChangeRefused(match refusal {
                ReconfigureRefusal::Unchanged => ChangeRefusal::Unchanged,
                ReconfigureRefusal::Retired => ChangeRefusal::Retired,
                ReconfigureRefusal::UnknownMember
                | ReconfigureRefusal::Malformed
                | ReconfigureRefusal::NoMatchmakers => ChangeRefusal::UnknownMember,
                ReconfigureRefusal::Unproven => ChangeRefusal::Unproven,
                ReconfigureRefusal::RoundExhausted => ChangeRefusal::RoundExhausted,
                ReconfigureRefusal::Moving => ChangeRefusal::Moving,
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

    /// The beat: one tick of the core, with the re-sends around it (the
    /// contract of a driver in paros-consensus), and the end of the calls
    /// that waited too long.
    fn beat(&mut self) {
        self.beats_since_declared = self.beats_since_declared.saturating_add(1);
        self.core.resend_matchmaking();
        self.core.resend_gc();
        self.core.tick();
        self.reader.tick();
        let now = self.core.ticks();
        let keep = self.config.tunables.pending_ticks;
        let fresh = |call: &Waiting| now.saturating_sub(call.since) <= keep;
        self.proposed.retain(|_, proposed| fresh(&proposed.call));
        self.reading.retain(|_, reading| fresh(&reading.call));
        self.taken
            .retain(|_, since| now.saturating_sub(*since) <= keep);
        // A tick can end a CheckQuorum window, so the members that hold the
        // log can change with no batch to persist.
        self.declare();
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
            ClientCall::Publish { set } => self.learn(&set),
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
        let op = match call {
            ClientCall::Read { from, max } => {
                let token = self.next_read;
                self.next_read += 1;
                // The node's own basis is the freshest one the reader can
                // know of.
                if let Some(basis) = self.core.read_basis() {
                    self.reader.learn_basis(basis);
                }
                match self.reader.read(token, self.id, None) {
                    ReadOpen::Opened => {
                        let call = self.waiting(reply_to, id);
                        self.reading.insert(token, Reading { call, from, max });
                    }
                    ReadOpen::TokenInUse => {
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
            } => Op::Write(Entry {
                leader,
                seq,
                records,
            }),
            ClientCall::SetLeader { new, old } => Op::Control(Control::SetLeader { new, old }),
            ClientCall::Truncate {
                leader,
                up_to,
                seen,
            } => Op::Control(Control::Truncate {
                leader,
                up_to,
                seen,
            }),
            // `take` answers a retirement, and `change` the calls that
            // change or read the members. A handover is a call to a journal
            // controller, the one owner of the matchmaker set: a node
            // answers nothing to it.
            ClientCall::Retire
            | ClientCall::Members
            | ClientCall::Reconfigure { .. }
            | ClientCall::Publish { .. }
            | ClientCall::StepDown { .. }
            | ClientCall::HandOver { .. } => return Ok(()),
        };
        // A node proposes each call alone and answers it from its own
        // walk: the request has no client id, so the client table and the
        // replies of the replicas pass it by.
        let request = Request::anonymous(op);
        let command = Command::single(request.clone());
        let proposed = self.core.propose(vec![request]);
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
            // The reader's messages: its requests to this node step the
            // core, the others go on the network.
            for (to, message) in self.reader.take_messages() {
                if to == self.id {
                    self.core.step(message);
                } else if let Some(address) = self.config.nodes.get(&to) {
                    let packet = Packet::Peer {
                        from: self.id,
                        message,
                    };
                    let _ = self.network.send(address, packet).await;
                }
            }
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
            let served: Vec<u64> = ready
                .read_states()
                .iter()
                .filter(|read| read.reader == self.id)
                .map(|read| read.ctx)
                .collect();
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
            // A move or a campaign that this batch started, and a view
            // that it changed, are declared before any message of the
            // batch leaves.
            self.declare();
            // 2. Send.
            for (audience, message) in messages {
                for to in audience.resolve(&pool, self.id) {
                    // An answer to this node's own reader stays here.
                    if to == self.id
                        && matches!(
                            message,
                            Message::PreReadAck { .. } | Message::ReadRefused { .. }
                        )
                    {
                        self.reader.step(message.clone());
                    } else if let Some(address) = self.config.nodes.get(&to) {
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
            for committed in committed {
                if let Some(proposed) = self.proposed.remove(&committed.slot) {
                    let answer = if committed.command == proposed.command {
                        if matches!(proposed.command.requests()[0].op, Op::Write(_))
                            && proposed.call.members != self.core.acceptors().members()
                        {
                            probe!(reachable, "paros-journal: a write is applied across a move");
                        }
                        let [outcome] = <[Outcome; 1]>::try_from(committed.outcomes)
                            .unwrap_or_else(|_| unreachable!("a node proposes one request a slot"));
                        ClientAnswer::Applied(outcome)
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
                "paros-journal: a node answers the set it believes"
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
        // A node proposes anonymous requests: the client table never
        // judges them, so no answer is a repeat or a stale request.
        Outcome::Repeat(_) | Outcome::Stale => {
            unreachable!("an anonymous request skips the client table")
        }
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

/// Why a move from the nodes `now` onto the nodes `target` (sorted, with no
/// repeat) leaves the journal with no failure to survive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplicationRefusal {
    /// A single journal keeps its one node.
    Single,
    /// A replicated journal never moves to fewer than
    /// [`Replication::LEAST`] nodes: such a set keeps no copy to heal a
    /// hidden damage from once the old members retire.
    BelowThree,
}

/// The refusal of a move from `now` onto `target` for the replication of
/// the journal, if any. A target equal to `now` moves nothing, so the core
/// answers it (`Unchanged`). The first configuration of the journal decides
/// the replication (a first configuration of two nodes is replicated), so
/// every node gives the same answer. The check comes after the shape check
/// (`UnknownMember`) and before the core.
fn replication_refusal(
    replication: Replication,
    now: &[NodeId],
    target: &[NodeId],
) -> Option<ReplicationRefusal> {
    if target == now {
        return None;
    }
    match replication {
        Replication::Single => Some(ReplicationRefusal::Single),
        Replication::Replicated if target.len() < Replication::LEAST => {
            Some(ReplicationRefusal::BelowThree)
        }
        Replication::Replicated => None,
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
        // `RoundExhausted`: no run opens that many rounds. Only a journal
        // controller refuses a handover while it runs one (`HandingOver`);
        // a node never answers it. `reconfigure` marks each case of
        // `Replication` where it refuses.
        ChangeRefusal::RoundExhausted | ChangeRefusal::HandingOver | ChangeRefusal::Replication => {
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
    use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};

    use super::*;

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
        fn scrub(&mut self) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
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
        let run = run_node(config, NodeId(1), NodeDisk(image), Unused, Unused, Unused);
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
        fn scrub(&mut self) -> impl Future<Output = io::Result<()>> {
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

    fn nodes(ids: &[u64]) -> Vec<NodeId> {
        let config = AcceptorConfig::try_new(
            ids.iter().copied().map(NodeId).collect(),
            QuorumSystem::Majority,
        )
        .expect("a configuration");
        config.members().to_vec()
    }

    #[test]
    fn a_single_journal_refuses_every_move() {
        let now = nodes(&[1]);
        for target in [nodes(&[2]), nodes(&[1, 2, 3])] {
            assert_eq!(
                replication_refusal(Replication::Single, &now, &target),
                Some(ReplicationRefusal::Single)
            );
        }
    }

    #[test]
    fn a_single_journal_moved_onto_its_own_node_moves_nothing() {
        let now = nodes(&[1]);
        assert_eq!(
            replication_refusal(Replication::Single, &now, &nodes(&[1, 1])),
            None
        );
    }

    #[test]
    fn a_replicated_journal_refuses_fewer_than_three_nodes() {
        let now = nodes(&[1, 2, 3]);
        for target in [nodes(&[1]), nodes(&[1, 2]), nodes(&[4, 4, 5])] {
            assert_eq!(
                replication_refusal(Replication::Replicated, &now, &target),
                Some(ReplicationRefusal::BelowThree),
                "{target:?}"
            );
        }
        assert_eq!(
            replication_refusal(Replication::Replicated, &now, &nodes(&[2, 3, 4])),
            None
        );
        // A first configuration of two nodes is replicated: a move onto
        // itself moves nothing, so the core answers it.
        let two = nodes(&[1, 2]);
        assert_eq!(
            replication_refusal(Replication::Replicated, &two, &two),
            None
        );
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
    fn a_published_set_moves_the_belief_and_an_older_one_does_not() {
        let config = journal(1);
        let set = |generation, members: [u64; 3]| {
            MatchmakerSet::new(
                MatchmakerGeneration(generation),
                members.map(MatchmakerId).to_vec(),
            )
        };
        // A controller tells the node of a later set: the node believes it.
        assert_eq!(
            answer_of(
                &config,
                ClientCall::Publish {
                    set: set(1, [0, 1, 2])
                }
            ),
            Some(ClientAnswer::HandingOver(MatchmakerGeneration(1)))
        );
        // The set the node boots on is generation 0; a publish of it keeps
        // the belief where it is.
        assert_eq!(
            answer_of(
                &config,
                ClientCall::Publish {
                    set: set(0, [0, 1, 2])
                }
            ),
            Some(ClientAnswer::HandingOver(MatchmakerGeneration(0)))
        );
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
}
