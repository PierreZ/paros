//! What the journal declares to a simulation with `shard!`: which nodes
//! hold its data, and what it needs from them.
//!
//! A simulation keeps every fault that it draws survivable: its fault
//! engine allows a reboot, a wipe or a storage fault only when each
//! declared shard still keeps what its rule needs (moonpool-buggify,
//! `shard`). Each call is the whole truth for its shard: the last call
//! wins. So each shard has one caller, the party that decides its members.
//! The journal declares its shards with the rule "keep a majority" of each
//! set:
//!
//! - its nodes ([`nodes`]): the leader declares them, because only the
//!   leader knows which configurations are in force: the one it leads
//!   with, and, while the garbage collection of a move is not effective,
//!   the one before it (`next`: the simulation holds on both). A `shard!`
//!   names at most two sets, so each older prior configuration in force
//!   has a shard of its own ([`older`], [`OLDER`] of them, empty when the
//!   leader has no such prior): Phase 1 needs a quorum of every
//!   configuration in force, so each one keeps a majority. A node that
//!   starts a move declares it at once, `members` the configuration it
//!   leaves and `next` the target, before the registration of the target
//!   leaves: once the registration reaches a matchmaker quorum, every
//!   later Phase 1 needs the target, while the node is still a candidate. Each node also declares each configuration that it registers at the
//!   matchmakers (a campaign, a move) in a shard of its own
//!   ([`registration`]), which it ends only once a garbage-collection floor
//!   above the highest ballot that registered it is effective: the
//!   registration can reach only some matchmakers, and a later leader whose
//!   campaign met none of them declares its own view in the shard of the
//!   nodes, while every later campaign that meets one of them needs a
//!   majority of the configuration (MMP §3.2). The caller that books a
//!   move (an operator's handle, a journal controller) declares its target
//!   in a shard of its own ([`booking`]) before the call leaves, since the
//!   leader declares the move only once the call reaches it. A journal
//!   controller chose the target from feedback that can be older than a
//!   wipe, so after the declaration it asks the target for feedback, and
//!   sends the call only once a Phase-1 quorum of it answered. Each call
//!   (a fence and a target) gets its own shard (`Bookings`). It ends when
//!   the answer says that the move started, or once a later fence passes
//!   it: the next [`crate::handle::Handle::members`] read of the handle that
//!   finds a later configuration in force, or a leader bound to a later
//!   configuration in the view of the controller. A refusal leaves it
//!   standing, since a copy of the call can still start the move at
//!   another node. A leader declares again when its view changes.
//!
//!   Leaders follow each other, and a deposed leader that does not know it
//!   yet still runs: its late call would replace the view of the leader
//!   that deposed it. So each call of the nodes shard carries a ballot
//!   that won its Phase 1 (the one its node leads at, also for the call of
//!   a move: never the fresh round of a campaign), and a call of a ballot
//!   below the highest one that declared is dropped (`admit_leader`). A
//!   leader that won a Phase 1 after another one did has the higher ballot
//!   (each matchmaker answers ballots in order and refuses a lower one
//!   after a higher one), and its view holds every configuration in force,
//!   so the call of the highest ballot is the truth until a later leader
//!   declares, also when its leader is dead.
//!
//!   A declaration names the host of every member of each configuration.
//!   A member that holds nothing yet (a spare whose disk was wiped before
//!   a move named it) is no copy for the simulation until a record of the
//!   journal lands on its disk: the journal names its records
//!   (`JournalConfig::shard` of moonpool-journal), and the fault engine
//!   counts a copy that a call adds only once its disk holds one.
//! - each matchmaker set ([`matchmakers`]), one shard per generation,
//!   which keeps a quorum of the set: the owner of the matchmaker set, a
//!   journal controller, declares it when its handover chose a set: the
//!   members that hold the bootstrap of the new set (each one holds a
//!   whole copy), then every member once each one serves it. A set is
//!   chosen once, so two owners declare the same one. Until a quorum of
//!   the new set serves it, the shard of the new set keeps the old set
//!   too, as a move. Only the votes of the decree in the old set and the
//!   members that serve the new set know which set the decree chose, and
//!   the owner keeps nothing on disk: an owner that stops before any
//!   member serves leaves the next owner only the old set to learn the
//!   choice from (`specs/tla/handover-heal/`, the durable knower). A move
//!   keeps the larger quorum of the two sets. Once every member of the
//!   set in force serves it, every controller declares the whole set and
//!   ends the bookings and the shards of the sets below it: when a decree
//!   adopted the vote of another owner, no owner knows the holders until
//!   the set is published. A controller with an old view adds a shard and
//!   never replaces the shard of a later set, and a controller declares no
//!   set below one that it saw whole.
//! - its matchmaker pool ([`matchmaker_pool`]): every matchmaker of the
//!   journal keeps at least as many clean copies as the set that the
//!   owner chose last, so a lost member of the set always has a spare
//!   to replace it (#1766 (matchmaker failure: one owner), open point 3: a
//!   set with a lost member and no spare cannot heal). The owner declares
//!   it with the set: the size of the set it chose. An operator's handle
//!   that asks for a handover declares a booking of its own
//!   ([`matchmaker_booking`]) before the call leaves, which keeps every
//!   member of the target until the handle reads a later set in force.
//! - the handover that an owner drives ([`matchmaker_owner_booking`] and
//!   [`matchmaker_owner_holders`]), from the owner's first request on:
//!   each target keeps a quorum of its members, and a quorum of the
//!   members that took its bootstrap (`OwnerBooking`). A member of a
//!   target may lose its store before it takes the bootstrap, and a
//!   holder past a quorum of holders may lose it too (#1841 (a later
//!   owner cannot bootstrap a chosen set again), `Keep = "booking"` of
//!   `specs/tla/handover-rebuild/`). Once every member of a
//!   later set serves it, every controller ends the bookings of the
//!   generations below, and ends them again for each replaced generation
//!   that a matchmaker reported since: a controller that restarted with a
//!   view of only old members can book a handover of a replaced set, which
//!   chooses no new set, and go down.
//!
//! A matchmaker store counts for every shard of its journal's matchmakers
//! ([`matchmaker_family`]), so a wipe or damage of it costs each one. A
//! matchmaker store checks nothing while it runs and repairs no damage
//! from a peer, so every shard of the matchmakers is declared with
//! `repairs = false` (#1851 (damage on a matchmaker store is never
//! repaired)). The store still reads around a damaged metainfo copy from
//! its twin, and serves on it: the fault engine counts such a copy as
//! lost only once the disk shows it ruined (nothing left to read it
//! from), and keeps it from a fault that would ruin it.
//! A node store counts for every shard of its journal's nodes that holds
//! no record ([`node_families`]): the older prior configurations, the
//! registrations and the bookings. A damage of its bytes that hold no
//! record, which can make the store refuse its whole disk, costs each one.
//!
//! The program declares the first configuration, the first matchmaker
//! set and the matchmaker pool once with [`declare_first`], before it
//! starts a task. Outside a
//! simulation, every declaration is inert: nothing is evaluated and
//! nothing is recorded.
//!
//! The shard of a registration that a node
//! restarted, retired or lost its disk after stays declared, and a booking
//! stays until a later fence
//! passes it, or for the rest of the run when its caller never calls again or
//! restarts: these are entries of `docs/design/known-limits.md`.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use moonpool_buggify::shard;
use moonpool_buggify::shard::Keep;

use paros_consensus::journal::JournalId;
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_consensus::{Ballot, NodeId};

use crate::config::{Address, JournalConfig};
use crate::wire::{ChangeRefusal, ClientAnswer};

/// The highest leader of each journal that declared its nodes: the round
/// and the node of its ballot ([`admit_leader`]).
///
/// The fence lives beside the shard book of the simulation: a run of a
/// simulation is one thread, and [`declare_first`] clears the entry of its
/// journal at the start of each run. Outside a simulation nothing reads or
/// writes it.
#[derive(Debug, Default)]
pub(crate) struct Fence {
    highest: BTreeMap<JournalId, (u64, NodeId)>,
}

impl Fence {
    /// Whether the leader at `ballot` may declare the nodes of `journal`:
    /// no leader of a higher ballot declared them. The step of the ballot
    /// does not count: the steps of one round and node are the moves of one
    /// leader, which declares them in order, and a move that times out
    /// leaves its leader at the step before. An admitted ballot is the new
    /// fence.
    pub(crate) fn admit(&mut self, journal: JournalId, ballot: Ballot) -> bool {
        let leader = (ballot.round, ballot.node);
        match self.highest.get(&journal) {
            Some(highest) if leader < *highest => false,
            _ => {
                self.highest.insert(journal, leader);
                true
            }
        }
    }

    /// Forgets the leaders of `journal`: a new run starts.
    pub(crate) fn clear(&mut self, journal: JournalId) {
        self.highest.remove(&journal);
    }
}

thread_local! {
    static FENCE: RefCell<Fence> = RefCell::new(Fence::default());
}

/// Whether the leader at `ballot` may declare the nodes of the journal of
/// `config` ([`Fence::admit`]). A leader of a lower ballot is deposed: the
/// leader of the higher ballot won its Phase 1 later and declared a view
/// that holds every configuration in force. `ballot` must have won its
/// Phase 1: a round that never wins would hide the leader that wins
/// instead. A call that runs before [`declare_first`] in a run reads the
/// fence of the run before it; a dropped leader calls again at its next
/// declaration.
pub(crate) fn admit_leader(config: &JournalConfig, ballot: Ballot) -> bool {
    FENCE.with(|fence| fence.borrow_mut().admit(config.journal, ballot))
}

/// The name of the shard of the nodes of `journal`.
#[must_use]
pub fn nodes(journal: JournalId) -> String {
    format!("journal {} nodes", journal.0)
}

/// How many older prior configurations a leader declares, each in a shard
/// of its own ([`older`]). A leader with more prior configurations than
/// `OLDER + 1` leaves the oldest undeclared, and the declared check of
/// journal-sim turns the seed red.
pub const OLDER: usize = 3;

/// The name of the shard of the `index`-th older prior configuration of
/// `journal`, counted from the one before the last prior configuration.
#[must_use]
pub fn older(journal: JournalId, index: usize) -> String {
    format!("journal {} nodes older {index}", journal.0)
}

/// The start of the name of the shard of each matchmaker set of `journal`
/// ([`matchmakers`]).
#[must_use]
pub fn matchmaker_sets(journal: JournalId) -> String {
    format!("journal {} matchmakers of generation ", journal.0)
}

/// The name of the shard of the matchmaker set of `generation` of
/// `journal`. Each set has a shard of its own: a controller that declares
/// a set from an old view adds a shard, and never replaces the shard of a
/// later set.
#[must_use]
pub fn matchmakers(journal: JournalId, generation: MatchmakerGeneration) -> String {
    format!("{}{}", matchmaker_sets(journal), generation.0)
}

/// The name of the shard of the move that the caller at `by` asks of
/// `journal`: the configuration `members`, fenced by `since`. One caller is
/// one address, so the clones of one handle share their shards; each
/// (fence, target) pair has a shard of its own, so two calls of one caller
/// never replace each other's shard. The shard holds no record: it only
/// keeps a majority of the hosts of the target.
#[must_use]
pub fn booking(journal: JournalId, by: &Address, since: Ballot, members: &[NodeId]) -> String {
    let named: Vec<String> = members.iter().map(|id| id.0.to_string()).collect();
    format!(
        "journal {} booking by {by} since {since} naming {}",
        journal.0,
        named.join(" ")
    )
}

/// The moves that one caller booked and whose shards still stand: each is
/// a fence (`since`) and a target. A caller declares a target before its
/// call leaves, since the leader declares the move only once the call
/// reaches it, and a target that loses its majority in between binds every
/// later campaign once it is registered. The caller books only a call
/// fenced by the latest fence that it read in force ([`Self::book`]): no
/// booking can stand for good on a fence that never comes, or on a fence
/// that a later one already passed.
#[derive(Debug, Default)]
pub(crate) struct Bookings {
    booked: BTreeSet<(Ballot, Vec<NodeId>)>,
    /// The latest fence of a configuration that the caller read in force.
    read: Option<Ballot>,
}

impl Bookings {
    /// Declares the target `members` of the call fenced by `since` that the
    /// caller at `by` sends next: its hosts `hosts` must keep a majority.
    ///
    /// A fence above every fence that the caller read in force names a
    /// configuration that the caller has no evidence of: nothing is
    /// booked. Such a booking could stand for good (no later fence passes
    /// a fence that never comes), and it would keep a majority of the
    /// target from every fault for the rest of the run. A fence below the
    /// latest one that the caller read in force is passed already: every
    /// leader that knows the later fence refuses the call
    /// ([`Self::end_below`]), so nothing is booked either. A deposed leader
    /// still bound to the old fence can take it, and declares the target in
    /// the shard of its registration before it registers it
    /// (`docs/design/known-limits.md`). Such a booking would stand until the caller reads a later
    /// fence, which may never come, and its target may have lost its
    /// majority before the call (#1839 (damage in a node store does not
    /// cost its registration shards)). Returns whether it booked.
    #[must_use]
    pub(crate) fn book(
        &mut self,
        config: &JournalConfig,
        by: &Address,
        since: Ballot,
        members: &[NodeId],
        hosts: &[String],
    ) -> bool {
        if self.read != Some(since) {
            return false;
        }
        shard!(
            booking(config.journal, by, since, members),
            keep = Keep::Majority,
            members = hosts
        );
        self.booked.insert((since, members.to_vec()));
        true
    }

    /// The caller read a configuration bound to `since` in force.
    pub(crate) fn read(&mut self, since: Ballot) {
        self.read = self.read.max(Some(since));
    }

    /// Ends the shard of the call fenced by `since` to `members`, if it
    /// stands: the call started (its leader declared the move before it
    /// answered) or never starts.
    pub(crate) fn end(
        &mut self,
        config: &JournalConfig,
        by: &Address,
        since: Ballot,
        members: &[NodeId],
    ) {
        if self.booked.remove(&(since, members.to_vec())) {
            shard!(booking(config.journal, by, since, members), gone);
        }
    }

    /// Ends the shard of every call fenced below `since`: a configuration
    /// bound to `since` was in force, and a leader refuses a call whose
    /// fence is not the configuration in force (`ChangeRefusal::Stale`).
    pub(crate) fn end_below(&mut self, config: &JournalConfig, by: &Address, since: Ballot) {
        let below: Vec<(Ballot, Vec<NodeId>)> = self
            .booked
            .iter()
            .take_while(|(fence, _)| *fence < since)
            .cloned()
            .collect();
        for (fence, members) in below {
            self.end(config, by, fence, &members);
        }
    }
}

/// Whether the answer `answer` to a reconfiguration call settles its
/// booking: the move started, and its leader declared it before the answer
/// left. A refusal settles nothing: it tells the state of one node, and a
/// copy of the call that the network repeated or that an earlier hop left
/// at another node can still start the move there (L25 of
/// `docs/design/known-limits.md`), so the booking stands until
/// a later fence passes it. The one exception is a refusal for
/// [`ChangeRefusal::Replication`]: it reads only the first configuration,
/// the target and the configuration bound to `since`, which every node that
/// passes the `Stale` fence holds alike, so no copy of the call starts the
/// move anywhere.
pub(crate) fn settles_booking(answer: &ClientAnswer) -> bool {
    matches!(
        answer,
        ClientAnswer::Reconfiguring(_) | ClientAnswer::ChangeRefused(ChangeRefusal::Replication)
    )
}

/// The name of the shard of the configuration `members` that `node` of
/// `journal` registered at the matchmakers: one shard for each node and
/// each configuration it registered.
#[must_use]
pub fn registration(journal: JournalId, node: NodeId, members: &[NodeId]) -> String {
    let named: Vec<String> = members.iter().map(|id| id.0.to_string()).collect();
    format!(
        "journal {} registration of node {} naming {}",
        journal.0,
        node.0,
        named.join(" ")
    )
}

/// Declares the configuration `members` that `node` registered: its hosts
/// `hosts`, which must keep a majority.
pub(crate) fn declare_registration(
    config: &JournalConfig,
    node: NodeId,
    members: &[NodeId],
    hosts: &[String],
) {
    shard!(
        registration(config.journal, node, members),
        keep = Keep::Majority,
        members = hosts
    );
}

/// Ends the shard of the configuration `members` that `node` registered.
pub(crate) fn end_registration(config: &JournalConfig, node: NodeId, members: &[NodeId]) {
    shard!(registration(config.journal, node, members), gone);
}

/// The configurations of `registered` (each with the highest ballot that
/// registered it) that the garbage-collection floor `floor` passed: each
/// highest ballot is below it. A floor that a matchmaker quorum took
/// durably hides every registration below it from each later campaign
/// (MMP §3.4), also one that reaches a matchmaker after the floor: the
/// campaign takes the highest watermark of its quorum.
pub(crate) fn passed(
    registered: &BTreeMap<Vec<NodeId>, Ballot>,
    floor: Option<Ballot>,
) -> Vec<Vec<NodeId>> {
    let Some(floor) = floor else {
        return Vec::new();
    };
    registered
        .iter()
        .filter(|(_, ballot)| **ballot < floor)
        .map(|(members, _)| members.clone())
        .collect()
}

/// Declares the nodes of the journal of `config`: the hosts `members`, and
/// `next` during a move. Each set must keep a majority.
pub(crate) fn declare_nodes(config: &JournalConfig, members: &[String], next: Option<&[String]>) {
    let name = nodes(config.journal);
    match next {
        None => shard!(name, keep = Keep::Majority, members = members),
        Some(next) => shard!(name, keep = Keep::Majority, members = members, next = next),
    }
}

/// Declares the older prior configurations `older` of the journal of
/// `config` (the hosts of each, oldest first), one shard each, and empties
/// the shards of [`OLDER`] that no prior fills: an empty set keeps nothing.
pub(crate) fn declare_older(config: &JournalConfig, older: &[Vec<String>]) {
    let none: Vec<String> = Vec::new();
    for index in 0..OLDER {
        let members = older.get(index).unwrap_or(&none);
        shard!(
            self::older(config.journal, index),
            keep = Keep::Majority,
            members = members
        );
    }
}

/// Declares the shard of the matchmaker set `set` of the journal of
/// `config`: `members`, the hosts of the members that hold it. It keeps a
/// quorum of `set`: `members` can name only a quorum of `set`, where a
/// majority of the list is no quorum of the set.
pub(crate) fn declare_matchmakers(config: &JournalConfig, set: &MatchmakerSet, members: &[String]) {
    shard!(
        matchmakers(config.journal, set.generation),
        keep = Keep::AtLeast(quorum_size(set)),
        members = members,
        repairs = false
    );
}

/// Declares the shard of the chosen set `set` as a move from the set
/// `before` it: `old`, the hosts of `before`, and `holders`, the hosts of
/// the members of `set` that hold it. Each list keeps a quorum of its own
/// set, so the shard keeps the larger quorum of the two: a quorum of
/// `before` holds the votes of the decree that chose `set`.
pub(crate) fn declare_move(
    config: &JournalConfig,
    before: &MatchmakerSet,
    set: &MatchmakerSet,
    old: &[String],
    holders: &[String],
) {
    let need = quorum_size(before).max(quorum_size(set));
    shard!(
        matchmakers(config.journal, set.generation),
        keep = Keep::AtLeast(need),
        members = old,
        next = holders,
        repairs = false
    );
}

/// Ends the shard of the matchmaker set of `generation`, if it stands: a
/// quorum of a later set serves, or the shard of a later set keeps it.
pub(crate) fn end_matchmakers(config: &JournalConfig, generation: MatchmakerGeneration) {
    shard!(matchmakers(config.journal, generation), gone);
}

/// The size of the smallest quorum of `set`.
pub(crate) fn quorum_size(set: &MatchmakerSet) -> usize {
    let members = set.members();
    (0..=members.len())
        .find(|&size| set.has_quorum(&members[..size].iter().copied().collect()))
        .expect("the whole set is a quorum")
}

/// The name of the shard of the matchmaker pool of `journal`: every
/// matchmaker that a set may name.
#[must_use]
pub fn matchmaker_pool(journal: JournalId) -> String {
    format!("journal {} matchmaker pool", journal.0)
}

/// Declares the matchmaker pool of the journal of `config`: every
/// matchmaker of the pool keeps at least `need` clean copies, the size of
/// the set that the owner chose. `host` names the process of an
/// address.
pub(crate) fn declare_matchmaker_pool(
    config: &JournalConfig,
    need: usize,
    host: &impl Fn(&Address) -> String,
) {
    let pool: Vec<MatchmakerId> = config.matchmakers.keys().copied().collect();
    let hosts = matchmaker_hosts(config, &pool, host);
    shard!(
        matchmaker_pool(config.journal),
        keep = Keep::AtLeast(need),
        members = hosts,
        repairs = false
    );
}

/// The name of the shard of the target of the handover that the owner at
/// `by` drives from the set of `generation`: a quorum of each target.
#[must_use]
pub fn matchmaker_owner_booking(
    journal: JournalId,
    by: &Address,
    generation: MatchmakerGeneration,
) -> String {
    format!(
        "journal {} matchmaker handover by {by} of generation {}",
        journal.0, generation.0
    )
}

/// The name of the shard of the bootstrap holders of the handover that the
/// owner at `by` drives from the set of `generation`: the members of each
/// target that took its bootstrap, a quorum of the target among them.
#[must_use]
pub fn matchmaker_owner_holders(
    journal: JournalId,
    by: &Address,
    generation: MatchmakerGeneration,
) -> String {
    format!(
        "journal {} matchmaker holders by {by} of generation {}",
        journal.0, generation.0
    )
}

/// One target that an owner booked: its members, how many of them the
/// faults may take, and the members that took its bootstrap. A target
/// that the owner bootstraps may lose the members outside its smallest
/// quorum; a chosen set that the owner met with no set before (a member
/// named a set past the next one) may lose none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BookedTarget {
    /// The members of the target.
    pub(crate) members: BTreeSet<MatchmakerId>,
    /// The members that the faults may take.
    pub(crate) slack: usize,
    /// The members that took the bootstrap of the target.
    pub(crate) holders: BTreeSet<MatchmakerId>,
    /// The size of the smallest quorum of the target.
    pub(crate) quorum: usize,
}

/// What an owner books for the handovers of one generation that it drives
/// (#1841 (a later owner cannot bootstrap a chosen set again)): each target
/// keeps a quorum of its members alive, and a quorum of it among the
/// members that took its bootstrap. The decree can choose a target while
/// its owner is down, before any party declares the chosen set: its
/// holders then keep its state until a later owner declares it
/// (`specs/tla/handover-rebuild/`, `Keep = "booking"`; the control
/// `knower_two` books a frozen quorum of the set before instead, which a
/// member that never held that set breaks).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct OwnerBooking {
    /// The targets, each once.
    pub(crate) targets: Vec<BookedTarget>,
}

impl OwnerBooking {
    /// Adds `members` as a target that may lose `slack` members and whose
    /// smallest quorum has `quorum` members, or lowers the slack of the
    /// same target, and adds `holders` to the members that took its
    /// bootstrap. Whether the booking changed.
    pub(crate) fn add(
        &mut self,
        members: &[MatchmakerId],
        slack: usize,
        quorum: usize,
        holders: &[MatchmakerId],
    ) -> bool {
        let members: BTreeSet<MatchmakerId> = members.iter().copied().collect();
        assert!(
            holders.iter().all(|h| members.contains(h)),
            "a holder of the bootstrap of a target is a member of it"
        );
        let mut changed = false;
        let index = if let Some(index) = self.targets.iter().position(|t| t.members == members) {
            index
        } else {
            self.targets.push(BookedTarget {
                members,
                slack,
                holders: BTreeSet::new(),
                quorum,
            });
            changed = true;
            self.targets.len() - 1
        };
        let booked = &mut self.targets[index];
        if booked.slack > slack {
            booked.slack = slack;
            changed = true;
        }
        for holder in holders {
            changed |= booked.holders.insert(*holder);
        }
        changed
    }

    /// Every member of every target.
    fn union(&self) -> Vec<MatchmakerId> {
        let union: BTreeSet<MatchmakerId> = self
            .targets
            .iter()
            .flat_map(|t| t.members.iter().copied())
            .collect();
        union.into_iter().collect()
    }

    /// The members of the union of the targets that the faults may take:
    /// as many as the target with the least slack may lose, since they
    /// can all fall in one target.
    fn target_slack(&self) -> usize {
        self.targets.iter().map(|t| t.slack).min().unwrap_or(0)
    }

    /// Every holder of the bootstrap of every target.
    fn holders(&self) -> Vec<MatchmakerId> {
        let union: BTreeSet<MatchmakerId> = self
            .targets
            .iter()
            .flat_map(|t| t.holders.iter().copied())
            .collect();
        union.into_iter().collect()
    }

    /// The holders that the faults may take: as many as leaves a quorum of
    /// each target among its holders (all of them while fewer hold it),
    /// since they can all fall in one target.
    fn holder_slack(&self) -> usize {
        self.targets
            .iter()
            .filter(|t| !t.holders.is_empty())
            .map(|t| t.holders.len().saturating_sub(t.quorum))
            .min()
            .unwrap_or(0)
    }
}

/// Declares the booking of the owner at `by` for the handovers from the
/// set of `generation` ([`OwnerBooking`]): the shard of its targets, from
/// which the faults take at most the smallest slack, and the shard of the
/// holders of their bootstraps, from which they take at most as many as
/// leaves a quorum of each target among its holders.
///
/// A holder can lose its store after its ack and before this declaration
/// (past a quorum of holders). The engine reads each named copy when a
/// shard is declared, so it counts that copy as lost, not as clean. A matchmaker store counts for both
/// as for every shard of the matchmakers of its journal
/// ([`matchmaker_family`]).
pub(crate) fn book_owner(
    config: &JournalConfig,
    by: &Address,
    generation: MatchmakerGeneration,
    booking: &OwnerBooking,
    host: &impl Fn(&Address) -> String,
) {
    let hosts = matchmaker_hosts(config, &booking.union(), host);
    shard!(
        matchmaker_owner_booking(config.journal, by, generation),
        keep = Keep::AllBut(booking.target_slack()),
        members = hosts,
        repairs = false
    );
    let holders = booking.holders();
    if !holders.is_empty() {
        let hosts = matchmaker_hosts(config, &holders, host);
        shard!(
            matchmaker_owner_holders(config.journal, by, generation),
            keep = Keep::AllBut(booking.holder_slack()),
            members = hosts,
            repairs = false
        );
    }
}

/// Ends the shard of the target that the owner at `by` booked for the
/// handover from the set of `generation`, if it stands.
pub(crate) fn end_matchmaker_owner_booking(
    config: &JournalConfig,
    by: &Address,
    generation: MatchmakerGeneration,
) {
    shard!(
        matchmaker_owner_booking(config.journal, by, generation),
        gone
    );
    shard!(
        matchmaker_owner_holders(config.journal, by, generation),
        gone
    );
}

/// The prefixes of the names of the shards of `journal` that hold no
/// record and that a node store counts for: the older prior
/// configurations ([`older`]), the registrations ([`registration`]) and
/// the bookings of moves ([`booking`]). Each keeps a majority of the hosts
/// of a configuration of nodes, and a node store refuses its whole disk on
/// damage that it cannot repair, so such damage costs its copy of each
/// (#1839 (damage in a node store does not cost its registration shards)).
/// None of them matches the shard of the nodes ([`nodes`]), whose records
/// the store names.
#[must_use]
pub fn node_families(journal: JournalId) -> Vec<String> {
    vec![
        format!("journal {} nodes older ", journal.0),
        format!("journal {} registration of node ", journal.0),
        format!("journal {} booking by ", journal.0),
    ]
}

/// The prefix of the name of every shard of the matchmakers of `journal`:
/// the set, the pool, and the bookings of each caller and each owner. A
/// matchmaker store counts for each of them on the machines that it names
/// (`JournalConfig::families` of moonpool-journal).
#[must_use]
pub fn matchmaker_family(journal: JournalId) -> String {
    format!("journal {} matchmaker", journal.0)
}

/// The name of the shard of the handover that the caller at `by` asks of
/// `journal`: the set of `generation` to `members`. It keeps every member
/// of the target, so that the pool is as large as the target once the
/// owner chooses it, as [`matchmaker_pool`] keeps it for the set in force.
#[must_use]
pub fn matchmaker_booking(
    journal: JournalId,
    by: &Address,
    generation: MatchmakerGeneration,
    members: &[MatchmakerId],
) -> String {
    let named: Vec<String> = members.iter().map(|id| id.0.to_string()).collect();
    format!(
        "journal {} matchmaker booking by {by} of generation {} naming {}",
        journal.0,
        generation.0,
        named.join(" ")
    )
}

/// The handovers that one caller booked and whose shards still stand:
/// each is the generation that it replaces and its target. The owner
/// declares the pool for a set only once its decree chose it, and a
/// member of the target lost in between would leave the chosen set with
/// no spare: the booking covers the time between. A booking keeps the
/// members of the target, not a count of the pool. Its shard has a name
/// of its own, which no store claims, so the fault engine counts each
/// machine that it names as a whole copy, also one that lost its store
/// before: the caller names only matchmakers that hold theirs, and checks
/// it with no await between the check and the booking.
///
/// A booking stands until the caller reads a later set in force
/// ([`Self::end_below`]), or to the end of the run: a copy of the call
/// can still start the handover until then. The caller books only a
/// handover of the latest set that it read in force ([`Self::book`]): no
/// booking can stand for good on a set that never comes.
#[derive(Debug, Default)]
pub(crate) struct HandOverBookings {
    booked: BTreeSet<(MatchmakerGeneration, Vec<MatchmakerId>)>,
    /// The latest generation of a set that the caller read in force.
    read: Option<MatchmakerGeneration>,
}

impl HandOverBookings {
    /// Declares the handover of the set of `generation` to `members` that
    /// the caller at `by` sends next: every member of the target keeps its
    /// store, so the pool holds as many clean copies as the target.
    ///
    /// Only a handover of the latest set that the caller read in force is
    /// booked. A `generation` above it names a set that the caller has no
    /// evidence of: such a booking could stand for good (a set that never
    /// comes is never passed), and it would keep the target from every
    /// fault for the rest of the run. A `generation` below it never
    /// chooses its target: the set of the read was chosen out of it, so
    /// its decree adopts that vote (Matchmaker Paxos §5). Returns whether
    /// it booked.
    #[must_use]
    pub(crate) fn book(
        &mut self,
        config: &JournalConfig,
        by: &Address,
        generation: MatchmakerGeneration,
        members: &[MatchmakerId],
        host: &impl Fn(&Address) -> String,
    ) -> bool {
        if self.read != Some(generation) {
            return false;
        }
        let mut target = members.to_vec();
        target.sort_unstable();
        target.dedup();
        let hosts = matchmaker_hosts(config, &target, host);
        shard!(
            matchmaker_booking(config.journal, by, generation, members),
            keep = Keep::All,
            members = hosts,
            repairs = false
        );
        self.booked.insert((generation, members.to_vec()));
        true
    }

    /// Ends the shard of every handover of a generation below `in_force`:
    /// a set of `in_force` serves, so each such handover ended (its set was
    /// chosen, and its owner declared the pool for it before any member
    /// served) or never runs (a controller refuses a stale generation).
    pub(crate) fn end_below(
        &mut self,
        config: &JournalConfig,
        by: &Address,
        in_force: MatchmakerGeneration,
    ) {
        self.read = self.read.max(Some(in_force));
        let below: Vec<(MatchmakerGeneration, Vec<MatchmakerId>)> = self
            .booked
            .iter()
            .take_while(|(generation, _)| *generation < in_force)
            .cloned()
            .collect();
        for (generation, members) in below {
            self.booked.remove(&(generation, members.clone()));
            shard!(
                matchmaker_booking(config.journal, by, generation, &members),
                gone
            );
        }
    }
}

/// The hosts of `members`, in the order of the members.
pub(crate) fn hosts(
    config: &JournalConfig,
    members: &[NodeId],
    host: &impl Fn(&Address) -> String,
) -> Vec<String> {
    members
        .iter()
        .filter_map(|id| config.nodes.get(id))
        .map(host)
        .collect()
}

/// The hosts of the matchmakers `members`, in their order.
pub(crate) fn matchmaker_hosts(
    config: &JournalConfig,
    members: &[MatchmakerId],
    host: &impl Fn(&Address) -> String,
) -> Vec<String> {
    members
        .iter()
        .filter_map(|id| config.matchmakers.get(id))
        .map(host)
        .collect()
}

/// Declares the first configuration of the journal of `config`, its
/// first matchmaker set and its matchmaker pool. `host` names the process of an address, as
/// [`crate::ports::Network::host`] does. A program calls it once, before it
/// starts a task: a later call could replace the declaration of a leader.
/// It also clears the fence of the leaders of the journal (`Fence`), so
/// that a run does not keep the ballots of the run before it.
pub fn declare_first(config: &JournalConfig, host: impl Fn(&Address) -> String) {
    if moonpool_buggify::shard::is_active() {
        FENCE.with(|fence| fence.borrow_mut().clear(config.journal));
    }
    let members = hosts(config, &config.members, &host);
    declare_nodes(config, &members, None);
    declare_older(config, &[]);
    let first = MatchmakerSet::new(
        MatchmakerGeneration::default(),
        config.matchmaker_members.clone(),
    );
    let set = matchmaker_hosts(config, first.members(), &host);
    declare_matchmakers(config, &first, &set);
    declare_matchmaker_pool(config, config.matchmaker_members.len(), &host);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::ChangeRefusal;

    fn ballot(round: u64, node: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(node),
            step: 0,
        }
    }

    #[test]
    fn an_owner_booking_keeps_a_quorum_of_each_target_among_its_holders() {
        let ids =
            |ids: &[u64]| -> Vec<MatchmakerId> { ids.iter().map(|&id| MatchmakerId(id)).collect() };
        let mut booking = OwnerBooking::default();
        // A new target with no holder yet: only its members are booked.
        assert!(booking.add(&ids(&[1, 2, 3]), 1, 2, &[]));
        assert_eq!(booking.holders(), Vec::<MatchmakerId>::new());
        assert!(!booking.add(&ids(&[1, 2, 3]), 1, 2, &[]), "nothing new");
        // While fewer than a quorum hold the bootstrap, every holder stays.
        assert!(booking.add(&ids(&[1, 2, 3]), 1, 2, &ids(&[1])));
        assert_eq!(booking.holder_slack(), 0);
        assert!(booking.add(&ids(&[1, 2, 3]), 1, 2, &ids(&[1, 2])));
        assert_eq!(booking.holder_slack(), 0);
        // A third holder may be lost: a quorum of holders is left.
        assert!(booking.add(&ids(&[1, 2, 3]), 1, 2, &ids(&[3])));
        assert_eq!(booking.holders(), ids(&[1, 2, 3]));
        assert_eq!(booking.holder_slack(), 1);
        // A second target with one holder: the faults may take holders of
        // either target, so the smaller slack counts.
        assert!(booking.add(&ids(&[1, 2, 4]), 1, 2, &ids(&[4])));
        assert_eq!(booking.holders(), ids(&[1, 2, 3, 4]));
        assert_eq!(booking.holder_slack(), 0);
        assert_eq!(booking.target_slack(), 1);
        // A chosen set met with no set before keeps every member.
        assert!(booking.add(&ids(&[1, 2, 3]), 0, 2, &[]));
        assert_eq!(booking.target_slack(), 0);
    }

    #[test]
    fn only_a_start_or_a_static_refusal_settles_a_booking() {
        assert!(settles_booking(&ClientAnswer::Reconfiguring(ballot(4, 1))));
        assert!(settles_booking(&ClientAnswer::ChangeRefused(
            ChangeRefusal::Replication
        )));
        for refusal in [
            ChangeRefusal::Stale,
            ChangeRefusal::Moving,
            ChangeRefusal::Unchanged,
            ChangeRefusal::UnknownMember,
            ChangeRefusal::Retired,
            ChangeRefusal::Unproven,
            ChangeRefusal::RoundExhausted,
            ChangeRefusal::HandingOver,
        ] {
            assert!(
                !settles_booking(&ClientAnswer::ChangeRefused(refusal)),
                "{refusal:?} tells one node only"
            );
        }
    }

    #[test]
    fn a_deposed_leader_never_replaces_the_view_of_a_later_one() {
        let journal = JournalId(1);
        let other = JournalId(2);
        let mut fence = Fence::default();
        assert!(
            fence.admit(journal, ballot(2, 2)),
            "the first leader declares"
        );
        // A leader of an earlier ballot that did not see the later one yet.
        assert!(!fence.admit(journal, ballot(1, 3)));
        assert!(
            !fence.admit(journal, ballot(2, 1)),
            "a lower node breaks the tie"
        );
        // The same leader declares again, and its moves (later steps of its
        // ballot) and a move that times out back to the step before.
        assert!(fence.admit(journal, ballot(2, 2)));
        let moved = Ballot {
            step: 1,
            ..ballot(2, 2)
        };
        assert!(fence.admit(journal, moved));
        assert!(fence.admit(journal, ballot(2, 2)));
        // A later leader, and each journal has its own fence.
        assert!(fence.admit(journal, ballot(3, 1)));
        assert!(!fence.admit(journal, ballot(2, 2)));
        assert!(fence.admit(other, ballot(1, 1)));
        // A new run starts from no leader.
        fence.clear(journal);
        assert!(fence.admit(journal, ballot(1, 1)));
    }

    #[test]
    fn a_fence_ends_only_the_bookings_below_it() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers);
        let by = Address("handle".to_owned());
        let mut bookings = Bookings::default();
        assert!(
            !bookings.book(&config, &by, ballot(1, 0), &[NodeId(1), NodeId(2)], &[]),
            "a caller that read no fence books nothing"
        );
        bookings.read(ballot(1, 0));
        // A forged fence names a configuration that never comes.
        assert!(!bookings.book(&config, &by, ballot(u64::MAX, 0), &[NodeId(1)], &[]));
        assert!(bookings.book(&config, &by, ballot(1, 0), &[NodeId(1), NodeId(2)], &[]));
        assert!(bookings.book(&config, &by, ballot(1, 0), &[NodeId(1), NodeId(3)], &[]));
        bookings.read(ballot(2, 1));
        assert!(
            !bookings.book(&config, &by, ballot(1, 0), &[NodeId(2), NodeId(3)], &[]),
            "a fence that a later one passed books nothing"
        );
        assert!(bookings.book(&config, &by, ballot(2, 1), &[NodeId(2), NodeId(3)], &[]));
        bookings.end_below(&config, &by, ballot(2, 1));
        let left: Vec<_> = bookings.booked.iter().cloned().collect();
        assert_eq!(left, vec![(ballot(2, 1), vec![NodeId(2), NodeId(3)])]);
        bookings.end(&config, &by, ballot(2, 1), &[NodeId(2), NodeId(3)]);
        assert!(bookings.booked.is_empty());
        // An end of a booking that does not stand changes nothing.
        bookings.end(&config, &by, ballot(2, 1), &[NodeId(2), NodeId(3)]);
        assert!(bookings.booked.is_empty());
    }

    #[test]
    fn a_handover_booking_names_only_a_set_that_the_caller_read() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2, 3].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers);
        let by = Address("handle".to_owned());
        let host = |a: &Address| a.0.clone();
        let target = [1, 2, 3].map(MatchmakerId);
        let mut bookings = HandOverBookings::default();
        assert!(
            !bookings.book(&config, &by, MatchmakerGeneration(0), &target, &host),
            "a caller that read no set books nothing"
        );
        bookings.end_below(&config, &by, MatchmakerGeneration(2));
        // A forged generation names a set that never comes: a booking of it
        // would stand for good and keep its target from every fault.
        assert!(!bookings.book(&config, &by, MatchmakerGeneration(u64::MAX), &target, &host));
        assert!(!bookings.book(&config, &by, MatchmakerGeneration(3), &target, &host));
        assert!(bookings.booked.is_empty());
        assert!(bookings.book(&config, &by, MatchmakerGeneration(2), &target, &host));
        // A set below the read was handed over already: its decree adopts
        // the vote that chose the read, never this target.
        assert!(!bookings.book(&config, &by, MatchmakerGeneration(1), &target, &host));
        // A later read ends what it passes, and lets the caller book the
        // set that it read.
        bookings.end_below(&config, &by, MatchmakerGeneration(3));
        assert!(bookings.booked.is_empty());
        assert!(bookings.book(&config, &by, MatchmakerGeneration(3), &target, &host));
        // A stale read never moves the latest read back.
        bookings.end_below(&config, &by, MatchmakerGeneration(1));
        assert!(bookings.book(&config, &by, MatchmakerGeneration(3), &target, &host));
        let left: Vec<_> = bookings.booked.iter().cloned().collect();
        assert_eq!(left, vec![(MatchmakerGeneration(3), target.to_vec())]);
    }

    #[test]
    fn a_booking_name_holds_its_fence_and_target() {
        let by = Address("handle".to_owned());
        assert_eq!(
            booking(JournalId(1), &by, ballot(3, 2), &[NodeId(4), NodeId(6)]),
            "journal 1 booking by handle since 3.2 naming 4 6"
        );
    }

    #[test]
    fn a_floor_passes_only_the_registrations_below_it() {
        let registered: BTreeMap<Vec<NodeId>, Ballot> = [
            (vec![NodeId(1), NodeId(2)], ballot(3, 5)),
            (vec![NodeId(1), NodeId(3)], ballot(7, 5)),
            (vec![NodeId(2), NodeId(3)], ballot(9, 5)),
        ]
        .into();
        let none: [Vec<NodeId>; 0] = [];
        assert_eq!(passed(&registered, None), none, "no floor passes nothing");
        assert_eq!(passed(&registered, Some(ballot(3, 1))), none);
        // A registration at the floor stays in the registry: only one
        // below it is passed.
        assert_eq!(
            passed(&registered, Some(ballot(7, 5))),
            [vec![NodeId(1), NodeId(2)]]
        );
        assert_eq!(
            passed(&registered, Some(ballot(8, 3))),
            [vec![NodeId(1), NodeId(2)], vec![NodeId(1), NodeId(3)]]
        );
    }

    #[test]
    fn each_configuration_a_node_registers_has_a_shard_of_its_own() {
        let journal = JournalId(1);
        let first = registration(journal, NodeId(5), &[NodeId(1), NodeId(3), NodeId(4)]);
        assert_eq!(first, "journal 1 registration of node 5 naming 1 3 4");
        assert_ne!(
            first,
            registration(journal, NodeId(5), &[NodeId(1), NodeId(3)])
        );
        assert_ne!(
            first,
            registration(journal, NodeId(4), &[NodeId(1), NodeId(3), NodeId(4)])
        );
        assert_ne!(
            first,
            nodes(journal),
            "a later leader's view replaces no registration"
        );
    }

    /// The name and the `repairs` flag of each declaration that names
    /// members, in the order of the calls.
    type Declared = Vec<(String, Option<bool>)>;

    /// A shard sink that records each declaration into [`Declared`].
    struct Repairs(std::rc::Rc<RefCell<Declared>>);

    impl shard::Sink for Repairs {
        fn declare(&self, declaration: shard::Declaration) {
            if declaration.members.is_some() {
                self.0
                    .borrow_mut()
                    .push((declaration.name, declaration.repairs));
            }
        }
    }

    /// Clears the shard sink of the test thread when the test ends.
    struct ClearSink;

    impl Drop for ClearSink {
        fn drop(&mut self) {
            shard::clear_sink();
        }
    }

    #[test]
    fn every_matchmaker_shard_repairs_nothing_and_every_node_shard_repairs() {
        let declared = std::rc::Rc::new(RefCell::new(Vec::new()));
        shard::set_sink(Box::new(Repairs(std::rc::Rc::clone(&declared))));
        let _clear = ClearSink;
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2, 3].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_members([1, 2, 3].map(NodeId))
            .with_matchmaker_members([0, 1, 2].map(MatchmakerId));
        let host = |address: &Address| address.0.clone();
        let by = Address("controller-100".to_owned());
        let ids =
            |ids: &[u64]| -> Vec<MatchmakerId> { ids.iter().map(|&id| MatchmakerId(id)).collect() };

        // The set and the pool.
        declare_first(&config, host);
        // The move to a later set.
        let first = MatchmakerSet::new(MatchmakerGeneration(0), ids(&[0, 1, 2]));
        let next = MatchmakerSet::new(MatchmakerGeneration(1), ids(&[1, 2, 3]));
        let old = matchmaker_hosts(&config, first.members(), &host);
        let holders = matchmaker_hosts(&config, next.members(), &host);
        declare_move(&config, &first, &next, &old, &holders);
        // The owner booking and its holders.
        let mut owner = OwnerBooking::default();
        assert!(owner.add(&ids(&[1, 2, 3]), 1, 2, &ids(&[1, 2])));
        book_owner(&config, &by, MatchmakerGeneration(0), &owner, &host);
        // The handover booking of an operator.
        let mut handovers = HandOverBookings::default();
        handovers.end_below(&config, &by, MatchmakerGeneration(0));
        assert!(handovers.book(
            &config,
            &by,
            MatchmakerGeneration(0),
            &ids(&[1, 2, 3]),
            &host
        ));
        // A node booking.
        let mut booked = Bookings::default();
        booked.read(ballot(1, 1));
        assert!(booked.book(
            &config,
            &by,
            ballot(1, 1),
            &[NodeId(1), NodeId(2)],
            &hosts(&config, &[NodeId(1), NodeId(2)], &host),
        ));

        let declared = declared.borrow();
        let matchmaker = |name: &str| name.starts_with("journal 1 matchmaker");
        for shape in [
            "journal 1 matchmakers of generation 0",
            "journal 1 matchmakers of generation 1",
            "journal 1 matchmaker pool",
            "journal 1 matchmaker handover by",
            "journal 1 matchmaker holders by",
            "journal 1 matchmaker booking by",
        ] {
            assert!(
                declared.iter().any(|(name, _)| name.starts_with(shape)),
                "{shape} is declared"
            );
        }
        for (name, repairs) in declared.iter() {
            if matchmaker(name) {
                assert_eq!(*repairs, Some(false), "{name} repairs nothing");
            } else {
                assert_eq!(*repairs, None, "{name} repairs as a node store does");
            }
        }
        assert!(
            declared.iter().any(|(name, _)| !matchmaker(name)),
            "a node shard is declared"
        );
    }
}
