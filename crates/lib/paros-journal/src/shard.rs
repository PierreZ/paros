//! What the journal declares to a simulation with `shard!`: which nodes
//! hold its data, and what it needs from them.
//!
//! A simulation keeps every fault that it draws survivable: its fault
//! engine allows a reboot, a wipe or a storage fault only when each
//! declared shard still keeps what its rule needs (moonpool-buggify,
//! `shard`). Each call is the whole truth for its shard: the last call
//! wins. So each shard has one caller, the party that decides its members,
//! or several callers that all declare the one state that the run holds of
//! it (`Ledger`).
//! The journal declares its shards with the rule of its quorum system
//! ([`keep_of`]): each set keeps a majority, or all but
//! `tolerated_failures` stores on an acceptor grid. No shard names a node or
//! a matchmaker whose store is lost: its machine may run a new one of the
//! journal, and the simulation counts the copies of a shard by machine. A
//! loss declares each shard that names the lost one again, with as many
//! copies to keep ([`lose_node`], [`lose_matchmaker`]). The shards:
//!
//! - its nodes ([`nodes`]): the leader declares them, because only the
//!   leader knows which configurations are in force: the one it leads
//!   with, and each prior configuration whose garbage collection is not
//!   effective, one set each (`sets`: the simulation holds on every one).
//!   Phase 1 needs a quorum of every configuration in force, so each one
//!   keeps what [`keep_of`] asks. A node that starts a move declares it at once,
//!   the configurations in force and last the target, before the
//!   registration of the target
//!   leaves: once the registration reaches a matchmaker quorum, every
//!   later Phase 1 needs the target, while the node is still a candidate.
//!   Each node also declares each configuration that it registers at the
//!   matchmakers (a campaign, a move) in a shard of its own
//!   ([`registration`]), which ends only once a garbage-collection floor
//!   above the highest ballot that registered it is effective, or once
//!   every matchmaker refuses the campaigns of a stored configuration as
//!   released and a floor passed each order that registered it. One that
//!   the ledger knows only from the report of a matchmaker also ends once
//!   every member of a later matchmaker set serves without it. The
//!   registration can reach only some matchmakers, and a later leader whose
//!   campaign met none of them declares its own view in the shard of the
//!   nodes, while every later campaign that meets one of them needs a
//!   Phase-1 quorum of the configuration (MMP §3.2). The caller that books a
//!   move (an operator's handle, a journal controller) declares its target
//!   in a shard of its own ([`booking`]) before the call leaves, since the
//!   leader declares the move only once the call reaches it. A journal
//!   controller chose the target from feedback that can be older than a
//!   wipe, so after the declaration it asks the target for feedback, and
//!   sends the call only once all but the failures that it tolerates
//!   answered, a Phase-1 quorum among them; the booking then names only
//!   the members that answered, and its hosts keep as many copies as the
//!   whole target needs. Each call
//!   (a fence and a target) gets its own shard (`Bookings`). It ends when
//!   the answer says that the move started, or once a later fence passes
//!   it: a later fence that the handle reads, or a leader bound to a later
//!   configuration in the view of the controller. It also ends once the
//!   node of its fence promised a ballot above the fence, since only that
//!   node, at the fence, starts the move. A refusal leaves it
//!   standing, since a copy of the call can still start the move at
//!   another node. A leader declares again when its view changes.
//!
//!   Leaders follow each other, and a deposed leader that does not know it
//!   yet still runs: its late call would replace the view of the leader
//!   that deposed it. So each call of the nodes shard carries as its
//!   `epoch` a ballot that won its Phase 1 (the one its node leads at, also
//!   for the call of a move: never the fresh round of a campaign), and the
//!   run drops a call below the highest epoch of the shard: the `Ledger`
//!   sends none, and the simulation would take none. A
//!   leader that won a Phase 1 after another one did has the higher ballot
//!   (each matchmaker answers ballots in order and refuses a lower one
//!   after a higher one), and its view holds every configuration in force,
//!   so the call of the highest ballot is the truth until a later leader
//!   declares, also when its leader is dead.
//!
//!   A declaration names the host of every member of each configuration
//!   whose store is not lost.
//!   A member that holds nothing yet (a spare whose disk was wiped before
//!   a move named it) is no copy for the simulation until a record of the
//!   journal lands on its disk: the journal names its records
//!   (`JournalConfig::shard` of moonpool-journal), and the fault engine
//!   counts a copy that a call adds only once its disk holds one.
//! - its replica tier ([`replicas`]), when it has one: all but the failures
//!   that the configurations in force tolerate. The leader declares it with
//!   the nodes. A replica that reported and lost its store leaves it
//!   ([`lose_replica`]) until it holds again what it reported.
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
//!   choice from (`301b57d:specs/tla/handover-heal/`, the durable knower). A move
//!   keeps the larger quorum of the two sets. Once every member of the
//!   set in force serves it, every controller declares the whole set and
//!   ends the bookings and the shards of the sets below it: when a decree
//!   adopted the vote of another owner, no owner knows the holders until
//!   the set is published. A controller with an old view adds a shard and
//!   never replaces the shard of a later set, and a controller declares no
//!   set below one that it saw whole.
//! - its matchmaker pool ([`matchmaker_pool`]): every matchmaker of the
//!   journal (those of the `JournalConfig` and each one that joined under
//!   a new id, less each one whose store is lost: [`join_matchmaker`],
//!   [`lose_matchmaker`]) keeps at least as many clean copies as the set that the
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
//!   `301b57d:specs/tla/handover-rebuild/`). When the owner restarts, its
//!   next run keeps each target of the last one that the old set can still
//!   choose (`book_owner`). Once every member of a
//!   later set serves it, every controller ends each booking of the
//!   generations below that stands, on each beat, whoever booked it: a
//!   controller with a view of only old members can book a handover of a
//!   replaced set late, which chooses no new set, and go down, and a
//!   controller that was replaced never runs again.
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
//! no record ([`node_families`]): the registrations, the bookings and the
//! node pool. A damage of its bytes
//! that hold no record, which can make the store refuse its whole disk,
//! costs each one.
//!
//! The node pool ([`node_pool`]) keeps a spare for each lost member: the
//! members of the configuration of a leader and the spares that count
//! (`Pool`) keep at least as many clean copies as that configuration has
//! members, also while a lost member waits for its replacement. So the fault
//! engine admits no fault that
//! leaves fewer spares than lost members, as the pool counts them
//! (#1746 (stricter journal-sim judges), item 4). A copy of the pool is a
//! machine: the pool expects one node on each machine, as journal-sim
//! spreads its nodes, and a lost store on the machine of a healthy node
//! would keep that copy lost for good. The `Ledger` declares it
//! again when the highest leader declares its nodes, when a journal
//! controller offers other spares, and when a booking of a move starts or
//! ends: a move takes its spare from the pool from its booking on, before
//! its call leaves (`Pool`). It declares it again when a registration starts
//! or ends too: a registered move can come into force after its booking
//! ended.
//!
//! The program declares the first configuration, the first matchmaker
//! set, the matchmaker pool and the node pool once with
//! [`declare_first`], before it starts a task. Outside a
//! simulation, every declaration is inert: nothing is evaluated and
//! nothing is recorded.
//!
//! The shards of the registrations and of the bookings belong to the run,
//! not to the task that declared them (`Ledger`): a node that restarted,
//! retired or lost its disk leaves its registrations, and a floor that any
//! node knows ends every registration below it, whoever declared it. A
//! caller of a move of the nodes ends the bookings of its earlier runs at
//! the same address; a booking of a caller that never calls again stays
//! until the node of its fence promises a ballot above the fence
//! (`docs/design/known-limits.md`, L30).

use std::collections::{BTreeMap, BTreeSet};

use moonpool_buggify::shard;
use moonpool_buggify::shard::Keep;

use paros_consensus::journal::JournalId;
use paros_consensus::membership::{
    MatchmakerGeneration, MatchmakerId, MatchmakerSet, QuorumSystem,
};
use paros_consensus::{Ballot, NodeId, Slot};

use crate::config::{Address, AddressBook, JournalConfig, Replication};
use crate::wire::{ChangeRefusal, ClientAnswer};

/// What the shards of one journal stand on in a run of a simulation: the
/// highest leader that declared its nodes ([`declare_nodes`]), the highest
/// garbage-collection floor that a node knows is effective, and each
/// registration and booking whose shard stands.
///
/// A shard of a registration or a booking belongs to the run, not to the
/// task that declared it: a node that restarts, retires or loses its disk
/// leaves its registrations behind, and a caller that restarts at the same
/// address forgets its bookings. So a floor that any node knows ends every
/// registration below it, whoever declared it ([`pass_floor`]), and a
/// caller ends the bookings of each earlier run at its address
/// ([`Bookings::end_below`]).
///
/// The ledger lives for one run of a simulation (`moonpool_buggify::run`),
/// like the shard book. Outside a simulation nothing reads or writes it.
#[derive(Debug, Default)]
pub(crate) struct Ledger {
    /// The round and the node of the ballot of the highest leader that
    /// declared the nodes.
    leader: Option<(u64, NodeId)>,
    /// The highest garbage-collection floor that a node knows is effective.
    floor: Option<Ballot>,
    /// Each registration whose shard stands: the node and the
    /// configuration, with the campaigns that registered it.
    registered: BTreeMap<(NodeId, Vec<NodeId>), Registered>,
    /// What each matchmaker reported after its last durable batch
    /// ([`report_matchmaker`]).
    matchmakers: BTreeMap<MatchmakerId, Reported>,
    /// The generation and the members of the latest matchmaker set that a
    /// matchmaker ever served. It stays when that set stops for the next
    /// one: a member of an older set can still serve it then.
    served: Option<(u64, Vec<MatchmakerId>)>,
    /// The booking of each matchmaker owner whose shards stand: the owner
    /// and the generation that it replaces. It stays when the owner goes
    /// down: its next run at the same address adds its targets to it
    /// ([`book_owner`]).
    owners: BTreeMap<(Address, MatchmakerGeneration), OwnerBooking>,
    /// Each booking whose shard stands: the caller, the fence and the
    /// target, with the nodes of the target on their hosts.
    booked: BTreeMap<Booked, Vec<Placed>>,
    /// The nodes of each configuration that a registration named, on their
    /// hosts.
    named: BTreeMap<Vec<NodeId>, Vec<Placed>>,
    /// What the node pool stands on ([`node_pool`]).
    pool: Pool,
    /// Each node and each matchmaker whose store is lost: it never runs
    /// again under its id ([`lose_node`], [`lose_matchmaker`]).
    lost: BTreeSet<Holder>,
    /// The shards that stand and list nodes or matchmakers, by name, as
    /// the journal declared them last: with the lost members, which
    /// [`Listed::held`] leaves out.
    listed: BTreeMap<String, Listed>,
    /// The replica tier ([`replicas`]).
    tier: Tier,
    /// Each matchmaker that joined under a new id, at its address
    /// ([`join_matchmaker`]): it is in no `JournalConfig`.
    joined_matchmakers: BTreeMap<MatchmakerId, Address>,
    /// How many clean copies the matchmaker pool needs, once a controller
    /// declared it ([`declare_matchmaker_pool`]).
    matchmakers_needed: Option<usize>,
    /// The matchmakers that the program wants out, as the pool last left them out
    /// ([`matchmakers_leave`]).
    matchmakers_leaving: BTreeSet<MatchmakerId>,
}

/// A task whose store is a copy of a shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Holder {
    /// A node of the journal.
    Node(NodeId),
    /// A matchmaker of the journal.
    Matchmaker(MatchmakerId),
}

/// A holder on its host, as [`crate::ports::Network::host`] names it.
type Copy = (String, Holder);

/// A shard that lists nodes or matchmakers, as the journal declared it
/// last.
///
/// The simulation counts the copies of a shard by machine, and any store of
/// the journal on a listed machine is one. A machine that lost its disk can
/// run a new task of the journal, so a list that still names the lost one
/// would count the store of the new one, which holds nothing of the lost
/// one. So no declaration names a lost holder: a loss declares each shard
/// that lists it again, without it ([`declare_without`]). The number of
/// copies to keep stays the one of the whole list: a loss leaves less room
/// for the next fault.
#[derive(Clone, Debug)]
struct Listed {
    /// What the faults must leave of each whole list.
    keep: Keep,
    /// The lists, with the holders that are lost.
    sets: Vec<Vec<Copy>>,
    /// Whether a peer repairs a damaged copy: a node does, a matchmaker
    /// does not.
    repairs: bool,
    /// The epoch of the declaration, when its shard has one.
    epoch: Option<u128>,
}

impl Listed {
    /// Lists of nodes, each of which keeps what `keep` asks.
    fn nodes<'a>(keep: Keep, sets: impl IntoIterator<Item = &'a [Placed]>) -> Self {
        let copy = |(host, id): &Placed| (host.clone(), Holder::Node(*id));
        let sets = sets.into_iter();
        Self {
            keep,
            sets: sets.map(|set| set.iter().map(copy).collect()).collect(),
            repairs: true,
            epoch: None,
        }
    }

    /// Lists of matchmakers, each of which keeps what `keep` asks. `host`
    /// names the process of an address: of a matchmaker of `config`, or of
    /// one that joined under a new id ([`join_matchmaker`]).
    fn matchmakers<'a>(
        config: &JournalConfig,
        keep: Keep,
        sets: impl IntoIterator<Item = &'a [MatchmakerId]>,
        host: &impl Fn(&Address) -> String,
    ) -> Self {
        let joined = with_ledger(config.journal, |ledger| ledger.joined_matchmakers.clone());
        let joined = joined.unwrap_or_default();
        let copy = |id: &MatchmakerId| {
            let address = config.matchmakers.get(id).or_else(|| joined.get(id))?;
            Some((host(address), Holder::Matchmaker(*id)))
        };
        let sets = sets.into_iter();
        Self {
            keep,
            sets: sets
                .map(|set| set.iter().filter_map(copy).collect())
                .collect(),
            repairs: false,
            epoch: None,
        }
    }

    /// Whether a list names `holder`.
    fn names(&self, holder: Holder) -> bool {
        let mut copies = self.sets.iter().flatten();
        copies.any(|(_, listed)| *listed == holder)
    }

    /// The hosts of each list without the holders `lost`, and what the
    /// faults must leave of each: as many copies as the whole list needs,
    /// or every copy when fewer are left. Lists of two sizes with a lost
    /// holder both keep what the larger need asks.
    fn held(&self, lost: &BTreeSet<Holder>) -> (Keep, Vec<Vec<String>>) {
        let hosts = |set: &Vec<Copy>| -> Vec<String> {
            let held = set.iter().filter(|(_, holder)| !lost.contains(holder));
            held.map(|(host, _)| host.clone()).collect()
        };
        let keep = if lost.iter().any(|holder| self.names(*holder)) {
            let needs = self.sets.iter().map(|set| self.keep.needs(set.len()));
            Keep::AtLeast(needs.max().unwrap_or(0))
        } else {
            self.keep
        };
        (keep, self.sets.iter().map(hosts).collect())
    }
}

/// What the shard of the replica tier ([`replicas`]) stands on.
///
/// The floor point counts a replica for every slot below its highest
/// report, and the acceptors drop their votes there. So a replica is a
/// whole copy while its store holds all that it ever reported. A replica
/// whose store is lost starts again empty under its index: it leaves the
/// shard before its new store exists ([`lose_replica`]), and comes back
/// once it durably reported as much as before ([`replica_reported`]). A
/// store that only exists holds nothing that a lost peer can learn from.
///
/// When a replica moves to another machine, its former store is the copy
/// until the new one holds as much: only then the new host takes its place
/// in the shard, and only then the former store is deleted.
#[derive(Debug, Default)]
struct Tier {
    /// The store that is the copy of each replica, in index order, by the
    /// generation of its place and its host: the first ones ([`declare_first`]),
    /// then each one that holds as much as the index reported.
    copies: Vec<(u64, String)>,
    /// The highest durable report of each replica that reported, by index.
    reported: BTreeMap<usize, Slot>,
    /// Each replica whose store is lost, by index, until it holds again
    /// what it reported.
    lost: BTreeSet<usize>,
    /// The failures that the tier tolerates, and the ballot of the leader
    /// that declared it, from the last call that the simulation took.
    declared: Option<(usize, Option<Ballot>)>,
}

impl Tier {
    /// Whether the store on `host` is the copy of replica `index`.
    fn is_copy(&self, index: usize, host: &str) -> bool {
        let copy = self.copies.get(index);
        copy.is_some_and(|(_, copy)| copy == host)
    }

    /// The store of replica `index` on `host` is lost. Returns whether the
    /// replica leaves the shard now: a replica that never reported stands behind
    /// no slot of the floor point, so its empty store is as good as the first,
    /// and a store that is not the copy of the replica takes nothing with it.
    fn lose(&mut self, index: usize, host: &str) -> bool {
        self.is_copy(index, host) && self.reported.contains_key(&index) && self.lost.insert(index)
    }

    /// Replica `index` durably holds every slot below `watermark` at its place
    /// `(generation, host)`. Returns what changes in the shard now. Of two stores
    /// that hold as much, the one at the newer place is the copy: the other one goes.
    fn report(&mut self, index: usize, at: (u64, String), watermark: Slot) -> Option<CopyNow> {
        let highest = self.reported.get(&index).copied();
        let is_old = self.copies.get(index).is_some_and(|copy| at.0 < copy.0);
        let was_lost = self.lost.contains(&index);
        if Some(watermark) < highest || (Some(watermark) == highest && is_old && !was_lost) {
            return None;
        }
        self.reported.insert(index, watermark);
        self.lost.remove(&index);
        let moved = !self.is_copy(index, &at.1);
        if let Some(copy) = self.copies.get_mut(index) {
            *copy = at;
        }
        if was_lost {
            Some(CopyNow::Again)
        } else {
            moved.then_some(CopyNow::Moved)
        }
    }

    /// The hosts of the replicas that are whole copies.
    fn whole(&self) -> Vec<String> {
        self.copies
            .iter()
            .enumerate()
            .filter(|(index, _)| !self.lost.contains(index))
            .map(|(_, (_, host))| host.clone())
            .collect()
    }
}

/// How a store of a replica became the copy of its index
/// ([`replica_reported`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CopyNow {
    /// The store before it was lost.
    Again,
    /// The store before it is on another machine, and holds no more.
    Moved,
}

/// What the shard of the node pool ([`node_pool`]) stands on, in hosts:
/// the configuration that the highest leader declared, the spares that
/// each journal controller offers, and the members that each one may
/// replace.
///
/// The pool keeps a spare for each member that loses its store. Before a
/// move, the pool is the members and the spares, and it keeps as many
/// clean copies as the configuration has members. A move takes a spare,
/// and each member that leaves is a spare again once the move ends
/// (departure M3), but no copy while the move runs. So each target
/// of a move, booked or declared, gives the pool a second list, `next`,
/// with the hosts that leave removed, and both lists keep the copies. The
/// second list stands from the booking of the call, before it leaves: a
/// spare that the move takes is no slack from then on.
///
/// The booking ends when its leader is deposed, but a move that the leader
/// registered before can still come into force: the leader stored the target,
/// and a node campaigns with the configuration that it stores, also after
/// another node led with the old one. So the pool keeps as many copies as the
/// largest configuration of a registration that stands
/// ([`Ledger::registered`]), until a floor passes it, every matchmaker refuses
/// it as released, the matchmaker set that alone held it is replaced, or a boot
/// finds that the disk never held it. A member that such a configuration leaves
/// out stays a copy while no booked or declared move leaves it out: it is a
/// spare once the configuration is in force. One that was asked to retire is
/// none.
///
/// The pool never counts more spares than can heal: a spare of the first
/// configuration counts from the birth of the journal on, another one starts
/// to count when every controller offers it or when it leaves the
/// configuration of the highest leader, and each stops only when it is
/// gone (lost, held retired or checked), asked to retire (from the
/// caller's call on) or a member; a target counts only
/// the hosts that are members or spares now, and two nodes on one machine
/// are one copy. A spare whose machine lost its disk, or never made the
/// store, stays in the list until it is reported gone, and is no slack: the
/// fault engine reads the disks and counts such a copy as lost.
///
/// A node that was asked to retire can still join a configuration again:
/// the call may never strike it (a member refuses it). It is no slack, but
/// a target that names it needs its store. So the pool holds it from the
/// booking on, and keeps one more clean copy for it.
///
/// A machine that lost its disk can run a new node of the journal at the
/// same address, so the pool names a node by its host and its id
/// ([`Placed`]). A gone member leaves the lists at once, and the pool still
/// keeps as many copies as the configuration has members: the next faults
/// leave the journal its spare. The new node on that host joins the lists
/// as any other spare.
#[derive(Debug, Default)]
struct Pool {
    /// The nodes of the configuration that the highest leader declared.
    members: Vec<Placed>,
    /// The nodes of the target of the move that the highest leader
    /// declared, if it moves.
    next: Option<Vec<Placed>>,
    /// The spares that each journal controller offers, by the
    /// address of the controller.
    spares: BTreeMap<Address, BTreeSet<Placed>>,
    /// Every node that was ever reported gone: a journal controller
    /// reported its node lost, held retired by a matchmaker, or checked
    /// for a retirement, or the node started a retirement check or retired
    /// ([`retiring`]), or its program reported its store lost
    /// ([`lose_node`]). Such a node never comes back, so a controller that
    /// restarts and does not know it yet adds no copy. A later node on the
    /// same machine has an id of its own. A node that a reconfiguration refused as
    /// retired is not reported here, since the refusal names every node
    /// that the order adds: its tomb comes from a check, which is gone
    /// already.
    gone: BTreeSet<Placed>,
    /// Every node that a caller asked to retire
    /// ([`Ledger::asked_to_retire`]): it may retire at any time, so it never
    /// counts as a spare again.
    asked: BTreeSet<Placed>,
    /// The spares of the first configuration, those that every
    /// journal controller offered at one time, and those that left the
    /// configuration of the highest leader, less each one that is a
    /// member, gone or asked to retire since. A spare that counted keeps
    /// counting while a controller does not offer it (the spare does not run
    /// yet, its feedback is late, or the controller restarted): the engine may
    /// have struck a member on its account, so it must stay a copy of the
    /// pool, or a fault could take it too.
    counted: BTreeSet<Placed>,
    /// The shard that the pool declared last.
    declared: Option<PoolShard>,
}

/// A node and its host, as [`crate::ports::Network::host`] names it. The
/// host is first, so that a list of them is in the order of the hosts.
pub type Placed = (String, NodeId);

/// A declaration of the node pool: the hosts of the pool, the hosts that
/// stay after every move that may start, and how many clean copies each
/// list keeps.
type PoolShard = (Vec<String>, Option<Vec<String>>, usize);

impl Pool {
    /// Adds to the counted spares each host that every controller offers
    /// now, and drops each counted host that is gone, asked to retire, or a member of the
    /// configuration that the highest leader declared. A
    /// controller with an older view may offer a spare that the one that
    /// acts no longer takes, so a spare starts to count only when all
    /// offer it.
    fn count(&mut self) {
        let unanimous = self
            .spares
            .values()
            .cloned()
            .reduce(|all, spares| &all & &spares)
            .unwrap_or_default();
        self.counted.extend(unanimous);
        // A move keeps its target in `next` and may end with no change: a
        // spare that only a target names stays counted until a
        // configuration in force names it.
        let members: BTreeSet<&Placed> = self.members.iter().collect();
        let (gone, asked) = (&self.gone, &self.asked);
        self.counted.retain(|host| {
            !gone.contains(host) && !asked.contains(host) && !members.contains(host)
        });
    }

    /// The shard that the pool needs now ([`Pool`]): `booked` holds the
    /// targets of the moves that may start, and `registered` the
    /// configurations that a campaign can still bring into force.
    fn shard(&self, booked: &[&Vec<Placed>], registered: &[&Vec<Placed>]) -> PoolShard {
        // A gone member is no copy, and its machine can run a new node.
        let members: BTreeSet<&Placed> = self
            .members
            .iter()
            .filter(|member| !self.gone.contains(*member))
            .collect();
        let moves: Vec<&Vec<Placed>> = self.next.iter().chain(booked.iter().copied()).collect();
        let targets: Vec<&Vec<Placed>> = moves.iter().chain(registered).copied().collect();
        // A target that a leader declared holds its new members, but no
        // gone host: a move can name a node that retired, and the leader
        // refuses it (#1885 (a move that names a retired node)).
        let moving: BTreeSet<&Placed> = self
            .next
            .iter()
            .flatten()
            .filter(|host| !self.gone.contains(*host))
            .collect();
        // The nodes asked to retire that a target takes again: the pool
        // holds them, and they are no slack.
        let held: BTreeSet<&Placed> = targets
            .iter()
            .copied()
            .flatten()
            .filter(|host| {
                self.asked.contains(*host) && !self.gone.contains(*host) && !members.contains(host)
            })
            .collect();
        let before: BTreeSet<&Placed> = members
            .iter()
            .chain(&moving)
            .chain(&held)
            .copied()
            .chain(&self.counted)
            .collect();
        let mut after = before.clone();
        for target in &moves {
            // A host that is no member and no spare now (it retired, or a
            // stale booking names it) is no copy.
            after.extend(target.iter().filter(|host| before.contains(*host)));
            for member in &members {
                if !target.contains(member) {
                    after.remove(member);
                }
            }
        }
        // A member that was asked to retire is no spare once it leaves.
        for member in members
            .iter()
            .filter(|member| self.asked.contains(**member))
        {
            if registered.iter().any(|target| !target.contains(*member)) {
                after.remove(member);
            }
        }
        if booked
            .iter()
            .any(|target| members.iter().any(|member| !target.contains(*member)))
        {
            probe!(
                reachable,
                "paros-journal: the node pool keeps a booked move's spare"
            );
        }
        let need = targets
            .iter()
            .map(|target| target.len())
            .fold(self.members.len(), usize::max)
            // Each held node is in both lists. The engine caps the need at
            // the length of each list, so a cap here would give the slack of
            // the longer list to a member that leaves.
            + held.len();
        let hosts = |nodes: BTreeSet<&Placed>| -> Vec<String> {
            let hosts: BTreeSet<&String> = nodes.into_iter().map(|(host, _)| host).collect();
            hosts.into_iter().cloned().collect()
        };
        let next = (after != before).then(|| hosts(after));
        (hosts(before), next, need)
    }

    /// The next declaration of the pool, if the last one is not `shard`.
    fn change(&mut self, shard: PoolShard) -> Option<PoolShard> {
        if self.declared.as_ref() == Some(&shard) {
            return None;
        }
        self.declared = Some(shard.clone());
        Some(shard)
    }
}

/// A booking of the [`Ledger`]: the caller, the fence and the target.
type Booked = (Address, Ballot, Vec<NodeId>);

/// The key of a registration of the [`Ledger`]: the node and the
/// configuration.
type RegistrationKey = (NodeId, Vec<NodeId>);

/// A registration of the [`Ledger`]: what registered one configuration, in
/// parts that end apart. The shard stands while one part does. A floor
/// above the ballot of a part ends it. No matchmaker refuses an order as
/// released, so only a boot of its node on a disk that never held it also
/// ends an order ([`Ledger::boot`]). The campaigns of a stored
/// configuration also end once every matchmaker refuses them as released
/// ([`Ledger::release`]), and a registration that only a matchmaker
/// reported once every member of a later matchmaker set serves without it
/// ([`Ledger::end_replaced`]).
///
/// An entry can open in four ways:
///
/// - A move, an order at the next step of the ballot of a leader. The
///   leader makes the target its configuration, or it stops leading. Every
///   later leader has a higher ballot than that step, and its floor passes
///   the entry.
/// - A campaign that runs an order at a fresh round. The floor of a leader
///   above the ballot passes it. A leader below the ballot moves above it:
///   the node that campaigned, or a member of the matchmaker set in force
///   that keeps the ballot, shows it to the journal controller. A node
///   declares the entry before its persist, so a crash can lose the ballot:
///   the next boot of the node ends the entry then ([`Ledger::boot`]). One
///   case has no rule: the node lost its store for good, and no member of
///   the matchmaker set in force keeps the ballot (#2011 (order of a lost
///   node)).
/// - A campaign of a stored configuration. A floor above the ballot passes
///   it, or every matchmaker refuses it ([`Refusal`]).
/// - The report of a matchmaker. A floor above the ballot passes it, or
///   every member of a later matchmaker set serves without it.
///
/// An entry at the ballot of the leader itself stays: it names the
/// configuration in force, until the floor of a later leader passes it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Registered {
    /// The ballot of each campaign and of each move that ran an order.
    orders: BTreeSet<Ballot>,
    /// The highest ballot of a campaign of a stored configuration, and the
    /// highest belief bound of those campaigns.
    heard: Option<Heard>,
    /// The registrations that a matchmaker reported kept while no other
    /// part covered them: the highest ballot for each generation of a
    /// matchmaker set with a member that reported one. A later set can
    /// start with a lower ballot than the one before it kept.
    landed: BTreeMap<u64, Ballot>,
}

/// The campaigns of a stored configuration of a [`Registered`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Heard {
    /// The highest ballot of these campaigns.
    ballot: Ballot,
    /// The highest belief bound of these campaigns.
    bound: Ballot,
}

impl Registered {
    /// Adds a campaign at `ballot`: an order when `bound` is `None`, else
    /// a campaign of a stored configuration bound by `bound`.
    fn add(&mut self, ballot: Ballot, bound: Option<Ballot>) {
        match bound {
            None => {
                self.orders.insert(ballot);
            }
            Some(bound) => {
                self.heard = Some(self.heard.map_or(Heard { ballot, bound }, |heard| Heard {
                    ballot: heard.ballot.max(ballot),
                    bound: heard.bound.max(bound),
                }));
            }
        }
    }

    /// A matchmaker of the set `generation` reports that it keeps the
    /// configuration at `ballot`. The ballot of an order the ledger knows
    /// changes nothing. Another one comes from a copy of a stale campaign,
    /// since a node declares each order before it sends it: the campaigns of
    /// a stored configuration take it when they stand, so their release rule
    /// stays, and else it stands on its own.
    fn kept(&mut self, ballot: Ballot, generation: u64) {
        if self.orders.contains(&ballot) {
            return;
        }
        if let Some(heard) = &mut self.heard {
            heard.ballot = heard.ballot.max(ballot);
            return;
        }
        let landed = self.landed.entry(generation).or_insert(ballot);
        *landed = (*landed).max(ballot);
    }

    /// Ends each part that the effective floor `floor` passed; returns
    /// whether no part stands.
    fn pass(&mut self, floor: Ballot) -> bool {
        self.orders.retain(|ballot| *ballot >= floor);
        self.heard = self.heard.filter(|heard| heard.ballot >= floor);
        self.landed.retain(|_, ballot| *ballot >= floor);
        self.ended()
    }

    /// Ends each order at a round above `promised`, the promise that the disk
    /// of its node holds; returns whether no part stands.
    fn boot(&mut self, promised: Ballot) -> bool {
        self.orders
            .retain(|ballot| Ballot { step: 0, ..*ballot } <= promised);
        self.ended()
    }

    /// Ends the part of the campaigns of a stored configuration, which
    /// every matchmaker refuses as released; returns whether no part
    /// stands.
    fn release(&mut self) -> bool {
        self.heard = None;
        self.ended()
    }

    /// Ends the part of a reported registration that no member of the set
    /// `generation` reported; returns whether no part stands.
    fn replace(&mut self, generation: u64) -> bool {
        self.landed.retain(|reported, _| *reported >= generation);
        self.ended()
    }

    /// Whether no part stands.
    fn ended(&self) -> bool {
        self.orders.is_empty() && self.heard.is_none() && self.landed.is_empty()
    }
}

/// What every matchmaker refuses. A matchmaker refuses a belief bound below
/// its floor when it keeps no registration of its configuration
/// (`MatchRefusal::Released`, departure M4). So once every matchmaker of the
/// latest set holds a floor above the bound of a registration, and none
/// keeps its configuration, no copy of its campaign lands anywhere, and
/// nothing can bind a later campaign to it (`Released` in
/// `301b57d:specs/tla/owner-config/`, the configuration `stale`).
struct Refusal<'a> {
    /// The lowest floor of the matchmakers.
    floor: Ballot,
    /// Each configuration that one of them keeps.
    kept: BTreeSet<&'a Vec<NodeId>>,
}

impl Refusal<'_> {
    /// Whether every matchmaker refuses a campaign of the stored
    /// configuration `members` bound by `bound`.
    fn covers(&self, members: &[NodeId], bound: Ballot) -> bool {
        bound < self.floor && !self.kept.iter().any(|kept| kept.as_slice() == members)
    }
}

/// What a matchmaker reported to the [`Ledger`] after a durable batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Reported {
    /// The generation and the members of its set.
    pub(crate) set: (u64, Vec<MatchmakerId>),
    /// Whether it serves its set (it registers).
    pub(crate) active: bool,
    /// Its garbage-collection watermark.
    pub(crate) watermark: Ballot,
    /// Each configuration its registry keeps, with its ballot.
    pub(crate) kept: BTreeMap<Ballot, Vec<NodeId>>,
}

impl Ledger {
    /// Whether the node pool follows the view of the leader at `ballot`: no
    /// leader of a higher ballot declared the nodes. The simulation would
    /// drop the call of the nodes shard by the same rule ([`leader_epoch`]),
    /// and a leader that the ledger does not admit sends none. The
    /// step of the ballot does not count: the steps of one round and node
    /// are the moves of one leader, which declares them in order, and a
    /// move that times out leaves its leader at the step before. An
    /// admitted ballot is the new fence.
    pub(crate) fn admit(&mut self, ballot: Ballot) -> bool {
        let leader = (ballot.round, ballot.node);
        if self.leader.is_some_and(|highest| leader < highest) {
            return false;
        }
        self.leader = Some(leader);
        true
    }

    /// Whether the registration of `members` by `node` at `ballot` needs a
    /// new shard. A floor above `ballot` hides it from every later campaign
    /// already (MMP §3.4), a shard that stands for it takes the higher
    /// ballot, and a registration that every matchmaker refuses already
    /// needs none ([`Refusal`]): its campaign can stay open behind a cut
    /// after its shard ended, and a new one would stand until the next
    /// report, which may never come.
    pub(crate) fn register(
        &mut self,
        node: NodeId,
        ballot: Ballot,
        bound: Option<Ballot>,
        members: &[NodeId],
    ) -> bool {
        if self.floor.is_some_and(|floor| ballot < floor) {
            return false;
        }
        // A campaign that every matchmaker refuses already changes nothing.
        if bound.is_some_and(|bound| {
            self.refusal()
                .is_some_and(|refusal| refusal.covers(members, bound))
        }) {
            return false;
        }
        if let Some(registered) = self.registered.get_mut(&(node, members.to_vec())) {
            registered.add(ballot, bound);
            return false;
        }
        let mut registered = Registered::default();
        registered.add(ballot, bound);
        self.registered.insert((node, members.to_vec()), registered);
        true
    }

    /// Matchmaker `id` reports its state after a durable batch: returns each
    /// registration that its registry keeps at or above the effective
    /// floor and that has no shard, to declare (a late copy of a campaign
    /// can land after its shard ended, where another registration of the
    /// same configuration lets it in), and each registration that every
    /// matchmaker refuses now, to end ([`Self::release`]). The registry of
    /// a replaced set counts for nothing ([`Self::whole`]).
    fn report(
        &mut self,
        id: MatchmakerId,
        reported: Reported,
    ) -> (Vec<RegistrationKey>, Vec<RegistrationKey>) {
        let mut landed = Vec::new();
        let generation = reported.set.0;
        let replaced = self.whole().is_some_and(|(latest, _)| generation < latest);
        for (ballot, members) in &reported.kept {
            if replaced || self.floor.is_some_and(|floor| *ballot < floor) {
                continue;
            }
            let key = (ballot.node, members.clone());
            if let Some(registered) = self.registered.get_mut(&key) {
                registered.kept(*ballot, generation);
            } else {
                let mut registered = Registered::default();
                registered.kept(*ballot, generation);
                self.registered.insert(key.clone(), registered);
                landed.push(key);
            }
        }
        let latest = self.served.as_ref().map(|(latest, _)| *latest);
        if reported.active && latest <= Some(generation) {
            self.served = Some(reported.set.clone());
        }
        self.matchmakers.insert(id, reported);
        (landed, self.release())
    }

    /// Ends the stale campaigns of each registration that no matchmaker can
    /// take any more ([`Refusal`]), and returns each registration with no
    /// part left, to end. The leader asks every matchmaker to take its
    /// floor (frankenpaxos), so this comes in a steady journal (#1853
    /// (stale registration shards)).
    fn release(&mut self) -> Vec<RegistrationKey> {
        let Some(refusal) = self.refusal() else {
            return Vec::new();
        };
        let released: Vec<RegistrationKey> = self
            .registered
            .iter()
            .filter(|((_, members), registered)| {
                registered
                    .heard
                    .is_some_and(|heard| refusal.covers(members, heard.bound))
            })
            .map(|(key, _)| key.clone())
            .collect();
        let released: Vec<RegistrationKey> = released
            .into_iter()
            .filter(|key| {
                self.registered
                    .get_mut(key)
                    .is_some_and(Registered::release)
            })
            .collect();
        for key in &released {
            self.registered.remove(key);
        }
        released
    }

    /// Node `id` boots, and its disk holds the promise `promised`: ends each
    /// of its orders at a round above it, and returns each registration with
    /// no part left, to end. A campaign promises its own round in the batch
    /// of its order, and nothing leaves the node before that batch is
    /// durable: no registration at such a round ever left. A move needs no such
    /// rule, since the promise of its leadership covers its round.
    fn boot(&mut self, id: NodeId, promised: Ballot) -> Vec<RegistrationKey> {
        self.end_registrations(|key, registered| key.0 == id && registered.boot(promised))
    }

    /// Removes each registration for which `ends` holds, and returns it.
    fn end_registrations(
        &mut self,
        mut ends: impl FnMut(&RegistrationKey, &mut Registered) -> bool,
    ) -> Vec<RegistrationKey> {
        let mut ended = Vec::new();
        self.registered.retain(|key, registered| {
            let gone = ends(key, registered);
            if gone {
                ended.push(key.clone());
            }
            !gone
        });
        ended
    }

    /// Ends each reported registration that no member of the latest served
    /// set reported, once every member reported from that set
    /// ([`Self::whole`]), and returns each registration with no part left,
    /// to end.
    fn end_replaced(&mut self) -> Vec<RegistrationKey> {
        let Some((latest, _)) = self.whole() else {
            return Vec::new();
        };
        self.end_registrations(|_, registered| registered.replace(latest))
    }

    /// The generation of the latest served set and the last report of each
    /// member, once every member of it reported from it. Then the sets
    /// before it are replaced: what only a matchmaker outside the set keeps
    /// decides nothing. A set serves only once a quorum of the set before it
    /// stopped, so a campaign that completed on the old set registered at a
    /// member of that quorum before its stop, and the new set starts with
    /// its registration. A campaign with an answer from before the stop can
    /// have heard another registration there, or can still hear one at a
    /// matchmaker that never heard the stop: no value was chosen under it,
    /// and a campaign that loses its Phase 1 asks the new set the next time.
    ///
    /// The first member that serves is not enough. Two owners can rebuild
    /// one set from two quorums, and a member drops what is below its own
    /// floor, so two members can start with different registries. A
    /// registration that one of them does not have, also one that lands at
    /// the old set after the first member serves, can still come in the
    /// bootstrap of another one.
    ///
    /// A spare matchmaker reports the first generation and is no member of
    /// it, so its report decides nothing either.
    fn whole(&self) -> Option<(u64, Vec<&Reported>)> {
        let (generation, set) = self.served.as_ref()?;
        let members = set
            .iter()
            .map(|id| {
                let reported = self.matchmakers.get(id)?;
                (reported.set.0 == *generation).then_some(reported)
            })
            .collect::<Option<Vec<&Reported>>>()?;
        Some((*generation, members))
    }

    /// What every matchmaker refuses now, by the last report of each member
    /// of the latest set that one of them served. `None` when a member of
    /// that set did not report yet.
    fn refusal(&self) -> Option<Refusal<'_>> {
        let (_, members) = self.whole()?;
        let floor = members.iter().map(|reported| reported.watermark).min()?;
        let kept = members
            .iter()
            .flat_map(|reported| reported.kept.values())
            .collect();
        Some(Refusal { floor, kept })
    }

    /// A node knows that the garbage-collection floor `floor` is effective:
    /// returns each registration that it passes (its highest ballot is
    /// below it), to end. A floor that a matchmaker quorum took durably
    /// hides every registration below it from each later campaign (MMP
    /// §3.4), also one that reaches a matchmaker after the floor: the
    /// campaign takes the highest watermark of its quorum.
    pub(crate) fn pass(&mut self, floor: Ballot) -> Vec<(NodeId, Vec<NodeId>)> {
        self.floor = self.floor.max(Some(floor));
        self.end_registrations(|_, registered| registered.pass(floor))
    }

    /// The call of `by` fenced by `since` to `members` has a shard.
    pub(crate) fn book(
        &mut self,
        by: &Address,
        since: Ballot,
        members: &[NodeId],
        placed: &[Placed],
    ) {
        self.booked
            .insert((by.clone(), since, members.to_vec()), placed.to_vec());
    }

    /// Whether the booking of `by` fenced by `since` to `members` stood:
    /// it ends.
    pub(crate) fn end(&mut self, by: &Address, since: Ballot, members: &[NodeId]) -> bool {
        self.booked
            .remove(&(by.clone(), since, members.to_vec()))
            .is_some()
    }

    /// Returns each booking of `by` fenced below `since`, to end.
    pub(crate) fn end_below(&mut self, by: &Address, since: Ballot) -> Vec<Booked> {
        let below: Vec<Booked> = self
            .booked
            .keys()
            .filter(|(caller, fence, _)| caller == by && *fence < since)
            .cloned()
            .collect();
        for booked in &below {
            self.booked.remove(booked);
        }
        below
    }

    /// Returns each booking fenced at a ballot of `node` below `promised`,
    /// the promise that `node` holds, to end. Only a leader bound to the
    /// fence starts a booked move, and a leader is bound to its own ballot:
    /// the node of the fence. A leader leads at its promise, and a node
    /// that restarts campaigns above the round of the fence, which it
    /// promised durably at its campaign. So once `node` promised a ballot
    /// above the fence, its own or that of another node, it never leads at
    /// the fence again, and no copy of the call starts the move anywhere.
    pub(crate) fn passed_by_owner(&mut self, node: NodeId, promised: Ballot) -> Vec<Booked> {
        let passed: Vec<Booked> = self
            .booked
            .keys()
            .filter(|(_, fence, _)| fence.node == node && *fence < promised)
            .cloned()
            .collect();
        for booked in &passed {
            self.booked.remove(booked);
        }
        passed
    }

    /// Returns the owner and the generation of each owner booking of a
    /// generation below `in_force`.
    fn owners_below(&self, in_force: MatchmakerGeneration) -> Vec<(Address, MatchmakerGeneration)> {
        let owners = self.owners.keys();
        let below = owners.filter(|(_, generation)| *generation < in_force);
        below.cloned().collect()
    }

    /// The highest leader declared the configurations `sets` (oldest
    /// first, as [`declare_nodes`] takes them).
    fn lead(&mut self, sets: &[Vec<Placed>]) {
        // The pool stands on the last two sets: the last prior configuration
        // and the one in force while the prior is not collected, or the one
        // in force and the target of a move.
        let (members, next) = match sets {
            [] => (&[][..], None),
            [only] => (only.as_slice(), None),
            [.., members, next] => (members.as_slice(), Some(next.as_slice())),
        };
        // A member that leaves keeps its store: it is a spare again
        // (departure M3), and a fault may not take it before the
        // controllers offer it, since a configuration can go back to it.
        let left: Vec<Placed> = self
            .pool
            .members
            .iter()
            .filter(|host| !members.contains(host))
            .cloned()
            .collect();
        self.pool.counted.extend(left);
        self.pool.members = members.to_vec();
        self.pool.next = next.map(<[Placed]>::to_vec);
        self.pool.count();
    }

    /// `node` starts a retirement check, retires, or
    /// lost its store: it is gone.
    fn gone(&mut self, node: Placed) {
        self.pool.gone.insert(node);
        self.pool.count();
    }

    /// A caller asks `node` to retire: it is no spare
    /// any more, also when the highest leader names it. A member refuses the call
    /// when the call reaches it as a member, but the call can reach it only
    /// after it left the configuration (a pause, a slow link), and the node
    /// then checks and retires. Its slack as a spare is unsafe from the
    /// call on, so the pool never counts it as a spare. A member that stays
    /// a member keeps its copy, and so does one that a target takes again
    /// ([`Pool`]).
    fn asked_to_retire(&mut self, node: Placed) {
        self.pool.asked.insert(node);
        self.pool.count();
    }

    /// The first configuration of the journal has the spares `spares`: each
    /// one counts from now on, before it runs and before any journal
    /// controller offers it.
    fn first_spares(&mut self, spares: &[Placed]) {
        self.pool.counted.extend(spares.iter().cloned());
        self.pool.count();
    }

    /// The journal controller at `by` offers the spares `spares` and
    /// reports the nodes `gone` gone. A controller that restarts at
    /// the same address replaces what it offered before; what is gone stays
    /// gone.
    fn offer(&mut self, by: &Address, spares: &[Placed], gone: &[Placed]) {
        self.pool
            .spares
            .insert(by.clone(), spares.iter().cloned().collect());
        self.pool.gone.extend(gone.iter().cloned());
        self.pool.count();
    }

    /// The journal controller at `by` never runs again: the pool waits for
    /// no offer of it.
    fn lose_controller(&mut self, by: &Address) {
        if self.pool.spares.remove(by).is_some() {
            self.pool.count();
        }
    }

    /// The shard of the node pool, when it changed since the last
    /// declaration ([`Pool`]).
    fn pool_change(&mut self) -> Option<PoolShard> {
        let booked: Vec<&Vec<Placed>> = self.booked.values().collect();
        let named = |(_, members): &RegistrationKey| self.named.get(members);
        let registered: Vec<&Vec<Placed>> = self.registered.keys().filter_map(named).collect();
        let shard = self.pool.shard(&booked, &registered);
        self.pool.change(shard)
    }
}

/// The [`Ledger`] of each journal of a run.
#[derive(Debug, Default)]
struct Ledgers(BTreeMap<JournalId, Ledger>);

/// Runs `f` on the [`Ledger`] of `journal`, in a simulation only: outside
/// one it returns `None`. The ledger lives for one run
/// (`moonpool_buggify::run`): the next run starts from an empty one, so a
/// seed replays alone.
fn with_ledger<T>(journal: JournalId, f: impl FnOnce(&mut Ledger) -> T) -> Option<T> {
    if !shard::is_active() {
        return None;
    }
    moonpool_buggify::run::with(|ledgers: &mut Ledgers| f(ledgers.0.entry(journal).or_default()))
}

/// Declares the shard `name` of the journal of `config`. The declaration
/// leaves out each holder whose store is lost ([`Listed`]).
fn declare(config: &JournalConfig, name: String, listed: Listed) {
    if let Some(lost) = with_ledger(config.journal, |ledger| ledger.lost.clone()) {
        send(&name, &listed, &lost);
    }
    with_ledger(config.journal, |ledger| ledger.listed.insert(name, listed));
}

/// Sends the declaration `listed` of the shard `name` to the simulation.
fn send(name: &str, listed: &Listed, lost: &BTreeSet<Holder>) {
    let (keep, sets) = listed.held(lost);
    let repairs = listed.repairs;
    match listed.epoch {
        None => shard!(name, keep = keep, sets = sets, repairs = repairs),
        Some(epoch) => shard!(
            name,
            keep = keep,
            sets = sets,
            repairs = repairs,
            epoch = epoch
        ),
    }
}

/// The store of `holder` of the journal of `config` is lost: declares each
/// shard that lists it again without it ([`Listed`]). Returns whether the
/// simulation learns it now.
fn declare_without(config: &JournalConfig, holder: Holder) -> bool {
    let Some((shards, lost)) = with_ledger(config.journal, |ledger| {
        if !ledger.lost.insert(holder) {
            return None;
        }
        let naming = ledger
            .listed
            .iter()
            .filter(|(_, listed)| listed.names(holder));
        let naming: Vec<(String, Listed)> = naming
            .map(|(name, listed)| (name.clone(), listed.clone()))
            .collect();
        Some((naming, ledger.lost.clone()))
    })
    .flatten() else {
        return false;
    };
    for (name, listed) in &shards {
        send(name, listed, &lost);
    }
    true
}

/// Ends the shard `name` of the journal of `config`, if it stands.
fn end(config: &JournalConfig, name: &str) {
    with_ledger(config.journal, |ledger| ledger.listed.remove(name));
    shard!(name, gone);
}

/// Ends the shard of each booking of `bookings`.
fn end_bookings(config: &JournalConfig, bookings: &[Booked]) {
    for (by, since, members) in bookings {
        end(config, &booking(config.journal, by, *since, members));
    }
    if !bookings.is_empty() {
        declare_node_pool(config);
    }
}

/// Declares the node pool of the journal of `config` ([`node_pool`]), when
/// it changed since its last declaration ([`Pool`]).
fn declare_node_pool(config: &JournalConfig) {
    if let Some((members, next, need)) = with_ledger(config.journal, Ledger::pool_change).flatten()
    {
        let name = node_pool(config.journal);
        match next {
            None => shard!(name, keep = Keep::AtLeast(need), members = members),
            Some(next) => shard!(
                name,
                keep = Keep::AtLeast(need),
                members = members,
                next = next
            ),
        }
    }
}

/// `node` of `config` starts a retirement check or
/// retires: the node pool never counts it again ([`Pool`]).
pub(crate) fn retiring(config: &JournalConfig, node: Placed) {
    if with_ledger(config.journal, |ledger| ledger.gone(node)).is_some() {
        declare_node_pool(config);
    }
}

/// A caller asks `node` of `config`, on its host, to retire, or a program wants it
/// out of the journal ([`JournalConfig::leave_node`]): the node pool ([`node_pool`])
/// never counts it as a spare again. It does nothing outside a simulation.
pub fn asked_to_retire(config: &JournalConfig, node: Placed) {
    if with_ledger(config.journal, |ledger| ledger.asked_to_retire(node)).is_some() {
        declare_node_pool(config);
    }
}

/// The journal controller at `by` of the journal of `config` offers the
/// spares `spares`, and reports the nodes `gone` gone: the
/// node pool counts the spares that are not gone ([`node_pool`]).
pub(crate) fn offer_pool(config: &JournalConfig, by: &Address, spares: &[Placed], gone: &[Placed]) {
    let offered = with_ledger(config.journal, |ledger| ledger.offer(by, spares, gone));
    if offered.is_some() {
        declare_node_pool(config);
    }
}

/// The epoch of the call of the leader at `ballot` in the shard of the
/// nodes: its round, then its node. The step does not count: the steps of
/// one round and node are the moves of one leader, which declares them in
/// order ([`Ledger::admit`]).
fn leader_epoch(ballot: Ballot) -> u128 {
    (u128::from(ballot.round) << 64) | u128::from(ballot.node.0)
}

/// The name of the shard of the nodes of `journal`.
#[must_use]
pub fn nodes(journal: JournalId) -> String {
    format!("journal {} nodes", journal.0)
}

/// The name of the shard of the replica tier of `journal`: the learned
/// log of each replica (the leader declares it with the shard of the nodes).
/// A replica that reported and lost its store leaves it until it holds
/// again what it reported ([`lose_replica`]).
#[must_use]
pub fn replicas(journal: JournalId) -> String {
    format!("journal {} replicas", journal.0)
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
/// keeps what [`keep_of`] asks of the hosts of the target.
#[must_use]
pub fn booking(journal: JournalId, by: &Address, since: Ballot, members: &[NodeId]) -> String {
    let named: Vec<String> = members.iter().map(|id| id.0.to_string()).collect();
    format!(
        "journal {} booking by {by} since {since} naming {}",
        journal.0,
        named.join(" ")
    )
}

/// What one caller read of the fences: a caller declares a target before
/// its call leaves, since the leader declares the move only once the call
/// reaches it, and a target that loses its quorum in between binds every
/// later campaign once it is registered. The caller books only a call
/// fenced by the latest fence that it read in force ([`Self::book`]): no
/// booking can stand for good on a fence that never comes, or on a fence
/// that a later one already passed. The shards of its bookings
/// stand in the [`Ledger`] of the run, keyed by the address of the caller,
/// so a caller that restarts at the same address ends the bookings of its
/// earlier runs too.
#[derive(Debug, Default)]
pub(crate) struct Bookings {
    /// The latest fence of a configuration that the caller read in force.
    read: Option<Ballot>,
    /// The members of the configuration bound to [`Self::read`], when the
    /// caller read them.
    in_force: Option<Vec<NodeId>>,
}

impl Bookings {
    /// Whether `since` is the latest fence that the caller read in force.
    fn reads(&self, since: Ballot) -> bool {
        self.read == Some(since)
    }

    /// Whether the caller read a fence above `since` in force: every leader
    /// that knows that fence refuses a call fenced by `since`.
    pub(crate) fn passed(&self, since: Ballot) -> bool {
        self.read.is_some_and(|read| since < read)
    }

    /// Whether `members` names the configuration bound to `since`, as the
    /// caller read it: every node finds such a target unchanged
    /// ([`settles_booking`]).
    fn unchanged(&self, since: Ballot, members: &[NodeId]) -> bool {
        let mut target = members.to_vec();
        target.sort_unstable();
        target.dedup();
        self.read == Some(since) && self.in_force.as_ref() == Some(&target)
    }

    /// Declares the target `members` of the call fenced by `since` that the
    /// caller at `by` sends next: `placed`, its members on their hosts. The
    /// members `counted` keep as many copies as [`keep_of`] asks of the
    /// whole target: of a proven target the caller counts only those that
    /// answered. The fault engine
    /// counts a declared host as a copy until a disk shows the shard, and a
    /// booking holds no record, so a member with no store named here would
    /// count as a copy for as long as the booking stands.
    ///
    /// A fence above every fence that the caller read in force names a
    /// configuration that the caller has no evidence of: nothing is
    /// booked. Such a booking could stand for good (no later fence passes
    /// a fence that never comes), and it would keep the quorum of the
    /// target from every fault for the rest of the run. A fence below the
    /// latest one that the caller read in force is passed already: every
    /// leader that knows the later fence refuses the call, so nothing is
    /// booked either, and the caller sends no such call ([`Self::passed`]).
    /// Such a booking would stand until the caller reads a later fence,
    /// which may never come. Nor is the configuration bound to the latest
    /// read booked, which every node finds unchanged. Returns whether it
    /// booked.
    #[must_use]
    pub(crate) fn book(
        &mut self,
        config: &JournalConfig,
        by: &Address,
        since: Ballot,
        members: &[NodeId],
        placed: &[Placed],
        counted: &[Placed],
    ) -> bool {
        if !self.reads(since)
            || self.unchanged(since, members)
            || with_ledger(config.journal, |ledger| {
                ledger.book(by, since, members, placed);
            })
            .is_none()
        {
            return false;
        }
        let need = Keep::AtLeast(keep_of(config).needs(members.len()));
        let name = booking(config.journal, by, since, members);
        declare(config, name, Listed::nodes(need, [counted]));
        declare_node_pool(config);
        true
    }

    /// The caller read a configuration bound to `since` in force.
    pub(crate) fn read(&mut self, since: Ballot) {
        if self.read < Some(since) {
            self.in_force = None;
        }
        self.read = self.read.max(Some(since));
    }

    /// The caller read the configuration `members` (sorted) bound to
    /// `since` in force.
    pub(crate) fn read_members(&mut self, since: Ballot, members: &[NodeId]) {
        self.read(since);
        if self.read == Some(since) {
            self.in_force = Some(members.to_vec());
        }
    }

    /// Ends the shard of the call fenced by `since` to `members`, if it
    /// stands: the call started (its leader declared the move before it
    /// answered) or never starts.
    pub(crate) fn end(config: &JournalConfig, by: &Address, since: Ballot, members: &[NodeId]) {
        if with_ledger(config.journal, |ledger| ledger.end(by, since, members)) == Some(true) {
            end(config, &booking(config.journal, by, since, members));
            declare_node_pool(config);
        }
    }

    /// Ends the shard of every call of `by` fenced below `since`, of an
    /// earlier run at the address too: a configuration bound to `since` was
    /// in force, and a leader refuses a call whose fence is not the
    /// configuration in force (`ChangeRefusal::Stale`).
    pub(crate) fn end_below(config: &JournalConfig, by: &Address, since: Ballot) {
        let below = with_ledger(config.journal, |ledger| ledger.end_below(by, since));
        end_bookings(config, &below.unwrap_or_default());
    }

    /// Ends the shard of every call, of any caller, fenced at a ballot of
    /// `node` below `promised`, the promise that `node` holds
    /// ([`Ledger::passed_by_owner`]).
    pub(crate) fn end_passed_by_owner(config: &JournalConfig, node: NodeId, promised: Ballot) {
        let passed = with_ledger(config.journal, |ledger| {
            ledger.passed_by_owner(node, promised)
        });
        let passed = passed.unwrap_or_default();
        if promised.node != node && !passed.is_empty() {
            probe!(
                reachable,
                "paros-journal: a deposed fence node ends a booked move"
            );
        }
        end_bookings(config, &passed);
    }
}

/// Whether the answer `answer` to a reconfiguration call settles its
/// booking: the move started, and its leader declared it before the answer
/// left. A refusal settles nothing: it tells the state of one node, and a
/// copy of the call (L25) or one that an earlier hop left
/// at another node can still start the move there (L25 of
/// `docs/design/known-limits.md`), so the booking stands until
/// a later fence passes it. The exceptions are a refusal for
/// [`ChangeRefusal::Replication`] or [`ChangeRefusal::Unchanged`]: each
/// reads only the first configuration, the target and the configuration
/// bound to `since`, which every node that passes the `Stale` fence holds
/// alike, so no copy of the call starts the move anywhere.
pub(crate) fn settles_booking(answer: &ClientAnswer) -> bool {
    matches!(
        answer,
        ClientAnswer::Reconfiguring(_)
            | ClientAnswer::ChangeRefused(ChangeRefusal::Replication | ChangeRefusal::Unchanged)
    )
}

/// What the faults must leave of each configuration of the journal of
/// `config`, the rule of every shard whose members are the nodes of one
/// configuration (the nodes, a registration, a booking): a majority on a
/// majority journal, and all but the failures that the grid tolerates on a
/// grid journal (`QuorumSystem::tolerated_failures`, `min(rows, cols) - 1`).
/// With fewer losses than rows, each column keeps a copy of a chosen value
/// and one row stays whole for Phase 1; with fewer than columns, one column
/// stays whole for Phase 2.
#[must_use]
pub fn keep_of(config: &JournalConfig) -> Keep {
    keep_for(config.quorum, config.members.len())
}

/// What the faults must leave of a configuration of `members` nodes under
/// `quorum` ([`keep_of`]).
#[must_use]
pub fn keep_for(quorum: QuorumSystem, members: usize) -> Keep {
    match quorum {
        QuorumSystem::Majority => Keep::Majority,
        grid @ QuorumSystem::Grid { .. } => Keep::AllBut(grid.tolerated_failures(members)),
    }
}

/// Whether a call of the journal of `config` onto `members` can start a
/// move at some node: the target has the shape of a configuration (a
/// member at least), and the journal is replicated and the target names
/// [`Replication::LEAST`] nodes or more. Every node refuses any other
/// target from the target alone (`UnknownMember`, `Replication`), or finds
/// it unchanged, so a call onto it needs no booking.
pub(crate) fn may_start(config: &JournalConfig, members: &[NodeId]) -> bool {
    config.configuration(members.to_vec()).is_ok_and(|target| {
        config.replication() == Replication::Replicated
            && target.members().len() >= Replication::LEAST
    })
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

/// Node `id` of the journal of `config` lost its store: it never runs again
/// under its id, and its machine may run a new node of the journal, at the
/// same address too. Each shard that names it is declared again without it,
/// and no later declaration names it: a simulation counts the copies of a
/// shard by machine, and takes the store of the new node for a copy of the
/// lost one. So the program calls it before it runs that new node. The node
/// pool ([`node_pool`]) counts it gone too: the report of a journal controller
/// may never come, since a controller that restarted does not know a spare
/// that joined later and then lost its store, and a node that lost its
/// store does not announce itself. `host` names the process of an address,
/// as in [`declare_first`]. It does nothing outside a simulation.
///
/// # Panics
///
/// When `config` does not hold the address of node `id`: a programmer error.
pub fn lose_node(config: &JournalConfig, id: NodeId, host: impl Fn(&Address) -> String) {
    let address = config.nodes.get(&id);
    let host = host(address.expect("the program knows the address of the lost node"));
    if declare_without(config, Holder::Node(id)) {
        retiring(config, (host, id));
    }
}

/// Journal controller `id` of `config` never runs again: a controller has no
/// store, but its machine lost its disk, and the journal runs another
/// controller under a new id. The node pool ([`node_pool`]) counts a spare that
/// joined later once every controller offers it, and waits for this one no
/// more. It does nothing outside a simulation.
///
/// # Panics
///
/// When `config` does not hold the address of controller `id`: a programmer
/// error.
pub fn lose_controller(config: &JournalConfig, id: NodeId) {
    let address = config.controllers.get(&id);
    let address = address.expect("the program knows the address of the lost controller");
    if with_ledger(config.journal, |ledger| ledger.lose_controller(address)).is_some() {
        declare_node_pool(config);
    }
}

/// Matchmaker `id` of the journal of `config` lost its store: it never runs
/// again under its id, and its machine may run a new matchmaker of the
/// journal ([`join_matchmaker`]). Each shard that names it is declared again
/// without it, and no later declaration names it. The program calls it
/// before it runs that new matchmaker, as for a node ([`lose_node`]). It
/// does nothing outside a simulation.
pub fn lose_matchmaker(config: &JournalConfig, id: MatchmakerId) {
    declare_without(config, Holder::Matchmaker(id));
}

/// Matchmaker `id` of the journal of `config` joined under a new id, at
/// `address`: the shards of the matchmakers that name it count a copy on
/// its host, and the matchmaker pool counts it from now on. The program calls
/// it before it runs the new matchmaker, as an
/// operator hands its machine to the journal again (#1869 (pool refills)).
/// When that machine lost the store of an earlier matchmaker, the program
/// calls [`lose_matchmaker`] for that one first. `host` names the process of
/// an address, as in [`declare_first`]. It does nothing outside a
/// simulation.
pub fn join_matchmaker(
    config: &JournalConfig,
    id: MatchmakerId,
    address: Address,
    host: impl Fn(&Address) -> String,
) {
    let before = with_ledger(config.journal, |ledger| {
        ledger.joined_matchmakers.insert(id, address)
    });
    if before != Some(None) {
        return;
    }
    let need = with_ledger(config.journal, |ledger| ledger.matchmakers_needed);
    if let Some(need) = need.flatten() {
        declare_matchmaker_pool(config, need, &host);
    }
}

/// The program wants the matchmakers of
/// [`JournalConfig::matchmakers_leaving`] out of the journal: the matchmaker pool
/// never counts them again, since no rule takes them as spares. A controller calls
/// it at each beat, and a program may call it at once; it declares the pool again
/// only when the list changed. It does nothing outside a simulation.
pub fn matchmakers_leave(config: &JournalConfig, host: impl Fn(&Address) -> String) {
    let leaving = config.matchmakers_leaving();
    let need = with_ledger(config.journal, |ledger| {
        let news = ledger.matchmakers_leaving != leaving;
        ledger.matchmakers_leaving.clone_from(&leaving);
        ledger.matchmakers_needed.filter(|_| news)
    });
    if let Some(need) = need.flatten() {
        declare_matchmaker_pool(config, need, &host);
    }
}

/// Declares the shard of the registration of `members` by `node`: it must
/// keep as many copies as [`keep_of`] the journal asks of `members`. `host`
/// names the process of an address.
fn shard_registration(
    config: &JournalConfig,
    book: &AddressBook,
    node: NodeId,
    members: &[NodeId],
    host: &impl Fn(&Address) -> String,
) {
    let need = Keep::AtLeast(keep_of(config).needs(members.len()));
    let name = registration(config.journal, node, members);
    let named = placed(book, members, host);
    declare(config, name, Listed::nodes(need, [named.as_slice()]));
    with_ledger(config.journal, |ledger| {
        ledger.named.insert(members.to_vec(), named);
    });
}

/// Declares the configuration `members` that `node` registered at
/// `ballot`: what [`keep_of`] asks of it must keep its copies until a
/// garbage-collection floor above the highest ballot that registered it is
/// effective ([`pass_floor`]), or until every matchmaker refuses its stale
/// campaigns as released and a floor passed each order that registered it
/// ([`report_matchmaker`], which also ends one that only a matchmaker of a
/// replaced set reported). A boot of `node` ends an order that its disk
/// never held ([`boot_node`]). Returns whether it declared a new shard: a
/// floor above `ballot` hides the registration already, a shard that
/// stands for it takes the higher ballot, and a campaign that every
/// matchmaker refuses needs none ([`Ledger::register`]). A new shard gives
/// the node pool one more target ([`Pool`]).
pub(crate) fn declare_registration(
    config: &JournalConfig,
    book: &AddressBook,
    node: NodeId,
    (ballot, bound): (Ballot, Option<Ballot>),
    members: &[NodeId],
    host: &impl Fn(&Address) -> String,
) -> bool {
    let new = with_ledger(config.journal, |ledger| {
        ledger.register(node, ballot, bound, members)
    }) == Some(true);
    if new {
        shard_registration(config, book, node, members, host);
        declare_node_pool(config);
    }
    new
}

/// Ends the shard of each registration of `ended`, and declares the node pool
/// again: a move that can no longer come into force takes no spare. It does so
/// also when none ended, since a report of a matchmaker can start one
/// ([`report_matchmaker`]).
fn end_registrations<'a>(
    config: &JournalConfig,
    ended: impl IntoIterator<Item = &'a RegistrationKey>,
) {
    for (node, members) in ended {
        end(config, &registration(config.journal, *node, members));
    }
    declare_node_pool(config);
}

/// A node of the journal of `config` knows that the garbage-collection
/// floor `floor` is effective: ends the shard of each registration below
/// it, whichever node declared it ([`Ledger::pass`]). Returns how many it
/// ended.
pub(crate) fn pass_floor(config: &JournalConfig, floor: Ballot) -> usize {
    let passed = with_ledger(config.journal, |ledger| ledger.pass(floor)).unwrap_or_default();
    end_registrations(config, &passed);
    passed.len()
}

/// Node `id` of the journal of `config` boots on a disk that holds the
/// promise `promised`: ends the shard of each order that a crash lost before
/// its persist ([`Ledger::boot`]).
pub(crate) fn boot_node(config: &JournalConfig, id: NodeId, promised: Ballot) {
    let lost = with_ledger(config.journal, |ledger| ledger.boot(id, promised));
    end_registrations(config, &lost.unwrap_or_default());
}

/// Matchmaker `id` of the journal of `config` reports its state after a
/// durable batch ([`Ledger::report`]): declares the shard of each
/// registration that landed with no shard, and ends the shard of each one
/// that no matchmaker can take any more or that a replaced set left behind
/// ([`Ledger::end_replaced`]). `host` names the process of an address.
/// Returns how many shards ended because every matchmaker refuses the
/// campaigns.
pub(crate) fn report_matchmaker(
    config: &JournalConfig,
    book: &AddressBook,
    id: MatchmakerId,
    reported: Reported,
    host: &impl Fn(&Address) -> String,
) -> usize {
    let Some((landed, released, replaced)) = with_ledger(config.journal, |ledger| {
        let (landed, released) = ledger.report(id, reported);
        (landed, released, ledger.end_replaced())
    }) else {
        return 0;
    };
    for (node, members) in &landed {
        shard_registration(config, book, *node, members, host);
    }
    end_registrations(config, released.iter().chain(&replaced));
    released.len()
}

/// Declares the nodes of the journal of `config`: `sets`, the hosts of each
/// configuration in force, oldest first, and last the one the leader leads
/// with or the target of its move. Each set keeps what [`keep_of`] asks:
/// Phase 1 needs a quorum of every configuration in force.
///
/// `ballot` is the ballot of the leader, which must have won its Phase 1,
/// or `None` for the first declaration of a run ([`declare_first`]). The
/// call carries it as its epoch ([`leader_epoch`]), so the simulation would
/// drop the call of a leader that a leader of a higher ballot deposed. The
/// [`Ledger`] admits leaders by the same rule, and the node pool follows
/// them ([`node_pool`]). Returns false, with no call sent, when the ledger
/// knows the leader is deposed.
///
/// A journal with a replica tier declares the shard of the tier with the
/// nodes, at the same epoch ([`replicas`]): below the floor point the
/// acceptors drop their votes, and only the replicas hold the slots. The
/// floor point counts the `f + 1` replicas that reported highest, so the
/// tier keeps all but `f` of its stores, `f` the failures that the
/// configuration of fewest failures among `sets` tolerates. A replica that
/// reported and lost its store is no copy until it holds again what it
/// reported ([`lose_replica`]).
pub(crate) fn declare_nodes(
    config: &JournalConfig,
    sets: &[Vec<Placed>],
    ballot: Option<Ballot>,
) -> bool {
    let admitted = with_ledger(config.journal, |ledger| {
        if ballot.is_some_and(|ballot| !ledger.admit(ballot)) {
            return false;
        }
        ledger.lead(sets);
        let failures = sets
            .iter()
            .map(|set| config.quorum.tolerated_failures(set.len()))
            .min()
            .unwrap_or(0);
        ledger.tier.declared = Some((failures, ballot));
        true
    });
    if admitted == Some(true) {
        let listed = Listed {
            epoch: ballot.map(leader_epoch),
            ..Listed::nodes(keep_of(config), sets.iter().map(Vec::as_slice))
        };
        declare(config, nodes(config.journal), listed);
        declare_node_pool(config);
        declare_tier(config);
    }
    admitted != Some(false)
}

/// Declares the shard of the replica tier of the journal of `config`, when
/// it has one: the replicas that are whole copies ([`Tier`]), at the epoch
/// of the leader that declared the nodes last ([`declare_nodes`]). A replica
/// that is away counts against the failures that the tier tolerates.
fn declare_tier(config: &JournalConfig) {
    let Some((all, whole, Some((failures, ballot)))) = with_ledger(config.journal, |ledger| {
        let tier = &ledger.tier;
        (tier.copies.len(), tier.whole(), tier.declared)
    }) else {
        return;
    };
    if all == 0 {
        return;
    }
    let keep = Keep::AtLeast(all.saturating_sub(failures));
    let name = replicas(config.journal);
    match ballot {
        None => shard!(name, keep = keep, members = whole),
        Some(ballot) => shard!(
            name,
            keep = keep,
            members = whole,
            epoch = leader_epoch(ballot)
        ),
    }
}

/// The store of replica `index` of the journal of `config` on the machine
/// `host` is lost: a wipe took it, or it refused on damage. A program names a
/// machine as [`crate::ports::Network::host`] does. It calls this before it formats
/// a new store ([`JournalConfig::replica_config`]), since the simulation
/// counts a listed store as a copy once it holds a record. The replica
/// leaves the shard of the tier ([`replicas`]) until it durably holds again
/// every slot that it ever reported to a leader: the acceptors dropped their
/// votes on that report, so a fault may not take the last replica that holds
/// the slots. A replica that never reported stays in the shard: no vote was
/// dropped on its word. The loss changes nothing when another machine has the
/// copy of the replica: it moved here and did not catch up yet, or it left.
pub fn lose_replica(config: &JournalConfig, index: usize, host: &str) {
    if with_ledger(config.journal, |ledger| ledger.tier.lose(index, host)) == Some(true) {
        declare_tier(config);
    }
}

/// Replica `index` of the journal of `config` holds every slot below
/// `watermark` on the disk of the machine that `host` names, which has its place
/// of `generation`, and may report it. Returns how it became a whole copy, when it became one now.
pub(crate) fn replica_reported(
    config: &JournalConfig,
    index: usize,
    (generation, host): (u64, impl FnOnce() -> String),
    watermark: Slot,
) -> Option<CopyNow> {
    let whole = with_ledger(config.journal, |ledger| {
        ledger.tier.report(index, (generation, host()), watermark)
    })
    .flatten();
    if whole.is_some() {
        declare_tier(config);
    }
    whole
}

/// Whether the program formatted a new store for replica `index` of the
/// journal of `config` on the machine that `host` names, and did not say that
/// the old one there is lost ([`lose_replica`]): the replica reported from
/// that machine, and its store is `new`.
pub(crate) fn replica_lost_unsaid(
    config: &JournalConfig,
    index: usize,
    host: impl FnOnce() -> String,
    new: bool,
) -> bool {
    new && with_ledger(config.journal, |ledger| {
        let tier = &ledger.tier;
        tier.reported.contains_key(&index)
            && !tier.lost.contains(&index)
            && tier.is_copy(index, &host())
    }) == Some(true)
}

/// Declares the shard of the matchmaker set `set` of the journal of
/// `config`: `holders`, the members that hold it. It keeps a quorum of
/// `set`: `holders` can name only a quorum of `set`, where a majority of
/// the list is no quorum of the set. `host` names the process of an
/// address.
pub(crate) fn declare_matchmakers(
    config: &JournalConfig,
    set: &MatchmakerSet,
    holders: &[MatchmakerId],
    host: &impl Fn(&Address) -> String,
) {
    let need = Keep::AtLeast(quorum_size(set));
    let name = matchmakers(config.journal, set.generation);
    declare(
        config,
        name,
        Listed::matchmakers(config, need, [holders], host),
    );
}

/// Declares the shard of the chosen set `set` as a move from the set
/// `before` it: the members of `before`, and `holders`, the members of
/// `set` that hold it. Each list keeps a quorum of its own
/// set, so the shard keeps the larger quorum of the two: a quorum of
/// `before` holds the votes of the decree that chose `set`.
pub(crate) fn declare_move(
    config: &JournalConfig,
    before: &MatchmakerSet,
    set: &MatchmakerSet,
    holders: &[MatchmakerId],
    host: &impl Fn(&Address) -> String,
) {
    let need = quorum_size(before).max(quorum_size(set));
    let name = matchmakers(config.journal, set.generation);
    let sets = [before.members(), holders];
    declare(
        config,
        name,
        Listed::matchmakers(config, Keep::AtLeast(need), sets, host),
    );
}

/// Ends the shard of the matchmaker set of `generation`, if it stands: a
/// quorum of a later set serves, or the shard of a later set keeps it.
pub(crate) fn end_matchmakers(config: &JournalConfig, generation: MatchmakerGeneration) {
    end(config, &matchmakers(config.journal, generation));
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
/// the set that the owner chose. The pool is the matchmakers of `config`
/// and each one that joined under a new id ([`join_matchmaker`]), less the
/// ones whose store is lost ([`lose_matchmaker`]) and the ones that the program
/// wants out ([`matchmakers_leave`]). `host` names the process
/// of an address.
pub(crate) fn declare_matchmaker_pool(
    config: &JournalConfig,
    need: usize,
    host: &impl Fn(&Address) -> String,
) {
    let joined: Vec<MatchmakerId> = with_ledger(config.journal, |ledger| {
        ledger.matchmakers_needed = Some(need);
        ledger.joined_matchmakers.keys().copied().collect()
    })
    .unwrap_or_default();
    // A matchmaker that joined can be in `config` too.
    let mut pool: BTreeSet<MatchmakerId> =
        config.matchmakers.keys().copied().chain(joined).collect();
    for leaving in config.matchmakers_leaving() {
        pool.remove(&leaving);
    }
    let pool: Vec<MatchmakerId> = pool.into_iter().collect();
    let listed = Listed::matchmakers(config, Keep::AtLeast(need), [pool.as_slice()], host);
    declare(config, matchmaker_pool(config.journal), listed);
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
    /// Whether the owner booked the target while it published it or met it
    /// as the set of another owner. A target that it learned while it
    /// stopped the old set counts through the booking of the run that
    /// proposed it.
    pub(crate) chosen: bool,
}

impl BookedTarget {
    /// Whether the old set chose the target, or still can once the run that
    /// booked it is down: an owner opens the decree only once a quorum of the
    /// target took its bootstrap.
    fn outlives_its_run(&self) -> bool {
        self.chosen || self.holders.len() >= self.quorum
    }
}

/// What an owner books for the handovers of one generation that it drives
/// (#1841 (a later owner cannot bootstrap a chosen set again)): each target
/// keeps a quorum of its members alive, and a quorum of it among the
/// members that took its bootstrap. The decree can choose a target while
/// its owner is down, before any party declares the chosen set: its
/// holders then keep its state until a later owner declares it
/// (`301b57d:specs/tla/handover-rebuild/`, `Keep = "booking"`; the control
/// `knower_two` books a frozen quorum of the set before instead, which a
/// member that never held that set breaks).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct OwnerBooking {
    /// The targets, each once.
    pub(crate) targets: Vec<BookedTarget>,
}

impl OwnerBooking {
    /// Adds `target`, or joins it with the target of the same members: the
    /// smaller slack and all the holders. Whether the booking changed.
    fn add(&mut self, target: BookedTarget) -> bool {
        assert!(
            target.holders.is_subset(&target.members),
            "a holder of the bootstrap of a target is a member of it"
        );
        let known = |t: &&mut BookedTarget| t.members == target.members;
        let Some(booked) = self.targets.iter_mut().find(known) else {
            self.targets.push(target);
            return true;
        };
        let before = (booked.slack, booked.holders.len());
        booked.slack = booked.slack.min(target.slack);
        booked.chosen |= target.chosen;
        booked.holders.extend(target.holders);
        before != (booked.slack, booked.holders.len())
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

/// Adds `target` to the booking of the owner at `by` for the handovers from
/// the set of `generation` ([`OwnerBooking`]), and declares the booking when
/// it changed: the shard of its targets, from which the faults take at most
/// the smallest slack, and the shard of the holders of their bootstraps, from
/// which they take at most as many as leaves a quorum of each target among
/// its holders. Returns whether the booking changed.
///
/// The booking stays when the owner goes down, until
/// [`end_matchmaker_owner_booking`]. The first booking of a `new_run` drops
/// only the targets of earlier runs that the old set can never choose
/// ([`BookedTarget::outlives_its_run`]).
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
    target: BookedTarget,
    new_run: bool,
    host: &impl Fn(&Address) -> String,
) -> bool {
    let changed = with_ledger(config.journal, |ledger| {
        let booking = ledger.owners.entry((by.clone(), generation)).or_default();
        let before = booking.targets.len();
        if new_run {
            booking.targets.retain(BookedTarget::outlives_its_run);
        }
        let dropped = booking.targets.len() < before;
        (booking.add(target) || dropped).then(|| booking.clone())
    });
    let Some(booking) = changed.flatten() else {
        return false;
    };
    let name = matchmaker_owner_booking(config.journal, by, generation);
    let keep = Keep::AllBut(booking.target_slack());
    let members = booking.union();
    declare(
        config,
        name,
        Listed::matchmakers(config, keep, [members.as_slice()], host),
    );
    let holders = booking.holders();
    let name = matchmaker_owner_holders(config.journal, by, generation);
    if holders.is_empty() {
        // The holders of a dropped target.
        end(config, &name);
    } else {
        let keep = Keep::AllBut(booking.holder_slack());
        declare(
            config,
            name,
            Listed::matchmakers(config, keep, [holders.as_slice()], host),
        );
    }
    true
}

/// Ends the booking of the owner at `by` for the handovers from the set of
/// `generation`, if it stands.
pub(crate) fn end_matchmaker_owner_booking(
    config: &JournalConfig,
    by: &Address,
    generation: MatchmakerGeneration,
) {
    with_ledger(config.journal, |ledger| {
        ledger.owners.remove(&(by.clone(), generation))
    });
    end(
        config,
        &matchmaker_owner_booking(config.journal, by, generation),
    );
    end(
        config,
        &matchmaker_owner_holders(config.journal, by, generation),
    );
}

/// Ends the booking of every owner for the handovers from a set below the
/// one of `in_force`, whether the owner is still a controller of the journal
/// or was replaced: each such set was replaced, so its handover ended or
/// never chooses. Returns whether a booking stood.
pub(crate) fn end_owner_bookings_below(
    config: &JournalConfig,
    in_force: MatchmakerGeneration,
) -> bool {
    let below = with_ledger(config.journal, |ledger| ledger.owners_below(in_force));
    let below = below.unwrap_or_default();
    for (by, generation) in &below {
        end_matchmaker_owner_booking(config, by, *generation);
    }
    !below.is_empty()
}

/// The prefixes of the names of the shards of `journal` that hold no
/// record and that a node store counts for: the registrations
/// ([`registration`]), the bookings of moves ([`booking`]) and the node pool ([`node_pool`]). Each
/// but the pool keeps what [`keep_of`] asks of the hosts of a configuration of nodes,
/// and a node store refuses its whole disk on damage that it cannot
/// repair, so such damage costs its copy of each
/// (#1839 (damage in a node store does not cost its registration shards)).
/// None of them matches the shard of the nodes ([`nodes`]), whose records
/// the store names.
#[must_use]
pub fn node_families(journal: JournalId) -> Vec<String> {
    vec![
        format!("journal {} registration of node ", journal.0),
        format!("journal {} booking by ", journal.0),
        node_pool(journal),
    ]
}

/// The name of the shard of the node pool of `journal`: the members of the
/// configuration of a leader and the spares that count
/// ([module docs](self)).
#[must_use]
pub fn node_pool(journal: JournalId) -> String {
    format!("journal {} node pool", journal.0)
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
        let name = matchmaker_booking(config.journal, by, generation, members);
        declare(
            config,
            name,
            Listed::matchmakers(config, Keep::All, [target.as_slice()], host),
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
            let name = matchmaker_booking(config.journal, by, generation, &members);
            end(config, &name);
        }
    }
}

/// The nodes `members` that `book` knows, with their hosts, in the order of
/// the members.
pub(crate) fn placed(
    book: &AddressBook,
    members: &[NodeId],
    host: &impl Fn(&Address) -> String,
) -> Vec<Placed> {
    let on = |id: &NodeId| Some((host(&book.get(*id)?), *id));
    members.iter().filter_map(on).collect()
}

/// Declares the first configuration of the journal of `config`, its
/// first matchmaker set, its matchmaker pool and its node pool. `host`
/// names the process of an address, as [`crate::ports::Network::host`]
/// does. A program calls it once, before it
/// starts a task: a later call could replace the declaration of a leader.
pub fn declare_first(config: &JournalConfig, host: impl Fn(&Address) -> String) {
    let book = AddressBook::new(config);
    let members = placed(&book, &config.members, &host);
    let spares = placed(&book, &config.spares(), &host);
    let tier = config.replicas.iter().map(|one| (0, host(one))).collect();
    with_ledger(config.journal, |ledger| {
        ledger.first_spares(&spares);
        ledger.tier.copies = tier;
    });
    declare_nodes(config, &[members], None);
    let first = MatchmakerSet::new(
        MatchmakerGeneration::default(),
        config.matchmaker_members.clone(),
    );
    declare_matchmakers(config, &first, first.members(), &host);
    declare_matchmaker_pool(config, config.matchmaker_members.len(), &host);
}

/// Ends what [`declare_first`] declared for the journal of `config`. A
/// program calls it when no task of the journal ever ran and none ever
/// will: the journal then needs no machine.
pub fn end_first(config: &JournalConfig) {
    let journal = config.journal;
    for name in [
        nodes(journal),
        node_pool(journal),
        matchmakers(journal, MatchmakerGeneration::default()),
        matchmaker_pool(journal),
    ] {
        shard!(name, gone);
    }
    if !config.replicas.is_empty() {
        shard!(replicas(journal), gone);
    }
    if shard::is_active() {
        moonpool_buggify::run::with(|ledgers: &mut Ledgers| ledgers.0.remove(&journal));
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::wire::ChangeRefusal;

    fn ballot(round: u64, node: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(node),
            step: 0,
        }
    }

    /// A target of an owner: `members`, of which the faults may take
    /// `slack`, with the members that hold its bootstrap.
    fn target(members: &[u64], slack: usize, quorum: usize, holders: &[u64]) -> BookedTarget {
        let ids = |ids: &[u64]| ids.iter().map(|&id| MatchmakerId(id)).collect();
        BookedTarget {
            members: ids(members),
            slack,
            holders: ids(holders),
            quorum,
            chosen: false,
        }
    }

    /// The next run of an owner keeps a target of its last run only when the
    /// old set can still choose it.
    #[test]
    fn a_new_run_keeps_only_the_targets_that_can_be_chosen() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [1, 2, 3, 4, 5].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers);
        let host = |address: &Address| address.0.clone();
        let by = Address::from("controller");
        let first = MatchmakerGeneration(0);
        let book = |target, new_run| book_owner(&config, &by, first, target, new_run, &host);
        let targets = || {
            let booked = with_ledger(config.journal, |ledger| {
                ledger.owners[&(by.clone(), first)].targets.clone()
            });
            booked.expect("a simulation runs")
        };
        let own = target(&[1, 2, 3], 1, 2, &[]);
        let below = target(&[1, 2, 4], 1, 2, &[4]);
        let proposed = target(&[1, 2, 5], 1, 2, &[1, 5]);
        let chosen = BookedTarget {
            chosen: true,
            ..target(&[2, 4, 5], 0, 2, &[])
        };
        assert!(book(below.clone(), true));
        assert!(book(proposed.clone(), false));
        assert!(book(chosen.clone(), false));
        assert_eq!(targets(), [below, proposed.clone(), chosen.clone()]);
        let holders = matchmaker_owner_holders(config.journal, &by, first);
        let names_holders = || {
            let listed = with_ledger(config.journal, |ledger| {
                ledger.listed.contains_key(&holders)
            });
            listed.expect("a simulation runs")
        };
        assert!(book(own.clone(), true));
        assert_eq!(targets(), [proposed.clone(), chosen.clone(), own.clone()]);
        // A run that books only what stands declares the shards again when
        // it dropped a target.
        assert!(book(proposed.clone(), true));
        assert_eq!(targets(), [proposed.clone(), chosen]);
        assert!(!book(proposed, true), "nothing changed");
        // The holders of a dropped target may be lost again.
        assert!(names_holders());
        end_matchmaker_owner_booking(&config, &by, first);
        assert!(book(target(&[1, 2, 4], 1, 2, &[4]), true));
        assert!(names_holders());
        assert!(book(own, true));
        assert!(!names_holders(), "no target left has a holder");
    }

    #[test]
    fn an_owner_booking_keeps_a_quorum_of_each_target_among_its_holders() {
        let ids =
            |ids: &[u64]| -> Vec<MatchmakerId> { ids.iter().map(|&id| MatchmakerId(id)).collect() };
        let mut booking = OwnerBooking::default();
        // A new target with no holder yet: only its members are booked.
        assert!(booking.add(target(&[1, 2, 3], 1, 2, &[])));
        assert_eq!(booking.holders(), Vec::<MatchmakerId>::new());
        assert!(!booking.add(target(&[1, 2, 3], 1, 2, &[])), "nothing new");
        // While fewer than a quorum hold the bootstrap, every holder stays.
        assert!(booking.add(target(&[1, 2, 3], 1, 2, &[1])));
        assert_eq!(booking.holder_slack(), 0);
        assert!(booking.add(target(&[1, 2, 3], 1, 2, &[1, 2])));
        assert_eq!(booking.holder_slack(), 0);
        // A third holder may be lost: a quorum of holders is left.
        assert!(booking.add(target(&[1, 2, 3], 1, 2, &[3])));
        assert_eq!(booking.holders(), ids(&[1, 2, 3]));
        assert_eq!(booking.holder_slack(), 1);
        // A second target with one holder: the faults may take holders of
        // either target, so the smaller slack counts.
        assert!(booking.add(target(&[1, 2, 4], 1, 2, &[4])));
        assert_eq!(booking.holders(), ids(&[1, 2, 3, 4]));
        assert_eq!(booking.holder_slack(), 0);
        assert_eq!(booking.target_slack(), 1);
        // A chosen set met with no set before keeps every member.
        assert!(booking.add(target(&[1, 2, 3], 0, 2, &[])));
        assert_eq!(booking.target_slack(), 0);
    }

    #[test]
    fn a_configuration_keeps_what_its_quorum_system_tolerates() {
        let nodes = (1..=9).map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let journal = JournalConfig::new(
            JournalId(1),
            nodes,
            [(MatchmakerId(0), Address::from("mm-0"))],
        );
        assert_eq!(keep_of(&journal), Keep::Majority);
        let grid = |rows, cols| {
            journal
                .clone()
                .with_members((1..=rows * cols).map(|n| NodeId(n as u64)))
                .with_quorum(QuorumSystem::Grid { rows, cols })
        };
        assert_eq!(keep_of(&grid(2, 2)), Keep::AllBut(1));
        assert_eq!(keep_of(&grid(2, 3)), Keep::AllBut(1));
        // A majority of nine would let four go, past what a 3 by 3 grid
        // tolerates: every row would lose a member and Phase 1 would die.
        assert_eq!(keep_of(&grid(3, 3)), Keep::AllBut(2));
        assert!(!may_start(&grid(2, 2), &[NodeId(1), NodeId(2), NodeId(3)]));
        assert!(may_start(&grid(2, 2), &[1, 2, 3, 5].map(NodeId)));
    }

    #[test]
    fn only_a_start_or_a_static_refusal_settles_a_booking() {
        assert!(settles_booking(&ClientAnswer::Reconfiguring(ballot(4, 1))));
        assert!(settles_booking(&ClientAnswer::ChangeRefused(
            ChangeRefusal::Replication
        )));
        assert!(settles_booking(&ClientAnswer::ChangeRefused(
            ChangeRefusal::Unchanged
        )));
        for refusal in [
            ChangeRefusal::Stale,
            ChangeRefusal::Moving,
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
        let mut ledger = Ledger::default();
        assert!(ledger.admit(ballot(2, 2)), "the first leader declares");
        // A leader of an earlier ballot that did not see the later one yet.
        assert!(!ledger.admit(ballot(1, 3)));
        assert!(!ledger.admit(ballot(2, 1)), "a lower node breaks the tie");
        // The same leader declares again, and its moves (later steps of its
        // ballot) and a move that times out back to the step before.
        assert!(ledger.admit(ballot(2, 2)));
        let moved = Ballot {
            step: 1,
            ..ballot(2, 2)
        };
        assert!(ledger.admit(moved));
        assert!(ledger.admit(ballot(2, 2)));
        // A later leader.
        assert!(ledger.admit(ballot(3, 1)));
        assert!(!ledger.admit(ballot(2, 2)));
    }

    #[test]
    fn the_epoch_of_a_leader_orders_like_its_admission() {
        // A later round wins over any node; a node breaks a tie of rounds;
        // the step does not count.
        assert!(leader_epoch(ballot(2, 1)) > leader_epoch(ballot(1, 9)));
        assert!(leader_epoch(ballot(2, 2)) > leader_epoch(ballot(2, 1)));
        let moved = Ballot {
            step: 3,
            ..ballot(2, 1)
        };
        assert_eq!(leader_epoch(moved), leader_epoch(ballot(2, 1)));
        assert!(leader_epoch(ballot(u64::MAX, 0)) > leader_epoch(ballot(u64::MAX - 1, u64::MAX)));
    }

    #[test]
    fn outside_a_simulation_the_ledger_is_inert() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let first = JournalConfig::new(JournalId(1), nodes, matchmakers);
        assert_eq!(with_ledger(first.journal, |_| ()), None);
        assert!(declare_nodes(
            &first,
            &[vec![("node-1".to_owned(), NodeId(1))]],
            Some(ballot(1, 1))
        ));
    }

    #[test]
    fn a_caller_ends_only_its_own_bookings_below_its_fence() {
        let handle = Address("handle".to_owned());
        let other = Address("other".to_owned());
        let mut ledger = Ledger::default();
        ledger.book(&handle, ballot(1, 0), &[NodeId(1), NodeId(2)], &[]);
        ledger.book(&handle, ballot(2, 1), &[NodeId(2), NodeId(3)], &[]);
        ledger.book(&other, ballot(1, 0), &[NodeId(1), NodeId(3)], &[]);
        // A booking of an earlier run at the same address ends too: the
        // ledger keys the bookings by the address alone.
        assert_eq!(
            ledger.end_below(&handle, ballot(2, 1)),
            vec![(handle.clone(), ballot(1, 0), vec![NodeId(1), NodeId(2)])]
        );
        assert!(ledger.end(&other, ballot(1, 0), &[NodeId(1), NodeId(3)]));
        assert!(ledger.end(&handle, ballot(2, 1), &[NodeId(2), NodeId(3)]));
        assert!(
            !ledger.end(&handle, ballot(2, 1), &[NodeId(2), NodeId(3)]),
            "an end of a booking that does not stand changes nothing"
        );
    }

    #[test]
    fn the_node_of_a_fence_that_promised_a_later_ballot_ends_its_bookings() {
        let handle = Address("handle".to_owned());
        let other = Address("other".to_owned());
        let mut ledger = Ledger::default();
        let fence = ballot(2, 1);
        let next_step = Ballot { step: 1, ..fence };
        ledger.book(&handle, fence, &[NodeId(1), NodeId(2)], &[]);
        ledger.book(&other, fence, &[NodeId(1), NodeId(3)], &[]);
        ledger.book(&other, ballot(2, 2), &[NodeId(2), NodeId(3)], &[]);
        // The promise of another node does not end them: node 1 may still
        // lead at the fence, deposed, and take a call in transit.
        assert_eq!(ledger.passed_by_owner(NodeId(3), ballot(3, 3)), Vec::new());
        assert_eq!(ledger.passed_by_owner(NodeId(1), fence), Vec::new());
        // A booking at a later round of node 1 stands.
        ledger.book(&handle, ballot(3, 1), &[NodeId(1), NodeId(3)], &[]);
        // Node 1 holds a later step of its ballot: it never leads at the
        // fence again, so no call fenced there starts a move.
        assert_eq!(
            ledger.passed_by_owner(NodeId(1), next_step),
            vec![
                (handle.clone(), fence, vec![NodeId(1), NodeId(2)]),
                (other.clone(), fence, vec![NodeId(1), NodeId(3)]),
            ]
        );
        // Node 2 promised the ballot of node 3: it never leads at its own
        // fence again either, though it leads at no later ballot.
        assert_eq!(
            ledger.passed_by_owner(NodeId(2), ballot(3, 3)),
            vec![(other, ballot(2, 2), vec![NodeId(2), NodeId(3)])]
        );
        assert!(ledger.end(&handle, ballot(3, 1), &[NodeId(1), NodeId(3)]));
    }

    fn names(hosts: &[&str]) -> Vec<String> {
        hosts.iter().map(|host| (*host).to_string()).collect()
    }

    /// The node on `host`, a letter: its id is the place of the letter.
    fn node(host: &str) -> Placed {
        let letter = u64::from(host.as_bytes()[0] - b'a');
        (host.to_owned(), NodeId(letter + 1))
    }

    /// The nodes on `hosts`, whose names end with the id of their node.
    fn numbered(hosts: &[&str]) -> Vec<Placed> {
        let id = |host: &str| host.rsplit('-').next().and_then(|id| id.parse().ok());
        let on = |host: &&str| ((*host).to_owned(), NodeId(id(host).expect("a number")));
        hosts.iter().map(on).collect()
    }

    fn on(hosts: &[&str]) -> Vec<Placed> {
        hosts.iter().map(|host| node(host)).collect()
    }

    /// What a declaration keeps, and the hosts of each of its lists.
    fn shape(call: &shard::Declaration) -> (Option<Keep>, Vec<Vec<String>>) {
        let hosts = |set: &Vec<shard::Replica>| {
            let hosts = set.iter().map(|copy| copy.address().to_owned());
            hosts.collect()
        };
        let sets = call.sets.as_ref().expect("its lists");
        (call.keep, sets.iter().map(hosts).collect())
    }

    /// A member loses its disk, and its machine runs a new node at the same
    /// address: the lost one leaves the pool, which still keeps as many
    /// copies, and the new one is a spare once every controller offers it.
    #[test]
    fn a_new_node_on_the_host_of_a_gone_member_is_a_spare() {
        let mut ledger = Ledger::default();
        let controller = Address::from("controller");
        ledger.first_spares(&on(&["d"]));
        ledger.lead(&[on(&["a", "b", "c"])]);
        assert!(ledger.pool_change().is_some());
        ledger.gone(node("a"));
        let left = Some((names(&["b", "c", "d"]), None, 3));
        assert_eq!(ledger.pool_change(), left);
        let new = ("a".to_owned(), NodeId(9));
        ledger.offer(&controller, &[node("d"), new.clone()], &on(&["a"]));
        let every = Some((names(&["a", "b", "c", "d"]), None, 3));
        assert_eq!(ledger.pool_change(), every);
        // The move onto d takes no copy.
        ledger.lead(&[on(&["b", "c", "d"])]);
        assert_eq!(ledger.pool_change(), None);
        // Node 9 is gone in its turn, and node 10 takes its host.
        ledger.gone(new);
        assert_eq!(ledger.pool_change(), left);
        let newer = ("a".to_owned(), NodeId(10));
        ledger.offer(&controller, &[node("d"), newer], &[]);
        assert_eq!(ledger.pool_change(), every);
    }

    #[test]
    fn a_move_takes_its_spare_from_the_pool_from_its_booking_on() {
        let mut ledger = Ledger::default();
        ledger.first_spares(&on(&["d"]));
        ledger.lead(&[on(&["a", "b", "c"])]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d"]), None, 3))
        );
        assert_eq!(ledger.pool_change(), None, "an unchanged pool");
        // The booking of a move from b onto d: b leaves, so the pool after
        // the move holds no spare. Each list keeps three copies.
        let handle = Address::from("handle");
        let target = [NodeId(1), NodeId(3), NodeId(4)];
        ledger.book(&handle, ballot(1, 0), &target, &on(&["a", "c", "d"]));
        assert_eq!(
            ledger.pool_change(),
            Some((
                names(&["a", "b", "c", "d"]),
                Some(names(&["a", "c", "d"])),
                3
            ))
        );
        // The leader declares the move, then the booking ends: the pool
        // stays the same.
        ledger.lead(&[on(&["a", "b", "c"]), on(&["a", "c", "d"])]);
        assert!(ledger.end(&handle, ballot(1, 0), &target));
        assert_eq!(ledger.pool_change(), None);
        // Once the move is done, b left with its store: it is a spare
        // again at once (departure M3), whatever the controller offers.
        ledger.lead(&[on(&["a", "c", "d"])]);
        ledger.offer(&Address::from("controller"), &[], &[]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d"]), None, 3))
        );
    }

    /// A leader registers a move onto its only spare, and another node then
    /// leads with the old configuration. The booking ends, and the leader
    /// declares no move, but the first node still stores the target and can
    /// campaign with it. So the spare stays no slack until a floor passes the
    /// registration.
    #[test]
    fn a_registered_move_keeps_its_spare_after_its_booking() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let address = |n: u64| (NodeId(n), Address(format!("machine-{n}")));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let mut config = JournalConfig::new(JournalId(1), [1, 2, 3].map(address), matchmakers);
        let host = |address: &Address| address.0.clone();
        let on = |ids: &[u64]| -> Vec<Placed> {
            let node = |id: &u64| (format!("machine-{id}"), NodeId(*id));
            ids.iter().map(node).collect()
        };
        let need = || {
            let calls = std::mem::take(&mut *calls.borrow_mut());
            let pool = node_pool(JournalId(1));
            let call = calls
                .into_iter()
                .rfind(|call: &shard::Declaration| call.name == pool);
            call.and_then(|call| call.keep)
        };
        config.nodes.insert(NodeId(4), address(4).1);
        declare_first(&config, host);
        let old = on(&[1, 2, 3]);
        assert!(declare_nodes(
            &config,
            std::slice::from_ref(&old),
            Some(ballot(1, 2))
        ));
        assert_eq!(need(), Some(Keep::AtLeast(3)));

        // The caller books the move, and the leader registers it.
        let target = [1, 2, 3, 4].map(NodeId);
        let caller = Address::from("caller");
        let mut bookings = Bookings::default();
        bookings.read(ballot(1, 2));
        let all = on(&[1, 2, 3, 4]);
        assert!(bookings.book(&config, &caller, ballot(1, 2), &target, &all, &all));
        assert_eq!(need(), Some(Keep::AtLeast(4)));
        let next = Ballot {
            step: 1,
            ..ballot(1, 2)
        };
        // The leader declares the move and its registration, as
        // `Node::declare_reconfiguration` does.
        let led = Some(ballot(1, 2));
        assert!(declare_nodes(&config, &[old.clone(), all], led));
        let book = AddressBook::new(&config);
        let register = |at| declare_registration(&config, &book, NodeId(2), at, &target, &host);
        assert!(register((next, None)));

        // Node 3 leads with the old configuration: the booking ends, and its
        // declaration names no move.
        Bookings::end_passed_by_owner(&config, NodeId(2), ballot(2, 3));
        assert!(declare_nodes(&config, &[old], Some(ballot(2, 3))));
        assert_eq!(need(), None, "the pool still keeps four copies");

        // Node 2 campaigns with the target that it stores.
        let again = ballot(3, 2);
        assert!(!register((again, Some(next))), "no new shard");
        assert_eq!(pass_floor(&config, ballot(3, 1)), 0);
        assert_eq!(need(), None);
        assert_eq!(pass_floor(&config, ballot(4, 1)), 1);
        assert_eq!(need(), Some(Keep::AtLeast(3)));
    }

    /// A registered configuration that swaps a member for the spare costs no
    /// copy: the member that leaves is a spare. It is none when it was asked to
    /// retire.
    #[test]
    fn a_registered_swap_keeps_the_member_that_leaves_as_a_copy() {
        let on = |ids: &[u64]| -> Vec<Placed> {
            let node = |id: &u64| (format!("machine-{id}"), NodeId(*id));
            ids.iter().map(node).collect()
        };
        let mut pool = Pool {
            members: on(&[1, 2, 3]),
            counted: on(&[4]).into_iter().collect(),
            ..Pool::default()
        };
        let hosts =
            |ids: &[u64]| -> Vec<String> { ids.iter().map(|id| format!("machine-{id}")).collect() };
        let swap = on(&[1, 2, 4]);
        let all = hosts(&[1, 2, 3, 4]);
        assert_eq!(pool.shard(&[], &[&swap]), (all.clone(), None, 3));
        // The same move with a booking runs now: the member is no copy.
        let after = Some(hosts(&[1, 2, 4]));
        assert_eq!(pool.shard(&[&swap], &[]), (all.clone(), after.clone(), 3));
        pool.asked.extend(on(&[3]));
        assert_eq!(pool.shard(&[], &[&swap]), (all, after, 3));
    }

    #[test]
    fn a_gone_host_adds_no_copy_again() {
        let mut ledger = Ledger::default();
        ledger.first_spares(&on(&["d", "e"]));
        ledger.lead(&[on(&["a", "b", "c"])]);
        assert!(ledger.pool_change().is_some());
        // The controller reports d lost: d leaves the pool.
        let controller = Address::from("controller");
        ledger.offer(&controller, &on(&["e"]), &on(&["d"]));
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "e"]), None, 3))
        );
        // It restarts with an empty view and offers every spare: d stays
        // out.
        ledger.offer(&controller, &on(&["d", "e"]), &[]);
        assert_eq!(ledger.pool_change(), None);
    }

    #[test]
    fn a_first_spare_counts_until_it_is_gone() {
        let mut ledger = Ledger::default();
        ledger.first_spares(&on(&["d", "e"]));
        ledger.lead(&[on(&["a", "b", "c"])]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d", "e"]), None, 3))
        );
        // The spares do not run yet, so the first controller offers none. A
        // fault may have struck a member on their account, so they stay.
        let controller = Address::from("controller");
        ledger.offer(&controller, &[], &[]);
        assert_eq!(ledger.pool_change(), None);
        ledger.offer(&controller, &[], &on(&["d"]));
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "e"]), None, 3))
        );
    }

    #[test]
    fn a_later_spare_counts_once_every_controller_offers_it_and_until_it_is_gone() {
        let mut ledger = Ledger::default();
        ledger.lead(&[on(&["a", "b", "c"])]);
        let (one, two) = (Address::from("controller 1"), Address::from("controller 2"));
        ledger.offer(&one, &[], &[]);
        ledger.offer(&two, &[], &[]);
        let members = Some((names(&["a", "b", "c"]), None, 3));
        assert_eq!(ledger.pool_change(), members);
        let spare = on(&["d"]);
        ledger.offer(&one, &spare, &[]);
        assert_eq!(ledger.pool_change(), None);
        ledger.offer(&two, &spare, &[]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d"]), None, 3))
        );
        // A controller that stops offering it (its feedback is late) does
        // not take the spare out: a fault may have struck a member on its
        // account.
        ledger.offer(&one, &[], &[]);
        assert_eq!(ledger.pool_change(), None);
        ledger.offer(&one, &[], &spare);
        assert_eq!(ledger.pool_change(), members);
    }

    #[test]
    fn a_spare_waits_for_no_offer_of_a_lost_controller() {
        let mut ledger = Ledger::default();
        ledger.lead(&[on(&["a", "b", "c"])]);
        let (one, two) = (Address::from("controller 1"), Address::from("controller 2"));
        ledger.offer(&one, &[], &[]);
        ledger.offer(&two, &on(&["d"]), &[]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c"]), None, 3))
        );
        ledger.lose_controller(&one);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d"]), None, 3))
        );
    }

    #[test]
    fn a_member_that_leaves_counts_as_a_spare_at_once() {
        let mut ledger = Ledger::default();
        ledger.lead(&[on(&["a", "b", "c"])]);
        ledger.offer(&Address::from("controller 1"), &[], &[]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c"]), None, 3))
        );
        // The leader moves onto d in place of a: a keeps its store, and a
        // configuration can go back to it before any controller offers it.
        ledger.lead(&[on(&["b", "c", "d"])]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d"]), None, 3))
        );
    }

    #[test]
    fn a_spare_that_retires_leaves_the_pool() {
        let mut ledger = Ledger::default();
        ledger.lead(&[on(&["a", "b", "c"])]);
        let spare = on(&["d"]);
        ledger.offer(&Address::from("controller 1"), &spare, &[]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d"]), None, 3))
        );
        ledger.gone(node("d"));
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c"]), None, 3))
        );
    }

    /// No controller reports the losses here: they restarted and do not know
    /// them. Each shard that names a lost node is declared again at the word of
    /// its program, and keeps as many copies as before.
    #[test]
    fn a_lost_node_leaves_every_shard_that_stands() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let take = || -> BTreeMap<String, (Option<Keep>, Vec<Vec<String>>)> {
            let calls = calls.take();
            let named = calls.iter().map(|call| (call.name.clone(), shape(call)));
            let named: BTreeMap<_, _> = named.collect();
            assert_eq!(named.len(), calls.len(), "one call for each shard");
            named
        };
        let ids = [1, 2, 3, 4, 5].map(|id| (NodeId(id), Address(format!("machine-{id}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let first = [1, 2, 3].map(NodeId);
        let config = JournalConfig::new(JournalId(1), ids, matchmakers).with_members(first);
        let book = AddressBook::new(&config);
        let host = |address: &Address| address.0.clone();
        let journal = JournalId(1);
        declare_first(&config, host);
        let at = (ballot(2, 1), None);
        let other = [3, 4, 5].map(NodeId);
        assert!(declare_registration(
            &config,
            &book,
            NodeId(1),
            at,
            &first,
            &host
        ));
        assert!(declare_registration(
            &config,
            &book,
            NodeId(1),
            at,
            &other,
            &host
        ));
        let mut booked = Bookings::default();
        booked.read(ballot(1, 1));
        let (by, target) = (Address::from("handle"), [1, 2, 4].map(NodeId));
        let on = placed(&book, &target, &host);
        assert!(booked.book(&config, &by, ballot(1, 1), &target, &on, &on));
        calls.borrow_mut().clear();

        lose_node(&config, NodeId(1), host);
        let two = Some(Keep::AtLeast(2));
        let left = || vec![names(&["machine-2", "machine-3"])];
        let mut changed = BTreeMap::from([
            (nodes(journal), (two, left())),
            (registration(journal, NodeId(1), &first), (two, left())),
            (
                booking(journal, &by, ballot(1, 1), &target),
                (two, vec![names(&["machine-2", "machine-4"])]),
            ),
        ]);
        let mut calls_of_one = take();
        let pool = calls_of_one.remove(&node_pool(journal));
        assert_eq!(calls_of_one, changed);
        let (keep, pool) = pool.expect("the pool");
        assert_eq!(keep, Some(Keep::AtLeast(3)));
        assert_eq!(
            pool[0],
            names(&["machine-2", "machine-3", "machine-4", "machine-5"])
        );

        // It says so again.
        lose_node(&config, NodeId(1), host);
        assert!(take().is_empty(), "the simulation knows it");
        // A shard that ended is not declared again.
        Bookings::end(&config, &by, ballot(1, 1), &target);
        calls.borrow_mut().clear();
        lose_node(&config, NodeId(2), host);
        changed.remove(&booking(journal, &by, ballot(1, 1), &target));
        for (_, sets) in changed.values_mut() {
            *sets = vec![names(&["machine-3"])];
        }
        let mut calls_of_two = take();
        assert!(calls_of_two.remove(&node_pool(journal)).is_some());
        assert_eq!(calls_of_two, changed);
    }

    /// A move from three nodes to five whose first set lost a member: the
    /// call keeps its epoch, and each set keeps what the larger need asks.
    #[test]
    fn a_loss_in_a_move_declares_both_sets_at_the_epoch_of_the_leader() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let ids = [1, 2, 3, 4, 5].map(|id| (NodeId(id), Address(format!("machine-{id}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), ids, matchmakers);
        let host = |address: &Address| address.0.clone();
        let three = ["machine-1", "machine-2", "machine-3"];
        let five = [
            "machine-1",
            "machine-2",
            "machine-3",
            "machine-4",
            "machine-5",
        ];
        let sets = [numbered(&three), numbered(&five)];
        assert!(declare_nodes(&config, &sets, Some(ballot(2, 1))));
        lose_node(&config, NodeId(1), host);
        let calls = calls.borrow();
        let of_nodes = calls.iter().filter(|call| call.name == nodes(JournalId(1)));
        let [whole, left] = of_nodes.collect::<Vec<_>>()[..] else {
            panic!("the call of the leader and the one of the loss");
        };
        assert_eq!(
            shape(whole),
            (Some(Keep::Majority), vec![names(&three), names(&five)])
        );
        let (keep, hosts) = shape(left);
        assert_eq!(keep, Some(Keep::AtLeast(3)));
        assert_eq!(hosts, [names(&three[1..]), names(&five[1..])]);
        assert_eq!(left.epoch, whole.epoch);
    }

    /// A move can name a node that retired; the leader declares its target
    /// and then refuses it. The retired node adds no copy to the pool, in
    /// either list.
    #[test]
    fn a_target_that_names_a_retired_node_adds_no_copy() {
        let mut ledger = Ledger::default();
        ledger.lead(&[on(&["a", "b", "c"])]);
        ledger.offer(&Address::from("controller 1"), &on(&["d"]), &[]);
        assert!(ledger.pool_change().is_some());
        ledger.gone(node("d"));
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c"]), None, 3))
        );
        ledger.lead(&[on(&["a", "b", "c"]), on(&["a", "b", "d"])]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c"]), Some(names(&["a", "b"])), 3))
        );
    }

    /// A retire call can reach a member only after it left (a pause, a
    /// slow link), and the node then retires: a member asked to retire is
    /// never slack as a spare, also once it leaves.
    #[test]
    fn a_member_asked_to_retire_is_no_spare_once_it_leaves() {
        let mut ledger = Ledger::default();
        ledger.lead(&[on(&["a", "b", "c"])]);
        ledger.offer(&Address::from("controller 1"), &on(&["d"]), &[]);
        ledger.asked_to_retire(node("c"));
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d"]), None, 3)),
            "a member keeps its copy"
        );
        ledger.lead(&[on(&["a", "b", "d"])]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "d"]), None, 3)),
            "once it leaves, it is no spare"
        );
    }

    /// The call never struck the node (a member refuses it), and a later
    /// move takes it again: a fault that took its store in the move would
    /// leave the journal with a lost member and no spare.
    #[test]
    fn a_move_onto_a_node_asked_to_retire_keeps_its_copy() {
        let mut ledger = Ledger::default();
        ledger.lead(&[on(&["a", "b", "c", "d"])]);
        ledger.asked_to_retire(node("d"));
        ledger.lead(&[on(&["a", "b", "c"])]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c"]), None, 3))
        );
        ledger.lead(&[on(&["a", "b", "c"]), on(&["a", "b", "c", "d"])]);
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d"]), None, 5)),
            "a growing move needs every node"
        );
        ledger.lead(&[on(&["a", "b", "c"]), on(&["a", "b", "d"])]);
        assert_eq!(
            ledger.pool_change(),
            Some((
                names(&["a", "b", "c", "d"]),
                Some(names(&["a", "b", "d"])),
                4
            )),
            "a swap keeps the node that leaves too: the asked node can still \
             retire and refuse the move"
        );
        ledger.offer(&Address::from("controller 1"), &on(&["e"]), &[]);
        assert_eq!(
            ledger.pool_change(),
            Some((
                names(&["a", "b", "c", "d", "e"]),
                Some(names(&["a", "b", "d", "e"])),
                4
            )),
            "it adds no slack to the spare"
        );
        // The call strikes it after all.
        ledger.gone(node("d"));
        assert_eq!(
            ledger.pool_change(),
            Some((
                names(&["a", "b", "c", "e"]),
                Some(names(&["a", "b", "e"])),
                3
            ))
        );
    }

    fn reported(generation: u64, watermark: Ballot, kept: &[(Ballot, &[u64])]) -> Reported {
        Reported {
            set: (
                generation,
                vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
            ),
            active: true,
            watermark,
            kept: kept
                .iter()
                .map(|(ballot, members)| (*ballot, members.iter().copied().map(NodeId).collect()))
                .collect(),
        }
    }

    /// The set moves from matchmakers 0, 1 and 2 to matchmakers 0, 1 and 3
    /// while matchmaker 2 is down. A campaign that every matchmaker of the
    /// new set refuses stands in the registry of matchmaker 2 only. It gets
    /// no shard once every member of the new set serves, since no floor may
    /// ever pass it. While matchmaker 3 does not serve yet, a second owner
    /// can still bring the registration to it from a quorum with
    /// matchmaker 2, so it gets a shard until then.
    #[test]
    fn a_replaced_set_lands_no_registration() {
        let floor = ballot(7, 2);
        let key = (NodeId(5), vec![NodeId(2), NodeId(3), NodeId(5)]);
        let old = || reported(0, ballot(4, 3), &[(ballot(8, 5), &[2, 3, 5])]);
        let new = || Reported {
            set: (1, vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(3)]),
            ..reported(1, floor, &[])
        };
        let mut ledger = Ledger::default();
        ledger.report(MatchmakerId(0), new());
        ledger.report(MatchmakerId(1), new());
        let (landed, _) = ledger.report(MatchmakerId(2), old());
        assert_eq!(landed, vec![key.clone()], "matchmaker 3 can still get it");
        assert_eq!(ledger.end_replaced(), Vec::new());
        ledger.report(MatchmakerId(3), new());
        assert_eq!(ledger.end_replaced(), vec![key]);

        // Matchmaker 2 reports again: the set is whole now.
        let nothing = (Vec::new(), Vec::new());
        assert_eq!(ledger.report(MatchmakerId(2), old()), nothing);
        assert!(ledger.registered.is_empty());
    }

    /// A registration that only a matchmaker reported stands across a later
    /// set that starts with it, and ends once every member of a set serves
    /// without it. The members of one set can start with different
    /// registries, so the first member that serves proves nothing.
    #[test]
    fn a_reported_registration_ends_with_the_last_set_that_keeps_it() {
        let mut ledger = Ledger::default();
        let key = (NodeId(5), vec![NodeId(2), NodeId(3), NodeId(5)]);
        let kept: &[(Ballot, &[u64])] = &[(ballot(8, 5), &[2, 3, 5])];
        let floor = ballot(4, 3);
        let mut report = |id, reported| {
            let (landed, _) = ledger.report(MatchmakerId(id), reported);
            (landed, ledger.end_replaced())
        };
        let nothing = (Vec::new(), Vec::new());
        assert_eq!(
            report(2, reported(0, floor, kept)),
            (vec![key.clone()], Vec::new())
        );
        // Two members serve the next set without it, and the last one had it
        // in its bootstrap: the shard stood all the time.
        assert_eq!(report(0, reported(1, floor, &[])), nothing);
        assert_eq!(report(1, reported(1, floor, &[])), nothing);
        assert_eq!(report(2, reported(1, floor, kept)), nothing);
        // No member of the set after that keeps it. A member that stopped
        // for that set proves nothing.
        let mut stopped = reported(1, floor, kept);
        stopped.active = false;
        assert_eq!(report(2, stopped), nothing);
        assert_eq!(report(0, reported(2, floor, &[])), nothing);
        assert_eq!(report(1, reported(2, floor, &[])), nothing);
        assert_eq!(
            report(2, reported(2, floor, &[])),
            (Vec::new(), vec![key]),
            "every member of the set serves without it"
        );
        assert!(ledger.registered.is_empty());
        // An order stands: its campaign can still reach the new set.
        let members = [NodeId(2), NodeId(3), NodeId(4)];
        assert!(ledger.register(NodeId(2), ballot(9, 2), None, &members));
        for id in 0..3 {
            ledger.report(MatchmakerId(id), reported(3, floor, &[]));
        }
        assert_eq!(ledger.end_replaced(), Vec::new());
    }

    /// Two registrations of one configuration land at the old set, and the
    /// next set starts with the lower one only. The higher one ends with
    /// the old set, so a floor above the lower one ends the shard.
    #[test]
    fn each_matchmaker_set_has_its_own_reported_ballot() {
        let mut ledger = Ledger::default();
        let key = (NodeId(5), vec![NodeId(2), NodeId(3), NodeId(5)]);
        let low: (Ballot, &[u64]) = (ballot(8, 5), &[2, 3, 5]);
        let high: (Ballot, &[u64]) = (ballot(9, 5), &[2, 3, 5]);
        let floor = ballot(4, 3);
        ledger.report(MatchmakerId(0), reported(0, floor, &[low, high]));
        for id in 0..3 {
            ledger.report(MatchmakerId(id), reported(1, floor, &[low]));
        }
        assert_eq!(ledger.end_replaced(), Vec::new(), "the new set keeps one");
        assert_eq!(ledger.pass(ballot(9, 1)), vec![key]);
    }

    /// A spare matchmaker that never joined a set reports the first
    /// generation with no floor. It is no member, so it does not hold back
    /// the release of a campaign that every member refuses.
    #[test]
    fn a_spare_matchmaker_holds_no_release_back() {
        let mut ledger = Ledger::default();
        let mut spare = reported(0, Ballot::zero(), &[]);
        spare.active = false;
        ledger.report(MatchmakerId(3), spare);
        let old = [NodeId(1), NodeId(2), NodeId(4)];
        assert!(ledger.register(NodeId(2), ballot(5, 2), Some(ballot(3, 2)), &old));
        let floor = ballot(5, 1);
        ledger.report(MatchmakerId(0), reported(0, floor, &[]));
        ledger.report(MatchmakerId(1), reported(0, floor, &[]));
        let (_, released) = ledger.report(MatchmakerId(2), reported(0, floor, &[]));
        assert_eq!(released, vec![(NodeId(2), old.to_vec())]);
    }

    /// A crash loses an order that its disk never held: the next boot of the
    /// node ends it, and nothing else. What the disk holds can have left the
    /// node, and so can a move, whose round its leadership promised.
    #[test]
    fn a_boot_ends_the_orders_that_the_disk_never_held() {
        let mut ledger = Ledger::default();
        let (sent, lost) = (
            [NodeId(1), NodeId(2), NodeId(4)],
            [NodeId(1), NodeId(3), NodeId(4)],
        );
        let step = |step: u64| Ballot {
            step,
            ..ballot(5, 1)
        };
        assert!(ledger.register(NodeId(1), step(0), None, &sent));
        assert!(!ledger.register(NodeId(1), ballot(6, 1), None, &sent));
        assert!(ledger.register(NodeId(1), ballot(6, 1), None, &lost));
        assert!(ledger.register(NodeId(2), ballot(6, 2), None, &lost));
        assert_eq!(
            ledger.boot(NodeId(1), ballot(5, 1)),
            vec![(NodeId(1), lost.to_vec())],
            "the order at round 5 stands, and so does the one of node 2"
        );
        // The order at round 6 left the entry, so a floor of round 5 ends it.
        assert_eq!(ledger.pass(ballot(5, 2)), vec![(NodeId(1), sent.to_vec())]);

        // A campaign of the stored configuration can be on the network: the
        // boot ends the lost order beside it, and the shard stands.
        let mut ledger = Ledger::default();
        assert!(ledger.register(NodeId(1), ballot(5, 1), Some(ballot(2, 2)), &sent));
        assert!(!ledger.register(NodeId(1), ballot(6, 1), None, &sent));
        assert_eq!(ledger.boot(NodeId(1), ballot(5, 1)), vec![]);
        assert_eq!(ledger.pass(ballot(5, 2)), vec![(NodeId(1), sent.to_vec())]);

        // A move at the next step of the ballot that the disk promised.
        let mut ledger = Ledger::default();
        assert!(ledger.register(NodeId(1), step(1), None, &sent));
        assert_eq!(ledger.boot(NodeId(1), step(0)), vec![]);
    }

    /// A matchmaker keeps a stale copy below an order that a crash lost: the
    /// shard stands after the boot, for that copy.
    #[test]
    fn a_boot_keeps_what_a_matchmaker_keeps_below_a_lost_order() {
        let mut ledger = Ledger::default();
        let members = [NodeId(1), NodeId(2), NodeId(4)];
        assert!(ledger.register(NodeId(1), ballot(6, 1), None, &members));
        let copy = reported(0, Ballot::zero(), &[(ballot(4, 1), &[1, 2, 4])]);
        ledger.report(MatchmakerId(0), copy);
        assert_eq!(ledger.boot(NodeId(1), ballot(5, 1)), vec![]);
        assert_eq!(
            ledger.pass(ballot(5, 1)),
            vec![(NodeId(1), members.to_vec())]
        );
    }

    /// The latest set stops for the next one while a member of the set
    /// before it never heard its stop, and still serves: the ledger does
    /// not go back to that older set.
    #[test]
    fn a_stopped_set_does_not_bring_the_set_before_it_back() {
        let mut ledger = Ledger::default();
        let stale = [NodeId(1), NodeId(5), NodeId(6)];
        let floor = ballot(5, 5);
        for id in 0..3 {
            ledger.report(MatchmakerId(id), reported(0, floor, &[]));
        }
        let next = |active, kept| Reported {
            set: (1, vec![MatchmakerId(3), MatchmakerId(4), MatchmakerId(5)]),
            active,
            ..reported(1, floor, kept)
        };
        // Every matchmaker of the set in force can still take the campaign:
        // each one keeps its configuration.
        let kept: &[(Ballot, &[u64])] = &[(ballot(5, 5), &[1, 5, 6])];
        for active in [true, false] {
            for id in 3..6 {
                ledger.report(MatchmakerId(id), next(active, kept));
            }
        }
        assert!(ledger.register(NodeId(6), ballot(6, 6), Some(ballot(4, 1)), &stale));
        let (_, released) = ledger.report(MatchmakerId(0), reported(0, floor, &[]));
        assert_eq!(released, Vec::new());
    }

    #[test]
    fn a_refused_registration_ends_once_every_matchmaker_holds_a_floor_above_its_bound() {
        let mut ledger = Ledger::default();
        let stale = [NodeId(1), NodeId(5), NodeId(6)];
        // Node 6 campaigns at 6.6 with a belief bound to 4.1.
        assert!(ledger.register(NodeId(6), ballot(6, 6), Some(ballot(4, 1)), &stale));
        // Two matchmakers hold the floor 5.5; the third does not yet.
        let floor = ballot(5, 5);
        let (landed, released) = ledger.report(MatchmakerId(0), reported(0, floor, &[]));
        assert_eq!((landed, released), (Vec::new(), Vec::new()));
        ledger.report(MatchmakerId(1), reported(0, floor, &[]));
        let (_, released) = ledger.report(MatchmakerId(2), reported(0, ballot(3, 1), &[]));
        assert_eq!(
            released,
            Vec::new(),
            "a matchmaker would still take a late copy"
        );
        // The third takes the floor: no matchmaker takes a copy any more.
        let (_, released) = ledger.report(MatchmakerId(2), reported(0, floor, &[]));
        assert_eq!(released, vec![(NodeId(6), stale.to_vec())]);
        // A registration of an order is never released.
        assert!(ledger.register(NodeId(2), ballot(7, 2), None, &stale));
        let (_, released) = ledger.report(MatchmakerId(2), reported(0, floor, &[]));
        assert_eq!(released, Vec::new());
    }

    /// A campaign behind a cut stays open after its shard ended, and its
    /// node declares the campaign again at each beat: the matchmakers may
    /// report nothing after that, so a new shard would stand for good.
    #[test]
    fn a_campaign_that_every_matchmaker_refuses_gets_no_shard_again() {
        let floor = ballot(3, 3);
        let members = [NodeId(2), NodeId(3), NodeId(5)];
        let mut ledger = Ledger::default();
        assert!(ledger.register(NodeId(2), ballot(4, 2), Some(ballot(2, 2)), &members));
        for id in 0..3 {
            ledger.report(MatchmakerId(id), reported(0, floor, &[]));
        }
        assert!(ledger.registered.is_empty(), "the last report ends it");
        assert!(!ledger.register(NodeId(2), ballot(4, 2), Some(ballot(2, 2)), &members));
        assert!(ledger.registered.is_empty());
        // A campaign that a matchmaker can still take keeps its copies: a
        // belief at the floor, and an order.
        assert!(ledger.register(NodeId(2), ballot(4, 2), Some(floor), &members));
        assert!(ledger.register(NodeId(3), ballot(4, 3), None, &members));

        // So does one whose configuration a matchmaker keeps, and one that a
        // matchmaker of the set did not judge yet.
        let stale = Some(ballot(2, 2));
        let mut keeps = Ledger::default();
        for id in 0..2 {
            keeps.report(MatchmakerId(id), reported(0, floor, &[]));
        }
        assert!(keeps.register(NodeId(5), ballot(4, 5), stale, &members));
        keeps.report(
            MatchmakerId(2),
            reported(0, floor, &[(ballot(3, 3), &[2, 3, 5])]),
        );
        assert!(keeps.register(NodeId(2), ballot(4, 2), stale, &members));
    }

    /// One node registers one configuration first by an order, then by a
    /// stale campaign above the floor of the next leader: the floor passes
    /// the order, every matchmaker refuses the campaign as released, and the
    /// shard ends. Each part ends on its own rule, and the shard stands
    /// while one part does.
    #[test]
    fn an_order_and_a_stale_campaign_of_one_configuration_end_apart() {
        let mut ledger = Ledger::default();
        let old = [NodeId(1), NodeId(2), NodeId(4)];
        // Node 2 leads at 3.2 and orders a move onto `old`.
        assert!(ledger.register(NodeId(2), ballot(3, 2), None, &old));
        // Then it campaigns at 5.2 with `old` stored, bound to 3.2.
        assert!(!ledger.register(NodeId(2), ballot(5, 2), Some(ballot(3, 2)), &old));
        // Node 1 leads at 5.1 and its floor passes the order, not the
        // campaign above it.
        let floor = ballot(5, 1);
        assert_eq!(ledger.pass(floor), Vec::new());
        // Every matchmaker takes the floor and keeps no copy: the campaign
        // is released, and no part stands.
        ledger.report(MatchmakerId(0), reported(0, floor, &[]));
        ledger.report(MatchmakerId(1), reported(0, floor, &[]));
        let (_, released) = ledger.report(MatchmakerId(2), reported(0, floor, &[]));
        assert_eq!(released, vec![(NodeId(2), old.to_vec())]);
        // The other order: a campaign, then an order above the floor. The
        // release ends the campaign, and the order stands until a floor
        // passes it. A campaign that every matchmaker refuses already adds
        // nothing to the order, whatever its ballot.
        let mut ledger = Ledger::default();
        assert!(ledger.register(NodeId(3), ballot(6, 3), Some(ballot(3, 2)), &old));
        assert!(!ledger.register(NodeId(3), ballot(6, 3), None, &old));
        for id in 0..3 {
            let (_, released) = ledger.report(MatchmakerId(id), reported(0, floor, &[]));
            assert_eq!(released, Vec::new(), "the order above the floor stands");
        }
        assert!(!ledger.register(NodeId(3), ballot(8, 3), Some(ballot(3, 2)), &old));
        assert_eq!(ledger.pass(ballot(7, 1)), vec![(NodeId(3), old.to_vec())]);
    }

    #[test]
    fn a_copy_that_lands_keeps_its_registration() {
        let mut ledger = Ledger::default();
        let stale = [NodeId(1), NodeId(5), NodeId(6)];
        assert!(ledger.register(NodeId(6), ballot(6, 6), Some(ballot(4, 1)), &stale));
        let floor = ballot(5, 5);
        ledger.report(MatchmakerId(0), reported(0, floor, &[]));
        ledger.report(MatchmakerId(1), reported(0, floor, &[]));
        // Matchmaker 2 registered a copy before it took the floor: it keeps
        // the configuration, so the registration stands.
        let (landed, released) = ledger.report(
            MatchmakerId(2),
            reported(0, floor, &[(ballot(6, 6), &[1, 5, 6])]),
        );
        assert_eq!((landed, released), (Vec::new(), Vec::new()));
        // A copy that lands after its shard ended gets a shard again.
        ledger.registered.clear();
        let (landed, _) = ledger.report(
            MatchmakerId(2),
            reported(0, floor, &[(ballot(6, 6), &[1, 5, 6])]),
        );
        assert_eq!(landed, vec![(NodeId(6), stale.to_vec())]);
    }

    #[test]
    fn a_growing_move_needs_the_copies_of_its_target() {
        let mut ledger = Ledger::default();
        ledger.first_spares(&on(&["d", "e"]));
        ledger.lead(&[on(&["a", "b", "c"])]);
        let target = [NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5)];
        ledger.book(
            &Address::from("handle"),
            ballot(1, 0),
            &target,
            &on(&["a", "b", "c", "d", "e"]),
        );
        assert_eq!(
            ledger.pool_change(),
            Some((names(&["a", "b", "c", "d", "e"]), None, 5))
        );
    }

    #[test]
    fn a_caller_books_only_the_latest_fence_it_read() {
        let mut bookings = Bookings::default();
        assert!(!bookings.reads(ballot(1, 0)), "a caller that read no fence");
        bookings.read(ballot(2, 1));
        // A forged fence names a configuration that never comes.
        assert!(!bookings.reads(ballot(u64::MAX, 0)));
        assert!(!bookings.passed(ballot(u64::MAX, 0)));
        // A fence that a later one passed books nothing.
        assert!(!bookings.reads(ballot(1, 0)));
        assert!(bookings.passed(ballot(1, 0)));
        assert!(bookings.reads(ballot(2, 1)));
        assert!(!bookings.passed(ballot(2, 1)));
        // A stale read never moves the latest read back.
        bookings.read(ballot(1, 0));
        assert!(bookings.reads(ballot(2, 1)));
        // The configuration bound to the read is unchanged, in any order
        // and with a repeated node; a later read forgets it.
        let read = [NodeId(1), NodeId(2), NodeId(3)];
        assert!(!bookings.unchanged(ballot(2, 1), &read), "members not read");
        bookings.read_members(ballot(2, 1), &read);
        assert!(bookings.unchanged(ballot(2, 1), &[NodeId(3), NodeId(1), NodeId(2), NodeId(1)]));
        assert!(!bookings.unchanged(ballot(2, 1), &[NodeId(1), NodeId(2), NodeId(4)]));
        bookings.read_members(ballot(1, 0), &[NodeId(1), NodeId(2), NodeId(4)]);
        assert!(
            bookings.unchanged(ballot(2, 1), &read),
            "a stale read changes nothing"
        );
        bookings.read(ballot(3, 1));
        assert!(!bookings.unchanged(ballot(3, 1), &read));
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
    fn only_a_target_that_a_move_can_reach_is_booked() {
        let nodes = (1..=4).map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers);
        assert!(may_start(&config, &[NodeId(2), NodeId(3), NodeId(4)]));
        assert!(!may_start(&config, &[]), "no member");
        assert!(!may_start(&config, &[NodeId(1), NodeId(2)]), "below three");
        assert!(
            !may_start(&config, &[NodeId(1), NodeId(2), NodeId(1)]),
            "a repeated node counts once"
        );
        let single = JournalConfig::new(
            JournalId(2),
            [(NodeId(1), Address("node-1".to_owned()))],
            [(MatchmakerId(0), Address("mm-0".to_owned()))],
        );
        assert!(
            !may_start(&single, &[NodeId(1)]),
            "a single journal never moves"
        );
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
    fn a_floor_passes_only_the_registrations_below_it_of_every_node() {
        let mut ledger = Ledger::default();
        assert!(ledger.register(NodeId(1), ballot(3, 5), None, &[NodeId(1), NodeId(2)]));
        assert!(ledger.register(NodeId(2), ballot(7, 5), None, &[NodeId(1), NodeId(3)]));
        assert!(ledger.register(NodeId(3), ballot(9, 5), None, &[NodeId(2), NodeId(3)]));
        // A registration that stands takes the higher ballot: no new shard.
        assert!(!ledger.register(NodeId(1), ballot(2, 5), None, &[NodeId(1), NodeId(2)]));
        assert!(!ledger.register(NodeId(2), ballot(8, 1), None, &[NodeId(1), NodeId(3)]));
        assert_eq!(ledger.pass(ballot(3, 1)), Vec::new());
        // A registration at the floor stays in the registry: only one
        // below it is passed, whichever node registered it.
        assert_eq!(
            ledger.pass(ballot(8, 1)),
            vec![(NodeId(1), vec![NodeId(1), NodeId(2)])]
        );
        assert_eq!(
            ledger.pass(ballot(8, 3)),
            vec![(NodeId(2), vec![NodeId(1), NodeId(3)])]
        );
        // A floor above a later registration hides it already.
        assert!(!ledger.register(NodeId(1), ballot(8, 2), None, &[NodeId(1), NodeId(2)]));
        assert!(ledger.register(NodeId(1), ballot(8, 3), None, &[NodeId(1), NodeId(2)]));
        // A lower floor that a node heard late passes nothing new.
        assert_eq!(ledger.pass(ballot(1, 0)), Vec::new());
        assert!(!ledger.register(NodeId(2), ballot(8, 2), None, &[NodeId(2)]));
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
    struct Repairs(std::rc::Rc<std::cell::RefCell<Declared>>);

    impl shard::Sink for Repairs {
        fn declare(&self, declaration: shard::Declaration) {
            if declaration.sets.is_some() {
                self.0
                    .borrow_mut()
                    .push((declaration.name, declaration.repairs));
            }
        }
    }

    /// A simulated run on the test thread, as a simulation starts one: the
    /// shard sink, and the buggify state that keeps the run-scoped
    /// [`Ledger`] (with no fault: the activation probability is zero).
    /// Clears both when the test ends.
    pub(crate) struct ClearSink;

    impl ClearSink {
        pub(crate) fn install(sink: Box<dyn shard::Sink>) -> Self {
            shard::set_sink(sink);
            moonpool_buggify::set_random_source(|| 0.5);
            moonpool_buggify::buggify_init(0.0);
            Self
        }
    }

    impl Drop for ClearSink {
        fn drop(&mut self) {
            shard::clear_sink();
            moonpool_buggify::buggify_reset();
            moonpool_buggify::clear_random_source();
        }
    }

    /// A shard sink that records the name, the sets and the epoch of each
    /// declaration.
    struct Epochs(std::rc::Rc<std::cell::RefCell<Vec<Call>>>);

    /// The name of a shard, its number of sets and its epoch.
    type Call = (String, usize, Option<u128>);

    impl shard::Sink for Epochs {
        fn declare(&self, declaration: shard::Declaration) {
            let sets = declaration.sets.as_ref().map_or(0, Vec::len);
            self.0
                .borrow_mut()
                .push((declaration.name, sets, declaration.epoch));
        }
    }

    #[test]
    fn a_leader_declares_every_configuration_with_its_epoch_and_each_journal_fences_alone() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Epochs(std::rc::Rc::clone(&calls))));
        let ids = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let first = JournalConfig::new(JournalId(1), ids.clone(), matchmakers.clone());
        let other = JournalConfig::new(JournalId(2), ids, matchmakers);
        let sets = [
            on(&["a", "b", "c"]),
            on(&["b", "c", "d"]),
            on(&["c", "d", "e"]),
        ];

        assert!(declare_nodes(&first, &sets, Some(ballot(2, 1))));
        // A deposed leader: the ledger knows it, and no call leaves.
        assert!(!declare_nodes(&first, &sets[..1], Some(ballot(1, 5))));
        // Another journal has its own fence.
        assert!(declare_nodes(&other, &sets[..1], Some(ballot(1, 5))));

        let calls = calls.borrow();
        let of = |journal: JournalId| -> Vec<(usize, Option<u128>)> {
            calls
                .iter()
                .filter(|(name, ..)| *name == nodes(journal))
                .map(|(_, sets, epoch)| (*sets, *epoch))
                .collect()
        };
        assert_eq!(
            of(first.journal),
            vec![(3, Some(leader_epoch(ballot(2, 1))))]
        );
        assert_eq!(
            of(other.journal),
            vec![(1, Some(leader_epoch(ballot(1, 5))))]
        );
    }

    /// A shard sink that records each whole declaration.
    struct Whole(std::rc::Rc<std::cell::RefCell<Vec<shard::Declaration>>>);

    impl shard::Sink for Whole {
        fn declare(&self, declaration: shard::Declaration) {
            self.0.borrow_mut().push(declaration);
        }
    }

    /// A journal with a replica tier declares the shard of the tier with
    /// its nodes: all its replicas but the failures that the configuration
    /// tolerates, at the epoch of the leader. A journal with no tier
    /// declares none.
    #[test]
    fn the_replica_tier_keeps_all_its_stores_but_f() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let ids = [1, 2, 3, 4].map(|id| (NodeId(id), Address(format!("machine-{id}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let plain = JournalConfig::new(JournalId(1), ids.clone(), matchmakers.clone())
            .with_members([1, 2, 3].map(NodeId));
        let config = JournalConfig::new(JournalId(2), ids, matchmakers)
            .with_members([1, 2, 3].map(NodeId))
            .with_replicas((0..3).map(|r| Address(format!("replica-{r}"))));
        let host = |address: &Address| address.0.clone();
        let tier = |calls: &[shard::Declaration],
                    name: &str|
         -> Vec<(Option<Keep>, Vec<String>, Option<u128>)> {
            calls
                .iter()
                .filter(|call| call.name == name)
                .map(|call| {
                    let members = call.sets.as_ref().expect("its members")[0]
                        .iter()
                        .map(|replica| replica.address().to_owned())
                        .collect();
                    (call.keep, members, call.epoch)
                })
                .collect()
        };

        declare_first(&plain, host);
        declare_first(&config, host);
        let replicas3 = names(&["replica-0", "replica-1", "replica-2"]);
        assert_eq!(tier(&calls.borrow(), "journal 1 replicas"), vec![]);
        assert_eq!(
            tier(&calls.borrow(), "journal 2 replicas"),
            vec![(Some(Keep::AtLeast(2)), replicas3.clone(), None)]
        );

        calls.borrow_mut().clear();
        // A move from three nodes to five: the tier keeps what the set of
        // fewest failures needs.
        let sets = [
            numbered(&["machine-2", "machine-3", "machine-4"]),
            numbered(&[
                "machine-1",
                "machine-2",
                "machine-3",
                "machine-4",
                "machine-5",
            ]),
        ];
        assert!(declare_nodes(&config, &sets, Some(ballot(1, 2))));
        assert_eq!(
            tier(&calls.borrow(), "journal 2 replicas"),
            vec![(
                Some(Keep::AtLeast(2)),
                replicas3,
                Some(leader_epoch(ballot(1, 2)))
            )]
        );

        // A leader that a higher ballot deposed declares no tier.
        calls.borrow_mut().clear();
        assert!(!declare_nodes(&config, &sets, Some(ballot(1, 1))));
        assert_eq!(tier(&calls.borrow(), "journal 2 replicas"), vec![]);
    }

    /// Names the machine of replica `index`.
    fn machine_of(index: usize) -> impl FnOnce() -> String {
        move || format!("replica-{index}")
    }

    /// The floor point counts a replica for all that it reported. So a
    /// replica whose store is lost is no copy of the tier until it holds as
    /// much again, whoever leads in between, and the tier keeps the other
    /// two: with `f = 1`, the loss of one more could take the last copy of a
    /// slot whose votes are gone.
    #[test]
    fn a_lost_replica_is_no_copy_until_it_holds_what_it_reported() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("machine-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_replicas((0..3).map(|r| Address(format!("replica-{r}"))));
        let last = || {
            let calls = std::mem::take(&mut *calls.borrow_mut());
            let call = calls
                .into_iter()
                .rfind(|call: &shard::Declaration| call.name == "journal 1 replicas")?;
            let hosts: Vec<String> = call.sets.expect("its members")[0]
                .iter()
                .map(|replica| replica.address().to_owned())
                .collect();
            Some((call.keep, hosts, call.epoch))
        };
        let every = names(&["replica-0", "replica-1", "replica-2"]);
        let left = names(&["replica-0", "replica-2"]);
        let keep = Some(Keep::AtLeast(2));

        declare_first(&config, |address| address.0.clone());
        assert_eq!(last(), Some((keep, every.clone(), None)));
        // A replica that never reported loses nothing that the floor counts.
        lose_replica(&config, 1, "replica-1");
        assert_eq!(last(), None);
        assert!(!replica_lost_unsaid(&config, 1, machine_of(1), true));

        let sets = [numbered(&["machine-1", "machine-2", "machine-3"])];
        assert!(declare_nodes(&config, &sets, Some(ballot(1, 2))));
        assert_eq!(
            replica_reported(&config, 1, (0, machine_of(1)), Slot(8)),
            None
        );
        assert_eq!(
            replica_reported(&config, 0, (0, machine_of(0)), Slot(6)),
            None
        );
        let epoch = Some(leader_epoch(ballot(1, 2)));
        assert_eq!(last(), Some((keep, every.clone(), epoch)));
        assert!(replica_lost_unsaid(&config, 1, machine_of(1), true));
        assert!(!replica_lost_unsaid(&config, 1, machine_of(1), false));

        lose_replica(&config, 1, "replica-1");
        assert_eq!(last(), Some((keep, left.clone(), epoch)));
        assert!(
            !replica_lost_unsaid(&config, 1, machine_of(1), true),
            "the program said it"
        );
        // It learns again, and holds less than it reported.
        assert_eq!(
            replica_reported(&config, 1, (0, machine_of(1)), Slot(7)),
            None
        );
        assert_eq!(last(), None);
        assert!(declare_nodes(&config, &sets, Some(ballot(2, 3))));
        let later = Some(leader_epoch(ballot(2, 3)));
        assert_eq!(last(), Some((keep, left, later)));
        // It holds as much as before: a whole copy.
        assert_eq!(
            replica_reported(&config, 1, (0, machine_of(1)), Slot(8)),
            Some(CopyNow::Again)
        );
        assert_eq!(last(), Some((keep, every, later)));
        assert_eq!(
            replica_reported(&config, 1, (0, machine_of(1)), Slot(9)),
            None,
            "it is back once"
        );
    }

    /// A replica moves to another machine. Its former store is the copy that the
    /// tier keeps until the new one holds as much, whatever the new one loses.
    #[test]
    fn a_former_store_is_the_copy_until_the_new_one_holds_as_much() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("machine-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_replicas((0..3).map(|r| Address(format!("replica-{r}"))));
        let last = || {
            let calls = std::mem::take(&mut *calls.borrow_mut());
            let call = calls
                .into_iter()
                .rfind(|call: &shard::Declaration| call.name == "journal 1 replicas")?;
            let members = call.sets.expect("its members");
            Some(
                members[0]
                    .iter()
                    .map(|one| one.address().to_owned())
                    .collect(),
            )
        };
        let new = || "new".to_owned();
        declare_first(&config, |address| address.0.clone());
        assert_eq!(
            replica_reported(&config, 1, (0, machine_of(1)), Slot(8)),
            None
        );
        assert!(last().is_some_and(|hosts: Vec<_>| hosts.len() == 3));

        // The store on the new machine is new, and no copy is lost with it.
        assert!(!replica_lost_unsaid(&config, 1, new, true));
        assert_eq!(replica_reported(&config, 1, (1, new), Slot(3)), None);
        lose_replica(&config, 1, "new");
        assert_eq!(last(), None);
        assert_eq!(
            replica_reported(&config, 1, (1, new), Slot(8)),
            Some(CopyNow::Moved)
        );
        assert_eq!(last(), Some(names(&["replica-0", "new", "replica-2"])));
        // The former one did not read yet that the replica moved, and reports again.
        let old = || replica_reported(&config, 1, (0, machine_of(1)), Slot(8));
        assert_eq!(old(), None);
        assert_eq!(last(), None);
        // The former store goes, and takes no copy with it.
        lose_replica(&config, 1, "replica-1");
        assert_eq!(last(), None);
        lose_replica(&config, 1, "new");
        assert_eq!(last(), Some(names(&["replica-0", "replica-2"])));
    }

    /// A tier of five replicas under five nodes tolerates two losses. With
    /// two replicas away it keeps the three others, and one that comes back
    /// does not bring the other one back.
    #[test]
    fn a_tier_with_two_lost_replicas_keeps_all_the_others() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let nodes = [1, 2, 3, 4, 5].map(|n| (NodeId(n), Address(format!("machine-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_replicas((0..5).map(|r| Address(format!("replica-{r}"))));
        declare_first(&config, |address| address.0.clone());
        for index in 0..5 {
            assert_eq!(
                replica_reported(&config, index, (0, machine_of(index)), Slot(4)),
                None
            );
        }
        lose_replica(&config, 0, "replica-0");
        lose_replica(&config, 3, "replica-3");
        assert_eq!(
            replica_reported(&config, 3, (0, machine_of(3)), Slot(4)),
            Some(CopyNow::Again)
        );
        let calls: Vec<(Keep, Vec<String>)> = calls
            .take()
            .into_iter()
            .filter(|call: &shard::Declaration| call.name == "journal 1 replicas")
            .map(|call| {
                let hosts = call.sets.expect("its members")[0]
                    .iter()
                    .map(|replica| replica.address().to_owned())
                    .collect();
                (call.keep.expect("its rule"), hosts)
            })
            .collect();
        let of = |indexes: &[u32]| -> (Keep, Vec<String>) {
            let hosts = indexes.iter().map(|r| format!("replica-{r}")).collect();
            (Keep::AtLeast(3), hosts)
        };
        assert_eq!(
            calls,
            vec![
                of(&[0, 1, 2, 3, 4]),
                of(&[1, 2, 3, 4]),
                of(&[1, 2, 4]),
                of(&[1, 2, 3, 4]),
            ]
        );
    }

    /// Node 2 lost its store, and node 9 runs on its machine. Node 9 then
    /// registers the first configuration, which names node 2: the shard
    /// keeps the same majority, and counts no copy on that machine.
    #[test]
    fn a_registration_counts_no_copy_of_a_member_whose_store_is_lost() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let first = [1, 2, 3].map(NodeId);
        let ids = first.map(|id| (id, Address(format!("machine-{}", id.0))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), ids, matchmakers);
        let mut book = AddressBook::new(&config);
        book.admit(NodeId(9), Address("machine-2".to_owned()));
        let host = |address: &Address| address.0.clone();
        let declare = |node: u64, book: &AddressBook| {
            let at = (ballot(1, node), None);
            assert!(declare_registration(
                &config,
                book,
                NodeId(node),
                at,
                &first,
                &host
            ));
            let calls = std::mem::take(&mut *calls.borrow_mut());
            let name = registration(JournalId(1), NodeId(node), &first);
            let mut calls = calls.into_iter();
            let call = calls.rfind(|call: &shard::Declaration| call.name == name);
            let (keep, mut sets) = shape(&call.expect("the call of the shard"));
            (keep, sets.remove(0))
        };

        let every = names(&["machine-1", "machine-2", "machine-3"]);
        assert_eq!(declare(1, &book), (Some(Keep::AtLeast(2)), every));
        lose_node(&config, NodeId(2), host);
        let left = names(&["machine-1", "machine-3"]);
        assert_eq!(declare(9, &book), (Some(Keep::AtLeast(2)), left));
        // With fewer members left than a majority, each one must stay.
        lose_node(&config, NodeId(3), host);
        let last = names(&["machine-1"]);
        assert_eq!(declare(1026, &book), (Some(Keep::AtLeast(2)), last));
        assert_eq!(Keep::AtLeast(2).needs(1), 1);
    }

    /// Matchmaker 0 lost its store, and matchmaker 1024 runs on its
    /// machine. Each shard that names matchmaker 0 is declared again with no copy
    /// on that machine; one that names matchmaker 1024 counts it; and the
    /// pool counts matchmaker 1024, not matchmaker 0.
    #[test]
    fn a_matchmaker_shard_counts_a_joined_matchmaker_and_no_lost_one() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let take = || -> BTreeMap<String, (Option<Keep>, Vec<Vec<String>>)> {
            let calls = calls.take();
            let named = calls.iter().map(|call| (call.name.clone(), shape(call)));
            named.collect()
        };
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers);
        let journal = JournalId(1);
        let host = |address: &Address| address.0.clone();
        let ids =
            |ids: &[u64]| -> Vec<MatchmakerId> { ids.iter().map(|&id| MatchmakerId(id)).collect() };
        let on_first = Address("mm-0".to_owned());
        join_matchmaker(&config, MatchmakerId(0), on_first.clone(), host);
        assert!(take().is_empty(), "no controller declared the pool");
        declare_first(&config, host);
        // An owner books the first set: the faults may take one member, and
        // no holder of its bootstrap.
        let by = Address::from("controller");
        let first = MatchmakerGeneration(0);
        let booked = target(&[0, 1, 2], 1, 2, &[0, 1]);
        assert!(book_owner(&config, &by, first, booked, true, &host));
        take();

        lose_matchmaker(&config, MatchmakerId(0));
        let left = names(&["mm-1", "mm-2"]);
        let two = Some(Keep::AtLeast(2));
        let pool = matchmaker_pool(journal);
        let changed = [
            (matchmaker_sets(journal) + "0", (two, vec![left.clone()])),
            (pool.clone(), (Some(Keep::AtLeast(3)), vec![left.clone()])),
            (
                matchmaker_owner_booking(journal, &by, first),
                (two, vec![left.clone()]),
            ),
            (
                matchmaker_owner_holders(journal, &by, first),
                (two, vec![names(&["mm-1"])]),
            ),
        ];
        assert_eq!(take(), BTreeMap::from(changed));

        let only_pool = |hosts: &[String]| {
            let shape = (Some(Keep::AtLeast(3)), vec![hosts.to_vec()]);
            assert_eq!(take(), BTreeMap::from([(pool.clone(), shape)]));
        };
        let joined = names(&["mm-1", "mm-2", "mm-0"]);
        join_matchmaker(&config, MatchmakerId(1024), on_first.clone(), host);
        only_pool(&joined);
        let next = MatchmakerSet::new(MatchmakerGeneration(1), ids(&[1, 2, 1024]));
        declare_matchmakers(&config, &next, next.members(), &host);
        let (_, sets) = take()
            .remove(&(matchmaker_sets(journal) + "1"))
            .expect("the set");
        assert_eq!(sets, std::slice::from_ref(&joined));

        // A joined matchmaker that loses its store leaves the shards too, and
        // the next one on its machine joins the pool.
        lose_matchmaker(&config, MatchmakerId(1024));
        let mut lost = take();
        assert_eq!(lost.len(), 2, "the pool and the later set");
        assert_eq!(lost.remove(&pool).expect("the pool").1, [left]);
        join_matchmaker(&config, MatchmakerId(2048), on_first.clone(), host);
        only_pool(&joined);
        // It starts again.
        join_matchmaker(&config, MatchmakerId(2048), on_first, host);
        assert!(take().is_empty(), "the pool is the same");
    }

    /// Node 2 lost its store. A booking of a target that names it counts no
    /// copy on its machine, and the members left keep as many copies as the
    /// whole target needs.
    #[test]
    fn a_booking_counts_no_copy_of_a_member_whose_store_is_lost() {
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Whole(std::rc::Rc::clone(&calls))));
        let first = [1, 2, 3].map(NodeId);
        let ids = [1, 2, 3, 4].map(|id| (NodeId(id), Address(format!("machine-{id}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), ids, matchmakers).with_members(first);
        let book = AddressBook::new(&config);
        let host = |address: &Address| address.0.clone();
        let by = Address("controller-100".to_owned());
        let target = [NodeId(2), NodeId(3), NodeId(4)];
        lose_node(&config, NodeId(2), host);
        let on = placed(&book, &target, &host);
        let left = names(&["machine-3", "machine-4"]);

        let mut booked = Bookings::default();
        booked.read(ballot(1, 1));
        calls.borrow_mut().clear();
        assert!(booked.book(&config, &by, ballot(1, 1), &target, &on, &on));
        let mut calls = calls.borrow_mut();
        let at = calls
            .iter()
            .position(|call| call.name.starts_with("journal 1 booking"))
            .expect("the booking is declared");
        let call = calls.swap_remove(at);
        assert_eq!(shape(&call), (Some(Keep::AtLeast(2)), vec![left]));
    }

    #[test]
    fn every_matchmaker_shard_repairs_nothing_and_every_node_shard_repairs() {
        let declared = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let _clear = ClearSink::install(Box::new(Repairs(std::rc::Rc::clone(&declared))));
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
        declare_move(&config, &first, &next, next.members(), &host);
        // The owner booking and its holders.
        let booked = target(&[1, 2, 3], 1, 2, &[1, 2]);
        assert!(book_owner(
            &config,
            &by,
            MatchmakerGeneration(0),
            booked,
            true,
            &host
        ));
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
        let on = placed(&AddressBook::new(&config), &[NodeId(1), NodeId(2)], &host);
        assert!(booked.book(
            &config,
            &by,
            ballot(1, 1),
            &[NodeId(1), NodeId(2)],
            &on,
            &on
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
                assert_ne!(*repairs, Some(false), "{name} repairs as a node store does");
            }
        }
        assert!(
            declared.iter().any(|(name, _)| !matchmaker(name)),
            "a node shard is declared"
        );
    }
}
