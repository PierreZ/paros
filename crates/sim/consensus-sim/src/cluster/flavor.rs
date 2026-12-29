//! What a walk deploys: the Paxos flavor of a seed, and the bug planted in
//! the driver for a control run.

use paros_consensus::Limits;
use paros_consensus::membership::QuorumSystem;

use super::{Action, reach};

/// The limits of a flavor. A learner reports seldom, as in a real cell.
const LIMITS: Limits = Limits {
    report_beats: 3,
    ..Limits::DEFAULT
};

/// The clients that write the journal of a walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Clients {
    /// One writer, and a client that claims the journal and never releases
    /// it.
    OneWriter,
    /// Many writers, that claim and release the journal as they go
    /// (`cluster/writers.rs`).
    ManyWriters,
}

/// One deployment of `ColocatedNode`s, and the moves a walk may make on it.
///
/// Every flavor shares the same model ([`Cluster`](super::Cluster)); a flavor
/// only says what the cluster holds and which moves are on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Flavor {
    /// The name a failure prints.
    pub name: &'static str,
    /// How many acceptors, `NodeId(0)..NodeId(n)`.
    pub acceptors: u64,
    /// The quorum system of the static configuration.
    pub quorum: QuorumSystem,
    /// Proxy leaders (Compartmentalized Paxos §3.1).
    pub proxies: u64,
    /// Replicas that learn and serve reads but never vote (§3.3).
    pub replicas: u64,
    /// Unbatchers that the result batches take in turn (§4.2). The walk
    /// has none of its own: the driver scatters each batch, and checks the
    /// unbatcher it names.
    pub unbatchers: u64,
    /// The optional moves that are on (see [`Flavor::allows`]). The clock,
    /// the writes, the claims and the step-down are always on.
    pub options: &'static [Action],
    /// Matchmakers (Matchmaker Paxos). Zero is plain Multi-Paxos.
    pub matchmakers: u64,
    /// Nodes in the pool outside the bootstrap configuration, that a
    /// reconfiguration may name.
    pub spares: u64,
    /// How many of the spares (the last ones) join the pool late: no other
    /// node boots knowing them, and [`Action::Admit`] admits them one node
    /// at a time (`ColocatedNode::extend_pool`). Until then, a
    /// configuration that names one is outside that node's pool.
    pub late: u64,
    /// The steer of the walk toward one rare protocol event (see
    /// [`Steer`]).
    pub steer: Steer,
    /// Matchmakers in the matchmaker pool outside the bootstrap set, that a
    /// handover ([`Action::Handover`]) may name.
    pub matchmaker_spares: u64,
    /// How many of the matchmaker spares (the last ones) join the
    /// matchmaker pool late: no node boots knowing them, [`Action::Admit`]
    /// admits them at node 0 only, and every node admits them when the
    /// settle rounds start (`ColocatedNode::extend_matchmaker_pool`). Until then, a handover
    /// that names one leaves that node with a successor set it cannot
    /// learn, and a GC refusal that names that set counts for nothing.
    pub late_matchmakers: u64,
    /// A crash of a matchmaker of the bootstrap set may wipe its disk, once
    /// a walk and only while no handover activated a later generation: one
    /// lost store in a set of three, the most a set survives. The wiped
    /// matchmaker boots inactive (its store has no format marker) and waits
    /// for a handover to bring it back.
    pub matchmaker_wipes: bool,
    /// A crash of a replica of the tier may wipe its disk while the faults
    /// are on, once each replica wiped before holds the log again. The
    /// replica is seated again, empty, under its id (`cluster/seats.rs`). Half
    /// the time its place moves instead, and the old store stays beside the new
    /// one (`cluster/former.rs`).
    pub replica_wipes: bool,
    /// Who writes the journal.
    pub clients: Clients,
    /// The page sizes of every party.
    /// [`Limits::DEFAULT`] runs each page at its ceiling;
    /// [`paged`](Flavor::paged) makes every page as small as it can be.
    pub limits: Limits,
    /// The `f` that the operator names in each configuration, or `None` for
    /// what the quorum system tolerates at that size.
    pub failures: Option<usize>,
    /// The bug planted in the driver, for a control run.
    pub mutant: Option<Mutant>,
    /// Two journal controllers run at each tick, and a member of the
    /// configuration in force, or its `f` members, stops for good
    /// when the faults stop
    /// (`cluster/control.rs`).
    pub controllers: bool,
    /// The sites that the walk of this flavor must reach, beside the ones
    /// every flavor reaches (`tests/flavors.rs`).
    pub reach: &'static [&'static str],
    /// The seeds of the walk of this flavor in `tests/flavors.rs`.
    pub seeds: u64,
    /// The chaos steps of each seed of the walk of this flavor in
    /// `tests/flavors.rs`.
    pub chaos_steps: u64,
    /// How many messages one deliver step of the chaos takes: the speed of
    /// the network against the clocks.
    pub deliveries: u32,
}

/// The steer of a walk: the one rare protocol event that the walk moves
/// toward, which a plain walk of 150 steps seldom reaches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Steer {
    /// No steer: the walk picks its moves at random.
    None,
    /// Steer the walk toward a reader whose pool lags (#1228 (stale read by
    /// a lagging reader)) until the settle rounds: only node 0 admits the
    /// late nodes; a leader moves onto a late node once, away from the
    /// members whose pools lag, and stays; a read goes to a lagging node,
    /// first one that promised above its belief; the lagging nodes campaign
    /// seldom and node 2 not at all; messages between the nodes that moved
    /// and the lagging ones are lost ([`Cluster`](super::Cluster)'s
    /// `lost_to_a_lagging_pool`). The pools catch up when the settle rounds
    /// start.
    LaggingReader,
    /// Steered toward compactions: a client claims the journal before it
    /// writes, when the journal has no leader uuid, a client often
    /// truncates after a write, and the first leader that compacted steps
    /// down once, so that a campaign meets the floors. In half of the walks
    /// one node hears no decision until that leader compacted, so it jumps to
    /// the trim point of a peer. A compaction needs a claim, accepted writes
    /// and an applied truncation, which a plain walk of 150 steps seldom
    /// gathers.
    Compacting,
    /// Steered toward retirements: half the client moves are operator
    /// moves (a reconfiguration or a retirement). A retirement
    /// needs a reconfiguration, a GC floor that a matchmaker quorum acked,
    /// a check by every matchmaker and a second retire move, which a plain
    /// walk of 150 steps seldom gathers. Half the operator's
    /// reconfigurations before the settle rounds hold one node back: it
    /// hears nothing until the operator retires a node, then campaigns at
    /// once with the configuration it stores (`Cluster::hold_back`).
    Retiring,
    /// Steered toward retirements of nodes whose log the new members lack:
    /// the operator moves as in a [`Steer::Retiring`] walk, and the network
    /// loses every `Commit`, catch-up page and trim jump to a spare, until
    /// some time after a reconfiguration named it, or until the operator
    /// retires a node (`Cluster::slow_learners`). The nodes that join vote
    /// and hear the floor point of the old learners, and hold none of the
    /// slots below it. A slow learner's beats also queue, as behind a slow
    /// disk, and reach it several in one batch (`Cluster::queues_a_beat`).
    SlowLearners,
    /// Steered toward a deposed leader that beats on while a later
    /// configuration collects the old one and chooses slots
    /// (`cluster/old_leader.rs`). The operator moves as in a
    /// [`Steer::Retiring`] walk.
    OldLeader,
    /// Steered toward a leader that is behind its replica tier: the network
    /// loses every `Commit`, catch-up page and trim jump to each member but
    /// node 0, until the settle rounds, and node 0 stops for good there. No
    /// client writes after the chaos, so the acceptor floor passes the whole
    /// log first. Then only the replicas hold the slots that a new leader
    /// misses, and no vote or open round tells it about them.
    BehindReplicas,
    /// Steered toward a replica that reports past the others of its tier,
    /// loses its disk and is seated again, empty, under its id
    /// (`cluster/seats.rs`).
    SeatedAgain,
    /// Steered toward reconfigurations: a quarter of the client moves are
    /// reconfigurations. A proxy's `Commit` under a configuration that a
    /// reconfiguration selected needs a reconfiguration that a matchmaker
    /// quorum registered, a leadership of the new configuration that
    /// settles, and a round it delegates, which a plain walk of 150 steps
    /// seldom gathers. Half of the reconfigurations first
    /// reboot a member that holds a vote above its chosen prefix, so the
    /// new round's Phase 1 meets a restarted voter (`Cluster::reboot_a_voter`).
    Reconfiguring,
    /// Steered toward a retirement check that a handover leaves behind
    /// (#1734 (retire check stalls on an inactive matchmaker)): when the
    /// operator asks a check, half the time one member of the matchmaker set
    /// that the node believes stops, a handover starts, and each handover
    /// draws its target without it. It stays down until the node believes a
    /// set without it, or until the settle rounds. The check's probe closes on the
    /// two members that run, a handover moves the set past the one that is
    /// down, and only the rest of the pool can name the new set to the
    /// check. A lost matchmaker that a handover replaces is the case the
    /// check's contract names. The operator comes back for the node it
    /// asked a check for, as a [`Steer::Retiring`] one does, so a check that
    /// ends is followed by the retirement. The walk also moves the journal
    /// onto a spare whose record a handover dropped (`cluster/dropped.rs`).
    HeldCheck,
    /// Steered toward the proxy rounds that stall: the network loses the
    /// `Accepted`s of half the slots bound for a proxy during the chaos
    /// ([`Cluster`](super::Cluster)'s `proxy_answers`). The leader heals
    /// each stalled slot by a new round, and the proxies hold the pending
    /// rounds of old ballots until a later ballot or a watermark forgets
    /// them. A proxy round otherwise ends within a few beats by its
    /// `Commit`, so a watermark seldom meets a pending round. The network
    /// also loses each `Commit` and catch-up page to a node that does not
    /// lead, and a quarter of the client writes are campaigns of another node
    /// instead, so a new leader starts below the watermark of its proxies.
    StalledProxyRounds,
    /// Steered toward a handover of the set in force to itself
    /// (`301b57d:specs/tla/handover-heal/`, the control `noself`): at each handover
    /// that an owner starts in the chaos, the network loses every bootstrap
    /// to one member of the target that holds none; the owner crashes once
    /// every other member serves the chosen set, and until the chaos ends
    /// the network loses every bootstrap of that set to the member, from
    /// any owner. In the other walks with handovers half the handovers
    /// starve a member later, at the first write.
    StarvedMember,
    /// Steered toward an owner that crashes at the choice after it starved
    /// a member: every handover that reaches its decree in the chaos starves
    /// a member that lacks the bootstrap from there on (the other walks with
    /// handovers starve one handover in two). The owner then crashes at the
    /// choice, before its `Publishing` hands that member the bootstrap.
    StarvedAtDecree,
    /// Steered toward a wipe of a matchmaker of a later generation: a crash
    /// of a matchmaker at generation 0 does not take the last spare, so a
    /// set that a handover brought in can still lose a disk. The other
    /// walks with wipes spend their spares as the crashes come.
    LaterWipe,
    /// Steered toward a leader that reboots in the move a controller
    /// ordered: before the settle rounds, half the orders that start a move
    /// reboot the leader at once, so it boots with the order as its stored
    /// configuration and campaigns with it. The crash keeps what an fsync
    /// covered, and the node boots again at once. Half those orders go to a
    /// member of the new configuration that does not lead too, as an owner may
    /// order any node of the pool: it campaigns with the order, or reboots on
    /// it first.
    OrderedRestart,
    /// Steered toward a node that promised a campaign that never wins
    /// (`cluster/cut_off.rs`): in the settle rounds a member campaigns and
    /// is cut off from every party but the readers, and every other reader
    /// still gets its answers. Then the cut heals.
    CutOffNode,
    /// Steered toward a member that is silent for a time, as one that is down
    /// (`cluster/silent.rs`): in the settle rounds the network loses every
    /// message to it and from it, and every other reader still gets its answers
    /// without delay. Then the cut heals, and the row of the member serves reads
    /// again.
    SilentNode,
    /// Steered toward a leader that its own reconfiguration removes under a
    /// steady load (`cluster/removed.rs`): in the settle rounds the leader
    /// moves the journal to a configuration without itself, and a client
    /// writes at it before every tick until it leads no more. In most walks
    /// the network loses the votes for its last rounds.
    RemovedLeader,
    /// Steered toward a proxy leader that stays down or slow after the
    /// faults, while a client keeps writing (`cluster/steady.rs`).
    LostProxy,
    /// Steered toward a member of a grid that stays down or slow after the
    /// faults, while a client keeps writing (`cluster/lost_member.rs`).
    LostMember,
    /// Data moves on some links at some ticks while the faults are on, as large
    /// values on slow links do: the clocks of a node stand still while the
    /// peers that it waits for send (`cluster/slow_links.rs`).
    SlowLinks,
}

/// The seeds of a flavor's walk in `tests/flavors.rs`: a seed takes a few
/// milliseconds in a debug build.
pub const SEEDS: u64 = 60;

/// The chaos steps of a seed of a flavor's walk in `tests/flavors.rs`:
/// moonpool-walk's own default.
pub const CHAOS_STEPS: u64 = 600;

/// Calls `$m!` with the constructor of every flavor of the cluster, in the
/// order the tests walk them: the one list of flavors. `tests/flavors.rs`
/// makes one test of each, and [`Flavor::all`] builds them.
#[macro_export]
macro_rules! for_each_flavor {
    ($m:ident) => {
        $m! {
            multi_paxos,
            grid,
            proxies,
            lost_proxy,
            slow_links,
            lost_member,
            lost_member_direct,
            compartments,
            many_writers,
            seated_again,
            seated_again_moved,
            compaction,
            compartments_compacting,
            disk_faults,
            disk_faults_three,
            disk_faults_proxies,
            matchmakers,
            reconfigured_compartments,
            reconfiguring,
            retirement,
            retiring,
            slow_learners,
            old_leader,
            behind_replicas,
            lagging_reads,
            cut_off_reads,
            cut_off_grid_reads,
            silent_grid_reads,
            removed_leader,
            lagging_grid_reads,
            handover,
            later_wipe,
            owner_heal,
            retiring_handover,
            healing,
            healing_grid,
            healing_grid_handover,
        }
    };
}

impl Flavor {
    /// The `f` of a configuration of `members` nodes in this walk: what the
    /// operator names, or what the size tolerates. The oracles count holders
    /// with it, and do not ask the core.
    pub(super) fn failures_of(&self, members: usize) -> usize {
        self.failures
            .unwrap_or_else(|| self.quorum.tolerated_failures(members))
    }

    /// Every flavor of the cluster ([`for_each_flavor`]).
    #[must_use]
    pub fn all() -> Vec<Self> {
        macro_rules! build {
            ($($flavor:ident),* $(,)?) => {
                vec![$(Self::$flavor()),*]
            };
        }
        for_each_flavor!(build)
    }

    /// Plain Multi-Paxos: three acceptors, a majority, nothing else.
    #[must_use]
    pub fn multi_paxos() -> Self {
        Self {
            name: "multi-paxos",
            acceptors: 3,
            quorum: QuorumSystem::Majority,
            proxies: 0,
            replicas: 0,
            unbatchers: 0,
            options: &[],
            matchmakers: 0,
            spares: 0,
            late: 0,
            steer: Steer::None,
            matchmaker_spares: 0,
            late_matchmakers: 0,
            matchmaker_wipes: false,
            replica_wipes: false,
            clients: Clients::OneWriter,
            limits: LIMITS,
            failures: None,
            mutant: None,
            controllers: false,
            reach: &[reach::LOST_UNSYNCED, reach::TORN_LEARN],
            seeds: SEEDS,
            chaos_steps: CHAOS_STEPS,
            deliveries: 3,
        }
    }

    /// The grid of Compartmentalized Paxos with every Phase 2 colocated: two
    /// rows, three columns, a whole column decides. A column with a node
    /// down holds its rounds until the leader opens a new round, which moves
    /// each slot to another column (`node/recover.rs`), and the leader skips
    /// that column (`node/columns.rs`).
    #[must_use]
    pub fn grid() -> Self {
        Self {
            name: "grid",
            acceptors: 6,
            quorum: QuorumSystem::grid(2, 3),
            reach: &[
                reach::NAMED_COLUMN,
                reach::RECOVER_ROUND,
                reach::LOST_UNSYNCED,
            ],
            ..Self::multi_paxos()
        }
    }

    /// Two proxy leaders over a majority of three. A round whose proxy is
    /// down heals by a new round of the leader, which moves the slot to the
    /// next proxy (`node/recover.rs`).
    #[must_use]
    pub fn proxies() -> Self {
        Self {
            name: "proxy-leaders",
            proxies: 2,
            steer: Steer::StalledProxyRounds,
            // A new leadership that meets a proxy's open rounds comes in
            // about one seed in sixteen at the default length: the crashes
            // of the chaos leave a leader standing only for short stretches.
            // Eight times the chaos gives each seed more of those stretches
            // (about one seed in five).
            chaos_steps: 8 * CHAOS_STEPS,
            reach: &[
                reach::PROXY_COMMIT,
                reach::RECOVER_ROUND,
                reach::PROXY_CRASH,
                reach::PROXY_DUPLICATE,
                reach::PROXY_IGNORED,
                reach::PROXY_FORGOTTEN,
                reach::LOST_UNSYNCED,
            ],
            ..Self::multi_paxos()
        }
    }

    /// Three proxy leaders over a majority of three, and one of them stays
    /// down, slow or cut from the acceptors after the faults while a client
    /// keeps writing
    /// ([`Steer::LostProxy`]).
    #[must_use]
    pub fn lost_proxy() -> Self {
        Self {
            name: "lost-proxy",
            proxies: 3,
            steer: Steer::LostProxy,
            reach: &[
                reach::PROXY_COMMIT,
                reach::PROXY_SERVES_AGAIN,
                reach::PROXY_TOO_SLOW,
                reach::PROXY_CUT,
                reach::PROXY_FIRST,
            ],
            ..Self::multi_paxos()
        }
    }

    /// Two proxy leaders over a majority of three, on links that carry large
    /// values for many ticks while the faults are on
    /// ([`Steer::SlowLinks`]).
    #[must_use]
    pub fn slow_links() -> Self {
        Self {
            name: "slow-links",
            proxies: 2,
            steer: Steer::SlowLinks,
            reach: &[
                reach::PROXY_COMMIT,
                reach::CLOCKS_STOOD,
                reach::CLOCKS_PASSED,
            ],
            ..Self::multi_paxos()
        }
    }

    /// A `2 × 2` grid with three proxy leaders, and one member stays down,
    /// slow or cut from the proxy leaders after the faults while a client keeps writing
    /// ([`Steer::LostMember`]).
    #[must_use]
    pub fn lost_member() -> Self {
        Self {
            name: "lost-member",
            acceptors: 4,
            quorum: QuorumSystem::grid(2, 2),
            proxies: 3,
            steer: Steer::LostMember,
            reach: &[
                reach::PROXY_COMMIT,
                reach::MEMBER_DOWN,
                reach::MEMBER_DOWN_AND_SLOW,
                reach::MEMBER_TOO_SLOW,
                reach::MEMBER_CUT,
                reach::COLUMN_SERVES_AGAIN,
            ],
            ..Self::multi_paxos()
        }
    }

    /// [`Self::lost_member`] with no proxy leader: the leader reaches the
    /// acceptors itself, and skips in every round.
    #[must_use]
    pub fn lost_member_direct() -> Self {
        Self {
            name: "lost-member-direct",
            proxies: 0,
            reach: &[
                reach::MEMBER_DOWN,
                reach::MEMBER_DOWN_AND_SLOW,
                reach::MEMBER_TOO_SLOW,
                reach::COLUMN_SERVES_AGAIN,
            ],
            ..Self::lost_member()
        }
    }

    /// Every part at once: a `2 × 2` grid of full columns, two proxy
    /// leaders, two replicas that learn the log and serve leaderless reads,
    /// reads and truncation.
    #[must_use]
    pub fn compartments() -> Self {
        Self {
            name: "compartments",
            acceptors: 4,
            quorum: QuorumSystem::grid(2, 2),
            proxies: 2,
            replicas: 2,
            unbatchers: 2,
            options: &[Action::Read, Action::Truncate],
            reach: &[
                reach::PROXY_COMMIT,
                reach::NAMED_COLUMN,
                reach::REPLICA_APPLIED,
                reach::REPLICA_REPLIED,
                reach::LATER_UNBATCHER,
                reach::REPLICA_READ,
                reach::NODE_READ,
                reach::COMPACTED,
                reach::TRUNCATE_MOVED,
                reach::LOST_UNSYNCED,
                reach::REPLICA_LOST_UNSYNCED,
                reach::REPLICA_TORN,
            ],
            ..Self::multi_paxos()
        }
    }

    /// Many writers on one journal (`301b57d:specs/tla/many-writers/`),
    /// over every compartment: three writers, each with one request in
    /// flight, write and truncate at once while nobody leads. One of them
    /// claims the journal at times, writes alone, and releases it. Each
    /// sends a request again to any leader at its move and at its timeout,
    /// and a copy of an answered request may reach a leader late. The client
    /// table runs each request once, also across a claim and a release;
    /// every writer gets each answer once the faults stop
    /// ([`WRITER_ANSWERED`](crate::cluster::WRITER_ANSWERED)).
    #[must_use]
    pub fn many_writers() -> Self {
        Self {
            name: "many-writers",
            clients: Clients::ManyWriters,
            options: &[Action::Read],
            reach: &[
                reach::PROXY_COMMIT,
                reach::NAMED_COLUMN,
                reach::REPLICA_APPLIED,
                reach::REPLICA_REPLIED,
                reach::LATER_UNBATCHER,
                reach::REPLICA_READ,
                reach::NODE_READ,
                reach::TRUNCATE_MOVED,
                reach::REPLICA_LOST_UNSYNCED,
                reach::MULTI_TWO_WRITERS,
                reach::MULTI_RESENT_ELSEWHERE,
                reach::MULTI_ANSWERED_AFTER_RESEND,
                reach::MULTI_COPY_ANSWERED,
                reach::REPLICA_REPLIED_COPY,
                reach::MULTI_CUT_OTHER,
                reach::SET_LEADER,
                reach::MULTI_SHUT_OUT,
                reach::MULTI_LATE_WRITE_REFUSED,
                reach::MULTI_RELEASED,
                reach::MULTI_CLAIMED_AGAIN,
                reach::MULTI_FOUND_AFTER_RELEASE,
                reach::MULTI_OLD_CLAIM_STOPPED,
                reach::COMPACTED,
                reach::LOST_UNSYNCED,
            ],
            ..Self::compartments()
        }
    }

    /// Multi-Paxos on five acceptors with truncation, steered toward
    /// compactions ([`Steer::Compacting`]): the walk of `truncation/`'s
    /// trace spec.
    #[must_use]
    pub fn compaction() -> Self {
        Self {
            name: "compaction",
            acceptors: 5,
            options: &[Action::Truncate],
            steer: Steer::Compacting,
            reach: &[
                reach::COMPACTED,
                reach::TRIM_JUMP,
                reach::TRUNCATE_MOVED,
                reach::RETRY,
                reach::LOST_UNSYNCED,
                reach::TORN_LEARN,
            ],
            ..Self::multi_paxos()
        }
    }

    /// A replica that loses its disk is seated again, empty, under its id
    /// ([`Steer::SeatedAgain`]), again and again. Three replicas on three
    /// acceptors: the floor point needs two of them, so it goes on while
    /// one is lost.
    #[must_use]
    pub fn seated_again() -> Self {
        Self {
            name: "seated-again",
            acceptors: 3,
            quorum: QuorumSystem::Majority,
            proxies: 0,
            replicas: 3,
            replica_wipes: true,
            steer: Steer::SeatedAgain,
            // The reads would fill the network, and it then loses the reports.
            options: &[Action::Truncate],
            // A loss, its heal and the next one take longer than the default
            // chaos.
            chaos_steps: 4 * CHAOS_STEPS,
            deliveries: 12,
            seeds: SEEDS / 2,
            reach: &[
                reach::REPLICA_APPLIED,
                reach::REPLICA_WIPED,
                reach::REPLICA_MOVED,
                reach::FORMER_GONE,
                reach::SEATED_REPORTS_LESS,
                reach::SEATED_UNHEARD,
                reach::TORN_VOTE,
                reach::TORN_LEARN,
                reach::TORN_SEAL,
                reach::REPLICA_TORN,
            ],
            ..Self::compartments()
        }
    }

    /// A replica seated again ([`Flavor::seated_again`]) while the operator
    /// moves the members: GC waits for the floor point of the tier, and a
    /// lost store does not count in it.
    #[must_use]
    pub fn seated_again_moved() -> Self {
        Self {
            name: "seated-again-moved",
            acceptors: 3,
            quorum: QuorumSystem::Majority,
            spares: 2,
            late: 0,
            options: &[Action::Truncate, Action::Reconfigure],
            replicas: 3,
            proxies: 0,
            replica_wipes: true,
            steer: Steer::SeatedAgain,
            chaos_steps: 4 * CHAOS_STEPS,
            deliveries: 12,
            seeds: SEEDS / 2,
            reach: &[
                reach::RECONFIGURED,
                reach::GC_ACKED,
                reach::REPLICA_WIPED,
                reach::REPLICA_MOVED,
                reach::FORMER_GONE,
                reach::SEATED_REPORTS_LESS,
                reach::SEATED_UNHEARD,
                reach::GC_PAST_A_LOSS,
                reach::TORN_VOTE,
                reach::TORN_LEARN,
                reach::REPLICA_TORN,
            ],
            ..Self::reconfigured_compartments()
        }
    }

    /// Every compartment, steered toward compactions
    /// ([`Steer::Compacting`]): the walk of the read replica's trace spec
    /// (`compartments/`), whose replicas then move their floors.
    #[must_use]
    pub fn compartments_compacting() -> Self {
        Self {
            name: "compartments-compaction",
            steer: Steer::Compacting,
            reach: &[
                reach::COMPACTED,
                reach::REPLICA_APPLIED,
                reach::REPLICA_READ,
            ],
            ..Self::compartments()
        }
    }

    /// Disk faults over Multi-Paxos on five acceptors with truncation: a
    /// disk loses the value of a record and keeps its identity (CTRL's
    /// faulty entry), and a scrub may find the damage while the node runs.
    /// A promise page holds two entries, so one page can mix a readable
    /// record with a faulty one and still carry a continuation.
    #[must_use]
    pub fn disk_faults() -> Self {
        Self {
            name: "disk-faults",
            acceptors: 5,
            options: &[Action::Truncate, Action::Rot],
            limits: Limits {
                promise_page: 2,
                ..LIMITS
            },
            reach: &[
                reach::ROT_CHOSEN,
                reach::ROT_LEARNED,
                reach::SCRUBBED,
                reach::COMPACTED,
                reach::LOST_UNSYNCED,
                reach::TORN_LEARN,
            ],
            ..Self::multi_paxos()
        }
    }

    /// Disk faults on three acceptors: a promise quorum holds one peer
    /// beside the candidate, so one faulty copy can leave a chosen slot
    /// undecidable, and the leader's repair probe blocks on it. With
    /// truncation, the slot can sit below a peer's trim point, and the
    /// peer's `TrimmedTo` resolves the probe.
    #[must_use]
    pub fn disk_faults_three() -> Self {
        Self {
            name: "disk-faults-3",
            acceptors: 3,
            reach: &[
                reach::ROT_CHOSEN,
                reach::ROT_SPLIT_FLOOR,
                reach::SCRUBBED,
                reach::COMPACTED,
                reach::TORN_LEARN,
            ],
            ..Self::disk_faults()
        }
    }

    /// Disk faults on three acceptors with two proxy leaders. A leader whose
    /// own copy of a chosen slot rotted repairs it inside its own chosen
    /// prefix, and that round runs colocated: a proxy that holds the
    /// leader's watermark would ignore it.
    #[must_use]
    pub fn disk_faults_proxies() -> Self {
        Self {
            name: "disk-faults-proxies",
            proxies: 2,
            reach: &[
                reach::ROT_CHOSEN,
                reach::ROT_SPLIT_FLOOR,
                reach::SCRUBBED,
                reach::COMPACTED,
                reach::TORN_LEARN,
            ],
            ..Self::disk_faults_three()
        }
    }

    /// Matchmaker Paxos: three matchmakers, three acceptors and two
    /// spares, and online reconfiguration over the pool of five.
    #[must_use]
    pub fn matchmakers() -> Self {
        Self {
            name: "matchmakers",
            matchmakers: 3,
            spares: 2,
            options: &[Action::Reconfigure],
            reach: &[
                reach::RECONFIGURED,
                reach::CHOSEN_RECONFIGURED,
                reach::GC_ACKED,
            ],
            ..Self::multi_paxos()
        }
    }

    /// Matchmakers and reconfiguration with every compartment: a grid,
    /// proxies, replicas, reads and truncation. The last spare
    /// joins the pool late, and each node and each replica admits it on its
    /// own ([`Action::Admit`]).
    #[must_use]
    pub fn reconfigured_compartments() -> Self {
        Self {
            name: "reconfigured-compartments",
            matchmakers: 3,
            spares: 4,
            late: 1,
            options: &[
                Action::Read,
                Action::Truncate,
                Action::Reconfigure,
                Action::Admit,
            ],
            reach: &[
                reach::RECONFIGURED,
                reach::CHOSEN_RECONFIGURED,
                reach::PROXY_COMMIT,
                reach::REPLICA_APPLIED,
                reach::NODE_READ,
                reach::ADMITTED,
                reach::REPLICA_ADMITTED,
            ],
            ..Self::compartments()
        }
    }

    /// Matchmakers and every compartment, steered toward reconfigurations
    /// ([`Steer::Reconfiguring`]): the walk of `matchmaker/`'s grid trace
    /// spec. Every pool holds every node from boot.
    #[must_use]
    pub fn reconfiguring() -> Self {
        Self {
            name: "reconfiguring",
            steer: Steer::Reconfiguring,
            late: 0,
            options: &[Action::Read, Action::Truncate, Action::Reconfigure],
            reach: &[
                reach::RECONFIGURED,
                reach::CHOSEN_RECONFIGURED,
                reach::PROXY_COMMIT,
                reach::VOTER_REBOOTED,
            ],
            ..Self::reconfigured_compartments()
        }
    }

    /// Matchmakers with reconfiguration and retirement: the operator
    /// retires a node the effective GC floor released, and never names a
    /// removed node again. The last spare joins the pool late, so a
    /// configuration can name a node outside a pool.
    #[must_use]
    pub fn retirement() -> Self {
        Self {
            name: "retirement",
            spares: 3,
            late: 1,
            options: &[Action::Reconfigure, Action::Retire, Action::Admit],
            deliveries: 8,
            reach: &[
                reach::RECONFIGURED,
                reach::GC_ACKED,
                reach::RETIRED,
                reach::ADMITTED,
            ],
            ..Self::matchmakers()
        }
    }

    /// Retirement, steered toward retirements
    /// ([`Steer::Retiring`]): the walk of `matchmaker/`'s retirement trace
    /// spec. Half of its operator's reconfigurations that start are
    /// followed by a campaign of a node that has not heard them
    /// (`Cluster::usurp`), and a second controller asks the check of a
    /// node that a reconfiguration of the first names (#1692 (no leader
    /// after a check of a named node)). Half of those reconfigurations
    /// before the settle rounds also hold one node back until the operator
    /// retires a node (`Cluster::hold_back`): its campaign then names the
    /// retired node, and each matchmaker that holds the node retired
    /// refuses it. The two journal controllers of [`Flavor::healing`] run:
    /// in that state (#1692 (no leader after a check of a named node)), a
    /// node takes no configuration from a refusal, and the owner's rule 1b
    /// gives it a configuration that a matchmaker keeps registered
    /// (`paros_controller::Order::Adopt`). Without an owner, nothing heals
    /// that state.
    #[must_use]
    pub fn retiring() -> Self {
        Self {
            name: "retiring",
            steer: Steer::Retiring,
            controllers: true,
            reach: &[
                reach::RECONFIGURED,
                reach::GC_ACKED,
                reach::RETIRED,
                reach::SECOND_CONTROLLER,
                reach::CONTROL_ADOPTED,
            ],
            ..Self::retirement()
        }
    }

    /// Retirement while the nodes that join learn slowly
    /// ([`Steer::SlowLearners`]): the votes below an acceptor floor are gone,
    /// so an old member may retire only when `f + 1` learners of the new
    /// configuration hold the slots there
    /// ([`GC_HELD`](crate::oracle::ledger::GC_HELD)).
    #[must_use]
    pub fn slow_learners() -> Self {
        Self {
            name: "slow-learners",
            steer: Steer::SlowLearners,
            reach: &[
                reach::QUEUED_BEATS,
                reach::RECONFIGURED,
                reach::GC_ACKED,
                reach::RETIRED,
                reach::SLOW_LEARNER,
            ],
            ..Self::retirement()
        }
    }

    /// Retirement while a deposed leader beats on ([`Steer::OldLeader`]).
    /// Seven members, so that `f + 1` of them can answer the old leader while
    /// a quorum of the others elects a later one: the operator names `f = 1`
    /// for them, below what seven members tolerate. There is no spare: more
    /// nodes send more messages, and the network of the walk then loses the
    /// answers that a retirement waits for.
    #[must_use]
    pub fn old_leader() -> Self {
        Self {
            name: "old-leader",
            acceptors: 7,
            failures: Some(1),
            spares: 0,
            late: 0,
            steer: Steer::OldLeader,
            options: &[Action::Reconfigure, Action::Retire],
            // An election, a move, a GC floor, some writes and two
            // retirements take longer than the default chaos.
            chaos_steps: 4 * CHAOS_STEPS,
            reach: &[
                reach::RECONFIGURED,
                reach::GC_ACKED,
                reach::RETIRED,
                reach::OLD_SIDE,
            ],
            ..Self::retirement()
        }
    }

    /// A leader that is behind its replica tier while no client writes
    /// ([`Steer::BehindReplicas`]): it pulls what it misses, page after
    /// page, else its log stalls and its GC never ends. Each page holds one
    /// entry, so a few slots are more than a page.
    #[must_use]
    pub fn behind_replicas() -> Self {
        Self {
            name: "behind-replicas",
            replicas: 2,
            spares: 0,
            late: 0,
            steer: Steer::BehindReplicas,
            chaos_steps: 2 * CHAOS_STEPS,
            deliveries: 8,
            options: &[],
            limits: Limits {
                page_bytes: 1,
                ..LIMITS
            },
            reach: &[
                reach::GC_ACKED,
                reach::BEHIND_REPLICAS,
                reach::TORN_VOTE,
                reach::TORN_LEARN,
                reach::REPLICA_TORN,
            ],
            ..Self::matchmakers()
        }
    }

    /// Leaderless reads on matchmakers whose pools lag (#1228 (stale read
    /// by a lagging reader)): the last spare joins the pool late, so a node
    /// that has not admitted it ignores a configuration that names it while
    /// it promises that configuration's ballot. Its belief stays below its
    /// promise, and a read it opens or holds on the older basis must end.
    /// The walk is the control of #1228, so it walks 120 seeds: with the
    /// reader gated on its belief ballot, `READ_SEES_WRITES` catches a stale
    /// read within them.
    #[must_use]
    pub fn lagging_reads() -> Self {
        Self {
            name: "lagging-reads",
            spares: 2,
            late: 1,
            steer: Steer::LaggingReader,
            options: &[Action::Reconfigure, Action::Admit, Action::Read],
            reach: &[
                reach::RECONFIGURED,
                reach::ADMITTED,
                reach::NODE_READ,
                reach::READ_SUPERSEDED,
                reach::READ_REFUSED,
            ],
            seeds: 120,
            ..Self::matchmakers()
        }
    }

    /// Leaderless reads while a member that promised a campaign that never
    /// wins refuses each of them ([`Steer::CutOffNode`]), under a majority.
    #[must_use]
    pub fn cut_off_reads() -> Self {
        Self {
            name: "cut-off-reads",
            spares: 0,
            steer: Steer::CutOffNode,
            options: &[Action::Read],
            reach: &[reach::NODE_READ, reach::CUT_OFF_READ],
            ..Self::matchmakers()
        }
    }

    /// The reads of [`Flavor::cut_off_reads`] on a full grid of two rows:
    /// the cut-off member stops its row, and the reads go to the other.
    #[must_use]
    pub fn cut_off_grid_reads() -> Self {
        Self {
            name: "cut-off-grid-reads",
            acceptors: 4,
            quorum: QuorumSystem::grid(2, 2),
            ..Self::cut_off_reads()
        }
    }

    /// Leaderless reads on a full grid of two rows while a member is silent,
    /// and once it is back ([`Steer::SilentNode`]).
    #[must_use]
    pub fn silent_grid_reads() -> Self {
        Self {
            name: "silent-grid-reads",
            steer: Steer::SilentNode,
            reach: &[
                reach::NODE_READ,
                reach::SILENT_ROW_ASKED,
                reach::SILENT_NEW_LEADER,
                reach::SILENT_ROW_SERVES,
            ],
            ..Self::cut_off_grid_reads()
        }
    }

    /// A leader moves the journal to a configuration without itself while a
    /// client keeps writing ([`Steer::RemovedLeader`]).
    #[must_use]
    pub fn removed_leader() -> Self {
        Self {
            name: "removed-leader",
            steer: Steer::RemovedLeader,
            reach: &[
                reach::RECONFIGURED,
                reach::REMOVED_LEADER,
                reach::STARVED_LEADER,
            ],
            seeds: 120,
            ..Self::matchmakers()
        }
    }

    /// The lagging reader of [`Flavor::lagging_reads`] on a `2 × 2` grid:
    /// before the settle rounds the last row of the boot configuration
    /// loses most `Prepare`s (`Cluster::unwarned_members`), a move leaves
    /// that row out first, and a reader
    /// asks that row on the basis the move left. Only the seal of every row
    /// of a prior configuration (`AcceptorConfig::has_phase1_seal`, D5)
    /// keeps such a read from missing what the moved leadership chose:
    /// with the seal replaced by a Phase-1 quorum, in the campaign or in
    /// the fence of a move, `READ_SEES_WRITES` fails on the first seeds.
    #[must_use]
    pub fn lagging_grid_reads() -> Self {
        Self {
            name: "lagging-grid-reads",
            acceptors: 4,
            quorum: QuorumSystem::grid(2, 2),
            spares: 3,
            reach: &[
                reach::RECONFIGURED,
                reach::ADMITTED,
                reach::NODE_READ,
                reach::READ_SUPERSEDED,
                reach::READ_REFUSED,
                reach::UNWARNED_ROW,
            ],
            ..Self::lagging_reads()
        }
    }

    /// Matchmakers with reconfiguration and the matchmaker set handover
    /// (`MatchmakerReconfigurer`) over a matchmaker pool of five. The last
    /// matchmaker joins the pool late: a node learns a successor set that
    /// names it only once it admitted it, so a leader's GC meets refusals
    /// that name a set outside its pool.
    #[must_use]
    pub fn handover() -> Self {
        Self {
            name: "handover",
            matchmaker_spares: 2,
            late_matchmakers: 1,
            matchmaker_wipes: true,
            options: &[Action::Reconfigure, Action::Handover, Action::Admit],
            deliveries: 8,
            reach: &[
                reach::RECONFIGURED,
                reach::GC_ACKED,
                reach::HANDED_OVER,
                reach::MATCHMAKER_ADMITTED,
                reach::MATCHMAKER_WIPED,
                reach::OWNERS_AT_ONCE,
                reach::OWNER_SUPERSEDED,
                reach::OWNER_FINISH_WITH_SPARE,
                reach::OWNER_PUBLISHED_BEHIND,
                reach::OWNER_CRASH_STOPPING,
                reach::OWNER_CRASH_BOOTSTRAPPING,
                reach::OWNER_CRASH_DECIDING,
                reach::OWNER_CRASH_PUBLISHING,
                reach::OWNER_CRASH_STARVED,
            ],
            steer: Steer::StarvedAtDecree,
            ..Self::matchmakers()
        }
    }

    /// The handovers of [`Flavor::handover`], steered by
    /// [`Steer::LaterWipe`]: the crashes of the chaos come mostly before
    /// the first handover finishes and spend the spares there, so this walk
    /// keeps the last spare for a matchmaker of a later generation, and on
    /// every beat of the chaos wipes a wipeable member of a later set in
    /// force.
    #[must_use]
    pub fn later_wipe() -> Self {
        Self {
            name: "later-wipe",
            steer: Steer::LaterWipe,
            // The crashes of the chaos leave few handovers that finish in
            // it, and a matchmaker of a later generation can lose its disk
            // only after one. Eight times the chaos gives it more of them.
            chaos_steps: 8 * CHAOS_STEPS,
            reach: &[
                reach::HANDED_OVER,
                reach::MATCHMAKER_WIPED,
                reach::MATCHMAKER_WIPED_LATER,
            ],
            ..Self::handover()
        }
    }

    /// The owners heal the set in force (`301b57d:specs/tla/handover-heal/`):
    /// matchmakers, two spare matchmakers and handovers, no wiped disk and
    /// no retirement. Steered by [`Steer::StarvedMember`]: each handover
    /// starves one member of its bootstrap and its owner crashes once the
    /// other members serve the set, so the set in force has a member that
    /// runs outside it, and only a handover of the set to itself brings it
    /// in.
    #[must_use]
    pub fn owner_heal() -> Self {
        Self {
            name: "owner-heal",
            steer: Steer::StarvedMember,
            matchmaker_spares: 2,
            options: &[Action::Handover],
            reach: &[
                reach::HANDED_OVER,
                reach::OWNER_CRASH_STARVED,
                reach::OWNER_SELF_HANDOVER,
            ],
            // A self-handover needs a starved member that no crash wiped
            // and an idle owner that sees it outside the set: about one
            // handover in a few. Four times the chaos gives each seed
            // several handovers.
            chaos_steps: 4 * CHAOS_STEPS,
            ..Self::matchmakers()
        }
    }

    /// Retirements across handovers of the matchmaker set: the operator
    /// retires nodes that the effective floor released while the
    /// matchmakers hand over to spare matchmakers. A retirement check that
    /// a handover meets moves to the new set: a refusal of a stopped
    /// matchmaker names it, and the check asks the new set again. Steered
    /// by [`Steer::HeldCheck`]: a member of the set that a check waits for
    /// can stay down while a handover replaces it.
    #[must_use]
    pub fn retiring_handover() -> Self {
        Self {
            name: "retiring-handover",
            steer: Steer::HeldCheck,
            matchmaker_spares: 2,
            options: &[
                Action::Reconfigure,
                Action::Retire,
                Action::Handover,
                Action::Admit,
            ],
            reach: &[
                reach::RECONFIGURED,
                reach::GC_ACKED,
                reach::RETIRED,
                reach::HANDED_OVER,
                reach::CHECK_HELD,
                reach::FREED_SPARE,
            ],
            // A check that ends, then the retirement it allows, comes in
            // about one seed in eighteen at the default length: the held
            // matchmaker and the handover take most of the chaos. Eight
            // times the chaos gives it about one seed in ten.
            chaos_steps: 8 * CHAOS_STEPS,
            ..Self::retirement()
        }
    }

    /// The journal controller (#1564 (journal controller, version 1)):
    /// matchmakers, three acceptors and three spares, and two controllers,
    /// one with a view that lags. When the faults stop, a member of the
    /// configuration in force stops for good, and the controllers must
    /// replace it (goal 2, judged at the end of each seed by
    /// `Cluster::healed`). The driver offers the last spare to no
    /// controller (a machine that leaves the cell), so once a floor is
    /// effective the controllers retire it. In half the seeds a matchmaker
    /// stops at the calm too, until the member is replaced, so no
    /// retirement check ends before the replacement (#1589). The operator makes no move:
    /// each reconfiguration and each retirement is a controller's order.
    /// Steered ([`Steer::OrderedRestart`]): before the settle rounds, half
    /// the orders that start a move reboot the leader at once, and half go to
    /// a follower too.
    #[must_use]
    pub fn healing() -> Self {
        Self {
            name: "healing",
            spares: 3,
            options: &[],
            controllers: true,
            steer: Steer::OrderedRestart,
            reach: &[
                reach::WIN_PASSED,
                reach::CONTROL_RECONFIGURE,
                reach::CONTROL_STARTED,
                reach::ORDERED_RESTART,
                reach::ORDERED_FOLLOWER,
                reach::CONTROL_STALE_ORDER,
                reach::CONTROL_RETIRE,
                reach::CONTROL_RETIRED,
                reach::CONTROL_RETIRED_CHECKED,
                reach::CONTROL_HEAL_PAST_RETIRE,
                reach::GC_ACKED,
            ],
            ..Self::matchmakers()
        }
    }

    /// [`Flavor::healing`] on a grid of three by three, which has `f = 2`:
    /// two members stop for good when the faults stop. Each
    /// column of a new configuration needs all its members, so no swap of
    /// one member is live, and the controllers must replace both in one
    /// move (rule 12 of `paros_controller`). Six spares: two for the
    /// members that stop, one that leaves the cell, and three for the
    /// members that the controllers replace in the chaos.
    #[must_use]
    pub fn healing_grid() -> Self {
        Self {
            name: "healing-grid",
            acceptors: 9,
            quorum: QuorumSystem::grid(3, 3),
            spares: 6,
            reach: &[
                reach::CONTROL_RECONFIGURE,
                reach::CONTROL_HEAL_SEVERAL,
                reach::CONTROL_STARTED,
                reach::CONTROL_RETIRED,
                reach::GC_ACKED,
            ],
            ..Self::healing()
        }
    }

    /// [`Flavor::healing`] on the full Compartmentalized topology (a grid of
    /// two by two, proxy leaders, replicas and unbatchers), where an
    /// operator also hands the matchmaker set over and a wipe may take the
    /// disk of a matchmaker: a member is replaced while the set that
    /// registers the new configuration moves.
    #[must_use]
    pub fn healing_grid_handover() -> Self {
        Self {
            name: "healing-grid-handover",
            acceptors: 4,
            quorum: QuorumSystem::grid(2, 2),
            proxies: 2,
            replicas: 3,
            unbatchers: 2,
            spares: 2,
            matchmaker_spares: 2,
            matchmaker_wipes: true,
            options: &[Action::Handover],
            reach: &[
                reach::CONTROL_RECONFIGURE,
                reach::CONTROL_STARTED,
                reach::CONTROL_RETIRED,
                reach::HANDED_OVER,
                reach::MATCHMAKER_WIPED,
                reach::MATCHMAKER_HELD,
                reach::GC_ACKED,
            ],
            ..Self::healing()
        }
    }

    /// The same flavor with every page at its floor: a `Promise`, a
    /// recovery, an apply walk, a registry answer and the client table of
    /// a trim point each carry one item before a continuation (`paros_consensus::contract::limits`).
    /// The paging branches of the core run only when a page is full. A
    /// learner gives up a trim point after two pages of a lower one. A
    /// matchmaker keeps two bootstrap transfers, one for each owner of a
    /// quiet journal, so a third takes the place of the oldest.
    #[must_use]
    pub fn paged(self) -> Self {
        Self {
            limits: Limits {
                recovery_page: 1,
                promise_page: 1,
                apply_page: 1,
                registry_page: 1,
                table_page: 1,
                table_patience: 2,
                bootstrap_transfers: 2,
                ..LIMITS
            },
            ..self
        }
    }

    /// The same flavor with the smallest pages ([`Flavor::paged`]), and one
    /// page of the client table in an answer (`Limits::table_answer`). A push
    /// then never brings the whole table of the two clients of a walk: a leader
    /// that is behind must ask again when its request for the rest is lost.
    #[must_use]
    pub fn short_answers(self) -> Self {
        let paged = self.paged();
        Self {
            limits: Limits {
                table_answer: 1,
                ..paged.limits
            },
            ..paged
        }
    }

    /// The same flavor with a page byte budget of one byte
    /// (`Limits::page_bytes`): a promise page and a catch-up page carry one
    /// command with bytes, and the entries that weigh nothing beside it, so
    /// a page stops at its byte budget before its count is full.
    #[must_use]
    pub fn byte_paged(self) -> Self {
        Self {
            limits: Limits {
                page_bytes: 1,
                ..self.limits
            },
            ..self
        }
    }

    /// The same flavor with no memory for old learned records
    /// (`Limits::window_bytes`), also at a boot (`MemStorage::keep_recent`):
    /// the core asks its driver for each old record that it needs
    /// ([`super::window`]). A record waits in memory for its report, so each
    /// beat brings one, whatever `Limits::report_beats` says.
    #[must_use]
    pub fn small_memory(self) -> Self {
        Self {
            limits: Limits {
                window_bytes: 0,
                ..self.limits
            },
            // A node reads an old record for a peer that is behind. With few messages for
            // each step, a walk chooses few slots while its faults last, and almost no
            // damaged record is one that a peer asks for.
            deliveries: self.deliveries.max(8),
            ..self
        }
    }

    /// Whether the walk may make `action` on this flavor.
    #[must_use]
    pub fn allows(&self, action: Action) -> bool {
        match action {
            Action::Tick | Action::Propose | Action::Claim | Action::StepDown | Action::Usurp => {
                true
            }
            Action::Read
            | Action::Truncate
            | Action::Reconfigure
            | Action::Rot
            | Action::Retire
            | Action::Admit
            | Action::Handover => self.options.contains(&action),
        }
    }

    /// Whether a node may retire on this walk: the operator retires, or a
    /// controller orders a retirement. Only then is a removed node id never
    /// named again; with no retirement, a node that a reconfiguration left
    /// out is an ordinary node of the pool, and a later configuration may
    /// name it (MMP §3).
    #[must_use]
    pub fn retires(&self) -> bool {
        self.allows(Action::Retire) || self.controllers
    }

    /// This flavor with `mutant` planted in the driver.
    #[must_use]
    pub fn with(self, mutant: Mutant) -> Self {
        Self {
            mutant: Some(mutant),
            ..self
        }
    }
}

/// A bug planted in the driver of the walk: the control that an oracle
/// catches what it exists to catch. The core is never mutated
/// (paros-consensus is perturbed only through its public API); each mutant
/// breaks one rule of the driver contract or of the disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutant {
    /// The driver sends a batch and never persists its writes. Caught by
    /// [`PERSIST_BEFORE_SEND`](crate::oracle::ledger::PERSIST_BEFORE_SEND).
    SkipPersist,
    /// A disk loses the votes above its chosen prefix in a crash. Caught by
    /// [`ONE_VALUE`](crate::oracle::ledger::ONE_VALUE).
    ForgetVotes,
    /// A crash loses the disk's last chosen-index write, even one an fsync
    /// covered. Caught by
    /// [`PREFIX_SHRINKS`](crate::oracle::ledger::PREFIX_SHRINKS).
    LoseChosenIndex,
    /// A crash inside a write keeps a vote and loses the promise beside it, and
    /// the disk does not raise the promise to the ballot of the vote. Caught by
    /// the core, which refuses to boot below a vote.
    BareVote,
    /// A crash inside a write keeps a vote of a leader and loses the owner
    /// testimony beside it, and the disk does not raise the testimony to the
    /// ballot of the vote. Caught by the core, which refuses to boot so: a
    /// later leader would skip a configuration that holds the vote.
    BareWin,
    /// The driver announces a `Commit` as soon as the leader sends an
    /// `Accept`. Caught by
    /// [`COMMIT_BACKED`](crate::oracle::ledger::COMMIT_BACKED).
    EarlyCommit,
    /// The driver answers a read from the local chosen prefix, with no
    /// quorum read. Caught by
    /// [`READ_SEES_WRITES`](crate::oracle::reads::READ_SEES_WRITES).
    LocalRead,
    /// The driver sends a sequential read with no index, as a replica that
    /// serves a sequential read at once, below the index it names. Caught
    /// by [`READ_SEES_WRITES`](crate::oracle::reads::READ_SEES_WRITES).
    SequentialNoIndex,
    /// The network loses every `PreReadAck`, so no linearizable read ends.
    /// Caught by [`READ_ANSWERED`](crate::cluster::READ_ANSWERED).
    LosePreReadAcks,
    /// The driver drops every later `PreReadAck` of a basis once an answer
    /// above that basis reached its reader, as a reader that one refusal
    /// stops until it learns a newer basis. Caught by
    /// [`READ_PAST_REFUSAL`](crate::cluster::READ_PAST_REFUSAL).
    RefusalStopsReads,
    /// A silent node answers only the rounds that do not count its answer, so
    /// each reader takes it for one that answers and sends reads to its row
    /// again. Caught by
    /// [`READ_PAST_SILENCE`](crate::cluster::READ_PAST_SILENCE).
    AnswersNoRound,
    /// Each reader forgets the silent node once, when it holds the basis of a
    /// leader that came in the silence. Caught by
    /// [`READ_PAST_SILENCE`](crate::cluster::READ_PAST_SILENCE).
    ForgetsAtLeadership,
    /// The driver drops each `PreReadAck` of a node that was silent and came
    /// back, as a reader that never takes its row again. Caught by
    /// [`ROW_SERVES`](crate::cluster::ROW_SERVES).
    DeafToTheReturned,
    /// The driver gives a leader that its own reconfiguration removed no
    /// election clock, and the network loses every vote for its rounds, so
    /// they never decide and it never resigns. Caught by
    /// [`REMOVED_LEADER_ENDS`](crate::cluster::REMOVED_LEADER_ENDS).
    UndrainedLeader,
    /// The network loses every answer of a proxy leader to a beat, so the
    /// leader knows none that is behind and the pair rule stands alone.
    /// Caught by [`STEADY_LEADER`](crate::cluster::STEADY_LEADER).
    DeafToProxies,
    /// The network loses every answer to a beat of a proxy leader that came
    /// back, as a leader that never takes back one that was silent. Caught
    /// by [`PROXY_SERVES`](crate::cluster::PROXY_SERVES).
    DeafToReturned,
    /// The beats to the slow proxy leader are not slow, so its answers do not
    /// show how long a round through it takes. Caught by
    /// [`STEADY_LEADER`](crate::cluster::STEADY_LEADER).
    PromptBeats,
    /// The network loses each `Phase2a` for a proxy leader that is behind the one
    /// that is cut from the acceptors, as a leader that skips in every round
    /// and hands that slot to the cut one. Caught by
    /// [`WRITES_ADVANCE`](crate::cluster::WRITES_ADVANCE).
    FirstTakesAll,
    /// Each answer to a beat comes with one in the name of the member that is
    /// down or slow, so the leader never knows that it is late and gives slots
    /// to its column. Caught by
    /// [`STEADY_GRID`](crate::cluster::STEADY_GRID), and with no proxy leader by
    /// [`NO_LOST_COLUMN`](crate::cluster::NO_LOST_COLUMN).
    AnswersForTheLost,
    /// A proxy leader runs a round in the column of the pair rule, as one that
    /// does not read the column of its delegation. Caught by
    /// [`STEADY_GRID`](crate::cluster::STEADY_GRID).
    PairColumn,
    /// The network loses each `Phase2a` for the column of the slow member, as a
    /// leader that skips in every round and gives that slot to the column of the
    /// member that no proxy leader reaches. Caught by
    /// [`GRID_ADVANCES`](crate::cluster::GRID_ADVANCES).
    SkipsEveryRound,
    /// With no proxy leader, a write goes to the column of the pair rule in every
    /// second run of rounds, as a leader that skips only in turns. Caught by
    /// [`NO_LOST_COLUMN`](crate::cluster::NO_LOST_COLUMN).
    PairRuleInTurns,
    /// The network loses every answer to a beat of a member that came back, as
    /// a leader that never takes back a column that it skipped. Caught by
    /// [`COLUMN_SERVES`](crate::cluster::COLUMN_SERVES).
    DeafToTheReturnedMember,
    /// The driver hides from a proxy leader each floor that does not move its
    /// watermark, as a proxy that forgets rounds only when the watermark
    /// moves. Caught by
    /// [`PROXY_FORGETS`](crate::cluster::PROXY_FORGETS).
    ProxyKeepsRound,
    /// The driver drops the votes from every `Promise` it sends. The
    /// oracle [`ONE_VALUE`](crate::oracle::ledger::ONE_VALUE) catches it
    /// only when a second value is chosen; a model checked against the trace refuses the
    /// first promise that hid a vote (a control of the traces).
    HideVotes,
    /// The driver gives a leader no election clock and never sends a
    /// `Recover`, so no new round heals a round whose messages were lost.
    /// Caught by the liveness judge ([`Cluster::converged`](super::Cluster)).
    NoRecover,
    /// The network raises the floor of each beat to the second highest
    /// report of a member, whatever `f` is: a floor point for `f = 1`. Caught
    /// by [`FLOOR_HELD`](crate::oracle::ledger::FLOOR_HELD) with five members.
    FloorOfTwo,
    /// The driver drops every catch-up request of a leader, so a leader
    /// that is behind its replica tier stays there. Caught by the liveness
    /// judge.
    NoPull,
    /// A proxy leader crashes and the driver keeps it running with its
    /// rounds. Its later `Commit`s are backed, so the oracles pass; the
    /// model checked against the trace refuses the `Commit` of a round the crash lost
    /// (a control of the traces; hand trace spec
    /// `301b57d:specs/tla/node/ProxyLeaderTrace.tla`).
    KeepProxyRounds,
    /// The driver sends every copy of an `Accept` after the first with a
    /// `Noop` in place of its command, as a fan-out that encodes the later
    /// copies from a cleared buffer. Caught by
    /// [`ONE_PROPOSAL`](crate::oracle::ledger::ONE_PROPOSAL) at the first
    /// `Accept` of another command that reaches two peers.
    TornFanout,
    /// The driver asks the matchmakers for GC as soon as a node leads,
    /// before a majority of its configuration learned the slots below its
    /// frontier. Safety breaks only if an old configuration then decides
    /// alone; a model checked against the trace refuses the request
    /// (a control of the traces; hand trace spec
    /// `301b57d:specs/tla/node/MatchmakerTrace.tla`). On a walk whose
    /// replicas lose stores, [`GC_HELD`](crate::oracle::ledger::GC_HELD)
    /// catches it.
    EarlyGc,
    /// The driver writes the sender's belief ballot as the read fence of
    /// each `PreReadAck`, and not the higher of its promise and its belief
    /// (the fence before PR #1074, `Fence = "belief"` of `reads/`). A read
    /// goes stale only when a lagging acceptor promised a newer campaign
    /// that chose a write; a model checked against the trace refuses the answer itself
    /// (a control of the traces; hand trace spec
    /// `301b57d:specs/tla/node/ReadsTrace.tla`).
    BeliefFence,
    /// The driver drops the vote watermark from each `PreReadAck`: the
    /// sender says it never voted. A read goes stale only when every
    /// answer that holds a completed write is hidden and the fence is
    /// below it; a model checked against the trace refuses the first answer whose watermark
    /// is not its sender's (a control of the traces; hand trace spec
    /// `301b57d:specs/tla/node/ReadsTrace.tla`).
    HideWatermark,
    /// The disk compacts each `WriteOp::Truncate` to the end of the chosen
    /// prefix, past the slots that still hold records at or above
    /// `first_seq` (`FloorRule = "slot"` of `truncation/`). A reader loses
    /// a record only when it asks that disk for it; the model checked
    /// against the trace refuses the compaction itself (a control of the traces; hand trace spec
    /// `301b57d:specs/tla/node/TruncationTrace.tla`).
    CompactPastFold,
    /// The disk raises its acceptor floor with each compaction, to a floor
    /// that one learner holds (the control `floor_top` of
    /// `301b57d:specs/tla/replica-watermark/`). Caught by
    /// [`FLOOR_HELD`](crate::oracle::ledger::FLOOR_HELD).
    FloorOnCompaction,
    /// The network rewrites the command of each `Commit` it delivers to a
    /// replica. Caught by
    /// [`LEARNED_CHOSEN`](crate::oracle::ledger::LEARNED_CHOSEN).
    CorruptCommit,
    /// The network raises the next position of the journal state that a
    /// trim-point jump carries. The node that jumps then folds later writes
    /// another way than the rules give. Caught by
    /// [`JOURNAL_FOLD`](crate::oracle::journal::JOURNAL_FOLD).
    CorruptTrimJump,
    /// The network raises by one the acceptor floor of each `Nack` it
    /// delivers: the receiver drops its votes at a slot that its sender
    /// does not know chosen (`TaughtFloor` of
    /// `301b57d:specs/tla/node/NodeTrace.tla`). Caught by
    /// [`FLOOR_HELD`](crate::oracle::ledger::FLOOR_HELD).
    InflateNackFloor,
    /// The network raises the learner report in each beat ack to the
    /// acceptor floor beside it, as if a floor said that its node holds the
    /// slots below. Old learners do hold them, so each floor stands, and a
    /// GC floor lets those learners go. Caught by
    /// [`GC_HELD`](crate::oracle::ledger::GC_HELD).
    FloorAsReport,
    /// The network empties the client table of the journal state that a
    /// trim-point jump carries. A copy of a request that ran below the
    /// point then runs again on the node that jumps. Caught by
    /// [`JOURNAL_FOLD`](crate::oracle::journal::JOURNAL_FOLD) at the jump.
    DropTrimTable,
    /// The network rewrites the outcome of each reply to a refusal. Caught
    /// by [`REPLY_RAN`](crate::oracle::ledger::REPLY_RAN).
    CorruptReply,
    /// The driver delivers each result batch as sent by the next party:
    /// the next replica of the tier, or the next node of the pool, as it
    /// leads or not. Caught
    /// by [`REPLIER`](crate::cluster::REPLIER).
    MisroutedResults,
    /// The driver loses the last result batch of each drain of a replica or
    /// a node: a replier applies a slot and answers none of its clients. Caught by
    /// [`REPLIER`](crate::cluster::REPLIER).
    DropReplies,
    /// The driver loses the result batches that a replica sends for the
    /// slots of another replier: only the replier of its slot answers a copy,
    /// so while a replica is down a client's re-send has no answer one time
    /// in `replicas`. Caught by [`REPLIER`](crate::cluster::REPLIER).
    SilentCopies,
    /// The driver drops every order of the journal controllers: the member
    /// that stopped for good stays in the configuration. Caught by
    /// [`HEALED`](crate::oracle::healed::HEALED) at the end of the settle
    /// rounds.
    DropOrders,
    /// The driver drops every `Retire` order of the journal controllers:
    /// the node that leaves the cell runs on past an effective floor.
    /// Caught by [`HEALED`](crate::oracle::healed::HEALED) at the end of the
    /// settle rounds.
    DropRetires,
    /// The driver drops every `Adopt` order of the journal controllers
    /// (rule 1b): a journal whose every node believes a configuration that
    /// no matchmaker quorum takes keeps no leader. Caught by
    /// [`HEALED`](crate::oracle::healed::HEALED) at the end of the settle
    /// rounds.
    NoAdopt,
    /// The driver gives a node again, as answers of the set in force, the
    /// refusals that matchmakers of the old set gave for a retired node: the
    /// node keeps the records that a handover dropped. Caught by
    /// [`REFUSED_BY_A_QUORUM`](crate::oracle::retired::REFUSED_BY_A_QUORUM).
    KeepsRefusals,
    /// The driver feeds the fresh controller the rounds of the stale one:
    /// its view lags. Once the faults stop it replaces a member that the
    /// leader missed while it was down, and that runs again. Caught by
    /// [`NO_FALSE_SILENCE`](crate::oracle::healed::NO_FALSE_SILENCE).
    LateView,
    /// The driver drops the faulty records from every `Promise` it sends:
    /// a lost value reads as no vote (`Tally = "none"` of `truncation/`).
    /// A value is lost only when the candidate fills a chosen slot with a
    /// `Noop` over it; a model checked against the trace refuses the first promise that hid
    /// a faulty record (a control of the traces; hand trace spec
    /// `301b57d:specs/tla/node/FaultsTrace.tla`).
    HideFaulty,
    /// The operator retires a node with no evidence: no effective floor,
    /// no check by the matchmakers. It retires once, and only a node that
    /// the leader's configuration leaves out, so the walk keeps its quorum
    /// and no oracle sees it; a model checked against the trace refuses the retirement
    /// (a control of the traces; hand trace spec
    /// `301b57d:specs/tla/node/RetireTrace.tla`).
    RetireUnchecked,
    /// The network drops the lowest record from each bootstrap of a
    /// handover. The successor generation then lacks a
    /// registration that a quorum of the frozen one held; the model checked
    /// against the trace refuses the bootstrap (a control of the traces; hand trace spec
    /// `301b57d:specs/tla/generations/HandoverTrace.tla`).
    ShrinkBootstrap,
    /// The network raises each report of a replica that was seated again to
    /// the highest report of a store it lost, as if a leader kept the highest
    /// report of each replica. Caught by
    /// [`FLOOR_SEATED`](crate::oracle::seats::FLOOR_SEATED).
    LostStoreCounts,
    /// A leader that wins again counts the highest report of a lost store,
    /// which did not answer its new ballot. Caught by
    /// [`FLOOR_SEATED`](crate::oracle::seats::FLOOR_SEATED).
    EarlierReportCounts,
    /// The driver asks the matchmakers for GC once `f + 1` replicas passed the
    /// fence, the ones that lost their store since included. Caught by
    /// [`GC_HELD`](crate::oracle::ledger::GC_HELD).
    LostStoreCollects,
    /// The beats of a deposed leader carry the highest slot that `f + 1`
    /// members of its side hold, also past its own prefix: slots that a later
    /// ballot chose. Caught by
    /// [`FLOOR_HELD`](crate::oracle::ledger::FLOOR_HELD) once one of these
    /// members retires.
    FloorOfALaterBallot,
    /// One of many writers sends its request again under a
    /// new request id, as a writer that leads may (its log answers a
    /// `Duplicate`). The client table then runs the write twice. Caught by
    /// [`ONCE_IN_JOURNAL`](crate::oracle::journal::ONCE_IN_JOURNAL)
    /// (`301b57d:specs/tla/many-writers/`, control `retry_new`).
    ResendNewId,
    /// One of many writers sends its claim again under a new request id.
    /// The client table then runs the claim twice, and a copy that lands
    /// after the release takes the journal back for a uuid that let it go.
    /// Caught by [`LEADS_ONCE`](crate::oracle::journal::LEADS_ONCE).
    ReclaimNewId,
    /// One of many writers starts a new request while it
    /// waits on one: two in flight. A request below the last one that ran
    /// comes stale and gets no reply. Caught by
    /// [`WRITER_ANSWERED`](crate::cluster::WRITER_ANSWERED) through the
    /// liveness judge (`301b57d:specs/tla/many-writers/`, control `live_pipeline`).
    Pipeline,
}
