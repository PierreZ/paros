//! The configuration of one journal: its id, the address of each task, and
//! the tunables of the loops.
//!
//! The whole configuration of a journal is its id, the list of its tasks
//! with their addresses, the nodes of its first configuration, and the
//! tunables (plan of stage 1, "What a program does with the library").
//! Nothing places, elects or heals on top of it in this version: the
//! program chooses the addresses, and gives the same [`JournalConfig`] to
//! every task and every handle.
//!
//! The nodes of the journal are its **pool**: every node that a
//! configuration may name. The first configuration names
//! [`JournalConfig::members`]; the other nodes are **spares**. A spare runs
//! like every node, holds no data and votes on nothing until a change of
//! members names it ([`crate::handle::Handle::reconfigure`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;

use paros_consensus::Config;
use paros_consensus::journal::JournalId;
use paros_consensus::matchmaker::MatchmakerConfig;
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{Limits, NodeId};

/// Where a task or a handle receives its packets. The network of the
/// program gives it a meaning (an `ip:port`, a name in memory).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Address(pub String);

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for Address {
    fn from(address: &str) -> Self {
        Self(address.to_owned())
    }
}

impl From<String> for Address {
    fn from(address: String) -> Self {
        Self(address)
    }
}

/// One task of a journal: the consensus role that it runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Role {
    /// A node: a `ColocatedNode` of paros-consensus. It votes (it is an
    /// acceptor), it can lead, and it answers the calls of a handle.
    Node(NodeId),
    /// A matchmaker of Matchmaker Paxos: it keeps the configuration of each
    /// ballot.
    Matchmaker(MatchmakerId),
}

impl Role {
    /// The name of the role, as a report shows it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Role::Node(_) => "node",
            Role::Matchmaker(_) => "matchmaker",
        }
    }
}

/// The tunables of the loops. Each value has a range in which the journal
/// is safe: a tunable changes how fast the journal is, never what it
/// answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tunables {
    /// The time between two beats of a node: one `tick` of the core, with
    /// its re-sends. Floor: above zero (a zero tick spins the loop).
    pub tick: Duration,
    /// The election timeout of a node, in ticks: a node draws a new one in
    /// this range each time the core asks for one. Floor: the lower end is
    /// above zero and not above the upper end.
    pub election_ticks: (u64, u64),
    /// How long a handle waits for the answer to one call before it
    /// answers [`CallError::Unknown`](crate::handle::CallError::Unknown).
    /// Floor: above zero.
    pub call_timeout: Duration,
    /// How long a node keeps a call that waits for its slot or its read,
    /// in ticks. A call that waits longer is dropped: its handle answers
    /// unknown at its own timeout. Floor: above zero. Keep it at or above
    /// `call_timeout / tick`, or a node drops a call that its handle still
    /// waits for (the default keeps 10 s against 3 s).
    pub pending_ticks: u64,
}

impl Tunables {
    /// The default tunables: a beat every 50 ms, an election timeout of
    /// 10 to 20 beats, a call timeout of 3 s.
    pub const DEFAULT: Self = Self {
        tick: Duration::from_millis(50),
        election_ticks: (10, 20),
        call_timeout: Duration::from_secs(3),
        pending_ticks: 200,
    };
}

impl Tunables {
    /// Checks the floor of each tunable.
    ///
    /// # Panics
    ///
    /// When a tunable is below its floor: a programmer error.
    pub fn assert_valid(&self) {
        assert!(!self.tick.is_zero(), "a tick is above zero");
        assert!(
            self.election_ticks.0 > 0,
            "an election timeout is above zero"
        );
        assert!(
            self.election_ticks.0 <= self.election_ticks.1,
            "the election range is not empty"
        );
        assert!(!self.call_timeout.is_zero(), "a call timeout is above zero");
        assert!(self.pending_ticks > 0, "a node keeps a call for a tick");
    }
}

impl Default for Tunables {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// The configuration of one journal, the same for every task and every
/// handle.
///
/// Every journal of this version has matchmakers (Matchmaker Paxos), runs
/// on a majority, writes with a single writer, and has no proxy leader and
/// no replica. The nodes of a configuration are its acceptors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalConfig {
    /// The id of the journal.
    pub journal: JournalId,
    /// The address of each node of the pool: the members of the first
    /// configuration and the spares.
    pub nodes: BTreeMap<NodeId, Address>,
    /// The nodes of the first configuration, sorted. Every other node of
    /// [`JournalConfig::nodes`] is a spare.
    pub members: Vec<NodeId>,
    /// The address of each matchmaker.
    pub matchmakers: BTreeMap<MatchmakerId, Address>,
    /// The limits of the core.
    pub limits: Limits,
    /// The tunables of the loops.
    pub tunables: Tunables,
}

impl JournalConfig {
    /// A journal with these nodes and matchmakers, the default limits and
    /// the default tunables. Every node is a member of the first
    /// configuration: [`JournalConfig::with_members`] keeps some as spares.
    ///
    /// # Panics
    ///
    /// When the journal has no node or no matchmaker: a programmer error.
    #[must_use]
    pub fn new(
        journal: JournalId,
        nodes: impl IntoIterator<Item = (NodeId, Address)>,
        matchmakers: impl IntoIterator<Item = (MatchmakerId, Address)>,
    ) -> Self {
        let nodes: BTreeMap<NodeId, Address> = nodes.into_iter().collect();
        let config = Self {
            journal,
            members: nodes.keys().copied().collect(),
            nodes,
            matchmakers: matchmakers.into_iter().collect(),
            limits: Limits::DEFAULT,
            tunables: Tunables::DEFAULT,
        };
        assert!(!config.nodes.is_empty(), "a journal has a node");
        assert!(!config.matchmakers.is_empty(), "a journal has a matchmaker");
        config
    }

    /// The same journal, with `members` as its first configuration. The
    /// other nodes are spares.
    ///
    /// # Panics
    ///
    /// When `members` is empty or names a node that the journal does not
    /// have: a programmer error.
    #[must_use]
    pub fn with_members(mut self, members: impl IntoIterator<Item = NodeId>) -> Self {
        let members: BTreeSet<NodeId> = members.into_iter().collect();
        assert!(!members.is_empty(), "a configuration has a member");
        assert!(
            members.iter().all(|id| self.nodes.contains_key(id)),
            "a member is a node of the journal"
        );
        self.members = members.into_iter().collect();
        self
    }

    /// The nodes that are not in the first configuration.
    #[must_use]
    pub fn spares(&self) -> Vec<NodeId> {
        self.nodes
            .keys()
            .filter(|id| !self.members.contains(id))
            .copied()
            .collect()
    }

    /// Every task of the journal, with its address: the nodes, then the
    /// matchmakers. A program runs each of them once.
    #[must_use]
    pub fn tasks(&self) -> Vec<(Role, Address)> {
        let nodes = self
            .nodes
            .iter()
            .map(|(id, address)| (Role::Node(*id), address.clone()));
        let matchmakers = self
            .matchmakers
            .iter()
            .map(|(id, address)| (Role::Matchmaker(*id), address.clone()));
        nodes.chain(matchmakers).collect()
    }

    /// The address of `role`, if the journal has it.
    #[must_use]
    pub fn address(&self, role: Role) -> Option<&Address> {
        match role {
            Role::Node(id) => self.nodes.get(&id),
            Role::Matchmaker(id) => self.matchmakers.get(&id),
        }
    }

    /// The configuration of the core for node `id`: the members of the
    /// first configuration are its peers, every node of the journal is in
    /// its pool, and every matchmaker is in the bootstrap set. A storage of
    /// a node holds it from its creation, and gives it back at each boot
    /// (`paros_consensus::Storage::initial_state`).
    #[must_use]
    pub fn node_config(&self, id: NodeId) -> Config {
        let mut config = Config::new(id, self.journal).with_peers(self.members.iter().copied());
        config.nodes = self.nodes.keys().copied().collect();
        config.matchmakers = self.matchmakers.keys().copied().collect();
        config.matchmaker_pool = config.matchmakers.clone();
        config.assert_valid();
        config
    }

    /// The configuration of the core for matchmaker `id`.
    #[must_use]
    pub fn matchmaker_config(&self, id: MatchmakerId) -> MatchmakerConfig {
        MatchmakerConfig {
            id,
            bootstrap: self.matchmakers.keys().copied().collect(),
        }
    }
}
