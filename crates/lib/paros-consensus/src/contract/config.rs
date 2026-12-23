//! Static node configuration ([`Config`]).

use std::collections::BTreeMap;

use crate::journal::JournalId;
use crate::journal::state::WriterMode;
use crate::membership::{AcceptorConfig, Endpoint, MatchmakerId, QuorumSystem};
use crate::types::NodeId;

/// Static, immutable-for-this-instance configuration: who *I* am, the
/// **bootstrap** acceptor configuration, the pool of nodes that may ever be an
/// acceptor, and the matchmaker set (empty for plain Multi-Paxos).
///
/// Two deployments live in this one struct, told apart by `matchmakers`
/// (and, orthogonally, the configuration's proxy count says whether Phase 2
/// is delegated):
///
/// - **Plain Multi-Paxos** (`matchmakers` empty — the default, and permanent:
///   see the crate's `AGENTS.md`, *Plain Multi-Paxos is the `None` arm*): `peers` is the fixed
///   membership for the node's whole life, `nodes` is `peers` (or empty, which
///   means the same), and no matchmaking phase, matchmaker message, or extra
///   round trip ever exists.
/// - **Matchmaker Paxos** (`matchmakers` non-empty): `peers` is only the
///   configuration in force *before any ballot was registered*; every ballot
///   binds its own acceptor configuration through the matchmakers, drawn from
///   `nodes`, and the node tracks the configuration of the highest ballot it
///   has seen (`ColocatedNode::acceptors`). A node may be in `nodes` without being
///   in `peers` — a spare waiting to be added — and may be in `peers` and
///   later removed; either way it stays addressable, answers Phase 1 for the
///   ballots it took part in, and learns the chosen log as a replica.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Config {
    /// This node's identity.
    pub id: NodeId,
    /// The bootstrap acceptor configuration: the full membership before any
    /// reconfiguration. Sorted and deduplicated (a `Vec` keeps iteration
    /// deterministic without a map). On a plain deployment it *includes*
    /// `id`; on a matchmaker deployment a spare's `id` may sit outside it.
    pub peers: Vec<NodeId>,
    /// The quorum system election and decide consult. A value, so config-per-round
    /// reconfiguration is a data change, not a logic change.
    pub quorum_system: QuorumSystem,
    /// Every node that may ever be an acceptor — the addressable pool a
    /// reconfiguration draws from. Sorted and deduplicated, a superset of
    /// `peers` that includes `id`. Empty means "exactly `peers`", the plain
    /// deployment's shape.
    pub nodes: Vec<NodeId>,
    /// The **bootstrap** matchmaker set (generation 0). **Empty is plain
    /// Multi-Paxos**: no matchmaking phase runs and no reconfiguration is
    /// honored. Non-empty turns every campaign into matchmaking followed by a
    /// cross-configuration Phase 1. A matchmaker-set reconfiguration (#125)
    /// moves the node's *volatile* belief (`ColocatedNode::matchmaker_set`) to a
    /// later generation; this stays the set a fresh incarnation asks first.
    pub matchmakers: Vec<MatchmakerId>,
    /// Every matchmaker that may ever be in a matchmaker set — the pool a
    /// matchmaker-set reconfiguration draws from, a superset of
    /// `matchmakers`. Empty means "exactly `matchmakers`".
    pub matchmaker_pool: Vec<MatchmakerId>,
    /// How many **proxy leaders** the bootstrap configuration names (#142,
    /// Compartmentalized Paxos §3.1): `ProxyId(0..proxy_count)`. **Zero is
    /// the plain deployment**: every Phase 2 stays colocated on the leader,
    /// the `None` arm like an empty `matchmakers`. The count in force is the
    /// one of the configuration bound to the ballot
    /// ([`AcceptorConfig::proxy_count`], #754 (counts off the format
    /// marker)): a reconfiguration changes it, as a round change. It is
    /// **not recorded in the format marker** ([`Config::recorded`]), so a
    /// restart may name another bootstrap count; acceptors read counts only
    /// for wire checks, so safety never depends on them. Which process
    /// answers to a `ProxyId` is the driver's deployment map.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub proxy_count: usize,
    /// How many **replicas** the bootstrap configuration names (#144,
    /// Compartmentalized Paxos §3.3), each a [`crate::ReplicaNode`] that
    /// learns the chosen log, executes it, serves reads and answers the
    /// clients of one slot in `replica_count`, and each copy of a request
    /// ([`crate::contract::reply`]), but never votes. **Zero is the plain deployment**,
    /// the `None` arm like a zero `proxy_count`. As `proxy_count`: the count
    /// in force is the configuration's
    /// ([`AcceptorConfig::replica_count`]), and the format marker does not
    /// record it (#754).
    #[cfg_attr(feature = "serde", serde(skip))]
    pub replica_count: usize,
    /// How many **unbatchers** the deployment runs (Compartmentalized Paxos
    /// §4.2): the stateless roles a replica sends its result batches to, in
    /// turn ([`crate::contract::reply`]). Zero sends each reply straight to
    /// its client. Not recorded in the format marker, as `proxy_count`: no
    /// rule of safety reads it.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub unbatcher_count: usize,
    /// The journal this node serves (#184; the core knows no tenant, #1402):
    /// carried for assertions and tracing, never read by a protocol decision
    /// — the driver routes a message to its journal before the core sees it,
    /// and a client call naming any other journal is refused at the wire.
    /// A deployment draws one for every journal it serves (no id is fixed
    /// and none has a default); a node alone that routes nothing is given
    /// [`JournalId::UNSET`].
    pub journal: JournalId,
    /// Who may write the journal (#241, `docs/knowledge/concepts/writer-fence.md`): fixed
    /// when the journal is created and recorded with the rest of this
    /// configuration in the format marker, so a restart never changes it.
    /// [`WriterMode::Single`] is the default: a fresh configuration is the
    /// single-writer journal. The default does not make an older marker
    /// decode: a store formatted before this field is not migrated.
    #[cfg_attr(feature = "serde", serde(default))]
    pub writer_mode: WriterMode,
    /// The endpoint of each member of `peers`, or none (#1869 (pool
    /// refills)): the bootstrap configuration carries them
    /// ([`AcceptorConfig::endpoints`]), as each later configuration does.
    /// Recorded in the format marker with the rest of this configuration.
    #[cfg_attr(feature = "serde", serde(default))]
    pub endpoints: BTreeMap<NodeId, Endpoint>,
}

impl Config {
    /// Node `id` serving the journal `journal`, alone: no peers, a
    /// majority, nothing opt-in. There is no `Config::default`: a node and
    /// its journal id are always named (no id has a default); a sans-IO
    /// caller that routes nothing
    /// names [`JournalId::UNSET`] outright.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn new(id: NodeId, journal: JournalId) -> Self {
        let config = Self {
            id,
            peers: Vec::new(),
            quorum_system: QuorumSystem::default(),
            nodes: Vec::new(),
            matchmakers: Vec::new(),
            matchmaker_pool: Vec::new(),
            proxy_count: 0,
            replica_count: 0,
            unbatcher_count: 0,
            journal,
            writer_mode: WriterMode::Single,
            endpoints: BTreeMap::new(),
        };
        // A fresh configuration is the plain deployment: every opt-in is off.
        assert!(
            !config.has_matchmakers(),
            "a fresh configuration names no matchmaker"
        );
        assert!(!config.has_proxies(), "a fresh configuration runs no proxy");
        assert!(
            !config.has_replicas(),
            "a fresh configuration runs no replica tier"
        );
        config
    }

    /// This configuration with `peers` as its bootstrap membership, sorted
    /// and deduplicated: the order a boot needs
    /// ([`crate::ColocatedNode::new`] refuses another one). The caller can
    /// name the members in any order.
    ///
    /// ```
    /// use paros_consensus::journal::JournalId;
    /// use paros_consensus::{Config, NodeId};
    ///
    /// let config = Config::new(NodeId(2), JournalId::UNSET)
    ///     .with_peers([NodeId(3), NodeId(1), NodeId(2), NodeId(1)]);
    /// assert_eq!(config.peers, [NodeId(1), NodeId(2), NodeId(3)]);
    /// ```
    ///
    /// # Panics
    ///
    /// If the result is not sorted and deduplicated: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn with_peers(mut self, peers: impl IntoIterator<Item = NodeId>) -> Self {
        self.peers = peers.into_iter().collect();
        self.peers.sort_unstable();
        self.peers.dedup();
        assert!(
            self.peers.windows(2).all(|w| w[0] < w[1]),
            "a bootstrap membership is sorted and deduplicated"
        );
        self
    }

    /// The bootstrap acceptor configuration: `peers` under `quorum_system`,
    /// with the role counts and the endpoints of this configuration.
    ///
    /// # Panics
    ///
    /// As [`AcceptorConfig::new`], [`AcceptorConfig::with_counts`] and
    /// [`AcceptorConfig::with_endpoints`].
    #[must_use]
    pub(crate) fn bootstrap(&self) -> AcceptorConfig {
        AcceptorConfig::new(self.peers.clone(), self.quorum_system)
            .with_counts(self.proxy_count, self.replica_count)
            .with_endpoints(self.endpoints.clone())
    }

    /// This configuration as the format marker records it (#754 (counts off
    /// the format marker)): the counts cleared (proxies, replicas and
    /// unbatchers), every other field unchanged.
    /// A store is formatted with it, and a boot compares the marker with the
    /// operator's configuration through it, so a count change never refuses
    /// a restart.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn recorded(&self) -> Self {
        let mut recorded = self.clone();
        recorded.proxy_count = 0;
        recorded.replica_count = 0;
        recorded.unbatcher_count = 0;
        assert!(
            !recorded.has_proxies() && !recorded.has_replicas(),
            "the format marker records no count"
        );
        recorded
    }

    /// The addressable pool: `nodes`, or `peers` when `nodes` is empty.
    #[must_use]
    pub fn pool(&self) -> &[NodeId] {
        if self.nodes.is_empty() {
            &self.peers
        } else {
            &self.nodes
        }
    }

    /// Whether this deployment names matchmakers (the opt-in that enables
    /// matchmaking and reconfiguration).
    #[must_use]
    pub fn has_matchmakers(&self) -> bool {
        !self.matchmakers.is_empty()
    }

    /// Whether the bootstrap configuration runs proxy leaders (the opt-in
    /// that delegates Phase 2, #142).
    #[must_use]
    pub(crate) fn has_proxies(&self) -> bool {
        self.proxy_count > 0
    }

    /// Whether the bootstrap configuration runs a replica tier (#144).
    #[must_use]
    pub(crate) fn has_replicas(&self) -> bool {
        self.replica_count > 0
    }

    /// The matchmaker pool: `matchmaker_pool`, or `matchmakers` when empty.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn matchmaker_pool(&self) -> &[MatchmakerId] {
        let pool = if self.matchmaker_pool.is_empty() {
            &self.matchmakers
        } else {
            &self.matchmaker_pool
        };
        if self.has_matchmakers() {
            assert!(
                !pool.is_empty(),
                "a matchmaker deployment has a matchmaker pool"
            );
        }
        pool
    }

    /// Checks the shape that every deployment of this configuration relies
    /// on, as [`crate::Limits::assert_valid`] checks the pages. Quorum
    /// arithmetic, `contains` and broadcast all binary-search strictly sorted,
    /// deduplicated memberships: a duplicated peer silently inflates a quorum.
    /// [`Config::new`] builds a configuration with no peers on purpose (the
    /// builder fills it in), so a driver calls this once the configuration is
    /// complete; [`crate::ColocatedNode::new`] and [`crate::ReplicaNode::new`]
    /// call it at boot. What a deployment adds on its own id (a node is in
    /// the pool, a replica is not) stays with that deployment.
    ///
    /// # Panics
    ///
    /// Each assertion names the field that is wrong: an empty, unsorted or
    /// duplicated membership, a bootstrap membership or matchmaker set that
    /// leaves its pool, labels that do not match the membership, or a
    /// bootstrap configuration that its quorum system does not admit.
    pub fn assert_valid(&self) {
        assert!(
            !self.peers.is_empty(),
            "Config::peers is empty: the bootstrap membership names at least one acceptor (Config::with_peers)"
        );
        assert!(
            self.peers.windows(2).all(|w| w[0] < w[1]),
            "Config::peers is not sorted and deduplicated (Config::with_peers sorts it)"
        );
        assert!(
            self.nodes.windows(2).all(|w| w[0] < w[1]),
            "Config::nodes is not sorted and deduplicated"
        );
        assert!(
            self.matchmakers.windows(2).all(|w| w[0] < w[1]),
            "Config::matchmakers is not sorted and deduplicated"
        );
        assert!(
            self.matchmaker_pool.windows(2).all(|w| w[0] < w[1]),
            "Config::matchmaker_pool is not sorted and deduplicated"
        );
        assert!(
            self.peers
                .iter()
                .all(|p| self.pool().binary_search(p).is_ok()),
            "Config::peers names a node outside Config::nodes: the bootstrap membership is drawn from the node pool"
        );
        assert!(
            self.matchmakers
                .iter()
                .all(|m| self.matchmaker_pool().binary_search(m).is_ok()),
            "the bootstrap matchmaker set is drawn from the matchmaker pool"
        );
        assert!(
            AcceptorConfig::try_new(self.peers.clone(), self.quorum_system).is_ok(),
            "Config::quorum_system does not admit Config::peers"
        );
        assert!(
            self.endpoints.is_empty() || self.endpoints.keys().eq(self.peers.iter()),
            "Config::endpoints names one endpoint for each member of Config::peers, or none"
        );
    }
}

#[cfg(test)]
mod tests;
