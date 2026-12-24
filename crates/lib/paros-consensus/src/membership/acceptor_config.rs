use std::collections::{BTreeMap, BTreeSet};

#[cfg(doc)]
use super::MatchmakerSet;
use super::quorum_system::counted;
use super::{Endpoint, MAX_ROLE_COUNT, ProxyId, QuorumSystem, ShapeError};
use crate::types::{NodeId, Slot, fnv1a};

/// The acceptors that a read which names no row goes past
/// ([`AcceptorConfig::read_row`]).
#[derive(Clone, Debug)]
pub(crate) struct Avoided<Id> {
    /// Refused on the basis of the reader: they count in no round on it.
    pub(crate) refused: BTreeSet<Id>,
    /// Gave no answer lately, and can still answer.
    pub(crate) silent: BTreeSet<Id>,
}

impl<Id> Default for Avoided<Id> {
    fn default() -> Self {
        Self {
            refused: BTreeSet::new(),
            silent: BTreeSet::new(),
        }
    }
}

/// An acceptor configuration as registered with a matchmaker: a membership
/// plus the quorum system in force over it — [`crate::Config`] minus the
/// per-node `id`. The core never interprets it beyond storing and reporting it;
/// the leader-side matchmaking phase is what runs Phase 1 against it.
///
/// Generic over the **acceptor identity**, defaulting to [`NodeId`]: the
/// acceptor pool of a paros cluster is named by node ids, and the one other
/// deployment in the core — the matchmaker-set handover's single decree,
/// whose acceptors are the matchmakers of `M_g` — is an
/// `AcceptorConfig<MatchmakerId>`. Nothing here depends on what an identity
/// *is*, only that it sorts.
///
/// **Every field is private and [`AcceptorConfig::new`] is the only way to
/// build one**, deserialisation included (see `SerdeAcceptorConfig`). The
/// membership is a sorted, deduplicated [`Vec`] that
/// [`AcceptorConfig::contains`] and every quorum predicate binary-search:
/// an unsorted or duplicated vector would not fail, it would make a quorum
/// tally *silently miscount*, which is the one failure mode a consensus
/// membership must not have. Only `new` normalizes, so only `new` may
/// construct.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(
        try_from = "SerdeAcceptorConfig<Id>",
        bound(
            serialize = "Id: serde::Serialize",
            deserialize = "Id: Copy + Ord + serde::Deserialize<'de>"
        )
    )
)]
pub struct AcceptorConfig<Id = NodeId> {
    /// The full membership, sorted and deduplicated (a [`Vec`] keeps iteration
    /// deterministic without a map).
    members: Vec<Id>,
    /// The quorum system election and decide consult over `members`.
    quorum_system: QuorumSystem,
    /// How many **proxy leaders** this configuration's leader delegates
    /// Phase 2 to (#142, Compartmentalized Paxos §3.1): `ProxyId(0..proxies)`.
    /// Zero runs every Phase 2 on the leader, the plain arm. Bound to the
    /// ballot like the membership (#754 (counts off the format marker)), so
    /// a change of the count is a round change. An acceptor reads it only
    /// for wire checks: what is chosen never depends on it.
    proxies: usize,
    /// How many **replicas** learn this configuration's log beside its
    /// acceptors (#144, Compartmentalized Paxos §3.3). Zero is the plain
    /// arm. Bound to the ballot like `proxies` (#754). The replica `slot %
    /// replicas` answers the clients of a slot (the `replica_node` module
    /// doc).
    replicas: usize,
    /// `f`, the failures this configuration is built to survive
    /// (Compartmentalized Paxos §2.3, §3.1, §3.2): a grid has
    /// `rows, cols >= f + 1`, a majority `2f + 1` members or more, and a
    /// proxy or replica tier `f + 1` members or more (or none). Bound to the
    /// ballot like the counts. By default what the quorum system tolerates
    /// at this size, so `f + 1` learners outlive every loss that a quorum
    /// outlives ([`AcceptorConfig::try_with_failures`] sets a lower one).
    failures: usize,
    /// The **endpoint** of each member, in the order of `members`, or none
    /// (#1869 (pool refills)): where the deployment above the core reaches
    /// a member. A configuration names its members with their endpoints,
    /// so the matchmakers record them with the configuration (MMP §3.2:
    /// a configuration names its acceptors), and a node that learns a
    /// configuration learns how to reach its members. The core never
    /// decides on an endpoint: it stores, compares and carries it. Empty on
    /// plain Multi-Paxos and in a deployment that resolves ids itself.
    endpoints: Vec<Endpoint>,
}

/// The derived shape, with `endpoints` only when the configuration names
/// them: a configuration with no endpoint prints as it did before they
/// existed, so a trace or a digest of one does not change.
impl<Id: std::fmt::Debug> std::fmt::Debug for AcceptorConfig<Id> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut out = f.debug_struct("AcceptorConfig");
        out.field("members", &self.members)
            .field("quorum_system", &self.quorum_system)
            .field("proxies", &self.proxies)
            .field("replicas", &self.replicas)
            .field("failures", &self.failures);
        if !self.endpoints.is_empty() {
            out.field("endpoints", &self.endpoints);
        }
        out.finish()
    }
}

/// The wire shape [`AcceptorConfig`] deserialises through, so a serialized
/// configuration is normalized by [`AcceptorConfig::new`] exactly like a
/// constructed one and no path can produce an unsorted membership.
#[cfg(feature = "serde")]
#[derive(serde::Deserialize)]
struct SerdeAcceptorConfig<Id> {
    members: Vec<Id>,
    quorum_system: QuorumSystem,
    #[serde(default)]
    proxies: usize,
    #[serde(default)]
    replicas: usize,
    /// The same `usize` that the derived `Serialize` writes, so a binary
    /// format (postcard) reads back what it wrote. A text input without
    /// the field gets [`NO_FAILURES_FIELD`] and the default `f`.
    #[serde(default = "no_failures_field")]
    failures: usize,
    #[serde(default)]
    endpoints: Vec<Endpoint>,
}

/// What a serialized configuration with no `failures` field reads as: no
/// constructed configuration has this `f`, since `f` is below the member
/// count.
#[cfg(feature = "serde")]
const NO_FAILURES_FIELD: usize = usize::MAX;

#[cfg(feature = "serde")]
fn no_failures_field() -> usize {
    NO_FAILURES_FIELD
}

#[cfg(feature = "serde")]
impl<Id: Copy + Ord> TryFrom<SerdeAcceptorConfig<Id>> for AcceptorConfig<Id> {
    type Error = ShapeError;

    /// A configuration off the wire is an input: a malformed one is refused
    /// with a decode error, never a panic.
    fn try_from(wire: SerdeAcceptorConfig<Id>) -> Result<Self, ShapeError> {
        if !wire.endpoints.is_empty() && wire.endpoints.len() != wire.members.len() {
            return Err(ShapeError::EndpointsNotOnePerMember);
        }
        let endpoints: BTreeMap<Id, Endpoint> =
            wire.members.iter().copied().zip(wire.endpoints).collect();
        let config = Self::try_new(wire.members, wire.quorum_system)?;
        let config = if wire.failures == NO_FAILURES_FIELD {
            config
        } else {
            config.try_with_failures(wire.failures)?
        };
        config
            .try_with_counts(wire.proxies, wire.replicas)?
            .try_with_endpoints(endpoints)
    }
}

impl AcceptorConfig<NodeId> {
    /// Fold every field that `PartialEq` reads into the FNV-1a `hash`: the
    /// members, the quorum system, the counts, `f` and the endpoints. Two
    /// equal configurations fold the same; the digest of a registry page
    /// rests on it ([`crate::matchmaker::JournalRegistry::digest`]).
    #[must_use]
    pub(crate) fn fold_digest(&self, hash: u64) -> u64 {
        let word = |hash: u64, n: usize| {
            fnv1a(
                hash,
                &u64::try_from(n).expect("a count fits in u64").to_le_bytes(),
            )
        };
        let mut hash = word(hash, self.members.len());
        for member in &self.members {
            hash = fnv1a(hash, &member.0.to_le_bytes());
        }
        hash = match self.quorum_system {
            QuorumSystem::Majority => word(hash, 0),
            QuorumSystem::Grid { rows, cols } => word(word(word(hash, 1), rows), cols),
        };
        hash = word(word(word(hash, self.proxies), self.replicas), self.failures);
        hash = word(hash, self.endpoints.len());
        for endpoint in &self.endpoints {
            hash = fnv1a(word(hash, endpoint.0.len()), &endpoint.0);
        }
        hash
    }
}

impl<Id: Copy + Ord> AcceptorConfig<Id> {
    /// A configuration over `members` (sorted and deduplicated here) under
    /// `quorum_system`: [`AcceptorConfig::try_new`] for a value the program
    /// builds itself.
    ///
    /// # Panics
    ///
    /// If [`AcceptorConfig::try_new`] refuses it: a membership with no
    /// acceptor, or a quorum system the membership does not admit
    /// ([`AcceptorConfig::is_well_formed`]). The panic text is the
    /// [`ShapeError`]'s rule.
    #[must_use]
    pub fn new(members: Vec<Id>, quorum_system: QuorumSystem) -> Self {
        Self::try_new(members, quorum_system).unwrap_or_else(|e| panic!("{e}"))
    }

    /// A configuration over `members` (sorted and deduplicated here) under
    /// `quorum_system`, or the rule it breaks. The form for an input: a
    /// configuration from the wire or from an operator.
    ///
    /// # Errors
    ///
    /// [`ShapeError::NoMember`] if `members` is empty: no quorum can form.
    /// [`ShapeError::QuorumNotAdmitted`] if the quorum system does not admit
    /// the membership ([`QuorumSystem::admits`]).
    ///
    /// # Panics
    ///
    /// If a built configuration breaks a postcondition (a programmer error).
    pub fn try_new(mut members: Vec<Id>, quorum_system: QuorumSystem) -> Result<Self, ShapeError> {
        members.sort_unstable();
        members.dedup();
        Self::build(members, quorum_system)
    }

    /// The one place a configuration is assembled, from a sorted and
    /// deduplicated membership.
    fn build(members: Vec<Id>, quorum_system: QuorumSystem) -> Result<Self, ShapeError> {
        if members.is_empty() {
            return Err(ShapeError::NoMember);
        }
        let tolerated = quorum_system.tolerated_failures(members.len());
        let config = Self {
            members,
            quorum_system,
            proxies: 0,
            replicas: 0,
            failures: tolerated,
            endpoints: Vec::new(),
        };
        if !config.is_well_formed() {
            return Err(ShapeError::QuorumNotAdmitted);
        }
        // Both quorums fit the membership. That they meet is a property of
        // the two quorum systems themselves (`QuorumSystem`), checked by
        // brute force in its tests and by `301b57d:specs/tla/grid/GridCheck.tla`.
        let n = config.members.len();
        assert!(
            config.quorum_system.phase1_quorum_size(n) <= n,
            "a Phase-1 quorum fits the membership"
        );
        assert!(
            config.quorum_system.phase2_quorum_size(n) <= n,
            "a Phase-2 quorum fits the membership"
        );
        Ok(config)
    }

    /// Whether this configuration can be run at all: at least one acceptor, a
    /// membership that is sorted and deduplicated, and a quorum system the
    /// membership admits ([`QuorumSystem::admits`]: each phase's quorum
    /// between one acceptor and the whole membership — any non-empty
    /// membership for a majority, and for a grid a layout of two rows and two
    /// columns or more that tiles the membership, `rows * cols == n`; the two
    /// phases' quorums then meet by construction), and no
    /// role deployed alone (a proxy or replica count of one). This
    /// is the invariant
    /// [`AcceptorConfig::new`] establishes — asserted there, once, since it
    /// is the only constructor (deserialisation included) — and every quorum
    /// predicate relies on it without re-checking; it is public so a reader
    /// can see exactly what a constructed configuration guarantees.
    ///
    /// The ordering clause is not cosmetic and matches
    /// `MatchmakerSet::is_well_formed`: [`AcceptorConfig::contains`]
    /// binary-searches the membership, so an unsorted or duplicated vector —
    /// which only [`AcceptorConfig::new`] normalizes — would make a quorum
    /// tally *silently* miscount rather than fail.
    #[must_use]
    pub fn is_well_formed(&self) -> bool {
        let n = self.members.len();
        let tier_ok = |count: usize| count == 0 || (count >= 2 && count > self.failures);
        self.quorum_system.admits(n)
            && self.members.windows(2).all(|w| w[0] < w[1])
            && self.failures <= self.quorum_system.tolerated_failures(n)
            && tier_ok(self.proxies)
            && tier_ok(self.replicas)
            && (self.endpoints.is_empty() || self.endpoints.len() == n)
    }

    /// Whether `voters` hold a **Phase-1** quorum of this configuration —
    /// the promises an election or a CTRL repair probe must gather before it
    /// concludes anything about what an earlier ballot could have chosen. A
    /// voter outside the membership never counts.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn has_phase1_quorum(&self, voters: &BTreeSet<Id>) -> bool {
        let quorum = self.quorum_system.is_phase1_quorum(&self.members, voters);
        if quorum {
            assert!(
                counted(&self.members, voters)
                    >= self.quorum_system.phase1_quorum_size(self.members.len()),
                "a Phase-1 quorum counts at least the Phase-1 quorum size"
            );
        }
        quorum
    }

    /// Whether `answered` holds a Phase-1 quorum of this configuration and
    /// misses no more members than its quorum system tolerates failures
    /// ([`QuorumSystem::tolerated_failures`]): the members that did not
    /// answer may all be lost, and the configuration still holds a
    /// Phase-1 quorum (a whole row of a grid) and a Phase-2 quorum (a
    /// whole column of a grid). Under a majority this is a majority. A voter outside the membership never
    /// counts.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn tolerates_silence_of_the_rest(&self, answered: &BTreeSet<Id>) -> bool {
        let members = self.members.len();
        let silent = members - counted(&self.members, answered);
        let tolerates = self.has_phase1_quorum(answered)
            && silent <= self.quorum_system.tolerated_failures(members);
        if self.quorum_system == QuorumSystem::Majority {
            assert!(
                tolerates == self.has_phase1_quorum(answered),
                "under a majority the rest may be silent exactly when a majority answered"
            );
        }
        tolerates
    }

    /// Whether `voters` **seal** this configuration for an election —
    /// [`QuorumSystem::is_phase1_seal`] over it: a Phase-1 quorum and, on a
    /// full-column grid, one voter in each row (decision 31, #1209).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn has_phase1_seal(&self, voters: &BTreeSet<Id>) -> bool {
        let seal = self.quorum_system.is_phase1_seal(&self.members, voters);
        if seal {
            assert!(
                self.has_phase1_quorum(voters),
                "a seal holds a Phase-1 quorum"
            );
        }
        seal
    }

    /// Whether `voters` hold a **Phase-1** quorum of this configuration in
    /// `row` — [`QuorumSystem::is_phase1_quorum_in`] over it: the form a
    /// quorum read asks, by the row it was addressed to.
    ///
    /// # Panics
    ///
    /// If a row is named under a majority.
    #[must_use]
    pub(crate) fn has_phase1_quorum_in(&self, voters: &BTreeSet<Id>, row: Option<usize>) -> bool {
        let quorum = self
            .quorum_system
            .is_phase1_quorum_in(&self.members, voters, row);
        if quorum {
            assert!(
                counted(&self.members, voters)
                    >= self.quorum_system.phase1_quorum_size(self.members.len()),
                "a Phase-1 quorum counts at least the Phase-1 quorum size"
            );
        }
        quorum
    }

    /// The row a quorum read with token `ctx` is addressed to under this
    /// configuration — `QuorumSystem::row_of`: `ctx % rows` on a grid,
    /// `None` otherwise.
    ///
    /// # Panics
    ///
    /// If an assertion of `QuorumSystem::row_of` fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub fn row_of(&self, ctx: u64) -> Option<usize> {
        self.quorum_system.row_of(ctx)
    }

    /// The row a quorum read with token `ctx` goes to when its reader names
    /// `chosen` ([`QuorumSystem::read_row`]) and it goes past the acceptors of
    /// `avoided`. A named row stands, and so does
    /// the default row while its other members hold a Phase-1 quorum. Else
    /// `ctx` picks one of the rows where they do, so that the reads of a
    /// stopped row spread over the others; the default row when there is
    /// none. A silent acceptor can still answer, and one that refused cannot
    /// count: a row with a silent one is taken only when every row that the
    /// refusals leave has one.
    ///
    /// # Panics
    ///
    /// If an assertion of [`QuorumSystem::read_row`] fails: a programmer
    /// error, never an operating condition.
    #[must_use]
    pub(crate) fn read_row(
        &self,
        ctx: u64,
        chosen: Option<usize>,
        avoided: &Avoided<Id>,
    ) -> Option<usize> {
        let first = self.quorum_system.read_row(ctx, chosen);
        let QuorumSystem::Grid { rows, .. } = self.quorum_system else {
            return first;
        };
        let Avoided { refused, silent } = avoided;
        if first == chosen || (refused.is_empty() && silent.is_empty()) {
            return first;
        }
        let none = BTreeSet::new();
        for silent in [silent, &none] {
            let members = self.members.iter().copied();
            let answers: BTreeSet<Id> = members
                .filter(|id| !refused.contains(id) && !silent.contains(id))
                .collect();
            let whole = |row: &Option<usize>| self.has_phase1_quorum_in(&answers, *row);
            if whole(&first) {
                return first;
            }
            let open: Vec<Option<usize>> = (0..rows).map(Some).filter(whole).collect();
            if !open.is_empty() {
                // The tokens of one stopped row are equal modulo `rows`: the
                // quotient tells them apart.
                let pick = usize::try_from(ctx / rows as u64 % open.len() as u64);
                return open[pick.expect("a row index fits")];
            }
        }
        first
    }

    /// Whether `node` is an acceptor a Phase-1 message in `row` is addressed
    /// to — `QuorumSystem::is_phase1_addressee` over this membership. With
    /// no row, exactly [`AcceptorConfig::contains`].
    ///
    /// # Panics
    ///
    /// If a row is named under a majority.
    #[must_use]
    pub fn is_phase1_addressee(&self, node: Id, row: Option<usize>) -> bool {
        let addressee = self
            .quorum_system
            .is_phase1_addressee(&self.members, &node, row);
        // Only a member is ever addressed.
        if addressee {
            assert!(self.contains(node), "a Phase-1 addressee is a member");
        }
        addressee
    }

    /// The acceptors a Phase-1 message in `row` addresses, out of this
    /// membership — `QuorumSystem::phase1_addressees` over it.
    ///
    /// # Panics
    ///
    /// If a row is named under a majority.
    #[must_use]
    pub fn phase1_addressees(&self, row: Option<usize>) -> Vec<Id> {
        let addressees = self.quorum_system.phase1_addressees(&self.members, row);
        assert!(
            addressees.iter().all(|a| self.is_phase1_addressee(*a, row)),
            "a Phase-1 fan-out addresses exactly the row's members"
        );
        addressees
    }

    /// Whether `voters` hold a **Phase-2** quorum of this configuration — the
    /// accepts that choose a value, and every claim that rests on one: a
    /// leader's standing authority (`CheckQuorum`) and the GC fence's
    /// custody claim. A voter outside the membership never
    /// counts. Under a grid, *any* full column; a round addressed to one
    /// column is judged by [`AcceptorConfig::has_phase2_quorum_in`].
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn has_phase2_quorum(&self, voters: &BTreeSet<Id>) -> bool {
        let quorum = self.quorum_system.is_phase2_quorum(&self.members, voters);
        if quorum {
            assert!(
                counted(&self.members, voters)
                    >= self.quorum_system.phase2_quorum_size(self.members.len()),
                "a Phase-2 quorum counts at least the Phase-2 quorum size"
            );
        }
        quorum
    }

    /// Whether `voters` hold a **Phase-2** quorum of this configuration in
    /// `column` — `QuorumSystem::is_phase2_quorum_in` over it: the form a
    /// decision asks, by the column its round was addressed to.
    ///
    /// # Panics
    ///
    /// If a column is named under a majority.
    #[must_use]
    pub fn has_phase2_quorum_in(&self, voters: &BTreeSet<Id>, column: Option<usize>) -> bool {
        let quorum = self
            .quorum_system
            .is_phase2_quorum_in(&self.members, voters, column);
        if quorum {
            assert!(
                counted(&self.members, voters)
                    >= self.quorum_system.phase2_quorum_size(self.members.len()),
                "a Phase-2 quorum counts at least the Phase-2 quorum size"
            );
        }
        quorum
    }

    /// The column the `Phase2a` of `slot` at a ballot of round `round` is
    /// addressed to under this configuration: on a grid, column
    /// `(k / p) % cols` of the pair index `k = slot + round`, with `p` the
    /// proxy count (1 without proxies); `None` under a majority. The proxy
    /// of the same `Phase2a` is `k % p` ([`AcceptorConfig::proxy_of`]).
    ///
    /// The paper draws the proxy of each `Phase2a` at random (SRSM §3.1),
    /// and frankenpaxos's proxy draws the column; the core has no random
    /// source, so it derives both from the slot and the ballot (D1 of
    /// `docs/design/paper-departures.md`). Consecutive slots of one ballot
    /// walk the pairs round robin, which spreads a stream of commands evenly
    /// (the paper's `1 / w` per acceptor). A new round of the leader moves
    /// each slot to the next pair, so in `p * cols` rounds a slot meets
    /// every proxy with every column: a slot that a down proxy or a down
    /// acceptor holds reaches a live pair at a later round (`Recover`,
    /// `node/recover.rs`). The leader can leave this rule: for another proxy,
    /// for `p * cols` rounds at a time (`node/proxies.rs`), and for another
    /// column while this one is late (`node/columns.rs`). So the
    /// delegation of a round carries its column. The sum `slot + round` wraps at `u64::MAX`; a log and a round
    /// counter that both come near `2^63` are out of reach, so the walk
    /// through the pairs holds for every reachable slot and round.
    /// `301b57d:specs/tla/grid-recover/` checks the rule, and its controls that
    /// a counter that moves on each `Phase2a`, as frankenpaxos counts its
    /// proxies, a pair that moves the proxy and the column in lock step, or
    /// a pair fixed by the slot, can keep one slot on a dead pair.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn column_of(&self, slot: Slot, round: u64) -> Option<usize> {
        let proxies = u64::try_from(self.proxy_count().max(1)).unwrap_or(u64::MAX);
        let column = self
            .quorum_system
            .column_of(slot.0.wrapping_add(round) / proxies);
        // A slot's column is one of this configuration's, and it holds a
        // whole Phase-2 quorum.
        if let Some(column) = column {
            assert!(
                !self.phase2_addressees(Some(column)).is_empty(),
                "a slot's column has members"
            );
        }
        column
    }

    /// Whether a Phase-2 round can name `column` under this configuration:
    /// one of the columns of a grid, or `None` under a majority.
    #[must_use]
    pub(crate) fn has_column(&self, column: Option<usize>) -> bool {
        match self.quorum_system {
            QuorumSystem::Grid { cols, .. } => column.is_some_and(|column| column < cols),
            QuorumSystem::Majority => column.is_none(),
        }
    }

    /// The pairs of a proxy and a column, `p * cols`: a slot meets each of
    /// them once in that many rounds ([`AcceptorConfig::column_of`]).
    pub(crate) fn pairs(&self) -> u64 {
        let pairs = self.proxy_count().max(1) * self.quorum_system.columns();
        u64::try_from(pairs).expect("a count fits a u64")
    }

    /// The proxy the pair rule gives the `Phase2a` of `slot` at a ballot of
    /// round `round` under this configuration: `(slot + round) % p`, `None`
    /// on a deployment without proxies ([`AcceptorConfig::column_of`] has
    /// the rule). In half of the rounds the leader hands the slot to another
    /// one when that one is behind (`node/proxies.rs`).
    #[must_use]
    pub fn proxy_of(&self, slot: Slot, round: u64) -> Option<ProxyId> {
        ProxyId::of(slot, round, self.proxy_count())
    }

    /// Whether `node` is an acceptor a Phase-2 message in `column` is
    /// addressed to — `QuorumSystem::is_phase2_addressee` over this
    /// membership. With no column, exactly [`AcceptorConfig::contains`].
    ///
    /// # Panics
    ///
    /// If a column is named under a majority.
    #[must_use]
    pub fn is_phase2_addressee(&self, node: Id, column: Option<usize>) -> bool {
        let addressee = self
            .quorum_system
            .is_phase2_addressee(&self.members, &node, column);
        if addressee {
            assert!(self.contains(node), "a Phase-2 addressee is a member");
        }
        addressee
    }

    /// The acceptors a Phase-2 message in `column` addresses, out of this
    /// membership — `QuorumSystem::phase2_addressees` over it.
    ///
    /// # Panics
    ///
    /// If a column is named under a majority.
    #[must_use]
    pub fn phase2_addressees(&self, column: Option<usize>) -> Vec<Id> {
        let addressees = self.quorum_system.phase2_addressees(&self.members, column);
        assert!(
            addressees
                .iter()
                .all(|a| self.is_phase2_addressee(*a, column)),
            "a Phase-2 fan-out addresses exactly the column's members"
        );
        addressees
    }

    /// The membership, sorted and deduplicated.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn members(&self) -> &[Id] {
        // The membership every predicate binary-searches: non-empty, sorted
        // and deduplicated (`AcceptorConfig::new`).
        assert!(
            !self.members.is_empty(),
            "a configuration names an acceptor"
        );
        &self.members
    }

    /// This configuration with `proxies` proxy leaders and `replicas`
    /// replicas, every other field unchanged (#754 (counts off the format
    /// marker)). Two configurations that differ only in a count are two
    /// configurations, so a count change is a round change.
    ///
    /// # Panics
    ///
    /// If a count is above [`MAX_ROLE_COUNT`] or is one
    /// ([`AcceptorConfig::try_with_counts`]).
    #[must_use]
    pub fn with_counts(self, proxies: usize, replicas: usize) -> Self {
        self.try_with_counts(proxies, replicas)
            .unwrap_or_else(|e| panic!("{e}"))
    }

    /// [`AcceptorConfig::with_counts`] for an input: the counts of a
    /// configuration from the wire or from an operator.
    ///
    /// # Errors
    ///
    /// [`ShapeError::RoleCountOverCap`] if a count is above
    /// [`MAX_ROLE_COUNT`]; [`ShapeError::RoleCountOfOne`] if a count is one;
    /// [`ShapeError::RoleCountBelowFailures`] if a count is `f` or less:
    /// Compartmentalized Paxos deploys at least `f + 1` proxy leaders (§3.1)
    /// and at least `f + 1` replicas (§2.3). Zero stays legal: the role is
    /// then colocated with the node, or absent.
    ///
    /// # Panics
    ///
    /// If the counted configuration is not well formed (a programmer error:
    /// the counts do not touch the membership or the quorum system).
    pub fn try_with_counts(mut self, proxies: usize, replicas: usize) -> Result<Self, ShapeError> {
        if proxies > MAX_ROLE_COUNT || replicas > MAX_ROLE_COUNT {
            return Err(ShapeError::RoleCountOverCap);
        }
        if proxies == 1 || replicas == 1 {
            return Err(ShapeError::RoleCountOfOne);
        }
        if [proxies, replicas]
            .iter()
            .any(|&count| count != 0 && count <= self.failures)
        {
            return Err(ShapeError::RoleCountBelowFailures);
        }
        self.proxies = proxies;
        self.replicas = replicas;
        assert!(
            self.is_well_formed(),
            "naming the counts keeps a configuration well formed"
        );
        Ok(self)
    }

    /// This configuration built to survive `f` failures, every other field
    /// unchanged. Two configurations that differ only in `f` are two
    /// configurations, so a change of `f` is a round change.
    ///
    /// # Panics
    ///
    /// If [`AcceptorConfig::try_with_failures`] refuses it.
    #[must_use]
    pub fn with_failures(self, f: usize) -> Self {
        self.try_with_failures(f).unwrap_or_else(|e| panic!("{e}"))
    }

    /// [`AcceptorConfig::with_failures`] for an input.
    ///
    /// # Errors
    ///
    /// [`ShapeError::FailuresNotTolerated`] if the quorum system does not
    /// survive `f` failures ([`QuorumSystem::tolerated_failures`]: a grid
    /// needs `rows, cols >= f + 1`, a majority `2f + 1` members);
    /// [`ShapeError::RoleCountBelowFailures`] if a proxy or replica tier has
    /// `f` members or fewer.
    ///
    /// # Panics
    ///
    /// If the configuration is not well formed afterwards (a programmer
    /// error).
    pub fn try_with_failures(mut self, f: usize) -> Result<Self, ShapeError> {
        if f > self.quorum_system.tolerated_failures(self.members.len()) {
            return Err(ShapeError::FailuresNotTolerated);
        }
        if [self.proxies, self.replicas]
            .iter()
            .any(|&count| count != 0 && count <= f)
        {
            return Err(ShapeError::RoleCountBelowFailures);
        }
        self.failures = f;
        assert!(
            self.is_well_formed(),
            "naming f keeps a configuration well formed"
        );
        Ok(self)
    }

    /// `f`, the failures this configuration is built to survive.
    #[must_use]
    pub fn failures(&self) -> usize {
        self.failures
    }

    /// This configuration with the endpoint of each member, every other
    /// field unchanged. Two configurations that differ only in an endpoint
    /// are two configurations.
    ///
    /// # Panics
    ///
    /// If [`AcceptorConfig::try_with_endpoints`] refuses it.
    #[must_use]
    pub fn with_endpoints(self, endpoints: BTreeMap<Id, Endpoint>) -> Self {
        self.try_with_endpoints(endpoints)
            .unwrap_or_else(|e| panic!("{e}"))
    }

    /// [`AcceptorConfig::with_endpoints`] for an input: the endpoints of a
    /// configuration from the wire or from an operator. An empty map names
    /// no endpoint.
    ///
    /// # Errors
    ///
    /// [`ShapeError::EndpointsNotOnePerMember`] if `endpoints` is not empty
    /// and its keys are not exactly the members.
    ///
    /// # Panics
    ///
    /// If the configuration is not well formed afterwards (a programmer
    /// error: the endpoints do not touch the membership).
    pub fn try_with_endpoints(
        mut self,
        endpoints: BTreeMap<Id, Endpoint>,
    ) -> Result<Self, ShapeError> {
        if !endpoints.is_empty() && !endpoints.keys().copied().eq(self.members.iter().copied()) {
            return Err(ShapeError::EndpointsNotOnePerMember);
        }
        self.endpoints = endpoints.into_values().collect();
        assert!(
            self.is_well_formed(),
            "naming the endpoints keeps a configuration well formed"
        );
        Ok(self)
    }

    /// The endpoint of `member`: `None` if it is not a member, or if this
    /// configuration names no endpoint.
    #[must_use]
    pub fn endpoint(&self, member: Id) -> Option<&Endpoint> {
        let index = self.members.binary_search(&member).ok()?;
        self.endpoints.get(index)
    }

    /// Each member with its endpoint, in member order; empty if this
    /// configuration names no endpoint.
    pub fn endpoints(&self) -> impl Iterator<Item = (Id, &Endpoint)> + '_ {
        self.members.iter().copied().zip(&self.endpoints)
    }

    /// The **floor point** of the learners' watermark `reports` (one per
    /// learner that reported, in any order): the `f + 1`-th highest, or
    /// [`Slot(0)`](Slot) when fewer than `f + 1` learners reported. With at
    /// most `f` learner losses at once, a learner that reported at or above
    /// the point still holds each slot below it (Compartmentalized Paxos
    /// §3.3; `301b57d:specs/tla/replica-watermark/`, `FloorPoint`).
    ///
    /// # Panics
    ///
    /// If an assertion on its own postcondition fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub(crate) fn floor_point(&self, reports: impl IntoIterator<Item = Slot>) -> Slot {
        let keep = self.failures + 1;
        let mut heard: Vec<Slot> = reports.into_iter().collect();
        heard.sort_unstable_by(|a, b| b.cmp(a));
        let point = heard.get(keep - 1).copied().unwrap_or(Slot(0));
        assert!(
            point == Slot(0) || heard.iter().filter(|w| **w >= point).count() >= keep,
            "a floor point is below the reports of f + 1 learners"
        );
        point
    }

    /// How many proxy leaders this configuration's leader delegates to
    /// (`ProxyId(0..proxy_count)`); zero runs Phase 2 colocated.
    #[must_use]
    pub fn proxy_count(&self) -> usize {
        self.proxies
    }

    /// How many replicas learn this configuration's log; zero is none.
    #[must_use]
    pub fn replica_count(&self) -> usize {
        self.replicas
    }

    /// Whether this configuration delegates Phase 2 to proxy leaders.
    #[must_use]
    pub fn has_proxies(&self) -> bool {
        self.proxies > 0
    }

    /// Whether this configuration runs a replica tier.
    #[must_use]
    pub fn has_replicas(&self) -> bool {
        self.replicas > 0
    }

    /// The quorum system this configuration's tallies are judged under.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn quorum_system(&self) -> QuorumSystem {
        assert!(
            self.quorum_system.admits(self.members.len()),
            "a configuration admits its quorum system"
        );
        self.quorum_system
    }

    /// Whether `node` is a member of this configuration.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn contains(&self, node: Id) -> bool {
        let member = self.members.binary_search(&node).is_ok();
        // The binary search is only sound over the sorted membership the
        // constructor built; restated where it is relied on.
        assert!(
            self.members.windows(2).all(|w| w[0] < w[1]),
            "a configuration's membership is sorted and deduplicated"
        );
        member
    }

    /// Whether every member is in `pool` (sorted and deduplicated): the
    /// wire-hygiene question every deployment asks of a configuration it
    /// learns, registers or is asked to run — one naming a node outside the
    /// pool is not one it can address.
    #[must_use]
    ///
    /// # Panics
    ///
    /// If `pool` is not sorted and deduplicated (a programmer error: every
    /// pool is normalized where it is built).
    pub(crate) fn is_drawn_from(&self, pool: &[Id]) -> bool {
        assert!(
            pool.windows(2).all(|w| w[0] < w[1]),
            "a pool is sorted and deduplicated"
        );
        self.members.iter().all(|m| pool.binary_search(m).is_ok())
    }
}

#[cfg(test)]
mod tests;
