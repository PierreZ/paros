use super::quorum_system::{rank_is_in, slot_rank};
#[cfg(doc)]
use crate::types::NodeId;
use crate::types::{FNV_OFFSET, Fingerprint, Slot, Weigh, fnv1a};

/// Stable identity of a matchmaker within the matchmaker pool. A distinct
/// namespace from [`NodeId`]: a matchmaker is not an acceptor.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MatchmakerId(pub u64);

/// The most proxy leaders, or replicas, one configuration may name (#754
/// (counts off the format marker)): the cap an acceptor checks a proxy's
/// rank against, since it may not know the count of the configuration the
/// proxy serves yet.
pub const MAX_ROLE_COUNT: usize = 64;

/// Stable identity of a **proxy leader** within the deployment's proxy set
/// (#142, Compartmentalized Paxos §3.1). A distinct namespace from
/// [`NodeId`], exactly as [`MatchmakerId`] is and for the same reason: a
/// proxy is not an acceptor. It is never in `Config::nodes`, never drawn by a
/// reconfiguration, never counted by retirement, GC, the pool guards or a
/// dead-node budget; an operator scales proxies by starting processes and
/// changing the count, never by changing the acceptor set.
///
/// The core holds only the proxy **count** of the configuration bound to
/// the ballot (`AcceptorConfig::proxy_count`, #754) and
/// derives a slot's proxy at a ballot of round `n` as
/// `ProxyId((slot + n) % proxy_count)` ([`ProxyId::of`]): a pure function
/// of the slot and the round, so every party that sees the ballot names the
/// same proxy without carrying it. The driver's deployment map resolves
/// the id to a process, as it resolves `Learners` from the pool.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProxyId(pub u64);

impl ProxyId {
    /// The proxy the `Phase2a` of `slot` at a ballot of round `round` is
    /// delegated to under a deployment of `proxy_count` proxies:
    /// `(slot + round) % proxy_count`. `None` when the count is zero, the
    /// plain deployment, whose Phase 2 stays colocated. A new round of the
    /// leader moves each slot to the next proxy, so a slot whose proxy is
    /// down reaches another one at the next round
    /// ([`AcceptorConfig::column_of`] has the whole rule).
    ///
    /// [`AcceptorConfig::column_of`]: crate::membership::AcceptorConfig::column_of
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn of(slot: Slot, round: u64, proxy_count: usize) -> Option<Self> {
        let proxy = slot_rank(Slot(slot.0.wrapping_add(round)), proxy_count).map(Self);
        assert!(
            proxy.is_some() == (proxy_count > 0),
            "a slot has a proxy iff proxies exist"
        );
        assert!(
            proxy.is_none_or(|p| p.is_in(proxy_count)),
            "a slot's proxy is deployed"
        );
        proxy
    }

    /// Whether this id names a proxy of a deployment of `proxy_count`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn is_in(self, proxy_count: usize) -> bool {
        let deployed = rank_is_in(self.0, proxy_count);
        if deployed {
            assert!(
                proxy_count > 0,
                "a deployed proxy belongs to a proxy deployment"
            );
        }
        deployed
    }
}

/// Stable identity of a **replica** of the replica tier (#144,
/// Compartmentalized Paxos §3.3): a [`crate::ReplicaNode`]. Replicas are
/// numbered `0..replica_count`, and the replica `slot % replica_count`
/// answers the clients of the slot's batch ([`ReplicaId::replier_of`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ReplicaId(pub u64);

impl ReplicaId {
    /// The replica that answers the clients of `slot` under a tier of
    /// `replica_count` replicas: `slot % replica_count`. `None` when the
    /// count is zero: no replica tier, and the leader's colocated replica
    /// answers.
    ///
    /// # Panics
    ///
    /// If an assertion on its own postconditions fails: a programmer error.
    #[must_use]
    pub fn replier_of(slot: Slot, replica_count: usize) -> Option<Self> {
        let replica = slot_rank(slot, replica_count).map(Self);
        assert!(
            replica.is_some() == (replica_count > 0),
            "a slot has a replier iff replicas exist"
        );
        replica
    }
}

/// Stable identity of an **unbatcher** (Compartmentalized Paxos §4.2): a
/// stateless role that takes a replica's result batch and sends each result
/// to its client. Unbatchers are numbered `0..unbatcher_count`
/// ([`crate::Config::unbatcher_count`]), and each replica sends its result
/// batches to them in turn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct UnbatcherId(pub u64);

/// Stable identity of a **reader** (Compartmentalized Paxos §3.4): the
/// client side of a read ([`crate::reader::Reader`]). A reader sits beside
/// its clients, outside the pool, so it has its own namespace, as a proxy
/// leader has: the `PreRead` and `Read` it sends name it, and the driver
/// turns it into an address, as it does a [`ProxyId`]. A reader chooses
/// its own id (a journal handle draws it at random), so two readers with
/// one id get each other's answers: a driver keeps the ids apart.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ReaderId(pub u64);

impl Fingerprint for Vec<MatchmakerId> {
    /// The identity a matchmaker set carries through Phase 2: an FNV-1a fold
    /// over the members, in their sorted order. The value a decree chooses is
    /// small and always normalized, so its identity is its content.
    fn fingerprint(&self) -> u64 {
        self.iter().fold(FNV_OFFSET, |hash, member| {
            fnv1a(hash, &member.0.to_le_bytes())
        })
    }
}

impl Weigh for Vec<MatchmakerId> {
    /// The payload of a matchmaker set: the bytes of its member ids.
    fn weight(&self) -> u64 {
        u64::try_from(core::mem::size_of_val(self.as_slice()))
            .expect("a matchmaker set fits in u64")
    }
}

#[cfg(test)]
mod tests;
