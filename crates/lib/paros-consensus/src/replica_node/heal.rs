//! The heals of the segment a replica keeps (R8 of
//! `docs/architecture/04-7-segments.md`): a heal of a sealed segment is a
//! `Decree` at the matchmakers, which the fold of the log does not see, so
//! a replica reads the chosen heals of its segment from the chain on each
//! beat (`specs/tla/heal-learn/`, the rule `beat`).
//!
//! What it learns serves three ends:
//!
//! - **The stamp.** The replica stamps its `SegmentHeld` report with the
//!   version of the set it knows, the number of the last heal it read, and
//!   the held tally counts a report only at its own version. A report sent
//!   before a heal that removed the replica, and delivered after a later
//!   heal that adds it back, names the old version and does not count
//!   (`Stamp = "replica"` of `specs/tla/held-reseat/`, the control
//!   `back_arrival` of `specs/tla/held-reseat-back/`: a stamp on arrival
//!   counts it).
//! - **The peers.** Its peers are the healed set, so a member that a heal
//!   added pulls the segment from the members that hold it. A member that a
//!   `SetReplicas` removed stopped for good and reads no heal; a heal must
//!   not name it again (an **Open** of R8).
//! - **The join.** A member that a heal added joins the segment from its
//!   boundary state as any replica does ([`ReplicaNode::join_segment`]),
//!   and then learns that the set names it.
//!
//! A replica reads while its segment is sealed, or while the set of its
//! fold leaves it out (a member that only a heal names, or one that a
//! `SetReplicas` removed): an open segment has no heal. The plain arm
//! reads nothing.

use super::ReplicaNode;
use crate::contract::message::Audience;
use crate::journal::{Heal, HealNumber, SetVersion};
use crate::matchmaker::{HealReply, HealRequest};
use crate::membership::MatchmakerSet;

impl ReplicaNode {
    /// Whether this replica reads the heals of its segment: a matchmaker
    /// deployment, a segment kept, not released, not moved, and either
    /// sealed or left out of a set that its fold names. A member that a
    /// `SetReplicas` removed stopped there for good (D10): it pulls nothing
    /// more, so a heal that names it again gives it nothing to fill
    /// (**Open** in R8: the order of a heal must not name it).
    fn reads_heals(&self) -> bool {
        if self.matchmakers.is_none() || self.trimmed || self.replica.is_moved() {
            return false;
        }
        if self.replica.segment_bound().is_none() {
            return false;
        }
        // Left out: the fold names a set, and not this replica. A segment
        // with no set named has no heal to learn while it is open: the
        // first heal changes the set of its seal.
        let left_out = self
            .fold_set()
            .is_some_and(|set| !set.contains(self.config.id));
        let reads = self.replica.is_sealed() || left_out;
        assert!(
            !reads || self.config.has_matchmakers(),
            "only a matchmaker deployment reads the heals"
        );
        assert!(
            reads || !self.replica.is_sealed(),
            "a sealed replica always reads its heals"
        );
        reads
    }

    /// Queue a read of the heals of this replica's segment to each
    /// matchmaker of the deployment's pool, at the generation it believes
    /// ([`super::ReplicaReady::heal_reads`]), when it reads them (the module
    /// doc). A member of the believed set answers with the heals; one
    /// outside it counts only when it refuses with a later set, so a replica
    /// that booted on the bootstrap set after a handover still learns the
    /// set in force (as #858 (boot from the cached registry) does for a
    /// node). The driver calls it on each beat, as a leader calls
    /// [`ColocatedNode::read_heals`](crate::ColocatedNode::read_heals).
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(replica = self.config.id.0)))]
    pub fn read_heals(&mut self) {
        if !self.reads_heals() {
            return;
        }
        let set = self
            .matchmakers
            .as_ref()
            .expect("a reading replica believes a matchmaker set");
        let segment = self
            .replica
            .segment_bound()
            .expect("a reading replica keeps a segment");
        assert!(!self.trimmed, "a trimmed replica reads nothing");
        let pool = self.config.matchmaker_pool();
        assert!(
            set.members().iter().all(|m| pool.contains(m)),
            "the believed set is drawn from the pool"
        );
        let requests: Vec<_> = pool
            .iter()
            .map(|m| {
                let request = HealRequest::Read {
                    from: self.config.id,
                    generation: set.generation,
                    segment,
                };
                (*m, request)
            })
            .collect();
        assert!(!requests.is_empty(), "a matchmaker set has a member");
        let queued = self.pending_heal_reads.len();
        self.pending_heal_reads.extend(requests);
        assert!(
            self.pending_heal_reads.len() > queued,
            "a read of the heals queues a request"
        );
        self.assert_invariants();
    }

    /// Fold one matchmaker's answer to a read of the heals: learn the heals
    /// of this replica's segment, in order, from the one after the last
    /// learned. A refusal that names a later set teaches it (the next read
    /// asks the new set), from any matchmaker of the pool. Any other heal
    /// reply, heals from a matchmaker outside the believed set or of another
    /// generation, and a heal that is not on the set this replica knows
    /// change nothing (wire input, never asserted). When the version moves,
    /// a pull or a page queued for a replica that the healed set no longer
    /// names is dropped, as the network may. Returns whether the version it
    /// knows moved.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(replica = self.config.id.0, matchmaker = reply.matchmaker().0)))]
    pub fn on_heal_reply(&mut self, reply: &HealReply) -> bool {
        let Some(set) = self.matchmakers.as_ref() else {
            return false;
        };
        if reply.generation() != set.generation {
            return false;
        }
        if let HealReply::Refused {
            newer: Some(newer), ..
        } = reply
        {
            // The set moves, never the version: the next read asks the new
            // set.
            let _ = self.learn_matchmakers(newer);
            self.assert_invariants();
            return false;
        }
        if !set.contains(reply.matchmaker()) {
            return false;
        }
        let HealReply::Heals { heals, .. } = reply else {
            return false;
        };
        let Some(segment) = self.replica.segment_bound() else {
            return false;
        };
        let Some(chosen) = heals.get(&segment) else {
            return false;
        };
        assert!(
            self.replica.segment_bound() == Some(segment),
            "a replica learns the heals of the segment it keeps"
        );
        let before = self.heal_version();
        let mut next = HealNumber(before + 1);
        while let Some(heal) = chosen.get(&next) {
            if !self.extends(heal) {
                break;
            }
            self.heals.push(heal.clone());
            next = next.next();
        }
        let moved = self.heal_version() > before;
        probe!(
            sometimes,
            moved,
            "replica: a replica learns a heal of its segment"
        );
        if moved {
            self.drop_unserved_messages();
        }
        assert!(
            chosen.get(&HealNumber(self.heal_version())).is_some() || !moved,
            "a moved version is a heal of the answer"
        );
        assert!(
            self.heal_version() >= before,
            "the version a replica knows never goes back"
        );
        self.assert_invariants();
        moved
    }

    /// Drop each queued pull or page whose replica the set this replica now
    /// knows no longer serves: the audience of a message to a replica is
    /// judged when the batch leaves ([`super::ReplicaReady::messages`]).
    fn drop_unserved_messages(&mut self) {
        let served: Vec<bool> = self
            .pending_messages
            .iter()
            .map(|(to, _)| match to {
                Audience::ReplicasOf { replicas, .. } => {
                    replicas.members().iter().all(|r| self.serves_pull_of(*r))
                }
                _ => true,
            })
            .collect();
        let before = self.pending_messages.len();
        assert_eq!(served.len(), before, "one verdict for each message");
        let mut keep = served.into_iter();
        self.pending_messages
            .retain(|_| keep.next().expect("one verdict for each message"));
        assert!(
            self.pending_messages.iter().all(|(to, _)| match to {
                Audience::ReplicasOf { replicas, .. } =>
                    replicas.members().iter().all(|r| self.serves_pull_of(*r)),
                _ => true,
            }),
            "every queued message to a replica goes to one this replica serves"
        );
        assert!(
            self.pending_messages.len() <= before,
            "a heal only drops queued messages"
        );
    }

    /// Whether `heal` is the next heal of the set this replica knows: its
    /// base is the set of the last heal it read, or the set of its fold
    /// once sealed. A member that has not walked to the `Roll` (one that
    /// only a heal names) knows no set to check the first heal against, and
    /// takes the chain's: every record of the chain is chosen, each on the
    /// set of the one before it (`ChainHeals` of `specs/tla/heal-chain/`).
    fn extends(&self, heal: &Heal) -> bool {
        let extends = match self.heals.last() {
            Some(last) => heal.base == last.replicas,
            None if self.replica.is_sealed() => self.fold_set().as_ref() == Some(&heal.base),
            None => true,
        };
        assert!(
            !extends
                || self
                    .heals
                    .last()
                    .is_none_or(|last| last.replicas == heal.base),
            "a heal extends the set of the last one learned"
        );
        extends
    }

    /// Adopt `set` when it is a later generation than the one believed,
    /// and every member is in the deployment's matchmaker pool. Returns
    /// whether the belief moved.
    fn learn_matchmakers(&mut self, set: &MatchmakerSet) -> bool {
        let Some(believed) = self.matchmakers.as_ref() else {
            return false;
        };
        if set.generation <= believed.generation {
            return false;
        }
        let pool = self.config.matchmaker_pool();
        if !set.members().iter().all(|m| pool.contains(m)) {
            return false;
        }
        self.matchmakers = Some(set.clone());
        assert!(
            self.matchmakers
                .as_ref()
                .is_some_and(|m| m.generation == set.generation),
            "a taught set is believed"
        );
        true
    }

    /// The version of the set of its segment that this replica knows: the
    /// number of the last heal it read from the chain, 0 for none. Its
    /// `SegmentHeld` report carries it.
    ///
    /// # Panics
    ///
    /// If the heals it holds are more than a `u32` counts: a programmer
    /// error.
    #[must_use]
    pub fn heal_version(&self) -> SetVersion {
        let version = SetVersion::try_from(self.heals.len()).expect("the heals fit in u32");
        assert!(
            self.heals.is_empty() || self.matchmakers.is_some(),
            "only a matchmaker deployment learns a heal"
        );
        version
    }

    /// The heals of its segment that this replica read, each on the set of
    /// the one before it. Called by `assert_invariants`.
    pub(super) fn assert_heals(&self) {
        assert!(
            self.heals.is_empty() || self.matchmakers.is_some(),
            "a plain replica learns no heal"
        );
        assert!(
            self.heals.windows(2).all(|w| w[1].base == w[0].replicas),
            "each heal a replica knows is on the set of the one before it"
        );
        assert!(
            self.pending_heal_reads.is_empty() || self.matchmakers.is_some(),
            "a plain replica reads no heal"
        );
    }
}
