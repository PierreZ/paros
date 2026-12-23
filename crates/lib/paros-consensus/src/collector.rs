//! The **collector**: the leader-side garbage-collection tally of Matchmaker
//! Paxos §3.4–§3.5 (#123), as a role beside the acceptor, the proposer and
//! the replica.
//!
//! One leadership, one collector. It holds the two tallies the GC protocol
//! counts — which configured acceptors report an acceptor floor above the
//! election fence (the prefix at or below the fence, scenario 3), and which
//! matchmakers have acked the watermark — plus the floor it made effective
//! and the acceptors that floor retires.
//!
//! What it deliberately does **not** know: whether this node is a leader,
//! whether a recovery or a repair probe is still open, when to re-send a
//! request, or how to build one. Those are couplings between roles and
//! belong to the wiring (`node/gc.rs`), exactly as `node/election.rs` owns
//! the wiring around [`crate::proposer::Proposer`]. The derivation of the
//! condition itself — why *this* is what licenses forgetting a
//! configuration — is written down in that module's doc.

use std::collections::{BTreeMap, BTreeSet};

use crate::matchmaker::GcAck;
use crate::membership::{AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use crate::types::{Ballot, NodeId, Slot};

/// What one GC ack did, returned in a [`MatchmakerStep::Gc`](crate::node::MatchmakerStep::Gc) by [`crate::ColocatedNode::step_matchmaker`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GcStep {
    /// Nothing changed for the tally of the open campaign: not for it, or a
    /// late ack after the floor is effective, which only records its
    /// matchmaker.
    Ignored,
    /// One more matchmaker holds the floor; `remaining` more before the
    /// quorum.
    Acked {
        /// Acks still needed.
        remaining: usize,
    },
    /// A matchmaker of the believed generation froze it and knows no
    /// successor: a handover nobody finished. The floor waits for a
    /// successor set, which the owner of the matchmaker set chooses; the
    /// driver reports it and never finishes the handover itself.
    Frozen {
        /// The generation that was frozen.
        generation: MatchmakerGeneration,
    },
    /// A matchmaker quorum holds the floor: `watermark` is effective and the
    /// acceptors in `retired` are no longer needed by any future leader.
    Effective {
        /// The floor in force.
        watermark: Ballot,
        /// Members of the prior configurations outside the current one.
        retired: Vec<NodeId>,
    },
}

/// The GC campaign of one leadership (volatile, like every leader tally).
#[derive(Clone, Debug)]
pub struct Collector {
    /// The matchmaker generation the requests address; the ack tally resets
    /// when the leader learns a newer generation.
    generation: MatchmakerGeneration,
    /// The election fence: every slot at or below it was chosen below this
    /// ballot or re-proposed at it. `None` when nothing was ever proposed.
    fence: Option<Slot>,
    /// The members of every configuration in `H_b`.
    prior_members: BTreeSet<NodeId>,
    /// The configurations of `H_b`, each once, in the order given.
    prior: Vec<AcceptorConfig>,
    /// Per configured peer: the highest acceptor floor it acked at this
    /// ballot.
    peer_floor: BTreeMap<NodeId, Slot>,
    /// Whether the requests have been queued (the preconditions held).
    requested: bool,
    /// Matchmakers that acked a watermark at or above this ballot.
    acked_by: BTreeSet<MatchmakerId>,
    /// The floor in force at a matchmaker quorum, and the acceptors it
    /// retires.
    effective: Option<(Ballot, Vec<NodeId>)>,
}

impl Collector {
    /// The campaign of a freshly won leadership at `generation`, judging
    /// the cover by `fence` and retiring out of `prior` (`H_b`, empty when
    /// nothing below the ballot survived the watermark).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn new(
        generation: MatchmakerGeneration,
        fence: Option<Slot>,
        prior: &[AcceptorConfig],
    ) -> Self {
        let collector = Self {
            generation,
            fence,
            prior_members: prior
                .iter()
                .flat_map(|c| c.members().iter().copied())
                .collect(),
            prior: prior.iter().fold(Vec::new(), |mut kept, config| {
                if !kept.contains(config) {
                    kept.push(config.clone());
                }
                kept
            }),
            peer_floor: BTreeMap::new(),
            requested: false,
            acked_by: BTreeSet::new(),
            effective: None,
        };
        assert!(
            prior.iter().all(|c| c
                .members()
                .iter()
                .all(|m| collector.prior_members.contains(m))),
            "the retirement pool names every member of H_b"
        );
        assert!(
            collector.peer_floor.is_empty(),
            "a fresh campaign has heard no peer"
        );
        collector.assert_invariants();
        collector
    }

    /// The tally's own cross-field invariants.
    ///
    /// # Panics
    ///
    /// If the floor is effective without having been requested, an ack was
    /// counted before the requests went out, or the effective floor retires
    /// a node that `H_b` never named.
    pub(crate) fn assert_invariants(&self) {
        if self.effective.is_some() {
            assert!(self.requested, "an effective floor was requested first");
        }
        if !self.requested {
            assert!(
                self.acked_by.is_empty(),
                "no ack is counted before the requests"
            );
        }
        if let Some((_, retired)) = &self.effective {
            assert!(
                retired.iter().all(|n| self.prior_members.contains(n)),
                "a floor retires only members of H_b"
            );
        }
    }

    /// The election fence the cover is judged by.
    #[must_use]
    pub fn fence(&self) -> Option<Slot> {
        self.fence
    }

    /// The configurations of `H_b` this campaign collects, each once: the
    /// ones a value chosen below the ballot may live in until the floor is
    /// effective (#760 (moonpool owns fault placement)).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub(crate) fn prior(&self) -> &[AcceptorConfig] {
        assert!(
            self.prior
                .iter()
                .all(|c| c.members().iter().all(|m| self.prior_members.contains(m))),
            "every prior configuration's members are in the retirement pool"
        );
        &self.prior
    }

    /// Whether the requests have been queued.
    #[must_use]
    pub(crate) fn requested(&self) -> bool {
        self.requested
    }

    /// The floor made effective at a matchmaker quorum, and the acceptors it
    /// retired — `None` until the quorum holds.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn effective(&self) -> Option<(Ballot, &[NodeId])> {
        let effective = self
            .effective
            .as_ref()
            .map(|(watermark, retired)| (*watermark, retired.as_slice()));
        if effective.is_some() {
            assert!(self.requested, "an effective floor was requested first");
            assert!(!self.acked_by.is_empty(), "an effective floor was acked");
        }
        effective
    }

    /// Whether every member of `matchmakers` took the effective floor: the
    /// floor is effective, the tally follows the generation of
    /// `matchmakers`, and each member acked it. Frankenpaxos asks every
    /// matchmaker to collect, not only a quorum: a matchmaker outside the
    /// quorum would still register a late copy of a stale belief that
    /// every other matchmaker refuses (#1853 (stale registration shards)).
    #[must_use]
    pub(crate) fn complete(&self, matchmakers: &MatchmakerSet) -> bool {
        self.effective.is_some()
            && self.generation == matchmakers.generation
            && matchmakers.unanswered(&self.acked_by).next().is_none()
    }

    /// Whether the tally counts acks of the generation of `matchmakers`.
    #[must_use]
    pub(crate) fn follows(&self, matchmakers: &MatchmakerSet) -> bool {
        self.generation == matchmakers.generation
    }

    /// The members of `matchmakers` that have not acked the floor — whom a
    /// re-send addresses.
    pub(crate) fn unacked<'a>(
        &'a self,
        matchmakers: &'a MatchmakerSet,
    ) -> impl Iterator<Item = MatchmakerId> + 'a {
        matchmakers.unanswered(&self.acked_by)
    }

    /// Record that the requests for this generation are out.
    ///
    /// # Panics
    ///
    /// If the requests are already out, or the floor is already effective:
    /// the wiring asks once per generation.
    pub(crate) fn request(&mut self) {
        assert!(
            !self.requested,
            "the GC requests go out once per generation"
        );
        assert!(
            self.effective.is_none(),
            "an effective floor is never re-requested"
        );
        self.requested = true;
    }

    /// Start the ack tally over at `generation`: acks from a replaced
    /// generation say nothing about the new one's quorum. A no-op once the
    /// floor is effective, or at the generation already addressed.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn reset_for_generation(&mut self, generation: MatchmakerGeneration) {
        if self.effective.is_none() && self.generation != generation {
            self.requested = false;
            self.acked_by.clear();
            self.generation = generation;
        }
        // Postcondition: an open tally addresses the generation it was told
        // of, and counts no ack carried over from the replaced one.
        if self.effective.is_none() {
            assert!(
                self.generation == generation,
                "an open GC tally follows the generation"
            );
        }
        self.assert_invariants();
    }

    /// A configured peer reported its acceptor floor at this ballot (the
    /// monotone half of the tally).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn note_floor(&mut self, from: NodeId, floor: Option<Slot>) {
        let before = self.peer_floor.get(&from).copied();
        if let Some(floor) = floor {
            let entry = self.peer_floor.entry(from).or_insert(floor);
            *entry = (*entry).max(floor);
            assert!(
                *entry >= floor,
                "a peer's tallied floor covers its latest report"
            );
        }
        // Monotone: a stale (lower or absent) report never lowers the tally.
        assert!(
            self.peer_floor.get(&from).copied() >= before,
            "a peer's tallied floor never decreases"
        );
    }

    /// Whether `config` is informed of the prefix up to the fence (MMP §3.5
    /// scenario 3): a Phase-2 quorum of `config` reports an acceptor floor
    /// above the fence. Below an acceptor floor every slot is chosen, and
    /// the acceptor refuses a `Prepare` there, so every future Phase-1 quorum
    /// of `config` meets a member that sends the candidate to the learners.
    /// It does not say that a learner of `config` holds the prefix: the
    /// wiring asks that too (`node/gc.rs`).
    ///
    /// `own` is this node's own `(id, acceptor floor)` when it is a member
    /// of `config` — the local half of the tally, which arrives by no ack.
    ///
    /// # Panics
    ///
    /// If `config` is not well formed (the quorum tally's own precondition).
    #[must_use]
    pub(crate) fn covered(
        &self,
        config: &AcceptorConfig,
        own: Option<(NodeId, Option<Slot>)>,
    ) -> bool {
        let reached = |floor: Option<Slot>| match self.fence {
            None => true,
            Some(fence) => floor.is_some_and(|f| f > fence),
        };
        let me = own.map(|(id, _)| id);
        if let Some(id) = me {
            assert!(
                config.contains(id),
                "the local half is counted only for a member"
            );
        }
        let mut holders: BTreeSet<NodeId> = BTreeSet::new();
        if let Some((id, floor)) = own
            && reached(floor)
        {
            holders.insert(id);
        }
        holders.extend(
            config
                .members()
                .iter()
                .filter(|m| Some(**m) != me)
                .filter(|m| reached(self.peer_floor.get(*m).copied()))
                .copied(),
        );
        assert!(
            holders.iter().all(|h| config.contains(*h)),
            "only members of the configuration count toward the cover"
        );
        config.has_phase2_quorum(&holders)
    }

    /// Fold one matchmaker's GC ack at `ballot` over `config` (the
    /// configuration in force, which decides what the floor retires), against
    /// `matchmakers` — the set whose generation this campaign addressed and
    /// whose quorum makes the floor effective. Only an applied ack counts
    /// (MMP §3.4: the floor holds once f + 1 matchmakers sent `GarbageB`). A
    /// refusal, an ack for another generation, a lower floor, or one already
    /// counted is ignored whole — wire input, never asserted.
    ///
    /// A refusal never counts, even when its own floor sits at or above
    /// `ballot`: the refuser serves a later generation, and its floor says
    /// nothing of the other members of that generation. A majority of the
    /// later generation can still hold a lower floor, so a future campaign
    /// would see the old configurations again (`301b57d:specs/tla/handover-gc/`,
    /// `collector_watermark` breaks `FloorCarried`; `collector_applied`
    /// holds). The wiring learns the later set from the refusal and asks
    /// it again (`node/gc.rs`).
    ///
    /// # Panics
    ///
    /// If `matchmakers` is not well formed (the quorum tally's own
    /// precondition), or if the quorum that makes the floor effective would
    /// retire an acceptor the configuration in force still names.
    pub(crate) fn fold_ack(
        &mut self,
        ack: &GcAck,
        matchmakers: &MatchmakerSet,
        ballot: Ballot,
        config: &AcceptorConfig,
    ) -> GcStep {
        let generation = matchmakers.generation;
        if let Some((floor, _)) = &self.effective {
            // A late ack of the floor in force: the tally keeps it, so the
            // wiring re-sends to every matchmaker until each one took the
            // floor ([`Self::complete`]). It changes nothing else.
            if ack.applied
                && ack.generation == generation
                && self.generation == generation
                && ack.watermark >= *floor
            {
                self.acked_by.insert(ack.matchmaker);
            }
            return GcStep::Ignored;
        }
        if !self.requested
            || !ack.applied
            || ack.generation != generation
            || self.generation != generation
            || ack.watermark < ballot
        {
            return GcStep::Ignored;
        }
        if !self.acked_by.insert(ack.matchmaker) {
            return GcStep::Ignored;
        }
        if !matchmakers.has_quorum(&self.acked_by) {
            return GcStep::Acked {
                remaining: matchmakers.remaining(&self.acked_by),
            };
        }
        // Quorum intersection makes the floor effective for every future
        // campaign; the prior configurations' members the current one does
        // not need are retirable.
        let retired: Vec<NodeId> = self
            .prior_members
            .iter()
            .copied()
            .filter(|n| !config.contains(*n))
            .collect();
        assert!(
            config.members().iter().all(|m| !retired.contains(m)),
            "a floor never retires a member of the configuration in force"
        );
        assert!(
            ack.applied,
            "a floor is effective on applied acks only (MMP §3.4)"
        );
        self.effective = Some((ballot, retired.clone()));
        self.assert_invariants();
        GcStep::Effective {
            watermark: ballot,
            retired,
        }
    }
}

#[cfg(test)]
mod tests;
