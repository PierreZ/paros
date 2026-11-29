//! The **healer** (R8 of `docs/architecture/04-7-segments.md` §4.7): the
//! sans-IO proposer of one heal of a sealed segment, over the matchmaker set
//! in force, driven by the node driver on an order of the journal
//! controller.
//!
//! ```text
//! Idle
//!   | start(set, order)
//!   v
//! Deciding     single-decree Paxos over the members of the set (`Decree`: the
//!   |          shared `Proposer` + `Acceptor` over a one-slot log, a majority):
//!   |          Phase 1 at a fresh ballot strictly above the heal round on disk,
//!   |          counted only from members that serve the generation of the set;
//!   |          P2c adopts a value already voted; a Nack reopens higher on the
//!   |          driver's next re-send
//!   v
//! Publishing   Publish{every heal from the first to the chosen one} -> every
//!   |          member; done once a majority of the set holds it in its chain
//!   v
//! Idle
//! ```
//!
//! Why this is safe (`specs/tla/heal-chain/`, the rule `Fence = "carried"`,
//! `Source = "chosen"`, `Base = "chain"`):
//! - The value proposed for heal `k` sits on the set that the chain gives for
//!   heal `k - 1` (the order carries the heals the caller read from the
//!   chain, which are chosen), or on the set that the `Roll` sealed for the
//!   first heal. So the heals of a segment are one sequence of sets
//!   (`Based`).
//! - A member of the new set activated with the maximum promise of the stop
//!   quorum, so a ballot of the new set that a quorum of it promised is at
//!   or above every ballot the old set proposed; and a ballot opens once (the
//!   durable round, below). So one value is voted at each ballot
//!   (`OneValue`; the control `heal_fence` loses it). The healer counts each
//!   answer when it comes, so a member can freeze or activate after it
//!   answered (`heal_stale`). It counts only the replies of members of its
//!   set at its generation (a `Promised` names its generation): a promise
//!   given in the old set was given before the member held the carried
//!   votes, so a quorum of such promises can miss the chosen value (the
//!   control `heal_mixed`, across a handover from five members to three).
//! - The healer publishes only the value that a Phase-2 quorum of one
//!   generation chose (`ChainTrue`; the control `heal_proposed` publishes a
//!   proposal).
//! - A ballot of a heal is never opened again with another value: the
//!   driver writes each new heal round before the batch that carries it
//!   leaves ([`HealerReady::round`]), and a new incarnation starts from the
//!   round on disk ([`Healer::new`]), as the handover's own decree does
//!   (#1229 (a stale `Stopped` reply reuses a decree ballot)).
//!
//! The publish also carries the heals before the chosen one, which the
//! order took from a chain: the caller reads them from the chain, where
//! every record is chosen (`ChainTrue`), so they are chosen values too.
//!
//! The heal round is the healer's only durable state. A crash loses the
//! proposal, and the next attempt adopts what the matchmakers already voted.
//! A chosen value can be another proposer's ([`HealStep::Chosen`] names it):
//! the healer then publishes that value, and the driver orders the next heal
//! again if the set it wanted is not the chosen one.

use std::collections::{BTreeMap, BTreeSet};

use super::reconfigurer::mint;
use super::{HealReply, HealRequest};
use crate::decree::{AcceptFold, Decree, DecreePromise};
use crate::journal::chain::SegmentRecord;
use crate::journal::{Heal, HealNumber, ReplicaSet, SegmentId};
use crate::membership::{AcceptorConfig, MatchmakerId, MatchmakerSet, QuorumSystem};
use crate::types::{Ballot, NodeId, Slot};

/// The decree of one heal: the value, over the matchmakers of one set.
pub type HealDecree = Decree<MatchmakerId, Heal>;

/// What the driver orders: the next heal of a sealed segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealOrder {
    /// The sealed segment.
    pub segment: SegmentId,
    /// Its first slot.
    pub start: Slot,
    /// The slot after its `Roll`.
    pub end: Slot,
    /// The set that the `Roll` sealed: the base of the first heal. It is one
    /// fact of the chosen log, the same at every node: the set that the
    /// fold gives at the `Roll` (`JournalState::replicas` when the walk
    /// applies it, else `Config::segment_replicas`, as
    /// [`SealedSegment::replicas`](crate::collector::SealedSegment::replicas)
    /// gives it to the held tally), which no later command changes. A heal
    /// on another base is never learned by a tally.
    pub sealed: ReplicaSet,
    /// The heals that the chain holds for the segment, from the first with no
    /// gap: chosen values, never votes.
    pub heals: BTreeMap<HealNumber, Heal>,
    /// The set the heal gives.
    pub replicas: ReplicaSet,
}

impl HealOrder {
    /// The heal this order runs: one past the last heal the chain holds.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub fn number(&self) -> HealNumber {
        let number = self
            .heals
            .last_key_value()
            .map_or(HealNumber::FIRST, |(last, _)| last.next());
        assert!(number >= HealNumber::FIRST, "a heal number starts at one");
        assert!(
            self.heals.keys().all(|k| *k < number),
            "the heal an order runs follows every heal of the chain"
        );
        number
    }

    /// The set the heal changes: the set of the last heal, else the sealed
    /// set.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub fn base(&self) -> &ReplicaSet {
        let base = self
            .heals
            .last_key_value()
            .map_or(&self.sealed, |(_, heal)| &heal.replicas);
        assert!(
            !self.heals.is_empty() || base == &self.sealed,
            "the first heal changes the sealed set"
        );
        base
    }

    /// Whether the heals hold their shape and sit on the sealed set: the
    /// record of the chain that they come from, with the first heal on the
    /// sealed set.
    fn well_formed(&self) -> bool {
        // The rules of `SegmentRecord::assert_shape` for a sealed record,
        // as a result: the order is the caller's input, and a matchmaker
        // asserts the shape of every record it merges.
        if self.end <= self.start || self.start.0 < self.segment.0 {
            return false;
        }
        if (self.segment == SegmentId::FIRST) != (self.start == Slot(0)) {
            return false;
        }
        let mut expected = HealNumber::FIRST;
        let mut base = &self.sealed;
        for (number, heal) in &self.heals {
            if *number != expected || heal.base != *base {
                return false;
            }
            base = &heal.replicas;
            expected = expected.next();
        }
        true
    }
}

/// Why [`Healer::start`] refused an order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealRefusal {
    /// A heal is running already.
    Busy,
    /// The order's heals have no shape: a gap, a heal off the set before it,
    /// or a segment with no slot.
    Malformed,
    /// The order gives the set it changes: nothing to heal.
    Unchanged,
    /// The heal rounds of this node are spent: no ballot is left above the
    /// round on disk.
    Exhausted,
}

/// Where a healer stands.
#[derive(Clone, Debug)]
pub enum HealerPhase {
    /// No heal runs.
    Idle,
    /// The decree of the heal runs.
    Deciding {
        /// The matchmaker set the decree runs over.
        set: MatchmakerSet,
        /// The order.
        order: HealOrder,
        /// The decree.
        decree: Box<HealDecree>,
    },
    /// The chosen heal is published to the chain.
    Publishing {
        /// The matchmaker set.
        set: MatchmakerSet,
        /// The order.
        order: HealOrder,
        /// The chosen value of the heal.
        chosen: Heal,
        /// The members whose chain holds it.
        acks: BTreeSet<MatchmakerId>,
    },
}

/// What one reply did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HealStep {
    /// Nothing moved: a duplicate, a stale answer or another generation.
    Ignored,
    /// A promise counted; `remaining` more are needed.
    Promised {
        /// Promises still needed.
        remaining: usize,
    },
    /// Phase 1 closed: Phase 2 proposes `value` at `ballot`.
    Proposing {
        /// The ballot.
        ballot: Ballot,
        /// The value P2c selected.
        value: Heal,
        /// Whether it is a vote that another proposer left.
        adopted: bool,
    },
    /// A vote counted; `remaining` more are needed.
    Accepted {
        /// Votes still needed.
        remaining: usize,
    },
    /// A higher promise refused the ballot: the next re-send reopens above it.
    Preempted {
        /// The refused ballot.
        ballot: Ballot,
        /// The promise that refused it.
        promised: Ballot,
    },
    /// A Phase-2 quorum chose `value` for heal `number`: the publish starts.
    Chosen {
        /// The heal.
        number: HealNumber,
        /// The chosen value (another proposer's when the decree adopted it).
        value: Heal,
    },
    /// A member's chain holds the heal; `remaining` more are needed.
    Published {
        /// Members still needed.
        remaining: usize,
    },
    /// A majority of the set holds the heal in its chain: the healer is idle.
    Done {
        /// The segment.
        segment: SegmentId,
        /// The heals the chain now holds, the chosen one last.
        heals: BTreeMap<HealNumber, Heal>,
    },
    /// A member serves a later set: the heal is dropped, and the driver
    /// orders it again over `newer`.
    Superseded {
        /// The later set.
        newer: MatchmakerSet,
    },
}

/// One batch of a healer's requests, and the gate that keeps one batch in
/// flight.
///
/// # Order
///
/// 1. Write [`HealerReady::round`] to disk when it is `Some`, durably,
///    before anything of the batch leaves.
/// 2. Send [`HealerReady::requests`].
/// 3. Call [`HealerReady::advance`].
#[must_use = "a HealerReady must be processed and then advanced; a dropped one keeps its batch, which the next ready() returns again"]
pub struct HealerReady<'a> {
    healer: &'a mut Healer,
}

impl HealerReady<'_> {
    /// The heal round to write to disk before the batch is sent, or `None`.
    /// At the next boot the driver gives the round on disk to
    /// [`Healer::new`].
    ///
    /// # Panics
    ///
    /// If the round to write is not above the round on disk: a programmer
    /// error.
    #[must_use]
    pub fn round(&self) -> Option<u64> {
        let h = &*self.healer;
        h.assert_round();
        if let Some(round) = h.unpersisted {
            assert!(round == h.round, "the round to write is the last minted");
        }
        h.unpersisted
    }

    /// The requests to send, in order.
    ///
    /// # Panics
    ///
    /// If a request names another node, or carries a round that is not on
    /// disk once this batch is written: a programmer error.
    #[must_use]
    pub fn requests(&self) -> &[(MatchmakerId, HealRequest)] {
        let h = &*self.healer;
        assert!(
            h.pending.iter().all(|(_, r)| r.from() == h.node),
            "a heal request names its own healer"
        );
        let written = h.unpersisted.unwrap_or(h.durable);
        assert!(
            h.pending.iter().all(|(_, r)| match r {
                HealRequest::Prepare { ballot, .. } | HealRequest::Accept { ballot, .. } =>
                    ballot.round <= written,
                HealRequest::Publish { .. } => true,
                // A healer reads no chain: a leader's held tally does.
                HealRequest::Read { .. } => false,
            }),
            "a heal request carries a round that is on disk before it leaves, and a healer sends no read"
        );
        &h.pending
    }

    /// Acknowledge the batch: the round is on disk and the requests left.
    ///
    /// # Panics
    ///
    /// If the round on disk would fall: a programmer error.
    pub fn advance(self) {
        let h = self.healer;
        h.pending.clear();
        if let Some(round) = h.unpersisted.take() {
            assert!(round > h.durable, "the round on disk only rises");
            h.durable = round;
        }
        h.assert_invariants();
        assert!(h.pending.is_empty(), "an advanced batch has no request");
        assert!(
            h.round == h.durable,
            "an advanced batch leaves its round on disk"
        );
    }
}

/// The healer of one node: one heal at a time.
#[derive(Debug)]
pub struct Healer {
    node: NodeId,
    /// The last heal round minted: the round on disk, or the round of the
    /// batch not yet advanced.
    round: u64,
    /// The heal round on disk.
    durable: u64,
    /// A round minted since the last advance, to write before the batch.
    unpersisted: Option<u64>,
    phase: HealerPhase,
    pending: Vec<(MatchmakerId, HealRequest)>,
    /// Driver ticks since the running phase last moved.
    elapsed: u64,
}

impl Healer {
    /// An idle healer for `node`, that opens its next decree above `round`,
    /// the heal round on disk (0 when the node never wrote one).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub fn new(node: NodeId, round: u64) -> Self {
        let healer = Self {
            node,
            round,
            durable: round,
            unpersisted: None,
            phase: HealerPhase::Idle,
            pending: Vec::new(),
            elapsed: 0,
        };
        assert!(!healer.is_busy(), "a fresh healer is idle");
        healer.assert_invariants();
        healer
    }

    /// The minted round is on disk, or is the round the next batch writes.
    fn assert_round(&self) {
        assert!(
            self.round == self.unpersisted.unwrap_or(self.durable),
            "the minted round is on disk or waits to be written"
        );
        assert!(
            self.unpersisted.is_none_or(|round| round > self.durable),
            "a round waiting to be written is above the round on disk"
        );
    }

    /// The healer's invariants.
    ///
    /// # Panics
    ///
    /// If a phase holds an ack from outside its set, a decree runs at a
    /// ballot of another node or over other acceptors, or an idle healer
    /// keeps work.
    pub fn assert_invariants(&self) {
        self.assert_round();
        match &self.phase {
            HealerPhase::Idle => {
                assert!(self.pending.is_empty(), "an idle healer sends nothing");
                assert!(self.elapsed == 0, "an idle healer has no stall clock");
            }
            HealerPhase::Deciding { set, order, decree } => {
                assert!(
                    decree.ballot().node == self.node,
                    "a heal runs at this node's ballot"
                );
                assert!(
                    decree.ballot().round == self.round,
                    "a heal runs at the round this node minted last"
                );
                assert!(
                    decree.acceptors().members() == set.members(),
                    "a heal decree runs over the members of its set"
                );
                assert!(order.well_formed(), "a running order has its shape");
            }
            HealerPhase::Publishing {
                set,
                order,
                chosen,
                acks,
            } => {
                assert!(
                    acks.iter().all(|m| set.contains(*m)),
                    "a publish counts only members of its set"
                );
                assert!(
                    chosen.base == *order.base(),
                    "R8: a chosen heal sits on the set of the heal before it"
                );
            }
        }
    }

    /// Where the healer stands.
    #[must_use]
    pub fn phase(&self) -> &HealerPhase {
        &self.phase
    }

    /// Whether a heal runs.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        !matches!(self.phase, HealerPhase::Idle)
    }

    /// The batch to write and send.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    pub fn ready(&mut self) -> HealerReady<'_> {
        self.assert_invariants();
        HealerReady { healer: self }
    }

    /// Start the decree of the next heal of `order.segment` over `set`, the
    /// matchmaker set the node believes in force.
    ///
    /// # Errors
    ///
    /// [`HealRefusal::Busy`] while a heal runs, [`HealRefusal::Malformed`]
    /// for heals with no shape, [`HealRefusal::Unchanged`] for an order
    /// that gives the set it changes, and [`HealRefusal::Exhausted`] when no
    /// round is left above the round on disk.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.node.0, segment = order.segment.0)))]
    pub fn start(&mut self, set: &MatchmakerSet, order: HealOrder) -> Result<(), HealRefusal> {
        if self.is_busy() {
            return Err(HealRefusal::Busy);
        }
        if !order.well_formed() {
            return Err(HealRefusal::Malformed);
        }
        if order.replicas == *order.base() {
            return Err(HealRefusal::Unchanged);
        }
        if self.round == u64::MAX {
            return Err(HealRefusal::Exhausted);
        }
        let round = mint(&mut self.round, &mut self.unpersisted, self.durable);
        let ballot = Ballot {
            round,
            node: self.node,
        };
        let value = Heal {
            base: order.base().clone(),
            replicas: order.replicas.clone(),
        };
        assert!(round > self.durable, "a heal opens above the round on disk");
        let decree = Box::new(heal_decree(ballot, set, value));
        self.phase = HealerPhase::Deciding {
            set: set.clone(),
            order,
            decree,
        };
        self.elapsed = 0;
        self.resend();
        assert!(self.is_busy(), "a started heal runs");
        assert!(!self.pending.is_empty(), "a started heal sends its Prepare");
        Ok(())
    }

    /// One driver tick: the stall clock of the running phase.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.node.0)))]
    pub fn tick(&mut self) {
        let before = self.elapsed;
        if self.is_busy() {
            self.elapsed = self.elapsed.saturating_add(1);
        }
        assert!(self.elapsed >= before, "the stall clock never runs back");
        assert!(
            self.is_busy() || self.elapsed == 0,
            "an idle healer's clock stays at zero"
        );
        self.assert_invariants();
    }

    /// Driver ticks since the running phase last folded a reply that moved
    /// it (zero while idle).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub fn stalled_for(&self) -> u64 {
        assert!(
            self.is_busy() || self.elapsed == 0,
            "an idle healer has no stall"
        );
        self.elapsed
    }

    /// Give up the running heal (`false` when none runs). Always safe: the
    /// votes stay durable at the matchmakers, and the next attempt adopts
    /// them.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.node.0)))]
    pub fn abandon(&mut self) -> bool {
        if !self.is_busy() {
            return false;
        }
        self.abort();
        assert!(!self.is_busy(), "an abandoned heal is idle");
        assert!(self.pending.is_empty(), "an abandoned heal sends nothing");
        self.assert_invariants();
        true
    }

    /// Queue the requests the running phase still needs: the decree's
    /// unanswered members (reopened above a refusing promise), or the members
    /// whose chain does not hold the heal yet.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.node.0)))]
    pub fn resend(&mut self) {
        let me = self.node;
        let queued = self.pending.len();
        let mut queue = Vec::new();
        match &mut self.phase {
            HealerPhase::Idle => {}
            HealerPhase::Deciding { set, order, decree } => {
                // A promise at the last round leaves nothing to open above
                // it: the heal stays preempted, and the driver abandons it.
                if let Some(promised) = decree.preempted().filter(|p| p.round < u64::MAX) {
                    // Reopen strictly above the promise that refused us,
                    // with our own value: Phase 1 adopts any vote again.
                    let round = mint(&mut self.round, &mut self.unpersisted, promised.round);
                    let value = Heal {
                        base: order.base().clone(),
                        replicas: order.replicas.clone(),
                    };
                    **decree = heal_decree(Ballot { round, node: me }, set, value);
                    assert!(
                        decree.ballot().round > promised.round,
                        "a reopened heal runs above the promise that refused it"
                    );
                    assert!(
                        decree.preempted().is_none(),
                        "a reopened heal is not preempted yet"
                    );
                }
                let ballot = decree.ballot();
                let value = decree.value().cloned();
                for m in decree.unanswered() {
                    let request = match &value {
                        None => HealRequest::Prepare {
                            from: me,
                            generation: set.generation,
                            segment: order.segment,
                            heal: order.number(),
                            ballot,
                        },
                        Some(value) => HealRequest::Accept {
                            from: me,
                            generation: set.generation,
                            segment: order.segment,
                            heal: order.number(),
                            ballot,
                            value: value.clone(),
                        },
                    };
                    queue.push((m, request));
                }
            }
            HealerPhase::Publishing {
                set,
                order,
                chosen,
                acks,
            } => {
                let mut heals = order.heals.clone();
                heals.insert(order.number(), chosen.clone());
                for m in set.unanswered(acks) {
                    queue.push((
                        m,
                        HealRequest::Publish {
                            from: me,
                            generation: set.generation,
                            segment: order.segment,
                            start: order.start,
                            end: order.end,
                            heals: heals.clone(),
                        },
                    ));
                }
            }
        }
        self.pending.extend(queue);
        assert!(
            self.pending.len() >= queued,
            "a re-send never drops a request"
        );
        self.assert_invariants();
    }

    /// Fold one matchmaker's reply into the running phase.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken: a programmer error.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.node.0, from = reply.matchmaker().0)))]
    pub fn on_reply(&mut self, reply: &HealReply) -> HealStep {
        self.assert_invariants();
        let step = self.fold(reply);
        if step != HealStep::Ignored {
            self.elapsed = 0;
        }
        if matches!(step, HealStep::Done { .. } | HealStep::Superseded { .. }) {
            assert!(!self.is_busy(), "a finished heal leaves the healer idle");
        }
        self.assert_invariants();
        step
    }

    fn fold(&mut self, reply: &HealReply) -> HealStep {
        let (set, segment) = match &self.phase {
            HealerPhase::Idle => return HealStep::Ignored,
            HealerPhase::Deciding { set, order, .. }
            | HealerPhase::Publishing { set, order, .. } => (set.clone(), order.segment),
        };
        let from = reply.matchmaker();
        if !set.contains(from) || reply.generation() != set.generation {
            return HealStep::Ignored;
        }
        if let HealReply::Refused {
            newer, segment: s, ..
        } = reply
        {
            // A member that serves a later set: this set is no longer in
            // force, and its promises count no more (the fence).
            return match newer {
                Some(newer) if *s == segment && newer.generation > set.generation => {
                    let newer = newer.clone();
                    self.abort();
                    HealStep::Superseded { newer }
                }
                _ => HealStep::Ignored,
            };
        }
        match &self.phase {
            HealerPhase::Deciding { .. } => self.fold_deciding(from, reply),
            HealerPhase::Publishing { .. } => self.fold_publishing(from, reply),
            HealerPhase::Idle => HealStep::Ignored,
        }
    }

    fn fold_deciding(&mut self, from: MatchmakerId, reply: &HealReply) -> HealStep {
        let HealerPhase::Deciding { set, order, decree } = &mut self.phase else {
            unreachable!("fold_deciding runs in the Deciding phase");
        };
        let number = order.number();
        match reply {
            HealReply::Promised {
                segment,
                heal,
                ballot,
                vote,
                ..
            } => {
                if *segment != order.segment || *heal != number || *ballot != decree.ballot() {
                    return HealStep::Ignored;
                }
                let value = match decree.on_promise(from, vote.clone()) {
                    DecreePromise::Ignored => return HealStep::Ignored,
                    DecreePromise::Counted { remaining } => {
                        return HealStep::Promised { remaining };
                    }
                    DecreePromise::Quorum(value) => value,
                };
                // Every value of this heal sits on the set the chain gives
                // for the heal before it (`Based`): a vote that another
                // proposer left was opened on the same chain record.
                assert!(
                    value.base == *order.base(),
                    "R8: a proposed heal sits on the set of the heal before it"
                );
                let adopted = decree.adopted_prior_vote();
                probe!(
                    sometimes,
                    adopted,
                    "healer: a heal adopts another healer's vote"
                );
                let ballot = decree.ballot();
                assert!(
                    decree.value() == Some(&value),
                    "the decree proposes the selected value"
                );
                self.resend();
                HealStep::Proposing {
                    ballot,
                    value,
                    adopted,
                }
            }
            HealReply::Accepted {
                segment,
                heal,
                ballot,
                ..
            } => {
                if *segment != order.segment || *heal != number || *ballot != decree.ballot() {
                    return HealStep::Ignored;
                }
                let value = match decree.on_accepted(from) {
                    AcceptFold::Ignored => return HealStep::Ignored,
                    AcceptFold::Counted { remaining } => return HealStep::Accepted { remaining },
                    AcceptFold::Chosen(value) => value,
                };
                // Every value of this heal sits on the set the chain gives
                // for the heal before it (`Based`): a vote that another
                // proposer left was opened on the same chain record.
                assert!(
                    value.base == *order.base(),
                    "R8: a chosen heal sits on the set of the heal before it"
                );
                self.phase = HealerPhase::Publishing {
                    set: set.clone(),
                    order: order.clone(),
                    chosen: value.clone(),
                    acks: BTreeSet::new(),
                };
                self.resend();
                HealStep::Chosen { number, value }
            }
            HealReply::Nacked {
                segment,
                heal,
                ballot,
                promised,
                ..
            } => {
                if *segment != order.segment || *heal != number || *ballot != decree.ballot() {
                    return HealStep::Ignored;
                }
                let already = decree.preempted().is_some();
                decree.on_nack(*promised);
                if already || decree.preempted().is_none() {
                    return HealStep::Ignored;
                }
                probe!(reachable, "healer: a higher promise preempts a heal");
                HealStep::Preempted {
                    ballot: *ballot,
                    promised: *promised,
                }
            }
            HealReply::Published { .. } | HealReply::Heals { .. } | HealReply::Refused { .. } => {
                HealStep::Ignored
            }
        }
    }

    fn fold_publishing(&mut self, from: MatchmakerId, reply: &HealReply) -> HealStep {
        let HealerPhase::Publishing {
            set,
            order,
            chosen,
            acks,
        } = &mut self.phase
        else {
            unreachable!("fold_publishing runs in the Publishing phase");
        };
        let HealReply::Published { segment, last, .. } = reply else {
            return HealStep::Ignored;
        };
        let number = order.number();
        if *segment != order.segment || last.is_none_or(|last| last < number) {
            return HealStep::Ignored;
        }
        if !acks.insert(from) {
            return HealStep::Ignored;
        }
        assert!(
            acks.len() <= set.members().len(),
            "a publish counts each member once"
        );
        if !set.has_quorum(acks) {
            return HealStep::Published {
                remaining: set.remaining(acks),
            };
        }
        let mut heals = order.heals.clone();
        heals.insert(number, chosen.clone());
        let segment = order.segment;
        // The heals of the record keep their shape.
        let record = SegmentRecord {
            start: order.start,
            opening: None,
            end: Some(order.end),
            heals: heals.clone(),
        };
        record.assert_shape(segment);
        assert!(
            heals.last_key_value().map(|(k, _)| *k) == Some(number),
            "the published heal is the last of the record"
        );
        assert!(
            heals.len() == usize::try_from(number.0).expect("a heal number fits in usize"),
            "the record holds every heal up to the published one"
        );
        self.abort();
        HealStep::Done { segment, heals }
    }

    /// Drop the running heal.
    fn abort(&mut self) {
        self.phase = HealerPhase::Idle;
        self.pending.clear();
        self.elapsed = 0;
        assert!(!self.is_busy(), "an aborted heal is idle");
        assert!(self.pending.is_empty(), "an aborted heal sends nothing");
    }
}

/// The decree of one heal, at `ballot`, over the members of `set` under a
/// majority (the only matchmaker quorum paros supports).
fn heal_decree(ballot: Ballot, set: &MatchmakerSet, value: Heal) -> HealDecree {
    let acceptors = AcceptorConfig::new(set.members().to_vec(), QuorumSystem::Majority);
    let decree = HealDecree::new(ballot, acceptors, value);
    assert!(
        decree.acceptors().members() == set.members(),
        "a heal decree runs over the members of its set"
    );
    assert!(
        decree.ballot() == ballot,
        "a heal decree runs at its ballot"
    );
    decree
}

#[cfg(test)]
mod tests;
