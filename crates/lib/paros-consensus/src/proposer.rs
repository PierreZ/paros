//! The **proposer** component: the leader-side tallies of Multi-Paxos — the
//! Phase-1 election, its CTRL repair probe, the per-slot Phase-2 rounds and
//! the bounded recovery a fresh leadership drains — judged over a
//! [`QuorumSystem`](crate::membership::QuorumSystem), never over a raw count.
//!
//! The component holds **volatile** state only: everything here dies whole
//! when a leadership does ([`Proposer::abandon`]), and none of it is ever
//! persisted. It decides three things and nothing else:
//!
//! - **Phase 1 is complete** when *every* prior configuration holds a quorum
//!   of promises (`Election::covered`, the #121 rule — `quorum(C1) AND
//!   quorum(C2)`, never `quorum(union)`), and the winner's recovered suffix
//!   is the highest-ballot report per slot (P2c, at the merge).
//! - **A faulty slot is decidable** once a full Phase-1 quorum of qualifying
//!   answers holds in every prior configuration (CTRL R2/R3); until then it
//!   is blocked and the repair probe keeps asking the stragglers.
//! - **A slot is chosen** once a Phase-2 quorum of the ballot's configuration
//!   accepted the round's command ([`Rounds::decided`]).
//!
//! What it deliberately does *not* know: the node's role, its timers, the
//! wire (it builds no message), the acceptor's durable state (the caller
//! hands in its own records when Phase 1 opens) and the replica's chosen
//! prefix (the caller passes a predicate where the tally needs one). A
//! component must not acquire knowledge merely because the current
//! deployment colocates it — the same [`Proposer`] runs a single decree over
//! a one-slot log and a Multi-Paxos leadership over an unbounded one.
//!
//! Which is why it is generic over both halves of what a deployment brings:
//! `Id`, the identity its quorums are counted in (node ids for the acceptor
//! pool, matchmaker ids for the handover's decree over `M_g`), and `V`, the
//! value its rounds carry — of which it needs only
//! [`Fingerprint`](crate::types::Fingerprint), the "which value is this" an
//! `Accepted` reports. The node deployment is `Proposer<NodeId, Command>`.
//!
//! [`ColocatedNode`](crate::ColocatedNode) is the wiring: it opens the phases, feeds the
//! folds, turns the outcomes into messages and role transitions, and pumps
//! the recovery one bounded page at a time.

mod authority;
mod election;
mod fence;
mod probe;
mod recovery;
mod rounds;

use std::collections::{BTreeMap, BTreeSet};

pub use self::authority::Authority;
pub use self::election::Election;
pub use self::fence::Fence;
pub use self::probe::{RepairProbe, RepairQuery};
pub use self::recovery::{Recovery, RecoveryStep};
pub use self::rounds::{Custody, Round, Rounds};
use crate::contract::limits::PROMISE_BATCH;
use crate::membership::AcceptorConfig;
use crate::types::{Ballot, Slot};

/// The paging half every Phase-1 tally shares: which ballot it counts for,
/// where its `Prepare` started, who has answered **completely**, and where
/// each non-terminal answerer's next page must begin.
///
/// A `Promise` is paged ([`crate::contract::limits::PROMISE_BATCH`]), so both Phase-1-shaped
/// tallies — the election and the leader's repair probe — run the same
/// six-step fold: refuse a page for another ballot or from a sender already
/// done, refuse one whose shape or cursor is wrong, merge what it carries,
/// then either record the continuation cursor or mark the sender answered.
/// Only the *merge* differs between the two (the election takes every slot,
/// the probe only its still-blocked ones), so the merge stays with them and
/// the rest lives here.
///
/// Public so that a Phase-1 tally outside the core pages its promises by the
/// same rule: it knows a ballot, a first slot and a cursor for each sender,
/// and no layout of the log.
///
/// ```
/// use std::collections::{BTreeMap, BTreeSet};
/// use paros_consensus::proposer::{PromiseFold, PromiseTally};
/// use paros_consensus::{Ballot, NodeId, Slot};
///
/// let ballot = Ballot { round: 1, node: NodeId(0), step: 0 };
/// let mut tally = PromiseTally::new(ballot, Slot(0), BTreeSet::new());
/// let votes = BTreeMap::from([(Slot(0), (ballot, "x"))]);
/// let none = BTreeMap::new();
/// // A first page at the first slot, with more to come.
/// assert!(tally.accepts(NodeId(1), ballot, Slot(0), &votes, &none, Some(Slot(1))));
/// assert_eq!(tally.close_page(NodeId(1), Some(Slot(1))), PromiseFold::Continue(Slot(1)));
/// assert_eq!(tally.cursor(NodeId(1)), Slot(1));
/// // A page at the old cursor is refused; the last page at the new one counts.
/// let empty: BTreeMap<Slot, (Ballot, &str)> = BTreeMap::new();
/// assert!(!tally.accepts(NodeId(1), ballot, Slot(0), &empty, &none, None));
/// assert!(tally.accepts(NodeId(1), ballot, Slot(1), &empty, &none, None));
/// assert_eq!(tally.close_page(NodeId(1), None), PromiseFold::Answered);
/// assert!(tally.answered().contains(&NodeId(1)));
/// ```
#[derive(Clone, Debug)]
pub struct PromiseTally<Id> {
    /// The ballot this tally counts promises for.
    ballot: Ballot,
    /// First slot the `Prepare` covered; the cursor a first page must carry.
    from_slot: Slot,
    /// Acceptors (incl. self) whose complete suffix answer has been merged.
    answered: BTreeSet<Id>,
    /// Next suffix-page cursor expected from each non-terminal answerer.
    promise_next: BTreeMap<Id, Slot>,
}

impl<Id: Copy + Ord> PromiseTally<Id> {
    /// A tally at `ballot` from `from_slot`, with `answered` already holding
    /// whoever answered before it opened (the candidate itself, or the
    /// election's promise quorum when a probe inherits it).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error, never
    /// an operating condition.
    #[must_use]
    pub fn new(ballot: Ballot, from_slot: Slot, answered: BTreeSet<Id>) -> Self {
        let tally = Self {
            ballot,
            from_slot,
            answered,
            promise_next: BTreeMap::new(),
        };
        tally.assert_invariants();
        tally
    }

    /// The paging invariants: a sender is either mid-suffix (a cursor) or
    /// answered, never both, and every continuation cursor lies strictly past
    /// the first slot (a page only ever advances).
    fn assert_invariants(&self) {
        assert!(
            self.promise_next
                .keys()
                .all(|id| !self.answered.contains(id)),
            "an answered sender owes no further page"
        );
        assert!(
            self.promise_next
                .values()
                .all(|next| *next > self.from_slot),
            "a continuation cursor lies past the first slot"
        );
    }

    /// Steps 1 and 2 of the fold: whether this page counts at all — the right
    /// ballot, a sender not already done, and a page whose shape and cursor
    /// are what this sender owes next. Wire input, so a refusal is a `false`,
    /// never an assert.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error, never
    /// an operating condition.
    #[must_use]
    pub fn accepts<V>(
        &self,
        from: Id,
        ballot: Ballot,
        from_slot: Slot,
        accepted: &BTreeMap<Slot, (Ballot, V)>,
        faulty: &BTreeMap<Slot, Ballot>,
        next_from_slot: Option<Slot>,
    ) -> bool {
        if self.ballot != ballot || self.answered.contains(&from) {
            return false;
        }
        let expected = self.cursor(from);
        promise_page_shape_valid(expected, accepted, faulty, from_slot, next_from_slot)
    }

    /// Steps 5 and 6: a page that carries a continuation cursor leaves the
    /// sender mid-suffix; a terminal page marks it answered. The caller
    /// closes only a page that [`Self::accepts`] took.
    ///
    /// # Panics
    ///
    /// If `from` already answered completely, or if `next_from_slot` does
    /// not lie past the sender's cursor: a page that `accepts` refuses.
    pub fn close_page(&mut self, from: Id, next_from_slot: Option<Slot>) -> PromiseFold {
        // Precondition, paired with `accepts`: only a sender still owing a
        // page reaches the close.
        assert!(
            !self.answered.contains(&from),
            "a page closes for a sender still owing one"
        );
        let previous = self.cursor(from);
        let fold = if let Some(next) = next_from_slot {
            assert!(next > previous, "a continuation cursor only advances");
            self.promise_next.insert(from, next);
            PromiseFold::Continue(next)
        } else {
            self.promise_next.remove(&from);
            self.answered.insert(from);
            PromiseFold::Answered
        };
        // Postconditions, one for each outcome: a continuation leaves the
        // sender at the new cursor, a last page counts its answer.
        assert!(
            !matches!(fold, PromiseFold::Continue(next) if self.promise_next.get(&from) != Some(&next)),
            "a continuation leaves the sender at its new cursor"
        );
        assert!(
            fold != PromiseFold::Answered || self.answered.contains(&from),
            "a last page counts the sender's answer"
        );
        self.assert_invariants();
        fold
    }

    /// Raise the first slot of the tally to `first`: no slot below it is
    /// asked again. A sender mid-suffix at or below `first` starts again at
    /// `first`; one past it keeps its cursor. A first slot at or above
    /// `first` stays.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error, never
    /// an operating condition.
    pub fn raise_from(&mut self, first: Slot) {
        if first <= self.from_slot {
            return;
        }
        self.from_slot = first;
        self.promise_next.retain(|_, next| *next > first);
        self.assert_invariants();
    }

    /// The senders whose complete answer the tally counted, with whoever
    /// answered before it opened.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error, never
    /// an operating condition.
    #[must_use]
    pub fn answered(&self) -> &BTreeSet<Id> {
        // An answered sender owes no page, so it holds no cursor.
        assert!(
            self.answered
                .iter()
                .all(|id| !self.promise_next.contains_key(id)),
            "an answered sender holds no cursor"
        );
        assert!(
            self.promise_next
                .values()
                .all(|next| *next > self.from_slot),
            "a sender mid-suffix holds a cursor past the first slot"
        );
        &self.answered
    }

    /// The slot the next page of `from` must start at: its continuation
    /// cursor when it is mid-suffix, else the first slot. Meaningless for a
    /// sender that already answered, whose pages the tally refuses.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error, never
    /// an operating condition.
    #[must_use]
    pub fn cursor(&self, from: Id) -> Slot {
        let cursor = self
            .promise_next
            .get(&from)
            .copied()
            .unwrap_or(self.from_slot);
        assert!(
            cursor >= self.from_slot,
            "a sender's cursor never precedes the first slot"
        );
        assert!(
            cursor == self.from_slot || !self.answered.contains(&from),
            "only a sender mid-suffix holds a cursor past the first slot"
        );
        cursor
    }
}

/// How one `Promise` page folded into a tally.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromiseFold {
    /// Not merged: no matching tally, a sender already counted, or a page at
    /// the wrong cursor / of the wrong shape.
    Ignored,
    /// Merged; the sender has more pages and the next one starts here.
    Continue(Slot),
    /// Merged; the sender's complete suffix is now counted.
    Answered,
}

/// The campaign a Phase 1 opens for ([`Proposer::open_phase1`]).
#[derive(Clone, Debug)]
pub struct Campaign<Id> {
    /// The candidate's own acceptor identity, when it has one: it is then
    /// its own first acceptor, and never one of its own Phase-1 addressees.
    /// `None` on a deployment where the proposer is not an acceptor at all —
    /// the matchmaker-set handover's decree, driven by a node over the
    /// matchmakers of `M_g`.
    pub me: Option<Id>,
    /// The ballot the campaign runs at.
    pub ballot: Ballot,
    /// `C_b`: the configuration Phase 2 runs under once won.
    pub config: AcceptorConfig<Id>,
    /// `H_b`: the prior configurations whose quorums Phase 1 needs.
    pub prior: Vec<AcceptorConfig<Id>>,
    /// First slot the campaign recovers.
    pub from_slot: Slot,
}

/// A blocked slot the probe tally resolved ([`Proposer::resolve_probe`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProbeDecision<V> {
    /// The slot.
    pub(crate) slot: Slot,
    /// The value to re-propose: the best reported `have` (Case 1), or `None`
    /// when a full Q1 of qualifying answers reported nothing (Case 2) and the
    /// caller fills the slot itself. The proposer never *invents* a value —
    /// what a "nothing here" filler is belongs to the deployment, exactly as
    /// it does for [`RecoveryStep::Fill`].
    pub command: Option<V>,
}

/// What a closed, won Phase 1 hands the leadership
/// ([`Proposer::close_phase1`]).
#[derive(Clone, Debug)]
pub struct Phase1Outcome<Id, V> {
    /// The won ballot.
    pub ballot: Ballot,
    /// `C_b`: the configuration Phase 2 runs under.
    pub config: AcceptorConfig<Id>,
    /// `H_b`: the prior configurations the election covered.
    pub prior: Vec<AcceptorConfig<Id>>,
    /// Every acceptor whose promise was counted.
    pub(crate) promised_by: BTreeSet<Id>,
    /// The highest-ballot report per slot (P2c), for the whole campaign
    /// range — including slots below the caller's chosen prefix, which a
    /// faulty chosen record can pull the range down to.
    pub recovered: BTreeMap<Slot, (Ballot, V)>,
    /// The faulty-reported slots the tally could not decide (Case 3): they
    /// went to the repair probe, which is open iff this is non-empty.
    pub(crate) blocked: BTreeSet<Slot>,
    /// The highest slot any report (accepted or faulty) named.
    pub(crate) highest_reported: Option<Slot>,
}

/// The qualifying answers among `answered` for a faulty-reported slot.
///
/// The unified CTRL restatement (R2/R3): let `threshold` be the highest
/// reported `have` ballot at the slot (`None` when nothing was reported). A
/// chosen value at or below `threshold` is value-identical to the best `have`
/// (the P2c chain), and a value chosen *above* it would leave a record at
/// ballot `> threshold` on some member of every Q2 — so an acceptor's answer
/// qualifies when it reported either nothing (`none`) or a record at ballot
/// `<= threshold`.
///
/// A public function so that a Phase-1 tally outside the core, over its own
/// reports, applies the same rule: it names no slot range and no layout of
/// the configurations.
///
/// ```
/// use std::collections::{BTreeMap, BTreeSet};
/// use paros_consensus::proposer::qualifying_answers;
/// use paros_consensus::{Ballot, NodeId};
///
/// let b = |round| Ballot { round, node: NodeId(9), step: 0 };
/// let answered = BTreeSet::from([NodeId(1), NodeId(2), NodeId(3)]);
/// // Node 2 holds a faulty record at ballot 4, above the best readable 3.
/// let reporters = BTreeMap::from([(NodeId(2), b(4)), (NodeId(3), b(3))]);
/// let qualifying = qualifying_answers(&answered, Some(&reporters), Some(b(3)));
/// assert_eq!(qualifying, BTreeSet::from([NodeId(1), NodeId(3)]));
/// ```
///
/// # Panics
///
/// When an assertion on its own postcondition fails: a programmer error,
/// never an operating condition.
#[must_use]
pub fn qualifying_answers<Id: Copy + Ord>(
    answered: &BTreeSet<Id>,
    reporters: Option<&BTreeMap<Id, Ballot>>,
    threshold: Option<Ballot>,
) -> BTreeSet<Id> {
    let qualifying: BTreeSet<Id> = answered
        .iter()
        .filter(|node| {
            reporters
                .and_then(|reporters| reporters.get(*node))
                .is_none_or(|ballot| Some(*ballot) <= threshold)
        })
        .copied()
        .collect();
    // Postcondition: a reporter above the threshold never qualifies.
    if let Some(reporters) = reporters {
        assert!(
            reporters
                .iter()
                .filter(|(_, ballot)| Some(**ballot) > threshold)
                .all(|(node, _)| !qualifying.contains(node)),
            "a faulty report above the threshold never qualifies"
        );
    }
    qualifying
}

/// The members of `configs`, unioned: sorted and deduplicated, so the
/// Phase-1 addressee list ([`Election::targets`]) and the probe's straggler
/// list ([`RepairProbe::requery`]) — both unions over the prior
/// configurations — derive it one way.
fn member_union<'a, Id: Copy + Ord + 'a>(
    configs: impl IntoIterator<Item = &'a AcceptorConfig<Id>>,
) -> Vec<Id> {
    let mut members: Vec<Id> = configs
        .into_iter()
        .flat_map(|c| c.members().iter().copied())
        .collect();
    members.sort_unstable();
    members.dedup();
    assert!(
        members.windows(2).all(|pair| pair[0] < pair[1]),
        "a member union is strictly ascending"
    );
    members
}

/// Whether a faulty-reported slot is decidable: a full Q1 of qualifying
/// answers holds in **every** prior configuration, so quorum intersection
/// rules out a hidden chosen value in each of them. Then the best `have` is
/// decided (Case 1) or, with no `have` at all, `Noop` (Case 2 — a full Q1 of
/// `none` per configuration). Anything less is Case 3: wait. With no prior
/// configuration at all nothing could have been chosen below this ballot, so
/// the slot is decidable outright.
///
/// Proved in simulation (#267): asking the newest prior configuration alone
/// lets a successor whose own members never held the slot fill it with
/// `Noop` while the departed member holding its only clean copy is down,
/// and the sweep goes red on two values decided for one slot (witness
/// 9147512841470386050).
///
/// Public for a Phase-1 tally outside the core, as [`qualifying_answers`]:
/// a caller passes each configuration whose Phase-1 quorum it needs (each
/// column of a grid as its own configuration, never their union).
///
/// ```
/// use std::collections::{BTreeMap, BTreeSet};
/// use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
/// use paros_consensus::proposer::slot_decidable;
/// use paros_consensus::{Ballot, NodeId};
///
/// let b = |round| Ballot { round, node: NodeId(9), step: 0 };
/// let config = AcceptorConfig::new(vec![NodeId(1), NodeId(2), NodeId(3)], QuorumSystem::Majority);
/// let reporters = BTreeMap::from([(NodeId(2), b(4))]);
/// let two = BTreeSet::from([NodeId(1), NodeId(2)]);
/// assert!(!slot_decidable(&[config.clone()], &two, Some(&reporters), Some(b(3))));
/// let three = BTreeSet::from([NodeId(1), NodeId(2), NodeId(3)]);
/// assert!(slot_decidable(&[config], &three, Some(&reporters), Some(b(3))));
/// ```
///
/// # Panics
///
/// When an assertion of [`qualifying_answers`] fails: a programmer error.
#[must_use]
pub fn slot_decidable<Id: Copy + Ord>(
    prior: &[AcceptorConfig<Id>],
    answered: &BTreeSet<Id>,
    reporters: Option<&BTreeMap<Id, Ballot>>,
    threshold: Option<Ballot>,
) -> bool {
    let qualifying = qualifying_answers(answered, reporters, threshold);
    prior
        .iter()
        .all(|config| config.has_phase1_quorum(&qualifying))
}

/// A `Promise` page is useful only at the exact requested cursor, carries at
/// most the advertised bound across both tri-state maps, keeps them disjoint,
/// and advances its continuation past everything it reported. A page with a
/// cursor carries at least one entry: the sender's own page size
/// ([`crate::Limits::promise_page`], #338) is a per-node tunable under
/// [`PROMISE_BATCH`], so the receiver cannot ask for an exactly full page.
fn promise_page_shape_valid<V>(
    expected: Slot,
    accepted: &BTreeMap<Slot, (Ballot, V)>,
    faulty: &BTreeMap<Slot, Ballot>,
    from_slot: Slot,
    next_from_slot: Option<Slot>,
) -> bool {
    let len = accepted.len() + faulty.len();
    from_slot == expected
        && len <= PROMISE_BATCH
        && accepted.keys().all(|slot| *slot >= from_slot)
        && faulty
            .keys()
            .all(|slot| *slot >= from_slot && !accepted.contains_key(slot))
        && next_from_slot.is_none_or(|next| {
            // Past the last entry, so past `from_slot` too.
            len > 0
                && accepted.keys().next_back().is_none_or(|last| next > *last)
                && faulty.keys().next_back().is_none_or(|last| next > *last)
        })
}

/// Merge one reported `(ballot, command)` for `slot` into a highest-ballot
/// tally: **the P2c selection rule**, at the merge. Keep the highest-ballot
/// report, ignore a lower one, and *assert* that two reports at one ballot
/// agree — one ballot has exactly one proposer (P2b), so a disagreement is a
/// protocol violation, not a tie to break. Silently keeping the first of two
/// would let two proposers with different arrival orders select different
/// values at one ballot, which is the one thing the rule exists to prevent.
///
/// Public for a Phase-1 tally outside the core, as [`qualifying_answers`].
///
/// ```
/// use std::collections::BTreeMap;
/// use paros_consensus::proposer::merge_report;
/// use paros_consensus::{Ballot, NodeId, Slot};
///
/// let b = |round| Ballot { round, node: NodeId(9), step: 0 };
/// let mut tally = BTreeMap::new();
/// merge_report(&mut tally, Slot(0), b(2), "x");
/// merge_report(&mut tally, Slot(0), b(1), "y");
/// merge_report(&mut tally, Slot(0), b(3), "z");
/// merge_report(&mut tally, Slot(0), b(3), "z");
/// assert_eq!(tally[&Slot(0)], (b(3), "z"));
/// ```
///
/// # Panics
///
/// If two reports at one ballot disagree.
pub fn merge_report<V: PartialEq>(
    tally: &mut BTreeMap<Slot, (Ballot, V)>,
    slot: Slot,
    ballot: Ballot,
    command: V,
) {
    // Either arrival order counts: a lower report after a higher one is
    // dropped by the first arm, a higher one after a lower replaces it.
    probe!(
        sometimes,
        tally
            .get(&slot)
            .is_some_and(|(held_ballot, held)| *held_ballot != ballot && *held != command),
        "phase1: a promise quorum reports two different values for one slot and P2c keeps the higher ballot"
    );
    match tally.get(&slot) {
        Some((held, _)) if ballot < *held => return,
        Some((held, recorded)) if ballot == *held => {
            // One command per (slot, ballot) (P2b), seen across two
            // acceptors. The trust rule (decision 30): two correct acceptors
            // that voted at one ballot voted for the one `Accept` its owner
            // sent for the slot, so their reports agree. A disagreement is a
            // detected safety violation.
            assert!(
                *recorded == command,
                "two Phase-1 reports of one (slot, ballot) agree on the command"
            );
            return;
        }
        _ => {}
    }
    tally.insert(slot, (ballot, command));
    assert!(
        tally.get(&slot).is_some_and(|(held, _)| *held == ballot),
        "a higher report replaces the tally's entry"
    );
}

/// The proposer component (see the module doc), over the acceptor identity
/// `Id` its tallies count and the value `V` its rounds carry.
#[derive(Clone, Debug)]
pub struct Proposer<Id, V> {
    /// The open Phase 1 while a candidate. `None` once leader.
    election: Option<Election<Id, V>>,
    /// The leader's open repair probe (Stage 8, CTRL).
    probe: Option<RepairProbe<Id, V>>,
    /// The Phase-2 tally: the per-slot in-flight rounds the leader streams
    /// and their re-send cursor — a standalone [`Rounds`] this role embeds
    /// and exposes whole (the proxy leader of #142 embeds the same one).
    rounds: Rounds<Id, V>,
    /// Remaining bounded recovery work for the current leadership.
    recovery: Option<Recovery<V>>,
    /// Next slot a fresh proposal is allocated at. The **one** piece of this
    /// component that outlives a leadership: it is derived from the durable
    /// accepted log (at boot, at a trim-point jump, at a won Phase 1), not
    /// from a Phase-1 tally.
    next_slot: Slot,
    /// The leadership's standing authority — the fence and the
    /// `CheckQuorum` window — a standalone
    /// [`Authority`] this role embeds and exposes whole, as it embeds its
    /// [`Rounds`].
    authority: Authority<Id>,
    /// The fence Phase 1 of a leader's move ([`Fence`]): open from the
    /// switch to the next step of the ballot until each prior configuration
    /// promised it. `None` on every other leadership.
    fence: Option<Fence<Id>>,
}

impl<Id, V> Default for Proposer<Id, V> {
    fn default() -> Self {
        Self {
            election: None,
            probe: None,
            rounds: Rounds::default(),
            recovery: None,
            next_slot: Slot(0),
            authority: Authority::default(),
            fence: None,
        }
    }
}

impl<Id: Copy + Ord, V> Proposer<Id, V> {
    /// A proposer with nothing open.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The Phase-2 tally: the in-flight rounds of the leadership and their
    /// re-send cursor.
    #[must_use]
    pub fn rounds(&self) -> &Rounds<Id, V> {
        &self.rounds
    }

    /// The Phase-2 tally, to open, fold, decide, move and close rounds. A
    /// candidate holds no round: [`Proposer::assert_invariants`] checks it.
    pub fn rounds_mut(&mut self) -> &mut Rounds<Id, V> {
        &mut self.rounds
    }

    /// The standing authority of the leadership: the fence and the
    /// `CheckQuorum` window.
    #[must_use]
    pub fn authority(&self) -> &Authority<Id> {
        &self.authority
    }

    /// The standing authority, to open, prove, credit, tick, close and
    /// renew. A candidate holds no fence: [`Proposer::assert_invariants`]
    /// checks it.
    pub fn authority_mut(&mut self) -> &mut Authority<Id> {
        &mut self.authority
    }

    /// The open fence Phase 1 of a move, if any.
    #[must_use]
    pub fn fence(&self) -> Option<&Fence<Id>> {
        self.fence.as_ref()
    }

    /// The open fence Phase 1 of a move, to fold a promise into.
    pub(crate) fn fence_mut(&mut self) -> Option<&mut Fence<Id>> {
        self.fence.as_mut()
    }

    /// Open the fence Phase 1 of a move, or close it (`None`).
    pub(crate) fn set_fence(&mut self, fence: Option<Fence<Id>>) {
        self.fence = fence;
    }

    /// The component's own cross-field invariants. The proposer holds no
    /// durable state and no floor of its own: "no in-flight round survives
    /// below the compaction floor" couples two roles, so it is asserted by
    /// the wiring that owns both (`ColocatedNode::assert_invariants`).
    ///
    /// # Panics
    ///
    /// Panics when a proposer invariant is broken: a programmer error, never
    /// an operating condition.
    pub fn assert_invariants(&self) {
        // A probe is opened only by a won election and closes with its last
        // blocked slot, so an open one always has work.
        assert!(
            self.probe.as_ref().is_none_or(|p| !p.blocked.is_empty()),
            "an open repair probe holds at least one blocked slot"
        );
        // A campaign holds no leadership tally: the probe and the recovery
        // are opened only by a closed (won) election, and a new campaign
        // abandons both first.
        if self.election.is_some() {
            assert!(self.probe.is_none(), "a candidate holds no repair probe");
            assert!(self.recovery.is_none(), "a candidate holds no recovery");
            assert!(self.rounds.is_empty(), "a candidate holds no Phase-2 round");
            assert!(
                self.authority.fence().is_none(),
                "a candidate holds no fence"
            );
        }
        // The fence is everything a predecessor could have acked: it sits
        // below the allocator frontier that a fresh leadership installs
        // first.
        if let Some(fence) = self.authority.fence() {
            assert!(
                fence < self.next_slot,
                "a leadership's fence lies below its frontier"
            );
        }
        if let Some(probe) = &self.probe {
            probe.assert_invariants();
        }
    }

    /// Drop every open tally: the campaign, the probe, the rounds, the
    /// recovery, the re-send cursor, and the standing authority (the fence
    /// and the `CheckQuorum` window).
    /// Leadership state dies whole.
    ///
    /// The allocator frontier is the deliberate exception: it is not a
    /// Phase-1 tally but a fact about the log this node holds (see
    /// [`Proposer::next_slot`]).
    pub fn abandon(&mut self) {
        self.election = None;
        self.probe = None;
        self.rounds.clear();
        self.recovery = None;
        self.authority.clear();
        self.fence = None;
    }
}

impl<Id: Copy + Ord, V> Proposer<Id, V> {
    /// The next slot a fresh proposal is allocated at — the **allocator
    /// frontier**. It only moves forward within one leadership: a frontier that
    /// moved back would open a second round at a `(slot, ballot)`.
    #[must_use]
    pub fn next_slot(&self) -> Slot {
        self.next_slot
    }

    /// Take the next slot and advance the frontier past it.
    ///
    /// # Panics
    ///
    /// If the slot space is exhausted, or a round is already open at the
    /// frontier (the allocator only ever hands out fresh slots).
    pub(crate) fn allocate(&mut self) -> Slot {
        let slot = self.next_slot;
        assert!(slot.0 < u64::MAX, "the slot space is never exhausted");
        assert!(
            !self.rounds.by_slot().contains_key(&slot),
            "the allocator hands out a slot no round holds"
        );
        self.next_slot = Slot(slot.0 + 1);
        slot
    }

    /// Install the frontier a fresh leadership starts allocating from: what a
    /// won Phase 1 derived from its quorum report.
    pub(crate) fn set_next_slot(&mut self, slot: Slot) {
        self.next_slot = slot;
    }

    /// Raise the frontier to `slot` if it sits below — the monotone form an
    /// trim-point jump uses, whose boundary may sit above everything this
    /// node had.
    pub(crate) fn raise_next_slot(&mut self, slot: Slot) {
        self.next_slot = self.next_slot.max(slot);
    }

    /// Whether a `Nack` for `ballot` at `slot` supersedes work this proposer
    /// has in flight: the open campaign at that ballot, or the open round at
    /// that slot and ballot.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn supersedes(&self, ballot: Ballot, slot: Slot) -> bool {
        let campaign = self
            .election
            .as_ref()
            .is_some_and(|e| e.promises.ballot == ballot);
        let round = self.rounds.is_open_at(slot, ballot);
        // A campaign and a Phase-2 round never coexist, so a Nack supersedes
        // at most one of them.
        if campaign {
            assert!(
                !round,
                "a Nack supersedes a campaign or a round, never both"
            );
        }
        campaign || round
    }
}

#[cfg(test)]
mod tests;
