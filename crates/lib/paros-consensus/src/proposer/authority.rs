//! The leadership's **standing Phase-2 authority**: the fence a fresh
//! leadership must cover before its inherited suffix is settled, and the
//! `CheckQuorum` window that keeps proving the authority still holds.
//!
//! Both die with the leadership ([`Proposer::abandon`](super::Proposer::abandon)).
//! They are one **standalone tally**, [`Authority`], that the
//! [`Proposer`](super::Proposer) embeds and exposes whole (`Proposer::authority`,
//! `Proposer::authority_mut`), exactly as it embeds its Phase-2
//! [`Rounds`](super::Rounds): none of it is a Paxos tally — it is what a
//! *leadership* holds beside its rounds. The tally only counts; how many
//! ticks are too many, and what to do when the window empties, stay with
//! the wiring.
//!
//! The window also keeps, for each member of the leadership's
//! configuration, the number of windows in a row that closed without its
//! ack ([`Authority::missed`]). It only observes: no rule of the protocol
//! reads it. A driver or a journal controller reads it to see a silent
//! member (#1564 (journal controller, version 1)).
//!
//! The read-index rounds that once lived here retired with the read-index
//! path (#243): every read is a leaderless quorum read
//! ([`crate::quorum_read`]), which touches no leader state.

use std::collections::{BTreeMap, BTreeSet};

use crate::membership::AcceptorConfig;
use crate::types::Slot;

/// The leadership's **standing authority**: the fence and the `CheckQuorum`
/// window (see the module doc). Volatile, like everything the proposer
/// holds: it dies whole with the leadership (`Authority::clear`).
#[derive(Clone, Debug)]
pub struct Authority<Id> {
    /// The fresh-leader fence (see [`Authority::fence`]).
    fence: Option<Slot>,
    /// `CheckQuorum` (#95): the distinct acceptors (incl. self) whose
    /// ballot-matching `HeartbeatAck` or `Accepted` arrived inside the
    /// current window.
    quorum_acked_by: BTreeSet<Id>,
    /// `CheckQuorum`: ticks since the window last closed with a quorum.
    quorum_elapsed: u64,
    /// For each member of the configuration that missed the last window:
    /// the windows in a row that closed with a quorum but without its ack.
    /// A member that acked the last window has no entry.
    missed: BTreeMap<Id, u64>,
    /// The acceptors that last proved they answer this leadership: the
    /// promises of the election it won ([`Authority::prove`]), then the acks
    /// of each window that closed ([`Authority::close`]). `None` until one
    /// of the two.
    #[expect(
        clippy::box_collection,
        reason = "one pointer in place of a set keeps a ColocatedNode small enough that a test holds five on the stack"
    )]
    proven: Option<Box<BTreeSet<Id>>>,
}

impl<Id> Default for Authority<Id> {
    fn default() -> Self {
        Self {
            fence: None,
            quorum_acked_by: BTreeSet::new(),
            quorum_elapsed: 0,
            missed: BTreeMap::new(),
            proven: None,
        }
    }
}

impl<Id: Copy + Ord> Authority<Id> {
    /// An authority with no fence and an empty window.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Drop the fence and the window: the authority dies whole with the
    /// leadership that held it.
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    // ---- the fence ----------------------------------------------------------

    /// The fresh-leader fence: the highest slot the winning prepare quorum
    /// reported (`next_slot - 1` at election). Everything a previous leader may have
    /// acked sits at or below it (quorum intersection + the `Prepare` floor
    /// guard). The GC campaign counts chosen indices past it.
    #[must_use]
    pub fn fence(&self) -> Option<Slot> {
        self.fence
    }

    /// Open a fresh leadership's authority: install its fence and start a
    /// fresh `CheckQuorum` window holding `own_vote` (the leader's own
    /// acceptor vote, absent when it is not a member of its own
    /// configuration).
    pub(crate) fn open(&mut self, fence: Option<Slot>, own_vote: Option<Id>) {
        self.fence = fence;
        self.renew(own_vote);
    }

    // ---- the CheckQuorum window ---------------------------------------------

    /// Start the ack window again from `own_vote` (self is always reachable —
    /// when it is an acceptor at all).
    pub(crate) fn renew(&mut self, own_vote: Option<Id>) {
        self.quorum_elapsed = 0;
        self.quorum_acked_by.clear();
        self.quorum_acked_by.extend(own_vote);
    }

    /// Credit `from` to the current ack window: an ack (a beat ack or an
    /// `Accepted`) at the leadership's own ballot is proof this peer can
    /// still reach us and has not promised past us.
    pub(crate) fn credit(&mut self, from: Id) {
        self.quorum_acked_by.insert(from);
    }

    /// Advance the window's clock by one driver tick and report its new age.
    /// The caller owns the *policy* (how long a window may run); the
    /// proposer only counts, exactly as it does for the repair probe.
    pub(crate) fn tick(&mut self) -> u64 {
        self.quorum_elapsed = self.quorum_elapsed.saturating_add(1);
        self.quorum_elapsed
    }

    /// Close a window that held a quorum of `config`: count one more missed
    /// window for each member of `config` that did not ack it, and forget
    /// the count of each member that did. A member that left `config` loses
    /// its count. The caller then renews the window.
    ///
    /// The count only observes. It is the evidence of a silent member that
    /// a journal controller reads (#1564 (journal controller, version 1)).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn close(&mut self, config: &AcceptorConfig<Id>) {
        assert!(
            self.holds(config),
            "only a window that holds a quorum closes"
        );
        let members = config.members();
        self.missed.retain(|id, _| members.contains(id));
        for &member in members {
            if self.quorum_acked_by.contains(&member) {
                self.missed.remove(&member);
            } else {
                let count = self.missed.entry(member).or_insert(0);
                *count = count.saturating_add(1);
            }
        }
        self.proven = Some(Box::new(self.quorum_acked_by.clone()));
        // Each entry is a member that missed at least the window that closed.
        for (id, count) in &self.missed {
            assert!(*count > 0, "a missed count is at least one window");
            assert!(members.contains(id), "a missed count is of a member");
            assert!(
                !self.quorum_acked_by.contains(id),
                "a member that acked the closed window has no missed count"
            );
        }
    }

    /// Record that the acceptors of `by` answered this leadership: the
    /// promises of the election it won. The next window that closes
    /// replaces them.
    ///
    /// # Panics
    ///
    /// If `by` is empty: a won election rests on promises.
    pub(crate) fn prove(&mut self, by: BTreeSet<Id>) {
        assert!(!by.is_empty(), "a won election rests on promises");
        self.proven = Some(Box::new(by));
    }

    /// The acceptors whose ack at this leadership's ballot arrived inside
    /// the open `CheckQuorum` window (the leader's own vote among them when
    /// it is an acceptor).
    #[must_use]
    pub(crate) fn acked(&self) -> &BTreeSet<Id> {
        &self.quorum_acked_by
    }

    /// The acceptors that last proved they answer this leadership: the
    /// promises of its election, or the acks of its last window that
    /// closed. `None` while neither exists. A caller asks a quorum
    /// question of it through `membership/`.
    ///
    /// # Panics
    ///
    /// If a kept proof is empty: a proof rests on answers.
    #[must_use]
    pub(crate) fn proven(&self) -> Option<&BTreeSet<Id>> {
        if let Some(proven) = &self.proven {
            assert!(!proven.is_empty(), "a proof rests on answers");
        }
        self.proven.as_deref()
    }

    /// The windows in a row that each member of the configuration missed,
    /// counted at each close ([`Authority::close`]). A member with no entry
    /// acked the last window that closed. The count follows the window
    /// boundary: a healthy member whose ack arrives later than one window
    /// after the beat is counted every time. The count only observes, so
    /// that costs nothing; a reader sets its threshold above it.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn missed(&self) -> &BTreeMap<Id, u64> {
        assert!(
            self.missed.values().all(|count| *count > 0),
            "a missed count is at least one window"
        );
        &self.missed
    }

    /// Whether the window holds a **Phase-2** quorum of `config` — the
    /// leader's standing authority.
    ///
    /// Not a Phase-1 question: Phase 1 asks what an earlier ballot *could
    /// have chosen*, and a standing authority asks the opposite — that no
    /// later ballot has decided anything behind this leader's back. A
    /// Phase-2 quorum of this ballot's configuration that acked at this
    /// ballot answers it: every future Phase-1 quorum intersects it
    /// ([`crate::membership::QuorumSystem::cross_intersects`]), so a successor's election
    /// must meet an acceptor that still held this ballot's promise. Under a
    /// grid that is a different requirement than a Phase-1 quorum (one
    /// column, not every column), which is exactly why the tag matters.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn holds(&self, config: &AcceptorConfig<Id>) -> bool {
        let holds = config.has_phase2_quorum(&self.quorum_acked_by);
        if holds {
            assert!(
                !self.quorum_acked_by.is_empty(),
                "a held authority rests on acks"
            );
        }
        holds
    }
}
