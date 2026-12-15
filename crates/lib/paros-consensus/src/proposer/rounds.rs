//! **Phase 2**: the per-slot `Accept` rounds a leader streams and their
//! vote tallies — as a **standalone tally**, [`Rounds`], that the [`Proposer`](super::Proposer) embeds. A
//! caller reaches it through `Proposer::rounds` and `Proposer::rounds_mut`.
//!
//! Why standalone (#142, rung 0): a Phase-2 round is the one tally of the
//! proposer that another deployment runs *without* the rest of the role.
//! Compartmentalized Paxos's proxy leader (§3.1) fans a delegated `Accept`
//! out, folds the `Accepted`s and emits the `Commit` — a Phase-2 tally and
//! nothing else, no election, no recovery, no fence — and the rule that
//! there is **no second Phase-2 kernel** in the crate (exactly as the
//! matchmaker-set decree reuses `Proposer` / `Acceptor` at slot zero rather
//! than growing a kernel of its own) means it must be *this* tally, embedded.
//! So the tally lives here as its own type with its own cursor. The
//! proposer exposes it whole and adds no method of its own over it: the
//! node and the decree kernel call the same `Rounds` methods as the proxy
//! leader, which is a `Rounds` plus routing. The one rule that couples the
//! tally to the rest of the proposer (a candidate holds no round) is in
//! `Proposer::assert_invariants`.
//!
//! What the tally deliberately does not know, like every role: who the
//! leader is, what a message looks like, which configuration is in force
//! (the caller hands the configuration in when it asks for a decision), or
//! what a value *means* — it needs only [`Fingerprint`], the "which value is
//! this" an `Accepted` reports.

use std::collections::{BTreeMap, BTreeSet};

use crate::membership::{AcceptorConfig, ProxyId};
use crate::types::{Ballot, Fingerprint, Slot};

/// **Who folds a round's `Accepted`s**: the opener itself, or a proxy leader
/// it delegated the round to (#142). An explicit state beside the counted
/// one, never a flag: the two answer every question differently — a
/// delegated round counts no vote here, decides nothing here, and is re-sent
/// as a re-delegation rather than a fan-out.
#[derive(Clone, Debug)]
pub enum Custody<Id> {
    /// The opener fans the `Accept` out and folds the `Accepted`s.
    Colocated {
        /// Acceptors (incl. self) that accepted the round's command at its
        /// ballot.
        accepted_by: BTreeSet<Id>,
    },
    /// A proxy fans out and folds; the opener learns the decision from the
    /// proxy's `Commit` and remembers only whom it asked.
    Delegated {
        /// The proxy the round was handed to.
        proxy: ProxyId,
    },
}

impl<Id: Ord> Custody<Id> {
    /// Colocated custody seeded with `own_vote` as its first accept, when
    /// the opener's own record counts (it is an addressee of the round's
    /// column and its promise allowed the self-accept).
    #[must_use]
    pub fn colocated(own_vote: Option<Id>) -> Self {
        let accepted_by: BTreeSet<Id> = own_vote.into_iter().collect();
        Self::Colocated { accepted_by }
    }
}

/// Volatile state of one in-flight per-slot Phase-2 (`Accept`) round.
#[derive(Clone, Debug)]
pub struct Round<Id, V> {
    /// The ballot this slot is being accepted under.
    ballot: Ballot,
    /// The command being accepted for this slot.
    command: V,
    /// Who folds this round's `Accepted`s ([`Custody`]).
    custody: Custody<Id>,
    /// The **column** this round was opened against
    /// ([`AcceptorConfig::column_of`] for the slot): the grid column its
    /// `Accept` was addressed to, and the column its decision is judged
    /// by. `None` under a majority, which names no column.
    column: Option<usize>,
}

impl<Id, V> Round<Id, V> {
    /// The ballot this slot is being accepted under.
    #[must_use]
    pub(crate) fn ballot(&self) -> Ballot {
        self.ballot
    }

    /// The command being accepted for this slot.
    #[must_use]
    pub fn command(&self) -> &V {
        &self.command
    }

    /// The column this round was opened against, `None` when the quorum
    /// system names no column.
    #[must_use]
    pub fn column(&self) -> Option<usize> {
        self.column
    }

    /// Who folds this round's `Accepted`s.
    #[must_use]
    pub fn custody(&self) -> &Custody<Id> {
        &self.custody
    }

    /// The proxy this round is delegated to, if it is.
    #[must_use]
    pub fn proxy(&self) -> Option<ProxyId> {
        match &self.custody {
            Custody::Delegated { proxy, .. } => Some(*proxy),
            Custody::Colocated { .. } => None,
        }
    }

    /// The acceptors (incl. self) whose accept at this round's ballot has
    /// been counted **here**. `None` on a delegated round: its votes are the proxy's.
    #[must_use]
    pub fn accepted_by(&self) -> Option<&BTreeSet<Id>> {
        match &self.custody {
            Custody::Colocated { accepted_by } => Some(accepted_by),
            Custody::Delegated { .. } => None,
        }
    }
}

/// The **Phase-2 tally**: every in-flight per-slot round (see the module
/// doc). Volatile, like
/// everything the proposer holds: it dies whole with the leadership that
/// streamed it (`Rounds::clear`).
///
/// Generic over the acceptor identity `Id` its quorums are counted in and
/// the value `V` its rounds carry, exactly as the [`Proposer`](super::Proposer) is.
#[derive(Clone, Debug)]
pub struct Rounds<Id, V> {
    /// Per-slot in-flight rounds, keyed by slot.
    by_slot: BTreeMap<Slot, Round<Id, V>>,
}

impl<Id, V> Default for Rounds<Id, V> {
    fn default() -> Self {
        Self {
            by_slot: BTreeMap::new(),
        }
    }
}

impl<Id, V> Rounds<Id, V> {
    /// A tally with no round open.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every in-flight round, keyed by slot.
    #[must_use]
    pub fn by_slot(&self) -> &BTreeMap<Slot, Round<Id, V>> {
        &self.by_slot
    }

    /// Whether no round is open.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_slot.is_empty()
    }

    /// The column the round at `slot` was opened against, if a round is
    /// open there — what the caller's addressee guard asks before folding
    /// an `Accepted` ([`AcceptorConfig::is_phase2_addressee`]).
    #[must_use]
    #[expect(
        clippy::option_option,
        reason = "the outer `None` is no open round, the inner `None` is a round opened on a majority, which names no column"
    )]
    pub(crate) fn column(&self, slot: Slot) -> Option<Option<usize>> {
        self.by_slot.get(&slot).map(Round::column)
    }

    /// Close the round at `slot` (decided, or abandoned by a decision that
    /// arrived from elsewhere).
    pub fn close(&mut self, slot: Slot) {
        self.by_slot.remove(&slot);
    }

    /// Drop every round below `first` (a compaction or a trim-point jump
    /// folded those slots: they are chosen).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn retain_from(&mut self, first: Slot) {
        self.by_slot.retain(|slot, _| *slot >= first);
        assert!(
            self.by_slot.keys().next().is_none_or(|s| *s >= first),
            "no round survives below the retained boundary"
        );
    }

    /// Drop every round: the tally dies whole with
    /// the leadership that streamed it.
    pub(crate) fn clear(&mut self) {
        self.by_slot.clear();
    }

    /// Whether a round is open at `slot` **at `ballot`** — the round half of
    /// "does this `Nack` supersede work in flight" ([`Proposer::supersedes`](super::Proposer::supersedes)).
    #[must_use]
    pub(crate) fn is_open_at(&self, slot: Slot, ballot: Ballot) -> bool {
        self.by_slot.get(&slot).is_some_and(|r| r.ballot == ballot)
    }

    /// Whether every open round runs at `ballot` — what a tally of one
    /// ballot (a leadership, a proxy's rounds of one ballot) asserts.
    #[must_use]
    pub fn all_at(&self, ballot: Ballot) -> bool {
        self.by_slot.values().all(|r| r.ballot == ballot)
    }
}

impl<Id: Copy + Ord, V: Clone + Fingerprint> Rounds<Id, V> {
    /// Open the round for `slot` at `ballot` against `column`, with
    /// `own_vote` as its first accept when the opener is itself an
    /// addressee of that column and its promise allows the self-accept.
    /// `column` is what the configuration derived for the slot
    /// ([`AcceptorConfig::column_of`]) — `None` under a majority; the round
    /// remembers it so the decision judges the column the `Accept` went to.
    ///
    /// # Panics
    ///
    /// If a round is already open at `slot`: one round per slot per
    /// leadership — the allocator only hands out fresh slots, a recovery
    /// visits each inherited slot once, and a blocked slot is opened only by
    /// the probe that resolves it. A second round would let one
    /// `(slot, ballot)` carry two commands.
    pub fn open(
        &mut self,
        slot: Slot,
        ballot: Ballot,
        command: V,
        own_vote: Option<Id>,
        column: Option<usize>,
    ) {
        self.insert_round(slot, ballot, command, Custody::colocated(own_vote), column);
        assert!(
            self.by_slot.get(&slot).is_some_and(|r| r.proxy().is_none()),
            "an opened round is colocated"
        );
    }

    /// Open the round for `slot` at `ballot` against `column` **delegated**
    /// to `proxy` (#142): the proxy fans the `Accept` out and folds the
    /// `Accepted`s, and this tally only remembers the round exists — so the
    /// allocator keeps seeing it — until the opener learns the slot chosen
    /// or its leadership ends.
    ///
    /// # Panics
    ///
    /// If a round is already open at `slot` (see [`Rounds::open`]).
    pub(crate) fn open_delegated(
        &mut self,
        slot: Slot,
        ballot: Ballot,
        command: V,
        column: Option<usize>,
        proxy: ProxyId,
    ) {
        self.insert_round(slot, ballot, command, Custody::Delegated { proxy }, column);
        assert!(
            self.by_slot
                .get(&slot)
                .is_some_and(|r| r.proxy() == Some(proxy)),
            "a delegated round names its proxy"
        );
    }

    /// Insert a fresh round at `slot` under `custody` — the one path
    /// [`Rounds::open`] and [`Rounds::open_delegated`] share, so neither
    /// can open a second round at a slot.
    fn insert_round(
        &mut self,
        slot: Slot,
        ballot: Ballot,
        command: V,
        custody: Custody<Id>,
        column: Option<usize>,
    ) {
        assert!(
            !self.by_slot.contains_key(&slot),
            "a slot has at most one open Phase-2 round"
        );
        let open = self.by_slot.len();
        self.by_slot.insert(
            slot,
            Round {
                ballot,
                command,
                custody,
                column,
            },
        );
        assert!(
            self.by_slot.len() == open + 1,
            "opening adds exactly one round"
        );
        assert!(
            self.by_slot.get(&slot).is_some_and(|r| r.ballot == ballot),
            "an opened round runs at its ballot"
        );
    }

    /// Fold an `Accepted` from `from` into the round at `slot`: counted only
    /// for the round's own ballot and command fingerprint, and only on a
    /// **colocated** round — a delegated round's votes are the proxy's, and
    /// an `Accepted` that reaches the opener for one (a stray reply, a reply
    /// that reaches the opener) is not counted. Whether it counted. Whether
    /// `from` is an addressee of the round's column is the caller's guard;
    /// the decision ([`Rounds::decided`]) restates it.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn fold_accepted(&mut self, from: Id, ballot: Ballot, slot: Slot, vhash: u64) -> bool {
        let Some(round) = self.by_slot.get_mut(&slot) else {
            return false;
        };
        if round.ballot != ballot {
            return false;
        }
        // One command per (slot, ballot) (P2b): an `Accepted` at the open
        // round's own ballot names the round's command. The trust rule
        // (decision 30): a correct acceptor votes only for the command of the
        // one `Accept` that this ballot's owner sent for the slot, so a
        // pooled peer cannot name another. A mismatch is a detected safety
        // violation, never a vote to ignore.
        assert!(
            round.command.fingerprint() == vhash,
            "an Accepted at an open round's ballot names the round's command"
        );
        match &mut round.custody {
            Custody::Colocated { accepted_by } => {
                accepted_by.insert(from);
                assert!(
                    accepted_by.contains(&from),
                    "a counted vote is in the tally"
                );
                true
            }
            Custody::Delegated { .. } => false,
        }
    }

    /// [`Rounds::fold_accepted`] behind the **addressee guard** every
    /// folder draws: no round open at `slot`, or `from` outside the round's
    /// column of `config` (an acceptor a duplicate or a misroute reached,
    /// one outside the ballot's registered configuration — wire hygiene,
    /// and #122's "a joining acceptor never inflates a quorum it is not
    /// in"), and the vote is not the column's and does not count. Whether
    /// it counted.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn fold_accepted_in(
        &mut self,
        config: &AcceptorConfig<Id>,
        from: Id,
        ballot: Ballot,
        slot: Slot,
        vhash: u64,
    ) -> bool {
        let Some(column) = self.column(slot) else {
            return false;
        };
        if !config.is_phase2_addressee(from, column) {
            probe!(
                reachable,
                "phase2: an Accepted from outside the round's column or configuration is not counted"
            );
            return false;
        }
        let counted = self.fold_accepted(from, ballot, slot, vhash);
        // The write side of the pair `decided` reads back: a counted vote is
        // always the round column's.
        if counted {
            assert!(
                self.column(slot) == Some(column),
                "a counted vote's round keeps its column"
            );
            // Read from the addressee list, apart from the guard above (#269).
            assert!(
                config.phase2_addressees(column).contains(&from),
                "a counted vote is from the round's column"
            );
        }
        counted
    }

    /// Whether the round at `slot` holds a Phase-2 quorum of `config` **in
    /// the round's column**: then its `(ballot, command)` is chosen. Under a
    /// grid the round was addressed to one column and only that full column
    /// decides it; a majority names no column and the
    /// whole membership tallies. A delegated round never decides here.
    ///
    /// # Panics
    ///
    /// If a vote behind a decision came from outside the round's column of
    /// `config`: the caller's guard refuses any other sender, restated here
    /// so the quorum predicate is never fed an id that could not have made a
    /// durable promise for this round.
    #[must_use]
    pub fn decided(&self, slot: Slot, config: &AcceptorConfig<Id>) -> Option<(Ballot, V)> {
        let round = self.by_slot.get(&slot)?;
        let accepted_by = round.accepted_by()?;
        if !config.has_phase2_quorum_in(accepted_by, round.column) {
            return None;
        }
        assert!(
            accepted_by
                .iter()
                .all(|n| config.is_phase2_addressee(*n, round.column)),
            "every vote behind a decision comes from the round's column"
        );
        assert!(
            !accepted_by.is_empty(),
            "a decision rests on at least one vote"
        );
        Some((round.ballot, round.command.clone()))
    }
}

#[cfg(test)]
mod tests;
