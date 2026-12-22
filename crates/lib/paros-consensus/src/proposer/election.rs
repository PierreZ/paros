//! **Phase 1**: the campaign a candidate runs before it may propose anything.
//!
//! The state ([`Election`]) is one ballot's promise tally across every prior
//! configuration; the [`Proposer`] methods here open it, fold the paged
//! `Promise`s into it, and close it into a [`Phase1Outcome`] the wiring turns
//! into a leadership.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    Campaign, Phase1Outcome, PromiseFold, PromiseTally, Proposer, RepairProbe, member_union,
    merge_report, slot_decidable,
};
use crate::membership::AcceptorConfig;
use crate::types::{Ballot, Slot};

/// The prior configurations that only abandoned ballots may have registered,
/// each with the owner and the ballot of every registration naming it (the
/// gone-node gap, PR #1064).
pub(crate) type Abandonable<Id> = Vec<(AcceptorConfig<Id>, Vec<(Id, Ballot)>)>;

/// Volatile per-ballot Phase-1 state while a candidate recovers the log
/// suffix.
///
/// # Cross-configuration completion (#121)
///
/// Phase 1 is complete when **every** prior configuration in `prior` holds a
/// Phase-1 quorum of promises at `ballot` — `quorum(C1) AND quorum(C2) AND …`,
/// never `quorum(union(C1, C2, …))`. The two are not equivalent: a large
/// promise set drawn mostly from `C1` satisfies the union's quorum while
/// failing to intersect a Phase-2 quorum of `C2`, so a value `C2` already
/// chose stays invisible and the new leader proposes another — two values
/// chosen for one slot. One promise counts toward every configuration that
/// contains its sender (the normal case: consecutive configurations overlap
/// heavily), through one shared `promised_by` pool with a per-configuration
/// tally (`Election::covered`). Value selection runs over *all* gathered
/// promises regardless of configuration (`recovered`), exactly as before.
///
/// A prior configuration other than `C_b` is also **sealed**: on a
/// full-column grid, one promise in each of its rows (decision 31, #1209;
/// `AcceptorConfig::has_phase1_seal`), so its quorum reads hear of the
/// ballot. On a plain deployment `prior` is the one static configuration,
/// `C_b` itself, so the predicate is the single quorum comparison.
#[derive(Clone, Debug)]
pub struct Election<Id, V> {
    /// The paging half: the ballot, the first slot, who answered completely,
    /// and each non-terminal answerer's next cursor.
    pub(super) promises: PromiseTally<Id>,
    /// `C_b`: the configuration this ballot runs Phase 2 with once won —
    /// registered with the matchmakers before this election opened, or the
    /// static configuration on a plain deployment.
    pub(super) config: AcceptorConfig<Id>,
    /// `H_b`: every distinct prior configuration whose Phase-1 quorum this
    /// election must independently obtain. Empty means nothing below this
    /// ballot survives the matchmakers' watermark, so Phase 1 is trivially
    /// complete (an explicit, gated case, never an accident).
    pub(super) prior: Vec<AcceptorConfig<Id>>,
    /// Highest-ballot accepted command per slot seen across the promise quorum,
    /// for slots `>= from_slot`. Drives gap-fill re-proposal once leader.
    pub(super) recovered: BTreeMap<Slot, (Ballot, V)>,
    /// The tri-state's third answer, per slot: which acceptor reported its copy
    /// **faulty** (value lost, identity known) at what accepted ballot. A
    /// faulty report is silence toward the none-tally, never denial: it blocks
    /// the no-op gap fill at its slot until [`slot_decidable`] finds a full Q1
    /// of qualifying reports (Stage 8, CTRL restatement R2/R3).
    pub(super) faulty_reports: BTreeMap<Slot, BTreeMap<Id, Ballot>>,
    /// The prior configurations that only abandoned ballots may have
    /// registered (the gone-node gap, PR #1064), each with the owner and
    /// the ballot of every registration naming it. Empty unless the caller
    /// marks some ([`Proposer::mark_abandonable`]).
    pub(super) abandonable: Abandonable<Id>,
    /// The owner testimony each promiser gave at this ballot: the highest
    /// ballot at which it won Phase 1. The lowest report counts.
    pub(super) testimony: BTreeMap<Id, Ballot>,
}

impl<Id: Copy + Ord, V> Election<Id, V> {
    /// Drop from `prior` each abandonable configuration whose every ballot
    /// its owner testified it never won: no such ballot opened Phase 2, and
    /// none ever will (its owner promised this higher ballot first, and a
    /// node wins only at its own promise), so the configuration holds no
    /// vote that Phase 1 must find. Returns how many it dropped.
    fn drop_abandoned(&mut self) -> usize {
        let testimony = &self.testimony;
        let (dropped, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.abandonable)
            .into_iter()
            .partition(|(_, owned)| {
                owned
                    .iter()
                    .all(|(owner, b)| testimony.get(owner).is_some_and(|p| p < b))
            });
        self.abandonable = kept;
        let before = self.prior.len();
        self.prior.retain(|c| !dropped.iter().any(|(d, _)| d == c));
        // Postconditions: each dropped configuration left H_b, and C_b is
        // never one of them (it registered at this ballot, not below).
        assert!(
            dropped.iter().all(|(d, _)| !self.prior.contains(d)),
            "a dropped configuration leaves H_b"
        );
        assert!(
            before - self.prior.len() == dropped.len(),
            "each dropped configuration was one entry of H_b"
        );
        dropped.len()
    }
}

impl<Id: Copy + Ord, V> Election<Id, V> {
    /// The ballot this election runs under.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn ballot(&self) -> Ballot {
        // Every report this campaign tallied lies inside its range.
        assert!(
            self.recovered
                .keys()
                .next()
                .is_none_or(|s| *s >= self.promises.from_slot),
            "the recovered suffix lies inside the campaign range"
        );
        assert!(
            self.faulty_reports
                .keys()
                .next()
                .is_none_or(|s| *s >= self.promises.from_slot),
            "the faulty reports lie inside the campaign range"
        );
        self.promises.ballot
    }

    /// `C_b`: the configuration a won election runs Phase 2 with.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn config(&self) -> &AcceptorConfig<Id> {
        assert!(self.config.is_well_formed(), "C_b admits its quorum system");
        &self.config
    }

    /// `H_b`: every distinct prior configuration whose Phase-1 quorum this
    /// election must independently obtain, in ballot order. On a plain
    /// deployment it is the one static configuration; empty means nothing
    /// below this ballot survived the matchmakers' watermark.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn prior(&self) -> &[AcceptorConfig<Id>] {
        assert!(
            self.prior.iter().all(AcceptorConfig::is_well_formed),
            "every configuration of H_b admits its quorum system"
        );
        assert!(
            self.prior
                .iter()
                .enumerate()
                .all(|(i, c)| !self.prior[..i].contains(c)),
            "H_b names each configuration once"
        );
        &self.prior
    }

    /// Whether `id` is a member of `C_b` or of a prior configuration: only
    /// such a node's `Promise` counts toward a quorum.
    #[must_use]
    pub(crate) fn is_member(&self, id: Id) -> bool {
        self.config.contains(id) || self.prior.iter().any(|c| c.contains(id))
    }

    /// Whether the win can still depend on an answer of `id`: a member, or
    /// the owner of an abandoned ballot that did not testify yet (the
    /// gone-node gap, PR #1064).
    #[must_use]
    pub(crate) fn needs(&self, id: Id) -> bool {
        self.is_member(id)
            || (!self.testimony.contains_key(&id)
                && self
                    .abandonable
                    .iter()
                    .any(|(_, owned)| owned.iter().any(|(owner, _)| *owner == id)))
    }

    /// Whether every prior configuration holds a Phase-1 quorum of promises —
    /// the completion predicate, in one readable place (see the type doc).
    /// A prior configuration other than `C_b` must also be **sealed**
    /// ([`AcceptorConfig::has_phase1_seal`]): on a full-column grid, one
    /// promise in each row, so a quorum read over any row of it hears of
    /// this ballot (decision 31, #1209). `C_b` itself needs no seal: a
    /// column of `C_b` chooses at this ballot, and each row of `C_b` meets
    /// that column. On a plain deployment `prior` is `[C_b]`, so the plain
    /// predicate is unchanged.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn covered(&self) -> bool {
        let answered = &self.promises.answered;
        let covered = self.prior.iter().all(|config| {
            if *config == self.config {
                config.has_phase1_quorum(answered)
            } else {
                config.has_phase1_seal(answered)
            }
        });
        // The seal only adds to the quorum of each configuration.
        if covered {
            assert!(
                self.prior
                    .iter()
                    .all(|config| config.has_phase1_quorum(answered)),
                "a covered election holds a Phase-1 quorum of every prior configuration"
            );
        }
        covered
    }

    /// The Phase-1 addressees: the union of every prior configuration — the
    /// addressee list *is* a union, only the completion predicate is not —
    /// plus `C_b` itself, so the incoming members promise the ballot (and
    /// learn the configuration) before Phase 2 reaches them. `me` is never
    /// addressed (a candidate that is an acceptor is its own first one).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn targets(&self, me: Option<Id>) -> Vec<Id> {
        let targets: Vec<Id> = member_union(self.prior.iter().chain(std::iter::once(&self.config)))
            .into_iter()
            .filter(|p| Some(*p) != me)
            .collect();
        if let Some(me) = me {
            assert!(!targets.contains(&me), "a candidate never addresses itself");
        }
        assert!(
            self.config
                .members()
                .iter()
                .all(|m| Some(*m) == me || targets.contains(m)),
            "every member of C_b is addressed"
        );
        targets
    }

    /// The addressees whose complete suffix answer is still missing — what a
    /// Phase-1 re-send targets.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn unpromised(&self, me: Option<Id>) -> Vec<Id> {
        let unpromised: Vec<Id> = self
            .targets(me)
            .into_iter()
            .filter(|p| !self.promises.answered.contains(p))
            .collect();
        if let Some(me) = me {
            assert!(
                !unpromised.contains(&me),
                "a candidate never owes itself a promise"
            );
        }
        unpromised
    }

    /// The acceptors whose complete suffix answer has been counted.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn promised(&self) -> &BTreeSet<Id> {
        // A complete answer owes no further page.
        assert!(
            self.promises
                .promise_next
                .keys()
                .all(|id| !self.promises.answered.contains(id)),
            "an answered sender owes no further page"
        );
        &self.promises.answered
    }

    /// The first slot the campaign's `Prepare` covered: the cursor a first
    /// `Promise` page carries.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn first_slot(&self) -> Slot {
        // Every continuation cursor lies past the first slot.
        assert!(
            self.promises
                .promise_next
                .values()
                .all(|next| *next > self.promises.from_slot),
            "a continuation cursor lies past the first slot"
        );
        self.promises.from_slot
    }

    /// The slot a keep-alive `Prepare` asks from (#428 (paging livelock)):
    /// one past the highest slot any merged page reported, and never below
    /// the campaign's first slot. An acceptor that answered completely
    /// reported nothing at or past it, so its answer to a `Prepare` from
    /// here is an empty page: the re-affirmation the keep-alive wants, not
    /// the whole suffix again. A keep-alive sent from the campaign's first
    /// slot made every answered acceptor send its full suffix on every tick
    /// (witness seed 1245551733207877429 on d813220: one acceptor answered
    /// 1,911 keep-alives with a 28-entry page each, 196 MB on one link,
    /// 38 M simulated events and a 353 s run; 0.4 M events and 71 s on a
    /// run of the ordinary shape).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn keep_alive_from(&self) -> Slot {
        let reported = self
            .recovered
            .keys()
            .next_back()
            .copied()
            .into_iter()
            .chain(self.faulty_reports.keys().next_back().copied())
            .max();
        let from = reported.map_or(self.promises.from_slot, |slot| {
            Slot(
                slot.0
                    .checked_add(1)
                    .expect("a slot past the reported suffix exists"),
            )
        });
        // Never below the first slot, and past every merged report.
        assert!(
            from >= self.promises.from_slot,
            "a keep-alive asks from the campaign's first slot or past it"
        );
        assert!(
            self.recovered.keys().all(|slot| *slot < from),
            "a keep-alive asks past every recovered slot"
        );
        assert!(
            self.faulty_reports.keys().all(|slot| *slot < from),
            "a keep-alive asks past every faulty report"
        );
        from
    }

    /// Whether some acceptor answered with a partial suffix and still owes
    /// a `Promise` page: the campaign is paging (#428 (paging livelock)).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn paging(&self) -> bool {
        let paging = !self.promises.promise_next.is_empty();
        // A sender that owes a page has not answered completely.
        assert!(
            self.promises
                .promise_next
                .keys()
                .all(|id| !self.promises.answered.contains(id)),
            "a paging sender has not answered completely"
        );
        paging
    }

    /// What the promises counted so far reported, per slot: the
    /// highest-ballot accepted value each slot was seen with. Read-only —
    /// P2c runs over it when the election closes; observing it mid-campaign
    /// is how a reader sees *why* a Phase-1 quorum must be complete before
    /// any slot is judged free.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn recovered(&self) -> &BTreeMap<Slot, (Ballot, V)> {
        assert!(
            self.recovered
                .keys()
                .next()
                .is_none_or(|s| *s >= self.promises.from_slot),
            "the recovered suffix lies inside the campaign range"
        );
        &self.recovered
    }
}

impl<Id: Copy + Ord, V: Clone + PartialEq> Proposer<Id, V> {
    // ---- Phase 1 ------------------------------------------------------------

    /// The open Phase 1, if any.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn election(&self) -> Option<&Election<Id, V>> {
        if self.election.is_some() {
            // A campaign holds no leadership tally.
            assert!(self.probe.is_none(), "a candidate holds no repair probe");
            assert!(self.recovery.is_none(), "a candidate holds no recovery");
        }
        self.election.as_ref()
    }

    /// Open one Phase 1 for `campaign`: at its ballot, over
    /// `[from_slot, ..)`, against every prior configuration. The candidate
    /// is its own first acceptor: its promise counts toward every prior
    /// configuration that contains it, its `own_records` seed the P2c tally
    /// and its `own_faulty` entries seed the tri-state tally (a rotted copy
    /// must block the none-tally exactly like a peer's, never silently count
    /// as "nothing accepted here"). Returns the Phase-1 addressees.
    ///
    /// # Panics
    ///
    /// If a Phase 1 is already open, or a Phase-2 round is in flight (a
    /// campaign opens on a node that holds no leadership).
    pub fn open_phase1(
        &mut self,
        campaign: Campaign<Id>,
        own_records: &BTreeMap<Slot, (Ballot, V)>,
        own_faulty: &BTreeMap<Slot, Ballot>,
    ) -> Vec<Id> {
        assert!(self.election.is_none(), "one Phase 1 per ballot");
        assert!(
            self.rounds.is_empty(),
            "a campaign opens with no Phase-2 round in flight"
        );
        assert!(
            self.probe.is_none(),
            "a campaign opens with no repair probe"
        );
        assert!(self.recovery.is_none(), "a campaign opens with no recovery");
        let Campaign {
            me,
            ballot,
            config,
            prior,
            from_slot,
        } = campaign;
        let recovered: BTreeMap<Slot, (Ballot, V)> = own_records
            .range(from_slot..)
            .map(|(s, v)| (*s, v.clone()))
            .collect();
        let mut faulty_reports: BTreeMap<Slot, BTreeMap<Id, Ballot>> = BTreeMap::new();
        if let Some(me) = me {
            for (slot, ballot) in own_faulty.range(from_slot..) {
                faulty_reports.entry(*slot).or_default().insert(me, *ballot);
            }
        }
        let election = Election {
            promises: PromiseTally::new(ballot, from_slot, me.into_iter().collect()),
            config,
            prior,
            recovered,
            faulty_reports,
            abandonable: Vec::new(),
            testimony: BTreeMap::new(),
        };
        let targets = election.targets(me);
        // Postconditions: the candidate is its own first (and only) answer,
        // and its own reports seed the tally at or above the first slot.
        assert!(
            election.promises.answered.len() == usize::from(me.is_some()),
            "a fresh campaign has only the candidate's own promise"
        );
        assert!(
            election
                .recovered
                .keys()
                .next()
                .is_none_or(|s| *s >= from_slot),
            "the recovered suffix starts at the first slot"
        );
        self.election = Some(election);
        targets
    }

    /// Fold one `Promise` page from `from` into the open Phase 1: the
    /// reported accepted suffix merges by highest ballot per slot (P2c) and
    /// the faulty reports join the tri-state tally. A page is counted only
    /// at the exact cursor expected from its sender; a sender whose complete
    /// suffix is already merged is ignored.
    ///
    /// # Panics
    ///
    /// If two acceptors report different commands for one `(slot, ballot)`
    /// (the P2c merge's own rule — one ballot has one proposer, so that is a
    /// protocol violation, never an operating condition). Malformed *shape*
    /// is not asserted: a page whose cursor, bounds or ordering are wrong is
    /// refused as wire input ([`PromiseFold::Ignored`]).
    pub fn fold_promise(
        &mut self,
        from: Id,
        ballot: Ballot,
        from_slot: Slot,
        accepted: BTreeMap<Slot, (Ballot, V)>,
        faulty: BTreeMap<Slot, Ballot>,
        next_from_slot: Option<Slot>,
    ) -> PromiseFold {
        let Some(e) = self.election.as_mut() else {
            return PromiseFold::Ignored;
        };
        // Phase 1 is a conversation with `C_b` and `H_b` alone: a sender in
        // neither was never asked and owes no page, so its answer is never
        // merged or paged. A machine that answers in a new identity at the
        // address a member had (a wiped machine, re-placed) is such a
        // sender: it is in the pool, but in no configuration of this ballot.
        if !e.is_member(from) {
            return PromiseFold::Ignored;
        }
        if !e
            .promises
            .accepts(from, ballot, from_slot, &accepted, &faulty, next_from_slot)
        {
            return PromiseFold::Ignored;
        }
        // The election's own merge: every slot the page names counts.
        for (slot, (ab, command)) in accepted {
            merge_report(&mut e.recovered, slot, ab, command);
        }
        for (slot, fb) in faulty {
            e.faulty_reports.entry(slot).or_default().insert(from, fb);
        }
        let fold = e.promises.close_page(from, next_from_slot);
        // A merged page never reaches below the campaign's first slot.
        assert!(
            e.recovered
                .keys()
                .next()
                .is_none_or(|s| *s >= e.promises.from_slot),
            "the recovered suffix stays at or above the first slot"
        );
        assert!(
            e.faulty_reports
                .keys()
                .next()
                .is_none_or(|s| *s >= e.promises.from_slot),
            "the faulty reports stay at or above the first slot"
        );
        fold
    }

    /// Mark the prior configurations that only abandoned ballots may have
    /// registered, each with the owner and the ballot of every registration
    /// naming it (the gone-node gap, PR #1064). Phase 1 drops one from
    /// `H_b` once every owner testifies it never won at its ballot
    /// ([`Self::note_testimony`]).
    ///
    /// # Panics
    ///
    /// If no Phase 1 is open, if a marked configuration is not in `H_b`, or
    /// if a marked ballot is not below the campaign's own.
    pub(crate) fn mark_abandonable(&mut self, abandonable: Abandonable<Id>) {
        let e = self
            .election
            .as_mut()
            .expect("abandonable registrations are marked on an open Phase 1");
        assert!(
            e.abandonable.is_empty(),
            "abandonable registrations are marked once"
        );
        for (config, owned) in &abandonable {
            assert!(
                e.prior.contains(config),
                "an abandonable configuration is in H_b"
            );
            assert!(
                !owned.is_empty(),
                "an abandonable configuration was registered"
            );
            assert!(
                owned.iter().all(|(_, b)| *b < e.promises.ballot),
                "an abandonable registration is below the campaign's ballot"
            );
        }
        e.abandonable = abandonable;
        e.drop_abandoned();
    }

    /// Count `from`'s owner testimony at `ballot`: the highest ballot at
    /// which it won Phase 1. Only a testimony given with a promise of this
    /// campaign's ballot counts (the promise is what stops the owner from
    /// winning a lower ballot later); any other is ignored. A
    /// configuration whose every abandonable ballot is now testified leaves
    /// `H_b`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn note_testimony(&mut self, from: Id, ballot: Ballot, won: Ballot) {
        let Some(e) = self.election.as_mut() else {
            return;
        };
        if ballot != e.promises.ballot {
            // A testimony at another ballot proves nothing here. One that
            // claims this very ballot or above it (wire input) is kept, and
            // drops nothing: every abandonable registration lies below the
            // ballot (`mark_abandonable`).
            return;
        }
        let slot = e.testimony.entry(from).or_insert(won);
        *slot = (*slot).min(won);
        assert!(*slot <= won, "the lowest testimony counts");
        let dropped = e.drop_abandoned();
        probe!(
            sometimes,
            dropped > 0,
            "phase1: a candidate drops a configuration only abandoned ballots registered"
        );
    }

    /// The win gate (#121): every prior configuration covered — one
    /// predicate, in one place (`Election::covered`) — at a ballot the
    /// node's own `promise` has not moved past (#67/#88: a campaign whose
    /// ballot fell below its own promise is refused even with a quorum
    /// behind it; the election stays open and the next campaign ratchets
    /// past the promise).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn phase1_won(&self, promise: Ballot) -> bool {
        let won = self
            .election
            .as_ref()
            .is_some_and(|e| e.covered() && e.promises.ballot >= promise);
        // A quorum of a non-empty H_b is somebody: a won campaign over prior
        // configurations rests on at least one promise.
        if let Some(e) = self.election.as_ref().filter(|_| won) {
            assert!(
                e.prior.is_empty() || !e.promises.answered.is_empty(),
                "a won campaign rests on a promise"
            );
            assert!(
                e.promises.ballot >= promise,
                "a won campaign is not below the promise"
            );
        }
        won
    }

    /// Close the won Phase 1: hand its tally to the leadership and open the
    /// repair probe for every faulty-reported slot the tally could not
    /// decide (Case 3). `below_floor` names the slots below the caller's
    /// acceptor floor (the floor point) — a faulty report at one of them
    /// needs no probe: `f + 1` learners hold the slot, and it re-replicates
    /// through catch-up. Every Phase-2 round and the re-send cursor are reset: a
    /// fresh leadership starts with nothing in flight.
    ///
    /// # Panics
    ///
    /// If no Phase 1 is open, if it is not covered, or if a probe is
    /// already open (a candidate holds none).
    pub fn close_phase1(&mut self, below_floor: impl Fn(Slot) -> bool) -> Phase1Outcome<Id, V> {
        let e = self
            .election
            .take()
            .expect("closing Phase 1 requires an open election");
        // Post-win restatement of the quorum half of the win condition: the
        // campaign that just closed really held a Phase-1 quorum of *every*
        // prior configuration.
        assert!(
            e.covered(),
            "a won election holds a promise quorum of every prior configuration"
        );
        assert!(self.probe.is_none(), "a candidate holds no repair probe");
        self.rounds.clear();
        // ---- Faulty-slot tally (Stage 8, CTRL): a slot some quorum member
        // reported *faulty* is fair game for the pump only if the tally
        // already rules out a hidden chosen value (see `qualifying_answers`):
        // then a reported `have` re-proposes normally and an all-`none` slot
        // no-op fills normally. Anything else is **blocked** — Case 3: wait —
        // and moves to the repair probe, which keeps querying stragglers.
        let mut blocked: BTreeSet<Slot> = BTreeSet::new();
        let mut probe_have: BTreeMap<Slot, (Ballot, V)> = BTreeMap::new();
        let mut probe_faulty: BTreeMap<Slot, BTreeMap<Id, Ballot>> = BTreeMap::new();
        for (slot, reporters) in &e.faulty_reports {
            if below_floor(*slot) {
                continue;
            }
            let have = e.recovered.get(slot);
            let threshold = have.map(|(b, _)| *b);
            if slot_decidable(&e.prior, &e.promises.answered, Some(reporters), threshold) {
                continue;
            }
            blocked.insert(*slot);
            if let Some((b, command)) = have {
                probe_have.insert(*slot, (*b, command.clone()));
            }
            probe_faulty.insert(*slot, reporters.clone());
        }
        let highest_reported = e
            .recovered
            .keys()
            .chain(e.faulty_reports.keys())
            .max()
            .copied();
        assert!(
            blocked.iter().all(|s| e.faulty_reports.contains_key(s)),
            "only a faulty-reported slot is ever blocked"
        );
        if !blocked.is_empty() {
            self.probe = Some(RepairProbe {
                // The probe inherits the election's ballot, first slot and
                // promise quorum: it is the same Phase 1, still running for
                // the slots the quorum could not decide.
                promises: PromiseTally::new(
                    e.promises.ballot,
                    e.promises.from_slot,
                    e.promises.answered.clone(),
                ),
                prior: e.prior.clone(),
                faulty_reports: probe_faulty,
                elapsed: 0,
                best_have: probe_have,
                blocked: blocked.clone(),
            });
        }
        // The probe is open exactly when something stayed blocked.
        assert!(
            self.probe.is_some() != blocked.is_empty(),
            "a repair probe is open iff a slot stayed blocked"
        );
        assert!(
            self.rounds.is_empty(),
            "a fresh leadership starts with nothing in flight"
        );
        Phase1Outcome {
            ballot: e.promises.ballot,
            config: e.config,
            prior: e.prior,
            promised_by: e.promises.answered,
            recovered: e.recovered,
            blocked,
            highest_reported,
        }
    }
}
