//! The **held tally** (R7 of `docs/architecture/04-7-segments.md` §4.7): the
//! leader-side count of the replicas that hold a whole sealed segment.
//!
//! A sealed replica whose floor is the start of its segment answers each beat
//! with [`crate::Message::SegmentHeld`]. The tally keeps a sender only when
//! the leader's own fold names it as a replica of that segment and gives the
//! segment the same end: the fold of a chosen prefix is the only source of a
//! segment's end and its replicas (R3). A segment is `Held` once more than
//! `F` of its replicas reported it ([`AcceptorConfig::is_held_by`], D8) and
//! its end is in the chain (the control `held_log` of
//! `specs/tla/held-floor/`: a floor past an end that the chain does not
//! publish). A segment whose writes all lie below `first_seq` is `Held` too,
//! with no report: a `Truncate` released its records, so no replica need
//! keep them, and a segment with no replicas does not stop the held prefix
//! (`Skip = "released"` of `specs/tla/held-floor-released/`, decided by
//! Pierre on 2026-11-26; its control `norep` loses a record). `Held` only
//! grows, and a report counts forever: a replica that
//! reported a segment held it durably, and at most `F` replicas are down at
//! one time, a replica being down from a lost disk until it copies the
//! segment again (`held_ever` of `specs/tla/held-floor-retry/`, `MarkHeld` of
//! `specs/tla/held-floor/HeldFloor.tla`).
//!
//! **The set in force is versioned** (the rule of `specs/tla/held-reseat/`,
//! adopted by Pierre on 2026-11-27). The fold gives the set of a segment at
//! its `Roll`: version 0, final when the tally notes the segment, since a
//! `SetReplicas` is valid only for the open tail. A heal of the sealed
//! segment (R8), which the chain gives and the fold does not, is version
//! `k` for heal `k` ([`HeldTally::learn_heals`]). The tally counts a report
//! only at the version that its replica stamped it with, when that is the
//! version the tally knows, and only from a member of the set in force: a
//! heal drops the reports of the version before (the controls
//! `back_nostamp` and `back_arrival` of `specs/tla/held-reseat-back/`: a
//! replica that left, dropped its copy and came back counts with its old
//! report), and a report of a member that
//! the heal removed counts no more (`heal_fold`, `open_ever`, `heal_ever`).
//! The held mark names the version it judged: a heal makes the tally judge
//! the segment again over the healed set ([`HeldTally::held_in_force`]), and
//! a replica that the heal removed is released only then. The segment stays
//! `Held` through the heal: its `Hold` is decided, and the new member pulls
//! the segment from a peer of the set (`peer-pull/`).
//!
//! What it does not know: who leads, or whether the chain holds the end. The
//! wiring (`node/held.rs`) hands them in, notes the end and the replicas of
//! each segment from the fold ([`HeldTally::note`]), and the heals from the
//! chain.

use std::collections::{BTreeMap, BTreeSet};

use crate::journal::{Heal, HealNumber, ReplicaSet, SegmentId, Seq, SetVersion};
use crate::membership::{AcceptorConfig, MatchmakerId};
use crate::types::{NodeId, Slot};

/// What the leader's fold says of a sealed segment: its end and its
/// replicas.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedSegment {
    /// The first slot of the segment.
    pub start: Slot,
    /// The first slot past its end (the slot after its `Roll`).
    pub end: Slot,
    /// The position that the next write took at its end: the fold's
    /// `next_seq` at its `Roll`, which a `Hold` carries.
    pub next_seq: Seq,
    /// The replicas that keep it: the set the fold gives at its `Roll`,
    /// else the deployment's `Config::segment_replicas`. `None` when
    /// neither names one: such a segment is held only once released.
    pub replicas: Option<ReplicaSet>,
}

/// The count of the replicas that hold each sealed segment, and the
/// segments it marked `Held` (the module doc).
#[derive(Clone, Debug, Default)]
pub struct HeldTally {
    /// What the fold said of each sealed segment, as the wiring noted it.
    sealed: BTreeMap<SegmentId, SealedSegment>,
    /// The last heal learned of each sealed segment, and the set it gives:
    /// the set in force is this set, else the fold's.
    heals: BTreeMap<SegmentId, (HealNumber, ReplicaSet)>,
    /// The members of the set in force that reported each segment at the
    /// version in force, kept only when the fold gives the same end.
    reports: BTreeMap<SegmentId, BTreeSet<NodeId>>,
    /// The segments marked `Held`, each with the version it was judged at.
    held: BTreeMap<SegmentId, SetVersion>,
    /// The first segment that the next read of the chain asks each
    /// matchmaker for. One cursor for each member: members lag each other,
    /// so their pages cover different ranges, and the next page of one says
    /// nothing of another's.
    read_from: BTreeMap<MatchmakerId, SegmentId>,
}

impl HeldTally {
    /// Note what the fold says of the sealed `segment`. A second note of
    /// one segment is the same (every field is a function of the chosen
    /// log).
    ///
    /// # Panics
    ///
    /// If two notes of one segment differ (R3), or the segment holds no
    /// `Roll`.
    pub fn note(&mut self, segment: SegmentId, fold: SealedSegment) {
        assert!(fold.start < fold.end, "a sealed segment holds its `Roll`");
        if let Some(noted) = self.sealed.get(&segment) {
            assert!(*noted == fold, "R3: one segment is sealed one way");
            return;
        }
        self.sealed.insert(segment, fold);
        assert!(
            self.sealed.contains_key(&segment),
            "a noted segment is kept"
        );
    }

    /// What the fold said of `segment`, once noted.
    ///
    /// # Panics
    ///
    /// If a noted segment holds no `Roll`: a programmer error.
    #[must_use]
    pub fn sealed(&self, segment: SegmentId) -> Option<&SealedSegment> {
        let fold = self.sealed.get(&segment);
        assert!(
            fold.is_none_or(|f| f.start < f.end),
            "a sealed segment holds its `Roll`"
        );
        assert!(
            fold.is_some() || !self.held.contains_key(&segment),
            "a held segment is noted"
        );
        fold
    }

    /// The version of the set in force of `segment`: the number of its last
    /// learned heal, 0 before any.
    ///
    /// # Panics
    ///
    /// If a healed segment is not noted, or names no set: a programmer error.
    #[must_use]
    pub fn version(&self, segment: SegmentId) -> SetVersion {
        let healed = self.heals.get(&segment);
        assert!(
            healed.is_none()
                || self
                    .sealed
                    .get(&segment)
                    .is_some_and(|fold| fold.replicas.is_some()),
            "only a noted segment with replicas is healed"
        );
        let version = healed.map_or(0, |(number, _)| number.0);
        assert!(
            healed.is_some() == (version > 0),
            "version 0 is the set of the fold"
        );
        version
    }

    /// The set in force of `segment`: the set of its last learned heal, else
    /// the set the fold gives at its `Roll`. `None` when the segment is not
    /// noted or has no replicas.
    ///
    /// # Panics
    ///
    /// If a healed segment is not noted: a programmer error.
    #[must_use]
    pub fn in_force(&self, segment: SegmentId) -> Option<&ReplicaSet> {
        let fold = self.sealed.get(&segment)?;
        let set = self
            .heals
            .get(&segment)
            .map(|(_, set)| set)
            .or(fold.replicas.as_ref());
        assert!(
            fold.replicas.is_some() || !self.heals.contains_key(&segment),
            "a segment with no replicas is never healed"
        );
        set
    }

    /// Learn the chosen heals of `segment` that the chain gives, in order,
    /// from the one after the last learned: each heal changes the set in
    /// force (its base), and moves the version to its number. A heal of a
    /// segment that is not noted or has no replicas, an older one, one past
    /// a gap, or one whose base is not the set in force changes nothing
    /// (wire input, never asserted): a leader that has not folded the `Roll`
    /// learns the heal again from a later read. Each learned heal drops the
    /// reports of the version before it. Returns whether a heal was learned.
    ///
    /// # Panics
    ///
    /// If a learned heal does not move the version by one: a programmer
    /// error.
    pub fn learn_heals(&mut self, segment: SegmentId, heals: &BTreeMap<HealNumber, Heal>) -> bool {
        let before = self.version(segment);
        if self.in_force(segment).is_none() {
            return false;
        }
        loop {
            let version = self.version(segment);
            let next = HealNumber(version).next();
            let Some(heal) = heals.get(&next) else {
                break;
            };
            if self.in_force(segment) != Some(&heal.base) {
                break;
            }
            self.heals.insert(segment, (next, heal.replicas.clone()));
            // A report counts only at the version it came at.
            self.reports.remove(&segment);
            assert!(
                self.version(segment) == version + 1,
                "a learned heal moves the version by one"
            );
        }
        let after = self.version(segment);
        assert!(after >= before, "the version never goes back");
        assert!(
            after == before || !self.reports.contains_key(&segment),
            "a learned heal keeps no report of the version before"
        );
        after > before
    }

    /// The first segment that the next read of the chain asks `matchmaker`
    /// for: the first segment until an answer of it named a next page.
    ///
    /// # Panics
    ///
    /// If a cursor stands at the first segment: a programmer error (a
    /// cursor at the first segment is no cursor).
    #[must_use]
    pub fn read_from(&self, matchmaker: MatchmakerId) -> SegmentId {
        assert!(
            self.read_from.values().all(|from| *from > SegmentId::FIRST),
            "a kept cursor stands past the first segment"
        );
        let from = self
            .read_from
            .get(&matchmaker)
            .copied()
            .unwrap_or(SegmentId::FIRST);
        assert!(from >= SegmentId::FIRST, "a read asks from a segment");
        from
    }

    /// Whether the tally has a segment whose set a heal can change: a noted
    /// segment with replicas. Only then does a leader read the chain.
    ///
    /// # Panics
    ///
    /// If a healed segment is not noted: a programmer error.
    #[must_use]
    pub fn reads_heals(&self) -> bool {
        assert!(
            self.heals.keys().all(|k| self.sealed.contains_key(k)),
            "every healed segment is noted"
        );
        let reads = self.sealed.values().any(|fold| fold.replicas.is_some());
        assert!(
            reads || self.heals.is_empty(),
            "a healed segment has replicas"
        );
        reads
    }

    /// Note that `matchmaker` answered a read of the chain from `asked` up
    /// to `next`: the next read of it asks from `next`, or from the first
    /// segment again once a page was the last. An answer to an earlier read
    /// of it, or a next page that is not past the asked segment, changes
    /// nothing (wire input, never asserted). Returns whether the cursor
    /// moved.
    ///
    /// # Panics
    ///
    /// If the cursor does not land where the answer says: a programmer
    /// error.
    pub fn note_read(
        &mut self,
        matchmaker: MatchmakerId,
        asked: SegmentId,
        next: Option<SegmentId>,
    ) -> bool {
        if asked != self.read_from(matchmaker) || next.is_some_and(|n| n <= asked) {
            return false;
        }
        match next {
            Some(n) => self.read_from.insert(matchmaker, n),
            None => self.read_from.remove(&matchmaker),
        };
        assert!(
            self.read_from(matchmaker) == next.unwrap_or(SegmentId::FIRST),
            "a read asks from the next page or from the first segment"
        );
        true
    }

    /// Fold the report of `from` that it holds `segment` up to `end`, stamped
    /// with the version of the set that `from` knows. Returns whether the
    /// report counts: the segment is noted and not held at that version
    /// yet, the stamp is the version in force here, `from` is a member of
    /// the set in force, and the ends agree. A report that does not count
    /// changes nothing (wire input, never asserted): a held segment needs no
    /// report, and a replica reports on every beat.
    ///
    /// The stamp is the sender's, never the version when the report
    /// arrives: a report sent before a heal that removed `from`, delayed
    /// past a later heal that adds it back, names the old version and does
    /// not count, though `from` may have dropped its copy in between (the
    /// control `back_arrival` of `specs/tla/held-reseat-back/`).
    ///
    /// # Panics
    ///
    /// If a counted report names a sender outside the set in force: a
    /// programmer error.
    pub fn report(
        &mut self,
        from: NodeId,
        segment: SegmentId,
        end: Slot,
        version: SetVersion,
    ) -> bool {
        if self.held_in_force(segment) {
            return false;
        }
        let Some(fold) = self.sealed.get(&segment) else {
            return false;
        };
        let fold_end = fold.end;
        if version != self.version(segment) {
            return false;
        }
        assert!(fold.start < fold.end, "a sealed segment holds its `Roll`");
        let Some(replicas) = self.in_force(segment).cloned() else {
            return false;
        };
        if fold_end != end || !replicas.contains(from) {
            return false;
        }
        let reporters = self.reports.entry(segment).or_default();
        reporters.insert(from);
        assert!(
            reporters.iter().all(|r| replicas.contains(*r)),
            "a tally counts only the members of the set in force"
        );
        true
    }

    /// Mark `segment` `Held` at the version in force when it is noted,
    /// `published` says that its end is in the chain, and either more than
    /// `F` members of the set in force reported it at that version or every
    /// write of it lies below `first_seq` (it is released). A segment held
    /// at an earlier version is judged again so, after a heal. Returns
    /// whether this call marked it.
    ///
    /// # Panics
    ///
    /// If a held segment loses its mark, or is marked at a version before
    /// its last: a programmer error.
    pub fn judge(
        &mut self,
        segment: SegmentId,
        config: &AcceptorConfig,
        published: bool,
        first_seq: Seq,
    ) -> bool {
        if self.held_in_force(segment) || !published {
            return false;
        }
        let version = self.version(segment);
        let in_force = self.in_force(segment).cloned();
        let Some(fold) = self.sealed.get(&segment) else {
            return false;
        };
        // Released: every write of the segment lies below `first_seq`. The
        // model also releases a segment with no write as soon as it ends
        // (`SegReleased` of `specs/tla/held-floor-released/`); this rule
        // releases it once `first_seq` reaches its position, never earlier,
        // so it holds no more than the model does. It loses no progress: a
        // `Roll` never sets the replicas back to none, so the segments with
        // no replicas are a prefix, and an empty one among them has the
        // position of the segment before it, which needs the same release.
        let released = fold.next_seq <= first_seq;
        let copies = in_force.as_ref().map_or(0, |replicas| {
            self.reports.get(&segment).map_or(0, |reporters| {
                reporters.iter().filter(|r| replicas.contains(**r)).count()
            })
        });
        // Paired with `report`, which counts no report of a segment with no
        // replicas.
        assert!(
            fold.replicas.is_some() || !self.reports.contains_key(&segment),
            "a segment with no replicas has no report"
        );
        if !released && (fold.replicas.is_none() || !config.is_held_by(copies)) {
            return false;
        }
        let before = self.held.insert(segment, version);
        assert!(
            before.is_none_or(|v| v < version),
            "a segment is judged again only at a later version"
        );
        // The reports are no longer needed: `Held` only grows, and a heal
        // drops them anyway.
        self.reports.remove(&segment);
        assert!(
            self.held_in_force(segment),
            "a judged segment is held in force"
        );
        assert!(
            !self.reports.contains_key(&segment),
            "a held segment keeps no report"
        );
        true
    }

    /// The noted segments that are not held yet and that `first_seq`
    /// released: each write of them lies below it.
    ///
    /// # Panics
    ///
    /// If a held segment is not noted: a programmer error.
    pub fn released(&self, first_seq: Seq) -> impl Iterator<Item = SegmentId> + '_ {
        assert!(
            self.held.keys().all(|k| self.sealed.contains_key(k)),
            "every held segment is noted"
        );
        self.sealed
            .iter()
            .filter(move |(k, fold)| !self.held.contains_key(k) && fold.next_seq <= first_seq)
            .map(|(k, _)| *k)
    }

    /// Whether `segment` is marked `Held`.
    ///
    /// # Panics
    ///
    /// If a held segment is not noted, or keeps its reports: a programmer
    /// error.
    #[must_use]
    pub fn is_held(&self, segment: SegmentId) -> bool {
        let held = self.held.contains_key(&segment);
        assert!(
            !held || self.sealed.contains_key(&segment),
            "a held segment is noted"
        );
        assert!(
            !self.held_in_force(segment) || !self.reports.contains_key(&segment),
            "a segment held in force keeps no report"
        );
        held
    }

    /// The version of the set at which `segment` was last marked `Held`,
    /// `None` while it is not held.
    ///
    /// # Panics
    ///
    /// If a segment is held at a version past the one in force: a
    /// programmer error.
    #[must_use]
    pub fn held_at(&self, segment: SegmentId) -> Option<SetVersion> {
        let at = self.held.get(&segment).copied();
        assert!(
            at.is_none_or(|v| v <= self.version(segment)),
            "a segment is held at a version it knew"
        );
        at
    }

    /// Whether `segment` is marked `Held` at the version in force: over the
    /// set of its last learned heal, or of the fold before any. Reports are
    /// counted only until then.
    ///
    /// # Panics
    ///
    /// If a segment is held at a version past the one in force: a
    /// programmer error.
    #[must_use]
    pub fn held_in_force(&self, segment: SegmentId) -> bool {
        let Some(at) = self.held.get(&segment) else {
            return false;
        };
        let version = self.version(segment);
        assert!(*at <= version, "a segment is held at a version it knew");
        *at == version
    }

    /// The segments marked `Held`, in order.
    ///
    /// # Panics
    ///
    /// If a held segment is not noted, or keeps its reports: a programmer
    /// error.
    pub fn held(&self) -> impl Iterator<Item = SegmentId> + '_ {
        assert!(
            self.held.keys().all(|k| self.sealed.contains_key(k)),
            "every held segment is noted"
        );
        assert!(
            self.held
                .keys()
                .all(|k| !self.held_in_force(*k) || !self.reports.contains_key(k)),
            "a segment held in force keeps no report"
        );
        self.held.keys().copied()
    }

    /// The members whose report of `segment` counts so far at the version
    /// in force, until it is held at it.
    ///
    /// # Panics
    ///
    /// If a held segment still keeps its reports: a programmer error.
    #[must_use]
    pub fn reporters(&self, segment: SegmentId) -> usize {
        let count = self.reports.get(&segment).map_or(0, BTreeSet::len);
        assert!(
            count == 0 || !self.held_in_force(segment),
            "a segment held in force keeps no report"
        );
        assert!(
            count == 0 || self.sealed.contains_key(&segment),
            "only a noted segment has reports"
        );
        count
    }
}

#[cfg(test)]
mod tests;
