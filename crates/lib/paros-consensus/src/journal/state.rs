//! The **journal state machine** (#204, #241): one per journal, judged at
//! apply.
//!
//! A journal exposes four calls — `Write`, `Read`, `Truncate`, `SetLeader`
//! (`docs/architecture/02-data-plane.md`, section 2) — and every rule behind them is
//! judged here, when the replica's contiguous walk reaches the slot that
//! decided the call, in slot order, on every node alike. The state is four
//! scalars, [`JournalState`]: the current leader uuid, the hidden term
//! counter, the next position `next_seq` and the first retained position
//! `first_seq`. A client sees the [`JournalView`]: the same without the term.
//!
//! - **`Write(leader_uuid, seq, batch)`** ([`Command::Write`]) is accepted
//!   iff `leader_uuid` is the current leader and `seq == next_seq`; a batch of
//!   `n` records then occupies `[seq, seq + n)`. A retry with `seq <
//!   next_seq` that is *exactly* the write accepted at `seq` — same leader
//!   uuid, same records — is an idempotent ack ([`Outcome::Duplicate`]);
//!   anything else below `next_seq` is refused, and below `first_seq` it is
//!   [`Outcome::Truncated`]. The log is the deduplication table: there is no
//!   per-client session ledger and nothing to expire. A retry below the
//!   position of the last move ([`JournalState::moved_at`]) is
//!   [`Outcome::Moved`] on every node: the machines of an older set keep
//!   the record, and a member of a newer set holds none to compare with
//!   (D15 of §4.7.2 of `docs/architecture/04-7-segments.md`).
//! - **`SetLeader(new_uuid, old_uuid)`** ([`Control::SetLeader`]) is a pure
//!   compare-and-set: it wins iff `old_uuid` is the current leader (`None` on
//!   a journal that never had one), and the term then rises by one. It is
//!   refused when `new_uuid` is the current leader or the unset uuid; a uuid
//!   that led before wins again (decided on 2026-10-09: the journal trusts
//!   its clients to draw fresh uuids, `docs/architecture/02-data-plane.md` §2.3). No lease,
//!   no clock.
//! - **`Truncate(leader_uuid, up_to_seq)`** ([`Control::Truncate`], #228) is
//!   fenced like a `Write`: it is accepted iff `leader_uuid` is current, and
//!   then raises `first_seq` to `up_to_seq`, clamped to `next_seq`. Monotone.
//!   A superseded or foreign caller is refused ([`Outcome::TruncateRefused`])
//!   and nothing moves: anyone holding the tenant could otherwise truncate to
//!   a position that is not the leader's checkpoint.
//!
//! A journal has one of two **writer modes** ([`WriterMode`]), fixed when it
//! is created (`docs/architecture/02-data-plane.md` §2, §2.4). The rules above are the
//! single-writer mode's. A **multi-writer** journal has no leader:
//!
//! - **`Write(batch)`** is a [`Command::Write`] under the unset uuid. It is
//!   accepted whenever it carries records, at `next_seq`, whatever position
//!   it names: the journal assigns the position at apply. There is no
//!   expected position and no deduplication, so a retried write may land
//!   twice (at-least-once).
//! - **`Truncate(up_to_seq)`** is a [`Control::Truncate`] under the unset
//!   uuid, and anyone may send it. It moves `first_seq` as above.
//! - **`SetLeader`** is refused.
//!
//! A call shaped for the other mode (a multi-writer call on a single-writer
//! journal, a leader uuid on a multi-writer one, any `SetLeader` on a
//! multi-writer one) is [`Outcome::WrongMode`], and nothing moves: a client
//! that holds the wrong mode learns it at once, and never writes unfenced
//! where it believes a fence holds.
//!
//! A refusal is answered in place and names the view it was judged against,
//! so a leader learns where the journal is (the next position) or that it
//! was superseded (another leader uuid). Refusals, `Noop`s, control commands
//! and leadership changes consume a slot and no position: positions are
//! dense.
//!
//! - **`Roll(next, replicas)`** ([`Command::Roll`], §4.7 of
//!   `docs/architecture/04-7-segments.md`) moves the tail [`Segment`]: it is
//!   valid iff `next` is the tail plus one, and then the tail becomes `next`,
//!   from the slot after the `Roll` ([`Outcome::Rolled`]). Any other `Roll`
//!   changes nothing ([`Outcome::RollIgnored`]). It is the same under both
//!   writer modes: a segment is a range of the log, not a right to write.
//!
//! The term (#241, §2.3) is the core's own: raised by every won `SetLeader`,
//! carried by the store's sealed state and a trim-point jump, and never
//! answered in a data-plane reply (only an operator's `Inspect` shows it).
//!
//! The state machine is pure: it reads the command and, for a retry, the
//! write accepted at the retried position (handed in as a lookup, so the
//! role never holds the log), and returns the [`Outcome`]. The replica
//! (`crate::replica`) owns the fold — where it stands, the positions index,
//! the outcomes a driver acks from — and the truncation it implies for the
//! log's slots.
//!
//! Hard `assert!`s throughout (AGENTS.md, *Assertion doctrine*): the state's
//! own ordering (`first_seq <= next_seq`) and its monotonicity are pinned at
//! every transition.

use crate::journal::{
    Command, Control, Entry, LeaderUuid, ReplicaSet, Roll, Segment, SegmentId, Seq,
};
use crate::types::{Ballot, Slot};

/// Who may write a journal (`docs/architecture/02-data-plane.md` §2, decided on
/// 2026-10-04): fixed when the journal is created, and never changed. The
/// mode is configuration, recorded in the store's format marker with the
/// rest of [`crate::Config`], so a restart can never change it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum WriterMode {
    /// One leader writes under its leader uuid (§2.3): `Write` and
    /// `Truncate` are fenced by it, and `SetLeader` moves it.
    #[default]
    Single,
    /// Anyone with access writes (§2.4): no leader, no fence, no
    /// deduplication, and an open `Truncate`.
    Multi,
}

/// The per-journal control state (#204, #241): who may write, and where the
/// journal's dense positions stand. Folded from the log in slot order; the
/// same prefix folds to the same state on every node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JournalState {
    /// The leader uuid that may write in the current term, `None` until the
    /// first `SetLeader` (term zero is led by nobody).
    pub leader: Option<LeaderUuid>,
    /// The hidden term counter (§2.3): raised by every won `SetLeader`.
    /// Never answered to a client ([`JournalState::view`] drops it).
    pub term: u64,
    /// The position the next accepted record takes.
    pub next_seq: Seq,
    /// The first position a reader may start at: every record below it was
    /// truncated.
    pub first_seq: Seq,
    /// The tail segment of the log: raised by every valid `Roll`. A client
    /// never sees it ([`JournalState::view`] drops it); it is the log's, not
    /// the journal's. A sealed state written before segments existed reads
    /// as the first segment, which is where its log stands: no `Roll` was
    /// ever chosen in it.
    #[cfg_attr(feature = "serde", serde(default))]
    pub segment: Segment,
    /// The machines that keep the tail segment (R6, D4 of §4.7; M1 of
    /// §4.7.5): the set that the last valid `Roll` naming one named. A `Roll`
    /// with no set keeps the set of the segment before it. `None` until a
    /// `Roll` named one: the machines of the first segment, which the
    /// bootstrap configuration names
    /// ([`crate::contract::Config::segment_replicas`]), keep every segment
    /// until then. A function of the chosen prefix like the rest of the
    /// state, so the floor seals it and a trim-point jump carries it.
    #[cfg_attr(feature = "serde", serde(default))]
    pub replicas: Option<ReplicaSet>,
    /// The round that named `replicas` ([`crate::journal::Keepers::round`]):
    /// [`Ballot::zero`] until a `Roll` named a set. A `Roll` that names
    /// machines opens a segment only from a round at or above it
    /// ([`Roll::opens`], D13 of §4.7.2).
    #[cfg_attr(feature = "serde", serde(default))]
    pub named_at: Ballot,
    /// The position of the last move: `next_seq` when the fold applied the
    /// last `Roll` that named machines, position zero until then. Each
    /// record below it is of a segment that an older set of machines keeps,
    /// so a retry there is [`Outcome::Moved`] and reads no record (D15 of
    /// §4.7.2; `specs/tla/segment-retry/`). A function of the chosen prefix,
    /// so each node gives that answer, whether it holds the record or not.
    #[cfg_attr(feature = "serde", serde(default))]
    pub moved_at: Seq,
}

/// What a client learns of a journal's state (#241): the [`JournalState`]
/// without its hidden term. Every refusal and every reply names one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JournalView {
    /// The current leader uuid, `None` while the journal never had one.
    pub leader: Option<LeaderUuid>,
    /// The position the next accepted record takes.
    pub next_seq: Seq,
    /// The first position a reader may start at.
    pub first_seq: Seq,
}

/// What applying one decided slot did to the journal (#204). A driver answers
/// the call that proposed the slot from it; the refusals carry the view they
/// were judged against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The write was accepted: its records occupy `[seq, seq + count)`.
    Accepted {
        /// The first record's position.
        seq: Seq,
        /// How many records.
        count: u64,
    },
    /// The write is a retry of the one accepted at `seq`: acked, and nothing
    /// moved.
    Duplicate {
        /// The position the original was accepted at.
        seq: Seq,
        /// How many records it holds.
        count: u64,
    },
    /// The write was refused: a stale or foreign leader uuid, a position
    /// that is not the next one, a retry whose records differ from what was
    /// accepted there, or an empty batch. The view names the current leader
    /// and the next position.
    Refused(JournalView),
    /// The write asked for a position below `first_seq`: the records there
    /// are gone, so whether it was accepted is unknowable here. The leader
    /// treats it as ambiguous and reads the tail.
    Truncated(JournalView),
    /// The write asked for a position below the last move
    /// ([`JournalState::moved_at`]) and at or above `first_seq`: the
    /// machines of an older set keep the record there, and this fold reads
    /// none, so whether the write is the one accepted there is not judged
    /// here. Each node gives this answer, also one that holds the record
    /// (D15 of §4.7.2). Nothing moved; the view is the one it was judged
    /// against. The caller reads the position from the machines that keep
    /// it.
    Moved(JournalView),
    /// The `SetLeader` won: the view after it (the new leader, the next
    /// position it continues from).
    Leader(JournalView),
    /// The `SetLeader` lost: its `old` is not the current leader, or its
    /// `new` already leads. The view names the current leader.
    LeaderRefused(JournalView),
    /// The `Truncate` applied: the view after it (`first_seq` raised, or
    /// left where a higher truncation already put it).
    Trimmed(JournalView),
    /// The `Truncate` was refused (#228): its leader uuid is not the current
    /// one. Nothing moved; the view names the current leader.
    TruncateRefused(JournalView),
    /// The call is shaped for the other [`WriterMode`]: a multi-writer call
    /// (the unset uuid) on a single-writer journal, or a leader uuid or a
    /// `SetLeader` on a multi-writer journal. Nothing moved; the view is the
    /// one it was judged against.
    WrongMode(JournalView),
    /// A valid `Roll`: the tail segment after it.
    Rolled(Segment),
    /// A `Roll` that does not name the tail plus one: nothing moved. The
    /// segment is the tail it was judged against.
    RollIgnored(Segment),
    /// A `Noop`: nothing moved.
    Noop,
}

impl JournalState {
    /// What a client learns of this state: everything but the term.
    #[must_use]
    pub fn view(&self) -> JournalView {
        JournalView {
            leader: self.leader,
            next_seq: self.next_seq,
            first_seq: self.first_seq,
        }
    }

    /// The lowest position at which a retry is compared with the record
    /// that the log holds: a retry below `first_seq` is
    /// [`Outcome::Truncated`], and one below the last move is
    /// [`Outcome::Moved`]. A floor keeps the records from this position up
    /// that a retained retry reads ([`crate::replica::Replica::compaction_target`]).
    #[must_use]
    pub fn compared_from(&self) -> Seq {
        self.first_seq.max(self.moved_at)
    }

    /// Apply one decided `command`, chosen at `slot`, under the journal's
    /// `mode`. `accepted_at(seq)` answers "which write was accepted with its first
    /// record at `seq`?" for a single-writer retry below `next_seq`; it is
    /// only asked for a position at or above `first_seq`, and never on a
    /// multi-writer journal.
    ///
    /// # Panics
    ///
    /// If `slot` lies below the start of the tail segment (a fold never goes
    /// back), or a transition breaks the state's own ordering or
    /// monotonicity (a programmer error, never an operating condition).
    pub fn apply<'a>(
        &mut self,
        mode: WriterMode,
        slot: Slot,
        command: &Command,
        accepted_at: impl Fn(Seq) -> Option<&'a Entry>,
    ) -> Outcome {
        self.assert_invariants();
        assert!(
            slot >= self.segment.start,
            "a slot is folded inside or after the tail segment"
        );
        if mode == WriterMode::Multi {
            assert!(
                self.leader.is_none(),
                "a multi-writer journal never has a leader"
            );
        }
        let before = self.clone();
        let outcome = self.judge(mode, slot, command, accepted_at);
        self.assert_mode(mode, &outcome);
        self.assert_transition(&before, slot, &outcome);
        self.assert_invariants();
        outcome
    }

    /// A single-writer write: accepted only under the current leader uuid,
    /// at `next_seq`; a retry of the accepted write is a duplicate.
    ///
    /// Proved in simulation (#241): with the uuid check dropped, 172 of the
    /// mutation hunt's 300 seeds go red on "a write is accepted only under a
    /// uuid won in the log" and the linearizability check.
    fn apply_write<'a>(
        &mut self,
        entry: &Entry,
        accepted_at: impl Fn(Seq) -> Option<&'a Entry>,
    ) -> Outcome {
        if entry.seq < self.first_seq {
            return Outcome::Truncated(self.view());
        }
        if entry.seq < self.moved_at {
            // The record is of a segment that an older set keeps: no node
            // compares, so the nodes that hold it and the nodes that joined
            // past the cut give one answer (`OneAnswer` of
            // `specs/tla/segment-retry/`; `by_record` is the control).
            assert!(
                entry.seq < self.next_seq,
                "a position below the last move is a position the log holds"
            );
            return Outcome::Moved(self.view());
        }
        if entry.seq < self.next_seq {
            assert!(
                entry.seq >= self.compared_from(),
                "a retry is compared only at a position that every node of its set holds"
            );
            // A retry is answered from the log itself: exactly the write
            // accepted at this position — same leader uuid, same records — is
            // an ack; anything else is a write that lost the position.
            return match accepted_at(entry.seq) {
                Some(original) if original == entry => {
                    assert!(
                        entry.seq.0 + entry.count() <= self.next_seq.0,
                        "an accepted write lies below the next position"
                    );
                    Outcome::Duplicate {
                        seq: entry.seq,
                        count: entry.count(),
                    }
                }
                _ => Outcome::Refused(self.view()),
            };
        }
        let current = self.is_current(entry.leader);
        if !current || entry.seq != self.next_seq || entry.records.is_empty() {
            return Outcome::Refused(self.view());
        }
        assert!(entry.count() > 0, "an accepted write carries records");
        assert!(
            entry.seq == self.next_seq,
            "an accepted write takes the position it names"
        );
        let seq = self.next_seq;
        self.next_seq = Seq(seq.0 + entry.count());
        assert!(
            self.next_seq > seq,
            "an accepted write advances the next position"
        );
        Outcome::Accepted {
            seq,
            count: entry.count(),
        }
    }

    /// The position of the last move: only a valid `Roll` that names
    /// machines moves it, to the next position.
    fn assert_moved(&self, before: &Self, outcome: &Outcome) {
        if self.moved_at != before.moved_at {
            assert!(
                matches!(outcome, Outcome::Rolled(_)),
                "only a valid Roll moves the position of the last move"
            );
            assert!(
                self.replicas.is_some(),
                "only a Roll that names machines moves the position of the last move"
            );
            assert!(
                self.moved_at == self.next_seq,
                "a move is recorded at the next position"
            );
        }
    }

    /// The postconditions of one `apply`, from the state `before` it: each
    /// scalar is monotone, and each outcome moves exactly its own scalars.
    fn assert_transition(&self, before: &Self, slot: Slot, outcome: &Outcome) {
        // Monotone in every scalar but the leader, and the leader moves only
        // with the term.
        assert!(self.term >= before.term, "a journal's term never decreases");
        assert!(
            self.next_seq >= before.next_seq,
            "a journal's next position never decreases"
        );
        assert!(
            self.first_seq >= before.first_seq,
            "a journal's first position never decreases"
        );
        if self.leader != before.leader {
            assert!(
                self.term > before.term,
                "a journal's leader changes only with its term"
            );
        }
        self.assert_segment(before, slot, outcome);
        // Negative space, per outcome: a refusal, a duplicate and a `Noop`
        // move nothing; each accepted transition moves exactly its own
        // scalars.
        match outcome {
            Outcome::Refused(_)
            | Outcome::Truncated(_)
            | Outcome::Moved(_)
            | Outcome::LeaderRefused(_)
            | Outcome::TruncateRefused(_)
            | Outcome::WrongMode(_)
            | Outcome::Duplicate { .. }
            | Outcome::RollIgnored(_)
            | Outcome::Noop => {
                assert!(*self == *before, "a refused or no-op command moves nothing");
            }
            Outcome::Accepted { seq, count } => {
                assert!(
                    *seq == before.next_seq,
                    "a write is accepted at the next position"
                );
                assert!(*count > 0, "an accepted write carries records");
                assert!(
                    self.next_seq.0 == seq.0 + count,
                    "a write advances by its records"
                );
                assert!(self.term == before.term, "a write never moves the term");
                assert!(
                    self.first_seq == before.first_seq,
                    "a write never truncates"
                );
            }
            Outcome::Leader(after) => {
                assert!(
                    *after == self.view(),
                    "a won SetLeader reports the state after it"
                );
                assert!(
                    self.term == before.term + 1,
                    "a won SetLeader raises the term by one"
                );
                assert!(
                    self.leader != before.leader,
                    "a won SetLeader changes the leader"
                );
                assert!(
                    self.next_seq == before.next_seq,
                    "a SetLeader moves no position"
                );
            }
            Outcome::Trimmed(after) => {
                assert!(
                    *after == self.view(),
                    "a truncation reports the state after it"
                );
                assert!(
                    self.next_seq == before.next_seq,
                    "a truncation never moves next_seq"
                );
                assert!(self.term == before.term, "a truncation keeps the leader");
            }
            Outcome::Rolled(_) => {
                assert!(
                    self.view() == before.view(),
                    "a Roll moves no position and no leader"
                );
                assert!(self.term == before.term, "a Roll keeps the term");
            }
        }
        self.assert_moved(before, outcome);
        // The refusals name the view they were judged against.
        if let Outcome::Refused(judged)
        | Outcome::Truncated(judged)
        | Outcome::Moved(judged)
        | Outcome::LeaderRefused(judged)
        | Outcome::TruncateRefused(judged)
        | Outcome::WrongMode(judged) = outcome
        {
            assert!(
                *judged == before.view(),
                "a refusal names the state it was judged against"
            );
        }
    }

    /// The tail segment's postconditions: it never goes back, only a valid
    /// `Roll` moves it, to the next id from the slot after the `Roll`, and an
    /// ignored `Roll` names the tail it was judged against.
    fn assert_segment(&self, before: &Self, slot: Slot, outcome: &Outcome) {
        assert!(
            self.named_at >= before.named_at,
            "the round that named the machines of the tail never goes back"
        );
        assert!(
            self.named_at == before.named_at || self.segment.id > before.segment.id,
            "only a valid Roll names the machines of the tail"
        );
        assert!(
            self.segment.id >= before.segment.id,
            "a journal's tail segment never goes back"
        );
        if self.segment != before.segment {
            assert!(
                matches!(outcome, Outcome::Rolled(_)),
                "only a valid Roll moves the tail segment"
            );
        }
        match outcome {
            Outcome::Rolled(tail) => {
                assert!(*tail == self.segment, "a Roll reports the tail after it");
                assert!(
                    tail.id == before.segment.id.successor(),
                    "a valid Roll opens the next segment"
                );
                assert!(
                    tail.start.0 == slot.0 + 1,
                    "a Roll ends the tail at its own slot"
                );
            }
            Outcome::RollIgnored(judged) => {
                assert!(
                    *judged == before.segment,
                    "an ignored Roll names the tail it was judged against"
                );
            }
            _ => {}
        }
    }

    /// A `Roll`, chosen at `slot`: valid iff its `next` is the tail segment
    /// plus one (R2 of §4.7, [`SegmentId::after`]). The fold of the chosen prefix is the
    /// same on every node, so the first valid `Roll` of a segment is the
    /// same slot everywhere, and a segment has one end (R3; `SegsAgree` of
    /// `specs/tla/multi-paxos-roll/`).
    fn apply_roll(&mut self, slot: Slot, roll: &Roll) -> Outcome {
        if !roll.opens(self.segment.id, self.named_at) {
            return Outcome::RollIgnored(self.segment);
        }
        let next = self.segment.id.after(roll);
        let before = self.segment;
        self.segment = before.rolled_at(slot);
        if let Some(named) = &roll.replicas {
            self.replicas = Some(named.set.clone());
            self.named_at = named.round;
            self.moved_at = self.next_seq;
        }
        assert!(
            self.segment.id == next,
            "a valid Roll opens the segment it names"
        );
        assert!(
            self.segment.start > slot,
            "the next segment opens past the Roll that ends the tail"
        );
        assert!(
            self.segment.start > before.start,
            "a valid Roll moves the tail forward"
        );
        Outcome::Rolled(self.segment)
    }

    /// The verdict on `command` under `mode`, the state moved accordingly.
    ///
    /// Proved in simulation (#241): a single-writer journal that takes an
    /// unfenced write goes red on "an unfenced write to a single-writer
    /// journal is refused" (5 of 300 seeds), and a multi-writer journal that
    /// appends a fenced write on "a multi-writer write is accepted unfenced"
    /// (2 of 300).
    fn judge<'a>(
        &mut self,
        mode: WriterMode,
        slot: Slot,
        command: &Command,
        accepted_at: impl Fn(Seq) -> Option<&'a Entry>,
    ) -> Outcome {
        match (mode, command) {
            (_, Command::Control(Control::Noop)) => Outcome::Noop,
            (_, Command::Roll(roll)) => self.apply_roll(slot, roll),
            (WriterMode::Single, Command::Write(entry)) if !entry.leader.is_set() => {
                Outcome::WrongMode(self.view())
            }
            (WriterMode::Single, Command::Control(Control::Truncate { leader, .. }))
                if !leader.is_set() =>
            {
                Outcome::WrongMode(self.view())
            }
            (WriterMode::Single, Command::Write(entry)) => self.apply_write(entry, accepted_at),
            (WriterMode::Single, Command::Control(Control::SetLeader { new, old })) => {
                self.apply_set_leader(*new, *old)
            }
            (WriterMode::Single, Command::Control(Control::Truncate { leader, up_to })) => {
                self.apply_truncate(*leader, *up_to)
            }
            (WriterMode::Multi, Command::Write(entry)) if !entry.leader.is_set() => {
                self.apply_append(entry)
            }
            (WriterMode::Multi, Command::Control(Control::Truncate { leader, up_to }))
                if !leader.is_set() =>
            {
                self.trim(*up_to)
            }
            (
                WriterMode::Multi,
                Command::Write(_)
                | Command::Control(Control::Truncate { .. } | Control::SetLeader { .. }),
            ) => Outcome::WrongMode(self.view()),
        }
    }

    /// The writer mode's postconditions (#241): a multi-writer journal never
    /// gains a leader or a term, and judges no fence and no retry.
    fn assert_mode(&self, mode: WriterMode, outcome: &Outcome) {
        if mode == WriterMode::Multi {
            assert!(
                self.leader.is_none(),
                "a multi-writer journal never gains a leader"
            );
            assert!(self.term == 0, "a multi-writer journal never has a term");
            assert!(
                !matches!(
                    *outcome,
                    Outcome::Duplicate { .. }
                        | Outcome::Truncated(_)
                        | Outcome::Moved(_)
                        | Outcome::Leader(_)
                        | Outcome::LeaderRefused(_)
                        | Outcome::TruncateRefused(_)
                ),
                "a multi-writer journal judges no fence and no retry"
            );
        }
    }

    /// A multi-writer write: accepted at the next position whenever it
    /// carries records, whatever position it names (#241, §2.4).
    ///
    /// Proved in simulation (#241): refusing a write whose position is not
    /// `next_seq` goes red on "a multi-writer journal accepts every unfenced
    /// write" (11 of 300 seeds).
    fn apply_append(&mut self, entry: &Entry) -> Outcome {
        assert!(
            !entry.leader.is_set(),
            "a multi-writer write names no leader"
        );
        if entry.records.is_empty() {
            return Outcome::Refused(self.view());
        }
        let seq = self.next_seq;
        self.next_seq = Seq(seq.0 + entry.count());
        assert!(
            self.next_seq > seq,
            "an accepted write advances the next position"
        );
        Outcome::Accepted {
            seq,
            count: entry.count(),
        }
    }

    /// `SetLeader(new, old)`: a compare-and-set on the leader uuid.
    ///
    /// Proved in simulation (#241): without the compare on `old`, 83 of 300
    /// seeds go red on the linearizability check.
    fn apply_set_leader(&mut self, new: LeaderUuid, old: Option<LeaderUuid>) -> Outcome {
        // The unset uuid never leads, and the current leader cannot win its
        // own term again.
        if old != self.leader || !new.is_set() || Some(new) == self.leader {
            return Outcome::LeaderRefused(self.view());
        }
        // Restated one leg at a time (#269): a won SetLeader replaces the
        // leader it named with a different, set uuid.
        assert!(
            old == self.leader,
            "a won SetLeader named the leader in force"
        );
        assert!(new.is_set(), "a won SetLeader installs a set uuid");
        assert!(
            Some(new) != self.leader,
            "a won SetLeader installs a different uuid"
        );
        let before = self.term;
        self.term += 1;
        self.leader = Some(new);
        assert!(
            self.term > before,
            "a won SetLeader moves past the term it was judged in"
        );
        assert!(self.is_current(new), "the new leader is the current one");
        Outcome::Leader(self.view())
    }

    /// A single-writer `Truncate`: fenced by the leader uuid like a write.
    ///
    /// Proved in simulation (#228, #241): unfenced, 81 of 300 seeds go red
    /// on "a Truncate is accepted only from the writer in force".
    fn apply_truncate(&mut self, leader: LeaderUuid, up_to: Seq) -> Outcome {
        if !self.is_current(leader) {
            return Outcome::TruncateRefused(self.view());
        }
        self.trim(up_to)
    }

    /// Raise `first_seq` to `up_to`, clamped to `next_seq`, never lowered:
    /// an accepted `Truncate` of either mode.
    fn trim(&mut self, up_to: Seq) -> Outcome {
        let before = self.first_seq;
        self.first_seq = self.first_seq.max(up_to.min(self.next_seq));
        assert!(
            self.first_seq >= before,
            "a truncation never lowers first_seq"
        );
        assert!(
            self.first_seq <= self.next_seq,
            "a truncation is clamped to next_seq"
        );
        Outcome::Trimmed(self.view())
    }

    /// Whether `leader` is the journal's current leader uuid: the fence a
    /// `Write` and a `Truncate` are both judged against.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn is_current(&self, leader: LeaderUuid) -> bool {
        let current = self.leader == Some(leader);
        // Paired with `assert_invariants`: a current leader exists only from
        // the first term on, and is never the unset uuid.
        if current {
            assert!(self.term > 0, "a current leader holds a term");
            assert!(leader.is_set(), "the unset uuid never leads");
        }
        current
    }

    /// Whether the state keeps its own ordering (the checks of
    /// [`Self::assert_invariants`], as a value): the gate of a state that
    /// comes from outside the core, such as the boundary state a driver
    /// hands a joining replica.
    #[must_use]
    pub fn is_well_formed(&self) -> bool {
        self.first_seq <= self.next_seq
            && self.leader.is_some() == (self.term > 0)
            && self.leader.is_none_or(LeaderUuid::is_set)
            && (self.segment.id == SegmentId::FIRST) == (self.segment.start == Slot(0))
            && self.segment.start.0 >= self.segment.id.0
    }

    /// The state's own ordering.
    ///
    /// # Panics
    ///
    /// If `first_seq` passed `next_seq`, or a journal with a term has no
    /// leader (or the reverse), or the unset uuid leads, or the tail segment
    /// does not fit its id (the first segment starts at slot 0, and segment
    /// `k` at slot `k` or later: each `Roll` before it took a slot).
    pub fn assert_invariants(&self) {
        assert!(
            self.replicas.is_some() || self.named_at == Ballot::zero(),
            "a round named the machines of the tail only when a Roll named some"
        );
        assert!(
            self.first_seq <= self.next_seq,
            "a journal's first position never passes its next one"
        );
        assert!(
            self.moved_at <= self.next_seq,
            "the position of the last move never passes the next one"
        );
        assert!(
            self.replicas.is_some() || self.moved_at == Seq(0),
            "a move is recorded only when a Roll named machines"
        );
        assert!(
            self.leader.is_some() == (self.term > 0),
            "a journal has a leader exactly from its first term"
        );
        assert!(
            self.leader.is_none_or(LeaderUuid::is_set),
            "the unset uuid never leads"
        );
        assert!(
            (self.segment.id == SegmentId::FIRST) == (self.segment.start == Slot(0)),
            "only the first segment starts at slot 0"
        );
        assert!(
            self.segment.start.0 >= self.segment.id.0,
            "each segment before the tail ended at a Roll of its own slot"
        );
    }
}

#[cfg(test)]
mod tests;
