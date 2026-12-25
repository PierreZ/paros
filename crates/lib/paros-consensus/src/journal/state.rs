//! The **journal state machine** (#204, #241): one per journal, judged at
//! apply.
//!
//! A journal exposes four calls — `Write`, `Read`, `Truncate`, `SetLeader`
//! (`docs/knowledge/concepts/writer-fence.md`) — and every rule behind them is
//! judged here, when the replica's contiguous walk reaches the slot that
//! decided the call, in slot order, on every node alike. A slot holds a
//! batch of requests ([`Command::Batch`](crate::journal::Command::Batch)),
//! and each one is judged alone, in batch order. The state is four scalars
//! and a table, [`JournalState`]: the current leader uuid, the hidden term
//! counter, the next position `next_seq`, the first retained position
//! `first_seq`, and the client table. A client sees the [`JournalView`]: the
//! scalars without the term.
//!
//! **The client table first** (Compartmentalized Paxos §3.3, the
//! frankenpaxos replica's map). A request names its client and its own id
//! ([`Request`]). The table keeps each client's last executed id and that
//! request's outcome: the same id again is answered from the table
//! ([`Outcome::Repeat`]) and runs no second time, and an older id is
//! dropped ([`Outcome::Stale`]). So a client and a batcher may send a
//! request again, and the request runs once. A request of no client
//! ([`ClientId::UNSET`]) skips the table.
//!
//! **The leader is the mode** (`docs/knowledge/concepts/writer-fence.md`). A
//! journal has one leader value: a uuid, and then only its holder writes, or
//! `None`, and then anyone writes. A call names the leader it writes under,
//! the unset uuid ([`LeaderUuid::UNSET`]) for `None`, and it is accepted
//! only while that is the leader in force. A fresh journal has no leader.
//!
//! - **`SetLeader(new, old)`** ([`Control::SetLeader`]) is a pure
//!   compare-and-set: it wins iff `old` is the leader in force and `new` is
//!   not, and the term then rises by one. `SetLeader(uuid, None)` claims
//!   the journal, `SetLeader(uuid, old_uuid)` takes it over, and
//!   `SetLeader(None, uuid)` releases it. The unset uuid never leads. A uuid
//!   that led before wins again: the journal trusts its clients to draw
//!   fresh uuids. No lease, no clock.
//! - **`Write(leader_uuid, seq, batch)`** ([`Op::Write`]) under a uuid is
//!   accepted iff `leader_uuid` is the leader and `seq == next_seq`; a batch
//!   of `n` records then occupies `[seq, seq + n)`. **Its position is judged
//!   before its fence**: a retry with `seq < next_seq` that is *exactly* the
//!   write accepted at `seq` (same leader uuid, same records) is an
//!   idempotent ack ([`Outcome::Duplicate`]) whoever leads now; anything
//!   else below `next_seq` is refused, and below `first_seq` it is
//!   [`Outcome::Truncated`]. So a writer learns the fate of a write that was
//!   in flight across a release, and does not write it again. The log is the
//!   deduplication table of the writes under a uuid: a retry under a new
//!   request id is judged against it.
//! - **`Write(batch)`** under the unset uuid is accepted iff nobody leads
//!   and it carries records, at `next_seq`, whatever position it names: the
//!   journal assigns the position at apply. Only the client table makes such
//!   a write, sent again, land once.
//! - **`Truncate(leader_uuid, up_to_seq, seen)`** ([`Control::Truncate`], #228) is
//!   accepted iff `leader_uuid` is the leader (the unset uuid when nobody
//!   leads, so anyone may send it then), and
//!   then raises `first_seq` to `up_to_seq`, clamped to `seen` (the end its
//!   caller saw) and to `next_seq`. Monotone.
//!   Any other caller is refused ([`Outcome::TruncateRefused`])
//!   and nothing moves: any caller of the journal could otherwise truncate to
//!   a position that is not the leader's checkpoint.
//!
//! The client table does not depend on the leader: it answers a copy the same
//! way before and after a `SetLeader`. This matters for a claim. `None` comes
//! back with each release, so a late copy of `SetLeader(uuid, None)` finds
//! its `old` in force again; the table answers it, and `uuid` does not lead
//! again. So a caller sends a claim again under the same request id, or
//! under a later id of the same client, or draws a new uuid.
//!
//! A refusal is answered in place and names the view it was judged against,
//! so a leader learns where the journal is (the next position) or that it
//! was superseded (another leader uuid). Refusals, `Noop`s, control commands
//! and leadership changes consume a slot and no position: positions are
//! dense.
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
//! Hard `assert!`s throughout (the crate's `AGENTS.md`, *Hard `assert!` only*): the state's
//! own ordering (`first_seq <= next_seq`) and its monotonicity are pinned at
//! every transition.

use std::collections::BTreeMap;

use crate::journal::{ClientId, Control, Entry, LeaderUuid, Op, Request, RequestId, Seq};

/// The per-journal control state (#204, #241): who may write, and where the
/// journal's dense positions stand. Folded from the log in slot order; the
/// same prefix folds to the same state on every node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JournalState {
    /// The leader uuid that may write, or `None` while anyone may: on a
    /// fresh journal, and after a `SetLeader` that released it.
    pub leader: Option<LeaderUuid>,
    /// The hidden term counter (§2.3): raised by every won `SetLeader`.
    /// Never answered to a client ([`JournalState::view`] drops it).
    pub term: u64,
    /// The position the next accepted record takes.
    pub next_seq: Seq,
    /// The first position a reader may start at: every record below it was
    /// truncated.
    pub first_seq: Seq,
    /// The **client table** (Compartmentalized Paxos §3.3, the frankenpaxos
    /// replica's map): for each client, the id of its last executed request
    /// and that request's outcome. A request with that id again is answered
    /// from here ([`Outcome::Repeat`]) and runs no second time; an older
    /// one is [`Outcome::Stale`]. A request of no client
    /// ([`ClientId::UNSET`]) is not in it. Entries are never dropped.
    pub clients: BTreeMap<ClientId, Executed>,
}

/// A client's last executed request: the client table's row.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Executed {
    /// The request's id.
    pub id: RequestId,
    /// Its outcome, the answer to a copy of it.
    pub outcome: Outcome,
}

/// What a client learns of a journal's state (#241): the [`JournalState`]
/// without its hidden term. Every refusal and every reply names one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JournalView {
    /// The leader uuid that may write, or `None` while anyone may.
    pub leader: Option<LeaderUuid>,
    /// The position the next accepted record takes.
    pub next_seq: Seq,
    /// The first position a reader may start at.
    pub first_seq: Seq,
}

/// What applying one request did to the journal (#204). A replica answers
/// the request's client from it; the refusals carry the view they were
/// judged against.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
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
    /// The write was refused: its leader is not the one in force (a stale or
    /// foreign uuid, a uuid while nobody leads, or the unset uuid while one
    /// does), a position that is not the next one, a retry whose records
    /// differ from what was accepted there, or an empty batch. The view names
    /// the leader and the next position.
    Refused(JournalView),
    /// The write asked for a position below `first_seq`: the records there
    /// are gone, so whether it was accepted is unknowable here. The leader
    /// treats it as ambiguous and reads the tail.
    Truncated(JournalView),
    /// The `SetLeader` won: the view after it (the new leader, or `None`
    /// after a release, and the next position it continues from).
    Leader(JournalView),
    /// The `SetLeader` lost: its `old` is not the leader in force, or its
    /// `new` already is, or its `new` is the unset uuid. The view names the current leader.
    LeaderRefused(JournalView),
    /// The `Truncate` applied: the view after it (`first_seq` raised, or
    /// left where a higher truncation already put it).
    Trimmed(JournalView),
    /// The `Truncate` was refused (#228): its leader is not the one in
    /// force. Nothing moved; the view names the current leader.
    TruncateRefused(JournalView),
    /// The request is the client's last executed one again (a re-sent
    /// request, or a copy a batcher sent to a second leader): the client
    /// table's answer, and nothing moved.
    Repeat(Box<Outcome>),
    /// The request is older than the client's last executed one: dropped,
    /// nothing moved, and no answer (the client already moved on).
    Stale,
}

impl JournalState {
    /// This state with an empty client table. The table grows with every
    /// client that ever wrote, so a caller that needs only the scalars takes
    /// this copy.
    pub(crate) fn scalars(&self) -> JournalState {
        JournalState {
            leader: self.leader,
            term: self.term,
            next_seq: self.next_seq,
            first_seq: self.first_seq,
            clients: BTreeMap::new(),
        }
    }

    /// What a client learns of this state: everything but the term.
    #[must_use]
    pub fn view(&self) -> JournalView {
        JournalView {
            leader: self.leader,
            next_seq: self.next_seq,
            first_seq: self.first_seq,
        }
    }

    /// Apply one decided `request`: first the
    /// client table (a copy of the client's last request is answered from
    /// it, an older one is dropped), then the journal's own judgement of the
    /// request's op. `accepted_at(seq)` answers "which write was accepted
    /// with its first record at `seq`?" for a retry under a uuid below
    /// `next_seq`; it is only asked for a position at or above `first_seq`,
    /// and never for a write under the unset uuid.
    ///
    /// # Panics
    ///
    /// If a transition breaks the state's own ordering or
    /// monotonicity (a programmer error, never an operating condition).
    pub(crate) fn apply<'a>(
        &mut self,
        request: &Request,
        accepted_at: impl Fn(Seq) -> Option<&'a Entry>,
    ) -> Outcome {
        self.assert_invariants();
        let before = self.scalars();
        let clients = self.clients.len();
        if let Some(seen) = self.clients.get(&request.client) {
            assert!(request.client.is_set(), "the table holds no unset client");
            if request.id < seen.id {
                probe!(
                    reachable,
                    "journal: an older request of a client is dropped"
                );
                return Outcome::Stale;
            }
            if request.id == seen.id {
                probe!(
                    reachable,
                    "journal: a client's last request is answered from the table"
                );
                return Outcome::Repeat(Box::new(seen.outcome.clone()));
            }
        }
        let outcome = self.judge(&request.op, accepted_at);
        self.assert_transition(&before, &outcome);
        if request.client.is_set() {
            self.clients.insert(
                request.client,
                Executed {
                    id: request.id,
                    outcome: outcome.clone(),
                },
            );
        }
        assert!(
            self.clients.len() >= clients,
            "the client table never drops a client"
        );
        self.assert_invariants();
        outcome
    }

    /// A write under a uuid: accepted only while that uuid leads,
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
        if entry.seq < self.next_seq {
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

    /// The postconditions of one `apply`, from the state `before` it: each
    /// scalar is monotone, and each outcome moves exactly its own scalars.
    fn assert_transition(&self, before: &Self, outcome: &Outcome) {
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
        // Negative space, per outcome: a refusal and a duplicate move
        // nothing; each accepted transition moves exactly its own scalars.
        match outcome {
            Outcome::Refused(_)
            | Outcome::Truncated(_)
            | Outcome::LeaderRefused(_)
            | Outcome::TruncateRefused(_)
            | Outcome::Duplicate { .. } => {
                assert!(
                    self.view() == before.view() && self.term == before.term,
                    "a refused or repeated command moves nothing"
                );
            }
            Outcome::Repeat(_) | Outcome::Stale => {
                unreachable!("the client table answers before the journal judges")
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
        }
        // The refusals name the view they were judged against.
        if let Outcome::Refused(judged)
        | Outcome::Truncated(judged)
        | Outcome::LeaderRefused(judged)
        | Outcome::TruncateRefused(judged) = outcome
        {
            assert!(
                *judged == before.view(),
                "a refusal names the state it was judged against"
            );
        }
    }

    /// The verdict on `op`, the state moved accordingly.
    fn judge<'a>(&mut self, op: &Op, accepted_at: impl Fn(Seq) -> Option<&'a Entry>) -> Outcome {
        match op {
            Op::Write(entry) if entry.leader.is_set() => self.apply_write(entry, accepted_at),
            Op::Write(entry) => self.apply_append(entry),
            Op::Control(Control::SetLeader { new, old }) => self.apply_set_leader(*new, *old),
            Op::Control(Control::Truncate {
                leader,
                up_to,
                seen,
            }) => self.apply_truncate(*leader, *up_to, *seen),
        }
    }

    /// A write under the unset uuid: accepted at the next position while
    /// nobody leads and it carries records, whatever position it names
    /// (#241, §2.4).
    ///
    /// Proved in simulation (#241): refusing a write whose position is not
    /// `next_seq` goes red on "a party folds a slot to the outcome the
    /// journal rules give".
    fn apply_append(&mut self, entry: &Entry) -> Outcome {
        assert!(!entry.leader.is_set(), "an append names no leader");
        if self.leader.is_some() || entry.records.is_empty() {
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

    /// `SetLeader(new, old)`: a compare-and-set on the leader, a uuid or
    /// `None`.
    ///
    /// Proved in simulation (#241): without the compare on `old`, 83 of 300
    /// seeds go red on the linearizability check.
    fn apply_set_leader(&mut self, new: Option<LeaderUuid>, old: Option<LeaderUuid>) -> Outcome {
        // The unset uuid never leads, and the leader in force cannot win its
        // own term again.
        if old != self.leader || new == self.leader || new == Some(LeaderUuid::UNSET) {
            return Outcome::LeaderRefused(self.view());
        }
        let before = self.term;
        self.term += 1;
        self.leader = new;
        assert!(
            self.term > before,
            "a won SetLeader moves past the term it was judged in"
        );
        assert!(
            self.leader != old,
            "a won SetLeader replaces the leader it named"
        );
        Outcome::Leader(self.view())
    }

    /// A `Truncate`: fenced by the leader like a write, so open to anyone
    /// while nobody leads.
    ///
    /// Proved in simulation (#228, #241): unfenced, 81 of 300 seeds go red
    /// on "a Truncate is accepted only from the writer in force".
    fn apply_truncate(&mut self, leader: LeaderUuid, up_to: Seq, seen: Seq) -> Outcome {
        if !self.is_current(leader) {
            return Outcome::TruncateRefused(self.view());
        }
        self.trim(up_to, seen)
    }

    /// Raise `first_seq` to `up_to`, clamped to the end the caller saw and
    /// to `next_seq`, never lowered: an accepted `Truncate`.
    ///
    /// The clamp to `seen` makes a copy of the call harmless: `next_seq`
    /// only grows, so a copy applied after more writes reaches the same
    /// position as the first one when `seen` was at most `next_seq` then.
    fn trim(&mut self, up_to: Seq, seen: Seq) -> Outcome {
        let before = self.first_seq;
        self.first_seq = self.first_seq.max(up_to.min(seen).min(self.next_seq));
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

    /// Whether `leader` is the leader in force, the unset uuid while nobody
    /// leads: the fence a `Write` and a `Truncate` are both judged against.
    #[must_use]
    pub(crate) fn is_current(&self, leader: LeaderUuid) -> bool {
        self.leader.unwrap_or(LeaderUuid::UNSET) == leader
    }

    /// The state's own ordering.
    ///
    /// # Panics
    ///
    /// If `first_seq` passed `next_seq`, or a journal has a leader and no
    /// term, or the unset uuid leads.
    pub(crate) fn assert_invariants(&self) {
        assert!(
            self.first_seq <= self.next_seq,
            "a journal's first position never passes its next one"
        );
        assert!(
            self.leader.is_none() || self.term > 0,
            "only a won SetLeader gives a journal a leader"
        );
        assert!(
            self.leader.is_none_or(LeaderUuid::is_set),
            "the unset uuid never leads"
        );
    }
}

#[cfg(test)]
mod tests;
