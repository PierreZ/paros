//! The journal rules, written again from the contract: what every party's
//! fold of the chosen log must answer at each slot.
//!
//! The core judges each `Write`, `SetLeader` and `Truncate` at apply, in
//! slot order (`paros_consensus::journal::state`), and every party runs that
//! same code. An oracle that only checks that the parties agree passes a
//! wrong rule. [`JournalSpec`] shares no code with the core's fold: it is
//! the single-writer contract of `docs/knowledge/concepts/writer-fence.md`
//! (positions, writes and fencing, leadership, truncation), folded over the commands that a durable quorum chose (the
//! [`Ledger`](super::ledger::Ledger) knows them from the votes, never from
//! the core). It uses the core's types only as data.
//!
//! The rules, in the order the contract states them:
//!
//! - A `Noop` moves nothing and answers nothing.
//! - A batch answers each request alone, in batch order (Compartmentalized
//!   Paxos §3.5). A request of a client goes first through the client
//!   table (frankenpaxos `Replica`): an id below the client's last request
//!   that ran is `Stale`; the same id is a `Repeat` of the outcome it got;
//!   a higher id runs, and becomes the client's last request. A request of
//!   no client (`ClientId::UNSET`) always runs.
//! - A call under the unset uuid is of the other writer mode: `WrongMode`.
//! - `Write(uuid, seq, batch)`: below `first_seq` it is `Truncated`. Below
//!   `next_seq` it is a `Duplicate` when it is exactly the write accepted
//!   with its first record at `seq` (same uuid, same records), else
//!   `Refused`. At `next_seq` under the current uuid with records it is
//!   `Accepted` and takes `[seq, seq + n)`. Anything else is `Refused`.
//! - `SetLeader(new, old)` wins when `old` is the current leader, `new` is
//!   set and `new` is not the current leader. It answers the view after it.
//! - `Truncate(uuid, up_to)` from the current uuid raises `first_seq` to
//!   `up_to`, clamped to `next_seq`, never lowered. From anyone else it is
//!   `TruncateRefused`.
//! - Every refusal names the view it was judged against.
//!
//! A **multi-writer** journal (`WriterMode::Multi`) has no leader and no
//! expected position (the same contract, §2.4):
//!
//! - `Write(unset, _, batch)` with records is `Accepted` at `next_seq`,
//!   whatever position it names, and takes `[next_seq, next_seq + n)`. An
//!   empty one is `Refused`.
//! - `Truncate(unset, up_to, seen)` raises `first_seq` as above, from
//!   anyone.
//! - A call under a set uuid, and every `SetLeader`, is `WrongMode`.

use std::collections::BTreeMap;

use paros_consensus::journal::{
    ClientId, Command, Control, Entry, JournalView, LeaderUuid, Op, Outcome, RequestId, Seq,
    WriterMode,
};
use paros_consensus::{Slot, Value};

/// The oracle: every party folds a slot to the outcome the journal rules
/// give, whatever the core computes.
pub const JOURNAL_FOLD: &str = "a party folds a slot to the outcome the journal rules give";

/// The oracle of many writers: a write of a multi-writer journal lands in
/// the journal once, whatever copies of it the log chose. The walk's
/// writers give each write records of their own (the bytes name the writer
/// and its operation), so a record that the journal accepts twice is a
/// write that ran twice (`hand-tla-final:specs/tla/many-writers/`, `OnceInJournal`).
pub const ONCE_IN_JOURNAL: &str = "a multi-writer write lands in the journal once";

/// The journal as the contract defines it, folded in slot order.
#[derive(Debug, Default)]
pub struct JournalSpec {
    /// Who may write: fixed when the journal is created.
    mode: WriterMode,
    leader: Option<LeaderUuid>,
    next: u64,
    first: u64,
    /// Every accepted write, by the position of its first record.
    accepted: BTreeMap<u64, Entry>,
    /// Each record a multi-writer journal accepted, and its position.
    landed: BTreeMap<Value, u64>,
    /// The client table: per client, its last request that ran and the
    /// outcome it got.
    clients: BTreeMap<ClientId, (RequestId, Outcome)>,
    /// Per request of a client that ran: the slot it ran at and the
    /// outcome it got.
    ran: BTreeMap<(ClientId, RequestId), (Slot, Outcome)>,
    /// Per folded slot: the view before it and the outcome of each of its
    /// requests.
    folded: Vec<(JournalView, Vec<Outcome>)>,
}

impl JournalSpec {
    /// The empty journal of writer mode `mode`.
    #[must_use]
    pub fn new(mode: WriterMode) -> Self {
        Self {
            mode,
            ..Self::default()
        }
    }

    /// The view before `slot` and the outcome of `slot`, once the spec
    /// folded every slot up to it. `chosen(s)` is the command a durable
    /// quorum chose at `s`.
    ///
    /// # Panics
    ///
    /// If a slot at or below `slot` has no chosen command: a party cannot
    /// apply a slot above a hole of the chosen log.
    pub fn judge<'a>(
        &mut self,
        slot: Slot,
        chosen: impl Fn(Slot) -> Option<&'a Command>,
    ) -> &(JournalView, Vec<Outcome>) {
        let index = usize::try_from(slot.0).expect("a small slot");
        while self.folded.len() <= index {
            let at = Slot(self.folded.len() as u64);
            let command = chosen(at).unwrap_or_else(|| {
                panic!(
                    "{JOURNAL_FOLD}: slot {} was applied, but slot {} below it was never chosen",
                    slot.0, at.0
                )
            });
            let before = self.view();
            let outcomes = self.step(at, command);
            self.folded.push((before, outcomes));
        }
        &self.folded[index]
    }

    /// The view after `slot`, once the spec folded every slot up to it:
    /// the view before the slot after it.
    ///
    /// # Panics
    ///
    /// As [`JournalSpec::judge`].
    pub fn view_after<'a>(
        &mut self,
        slot: Slot,
        chosen: impl Fn(Slot) -> Option<&'a Command>,
    ) -> JournalView {
        let _ = self.judge(slot, chosen);
        let next = usize::try_from(slot.0 + 1).expect("a small slot");
        self.folded
            .get(next)
            .map_or_else(|| self.view(), |(before, _)| *before)
    }

    fn view(&self) -> JournalView {
        JournalView {
            leader: self.leader,
            next_seq: Seq(self.next),
            first_seq: Seq(self.first),
        }
    }

    /// The outcome the request `id` of `client` got when it ran, once the
    /// spec folded its slot.
    #[must_use]
    pub fn ran(&self, client: ClientId, id: RequestId) -> Option<&Outcome> {
        self.ran.get(&(client, id)).map(|(_, outcome)| outcome)
    }

    /// The client table after `slot`, once the spec folded every slot up
    /// to it: per client, the last request that ran at or below `slot` and
    /// its outcome. A client's ids only grow in the table, so the last one
    /// is the highest.
    ///
    /// # Panics
    ///
    /// As [`JournalSpec::judge`].
    pub fn table_after<'a>(
        &mut self,
        slot: Slot,
        chosen: impl Fn(Slot) -> Option<&'a Command>,
    ) -> BTreeMap<ClientId, (RequestId, Outcome)> {
        let _ = self.judge(slot, chosen);
        let mut table = BTreeMap::new();
        for ((client, id), (at, outcome)) in &self.ran {
            if *at <= slot {
                table.insert(*client, (*id, outcome.clone()));
            }
        }
        table
    }

    fn step(&mut self, at: Slot, command: &Command) -> Vec<Outcome> {
        let Command::Batch(requests) = command else {
            return Vec::new();
        };
        let mut outcomes = Vec::new();
        for request in requests {
            let seen = self.clients.get(&request.client);
            let outcome = match seen {
                Some((last, _)) if request.id < *last => Outcome::Stale,
                Some((last, outcome)) if request.id == *last => {
                    Outcome::Repeat(Box::new(outcome.clone()))
                }
                _ => {
                    let outcome = self.run(&request.op);
                    if request.client != ClientId::UNSET {
                        self.clients
                            .insert(request.client, (request.id, outcome.clone()));
                        self.ran
                            .insert((request.client, request.id), (at, outcome.clone()));
                    }
                    outcome
                }
            };
            outcomes.push(outcome);
        }
        outcomes
    }

    fn run(&mut self, op: &Op) -> Outcome {
        if self.mode == WriterMode::Multi {
            return self.run_multi(op);
        }
        match op {
            Op::Write(entry) => self.write(entry),
            Op::Control(Control::SetLeader { new, old }) => self.set_leader(*new, *old),
            Op::Control(Control::Truncate {
                leader,
                up_to,
                seen,
            }) => self.truncate(*leader, *up_to, *seen),
        }
    }

    /// The rules of a multi-writer journal: no leader, no expected
    /// position, an open truncate.
    fn run_multi(&mut self, op: &Op) -> Outcome {
        match op {
            Op::Write(entry) if entry.leader == LeaderUuid::UNSET => {
                let count = entry.records.len() as u64;
                if count == 0 {
                    return Outcome::Refused(self.view());
                }
                let seq = self.next;
                for (i, record) in (0..).zip(&entry.records) {
                    let before = self.landed.insert(record.clone(), seq + i);
                    assert!(
                        before.is_none(),
                        "{ONCE_IN_JOURNAL}: a record landed at position {} and again at {}",
                        before.unwrap_or_default(),
                        seq + i
                    );
                }
                self.accepted.insert(seq, entry.clone());
                self.next = seq + count;
                Outcome::Accepted {
                    seq: Seq(seq),
                    count,
                }
            }
            Op::Control(Control::Truncate {
                leader: LeaderUuid::UNSET,
                up_to,
                seen,
            }) => {
                self.first = self.first.max(up_to.0.min(seen.0).min(self.next));
                Outcome::Trimmed(self.view())
            }
            Op::Write(_) | Op::Control(Control::Truncate { .. } | Control::SetLeader { .. }) => {
                Outcome::WrongMode(self.view())
            }
        }
    }

    fn write(&mut self, entry: &Entry) -> Outcome {
        let seq = entry.seq.0;
        let count = entry.records.len() as u64;
        if entry.leader == LeaderUuid::UNSET {
            return Outcome::WrongMode(self.view());
        }
        if seq < self.first {
            return Outcome::Truncated(self.view());
        }
        if seq < self.next {
            return if self.accepted.get(&seq) == Some(entry) {
                Outcome::Duplicate {
                    seq: entry.seq,
                    count,
                }
            } else {
                Outcome::Refused(self.view())
            };
        }
        if self.leader != Some(entry.leader) || seq != self.next || count == 0 {
            return Outcome::Refused(self.view());
        }
        self.accepted.insert(seq, entry.clone());
        self.next = seq + count;
        Outcome::Accepted {
            seq: entry.seq,
            count,
        }
    }

    fn set_leader(&mut self, new: LeaderUuid, old: Option<LeaderUuid>) -> Outcome {
        if old != self.leader || new == LeaderUuid::UNSET || Some(new) == self.leader {
            return Outcome::LeaderRefused(self.view());
        }
        self.leader = Some(new);
        Outcome::Leader(self.view())
    }

    fn truncate(&mut self, leader: LeaderUuid, up_to: Seq, seen: Seq) -> Outcome {
        if leader == LeaderUuid::UNSET {
            return Outcome::WrongMode(self.view());
        }
        if self.leader != Some(leader) {
            return Outcome::TruncateRefused(self.view());
        }
        self.first = self.first.max(up_to.0.min(seen.0).min(self.next));
        Outcome::Trimmed(self.view())
    }
}

#[cfg(test)]
mod tests {
    use paros_consensus::Value;
    use paros_consensus::journal::Request;

    use super::*;

    fn one(op: Op) -> Command {
        Command::single(Request::anonymous(op))
    }

    fn entry(uuid: u128, seq: u64, bytes: &[u8]) -> Entry {
        Entry {
            leader: LeaderUuid(uuid),
            seq: Seq(seq),
            records: bytes.iter().map(|b| Value::from(vec![*b])).collect(),
        }
    }

    fn write(uuid: u128, seq: u64, bytes: &[u8]) -> Command {
        one(Op::Write(entry(uuid, seq, bytes)))
    }

    fn claim(new: u128, old: Option<u128>) -> Command {
        one(Op::Control(Control::SetLeader {
            new: LeaderUuid(new),
            old: old.map(LeaderUuid),
        }))
    }

    fn truncate(uuid: u128, up_to: u64) -> Command {
        truncate_seen(uuid, up_to, u64::MAX)
    }

    fn truncate_seen(uuid: u128, up_to: u64, seen: u64) -> Command {
        one(Op::Control(Control::Truncate {
            leader: LeaderUuid(uuid),
            up_to: Seq(up_to),
            seen: Seq(seen),
        }))
    }

    /// The outcomes of `log`, folded from slot zero, one for each request
    /// in log order.
    fn fold(log: &[Command]) -> Vec<Outcome> {
        let mut spec = JournalSpec::default();
        let last = Slot(log.len() as u64 - 1);
        spec.judge(last, |s| log.get(usize::try_from(s.0).ok()?));
        spec.folded.into_iter().flat_map(|(_, o)| o).collect()
    }

    fn request(client: u64, id: u64, op: Op) -> Request {
        Request {
            client: ClientId(client),
            id: RequestId(id),
            reply_to: paros_consensus::journal::ClientAddress::default(),
            op,
        }
    }

    #[test]
    fn a_batch_answers_each_request_and_the_table_runs_a_request_once() {
        let write = |id, seq, bytes: &[u8]| request(1, id, Op::Write(entry(1, seq, bytes)));
        let log = [
            claim(1, None),
            Command::Batch(vec![write(1, 0, b"a"), write(2, 1, b"b")]),
            Command::Noop,
            Command::Batch(vec![
                write(2, 1, b"b"),
                write(1, 0, b"a"),
                write(3, 2, b"c"),
            ]),
        ];
        let outcomes = fold(&log);
        let accepted = |seq, count| Outcome::Accepted {
            seq: Seq(seq),
            count,
        };
        assert_eq!(outcomes.len(), 6, "a noop answers nothing");
        assert_eq!(outcomes[1], accepted(0, 1));
        assert_eq!(outcomes[2], accepted(1, 1));
        assert_eq!(
            outcomes[3],
            Outcome::Repeat(Box::new(accepted(1, 1))),
            "the last request again"
        );
        assert_eq!(outcomes[4], Outcome::Stale, "an older request");
        assert_eq!(outcomes[5], accepted(2, 1));
        let mut spec = JournalSpec::default();
        spec.judge(Slot(3), |s| log.get(usize::try_from(s.0).ok()?));
        assert_eq!(spec.ran(ClientId(1), RequestId(2)), Some(&accepted(1, 1)));
        assert_eq!(
            spec.ran(ClientId(0), RequestId(0)),
            None,
            "no client, no row"
        );
    }

    fn view(leader: Option<u128>, next: u64, first: u64) -> JournalView {
        JournalView {
            leader: leader.map(LeaderUuid),
            next_seq: Seq(next),
            first_seq: Seq(first),
        }
    }

    #[test]
    fn a_write_needs_the_current_uuid_and_the_next_position() {
        let outcomes = fold(&[
            write(1, 0, b"a"),
            claim(1, None),
            write(1, 1, b"a"),
            write(1, 0, b"ab"),
            write(2, 2, b"c"),
            write(1, 2, b""),
        ]);
        assert_eq!(outcomes[0], Outcome::Refused(view(None, 0, 0)));
        assert_eq!(outcomes[1], Outcome::Leader(view(Some(1), 0, 0)));
        assert_eq!(outcomes[2], Outcome::Refused(view(Some(1), 0, 0)), "ahead");
        assert_eq!(
            outcomes[3],
            Outcome::Accepted {
                seq: Seq(0),
                count: 2
            }
        );
        assert_eq!(outcomes[4], Outcome::Refused(view(Some(1), 2, 0)), "fenced");
        assert_eq!(outcomes[5], Outcome::Refused(view(Some(1), 2, 0)), "empty");
    }

    #[test]
    fn a_retry_is_a_duplicate_only_when_identical() {
        let outcomes = fold(&[
            claim(1, None),
            write(1, 0, b"ab"),
            write(1, 0, b"ab"),
            write(1, 0, b"ax"),
            write(1, 1, b"b"),
            claim(2, Some(1)),
            write(1, 0, b"ab"),
        ]);
        let duplicate = Outcome::Duplicate {
            seq: Seq(0),
            count: 2,
        };
        assert_eq!(outcomes[2], duplicate);
        assert_eq!(outcomes[3], Outcome::Refused(view(Some(1), 2, 0)));
        assert_eq!(
            outcomes[4],
            Outcome::Refused(view(Some(1), 2, 0)),
            "mid-batch"
        );
        assert_eq!(outcomes[6], duplicate, "the log answers, not the fence");
    }

    #[test]
    fn set_leader_is_a_compare_and_set() {
        let outcomes = fold(&[
            claim(1, Some(9)),
            claim(1, None),
            claim(1, Some(1)),
            claim(0, Some(1)),
            claim(2, Some(1)),
            claim(1, Some(2)),
        ]);
        assert_eq!(outcomes[0], Outcome::LeaderRefused(view(None, 0, 0)));
        assert_eq!(outcomes[1], Outcome::Leader(view(Some(1), 0, 0)));
        assert_eq!(outcomes[2], Outcome::LeaderRefused(view(Some(1), 0, 0)));
        assert_eq!(outcomes[3], Outcome::LeaderRefused(view(Some(1), 0, 0)));
        assert_eq!(outcomes[4], Outcome::Leader(view(Some(2), 0, 0)));
        assert_eq!(
            outcomes[5],
            Outcome::Leader(view(Some(1), 0, 0)),
            "reinstated"
        );
    }

    #[test]
    fn truncation_is_fenced_clamped_and_monotone() {
        let outcomes = fold(&[
            claim(1, None),
            write(1, 0, b"abc"),
            truncate(2, 1),
            truncate(1, 9),
            truncate(1, 1),
            write(1, 1, b"b"),
            write(0, 3, b"d"),
            truncate(0, 3),
        ]);
        assert_eq!(outcomes[2], Outcome::TruncateRefused(view(Some(1), 3, 0)));
        assert_eq!(
            outcomes[3],
            Outcome::Trimmed(view(Some(1), 3, 3)),
            "clamped"
        );
        assert_eq!(
            outcomes[4],
            Outcome::Trimmed(view(Some(1), 3, 3)),
            "never lowered"
        );
        assert_eq!(outcomes[5], Outcome::Truncated(view(Some(1), 3, 3)));
        assert_eq!(outcomes[6], Outcome::WrongMode(view(Some(1), 3, 3)));
        assert_eq!(outcomes[7], Outcome::WrongMode(view(Some(1), 3, 3)));
    }

    #[test]
    fn a_truncate_stops_at_the_end_its_caller_saw() {
        let outcomes = fold(&[
            claim(1, None),
            write(1, 0, b"abc"),
            truncate_seen(1, 3, 1),
            write(1, 3, b"de"),
            truncate_seen(1, u64::MAX, 1),
        ]);
        assert_eq!(outcomes[2], Outcome::Trimmed(view(Some(1), 3, 1)));
        assert_eq!(
            outcomes[4],
            Outcome::Trimmed(view(Some(1), 5, 1)),
            "a copy after more writes trims no more"
        );
    }

    /// The outcomes of `log` on a multi-writer journal.
    fn fold_multi(log: &[Command]) -> Vec<Outcome> {
        let mut spec = JournalSpec::new(WriterMode::Multi);
        let last = Slot(log.len() as u64 - 1);
        spec.judge(last, |s| log.get(usize::try_from(s.0).ok()?));
        spec.folded.into_iter().flat_map(|(_, o)| o).collect()
    }

    #[test]
    fn a_multi_writer_write_takes_the_next_position_whatever_it_names() {
        let outcomes = fold_multi(&[
            write(0, 7, b"a"),
            write(0, 0, b"bc"),
            write(0, 1, b""),
            write(1, 3, b"d"),
            claim(1, None),
            truncate(1, 1),
        ]);
        assert_eq!(
            outcomes[0],
            Outcome::Accepted {
                seq: Seq(0),
                count: 1
            }
        );
        assert_eq!(
            outcomes[1],
            Outcome::Accepted {
                seq: Seq(1),
                count: 2
            }
        );
        assert_eq!(outcomes[2], Outcome::Refused(view(None, 3, 0)), "empty");
        assert_eq!(outcomes[3], Outcome::WrongMode(view(None, 3, 0)), "a uuid");
        assert_eq!(outcomes[4], Outcome::WrongMode(view(None, 3, 0)), "a claim");
        assert_eq!(outcomes[5], Outcome::WrongMode(view(None, 3, 0)), "fenced");
    }

    #[test]
    fn anyone_truncates_a_multi_writer_journal_up_to_what_it_saw() {
        let outcomes = fold_multi(&[
            write(0, 0, b"abc"),
            truncate_seen(0, 3, 1),
            truncate_seen(0, 9, 9),
            truncate_seen(0, 1, 1),
        ]);
        assert_eq!(outcomes[1], Outcome::Trimmed(view(None, 3, 1)));
        assert_eq!(outcomes[2], Outcome::Trimmed(view(None, 3, 3)), "clamped");
        assert_eq!(outcomes[3], Outcome::Trimmed(view(None, 3, 3)), "monotone");
    }

    #[test]
    fn a_copy_under_its_own_id_runs_once_and_under_a_new_id_is_red() {
        let write = |id, bytes: &[u8]| request(1, id, Op::Write(entry(0, 0, bytes)));
        let outcomes = fold_multi(&[
            Command::Batch(vec![write(1, b"a")]),
            Command::Batch(vec![write(1, b"a")]),
        ]);
        assert_eq!(
            outcomes[1],
            Outcome::Repeat(Box::new(Outcome::Accepted {
                seq: Seq(0),
                count: 1
            }))
        );
        let log = [
            Command::Batch(vec![write(1, b"a")]),
            Command::Batch(vec![write(2, b"a")]),
        ];
        let error = std::panic::catch_unwind(|| fold_multi(&log)).expect_err("a write twice");
        let message = error.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(message.contains(ONCE_IN_JOURNAL), "{message}");
    }

    #[test]
    fn a_hole_below_an_applied_slot_is_red() {
        let log = [claim(1, None)];
        let error = std::panic::catch_unwind(|| {
            let mut spec = JournalSpec::default();
            spec.judge(Slot(2), |s| log.get(usize::try_from(s.0).ok()?));
        })
        .expect_err("a hole is red");
        let message = error.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(message.contains(JOURNAL_FOLD), "{message}");
    }
}
