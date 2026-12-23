//! The safety ledger: what the disks hold and what the parties say,
//! folded into the facts the oracles judge.
//!
//! The ledger is fed by the driver of the walk, at the two seams a real
//! driver crosses: a write reaches a disk, and a message leaves a party.
//! It never asks the core whether a slot is chosen. A slot is chosen when
//! the durable votes of one ballot form a Phase-2 quorum
//! ([`Phase2Rule`]), whoever announces it.
//!
//! The oracles, each with the message a failure prints:
//!
//! 1. **One value per slot** ([`ONE_VALUE`]): two durable quorums never
//!    choose two values for one slot.
//! 2. **A `Commit` is a decision** ([`COMMIT_BACKED`]): every `Commit`
//!    that a node or a proxy sends is backed by a durable Phase-2 quorum at
//!    its ballot, for its value.
//! 3. **Persist before send** ([`PERSIST_BEFORE_SEND`]): a `Promise` or an
//!    `Accepted` leaves a node only when the promise and the vote it
//!    reports are on that node's disk; a `Promise` reports no record that
//!    the node never durably accepted.
//! 4. **What is learned was chosen** ([`LEARNED_CHOSEN`]): a value that a
//!    party learned or applied is the value a durable quorum chose.
//! 5. **The journal rules** ([`JOURNAL_FOLD`]): every party that applies
//!    a slot gets the outcome that the journal contract gives the chosen
//!    log at that slot ([`JournalSpec`]), so every party gets the same one.
//! 6. **The durable chosen prefix never shrinks** ([`PREFIX_SHRINKS`]):
//!    while a node runs, its disk's chosen index never moves back, and a
//!    crash keeps every chosen index an fsync covered. A crash may lose a
//!    chosen index that no fsync covered: `SetChosenIndex` alone is a
//!    relaxed write (`MustSync::Relaxed`), and the node learns the slots
//!    again. The driver also checks that a party never boots below its
//!    disk.
//! 7. **One proposal per ballot and slot** ([`ONE_PROPOSAL`]): every
//!    `Accept` that a node or a proxy sends at `(slot, ballot)` carries the
//!    same command. Paxos safety at Phase 2 rests on one proposer per
//!    ballot; the acceptors' own check (an accept at or below a recorded
//!    ballot carries the recorded command) is a second line that a vote on
//!    a fresh acceptor does not have.
//! 8. **A reply gives the outcome the request ran to** ([`REPLY_RAN`]):
//!    every reply answers a request of a chosen slot with the outcome the
//!    journal rules gave that request when it ran; a copy of it gets that
//!    same outcome.
//! 9. **An acceptor floor rests on `f + 1` learners** ([`FLOOR_HELD`]):
//!    when a disk drops its votes below a slot, at least `f + 1` learners
//!    (nodes or replicas) reported a durable watermark at or above it (D7
//!    of `docs/design/paper-departures.md`). Below the floor their logs are
//!    the only copies of a slot. A node that retires is gone for good, so its
//!    report counts no more: each floor in place, and each later one, rests
//!    on `f + 1` learners that stay.
//! 10. **A collected configuration is not the last copy** ([`GC_HELD`]):
//!     when a leader's GC floor is effective, its old configurations may go
//!     for good, so `f + 1` learners of its own configuration reported a
//!     durable watermark above the election fence (MMP §3.5, scenario 3).

use std::collections::{BTreeMap, BTreeSet};

use paros_consensus::contract::Reply;
use paros_consensus::journal::{
    ClientId, Command, JournalState, JournalView, Outcome, WriterMode, command_fingerprint,
};
use paros_consensus::{Ballot, NodeId, Slot};

pub use super::journal::JOURNAL_FOLD;
use super::journal::JournalSpec;
use super::quorum::Phase2Rule;

/// Oracle 1.
pub const ONE_VALUE: &str = "at most one value is chosen per slot";
/// Oracle 2.
pub const COMMIT_BACKED: &str = "a Commit is backed by a durable Phase-2 quorum";
/// Oracle 3.
pub const PERSIST_BEFORE_SEND: &str = "a vote leaves a node only once its disk holds it";
/// Oracle 4.
pub const LEARNED_CHOSEN: &str = "a learned value is the chosen value";
/// Oracle 6.
pub const PREFIX_SHRINKS: &str = "the durable chosen prefix never shrinks";
/// Oracle 7.
pub const ONE_PROPOSAL: &str = "a ballot proposes one command per slot";
/// Oracle 8.
pub const REPLY_RAN: &str = "a reply gives a request the outcome it got when it ran";
/// Oracle 9.
pub const FLOOR_HELD: &str = "f + 1 learners hold every slot below an acceptor floor";
/// Oracle 10.
pub const GC_HELD: &str = "f + 1 learners in force hold what a collected configuration chose";

/// The durable facts of one run.
#[derive(Debug)]
pub struct Ledger {
    /// The rule of a ballot that no reconfiguration bound.
    rule: Phase2Rule,
    /// The rule of each ballot a matchmaker registered (`C_b`).
    bound: BTreeMap<Ballot, Phase2Rule>,
    /// Every durable vote ever cast: `(slot, ballot, fingerprint) -> voters`.
    /// Never pruned: a later ballot overwrites a record on disk, but the
    /// vote it once cast is what a decision rested on.
    votes: BTreeMap<(Slot, Ballot, u64), BTreeSet<NodeId>>,
    /// The command of each fingerprint a vote named.
    commands: BTreeMap<u64, Command>,
    /// Per slot, the one value a durable quorum chose, and the ballot.
    chosen: BTreeMap<Slot, (Ballot, u64)>,
    /// Per node, the highest promise its disk ever held.
    promises: BTreeMap<NodeId, Ballot>,
    /// Per disk (by name), the highest chosen index it held since its
    /// node last crashed.
    chosen_index: BTreeMap<String, Slot>,
    /// Per disk (by name), the highest chosen index an fsync covered.
    durable: BTreeMap<String, Slot>,
    /// The journal contract, folded over the chosen log.
    journal: JournalSpec,
    /// Per `(slot, ballot)`, the fingerprint of the command its first
    /// `Accept` carried, and the party that sent it. Never pruned.
    proposals: BTreeMap<(Slot, Ballot), (u64, String)>,
    /// Per learner (by name), the highest watermark it reported durable. A
    /// retired node has none.
    reported: BTreeMap<String, Slot>,
    /// Per disk (by name), its acceptor floor. A retired node has none.
    floors: BTreeMap<String, Slot>,
    /// The nodes (by name) that retired.
    retired: BTreeSet<String>,
}

impl Ledger {
    /// An empty ledger over one static configuration, for a journal of
    /// writer mode `mode`.
    #[must_use]
    pub fn new(rule: Phase2Rule, mode: WriterMode) -> Self {
        Self {
            rule,
            bound: BTreeMap::new(),
            votes: BTreeMap::new(),
            commands: BTreeMap::new(),
            chosen: BTreeMap::new(),
            promises: BTreeMap::new(),
            chosen_index: BTreeMap::new(),
            durable: BTreeMap::new(),
            journal: JournalSpec::new(mode),
            proposals: BTreeMap::new(),
            reported: BTreeMap::new(),
            floors: BTreeMap::new(),
            retired: BTreeSet::new(),
        }
    }

    /// The rule a vote at `ballot` is judged with: the configuration a
    /// matchmaker registered for it, or the static one.
    #[must_use]
    pub fn rule(&self, ballot: Ballot) -> &Phase2Rule {
        self.bound.get(&ballot).unwrap_or(&self.rule)
    }

    /// A matchmaker registered `rule` for `ballot`: a configuration is
    /// bound to its ballot and never edited (Matchmaker Paxos §4).
    ///
    /// # Panics
    ///
    /// If `ballot` was bound to another configuration before.
    pub fn bind(&mut self, ballot: Ballot, rule: &Phase2Rule) {
        let known = self.bound.entry(ballot).or_insert_with(|| rule.clone());
        assert!(
            known == rule,
            "a ballot is bound to one configuration: {ballot:?} named {known:?} and {rule:?}"
        );
    }

    /// The slots a durable quorum chose, with their ballot and
    /// fingerprint.
    #[must_use]
    pub fn chosen(&self) -> &BTreeMap<Slot, (Ballot, u64)> {
        &self.chosen
    }

    /// The highest chosen slot, if any.
    #[must_use]
    pub fn highest_chosen(&self) -> Option<Slot> {
        self.chosen.keys().next_back().copied()
    }

    /// `node`'s disk now holds `promise`.
    pub fn promised(&mut self, node: NodeId, promise: Ballot) {
        let known = self.promises.entry(node).or_insert(promise);
        *known = (*known).max(promise);
    }

    /// `node`'s disk now holds a vote for `command` at `(slot, ballot)`.
    /// Oracle 1 is judged here: a vote can complete a quorum.
    ///
    /// # Panics
    ///
    /// If the vote completes a quorum for a second value of `slot`.
    pub fn voted(&mut self, node: NodeId, slot: Slot, ballot: Ballot, command: &Command) {
        let print = command_fingerprint(command);
        self.commands
            .entry(print)
            .or_insert_with(|| command.clone());
        let voters = self.votes.entry((slot, ballot, print)).or_default();
        voters.insert(node);
        let rule = self.bound.get(&ballot).unwrap_or(&self.rule);
        if rule.chooses(voters) {
            let known = *self.chosen.entry(slot).or_insert((ballot, print));
            assert!(
                known.1 == print,
                "{ONE_VALUE}: slot {} chosen as {:#x} at {:?} and as {print:#x} at {ballot:?}",
                slot.0,
                known.1,
                known.0,
            );
        }
    }

    /// Whether the durable votes of `(slot, ballot)` for `command` form a
    /// quorum.
    #[must_use]
    pub fn backed(&self, slot: Slot, ballot: Ballot, command: &Command) -> bool {
        self.votes
            .get(&(slot, ballot, command_fingerprint(command)))
            .is_some_and(|voters| self.rule(ballot).chooses(voters))
    }

    /// Oracle 2: `who` sends a `Commit` of `command` at `(slot, ballot)`.
    ///
    /// # Panics
    ///
    /// If no durable quorum backs it.
    pub fn commit_sent(&self, who: &str, slot: Slot, ballot: Ballot, command: &Command) {
        assert!(
            self.backed(slot, ballot, command),
            "{COMMIT_BACKED}: {who} committed slot {} at {ballot:?} with voters {:?}",
            slot.0,
            self.votes
                .get(&(slot, ballot, command_fingerprint(command)))
        );
    }

    /// Oracle 3 for a `Promise` that `node` sends at `ballot`, reporting
    /// `accepted`.
    ///
    /// # Panics
    ///
    /// If the disk does not hold the promise, or a reported record was
    /// never a durable vote of `node`.
    pub fn promise_sent(
        &self,
        node: NodeId,
        ballot: Ballot,
        accepted: &BTreeMap<Slot, (Ballot, Command)>,
    ) {
        let durable = self.promises.get(&node).copied().unwrap_or_default();
        assert!(
            durable >= ballot,
            "{PERSIST_BEFORE_SEND}: node {} promised {ballot:?} with {durable:?} on disk",
            node.0
        );
        for (slot, (at, command)) in accepted {
            let held = self
                .votes
                .get(&(*slot, *at, command_fingerprint(command)))
                .is_some_and(|voters| voters.contains(&node));
            assert!(
                held,
                "{PERSIST_BEFORE_SEND}: node {} reported slot {} at {at:?}, which its disk never held",
                node.0, slot.0
            );
        }
    }

    /// Oracle 3 for an `Accepted` that `node` sends.
    ///
    /// # Panics
    ///
    /// If the vote is not on `node`'s disk.
    pub fn accepted_sent(&self, node: NodeId, slot: Slot, ballot: Ballot, print: u64) {
        let held = self
            .votes
            .get(&(slot, ballot, print))
            .is_some_and(|voters| voters.contains(&node));
        assert!(
            held,
            "{PERSIST_BEFORE_SEND}: node {} sent Accepted for slot {} at {ballot:?} before its disk held the vote",
            node.0, slot.0
        );
    }

    /// Oracle 7: `who` sends an `Accept` of `command` at `(slot, ballot)`.
    ///
    /// # Panics
    ///
    /// If an earlier `Accept` at `(slot, ballot)` carried another command.
    pub fn proposed(&mut self, who: &str, slot: Slot, ballot: Ballot, command: &Command) {
        let print = command_fingerprint(command);
        let (known, first) = self
            .proposals
            .entry((slot, ballot))
            .or_insert_with(|| (print, who.to_owned()));
        assert!(
            *known == print,
            "{ONE_PROPOSAL}: {first} proposed {known:#x} at slot {} and {ballot:?}, and {who} proposed {print:#x}",
            slot.0,
        );
    }

    /// Oracle 4: `who` holds `command` as chosen at `slot`.
    ///
    /// # Panics
    ///
    /// If no durable quorum chose it.
    pub fn learned(&self, who: &str, slot: Slot, command: &Command) {
        let print = command_fingerprint(command);
        let chosen = self.chosen.get(&slot);
        assert!(
            chosen.is_some_and(|(_, known)| *known == print),
            "{LEARNED_CHOSEN}: {who} holds {print:#x} at slot {}, a durable quorum chose {chosen:?}",
            slot.0
        );
    }

    /// Oracles 4 and 5: `who` applied `command` at `slot` with `outcomes`,
    /// one for each request. Returns the journal's view before the slot, as
    /// the rules fold it.
    ///
    /// # Panics
    ///
    /// If the value was not chosen, or the outcomes are not the ones the
    /// journal rules give the chosen log at `slot`.
    pub fn applied(
        &mut self,
        who: &str,
        slot: Slot,
        command: &Command,
        outcomes: &[Outcome],
    ) -> JournalView {
        self.learned(who, slot, command);
        let (chosen, commands) = (&self.chosen, &self.commands);
        let (before, expected) = self.journal.judge(slot, |s| {
            chosen.get(&s).and_then(|(_, print)| commands.get(print))
        });
        assert!(
            expected == outcomes,
            "{JOURNAL_FOLD}: {who} folded slot {} ({command:?}) to {outcomes:?}, the rules give {expected:?} over {before:?}",
            slot.0,
        );
        *before
    }

    /// Oracle 8: `who` sent `reply`. Its slot was chosen with the request
    /// in it, and the reply carries the outcome the request got when it
    /// ran, as the rules fold the chosen log: a copy of the request gets
    /// that same outcome, never a run of its own.
    ///
    /// # Panics
    ///
    /// If the slot was not chosen with the request, or the request came
    /// stale there (a stale request gets no reply), or it never ran, or
    /// ran to another outcome.
    pub fn replied(&mut self, who: &str, reply: &Reply) {
        let holds = self
            .chosen
            .get(&reply.slot)
            .and_then(|(_, print)| self.commands.get(print))
            .is_some_and(|command| {
                command
                    .requests()
                    .iter()
                    .any(|r| r.client == reply.client && r.id == reply.id)
            });
        assert!(
            holds,
            "{REPLY_RAN}: {who} answered request {:?} of client {:?} from slot {}, which was not chosen with it",
            reply.id, reply.client, reply.slot.0,
        );
        let (chosen, commands) = (&self.chosen, &self.commands);
        let (_, outcomes) = self.journal.judge(reply.slot, |s| {
            chosen.get(&s).and_then(|(_, print)| commands.get(print))
        });
        let requests = chosen
            .get(&reply.slot)
            .and_then(|(_, print)| commands.get(print))
            .map_or(&[][..], Command::requests);
        // A slot may hold copies of one request: one copy that did not come
        // stale is answered.
        let answered = requests
            .iter()
            .zip(outcomes)
            .any(|(r, o)| r.client == reply.client && r.id == reply.id && *o != Outcome::Stale);
        assert!(
            answered,
            "{REPLY_RAN}: {who} answered request {:?} of client {:?} from slot {}, where it came stale",
            reply.id, reply.client, reply.slot.0,
        );
        let ran = self.journal.ran(reply.client, reply.id);
        assert!(
            ran == Some(&reply.outcome),
            "{REPLY_RAN}: {who} answered request {:?} of client {:?} with {:?}, it ran to {ran:?}",
            reply.id,
            reply.client,
            reply.outcome,
        );
    }

    /// Whether the slot of `reply` holds a copy of its request: one that ran
    /// before, in an earlier slot or earlier in the batch.
    ///
    /// # Panics
    ///
    /// As [`JournalSpec::judge`](super::journal::JournalSpec::judge).
    pub fn holds_a_copy(&mut self, reply: &Reply) -> bool {
        let (chosen, commands) = (&self.chosen, &self.commands);
        let command = |s: Slot| chosen.get(&s).and_then(|(_, print)| commands.get(print));
        let (_, outcomes) = self.journal.judge(reply.slot, command);
        command(reply.slot)
            .map_or(&[][..], Command::requests)
            .iter()
            .zip(outcomes)
            .any(|(r, o)| {
                r.client == reply.client && r.id == reply.id && matches!(o, Outcome::Repeat(_))
            })
    }

    /// Oracle 5 at a trim-point jump: `who` wrote `state` as the journal
    /// state before `point`. Its view and its client table are the ones
    /// that the rules give the chosen log below `point`, so a jump never
    /// carries a state that no fold of the slots it skips gives, and a
    /// copy of a request that ran below the point still gets its first
    /// outcome.
    ///
    /// # Panics
    ///
    /// If a slot below `point` was never chosen, or the view or the client
    /// table of `state` is not the one the rules give.
    pub fn jumped(&mut self, who: &str, point: Slot, state: &JournalState) {
        self.paged(who, point, state, None, None);
    }

    /// Oracle 5 on one page of a trim point: `state` carries the clients
    /// from `start` (the first one when `None`) up to `next` (excluded;
    /// the last one when `None`). Its view is the one the rules give the
    /// chosen log below `point`, and its rows are exactly the rows of that
    /// range that the rules give: no row is missing, extra or changed.
    ///
    /// # Panics
    ///
    /// If a slot below `point` was never chosen, or the view or the rows
    /// of `state` are not the ones the rules give.
    pub fn paged(
        &mut self,
        who: &str,
        point: Slot,
        state: &JournalState,
        start: Option<ClientId>,
        next: Option<ClientId>,
    ) {
        let Some(last) = point.0.checked_sub(1) else {
            return;
        };
        let (chosen, commands) = (&self.chosen, &self.commands);
        let lookup = |s| chosen.get(&s).and_then(|(_, print)| commands.get(print));
        let expected = self.journal.view_after(Slot(last), lookup);
        assert!(
            expected == state.view(),
            "{JOURNAL_FOLD}: {who} jumped to slot {} with {:?}, the rules give {expected:?}",
            point.0,
            state.view(),
        );
        let in_page = |client: &ClientId| {
            start.is_none_or(|start| *client >= start) && next.is_none_or(|next| *client < next)
        };
        let table: BTreeMap<_, _> = self
            .journal
            .table_after(Slot(last), lookup)
            .into_iter()
            .filter(|(client, _)| in_page(client))
            .collect();
        let carried: BTreeMap<_, _> = state
            .clients
            .iter()
            .map(|(client, row)| (*client, (row.id, row.outcome.clone())))
            .collect();
        assert!(
            table == carried,
            "{JOURNAL_FOLD}: {who} jumped to slot {} with the client table {carried:?}, the rules give {table:?} from {start:?} to {next:?}",
            point.0,
        );
    }

    /// The disk named `disk` took an fsync while it held `index` as its
    /// chosen index.
    pub fn synced(&mut self, disk: &str, index: Option<Slot>) {
        if let Some(index) = index {
            let known = self.durable.entry(disk.to_owned()).or_insert(index);
            *known = (*known).max(index);
        }
    }

    /// Oracle 6 at a crash: the disk named `disk` holds `index` as its
    /// chosen index after the crash.
    ///
    /// # Panics
    ///
    /// If the crash lost a chosen index an fsync covered.
    pub fn crashed(&mut self, disk: &str, index: Option<Slot>) {
        let durable = self.durable.get(disk).copied();
        assert!(
            index >= durable,
            "{PREFIX_SHRINKS}: a crash moved {disk}'s chosen index to {index:?}, below the {durable:?} an fsync covered"
        );
        match index {
            Some(index) => {
                self.chosen_index.insert(disk.to_owned(), index);
            }
            None => {
                self.chosen_index.remove(disk);
            }
        }
    }

    /// The disk named `disk` is lost, and an empty one takes its place: oracle
    /// 6 judges the new disk from its start.
    pub fn wiped(&mut self, disk: &str) {
        self.chosen_index.remove(disk);
        self.durable.remove(disk);
    }

    /// Oracle 6 while the disk's node runs: the disk named `disk` now holds
    /// `index` as its chosen index.
    ///
    /// # Panics
    ///
    /// If the index moved back.
    pub fn disk_chosen(&mut self, disk: &str, index: Option<Slot>) {
        let Some(index) = index else {
            assert!(
                !self.chosen_index.contains_key(disk),
                "{PREFIX_SHRINKS}: {disk} lost its chosen index {:?}",
                self.chosen_index.get(disk)
            );
            return;
        };
        let known = self.chosen_index.entry(disk.to_owned()).or_insert(index);
        assert!(
            index >= *known,
            "{PREFIX_SHRINKS}: {disk} moved its chosen index from {} back to {}",
            known.0,
            index.0
        );
        *known = index;
    }

    /// The learner `who` wrote a report of `watermark` (`WriteOp::Report`):
    /// its disk holds every slot below it.
    ///
    /// # Panics
    ///
    /// If `who` retired: a retired node writes nothing.
    pub fn reported(&mut self, who: &str, watermark: Slot) {
        assert!(
            !self.retired.contains(who),
            "{who} reports after it retired"
        );
        let known = self.reported.entry(who.to_owned()).or_insert(watermark);
        *known = (*known).max(watermark);
    }

    /// The highest durable watermark that the learner `who` reported.
    #[must_use]
    pub fn report_of(&self, who: &str) -> Option<Slot> {
        self.reported.get(who).copied()
    }

    /// Oracle 9: the disk named `disk` drops its votes below `floor`, in a
    /// deployment built to survive `f` failures. A replica that lost its
    /// store counts at its highest report here;
    /// [`FLOOR_SEATED`](super::seats::FLOOR_SEATED) judges the floor point
    /// against the stores that are left.
    ///
    /// # Panics
    ///
    /// If fewer than `f + 1` learners that did not retire reported `floor`.
    pub fn floor_raised(&mut self, disk: &str, floor: Slot, f: usize) {
        self.floor_held(disk, floor, f);
        self.floors.insert(disk.to_owned(), floor);
    }

    /// Oracle 9 when a node leaves: the node named `who` retired, so its log
    /// is gone. Each acceptor floor in place still rests on `f + 1` learners.
    ///
    /// # Panics
    ///
    /// If fewer than `f + 1` learners that did not retire reported the floor
    /// of a disk that stays.
    pub fn retired(&mut self, who: &str, f: usize) {
        self.retired.insert(who.to_owned());
        self.reported.remove(who);
        self.floors.remove(who);
        for (disk, floor) in &self.floors {
            self.floor_held(disk, *floor, f);
        }
    }

    /// Oracle 10: the GC floor of the leader `who` is effective. On a walk
    /// whose replicas lose stores,
    /// [`Seats::collects`](super::seats::Seats::collects) judges the tier in
    /// its place.
    /// `learners` names the learners of its configuration, and `fence` is
    /// the last slot that an older configuration can have chosen.
    ///
    /// # Panics
    ///
    /// If fewer than `f + 1` of `learners` reported a watermark above
    /// `fence`.
    pub fn collected(&self, who: &str, learners: &[String], fence: Slot, f: usize) {
        let holders: Vec<&String> = learners
            .iter()
            .filter(|name| self.reported.get(*name).is_some_and(|w| *w > fence))
            .collect();
        assert!(
            holders.len() > f,
            "{GC_HELD}: {who} collected the configurations below its ballot, and of its learners {learners:?} only {holders:?} reported past slot {} (f = {f})",
            fence.0
        );
    }

    fn floor_held(&self, disk: &str, floor: Slot, f: usize) {
        let holders: Vec<&String> = self
            .reported
            .iter()
            .filter(|(_, watermark)| **watermark >= floor)
            .map(|(who, _)| who)
            .collect();
        assert!(
            holders.len() > f,
            "{FLOOR_HELD}: {disk} has its acceptor floor at {}, which only {holders:?} reported (f = {f}, retired {:?})",
            floor.0,
            self.retired
        );
    }
}

#[cfg(test)]
mod tests {
    use paros_consensus::Value;
    use paros_consensus::journal::{ClientId, Entry, LeaderUuid, Op, Request, RequestId, Seq};
    use paros_consensus::membership::QuorumSystem;

    use super::*;

    fn ledger() -> Ledger {
        let members: Vec<NodeId> = (0..3).map(NodeId).collect();
        Ledger::new(
            Phase2Rule::new(&members, QuorumSystem::Majority),
            WriterMode::Single,
        )
    }

    fn write(byte: u8) -> Command {
        Command::single(Request {
            client: ClientId(7),
            id: RequestId(u64::from(byte)),
            reply_to: paros_consensus::journal::ClientAddress::default(),
            op: Op::Write(Entry {
                leader: LeaderUuid(1),
                seq: Seq(0),
                records: vec![Value::from(vec![byte])],
            }),
        })
    }

    fn ballot(round: u64, node: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(node),
            step: 0,
        }
    }

    fn panics(f: impl FnOnce()) -> String {
        let error = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
            .expect_err("the oracle fires");
        error.downcast_ref::<String>().cloned().unwrap_or_default()
    }

    #[test]
    fn a_quorum_chooses_and_a_second_value_is_red() {
        let mut ledger = ledger();
        ledger.voted(NodeId(0), Slot(0), ballot(1, 0), &write(1));
        assert!(ledger.chosen().is_empty(), "one vote of three");
        ledger.voted(NodeId(1), Slot(0), ballot(1, 0), &write(1));
        assert_eq!(ledger.highest_chosen(), Some(Slot(0)));
        ledger.voted(NodeId(1), Slot(0), ballot(2, 1), &write(2));
        let message = panics(|| ledger.voted(NodeId(2), Slot(0), ballot(2, 1), &write(2)));
        assert!(message.contains(ONE_VALUE), "{message}");
    }

    #[test]
    fn a_second_command_at_one_ballot_and_slot_is_red() {
        let mut ledger = ledger();
        ledger.proposed("node 1", Slot(6), ballot(10, 5), &write(1));
        // The same command again (a re-send, a proxy's fan-out) is green,
        // and so is another command at another slot or another ballot.
        ledger.proposed("proxy 3", Slot(6), ballot(10, 5), &write(1));
        ledger.proposed("node 1", Slot(7), ballot(10, 5), &write(2));
        ledger.proposed("node 2", Slot(6), ballot(11, 2), &write(2));
        let message = panics(|| ledger.proposed("node 1", Slot(6), ballot(10, 5), &write(2)));
        assert!(message.contains(ONE_PROPOSAL), "{message}");
        assert!(message.contains("node 1 proposed"), "{message}");
    }

    #[test]
    fn the_same_value_at_a_later_ballot_is_green() {
        let mut ledger = ledger();
        for node in [0, 1] {
            ledger.voted(NodeId(node), Slot(0), ballot(1, 0), &write(1));
        }
        for node in [1, 2] {
            ledger.voted(NodeId(node), Slot(0), ballot(2, 1), &write(1));
        }
        assert_eq!(ledger.chosen()[&Slot(0)].0, ballot(1, 0));
    }

    #[test]
    fn a_commit_without_a_quorum_is_red() {
        let mut ledger = ledger();
        ledger.voted(NodeId(0), Slot(0), ballot(1, 0), &write(1));
        let message = panics(|| ledger.commit_sent("node 0", Slot(0), ballot(1, 0), &write(1)));
        assert!(message.contains(COMMIT_BACKED), "{message}");
        ledger.voted(NodeId(2), Slot(0), ballot(1, 0), &write(1));
        ledger.commit_sent("node 0", Slot(0), ballot(1, 0), &write(1));
    }

    #[test]
    fn a_vote_on_the_wire_needs_the_disk() {
        let mut ledger = ledger();
        let message = panics(|| ledger.promise_sent(NodeId(0), ballot(1, 1), &BTreeMap::new()));
        assert!(message.contains(PERSIST_BEFORE_SEND), "{message}");
        ledger.promised(NodeId(0), ballot(1, 1));
        ledger.promise_sent(NodeId(0), ballot(1, 1), &BTreeMap::new());
        let reported = BTreeMap::from([(Slot(3), (ballot(1, 1), write(1)))]);
        let message = panics(|| ledger.promise_sent(NodeId(0), ballot(1, 1), &reported));
        assert!(message.contains(PERSIST_BEFORE_SEND), "{message}");
        let print = command_fingerprint(&write(1));
        let message = panics(|| ledger.accepted_sent(NodeId(0), Slot(3), ballot(1, 1), print));
        assert!(message.contains(PERSIST_BEFORE_SEND), "{message}");
        ledger.voted(NodeId(0), Slot(3), ballot(1, 1), &write(1));
        ledger.accepted_sent(NodeId(0), Slot(3), ballot(1, 1), print);
        ledger.promise_sent(NodeId(0), ballot(1, 1), &reported);
    }

    #[test]
    fn a_learned_value_must_be_chosen_and_fold_by_the_rules() {
        let mut ledger = ledger();
        let message = panics(|| ledger.learned("node 2", Slot(0), &write(1)));
        assert!(message.contains(LEARNED_CHOSEN), "{message}");
        for node in [0, 1] {
            ledger.voted(NodeId(node), Slot(0), ballot(1, 0), &write(1));
        }
        // No leader yet: the write is refused, on every party.
        let refused = [Outcome::Refused(JournalView::default())];
        ledger.applied("node 0", Slot(0), &write(1), &refused);
        ledger.applied("node 1", Slot(0), &write(1), &refused);
        let other = [Outcome::Truncated(JournalView::default())];
        let message = panics(|| {
            ledger.applied("node 2", Slot(0), &write(1), &other);
        });
        assert!(message.contains(JOURNAL_FOLD), "{message}");
    }

    #[test]
    fn a_reply_carries_the_outcome_its_request_ran_to() {
        let mut ledger = ledger();
        for node in [0, 1] {
            ledger.voted(NodeId(node), Slot(0), ballot(1, 0), &write(1));
        }
        let refused = Outcome::Refused(JournalView::default());
        ledger.applied("node 0", Slot(0), &write(1), std::slice::from_ref(&refused));
        let reply = |id, slot, outcome| Reply {
            client: ClientId(7),
            id: RequestId(id),
            reply_to: paros_consensus::journal::ClientAddress::default(),
            slot: Slot(slot),
            outcome,
        };
        ledger.replied("node 0", &reply(1, 0, refused.clone()));
        let other = Outcome::Truncated(JournalView::default());
        let message = panics(|| ledger.replied("node 0", &reply(1, 0, other)));
        assert!(message.contains(REPLY_RAN), "{message}");
        let message = panics(|| ledger.replied("node 0", &reply(2, 0, refused.clone())));
        assert!(message.contains(REPLY_RAN), "{message}");
        let message = panics(|| ledger.replied("node 0", &reply(1, 1, refused)));
        assert!(message.contains(REPLY_RAN), "{message}");
    }

    #[test]
    fn a_crash_may_lose_only_what_no_fsync_covered() {
        let mut ledger = ledger();
        ledger.disk_chosen("node 0", Some(Slot(2)));
        ledger.synced("node 0", Some(Slot(2)));
        ledger.disk_chosen("node 0", Some(Slot(5)));
        ledger.crashed("node 0", Some(Slot(3)));
        ledger.disk_chosen("node 0", Some(Slot(3)));
        let message = panics(|| ledger.crashed("node 0", Some(Slot(1))));
        assert!(message.contains(PREFIX_SHRINKS), "{message}");
        let message = panics(|| ledger.crashed("node 0", None));
        assert!(message.contains(PREFIX_SHRINKS), "{message}");
    }

    #[test]
    fn a_floor_needs_the_reports_of_f_plus_one_learners() {
        let mut ledger = ledger();
        ledger.reported("node 0", Slot(4));
        ledger.reported("node 0", Slot(2));
        let message = panics(|| ledger.floor_raised("node 0", Slot(4), 1));
        assert!(message.contains(FLOOR_HELD), "{message}");
        ledger.reported("node 1", Slot(3));
        ledger.floor_raised("node 2", Slot(3), 1);
        let message = panics(|| ledger.floor_raised("node 2", Slot(4), 1));
        assert!(message.contains(FLOOR_HELD), "{message}");
    }

    #[test]
    fn a_collected_configuration_leaves_f_plus_one_holders() {
        let mut ledger = ledger();
        let new: Vec<String> = [2, 3, 4].map(|id| format!("node {id}")).into();
        for node in ["node 0", "node 1", "node 2"] {
            ledger.reported(node, Slot(4));
        }
        ledger.reported("node 3", Slot(3));
        let message = panics(|| ledger.collected("node 2", &new, Slot(3), 1));
        assert!(message.contains(GC_HELD), "{message}");
        ledger.reported("node 3", Slot(4));
        ledger.collected("node 2", &new, Slot(3), 1);
    }

    #[test]
    fn a_floor_rests_on_learners_that_stay() {
        let mut ledger = ledger();
        for node in ["node 0", "node 1", "node 2"] {
            ledger.reported(node, Slot(4));
        }
        ledger.floor_raised("node 3", Slot(4), 1);
        ledger.retired("node 0", 1);
        // A late beat still carries the point, and two learners hold it.
        ledger.floor_raised("node 4", Slot(4), 1);
        let message = panics(|| ledger.retired("node 1", 1));
        assert!(message.contains(FLOOR_HELD), "{message}");
        let message = panics(|| ledger.floor_raised("node 5", Slot(4), 1));
        assert!(message.contains(FLOOR_HELD), "{message}");
    }

    #[test]
    fn a_disk_never_moves_its_chosen_index_back() {
        let mut ledger = ledger();
        ledger.disk_chosen("node 0", None);
        ledger.disk_chosen("node 0", Some(Slot(4)));
        ledger.disk_chosen("node 0", Some(Slot(4)));
        let message = panics(|| ledger.disk_chosen("node 0", Some(Slot(2))));
        assert!(message.contains(PREFIX_SHRINKS), "{message}");
        let message = panics(|| ledger.disk_chosen("node 0", None));
        assert!(message.contains(PREFIX_SHRINKS), "{message}");
    }
}
