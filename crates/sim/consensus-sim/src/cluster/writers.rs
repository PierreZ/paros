//! Many writers of one journal: clients that write and truncate at once,
//! each with one request in flight (the paper's closed-loop client,
//! `journal/command.rs` `Request`), as `301b57d:specs/tla/many-writers/`
//! models them.
//!
//! While nobody leads the journal, a write names no uuid and no position the
//! journal reads, so the log does not deduplicate it: only the client table
//! makes a request that lands twice run once. A writer sends its request
//! again, with the same id, to any leader: at its own move, and at its
//! timeout on the clock, until a reply names the request. So a request may
//! be chosen at two slots, at two leaders, and the table answers the copy.
//!
//! A writer may claim the journal (`SetLeader(uuid, None)`), or take it over
//! from the writer that leads. It then writes and truncates alone under its
//! uuid, and releases the journal (`SetLeader(None, uuid)`). The others do
//! not know it: their calls under no leader are refused, and each refusal
//! names the leader. Any writer may release the journal of another one, so
//! no claim shuts the others out for good. After a release, the writer that
//! led may send its last accepted write again under a new id: the log
//! answers it.
//!
//! The network may keep a copy: one of a request that has its answer reaches,
//! late, a leader that the request went to. The table answers it again, or
//! drops it when the writer's later request ran. A late copy of a claim may
//! land after the release, when its `old` is in force again.
//!
//! The writers also send wrong calls, as adversarial input: a write under a
//! uuid that does not lead, and an empty write. The journal refuses each one,
//! and the writer gets its reply.

use std::collections::{BTreeMap, BTreeSet};

use moonpool_walk::{Cx, sometimes};
use paros_consensus::contract::Reply;
use paros_consensus::journal::{
    ClientAddress, ClientId, Control, Entry, JournalView, LeaderUuid, Op, Outcome, Request,
    RequestId, Seq,
};
use paros_consensus::{NodeId, Slot, Value};

use super::{Cluster, Mutant, reach};

/// How many writers write the journal.
pub(super) const WRITERS: u64 = 3;
/// The first writer's client id: above the clients of a walk with one writer.
const FIRST_WRITER: u64 = 10;
/// A writer sends its request again after this many ticks with no reply.
/// Any value of one tick or more is safe: a re-send keeps its id, and the
/// client table runs the request once. It sits inside the range of an
/// election timeout (`TIMEOUT_MIN` to `TIMEOUT_MIN + TIMEOUT_SPREAD`, 3 to
/// 8 ticks), so a request that a leader change lost goes to the next leader
/// within about one election, and a request still in its round is often
/// sent again too: a copy at a second slot, which the table answers.
const TIMEOUT_TICKS: u64 = 6;
const _: () = assert!(
    TIMEOUT_TICKS >= super::TIMEOUT_MIN
        && TIMEOUT_TICKS < super::TIMEOUT_MIN + super::TIMEOUT_SPREAD,
    "a writer's timeout sits inside the range of an election timeout"
);

/// How many answered requests of a writer the network may still hold a copy
/// of.
const LATE_WINDOW: usize = 4;

/// Oracle: every one of many writers gets an answer for each
/// request once the faults stop. A request that the client table drops as
/// stale gets no reply, so a writer with two requests in flight may wait
/// for good (`301b57d:specs/tla/many-writers/`, control `live_pipeline`).
pub const WRITER_ANSWERED: &str = "every one of many writers gets every answer";

/// One writer: a client of the journal.
#[derive(Debug)]
struct Writer {
    client: ClientId,
    /// The id of its last request.
    last_id: u64,
    /// How many operations it started: each write carries its own number.
    ops: u64,
    /// The requests it waits on, oldest first: one, but two with
    /// [`Mutant::Pipeline`].
    pending: Vec<Pending>,
    /// Its last answered requests, oldest first, each with the leaders it
    /// went to: a copy may still be on its way there.
    answered: Vec<(Request, Vec<NodeId>)>,
    /// The last claim that it won, with the leaders it went to.
    won: Option<(Request, Vec<NodeId>)>,
    /// The end of the journal its replies named.
    heard: Seq,
    /// The leader its last reply named.
    leader: Option<LeaderUuid>,
    /// The last uuid it claimed the journal under.
    uuid: Option<LeaderUuid>,
    /// Its last accepted write under a uuid.
    fenced: Option<Entry>,
}

/// A request a writer waits on.
#[derive(Debug)]
struct Pending {
    request: Request,
    /// The leaders it went to.
    sent_to: Vec<NodeId>,
    /// The ticks since it was last sent.
    age: u64,
    /// It was sent more than once.
    resent: bool,
}

/// The writers of the walk, and what they learned of the journal.
#[derive(Debug)]
pub(super) struct Writers {
    all: Vec<Writer>,
    /// The writer of each accepted position, as the parties apply them.
    owners: BTreeMap<u64, ClientId>,
    /// The lowest slot that a party applied a release at.
    released: Option<Slot>,
    /// Each uuid that led.
    led: BTreeSet<LeaderUuid>,
}

impl Default for Writers {
    fn default() -> Self {
        Self {
            all: (0..WRITERS)
                .map(|i| Writer {
                    client: ClientId(FIRST_WRITER + i),
                    last_id: 0,
                    ops: 0,
                    pending: Vec::new(),
                    answered: Vec::new(),
                    won: None,
                    heard: Seq(0),
                    leader: None,
                    uuid: None,
                    fenced: None,
                })
                .collect(),
            owners: BTreeMap::new(),
            released: None,
            led: BTreeSet::new(),
        }
    }
}

impl Writer {
    fn request(&mut self, op: Op) -> Request {
        self.last_id += 1;
        Request {
            client: self.client,
            id: RequestId(self.last_id),
            reply_to: ClientAddress::default(),
            op,
        }
    }

    /// A new operation: most often a write under the leader the writer
    /// believes in force, of one or two records whose bytes name the writer
    /// and the operation, so a record that lands twice is seen.
    fn next_op(&mut self, cx: &mut Cx<'_, Cluster>) -> Op {
        self.ops += 1;
        let leads = self.leader.is_some() && self.leader == self.uuid;
        // The leader its calls name: itself, or no one.
        let under = self.uuid.filter(|_| leads).unwrap_or(LeaderUuid::UNSET);
        // Just after its release, the writer often asks for the fate of its last
        // write: the write of another one soon hides the answer of the log.
        if self.leader.is_none()
            && let Some(fenced) = &self.fenced
            && cx.rng().chance(1, 3)
        {
            return Op::Write(fenced.clone());
        }
        match cx.rng().below(20) {
            0..=2 => {
                // A truncate up to what the writer saw: another writer's
                // records may lie below it.
                let up_to = cx.rng().below(self.heard.0 + 2);
                Op::Control(Control::Truncate {
                    leader: under,
                    up_to: Seq(up_to),
                    seen: self.heard,
                })
            }
            // The last uuid that it led under, or one that never led.
            3 if !leads => self.write(self.uuid.unwrap_or(LeaderUuid(u128::MAX)), 1),
            4 | 11 if !leads => self.claim(),
            5 => self.write(under, 0),
            // The writer that leads releases the journal; another writer
            // releases it for a holder that may never come back.
            6..=8 if self.leader.is_some() => Op::Control(Control::SetLeader {
                new: None,
                old: self.leader,
            }),
            // The writer that led asks for the fate of its last write.
            9 | 10 | 12..=14 if !leads && self.fenced.is_some() => {
                Op::Write(self.fenced.clone().expect("a write it holds"))
            }
            n => self.write(under, if n % 4 == 0 { 2 } else { 1 }),
        }
    }

    /// A claim under a uuid that no claim of the walk drew before: the
    /// uuids of the client that claims in every walk stay below `1 << 64`.
    fn claim(&mut self) -> Op {
        let uuid = LeaderUuid((u128::from(self.client.0) << 64) | u128::from(self.ops));
        self.uuid = Some(uuid);
        Op::Control(Control::SetLeader {
            new: Some(uuid),
            old: self.leader,
        })
    }

    /// A write of `count` new records under `leader`, at the end the writer
    /// last heard.
    fn write(&self, leader: LeaderUuid, count: u64) -> Op {
        Op::Write(Entry {
            leader,
            seq: self.heard,
            records: (0..count).map(|i| self.record(i)).collect(),
        })
    }

    /// The writer learns from the `outcome` of its request `op`.
    fn learn(&mut self, op: &Op, outcome: &Outcome) {
        let outcome = match outcome {
            Outcome::Repeat(first_run) => first_run,
            outcome => outcome,
        };
        let end = match outcome {
            Outcome::Accepted { seq, count } => {
                if let Op::Write(entry) = op
                    && entry.leader != LeaderUuid::UNSET
                {
                    self.fenced = Some(entry.clone());
                }
                Seq(seq.0 + count)
            }
            Outcome::Refused(view)
            | Outcome::Truncated(view)
            | Outcome::Trimmed(view)
            | Outcome::TruncateRefused(view)
            | Outcome::Leader(view)
            | Outcome::LeaderRefused(view) => {
                self.leader = view.leader;
                view.next_seq
            }
            Outcome::Duplicate { .. } | Outcome::Repeat(_) | Outcome::Stale => self.heard,
        };
        self.heard = self.heard.max(end);
    }

    /// The late copy of `request` as the network delivers it, under a new id
    /// when `mutant` renames it.
    fn copy(&mut self, request: Request, mutant: Option<Mutant>) -> Request {
        if renames(mutant, &request.op) {
            self.request(request.op)
        } else {
            request
        }
    }

    /// The last claim that it won, when that claim went to `leader` and
    /// would win again once `lead` is in force: its `old` is `lead`.
    fn old_claim(&self, leader: NodeId, lead: Option<LeaderUuid>) -> Option<&Request> {
        let (claim, sent_to) = self.won.as_ref()?;
        let revives = matches!(
            claim.op,
            Op::Control(Control::SetLeader { old, .. }) if old == lead
        );
        (revives && sent_to.contains(&leader)).then_some(claim)
    }

    /// A late copy of one of its answered requests, at a `leader` that the
    /// request went to. The network holds an [`Self::old_claim`] more often
    /// than another request: only a claim may win again after a release.
    fn late_copy(&self, leader: NodeId, cx: &mut Cx<'_, Cluster>) -> Option<Request> {
        if let Some(claim) = self.old_claim(leader, self.leader)
            && cx.rng().chance(1, 3)
        {
            return Some(claim.clone());
        }
        if !cx.rng().chance(1, 8) {
            return None;
        }
        let copies: Vec<&Request> = self
            .answered
            .iter()
            .filter(|(_, sent_to)| sent_to.contains(&leader))
            .map(|(request, _)| request)
            .collect();
        cx.rng().pick(&copies).map(|copy| (*copy).clone())
    }

    /// Record `i` of the writer's current operation: its bytes name the
    /// writer, the operation and `i`.
    fn record(&self, i: u64) -> Value {
        let mut bytes = self.client.0.to_le_bytes().to_vec();
        bytes.extend_from_slice(&self.ops.to_le_bytes());
        bytes.extend_from_slice(&i.to_le_bytes());
        Value::from(bytes)
    }
}

/// Whether a writer with the bug `mutant` sends `op` again under a new
/// request id.
fn renames(mutant: Option<Mutant>, op: &Op) -> bool {
    match mutant {
        Some(Mutant::ResendNewId) => matches!(op, Op::Write(_)),
        Some(Mutant::ReclaimNewId) => matches!(op, Op::Control(Control::SetLeader { .. })),
        _ => false,
    }
}

impl Writers {
    /// The requests of one write move, for a leader: a few writers each
    /// send their pending request again, or start a new one when they wait
    /// on none, or the network delivers a late copy of an answered one.
    /// `leader` is where the batch goes; `mutant` is the bug of a
    /// control run.
    pub(super) fn batch(
        &mut self,
        leader: NodeId,
        mutant: Option<Mutant>,
        cx: &mut Cx<'_, Cluster>,
    ) -> Vec<Request> {
        let picks = 1 + cx.rng().below(WRITERS);
        let mut batch = Vec::new();
        for _ in 0..picks {
            let index = usize::try_from(cx.rng().below(WRITERS)).expect("a few writers");
            let writer = &mut self.all[index];
            if batch.iter().any(|r: &Request| r.client == writer.client) {
                continue;
            }
            if let Some(copy) = writer.late_copy(leader, cx) {
                batch.push(writer.copy(copy, mutant));
                continue;
            }
            let pipelines = mutant == Some(Mutant::Pipeline) && writer.pending.len() < 2;
            if writer.pending.is_empty() || (pipelines && cx.rng().chance(1, 2)) {
                let op = writer.next_op(cx);
                let request = writer.request(op);
                writer.pending.push(Pending {
                    request: request.clone(),
                    sent_to: vec![leader],
                    age: 0,
                    resent: false,
                });
                // Just behind the release, the network delivers once more a
                // claim that this writer won and that would win again there.
                let releases = matches!(
                    request.op,
                    Op::Control(Control::SetLeader { new: None, .. })
                );
                batch.push(request);
                if releases
                    && let Some(claim) = writer.old_claim(leader, None).cloned()
                    && cx.rng().chance(1, 2)
                {
                    batch.push(writer.copy(claim, mutant));
                }
            } else if let Some(request) = Self::again(writer, leader, mutant) {
                batch.push(request);
            }
        }
        batch
    }

    /// The copy of `writer`'s oldest pending request that a re-send to
    /// `leader` carries: the same request, or the same operation under a
    /// new id when `mutant` renames it.
    fn again(writer: &mut Writer, leader: NodeId, mutant: Option<Mutant>) -> Option<Request> {
        let renamed = writer
            .pending
            .first()
            .map(|p| p.request.op.clone())
            .filter(|op| renames(mutant, op))
            .map(|op| writer.request(op));
        let pending = writer.pending.first_mut()?;
        if let Some(request) = renamed {
            pending.request = request;
        }
        sometimes!(true, reach::RESENT);
        sometimes!(
            !pending.sent_to.contains(&leader),
            reach::MULTI_RESENT_ELSEWHERE
        );
        pending.sent_to.push(leader);
        pending.age = 0;
        pending.resent = true;
        Some(pending.request.clone())
    }

    /// One tick of the writers' clocks: the requests whose timeout ran out
    /// with no reply, sent again to `leader`.
    pub(super) fn tick(&mut self, leader: NodeId, mutant: Option<Mutant>) -> Vec<Request> {
        let mut batch = Vec::new();
        for writer in &mut self.all {
            let Some(pending) = writer.pending.first_mut() else {
                continue;
            };
            pending.age += 1;
            if pending.age >= TIMEOUT_TICKS
                && let Some(request) = Self::again(writer, leader, mutant)
            {
                batch.push(request);
            }
        }
        batch
    }

    /// A party sent `reply`: the writer that waits on its request takes it.
    pub(super) fn replied(&mut self, reply: &Reply) {
        let Some(writer) = self.all.iter_mut().find(|w| w.client == reply.client) else {
            return;
        };
        let Some(at) = writer.pending.iter().position(|p| p.request.id == reply.id) else {
            return;
        };
        let pending = writer.pending.remove(at);
        sometimes!(pending.resent, reach::MULTI_ANSWERED_AFTER_RESEND);
        writer.learn(&pending.request.op, &reply.outcome);
        let outcome = match &reply.outcome {
            Outcome::Repeat(first_run) => first_run,
            outcome => outcome,
        };
        if matches!(outcome, Outcome::Leader(view) if view.leader.is_some()) {
            writer.won = Some((pending.request.clone(), pending.sent_to.clone()));
        }
        if writer.answered.len() == LATE_WINDOW {
            writer.answered.remove(0);
        }
        writer.answered.push((pending.request, pending.sent_to));
    }

    /// A party applied `request` at `slot` with `outcome`, over the journal
    /// as it stood just `before` it: the reach of the rules of many writers.
    pub(super) fn applied(
        &mut self,
        slot: Slot,
        request: &Request,
        outcome: &Outcome,
        before: &JournalView,
    ) {
        match (&request.op, outcome) {
            (Op::Write(_), Outcome::Accepted { seq, count }) => {
                for position in seq.0..seq.0 + count {
                    self.owners.insert(position, request.client);
                }
            }
            (Op::Write(entry), Outcome::Repeat(first_run)) => {
                sometimes!(
                    !entry.records.is_empty() && matches!(**first_run, Outcome::Accepted { .. }),
                    reach::MULTI_COPY_ANSWERED
                );
            }
            (Op::Control(Control::Truncate { .. }), Outcome::Trimmed(after)) => {
                sometimes!(
                    self.owners
                        .range(before.first_seq.0..after.first_seq.0)
                        .any(|(_, owner)| *owner != request.client),
                    reach::MULTI_CUT_OTHER
                );
            }
            (Op::Write(entry), Outcome::Refused(_)) => {
                sometimes!(
                    entry.leader == LeaderUuid::UNSET
                        && !entry.records.is_empty()
                        && before.leader.is_some(),
                    reach::MULTI_SHUT_OUT
                );
                sometimes!(
                    before.leader.is_none()
                        && entry.seq == before.next_seq
                        && !entry.records.is_empty()
                        && self.led.contains(&entry.leader),
                    reach::MULTI_LATE_WRITE_REFUSED
                );
            }
            (Op::Write(_), Outcome::Duplicate { .. }) => {
                sometimes!(before.leader.is_none(), reach::MULTI_FOUND_AFTER_RELEASE);
            }
            (Op::Control(Control::SetLeader { new: None, .. }), Outcome::Leader(_)) => {
                sometimes!(true, reach::MULTI_RELEASED);
                self.released = Some(self.released.map_or(slot, |s| s.min(slot)));
            }
            (
                Op::Control(Control::SetLeader {
                    new: Some(uuid),
                    old,
                }),
                Outcome::Leader(_),
            ) => {
                self.led.insert(*uuid);
                sometimes!(
                    old.is_none() && self.released.is_some_and(|released| slot > released),
                    reach::MULTI_CLAIMED_AGAIN
                );
            }
            (
                Op::Control(Control::SetLeader {
                    new: Some(uuid),
                    old,
                }),
                Outcome::Repeat(_) | Outcome::Stale,
            ) => {
                sometimes!(
                    self.led.contains(uuid) && before.leader == *old,
                    reach::MULTI_OLD_CLAIM_STOPPED
                );
            }
            _ => {}
        }
    }

    /// [`WRITER_ANSWERED`] at the end of a walk: no writer waits.
    ///
    /// # Errors
    ///
    /// The first writer that still waits, and on what.
    pub(super) fn idle(&self) -> Result<(), String> {
        for writer in &self.all {
            if let Some(pending) = writer.pending.first() {
                return Err(format!(
                    "{WRITER_ANSWERED}: writer {} waits on request {} ({:?})",
                    writer.client.0, pending.request.id.0, pending.request.op
                ));
            }
        }
        Ok(())
    }
}
