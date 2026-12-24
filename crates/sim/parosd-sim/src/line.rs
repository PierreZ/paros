//! The line between a machine and a journal of its cell.
//!
//! It notes every call for the judges ([`crate::reigns`], [`crate::ledger`]).
//! It holds six planted breaks. And it brings five faults that are rare
//! without help.
//!
//! The controller **stops** just after a write that it owes an answer for,
//! or just after a checkpoint or the seats that it gave. The reboots of a level come every few seconds on
//! some seeds, and then no controller serves, or they do not come. This stop is
//! a crash of the machine as any other, on seeds where a controller serves too.
//!
//! On some seeds the control journal answers **no truncate** while faults run,
//! and then in the quiet tail until a creation landed. The controller must
//! create all the same.
//!
//! The contract of [`Journal::set_leader`] allows the third fault: the call of
//! a machine that takes the control journal is **late**. That machine gets
//! no answer, until it gives its turn up. On half of the tries it hears
//! nothing from the journal of the election either, until it loses its turn.
//! Then the call lands just before the one of the next controller, which has
//! the turn and is refused.
//!
//! A machine **fails to read** the control journal while a client waits for it
//! to open a journal that this read brings. It must not answer from its old
//! state.
//!
//! And a controller that takes the control journal, or that serves, **hears
//! nothing** from either journal, until just after its lease ran out. The last
//! read of the control journal in that time is slow and gets its answer after
//! the lease. A controller that does not look at its lease again then changes
//! the journal with no turn.

use std::time::Duration;

use election_sim::event::Life;
use moonpool_sim::{RandomProvider, RebootKind, SimContext, TimeProvider, swarm_op_enabled};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_control::cell::{MachineId, Step};
use paros_journal::config::Tunables;
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};

use crate::ledger::Ledger;
use crate::machine::restart_delay;
use crate::planted::Break;
use crate::record::Record;
use crate::reigns::{
    Taking, instead_of_request, other_request, registers, same_request, seats_one, without_spares,
};
use crate::{GROUP, socket};

/// The swarm id of the late call.
const LATE: u8 = 14;

/// The swarm id of the stop just after a write.
const HALT: u8 = 15;

/// The swarm id of the controller that hears nothing.
const STALL: u8 = 17;

/// The odds that a controller hears nothing from a read on, when it takes the
/// control journal.
const TAKE_STALLS: f64 = 0.5;

/// The same odds for a controller that serves, which reads all the time.
const SERVE_STALLS: f64 = 0.05;

/// The swarm id of the truncates of the control journal with no answer.
pub(crate) const MUTE: u8 = 16;

/// The swarm id of the reads of the control journal that fail while a client
/// waits for a machine.
pub(crate) const FAIL: u8 = 18;

/// The odds that such a read fails.
const READ_FAILS: f64 = 0.6;

/// The swarm id of the creations that land and get no answer.
const SILENT: u8 = 19;

/// The odds of one.
const SILENT_ODDS: f64 = 0.2;

/// The odds that a controller stops between a write and its answer.
const HALT_ODDS: f64 = 0.1;

/// The same odds between a checkpoint and its truncate. A controller writes few
/// checkpoints while faults run.
const CHECKPOINT_HALT_ODDS: f64 = 0.4;

/// The same odds after it gave the seats of a journal, which is as rare.
const SEATS_HALT_ODDS: f64 = 0.4;

/// The odds that a call which takes the control journal is late.
const ODDS: f64 = 0.4;

/// How far the timer of a machine, which measures the lease, is from its clock:
/// the largest drift of moonpool, and one millisecond for the rounding.
const DRIFT: Duration = Duration::from_millis(151);

/// How long a call waits that gets no answer.
const NO_ANSWER: Duration = Duration::from_millis(500);

/// The journal of a machine, behind the line.
pub struct Line<J> {
    pub(crate) inner: J,
    pub(crate) ctx: SimContext,
    pub(crate) record: Record,
    pub(crate) ledger: Ledger,
    /// The start of the machine.
    pub(crate) life: Life,
    /// The control journal, or else the one of the election.
    pub(crate) is_control: bool,
    /// Whether the faults of the run stop machines.
    pub(crate) has_reboots: bool,
    pub(crate) planted: Option<Break>,
}

impl<J: Journal> Line<J> {
    fn judge(&self, judged: Result<(), String>) {
        if let Err(why) = judged {
            self.record.red(why);
        }
    }

    /// How long a lease of this machine lasts at most, on its own clock.
    fn longest_lease(&self) -> Duration {
        self.record.pace(&self.ctx).election.lease + DRIFT
    }

    /// A call that changes the journal leaves now.
    fn changes(&self) {
        if self.is_control {
            let lease = self.longest_lease();
            let now = self.ctx.time().now();
            self.judge(self.record.reigns().changes(self.life, now, lease));
        }
    }

    /// The journal refused a call of the writer `me`, which the start `life` sent.
    /// Counts it when it names another writer, and the caller has the turn.
    fn refused(&self, view: &JournalView, me: LeaderUuid, life: Life) {
        let reigns = self.record.reigns();
        if life == self.life {
            let now = self.ctx.time().now();
            reigns.refuses(life, now);
            if self.planted == Some(Break::TakesAgainAtOnce) {
                self.judge(reigns.tries(life, Step::Lead(me), now, Duration::MAX));
            }
        }
        self.judge(reigns.sees(view));
        if view.leader == Some(me) || !reigns.has_turn(self.life) {
            return;
        }
        self.record.count(if reigns.came_late(view.leader) {
            "holder of the turn refused by a late call"
        } else {
            "holder of the turn refused with no steer"
        });
    }

    /// Sends `taking` to the journal.
    async fn take(&self, taking: Taking) -> Result<JournalView, CallError> {
        self.record.reigns().sends(taking);
        let answer = self.inner.set_leader(taking.new, taking.old).await;
        match &answer {
            Ok(view) => {
                self.judge(self.record.reigns().sees(view));
                let what = format_args!("writer {:?} takes the control journal", taking.new);
                self.record.note(&self.ctx, what);
            }
            Err(CallError::LeaderRefused(view)) => self.refused(view, taking.new, taking.life),
            Err(_) => {}
        }
        answer
    }

    /// Whether `taking` gets no answer now, because it is late.
    fn is_late(&self, taking: Taking) -> bool {
        let reigns = self.record.reigns();
        if self.record.lets_reign() {
            return false;
        }
        if self.planted == Some(Break::StopsOnRefusal) {
            // The break shows only after a refusal, so each seed brings some.
            return reigns.is_late(taking) || reigns.delay(taking, true);
        }
        reigns.is_late(taking)
            || (swarm_op_enabled(LATE)
                && self.ctx.random().random_bool(ODDS)
                && reigns.delay(taking, self.ctx.random().random_bool(0.5)))
    }
}

impl<J: Journal> Line<J> {
    /// Waits, and answers whether the machine is cut from the election.
    async fn is_cut(&self) -> bool {
        let reigns = self.record.reigns();
        let now = self.ctx.time().now();
        if self.is_control || self.record.lets_reign() || !reigns.is_cut(self.life, now) {
            return false;
        }
        self.record
            .count("holder of the turn cut from the election");
        self.no_answer().await;
        true
    }

    /// On some tries, a controller hears nothing until its lease ran out. Answers whether this read gets no answer.
    async fn stalls(&self) -> bool {
        if !self.is_control || self.record.lets_reign() {
            return false;
        }
        let (reigns, random) = (self.record.reigns(), self.ctx.random());
        let call = Tunables::DEFAULT.call_timeout;
        let late = self.planted == Some(Break::LeadsLate);
        let odds = match reigns.last_step(self.life) {
            Some(Step::Lead(_)) if late => 1.0,
            Some(Step::Lead(_)) => TAKE_STALLS,
            Some(Step::Serve) if !late => SERVE_STALLS,
            _ => 0.0,
        };
        if (late || swarm_op_enabled(STALL)) && random.random_bool(odds) {
            // After a short time the same machine wins again, after a long
            // one another machine has the turn.
            let longest = if random.random_bool(0.5) { 0.2 } else { 0.9 };
            let more = call.mul_f64(random.random_range(0.05..longest));
            reigns.stall(self.life, self.longest_lease() + more);
        }
        let Some(left) = reigns.stalled(self.life, self.ctx.time().now()) else {
            return false;
        };
        if left >= call {
            self.no_answer().await;
            return true;
        }
        let _ = self.ctx.time().sleep(left).await;
        self.record.count(match reigns.last_step(self.life) {
            Some(Step::Lead(_)) => "takeover that outlives its lease",
            _ => "read that outlives the lease",
        });
        false
    }

    /// On some tries (`odds`), stops the machine just after a write. `after` is
    /// the count of such stops.
    async fn halts(&self, odds: f64, after: &'static str) {
        let random = self.ctx.random();
        if !(self.has_reboots || self.record.is_replacing())
            || self.record.is_quiet()
            || !swarm_op_enabled(HALT)
            || !random.random_bool(odds)
        {
            return;
        }
        self.record.count(after);
        self.ctx
            .crash_self(RebootKind::Crash, Some(restart_delay(&self.ctx)))
            .expect("a machine crashes itself");
        // The kill lands at the next tick of the scheduler.
        self.ctx.shutdown().cancelled().await;
    }

    /// Instead of `record`, a creation: the registration of a machine that is
    /// at no address, as a controller that does not ask the address would
    /// write it.
    fn unasked(&self, record: &[u8]) -> Option<Vec<u8>> {
        let cell = self.record.reigns().cell()?;
        let there = self.ctx.topology().ips_in_group(GROUP);
        let there = &there[self.ctx.random().random_range(0..there.len())];
        let machine = MachineId(self.ctx.random().random());
        let joins = cell.join(machine, socket(there)).ok()??;
        instead_of_request(record, &joins)
    }

    /// What a controller that breaks a rule writes instead of `record`.
    fn planted_record(&self, record: &[u8]) -> Option<Vec<u8>> {
        let some = |odds| self.ctx.random().random_bool(odds);
        match self.planted? {
            Break::FewSpares if some(0.5) => without_spares(record),
            Break::TwoRecords => same_request(record, self.record.reigns().made()?),
            Break::NewIdOnRepeat => other_request(record),
            Break::RegistersUnasked if some(0.2) => self.unasked(record),
            _ => None,
        }
    }

    async fn no_answer(&self) {
        // The sleep fails only when the process stops, which drops this
        // future.
        let _ = self.ctx.time().sleep(NO_ANSWER).await;
    }

    /// Sends a write to the journal, with the faults and the breaks.
    async fn sends(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        mut records: Vec<Value>,
    ) -> Result<Written, CallError> {
        if self.is_cut().await {
            return Err(CallError::Unknown);
        }
        let reigns = self.record.reigns();
        if self.planted == Some(Break::NeverSeats)
            && self.is_control
            && records.iter().any(|one| seats_one(one.as_bytes()))
        {
            return Err(CallError::Unknown);
        }
        for record in &mut records {
            if self.is_control
                && let Some(other) = self.planted_record(record.as_bytes())
            {
                *record = Value::from(other);
            }
            if self.is_control {
                self.ledger.sends(record.as_bytes());
            } else {
                self.ledger.sends_one_more(record.as_bytes());
                reigns.joins(self.life, record.as_bytes());
                reigns.joins_at(self.life, self.ctx.time().now());
            }
        }
        self.changes();
        let answer = self.inner.write(leader, seq, records.clone()).await;
        match &answer {
            Ok(written) => {
                let mut owes = false;
                for (at, record) in (written.seq.0..).zip(&records) {
                    self.judge(self.ledger.acknowledge(at, record.as_bytes()));
                    if self.is_control {
                        owes |= reigns.owes(self.life, record.as_bytes());
                    }
                }
                if self.is_control {
                    self.record.count("control write");
                    self.judge(self.record.control(written.seq, &records));
                    for _ in records.iter().filter(|one| registers(one.as_bytes())) {
                        self.record.count("machine registered");
                    }
                    self.judge(reigns.wrote(leader, written.seq));
                    let is_checkpoint = reigns.checkpoints(leader, &records);
                    if owes && reigns.is_mute(leader) {
                        self.record.count("creation while the truncate waits");
                        reigns.hold_truncates(false);
                    }
                    if records.iter().any(|one| seats_one(one.as_bytes())) {
                        self.halts(SEATS_HALT_ODDS, "controller stopped after it gave seats")
                            .await;
                    } else if is_checkpoint {
                        self.halts(
                            CHECKPOINT_HALT_ODDS,
                            "controller stopped after a checkpoint",
                        )
                        .await;
                    } else if owes {
                        self.halts(HALT_ODDS, "controller stopped before an answer")
                            .await;
                        if !self.record.is_quiet()
                            && swarm_op_enabled(SILENT)
                            && self.ctx.random().random_bool(SILENT_ODDS)
                        {
                            self.record.count("creation landed with no answer");
                            self.no_answer().await;
                            return Err(CallError::Unknown);
                        }
                    }
                } else {
                    self.record.count("election write");
                }
            }
            Err(CallError::Refused(view)) if self.is_control => {
                self.refused(view, leader, self.life);
            }
            Err(_) => {}
        }
        answer
    }
}

impl<J: Journal> Journal for Line<J> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        let answer = self.sends(leader, seq, records).await;
        if self.is_control && matches!(answer, Err(CallError::Unknown)) {
            let now = self.ctx.time().now();
            self.record.reigns().silent(self.life, now);
        }
        answer
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        if self.is_cut().await || self.stalls().await {
            return Err(CallError::Unknown);
        }
        // A client asks this machine for a journal, and its state is too old
        // to know it. The read is the one of the state, not of a controller.
        let me = self.ctx.my_ip().parse().expect("the address of a machine");
        if self.is_control
            && !self.record.is_quiet()
            && !self.record.reigns().has_turn(self.life)
            && self.record.an_open_waits(me, from)
            && swarm_op_enabled(FAIL)
            && self.ctx.random().random_bool(READ_FAILS)
        {
            self.record
                .count("machine fails to read a new journal that a client opens");
            return Err(CallError::Unknown);
        }
        let page = self.inner.read(from, max).await;
        if self.is_control && from == Seq(0) && matches!(page, Err(CallError::Truncated(_))) {
            self.record.count("read starts at a checkpoint");
            if !self.record.gone(self.ctx.my_ip()).is_empty() {
                self.record
                    .count("machine with a new id starts at a checkpoint");
            }
        }
        let page = page?;
        let reigns = self.record.reigns();
        if !self.is_control {
            self.judge(reigns.election(page.from, &page.records));
            return Ok(page);
        }
        self.judge(self.record.control(page.from, &page.records));
        self.judge(reigns.sees(&page.view));
        if self.planted == Some(Break::LeadsLate)
            && let Some(Step::Lead(new)) = reigns.last_step(self.life)
        {
            let _ = self.set_leader(new, page.view.leader).await;
        }
        if self.planted == Some(Break::LeadsWithoutTerm)
            && !reigns.has_turn(self.life)
            && self.ctx.random().random_bool(0.1)
        {
            let taking = Taking {
                life: self.life,
                new: LeaderUuid(u128::from(self.ctx.random().random::<u64>()) + 1),
                old: page.view.leader,
            };
            // One time as a step of the controller, one time beside its steps.
            if self.ctx.random().random_bool(0.5) {
                self.judge(reigns.step(self.life, Step::Lead(taking.new)));
            }
            // The next writer sees what this one did.
            let _ = self.set_leader(taking.new, taking.old).await;
        }
        Ok(page)
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        let life = self.life;
        let taking = Taking { life, new, old };
        let reigns = self.record.reigns();
        self.judge(reigns.takes(taking));
        self.changes();
        if let Some(late) = reigns.comes_before(taking) {
            self.record.count("late call of an old controller");
            // Its machine hears no answer.
            let _ = self.take(late).await;
        } else if self.is_late(taking) {
            self.no_answer().await;
            return Err(CallError::Unknown);
        }
        reigns.leaves(taking);
        self.take(taking).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.changes();
        let reigns = self.record.reigns();
        let is_held = reigns.holds_truncates();
        let is_mute =
            self.is_control && (is_held || !self.record.is_quiet() && swarm_op_enabled(MUTE));
        // On some tries it lands, and only the answer is lost.
        let is_lost = is_mute && (is_held || self.ctx.random().random_bool(0.8));
        if self.is_control {
            reigns.mutes(is_lost.then_some(leader));
        }
        if is_mute {
            if !is_lost {
                self.ledger.truncates(up_to.0);
                let _ = self.inner.truncate(leader, up_to, seen).await;
            }
            self.no_answer().await;
            return Err(CallError::Unknown);
        }
        self.ledger.truncates(up_to.0);
        let view = self.inner.truncate(leader, up_to, seen).await?;
        if self.is_control && reigns.is_checkpoint_of_another(leader, up_to) {
            self.record
                .count("truncate to the checkpoint of another controller");
        }
        self.record.count(if self.is_control {
            "control journal truncated"
        } else {
            "truncate"
        });
        Ok(view)
    }
}
