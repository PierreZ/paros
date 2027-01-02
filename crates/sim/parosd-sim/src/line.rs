//! The line between a machine and a journal of its cell.
//!
//! It notes every call for the judges ([`crate::reigns`], [`crate::ledger`]).
//! It holds planted breaks. And it brings faults that are rare without help.
//!
//! The controller **stops** just after a write that it owes an answer for,
//! just before it writes a new journal, or just after a checkpoint or the seats
//! that it gave. The reboots of a level come every few seconds on
//! some seeds, and then no controller serves, or they do not come. This stop is
//! a crash of the machine as any other, on seeds where a controller serves too.
//! With faults in waves, most seeds also stop the controller that serves when the
//! last window opens ([`crate::reigns::Reigns::strike`]).
//!
//! On some seeds the control journal answers **no truncate** while faults run,
//! and then in the quiet tail until a creation landed. The controller must
//! create all the same.
//!
//! A creation lands and the controller gets **no answer** for it.
//!
//! The contract of [`Journal::set_leader`] allows the next fault: the call of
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
//! And a controller that takes the control journal, or that serves, **waits**
//! for a read of the control journal, which gets its answer just after the lease
//! ran out. It hears nothing from the journal of the election in that time. On half of these
//! tries its reads get no answer instead. A
//! controller that does not look at its lease again then changes the journal with
//! no turn.

use std::time::Duration;

use election_sim::event::Life;
use moonpool_sim::{
    ClockError, RandomProvider, RebootKind, SimContext, TimeProvider, in_chaos, swarm_op_enabled,
};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_control::cell::{MachineId, Step};
use paros_journal::config::Tunables;
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use parosd::CellHandle;

use crate::ledger::Ledger;
use crate::machine::restart_delay;
use crate::newer::{self, Newer};
use crate::planted::Break;
use crate::record::{EVENS_OUT, Record};
use crate::reigns::{
    Taking, creates_one, evens_out, gives_a_spare_alone, instead_of_request, on_a_lost_machine,
    other_request, registers, same_request, seats_one, takes_out_at_once, without_new_spares,
    without_spares,
};
use crate::terms::{Heard, Tries};
use crate::{neighbour, socket};

/// The swarm id of the late call. Each seed has about half of the moves with an
/// id. The odds of a stop count on that. After some late calls and
/// slow reads in a row, the next one waits for a controller that works ([`ROW`]).
const LATE: u8 = 14;

/// The swarm id of the stop just after a write.
const HALT: u8 = 15;

/// The swarm id of the slow read of a controller that takes the control
/// journal.
const TAKE_STALL: u8 = 17;

/// The swarm id of the slow read of a controller that serves.
const SERVE_STALL: u8 = 18;

/// The odds that a read of a controller is that slow, when it takes the
/// control journal.
const TAKE_STALLS: f64 = 0.5;

/// The same odds for a controller that serves, which reads much more often.
const SERVE_STALLS: f64 = 0.05;

/// The swarm id of the truncates of the control journal with no answer: none
/// gets one while faults run.
const MUTE: u8 = 16;

/// A seed that draws each of these has every attack at once: one in eight.
const EVERY: [u8; 3] = [19, 20, 21];

/// Does this seed have every attack at once?
pub(crate) fn has_every_attack() -> bool {
    EVERY.into_iter().all(swarm_op_enabled)
}

/// Does this seed have the attack `id`?
fn has(id: u8) -> bool {
    has_every_attack() || swarm_op_enabled(id)
}

/// Does this seed answer no truncate of the control journal while faults run?
pub(crate) fn is_mute() -> bool {
    has(MUTE)
}

/// The odds of a truncate with no answer on the other seeds.
const MUTE_ODDS: f64 = 0.5;

/// The swarm id of the reads of the control journal that fail while a client
/// waits for a machine.
const FAIL: u8 = 23;

/// Do reads of the control journal fail in this seed while a client waits?
pub(crate) fn fails_reads() -> bool {
    has(FAIL)
}

/// The odds that such a read fails.
const READ_FAILS: f64 = 0.6;

/// The swarm id of the creations that land and get no answer.
const SILENT: u8 = 28;

/// The odds of one.
const SILENT_ODDS: f64 = 0.2;

/// The odds that a controller stops between a write and its answer.
const HALT_ODDS: f64 = 0.2;

/// The same odds between a checkpoint and its truncate. A controller writes few
/// checkpoints while faults run.
const CHECKPOINT_HALT_ODDS: f64 = 0.8;

/// The same odds after it gave the seats of a journal, which is as rare.
const SEATS_HALT_ODDS: f64 = 0.8;

/// What the odds become in a run that replaces every machine: it gives seats
/// about thirty times, and each stop costs one election.
const REPLACING: f64 = 0.25;

/// The same odds before the write of a new journal. A run creates few of them.
const BOOKING_HALT_ODDS: f64 = 0.6;

/// The odds of each of the four stops above until the first one of its kind in a
/// run. A controller
/// serves for a short time between the restarts of a level.
const FIRST_HALT_ODDS: f64 = 0.9;

/// The odds that a call which takes the control journal is late.
const ODDS: f64 = 0.4;

/// The counts of the late calls and the slow reads.
pub const BEFORE_IT_SERVES: &str = "attack on a controller before it serves";
/// See [`BEFORE_IT_SERVES`].
pub const WHILE_IT_SERVES: &str = "attack on a controller that serves";
/// See [`BEFORE_IT_SERVES`].
pub const IN_A_ROW: &str = "two attacks before a controller works";

/// Each of these ids that the seed draws adds one to the late calls and slow reads
/// that may strike in a row, before a controller answers for a creation. A row with
/// no end lets no controller work, so no work meets a fault: only the seeds that
/// draw all three, one in eight, have it, and only while moonpool's faults run.
const ROW: [u8; 3] = [24, 25, 27];

/// The same odds until one call was late: a healthy cell makes few such calls.
const FIRST_ODDS: f64 = 0.8;

/// How long a `lease` lasts at most on the clock of its machine, in a run whose clocks
/// have this error. The machine measures the lease with its timer, which can be ahead of
/// that clock. The judge reads the clock just after the machine looked at its timer, in the
/// same poll and before the call is sent, so nothing else is between the two.
fn longest(lease: Duration, clock: ClockError) -> Duration {
    lease + clock.timer_ahead()
}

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
    /// The part of the machine that calls through it.
    pub(crate) who: CellHandle,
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

    /// Is it the control journal, or else the one of the election?
    fn is_control(&self) -> bool {
        self.who != CellHandle::Candidate
    }

    /// Tells the judge of the controller of this machine, when the call is its own.
    fn trying<T>(&self, act: impl FnOnce(&mut Tries) -> T) -> Option<T> {
        let is_its = self.who == CellHandle::Controller;
        is_its.then(|| self.record.reigns().trying(self.life, act))
    }

    /// A call that is no read ended with `answer`.
    fn ended<T>(&self, answer: &Result<T, CallError>) {
        self.trying(|tries| tries.called(heard(answer)));
    }

    /// A call that changes the journal leaves now.
    fn changes(&self) {
        if self.is_control() {
            let lease = self.longest_lease();
            let now = self.ctx.time().now();
            self.judge(self.record.reigns().changes(self.life, now, lease));
        }
    }

    /// The journal refused a call of the writer `me`, which the start `life` sent.
    /// Counts it when it names another writer, and the caller has the turn. A
    /// refusal that names `me` is a win whose first answer was lost.
    fn refused(&self, view: &JournalView, me: LeaderUuid, life: Life) {
        let reigns = self.record.reigns();
        if life == self.life && view.leader != Some(me) {
            let now = self.ctx.time().now();
            reigns.refuses(life, now);
            if self.planted == Some(Break::TakesAgainAtOnce) {
                self.judge(reigns.tries(life, Step::Lead(me)));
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
        let answer = self.inner.set_leader(Some(taking.new), taking.old).await;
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
        let odds = if reigns.had_a_late_call() {
            ODDS
        } else {
            FIRST_ODDS
        };
        if reigns.is_late(taking) {
            return true;
        }
        let random = self.ctx.random();
        let strikes = has(LATE)
            && self.may_strike()
            && random.random_bool(odds)
            && reigns.delay(taking, random.random_bool(0.5));
        if strikes {
            self.struck(BEFORE_IT_SERVES);
        }
        strikes
    }
}

/// How a call with this `answer` ended.
fn heard<T>(answer: &Result<T, CallError>) -> Heard {
    match answer {
        Err(CallError::Unknown) => Heard::Silence,
        _ => Heard::Answer,
    }
}

impl<J> Line<J> {
    /// How long a lease of this machine lasts at most, on its own clock.
    fn longest_lease(&self) -> Duration {
        let clock = self.ctx.clock_error().expect("the simulation runs");
        longest(self.record.pace(&self.ctx).election.lease, clock)
    }

    /// Whether one more late call or slow read may strike ([`ROW`]).
    fn may_strike(&self) -> bool {
        let drawn = ROW.into_iter().filter(|id| swarm_op_enabled(*id)).count();
        let has_no_end = drawn == ROW.len() && in_chaos();
        has_no_end || self.record.reigns().strikes() <= drawn.min(2)
    }

    /// Counts the late call or the slow read that just struck.
    fn struck(&self, at: &'static str) {
        self.record.count(at);
        if self.record.reigns().strikes() > 1 {
            self.record.count(IN_A_ROW);
        }
    }
}

impl<J: Journal> Line<J> {
    /// Waits, and answers whether the machine is cut from the election.
    async fn is_cut(&self) -> bool {
        let reigns = self.record.reigns();
        let now = self.ctx.time().now();
        if self.is_control() || self.record.lets_reign() || !reigns.is_cut(self.life, now) {
            return false;
        }
        self.record
            .count("holder of the turn cut from the election");
        self.no_answer().await;
        true
    }

    /// On some tries, a read of a controller is so slow that its answer comes just
    /// after the lease ran out.
    /// Or its reads get no answer in that time, and it gives its turn up. Answers whether this
    /// one gets none.
    async fn stalls(&self) -> bool {
        if !self.is_control() || self.record.lets_reign() {
            return false;
        }
        let (reigns, random) = (self.record.reigns(), self.ctx.random());
        if self.has_reboots && reigns.is_struck(self.life) {
            self.stops().await;
        }
        if self.who != CellHandle::Controller {
            return false;
        }
        let call = Tunables::DEFAULT.call_timeout;
        let late = self.planted == Some(Break::LeadsLate);
        let odds = match reigns.last_step(self.life) {
            Some(Step::Lead(_)) if late => 1.0,
            _ if !self.may_strike() => 0.0,
            Some(Step::Lead(_)) if has(TAKE_STALL) => TAKE_STALLS,
            Some(Step::Serve) if !late && has(SERVE_STALL) => SERVE_STALLS,
            _ => 0.0,
        };
        if random.random_bool(odds) {
            // After a short time the same machine wins again, after a long
            // one another machine has the turn.
            let longest = if random.random_bool(0.5) { 0.2 } else { 0.9 };
            let more = call.mul_f64(random.random_range(0.05..longest));
            let is_mute = random.random_bool(0.5);
            if reigns.stall(self.life, self.longest_lease() + more, is_mute) {
                self.struck(match reigns.last_step(self.life) {
                    Some(Step::Serve) => WHILE_IT_SERVES,
                    _ => BEFORE_IT_SERVES,
                });
            }
        }
        let Some((left, is_mute)) = reigns.stalled(self.life, self.ctx.time().now()) else {
            return false;
        };
        if is_mute && left >= call {
            self.record.count("read of a controller with no answer");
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

    /// On some tries (`odds`, and more until the first such stop), stops the
    /// machine. `at` is the count of such stops.
    async fn halts(&self, odds: f64, at: &'static str) {
        let random = self.ctx.random();
        let odds = if self.record.is_replacing() {
            odds * REPLACING
        } else if self.has_reboots && !self.record.counts().contains_key(at) {
            odds.max(FIRST_HALT_ODDS)
        } else if self.has_reboots {
            odds
        } else {
            return;
        };
        if self.record.is_quiet() || !has(HALT) || !random.random_bool(odds) {
            return;
        }
        self.record.count(at);
        self.stops().await;
    }

    /// Stops the machine.
    async fn stops(&self) {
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
        let there = neighbour::machines(&self.ctx);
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
            Break::GivesNoSpare => without_new_spares(record),
            Break::BooksLost => {
                // One that the controller can still take for whole, if there
                // is one: the case is rare.
                let cell = self.record.reigns().cell()?;
                let is_in = |id: &MachineId| cell.machines().get(id).is_some_and(|m| m.in_service);
                let lost = self.record.all_gone(&self.ctx);
                let one = lost.iter().copied().find(is_in);
                on_a_lost_machine(record, one.or(lost.first().copied())?)
            }
            Break::TwoRecords => same_request(record, self.record.reigns().made()?),
            Break::NewIdOnRepeat => other_request(record),
            Break::RegistersUnasked if some(0.2) => self.unasked(record),
            _ => None,
        }
    }

    /// The record that the planted break adds to the control write `records` at `seq`.
    fn early_record(&self, seq: Seq, records: &[Value]) -> Option<Value> {
        let matchmaker = match self.planted {
            Some(Break::TakesOutTooEarly) => false,
            Some(Break::TakesOutMatchmakerTooEarly) => true,
            _ => return None,
        };
        if !self.is_control() {
            return None;
        }
        let cell = self.record.reigns().cell()?;
        let mut early = records.iter();
        let early = early.find_map(|one| takes_out_at_once(seq, one.as_bytes(), &cell, matchmaker));
        early.map(Value::from)
    }

    /// Whether the planted break loses the control write `records`.
    fn never_lands(&self, records: &[Value]) -> bool {
        let stops = self.planted == Some(Break::StopsAfterTheFaults) && self.record.is_over();
        let never = self.never_written();
        stops || never.is_some_and(|never| records.iter().any(|one| never(one.as_bytes())))
    }

    /// The harness reads the control records `records`, which stand from `from`.
    fn folds(&self, from: Seq, records: &[Value]) {
        self.judge(self.record.control(from, records));
        self.record.hears_taken_out(&self.ctx);
    }

    async fn no_answer(&self) {
        // The sleep fails only when the process stops, which drops this
        // future.
        let _ = self.ctx.time().sleep(NO_ANSWER).await;
    }

    /// The records that the planted break never writes to the control journal.
    fn never_written(&self) -> Option<fn(&[u8]) -> bool> {
        match self.planted? {
            Break::NeverSeats => Some(seats_one),
            Break::GivesNoSpare => Some(gives_a_spare_alone),
            Break::NeverBooks => Some(creates_one),
            // The new machine stays at the old address for long enough.
            Break::HealthTrustsAddress => Some(registers),
            _ => None,
        }
    }

    /// Counts a write of the control journal, and what its `records` do.
    fn counts_control(&self, records: &[Value]) {
        self.record.count("control write");
        for one in records.iter().map(Value::as_bytes) {
            if evens_out(one) {
                self.record.count(EVENS_OUT);
            }
            if registers(one) {
                self.record.count("machine registered");
            }
        }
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
        if self.is_control() && self.never_lands(&records) {
            return Err(CallError::Unknown);
        }
        if self.is_control() && records.iter().any(|one| creates_one(one.as_bytes())) {
            // The journal is declared to the fault engine. The next controller
            // must take that back.
            self.halts(
                BOOKING_HALT_ODDS,
                "controller stopped before it wrote a new journal",
            )
            .await;
        }
        records.extend(self.early_record(seq, &records));
        for (at, record) in (seq.0..).zip(&mut records) {
            if self.is_control()
                && let Some(other) = self.planted_record(record.as_bytes())
            {
                *record = Value::from(other);
            }
            if self.is_control() {
                self.judge(reigns.books(self.life, record.as_bytes()));
                self.ledger.sends_to(at, record.as_bytes());
            } else {
                self.ledger.sends_one_more(record.as_bytes());
                reigns.joins(self.life, record.as_bytes(), self.ctx.time().now());
            }
        }
        self.changes();
        let sent = self.ctx.time().now();
        let answer = self.inner.write(leader, seq, records.clone()).await;
        match &answer {
            Ok(written) => {
                let mut owes = false;
                for (at, record) in (written.seq.0..).zip(&records) {
                    self.judge(self.ledger.acknowledge(at, record.as_bytes()));
                    if self.is_control() {
                        owes |= reigns.owes(self.life, record.as_bytes());
                    }
                }
                if self.is_control() {
                    self.counts_control(&records);
                    self.folds(written.seq, &records);
                    let last = (written.seq.0 + records.len() as u64).saturating_sub(1);
                    self.record.newer(|newer| newer.wrote(last));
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
                        self.halts(
                            HALT_ODDS,
                            "controller stopped after a write that it owes an answer for",
                        )
                        .await;
                        if !self.record.is_quiet()
                            && has(SILENT)
                            && self.ctx.random().random_bool(SILENT_ODDS)
                        {
                            self.record.count("creation landed with no answer");
                            self.no_answer().await;
                            return Err(CallError::Unknown);
                        }
                    }
                } else {
                    reigns.hears(self.life, sent);
                    self.record.count("election write");
                }
            }
            Err(CallError::Refused(view)) if self.is_control() => {
                self.refused(view, leader, self.life);
            }
            Err(_) => {}
        }
        answer
    }
}

impl<J: Journal> Line<J> {
    /// Reads the journal, with the faults and the breaks.
    async fn reads(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        if self.is_cut().await || self.stalls().await {
            return Err(CallError::Unknown);
        }
        // A client asks this machine for a journal, and its state is too old
        // to know it. The read is the one of the state, not of a controller.
        let me = self.ctx.my_ip().parse().expect("the address of a machine");
        if self.is_control()
            && !self.record.is_quiet()
            && !self.record.reigns().has_turn(self.life)
            && self.record.an_open_waits(me, from)
            && fails_reads()
            && self.ctx.random().random_bool(READ_FAILS)
        {
            self.record
                .count("machine fails to read a new journal that a client opens");
            return Err(CallError::Unknown);
        }
        let sent = self.ctx.time().now();
        let page = self.inner.read(from, max).await;
        if self.is_control() && from == Seq(0) && matches!(page, Err(CallError::Truncated(_))) {
            self.record.count("read starts at a checkpoint");
            if !self.record.gone(self.ctx.my_ip()).is_empty() {
                self.record
                    .count("machine with a new id starts at a checkpoint");
            }
        }
        let mut page = page?;
        let reigns = self.record.reigns();
        if !self.is_control() {
            reigns.hears(self.life, sent);
            self.judge(reigns.election(page.from, &page.records));
            return Ok(page);
        }
        self.folds(page.from, &page.records);
        self.judge(reigns.sees(&page.view));
        let newer = |newer: &mut Newer| newer.reads(self.ctx.my_ip(), page.from, &page.records);
        let newer = self.record.newer(newer);
        if self.planted == Some(Break::PassesOverARecord) {
            for at in newer {
                page.records[at] = newer::nothing();
            }
        }
        if self.planted == Some(Break::LeadsLate)
            && let Some(Step::Lead(new)) = reigns.last_step(self.life)
        {
            let _ = self.leads(Some(new), page.view.leader).await;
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
            let _ = self.leads(Some(taking.new), taking.old).await;
        }
        Ok(page)
    }

    /// Takes the journal, with the faults and the breaks.
    async fn leads(
        &self,
        new: Option<LeaderUuid>,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        let Some(new) = new else {
            // Then anyone could write the control journal.
            self.record
                .red("a machine released a journal of the cell".to_owned());
            return self.inner.set_leader(None, old).await;
        };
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

    /// Truncates the journal, with the faults and the breaks.
    async fn cuts(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.changes();
        let reigns = self.record.reigns();
        let is_held = reigns.holds_truncates();
        let is_mute = self.is_control()
            && (is_held
                || !self.record.is_quiet()
                    && (is_mute() || self.ctx.random().random_bool(MUTE_ODDS)));
        // On some tries it lands, and only the answer is lost.
        let is_lost = is_mute && (is_held || self.ctx.random().random_bool(0.8));
        if self.is_control() {
            reigns.mutes(is_lost.then_some(leader));
        }
        if is_mute {
            if !is_held && self.record.has_faults() {
                self.record
                    .count("truncate with no answer while faults ran");
            }
            if !is_lost {
                self.ledger.truncates(up_to.0);
                let _ = self.inner.truncate(leader, up_to, seen).await;
            }
            self.no_answer().await;
            return Err(CallError::Unknown);
        }
        self.ledger.truncates(up_to.0);
        let view = self.inner.truncate(leader, up_to, seen).await?;
        if self.is_control() && reigns.is_checkpoint_of_another(leader, up_to) {
            self.record
                .count("truncate to the checkpoint of another controller");
        }
        self.record.count(if self.is_control() {
            "control journal truncated"
        } else {
            "truncate"
        });
        Ok(view)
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
        if self.is_control() && matches!(answer, Err(CallError::Unknown)) {
            let now = self.ctx.time().now();
            self.record.reigns().silent(self.life, now);
        }
        self.ended(&answer);
        answer
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        let counts = self.trying(Tries::reads);
        let page = self.reads(from, max).await;
        if let Some(counts) = counts {
            let heard = match &page {
                Ok(page) if page.records.is_empty() => Heard::Nothing(page.view.leader),
                page => heard(page),
            };
            self.trying(|tries| tries.read(counts, heard));
        }
        page
    }

    async fn set_leader(
        &self,
        new: Option<LeaderUuid>,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        let view = self.leads(new, old).await;
        self.ended(&view);
        view
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        let view = self.cuts(leader, up_to, seen).await;
        self.ended(&view);
        view
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::program::tests::in_a_run;

    /// The controller of start 1 has the turn on a call at 0 s, with a lease of 1 s.
    /// Whether it may change the control journal at `now`.
    fn may_change(now: Duration, clock: ClockError) -> bool {
        let lease = longest(Duration::from_secs(1), clock);
        crate::reigns::tests::led().changes(1, now, lease).is_ok()
    }

    #[test]
    fn a_lease_ends_when_its_clock_says_so() {
        let end = Duration::from_secs(1);
        let exact = ClockError::default();
        assert!(may_change(end, exact));
        assert!(!may_change(end + Duration::from_nanos(1), exact));
        // The largest error that a seed of moonpool draws. The timer is 149 ms of the world
        // ahead, and a clock that is 5 % fast counts 156.45 ms in that time.
        let largest = ClockError {
            max_drift: Duration::from_millis(149),
            max_rate_error_ppm: 50_000,
        };
        let end = end + Duration::from_micros(156_450);
        assert!(may_change(end, largest));
        assert!(!may_change(end + Duration::from_nanos(1), largest));
    }

    /// The line reads the error of its run.
    #[test]
    fn a_machine_with_an_exact_clock_has_its_lease_and_no_more() {
        in_a_run(|ctx| {
            Box::pin(async move {
                let record = Record::of(&ctx);
                let lease = record.pace(&ctx).election.lease;
                let line = Line {
                    inner: (),
                    ctx,
                    record,
                    ledger: Ledger::default(),
                    life: 1,
                    who: CellHandle::Controller,
                    has_reboots: false,
                    planted: None,
                };
                assert_eq!(line.longest_lease(), lease);
                Ok(())
            })
        });
    }
}
