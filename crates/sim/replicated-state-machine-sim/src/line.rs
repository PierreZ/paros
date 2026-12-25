//! The line between a member and its handle. A call can end with no answer
//! after the journal took it, a write can be lost on its way, and a member
//! can stop for seconds before it reads an answer (a pause of its process).
//! All are in the contract of
//! [`Journal`]: [`CallError::Unknown`] says nothing about the call, and no
//! call has a time limit for its caller. The line makes them frequent, so
//! each seed meets the writes that wait, and the outcomes that a checkpoint
//! of another writer passes. Once the attacks stop ([`Event::Finish`]) it passes
//! every call on, but in the quiet tail
//! some members get no answer to any transfer, any truncate or any checkpoint
//! write of their turn, as when the journal answers more slowly than the
//! member waits. With many writers, such a checkpoint write can also land only
//! after some more reads of the member. In some seeds every member writes one
//! record of a run at a time and gets no answer to any: the slowest run that
//! the line can make.
//! The line also loses one transfer on its way in the turn of some members, and
//! the first read of the floor after a truncate with no answer.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use moonpool_sim::{
    RandomProvider, SimContext, SimRandomProvider, SimTimeProvider, TimeProvider, swarm_op_enabled,
};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::record::Record;

use crate::event::{Event, MemberId, Registry};
use crate::member::Limits;

/// The swarm ids of the faults of the line, after the ids of the moves
/// ([`crate::member`]).
const LOSE: u8 = 12;
const HALT: u8 = 13;
const DROP: u8 = 14;
const LOSE_READ: u8 = 15;

/// The odds that the answer of a write of a checkpoint run is lost: a
/// member writes few of them.
const LOSE_CHECKPOINT: f64 = 0.3;

/// The odds that the answer of a truncate is lost, that of the read of the
/// floor after a truncate with no answer, that of a set leader, and that of
/// the first read after a win: a member makes few of these calls too.
const LOSE_TRUNCATE: f64 = 0.7;
const LOSE_FLOOR: f64 = 0.5;
const LOSE_LEADER: f64 = 0.4;
const LOSE_FOLD: f64 = 0.7;

/// The odds that the answer of a copy of a write that landed is lost: only a
/// read then tells the member, which another writer may have replaced.
const LOSE_COPY: f64 = 0.6;

/// The longest stop of a member after a write. It ends before that when
/// another member took the writer, wrote a checkpoint and truncated
/// ([`crate::member`]).
const STOP: Duration = Duration::from_secs(8);

/// The odds of such a stop between two writes of one checkpoint run, on a
/// journal with many writers: a member writes few of them.
const STOP_INSIDE: f64 = 0.4;

/// The odds that a member waits before a checkpoint run, between two writes of
/// one, or before it takes the writer, and the longest wait, in milliseconds.
/// On a journal with many writers, the records of the other members land before
/// the run and inside it then. With one writer, the earlier writer still writes.
const SPLIT: f64 = 0.8;
const SPLIT_MS: u64 = 400;

/// A checkpoint write that lands late lands after fewer reads than this. The
/// reads that are under way at once count as one ([`Round`]), and a member
/// reads two times from one group of checkpoint writes to the next.
const LATE_READS: u8 = 6;

/// The time between two looks of a stopped member at the event stream.
const POLL: Duration = Duration::from_millis(100);

/// One read that is under way.
struct Round<'a> {
    under_way: &'a AtomicUsize,
    /// No other read was under way when it began.
    first: bool,
}

impl<'a> Round<'a> {
    fn new(under_way: &'a AtomicUsize) -> Self {
        Self {
            under_way,
            first: under_way.fetch_add(1, Ordering::Relaxed) == 0,
        }
    }
}

impl Drop for Round<'_> {
    fn drop(&mut self) {
        self.under_way.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The journal of a member, behind a line that loses answers.
pub struct Line<J> {
    inner: J,
    /// How many reads are under way.
    reading: AtomicUsize,
    me: MemberId,
    random: SimRandomProvider,
    time: SimTimeProvider,
    registry: Registry,
    /// The odds that the answer of the write of a command is lost.
    lose: f64,
    /// The odds that a write never reaches the journal.
    drop: f64,
    /// The odds that the answer of a read is lost.
    lose_read: f64,
    /// The odds that the member stops before it reads the answer of a
    /// write.
    stop: f64,
    /// The most records of one write of a checkpoint run: a larger one is
    /// too large. `None` for the limit of the journal alone.
    part: Option<usize>,
    /// Whether the line loses the answer of each [`Late`] call in the turn
    /// of the member.
    late: [bool; 3],
    /// Whether the line still loses the read of the floor after a truncate
    /// with no answer in the turn of the member. It loses one: the member
    /// truncates again and reads the floor then.
    late_floor: AtomicBool,
    /// Whether the line still loses a transfer on its way in the turn of the
    /// member. It loses one: the next copy lands.
    drops_transfer: AtomicBool,
    /// Whether the last write or truncate got no answer.
    silent: AtomicBool,
    /// Whether a checkpoint write in the turn of the member lands only after
    /// one or more reads of the member, on a journal with many writers.
    lands_late: bool,
    /// The write limits of the journal: a handle refuses a write above them
    /// itself, so the line never loses one.
    limits: Limits,
    /// A foreign program writes on this line now, not the member.
    foreign: AtomicBool,
    seen: Mutex<Seen>,
}

/// The calls whose answers in the turn of a member can all be lost, as when
/// the journal answers each one later than the member waits.
#[derive(Clone, Copy)]
enum Late {
    /// The write of a transfer.
    Transfer,
    /// The write of a checkpoint run.
    Checkpoint,
    /// A truncate.
    Truncate,
}

/// What the line remembers of the calls of its member.
#[derive(Default)]
struct Seen {
    /// The last write that the line lost on its way.
    dropped: Option<(LeaderUuid, Seq)>,
    /// The leader that won and whose answer the line lost, until it writes.
    won: Option<LeaderUuid>,
    /// The last call was a win: the next read folds what the earlier writer
    /// wrote while the member took the writer.
    just_won: bool,
    /// The last call was a truncate with no answer: the next read learns the
    /// floor.
    floor_unknown: bool,
    /// Every leader that wrote.
    wrote: Vec<LeaderUuid>,
    /// The line lost a write of a checkpoint run, or its answer, and no
    /// other run began.
    cut: bool,
    /// The checkpoint writes that did not land yet, each one with the reads
    /// that come before it.
    on_their_way: Vec<(u8, Vec<Value>)>,
}

impl Seen {
    /// The writes that land after this read, or all of them when `last`.
    fn landing(&mut self, last: bool) -> Vec<Vec<Value>> {
        for (reads, _) in &mut self.on_their_way {
            *reads = if last { 0 } else { *reads - 1 };
        }
        self.on_their_way
            .extract_if(.., |(reads, _)| *reads == 0)
            .map(|(_, records)| records)
            .collect()
    }
}

impl<J: Journal> Line<J> {
    /// The journal `inner` of member `me`, behind a line whose odds the seed
    /// draws. Half of the members can write only one or two records of a
    /// checkpoint run at a time, as with a small write limit: the smallest
    /// run holds three. With `slowest_runs`, a member writes one at a time, and
    /// in its turn none of these writes gets an answer.
    pub fn new(
        inner: J,
        me: MemberId,
        limits: Limits,
        slowest_runs: bool,
        ctx: &SimContext,
    ) -> Self {
        let random = ctx.random().clone();
        let odds = |id: u8, most: f64| {
            if swarm_op_enabled(id) {
                most * random.random::<f64>()
            } else {
                0.0
            }
        };
        // Every seed stops some members: only a checkpoint that passes a
        // command in such a stop makes its outcome jump.
        let (lose, stop) = (odds(LOSE, 0.6), 0.05 + odds(HALT, 0.6));
        let drop = odds(DROP, 0.3);
        let lose_read = odds(LOSE_READ, 0.1);
        let mut part = random
            .random_bool(0.5)
            .then(|| random.random_range(1..3usize));
        let mut late = [(); 3].map(|()| random.random_bool(0.5));
        if slowest_runs {
            part = Some(1);
            late[Late::Checkpoint as usize] = true;
        }
        Self {
            inner,
            reading: AtomicUsize::new(0),
            me,
            late,
            late_floor: AtomicBool::new(true),
            drops_transfer: AtomicBool::new(random.random_bool(0.5)),
            silent: AtomicBool::new(false),
            lands_late: random.random_bool(0.5) || slowest_runs,
            random,
            time: ctx.time().clone(),
            registry: Registry::of(ctx.state()),
            lose,
            stop,
            drop,
            lose_read,
            part,
            limits,
            foreign: AtomicBool::new(false),
            seen: Mutex::default(),
        }
    }

    /// Says whether a foreign program writes on this line from now on. Its
    /// writes count as no move of the member.
    pub fn set_foreign(&self, foreign: bool) {
        self.foreign.store(foreign, Ordering::Relaxed);
    }

    /// The most records of one write that holds no command first, under the
    /// limit of the journal.
    pub fn part(&self) -> usize {
        let records = self.limits.records;
        self.part.map_or(records, |part| part.min(records))
    }

    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Remembers a write of `leader`. A leader that writes after the line
    /// lost the answer of its win learned later that it won.
    fn writes(&self, leader: LeaderUuid) {
        if leader == LeaderUuid::UNSET {
            return;
        }
        let mut seen = self.seen();
        if seen.won == Some(leader) {
            seen.won = None;
            self.registry.record(Event::Count("lead found again"));
        }
        if !seen.wrote.contains(&leader) {
            seen.wrote.push(leader);
        }
    }

    /// Is a write of `records` inside the limits of the journal?
    fn fits(&self, records: &[Value]) -> bool {
        let bytes: usize = records.iter().map(|record| record.as_bytes().len()).sum();
        records.len() <= self.limits.records && bytes <= self.limits.bytes
    }

    /// Waits up to [`SPLIT_MS`] with odds [`SPLIT`], so the other members act
    /// in between. The line does it also while another member stops, and in
    /// the turn of its member: the wait is short.
    async fn wait(&self) {
        let phase = self.registry.phase();
        let acts = !phase.quiet || phase.turn == Some(self.me);
        if acts && self.random.random_bool(SPLIT) {
            let wait = Duration::from_millis(self.random.random_range(1..SPLIT_MS));
            let _ = self.time.sleep(wait).await;
        }
    }

    /// `answer`, or no answer when a fault with `odds` strikes: the journal
    /// took the call.
    fn or_lost<T>(&self, answer: Result<T, CallError>, odds: f64) -> Result<T, CallError> {
        if answer.is_ok() && self.strikes(odds) {
            return Err(CallError::Unknown);
        }
        answer
    }

    /// The checkpoint writes `landing` reach the journal. No one waits for
    /// another.
    async fn land(&self, landing: Vec<Vec<Value>>) {
        let writes = landing
            .into_iter()
            .map(|records| self.inner.write(LeaderUuid::UNSET, Seq(0), records));
        for landed in futures::future::join_all(writes).await {
            if landed.is_ok() {
                self.registry
                    .record(Event::Count("checkpoint write landed after a read"));
            }
        }
    }

    /// Does the member get no answer to this call of its turn?
    fn is_late(&self, call: Late) -> bool {
        self.late[call as usize] && self.registry.phase().turn == Some(self.me)
    }

    /// Does the fault `once` strike this call of the turn of the member? It
    /// strikes one call.
    fn strikes_once(&self, once: &AtomicBool) -> bool {
        self.registry.phase().turn == Some(self.me) && once.swap(false, Ordering::Relaxed)
    }

    /// Did the last write or truncate get no answer?
    pub fn is_silent(&self) -> bool {
        self.silent.load(Ordering::Relaxed)
    }

    /// Keeps whether `answer`, of a write or a truncate, is none, and gives
    /// it back.
    fn heard<T>(&self, answer: Result<T, CallError>) -> Result<T, CallError> {
        let silent = matches!(answer, Err(CallError::Unknown));
        self.silent.store(silent, Ordering::Relaxed);
        answer
    }

    /// Does a fault with `odds` strike now? One member stops at a time, and
    /// the line of the others works then: one of them can take over.
    fn strikes(&self, odds: f64) -> bool {
        let phase = self.registry.phase();
        !phase.finishes && phase.stopped.is_none() && self.random.random_bool(odds)
    }
}

impl<J: Journal> Journal for Line<J> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        let first = records.first().and_then(|record| Record::decode(record));
        let is_command = matches!(first, Some(Record::Command(_)));
        let goes_on = matches!(first, Some(Record::Chunk { .. } | Record::End { .. }));
        if !is_command && self.part.is_some_and(|most| records.len() > most) {
            return Err(CallError::TooLarge);
        }
        let run_goes_on = matches!(
            records.last().and_then(|record| Record::decode(record)),
            Some(Record::Begin { .. } | Record::Chunk { .. })
        );
        self.writes(leader);
        self.seen().just_won = false;
        self.seen().floor_unknown = false;
        let own_run = !is_command && !self.foreign.load(Ordering::Relaxed);
        if let Some(Record::Begin { covers_up_to }) = first
            && own_run
        {
            if leader != LeaderUuid::UNSET && covers_up_to > seq {
                self.registry
                    .record(Event::Count("checkpoint of a deposed member that read on"));
            }
            self.seen().cut = false;
            // The commands of others land between the position that the run
            // covers and its first record.
            self.wait().await;
        }
        let drops = self.fits(&records)
            && (self.strikes(self.drop) || (is_command && self.strikes_once(&self.drops_transfer)));
        if drops {
            let mut seen = self.seen();
            seen.cut |= own_run;
            seen.dropped = Some((leader, seq));
            return self.heard(Err(CallError::Unknown));
        }
        if self.lands_late
            && leader == LeaderUuid::UNSET
            && !is_command
            && self.fits(&records)
            && self.is_late(Late::Checkpoint)
        {
            let mut seen = self.seen();
            seen.cut = true;
            let reads = self.random.random_range(1..LATE_READS);
            seen.on_their_way.push((reads, records));
            return self.heard(Err(CallError::Unknown));
        }
        let answer = self.inner.write(leader, seq, records).await;
        let landed = matches!(&answer, Ok(written) if !written.duplicate);
        let settles = landed
            && leader != LeaderUuid::UNSET
            && self
                .seen()
                .dropped
                .take_if(|write| *write == (leader, seq))
                .is_some();
        if settles {
            self.registry
                .record(Event::Count("settled a write that had not landed"));
        } else if goes_on && own_run && landed && std::mem::take(&mut self.seen().cut) {
            self.registry
                .record(Event::Count("checkpoint went on after a lost answer"));
        }
        if run_goes_on && answer.is_ok() {
            self.wait().await;
        }
        // A handle refuses a record above its limit itself: no answer of the
        // journal is lost.
        let lost = match &answer {
            Err(CallError::TooLarge) => false,
            Ok(written) if written.duplicate && self.strikes(LOSE_COPY) => true,
            _ if is_command => self.strikes(self.lose) || self.is_late(Late::Transfer),
            _ => self.strikes(LOSE_CHECKPOINT) || self.is_late(Late::Checkpoint),
        };
        if lost {
            self.seen().cut |= own_run;
            return self.heard(Err(CallError::Unknown));
        }
        let inside = run_goes_on && answer.is_ok() && leader == LeaderUuid::UNSET;
        if self.strikes(if inside { STOP_INSIDE } else { self.stop }) {
            self.registry.record(Event::Stopped(self.me));
            let end = self.time.now() + STOP;
            while self.registry.phase().stopped == Some(self.me) && self.time.now() < end {
                // The sleep fails only when the process stops, which drops
                // this future.
                let _ = self.time.sleep(POLL).await;
            }
            self.registry.record(Event::Resumed(self.me));
        }
        self.heard(answer)
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        let round = Round::new(&self.reading);
        let answer = self.inner.read(from, max).await;
        let landing = if round.first {
            self.seen().landing(false)
        } else {
            Vec::new()
        };
        self.land(landing).await;
        let is_first = round.first;
        drop(round);
        // The loss of a read ahead changes nothing for the member.
        let (just_won, floor_unknown) = if is_first {
            let mut seen = self.seen();
            (
                std::mem::take(&mut seen.just_won),
                std::mem::take(&mut seen.floor_unknown),
            )
        } else {
            (false, false)
        };
        let odds = if just_won {
            LOSE_FOLD
        } else if floor_unknown {
            LOSE_FLOOR
        } else {
            self.lose_read
        };
        if floor_unknown && answer.is_ok() && self.strikes_once(&self.late_floor) {
            return Err(CallError::Unknown);
        }
        self.or_lost(answer, odds)
    }

    async fn set_leader(
        &self,
        new: Option<LeaderUuid>,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        if new.is_some_and(|new| self.seen().wrote.contains(&new)) {
            let why = format!("a program leads again with {new:?}, which wrote before");
            self.registry.record(Event::Broken(self.me, why));
        }
        // The earlier writer goes on while this member takes its place.
        self.wait().await;
        let answer = self.inner.set_leader(new, old).await;
        let won = answer.is_ok();
        let answer = self.or_lost(answer, LOSE_LEADER);
        if won {
            let mut seen = self.seen();
            seen.won = new.filter(|_| answer.is_err());
            seen.just_won = answer.is_ok();
        }
        answer
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        // The truncate ends the turn: nothing lands after it.
        let landing = self.seen().landing(true);
        self.land(landing).await;
        let answer = self.inner.truncate(leader, up_to, seen).await;
        let answer = if self.is_late(Late::Truncate) {
            Err(CallError::Unknown)
        } else {
            self.or_lost(answer, LOSE_TRUNCATE)
        };
        self.seen().floor_unknown = matches!(answer, Err(CallError::Unknown));
        self.heard(answer)
    }
}
