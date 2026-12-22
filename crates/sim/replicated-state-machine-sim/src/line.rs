//! The line between a member and its handle. A call can end with no answer
//! after the journal took it, and a member can stop for seconds before it
//! reads an answer (a pause of its process). Both are in the contract of
//! [`Journal`]: [`CallError::Unknown`] says nothing about the write, and no
//! call has a time limit for its caller. The line makes them frequent, so
//! each seed meets the writes that wait, and the outcomes that a checkpoint
//! of another writer passes. In the quiet tail it passes every call on, but
//! some members get no answer to the first transfer and to the first
//! checkpoint write of their turn, as when the journal answers more slowly
//! than the member waits.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use journal_sim::operation::Writers;
use moonpool_sim::{
    RandomProvider, SimContext, SimRandomProvider, SimTimeProvider, TimeProvider, swarm_op_enabled,
};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::record::Record;

use crate::event::{Event, MemberId, Registry};

/// The swarm ids of the two faults of the line, after the ids of the moves
/// ([`crate::member`]).
const LOSE: u8 = 12;
const HALT: u8 = 13;

/// The odds that the answer of a write of a checkpoint run is lost: a
/// member writes few of them.
const LOSE_CHECKPOINT: f64 = 0.3;

/// The same on a journal with many writers, for each write of a run before
/// its last one. A run goes in many writes there, and nothing sends a lost
/// one again: with the odds above few runs would end.
const LOSE_PART: f64 = 0.1;

/// The longest stop of a member after a write. It ends before that when
/// another member took the writer, wrote a checkpoint and truncated
/// ([`crate::member`]).
const STOP: Duration = Duration::from_secs(8);

/// The odds that a member waits between two writes of one checkpoint run,
/// and the longest wait, in milliseconds. On a journal with many writers,
/// the records of the other members land inside the run then.
const SPLIT: f64 = 0.8;
const SPLIT_MS: u64 = 400;

/// The time between two looks of a stopped member at the event stream.
const POLL: Duration = Duration::from_millis(100);

/// The journal of a member, behind a line that loses answers.
pub struct Line<J> {
    inner: J,
    me: MemberId,
    random: SimRandomProvider,
    time: SimTimeProvider,
    registry: Registry,
    /// The odds that the answer of the write of a command is lost.
    lose: f64,
    /// The odds that the member stops before it reads the answer of a
    /// write.
    stop: f64,
    /// The odds that the answer of a write of a run before its last one is
    /// lost.
    lose_part: f64,
    /// The most records of one write of a checkpoint run: a larger one is
    /// too large. `None` for the limit of the journal alone.
    part: Option<usize>,
    /// Whether the line still loses an answer in the turn of the member:
    /// that of a transfer, and that of a write of a checkpoint run.
    late: [AtomicBool; 2],
}

impl<J: Journal> Line<J> {
    /// The journal `inner` of member `me`, behind a line whose odds the seed
    /// draws. On a journal with many writers (`writers`), half of the
    /// members can write only a few records of a checkpoint run at a time,
    /// as with a small write limit.
    pub fn new(inner: J, me: MemberId, writers: Writers, ctx: &SimContext) -> Self {
        let random = ctx.random().clone();
        let odds = |id: u8, most: f64| {
            if swarm_op_enabled(id) {
                most * random.random::<f64>()
            } else {
                0.0
            }
        };
        let (lose, stop) = (odds(LOSE, 0.6), odds(HALT, 0.6));
        let part = (writers == Writers::Many && random.random_bool(0.5))
            .then(|| random.random_range(1..4usize));
        let lose_part = match writers {
            Writers::One => LOSE_CHECKPOINT,
            Writers::Many => LOSE_PART,
        };
        let late = [(); 2].map(|()| AtomicBool::new(random.random_bool(0.5)));
        Self {
            inner,
            me,
            late,
            random,
            time: ctx.time().clone(),
            registry: Registry::of(ctx.state()),
            lose,
            stop,
            lose_part,
            part,
        }
    }

    /// The most records of one write that holds no command first, under the
    /// limit `records` of the journal.
    pub fn part(&self, records: usize) -> usize {
        self.part.map_or(records, |part| part.min(records))
    }

    /// Does the member get no answer to this write of its turn, a transfer
    /// or a write of a checkpoint run? Once for each of the two.
    fn is_late(&self, is_command: bool) -> bool {
        self.registry.phase().turn == Some(self.me)
            && self.late[usize::from(is_command)].swap(false, Ordering::Relaxed)
    }

    /// Does a fault with `odds` strike now? One member stops at a time, and
    /// the line of the others works then: one of them can take over.
    fn strikes(&self, odds: f64) -> bool {
        let phase = self.registry.phase();
        !phase.quiet && phase.stopped.is_none() && self.random.random_bool(odds)
    }
}

impl<J: Journal> Journal for Line<J> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        let is_command = matches!(
            records.first().and_then(|record| Record::decode(record)),
            Some(Record::Command(_))
        );
        if !is_command && self.part.is_some_and(|most| records.len() > most) {
            return Err(CallError::TooLarge);
        }
        let run_goes_on = matches!(
            records.last().and_then(|record| Record::decode(record)),
            Some(Record::Begin { .. } | Record::Chunk { .. })
        );
        let answer = self.inner.write(leader, seq, records).await;
        if run_goes_on && answer.is_ok() && self.strikes(SPLIT) {
            let wait = Duration::from_millis(self.random.random_range(1..SPLIT_MS));
            let _ = self.time.sleep(wait).await;
        }
        // A handle refuses a record above its limit itself: no answer of the
        // journal is lost.
        let lose = if is_command {
            self.lose
        } else if run_goes_on {
            self.lose_part
        } else {
            LOSE_CHECKPOINT
        };
        if !matches!(answer, Err(CallError::TooLarge))
            && (self.strikes(lose) || self.is_late(is_command))
        {
            return Err(CallError::Unknown);
        }
        if self.strikes(self.stop) {
            self.registry.record(Event::Stopped(self.me));
            let end = self.time.now() + STOP;
            while self.registry.phase().stopped == Some(self.me) && self.time.now() < end {
                // The sleep fails only when the process stops, which drops
                // this future.
                let _ = self.time.sleep(POLL).await;
            }
            self.registry.record(Event::Resumed(self.me));
        }
        answer
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        self.inner.read(from, max).await
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.inner.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.inner.truncate(leader, up_to, seen).await
    }
}
