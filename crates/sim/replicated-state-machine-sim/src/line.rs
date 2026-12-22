//! The line between a member and its handle. A call can end with no answer
//! after the journal took it, and a member can stop for seconds before it
//! reads an answer (a pause of its process). Both are in the contract of
//! [`Journal`]: [`CallError::Unknown`] says nothing about the write, and no
//! call has a time limit for its caller. The line makes them frequent, so
//! each seed meets the writes that wait, and the outcomes that a checkpoint
//! of another writer passes. In the quiet tail it passes every call on.

use std::time::Duration;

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

/// The longest stop of a member after a write. It ends before that when
/// another member took the writer, wrote a checkpoint and truncated
/// ([`crate::member`]).
const STOP: Duration = Duration::from_secs(8);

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
}

impl<J: Journal> Line<J> {
    /// The journal `inner` of member `me`, behind a line whose odds the seed draws.
    pub fn new(inner: J, me: MemberId, ctx: &SimContext) -> Self {
        let random = ctx.random().clone();
        let odds = |id: u8, most: f64| {
            if swarm_op_enabled(id) {
                most * random.random::<f64>()
            } else {
                0.0
            }
        };
        let (lose, stop) = (odds(LOSE, 0.6), odds(HALT, 0.6));
        Self {
            inner,
            me,
            random,
            time: ctx.time().clone(),
            registry: Registry::of(ctx.state()),
            lose,
            stop,
        }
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
        let answer = self.inner.write(leader, seq, records).await;
        // A handle refuses a record above its limit itself: no answer of the
        // journal is lost.
        let lose = if is_command {
            self.lose
        } else {
            LOSE_CHECKPOINT
        };
        if !matches!(answer, Err(CallError::TooLarge)) && self.strikes(lose) {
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
