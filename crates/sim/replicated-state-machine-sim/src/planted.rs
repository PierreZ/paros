//! The planted breaks: a thin wrapper around the journal of a member that
//! breaks one rule. A judge must turn red on each one. With no break, the
//! wrapper passes every call on.

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use moonpool_sim::{RandomProvider, SimContext, SimRandomProvider};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::record::Record;

use crate::event::{MemberId, Registry};
use crate::foreign::NO_STATE;

/// A planted break.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Break {
    /// Member 0 reads some commands as garbage, so its fold misses them.
    /// The judge of agreement turns red.
    LostCommand,
    /// Member 0 reads each command that landed inside a checkpoint run as
    /// garbage, as a fold that drops such a command. The judge of agreement
    /// turns red.
    LostInRun,
    /// A checkpoint forgets the last transfer
    /// ([`Ledger::new`](crate::ledger::Ledger::new)). Every fold takes the
    /// run, so every member forgets it: the judge `once` turns red.
    LossyCheckpoint,
    /// A write with no answer goes again at the end of the journal, not at
    /// its first position: it lands two times. The judge `once` turns red.
    BlindResend,
    /// The ledger of a journal with many writers does not know a transfer by
    /// its id ([`Ledger::by_id`](crate::ledger::Ledger::by_id)): a proposal
    /// that goes again applies two times. The judge `once` turns red.
    ForgetsIds,
    /// A member whose truncate is refused while a write waits forgets the
    /// write ([`crate::member`]). The judge of the contract turns red: the
    /// member then settles nothing.
    ForgetsWaiting,
    /// Some reads of member 0 say that the journal ends where the read
    /// starts. The judge `fresh` turns red.
    StaleRead,
    /// A truncate goes one record too far, into the checkpoint run. The
    /// judge of the contract turns red: no new member can start.
    TruncateIntoRun,
    /// Member 0 gets no answer to its reads once the faults stop. The judge
    /// `converge` turns red.
    Deaf,
}

/// The journal of a member, with a planted break or none.
pub struct Planted<J> {
    inner: J,
    on: Option<Break>,
    member: MemberId,
    random: SimRandomProvider,
    registry: Registry,
    /// The writes that [`Break::BlindResend`] took and answered unknown.
    lost: Mutex<Vec<(Seq, Vec<Value>)>>,
    reading: Mutex<Reading>,
    /// The positions that the read runs with a command inside them cover.
    mixed: Mutex<BTreeSet<Seq>>,
}

impl<J: Journal> Planted<J> {
    /// The journal `inner` as `member` calls it.
    pub fn new(inner: J, planted: Option<Break>, member: MemberId, ctx: &SimContext) -> Self {
        Self {
            inner,
            on: planted,
            member,
            random: ctx.random().clone(),
            registry: Registry::of(ctx.state()),
            lost: Mutex::new(Vec::new()),
            reading: Mutex::new(Reading::default()),
            mixed: Mutex::new(BTreeSet::new()),
        }
    }

    /// The journal that the wrapper calls.
    pub fn inner(&self) -> &J {
        &self.inner
    }

    /// Did a command land inside the run that covers up to `covers_up_to`?
    /// The answer for a run that the member read to its end.
    pub fn is_mixed(&self, covers_up_to: Seq) -> bool {
        self.mixed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&covers_up_to)
    }

    /// Is `planted` on, for member 0?
    fn on_first(&self, planted: Break) -> bool {
        self.member == 0 && self.on == Some(planted)
    }

    fn lost(&self) -> std::sync::MutexGuard<'_, Vec<(Seq, Vec<Value>)>> {
        self.lost.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The checkpoint run that the reads of a member are in, over its pages.
#[derive(Default)]
struct Reading {
    /// The first position that no read gave yet.
    next: u64,
    /// The position that the open run covers, and whether a command landed
    /// inside the run: on a journal with many writers, another member wrote
    /// it between two writes of the run.
    open: Option<(Seq, bool)>,
}

impl Reading {
    /// Reads `page`: the indexes of its commands inside a run of a member,
    /// and the position that a run with a command inside it covers, for each
    /// such run that ended.
    fn page(&mut self, page: &Page) -> (Vec<usize>, Vec<Seq>) {
        if page.from.0 > self.next {
            self.open = None;
        }
        let (mut inside, mut ended) = (Vec::new(), Vec::new());
        for (index, (at, record)) in (page.from.0..).zip(&page.records).enumerate() {
            if at < self.next {
                continue;
            }
            self.next = at + 1;
            match (Record::decode(record), &mut self.open) {
                (Some(Record::Begin { covers_up_to }), open) if covers_up_to.0 == at => {
                    *open = Some((covers_up_to, false));
                }
                // The run of a program that is no member holds no state.
                (Some(Record::Chunk { bytes, .. }), open) if bytes == NO_STATE => *open = None,
                (Some(Record::Command(_)), Some((_, command))) => {
                    *command = true;
                    inside.push(index);
                }
                (Some(Record::End { covers_up_to, .. }), open) => {
                    if let Some((covers, command)) = *open
                        && covers == covers_up_to
                    {
                        if command {
                            ended.push(covers);
                        }
                        *open = None;
                    }
                }
                _ => {}
            }
        }
        (inside, ended)
    }
}

/// How often a break that is not on every call strikes.
const ODDS: f64 = 0.3;

impl<J: Journal> Journal for Planted<J> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        if self.on != Some(Break::BlindResend) {
            return self.inner.write(leader, seq, records).await;
        }
        let write = (seq, records.clone());
        if self.lost().contains(&write) {
            let end = self.inner.read(seq, 1).await?.view.next_seq;
            return self.inner.write(leader, end, records).await;
        }
        let written = self.inner.write(leader, seq, records).await?;
        if self.random.random_bool(ODDS) {
            self.lost().push(write);
            return Err(CallError::Unknown);
        }
        Ok(written)
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        if self.on_first(Break::Deaf) && self.registry.phase().quiet {
            return Err(CallError::Unknown);
        }
        let mut page = self.inner.read(from, max).await?;
        if self.on_first(Break::StaleRead)
            && !page.records.is_empty()
            && self.random.random_bool(ODDS)
        {
            page.records.clear();
            page.view.next_seq = from;
        }
        if self.on_first(Break::LostCommand) {
            for (at, record) in (page.from.0..).zip(&mut page.records) {
                if at % 8 == 3 && matches!(Record::decode(record), Some(Record::Command(_))) {
                    *record = Value::from(vec![0]);
                }
            }
        }
        let (inside, ended) = self
            .reading
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .page(&page);
        self.mixed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(ended);
        if self.on_first(Break::LostInRun) {
            for index in inside {
                page.records[index] = Value::from(vec![0]);
            }
        }
        Ok(page)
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
        let past = u64::from(self.on == Some(Break::TruncateIntoRun));
        self.inner.truncate(leader, Seq(up_to.0 + past), seen).await
    }
}
