//! The planted breaks: a thin wrapper around the journal of a member that
//! breaks one rule. A judge must turn red on each one. With no break, the
//! wrapper passes every call on.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, PoisonError};

use moonpool_sim::{RandomProvider, SimContext, SimRandomProvider};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::record::Record;

use crate::event::{Event, MemberId, Registry};
use crate::reading::Reading;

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
    /// A new member reads each command between the floor and the checkpoint
    /// run for it as garbage, as a fold that starts at the run. The judge of
    /// agreement turns red.
    LostBeforeRun,
    /// A checkpoint forgets the last transfer
    /// ([`Ledger::new`](crate::ledger::Ledger::new)). A member that starts
    /// from the run misses it: the judge `once` turns red.
    LossyCheckpoint,
    /// A write with no answer goes again at the end of the journal, not at
    /// its first position: it lands two times. The judge `once` turns red.
    BlindResend,
    /// A write with no answer counts as landed and never goes again. The
    /// judge of the contract turns red: a write that was lost on its way has
    /// no outcome to read.
    AssumesLanded,
    /// A member leads again with the uuid that it won and wrote with before
    /// ([`crate::member`]). The judge of the contract turns red.
    LeadsAgain,
    /// The ledger of a journal with many writers does not know a transfer by
    /// its id ([`Ledger::by_id`](crate::ledger::Ledger::by_id)): a proposal
    /// that goes again applies two times. The judge `once` turns red.
    ForgetsIds,
    /// A member whose truncate is refused while a write waits forgets the
    /// write ([`crate::member`]). The judge of the contract turns red: the
    /// member then settles nothing.
    ForgetsWaiting,
    /// A member forgets the checkpoint run whose write got no answer, and
    /// writes a new one ([`crate::member`]). The judge `converge` turns red:
    /// a member that gets no answer to any write of its checkpoint never ends
    /// it.
    ForgetsRun,
    /// A member has one call under way at a time, and a write of a
    /// checkpoint run that gets no answer holds the next ones back until the
    /// member read. The judge `converge` turns red: where a run is many
    /// writes and no one gets an answer, each pass over the journal lands one
    /// of them, and the run does not end in time.
    OneCallAtATime,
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
    /// The writes with no answer of [`Break::BlindResend`] and
    /// [`Break::AssumesLanded`].
    lost: Mutex<Vec<(Seq, Vec<Value>)>>,
    reading: Mutex<Reading>,
    /// For [`Break::OneCallAtATime`]: the call under way, and whether a
    /// write got no answer since the last read.
    call: futures::lock::Mutex<bool>,
    /// The orders of the runs that the member took, by the position that each
    /// one covers.
    orders: Mutex<BTreeMap<Seq, BTreeSet<&'static str>>>,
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
            call: futures::lock::Mutex::new(false),
            orders: Mutex::new(BTreeMap::new()),
        }
    }

    /// The journal that the wrapper calls.
    pub fn inner(&self) -> &J {
        &self.inner
    }

    /// The orders of the records of the run that covers up to `covers_up_to`,
    /// once the member took it.
    pub fn orders(&self, covers_up_to: Seq) -> BTreeSet<&'static str> {
        self.orders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&covers_up_to)
            .cloned()
            .unwrap_or_default()
    }

    /// Is `planted` on, for member 0?
    fn on_first(&self, planted: Break) -> bool {
        self.member == 0 && self.on == Some(planted)
    }

    /// Waits for the call before this one, with [`Break::OneCallAtATime`].
    async fn turn(&self) -> Option<futures::lock::MutexGuard<'_, bool>> {
        if self.on == Some(Break::OneCallAtATime) {
            return Some(self.call.lock().await);
        }
        None
    }

    fn lost(&self) -> std::sync::MutexGuard<'_, Vec<(Seq, Vec<Value>)>> {
        self.lost.lock().unwrap_or_else(PoisonError::into_inner)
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
        if let Some(mut silent) = self.turn().await {
            let of_run = !matches!(
                records.first().and_then(|first| Record::decode(first)),
                Some(Record::Command(_))
            );
            if of_run && *silent {
                return Err(CallError::Unknown);
            }
            let answer = self.inner.write(leader, seq, records).await;
            *silent = of_run && answer == Err(CallError::Unknown);
            return answer;
        }
        let write = (seq, records.clone());
        if self.on == Some(Break::AssumesLanded) {
            if self.lost().contains(&write) {
                return Ok(Written {
                    seq,
                    count: records.len() as u64,
                    duplicate: true,
                });
            }
            let answer = self.inner.write(leader, seq, records).await;
            if matches!(answer, Err(CallError::Unknown)) {
                self.lost().push(write);
            }
            return answer;
        }
        if self.on != Some(Break::BlindResend) {
            return self.inner.write(leader, seq, records).await;
        }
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
        let mut turn = self.turn().await;
        if let Some(silent) = &mut turn {
            **silent = false;
        }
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
        let seen = self
            .reading
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .page(&page);
        // The fold takes no such run, so nothing else names it.
        for order in seen.voided {
            self.registry.record(Event::Count(order));
        }
        self.orders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(seen.taken);
        let mut lost = Vec::new();
        if self.on_first(Break::LostInRun) {
            lost.extend(seen.inside);
        }
        if self.on == Some(Break::LostBeforeRun) {
            lost.extend(seen.before);
        }
        for index in lost {
            page.records[index] = Value::from(vec![0]);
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
