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
    /// The orders of the runs that the member read to their end, by the
    /// position that each one covers.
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
            orders: Mutex::new(BTreeMap::new()),
        }
    }

    /// The journal that the wrapper calls.
    pub fn inner(&self) -> &J {
        &self.inner
    }

    /// The orders of the records of the run that covers up to `covers_up_to`,
    /// once the member read it to its end.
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

    fn lost(&self) -> std::sync::MutexGuard<'_, Vec<(Seq, Vec<Value>)>> {
        self.lost.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A command landed inside the run.
const INSIDE: &str = "command inside a checkpoint";
/// Another record landed between the position that the run covers and its
/// first record.
pub(crate) const BEHIND: &str = "checkpoint behind another record";
/// Another run was open at the same time.
const ACROSS: &str = "checkpoint across another one";
/// A new member started from the run, and commands stood before it.
const LATE_START: &str = "new member from a checkpoint behind a command";
/// The run ended after a run for a higher position did.
const OLDER: &str = "end of an older checkpoint";

/// A checkpoint run that the reads of a member are in.
#[derive(Debug, Default)]
struct Open {
    chunks: u64,
    /// The orders of the records that a campaign must make.
    orders: BTreeSet<&'static str>,
}

/// The checkpoint runs that a member reads, over its pages.
#[derive(Default)]
struct Reading {
    /// The first position that no read gave yet.
    next: u64,
    /// The open runs, by the position that each one covers.
    open: BTreeMap<Seq, Open>,
    /// The highest position that a whole run covers.
    last: Option<Seq>,
    /// The floor where the reads started, until the run for it begins, and
    /// whether a command landed before that.
    floor: Option<(Seq, bool)>,
}

/// What a page holds.
#[derive(Default)]
struct Seen {
    /// The indexes of the commands inside a run of a member.
    inside: Vec<usize>,
    /// The indexes of the commands between the floor where the reads started
    /// and the run for it.
    before: Vec<usize>,
    /// The runs that ended, each one with its orders.
    ended: Vec<(Seq, BTreeSet<&'static str>)>,
}

impl Reading {
    /// Reads `page`.
    fn page(&mut self, page: &Page) -> Seen {
        if page.from.0 > self.next {
            self.open.clear();
            self.floor = Some((page.from, false));
        }
        let mut seen = Seen::default();
        for (index, (at, record)) in (page.from.0..).zip(&page.records).enumerate() {
            if at < self.next {
                continue;
            }
            self.next = at + 1;
            match Record::decode(record) {
                Some(Record::Begin { covers_up_to }) if covers_up_to.0 <= at => {
                    self.begin(covers_up_to, at);
                }
                // The run of a program that is no member holds no state.
                Some(Record::Chunk {
                    covers_up_to,
                    bytes,
                }) if bytes == NO_STATE => {
                    self.open.remove(&covers_up_to);
                }
                Some(Record::Chunk { covers_up_to, .. }) => {
                    if let Some(open) = self.open.get_mut(&covers_up_to) {
                        open.chunks += 1;
                    }
                }
                Some(Record::Command(_)) => {
                    if let Some((_, command)) = &mut self.floor {
                        *command = true;
                        seen.before.push(index);
                    }
                    if !self.open.is_empty() {
                        seen.inside.push(index);
                    }
                    for open in self.open.values_mut() {
                        open.orders.insert(INSIDE);
                    }
                }
                Some(Record::End {
                    covers_up_to,
                    chunks,
                    ..
                }) => {
                    if let Some(mut open) = self.open.remove(&covers_up_to)
                        && open.chunks == chunks
                    {
                        if self.last > Some(covers_up_to) {
                            open.orders.insert(OLDER);
                        }
                        self.last = self.last.max(Some(covers_up_to));
                        seen.ended.push((covers_up_to, open.orders));
                    }
                }
                _ => {}
            }
        }
        seen
    }

    /// The run for `covers` begins at `at`.
    fn begin(&mut self, covers: Seq, at: u64) {
        let mut open = Open::default();
        if covers.0 < at {
            open.orders.insert(BEHIND);
        }
        if let Some((floor, command)) = self.floor
            && floor == covers
        {
            if command {
                open.orders.insert(LATE_START);
            }
            self.floor = None;
        }
        self.open.remove(&covers);
        if !self.open.is_empty() {
            open.orders.insert(ACROSS);
        }
        for other in self.open.values_mut() {
            other.orders.insert(ACROSS);
        }
        self.open.insert(covers, open);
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
        let seen = self
            .reading
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .page(&page);
        // The fold takes no such run, so nothing else names it.
        if seen.ended.iter().any(|(_, orders)| orders.contains(OLDER)) {
            self.registry.record(Event::Count(OLDER));
        }
        self.orders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(seen.ended);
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
