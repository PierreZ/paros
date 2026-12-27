//! The line between a member, its handle and its registers.
//!
//! It brings the faults that the contract of [`Journal`] allows, more often
//! than the journal below does by itself:
//!
//! - the answer of a write is lost ([`CallError::Unknown`]);
//! - a write is late: its caller gets no answer, and the write lands before
//!   a later call of the member, once;
//! - a write of a checkpoint is slow, so a record of another member lands
//!   first;
//! - a truncate gets no answer, and does nothing;
//! - the member is cut from the journal for a while: no call gets an answer;
//! - the member is blind for a while: its writes land, and no read gets an
//!   answer.
//!
//! [`beats`] has the faults between the member and the registers.
//!
//! Once the attacks stop ([`Event::Finish`]) it passes every call on. It also keeps every record that
//! a read shows, for the judges, and it holds the planted breaks of the
//! journal ([`Break`]).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use moonpool_sim::{
    RandomProvider, SimContext, SimRandomProvider, SimTimeProvider, TimeProvider, swarm_op_enabled,
};
use paros_client::election::Registers;
use paros_client::election::command::Command;
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_protocol::BeatRequest;
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::record::Record;

use crate::event::{Act, Event, Life, MemberId, Registry};
use crate::planted::Break;
use crate::truth::Truth;

mod beats;

use beats::Away;

/// The swarm ids of the faults of the line, after the ids of journal-sim (0
/// to 7).
const LOSE: u8 = 8;
const LATE: u8 = 9;
const SLOW: u8 = 10;
const STUCK: u8 = 11;
const LOSE_BEATS: u8 = 16;

/// How often a late write lands before a call.
const LANDS: f64 = 0.3;

/// The most late writes that wait.
const WAITING: usize = 4;

/// The longest wait of a slow write, in milliseconds.
const SLOW_MS: u64 = 1_000;

/// How long a call of a member that is cut waits before it ends with no
/// answer.
const CUT_CALL: Duration = Duration::from_millis(300);

/// How often a planted break that is not on every call strikes.
const ODDS: f64 = 0.3;

/// The journal and the registers of a member, behind the line.
pub struct Line<J, R> {
    inner: J,
    registers: R,
    me: MemberId,
    planted: Option<Break>,
    random: SimRandomProvider,
    time: SimTimeProvider,
    registry: Registry,
    lose: f64,
    late: f64,
    slow: f64,
    stuck: f64,
    lose_beats: f64,
    /// The writes that land later.
    waiting: Mutex<Vec<Vec<Value>>>,
    /// The member is cut until this time of the world, in milliseconds.
    cut: AtomicU64,
    /// The member is blind until this time of the world, in milliseconds.
    blind: AtomicU64,
    /// The cut from each register.
    away: Vec<Mutex<Away>>,
    /// The last calls of each register, which can come again.
    old: Vec<Mutex<VecDeque<BeatRequest>>>,
    /// The last read that got an answer: when, and the journal that it showed.
    last_read: Mutex<Option<(u64, JournalView)>>,
}

/// What a record of an election asks, in the types of the judges. `life`
/// names the candidate that joins, from its random name and its data.
pub fn act(record: &[u8], life: impl FnOnce(u128, Vec<u8>) -> Life) -> Act {
    let bytes = match Record::decode(record) {
        Some(Record::Command(bytes)) => bytes,
        Some(Record::Begin { covers_up_to }) => {
            return Act::Begin {
                covers: covers_up_to.0,
            };
        }
        Some(Record::End { covers_up_to, .. }) => {
            return Act::End {
                covers: covers_up_to.0,
            };
        }
        _ => return Act::Other,
    };
    match Command::decode(&bytes) {
        Some(Command::Join {
            candidate, data, ..
        }) => Act::Join {
            candidate: candidate.0,
            life: life(candidate.0, data),
        },
        Some(Command::Resign { session }) => Act::Resign {
            session: session.0.0,
        },
        Some(Command::Expire { session, by }) => Act::Expire {
            session: session.0.0,
            by: by.0,
        },
        Some(Command::Hand { session, set }) => Act::Hand {
            session: session.0.0,
            set: set.places().map(|place| 1_u64 << (place % 64)).sum(),
        },
        None => Act::Other,
    }
}

/// [`act`] in the journal of this simulation: the data of a candidate is the
/// number of its life.
fn own_act(record: &[u8]) -> Act {
    act(record, |_, data| {
        data.try_into().map_or(0, u64::from_le_bytes)
    })
}

impl<J: Journal, R: Registers> Line<J, R> {
    /// The journal `inner` and the `registers` of member `me`, behind a line whose odds the seed
    /// draws, with a planted break or none.
    pub fn new(
        (inner, registers): (J, R),
        me: MemberId,
        planted: Option<Break>,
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
        let (lose, late) = (odds(LOSE, 0.3), odds(LATE, 0.3));
        let slow = odds(SLOW, 0.6);
        let lose_beats = odds(LOSE_BEATS, 0.4);
        // On half of the seeds most truncates get no answer, so a leader
        // that writes a checkpoint too often shows.
        let stuck = if swarm_op_enabled(STUCK) {
            0.6 + 0.4 * random.random::<f64>()
        } else {
            0.0
        };
        Self {
            inner,
            old: (0..registers.count()).map(|_| Mutex::default()).collect(),
            away: (0..registers.count()).map(|_| Mutex::default()).collect(),
            registers,
            me,
            planted,
            random,
            time: ctx.time().clone(),
            registry: Registry::of(ctx.state()),
            lose,
            late,
            slow,
            stuck,
            lose_beats,
            waiting: Mutex::default(),
            cut: AtomicU64::new(0),
            blind: AtomicU64::new(0),
            last_read: Mutex::default(),
        }
    }

    /// Cuts the member from the journal for `long`.
    pub fn cut(&self, long: Duration) {
        self.cut.store(self.after(long), Ordering::Relaxed);
    }

    /// Makes the member blind for `long`.
    pub fn blind(&self, long: Duration) {
        self.blind.store(self.after(long), Ordering::Relaxed);
    }

    /// The time of the world after `long`, in milliseconds.
    fn after(&self, long: Duration) -> u64 {
        self.registry.now() + u64::try_from(long.as_millis()).unwrap_or(u64::MAX)
    }

    /// Does a fault that ends at `until` hold now?
    fn holds(&self, until: &AtomicU64) -> bool {
        self.registry.now() < until.load(Ordering::Relaxed) && !self.registry.calm()
    }

    /// The wait of a call that gets no answer.
    async fn no_answer(&self) -> CallError {
        // The sleep fails only when the process stops, which drops this
        // future.
        let _ = self.time.sleep(CUT_CALL).await;
        CallError::Unknown
    }

    fn last_read(&self) -> MutexGuard<'_, Option<(u64, JournalView)>> {
        self.last_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn strikes(&self, odds: f64) -> bool {
        !self.registry.calm() && self.random.random_bool(odds)
    }

    fn waiting(&self) -> MutexGuard<'_, Vec<Vec<Value>>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs before each call: a member that is cut gets no answer, and a
    /// late write can land.
    async fn pass(&self) -> Result<(), CallError> {
        if self.holds(&self.cut) {
            return Err(self.no_answer().await);
        }
        let lands =
            !self.waiting().is_empty() && (self.registry.calm() || self.random.random_bool(LANDS));
        if lands {
            let records = self.waiting().remove(0);
            // Nobody waits for the answer of this write.
            let _ = self.inner.write(LeaderUuid::UNSET, Seq(0), records).await;
            self.registry.record(Event::Count("late write landed"));
        }
        Ok(())
    }

    /// Does a planted break stop the write of `records`?
    fn stopped(&self, records: &[Value]) -> bool {
        let act = records.first().map(|record| own_act(record));
        match self.planted {
            Some(Break::NoExpiry) => matches!(act, Some(Act::Expire { .. })),
            Some(Break::NoNewSet) => matches!(act, Some(Act::Hand { .. })),
            Some(Break::NoneComesBack) => {
                let before = Truth::of(&self.registry.records()).ok();
                let before = before.and_then(|truth| truth.set).unwrap_or(u64::MAX);
                matches!(act, Some(Act::Hand { set, .. }) if set & !before != 0)
            }
            _ => false,
        }
    }

    /// Keeps the records of `page` for the judges.
    fn keep(&self, page: &Page) {
        for (at, record) in (page.from.0..).zip(&page.records) {
            if !self.registry.saw(self.registry.now(), at, own_act(record)) {
                let why = format!("two reads show two records at position {at}");
                self.registry.record(Event::Broken(self.me, why));
            }
        }
        let view = &page.view;
        self.registry
            .journal(self.registry.now(), view.first_seq.0, view.next_seq.0);
    }

    /// Changes `page` as the planted break says.
    fn spoil(&self, page: &mut Page) {
        let first = self.me == 0;
        if first
            && self.planted == Some(Break::StaleRead)
            && !page.records.is_empty()
            && self.random.random_bool(ODDS)
        {
            page.records.clear();
            page.view.next_seq = page.from;
        }
        for (at, record) in (page.from.0..).zip(&mut page.records) {
            let garbage = match (self.planted, own_act(record)) {
                (Some(Break::LostCommand), Act::Begin { .. } | Act::End { .. } | Act::Other) => {
                    false
                }
                (Some(Break::LostCommand), _) => first && at % 8 == 3,
                (
                    Some(Break::BlindToEnds),
                    Act::Resign { .. } | Act::Expire { .. } | Act::Hand { .. },
                ) => at % 2 == 0,
                _ => false,
            };
            if garbage {
                *record = Value::from(vec![0]);
            }
        }
    }
}

impl<J: Journal, R: Registers> Line<J, R> {
    /// Writes `records` for the candidate, or for the nemesis beside it.
    ///
    /// # Errors
    ///
    /// As [`Journal::write`], and no answer when a fault strikes.
    pub async fn send(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        mut records: Vec<Value>,
    ) -> Result<Written, CallError> {
        self.pass().await?;
        if self.stopped(&records) {
            return Err(CallError::Unknown);
        }
        let mut spoiled = false;
        let is_checkpoint = records.first().is_some_and(|record| {
            !matches!(Record::decode(record), Some(Record::Command(_)) | None)
        });
        if is_checkpoint {
            if self.planted == Some(Break::NoEnd) {
                for record in &mut records {
                    if matches!(own_act(record), Act::End { .. }) {
                        *record = Value::from(vec![0]);
                        spoiled = true;
                    }
                }
            }
            if self.strikes(self.slow) {
                let slow = Duration::from_millis(self.random.random_range(0..SLOW_MS));
                let _ = self.time.sleep(slow).await;
            }
        } else if self.strikes(self.late) && self.waiting().len() < WAITING {
            self.waiting().push(records);
            return Err(CallError::Unknown);
        }
        let answer = self.inner.write(leader, seq, records).await;
        if spoiled && answer.is_ok() {
            return Err(CallError::Unknown);
        }
        // A handle refuses a record above its limit itself: no answer of the
        // journal is lost.
        if !matches!(answer, Err(CallError::TooLarge)) && self.strikes(self.lose) {
            self.registry.record(Event::Count("answer lost"));
            return Err(CallError::Unknown);
        }
        answer
    }
}

impl<J: Journal, R: Registers> Journal for Line<J, R> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        self.send(leader, seq, records).await
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        self.pass().await?;
        if self.holds(&self.blind) {
            self.registry.record(Event::Count("read of a blind member"));
            let known = self.last_read().map(|(_, view)| view);
            if let (Some(Break::BlindAndSure), Some(view)) = (self.planted, known) {
                return Ok(Page {
                    from,
                    records: Vec::new(),
                    view: JournalView {
                        next_seq: from,
                        ..view
                    },
                });
            }
            return Err(self.no_answer().await);
        }
        let mut page = self.inner.read(from, max).await?;
        *self.last_read() = Some((self.registry.now(), page.view));
        self.keep(&page);
        self.spoil(&mut page);
        Ok(page)
    }

    async fn set_leader(
        &self,
        new: Option<LeaderUuid>,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.pass().await?;
        self.inner.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.pass().await?;
        if self.planted == Some(Break::NoTruncate) || self.strikes(self.stuck) {
            self.registry
                .record(Event::Count("truncate with no answer"));
            return Err(CallError::Unknown);
        }
        let past = u64::from(self.planted == Some(Break::TruncateIntoRun));
        let view = self
            .inner
            .truncate(leader, Seq(up_to.0 + past), seen)
            .await?;
        self.registry.record(Event::Count("truncate"));
        Ok(view)
    }
}
