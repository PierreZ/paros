//! One writer of a load: it sends each record at its planned time, and then
//! reads all of them back.

use std::time::Duration;

use moonpool_core::LocalTimeProvider;
use paros_client::{JournalError, Seq};

use crate::plan::Plan;
use crate::record::{Checker, Stream};
use crate::report::Numbers;
use crate::target::Target;

/// How long a writer goes on after the last planned time, to send what waits.
const DRAIN: Duration = Duration::from_secs(30);

/// The pause before a writer asks again whether a write landed.
const PAUSE: Duration = Duration::from_millis(100);

/// One writer, before its run.
#[derive(Clone, Copy, Debug)]
pub struct Writer {
    /// Its records.
    pub stream: Stream,
    /// Their times.
    pub plan: Plan,
    /// The most records of one write: one or more.
    pub most: usize,
    /// The planned times that count, from the start of the run.
    pub counts: (Duration, Duration),
}

/// What a writer did.
#[derive(Clone, Debug, Default)]
pub struct Written {
    /// The planned time of each record that it sent.
    planned: Vec<Duration>,
    /// How many of them an answer said are written. The others were in the last
    /// write, which can be there or not.
    known: usize,
    /// The latencies and the errors.
    pub numbers: Numbers,
    /// Why the writer stopped before the end of its plan, but for the time.
    pub stopped: Option<String>,
}

/// A name for the error of a call, for the count of the errors.
fn kind(error: &JournalError) -> &'static str {
    match error {
        JournalError::NoAnswer => "NoAnswer",
        JournalError::Busy => "Busy",
        JournalError::OfParos => "OfParos",
        JournalError::NotWriter => "NotWriter",
        JournalError::Deposed => "Deposed",
        JournalError::Claimed => "Claimed",
        JournalError::Unsettled => "Unsettled",
        JournalError::Trimmed(_) => "Trimmed",
        JournalError::TooLarge => "TooLarge",
        JournalError::Open(_) => "Open",
        JournalError::Unexpected(_) => "Unexpected",
    }
}

/// Whether the write can be in the journal after `error`, now or later.
fn in_doubt(error: &JournalError) -> bool {
    matches!(error, JournalError::NoAnswer | JournalError::Open(_))
}

impl Writer {
    /// Sends the records of the plan, the first one to the position `first`. `start` is
    /// the start of the run on `clock`.
    ///
    /// It stops at an error that leaves no doubt, such as another program that
    /// took the journal, and 30 seconds after the end of the plan. The report then
    /// counts each record that is left as not written.
    pub async fn run(
        &self,
        clock: &impl LocalTimeProvider,
        start: Duration,
        first: Seq,
        target: &mut impl Target,
    ) -> Written {
        let mut written = Written::default();
        let since = || clock.now().saturating_sub(start);
        let (from, to) = self.counts;
        loop {
            let (index, now) = (written.known as u64, since());
            let due = self.plan.due(index, now, self.most);
            if due.is_empty() {
                let Some(at) = self.plan.at(index, now) else {
                    break;
                };
                if clock.sleep(at.saturating_sub(now)).await.is_err() {
                    break;
                }
                continue;
            }
            if now >= to + DRAIN {
                break;
            }
            written.planned.extend(&due);
            let sent = Sent {
                stream: self.stream,
                index,
                at: Seq(first.0 + index),
                times: &due,
            };
            let late = || since() >= to + DRAIN;
            match sent.lands(clock, late, target, &mut written.numbers).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(why) => {
                    written.stopped = Some(why);
                    break;
                }
            }
            written.known += due.len();
            let answered = since();
            if (from..to).contains(&answered) {
                written.numbers.answer_in_time(due.len() as u64);
            }
            for at in due.into_iter().filter(|at| (from..to).contains(at)) {
                written.numbers.record(answered.saturating_sub(at));
            }
        }
        let known = written.known as u64;
        let left = self.plan.left(known);
        written.numbers.error(Numbers::NOT_WRITTEN, left);
        // The records of the warm-up have no latency, also when they are not written.
        written.numbers.lose(left.min(self.plan.left_from(from)));
        written
    }

    /// Reads every record of `written` back from the position `first` on, and answers how many are right.
    ///
    /// # Errors
    ///
    /// With them, the first one that is wrong, or why the journal does not answer.
    pub async fn check(
        &self,
        written: &Written,
        first: Seq,
        target: &mut impl Target,
    ) -> Result<u64, (u64, String)> {
        let mut checker = Checker::new(self.stream, &written.planned, written.known);
        let mut at = first;
        loop {
            let page = target.read(at).await;
            let page = page.map_err(|error| {
                let why = format!("the records from position {} are not read: {error}", at.0);
                (checker.right(), why)
            })?;
            if page.is_empty() {
                let end = checker.end(at);
                return end
                    .map(|()| checker.right())
                    .map_err(|wrong| (checker.right(), wrong.to_string()));
            }
            for record in &page {
                if let Err(wrong) = checker.check(at, record) {
                    return Err((checker.right(), wrong.to_string()));
                }
                at = Seq(at.0 + 1);
            }
        }
    }
}

/// The records of one write.
struct Sent<'a> {
    stream: Stream,
    /// The index of the first one.
    index: u64,
    /// Its position.
    at: Seq,
    times: &'a [Duration],
}

impl Sent<'_> {
    /// Writes the records until they are in the journal for sure, one time. The
    /// answer is `false` when it gave up, once `late` holds.
    ///
    /// # Errors
    ///
    /// Why this writer cannot go on.
    async fn lands(
        &self,
        clock: &impl LocalTimeProvider,
        late: impl Fn() -> bool,
        target: &mut impl Target,
        numbers: &mut Numbers,
    ) -> Result<bool, String> {
        loop {
            let records = (self.index..).zip(self.times);
            let records = records.map(|(index, at)| self.stream.record(index, *at));
            let Err(error) = target.write(records.collect()).await else {
                return Ok(true);
            };
            numbers.error(kind(&error), 1);
            if !in_doubt(&error) {
                return Err(error.to_string());
            }
            // A new take over ends the doubt: no write from before it lands later.
            let next = loop {
                if late() || clock.sleep(PAUSE).await.is_err() {
                    return Ok(false);
                }
                match target.take_over().await {
                    Ok(view) => break view.next_seq.0,
                    Err(error) => numbers.error(kind(&error), 1),
                }
            };
            if next == self.at.0 + self.times.len() as u64 {
                return Ok(true);
            }
            if next != self.at.0 {
                // Another program wrote the journal.
                numbers.error("Deposed", 1);
                return Err(JournalError::Deposed.to_string());
            }
        }
    }
}
