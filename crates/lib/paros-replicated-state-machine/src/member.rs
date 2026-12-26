//! The member: one copy of the state, kept on a journal.
//!
//! A [`Member`] follows its journal with repeated reads: each
//! [`Member::sync`] reads from the next position of its fold to the end
//! of the journal at its first read, and folds what it read (the `sync` of
//! Delos: check the tail, play the log up to it). The journal has no call
//! that waits, so the program calls `sync` on its own clock. The end is
//! fixed at the first read, so a `sync` ends under steady writes.
//!
//! A member proposes a command by a write, and learns the outcome when its
//! own fold reaches the record (Delos: propose, then play the log to that
//! entry). It writes a checkpoint run at the end of the journal, and
//! truncates only to a run that its fold took.
//!
//! **The mode with one writer.** A member writes only after it won the
//! journal with [`Member::lead`] (a compare-and-set on the writer that it
//! saw). It writes at the end of the journal, which it knows as the writer.
//! A write with no answer is sent again unchanged at the same position by
//! [`Member::settle`], and the journal answers a copy as a duplicate: so a
//! command applies once. A member that another writer deposed changes
//! nothing: the journal refuses its writes and its truncates.
//!
//! **The mode with many writers.** Every member writes, with no leader. A
//! write takes the next position, whatever position the member saw, and the
//! journal deduplicates nothing (`docs/design/journal-calls.md`,
//! the mode with many writers): a command sent again after no answer can land
//! two times, so the member does not send it again. A state machine that
//! needs each command once carries its own id in the command (the sessions
//! of the coordination store, `docs/knowledge/concepts/state-on-a-journal.md`).
//! A record of a checkpoint run can go again: the fold voids the copy.

use std::future::poll_fn;
use std::task::Poll;

use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_journal_port::{CallError, Journal, Page, Written};

use crate::fold::{Fold, FoldError, Folded};
use crate::machine::StateMachine;
use crate::pieces::Pieces;
use crate::record::{self, Record};

/// How a member writes its journal. The program of a journal chooses it once,
/// for every member: a journal that all of them write is never claimed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterMode {
    /// Only while it leads: under the uuid of its [`Member::lead`].
    Single,
    /// While nobody leads, as every other member: under the unset uuid.
    Multi,
}

/// The tunables of a member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tunables {
    /// The most records one read asks for. Floor: above zero.
    pub read_max: usize,
    /// The most bytes of state in one chunk of a checkpoint run. Floor:
    /// above zero. The default is 8 KiB.
    pub chunk_bytes: usize,
}

impl Tunables {
    /// The tunables by default.
    pub const DEFAULT: Self = Self {
        read_max: 1024,
        chunk_bytes: 8 * 1024,
    };
}

impl Default for Tunables {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// A command that the journal took, and what it did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Applied<O> {
    /// The position of the record of the command.
    pub seq: Seq,
    /// The outcome of the command, from the member's own fold.
    pub outcome: O,
}

/// A write that [`Member::settle`] sent again, and where it landed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settled<O> {
    /// The position of the first record of the write.
    pub seq: Seq,
    /// The outcome, when the write was one command.
    pub outcome: Option<O>,
}

/// Why a call of a member did not do what it asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// A call of the journal failed. [`CallError::Unknown`] after a write
    /// in the mode with many writers: the record may land later, or never.
    Journal(CallError),
    /// In the mode with one writer, the member does not hold the journal:
    /// it never won [`Member::lead`], or it was deposed.
    NotWriter,
    /// Another writer holds the journal. The member no longer writes.
    Deposed(JournalView),
    /// A write of the member at `seq` has no answer yet. The member writes
    /// nothing else, and truncates nothing, until [`Member::settle`] knows
    /// whether it landed.
    Unsettled {
        /// The position that the write asked for.
        seq: Seq,
    },
    /// The member no longer holds the journal, and the first records of its
    /// write without an answer stand at `seq`: the write landed, or another
    /// writer wrote the same bytes there. A program whose commands each carry
    /// an id knows that its command landed.
    Found {
        /// The position of the first record.
        seq: Seq,
        /// The journal at the read that found them.
        view: JournalView,
    },
    /// The record of the command landed at `seq`, but the fold passed it
    /// outside this call (it jumped over it to a checkpoint after a
    /// truncate, or a read of another call folded it), so this call does
    /// not know its outcome.
    Jumped {
        /// The position of the record.
        seq: Seq,
    },
    /// The fold cannot go on (`crate::fold`, rule 4): the journal was
    /// truncated to a position that no checkpoint run covers up to.
    Fold(FoldError),
    /// The fold took no checkpoint run yet: there is nothing to truncate to.
    NoCheckpoint,
    /// The run that [`Member::checkpoint`] wrote was not taken by the fold:
    /// in the mode with many writers,
    /// [`OPEN_RUNS`](crate::fold::OPEN_RUNS) runs for higher positions began
    /// before it ended, or another program wrote other bytes under its
    /// position.
    NotTaken,
    /// [`Member::lead`] in the mode with many writers.
    ManyWriters,
}

impl From<CallError> for Error {
    fn from(error: CallError) -> Self {
        Self::Journal(error)
    }
}

impl From<FoldError> for Error {
    fn from(error: FoldError) -> Self {
        Self::Fold(error)
    }
}

/// What each record of a page did, by position.
type Trail<O> = Vec<(Seq, Folded<O>)>;

/// A write that has no answer: the same records, at the same position, go
/// again.
#[derive(Clone, Debug)]
struct Unsettled {
    seq: Seq,
    records: Vec<Value>,
}

/// The most calls that a member has under way at once: the writes of a
/// checkpoint run on a journal with many writers, or the reads up to an end
/// that it knows. Each call can carry as many bytes as one write may hold, so
/// the number bounds the memory of the member and the load of the journal.
const CALLS_AT_ONCE: usize = 8;

/// A checkpoint run that a member writes.
#[derive(Clone, Debug)]
struct OpenRun {
    covers_up_to: Seq,
    state: Vec<u8>,
    /// The most records that one write of the run may hold: less than the
    /// journal refused as too large. The next pass starts with it.
    batch: usize,
    /// Where the last chunk that got no answer ends. It can still land, so the
    /// next pass sends the chunks after it first.
    sent: usize,
}

impl OpenRun {
    /// The records that are left, when the journal holds the bytes of `landed`
    /// (`None`: no `Begin`).
    fn left(&self, landed: Option<&Pieces>, chunk_bytes: usize) -> Vec<Record> {
        let Some(landed) = landed else {
            return record::run(self.covers_up_to, &self.state, chunk_bytes);
        };
        let gaps = landed.gaps(self.state.len());
        let after = gaps.iter().map(|gap| gap.start.max(self.sent)..gap.end);
        let before = gaps.iter().map(|gap| gap.start..gap.end.min(self.sent));
        let gaps = after.chain(before).filter(|gap| !gap.is_empty());
        record::rest(self.covers_up_to, &self.state, gaps, chunk_bytes)
    }
}

/// The bytes of `records`.
fn encoded(records: &[Record]) -> Vec<Value> {
    records.iter().map(Record::encode).collect()
}

/// Where the bytes of a chunk end in the state.
fn end_of_chunk(record: &Record) -> Option<usize> {
    match record {
        Record::Chunk { offset, bytes, .. } => Some(usize::try_from(*offset).ok()? + bytes.len()),
        _ => None,
    }
}

/// Runs `calls` at once, and returns the answer of each one, in their order.
async fn all<F: Future>(calls: impl Iterator<Item = F>) -> Vec<F::Output> {
    let mut calls: Vec<_> = calls.map(|call| (Box::pin(call), None)).collect();
    poll_fn(|cx| {
        for (call, answer) in &mut calls {
            if answer.is_none()
                && let Poll::Ready(ready) = call.as_mut().poll(cx)
            {
                *answer = Some(ready);
            }
        }
        if calls.iter().any(|(_, answer)| answer.is_none()) {
            return Poll::Pending;
        }
        Poll::Ready(())
    })
    .await;
    calls.into_iter().filter_map(|(_, answer)| answer).collect()
}

/// One copy of the state of `S`, kept on the journal `J`.
#[derive(Debug)]
pub struct Member<J, S> {
    journal: J,
    mode: WriterMode,
    tunables: Tunables,
    fold: Fold<S>,
    /// The latest view of the journal that a call answered.
    view: Option<JournalView>,
    /// In the mode with one writer: the uuid that the member won the journal
    /// with, while it holds it.
    writer: Option<LeaderUuid>,
    /// In the mode with one writer, while the member holds the journal: the
    /// position of its next write.
    tail: Seq,
    unsettled: Option<Unsettled>,
    /// The checkpoint run that the last [`Member::checkpoint`] did not end.
    run: Option<OpenRun>,
    /// How many records the last page held: where a read ahead starts.
    page: usize,
}

impl<J: Journal, S: StateMachine> Member<J, S> {
    /// A member of the journal `journal` in `mode`, that starts from
    /// `initial` at position 0. If the journal was truncated, its first
    /// [`Member::sync`] starts from the checkpoint at the floor.
    ///
    /// # Panics
    ///
    /// When a tunable is zero: a programmer error.
    #[must_use]
    pub fn new(journal: J, mode: WriterMode, initial: S, tunables: Tunables) -> Self {
        assert!(tunables.read_max > 0, "a read asks for a record");
        assert!(tunables.chunk_bytes > 0, "a chunk holds a byte");
        Self {
            journal,
            mode,
            tunables,
            fold: Fold::new(initial),
            view: None,
            writer: None,
            tail: Seq(0),
            unsettled: None,
            run: None,
            page: tunables.read_max,
        }
    }

    /// The state, or `None` while a member that started at the floor of a
    /// truncated journal has not taken the checkpoint there.
    #[must_use]
    pub fn state(&self) -> Option<&S> {
        self.fold.state()
    }

    /// The next position to fold: the state holds every record below it.
    #[must_use]
    pub fn position(&self) -> Seq {
        self.fold.next()
    }

    /// The latest view of the journal that a call answered.
    #[must_use]
    pub fn view(&self) -> Option<JournalView> {
        self.view
    }

    /// In the mode with one writer: the uuid that the member holds the
    /// journal with.
    #[must_use]
    pub fn writer(&self) -> Option<LeaderUuid> {
        self.writer
    }

    /// The `covers_up_to` of the last checkpoint run that the fold took.
    #[must_use]
    pub fn checkpoint_taken(&self) -> Option<Seq> {
        self.fold.checkpoint()
    }

    /// The `covers_up_to` of the checkpoint run that the last
    /// [`Member::checkpoint`] did not end: the next one goes on with it.
    #[must_use]
    pub fn open_checkpoint(&self) -> Option<Seq> {
        self.run.as_ref().map(|run| run.covers_up_to)
    }

    /// Reads and folds every record up to the end of the journal at the
    /// first read, and returns the next position to fold. A member that
    /// meets the floor of a truncated journal starts again from the
    /// checkpoint there, and reads on until its fold took it, also when the
    /// floor passed that end while it read. That checkpoint ends below the
    /// end of the journal at the refused read, so a `sync` ends under steady
    /// writes too. Only a member that reads more slowly than the others
    /// truncate goes on from floor to floor.
    ///
    /// # Errors
    ///
    /// [`Error::Journal`] when a read fails (the fold keeps what it took),
    /// or [`Error::Fold`].
    pub async fn sync(&mut self) -> Result<Seq, Error> {
        let end = self.read_page().await?;
        self.fold_until(end, None).await?;
        while let Some(below) = self.fold.run_below() {
            let from = self.fold.next();
            if from >= below {
                // The truncate left no record of the journal.
                return Err(FoldError::NoCheckpointAtFloor { at: from }.into());
            }
            self.fold_until(below, None).await?;
            if self.fold.next() == from {
                // A correct journal still holds the records below an end
                // that it named.
                return Err(Error::Journal(CallError::Unexpected));
            }
        }
        Ok(self.fold.next())
    }

    /// Wins the journal for `new`, by a compare-and-set on the writer that
    /// the member saw last, then folds every record that the earlier writer
    /// wrote. The program draws `new` fresh, as every leader uuid
    /// (`docs/design/journal-calls.md`).
    ///
    /// After an [`Error::Journal`]`(`[`CallError::Unknown`]`)`,
    /// [`Member::writer`] says what to do:
    ///
    /// - It is not `new`: call `lead` again with the same `new`. A win whose
    ///   answer was lost shows as the journal held by `new`.
    /// - It is `new`: the member won, and only its fold is late. Do not use
    ///   `new` again. The next call that reads goes on with the fold;
    ///   [`Member::sync`] reads to the end.
    ///
    /// A uuid that the member wrote under never leads again: after a
    /// depose, a slow copy of an old write could still land under it.
    ///
    /// # Errors
    ///
    /// [`Error::ManyWriters`], [`Error::Unsettled`] while a write of the
    /// member waits for [`Member::settle`], [`Error::Journal`] (with
    /// [`CallError::LeaderRefused`] when another writer won first), or
    /// [`Error::Fold`].
    pub async fn lead(&mut self, new: LeaderUuid) -> Result<JournalView, Error> {
        if self.mode == WriterMode::Multi {
            return Err(Error::ManyWriters);
        }
        // A write with no answer may still land: the member settles it
        // before it takes the journal again, or its outcome is lost.
        self.settled()?;
        self.sync().await?;
        let seen = self.view;
        let old = seen.and_then(|view| view.leader);
        let view = match seen {
            // The journal already names `new`: a win whose answer was lost.
            Some(view) if old == Some(new) => view,
            _ => match self.journal.set_leader(Some(new), old).await {
                Ok(view) => view,
                Err(CallError::LeaderRefused(view)) if view.leader == Some(new) => view,
                Err(error) => return Err(self.refusal(error)),
            },
        };
        self.learn(view);
        self.writer = Some(new);
        self.tail = view.next_seq;
        self.fold_until(view.next_seq, None).await?;
        Ok(view)
    }

    /// Proposes `command`, and returns its outcome once the member's fold
    /// reaches its record.
    ///
    /// # Errors
    ///
    /// [`Error::NotWriter`], [`Error::Deposed`], [`Error::Unsettled`] (the
    /// write has no answer: [`Member::settle`] learns whether it landed),
    /// [`Error::Jumped`], [`Error::Journal`] or [`Error::Fold`].
    pub async fn propose(&mut self, command: &S::Command) -> Result<Applied<S::Outcome>, Error> {
        let records = vec![Record::Command(S::encode(command)).encode()];
        let seq = self.write(records).await?;
        self.outcome_at(seq).await
    }

    /// Sends again, unchanged, the write that has no answer, and returns
    /// where it landed, with its outcome when it was a command. Returns
    /// `Ok(None)` when no write waits. When the copy gets no answer either,
    /// the member reads the journal at the position of the write: a journal
    /// that answers each write too late still settles it. After a write of a
    /// checkpoint run, the next [`Member::checkpoint`] goes on with the run.
    ///
    /// # Errors
    ///
    /// [`Error::Unsettled`] when the write did not land yet, or the read
    /// gets no answer; [`Error::Deposed`] (with a `Refused`, the write did
    /// not land and never will: the journal answers a copy of a write it
    /// took as a duplicate, under any writer; with a `Truncated`, the floor
    /// passed the position, and whether it landed is unknowable);
    /// [`Error::Found`]; [`Error::Journal`], [`Error::Jumped`] or
    /// [`Error::Fold`].
    pub async fn settle(&mut self) -> Result<Option<Settled<S::Outcome>>, Error> {
        let Some(Unsettled { seq, records }) = self.unsettled.take() else {
            return Ok(None);
        };
        let writer = self.writer.ok_or(Error::NotWriter)?;
        let is_command = matches!(
            records.as_slice(),
            [only] if matches!(Record::decode(only), Some(Record::Command(_)))
        );
        let mut answer = self.journal.write(writer, seq, records.clone()).await;
        if answer == Err(CallError::Unknown) {
            answer = self.look_for(writer, seq, &records).await?;
        }
        match answer {
            Ok(written) => {
                self.tail = self.tail.max(Seq(written.seq.0 + written.count));
                let outcome = if is_command {
                    Some(self.outcome_at(written.seq).await?.outcome)
                } else {
                    None
                };
                Ok(Some(Settled {
                    seq: written.seq,
                    outcome,
                }))
            }
            Err(CallError::Unknown) => {
                self.unsettled = Some(Unsettled { seq, records });
                Err(Error::Unsettled { seq })
            }
            Err(error) => Err(self.refusal(error)),
        }
    }

    /// Reads what became of the write of `records` at `seq` under `writer`,
    /// and gives the answer that the journal owes: [`CallError::Unknown`]
    /// while the write can still land.
    async fn look_for(
        &mut self,
        writer: LeaderUuid,
        seq: Seq,
        records: &[Value],
    ) -> Result<Result<Written, CallError>, Error> {
        let max = records.len().min(self.tunables.read_max);
        let page = match self.journal.read(seq, max).await {
            Ok(page) => page,
            Err(error) => return Ok(Err(error)),
        };
        self.learn(page.view);
        let holds = page.view.leader == Some(writer);
        if page.records.is_empty() && holds {
            return Ok(Err(CallError::Unknown));
        }
        // A writer that was replaced never writes again: a position with
        // nothing, or with other bytes, stays without its write.
        if page.records.is_empty() || !records.starts_with(&page.records) {
            return Ok(Err(CallError::Refused(page.view)));
        }
        if !holds {
            self.deposed(page.view);
            return Err(Error::Found {
                seq,
                view: page.view,
            });
        }
        // The journal takes a whole write or none of it, and only this member
        // writes under `writer`: the records of a short page answer for the
        // others.
        Ok(Ok(Written {
            seq,
            count: records.len() as u64,
            duplicate: true,
        }))
    }

    /// Writes a checkpoint run of the state at the end of the journal, and
    /// returns its `covers_up_to` once the fold took it, or the one of a later
    /// run of another member that the fold took first. With many writers,
    /// other records can land before the run and inside it: they stay in the
    /// journal after a truncate. A run that does not fit one write goes in
    /// several writes, each half the size of the one the journal refused as
    /// too large.
    ///
    /// When a write of the run gets no answer, call it again (with one
    /// writer, after [`Member::settle`]). It goes on with the same run: it
    /// reads how much of the run landed, and writes the rest. So a
    /// checkpoint ends also when every answer is lost. It then returns the
    /// position of that run, which can be far behind the end of the journal.
    ///
    /// # Errors
    ///
    /// [`Error::NotWriter`], [`Error::Deposed`], [`Error::Unsettled`],
    /// [`Error::NotTaken`], [`Error::Journal`] or [`Error::Fold`].
    pub async fn checkpoint(&mut self) -> Result<Seq, Error> {
        let covers_up_to = match self.mode {
            WriterMode::Single => {
                self.writable()?;
                self.fold_until(self.tail, None).await?;
                // A deposed member can have read more than its own records:
                // the run covers what the state holds.
                self.fold.next()
            }
            WriterMode::Multi => self.sync().await?,
        };
        if let Some(run) = &self.run
            && let Some(taken) = self.fold.checkpoint()
            && taken >= run.covers_up_to
        {
            // The run ended, and only its last answer was lost.
            self.run = None;
            return Ok(taken);
        }
        if !self.run_goes_on() {
            // The fold holds no state when the floor passed the end of what this
            // member wrote: a new writer truncated above it. A fold with no
            // state under the member's own uuid means that another client
            // truncated the whole journal.
            let Some(state) = self.fold.state().map(StateMachine::checkpoint) else {
                let at = self.fold.next();
                return Err(self.replaced_or(Error::Fold(FoldError::NoCheckpointAtFloor { at })));
            };
            self.run = Some(OpenRun {
                covers_up_to,
                state,
                batch: usize::MAX,
                sent: 0,
            });
        }
        // Each pass ends the run, or fills gaps of it: a chunk that lands
        // before the `Begin`, and an `End` before the last chunk, are void.
        while let Some(run) = &self.run {
            let (covers_up_to, batch) = (run.covers_up_to, run.batch);
            let landed = self.fold.landed(covers_up_to);
            let records = run.left(landed, self.tunables.chunk_bytes);
            self.write_run(&records, batch).await?;
            match self.mode {
                WriterMode::Single => {
                    self.fold_until(self.tail, None).await?;
                }
                // Another member can truncate while this one reads.
                WriterMode::Multi => {
                    self.sync().await?;
                }
            }
            if let Some(taken) = self.fold.checkpoint()
                && taken >= covers_up_to
            {
                self.run = None;
                return Ok(taken);
            }
            if self.fold.landed(covers_up_to).is_none() || !self.run_goes_on() {
                self.run = None;
            }
        }
        // With one writer, a run that landed is missing from the fold only
        // when a new writer truncated above it.
        Err(self.replaced_or(Error::NotTaken))
    }

    /// Can the member go on with its run? Not when the fold dropped it, or
    /// when it holds the bytes of another program. A run that the fold does
    /// not hold, and that still has room, can land later: its first write
    /// goes again, and the copy is void.
    fn run_goes_on(&self) -> bool {
        self.run
            .as_ref()
            .is_some_and(|run| match self.fold.landed(run.covers_up_to) {
                Some(landed) => landed.are_of(&run.state),
                None => self.fold.has_room(run.covers_up_to),
            })
    }

    /// Writes `records` of a checkpoint run, in as few writes as the journal
    /// takes. With many writers, up to [`CALLS_AT_ONCE`] writes go at once:
    /// a run of many writes then does not wait for each answer in turn. They
    /// land in any order, and the fold keeps each chunk. Only the write of the
    /// `Begin` goes alone, because a chunk that lands before it is void.
    async fn write_run(&mut self, mut left: &[Record], mut batch: usize) -> Result<(), Error> {
        let mut at_once = match left.first() {
            Some(Record::Begin { .. }) => 1,
            _ => CALLS_AT_ONCE,
        };
        while !left.is_empty() {
            batch = batch.min(left.len());
            let mut parts = left.chunks(batch).take(at_once);
            let answers = match self.mode {
                WriterMode::Single => {
                    let first = parts.next().unwrap_or_default();
                    vec![self.write(encoded(first)).await.map(|_| ())]
                }
                WriterMode::Multi => {
                    let writes = parts.map(|part| {
                        let seq = self.fold.next();
                        self.journal.write(LeaderUuid::UNSET, seq, encoded(part))
                    });
                    let answers = all(writes).await;
                    answers
                        .into_iter()
                        .map(|answer| answer.map(|_| ()).map_err(|error| self.refusal(error)))
                        .collect()
                }
            };
            let sent = left.len().min(batch * answers.len());
            let taken = answers.iter().take_while(|answer| answer.is_ok()).count();
            let last = left[..sent].iter().rev().find_map(end_of_chunk);
            left = &left[left.len().min(taken * batch)..];
            if taken > 0 {
                at_once = CALLS_AT_ONCE;
            }
            match answers.into_iter().nth(taken) {
                None | Some(Ok(())) => {}
                Some(Err(Error::Journal(CallError::TooLarge))) if batch > 1 => {
                    batch /= 2;
                    if let Some(run) = &mut self.run {
                        run.batch = batch;
                    }
                }
                Some(Err(error)) => {
                    if let Some(run) = &mut self.run {
                        run.sent = last.unwrap_or(run.sent);
                    }
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Lets go every record below the last checkpoint run that the fold
    /// took. The run stays, and so do the records that landed before it and
    /// that it does not cover. `Ok` says that the floor of the journal is at
    /// that run or above, also when another client raised it. When the
    /// truncate gets no answer, the member reads the floor.
    ///
    /// # Errors
    ///
    /// [`Error::Unsettled`], [`Error::NoCheckpoint`], [`Error::NotWriter`],
    /// [`Error::Deposed`] or [`Error::Journal`].
    pub async fn truncate(&mut self) -> Result<JournalView, Error> {
        // A refusal that deposes the member ends the wait of its write, and
        // its fate is lost: the member settles the write first.
        self.settled()?;
        let Some(up_to) = self.fold.checkpoint() else {
            // A new writer may have truncated above the last run that this
            // member took.
            return Err(self.replaced_or(Error::NoCheckpoint));
        };
        let leader = match self.mode {
            WriterMode::Single => self.writer.ok_or(Error::NotWriter)?,
            WriterMode::Multi => LeaderUuid::UNSET,
        };
        let seen = self.view.map_or(Seq(0), |view| view.next_seq);
        let mut answer = self.journal.truncate(leader, up_to, seen).await;
        if answer == Err(CallError::Unknown) {
            // The journal can have done it, and answered too late: the floor
            // says so. Or else the name of the writer can say why not.
            answer = match self.journal.read(up_to, 1).await {
                Ok(Page { view, .. }) | Err(CallError::Truncated(view)) => {
                    if view.first_seq >= up_to {
                        Ok(view)
                    } else if view.leader.unwrap_or(LeaderUuid::UNSET) != leader {
                        Err(CallError::TruncateRefused(view))
                    } else {
                        answer
                    }
                }
                Err(_) => answer,
            };
        }
        match answer {
            Ok(view) => {
                self.learn(view);
                Ok(view)
            }
            Err(error) => Err(self.refusal(error)),
        }
    }

    /// Checks that no write of the member waits for [`Member::settle`].
    fn settled(&self) -> Result<(), Error> {
        match &self.unsettled {
            Some(unsettled) => Err(Error::Unsettled { seq: unsettled.seq }),
            None => Ok(()),
        }
    }

    /// Checks that the member may write now, in the mode with one writer.
    fn writable(&self) -> Result<LeaderUuid, Error> {
        self.settled()?;
        self.writer.ok_or(Error::NotWriter)
    }

    /// Writes `records`, and returns the position of the first one.
    async fn write(&mut self, records: Vec<Value>) -> Result<Seq, Error> {
        let (leader, seq) = match self.mode {
            WriterMode::Single => (self.writable()?, self.tail),
            WriterMode::Multi => (LeaderUuid::UNSET, self.fold.next()),
        };
        match self.journal.write(leader, seq, records.clone()).await {
            Ok(written) => {
                if self.mode == WriterMode::Single {
                    self.tail = Seq(written.seq.0 + written.count);
                }
                Ok(written.seq)
            }
            Err(CallError::Unknown) if self.mode == WriterMode::Single => {
                self.unsettled = Some(Unsettled { seq, records });
                Err(Error::Unsettled { seq })
            }
            Err(error) => Err(self.refusal(error)),
        }
    }

    /// [`Error::Deposed`] when the member holds the journal but the last
    /// view it read names another writer, or else `error`.
    fn replaced_or(&mut self, error: Error) -> Error {
        match (self.writer, self.view) {
            (Some(writer), Some(view)) if view.leader != Some(writer) => self.deposed(view),
            _ => error,
        }
    }

    /// The member no longer holds the journal: `view` names another writer.
    fn deposed(&mut self, view: JournalView) -> Error {
        self.writer = None;
        self.unsettled = None;
        Error::Deposed(view)
    }

    /// The error of a refused call: a refusal that names another writer
    /// deposes the member.
    fn refusal(&mut self, error: CallError) -> Error {
        self.learn_from(&error);
        match (&error, self.writer) {
            // Any refusal that names another writer deposes the member: a
            // `Truncated` too, which the journal judges before the fence, so
            // a deposed member whose tail is below the new floor learns it.
            (
                CallError::Refused(view)
                | CallError::Truncated(view)
                | CallError::LeaderRefused(view)
                | CallError::TruncateRefused(view),
                Some(writer),
            ) if view.leader != Some(writer) => self.deposed(*view),
            // A write refused under the member's own uuid: the end of the
            // journal is not where the member thought. It writes at the end
            // the journal names next time, never at the same position again.
            (CallError::Refused(view), Some(_)) => {
                self.tail = self.tail.max(view.next_seq);
                Error::Journal(error)
            }
            _ => Error::Journal(error),
        }
    }

    /// Reads one page from the next position of the fold, folds it, and
    /// returns the end of the journal at the read.
    async fn read_page(&mut self) -> Result<Seq, Error> {
        loop {
            match self
                .journal
                .read(self.fold.next(), self.tunables.read_max)
                .await
            {
                Ok(page) => {
                    self.learn(page.view);
                    self.fold_page(page.from, &page.records)?;
                    return Ok(page.view.next_seq);
                }
                Err(CallError::Truncated(view)) => self.restart_from_floor(view)?,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Folds every record below `end`; returns the outcome of the command at
    /// `want`, when the fold took it. It reads up to [`CALLS_AT_ONCE`] pages
    /// at once, so a member far behind the end does not wait for each page in
    /// turn.
    async fn fold_until(
        &mut self,
        end: Seq,
        want: Option<Seq>,
    ) -> Result<Option<Folded<S::Outcome>>, Error> {
        let mut wanted = None;
        'rounds: while self.fold.next() < end {
            let from = self.fold.next();
            let (max, step) = (self.tunables.read_max, self.page);
            let ahead = (from.0..end.0).step_by(step).take(CALLS_AT_ONCE);
            let reads = ahead.map(|at| {
                let most = if at == from.0 { max } else { step };
                self.journal.read(Seq(at), most)
            });
            for (nth, answer) in all(reads).await.into_iter().enumerate() {
                let page = match answer {
                    Ok(page) => page,
                    // The fold may stand above the position of this read, and
                    // above the floor that it met. The next round reads from
                    // the fold.
                    Err(_) if nth > 0 => continue 'rounds,
                    Err(CallError::Truncated(view)) => {
                        self.restart_from_floor(view)?;
                        continue 'rounds;
                    }
                    Err(error) => return Err(error.into()),
                };
                // The reads of a round take effect in any order.
                if nth == 0 || self.is_later(&page.view) {
                    self.learn(page.view);
                }
                if page.records.is_empty() {
                    // The journal holds less than the caller thought: nothing
                    // more to fold now.
                    break 'rounds;
                }
                if nth == 0 {
                    // A page holds as many bytes as one write may hold, so it
                    // can be shorter than the member asked. A page that ends
                    // with the journal says only that it can be as long.
                    let held = page.records.len();
                    let is_last = page.from.0 + held as u64 >= page.view.next_seq.0;
                    self.page = if is_last { self.page.max(held) } else { held };
                } else if page.from > self.fold.next() {
                    // The page before it was shorter still.
                    continue 'rounds;
                }
                let folded = self.fold_page(page.from, &page.records)?;
                if let Some(want) = want
                    && let Some((_, found)) = folded.into_iter().find(|(at, _)| *at == want)
                {
                    wanted = Some(found);
                }
            }
        }
        Ok(wanted)
    }

    /// Starts the fold again from the floor of `view`, which a read below
    /// it got: the records below the floor are gone, and a checkpoint run
    /// covers up to the floor.
    fn restart_from_floor(&mut self, view: JournalView) -> Result<(), Error> {
        self.learn(view);
        if view.first_seq <= self.fold.next() {
            // A correct journal never refuses a read at or above its floor.
            return Err(Error::Journal(CallError::Unexpected));
        }
        self.fold = Fold::from_floor(view.first_seq, view.next_seq);
        Ok(())
    }

    /// Folds the records of a page that starts at `from`, from the next
    /// position of the fold; returns what each record did.
    fn fold_page(&mut self, from: Seq, records: &[Value]) -> Result<Trail<S::Outcome>, Error> {
        if from > self.fold.next() {
            // A correct journal answers a read from the position it asked.
            return Err(Error::Journal(CallError::Unexpected));
        }
        let skip = usize::try_from(self.fold.next().0 - from.0).unwrap_or(usize::MAX);
        let mut folded = Vec::new();
        for record in records.iter().skip(skip) {
            let at = self.fold.next();
            folded.push((at, self.fold.apply(at, record)?));
        }
        Ok(folded)
    }

    /// The outcome of the command at `seq`, from the fold.
    async fn outcome_at(&mut self, seq: Seq) -> Result<Applied<S::Outcome>, Error> {
        if self.fold.next() > seq {
            // The fold passed the record before this call: in the mode with
            // many writers, by a read of another call.
            return Err(Error::Jumped { seq });
        }
        match self.fold_until(Seq(seq.0 + 1), Some(seq)).await? {
            Some(Folded::Applied(outcome)) => Ok(Applied { seq, outcome }),
            _ => Err(Error::Jumped { seq }),
        }
    }

    /// Whether `view` is surely later than the one that the member keeps: the
    /// end and the floor of a journal only rise. Two views with the same ones
    /// do not say which writer came last.
    fn is_later(&self, view: &JournalView) -> bool {
        let ends = |view: &JournalView| (view.next_seq, view.first_seq);
        self.view.is_none_or(|known| ends(view) > ends(&known))
    }

    /// Keeps the latest view of the journal.
    fn learn(&mut self, view: JournalView) {
        let newer = self
            .view
            .is_none_or(|known| view.next_seq >= known.next_seq);
        if newer {
            self.view = Some(view);
        }
    }

    /// Keeps the view that a refusal carries.
    fn learn_from(&mut self, error: &CallError) {
        match error {
            CallError::Refused(view)
            | CallError::Truncated(view)
            | CallError::LeaderRefused(view)
            | CallError::TruncateRefused(view) => self.learn(*view),
            CallError::TooLarge | CallError::Unknown | CallError::Unexpected => {}
        }
    }
}
