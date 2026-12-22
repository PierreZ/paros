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
//! the mode with many writers): a write sent again after no answer can land
//! two times, so the member does not send it again. A state machine that
//! needs each command once carries its own id in the command (the sessions
//! of the coordination store, `docs/knowledge/concepts/state-on-a-journal.md`).

use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq, WriterMode};
use paros_journal_port::{CallError, Journal};

use crate::fold::{Fold, FoldError, Folded};
use crate::machine::StateMachine;
use crate::record::{self, Record};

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
    /// The record of the command landed at `seq`, but the fold passed it
    /// outside this call (it jumped over it to a checkpoint after a
    /// truncate, or a read of another call folded it), so this call does
    /// not know its outcome.
    Jumped {
        /// The position of the record.
        seq: Seq,
    },
    /// The fold cannot go on (`crate::fold`, rule 4): the journal was
    /// truncated to a position that no checkpoint run covers.
    Fold(FoldError),
    /// The fold took no checkpoint run yet: there is nothing to truncate to.
    NoCheckpoint,
    /// The run that [`Member::checkpoint`] wrote was not taken by the fold:
    /// in the mode with many writers, another record landed before it, or
    /// another run began inside it or covers up to the same position. Also
    /// when the fold took a later run of another member before this call saw
    /// its own: a checkpoint is then in the journal all the same.
    NotTaken,
    /// [`Member::lead`] on a journal with many writers.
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
    /// wrote. Call it again with the same `new` after an
    /// [`Error::Journal`]`(`[`CallError::Unknown`]`)`: a win whose answer was
    /// lost shows as the journal held by `new`. The program draws `new`
    /// fresh, as every leader uuid (`docs/design/journal-calls.md`).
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
            _ => match self.journal.set_leader(new, old).await {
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
    /// `Ok(None)` when no write waits. A write of a checkpoint run that had
    /// no answer leaves the run whole or not: the next
    /// [`Member::checkpoint`] writes a new one.
    ///
    /// # Errors
    ///
    /// [`Error::Unsettled`] when it gets no answer again,
    /// [`Error::Deposed`] (with a `Refused`, the write did not land: the
    /// journal answers a copy of a write it took as a duplicate, under any
    /// writer; with a `Truncated`, the floor passed the position, and
    /// whether it landed is unknowable), [`Error::Journal`],
    /// [`Error::Jumped`] or [`Error::Fold`].
    pub async fn settle(&mut self) -> Result<Option<Settled<S::Outcome>>, Error> {
        let Some(unsettled) = self.unsettled.take() else {
            return Ok(None);
        };
        let writer = self.writer.ok_or(Error::NotWriter)?;
        let is_command = matches!(
            unsettled.records.as_slice(),
            [only] if matches!(Record::decode(only), Some(Record::Command(_)))
        );
        match self
            .journal
            .write(writer, unsettled.seq, unsettled.records.clone())
            .await
        {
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
                let seq = unsettled.seq;
                self.unsettled = Some(unsettled);
                Err(Error::Unsettled { seq })
            }
            Err(error) => Err(self.refusal(error)),
        }
    }

    /// Writes a checkpoint run of the state at the end of the journal, and
    /// returns its `covers_up_to` once the fold took it. A run that does not
    /// fit one write goes in several writes, each half the size of the one
    /// the journal refused as too large.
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
                self.tail
            }
            WriterMode::Multi => self.sync().await?,
        };
        // The fold holds no state when the floor passed the end of what this
        // member wrote: a new writer truncated above it. A fold with no
        // state under the member's own uuid means that another client
        // truncated the whole journal.
        let Some(state) = self.fold.state().map(StateMachine::checkpoint) else {
            let at = self.fold.next();
            return Err(self.replaced_or(Error::Fold(FoldError::NoCheckpointAtFloor { at })));
        };
        let mut records: Vec<Value> = record::run(covers_up_to, &state, self.tunables.chunk_bytes)
            .iter()
            .map(Record::encode)
            .collect();
        let mut batch = records.len();
        let mut first = true;
        while !records.is_empty() {
            let take = batch.min(records.len());
            match self.write(records[..take].to_vec()).await {
                Ok(seq) => {
                    if first && seq != covers_up_to {
                        // The run landed behind other records: the fold
                        // drops it.
                        return Err(Error::NotTaken);
                    }
                    first = false;
                    records.drain(..take);
                }
                Err(Error::Journal(CallError::TooLarge)) if take > 1 => batch = take / 2,
                Err(error) => return Err(error),
            }
        }
        let end = match self.mode {
            WriterMode::Single => self.tail,
            WriterMode::Multi => self.read_page().await?,
        };
        self.fold_until(end, None).await?;
        if self.fold.checkpoint() == Some(covers_up_to) {
            Ok(covers_up_to)
        } else {
            // With one writer, a run that landed is missing from the fold
            // only when a new writer truncated above it.
            Err(self.replaced_or(Error::NotTaken))
        }
    }

    /// Lets go every record below the last checkpoint run that the fold
    /// took. The run stays, so the first record above the floor begins it.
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
        match self.journal.truncate(leader, up_to, seen).await {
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
    /// `want`, when the fold took it.
    async fn fold_until(
        &mut self,
        end: Seq,
        want: Option<Seq>,
    ) -> Result<Option<Folded<S::Outcome>>, Error> {
        let mut wanted = None;
        while self.fold.next() < end {
            let from = self.fold.next();
            let page = match self.journal.read(from, self.tunables.read_max).await {
                Ok(page) => page,
                Err(CallError::Truncated(view)) => {
                    self.restart_from_floor(view)?;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            self.learn(page.view);
            if page.records.is_empty() {
                // The journal holds less than the caller thought: nothing
                // more to fold now.
                break;
            }
            let folded = self.fold_page(page.from, &page.records)?;
            if let Some(want) = want
                && let Some((_, found)) = folded.into_iter().find(|(at, _)| *at == want)
            {
                wanted = Some(found);
            }
        }
        Ok(wanted)
    }

    /// Starts the fold again from the floor of `view`, which a read below
    /// it got: the records below the floor are gone, and a checkpoint run
    /// begins at the floor.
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
            | CallError::TruncateRefused(view)
            | CallError::WrongMode(view) => self.learn(*view),
            CallError::TooLarge | CallError::Unknown | CallError::Unexpected => {}
        }
    }
}
