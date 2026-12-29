//! One open journal of a cell: who writes it, where the next write goes, and
//! which call goes again after no answer.
//!
//! ```text
//! let (mut journal, receiving) = client.namespace(acme).journal(&orders).await?;
//! // run `receiving.run()` beside the calls of `journal`
//! let at = journal.append(vec![record]).await?;
//! let records = journal.read(at, Seq(at.0 + 1)).await?;
//! ```
//!
//! **A new journal takes the records of everyone.** [`Journal::append`]
//! writes at its end, beside the appends of other programs.
//!
//! **One program can claim it.** [`Journal::take_over`] makes this program
//! the writer, in the place of the one before: the next write of that one ends
//! with [`JournalError::Deposed`], and an append of anyone ends with
//! [`JournalError::Claimed`]. The writer uses [`Journal::write`].
//! [`Journal::release`] opens the journal to everyone again. Two programs that both
//! take over again after each [`JournalError::Deposed`] never stop, so
//! [`Journal`] does not do it: the program decides.
//!
//! **A call with no answer goes again, unchanged.** A second copy of a write
//! names the same position, the same records and the same writer. The
//! journal takes it once, and answers a copy of a write that it holds as a
//! duplicate, also after another writer took over. So a refusal says that no
//! copy landed, and that none will: the writer id of this program never
//! comes back.
//!
//! **A write that ends with [`JournalError::NoAnswer`] or
//! [`JournalError::Open`] may be in the journal, now or later.** The program
//! is then no writer any more, and the same holds when it drops the future of
//! a write. The next [`Journal::take_over`] ends that doubt: no write from
//! before it lands after it. A program that must know takes the journal over
//! first, and then reads it from the position of that write.
//!
//! **An append with no answer keeps its request.** The journal runs one request
//! one time, so [`Journal::settle`] can ask for the outcome again and again.
//! The same records in a new append would be a new request, and could be in the
//! journal two times. So [`Journal::append`] sends nothing while the outcome of
//! an earlier append is not known. The request ends with this [`Journal`]: a
//! program that drops it reads the journal to know, and a late copy can still
//! land after that read.

use std::fmt;
use std::io;
use std::pin::pin;

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures::future::{self, Either};
use futures::stream::StreamExt;
use moonpool_core::RandomProvider;
use moonpool_rpc::RpcProviders;
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_control::cell::{JournalName, Owner};
use paros_journal::handle::CallError;

use crate::client::{ClientError, JournalHandle, JournalReceiver, JournalTicket, Namespace};

/// How many times [`Journal::take_over`] tries against other programs that
/// take over at the same time.
const TAKE_OVERS: u32 = 5;

/// Why a call of a [`Journal`] did not do what it asked.
#[derive(Debug)]
pub enum JournalError {
    /// The journal did not answer in time. A write may land later, or be
    /// there already ([module docs](self)).
    NoAnswer,
    /// Other programs took the journal at each try of
    /// [`Journal::take_over`].
    Busy,
    /// The journal belongs to Paros: a person only reads it. Nothing was sent.
    OfParos,
    /// Only the writer writes: call [`Journal::take_over`] first.
    NotWriter,
    /// Another program took the journal, or released it to everyone. The
    /// write is not in it, and never will be.
    Deposed,
    /// One program claimed the journal, so nobody appends. The records are
    /// not in it, and never will be.
    Claimed,
    /// The outcome of an earlier append is not known: call
    /// [`Journal::settle`] first. Nothing was sent.
    Unsettled,
    /// The records below this position are gone. Of a write, it says that
    /// another program took the journal and trimmed it: whether the write
    /// landed is lost.
    Trimmed(Seq),
    /// One write cannot carry these records. Nothing was sent: write fewer
    /// at a time.
    TooLarge,
    /// The journal could not be opened again after no answer. As after
    /// [`JournalError::NoAnswer`], a write may land later, or be there
    /// already.
    Open(ClientError),
    /// An answer that a journal of a cell never gives to these calls.
    Unexpected(CallError),
}

impl fmt::Display for JournalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAnswer => f.write_str("the journal did not answer in time"),
            Self::Busy => f.write_str("other programs take the journal at the same time"),
            Self::OfParos => f.write_str("this journal belongs to paros itself: you only read it"),
            Self::NotWriter => f.write_str("this program did not take the journal"),
            Self::Deposed => {
                f.write_str("another program took the journal: the records are not in it")
            }
            Self::Claimed => {
                f.write_str("one program claimed the journal: the records are not in it")
            }
            Self::Unsettled => f.write_str("the outcome of an earlier append is not known"),
            Self::Trimmed(first) => write!(f, "the records below position {} are gone", first.0),
            Self::TooLarge => f.write_str("the records do not fit in one write"),
            Self::Open(error) => write!(f, "the journal does not open again: {error}"),
            Self::Unexpected(error) => {
                write!(f, "the journal gave an unexpected answer: {error:?}")
            }
        }
    }
}

impl std::error::Error for JournalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Open(error) => Some(error),
            _ => None,
        }
    }
}

/// The place of the writer, which this program holds as far as it knows.
#[derive(Clone, Copy, Debug)]
struct Writer {
    uuid: LeaderUuid,
    /// The position of the next write.
    next: Seq,
}

/// An open journal ([`Namespace::journal`]).
pub struct Journal<'a, P: RpcProviders> {
    namespace: Namespace<'a, P>,
    name: JournalName,
    owner: Owner,
    handle: JournalHandle<P>,
    /// Gives [`Receiving`] the receiver of each new handle.
    receivers: UnboundedSender<JournalReceiver<P>>,
    /// `None` before the first take over, and from the start of a write
    /// until its outcome is known.
    writer: Option<Writer>,
    /// The append whose outcome is not known. Only `handle` gets its answer,
    /// so the journal does not open again while it is here.
    append: Option<JournalTicket<P>>,
}

impl<'a, P: RpcProviders> Journal<'a, P> {
    pub(crate) async fn open(
        namespace: Namespace<'a, P>,
        name: JournalName,
    ) -> Result<(Self, Receiving<P>), ClientError> {
        let ((handle, current), owner) = namespace.open_any(&name).await?;
        let (receivers, next) = unbounded();
        let journal = Self {
            namespace,
            name,
            owner,
            handle,
            receivers,
            writer: None,
            append: None,
        };
        Ok((journal, Receiving { current, next }))
    }

    /// The handle, with every call of a journal. A call after no answer can
    /// replace it, and a clone of the old one then gets no more answers. The
    /// program never writes and never sets a leader through it while it
    /// writes with [`Journal::write`].
    ///
    /// # Errors
    ///
    /// [`JournalError::OfParos`], because the handle also writes.
    pub fn handle(&self) -> Result<&JournalHandle<P>, JournalError> {
        self.of_a_person().map(|()| &self.handle)
    }

    /// Whom the journal belongs to. A person only reads one of Paros.
    #[must_use]
    pub fn owner(&self) -> Owner {
        self.owner
    }

    /// The owner of a journal never changes, so this program knows it since it
    /// opened the journal.
    fn of_a_person(&self) -> Result<(), JournalError> {
        match self.owner {
            Owner::Person => Ok(()),
            Owner::Paros => Err(JournalError::OfParos),
        }
    }

    /// The id that this program writes under, while it is the writer. A
    /// truncate through [`Journal::handle`] names it.
    #[must_use]
    pub fn writer(&self) -> Option<LeaderUuid> {
        self.writer.map(|writer| writer.uuid)
    }

    /// The writer of the journal, its first position and its next one.
    ///
    /// # Errors
    ///
    /// [`JournalError::NoAnswer`] or [`JournalError::Open`].
    pub async fn view(&mut self) -> Result<JournalView, JournalError> {
        let read = |journal: JournalHandle<P>| async move { journal.read(Seq(0), 1).await };
        match self.call(read).await? {
            Ok(page) => Ok(page.view),
            Err(CallError::Truncated(view)) => Ok(view),
            Err(error) => Err(JournalError::Unexpected(error)),
        }
    }

    /// Makes this program the writer, in the place of the one before. It
    /// changes the writer only if that is still the one that it read. The
    /// answer is the journal as this program takes it.
    ///
    /// # Errors
    ///
    /// [`JournalError::Busy`], [`JournalError::OfParos`],
    /// [`JournalError::NoAnswer`] or [`JournalError::Open`].
    pub async fn take_over(&mut self) -> Result<JournalView, JournalError> {
        self.of_a_person()?;
        self.writer = None;
        let mut opened_again = false;
        let mut refused = 0;
        while refused < TAKE_OVERS {
            let old = self.view().await?.leader;
            // A new id at each try and at each handle. A claim that an old
            // handle sent can land late, and win when `old` is nobody again
            // after a release: so no later claim uses its id.
            let new = self.draw();
            let set =
                |journal: JournalHandle<P>| async move { journal.set_leader(Some(new), old).await };
            let view = match self.ask(set).await {
                Some(Ok(view)) => view,
                // A copy whose answer was lost did it.
                Some(Err(CallError::LeaderRefused(view))) if view.leader == Some(new) => view,
                Some(Err(CallError::LeaderRefused(_))) => {
                    refused += 1;
                    continue;
                }
                Some(Err(error)) => return Err(JournalError::Unexpected(error)),
                None if opened_again => return Err(JournalError::NoAnswer),
                None => {
                    self.open_again().await?;
                    opened_again = true;
                    continue;
                }
            };
            self.writer = Some(Writer {
                uuid: new,
                next: view.next_seq,
            });
            return Ok(view);
        }
        Err(JournalError::Busy)
    }

    /// Opens the journal to everyone, if `writer` still leads it: this program
    /// ([`Journal::writer`]), or the one that [`Journal::view`] named, for
    /// example because it is gone. The next write of that one ends with
    /// [`JournalError::Deposed`].
    ///
    /// The answer names who leads now. `writer` never does: it is nobody, or
    /// a program that took the journal in the meantime.
    ///
    /// # Errors
    ///
    /// [`JournalError::OfParos`]. After [`JournalError::NoAnswer`] or
    /// [`JournalError::Open`] the journal can still be released, now or later.
    pub async fn release(&mut self, writer: LeaderUuid) -> Result<JournalView, JournalError> {
        self.of_a_person()?;
        if self.writer.is_some_and(|me| me.uuid == writer) {
            self.writer = None;
        }
        let release =
            |journal: JournalHandle<P>| async move { journal.set_leader(None, Some(writer)).await };
        match self.call(release).await? {
            // A refusal: a copy whose answer was lost did it, or another
            // program was faster.
            Ok(view) | Err(CallError::LeaderRefused(view)) => Ok(view),
            Err(error) => Err(JournalError::Unexpected(error)),
        }
    }

    /// Writes `records` at the end of a journal that nobody claimed, all of
    /// them or none, and answers the position of the first one.
    ///
    /// # Errors
    ///
    /// [`JournalError::Claimed`], [`JournalError::TooLarge`],
    /// [`JournalError::OfParos`] or [`JournalError::Unsettled`]: the records are not in the journal. After
    /// [`JournalError::NoAnswer`], or when the program drops the future,
    /// [`Journal::settle`] gives the outcome.
    ///
    /// # Panics
    ///
    /// When there is no record: a programmer error.
    pub async fn append(&mut self, records: Vec<Value>) -> Result<Seq, JournalError> {
        assert!(!records.is_empty(), "an append carries a record");
        self.of_a_person()?;
        if self.append.is_some() {
            return Err(JournalError::Unsettled);
        }
        let ticket = self.handle.append_ticket(records);
        let ticket = ticket.map_err(|error| match error {
            CallError::TooLarge => JournalError::TooLarge,
            error => JournalError::Unexpected(error),
        })?;
        self.append = Some(ticket.clone());
        self.outcome(ticket).await
    }

    /// Waits again for the append whose outcome is not known, and answers its
    /// position. `None` when there is no such append.
    ///
    /// # Errors
    ///
    /// [`JournalError::Claimed`]: the records are not in the journal, and
    /// never will be. [`JournalError::NoAnswer`]: the program can settle
    /// again.
    pub async fn settle(&mut self) -> Result<Option<Seq>, JournalError> {
        match self.append.clone() {
            Some(ticket) => self.outcome(ticket).await.map(Some),
            None => Ok(None),
        }
    }

    async fn outcome(&mut self, ticket: JournalTicket<P>) -> Result<Seq, JournalError> {
        let wait = |_: JournalHandle<P>| {
            let ticket = ticket.clone();
            async move { ticket.wait().await }
        };
        let answer = self.ask(wait).await.ok_or(JournalError::NoAnswer)?;
        self.append = None;
        match answer {
            Ok(written) => Ok(written.seq),
            Err(CallError::Refused(view)) if view.leader.is_some() => Err(JournalError::Claimed),
            Err(error) => Err(JournalError::Unexpected(error)),
        }
    }

    /// Writes `records` at the end of the journal, all of them or none, and
    /// answers the position of the first one. Only the writer does it
    /// ([`Journal::take_over`]).
    ///
    /// # Errors
    ///
    /// After [`JournalError::TooLarge`] the program is still the writer.
    /// After each other error it is not.
    ///
    /// # Panics
    ///
    /// When there is no record: a programmer error.
    pub async fn write(&mut self, records: Vec<Value>) -> Result<Seq, JournalError> {
        assert!(!records.is_empty(), "a write carries a record");
        self.of_a_person()?;
        // It comes back only with a certain outcome. Else the next write
        // could take a position that a late copy of this one also names.
        let mut writer = self.writer.take().ok_or(JournalError::NotWriter)?;
        let Writer { uuid, next } = writer;
        let write = |journal: JournalHandle<P>| {
            let records = records.clone();
            async move { journal.write(uuid, next, records).await }
        };
        match self.call(write).await? {
            Ok(written) => {
                writer.next = Seq(written.seq.0 + written.count);
                self.writer = Some(writer);
                Ok(written.seq)
            }
            Err(CallError::TooLarge) => {
                self.writer = Some(writer);
                Err(JournalError::TooLarge)
            }
            Err(CallError::Refused(view)) if view.leader != Some(uuid) => {
                Err(JournalError::Deposed)
            }
            Err(CallError::Truncated(view)) => Err(JournalError::Trimmed(view.first_seq)),
            Err(error) => Err(JournalError::Unexpected(error)),
        }
    }

    /// Every record from `from` up to `to`, without `to`. It stops at the
    /// end of the journal when `to` is past it.
    ///
    /// # Errors
    ///
    /// [`JournalError::Trimmed`], [`JournalError::NoAnswer`] or
    /// [`JournalError::Open`].
    pub async fn read(&mut self, from: Seq, to: Seq) -> Result<Vec<Value>, JournalError> {
        let mut records = Vec::new();
        let mut at = from;
        while at < to {
            let page = self.read_page(at, to).await?;
            // A page is short when it is full. Only an empty one is the end.
            if page.is_empty() {
                break;
            }
            at = Seq(at.0 + page.len() as u64);
            records.extend(page);
        }
        Ok(records)
    }

    /// The records from `from` that one answer of the journal carries, at
    /// most up to `to`, without `to`. None is there when `from` is the end of
    /// the journal. A program that reads much holds only one page at a time.
    ///
    /// # Errors
    ///
    /// The ones of [`read`](Self::read).
    pub async fn read_page(&mut self, from: Seq, to: Seq) -> Result<Vec<Value>, JournalError> {
        let max = usize::try_from(to.0.saturating_sub(from.0)).unwrap_or(usize::MAX);
        let read = |journal: JournalHandle<P>| async move { journal.read(from, max).await };
        match self.call(read).await? {
            Ok(page) => Ok(page.records),
            Err(CallError::Truncated(view)) => Err(JournalError::Trimmed(view.first_seq)),
            Err(error) => Err(JournalError::Unexpected(error)),
        }
    }

    /// Makes `call` until it has an answer, as long as the patience of the
    /// client. At its end it opens the journal again one time and goes on:
    /// every task that this handle knows can be lost, while the journal
    /// lives on others. A client with no end does not need it: the receiver of the
    /// handle learns the new places.
    async fn call<T, F>(
        &mut self,
        call: impl Fn(JournalHandle<P>) -> F,
    ) -> Result<Result<T, CallError>, JournalError>
    where
        F: Future<Output = Result<T, CallError>>,
    {
        if let Some(answer) = self.ask(&call).await {
            return Ok(answer);
        }
        self.open_again().await?;
        self.ask(&call).await.ok_or(JournalError::NoAnswer)
    }

    /// Makes `call` until it has an answer. `None` when it has none in time.
    async fn ask<T, F>(&self, call: impl Fn(JournalHandle<P>) -> F) -> Option<Result<T, CallError>>
    where
        F: Future<Output = Result<T, CallError>>,
    {
        let calls = self.namespace.calls();
        let end = calls.end();
        loop {
            match call(self.handle.clone()).await {
                Err(CallError::Unknown) => {}
                answer => return Some(answer),
            }
            if !calls.pause(end).await {
                return None;
            }
        }
    }

    async fn open_again(&mut self) -> Result<(), JournalError> {
        if self.append.is_some() {
            // A new handle never hears the outcome of the append.
            return Err(JournalError::NoAnswer);
        }
        let opened = self.namespace.open_any(&self.name).await;
        let ((handle, receiver), _) = opened.map_err(|error| match error {
            ClientError::NoAnswer => JournalError::NoAnswer,
            error => JournalError::Open(error),
        })?;
        self.handle = handle;
        // With no `Receiving`, no answer comes: each call ends unknown.
        let _ = self.receivers.unbounded_send(receiver);
        Ok(())
    }

    fn draw(&self) -> LeaderUuid {
        let random = self.namespace.calls().providers().random();
        loop {
            let drawn = LeaderUuid(random.random());
            if drawn != LeaderUuid::UNSET {
                return drawn;
            }
        }
    }
}

/// What the program runs beside the calls of a [`Journal`]: it brings each
/// answer of the journal to its call.
pub struct Receiving<P: RpcProviders> {
    current: JournalReceiver<P>,
    next: UnboundedReceiver<JournalReceiver<P>>,
}

impl<P: RpcProviders> Receiving<P> {
    /// Runs until the network of the program stops.
    pub async fn run(self) -> io::Error {
        let Self {
            mut current,
            mut next,
        } = self;
        loop {
            let mut run = pin!(current.run());
            match future::select(run.as_mut(), next.next()).await {
                Either::Left((error, _)) => return error,
                // The journal opened again: its old handle makes no call.
                Either::Right((Some(receiver), _)) => current = receiver,
                // The journal is gone. A clone of its handle can live on.
                Either::Right((None, _)) => return run.await,
            }
        }
    }
}
