//! A creation at two levels: a name in one journal, and its machines in the
//! control journal of a cell.
//!
//! The name comes first, as [`State::Creating`]. Then the cell books the
//! machines, and the name becomes [`State::Live`]. A controller can die between
//! two of these records: the name says what is left to do, and the next
//! controller does it. So no booking stays with no name.
//!
//! A name of the directory is a namespace, and a name of a catalog is a journal.
//! Both have an [`Entry`], with the same rules.

use std::fmt;

use paros_consensus::journal::{JournalId, Seq};

use crate::cell::RequestId;
use crate::cell::bytes::{Reader, Writer};

/// How far the creation of a name is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// The name is taken. The cell did not book the journal yet, or nobody wrote
    /// that it did.
    Creating,
    /// The cell booked the journal.
    Live {
        /// The position of the record that says so. `None` for a name that the
        /// plan of a cell made.
        at: Option<Seq>,
    },
}

/// A name, with the journal that it stands for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    id: JournalId,
    request: Option<RequestId>,
    state: State,
}

/// What a controller does next for the request of a client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Next<C> {
    /// Write this command, then ask again.
    Write(C),
    /// Ask the cell to book this journal, and write what it answers.
    Place(JournalId),
    /// Everything is done: answer the client.
    Done {
        /// The journal.
        id: JournalId,
        /// The position of the record that finished the creation. A copy that read
        /// it knows the name.
        at: Option<Seq>,
    },
}

/// Why a record changed nothing in a name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Another request took the name.
    NameTaken,
    /// Another name has the id of the journal, or the id is zero: draw another
    /// one.
    UsedId,
    /// The name is not `Creating` with the id that the record names: another
    /// record landed before. Look at the state again.
    Stale,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NameTaken => "another request took this name",
            Self::UsedId => "the id is not new",
            Self::Stale => "another record changed the name before this one",
        })
    }
}

impl std::error::Error for Refusal {}

/// Adds the request of a client, or that there is none, to `out`.
pub(crate) fn write_request(out: &mut Writer, request: Option<RequestId>) {
    out.u8(u8::from(request.is_some()));
    if let Some(request) = request {
        out.u128(request.0);
    }
}

/// What [`write_request`] added.
#[expect(
    clippy::option_option,
    reason = "as in every reader, the outer option says whether the bytes hold a value"
)]
pub(crate) fn read_request(input: &mut Reader<'_>) -> Option<Option<RequestId>> {
    if input.flag()? {
        Some(Some(RequestId(input.u128()?)))
    } else {
        Some(None)
    }
}

impl Entry {
    /// The name that `request` takes, for the journal `id`.
    pub(crate) fn creating(request: RequestId, id: JournalId) -> Self {
        Self {
            id,
            request: Some(request),
            state: State::Creating,
        }
    }

    /// A name that no request of a client created: the birth of a cell or of a
    /// universe did, with the record at `at` when there is one.
    pub(crate) fn born_live(id: JournalId, at: Option<Seq>) -> Self {
        Self {
            id,
            request: None,
            state: State::Live { at },
        }
    }

    /// The journal. It can still change while the name is `Creating`.
    #[must_use]
    pub fn id(&self) -> JournalId {
        self.id
    }

    /// How far the creation is.
    #[must_use]
    pub fn state(&self) -> State {
        self.state
    }

    /// The request that took the name, if a client did.
    #[must_use]
    pub fn request(&self) -> Option<RequestId> {
        self.request
    }

    /// What is left to do for a repeat of `request`.
    pub(crate) fn repeated<C>(&self, request: RequestId) -> Result<Next<C>, Refusal> {
        self.is_of(request)?;
        Ok(match self.state {
            State::Creating => Next::Place(self.id),
            State::Live { at } => Next::Done { id: self.id, at },
        })
    }

    /// Whether `request` took the name.
    pub(crate) fn is_of(&self, request: RequestId) -> Result<(), Refusal> {
        if self.request == Some(request) {
            Ok(())
        } else {
            Err(Refusal::NameTaken)
        }
    }

    /// Whether the name waits for the booking of `id`.
    fn waits_for(&self, id: JournalId) -> Result<(), Refusal> {
        if self.state == State::Creating && self.id == id {
            Ok(())
        } else {
            Err(Refusal::Stale)
        }
    }

    /// Takes the id `to` in place of `from`, which the cell gave to another
    /// journal.
    pub(crate) fn change(&mut self, from: JournalId, to: JournalId) -> Result<(), Refusal> {
        self.waits_for(from)?;
        self.id = to;
        Ok(())
    }

    /// The cell booked `id`, and the record at `at` says so.
    pub(crate) fn finish(&mut self, id: JournalId, at: Seq) -> Result<(), Refusal> {
        self.waits_for(id)?;
        self.state = State::Live { at: Some(at) };
        Ok(())
    }

    /// Whether a copy that read up to `last` can hold the entry.
    pub(crate) fn fits(&self, last: Option<Seq>) -> bool {
        let read = |at: Seq| last.is_some_and(|last| last >= at);
        self.id != JournalId(0)
            && match self.state {
                State::Creating => self.request.is_some(),
                State::Live { at: Some(at) } => read(at),
                State::Live { at: None } => self.request.is_none(),
            }
    }

    pub(crate) fn write(&self, out: &mut Writer) {
        out.u64(self.id.0);
        write_request(out, self.request);
        match self.state {
            State::Creating => out.u8(0),
            State::Live { at } => {
                out.u8(1);
                out.optional(at.map(|at| at.0));
            }
        }
    }

    pub(crate) fn read(input: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            id: JournalId(input.u64()?),
            request: read_request(input)?,
            state: if input.flag()? {
                State::Live {
                    at: input.optional(Seq)?,
                }
            } else {
                State::Creating
            },
        })
    }
}
