//! The level of a namespace: the names of its journals.
//!
//! The [`Catalog`] is the fold of the catalog journal, which is in the
//! namespace itself and moves with it. It gives the id of a journal by its name.
//! The machines of a journal are a fact of the cell, never of the catalog.

use std::collections::{BTreeMap, BTreeSet};

use paros_consensus::journal::{JournalId, Seq};
use paros_replicated_state_machine::StateMachine;

use crate::cell::bytes::{Reader, Writer};
use crate::cell::{JournalName, Plan, RequestId};
use crate::creation::{Entry, Next, Refusal, State};

/// A record of a catalog journal. Only the controller of the namespace writes
/// one, and the fold judges it again where it lands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// `request` takes the name `name` for the journal `journal`. Safe to repeat.
    Create {
        /// The name of the journal in the namespace.
        name: JournalName,
        /// The request of the client.
        request: RequestId,
        /// The id that the controller drew.
        journal: JournalId,
    },
    /// The cell gave the id `from` to another journal before, so the name gets the
    /// id `to`.
    Change {
        /// The name.
        name: JournalName,
        /// The id that the name has.
        from: JournalId,
        /// The new id.
        to: JournalId,
    },
    /// The cell booked `journal`: the name is live.
    Finish {
        /// The name.
        name: JournalName,
        /// The id that the cell booked.
        journal: JournalId,
    },
}

/// The journals of one namespace, by name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Catalog {
    last: Option<Seq>,
    journals: BTreeMap<JournalName, Entry>,
    /// The id of each entry, so a record never looks at every name.
    ids: BTreeSet<JournalId>,
}

impl Catalog {
    /// The catalog of a new namespace, before its first record.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The catalog of the namespace of a cell, before its first record. The plan
    /// made the two journals of the cell.
    #[must_use]
    pub fn of_cell(plan: &Plan) -> Self {
        let (control, election) = (plan.control().journal, plan.election().journal);
        Self {
            last: None,
            journals: BTreeMap::from([
                (JournalName::control(), Entry::born_live(control, None)),
                (JournalName::election(), Entry::born_live(election, None)),
            ]),
            ids: BTreeSet::from([control, election]),
        }
    }

    /// The journals by name, also the ones that are not live yet.
    #[must_use]
    pub fn journals(&self) -> &BTreeMap<JournalName, Entry> {
        &self.journals
    }

    /// The names whose creation is not finished. A new controller finishes them.
    pub fn unfinished(&self) -> impl Iterator<Item = (&JournalName, &Entry)> {
        let journals = self.journals.iter();
        journals.filter(|(_, entry)| entry.state() == State::Creating)
    }

    /// The position after the last command that this copy took.
    #[must_use]
    pub fn position(&self) -> Seq {
        Seq(self.last.map_or(0, |last| last.0 + 1))
    }

    /// What the controller does next to create `name` for `request`. `drawn` is a
    /// random id for a new journal.
    ///
    /// # Errors
    ///
    /// - [`Refusal::NameTaken`]: another request took the name.
    /// - [`Refusal::UsedId`]: draw another id and ask again.
    pub fn create(
        &self,
        name: &JournalName,
        request: RequestId,
        drawn: JournalId,
    ) -> Result<Next<Command>, Refusal> {
        if let Some(known) = self.journals.get(name) {
            return known.repeated(request);
        }
        self.new_id(drawn)?;
        Ok(Next::Write(Command::Create {
            name: name.clone(),
            request,
            journal: drawn,
        }))
    }

    /// Whether `id` can name a journal of this catalog. The cell judges it against
    /// its other journals.
    fn new_id(&self, id: JournalId) -> Result<(), Refusal> {
        if id == JournalId(0) || self.ids.contains(&id) {
            Err(Refusal::UsedId)
        } else {
            Ok(())
        }
    }

    fn entry(&mut self, name: &JournalName) -> Result<&mut Entry, Refusal> {
        self.journals.get_mut(name).ok_or(Refusal::Stale)
    }
}

const CREATE: u8 = 1;
const CHANGE: u8 = 2;
const FINISH: u8 = 3;

impl StateMachine for Catalog {
    type Command = Command;
    type Outcome = Result<(), Refusal>;

    fn encode(command: &Command) -> Vec<u8> {
        let mut out = Writer::new();
        match command {
            Command::Create {
                name,
                request,
                journal,
            } => {
                out.u8(CREATE);
                out.text(name.as_str());
                out.u128(request.0);
                out.u64(journal.0);
            }
            Command::Change { name, from, to } => {
                out.u8(CHANGE);
                out.text(name.as_str());
                out.u64(from.0);
                out.u64(to.0);
            }
            Command::Finish { name, journal } => {
                out.u8(FINISH);
                out.text(name.as_str());
                out.u64(journal.0);
            }
        }
        out.finish()
    }

    fn decode(bytes: &[u8]) -> Option<Command> {
        let mut input = Reader::new(bytes)?;
        let tag = input.u8()?;
        let name = JournalName::new(input.text()?)?;
        let command = match tag {
            CREATE => Command::Create {
                name,
                request: RequestId(input.u128()?),
                journal: JournalId(input.u64()?),
            },
            CHANGE => Command::Change {
                name,
                from: JournalId(input.u64()?),
                to: JournalId(input.u64()?),
            },
            FINISH => Command::Finish {
                name,
                journal: JournalId(input.u64()?),
            },
            _ => return None,
        };
        input.end()?;
        Some(command)
    }

    fn apply(&mut self, at: Seq, command: Command) -> Self::Outcome {
        match command {
            Command::Create {
                name,
                request,
                journal,
            } => {
                if let Some(known) = self.journals.get(&name) {
                    known.is_of(request)?;
                } else {
                    self.new_id(journal)?;
                    self.ids.insert(journal);
                    let entry = Entry::creating(request, journal);
                    self.journals.insert(name, entry);
                }
            }
            Command::Change { name, from, to } => {
                self.new_id(to)?;
                self.entry(&name)?.change(from, to)?;
                self.ids.remove(&from);
                self.ids.insert(to);
            }
            Command::Finish { name, journal } => self.entry(&name)?.finish(journal, at)?,
        }
        self.last = Some(at);
        Ok(())
    }

    fn checkpoint(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.optional(self.last.map(|last| last.0));
        out.count(self.journals.len());
        for (name, entry) in &self.journals {
            out.text(name.as_str());
            entry.write(&mut out);
        }
        out.finish()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let last = input.optional(Seq)?;
        let journals = input.map(|input| {
            let name = JournalName::new(input.text()?)?;
            Some((name, Entry::read(input)?))
        })?;
        input.end()?;
        let mut ids = BTreeSet::new();
        let mut entries = journals.values();
        let fits = entries.all(|entry| entry.fits(last) && ids.insert(entry.id()));
        fits.then_some(Self {
            last,
            journals,
            ids,
        })
    }
}

#[cfg(test)]
mod tests;
