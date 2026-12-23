//! The state of the election: the fold of its journal. Pure.
//!
//! The rules, each judged at the position of a record:
//!
//! 1. **One session for each candidate.** A `Join` opens a session, named by
//!    its position. While that session is open, a second `Join` of the same
//!    candidate does nothing. A name is never used again, so a record of a
//!    session that ended does nothing.
//! 2. **The oldest open session has the turn.** A session gets the turn only
//!    when no older one is open.
//! 3. **The term is the position where the turn moved.** It is the position
//!    of the `Join` when nobody waited, or else of the `Resign` or the
//!    `Expire` that ended the session before. So a term has one holder, and
//!    terms only grow.
//! 4. **An `Expire` names the last record that its writer saw.** A session
//!    that wrote after it stays open.
//! 5. **Renewals are numbered.** A renewal below the last one of the session
//!    does nothing: it is an old write that landed late, and says nothing
//!    about the session now.

use std::collections::BTreeMap;

use paros_consensus::journal::Seq;
use paros_replicated_state_machine::StateMachine;

use super::command::{CandidateId, Command, Input, Session};

/// The number of a turn: the position in the journal where the turn moved
/// to its holder.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TermNumber(pub Seq);

/// An open session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    /// Its candidate.
    pub candidate: CandidateId,
    /// What the candidate says about itself.
    pub data: Vec<u8>,
    /// The position of the last record that kept it alive.
    pub last: Seq,
    /// The number of its last renewal, 0 before the first one.
    pub number: u64,
}

/// Who has the turn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leader {
    /// The term.
    pub term: TermNumber,
    /// The candidate.
    pub candidate: CandidateId,
    /// What the candidate says about itself: its address, for example.
    pub data: Vec<u8>,
}

/// What one command did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It changed the state.
    Done,
    /// It changed nothing: a rule of the module refused it.
    Void,
}

/// The state of the election.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct State {
    /// The open sessions, the oldest first.
    sessions: BTreeMap<Session, Row>,
    /// The term of the oldest session, or `None` when none is open.
    term: Option<TermNumber>,
}

impl State {
    /// Every open session, the oldest first.
    pub fn sessions(&self) -> impl Iterator<Item = (Session, &Row)> {
        self.sessions.iter().map(|(session, row)| (*session, row))
    }

    /// The open session of `candidate`.
    #[must_use]
    pub fn session_of(&self, candidate: CandidateId) -> Option<(Session, &Row)> {
        self.sessions().find(|(_, row)| row.candidate == candidate)
    }

    /// Who has the turn, or `None` when no session is open.
    #[must_use]
    pub fn leader(&self) -> Option<Leader> {
        let (_, row) = self.sessions.first_key_value()?;
        Some(Leader {
            term: self.term?,
            candidate: row.candidate,
            data: row.data.clone(),
        })
    }

    /// Ends `session` by the record at `at`. The turn moves when it had it.
    fn end(&mut self, at: Seq, session: Session) -> Outcome {
        let had_the_turn = self.sessions.keys().next() == Some(&session);
        if self.sessions.remove(&session).is_none() {
            return Outcome::Void;
        }
        if had_the_turn {
            self.term = (!self.sessions.is_empty()).then_some(TermNumber(at));
        }
        Outcome::Done
    }
}

impl StateMachine for State {
    type Command = Command;
    type Outcome = Outcome;

    fn encode(command: &Command) -> Vec<u8> {
        command.encode()
    }

    fn decode(bytes: &[u8]) -> Option<Command> {
        Command::decode(bytes)
    }

    fn apply(&mut self, at: Seq, command: Command) -> Outcome {
        match command {
            Command::Join { candidate, data } => {
                if self.session_of(candidate).is_some() {
                    return Outcome::Void;
                }
                self.term.get_or_insert(TermNumber(at));
                let row = Row {
                    candidate,
                    data,
                    last: at,
                    number: 0,
                };
                self.sessions.insert(Session(at), row);
                Outcome::Done
            }
            Command::Renew { session, number } => match self.sessions.get_mut(&session) {
                Some(row) if number > row.number => {
                    row.last = at;
                    row.number = number;
                    Outcome::Done
                }
                _ => Outcome::Void,
            },
            Command::Resign { session } => self.end(at, session),
            Command::Expire { session, last } => {
                match self.sessions.get(&session) {
                    // A record that names a position above the one it saw
                    // is of no correct candidate, and ends nothing.
                    Some(row) if row.last == last => self.end(at, session),
                    _ => Outcome::Void,
                }
            }
        }
    }

    fn checkpoint(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let Some(term) = self.term else {
            return out;
        };
        out.extend_from_slice(&term.0.0.to_le_bytes());
        for (session, row) in &self.sessions {
            for field in [session.0.0, row.last.0, row.number] {
                out.extend_from_slice(&field.to_le_bytes());
            }
            out.extend_from_slice(&row.candidate.0.to_le_bytes());
            out.extend_from_slice(&(row.data.len() as u64).to_le_bytes());
            out.extend_from_slice(&row.data);
        }
        out
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        let mut input = Input(bytes);
        let mut state = Self::default();
        if input.end().is_some() {
            return Some(state);
        }
        state.term = Some(TermNumber(Seq(input.u64()?)));
        while input.end().is_none() {
            let session = Session(Seq(input.u64()?));
            let last = Seq(input.u64()?);
            let number = input.u64()?;
            let candidate = CandidateId(input.u128()?);
            let len = input.u64()?;
            let row = Row {
                candidate,
                data: input.bytes(len)?.to_vec(),
                last,
                number,
            };
            // A state has one session for each candidate, in order.
            let in_order = state.sessions.keys().next_back() < Some(&session);
            if !in_order || state.session_of(candidate).is_some() {
                return None;
            }
            state.sessions.insert(session, row);
        }
        // A term belongs to an open session.
        (!state.sessions.is_empty()).then_some(state)
    }
}

#[cfg(test)]
mod tests;
