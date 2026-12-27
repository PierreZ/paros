//! The register of an election: who sent a beat lately. Pure, in the memory of
//! one machine.
//!
//! A machine can carry the journals of several elections, and it has one register
//! for them all. A register holds one number for each session, the highest beat that it got.
//! It has no disk and no clock, and it decides nothing: the journal alone says
//! who is a candidate and who has the turn. So a register that starts again with
//! nothing breaks no rule. Its [`birth`](BeatReply::birth) tells the candidates
//! that it forgot.
//!
//! The name of a session is a position of the journal, and no name is used
//! twice. So a register forgets each session that a candidate read the end of:
//! one below the position of the candidate that is not open there.

use std::collections::BTreeMap;

use paros_control::cell::CellId;
use paros_protocol::{BeatReply, BeatRequest, SessionBeat, Status};

/// The register of one machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Register {
    birth: u64,
    /// For each election, by the id of its journal: the highest beat of each session,
    /// by the position of its join.
    beats: BTreeMap<u64, BTreeMap<u64, u64>>,
}

impl Register {
    /// An empty register. `birth` is a new random number for each start of the
    /// process.
    #[must_use]
    pub fn new(birth: u64) -> Self {
        Self {
            birth,
            beats: BTreeMap::new(),
        }
    }

    /// Takes `request`, and answers for a machine in `cell`. A machine in no cell,
    /// or in another one, takes nothing.
    pub fn answer(&mut self, cell: Option<CellId>, request: &BeatRequest) -> BeatReply {
        let refused = match cell {
            None => Some(Status::NotReady),
            Some(cell) if cell.0 != request.cell => Some(Status::OtherCell),
            Some(_) => None,
        };
        if let Some(status) = refused {
            return BeatReply {
                status: status.into(),
                ..BeatReply::default()
            };
        }
        if let Some(open) = &request.open
            && let Some(held) = self.beats.get_mut(&request.election)
        {
            held.retain(|session, _| *session >= open.position || open.sessions.contains(session));
        }
        if let Some(SessionBeat { session, number }) = request.beat {
            let held = self.beats.entry(request.election).or_default();
            // A beat that comes late lowers no number.
            let highest = held.entry(session).or_default();
            *highest = number.max(*highest);
        }
        // An election with no candidate takes no place.
        self.beats.retain(|_, held| !held.is_empty());
        let beats = self.beats.get(&request.election).into_iter().flatten();
        BeatReply {
            status: Status::Done.into(),
            birth: self.birth,
            beats: beats
                .map(|(&session, &number)| SessionBeat { session, number })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests;
