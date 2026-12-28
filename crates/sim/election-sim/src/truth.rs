//! The rules of the election, written a second time for the judges: who has
//! the turn after each record of the journal. It uses no paros crate.

use std::collections::BTreeMap;

use crate::SMALL_SET;
use crate::event::{Act, Life, OLD_LEADER, Turn};

/// How many started checkpoints can wait for their end. One more drops the
/// one for the lowest position.
const OPEN_CHECKPOINTS: usize = 4;

/// An open session.
struct Open {
    session: u64,
    candidate: u128,
    life: Life,
}

/// The whole life of a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Session {
    /// The position of its join.
    pub join: u64,
    /// Its candidate.
    pub life: Life,
    /// The position of the record that ended it.
    pub end: Option<u64>,
    /// The registers in force at its join, one bit for each place. `None` for every
    /// one.
    pub set: Option<u64>,
}

/// Who has the turn at each position, and what the records did.
pub struct Truth {
    /// The turn after the records below each position: `turns[p]` holds
    /// those below `p`.
    pub turns: Vec<Option<Turn>>,
    /// Every session, in the order of the joins.
    pub sessions: Vec<Session>,
    /// The registers in force at the end, as [`Session::set`].
    pub set: Option<u64>,
    /// How often a record did each thing that a campaign must reach.
    pub counts: BTreeMap<&'static str, u64>,
}

/// The truth of no record.
impl Default for Truth {
    fn default() -> Self {
        Self {
            turns: vec![None],
            sessions: Vec::new(),
            set: None,
            counts: BTreeMap::new(),
        }
    }
}

impl Truth {
    /// The truth of `records`.
    ///
    /// # Errors
    ///
    /// A position has no record: the journal let go a record that nobody
    /// read.
    pub fn of(records: &BTreeMap<u64, Act>) -> Result<Self, String> {
        let truth = Self::below_a_gap(records);
        let end = truth.end();
        if records.range(end..).next().is_some() {
            return Err(format!("nobody read the record at position {end}"));
        }
        Ok(truth)
    }

    /// The position after the last record of this truth.
    #[must_use]
    pub fn end(&self) -> u64 {
        self.turns.len() as u64 - 1
    }

    /// The truth of `records` below the first position that has no record.
    #[must_use]
    pub fn below_a_gap(records: &BTreeMap<u64, Act>) -> Self {
        let mut truth = Self::default();
        // In the order of the joins: a vector, where the fold under test
        // has a map.
        let mut open: Vec<Open> = Vec::new();
        // The checkpoints that a record started, and that are not whole yet,
        // and the last whole one.
        let mut started = BTreeMap::new();
        let mut taken = None;
        for (expected, (&at, act)) in (0..).zip(records) {
            if at != expected {
                break;
            }
            let before = truth.turns.last().copied().flatten();
            match *act {
                Act::Begin { covers } if covers <= at && Some(covers) > taken => {
                    started.entry(covers).or_insert(at);
                    if started.len() > OPEN_CHECKPOINTS {
                        started.pop_first();
                    }
                }
                Act::End { covers } if let Some(start) = started.remove(&covers) => {
                    taken = Some(covers);
                    started.retain(|open, _| *open > covers);
                    *truth.counts.entry("checkpoint taken").or_default() += 1;
                    if start > covers {
                        let behind = "checkpoint taken behind another record";
                        *truth.counts.entry(behind).or_default() += 1;
                    }
                }
                _ => {}
            }
            if let Act::Hand { session, set } = *act
                && let Some(first) = open.first().filter(|first| first.session == session)
            {
                let all = |set: Option<u64>| set.map_or(u32::MAX, u64::count_ones);
                let kind = if first.candidate == OLD_LEADER {
                    SMALL_SET
                } else if all(Some(set)) < all(truth.set) {
                    "registers taken out"
                } else {
                    "registers taken in"
                };
                *truth.counts.entry(kind).or_default() += 1;
                truth.set = Some(set);
            }
            let first = open.first().map(|first| first.session);
            if let Some(did) = apply(&mut open, at, act) {
                *truth.counts.entry(did).or_default() += 1;
            }
            if open.last().is_some_and(|one| one.session == at) {
                let life = open.last().map_or(0, |one| one.life);
                truth.sessions.push(Session {
                    join: at,
                    life,
                    end: None,
                    set: truth.set,
                });
            }
            for one in &mut truth.sessions {
                if one.end.is_none() && !open.iter().any(|open| open.session == one.join) {
                    one.end = Some(at);
                }
            }
            let turn = open.first().map(|now| match before {
                Some((term, life)) if first == Some(now.session) => (term, life),
                _ => (at, now.life),
            });
            truth.turns.push(turn);
        }
        truth
    }
}

/// Applies `act` at `at`, and says what a campaign counts.
fn apply(open: &mut Vec<Open>, at: u64, act: &Act) -> Option<&'static str> {
    let place = |open: &[Open], session: u64| open.iter().position(|one| one.session == session);
    match *act {
        Act::Begin { covers } if covers == at => Some("checkpoint at its place"),
        Act::Begin { .. } => Some("checkpoint behind another record"),
        Act::End { .. } | Act::Other => None,
        Act::Join { candidate, life } => {
            if open.iter().any(|one| one.candidate == candidate) {
                return Some("second join");
            }
            open.push(Open {
                session: at,
                candidate,
                life,
            });
            Some("joined")
        }
        Act::Hand { session, .. } => {
            let has_turn = open.first().is_some_and(|first| first.session == session);
            if has_turn {
                open.clear();
            }
            (!has_turn).then_some("record of an ended session")
        }
        Act::Resign { session } | Act::Expire { session, .. } => {
            let Some(place) = place(open, session) else {
                return Some("record of an ended session");
            };
            open.remove(place);
            let resigned = matches!(act, Act::Resign { .. });
            (place == 0).then_some(if resigned {
                "resigned"
            } else {
                "ended by another"
            })
        }
    }
}
