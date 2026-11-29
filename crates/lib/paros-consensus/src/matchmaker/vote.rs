//! The matchmaker's **acceptor half of a single decree**, over a durable
//! [`DecreeRecord`]: the successor decree of a generation and the decree of
//! each heal of a sealed segment (R8) take the same steps.
//!
//! Each step reconstructs the shared [`Acceptor`] role over the record (a
//! one-value log: slot zero, floor at zero, no tri-state), runs it, and folds
//! it back. There is no second Paxos kernel: the promise and the vote are the
//! role's, and the record is only their persisted shape. A step reports
//! whether the record changed, and the matchmaker then stages its scalars
//! whole, durable before the answer leaves.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use super::{DecreeRecord, HealVotes};
use crate::acceptor::{AcceptOutcome, Acceptor, PrepareOutcome};
use crate::contract::write::AcceptorWrite;
use crate::types::{Ballot, Slot, Weigh};

/// The one slot a single decree runs over.
const DECREE_SLOT: Slot = Slot(0);

/// What one step of a single decree answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Vote<V> {
    /// Phase 1b: the promise holds, with the vote cast so far.
    Promised {
        /// The highest-ballot vote this acceptor cast, if any.
        vote: Option<(Ballot, V)>,
    },
    /// Phase 2b: the vote is cast.
    Accepted,
    /// A higher promise refused the step.
    Nacked {
        /// The promise that refused it.
        promised: Ballot,
    },
}

impl<V: Clone + PartialEq + Weigh> DecreeRecord<V> {
    /// The shared acceptor over this record.
    fn acceptor(&self) -> Acceptor<V> {
        let records = self
            .vote
            .clone()
            .map_or_default(|vote| BTreeMap::from([(DECREE_SLOT, vote)]));
        let acceptor = Acceptor::new(self.promised, records, DECREE_SLOT, BTreeMap::new());
        // The decree's acceptor is exactly the durable record.
        assert!(
            acceptor.promised() == self.promised,
            "the decree acceptor holds the durable promise"
        );
        assert!(
            acceptor.record(DECREE_SLOT).cloned() == self.vote,
            "the decree acceptor holds the durable vote"
        );
        acceptor
    }

    /// Fold `acceptor` back into the record, and return whether the record
    /// changed. The acceptor reports a write for a vote that it records again
    /// at the same ballot (a peer that sent its `Accept` two times), so the
    /// change is judged on the record, never on the report: a step that
    /// changed nothing stages nothing.
    fn store(&mut self, acceptor: &Acceptor<V>, writes: &[AcceptorWrite<V>]) -> bool {
        let before = self.clone();
        self.promised = acceptor.promised();
        self.vote = acceptor.record(DECREE_SLOT).cloned();
        let changed = *self != before;
        // A change always comes with a write of the acceptor.
        assert!(
            !changed || !writes.is_empty(),
            "a decree record changes only with a write"
        );
        // The promise is monotone, and a vote never outranks it.
        assert!(
            self.promised >= before.promised,
            "the decree promise never falls"
        );
        assert!(
            self.vote.as_ref().is_none_or(|(b, _)| *b <= self.promised),
            "a decree vote never outranks the decree promise"
        );
        changed
    }

    /// Phase 1b at `ballot`. Returns the answer and whether the record
    /// changed (a write to stage).
    ///
    /// # Panics
    ///
    /// If the acceptor breaks its own contract: a programmer error.
    pub(super) fn prepare(&mut self, ballot: Ballot) -> (Vote<V>, bool) {
        let mut acceptor = self.acceptor();
        let mut writes = Vec::new();
        match acceptor.prepare(ballot, DECREE_SLOT, &mut writes) {
            // The floor is slot zero and so is the prepare, so a below-floor
            // refusal is not expressible here.
            PrepareOutcome::Promised { .. } => {
                let changed = self.store(&acceptor, &writes);
                assert!(
                    self.promised == ballot,
                    "a decree promise lands on the prepared ballot"
                );
                let vote = self.vote.clone();
                (Vote::Promised { vote }, changed)
            }
            PrepareOutcome::Refused | PrepareOutcome::BelowFloor => {
                assert!(writes.is_empty(), "a refused prepare writes nothing");
                assert!(
                    acceptor.promised() > ballot,
                    "a decree Nack names a higher promise"
                );
                let promised = acceptor.promised();
                (Vote::Nacked { promised }, false)
            }
        }
    }

    /// Phase 2b of `value` at `ballot`. Returns the answer and whether the
    /// record changed.
    ///
    /// # Panics
    ///
    /// If the acceptor breaks its own contract: a programmer error.
    pub(super) fn accept(&mut self, ballot: Ballot, value: V) -> (Vote<V>, bool) {
        let mut acceptor = self.acceptor();
        let mut writes = Vec::new();
        match acceptor.admit(ballot, DECREE_SLOT) {
            // A vote is a promise too: the acceptor raises the promise before
            // it records, exactly as the log wiring does.
            AcceptOutcome::Admitted => {
                acceptor.set_promise(ballot, &mut writes);
                acceptor.record_accepted(DECREE_SLOT, ballot, value, &mut writes);
                let changed = self.store(&acceptor, &writes);
                assert!(
                    self.promised == ballot,
                    "a decree vote lands with the promise at its ballot"
                );
                assert!(
                    self.vote.as_ref().is_some_and(|(b, _)| *b == ballot),
                    "a decree vote is recorded at its ballot"
                );
                (Vote::Accepted, changed)
            }
            AcceptOutcome::Refused | AcceptOutcome::BelowFloor => {
                assert!(writes.is_empty(), "a refused accept writes nothing");
                assert!(
                    acceptor.promised() > ballot,
                    "a decree Nack names a higher promise"
                );
                let promised = acceptor.promised();
                (Vote::Nacked { promised }, false)
            }
        }
    }

    /// Merge a record that a handover carried: the maximum promise and the
    /// higher-ballot vote (`CloseStop` and `Activate` of
    /// `specs/tla/heal-chain/`). A value chosen in a generation has a vote
    /// in every quorum of it, and every vote above it has the same value
    /// (P2c), so the higher vote keeps the chosen value. Returns whether the
    /// record changed.
    ///
    /// # Panics
    ///
    /// If two votes at one ballot differ: a proposer proposes one value at a
    /// ballot, and the ballots of two generations are disjoint (the fence of
    /// `heal-chain/`, `OneValue`), so this is a detected safety violation.
    pub(super) fn merge(&mut self, other: &Self) -> bool {
        let before = self.clone();
        self.promised = self.promised.max(other.promised);
        match (&self.vote, &other.vote) {
            (Some((held, value)), Some((theirs, other_value))) => match held.cmp(theirs) {
                Ordering::Equal => assert!(
                    value == other_value,
                    "R8: one value is voted at each ballot of a decree"
                ),
                Ordering::Greater => {}
                Ordering::Less => self.vote.clone_from(&other.vote),
            },
            (None, Some(_)) => self.vote.clone_from(&other.vote),
            (_, None) => {}
        }
        assert!(
            self.promised >= before.promised,
            "a merged decree record keeps its own promise"
        );
        assert!(
            self.promised >= other.promised,
            "a merged decree record keeps the carried promise"
        );
        assert!(
            self.vote.as_ref().map(|(b, _)| *b) >= other.vote.as_ref().map(|(b, _)| *b),
            "a merged decree record keeps the carried vote or a higher one"
        );
        assert!(
            self.vote.as_ref().map(|(b, _)| *b) >= before.vote.as_ref().map(|(b, _)| *b),
            "a merged decree record keeps its own vote or a higher one"
        );
        assert!(
            self.vote.as_ref().is_none_or(|(b, _)| *b <= self.promised),
            "a merged decree vote never outranks the merged promise"
        );
        *self != before
    }
}

/// Merge the heal decree records `from` into `into`, record by record
/// ([`DecreeRecord::merge`]): the close of a handover over its stop quorum,
/// and the activation of a member of the new set.
///
/// # Panics
///
/// If two votes at one ballot of one heal differ (see
/// [`DecreeRecord::merge`]).
pub(super) fn merge_heal_votes(into: &mut HealVotes, from: &HealVotes) {
    for (segment, heals) in from.iter().filter(|(_, heals)| !heals.is_empty()) {
        let held = into.entry(*segment).or_default();
        for (number, record) in heals {
            if let Some(mine) = held.get_mut(number) {
                mine.merge(record);
            } else {
                held.insert(*number, record.clone());
            }
        }
    }
    assert!(
        from.iter().all(|(segment, heals)| heals
            .keys()
            .all(|k| into.get(segment).is_some_and(|held| held.contains_key(k)))),
        "a merge keeps every heal record it heard"
    );
}

#[cfg(test)]
mod tests {
    use super::Vote;
    use crate::matchmaker::DecreeRecord;
    use crate::membership::MatchmakerId;
    use crate::types::{Ballot, NodeId};

    fn ballot(round: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(1),
        }
    }

    fn value(id: u64) -> Vec<MatchmakerId> {
        vec![MatchmakerId(id)]
    }

    #[test]
    fn a_promise_then_a_vote_then_a_lower_prepare_is_refused() {
        let mut record = DecreeRecord::<Vec<MatchmakerId>>::default();
        assert_eq!(
            record.prepare(ballot(2)),
            (Vote::Promised { vote: None }, true)
        );
        // The same promise again writes nothing.
        assert_eq!(
            record.prepare(ballot(2)),
            (Vote::Promised { vote: None }, false)
        );
        assert_eq!(record.accept(ballot(2), value(7)), (Vote::Accepted, true));
        // The same Accept again (its answer was lost) changes nothing.
        assert_eq!(record.accept(ballot(2), value(7)), (Vote::Accepted, false));
        assert_eq!(
            record.prepare(ballot(1)),
            (
                Vote::Nacked {
                    promised: ballot(2)
                },
                false
            )
        );
        assert_eq!(
            record.accept(ballot(1), value(8)),
            (
                Vote::Nacked {
                    promised: ballot(2)
                },
                false
            )
        );
        assert_eq!(
            record.prepare(ballot(3)),
            (
                Vote::Promised {
                    vote: Some((ballot(2), value(7)))
                },
                true
            )
        );
    }

    #[test]
    fn a_merge_keeps_the_higher_promise_and_the_higher_vote() {
        let mut low = DecreeRecord {
            promised: ballot(5),
            vote: Some((ballot(1), value(1))),
        };
        let high = DecreeRecord {
            promised: ballot(3),
            vote: Some((ballot(3), value(3))),
        };
        assert!(low.merge(&high));
        assert_eq!(low.promised, ballot(5));
        assert_eq!(low.vote, Some((ballot(3), value(3))));
        // A merge with what it holds changes nothing.
        assert!(!low.clone().merge(&low));
        // Its own higher vote stays over a lower carried one.
        let mut own = high.clone();
        assert!(own.merge(&DecreeRecord {
            promised: ballot(6),
            vote: Some((ballot(1), value(1))),
        }));
        assert_eq!(own.vote, Some((ballot(3), value(3))));
        assert_eq!(own.promised, ballot(6));
        // A record with no vote takes the carried one.
        let mut empty = DecreeRecord::default();
        assert!(empty.merge(&high));
        assert_eq!(empty, high);
    }

    #[test]
    #[should_panic(expected = "R8: one value is voted at each ballot of a decree")]
    fn two_values_at_one_ballot_are_a_safety_violation() {
        let mut a = DecreeRecord {
            promised: ballot(2),
            vote: Some((ballot(2), value(1))),
        };
        a.merge(&DecreeRecord {
            promised: ballot(2),
            vote: Some((ballot(2), value(2))),
        });
    }
}
