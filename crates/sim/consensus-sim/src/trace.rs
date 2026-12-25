//! What every trace of a walk shares (#1198 (trace checking)): a walk
//! records the steps it took as a [`Trace`] of events, and
//! [`crate::harness`] writes the traces for a model to check.
//!
//! A walk records an event only for a step that changes a party's state,
//! with every argument the step needs, so a trace spec follows the trace
//! with no search. This module holds the rank of a ballot and the names of
//! nodes.

use std::collections::BTreeSet;

pub use moonpool_tla::Trace;
use moonpool_tla::Value;
use paros_consensus::Ballot;

/// The ballots of one run, ranked from 1 in the order of the code. A model
/// numbers its ballots `1..NB`; the code's ballot is `(round, node)`. Only
/// the order matters to Paxos, so the rank keeps all that a model reads.
#[derive(Debug, Default)]
pub struct Ranks {
    ballots: BTreeSet<Ballot>,
}

impl Ranks {
    /// The ranks of `ballots`.
    pub fn new(ballots: impl IntoIterator<Item = Ballot>) -> Self {
        Self {
            ballots: ballots.into_iter().collect(),
        }
    }

    /// How many distinct ballots the run used: the model's `NB`.
    #[must_use]
    pub fn count(&self) -> Value {
        int(self.ballots.len())
    }

    /// The rank of `ballot`, from 1. The zero ballot (no promise, no vote)
    /// is 0, the "none" of every model.
    ///
    /// # Panics
    ///
    /// When `ballot` is not a ballot of the run and not zero.
    #[must_use]
    pub fn of(&self, ballot: Ballot) -> Value {
        if ballot == Ballot::zero() {
            return Value::Int(0);
        }
        let below = self.ballots.range(..ballot).count();
        assert!(
            self.ballots.contains(&ballot),
            "{ballot:?} is not a ballot of the run"
        );
        int(below + 1)
    }
}

/// A count or an index as a TLA+ integer.
///
/// # Panics
///
/// When `n` does not fit an `i64` (never, for a walk).
#[must_use]
pub fn int(n: impl TryInto<i64>) -> Value {
    Value::Int(n.try_into().ok().expect("a walk's numbers fit an i64"))
}

/// The name of node `id` in a trace: `"n<id>"`.
#[must_use]
pub fn node(id: paros_consensus::NodeId) -> Value {
    Value::Str(format!("n{}", id.0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use paros_consensus::NodeId;

    fn ballot(round: u64, node: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(node),
            step: 0,
        }
    }

    #[test]
    fn ranks_follow_the_order_of_the_code() {
        let ranks = Ranks::new([ballot(2, 1), ballot(1, 2), ballot(2, 0)]);
        assert_eq!(ranks.count(), Value::Int(3));
        assert_eq!(ranks.of(ballot(1, 2)), Value::Int(1));
        assert_eq!(ranks.of(ballot(2, 0)), Value::Int(2));
        assert_eq!(ranks.of(ballot(2, 1)), Value::Int(3));
        assert_eq!(ranks.of(Ballot::zero()), Value::Int(0));
    }

    #[test]
    #[should_panic(expected = "not a ballot of the run")]
    fn an_unknown_ballot_has_no_rank() {
        let _ = Ranks::new([ballot(1, 1)]).of(ballot(3, 1));
    }

    #[test]
    fn nodes_are_named_strings() {
        assert_eq!(node(NodeId(4)), Value::from("n4"));
    }
}
