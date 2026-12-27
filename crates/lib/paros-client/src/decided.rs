//! What a controller of a journal [`Decided`], to and from the wire.

use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::{Decided, IndexRole, IndexSeat};
use paros_journal::task::Kind;
use paros_protocol::{DecisionReport, SilentTask};

/// `decided`, for the wire.
#[must_use]
pub fn to_wire(decided: &Decided) -> DecisionReport {
    let silent = |(seat, generation): (&IndexSeat, &u64)| SilentTask {
        role: seat.role.name().to_owned(),
        index: seat.index,
        generation: *generation,
    };
    DecisionReport {
        kind: decided.kind.name().to_owned(),
        nodes: decided.nodes.iter().map(|id| id.0).collect(),
        matchmakers: decided.matchmakers.iter().map(|id| id.0).collect(),
        lasts_ms: u64::try_from(decided.lasts.as_millis()).unwrap_or(u64::MAX),
        silent: decided.silent.iter().map(silent).collect(),
    }
}

/// The decision of `wire`, or `None` when a machine of another version made one
/// of a kind that this program does not know.
#[must_use]
pub fn from_wire(wire: &DecisionReport) -> Option<Decided> {
    let silent = |task: &SilentTask| {
        let role = IndexRole::of_name(&task.role)?;
        let index = task.index;
        Some((IndexSeat { role, index }, task.generation))
    };
    Some(Decided {
        kind: Kind::of_name(&wire.kind)?,
        nodes: wire.nodes.iter().copied().map(NodeId).collect(),
        matchmakers: wire.matchmakers.iter().copied().map(MatchmakerId).collect(),
        lasts: Duration::from_millis(wire.lasts_ms),
        silent: wire.silent.iter().filter_map(silent).collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_decision_arrives_whole_and_an_unknown_kind_is_no_decision() {
        let of_each = IndexRole::ALL.into_iter().zip(1..);
        let silent = of_each.map(|(role, index)| (IndexSeat { role, index }, u64::from(index) + 1));
        let decided = Decided {
            kind: Kind::Phase1Lost,
            nodes: vec![NodeId(1), NodeId(2)],
            matchmakers: vec![MatchmakerId(3)],
            lasts: Duration::from_millis(4),
            silent: silent.collect(),
        };
        let wire = to_wire(&decided);
        assert_eq!(from_wire(&wire), Some(decided));
        let of_later = DecisionReport {
            kind: "of_a_later_version".to_owned(),
            ..wire
        };
        assert_eq!(from_wire(&of_later), None);
    }
}
