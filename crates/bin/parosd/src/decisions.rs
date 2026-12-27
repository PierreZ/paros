//! What the controllers of the journals of this machine decided last. A person
//! sees it in `parosctl status journal`.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use paros_control::cell::{Decided, Task};
use paros_journal::task::Decision;

/// The last decision of one controller.
struct Last {
    decision: Decision,
    /// When the first decision of this kind came, with no other kind since.
    since: Duration,
}

/// The last decision of each controller of a journal that runs here.
#[derive(Default)]
pub(crate) struct Decisions(Mutex<BTreeMap<Task, Last>>);

impl Decisions {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Task, Last>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The controller `task` made `decision` at `now`.
    pub(crate) fn take(&self, task: Task, decision: &Decision, now: Duration) {
        let mut all = self.lock();
        let before = all.get(&task);
        let before = before.filter(|last| last.decision.kind() == decision.kind());
        let last = Last {
            decision: decision.clone(),
            since: before.map_or(now, |last| last.since),
        };
        all.insert(task, last);
    }

    /// What each controller decided, at `now`.
    pub(crate) fn at(&self, now: Duration) -> BTreeMap<Task, Decided> {
        let all = self.lock();
        let decided = all.iter().map(|(task, last)| {
            let decided = Decided {
                kind: last.decision.kind(),
                nodes: last.decision.nodes(),
                matchmakers: last.decision.matchmakers(),
                lasts: now.saturating_sub(last.since),
            };
            (*task, decided)
        });
        decided.collect()
    }
}

#[cfg(test)]
mod tests {
    use paros_consensus::NodeId;
    use paros_consensus::journal::JournalId;
    use paros_control::cell::TenantId;
    use paros_journal::config::Role;
    use paros_journal::task::{HoldReason, Kind};

    use super::*;

    /// The time goes on while the kind stays, also when the hold names another
    /// node, and starts again with another kind.
    #[test]
    fn a_decision_lasts_as_long_as_its_kind() {
        let task = Task {
            tenant: TenantId(1),
            journal: JournalId(2),
            role: Role::Controller(NodeId(3)),
        };
        let no_spare = |node| Decision::Hold(HoldReason::NoSpare { node: NodeId(node) });
        let decisions = Decisions::default();
        let second = Duration::from_secs;
        assert!(decisions.at(second(1)).is_empty());
        let mut seen = Vec::new();
        for (at, decision) in [
            (1, Decision::Steady),
            (5, no_spare(7)),
            (6, no_spare(8)),
            (9, Decision::Steady),
        ] {
            decisions.take(task, &decision, second(at));
            let decided = decisions.at(second(at + 1)).remove(&task);
            let decided = decided.expect("a decision");
            seen.push((decided.kind, decided.nodes, decided.lasts.as_secs()));
        }
        let expected = [
            (Kind::Steady, vec![], 1),
            (Kind::NoSpare, vec![NodeId(7)], 1),
            (Kind::NoSpare, vec![NodeId(8)], 2),
            (Kind::Steady, vec![], 1),
        ];
        assert_eq!(seen, expected);
    }
}
