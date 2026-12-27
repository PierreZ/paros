//! What the controllers of the journals of this machine decided last, and which
//! helpers do not answer them. A person sees it in `parosctl status journal`, and the
//! controller of the cell gives a helper to another machine because of it.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use paros_control::cell::{Decided, IndexSeat, Task};
use paros_journal::task::{Decision, Silent};

/// The last decision of one controller.
struct Last {
    decision: Decision,
    /// When the first decision like it came, with no other one since.
    since: Duration,
    /// The tasks that did not answer at the last beat.
    silent: BTreeMap<IndexSeat, u64>,
}

/// The last decision of each controller of a journal that runs here.
#[derive(Default)]
pub(crate) struct Decisions(Mutex<BTreeMap<Task, Last>>);

impl Decisions {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Task, Last>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The controller `task` made `decision` at `now`, and found `silent`.
    pub(crate) fn take(&self, task: Task, decision: &Decision, silent: &Silent, now: Duration) {
        let silent = silent.iter();
        let silent = silent.filter_map(|(role, generation)| {
            let seat = IndexSeat::of(*role)?;
            Some((seat, *generation))
        });
        let mut all = self.lock();
        let before = all.get(&task);
        let before = before.filter(|last| goes_on(&last.decision, decision));
        let last = Last {
            decision: decision.clone(),
            since: before.map_or(now, |last| last.since),
            silent: silent.collect(),
        };
        all.insert(task, last);
    }

    /// The controller `task` stopped, and never decides again.
    pub(crate) fn forget(&self, task: Task) {
        self.lock().remove(&task);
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
                silent: last.silent.clone(),
            };
            (*task, decided)
        });
        decided.collect()
    }
}

/// Whether `now` is the decision `before` that goes on: the same kind, which still names
/// one of the same members, or named none and names none.
fn goes_on(before: &Decision, now: &Decision) -> bool {
    let (nodes, matchmakers) = (before.nodes(), before.matchmakers());
    let shares = now.nodes().iter().any(|id| nodes.contains(id))
        || now.matchmakers().iter().any(|id| matchmakers.contains(id));
    let names = |one: &Decision| !one.nodes().is_empty() || !one.matchmakers().is_empty();
    before.kind() == now.kind() && (shares || !names(before) && !names(now))
}

#[cfg(test)]
mod tests {
    use paros_consensus::NodeId;
    use paros_consensus::journal::JournalId;
    use paros_control::cell::TenantId;
    use paros_journal::config::Role;
    use paros_journal::task::{HoldReason, Kind};

    use super::*;

    /// The time goes on while the hold names one of the same nodes, and starts again
    /// with another node or another kind.
    #[test]
    fn a_decision_lasts_as_long_as_what_it_names() {
        let task = Task {
            tenant: TenantId(1),
            journal: JournalId(2),
            role: Role::Controller(NodeId(3)),
        };
        let no_spare = |node| Decision::Hold(HoldReason::NoSpare { node: NodeId(node) });
        let lost = |missing: &[u64]| {
            Decision::Hold(HoldReason::GcNotEffective {
                prior: Vec::new(),
                missing: missing.iter().copied().map(NodeId).collect(),
            })
        };
        let decisions = Decisions::default();
        let second = Duration::from_secs;
        assert!(decisions.at(second(1)).is_empty());
        let mut seen = Vec::new();
        for (at, decision) in [
            (1, Decision::Steady),
            (2, Decision::Steady),
            (5, no_spare(7)),
            (6, no_spare(7)),
            (7, no_spare(8)),
            (9, lost(&[8, 9])),
            (10, lost(&[9])),
            (12, Decision::Steady),
        ] {
            decisions.take(task, &decision, &Silent::new(), second(at));
            let decided = decisions.at(second(at + 1)).remove(&task);
            let decided = decided.expect("a decision");
            seen.push((decided.kind, decided.nodes, decided.lasts.as_secs()));
        }
        let expected = [
            (Kind::Steady, vec![], 1),
            (Kind::Steady, vec![], 2),
            (Kind::NoSpare, vec![NodeId(7)], 1),
            (Kind::NoSpare, vec![NodeId(7)], 2),
            (Kind::NoSpare, vec![NodeId(8)], 1),
            (Kind::GcNotEffective, vec![NodeId(8), NodeId(9)], 1),
            (Kind::GcNotEffective, vec![NodeId(9)], 2),
            (Kind::Steady, vec![], 1),
        ];
        assert_eq!(seen, expected);
    }
}
