//! The guard of the operator's moves on hand-written lost nodes.

use std::collections::BTreeSet;

use super::majority_kept;
use crate::topology::TaskId;

#[test]
fn a_target_keeps_a_majority_and_not_one_node_less() {
    let lost: BTreeSet<TaskId> = [TaskId(0)].into_iter().collect();
    assert!(majority_kept(&lost, &[TaskId(0), TaskId(1), TaskId(2)]));
    let lost: BTreeSet<TaskId> = [TaskId(0), TaskId(1)].into_iter().collect();
    assert!(!majority_kept(&lost, &[TaskId(0), TaskId(1), TaskId(2)]));
}

#[test]
fn a_target_with_a_repeated_node_counts_it_once() {
    // Node 2 lost. The journal takes the target [0, 2, 0] as {0, 2}, which
    // the lost node leaves with no majority.
    let lost: BTreeSet<TaskId> = [TaskId(2)].into_iter().collect();
    assert!(!majority_kept(&lost, &[TaskId(0), TaskId(2), TaskId(0)]));
    assert!(majority_kept(&lost, &[TaskId(0), TaskId(1), TaskId(2)]));
}
