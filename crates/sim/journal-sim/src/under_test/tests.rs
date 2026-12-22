//! The guard of the operator's moves on hand-written lost nodes.

use std::collections::BTreeSet;

use paros_consensus::membership::QuorumSystem;

use super::quorum_kept;
use crate::topology::TaskId;

#[test]
fn a_target_keeps_a_majority_and_not_one_node_less() {
    let lost: BTreeSet<TaskId> = [TaskId(0)].into_iter().collect();
    assert!(quorum_kept(
        QuorumSystem::Majority,
        &lost,
        &[TaskId(0), TaskId(1), TaskId(2)]
    ));
    let lost: BTreeSet<TaskId> = [TaskId(0), TaskId(1)].into_iter().collect();
    assert!(!quorum_kept(
        QuorumSystem::Majority,
        &lost,
        &[TaskId(0), TaskId(1), TaskId(2)]
    ));
}

#[test]
fn a_target_with_a_repeated_node_counts_it_once() {
    // Node 2 lost. The journal takes the target [0, 2, 0] as {0, 2}, which
    // the lost node leaves with no majority.
    let lost: BTreeSet<TaskId> = [TaskId(2)].into_iter().collect();
    assert!(!quorum_kept(
        QuorumSystem::Majority,
        &lost,
        &[TaskId(0), TaskId(2), TaskId(0)]
    ));
    assert!(quorum_kept(
        QuorumSystem::Majority,
        &lost,
        &[TaskId(0), TaskId(1), TaskId(2)]
    ));
}

#[test]
fn a_grid_target_keeps_all_but_one_node() {
    let grid = QuorumSystem::Grid { rows: 2, cols: 2 };
    let target = [TaskId(0), TaskId(1), TaskId(2), TaskId(3)];
    let lost: BTreeSet<TaskId> = [TaskId(0)].into_iter().collect();
    assert!(quorum_kept(grid, &lost, &target));
    // Two lost nodes may be a whole column: no copy of a chosen value is left.
    let lost: BTreeSet<TaskId> = [TaskId(0), TaskId(3)].into_iter().collect();
    assert!(!quorum_kept(grid, &lost, &target));
}
