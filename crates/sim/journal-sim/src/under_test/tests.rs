//! The edge of the kill policy on hand-written live states: one wipe more
//! than the edge allows is refused, and every wipe up to it is allowed.

use std::collections::BTreeSet;

use moonpool_sim::{ShardState, ShardView};

use super::{Edge, NODE, SPARE};
use crate::topology::{Placement, Task, TaskId, Topology};
use crate::under_test::disks::Disks;

/// Nodes 0, 1 and 2 of the first configuration and spares 3 and 4, each
/// in a process of its own (process `id + 1`; process 0 holds the
/// matchmakers).
fn topology() -> Topology {
    let roles = [NODE, NODE, NODE, SPARE, SPARE];
    Topology {
        processes: (0..=5).map(|p| format!("10.0.1.{p}")).collect(),
        placement: Placement {
            split: true,
            used: 5,
            piled: 0,
        },
        tasks: (0u16..)
            .zip(roles)
            .map(|(id, role)| Task {
                id: TaskId(id),
                role,
                process: usize::from(id) + 1,
                address: format!("10.0.1.{}:{}", id + 1, 4500 + id),
            })
            .collect(),
        holders: Vec::new(),
        tolerates: 1,
    }
}

/// What the journal declares: `current`, and `next` during a move, each a
/// list of configurations of node tasks.
fn declared(topology: &Topology, current: &[&[u16]], next: Option<&[u16]>) -> ShardState {
    let hosts = |tasks: &[u16]| -> Vec<String> {
        tasks
            .iter()
            .map(|id| topology.tasks[usize::from(*id)].address.clone())
            .collect()
    };
    let current: Vec<Vec<String>> = current.iter().map(|c| hosts(c)).collect();
    ShardState {
        name: paros_journal::shard::nodes(super::JOURNAL),
        views: vec![ShardView {
            process: None,
            by: None,
            site: "test",
            current: paros_journal::shard::replication(&current),
            next: next.map(|n| paros_journal::shard::replication(&[hosts(n)])),
        }],
    }
}

/// The edge with the processes `wiped` lost (the victim among them), and
/// the nodes `voted` that sent a vote.
fn edge<'a>(
    topology: &'a Topology,
    declared: &'a ShardState,
    history: &'a [moonpool_sim::shard::Replication],
    wiped: &[usize],
    voted: &[u16],
) -> Edge<'a> {
    Edge {
        topology,
        declared,
        history,
        wiped: wiped.iter().copied().collect(),
        disks: Disks::default(),
        voted: voted.iter().copied().map(TaskId).collect(),
        retired: BTreeSet::new(),
        booked: BTreeSet::new(),
        down: BTreeSet::new(),
    }
}

/// The history of a run that declared only `declared`.
fn history(declared: &ShardState) -> Vec<moonpool_sim::shard::Replication> {
    declared.replications()
}

#[test]
fn a_configuration_keeps_a_majority_and_not_one_node_less() {
    let topology = topology();
    let declared = declared(&topology, &[&[0, 1, 2]], None);
    let history = history(&declared);
    // Node 0 (process 1) lost: one of three, the majority stays.
    assert!(edge(&topology, &declared, &history, &[1], &[]).keeps_majorities(0));
    // Nodes 0 and 1 lost: two of three, past the edge.
    assert!(!edge(&topology, &declared, &history, &[1, 2], &[]).keeps_majorities(0));
    // The planted break lets one node more go.
    assert!(edge(&topology, &declared, &history, &[1, 2], &[]).keeps_majorities(1));
}

#[test]
fn a_target_with_a_repeated_node_counts_it_once() {
    let topology = topology();
    let declared = declared(&topology, &[&[0, 1, 2]], None);
    let history = history(&declared);
    // Node 2 (process 3) lost. The journal takes the target [0, 2, 0] as
    // {0, 2}, which the lost node leaves with no majority.
    let edge = edge(&topology, &declared, &history, &[3], &[]);
    assert!(!super::keeps_majority(
        &edge,
        &[TaskId(0), TaskId(2), TaskId(0)]
    ));
    assert!(super::keeps_majority(
        &edge,
        &[TaskId(0), TaskId(1), TaskId(2)]
    ));
}

#[test]
fn each_configuration_of_a_move_keeps_its_majority() {
    let topology = topology();
    // A move from [0, 1, 2] to [0, 2, 3]: node 3 lost alone is one of three
    // in the target; node 1 lost too still leaves each a majority.
    let declared = declared(&topology, &[&[0, 1, 2]], Some(&[0, 2, 3]));
    let history = history(&declared);
    assert!(edge(&topology, &declared, &history, &[2, 4], &[]).keeps_majorities(0));
    // Node 0 and node 2 lost: two of three in both.
    assert!(!edge(&topology, &declared, &history, &[1, 3], &[]).keeps_majorities(0));
}

#[test]
fn each_lost_member_needs_a_fresh_spare() {
    let topology = topology();
    let declared = declared(&topology, &[&[0, 1, 2]], None);
    let history = history(&declared);
    // One lost member, two fresh spares (3 and 4).
    assert!(edge(&topology, &declared, &history, &[1], &[]).can_heal(Some(1), &[]));
    // The victim also holds no spare: wiping spare 3 and 4 leaves none for
    // the lost member 0.
    assert!(!edge(&topology, &declared, &history, &[1, 4, 5], &[]).can_heal(Some(5), &[]));
    // A spare that sent a vote is not fresh.
    assert!(edge(&topology, &declared, &history, &[1, 4], &[]).can_heal(Some(4), &[]));
    assert!(!edge(&topology, &declared, &history, &[1, 4], &[4]).can_heal(Some(4), &[]));
}

#[test]
fn a_lost_member_keeps_its_spare_until_the_move_that_takes_it_out_ends() {
    let topology = topology();
    // The controller moves from [0, 1, 2] onto spare 3 to replace node 1.
    // The move may be abandoned, and spare 3 is then used up: node 1 keeps
    // a fresh spare (4) until the move ends.
    let declared = declared(&topology, &[&[0, 1, 2]], Some(&[0, 2, 3]));
    let history = history(&declared);
    assert!(edge(&topology, &declared, &history, &[2], &[]).can_heal(Some(2), &[]));
    // Spare 4 wiped too: node 1 has no spare left if the move is abandoned.
    assert!(!edge(&topology, &declared, &history, &[2, 5], &[]).can_heal(Some(5), &[]));
    // Once the move ended, only [0, 2, 3] is declared: node 1 needs no
    // spare.
    let after = declared_after(&topology);
    assert!(edge(&topology, &after, &history, &[2, 5], &[]).can_heal(Some(5), &[]));
}

/// The declaration once the move of
/// [`a_lost_member_keeps_its_spare_until_the_move_that_takes_it_out_ends`]
/// ended.
fn declared_after(topology: &Topology) -> ShardState {
    declared(topology, &[&[0, 2, 3]], None)
}

#[test]
fn the_operator_books_no_spare_that_a_heal_needs() {
    let topology = topology();
    let declared = declared(&topology, &[&[0, 1, 2]], None);
    let history = history(&declared);
    // Node 0 lost, spares 3 and 4 fresh: booking one leaves one.
    let lost = edge(&topology, &declared, &history, &[1], &[]);
    assert!(lost.can_heal(None, &[TaskId(1), TaskId(2), TaskId(3)]));
    // Booking both leaves the lost node 0 with none.
    assert!(!lost.can_heal(None, &[TaskId(1), TaskId(3), TaskId(4)]));
    // A move that names a lost node needs a spare for it: with node 0 and
    // spare 4 lost, spare 3 heals node 0, and a move onto [1, 2, 4] needs
    // a second one.
    let two = edge(&topology, &declared, &history, &[1, 5], &[]);
    assert!(two.can_heal(None, &[]));
    assert!(!two.can_heal(None, &[TaskId(1), TaskId(2), TaskId(4)]));
    // A spare booked before is not fresh for a later wipe either.
    let mut booked = edge(&topology, &declared, &history, &[1], &[]);
    booked.booked = [TaskId(3), TaskId(4)].into_iter().collect();
    assert!(!booked.can_heal(Some(1), &[]));
}

#[test]
fn a_spare_that_a_declaration_named_is_used_up() {
    let topology = topology();
    let now = declared(&topology, &[&[0, 1, 2]], None);
    // An earlier move named spare 3; the journal is back on [0, 1, 2].
    let earlier = declared(&topology, &[&[0, 1, 2]], Some(&[0, 1, 3]));
    let history = history(&earlier);
    // Node 0 lost: spare 4 is fresh, spare 3 is used up.
    assert!(edge(&topology, &now, &history, &[1], &[]).can_heal(Some(1), &[]));
    assert!(!edge(&topology, &now, &history, &[1, 5], &[]).can_heal(Some(5), &[]));
}

#[test]
fn a_crashed_member_may_take_the_spare_of_a_lost_node() {
    let topology = topology();
    let declared = declared(&topology, &[&[0, 1, 2]], None);
    // An earlier move named spare 3: spare 4 is the only fresh one.
    let earlier = declared_with(&topology, &[0, 1, 3]);
    let history = history(&earlier);
    // Node 0 lost, spare 4 fresh: the heal has its spare.
    let mut edge = edge(&topology, &declared, &history, &[1], &[]);
    assert!(edge.can_heal(None, &[]));
    // Node 1 is down too: a controller may replace it with spare 4, and
    // node 0 then has none. A wipe of node 0 is refused.
    edge.down = [2].into_iter().collect();
    assert!(!edge.can_heal(None, &[]));
    assert!(!edge.can_heal(Some(1), &[]));
    // With no node lost, a crashed member takes a spare that nothing else
    // needs.
    edge.wiped = BTreeSet::new();
    assert!(edge.can_heal(None, &[]));
}

/// A declaration of a move from [0, 1, 2] onto `next`.
fn declared_with(topology: &Topology, next: &[u16]) -> ShardState {
    declared(topology, &[&[0, 1, 2]], Some(next))
}
