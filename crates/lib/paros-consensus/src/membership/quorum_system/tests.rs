use std::collections::BTreeSet;

use super::QuorumSystem;

fn set(v: &[u8]) -> BTreeSet<u8> {
    v.iter().copied().collect()
}

/// The well-formedness arm: the layout must tile the membership, with at
/// least two rows and two columns (Compartmentalized Paxos §3.2,
/// `r, w >= f + 1` with `f >= 1`).
#[test]
fn a_grid_admits_exactly_what_it_tiles_from_two_by_two() {
    let g = QuorumSystem::grid;
    assert!(g(2, 2).admits(4));
    assert!(g(2, 3).admits(6));
    assert!(g(3, 2).admits(6));
    assert!(
        !g(1, 6).admits(6),
        "a 1 × n grid survives no Phase-1 failure"
    );
    assert!(
        !g(6, 1).admits(6),
        "an n × 1 grid survives no Phase-2 failure"
    );
    assert!(!g(1, 1).admits(1));
    assert!(!g(2, 3).admits(5));
    assert!(!g(2, 3).admits(7));
    assert!(!g(0, 6).admits(6));
    assert!(!g(6, 0).admits(6));
    assert!(!g(usize::MAX, 2).admits(6), "no overflow");
    // Every small layout: admitted exactly at two by two or more, tiled.
    for rows in 0..=4 {
        for cols in 0..=4 {
            for n in 0..=17 {
                assert_eq!(
                    g(rows, cols).admits(n),
                    rows >= 2 && cols >= 2 && rows * cols == n,
                    "rows {rows}, cols {cols}, n {n}"
                );
            }
        }
    }
}

/// A Phase-2 quorum is one whole column, a Phase-1 quorum one whole row
/// (SRSM §3.2), and votes from two columns never add up.
#[test]
fn a_column_decides_and_a_row_elects() {
    // Three rows of two: columns {0, 2, 4} and {1, 3, 5}.
    let grid = QuorumSystem::grid(3, 2);
    let members: Vec<u8> = (0..6).collect();
    assert_eq!(grid.phase2_quorum_size(6), 3);
    assert_eq!(grid.phase1_quorum_size(6), 2);
    assert!(grid.is_phase2_quorum_in(&members, &set(&[0, 2, 4]), Some(0)));
    assert!(
        !grid.is_phase2_quorum_in(&members, &set(&[0, 2]), Some(0)),
        "two of a column of three decide nothing"
    );
    assert!(
        !grid.is_phase2_quorum_in(&members, &set(&[0, 2, 4]), Some(1)),
        "a column decides only its own slots"
    );
    assert!(grid.is_phase2_quorum(&members, &set(&[1, 3, 5])));
    assert!(
        !grid.is_phase2_quorum(&members, &set(&[0, 2, 3, 5])),
        "votes from two columns never add up"
    );
    assert!(grid.is_phase1_quorum(&members, &set(&[2, 3])));
    assert!(
        !grid.is_phase1_quorum(&members, &set(&[0, 3])),
        "one acceptor of every column is no row"
    );
    assert!(
        !grid.is_phase1_quorum(&members, &set(&[0, 2, 4])),
        "a column is no row"
    );
    assert_eq!(grid.row_of(7), Some(1));
    assert!(grid.is_phase1_quorum_in(&members, &set(&[2, 3]), Some(1)));
    assert!(!grid.is_phase1_quorum_in(&members, &set(&[2]), Some(1)));
}

/// Every Phase-1 quorum of a small grid meets every Phase-2 quorum, by
/// brute force over every subset.
#[test]
fn every_phase1_quorum_meets_every_column() {
    for rows in 2..=3usize {
        for cols in 2..=3usize {
            let grid = QuorumSystem::grid(rows, cols);
            let members: Vec<u32> = (0..u32::try_from(rows * cols).unwrap()).collect();
            assert!(grid.admits(members.len()));
            let subsets: Vec<BTreeSet<u32>> = (0u32..(1 << members.len()))
                .map(|mask| {
                    members
                        .iter()
                        .copied()
                        .filter(|m| mask & (1 << m) != 0)
                        .collect()
                })
                .collect();
            for p in subsets
                .iter()
                .filter(|s| grid.is_phase1_quorum(&members, s))
            {
                for c in subsets
                    .iter()
                    .filter(|s| grid.is_phase2_quorum(&members, s))
                {
                    assert!(
                        p.intersection(c).next().is_some(),
                        "rows {rows}, cols {cols}: {p:?} misses {c:?}"
                    );
                }
            }
        }
    }
}

/// A majority admits every non-empty membership.
#[test]
fn a_majority_admits_every_nonempty_membership() {
    for n in 1..=7 {
        assert!(QuorumSystem::Majority.admits(n));
        // Two majorities always meet.
        let q = QuorumSystem::Majority;
        assert!(q.phase1_quorum_size(n) + q.phase2_quorum_size(n) > n);
    }
    assert!(!QuorumSystem::Majority.admits(0));
}

/// The failures a system survives with both phases still possible (PR
/// #1064 (gone-node gap)): a majority survives a minority, and a grid
/// `min(rows, cols) - 1`: Phase 1 dies when a whole column is lost, Phase 2
/// when every column lost one.
#[test]
fn a_system_survives_the_failures_both_phases_allow() {
    assert_eq!(QuorumSystem::Majority.tolerated_failures(3), 1);
    assert_eq!(QuorumSystem::Majority.tolerated_failures(4), 1);
    assert_eq!(QuorumSystem::Majority.tolerated_failures(5), 2);
    assert_eq!(QuorumSystem::grid(2, 2).tolerated_failures(4), 1);
    assert_eq!(QuorumSystem::grid(3, 2).tolerated_failures(6), 1);
    assert_eq!(QuorumSystem::grid(3, 3).tolerated_failures(9), 2);
    // A short column bounds the grid: Phase 1 dies once both acceptors of
    // one column are gone, however many columns there are.
    assert_eq!(QuorumSystem::grid(2, 3).tolerated_failures(6), 1);
    assert_eq!(QuorumSystem::grid(2, 4).tolerated_failures(8), 1);
    assert_eq!(QuorumSystem::grid(2, 2).tolerated_failures(5), 0, "untiled");
}

/// A column past the last one holds no Phase-2 quorum, even when the
/// members it would step over voted.
#[test]
fn a_column_out_of_the_grid_holds_no_phase2_quorum() {
    let grid = QuorumSystem::grid(2, 3);
    let members: Vec<u8> = (0..6).collect();
    let voters = set(&[0, 3]);
    assert!(grid.is_phase2_quorum_in(&members, &voters, Some(0)));
    assert!(!grid.is_phase2_quorum_in(&members, &voters, Some(3)));
}

/// The seal of decision 31 (#1209): on a grid a Phase-1 quorum and one
/// voter in each row; under a majority the Phase-1 quorum alone.
#[test]
fn a_seal_asks_one_voter_in_each_row_of_a_grid() {
    // A 3 x 2 grid: rows {0, 1}, {2, 3}, {4, 5}; columns {0, 2, 4} and
    // {1, 3, 5}.
    let members: Vec<u8> = (0..6).collect();
    let grid = QuorumSystem::grid(3, 2);
    assert!(grid.is_phase1_quorum(&members, &set(&[2, 3])));
    assert!(
        !grid.is_phase1_seal(&members, &set(&[2, 3])),
        "one row is a Phase-1 quorum, not a seal"
    );
    assert!(
        !grid.is_phase1_seal(&members, &set(&[0, 2, 3])),
        "the row {{4, 5}} heard nothing"
    );
    assert!(grid.is_phase1_seal(&members, &set(&[0, 2, 3, 4])));
    assert!(
        !grid.is_phase1_seal(&members, &set(&[0, 3, 4])),
        "one voter in each row is no seal without a whole row"
    );
    assert!(
        !grid.is_phase1_seal(&members, &set(&[0, 7, 9])),
        "a stranger seals no row"
    );
    let majority = QuorumSystem::Majority;
    for voters in [set(&[0, 1, 2]), set(&[0, 1, 2, 3]), set(&[5])] {
        assert_eq!(
            majority.is_phase1_seal(&members, &voters),
            majority.is_phase1_quorum(&members, &voters)
        );
    }
}
