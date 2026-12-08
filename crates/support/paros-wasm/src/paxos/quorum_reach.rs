//! The quorum picker of the site's grid-quorums page (#951 (live
//! Engineering pages)): the reader stops some acceptors of a grid, and
//! `paros-consensus`'s own quorum boundary
//! ([`AcceptorConfig::has_phase1_quorum`],
//! [`AcceptorConfig::has_phase2_quorum_in`]) says whether an election and a
//! write in each column can still finish. The page computes nothing.

use std::collections::BTreeSet;

use paros_consensus::NodeId;
use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
use serde::{Deserialize, Serialize};

/// The most rows and the most columns the picker takes.
pub const MAX_SIDE: usize = 4;

/// What the reader asks: the shape and the acceptors that are down.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReachRequest {
    /// Rows of the grid: the acceptors of one column.
    pub rows: usize,
    /// Columns of the grid.
    pub cols: usize,
    /// The acceptors that are down, by index in the membership.
    #[serde(default)]
    pub down: Vec<u64>,
}

/// What `paros-consensus` answers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReachView {
    /// Rows of the grid.
    pub rows: usize,
    /// Columns of the grid.
    pub cols: usize,
    /// For each acceptor, by index: its row and its column.
    pub cells: Vec<(usize, usize)>,
    /// Whether the acceptors that are up hold a Phase-1 quorum: an election
    /// and a tail read can finish.
    pub phase1: bool,
    /// For each column: whether every acceptor of it is up, so a slot that
    /// runs in that column can be chosen.
    pub phase2: Vec<bool>,
}

/// Answer `request`.
///
/// # Errors
///
/// Rows or columns outside 2 to [`MAX_SIDE`] (the core refuses a grid below
/// two by two), or a down acceptor that is not in the membership.
pub fn reach(request: &ReachRequest) -> Result<ReachView, String> {
    let (rows, cols) = (request.rows, request.cols);
    if !(2..=MAX_SIDE).contains(&rows) || !(2..=MAX_SIDE).contains(&cols) {
        return Err(format!("a grid has 2 to {MAX_SIDE} rows and columns"));
    }
    let system = QuorumSystem::grid(rows, cols);
    let members: Vec<NodeId> = (0..(rows * cols) as u64).map(NodeId).collect();
    if let Some(bad) = request.down.iter().find(|d| **d >= members.len() as u64) {
        return Err(format!("no acceptor {bad}"));
    }
    let config = AcceptorConfig::new(members.clone(), system);
    let up: BTreeSet<NodeId> = members
        .iter()
        .copied()
        .filter(|m| !request.down.contains(&m.0))
        .collect();
    Ok(ReachView {
        rows,
        cols,
        cells: (0..rows * cols).map(|i| (i / cols, i % cols)).collect(),
        phase1: config.has_phase1_quorum(&up),
        phase2: (0..cols)
            .map(|c| config.has_phase2_quorum_in(&up, Some(c)))
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(rows: usize, cols: usize, down: &[u64]) -> ReachView {
        reach(&ReachRequest {
            rows,
            cols,
            down: down.to_vec(),
        })
        .expect("a valid shape")
    }

    #[test]
    fn every_quorum_holds_when_all_are_up() {
        let view = ask(2, 3, &[]);
        assert_eq!((view.rows, view.cols), (2, 3));
        assert!(view.phase1);
        assert_eq!(view.phase2, vec![true; 3]);
    }

    #[test]
    fn one_down_stops_its_column_only() {
        // Column 1 holds acceptors 1 and 4 (row-major).
        let view = ask(2, 3, &[4]);
        assert!(view.phase1, "one acceptor of each column still answers");
        assert_eq!(view.phase2, vec![true, false, true]);
    }

    #[test]
    fn a_whole_column_down_stops_every_election() {
        let view = ask(2, 3, &[1, 4]);
        assert!(
            !view.phase1,
            "an election needs an acceptor of every column"
        );
        assert_eq!(view.phase2, vec![true, false, true]);
    }

    #[test]
    fn one_down_in_each_column_stops_every_write() {
        let view = ask(2, 3, &[0, 4, 2]);
        assert!(view.phase1);
        assert_eq!(view.phase2, vec![false; 3]);
    }

    #[test]
    fn a_shape_out_of_its_bounds_is_refused() {
        let refuse = |rows, cols, down: &[u64]| {
            reach(&ReachRequest {
                rows,
                cols,
                down: down.to_vec(),
            })
            .unwrap_err()
        };
        assert_eq!(refuse(1, 3, &[]), "a grid has 2 to 4 rows and columns");
        assert_eq!(refuse(2, 5, &[]), "a grid has 2 to 4 rows and columns");
        assert_eq!(refuse(2, 2, &[4]), "no acceptor 4");
    }
}
