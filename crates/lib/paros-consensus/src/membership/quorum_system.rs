use std::collections::BTreeSet;

#[cfg(doc)]
use super::{AcceptorConfig, MatchmakerId, MatchmakerSet};
use crate::types::Slot;

/// The quorum system a configuration uses: which sets of acceptors count as a
/// quorum for Phase 1 (election) and Phase 2 (decide).
///
/// Carried as a *value* in [`crate::Config`] so that a reconfiguration is a
/// *data* change — a different quorum system per configuration — rather than
/// a rewrite of the election/decide logic. Paxos safety rests on every
/// Phase-1 quorum intersecting every Phase-2 quorum
/// (`QuorumSystem::cross_intersects`); a simple majority and a grid satisfy
/// it by construction ([`AcceptorConfig::new`] asserts it once).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum QuorumSystem {
    /// A simple majority of the membership: any `⌊n/2⌋ + 1` acceptors. Every two
    /// majorities intersect, so Phase-1 and Phase-2 quorums always share an
    /// acceptor. The plain deployment's system and the default.
    #[default]
    Majority,
    /// An **acceptor grid** (Compartmentalized Paxos §3.2, *Compartmentalization
    /// 2*; Flexible Paxos §4, grid quorums), generalized to **acceptor
    /// partitions** (#532 (acceptor partitions)): the sorted membership laid
    /// out row-major in `rows × cols`, member `i` at `(i / cols, i % cols)`,
    /// so the layout is a pure function of the configuration and every node
    /// derives the same one. A column is a **partition**. **A Phase-2 quorum
    /// is any `acks` acceptors of one column; a Phase-1 quorum is any
    /// `rows - acks + 1` acceptors of every column.** Inside one column the
    /// two counts add up to more than the column, so every Phase-1 quorum
    /// meets every Phase-2 quorum by construction
    /// (`QuorumSystem::cross_intersects`). Acks from two columns never add
    /// up.
    ///
    /// What the grid buys: each slot's Phase 2 is addressed to **one column**
    /// ([`QuorumSystem::column_of`], `slot % cols`), so every acceptor sees
    /// `1 / cols` of the commands and the acceptor tier's throughput scales
    /// with `cols`. What it costs: an election and a quorum read need
    /// answers from every column. `acks = rows` is the full-column grid of
    /// Compartmentalized Paxos: one dead acceptor freezes its column (until
    /// the leader moves the round, #533 (move a stuck round)), and a Phase 1
    /// needs one acceptor of every column (any full row is one). The
    /// partitions of [`QuorumSystem::partitions`] are `rows = 2F+1`, `acks = F+1`: a
    /// majority of one partition decides, a majority of every partition
    /// elects. The `1 × n` and `n × 1` grids
    /// are well formed here, and a deployment's own business.
    ///
    /// Well-formed over `n` members when `rows >= 1`, `cols >= 1`,
    /// `1 <= acks <= rows` and `rows * cols == n` ([`QuorumSystem::admits`]);
    /// a configuration that does not admit its grid cannot be constructed.
    Grid {
        /// Rows of the grid: the acceptors of one column (one partition).
        rows: usize,
        /// Columns of the grid: the partitions, and the modulus a slot's
        /// column is drawn from.
        cols: usize,
        /// The accepts of one column that choose a value, `1..=rows`.
        acks: usize,
    },
}

/// The size of a majority over `members`: `⌊n/2⌋ + 1`. The one place the
/// majority is spelled out as arithmetic; every majority in the crate — the
/// acceptor-side default and the matchmaker quorum — derives from here.
pub(super) fn majority_of(members: usize) -> usize {
    let majority = members / 2 + 1;
    // Two majorities always intersect, and a non-empty membership can
    // assemble one.
    assert!(
        majority.saturating_mul(2) > members,
        "a majority self-intersects"
    );
    assert!(
        members == 0 || majority <= members,
        "a majority fits inside a non-empty membership"
    );
    majority
}

/// How many of `voters` are in the sorted membership `members` — the count
/// every cardinality quorum compares. A voter outside `members` never counts.
pub(super) fn counted<I: Ord>(members: &[I], voters: &BTreeSet<I>) -> usize {
    // The binary search below is only sound over a sorted membership.
    assert!(
        members.windows(2).all(|w| w[0] < w[1]),
        "a counted membership is sorted and deduplicated"
    );
    let count = voters
        .iter()
        .filter(|v| members.binary_search(v).is_ok())
        .count();
    // Strangers never count: at most every member voted.
    assert!(count <= members.len(), "only members count toward a quorum");
    count
}

/// The members of row `row` of a `cols`-wide grid laid row-major over
/// `members`: the contiguous run `members[row * cols .. (row + 1) * cols]`.
pub(super) fn grid_row<I>(members: &[I], cols: usize, row: usize) -> &[I] {
    let start = row.saturating_mul(cols).min(members.len());
    let end = start.saturating_add(cols).min(members.len());
    assert!(start <= end, "a grid row is a forward range");
    assert!(end - start <= cols, "a grid row is at most one row wide");
    &members[start..end]
}

/// The members of column `column` of a `cols`-wide grid laid row-major over
/// `members`: every `cols`-th member from `members[column]` on.
pub(super) fn grid_column<I>(
    members: &[I],
    cols: usize,
    column: usize,
) -> impl Iterator<Item = &I> {
    assert!(cols >= 1, "a grid has at least one column");
    members.iter().skip(column).step_by(cols)
}

/// `value % modulus` as an index below `modulus` — the grid's pure
/// addressing arithmetic (a slot's column, a read token's row). A zero
/// modulus is treated as one. The remainder is below `modulus`, which came
/// from a `usize`, so it always converts back.
pub(super) fn residue(value: u64, modulus: usize) -> usize {
    let modulus = u64::try_from(modulus).unwrap_or(u64::MAX).max(1);
    let residue = value % modulus;
    assert!(residue < modulus, "a residue lies below its modulus");
    usize::try_from(residue).unwrap_or(0)
}

/// The rank owning `slot` among `count` peers of one tier (a proxy leader,
/// a replica): `slot % count`, `None` when the tier is absent (`count` 0).
pub(super) fn slot_rank(slot: Slot, count: usize) -> Option<u64> {
    let rank = (count != 0).then(|| slot.0 % u64::try_from(count).unwrap_or(u64::MAX));
    if let Some(rank) = rank {
        assert!(
            rank_is_in(rank, count),
            "a slot's rank lies inside the count"
        );
    }
    rank
}

/// Whether `rank` names one of `count` peers of a tier.
pub(super) fn rank_is_in(rank: u64, count: usize) -> bool {
    let inside = u64::try_from(count).is_ok_and(|count| rank < count);
    // Nothing ranks inside an empty deployment.
    if count == 0 {
        assert!(!inside, "no rank lies inside an empty deployment");
    }
    inside
}

/// How many members of column `column` of a `cols`-wide grid laid
/// row-major over `members` are in `voters`: the count a partition's quorum
/// compares (#532 (acceptor partitions)).
pub(super) fn column_votes<I: Ord>(
    members: &[I],
    cols: usize,
    column: usize,
    voters: &BTreeSet<I>,
) -> usize {
    let height = grid_column(members, cols, column).count();
    let voted = grid_column(members, cols, column)
        .filter(|m| voters.contains(*m))
        .count();
    assert!(voted <= height, "a column counts at most its own members");
    voted
}

/// Whether every member of `group` voted.
pub(super) fn all_voted<'a, I: Ord + 'a>(
    group: impl IntoIterator<Item = &'a I>,
    voters: &BTreeSet<I>,
) -> bool {
    group.into_iter().all(|m| voters.contains(m))
}

impl QuorumSystem {
    /// The full-column grid of `rows × cols`: a slot is chosen once every
    /// acceptor of its column accepted it (`acks = rows`).
    ///
    /// ```
    /// use std::collections::BTreeSet;
    ///
    /// use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
    /// use paros_consensus::{NodeId, Slot};
    ///
    /// // Two rows of three: rows {0, 1, 2} and {3, 4, 5}, columns {0, 3},
    /// // {1, 4} and {2, 5}.
    /// let members = (0..6).map(NodeId).collect();
    /// let grid = AcceptorConfig::new(members, QuorumSystem::grid(2, 3));
    ///
    /// // Phase 2: slot 4 belongs to column 1, and that whole column decides.
    /// assert_eq!(grid.column_of(Slot(4)), Some(1));
    /// let column: BTreeSet<NodeId> = [NodeId(1), NodeId(4)].into();
    /// assert!(grid.has_phase2_quorum_in(&column, Some(1)));
    ///
    /// // Phase 1: one acceptor of each column elects, for example one row.
    /// let row: BTreeSet<NodeId> = [NodeId(3), NodeId(4), NodeId(5)].into();
    /// assert!(grid.has_phase1_quorum(&row));
    /// assert!(!grid.has_phase1_quorum(&column));
    /// ```
    #[must_use]
    pub const fn grid(rows: usize, cols: usize) -> Self {
        QuorumSystem::Grid {
            rows,
            cols,
            acks: rows,
        }
    }

    /// `partitions` acceptor partitions of `2F+1` acceptors each, `F` being
    /// `f`, Compartmentalized Paxos's `f` and the `machines` of a journal's
    /// `survive` (#532 (acceptor partitions)): a grid of `2F+1` rows and one
    /// column per partition, where a majority (`F+1`) of one partition
    /// chooses a slot and a majority of every partition elects.
    #[must_use]
    pub const fn partitions(f: usize, partitions: usize) -> Self {
        QuorumSystem::Grid {
            rows: 2 * f + 1,
            cols: partitions,
            acks: f + 1,
        }
    }

    /// The acceptors of every column a Phase-1 quorum holds under a grid:
    /// `rows - acks + 1`, one more than a column can lose and still
    /// choose. `None` under a majority.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn phase1_per_column(self) -> Option<usize> {
        match self {
            QuorumSystem::Majority => None,
            QuorumSystem::Grid { rows, acks, .. } => {
                let per_column = rows.saturating_sub(acks).saturating_add(1);
                // With `acks` inside the column, the two counts overlap.
                if (1..=rows).contains(&acks) {
                    assert!(
                        per_column + acks > rows,
                        "inside a column a Phase-1 count meets a Phase-2 count"
                    );
                }
                Some(per_column)
            }
        }
    }

    /// The number of acceptors a **Phase-1** quorum over a membership of
    /// `members` takes. Kept, with [`QuorumSystem::phase2_quorum_size`], for
    /// the one thing a predicate cannot report — how many more answers a
    /// pending tally still waits for; whether a tally *holds* is always
    /// `QuorumSystem::is_phase1_quorum`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn phase1_quorum_size(self, members: usize) -> usize {
        let size = match self {
            QuorumSystem::Majority => majority_of(members),
            // `rows - acks + 1` in each of the `cols` columns.
            QuorumSystem::Grid { cols, .. } => {
                cols.saturating_mul(self.phase1_per_column().unwrap_or(0))
            }
        };
        // The guard is part of the assertion: a tiled grid only.
        if let QuorumSystem::Grid { rows, cols, acks } = self {
            assert!(
                !(1..=rows).contains(&acks)
                    || rows.checked_mul(cols) != Some(members)
                    || size <= members,
                "a Phase-1 quorum fits inside a tiled membership"
            );
        }
        size
    }

    /// The number of acceptors a **Phase-2** quorum over a membership of
    /// `members` takes. See [`QuorumSystem::phase1_quorum_size`].
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn phase2_quorum_size(self, members: usize) -> usize {
        let size = match self {
            QuorumSystem::Majority => majority_of(members),
            // `acks` of one column.
            QuorumSystem::Grid { acks, .. } => acks,
        };
        // The guard is part of the assertion: a tiled grid only.
        if let QuorumSystem::Grid { rows, cols, .. } = self {
            assert!(
                rows.checked_mul(cols) != Some(members) || size > rows || size <= members,
                "a column's quorum fits inside a tiled membership"
            );
        }
        size
    }

    /// How many acceptors of a membership of `members` may fail, wherever
    /// they stand, while the survivors still hold a Phase-1 quorum **and** a
    /// Phase-2 quorum: the failures the system survives with both an
    /// election and a decision still possible (`FoundationDB` asserts its log
    /// sizing in code). `0` for a membership the system does not tile.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn tolerated_failures(self, members: usize) -> usize {
        if !self.admits(members) {
            return 0;
        }
        let tolerated = match self {
            QuorumSystem::Majority => members.saturating_sub(majority_of(members)),
            // Phase 1 dies once one column loses `acks` acceptors; Phase 2
            // once every column loses `rows - acks + 1`.
            QuorumSystem::Grid { rows, cols, acks } => {
                let phase1 = acks - 1;
                let phase2 = cols.saturating_mul(rows - acks + 1) - 1;
                phase1.min(phase2)
            }
        };
        assert!(
            tolerated < members.max(1),
            "a system never survives losing every acceptor"
        );
        tolerated
    }

    /// Whether every Phase-1 quorum of a membership of `members` intersects
    /// every Phase-2 quorum of it — the one fact Paxos safety rests on. For
    /// [`QuorumSystem::Majority`] it is arithmetic, `2q > n`: the two phases
    /// take the same `q`. For [`QuorumSystem::Grid`]
    /// it is **per column, true by construction**: a Phase-1 quorum holds
    /// `rows - acks + 1` of every column and a Phase-2 quorum `acks` of one,
    /// and those two counts overlap inside that column — whatever `rows` and
    /// `cols` are, as long as `1 <= acks <= rows`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn cross_intersects(self, members: usize) -> bool {
        let intersects = match self {
            // Two majorities always meet: the arithmetic is the assertion.
            QuorumSystem::Majority => {
                assert!(
                    self.phase1_quorum_size(members)
                        .saturating_add(self.phase2_quorum_size(members))
                        > members,
                    "two majorities cross-intersect by construction"
                );
                true
            }
            QuorumSystem::Grid { rows, acks, .. } => (1..=rows).contains(&acks),
        };
        // Inside a column the two counts meet (`phase1_per_column` asserts
        // the overlap).
        if intersects && let QuorumSystem::Grid { rows, .. } = self {
            assert!(
                self.phase1_per_column()
                    .is_some_and(|per_column| per_column <= rows),
                "a grid's Phase-1 count fits in a column"
            );
        }
        intersects
    }

    /// Whether every two Phase-1 quorums of one configuration meet. Paxos
    /// safety does not need it (it needs [`QuorumSystem::cross_intersects`]),
    /// but the read fence does: a read that asks a Phase-1 quorum sees a
    /// campaign that ran over another one only when the two meet. A majority
    /// meets itself. A grid meets itself when `2 * (rows - acks + 1) > rows`:
    /// true of the partitions ([`QuorumSystem::partitions`]), false of a
    /// full-column grid ([`QuorumSystem::grid`]), where two rows do not meet
    /// and an election seals each row instead ([`QuorumSystem::is_phase1_seal`]).
    /// `specs/tla/grid/` checks the formula (`Phase1Meets`, with its control
    /// `grid_full_rows`).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    #[must_use]
    pub(crate) fn phase1_quorums_meet(self) -> bool {
        match self {
            QuorumSystem::Majority => true,
            QuorumSystem::Grid { rows, .. } => {
                let per_column = self
                    .phase1_per_column()
                    .expect("a grid has a Phase-1 count per column");
                let meet = per_column.saturating_mul(2) > rows;
                // A full-column grid asks one acceptor per column: with two
                // rows or more, two rows do not meet.
                if per_column == 1 && rows >= 2 {
                    assert!(!meet, "two rows of a full-column grid do not meet");
                }
                meet
            }
        }
    }

    /// Whether this quorum system can be run over a membership of `members`
    /// at all: each phase's quorum is at least one acceptor and at most the
    /// membership, and the two cross-intersect. This is the
    /// well-formedness arm [`AcceptorConfig::new`] asserts once; it is public
    /// so a wire boundary can *refuse* a malformed configuration before
    /// constructing one, where the constructor would panic.
    ///
    /// A majority admits every non-empty membership. A grid
    /// admits `n` when `rows >= 1`, `cols >= 1`, `1 <= acks <= rows` and
    /// `rows * cols == n` — the layout must tile the membership exactly, or some row or column would
    /// be short and the set-membership predicates would answer for a member
    /// that does not exist. A grid that is not full-column (`acks < rows`)
    /// must also have Phase-1 quorums that meet
    /// (`QuorumSystem::phase1_quorums_meet`): an election seals each row
    /// only on a full-column grid, so on any other grid a leaderless read
    /// sees a campaign only through a common acceptor. `rows = 4, acks = 3`
    /// is refused: TLC finds a stale read across a change of members there
    /// (#1483 (read fence on a grid whose Phase-1 quorums do not meet)).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn admits(self, members: usize) -> bool {
        let admits = match self {
            QuorumSystem::Majority => members >= 1 && self.cross_intersects(members),
            QuorumSystem::Grid { rows, cols, acks } => {
                rows >= 1
                    && cols >= 1
                    && (1..=rows).contains(&acks)
                    && rows.checked_mul(cols) == Some(members)
                    && (acks == rows || self.phase1_quorums_meet())
            }
        };
        // Admission is exactly what Paxos safety needs: every admitted system
        // cross-intersects, over a non-empty membership.
        if admits {
            assert!(
                self.cross_intersects(members),
                "an admitted system cross-intersects"
            );
            assert!(members >= 1, "an admitted system has a member");
            // The read fence: Phase-1 quorums meet, or an election seals
            // each row of a full-column grid.
            assert!(
                self.phase1_quorums_meet()
                    || matches!(self, QuorumSystem::Grid { rows, acks, .. } if acks == rows),
                "an admitted grid seals its rows or its Phase-1 quorums meet"
            );
        }
        admits
    }

    /// The **column** a slot's Phase 2 is addressed to under this quorum
    /// system: `slot % cols` on a [`QuorumSystem::Grid`], `None` — the whole
    /// membership — under a majority, which names no column.
    ///
    /// A **pure function of the slot**, deliberately: the core has no RNG,
    /// and the column must be derivable by every incarnation of a leadership
    /// without carrying it — a new leader re-proposing a reported round and
    /// a leader's re-send both land on the same column
    /// the round was opened against. (frankenpaxos draws
    /// `grid.randomWriteQuorum()`; paros replaces the draw by the modulus,
    /// and a driver that wants to perturb the choice does so through its own
    /// hook, never inside the core.) Consecutive slots walk the columns
    /// round-robin, so a leader streaming commands spreads them evenly:
    /// Compartmentalized Paxos's `1 / w` per acceptor.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn column_of(self, slot: Slot) -> Option<usize> {
        let column = match self {
            QuorumSystem::Majority => None,
            QuorumSystem::Grid { cols, .. } => Some(residue(slot.0, cols)),
        };
        if let (QuorumSystem::Grid { cols, .. }, Some(column)) = (self, column) {
            assert!(column < cols.max(1), "a slot's column lies inside the grid");
        } else {
            assert!(column.is_none(), "only a grid names a column");
        }
        column
    }

    /// Whether `voters` form a **majority** of the sorted membership
    /// `members`. The body of [`QuorumSystem::Majority`]'s two predicates and
    /// of every matchmaker-side tally ([`MatchmakerSet::has_quorum`]) — and
    /// deliberately *not* a method on a quorum system: it matches on no
    /// variant, so it can never quietly answer for a system that is not a
    /// majority. A tally that wants a quorum of a configuration asks the
    /// phase-tagged predicate; a voter outside `members` never counts.
    ///
    /// Generic over the identity so the matchmaker namespace
    /// ([`MatchmakerId`]) and the decree kernel's own acceptor type ask the
    /// same predicate as the acceptor pool: the body is a `binary_search`
    /// over a sorted membership and a count, and neither depends on what an
    /// identity *is*.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn is_majority<I: Ord>(members: &[I], voters: &BTreeSet<I>) -> bool {
        let majority = counted(members, voters) >= majority_of(members.len());
        // A majority of a non-empty membership is somebody.
        assert!(
            !majority || members.is_empty() || !voters.is_empty(),
            "a majority holds a vote"
        );
        majority
    }

    /// The **row** a quorum read is addressed to under this quorum system
    /// (#143): `ctx % rows` on a full-column [`QuorumSystem::Grid`] (`acks =
    /// rows`, where one acceptor of every column is a Phase-1 quorum and a
    /// row is one), `None` — the whole membership — under a majority or a
    /// grid whose column decides on fewer than all its
    /// acceptors: there a read needs `rows - acks + 1` of every column, and
    /// one row is not enough (#532 (acceptor partitions)).
    /// The Phase-1 twin of [`QuorumSystem::column_of`]: a pure function of
    /// the read's token, so the core draws nothing (a driver that wants to
    /// perturb the choice does so through its own hook, never here).
    /// Compartmentalized Paxos §3.4 sends `PreRead` to *a* read quorum; which
    /// one is the reader's choice, and spreading reads over the rows is what
    /// lets the read load scale with the number of rows.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn row_of(self, ctx: u64) -> Option<usize> {
        let row = match self {
            QuorumSystem::Majority => None,
            QuorumSystem::Grid { rows, acks, .. } => (acks == rows).then(|| residue(ctx, rows)),
        };
        if let (QuorumSystem::Grid { rows, acks, .. }, Some(row)) = (self, row) {
            assert!(row < rows.max(1), "a read's row lies inside the grid");
            assert!(acks == rows, "only a full-column grid reads one row");
        } else {
            assert!(row.is_none(), "only a grid names a row");
        }
        row
    }

    /// The row a quorum read with token `ctx` goes to when its reader
    /// **names** one (`chosen`, a driver's override): `chosen` itself when it
    /// is a row of this system ([`QuorumSystem::admits_read_row`]), otherwise
    /// the pure default [`QuorumSystem::row_of`]. The Phase-1 twin of a
    /// round's named column: every row is a Phase-1 quorum, so the choice is
    /// always safe, and a choice the system cannot honour (a row under a
    /// majority, one past a grid's last) falls back rather than failing.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn read_row(self, ctx: u64, chosen: Option<usize>) -> Option<usize> {
        let row = match chosen {
            Some(row) if self.admits_read_row(Some(row)) => Some(row),
            _ => self.row_of(ctx),
        };
        // Whatever the caller chose, the row a read runs on is admitted.
        if let QuorumSystem::Grid { rows, .. } = self {
            assert!(
                rows == 0 || self.admits_read_row(row),
                "a read runs on an admitted row"
            );
        }
        row
    }

    /// Whether `row` names a read row of this system: `None` under a
    /// majority (the whole membership), and on a grid
    /// either `None` or, on a full-column grid only, a row below `rows`.
    #[must_use]
    pub(crate) fn admits_read_row(self, row: Option<usize>) -> bool {
        match (self, row) {
            (_, None) => true,
            (QuorumSystem::Majority, Some(_)) => false,
            (QuorumSystem::Grid { rows, acks, .. }, Some(row)) => acks == rows && row < rows,
        }
    }

    /// Whether `voters` form a **Phase-1** quorum over `members`: the
    /// promises an election (or a CTRL repair probe) must hold before it may
    /// conclude anything about what an earlier ballot could have chosen.
    /// Identical to [`QuorumSystem::is_phase2_quorum`] under
    /// [`QuorumSystem::Majority`]. A voter outside `members` never counts.
    /// Under a grid this is `rows - acks + 1` acceptors of every column — the
    /// row-less form an election asks; a quorum read addressed to one row is
    /// judged by [`QuorumSystem::is_phase1_quorum_in`] with that row.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn is_phase1_quorum<I: Ord>(self, members: &[I], voters: &BTreeSet<I>) -> bool {
        let quorum = self.is_phase1_quorum_in(members, voters, None);
        // Under a majority the two phases ask the same question.
        if self == QuorumSystem::Majority {
            assert!(
                quorum == Self::is_majority(members, voters),
                "a majority's Phase-1 quorum is a majority"
            );
        }
        quorum
    }

    /// Whether `voters` form a **Phase-1** quorum over `members` **in
    /// `row`**: the form a quorum read asks (#143), judged by the row it
    /// was addressed to. `None` names no row — the whole membership under a
    /// majority, `rows - acks + 1` acceptors of every
    /// column under a grid. A named row is a quorum when it is whole, on a
    /// full-column grid only.
    ///
    /// # Panics
    ///
    /// If a row is named under a majority: neither has
    /// rows, so a caller that names one holds a read opened against a
    /// different quorum system than the one it judges by — a programmer
    /// error, never wire input (the row is derived by
    /// [`QuorumSystem::row_of`] from the same configuration).
    #[must_use]
    pub(crate) fn is_phase1_quorum_in<I: Ord>(
        self,
        members: &[I],
        voters: &BTreeSet<I>,
        row: Option<usize>,
    ) -> bool {
        let quorum = match self {
            QuorumSystem::Majority => {
                assert!(
                    row.is_none(),
                    "only a grid names a row for a Phase-1 quorum"
                );
                Self::is_majority(members, voters)
            }
            // The named row lies wholly in `voters`, or every column holds
            // `rows - acks + 1` of them.
            QuorumSystem::Grid { rows, cols, acks } => {
                if let Some(row) = row {
                    acks == rows && row < rows && all_voted(grid_row(members, cols, row), voters)
                } else {
                    let per_column = self.phase1_per_column().unwrap_or(usize::MAX);
                    cols >= 1
                        && (0..cols).all(|c| column_votes(members, cols, c, voters) >= per_column)
                }
            }
        };
        // A quorum is never assembled out of strangers alone.
        assert!(
            !quorum || members.is_empty() || counted(members, voters) >= 1,
            "a Phase-1 quorum holds a member's vote"
        );
        quorum
    }

    /// Whether `voters` **seal** `members` for an election (decision 31,
    /// #1209): a Phase-1 quorum ([`QuorumSystem::is_phase1_quorum`]) and, on
    /// a full-column grid (`acks = rows`), one voter in **each row**. An
    /// election asks it of each configuration of `H_b` other than its own
    /// `C_b`.
    ///
    /// On a full-column grid a quorum read asks one row, and two rows never
    /// meet. A Phase 1 that one row alone completes leaves the other rows
    /// unaware of the new ballot, so a reader of such a row misses what a
    /// column of the new configuration chooses (`specs/tla/reads/`, check
    /// `grid_full`). With one promise in each row, each row holds an acceptor
    /// whose `PreReadAck` names the new ballot and ends the read (check
    /// `grid_full_seal_others`). A majority and a partitioned grid read over
    /// the whole membership, which meets every Phase-1 quorum: there the seal
    /// is the Phase-1 quorum.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn is_phase1_seal<I: Ord>(self, members: &[I], voters: &BTreeSet<I>) -> bool {
        let quorum = self.is_phase1_quorum(members, voters);
        let rows_heard = match self {
            QuorumSystem::Grid { rows, cols, acks } if acks == rows => (0..rows).all(|row| {
                grid_row(members, cols, row)
                    .iter()
                    .any(|m| voters.contains(m))
            }),
            _ => true,
        };
        let seal = quorum && rows_heard;
        // The seal asks more than a Phase-1 quorum, never less.
        assert!(!seal || quorum, "a seal holds a Phase-1 quorum");
        // Outside a full-column grid it asks nothing more.
        if !matches!(self, QuorumSystem::Grid { rows, acks, .. } if acks == rows) {
            assert!(seal == quorum, "only a full-column grid seals its rows");
        }
        seal
    }

    /// Whether `node` is one of the acceptors a Phase-1 message in `row` is
    /// addressed to — the guard a quorum read's tally applies to a
    /// `PreReadAck` before counting it. A member of the configuration under
    /// a majority (`row` is `None` there); a member of
    /// exactly that row under a grid. A node outside `members` is never an
    /// addressee.
    ///
    /// # Panics
    ///
    /// If a row is named under a majority (see
    /// [`QuorumSystem::is_phase1_quorum_in`]).
    #[must_use]
    pub(crate) fn is_phase1_addressee<I: Ord>(
        self,
        members: &[I],
        node: &I,
        row: Option<usize>,
    ) -> bool {
        let Ok(position) = members.binary_search(node) else {
            return false;
        };
        match self {
            QuorumSystem::Majority => {
                assert!(
                    row.is_none(),
                    "only a grid names a row for a Phase-1 addressee"
                );
                true
            }
            QuorumSystem::Grid { cols, .. } => {
                row.is_none_or(|row| cols >= 1 && position / cols == row)
            }
        }
    }

    /// The acceptors a Phase-1 message in `row` is addressed to, out of
    /// `members`, in membership order — the read-side twin of
    /// [`QuorumSystem::phase2_addressees`]. A majority
    /// addresses the whole membership; a grid addresses **one row** — the
    /// one [`QuorumSystem::row_of`] derived for the read — so every acceptor
    /// answers `1 / rows` of the reads (Compartmentalized Paxos §3.4). `None`
    /// under a grid addresses every row: an election's `Prepare` goes to the
    /// whole membership, since which row will be whole is not known ahead.
    ///
    /// # Panics
    ///
    /// If a row is named under a majority (see
    /// [`QuorumSystem::is_phase1_quorum_in`]).
    #[must_use]
    pub(crate) fn phase1_addressees<I: Copy>(self, members: &[I], row: Option<usize>) -> Vec<I> {
        let addressees = match self {
            QuorumSystem::Majority => {
                assert!(
                    row.is_none(),
                    "only a grid names a row for a Phase-1 fan-out"
                );
                members.to_vec()
            }
            QuorumSystem::Grid { cols, .. } => match row {
                Some(row) => grid_row(members, cols, row).to_vec(),
                None => members.to_vec(),
            },
        };
        assert!(
            addressees.len() <= members.len(),
            "a fan-out addresses only members"
        );
        if row.is_none() {
            assert!(
                addressees.len() == members.len(),
                "an unnamed row addresses everyone"
            );
        }
        addressees
    }

    /// Whether `voters` form a **Phase-2** quorum over `members`: the accepts
    /// that choose a value, and every claim that rests on one — a leader's
    /// standing authority (`CheckQuorum`) and the GC fence's custody claim. A voter outside `members` never counts. Under a
    /// grid this is `acks` acceptors of *any* one column — the column-less
    /// form the standing claims ask; a round that was addressed to one
    /// column is judged by
    /// [`QuorumSystem::is_phase2_quorum_in`] with that column.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn is_phase2_quorum<I: Ord>(self, members: &[I], voters: &BTreeSet<I>) -> bool {
        let quorum = self.is_phase2_quorum_in(members, voters, None);
        if self == QuorumSystem::Majority {
            assert!(
                quorum == Self::is_majority(members, voters),
                "a majority's Phase-2 quorum is a majority"
            );
        }
        quorum
    }

    /// Whether `voters` form a **Phase-2** quorum over `members` **in
    /// `column`**: the form a decision asks, judged by the column the round
    /// was addressed to. `None` names no column — the whole membership under
    /// a majority, `acks` acceptors of *any* one column
    /// under a grid. Acks from two columns never add up.
    ///
    /// A vote from outside the column never counts here, even from a
    /// configured acceptor: an acceptor that received a misrouted or
    /// duplicated `Accept` may well have accepted it (acceptor guards are
    /// pool-based, never configuration-based), but the round's quorum is its
    /// column, and only `acks` of that column prove the value chosen. The caller
    /// keeps such a vote out of the tally
    /// ([`QuorumSystem::is_phase2_addressee`]); the decision restates it.
    ///
    /// # Panics
    ///
    /// If a column is named under a majority: neither
    /// has columns, so a caller that names one holds a round opened against
    /// a different quorum system than the one it judges by — a programmer
    /// error, never wire input (the column is derived by
    /// [`QuorumSystem::column_of`] from the same configuration).
    #[must_use]
    pub(crate) fn is_phase2_quorum_in<I: Ord>(
        self,
        members: &[I],
        voters: &BTreeSet<I>,
        column: Option<usize>,
    ) -> bool {
        let quorum = match self {
            QuorumSystem::Majority => {
                assert!(
                    column.is_none(),
                    "only a grid names a column for a Phase-2 quorum"
                );
                Self::is_majority(members, voters)
            }
            QuorumSystem::Grid { cols, acks, .. } => match column {
                Some(column) => {
                    column < cols && column_votes(members, cols, column, voters) >= acks
                }
                None => (0..cols).any(|c| column_votes(members, cols, c, voters) >= acks),
            },
        };
        // A quorum is never assembled out of strangers alone.
        assert!(
            !quorum || members.is_empty() || counted(members, voters) >= 1,
            "a Phase-2 quorum holds a member's vote"
        );
        quorum
    }

    /// Whether `node` is one of the acceptors a Phase-2 message in `column`
    /// is addressed to — the guard a round's tally applies to an `Accepted`
    /// before counting it. A member of the configuration under a majority
    /// (`column` is `None` there); a member of exactly that
    /// column under a grid. A node outside `members` is never an addressee.
    ///
    /// # Panics
    ///
    /// If a column is named under a majority (see
    /// [`QuorumSystem::is_phase2_quorum_in`]).
    #[must_use]
    pub(crate) fn is_phase2_addressee<I: Ord>(
        self,
        members: &[I],
        node: &I,
        column: Option<usize>,
    ) -> bool {
        let Ok(position) = members.binary_search(node) else {
            return false;
        };
        match self {
            QuorumSystem::Majority => {
                assert!(
                    column.is_none(),
                    "only a grid names a column for a Phase-2 addressee"
                );
                true
            }
            QuorumSystem::Grid { cols, .. } => {
                column.is_none_or(|column| cols >= 1 && position % cols == column)
            }
        }
    }

    /// The acceptors a Phase-2 message in `column` is addressed to, out of
    /// `members`, in membership order.
    ///
    /// A majority addresses the whole membership: any subset large enough may
    /// answer. A grid addresses **one column** — the one
    /// [`QuorumSystem::column_of`] derived for the slot — and that is the
    /// whole of Compartmentalized Paxos's acceptor-side change: the caller
    /// ([`crate::ColocatedNode`]'s Phase-2 fan-out) asks the boundary instead
    /// of iterating the membership itself. `None` under a grid addresses
    /// every column.
    ///
    /// # Panics
    ///
    /// If a column is named under a majority (see
    /// [`QuorumSystem::is_phase2_quorum_in`]).
    #[must_use]
    pub(crate) fn phase2_addressees<I: Copy>(self, members: &[I], column: Option<usize>) -> Vec<I> {
        let addressees: Vec<I> = match self {
            QuorumSystem::Majority => {
                assert!(
                    column.is_none(),
                    "only a grid names a column for a Phase-2 fan-out"
                );
                members.to_vec()
            }
            QuorumSystem::Grid { cols, .. } => match column {
                Some(column) => grid_column(members, cols, column).copied().collect(),
                None => members.to_vec(),
            },
        };
        assert!(
            addressees.len() <= members.len(),
            "a fan-out addresses only members"
        );
        if column.is_none() {
            assert!(
                addressees.len() == members.len(),
                "an unnamed column addresses everyone"
            );
        }
        addressees
    }
}

#[cfg(test)]
mod tests;
