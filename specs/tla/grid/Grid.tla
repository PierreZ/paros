--------------------------------- MODULE Grid ---------------------------------
(***************************************************************************)
(* The quorums of `QuorumSystem::Grid { rows, cols }` in                   *)
(* `paros-consensus` (`membership/quorum_system.rs`), as sets: the grid of *)
(* Compartmentalized Paxos (§3.2). Other models take their quorums from    *)
(* here, so each model and the code agree on one layout (#1102 (rework     *)
(* 1.13)).                                                                 *)
(*                                                                         *)
(* A configuration is a tuple `M` of its members in sorted order. The      *)
(* layout is row-major: member `M[i]` sits at row `(i - 1) \div cols` and  *)
(* column `(i - 1) % cols`, so the layout is a function of the membership. *)
(* A change of members can move a member that stays to another column.     *)
(*                                                                         *)
(*   Phase 2: every acceptor of one column (`is_phase2_quorum`).           *)
(*   Phase 1: one acceptor of every column (`is_phase1_quorum`).           *)
(*   A read:  the reader asks one row (`row_of`). It completes on the     *)
(*            whole row (`QuorumRead`, `has_phase1_quorum_in`).            *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

GridMembers(M) == {M[i] : i \in DOMAIN M}

GridRows(M, cols) == Len(M) \div cols

\* The members of column j, 0 <= j < cols (`grid_column`).
GridColumn(M, cols, j) == {M[i] : i \in {k \in DOMAIN M : (k - 1) % cols = j}}

\* The members of row r, 0 <= r < rows (`grid_row`).
GridRow(M, cols, r) == {M[i] : i \in {k \in DOMAIN M : (k - 1) \div cols = r}}

\* What `QuorumSystem::admits` asks: two rows and two columns at least
\* (the paper's `r, w >= f + 1` with `f >= 1`), and the layout tiles the
\* membership.
GridAdmits(M, cols) ==
  /\ cols >= 2
  /\ Len(M) % cols = 0
  /\ GridRows(M, cols) >= 2

\* A Phase-1 quorum holds one acceptor of every column. `slack` is 0 in
\* every model; a control sets it to 1 to ask for no acceptor of a column.
GridQ1(M, cols, slack) ==
  {Q \in SUBSET GridMembers(M) :
     \A j \in 0..(cols - 1) : Cardinality(Q \cap GridColumn(M, cols, j)) >= 1 - slack}

\* The Phase-2 quorum of column j: the whole column. A slot is addressed
\* to one column (`column_of`, `slot % cols`).
GridQ2At(M, cols, j) == {GridColumn(M, cols, j)}

\* The Phase-2 quorum of any column. A model that takes this set allows every
\* choice of column: `column_of`, and the move of a stalled round to the next
\* column (`ColocatedNode::resend_pending`).
GridQ2(M, cols) == UNION {GridQ2At(M, cols, j) : j \in 0..(cols - 1)}

\* The sets of acceptors that a reader asks (`row_of`): each row.
GridReadTargets(M, cols) == {GridRow(M, cols, r) : r \in 0..(GridRows(M, cols) - 1)}

\* The majority, for the models that compare it with a grid.
MajorityQuorums(S) == {Q \in SUBSET S : 2 * Cardinality(Q) > Cardinality(S)}
=============================================================================
