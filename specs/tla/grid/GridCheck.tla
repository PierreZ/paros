------------------------------ MODULE GridCheck ------------------------------
(***************************************************************************)
(* The arithmetic of `QuorumSystem::Grid` checked on every layout up to    *)
(* MaxN members (#1102 (rework 1.13)). The state is one layout; it never   *)
(* changes, so each invariant is checked once on each layout.              *)
(*                                                                         *)
(* Constants:                                                              *)
(*   MinN   the smallest membership.                                       *)
(*   MaxN   the largest membership.                                        *)
(*   Slack  0: the Phase-1 count of the code. 1: a control, Phase 1 asks   *)
(*          for no acceptor of a column.                                   *)
(***************************************************************************)
EXTENDS Grid

CONSTANTS MinN, MaxN, Slack

VARIABLES n, cols

vars == <<n, cols>>

M == [i \in 1..n |-> i]
Rows == GridRows(M, cols)
Q1 == GridQ1(M, cols, Slack)
Q2 == GridQ2(M, cols)

\* Every layout that `QuorumSystem::admits` takes: two rows and two columns
\* at least, tiled.
Init ==
  /\ n \in MinN..MaxN
  /\ cols \in {c \in 2..n : n % c = 0 /\ n \div c >= 2}

Next == UNCHANGED vars

Spec == Init /\ [][Next]_vars

\* Every layout of the check is admitted (`QuorumSystem::admits`).
Admits == GridAdmits(M, cols)

\* The Phase-1 count is tight: a set that misses one column misses that
\* column's Phase-2 quorum, on every layout.
Tight == \E P \in GridQ1(M, cols, 1), C \in Q2 : P \cap C = {}

\* Paxos safety: every Phase-1 quorum meets every Phase-2 quorum
\* (the property `QuorumSystem` of paros-consensus rests on).
CrossIntersect == \A P \in Q1, C \in Q2 : P \cap C # {}

\* Each read target holds a Phase-1 quorum, so a read meets every Phase-2
\* quorum: a row is a Phase-1 quorum.
ReadsArePhase1 == \A T \in GridReadTargets(M, cols) : \E P \in Q1 : P \subseteq T

\* `tolerated_failures`: min(rows - 1, cols - 1) is the largest f such that
\* any f failures leave a Phase-1 and a Phase-2 quorum.
Survives(f) ==
  \A F \in {S \in SUBSET GridMembers(M) : Cardinality(S) = f} :
    /\ \E P \in Q1 : P \cap F = {}
    /\ \E C \in Q2 : C \cap F = {}
Tolerated == IF Rows <= cols THEN Rows - 1 ELSE cols - 1
ToleratedIsExact == Survives(Tolerated) /\ ~Survives(Tolerated + 1)

\* One acceptor down in every column leaves a Phase-1 quorum and no Phase-2
\* quorum: a write needs a whole column, so the grid survives no member down
\* in every column (#1257 (quorum everywhere) counts the full column as the
\* paper's write quorum).
NoColumnSurvivesOneDownEach ==
  \A D \in {S \in SUBSET GridMembers(M) :
            \A j \in 0..(cols - 1) : Cardinality(S \cap GridColumn(M, cols, j)) = 1} :
    /\ \E P \in Q1 : P \cap D = {}
    /\ ~\E C \in Q2 : C \cap D = {}

\* Not true of the grid: two rows do not meet. This is why an election
\* seals each row (`is_phase1_seal`, `reads/`). TLC must find two rows that
\* do not meet.
Phase1Meets == \A P, R \in Q1 : P \cap R # {}
=============================================================================
