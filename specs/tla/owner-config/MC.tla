--------------------------------- MODULE MC ---------------------------------
(* The sizes that a TLC configuration file cannot write.                   *)
EXTENDS OwnerConfig, TLC

CONSTANTS a1, a2, a3, a4, a5

\* Small: one acceptor in each configuration. A move from A1 = {a1} to
\* B1 = {a2} replaces the only member, so a retirement of a1 leaves A1 with
\* no Phase-1 quorum.
A1 == {a1}
B1 == {a2}
Pool1 == A1 \cup B1
Move1 == {A1, B1}

\* Large: a move from A3 to B3 keeps a3 and replaces a1 and a2.
A3 == {a1, a2, a3}
B3 == {a3, a4, a5}
Pool3 == A3 \cup B3
Move3 == {A3, B3}

\* The configurations of #1760 (overtaken reconfiguration): a move from
\* A2 = {a1, a2} to B2 = {a3}, which names none of A2's members.
A2 == {a1, a2}
B2 == {a3}
Pool2 == A2 \cup B2
Move2 == {A2, B2}

Symmetry1 == Permutations(Values) \cup Permutations(Matchmakers)
Symmetry2 == Permutations(Values) \cup Permutations(Matchmakers) \cup Permutations({a1, a2})
Symmetry3 ==
  Permutations(Values) \cup Permutations(Matchmakers)
    \cup Permutations({a1, a2}) \cup Permutations({a4, a5})
=============================================================================
