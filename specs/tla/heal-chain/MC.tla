--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write. The members   *)
(* and the sets that a heal names are model values, so that the checks     *)
(* can permute the ones that play the same part.                            *)
EXTENDS HealChain, TLC

CONSTANTS x, y, z, w, u1, u2, p1, p2

\* The handover replaces x with w.
Old == {x, y, z}
New == {y, z, w}
\* A smaller handover, for the check of two heals: x leaves.
Shrunk == {y, z}
\* A handover from five members to three, for the control of the fence:
\* x and y are in both sets, and z, u1 and u2 make a stop quorum alone.
Five == {x, y, z, u1, u2}
Three == {x, y, w}
\* The new sets that a heal can name.
TwoPicks == {p1, p2}

\* y and z are members of both sets; the two sets that a heal can name play
\* the same part.
SymHandover == Permutations({y, z}) \cup Permutations(TwoPicks)
\* The search of the control of the fence across five to three, cut to
\* the shape of its witness: x and y stay active and vote only in the new
\* set, z, u1 and u2 choose in the old set, and nobody publishes (the
\* witness breaks `ChosenOnce` with no chain). A cut of a control's search
\* keeps every trace that it finds a true trace of the spec.
FiveBound ==
  /\ \A m \in Pool : chain[m] = NoChain
  /\ \A m \in {x, y} : phase[m] # "frozen"
  /\ \A r \in votes : r[5] = 0 => r[1] \in {z, u1, u2}
  /\ Cardinality(votes) <= 5
SymFive == Permutations({x, y}) \cup Permutations({z, u1, u2}) \cup Permutations(TwoPicks)
\* With no handover, the three members of the one set play the same part.
SymOne == Permutations(Old) \cup Permutations(TwoPicks)
=============================================================================
