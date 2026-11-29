--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write. The members   *)
(* and the sets that a heal names are model values, so that the checks     *)
(* can permute the ones that play the same part.                            *)
EXTENDS HealChain, TLC

CONSTANTS x, y, z, w, p1, p2

\* The handover replaces x with w.
Old == {x, y, z}
New == {y, z, w}
\* A smaller handover, for the check of two heals: x leaves.
Shrunk == {y, z}
\* The new sets that a heal can name.
TwoPicks == {p1, p2}

\* y and z are members of both sets; the two sets that a heal can name play
\* the same part.
SymHandover == Permutations({y, z}) \cup Permutations(TwoPicks)
\* With no handover, the three members of the one set play the same part.
SymOne == Permutations(Old) \cup Permutations(TwoPicks)
=============================================================================
