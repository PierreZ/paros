--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write. *)
EXTENDS HealChain, TLC

\* The members of the one set of the checks with no handover, as model values.
CONSTANTS a1, a2, a3
Trio == {a1, a2, a3}

\* The handover replaces X with W.
Old == {"X", "Y", "Z"}
New == {"Y", "Z", "W"}
\* The new sets that a heal can name.
TwoPicks == {"p", "q"}
\* The checks with no handover permute the members of the one set.
Sym == Permutations(Trio)
=============================================================================
