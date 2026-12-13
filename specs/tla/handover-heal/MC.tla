--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write. *)
EXTENDS HandoverHeal, TLC

\* Three members and one or two matchmakers outside, as journal-sim draws
\* them (three matchmakers and at least one spare).
PoolFive == {"A", "B", "C", "D", "E"}
PoolFour == {"A", "B", "C", "D"}
FirstThree == {"A", "B", "C"}
OneOwner == {1}
TwoOwners == {1, 2}
=============================================================================
