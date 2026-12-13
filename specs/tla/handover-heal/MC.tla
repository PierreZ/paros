--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write. *)
EXTENDS HandoverHeal, TLC

\* Three members and two matchmakers outside, as journal-sim draws them.
PoolFive == {"A", "B", "C", "D", "E"}
PoolFour == {"A", "B", "C", "D"}
FirstThree == {"A", "B", "C"}
\* Every matchmaker of the journal in the set: no spare.
PoolThree == FirstThree
PoolFiveAll == PoolFive
=============================================================================
