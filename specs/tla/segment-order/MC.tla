--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write.               *)
EXTENDS SegmentOrder, TLC

\* One ballot for each set.
GenChain == [b \in Ballots |-> b]
=============================================================================
