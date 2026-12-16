--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write.               *)
EXTENDS ReplicaWatermark, TLC

CONSTANTS a1, a2, a3, r1, r2, r3, trunc, c1

\* A majority of the acceptors, the same for every slot.
Majorities == {Q \in SUBSET Acceptors : 2 * Cardinality(Q) > Cardinality(Acceptors)}
MajQ2 == [s \in Slots |-> Majorities]

\* The acceptors are alike and the replicas are alike (no ballot has an
\* owner): a state stands for each state that a renaming of them gives. Only
\* the safety checks use it.
Symmetry ==
  {[x \in Acceptors \cup Replicas |-> IF x \in Acceptors THEN p[x] ELSE q[x]] :
     p \in Permutations(Acceptors), q \in Permutations(Replicas)}

\* `trunc` releases every record before its slot.
CutAll == [c \in {trunc} |-> NS]

\* `trunc` truncates up to position 1: on the log `c1, c1, trunc` the fold
\* keeps the record of slot 1, so the floor stops in the middle of the log.
CutOne == [c \in {trunc} |-> 1]
=============================================================================
