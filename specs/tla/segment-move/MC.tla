--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write.               *)
EXTENDS SegmentMove, TLC

\* The machine names and the cut commands, model values that the
\* configurations set.
CONSTANTS a1, a2, a3, b1, b2, b3, c1, roll2, roll3

Cuts == (2 :> roll2) @@ (3 :> roll3)

\* One move, each set of three machines.
Three == (1 :> {a1, a2, a3}) @@ (2 :> {b1, b2, b3})
\* One move onto a set of one machine.
ThreeOne == (1 :> {a1, a2, a3}) @@ (2 :> {b1})
\* One move, each set of one machine.
Pair == (1 :> {a1}) @@ (2 :> {b1})
\* One move from one machine onto a set of two: b2 owns no ballot.
OneTwo == (1 :> {a1}) @@ (2 :> {b1, b2})
\* Two moves, each set of one machine.
Ones == (1 :> {a1}) @@ (2 :> {b1}) @@ (3 :> {c1})

\* One ballot of the first set, then the ballots of the second set.
GenMove == [b \in Ballots |-> IF b = 1 THEN 1 ELSE 2]
\* One ballot for each set.
GenChain == [b \in Ballots |-> b]

\* The owners: a1 leads the first set and b1 opens the move.
OwnNew == [b \in Ballots |-> IF b = 1 THEN a1 ELSE b1]
\* a1 leads the first set and opens the move too (a leader that is not a
\* member of the new set); b1 campaigns after it.
OwnOld == [b \in Ballots |-> IF b <= 2 THEN a1 ELSE b1]
\* b2, a member of the new set that starts empty, campaigns after b1.
OwnLate == [b \in Ballots |-> IF b = 1 THEN a1 ELSE IF b = 2 THEN b1 ELSE b2]
\* Two moves: the first member of each set leads it.
OwnChain == [b \in Ballots |-> IF b = 1 THEN a1 ELSE IF b = 2 THEN b1 ELSE c1]

\* The machines that own no ballot are interchangeable inside their set.
Sym == Permutations({a2, a3}) \cup Permutations({b2, b3})
=============================================================================
