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

\* One move that keeps one machine of two: a2 stays, b1 is new.
ShareTwo == (1 :> {a1, a2}) @@ (2 :> {a2, b1})
\* One move that replaces one machine of three: a2 and a3 stay, b1 is new.
ShareThree == (1 :> {a1, a2, a3}) @@ (2 :> {a2, a3, b1})
\* Two moves, a set that grows and then shrinks: a1 stays for the first
\* move, and b1, new in the second set, stays for the second.
ShareGrow == (1 :> {a1}) @@ (2 :> {a1, b1}) @@ (3 :> {b1})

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
\* a1 leads the first set, a2 stays and opens the move. With a third ballot,
\* b1, the new member, campaigns after a2.
OwnShare == [b \in Ballots |-> IF b = 1 THEN a1 ELSE IF b = 2 THEN a2 ELSE b1]
\* a1 leads the first set and opens the move, and it is not a member of the
\* new set; a2, which stays, campaigns after it.
OwnShareOld == [b \in Ballots |-> IF b <= 2 THEN a1 ELSE a2]
\* The set that grows and shrinks: a1 opens the first move, b1 the second.
OwnShareGrow == [b \in Ballots |-> IF b <= 2 THEN a1 ELSE b1]
\* Two moves: the first member of each set leads it.
OwnChain == [b \in Ballots |-> IF b = 1 THEN a1 ELSE IF b = 2 THEN b1 ELSE c1]

\* The machines that own no ballot are interchangeable inside their set.
Sym == Permutations({a2, a3}) \cup Permutations({b2, b3})
=============================================================================
