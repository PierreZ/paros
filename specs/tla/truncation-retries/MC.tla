--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write.               *)
EXTENDS TruncationRetries, TLC

\* The acceptor names, the retry value and the
\* commands: model values that the configurations set.
CONSTANTS a1, a2, a3, w1, c1, c2

\* A majority of the acceptors, the same for every slot.
Majorities == {Q \in SUBSET Acceptors : 2 * Cardinality(Q) > Cardinality(Acceptors)}
MajQ2 == [s \in Slots |-> Majorities]

\* One leader, a1.
OwnOne == [b \in Ballots |-> a1]

\* The truncation value releases the first write (`up_to` = 1), or the
\* first two (`up_to` = 2).
Cut1 == [c \in Cuts |-> 1]
Cut2 == [c \in Cuts |-> 2]

\* The retry, `w1`, retries `c1` or `c2`.
RetryC1 == [v \in Retries |-> c1]
RetryC2 == [v \in Retries |-> c2]

\* The script of the checks, a state constraint on the values that the
\* leader allocates: `c1`, `c2`, the retry, then the `Truncate`. With a
\* retry of `c2` and `Cut2`, the target is slot 4 and floor 2 is not
\* closed: a `Compact` stopped below the target lands on slot 1 or 3. With
\* a retry of `c1` and `Cut1`, the target, slot 1, is not closed itself.
CompactPlan ==
  \A m \in msgs : m.type = "2a" /\ m.val \in Proposals =>
    m.val \in (IF m.slot = 0 THEN {c1} ELSE IF m.slot = 1 THEN {c2}
               ELSE IF m.slot = 2 THEN Retries ELSE Cuts)
\* `a3` votes for no slot: the votes of `a1` and `a2` choose every slot.
QuietA3 == ~\E m \in msgs : m.type = "2b" /\ m.acc = a3
=============================================================================
