------------------------- MODULE TruncationRetries -------------------------
(***************************************************************************)
(* The retries of a write across a compaction, on the model of             *)
(* `Truncation.tla`.                                                       *)
(*                                                                         *)
(* A retry of a write is a value of the log (`Retries`, `RetryOf` names    *)
(* the write that each one retries). The fold of the journal judges it     *)
(* against the record of the write (`JournalState::apply`): a duplicate    *)
(* reads that record. A node folds again every slot at or above its floor  *)
(* (after a boot or a trim-point jump), so a floor must be closed: each    *)
(* retry at or above it that folds as a duplicate reads a write at or      *)
(* above it. A floor that is not closed makes one node judge the retry     *)
(* `Refused` where the others judged it `Duplicate`.                       *)
(*                                                                         *)
(* The rules, each with its control:                                       *)
(*   CompactTo "kept": the `Compact` of a `Truncate` lands on a closed     *)
(*           floor, the fixed point of `Replica::compaction_floor`: the    *)
(*           driver's `up_to` may stop it below its target, and the floor  *)
(*           goes down to the record that each retry above it reads.       *)
(*           "any": a control, the `Compact` of `Truncation.tla`, which    *)
(*           lands at any point up to its target.                          *)
(*   JumpTo  "past": a jump of `Truncation.tla` lands a floor on a floor   *)
(*           that an acceptor held: a `TrimmedTo` carries the floor of the *)
(*           peer. "any": a control, a jump lands on any point up to the   *)
(*           floor of the peer, a point that no node held.                 *)
(***************************************************************************)
EXTENDS Truncation

CONSTANTS RetryOf, CompactTo, JumpTo

ASSUME RetryOf \in [Retries -> Commands]
ASSUME CompactTo \in {"kept", "any"} /\ JumpTo \in {"past", "any"}

VARIABLE past \* acceptor: every floor that it held (a history, for `JumpTo`)

rvars == <<vars, past>>

RetryTypeOK == TypeOK /\ past \in [Acceptors -> SUBSET (0..NS)]

RetryInit == Init /\ past = [a \in Acceptors |-> {0}]

\* Every slot below s is chosen.
PrefixChosen(s) == \A t \in Slots : t < s => IsChosen(t)

\* The slots below the retry at slot u that hold the write that it
\* retries. Evaluate it only under PrefixChosen(u).
Original(u) == {s \in 0..(u - 1) : ChosenVal(s) = RetryOf[ChosenVal(u)]}

\* The outcome of the fold of the retry at slot u (`JournalState::apply`):
\* refused when the log holds no such write, truncated below `first_seq`,
\* and else a duplicate, which reads the record of the write. A function
\* of the chosen log, so every node folds it the same way. Evaluate it only
\* under PrefixChosen(u + 1) and ChosenVal(u) \in Retries.
RetryAnswer(u) ==
  IF Original(u) = {} THEN "refused"
  ELSE IF Pos(Min(Original(u))) < FirstSeq(u - 1) THEN "truncated"
  ELSE "dup"

\* Floor f is closed: each retry at or above f that folds as a duplicate
\* reads a write at or above f.
Closed(f) ==
  \A u \in Slots :
    /\ u >= f /\ PrefixChosen(u + 1) /\ ChosenVal(u) \in Retries
    /\ RetryAnswer(u) = "dup"
    => Min(Original(u)) >= f

\* A step that moves a floor without a compaction (a jump, or a boot that
\* reads the durable floor) lands it on a floor that an acceptor held
\* (`serve_catchup`, `point = first_slot()`). `TrimPoints` of
\* `Truncation.tla` also takes any point below that floor.
FloorsHeld ==
  JumpTo = "past" =>
    \A a \in Acceptors :
      floor'[a] # floor[a] =>
        \/ floor'[a] \in UNION {past[p] : p \in Acceptors}
        \/ \E t \in Slots : Compact(a, t)

\* A `Compact` lands on a closed floor.
CompactsKept ==
  CompactTo = "kept" =>
    \A a \in Acceptors :
      (floor'[a] # floor[a] /\ \E t \in Slots : Compact(a, t)) => Closed(floor'[a])

RetryNext ==
  /\ Next
  /\ FloorsHeld
  /\ CompactsKept
  /\ past' = [a \in Acceptors |-> past[a] \cup {floor'[a]}]

RetrySpec == RetryInit /\ [][RetryNext]_rvars

-----------------------------------------------------------------------------
(* Safety *)

\* A retry finds its write: the floor of each acceptor is closed.
RetryKept == \A a \in Acceptors : Closed(floor[a])

-----------------------------------------------------------------------------
(* Reachability: each is false in a state that a check must reach. *)

\* A floor that a `Truncate` raised stands on a fixed point strictly below
\* the target, under a point that is not closed: a `Compact` stopped
\* below its target, and the retries lowered it further.
NoCompactKept == ~\E a \in Acceptors, t \in Slots :
                    /\ learned[a][t] \in Truncations /\ PrefixChosen(t + 1)
                    /\ 0 < floor[a] /\ floor[a] < CompactTarget(t)
                    /\ \E g \in (floor[a] + 1)..CompactTarget(t) : ~Closed(g)
\* An acceptor reached a floor above 0 with a jump: it did not learn the
\* `Truncate` that raised the floor of its peer.
NoFloorJump == ~\E a \in Acceptors :
                 floor[a] > 0 /\ ~\E t \in Slots : learned[a][t] \in Truncations
=============================================================================
