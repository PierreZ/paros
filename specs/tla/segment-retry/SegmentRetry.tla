---------------------------- MODULE SegmentRetry ----------------------------
(***************************************************************************)
(* The answer to a retry of a write below a move (D15 of §4.7.2 of         *)
(* `docs/architecture/04-7-segments.md`). A retry is a write at a position *)
(* that the log already holds. The fold answers it from the record at that *)
(* position: "duplicate" for the same write, "refused" for another one     *)
(* (`JournalState::apply`). A member of a new set that joined one slot     *)
(* past the cut (M3 of §4.7.5) holds no record of the older segment, so it *)
(* cannot compare.                                                         *)
(*                                                                         *)
(* This model is the chosen log alone: no ballot, no vote, no message.     *)
(* Each node folds the same log from its floor. A node that joined folds   *)
(* from the journal state at its floor, which is a function of the log     *)
(* below it, and it holds only the records at or above its floor.          *)
(*                                                                         *)
(* The log holds four kinds of command:                                    *)
(*   "w"    a write that takes the next position.                          *)
(*   retry  a write at a position `p` below the next one. `same` says      *)
(*          whether it is the write that the log holds at `p`.             *)
(*   "cut"  a `Roll` that names machines: the cut of a move.               *)
(*   "roll" a `Roll` that names no machines: the same set keeps the next   *)
(*          segment.                                                       *)
(*                                                                         *)
(* Constants (each rule has a control):                                    *)
(*   RetryRule "moved": the journal state keeps the position of the last   *)
(*             move, the next position when the last cut was folded. Each  *)
(*             node answers a retry below it "moved", and reads no record. *)
(*             "record": a control, the rule before D15. A node that does  *)
(*             not hold the record answers "refused".                      *)
(*             "floor": a control, only a node that does not hold the      *)
(*             record answers "moved".                                     *)
(*   JoinRule  "cut": a node joins one slot past a cut. "any": a control,  *)
(*             it joins at any slot.                                       *)
(*   NS        the length of the log.                                      *)
(*   Nodes     the nodes. Each one starts with the whole log.              *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS Nodes, NS, RetryRule, JoinRule

ASSUME RetryRule \in {"moved", "record", "floor"}
ASSUME JoinRule \in {"cut", "any"}
ASSUME NS \in Nat

Positions == 0..(NS - 1)
\* Each command is a record of one shape, so that TLC can compare two of
\* them. `p` and `same` have a meaning in a retry only.
Plain(k) == [k |-> k, p |-> 0, same |-> FALSE]
Retries == [k : {"retry"}, p : Positions, same : BOOLEAN]
Commands == {Plain("w"), Plain("cut"), Plain("roll")} \cup Retries

VARIABLES log,    \* the chosen log, a sequence of commands
          floor   \* node: the first slot that it holds

vars == <<log, floor>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x

\* The journal state before slot s: the next position, and the position of
\* the last move (0 before any cut).
NextAt(s) == Cardinality({u \in 1..(s - 1) : log[u].k = "w"})
MovedAt(s) ==
  LET cuts == {u \in 1..(s - 1) : log[u].k = "cut"}
  IN IF cuts = {} THEN 0 ELSE NextAt(Max(cuts))

IsRetry(s) == log[s].k = "retry"

\* The slot of the write that took position p.
SlotOf(p) == CHOOSE u \in 1..Len(log) : log[u].k = "w" /\ NextAt(u) = p

\* Node n holds the record at position p.
Held(n, p) == SlotOf(p) >= floor[n]

\* Node n folds slot s.
Folds(n, s) == s \in floor[n]..Len(log)

ByRecord(n, r) == IF Held(n, r.p) /\ r.same THEN "duplicate" ELSE "refused"

\* Whether the fold of node n reads the record of the retry at slot s.
Reads(n, s) ==
  CASE RetryRule = "moved" -> log[s].p >= MovedAt(s)
    [] RetryRule = "record" -> TRUE
    [] RetryRule = "floor" -> Held(n, log[s].p)

\* The answer of node n to the retry at slot s.
Answer(n, s) == IF Reads(n, s) THEN ByRecord(n, log[s]) ELSE "moved"

TypeOK ==
  /\ log \in Seq(Commands)
  /\ Len(log) <= NS
  /\ floor \in [Nodes -> 1..(NS + 1)]

Init ==
  /\ log = <<>>
  /\ floor = [n \in Nodes |-> 1]

\* The log grows by one chosen command. A retry names a position that the
\* log holds.
Grow(c) ==
  /\ Len(log) < NS
  /\ c.k = "retry" => c.p < NextAt(Len(log) + 1)
  /\ log' = Append(log, c)
  /\ UNCHANGED floor

\* Node n joins at slot t: it drops each record below t and folds from the
\* journal state at t.
Join(n, t) ==
  /\ floor[n] < t
  /\ JoinRule = "cut" => log[t - 1].k = "cut"
  /\ floor' = [floor EXCEPT ![n] = t]
  /\ UNCHANGED log

Next ==
  \/ \E c \in Commands : Grow(c)
  \/ \E n \in Nodes, t \in 2..(Len(log) + 1) : Join(n, t)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Each retry of the log names a position that the log held before it.
RetryInLog == \A s \in 1..Len(log) : IsRetry(s) => log[s].p < NextAt(s)

\* The nodes that fold a retry give one answer.
OneAnswer ==
  \A s \in 1..Len(log) : IsRetry(s) =>
    \A n, m \in Nodes : Folds(n, s) /\ Folds(m, s) => Answer(n, s) = Answer(m, s)

\* A fold reads only a record that its node holds.
ReadsHeld ==
  \A s \in 1..Len(log), n \in Nodes :
    IsRetry(s) /\ Folds(n, s) /\ Reads(n, s) => Held(n, log[s].p)

\* A floor never goes back.
FloorUp == [][\A n \in Nodes : floor'[n] >= floor[n]]_vars

\* The reach checks.
\* No node that joined answers "moved".
NeverMoved ==
  \A s \in 1..Len(log), n \in Nodes :
    IsRetry(s) /\ Folds(n, s) /\ floor[n] > 1 => Answer(n, s) # "moved"
\* No node that joined answers "duplicate".
NeverDuplicate ==
  \A s \in 1..Len(log), n \in Nodes :
    IsRetry(s) /\ Folds(n, s) /\ floor[n] > 1 => Answer(n, s) # "duplicate"
\* No node holds a record that it answers "moved" for: a machine that
\* stays, or a member of a set between two moves.
NeverMovedHeld ==
  \A s \in 1..Len(log), n \in Nodes :
    IsRetry(s) /\ Folds(n, s) /\ Answer(n, s) = "moved" => ~Held(n, log[s].p)
=============================================================================
