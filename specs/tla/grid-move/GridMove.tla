------------------------------ MODULE GridMove ------------------------------
(***************************************************************************)
(* The move of a stalled Phase-2 round to the next column of a full grid  *)
(* (Compartmentalized Paxos §3.2; #1663 (move a stalled round in the       *)
(* core)). Code: `ColocatedNode::resend_pending` calls                     *)
(* `move_stalled_rounds` (`node/policy.rs`), which takes the rounds of     *)
(* `Rounds::stalled_in_column` (`proposer/rounds.rs`) to column            *)
(* `(c + 1) % cols` with `move_round_to` (`node/phase2.rs`).               *)
(*                                                                         *)
(* A Phase-2 quorum of the full grid is every acceptor of one column, so   *)
(* one acceptor that is down stalls each round sent to its column. The     *)
(* leader re-sends the round's `Accept`; once the round waited             *)
(* `COLUMN_MOVE_RESENDS * 2^min(moves, COLUMN_MOVE_BACKOFF_CAP)` re-sends, *)
(* the leader moves it to the next column. A move starts a new tally: the  *)
(* votes of the old column do not count in the new one.                    *)
(*                                                                         *)
(* The model: one leader, one slot, a grid of `Rows x Cols`. A set `down`  *)
(* of acceptors, chosen at the start, never votes. It leaves one column   *)
(* whole, and at most one acceptor of each column is down.                 *)
(* Time is a count of re-sends (`waited`). The network is partly           *)
(* synchronous: a live acceptor of the round's column votes at most        *)
(* `Delay` re-sends after the round reached that column, and the leader   *)
(* does not know `Delay`. The doubling wait is what makes the move live:   *)
(* once `Base * 2^moves` passes `Delay`, a live column completes its vote *)
(* before the next move.                                                  *)
(*                                                                         *)
(*   Rule = "next": the code, the next column, with the doubling wait.    *)
(*   Rule = "none": a control, the round never moves.                      *)
(*   Rule = "two":  a control, the round only moves between columns 0 and  *)
(*                  1, so it never reaches a live column 2.                *)
(*   Rule = "flat": a control, the next column with no doubling: the wait  *)
(*                  stays at `Base`, below `Delay`, for ever.              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Rows, Cols, Base, Cap, Delay, Rule

ASSUME Rows >= 2 /\ Cols >= 2 /\ Base >= 1 /\ Cap >= 0 /\ Delay >= 1
ASSUME Rule \in {"next", "none", "two", "flat"}
\* The doubling reaches past the network's delay: `COLUMN_MOVE_BACKOFF_CAP`
\* is large enough for any delay that the leader must survive.
ASSUME Base * 2^Cap > Delay

Acceptors == (0..(Rows - 1)) \X (0..(Cols - 1))
Column(c) == {a \in Acceptors : a[2] = c}

\* The down sets: no column loses more than one acceptor, so Phase 1 (one
\* acceptor of each column) still forms, and one column at least is whole.
DownSets ==
  {D \in SUBSET Acceptors :
     /\ \A c \in 0..(Cols - 1) : Cardinality(D \cap Column(c)) <= 1
     /\ \E c \in 0..(Cols - 1) : D \cap Column(c) = {}}

VARIABLES col, acks, waited, moves, down
vars == <<col, acks, waited, moves, down>>

Budget == IF Rule = "flat" THEN Base ELSE Base * 2^moves

Decided == Column(col) \subseteq acks

NextColumn == IF Rule = "two" THEN (col + 1) % 2 ELSE (col + 1) % Cols

Init ==
  /\ col = 0
  /\ acks = {}
  /\ waited = 0
  /\ moves = 0
  /\ down \in DownSets

\* A live acceptor of the round's column votes.
Vote(a) ==
  /\ ~Decided
  /\ a \in Column(col) \ (acks \cup down)
  /\ acks' = acks \cup {a}
  /\ UNCHANGED <<col, waited, moves, down>>

\* The leader re-sends the round's `Accept` (`resend_pending`). The network
\* bound: no live acceptor of the column waits more than `Delay` re-sends.
Resend ==
  /\ ~Decided
  /\ waited < Budget
  /\ \A a \in Column(col) \ (acks \cup down) : waited < Delay
  /\ waited' = waited + 1
  /\ UNCHANGED <<col, acks, moves, down>>

\* The round waited its budget: the leader moves it (`move_stalled_rounds`).
Move ==
  /\ Rule # "none"
  /\ ~Decided
  /\ waited >= Budget
  /\ col' = NextColumn
  /\ acks' = {}
  /\ waited' = 0
  /\ moves' = IF moves < Cap THEN moves + 1 ELSE Cap
  /\ UNCHANGED down

Next == (\E a \in Acceptors : Vote(a)) \/ Resend \/ Move

Spec ==
  /\ Init /\ [][Next]_vars
  /\ \A a \in Acceptors : WF_vars(Vote(a))
  /\ WF_vars(Resend)
  /\ WF_vars(Move)

TypeOK ==
  /\ col \in 0..(Cols - 1)
  /\ acks \subseteq Column(col) \ down
  /\ waited \in 0..(Base * 2^Cap)
  /\ moves \in 0..Cap

\* The slot is chosen: a live column voted.
Ends == <>Decided
=============================================================================
