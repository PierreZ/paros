---------------------------- MODULE SegmentOrder ----------------------------
(* The order of the sets of machines of a journal (D13 of §4.7.2 of        *)
(* docs/architecture/04-7-segments.md).                                    *)
(*                                                                         *)
(* A configuration is bound to a ballot, so the order of the ballots is    *)
(* the order of the sets of machines: `Gen[b]` is the set of ballot b, and *)
(* it never goes back. The log must say the same: the set that the fold of *)
(* the chosen log names for the tail segment never goes back to an older   *)
(* set (`SetsFollowRounds`).                                               *)
(*                                                                         *)
(* The model is the log alone. Paxos is abstract: only the newest ballot   *)
(* that started gets a value chosen, a ballot that starts proposes again   *)
(* any value that an older ballot proposed at a slot that is not chosen    *)
(* (whatever it saw), and no ballot proposes at a chosen slot. What the    *)
(* model keeps is what a leader KNOWS. A leader folds a prefix of the      *)
(* chosen log (`view`), which can lag and can jump ahead with no change of *)
(* its ballot (the trim-point jump moves no promise), and above that       *)
(* prefix it counts only its own rounds. A leader that a newer ballot      *)
(* passed still proposes: its values are not chosen in its ballot, and a   *)
(* later ballot can recover them.                                          *)
(*                                                                         *)
(* The rules, each with a control:                                         *)
(*                                                                         *)
(*   OrderRule  "on": the fold ignores a `Roll` that names machines from a *)
(*              round below the round that named the machines of the tail  *)
(*              (`Roll::opens`). "off": the number alone decides (R2).     *)
(*   GuardRule  "on": a leader does not cut when a round above its ballot  *)
(*              named the machines of the tail that it knows               *)
(*              (`cut_for_new_set`). "off": it cuts when the machines      *)
(*              differ.                                                    *)
(*   FrontierRule  "chosen": a new value goes above every chosen slot, as  *)
(*              the allocator of a leader that read a Phase-1 quorum does. *)
(*              "known": above the slots that the leader knows only, a     *)
(*              leader that knows less than its quorum held (a record that *)
(*              it cannot read).                                           *)
(*   CallerRolls  whether a caller's `Roll`, which names no machines, is   *)
(*              proposed too: it moves the number of the tail and not the  *)
(*              set.                                                       *)
EXTENDS Naturals, FiniteSets

CONSTANTS NB, NS, Gen, OrderRule, GuardRule, FrontierRule, CallerRolls

Ballots == 1..NB
Slots == 0..(NS - 1)

ASSUME NB \in Nat \ {0} /\ NS \in Nat \ {0}
ASSUME Gen \in [Ballots -> Nat \ {0}] /\ Gen[1] = 1
ASSUME \A b, c \in Ballots : b <= c => Gen[b] <= Gen[c]
ASSUME OrderRule \in {"on", "off"}
ASSUME GuardRule \in {"on", "off"}
ASSUME FrontierRule \in {"chosen", "known"}
ASSUME CallerRolls \in BOOLEAN

None == [kind |-> "none"]
Cmd == [kind |-> "cmd"]
\* A `Roll`: the segment that it opens, the set that it names (0: none, a
\* caller's `Roll`) and the round that named the set.
Roll(n, g, r) == [kind |-> "roll", next |-> n, gen |-> g, round |-> r]

VARIABLES
  top,      \* the ballots 1..top started, in their order
  prop,     \* prop[b][s]: the value that ballot b proposed at slot s
  chosen,   \* chosen[s]: the value chosen at slot s
  view      \* view[b]: the leader of b folded the chosen slots below it

vars == <<top, prop, chosen, view>>

\* The ballots that started.
started == 1..top

\* The journal state that the fold keeps for the tail: the segment, the set
\* that keeps it and the round that named that set.
First == [tail |-> 0, gen |-> 1, named |-> 0]

Opens(v, st) ==
  /\ v.kind = "roll"
  /\ v.next = st.tail + 1
  /\ (v.gen = 0 \/ OrderRule = "off" \/ v.round >= st.named)

Step(st, v) ==
  IF Opens(v, st)
  THEN [tail |-> v.next,
        gen |-> IF v.gen = 0 THEN st.gen ELSE v.gen,
        named |-> IF v.gen = 0 THEN st.named ELSE v.round]
  ELSE st

\* The fold of f over the slots i..(k - 1), from the state st.
RECURSIVE Fold(_, _, _, _)
Fold(st, f, i, k) ==
  IF i >= k THEN st
  ELSE Fold(IF f[i] = None THEN st ELSE Step(st, f[i]), f, i + 1, k)

\* The chosen prefix: the number of slots below the first hole.
Prefix ==
  IF \A s \in Slots : chosen[s] # None THEN NS
  ELSE CHOOSE k \in Slots : chosen[k] = None /\ \A s \in 0..(k - 1) : chosen[s] # None

\* The journal state after the first k chosen slots.
At(k) == Fold(First, chosen, 0, k)

\* The tail as the leader of b knows it (`ColocatedNode::known_tail`): the
\* fold of the chosen prefix that it holds, then its own rounds above it.
Known(b) == Fold(At(view[b]), prop[b], view[b], NS)

Init ==
  /\ top = 0
  /\ prop = [b \in Ballots |-> [s \in Slots |-> None]]
  /\ chosen = [s \in Slots |-> None]
  /\ view = [b \in Ballots |-> 0]

\* The next ballot starts. Its Phase 1 gives it, at each slot, nothing, the
\* chosen value, or a value of an older ballot when the slot is not chosen.
\* It folds any part of the chosen prefix.
Start ==
  /\ top < NB
  /\ LET b == top + 1
     IN /\ \E r \in [Slots -> {None} \cup {prop[c][s] : c \in started, s \in Slots}] :
             /\ \A s \in Slots :
                  \/ r[s] = None
                  \/ chosen[s] # None /\ r[s] = chosen[s]
                  \/ chosen[s] = None /\ \E c \in started : prop[c][s] # None /\ r[s] = prop[c][s]
             /\ prop' = [prop EXCEPT ![b] = r]
        /\ \E k \in 0..Prefix : view' = [view EXCEPT ![b] = k]
  /\ top' = top + 1
  /\ UNCHANGED chosen

\* A leader learns more of the chosen prefix, by a commit or by a jump. The
\* chosen value replaces its own round at each slot that it folds.
Learn(b) ==
  \E k \in (view[b] + 1)..Prefix :
    /\ view' = [view EXCEPT ![b] = k]
    /\ prop' = [prop EXCEPT ![b] = [s \in Slots |-> IF s < k THEN None ELSE prop[b][s]]]
    /\ UNCHANGED <<top, chosen>>

\* The frontier of the leader of b: above the prefix that it folded and
\* above each of its rounds.
Frontier(b, s) ==
  /\ s >= view[b]
  /\ \A t \in Slots : prop[b][t] # None => t < s
  /\ (FrontierRule = "chosen" => \A t \in Slots : chosen[t] # None => t < s)

\* The leader of b proposes a new value at its frontier: a command, a
\* caller's `Roll`, or the cut of a move for its set.
Propose(b, s) ==
  /\ Frontier(b, s)
  /\ chosen[s] = None
  /\ LET k == Known(b)
         cut == /\ k.gen # Gen[b]
                /\ (GuardRule = "off" \/ k.named <= b)
     IN \E v \in {Cmd}
                 \cup (IF CallerRolls THEN {Roll(k.tail + 1, 0, 0)} ELSE {})
                 \cup (IF cut THEN {Roll(k.tail + 1, Gen[b], b)} ELSE {}) :
          prop' = [prop EXCEPT ![b][s] = v]
  /\ UNCHANGED <<top, chosen, view>>

\* A value of the newest ballot, b, is chosen. A slot that is chosen holds
\* that same value in the newest ballot, or nothing.
Choose(b, s) ==
  /\ prop[b][s] # None
  /\ chosen' = [chosen EXCEPT ![s] = prop[b][s]]
  /\ UNCHANGED <<top, prop, view>>

\* Each ballot that started learns and proposes; only the newest one gets a
\* value chosen.
Next ==
  \/ Start
  \/ \E b \in started : Learn(b) \/ \E s \in Slots : Propose(b, s)
  \/ \E b \in started \cap {top}, s \in Slots : Choose(b, s)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
Values ==
  {None, Cmd} \cup {Roll(n, g, r) : n \in 1..NS, g \in 0..NB, r \in 0..NB}

TypeOK ==
  /\ top \in 0..NB
  /\ prop \in [Ballots -> [Slots -> Values]]
  /\ chosen \in [Slots -> Values]
  /\ view \in [Ballots -> 0..NS]

\* The claim: along the chosen prefix, the set that keeps the tail never
\* goes back to an older set.
SetsFollowRounds ==
  \A j, k \in 0..Prefix : j <= k => At(j).gen <= At(k).gen

\* A chosen value stays chosen.
Stable ==
  [][\A s \in Slots : chosen[s] # None => chosen'[s] = chosen[s]]_vars

\* The set of the tail is the set of a ballot that started: the fold names
\* no set of the future.
NamedStarted ==
  \A k \in 0..Prefix : At(k).named = 0 \/ At(k).named \in started

-----------------------------------------------------------------------------
\* Reach checks, each false in a state that the model must reach.

\* The fold ignores, by the order alone, a `Roll` of an older round with the
\* right number.
NoIgnoredOld ==
  ~\E k \in 0..(Prefix - 1) :
     /\ chosen[k].kind = "roll" /\ chosen[k].gen # 0
     /\ chosen[k].next = At(k).tail + 1
     /\ chosen[k].round < At(k).named

\* Each set of a chain of three cuts in its turn.
NoChain ==
  ~\E j, k \in 0..Prefix : j < k /\ At(j).gen = 2 /\ At(k).gen = 3

\* A leader cuts a second time, after the fold ignored its first cut by
\* the number.
NoSecondCut ==
  ~\E j, k \in 0..(Prefix - 1) :
     /\ j < k
     /\ chosen[j].kind = "roll" /\ chosen[k].kind = "roll"
     /\ chosen[j].gen = chosen[k].gen /\ chosen[j].gen # 0
     /\ chosen[j].round = chosen[k].round
     /\ At(j + 1).gen # chosen[j].gen
     /\ At(k + 1).gen = chosen[k].gen
=============================================================================
