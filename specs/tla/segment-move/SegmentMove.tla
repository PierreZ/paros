---------------------------- MODULE SegmentMove ----------------------------
(***************************************************************************)
(* The move of a journal to a new set of machines with no copy of the old  *)
(* segment.                                                                *)
(*                                                                         *)
(* The question: can the next segment go to a new set of machines when no  *)
(* member of that set ever receives a slot of the old segment?             *)
(*                                                                         *)
(* The shape:                                                              *)
(*   - The sets of machines are `Sets[1]`, `Sets[2]`, ... and they share   *)
(*     no machine. A ballot b uses the set `Sets[Gen[b]]`: a move to the   *)
(*     next set is a reconfiguration, and a reconfiguration is a round     *)
(*     change (Matchmaker Paxos).                                          *)
(*   - The cut is the first new command of the new round. A leader of set  *)
(*     g > 1 that wins Phase 1 proposes again what it recovered, then the  *)
(*     command `RollTo[g]` at its frontier, unless that command is already *)
(*     in what it knows or recovered. The first chosen `RollTo[g]` ends    *)
(*     the segment of set g - 1.                                           *)
(*   - The machines of set g - 1 keep their segment: they learn each slot  *)
(*     up to `RollTo[g]`, as learners. A member of set g never needs those *)
(*     slots: it joins with its floor one past `RollTo[g]` (`Join`), and   *)
(*     drops what it voted below.                                          *)
(*   - A member of set g joins only once a majority of set g - 1 holds     *)
(*     each slot up to `RollTo[g]` (`Held`): `F + 1` machines keep what    *)
(*     the new member drops.                                               *)
(*   - The GC rule is the one of `node/gc.rs`: the leader forgets the      *)
(*     older sets once a Phase-2 quorum of its set holds every slot below  *)
(*     its fence, where a slot below a floor counts as held.               *)
(*                                                                         *)
(* The messages, the matchmaking, Phase 1, Phase 2, the learning, the      *)
(* catch-up and the wipe are the ones of `truncation-reconfig/`. This      *)
(* model has no `Truncate` and no CTRL.                                    *)
(*                                                                         *)
(* Constants (each rule has a control):                                    *)
(*   RollBy   "new": the rule. "old": a control, a leader of set g - 1     *)
(*            proposes `RollTo[g]` and pipelines above it.                 *)
(*   JoinRule "held": the rule. "any": a control, a member of set g joins  *)
(*            as soon as a peer learned `RollTo[g]` and the prefix.        *)
(*   GcRule   "fence": the rule of the code. "won": a control, the leader  *)
(*            forgets the older sets as soon as it wins.                   *)
(*   Wipes    how many machines lose their disk. A wiped machine never     *)
(*            takes a step again.                                          *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Acceptors, Commands, Noop, NB, NS, NG, Owner, Sets, Gen, RollTo,
          RollBy, JoinRule, GcRule, Wipes

Ballots == 1..NB
Slots == 0..(NS - 1)
Gens == 1..NG
Rolls == {RollTo[g] : g \in 2..NG}
Values == Commands \cup Rolls \cup {Noop}
None == "none"

ASSUME RollBy \in {"new", "old"}
ASSUME JoinRule \in {"held", "any"}
ASSUME GcRule \in {"fence", "won"}
ASSUME Wipes \in Nat
ASSUME Sets \in [Gens -> SUBSET Acceptors]
ASSUME \A g, h \in Gens : g # h => Sets[g] \cap Sets[h] = {}
ASSUME Acceptors = UNION {Sets[g] : g \in Gens}
ASSUME Gen \in [Ballots -> Gens] /\ \A b, c \in Ballots : b <= c => Gen[b] <= Gen[c]
ASSUME Owner \in [Ballots -> Acceptors]
ASSUME \A g, h \in 2..NG : g # h => RollTo[g] # RollTo[h]
ASSUME Rolls \cap (Commands \cup {Noop}) = {} /\ Noop \notin Commands

Vote == [bal : 0..NB, val : Values \cup {None}]
NoVote == [bal |-> 0, val |-> None]

\* The set of ballot b, and the set that machine a is a member of.
Conf(b) == Sets[Gen[b]]
SetOf(a) == CHOOSE g \in Gens : a \in Sets[g]
Maj(C) == {Q \in SUBSET C : 2 * Cardinality(Q) > Cardinality(C)}

VARIABLES prom,     \* the promise of each acceptor
          vote,     \* the vote of each acceptor at each slot
          floor,    \* the floor of each machine: it holds no slot below it
          learned,  \* the chosen value that each machine learned at each slot
          phase,    \* each ballot: idle, p1 or p2
          from,     \* the slot that the campaign of each ballot asks from
          next,     \* the next slot of the leader of each ballot
          fence,    \* the election fence of each ballot
          hist,     \* the older sets that the campaign of each ballot covers
          wm,       \* the GC watermark of the matchmakers
          msgs,     \* every message sent: the ghost of every vote
          wiped     \* the machines that lost their disk

vars == <<prom, vote, floor, learned, phase, from, next, fence, hist, wm, msgs, wiped>>

TypeOK ==
  /\ prom \in [Acceptors -> 0..NB]
  /\ vote \in [Acceptors -> [Slots -> Vote]]
  /\ floor \in [Acceptors -> 0..NS]
  /\ learned \in [Acceptors -> [Slots -> Values \cup {None}]]
  /\ phase \in [Ballots -> {"idle", "p1", "p2"}]
  /\ from \in [Ballots -> 0..NS]
  /\ next \in [Ballots -> 0..NS]
  /\ fence \in [Ballots -> 0..NS]
  /\ hist \in [Ballots -> SUBSET SUBSET Acceptors]
  /\ wm \in 0..NB
  /\ wiped \subseteq Acceptors

Init ==
  /\ prom = [a \in Acceptors |-> 0]
  /\ vote = [a \in Acceptors |-> [s \in Slots |-> NoVote]]
  /\ floor = [a \in Acceptors |-> 0]
  /\ learned = [a \in Acceptors |-> [s \in Slots |-> None]]
  /\ phase = [b \in Ballots |-> "idle"]
  /\ from = [b \in Ballots |-> 0]
  /\ next = [b \in Ballots |-> 0]
  /\ fence = [b \in Ballots |-> 0]
  /\ hist = [b \in Ballots |-> {}]
  /\ wm = 0
  /\ msgs = {}
  /\ wiped = {}

\* A test that holds an `\E` is written `(test) = TRUE` in an action: TLC
\* then judges it, and does not take each witness as a choice of the step.
Send(m) == msgs' = msgs \cup {m}
SendAll(M) == msgs' = msgs \cup M
Max(S) == CHOOSE x \in S : \A y \in S : y <= x

\* Machine n is up. A wiped machine changes its store no more; a wiped leader
\* can still send, which only adds behaviours.
Up(n) == n \notin wiped

Holds(n, s) == s < floor[n] \/ learned[n][s] # None
FirstUnchosen(n) ==
  IF \A s \in Slots : Holds(n, s) THEN NS
  ELSE CHOOSE s \in Slots : ~Holds(n, s) /\ \A t \in Slots : t < s => Holds(n, t)

Confs(b) == hist[b] \cup {Conf(b)}

ChosenAt(b, s, v) ==
  \E Q \in Maj(Conf(b)) : \A a \in Q :
     [type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> v] \in msgs
Chosen(s, v) == \E b \in Ballots : ChosenAt(b, s, v)
IsChosen(s) == \E v \in Values : Chosen(s, v)

\* Node n knows that the log was cut for set g: it learned `RollTo[g]`, or it
\* is a member of set g that joined.
KnowsRoll(n, g) ==
  \/ n \in Sets[g] /\ floor[n] > 0
  \/ \E s \in Slots : learned[n][s] = RollTo[g]

-----------------------------------------------------------------------------
PromiseMsg(a, b, f) ==
  [type |-> "1b", acc |-> a, bal |-> b, from |-> f,
   rep |-> [s \in Slots |-> IF s >= f THEN vote[a][s] ELSE NoVote]]

Prepare(b) ==
  LET o == Owner[b]
      f == FirstUnchosen(o)
  IN /\ Up(o)
     /\ phase[b] = "idle"
     /\ \A c \in Ballots : c > b => phase[c] = "idle"
     /\ phase' = [phase EXCEPT ![b] = "p1"]
     /\ from' = [from EXCEPT ![b] = f]
     /\ hist' = [hist EXCEPT ![b] =
                   {Conf(c) : c \in {d \in Ballots : d < b /\ d >= wm /\ phase[d] # "idle"}}]
     /\ prom' = [prom EXCEPT ![o] = b]
     /\ SendAll({[type |-> "1a", bal |-> b, from |-> f], PromiseMsg(o, b, f)})
     /\ UNCHANGED <<wiped, vote, floor, learned, next, fence, wm>>

AskAgain(b) ==
  LET o == Owner[b]
      f == FirstUnchosen(o)
  IN /\ Up(o)
     /\ phase[b] = "p1"
     /\ prom[o] = b
     /\ f # from[b]
     /\ from' = [from EXCEPT ![b] = f]
     /\ SendAll({[type |-> "1a", bal |-> b, from |-> f], PromiseMsg(o, b, f)})
     /\ UNCHANGED <<wiped, prom, vote, floor, learned, phase, next, fence, hist, wm>>

Promise(a, b) ==
  /\ Up(a)
  /\ prom[a] < b
  /\ a \in UNION Confs(b)
  /\ \E m \in msgs :
       /\ m.type = "1a" /\ m.bal = b
       /\ m.from >= floor[a]
       /\ prom' = [prom EXCEPT ![a] = b]
       /\ Send(PromiseMsg(a, b, m.from))
  /\ UNCHANGED <<wiped, vote, floor, learned, phase, from, next, fence, hist, wm>>

PromiseSets(b) ==
  {S \in SUBSET {m \in msgs : m.type = "1b" /\ m.bal = b /\ m.from <= from[b]} :
     \A m, n \in S : m.acc = n.acc => m = n}

Top(S, s) ==
  LET rep == {m \in S : m.rep[s].bal > 0}
  IN IF rep = {} THEN NoVote
     ELSE (CHOOSE m \in rep : \A n \in rep : n.rep[s].bal <= m.rep[s].bal).rep[s]

Frontier(S, f) ==
  LET h == {s \in Slots : s >= f /\ \E m \in S : m.rep[s].bal > 0}
  IN IF h = {} THEN f ELSE Max(h) + 1

Refill(S, b, s) ==
  [type |-> "2a", bal |-> b, slot |-> s,
   val |-> IF Top(S, s).bal > 0 THEN Top(S, s).val ELSE Noop]

\* The owner of ballot b wins Phase 1 on a quorum of each set of `H_b` and
\* of its own. A leader of set g > 1 then proposes `RollTo[g]` at its
\* frontier, as its first new command, unless it knows of one or recovered
\* one.
Win(b) ==
  /\ phase[b] = "p1"
  /\ \E S \in PromiseSets(b) :
       /\ (\A C \in Confs(b) : \E Q \in Maj(C) : Q \subseteq {m.acc : m \in S}) = TRUE
       /\ LET f == Frontier(S, from[b])
              g == Gen[b]
              seen == \E s \in from[b]..(f - 1) : Top(S, s).val = RollTo[g]
              cut == /\ RollBy = "new" /\ g > 1 /\ f < NS
                     /\ ~KnowsRoll(Owner[b], g) /\ ~seen
          IN /\ next' = [next EXCEPT ![b] = IF cut THEN f + 1 ELSE f]
             /\ fence' = [fence EXCEPT ![b] = IF cut THEN f + 1 ELSE f]
             /\ SendAll({Refill(S, b, s) : s \in from[b]..(f - 1)}
                   \cup (IF cut THEN {[type |-> "2a", bal |-> b, slot |-> f, val |-> RollTo[Gen[b]]]}
                         ELSE {}))
  /\ phase' = [phase EXCEPT ![b] = "p2"]
  /\ UNCHANGED <<wiped, prom, vote, floor, learned, from, hist, wm>>

\* A leader proposes a command at its next slot. With the control
\* `RollBy = "old"`, a leader of set g - 1 proposes `RollTo[g]` too, and
\* nothing stops it from proposing above it.
Allocate(b, c) ==
  /\ phase[b] = "p2"
  /\ next[b] < NS
  /\ c \in Rolls => RollBy = "old" /\ Gen[b] < NG /\ c = RollTo[Gen[b] + 1]
  /\ next' = [next EXCEPT ![b] = @ + 1]
  /\ Send([type |-> "2a", bal |-> b, slot |-> next[b], val |-> c])
  /\ UNCHANGED <<wiped, prom, vote, floor, learned, phase, from, fence, hist, wm>>

Accept(a, b, s) ==
  /\ Up(a)
  /\ a \in Conf(b)
  /\ prom[a] <= b
  /\ s >= floor[a]
  /\ \E m \in msgs :
       /\ m.type = "2a" /\ m.bal = b /\ m.slot = s
       /\ vote[a][s] # [bal |-> b, val |-> m.val]
       /\ prom' = [prom EXCEPT ![a] = b]
       /\ vote' = [vote EXCEPT ![a][s] = [bal |-> b, val |-> m.val]]
       /\ Send([type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> m.val])
  /\ UNCHANGED <<wiped, floor, learned, phase, from, next, fence, hist, wm>>

-----------------------------------------------------------------------------
LearnRecord(r, c, v) == IF r.val = v /\ r.bal >= c THEN r ELSE [bal |-> c, val |-> v]

Decide(b, s) ==
  LET o == Owner[b]
  IN /\ Up(o)
     /\ ~Holds(o, s)
     /\ \E v \in Values :
          /\ ChosenAt(b, s, v)
          /\ learned' = [learned EXCEPT ![o][s] = v]
          /\ vote' = [vote EXCEPT ![o][s] = LearnRecord(@, b, v)]
          /\ prom' = [prom EXCEPT ![o] = IF @ < b THEN b ELSE @]
     /\ UNCHANGED <<wiped, floor, phase, from, next, fence, hist, wm, msgs>>

\* Node n learns from peer p the slots that p learned (a `Commit`, or a
\* catch-up). This is how the machines of an old set get the slots that
\* were chosen in the new round below the cut.
CatchUp(n, p) ==
  LET new == {s \in Slots : ~Holds(n, s) /\ learned[p][s] # None}
      top == Max({prom[n]} \cup {vote[p][s].bal : s \in new})
  IN /\ Up(n)
     /\ new # {}
     /\ FirstUnchosen(n) >= floor[p]
     /\ learned' = [learned EXCEPT ![n] = [s \in Slots |->
                      IF s \in new THEN learned[p][s] ELSE @[s]]]
     /\ vote' = [vote EXCEPT ![n] = [s \in Slots |->
                   IF s \in new THEN LearnRecord(@[s], vote[p][s].bal, learned[p][s]) ELSE @[s]]]
     /\ prom' = [prom EXCEPT ![n] = top]
     /\ UNCHANGED <<wiped, floor, phase, from, next, fence, hist, wm, msgs>>

DropVotes(a, f) == [s \in Slots |-> IF s < f THEN NoVote ELSE vote[a][s]]
DropLearned(a, f) == [s \in Slots |-> IF s < f THEN None ELSE learned[a][s]]

\* The slot of the first `RollTo[g]` in what peer p learned, when p holds
\* the whole prefix up to it; NS when p knows none.
RollOf(p, g) ==
  LET rs == {r \in Slots : learned[p][r] = RollTo[g] /\ \A t \in 0..r : Holds(p, t)}
  IN IF rs = {} THEN NS ELSE CHOOSE r \in rs : \A q \in rs : r <= q

\* Set k keeps its segment: a majority of its members (`F + 1` machines)
\* holds each slot up to r. A slot below the floor of a member of set k is a
\* slot of an older segment, which an older set keeps.
Held(k, r) ==
  \E H \in Maj(Sets[k]) : \A a \in H : \A t \in 0..r : Holds(a, t)

\* A member j of set g > 1 joins at the boundary that peer p (a machine that
\* learned `RollTo[g]`) gives it: its floor goes one past the cut, and it
\* drops what it voted below. It never receives the older slots.
Join(j, p) ==
  LET g == SetOf(j)
      r == RollOf(p, g)
  IN /\ Up(j)
     /\ g > 1
     /\ r < NS
     /\ floor[j] < r + 1
     /\ (JoinRule = "held" => Held(g - 1, r)) = TRUE
     /\ floor' = [floor EXCEPT ![j] = r + 1]
     /\ vote' = [vote EXCEPT ![j] = DropVotes(j, r + 1)]
     /\ learned' = [learned EXCEPT ![j] = DropLearned(j, r + 1)]
     /\ UNCHANGED <<wiped, prom, phase, from, next, fence, hist, wm, msgs>>

Covers(a, b) == \A s \in Slots : s < fence[b] => Holds(a, s)

Gc(b) ==
  /\ phase[b] = "p2"
  /\ wm < b
  /\ (GcRule = "fence" => \E Q \in Maj(Conf(b)) : \A a \in Q : Covers(a, b)) = TRUE
  /\ wm' = b
  /\ UNCHANGED <<wiped, prom, vote, floor, learned, phase, from, next, fence, hist, msgs>>

\* Machine a loses its disk. It never takes a step again.
Wipe(a) ==
  /\ Up(a)
  /\ Cardinality(wiped) < Wipes
  /\ wiped' = wiped \cup {a}
  /\ prom' = [prom EXCEPT ![a] = 0]
  /\ vote' = [vote EXCEPT ![a] = [s \in Slots |-> NoVote]]
  /\ floor' = [floor EXCEPT ![a] = 0]
  /\ learned' = [learned EXCEPT ![a] = [s \in Slots |-> None]]
  /\ UNCHANGED <<phase, from, next, fence, hist, wm, msgs>>

Next ==
  \/ \E a \in Acceptors : Wipe(a)
  \/ \E b \in Ballots : Prepare(b) \/ AskAgain(b) \/ Win(b) \/ Gc(b)
  \/ \E b \in Ballots, c \in Commands \cup Rolls : Allocate(b, c)
  \/ \E a \in Acceptors, b \in Ballots : Promise(a, b)
  \/ \E a \in Acceptors, b \in Ballots, s \in Slots : Accept(a, b, s)
  \/ \E b \in Ballots, s \in Slots : Decide(b, s)
  \/ \E n, p \in Acceptors : CatchUp(n, p) \/ Join(n, p)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety *)

Agreement == \A s \in Slots, v, w \in Values : Chosen(s, v) /\ Chosen(s, w) => v = w
LearnedChosen == \A n \in Acceptors, s \in Slots : learned[n][s] # None => Chosen(s, learned[n][s])
FloorChosen == \A a \in Acceptors, s \in Slots : s < floor[a] => IsChosen(s)

\* The end of the segment of set g - 1: the slot of the first chosen
\* `RollTo[g]`, NS when none.
End(g) ==
  LET rs == {r \in Slots : Chosen(r, RollTo[g])}
  IN IF rs = {} THEN NS ELSE CHOOSE r \in rs : \A q \in rs : r <= q

\* The floor of a member of set g is one past the end of the segment of set
\* g - 1: a new member drops nothing of its own segment.
FloorAtEnd ==
  \A a \in Acceptors :
    floor[a] > 0 => End(SetOf(a)) < NS /\ floor[a] = End(SetOf(a)) + 1

\* Kept: a slot that some machine dropped is still on a majority of one set,
\* where a wiped member counts in the majority, and on one machine that is
\* up at least. This is the durability that a copy gave before. It needs
\* `Wipes <= F`.
Kept ==
  \A s \in Slots :
    (\E a \in Acceptors : s < floor[a]) =>
       \E k \in Gens :
         LET up == {a \in Sets[k] : learned[a][s] # None}
         IN /\ up # {}
            /\ 2 * Cardinality(up \cup (wiped \cap Sets[k])) > Cardinality(Sets[k])

\* No slot above the cut for set g was chosen by an older set: everything
\* after the cut is on the new sets, with no copy.
NoStray ==
  \A g \in 2..NG, s \in Slots, b \in Ballots, v \in Values :
    (End(g) < NS /\ s > End(g) /\ Gen[b] < g) => ~ChosenAt(b, s, v)

\* The sets that the next candidate must cover: those of the registered
\* ballots at or above the watermark.
Live == {Conf(c) : c \in {d \in Ballots : d >= wm /\ phase[d] # "idle"}}

\* Recoverable: for each chosen slot, one set that the next candidate must
\* cover has, in each of its quorums that is up, a member that holds a
\* record there or whose floor is above the slot.
Recoverable ==
  \A s \in Slots :
    IsChosen(s) =>
      \E C \in Live : \A Q \in Maj(C) :
        (\A a \in Q : Up(a)) => \E a \in Q : vote[a][s].bal > 0 \/ floor[a] > s

\* A wiped machine never takes a step again: its store does not change.
WipedStill ==
  [][\A a \in wiped :
       <<vote'[a], learned'[a], prom'[a], floor'[a]>> = <<vote[a], learned[a], prom[a], floor[a]>>]_vars

-----------------------------------------------------------------------------
(* Reach checks: each must be violated, to show that the case happens. *)

\* The matchmakers forgot every set older than set g.
Forgot(g) == \E b \in Ballots : Gen[b] >= g /\ wm >= b

\* A slot above the cut for set g is chosen by set g, and no member of set g
\* ever voted a slot below the cut.
Clean(g) ==
  /\ End(g) < NS
  /\ \E s \in Slots, b \in Ballots, v \in Values :
       s > End(g) /\ Gen[b] = g /\ ChosenAt(b, s, v)
  /\ \A m \in msgs : (m.type = "2b" /\ m.acc \in Sets[g]) => m.slot >= End(g)
  /\ \E j \in Sets[g] : floor[j] = End(g) + 1

\* The first set is forgotten and the move to the second set is done with no
\* copy at all.
NoCleanMove == ~(Forgot(2) /\ End(2) > 0 /\ Clean(2))

\* Two moves in a row: the cut for set 3 is above the cut for set 2, and a
\* member of each new set joined.
NoSecondMove ==
  ~(/\ NG >= 3 /\ Forgot(3) /\ End(2) < End(3) /\ Clean(3)
    /\ \E j \in Sets[2] : floor[j] = End(2) + 1)

\* A slot below the cut was chosen in the new round (a recovery), and the
\* first set learned it all the same.
NoRecoveredBelow ==
  ~(End(2) < NS /\ \E s \in Slots, v \in Values :
       /\ s < End(2)
       /\ \E b \in Ballots : Gen[b] = 2 /\ ChosenAt(b, s, v)
       /\ ~\E b \in Ballots : Gen[b] = 1 /\ ChosenAt(b, s, v)
       /\ Held(1, End(2)) /\ \E j \in Sets[2] : floor[j] > 0)

\* A member of the first set that kept the segment loses its disk after a
\* new member dropped it.
NoWipedHolder ==
  ~(wiped \cap Sets[1] # {} /\ Forgot(2) /\ \E j \in Sets[2] : floor[j] > 0)
=============================================================================
