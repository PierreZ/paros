---------------------------- MODULE SegmentMove ----------------------------
(***************************************************************************)
(* The move of a journal to a new set of machines with no copy of the old  *)
(* segment.                                                                *)
(*                                                                         *)
(* The question: can the next segment go to a new set of machines when no  *)
(* member of that set ever receives a slot of the old segment?             *)
(*                                                                         *)
(* The shape:                                                              *)
(*   - The sets of machines are `Sets[1]`, `Sets[2]`, ... A ballot b uses  *)
(*     the set `Sets[Gen[b]]`: a move to the next set is a                 *)
(*     reconfiguration, and a reconfiguration is a round change            *)
(*     (Matchmaker Paxos).                                                 *)
(*   - Two sets can share a machine. The sets of a machine are sets in a   *)
(*     row, and its first set is the one that it joins: a machine that     *)
(*     stays for the next set keeps its segment and takes no floor, so it  *)
(*     holds the old segment and votes in the new set.                     *)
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
(*     each slot below its new floor (`Held`): `F + 1` machines keep what  *)
(*     the new member drops. It can join before the cut, at the prefix     *)
(*     that set g - 1 keeps.                                               *)
(*   - A candidate of a new set campaigns from at or above that prefix. So *)
(*     the new set receives only the slots in flight at the move, as       *)
(*     votes that it drops when it joins past the cut.                     *)
(*   - The GC rule is the one of `node/gc.rs`: the leader forgets the      *)
(*     older sets once a Phase-2 quorum of its set holds every slot below  *)
(*     its fence, where a slot below a floor counts as held.               *)
(*                                                                         *)
(* The messages, the matchmaking, Phase 1, Phase 2, the learning, the      *)
(* catch-up and the wipe are the ones of `truncation-reconfig/`. This      *)
(* model has no `Truncate`, no `TrimTo` and no CTRL, a wiped machine never *)
(* comes back, and a wiped leader can still send (`Win`, `Allocate`, `Gc`  *)
(* have no `Up` guard: that only adds behaviours).                         *)
(*                                                                         *)
(* Constants (each rule has a control):                                    *)
(*   RollBy   "new": the rule. "old": a control, a leader of set g - 1     *)
(*            proposes `RollTo[g]` and pipelines above it.                 *)
(*   CutRule  "first": a leader of a new set that knows the whole log. It  *)
(*            cuts when it wins, and only when the cut is not in what it  *)
(*            knows or recovered. "any": a leader of a new set that can    *)
(*            know less than the log (a record that it cannot read, a     *)
(*            leader that a handoff named). It cuts or not when it wins,  *)
(*            whatever it knows, and it can cut again at any later slot,  *)
(*            above commands of its own round. Its GC fence is its        *)
(*            frontier at the win, below the cut, as in `node/gc.rs`.     *)
(*            Then `RollTo[g]` can be chosen at more than one slot, and   *)
(*            the first one ends the segment (`End`).                     *)
(*   JoinRule "held": the rule. "one": a control, a member of set g joins  *)
(*            on one holder of set g - 1.                                  *)
(*   CampaignRule "held": a candidate of a new set campaigns only from at  *)
(*            or above the longest prefix that an older set keeps. "any":  *)
(*            a control, it campaigns from any slot, and the new set then  *)
(*            receives the old segment through Phase 2.                    *)
(*   CatchRule "own": a member of a new set learns from a peer only a slot *)
(*            that a ballot of its set or of a later set proposed. "any":  *)
(*            a control, it learns each slot of the peer.                  *)
(*   GcRule   "fence": the rule of the code. "won": a control, the leader  *)
(*            forgets the older sets as soon as it wins.                   *)
(*   ShareRule "keep": the rule, a machine joins only for its first set.   *)
(*            "join": a control, a machine that stays for the next set     *)
(*            joins it as a new member and drops the old segment.          *)
(*   RetireRule "off": no machine retires and nothing is released.        *)
(*            "released": a machine of an old set shuts down and drops its *)
(*            store only once the GC forgot each of its sets and it heard  *)
(*            a release above each slot that it holds. "gc": a control,    *)
(*            it shuts down as soon as the GC forgot its sets. "cut": a    *)
(*            control, it shuts down once it heard a release above the cut *)
(*            that ends its segment, and it drops what it learned above.   *)
(*   HeldRule "released": a join and a campaign need no holder for a slot  *)
(*            below the release. "all": a control, they need a holder for  *)
(*            each slot, and no member joins after the old set retired.    *)
(*   Wipes    how many machines lose their disk. A wiped machine never     *)
(*            takes a step again.                                          *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Acceptors, Commands, Noop, NB, NS, NG, Owner, Sets, Gen, RollTo,
          RollBy, CutRule, JoinRule, CampaignRule, CatchRule, GcRule, ShareRule, RetireRule, HeldRule, Wipes

Ballots == 1..NB
Slots == 0..(NS - 1)
Gens == 1..NG
Rolls == {RollTo[g] : g \in 2..NG}
Values == Commands \cup Rolls \cup {Noop}
None == "none"

ASSUME RollBy \in {"new", "old"}
ASSUME CutRule \in {"first", "any"}
ASSUME JoinRule \in {"held", "one", "told", "told_one"}
\* An answer holds the cut for the first set of the machine that asks.
ASSUME JoinRule \in {"told", "told_one"} => ShareRule = "keep"
ASSUME CampaignRule \in {"held", "any"}
ASSUME CatchRule \in {"own", "any"}
ASSUME GcRule \in {"fence", "won"}
ASSUME ShareRule \in {"keep", "join"}
ASSUME RetireRule \in {"off", "released", "cut", "gc"}
ASSUME HeldRule \in {"released", "all"}
ASSUME Wipes \in Nat
ASSUME Sets \in [Gens -> SUBSET Acceptors]
\* The sets of a machine are sets in a row: a machine that left a set is in
\* no later set.
ASSUME \A g, h, k \in Gens : g < h /\ h < k => Sets[g] \cap Sets[k] \subseteq Sets[h]
ASSUME Acceptors = UNION {Sets[g] : g \in Gens}
ASSUME Gen \in [Ballots -> Gens] /\ \A b, c \in Ballots : b <= c => Gen[b] <= Gen[c]
ASSUME Owner \in [Ballots -> Acceptors]
ASSUME \A g, h \in 2..NG : g # h => RollTo[g] # RollTo[h]
ASSUME Rolls \cap (Commands \cup {Noop}) = {} /\ Noop \notin Commands

Vote == [bal : 0..NB, val : Values \cup {None}]
NoVote == [bal |-> 0, val |-> None]

\* The set of ballot b, and the first set that machine a is a member of:
\* the set that it joins. The members of set g that are new to it.
Conf(b) == Sets[Gen[b]]
FirstSet(a) == CHOOSE g \in Gens : a \in Sets[g] /\ \A h \in Gens : a \in Sets[h] => g <= h
New(g) == {a \in Sets[g] : FirstSet(a) = g}
\* The last set that machine a is a member of: it holds the segment of that
\* set to its end.
LastSet(a) == CHOOSE g \in Gens : a \in Sets[g] /\ \A h \in Gens : a \in Sets[h] => h <= g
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
          wiped,    \* the machines that lost their disk
          base,     \* a ghost: the prefix that the older set held when each ballot opened
          sealed,   \* the members of a new set that joined past the cut
          trunc,    \* the release: a `Truncate` released each slot below it
          heard,    \* the release that each machine heard
          retired,  \* the machines that shut down and dropped their store
          gone,     \* a ghost: the slots that a retired machine held and dropped
          sunk,     \* a ghost: the highest floor of a retired machine
          told      \* what each new member heard from each machine of an older set

vars == <<prom, vote, floor, learned, phase, from, next, fence, hist, wm, msgs, wiped, base, sealed,
          trunc, heard, retired, gone, sunk, told>>
\* The variables of the release and of the retirement, and the answers that
\* the new members heard.
rvars == <<trunc, heard, retired, gone, sunk, told>>

\* The answer of a machine of an older set to a new member of set g: the
\* prefix that it holds (`pre`), whether it has no floor or joined past its
\* own cut (`clean`), and the first slot where it learned the cut for set g
\* (`cut`, NS when it learned none). An answer is the store of the machine
\* when it answered: it can be late.
Answer == [pre : 0..NS, clean : BOOLEAN, cut : 0..NS]
NoAnswer == [pre |-> 0, clean |-> FALSE, cut |-> 0]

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
  /\ base \in [Ballots -> 0..NS]
  /\ sealed \subseteq Acceptors
  /\ trunc \in 0..NS
  /\ heard \in [Acceptors -> 0..NS]
  /\ retired \subseteq Acceptors
  /\ gone \subseteq Slots
  /\ sunk \in 0..NS
  /\ told \in [Acceptors -> [Acceptors -> Answer]]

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
  /\ base = [b \in Ballots |-> 0]
  /\ sealed = {}
  /\ trunc = 0
  /\ heard = [a \in Acceptors |-> 0]
  /\ retired = {}
  /\ gone = {}
  /\ sunk = 0
  /\ told = [j \in Acceptors |-> [a \in Acceptors |-> NoAnswer]]

\* A test that holds an `\E` is written `(test) = TRUE` in an action: TLC
\* then judges it, and does not take each witness as a choice of the step.
Send(m) == msgs' = msgs \cup {m}
SendAll(M) == msgs' = msgs \cup M
Max(S) == CHOOSE x \in S : \A y \in S : y <= x

\* Machine n is up. A wiped machine and a retired machine change their store
\* no more; a wiped leader can still send, which only adds behaviours.
Up(n) == n \notin wiped \cup retired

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
\* is a new member of set g that joined past the cut.
KnowsRoll(n, g) ==
  \/ n \in New(g) \cap sealed
  \/ \E s \in Slots : learned[n][s] = RollTo[g]

\* The first slot that needs a holder: a slot below the release needs none.
Kept0 == IF HeldRule = "released" THEN trunc ELSE 0

\* The machines of H hold each slot below t that needs a holder.
HoldBelow(H, t) == \A a \in H : \A u \in Kept0..(t - 1) : Holds(a, u)

\* Set k keeps the prefix below t: a majority of its members (`F + 1`
\* machines) holds each slot below t. A slot below the floor of a member of
\* set k is a slot of an older segment, which an older set keeps.
Held(k, t) == \E H \in Maj(Sets[k]) : HoldBelow(H, t)

\* The longest prefix that set k keeps.
HeldPrefix(k) == Max({t \in 0..NS : Held(k, t)})

-----------------------------------------------------------------------------
PromiseMsg(a, b, f) ==
  [type |-> "1b", acc |-> a, bal |-> b, from |-> f,
   rep |-> [s \in Slots |-> IF s >= f THEN vote[a][s] ELSE NoVote]]

\* The owner of ballot b opens its campaign from its first unchosen slot.
\* A candidate of a new set campaigns only from at or above the longest
\* prefix that an older set keeps: it catches up or joins first. So it proposes again
\* only the slots that were in flight, never the segment that the older set
\* keeps. `base` records that prefix.
Prepare(b) ==
  LET o == Owner[b]
      f == FirstUnchosen(o)
      h == Max({0} \cup {HeldPrefix(k) : k \in 1..(Gen[b] - 1)})
  IN /\ Up(o)
     /\ phase[b] = "idle"
     /\ (CampaignRule = "held" => f >= h) = TRUE
     /\ base' = [base EXCEPT ![b] = h]
     /\ \A c \in Ballots : c > b => phase[c] = "idle"
     /\ phase' = [phase EXCEPT ![b] = "p1"]
     /\ from' = [from EXCEPT ![b] = f]
     /\ hist' = [hist EXCEPT ![b] =
                   {Conf(c) : c \in {d \in Ballots : d < b /\ d >= wm /\ phase[d] # "idle"}}]
     /\ prom' = [prom EXCEPT ![o] = b]
     /\ SendAll({[type |-> "1a", bal |-> b, from |-> f], PromiseMsg(o, b, f)})
     /\ UNCHANGED <<wiped, sealed, vote, floor, learned, next, fence, wm, rvars>>

AskAgain(b) ==
  LET o == Owner[b]
      f == FirstUnchosen(o)
  IN /\ phase[b] = "p1"
     /\ prom[o] = b
     /\ from' = [from EXCEPT ![b] = f]
     /\ SendAll({[type |-> "1a", bal |-> b, from |-> f], PromiseMsg(o, b, f)})
     /\ UNCHANGED <<wiped, base, sealed, prom, vote, floor, learned, phase, next, fence, hist, wm, rvars>>

Promise(a, b) ==
  /\ Up(a)
  /\ prom[a] < b
  /\ a \in UNION Confs(b)
  /\ \E m \in msgs :
       /\ m.type = "1a" /\ m.bal = b
       /\ m.from >= floor[a]
       /\ prom' = [prom EXCEPT ![a] = b]
       /\ Send(PromiseMsg(a, b, m.from))
  /\ UNCHANGED <<wiped, base, sealed, vote, floor, learned, phase, from, next, fence, hist, wm, rvars>>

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
\* one. With `CutRule = "any"`, it cuts or not, whatever it knows, and its
\* fence stays below its cut.
Win(b) ==
  /\ phase[b] = "p1"
  /\ \E S \in PromiseSets(b) :
       /\ (\A C \in Confs(b) : \E Q \in Maj(C) : Q \subseteq {m.acc : m \in S}) = TRUE
       /\ LET f == Frontier(S, from[b])
              g == Gen[b]
              seen == \E s \in from[b]..(f - 1) : Top(S, s).val = RollTo[g]
              may == RollBy = "new" /\ g > 1 /\ f < NS
              cuts == IF CutRule = "first"
                      THEN {may /\ ~KnowsRoll(Owner[b], g) /\ ~seen}
                      ELSE {FALSE} \cup {may}
          IN \E cut \in cuts :
             /\ next' = [next EXCEPT ![b] = IF cut THEN f + 1 ELSE f]
             /\ fence' = [fence EXCEPT ![b] = IF cut /\ CutRule = "first" THEN f + 1 ELSE f]
             /\ SendAll({Refill(S, b, s) : s \in from[b]..(f - 1)}
                   \cup (IF cut THEN {[type |-> "2a", bal |-> b, slot |-> f, val |-> RollTo[Gen[b]]]}
                         ELSE {}))
  /\ phase' = [phase EXCEPT ![b] = "p2"]
  /\ UNCHANGED <<wiped, base, sealed, prom, vote, floor, learned, from, hist, wm, rvars>>

\* A leader proposes a command at its next slot. With the control
\* `RollBy = "old"`, a leader of set g - 1 proposes `RollTo[g]` too, and
\* nothing stops it from proposing above it. With `CutRule = "any"`, a leader
\* of set g proposes `RollTo[g]` at any slot, also a second time.
Allocate(b, c) ==
  /\ phase[b] = "p2"
  /\ next[b] < NS
  /\ c \in Rolls =>
       \/ RollBy = "old" /\ Gen[b] < NG /\ c = RollTo[Gen[b] + 1]
       \/ CutRule = "any" /\ RollBy = "new" /\ Gen[b] > 1 /\ c = RollTo[Gen[b]]
  /\ next' = [next EXCEPT ![b] = @ + 1]
  /\ Send([type |-> "2a", bal |-> b, slot |-> next[b], val |-> c])
  /\ UNCHANGED <<wiped, base, sealed, prom, vote, floor, learned, phase, from, fence, hist, wm, rvars>>

Accept(a, b, s) ==
  /\ Up(a)
  /\ a \in Conf(b)
  /\ prom[a] <= b
  /\ s >= floor[a]
  /\ \E m \in msgs :
       /\ m.type = "2a" /\ m.bal = b /\ m.slot = s
       /\ prom' = [prom EXCEPT ![a] = b]
       /\ vote' = [vote EXCEPT ![a][s] = [bal |-> b, val |-> m.val]]
       /\ Send([type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> m.val])
  /\ UNCHANGED <<wiped, base, sealed, floor, learned, phase, from, next, fence, hist, wm, rvars>>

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
     /\ UNCHANGED <<wiped, base, sealed, floor, phase, from, next, fence, hist, wm, msgs, rvars>>

\* Node n learns from peer p the slots that p learned (a `Commit`, or a
\* catch-up). This is how the machines of an old set get the slots that
\* were chosen in the new round below the cut. A member of a new set takes
\* only a slot whose record is of a ballot of its set or of a later set: a
\* slot that a new round proposed. It takes no slot that only the rounds of
\* an older set proposed. With the control `CatchRule = "any"` it takes each
\* slot, and the old segment is copied by the catch-up. The model does not
\* stop a machine of an old set from learning a slot above its cut.
CatchUp(n, p) ==
  LET new == {s \in Slots : /\ ~Holds(n, s) /\ learned[p][s] # None
                             /\ (CatchRule = "own" => Gen[vote[p][s].bal] >= FirstSet(n))}
      top == Max({prom[n]} \cup {vote[p][s].bal : s \in new})
  IN /\ Up(n)
     /\ learned' = [learned EXCEPT ![n] = [s \in Slots |->
                      IF s \in new THEN learned[p][s] ELSE @[s]]]
     /\ vote' = [vote EXCEPT ![n] = [s \in Slots |->
                   IF s \in new THEN LearnRecord(@[s], vote[p][s].bal, learned[p][s]) ELSE @[s]]]
     /\ prom' = [prom EXCEPT ![n] = top]
     /\ UNCHANGED <<wiped, base, sealed, floor, phase, from, next, fence, hist, wm, msgs, rvars>>

DropVotes(a, f) == [s \in Slots |-> IF s < f THEN NoVote ELSE vote[a][s]]
DropLearned(a, f) == [s \in Slots |-> IF s < f THEN None ELSE learned[a][s]]

\* The first slot at or above the release where machine a learned the cut
\* for set g, NS when there is none.
CutSeen(a, g) ==
  LET rs == {u \in Slots : u >= Kept0 /\ learned[a][u] = RollTo[g]}
  IN IF rs = {} THEN NS ELSE CHOOSE r \in rs : \A q \in rs : r <= q

\* The store of machine a as an answer to a new member of set g.
AnswerOf(a, g) ==
  [pre |-> Max({t \in 0..NS : HoldBelow({a}, t)}),
   clean |-> floor[a] = 0 \/ a \in sealed,
   cut |-> CutSeen(a, g)]

\* A machine a of an older set answers the new member j: j keeps the last
\* answer of each machine. The answer can be late when j joins: a can lose
\* its disk, join for its own first set or retire after it answered. A
\* machine with no store answers that it holds each slot below the release
\* and no other slot: those slots need no holder. A machine that lost its
\* disk or retired answers too, with that same answer of an empty store:
\* it adds behaviours only.
Tell(a, j) ==
  /\ told' = [told EXCEPT ![j][a] = AnswerOf(a, FirstSet(j))]
  /\ UNCHANGED <<prom, vote, floor, learned, phase, from, next, fence, hist, wm, msgs, wiped,
                 base, sealed, trunc, heard, retired, gone, sunk>>

\* What the join reads from the machine a of H for set g: the
\* store of a in this step, or with a told rule (`TellRule`) the last answer of
\* a that j keeps.
TellRule == JoinRule \in {"told", "told_one"}
Seen(j, a, g) == IF TellRule THEN told[j][a] ELSE AnswerOf(a, g)

\* A member j of set g joins at slot t (the first set has no older set, so
\* its members never join): its floor goes to t, and it drops
\* what it voted below. It never receives the slots below t. The machines
\* of H, a majority of one older set (`F + 1` machines), hold each slot below t,
\* and none of them shows the cut `RollTo[g]` below t - 1: the floor goes one
\* past the cut at most, so j drops nothing of its own segment. When H shows
\* the cut at t - 1, j knows that its segment starts at t. A machine of H
\* that has a floor joined past its own cut: a machine that joined before
\* its cut holds no record below its floor, and it could hide the cut for
\* set g there. With the control
\* `JoinRule = "one"`, H is one machine of an older set. A machine joins
\* for its first set only: for a later set it is a holder of the segment
\* before, and a floor would drop that segment. With the control
\* `ShareRule = "join"`, it joins for each of its sets. A slot below the
\* release needs no holder, and no holder may be left to show a cut there:
\* the join carries the journal state at its floor, as the trim-point jump
\* does, and that state says whether the cut for set g is below the release.
\* When it is, the segment of set g starts below the release, and the floor
\* goes to the release at most.
\* With `JoinRule = "told"` the join reads the answers that j keeps, and
\* with the control `JoinRule = "told_one"` one answer is enough.
Join(j, t) ==
  /\ Up(j)
  /\ floor[j] < t
  /\ \E g \in (IF ShareRule = "keep" THEN {FirstSet(j)} ELSE {h \in Gens : j \in Sets[h]}) :
     /\ \E k \in 1..(g - 1) :
        \E H \in (IF JoinRule \in {"one", "told_one"} THEN {{p} : p \in Sets[k]} ELSE Maj(Sets[k])) :
          /\ \A a \in H : Seen(j, a, g).pre >= t
          /\ \A a \in H : Seen(j, a, g).clean
          /\ \A a \in H : Seen(j, a, g).cut >= t - 1
          /\ (\A u \in 0..(Kept0 - 1) : Chosen(u, RollTo[g]) => t <= Kept0) = TRUE
          /\ sealed' = IF \/ \E a \in H : Seen(j, a, g).cut = t - 1
                           \/ \E u \in 0..(Kept0 - 1) : u < t /\ Chosen(u, RollTo[g])
                        THEN sealed \cup {j} ELSE sealed
  /\ floor' = [floor EXCEPT ![j] = t]
  /\ vote' = [vote EXCEPT ![j] = DropVotes(j, t)]
  /\ learned' = [learned EXCEPT ![j] = DropLearned(j, t)]
  /\ UNCHANGED <<wiped, base, prom, phase, from, next, fence, hist, wm, msgs, rvars>>

Covers(a, b) == \A s \in Slots : s < fence[b] => Holds(a, s)

Gc(b) ==
  /\ phase[b] = "p2"
  /\ (GcRule = "fence" => \E Q \in Maj(Conf(b)) : \A a \in Q : Covers(a, b)) = TRUE
  /\ wm' = IF wm < b THEN b ELSE wm
  /\ UNCHANGED <<wiped, base, sealed, prom, vote, floor, learned, phase, from, next, fence, hist, msgs, rvars>>

\* A `Truncate` releases each slot below t. The model has no `Truncate`
\* command: the release is a prefix of chosen slots that only grows.
Release(t) ==
  /\ trunc < t
  /\ (\A s \in 0..(t - 1) : IsChosen(s)) = TRUE
  /\ trunc' = t
  /\ UNCHANGED <<prom, vote, floor, learned, phase, from, next, fence, hist, wm, msgs, wiped,
                 base, sealed, heard, retired, gone, sunk, told>>

\* Machine a hears the release, from a beat or from a peer. What it heard
\* can be late, and it is never above the release.
Hear(a) ==
  /\ heard' = [heard EXCEPT ![a] = trunc]
  /\ UNCHANGED <<prom, vote, floor, learned, phase, from, next, fence, hist, wm, msgs, wiped,
                 base, sealed, trunc, retired, gone, sunk, told>>

\* Machine a, whose last set is g, shuts down and drops its store. A set
\* has two lives. As voters, its members answer Phase 1 until the GC forgets
\* the set: the matchmakers forgot each set up to g. As holders, they keep
\* what they learned until a `Truncate` releases it: a heard a release above
\* each slot that it holds. The cut of its segment is not the bound: a
\* machine of an old set can learn a slot above its cut, a join can count
\* it as a holder of that slot, and so it keeps that slot too. With the
\* control `RetireRule = "gc"`, the first life is enough. With the control
\* `RetireRule = "cut"`, a release above its cut is enough. A machine of the
\* last set never retires: no ballot is of a later set.
Retire(a) ==
  LET g == LastSet(a)
  IN /\ \E b \in Ballots : Gen[b] > g /\ wm >= b
     /\ (CASE RetireRule = "released" ->
                 \A s \in Slots : learned[a][s] # None => s < heard[a]
            [] RetireRule = "cut" ->
                 \E r \in Slots : learned[a][r] = RollTo[g + 1] /\ heard[a] > r
            [] OTHER -> TRUE) = TRUE
     /\ retired' = retired \cup {a}
     /\ gone' = gone \cup {s \in Slots : learned[a][s] # None}
     /\ sunk' = IF floor[a] > sunk THEN floor[a] ELSE sunk
     /\ prom' = [prom EXCEPT ![a] = 0]
     /\ vote' = [vote EXCEPT ![a] = [s \in Slots |-> NoVote]]
     /\ floor' = [floor EXCEPT ![a] = 0]
     /\ learned' = [learned EXCEPT ![a] = [s \in Slots |-> None]]
     /\ sealed' = sealed \ {a}
     /\ UNCHANGED <<wiped, base, phase, from, next, fence, hist, wm, msgs, trunc, heard, told>>

\* Machine a loses its disk. It never takes a step again, but `Tell` can
\* still read its empty store.
Wipe(a) ==
  /\ Cardinality(wiped) < Wipes
  /\ wiped' = wiped \cup {a}
  /\ prom' = [prom EXCEPT ![a] = 0]
  /\ vote' = [vote EXCEPT ![a] = [s \in Slots |-> NoVote]]
  /\ floor' = [floor EXCEPT ![a] = 0]
  /\ learned' = [learned EXCEPT ![a] = [s \in Slots |-> None]]
  /\ sealed' = sealed \ {a}
  /\ UNCHANGED <<base, phase, from, next, fence, hist, wm, msgs, rvars>>

\* With `RetireRule = "off"`, nothing is released and no machine retires.
Releases == IF RetireRule = "off" THEN {} ELSE 1..NS
Retirers == IF RetireRule = "off" THEN {} ELSE Acceptors
\* With a told rule, each machine asks the machines of the sets before its
\* first set.
Askers == IF TellRule THEN Acceptors ELSE {}
Older(j) == UNION {Sets[k] : k \in 1..(FirstSet(j) - 1)}

Next ==
  \/ \E a \in Acceptors : Wipe(a)
  \/ \E b \in Ballots : Prepare(b) \/ AskAgain(b) \/ Win(b) \/ Gc(b)
  \/ \E b \in Ballots, c \in Commands \cup Rolls : Allocate(b, c)
  \/ \E a \in Acceptors, b \in Ballots : Promise(a, b)
  \/ \E a \in Acceptors, b \in Ballots, s \in Slots : Accept(a, b, s)
  \/ \E b \in Ballots, s \in Slots : Decide(b, s)
  \/ \E n, p \in Acceptors : CatchUp(n, p)
  \/ \E j \in Acceptors, t \in 1..NS : Join(j, t)
  \/ \E j \in Askers : \E a \in Older(j) : Tell(a, j)
  \/ \E t \in Releases : Release(t)
  \/ \E a \in Retirers : Hear(a) \/ Retire(a)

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

\* Only a member of a new set has a floor, and that floor is one past the
\* cut at most, or at the release: a new member drops nothing of its own
\* segment that a `Truncate` did not release.
FloorInOld ==
  \A a \in Acceptors :
    floor[a] > 0 =>
      /\ FirstSet(a) > 1
      /\ End(FirstSet(a)) < NS => floor[a] <= End(FirstSet(a)) + 1 \/ floor[a] <= trunc

\* A floor releases the records below it.
Released == \A a \in Acceptors, s \in Slots :
    s < floor[a] => vote[a][s] = NoVote /\ learned[a][s] = None

\* Phase 2 addresses the set of its ballot alone.
VoteAddressed == \A m \in msgs : m.type = "2b" => m.acc \in Conf(m.bal)

\* No fill of a chosen slot: a leader never proposes a `Noop` at a slot
\* where a lower ballot chose another value.
NoFillChosen ==
  \A m \in msgs :
    (m.type = "2a" /\ m.val = Noop) =>
      ~\E b \in 1..(m.bal - 1), v \in Commands \cup Rolls : ChosenAt(b, m.slot, v)

\* A record is of the chosen value: an accepted record at a chosen slot
\* holds that value, or its ballot is below every ballot that chose it.
RecordChosen ==
  \A a \in Acceptors, s \in Slots, v \in Values :
    (vote[a][s].bal > 0 /\ Chosen(s, v) /\ vote[a][s].val # v) =>
      \A b \in Ballots : ChosenAt(b, s, v) => vote[a][s].bal < b

\* One cut for each new set: `RollTo[g]` is chosen at one slot at most.
OneCut ==
  \A g \in 2..NG, s, t \in Slots :
    Chosen(s, RollTo[g]) /\ Chosen(t, RollTo[g]) => s = t

\* A ballot of a new set proposes no slot below the longest prefix that an
\* older set kept when the ballot opened. It is the campaign rule as a
\* state. A slot at or above that prefix is in flight. The prefix is the
\* longest one that a majority of one older set holds in full, by a learned
\* value or by a floor: a slot above a gap is in flight too, also when
\* `F + 1` machines learned it.
OnlyFlight ==
  \A m \in msgs : (m.type = "2a" /\ Gen[m.bal] > 1) => m.slot >= base[m.bal]

\* The store of a member of a new set holds only the slots that a ballot of
\* its set or of a later set proposed. It judges the catch-up: no catch-up
\* copies the segment of an older set to it. Phase 2 keeps it with no
\* rule: a vote is for a ballot of the set of the voter. `OnlyFlight` then
\* bounds the slots that such a ballot proposes. A
\* learned value always has a record with a ballot (`Decide` and `CatchUp`
\* write one), so the filter of `CatchUp` reads a ballot above 0.
StoreInFlight ==
  \A n \in Acceptors, s \in Slots :
    (FirstSet(n) > 1 /\ (learned[n][s] # None \/ vote[n][s].bal > 0)) =>
      \E m \in msgs : m.type = "2a" /\ m.slot = s /\ Gen[m.bal] >= FirstSet(n)

\* A slot that some machine dropped and that no `Truncate` released: it is
\* below a floor, also the floor that a retired machine had, or a retired
\* machine held it.
Dropped(s) == s >= trunc /\ (s \in gone \/ s < sunk \/ \E a \in Acceptors : s < floor[a])

\* Durable: a slot that some machine dropped, and that is not released, is
\* learned by a machine that is up. It needs `Wipes <= F`.
Durable ==
  \A s \in Slots :
    Dropped(s) =>
       \E a \in Acceptors : Up(a) /\ learned[a][s] # None

\* Kept: a slot that some machine dropped is on a majority of one set, where
\* a wiped member counts in the majority. This is the join rule as a state:
\* `Durable` is the result that it gives.
Kept ==
  \A s \in Slots :
    Dropped(s) =>
       \E k \in Gens :
         LET up == {a \in Sets[k] : learned[a][s] # None}
         IN 2 * Cardinality(up \cup (wiped \cap Sets[k])) > Cardinality(Sets[k])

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

\* A machine retires only once it heard a release above each slot that it
\* holds: it drops no slot that a `Truncate` did not release. It is the
\* retire rule as a state.
RetiredReleased == \A s \in gone : s < trunc

\* Available: no machine that Phase 1 can need has retired. Each set that
\* the next candidate must cover has a majority of machines that did not
\* retire. It is the first life of a set as a state: without the GC guard
\* of `Retire`, a machine of a set in force shuts down.
Available ==
  \A C \in Live : \E Q \in Maj(C) : Q \cap retired = {}

\* A wiped machine and a retired machine never take a step again: their
\* store does not change.
WipedStill ==
  [][\A a \in wiped \cup retired :
       <<vote'[a], learned'[a], prom'[a], floor'[a]>> = <<vote[a], learned[a], prom[a], floor[a]>>]_vars

\* JoinLive: each join is one that the stores allow in the step of the
\* join. A majority of one set older than the first set of j holds each
\* slot below the new floor.
\* With `JoinRule = "told"` it is not a claim: a join can count an answer
\* of a machine that lost its disk since (the reach check `reach_late`).
JoinLive ==
  [][\A j \in Acceptors :
       floor'[j] > floor[j] => \E k \in 1..(FirstSet(j) - 1) : Held(k, floor'[j])]_vars

\* The majorities of an older set whose answers let j join at t. For
\* `JoinRule = "told"` only: `"told_one"` counts one machine.
Counted(j, t) ==
  {H \in UNION {Maj(Sets[k]) : k \in 1..(FirstSet(j) - 1)} :
     \A a \in H : /\ told[j][a].pre >= t
                   /\ told[j][a].clean
                   /\ told[j][a].cut >= t - 1}

\* JoinClean: each join can count a majority whose machines still have no
\* floor or joined past their own cut. Not a claim with `JoinRule =
\* "told"`: a machine can answer with no floor and then join for its own
\* first set, before its cut (the reach check `reach_late_join`).
JoinClean ==
  [][\A j \in Acceptors :
       floor'[j] > floor[j] =>
         \E H \in Counted(j, floor'[j]) : \A a \in H : floor[a] = 0 \/ a \in sealed]_vars

\* JoinUp: each join can count a majority of machines that did not retire.
\* Not a claim with `JoinRule = "told"`: a join can count the answer of a
\* machine that retired (the reach check `reach_late_retire`). Such an
\* answer covers only slots below the release.
JoinUp ==
  [][\A j \in Acceptors :
       floor'[j] > floor[j] => \E H \in Counted(j, floor'[j]) : H \cap retired = {}]_vars

\* The floor guard of Phase 1: a machine promises no campaign that asks from
\* below its floor. It holds no record there, and its promise would report
\* the dropped slots as never voted.
PromiseFromFloor ==
  [][\A m \in msgs' \ msgs : m.type = "1b" => m.from >= floor[m.acc]]_vars

-----------------------------------------------------------------------------
(* Reach checks: each must be violated, to show that the case happens. *)

\* The matchmakers forgot every set older than set g.
Forgot(g) == \E b \in Ballots : Gen[b] >= g /\ wm >= b

\* A slot above the cut for set g is chosen by set g, and no new member of
\* set g ever voted a slot below the cut.
Clean(g) ==
  /\ End(g) < NS
  /\ \E s \in Slots, b \in Ballots, v \in Values :
       s > End(g) /\ Gen[b] = g /\ ChosenAt(b, s, v)
  /\ \A m \in msgs : (m.type = "2b" /\ m.acc \in New(g)) => m.slot >= End(g)
  /\ \A n \in New(g), s \in Slots : s < End(g) => learned[n][s] = None
  /\ \E j \in New(g) \cap sealed : floor[j] = End(g) + 1

\* The first set is forgotten and the move to the second set is done with no
\* copy at all.
NoCleanMove == ~(Forgot(2) /\ End(2) > 0 /\ Clean(2))

\* Two moves in a row: the cut for set 3 is above the cut for set 2, and a
\* member of each new set joined.
NoSecondMove ==
  ~(/\ NG >= 3 /\ Forgot(3) /\ End(2) < End(3) /\ Clean(3)
    /\ \E j \in Sets[2] \cap sealed : floor[j] = End(2) + 1)

\* A slot below the cut was chosen in the new round (a recovery), and the
\* first set learned it all the same.
NoRecoveredBelow ==
  ~(End(2) < NS /\ \E s \in Slots, v \in Values :
       /\ s < End(2)
       /\ \E b \in Ballots : Gen[b] = 2 /\ ChosenAt(b, s, v)
       /\ ~\E b \in Ballots : Gen[b] = 1 /\ ChosenAt(b, s, v)
       /\ Held(1, End(2) + 1) /\ \E j \in Sets[2] : floor[j] > 0)

\* A late cut (`CutRule = "any"`): a command that only the new set proposed
\* is chosen below the cut that ends the old segment, and a new member
\* joined one past that cut. The command is in the old segment, the first
\* set holds it as a learner, and the new member never needs it.
NoLateCut ==
  ~(End(2) < NS /\ \E s \in Slots, c \in Commands :
       /\ s < End(2) /\ Chosen(s, c)
       /\ ~\E m \in msgs : m.type = "2a" /\ m.slot = s /\ Gen[m.bal] = 1
       /\ \E j \in New(2) \cap sealed : floor[j] = End(2) + 1)

\* A member of the first set has lost its disk, a new member has a floor,
\* and the first set is forgotten. The check does not order the wipe and the
\* join.
NoWipedHolder ==
  ~(wiped \cap Sets[1] # {} /\ Forgot(2) /\ \E j \in Sets[2] : floor[j] > 0)

\* A member of the new set that starts empty takes the move over: it joins
\* at the prefix that the first set keeps, before the cut, then it wins and
\* its cut is chosen. No member of the new set voted a slot below that join.
NoTakeover ==
  ~\E b \in Ballots :
     /\ Gen[b] = 2 /\ Owner[b] \in Sets[2] /\ base[b] > 0 /\ from[b] = base[b]
     /\ floor[Owner[b]] >= base[b]
     /\ End(2) < NS /\ ChosenAt(b, End(2), RollTo[2])
     /\ \A m \in msgs : (m.type = "2b" /\ m.acc \in New(2)) => m.slot >= base[b]

\* A machine that stays leads the move: it is a member of both sets, its cut
\* is chosen, a slot above the cut is chosen, it holds the whole old segment
\* with no floor, and the new member joined past the cut with no slot of the
\* old segment.
NoSharedMove ==
  ~\E b \in Ballots :
     /\ Gen[b] = 2 /\ Owner[b] \in Sets[1] \cap Sets[2]
     /\ End(2) > 0 /\ ChosenAt(b, End(2), RollTo[2])
     /\ Clean(2) /\ Forgot(2)
     /\ floor[Owner[b]] = 0
     /\ \A s \in Slots : learned[Owner[b]][s] # None

\* A reach check as a step property: a new member joins when each machine
\* that is only in the first set has retired, and one of them dropped a slot
\* that it held. Nothing holds the old segment then, and the join needs no
\* holder below the release.
NoJoinAfterRetire ==
  [][~(/\ Sets[1] \ Sets[2] # {} /\ Sets[1] \ Sets[2] \subseteq retired
       /\ gone # {}
       /\ \E j \in Acceptors : floor'[j] > floor[j])]_vars

\* Two moves and the first set retired: each machine of the first set that
\* is in no later set has shut down, one of them dropped a slot that it held,
\* and the third set chose a slot.
NoRetiredChain ==
  ~(/\ NG >= 3 /\ \A a \in Sets[1] : LastSet(a) = 1 => a \in retired
    /\ \E a \in Sets[1] : LastSet(a) = 1
    /\ gone # {}
    /\ \E s \in Slots, b \in Ballots, v \in Values : Gen[b] = 3 /\ ChosenAt(b, s, v))
=============================================================================
