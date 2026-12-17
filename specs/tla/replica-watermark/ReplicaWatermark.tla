------------------------- MODULE ReplicaWatermark -------------------------
(***************************************************************************)
(* Acceptors that only vote (#1786 (C0e), Compartmentalized Paxos §3.1 and *)
(* §3.3): the replicas learn the chosen log, and the acceptors never learn *)
(* it. The model is `truncation/` with the roles split.                    *)
(*                                                                         *)
(*   - A `Commit` goes to the replicas only. An acceptor keeps votes, a    *)
(*     promise and a floor, and no learned value.                          *)
(*   - A replica reports its watermark (frankenpaxos's `ChosenWatermark`): *)
(*     every slot below it is chosen and held in its durable log.          *)
(*   - Phase 1 asks from a watermark that a replica reported, as           *)
(*     frankenpaxos's `Phase1a` carries it. The slots below it are chosen, *)
(*     so the gap fill never covers them.                                  *)
(*   - Compaction of an acceptor: the leader carries to the acceptors the *)
(*     lowest watermark of `Keep` replicas, and an acceptor drops its      *)
(*     votes below that point. With at most `Keep - 1` replica losses at   *)
(*     once, one of the `Keep` replicas still holds each slot below the    *)
(*     point. Its source is Matchmaker Paxos §3.5, Scenario 3 (a prefix    *)
(*     stored on f + 1 replicas, a Phase-2 quorum informed) and the        *)
(*     `persistedWatermark` of frankenpaxos's matchmakermultipaxos         *)
(*     acceptor. Compartmentalized Paxos itself never compacts. An         *)
(*     acceptor refuses a campaign below its floor (the floor guard of     *)
(*     `truncation/`), where frankenpaxos answers "already chosen".        *)
(*   - A replica compacts at a decided truncation, as a node does today    *)
(*     (`Replica::compaction_target`): the floor of the journal fold.      *)
(*   - A replica heals: below the leader's point it catches up from a    *)
(*     peer replica, or takes the `TrimmedTo` of one below its floor (the  *)
(*     journal state, no bytes); at or above that point it sends `Recover` *)
(*     and the leader runs a new round there. A `Commit` can be lost.      *)
(*   - CTRL on the acceptors and the vote watermark over the floor, as in  *)
(*     `truncation/`. The repair probe drops a blocked slot once `Keep`    *)
(*     replicas reported a watermark above it (`FloorPoint`).              *)
(*                                                                         *)
(* A message is never lost from `msgs`, so a message can arrive late, two  *)
(* times, or never.                                                        *)
(*                                                                         *)
(* Constants (each rule has a control):                                    *)
(*   Keep       how many replicas the acceptor floor waits for. The rule:  *)
(*              `Losses + 1`. A control sets it to `Losses`.               *)
(*   Losses     how many replicas a loss may hold at once: a replica that  *)
(*              a loss hit counts until it holds again every slot below   *)
(*              its last report. Losses may repeat once it healed.        *)
(*   LossKinds  the kinds of a replica loss: "wipe" (the replica comes     *)
(*              back empty), "damage" (a boot finds one record damaged).  *)
(*   From       "keep": Phase 1 asks from the watermark of `Keep`          *)
(*              replicas (`FloorPoint`). "top": a control, it asks from    *)
(*              the highest watermark of one replica; a wipe of that       *)
(*              replica leaves a slot below it that no step heals.        *)
(*              "zero": a control, it asks from slot 0, as a leader with   *)
(*              no log of its own would; the acceptor floors refuse it.    *)
(*   FloorFrom  "keep": an acceptor floor follows the watermark of `Keep`  *)
(*              replicas. "top": a control, the highest watermark of one   *)
(*              replica.                                                   *)
(*   TrimFrom   "replica": a replica jumps to the floor of a peer replica. *)
(*              "acceptor": a control, it jumps to the floor of an         *)
(*              acceptor, which is not a point of the journal fold.        *)
(*   Report     "after": a replica reports a watermark once its log is on  *)
(*              disk. "before": a control, it reports first, and a        *)
(*              restart (`Restarts` of them) loses what was not on disk.  *)
(*   CompactRule "fold": a replica floor is the floor of the journal fold. *)
(*              "slot": a control, one past the slot of the truncation.   *)
(*   FloorGuard, Watermark, Tally, Retry: as in `truncation/`.             *)
(*   Faults     how many faulty acceptor records a boot may find (in the   *)
(*              whole run), on the acceptors `RotNodes` only.              *)
(*   RecoverWait "probe": a `Recover` at a slot that the repair probe      *)
(*              holds opens no new round; the probe decides the slot       *)
(*              (`node/recover.rs`). "restart": a control, it opens Phase *)
(*              1 again, which drops the probe; a quorum that answered    *)
(*              before the straggler blocks the slot again.               *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Acceptors, Replicas, Commands, Cuts, CutAt, Noop, Lost,
          NB, NS, Q1, Q2, Keep, Losses, LossKinds, From, FloorFrom, TrimFrom, Report, Restarts, CompactRule,
          FloorGuard, Watermark, Tally, Retry, Faults, RotNodes, RecoverWait

Ballots == 1..NB
Slots == 0..(NS - 1)
Truncations == Cuts
Proposals == Commands \cup Truncations
Values == Proposals \cup {Noop}
None == "none"

ASSUME From \in {"keep", "top", "zero"}
ASSUME FloorFrom \in {"keep", "top"}
ASSUME Report \in {"after", "before"}
ASSUME CompactRule \in {"fold", "slot"}
ASSUME TrimFrom \in {"replica", "acceptor"}
ASSUME FloorGuard \in {"nack", "ignore"}
ASSUME Watermark \in {"floor", "votes"}
ASSUME Tally \in {"ctrl", "none"}
ASSUME Retry \in {"jump", "none"}
ASSUME RecoverWait \in {"probe", "restart"}
ASSUME Keep \in 1..Cardinality(Replicas)
ASSUME LossKinds \subseteq {"wipe", "damage"}
ASSUME RotNodes \subseteq Acceptors
ASSUME Noop \notin Proposals /\ Lost \notin Values
ASSUME Cuts # {} /\ Cuts \cap Commands = {}
ASSUME CutAt \in [Cuts -> Nat]
ASSUME Q2 \in [Slots -> SUBSET SUBSET Acceptors]
Vote == [bal : 0..NB, val : Values \cup {None, Lost}]
NoVote == [bal |-> 0, val |-> None]

VARIABLES prom,     \* acceptor: the promise (on disk before it answers)
          vote,     \* acceptor: the vote, per slot (on disk before it answers)
          floor,    \* acceptor: the first slot it holds (on disk with the drop)
          rlog,     \* replica: the value it learned, per slot (on disk)
          rfloor,   \* replica: the first slot of its log (on disk with the drop)
          phase,    \* ballot: "idle", "p1" or "p2"
          from,     \* ballot: the slot its campaign asks from
          next,     \* ballot: the allocator's next slot, once in Phase 2
          blocked,  \* ballot: the slots its repair probe still decides
          faults,   \* how many faulty acceptor records a boot found
          hit,      \* the replicas that a loss hit and that are not whole
          wm,       \* replica: the highest watermark it reported
          seen,     \* ghost: "jump", "heal" and "recover" once a reach happened
          restarts, \* how many replica restarts happened
          msgs      \* every message sent: the ghost of every vote

vars == <<prom, vote, floor, rlog, rfloor, phase, from, next, blocked, faults, hit, wm, seen, restarts, msgs>>

Msg ==
  [type : {"1a"}, bal : Ballots, from : 0..NS]
    \cup [type : {"1b"}, acc : Acceptors, bal : Ballots, from : 0..NS, rep : [Slots -> Vote]]
    \cup [type : {"2a"}, bal : Ballots, slot : Slots, val : Values]
    \cup [type : {"2b"}, acc : Acceptors, bal : Ballots, slot : Slots, val : Values]

TypeOK ==
  /\ prom \in [Acceptors -> 0..NB]
  /\ vote \in [Acceptors -> [Slots -> Vote]]
  /\ floor \in [Acceptors -> 0..NS]
  /\ rlog \in [Replicas -> [Slots -> Values \cup {None}]]
  /\ rfloor \in [Replicas -> 0..NS]
  /\ phase \in [Ballots -> {"idle", "p1", "p2"}]
  /\ from \in [Ballots -> 0..NS]
  /\ next \in [Ballots -> 0..NS]
  /\ blocked \in [Ballots -> SUBSET Slots]
  /\ faults \in Nat
  /\ hit \subseteq Replicas
  /\ wm \in [Replicas -> 0..NS]
  /\ seen \subseteq {"jump", "heal", "recover"}
  /\ restarts \in Nat
  /\ msgs \subseteq Msg

Init ==
  /\ prom = [a \in Acceptors |-> 0]
  /\ vote = [a \in Acceptors |-> [s \in Slots |-> NoVote]]
  /\ floor = [a \in Acceptors |-> 0]
  /\ rlog = [r \in Replicas |-> [s \in Slots |-> None]]
  /\ rfloor = [r \in Replicas |-> 0]
  /\ phase = [b \in Ballots |-> "idle"]
  /\ from = [b \in Ballots |-> 0]
  /\ next = [b \in Ballots |-> 0]
  /\ blocked = [b \in Ballots |-> {}]
  /\ faults = 0
  /\ hit = {}
  /\ wm = [r \in Replicas |-> 0]
  /\ seen = {}
  /\ restarts = 0
  /\ msgs = {}

Send(m) == msgs' = msgs \cup {m}
SendAll(M) == msgs' = msgs \cup M

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

\* The watermark of a replica log `l` with floor `fl`.
FirstGap(l, fl) ==
  IF \A s \in Slots : s < fl \/ l[s] # None THEN NS
  ELSE CHOOSE s \in Slots : ~(s < fl \/ l[s] # None) /\ \A t \in Slots : t < s => (t < fl \/ l[t] # None)

\* Replica r holds slot s: it learned the value, or the slot is below its
\* floor.
Holds(r, s) == s < rfloor[r] \/ rlog[r][s] # None

\* The watermark of replica r: its first slot that it does not hold.
FirstUnchosen(r) == FirstGap(rlog[r], rfloor[r])

\* Replica r reports its new watermark: the highest report of each replica
\* stays (a leader that heard an older report uses a lower point,
\* `FromPoints`). A replica that a loss hit is whole again once it holds
\* every slot below its own last report.
Reports(r) ==
  LET w == FirstGap(rlog'[r], rfloor'[r])
  IN /\ wm' = [wm EXCEPT ![r] = Max({@, w})]
     /\ hit' = IF w >= wm[r] THEN hit \ {r} ELSE hit

DropVotes(a, f) == [s \in Slots |-> IF s < f THEN NoVote ELSE vote[a][s]]
DropLog(r, f) == [s \in Slots |-> IF s < f THEN None ELSE rlog[r][s]]

Readable(v) == v.bal > 0 /\ v.val # Lost
Faulty(v) == v.bal > 0 /\ v.val = Lost

-----------------------------------------------------------------------------
(* The chosen log, from the `2b` messages: a compaction or a loss does not *)
(* unchoose a value.                                                        *)

ChosenAt(b, s, v) ==
  \E Q \in Q2[s] : \A a \in Q : [type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> v] \in msgs
Chosen(s, v) == \E b \in Ballots : ChosenAt(b, s, v)
IsChosen(s) == \E v \in Values : Chosen(s, v)
ChosenVal(s) == CHOOSE v \in Values : Chosen(s, v)

-----------------------------------------------------------------------------
(* The journal fold over the chosen log, as in `truncation/`. *)

Pos(s) == Cardinality({t \in 0..(s - 1) : ChosenVal(t) \in Commands})
CutTo(s) == Min({CutAt[ChosenVal(s)], Pos(s)})
FirstSeq(t) ==
  LET cuts == {CutTo(s) : s \in {u \in 0..t : ChosenVal(u) \in Truncations}}
  IN IF cuts = {} THEN 0 ELSE Max(cuts)
CompactTarget(t) ==
  IF CompactRule = "slot" THEN t + 1
  ELSE LET keep == {s \in 0..t : ChosenVal(s) \in Commands /\ Pos(s) >= FirstSeq(t)}
  IN IF keep = {} THEN t + 1 ELSE Min(keep)

-----------------------------------------------------------------------------
(* The watermarks *)

\* The acceptor floor point: the lowest of the highest watermarks of `Keep`
\* replicas, the highest such point over the sets of `Keep` replicas. A
\* leader carries it in its `Accept`s and beats; a lower point that a late
\* message carries is below it, and an acceptor takes any point up to it.
FloorPoint ==
  LET sets == {R \in SUBSET Replicas : Cardinality(R) = Keep}
  IN Max({Min({wm[r] : r \in R}) : R \in sets})

\* The point the acceptor floors follow: the watermark of `Keep` replicas,
\* or the highest watermark of one replica for the control
\* `FloorFrom = "top"`.
FloorTarget == IF FloorFrom = "keep" THEN FloorPoint ELSE Max({wm[r] : r \in Replicas})

\* The points a campaign asks from: the watermark of `Keep` replicas or a
\* lower one, which a leader that heard older reports holds (a new or a
\* restarted leader); or the controls (the highest watermark of one
\* replica; slot 0).
FromPoints ==
  CASE From = "keep" -> 0..FloorPoint
    [] From = "top" -> {Max({wm[r] : r \in Replicas})}
    [] From = "zero" -> {0}

\* The leader treats slot s as chosen and kept: it is below the watermark of
\* `Keep` replicas.
Known(s) == FloorPoint > s

-----------------------------------------------------------------------------
(* Phase 1 *)

PromiseMsg(a, b, f) ==
  [type |-> "1b", acc |-> a, bal |-> b, from |-> f,
   rep |-> [s \in Slots |-> IF s >= f THEN vote[a][s] ELSE NoVote]]

MayPromise(a, f) == FloorGuard = "ignore" \/ f >= floor[a]

\* Ballot b opens a campaign from a reported watermark.
Prepare(b) ==
  /\ phase[b] = "idle"
  /\ \E f \in FromPoints :
       /\ phase' = [phase EXCEPT ![b] = "p1"]
       /\ from' = [from EXCEPT ![b] = f]
       /\ Send([type |-> "1a", bal |-> b, from |-> f])
  /\ UNCHANGED <<prom, vote, floor, rlog, rfloor, next, blocked, faults, hit, wm, seen, restarts>>

\* An acceptor floor is above the point of the campaign, so that acceptor
\* refuses it: the leader asks again from a higher point (`on_nack`, then
\* the next campaign). The model lets it ask again once such a floor
\* exists, whether or not the refusal arrived.
AskAgain(b) ==
  /\ Retry = "jump"
  /\ phase[b] = "p1"
  /\ \E a \in Acceptors : floor[a] > from[b]
  /\ \E f \in FromPoints :
       /\ f > from[b]
       /\ from' = [from EXCEPT ![b] = f]
       /\ Send([type |-> "1a", bal |-> b, from |-> f])
  /\ UNCHANGED <<prom, vote, floor, rlog, rfloor, phase, next, blocked, faults, hit, wm, seen, restarts>>

\* Acceptor a promises ballot b, unless the floor guard refuses. It answers
\* its own ballot again while the repair probe has a blocked slot.
Promise(a, b) ==
  /\ \/ prom[a] < b
     \/ /\ prom[a] = b
        /\ blocked[b] # {}
  /\ \E m \in msgs :
       /\ m.type = "1a" /\ m.bal = b
       /\ MayPromise(a, m.from)
       /\ prom' = [prom EXCEPT ![a] = b]
       /\ Send(PromiseMsg(a, b, m.from))
  /\ UNCHANGED <<vote, floor, rlog, rfloor, phase, from, next, blocked, faults, hit, wm, seen, restarts>>

PromiseSets(b) ==
  {S \in SUBSET {m \in msgs : m.type = "1b" /\ m.bal = b /\ m.from <= from[b]} :
     \A m, n \in S : m.acc = n.acc => m = n}

Top(S, s) ==
  LET rep == {m \in S : Readable(m.rep[s])}
  IN IF rep = {} THEN NoVote
     ELSE (CHOOSE m \in rep : \A n \in rep : n.rep[s].bal <= m.rep[s].bal).rep[s]

Decidable(S, s) ==
  \/ Tally = "none"
  \/ ~\E m \in S : Faulty(m.rep[s])
  \/ \E Q \in Q1 : Q \subseteq {m.acc : m \in {n \in S : ~(Faulty(n.rep[s]) /\ n.rep[s].bal > Top(S, s).bal)}}

Frontier(S, f) ==
  LET h == {s \in Slots : s >= f /\ \E m \in S : m.rep[s].bal > 0}
  IN IF h = {} THEN f ELSE Max(h) + 1

Refill(S, b, s) ==
  [type |-> "2a", bal |-> b, slot |-> s,
   val |-> IF Top(S, s).bal > 0 THEN Top(S, s).val ELSE Noop]

Win(b) ==
  /\ phase[b] = "p1"
  /\ \E S \in PromiseSets(b) :
       /\ \E Q \in Q1 : Q \subseteq {m.acc : m \in S}
       /\ LET f == Frontier(S, from[b])
              open == {s \in from[b]..(f - 1) : ~Decidable(S, s)}
          IN /\ next' = [next EXCEPT ![b] = f]
             /\ blocked' = [blocked EXCEPT ![b] = open]
             /\ SendAll({Refill(S, b, s) : s \in (from[b]..(f - 1)) \ open})
  /\ phase' = [phase EXCEPT ![b] = "p2"]
  /\ UNCHANGED <<prom, vote, floor, rlog, rfloor, from, faults, hit, wm, seen, restarts>>

\* The repair probe settles a blocked slot: more promises decide it, or
\* `Keep` replicas reported a watermark above it (`Known`; the leader keeps
\* no log).
Probe(b, s) ==
  /\ phase[b] = "p2"
  /\ s \in blocked[b]
  /\ blocked' = [blocked EXCEPT ![b] = @ \ {s}]
  /\ \/ /\ Known(s)
        /\ UNCHANGED msgs
     \/ \E S \in PromiseSets(b) :
          /\ \E Q \in Q1 : Q \subseteq {m.acc : m \in S}
          /\ Decidable(S, s)
          /\ Send(Refill(S, b, s))
  /\ UNCHANGED <<prom, vote, floor, rlog, rfloor, phase, from, next, faults, hit, wm, seen, restarts>>

-----------------------------------------------------------------------------
(* Phase 2 *)

Allocate(b, c) ==
  /\ phase[b] = "p2"
  /\ next[b] < NS
  /\ next' = [next EXCEPT ![b] = @ + 1]
  /\ Send([type |-> "2a", bal |-> b, slot |-> next[b], val |-> c])
  /\ UNCHANGED <<prom, vote, floor, rlog, rfloor, phase, from, blocked, faults, hit, wm, seen, restarts>>

\* An acceptor ignores an `Accept` below its floor.
Accept(a, b, s) ==
  /\ prom[a] <= b
  /\ s >= floor[a]
  /\ \E m \in msgs :
       /\ m.type = "2a" /\ m.bal = b /\ m.slot = s
       /\ prom' = [prom EXCEPT ![a] = b]
       /\ vote' = [vote EXCEPT ![a][s] = [bal |-> b, val |-> m.val]]
       /\ Send([type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> m.val])
  /\ UNCHANGED <<floor, rlog, rfloor, phase, from, next, blocked, faults, hit, wm, seen, restarts>>

\* Acceptor a takes a floor point that a leader carried: it drops its votes
\* below it in the same write. It never takes a learned value.
RaiseFloor(a) ==
  /\ \E f \in (floor[a] + 1)..FloorTarget :
       /\ floor' = [floor EXCEPT ![a] = f]
       /\ vote' = [vote EXCEPT ![a] = DropVotes(a, f)]
  /\ UNCHANGED <<prom, rlog, rfloor, phase, from, next, blocked, faults, hit, wm, seen, restarts, msgs>>

-----------------------------------------------------------------------------
(* The replicas *)

\* Replica r learns its first missing slot from the `Commit` of a proxy
\* leader: the `2b` messages of a Phase-2 quorum exist. A `Commit` can be
\* lost and is never sent again, so this step has no fairness. The log of a
\* replica stays a prefix, but for a hole that `Damage` leaves: a replica
\* that holds a slot above a hole keeps one more copy of it, so a prefix
\* keeps fewer copies and `ValueKept` is no weaker.
Commit(r) ==
  LET s == FirstUnchosen(r)
  IN /\ s < NS
     /\ \E v \in Values, b \in Ballots :
          /\ ChosenAt(b, s, v)
          /\ rlog' = [rlog EXCEPT ![r][s] = v]
  /\ UNCHANGED <<prom, vote, floor, rfloor, phase, from, next, blocked, faults, seen, restarts, msgs>>
  /\ Reports(r)

\* The point the leader serves a `Recover` from: the newest point of `Keep`
\* replicas, the highest point a campaign may ask from. Below it, a replica
\* heals from a peer replica.
RecoverPoint == Max(FromPoints)

\* Replica r misses a slot below the allocator that a leader's beat
\* carries, and the slot is chosen: it sends `Recover`, and the leader runs
\* a new round there (frankenpaxos's
\* `Recover`, `node/recover.rs`). Its Phase 1 reads the votes that a
\* Phase-1 quorum still holds at the slot, with the tally of CTRL, and the
\* round chooses the reported value again; its `Commit` reaches the replica.
\* The model takes the outcome: the replica learns the reported value
\* (`LearnedChosen` checks that it is the chosen one), and the acceptors'
\* new votes for the same value change nothing that the checks read.
Recover(r) ==
  LET s == FirstUnchosen(r)
  IN /\ s < NS
     /\ LET b == Max({c \in Ballots : phase[c] # "idle"} \cup {0})
        IN b > 0 /\ phase[b] = "p2" /\ s < next[b] /\ s \notin blocked[b]
     /\ IsChosen(s)
     /\ s >= RecoverPoint
     /\ \E Q \in Q1 :
          LET S == {PromiseMsg(a, NB, s) : a \in Q}
          IN /\ \A a \in Q : MayPromise(a, s)
             /\ Decidable(S, s)
             /\ Top(S, s).bal > 0
             /\ rlog' = [rlog EXCEPT ![r][s] = Top(S, s).val]
  /\ seen' = seen \cup {"recover"}
  /\ UNCHANGED <<prom, vote, floor, rfloor, phase, from, next, blocked, faults, restarts, msgs>>
  /\ Reports(r)

\* The control `RecoverWait = "restart"`: a `Recover` at a slot that the
\* repair probe holds opens Phase 1 again. The probe and its blocked slots
\* are gone, and the next `Win` may count the promises that came before the
\* straggler's. Its guards are those of `Recover`, with the blocked slot
\* in place of a free one. The code opens a fresh ballot; the model sends
\* the leader's own ballot back to Phase 1, which drops the same probe and
\* keeps the promises that answered before.
RecoverRestart(r) ==
  LET s == FirstUnchosen(r)
      b == Max({c \in Ballots : phase[c] # "idle"} \cup {0})
  IN /\ RecoverWait = "restart"
     /\ s < NS
     /\ b > 0 /\ phase[b] = "p2" /\ s < next[b] /\ s \in blocked[b]
     /\ s >= RecoverPoint
     /\ phase' = [phase EXCEPT ![b] = "p1"]
     /\ blocked' = [blocked EXCEPT ![b] = {}]
     /\ UNCHANGED <<prom, vote, floor, rlog, rfloor, from, next, faults, hit, wm, seen, restarts, msgs>>

\* Replica r catches up its first missing slot from peer replica p, below
\* the leader's point; at or above it, a replica sends `Recover`.
CatchUp(r, p) ==
  LET s == FirstUnchosen(r)
  IN /\ s < RecoverPoint
     /\ rlog[p][s] # None
     /\ rlog' = [rlog EXCEPT ![r][s] = rlog[p][s]]
     /\ seen' = IF \A a \in Acceptors : floor[a] > s THEN seen \cup {"heal"} ELSE seen
  /\ UNCHANGED <<prom, vote, floor, rfloor, phase, from, next, blocked, faults, restarts, msgs>>
  /\ Reports(r)

\* The points a `TrimmedTo` can carry: the floor of a peer replica, or an
\* older floor of it. The control `TrimFrom = "acceptor"` takes the floor
\* of an acceptor.
TrimPoints ==
  IF TrimFrom = "replica"
    THEN UNION {1..rfloor[p] : p \in Replicas}
    ELSE UNION {1..floor[a] : a \in Acceptors}

\* Replica r jumps to a trim point above its floor.
TrimTo(r) ==
  /\ \E f \in TrimPoints :
       /\ f > rfloor[r]
       /\ rfloor' = [rfloor EXCEPT ![r] = f]
       /\ rlog' = [rlog EXCEPT ![r] = DropLog(r, f)]
       /\ seen' = IF f > FirstUnchosen(r) /\ \A a \in Acceptors : floor[a] > FirstUnchosen(r)
                    THEN seen \cup {"jump"} ELSE seen
  /\ UNCHANGED <<prom, vote, floor, phase, from, next, blocked, faults, restarts, msgs>>
  /\ Reports(r)

\* Replica r applied the truncation at slot t, and every slot below it: it
\* compacts up to the target of the fold.
Compact(r, t) ==
  /\ rlog[r][t] \in Truncations
  /\ \A s \in 0..t : Holds(r, s)
  /\ \E f \in (rfloor[r] + 1)..CompactTarget(t) :
       /\ rfloor' = [rfloor EXCEPT ![r] = f]
       /\ rlog' = [rlog EXCEPT ![r] = DropLog(r, f)]
  /\ UNCHANGED <<prom, vote, floor, phase, from, next, blocked, faults, seen, restarts, msgs>>
  /\ Reports(r)

-----------------------------------------------------------------------------
(* Faults *)

\* A boot of acceptor a finds its record of slot s damaged: the vote keeps
\* its ballot and loses its value.
Rot(a, s) ==
  /\ a \in RotNodes
  /\ faults < Faults
  /\ Readable(vote[a][s])
  /\ faults' = faults + 1
  /\ vote' = [vote EXCEPT ![a][s] = [bal |-> @.bal, val |-> Lost]]
  /\ UNCHANGED <<prom, floor, rlog, rfloor, phase, from, next, blocked, hit, wm, seen, restarts, msgs>>

\* Replica r loses its disk and comes back empty.
Wipe(r) ==
  /\ "wipe" \in LossKinds
  /\ Cardinality(hit) < Losses
  /\ r \notin hit
  /\ hit' = hit \cup {r}
  /\ rlog' = [rlog EXCEPT ![r] = [s \in Slots |-> None]]
  /\ rfloor' = [rfloor EXCEPT ![r] = 0]
  /\ UNCHANGED <<prom, vote, floor, phase, from, next, blocked, faults, wm, seen, restarts, msgs>>

\* A boot of replica r finds its record of slot s damaged: it pulls the
\* slot again.
Damage(r, s) ==
  /\ "damage" \in LossKinds
  /\ Cardinality(hit) < Losses
  /\ r \notin hit
  /\ rlog[r][s] # None
  /\ hit' = hit \cup {r}
  /\ rlog' = [rlog EXCEPT ![r][s] = None]
  /\ UNCHANGED <<prom, vote, floor, rfloor, phase, from, next, blocked, faults, wm, seen, restarts, msgs>>

\* Replica r restarts. Its log is on disk before it reports (`Report =
\* "after"`), so a restart loses nothing and the model leaves it out. The
\* control `Report = "before"` reports first: a restart loses the suffix
\* that was not on disk yet, a report included.
Restart(r) ==
  /\ Report = "before"
  /\ restarts < Restarts
  /\ restarts' = restarts + 1
  /\ \E k \in rfloor[r]..FirstUnchosen(r) :
       rlog' = [rlog EXCEPT ![r] = [s \in Slots |-> IF s >= k THEN None ELSE @[s]]]
  /\ UNCHANGED <<prom, vote, floor, rfloor, phase, from, next, blocked, faults, hit, wm, seen, msgs>>

Next ==
  \/ \E b \in Ballots : Prepare(b) \/ AskAgain(b) \/ Win(b)
  \/ \E b \in Ballots, c \in Proposals : Allocate(b, c)
  \/ \E a \in Acceptors, b \in Ballots : Promise(a, b)
  \/ \E a \in Acceptors, b \in Ballots, s \in Slots : Accept(a, b, s)
  \/ \E b \in Ballots, s \in Slots : Probe(b, s)
  \/ \E a \in Acceptors : RaiseFloor(a)
  \/ \E r \in Replicas : Commit(r) \/ Recover(r) \/ RecoverRestart(r)
  \/ \E r \in Replicas, s \in Slots : Compact(r, s) \/ Damage(r, s)
  \/ \E r \in Replicas : TrimTo(r) \/ Wipe(r) \/ Restart(r)
  \/ \E r, p \in Replicas : r # p /\ CatchUp(r, p)
  \/ \E a \in Acceptors, s \in Slots : Rot(a, s)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Liveness *)

\* The last ballot NB leads and no higher ballot preempts it. The acceptors
\* and the replicas keep taking their steps.
Fairness ==
  /\ WF_vars(Prepare(NB))
  /\ WF_vars(AskAgain(NB))
  /\ WF_vars(Win(NB))
  /\ \A s \in Slots : WF_vars(Probe(NB, s))
  /\ \A a \in Acceptors :
       /\ WF_vars(Promise(a, NB))
       /\ \A s \in Slots : WF_vars(Accept(a, NB, s))
  /\ \A r \in Replicas :
       /\ WF_vars(TrimTo(r))
       /\ WF_vars(Recover(r))
       /\ WF_vars(RecoverRestart(r))
       /\ \A p \in Replicas \ {r} : WF_vars(CatchUp(r, p))

LiveSpec == Spec /\ Fairness

\* The last leader closed its repair probe, and every replica holds every
\* slot below its allocator.
Settled ==
  /\ phase[NB] = "p2"
  /\ blocked[NB] = {}
  /\ \A r \in Replicas, s \in Slots : s < next[NB] => Holds(r, s)

Ends == <>[]Settled

\* The losses stop: the system converges once the faults stop. A replica that
\* a loss keeps hitting forever never holds the log.
LossesStop == <>[][\A r \in Replicas : ~Wipe(r) /\ \A s \in Slots : ~Damage(r, s)]_vars
EndsOnceCalm == LossesStop => Ends

-----------------------------------------------------------------------------
(* Safety *)

Agreement == \A s \in Slots, v, w \in Values : Chosen(s, v) /\ Chosen(s, w) => v = w

\* What a replica learned is what was chosen.
LearnedChosen == \A r \in Replicas, s \in Slots : rlog[r][s] # None => Chosen(s, rlog[r][s])

\* A reported watermark covers chosen slots only.
ReportChosen == \A r \in Replicas, s \in Slots : s < wm[r] => IsChosen(s)

NoFillChosen ==
  \A m \in msgs :
    (m.type = "2a" /\ m.val = Noop) =>
      ~\E b \in 1..(m.bal - 1), v \in Proposals : ChosenAt(b, m.slot, v)

\* Each slot below the floor of an acceptor or of a replica is chosen.
FloorChosen ==
  /\ \A a \in Acceptors, s \in Slots : s < floor[a] => IsChosen(s)
  /\ \A r \in Replicas, s \in Slots : s < rfloor[r] => IsChosen(s)

\* A replica floor is a point of the journal fold: each slot below it is at
\* or below a chosen truncation, and a record below it is below `first_seq`.
ReplicaFloorTruncated ==
  \A r \in Replicas, s \in Slots :
    s < rfloor[r] => \E t \in Slots, v \in Truncations : t >= s /\ Chosen(t, v)
ReplicaFloorReleased ==
  \A r \in Replicas, s \in Slots :
    (s < rfloor[r] /\ \A u \in 0..s : IsChosen(u)) /\ ChosenVal(s) \in Commands =>
      \E t \in Slots : t >= s /\ (\A u \in 0..t : IsChosen(u)) /\ FirstSeq(t) > Pos(s)

\* Each Phase-1 quorum has a member that reports a vote at a chosen slot to
\* a campaign from the slot, or one that refuses that campaign.
Recoverable ==
  \A s \in Slots, Q \in Q1 :
    IsChosen(s) => \E a \in Q : vote[a][s].bal > 0 \/ ~MayPromise(a, s)

\* The value is kept where the protocol looks for it: each chosen slot is
\* held by a replica (learned, or released below the floor of the journal
\* fold), or it is at or above the point every later campaign and
\* `Recover` ask from at most (`FloorPoint` never falls) and a Phase-1
\* quorum still reports its value there, with the tally of CTRL. A slot below that point that no replica
\* holds breaks it, even while acceptors still hold its votes: no step
\* reads them again.
ValueKept ==
  \A s \in Slots :
    IsChosen(s) =>
      \/ \E r \in Replicas : Holds(r, s)
      \/ /\ s >= FloorPoint
         /\ \E Q \in Q1 :
              LET S == {PromiseMsg(a, NB, s) : a \in Q}
              IN /\ \A a \in Q : MayPromise(a, s)
                 /\ Decidable(S, s)
                 /\ Top(S, s).val = ChosenVal(s)

\* The value is not lost: each chosen slot is held by a replica, or an
\* acceptor still holds a readable vote of its value above its floor.
ValueNotLost ==
  \A s \in Slots :
    IsChosen(s) =>
      \/ \E r \in Replicas : Holds(r, s)
      \/ \E a \in Acceptors : s >= floor[a] /\ vote[a][s].val = ChosenVal(s)

\* The vote watermark of acceptor a: its last vote, faulty votes too, or its
\* floor minus 1.
VoteWatermark(a) ==
  LET held == {s \in Slots : vote[a][s].bal > 0}
      top == IF held = {} THEN -1 ELSE Max(held)
  IN IF Watermark = "floor" /\ floor[a] - 1 > top THEN floor[a] - 1 ELSE top
WatermarkCovers ==
  \A m \in msgs : m.type = "2b" => VoteWatermark(m.acc) >= m.slot

NoLearnBelowFloor == \A r \in Replicas, s \in Slots : s < rfloor[r] => rlog[r][s] = None
LostHasBallot == \A a \in Acceptors, s \in Slots : vote[a][s].val = Lost => vote[a][s].bal > 0

ProposeLeading == [][\A m \in msgs' \ msgs : m.type = "2a" => phase'[m.bal] = "p2"]_vars

\* Reachability controls: each must be violated.
\* An acceptor dropped its votes on the replicas' watermark.
NoCompaction == \A a \in Acceptors : floor[a] = 0
\* A replica compacted at a truncation.
NoReplicaCompaction == \A r \in Replicas : rfloor[r] = 0
\* A refused candidate asks again.
NoRetry == ~\E b \in Ballots : \E m \in msgs : m.type = "1a" /\ m.bal = b /\ m.from < from[b]
\* A replica caught up from a peer replica a slot that every acceptor had
\* dropped.
NoPeerHeal == "heal" \notin seen
\* A replica learned a slot by `Recover`.
NoRecover == "recover" \notin seen
\* A replica jumped to the floor of a peer replica over a slot that every
\* acceptor had dropped.
NoJump == "jump" \notin seen
\* A boot finds a faulty entry at a chosen slot, and a repair probe opens.
NoFaultyChosen == ~\E a \in Acceptors, s \in Slots : Faulty(vote[a][s]) /\ IsChosen(s)
NoBlock == \A b \in Ballots : blocked[b] = {}
=============================================================================
