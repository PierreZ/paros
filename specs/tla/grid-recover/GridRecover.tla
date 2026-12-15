----------------------------- MODULE GridRecover -----------------------------
(***************************************************************************)
(* Two rules of the recovery of Compartmentalized Paxos that the paper and *)
(* frankenpaxos do not give, on the acceptor grid (#1787 (Compartmentalized *)
(* C1)).                                                                   *)
(*                                                                         *)
(* The protocol around them is the paper's and frankenpaxos's, and this    *)
(* model only abstracts it (the safety of Multi-Paxos on a grid is checked *)
(* in `multi-paxos/` and `grid/`). The leader sends the `Phase2a` of each  *)
(* slot to one proxy, which sends it to one column of the grid (SRSM §3.1, *)
(* §3.2). Nobody re-sends a `Phase2a` (frankenpaxos). A replica with a     *)
(* hole sends `Recover`, and the leader runs Phase 1 at a higher round,    *)
(* which proposes every slot again from the chosen watermark that its      *)
(* `Phase1a` carries (frankenpaxos `handleRecover`). So a round of slot s  *)
(* ends when its proxy and every acceptor of its column are up and the     *)
(* network loses none of its messages; else it is stuck.                   *)
(*                                                                         *)
(* Rule 1, the choice of the proxy and the column (`Pick`). The paper      *)
(* draws them at random. paros-consensus has no random source, so the      *)
(* leader picks by a rule (decision D2 of the plan):                       *)
(*   "shift"    the rule of paros: at its n-th round, the leader sends     *)
(*              slot s to pair k = s + n: proxy k % NP, column             *)
(*              (k \div NP) % Cols. Consecutive slots of one round go to   *)
(*              consecutive pairs (round robin), and each new round moves  *)
(*              each slot to the next pair, so a slot meets every pair of  *)
(*              a proxy and a column in NP * Cols rounds.                  *)
(*   "counter"  a control, frankenpaxos's round robin: one counter, one    *)
(*              more for each `Phase2a`, over the same pairs. A round that *)
(*              proposes the same NS slots again moves each slot NS pairs  *)
(*              on. The lowest slot that is not chosen holds the chosen    *)
(*              watermark down, so each new round proposes the same slots  *)
(*              again: with NP = 2 and NS = 2, that slot can keep the same *)
(*              proxy at every round.                                      *)
(*   "lockstep" a control: one counter for each `Phase2a`, proxy k % NP    *)
(*              and column k % Cols: with NP = Cols, proxy i always goes   *)
(*              with column i.                                             *)
(*   "fixed"    a control: proxy s % NP and column s % Cols at every       *)
(*              round.                                                     *)
(*                                                                         *)
(* Rule 2, a replica below the chosen watermark. The leader keeps the      *)
(* highest `ChosenWatermark` of the replicas, and a new round proposes no  *)
(* slot below it. So a replica whose `Commit` of such a slot was lost gets *)
(* nothing from a new round. The rule of paros: it learns the slot from    *)
(* another replica (`PeerLearn`), and the leader ignores a `Recover` below *)
(* its chosen watermark. `PeerCatchUp = FALSE` is the control.             *)
(*                                                                         *)
(* At the start, at most f acceptors (`DownSets`) and at most one proxy    *)
(* are down for good, and the network may lose `Losses` messages of Phase  *)
(* 2 or `Commit`s. The leader sends the `Phase2a`s of a round in slot     *)
(* order. The network is partly synchronous: a replica's recover timer fires   *)
(* only once the round of its slot cannot end. The leader has `NB` rounds; *)
(* the checks give it enough for the worst case of the rule of paros.      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Rows, Cols, NP, NR, NB, NS, Pick, Losses, PeerCatchUp

ASSUME Rows >= 2 /\ Cols >= 2 /\ NP >= 2 /\ NR >= 1 /\ NB >= 1 /\ NS >= 1
ASSUME Pick \in {"shift", "counter", "lockstep", "fixed"}
ASSUME PeerCatchUp \in BOOLEAN /\ Losses \in Nat

Acceptors == (0..(Rows - 1)) \X (0..(Cols - 1))
Column(c) == {a \in Acceptors : a[2] = c}
Proxies == 0..(NP - 1)
Columns == 0..(Cols - 1)
Replicas == 0..(NR - 1)
Slots == 0..(NS - 1)

\* f of the grid: the failures that always leave a whole row (Phase 1) and
\* a whole column (Phase 2).
F == IF Rows < Cols THEN Rows - 1 ELSE Cols - 1

DownSets == {D \in SUBSET Acceptors : Cardinality(D) <= F}
ProxyDownSets == {{}} \cup {{p} : p \in Proxies}

Pair == [proxy : Proxies, col : Columns]
NoPair == [proxy |-> NP, col |-> Cols]

VARIABLES round,    \* the leader's current round, 1..NB
          wm1,      \* the chosen watermark that the round's `Phase1a` carried
          sent,     \* per slot: the pair of its `Phase2a` in this round
          stuck,    \* the slots whose round cannot end
          ctr,      \* the leader's counter ("counter" and "lockstep" only)
          chosen,   \* the slots that are chosen
          learned,  \* per replica: the slots it learned
          cw,       \* the leader's chosen watermark
          lostTo,   \* the pairs <<replica, slot>> whose `Commit` this round lost
          losses,   \* how many messages the network lost
          downA,    \* the acceptors that are down
          downP     \* the proxies that are down

vars == <<round, wm1, sent, stuck, ctr, chosen, learned, cw, lostTo, losses,
          downA, downP>>

TypeOK ==
  /\ round \in 1..NB
  /\ wm1 \in 0..NS
  /\ sent \in [Slots -> Pair \cup {NoPair}]
  /\ stuck \subseteq Slots
  /\ ctr \in Nat
  /\ chosen \subseteq Slots
  /\ learned \in [Replicas -> SUBSET Slots]
  /\ cw \in 0..NS
  /\ lostTo \subseteq Replicas \X Slots
  /\ losses \in 0..Losses
  /\ downA \in DownSets
  /\ downP \in ProxyDownSets

Init ==
  /\ round = 1
  /\ wm1 = 0
  /\ sent = [s \in Slots |-> NoPair]
  /\ stuck = {}
  /\ ctr = 0
  /\ chosen = {}
  /\ learned = [r \in Replicas |-> {}]
  /\ cw = 0
  /\ lostTo = {}
  /\ losses = 0
  /\ downA \in DownSets
  /\ downP \in ProxyDownSets

\* The executed prefix of replica r.
Prefix(r) ==
  IF Slots \subseteq learned[r] THEN NS
  ELSE CHOOSE s \in Slots : s \notin learned[r] /\ \A t \in 0..(s - 1) : t \in learned[r]

PairOf(k) == [proxy |-> k % NP, col |-> (k \div NP) % Cols]

Picked(s) ==
  CASE Pick = "shift"    -> PairOf(s + round)
    [] Pick = "counter"  -> PairOf(ctr)
    [] Pick = "lockstep" -> [proxy |-> ctr % NP, col |-> ctr % Cols]
    [] Pick = "fixed"    -> [proxy |-> s % NP, col |-> s % Cols]

Up(x) == x.proxy \notin downP /\ Column(x.col) \cap downA = {}

\* The leader sends the `Phase2a` of slot s in this round, at most once,
\* and not below the watermark of the round's `Phase1a`. On an up pair the
\* round of the slot ends, unless the network loses one of its messages
\* (`del`, `2a` or a `2b`); the proxy then sends a `Commit` to each replica,
\* and the network may lose some of them.
Propose(s) ==
  /\ s >= wm1
  /\ sent[s] = NoPair
  /\ \A t \in Slots : wm1 <= t /\ t < s => sent[t] # NoPair
  /\ LET x == Picked(s) IN
       /\ sent' = [sent EXCEPT ![s] = x]
       /\ ctr' = IF Pick \in {"counter", "lockstep"} THEN ctr + 1 ELSE ctr
       /\ \/ /\ Up(x)
             /\ \E L \in SUBSET Replicas :
                  /\ losses + Cardinality(L) <= Losses
                  /\ losses' = losses + Cardinality(L)
                  /\ lostTo' = lostTo \cup (L \X {s})
                  /\ learned' = [r \in Replicas |-> IF r \in L THEN learned[r] ELSE learned[r] \cup {s}]
             /\ chosen' = chosen \cup {s}
             /\ UNCHANGED stuck
          \/ /\ ~Up(x) \/ losses < Losses
             /\ stuck' = stuck \cup {s}
             /\ losses' = IF Up(x) THEN losses + 1 ELSE losses
             /\ UNCHANGED <<chosen, learned, lostTo>>
  /\ UNCHANGED <<round, wm1, cw, downA, downP>>

\* Replica r learns slot s, below the leader's chosen watermark, from
\* replica q (rule 2). Above it, a hole heals by `Recover`.
PeerLearn(r, q, s) ==
  /\ PeerCatchUp
  /\ s < cw
  /\ s \notin learned[r]
  /\ s \in learned[q]
  /\ learned' = [learned EXCEPT ![r] = @ \cup {s}]
  /\ UNCHANGED <<round, wm1, sent, stuck, ctr, chosen, cw, lostTo, losses, downA, downP>>

\* Replica r sends its `ChosenWatermark`; the leader keeps the highest.
Watermark(r) ==
  /\ Prefix(r) > cw
  /\ cw' = Prefix(r)
  /\ UNCHANGED <<round, wm1, sent, stuck, ctr, chosen, learned, lostTo, losses, downA, downP>>

\* Replica r has a hole at slot s, and the round of the slot cannot reach
\* it: the round is stuck, or the `Commit` to r was lost in it. Its recover
\* timer fires, and the leader starts a new round, whose `Phase1a` carries
\* the leader's chosen watermark. The leader ignores a `Recover` below its
\* chosen watermark (rule 2).
Recover(r, s) ==
  /\ s = Prefix(r)
  /\ s < NS
  /\ s >= cw
  /\ s \in stuck \/ <<r, s>> \in lostTo
  \* The leader sends the `Phase2a` of every slot of the round at once,
  \* when it wins Phase 1.
  /\ \A t \in Slots : t >= wm1 => sent[t] # NoPair
  /\ round < NB
  /\ round' = round + 1
  /\ wm1' = cw
  /\ sent' = [t \in Slots |-> NoPair]
  /\ stuck' = {}
  /\ lostTo' = {}
  /\ UNCHANGED <<ctr, chosen, learned, cw, losses, downA, downP>>

Next ==
  \/ \E s \in Slots : Propose(s)
  \/ \E r \in Replicas : Watermark(r)
  \/ \E r \in Replicas, s \in Slots : Recover(r, s)
  \/ \E r, q \in Replicas, s \in Slots : PeerLearn(r, q, s)

Fairness ==
  /\ \A s \in Slots : WF_vars(Propose(s))
  /\ \A r \in Replicas :
       /\ WF_vars(Watermark(r))
       /\ \A s \in Slots : WF_vars(Recover(r, s))
       /\ \A q \in Replicas, s \in Slots : WF_vars(PeerLearn(r, q, s))

Spec == Init /\ [][Next]_vars /\ Fairness

\* Every replica learns every slot.
Ends == <>(\A r \in Replicas : Slots \subseteq learned[r])

\* A replica learns only a chosen slot.
LearnedChosen == \A r \in Replicas : learned[r] \subseteq chosen

\* The leader's chosen watermark covers only chosen slots.
WatermarkChosen == \A s \in Slots : s < cw => s \in chosen

\* Reachability controls: each must be violated.
\* The leader reaches its last round.
NoLastRound == round < NB
\* The leader's chosen watermark is above a slot that a replica did not
\* learn: only a peer can give it.
NoLagBelowWatermark == ~\E r \in Replicas : Prefix(r) < cw
=============================================================================
