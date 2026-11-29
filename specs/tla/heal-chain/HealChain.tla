------------------------------ MODULE HealChain -------------------------------
(***************************************************************************)
(* How the matchmakers keep the heals of a sealed segment (R8 of           *)
(* `docs/architecture/04-7-segments.md` §4.7), across a handover of the    *)
(* matchmaker set.                                                         *)
(*                                                                         *)
(* A heal replaces one replica of a sealed segment. The set can return to  *)
(* an earlier value, so the heals are not add-only: heal k of the segment  *)
(* is one single decree over the matchmaker set in force (`Decree` of      *)
(* `decree.rs`), numbered by the count of heals. Its value names the set   *)
(* of heal k - 1 that it changes (the base) and the new set; the base of   *)
(* heal 1 is the set that the `Roll` sealed (S0).                          *)
(*                                                                         *)
(* The rules that this model checks (the recommendation of the step):      *)
(*   - A matchmaker is a decree acceptor for each heal number: a promise   *)
(*     and a vote, durable, refused when it is not active for the          *)
(*     generation of the request (`generation_refusal`).                   *)
(*   - A node that saw heal k chosen (a Phase-2 quorum of one generation)  *)
(*     publishes it into the chain, an add-only map keyed by the heal      *)
(*     number: every writer writes the chosen value, so a merge agrees.    *)
(*   - A node opens heal k + 1 only on the base that the chain gives for   *)
(*     heal k (a record is chosen, never only a vote).                     *)
(*   - The fence: a member of the new set activates with the carried     *)
(*     promise, so a ballot that a quorum of the new set promised is at or *)
(*     above every ballot the old set proposed (its Phase-1 quorum meets   *)
(*     the stop quorum). A ballot opens once, in one generation: a node's  *)
(*     heal round is durable and each decree opens above it, as the round  *)
(*     of the handover's own decree (#1229). So one value is voted at each *)
(*     ballot. A Phase 1 counts only the promises that members gave while  *)
(*     they served its generation (a `Promised` names it): a promise given *)
(*     in the old set was given before the member held the carried votes   *)
(*     (the control `heal_mixed` loses it).                                *)
(*   - The handover carries the decree acceptors. A frozen member reports  *)
(*     its promise and its vote of each heal; the close takes the maximum  *)
(*     promise and the highest-ballot vote of the stop quorum; a member of *)
(*     the new set activates with them, merged into what it holds. A value *)
(*     chosen in the old set has a vote in the stop quorum (the quorums    *)
(*     intersect), and every vote above it has the same value (P2c), so    *)
(*     the highest vote is the chosen value. The chain crosses by merge,   *)
(*     as in `handover-scalars/`, which checks that a record a majority   *)
(*     took crosses (`ChainCarried`). Here the crossing is only liveness:  *)
(*     the new set needs heal k to open heal k + 1, and safety never       *)
(*     rests on it.                                                        *)
(*                                                                         *)
(* Constants (the first value is the rule; each other is a control):       *)
(*   Carry   "votes": the close carries the promise and the highest vote   *)
(*           of each heal. "chain": it carries only the chain (a value     *)
(*           chosen and not yet published is lost, and the new set can     *)
(*           choose another). "one": the votes of one report only.         *)
(*   Frozen  FALSE: a frozen member votes no more. TRUE: it votes after    *)
(*           its report left.                                              *)
(*   Source  "chosen": a node publishes a heal that a quorum chose.        *)
(*           "proposed": it publishes the value that it proposed.          *)
(*   Base    "chain": heal k + 1 opens on the chain's record of heal k.    *)
(*           "vote": it opens on any vote of heal k that a matchmaker      *)
(*           holds.                                                        *)
(*   Handover  whether M1 replaces M0 (a check of the heals alone has     *)
(*           none, to keep its states few).                                *)
(*   Fence   "carried": the fence above. "none": a ballot opens again in  *)
(*           the other generation with another value. "mixed": a Phase 1  *)
(*           of the new set also counts promises given in the old set,    *)
(*           before the member held the carried state. With a handover    *)
(*           from five to three, two members of both sets that promised in *)
(*           the old set and missed the vote make a quorum of the new set *)
(*           that never heard the chosen value (`heal_mixed`).            *)
(*   Stale   TRUE: a Phase 1 counts each answer when it came, as the      *)
(*           `Healer` does, so a member can freeze, report or activate    *)
(*           after it answered (the ghosts pbal, pgen, pvote). FALSE:  *)
(*           it counts a quorum that serves and holds the promise at the  *)
(*           step, a smaller graph for the other checks.                  *)
(*   NH      the number of heals; NB the ballots; Picks the new sets that   *)
(*           a heal can name (with its base, a value is <<base, pick>>).   *)
(*                                                                         *)
(* Not in the model: the order of the controller and the node that runs    *)
(* it (a heal of any ballot can run at any time), the liveness of the      *)
(* learning (`heal-learn/`), the held tally across the heal               *)
(* (`held-reseat/`), lost matchmaker state, more than one handover         *)
(* (`generations/` chains them), and the decree that chooses the           *)
(* successor set (one choice, in one step).                                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS M0, M1, Handover, NH, NB, Picks, Carry, Frozen, Source, Base, Fence, Stale

ASSUME Carry \in {"votes", "chain", "one"}
ASSUME Frozen \in BOOLEAN /\ Handover \in BOOLEAN
ASSUME Source \in {"chosen", "proposed"}
ASSUME Base \in {"chain", "vote"}
ASSUME Fence \in {"carried", "none", "mixed"}
ASSUME Stale \in BOOLEAN /\ (Fence = "mixed" => Stale)
ASSUME NH \in Nat /\ NB \in Nat

Pool    == M0 \cup M1
Heals   == 1..NH
Ballots == 1..NB
None    == <<>>
S0      == "S0"     \* the set that the `Roll` sealed
NoVote  == [bal |-> 0, val |-> None]

Set(g) == IF g = 0 THEN M0 ELSE M1
Majorities(S) == {Q \in SUBSET S : 2 * Cardinality(Q) > Cardinality(S)}
Max(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
Up(a, b) == IF a >= b THEN a ELSE b
\* The higher of two votes. At one ballot the values agree: a proposer
\* proposes one value at a ballot in one generation, and the fence makes
\* the ballots of the two generations disjoint (`OneValue` checks it).
Higher(v, w) == IF v.bal >= w.bal THEN v ELSE w
RECURSIVE HighestOf(_)
HighestOf(S) ==
  IF S = {} THEN NoVote
  ELSE LET v == CHOOSE x \in S : TRUE IN Higher(v, HighestOf(S \ {v}))

\* The values of heal k: its base is a value of heal k - 1 (S0 for heal 1).
RECURSIVE Values(_)
Values(k) == IF k = 0 THEN {S0} ELSE Values(k - 1) \X Picks

VARIABLES gen,       \* matchmaker -> its generation (0 or 1)
          phase,     \* matchmaker -> "active" | "frozen" | "inactive"
          promise,   \* matchmaker -> heal -> the promised ballot
          vote,      \* matchmaker -> heal -> [bal, val]: its last vote
          chain,     \* matchmaker -> heal -> the published value, or None
          proposals, \* generation -> heal -> ballot -> the proposed value, or None
          votes,     \* ghost: the set of <<m, k, b, value, generation>> votes cast
          pbal,      \* under Stale: matchmaker -> heal -> the ballot of its
                     \* last `Promised`
          pgen,      \* under Stale: the generation it served when it sent it
          pvote,     \* under Stale: the vote that it reported in it
          reports,   \* set of <<m, promise, vote, chain>> of frozen members
          carried    \* None, or the successor state [promise, vote, chain]

vars == <<gen, phase, promise, vote, chain, proposals, votes, pbal, pgen, pvote, reports, carried>>

NoChain == [k \in Heals |-> None]

Init ==
  /\ gen = [m \in Pool |-> 0]
  /\ phase = [m \in Pool |-> IF m \in M0 THEN "active" ELSE "inactive"]
  /\ promise = [m \in Pool |-> [k \in Heals |-> 0]]
  /\ vote = [m \in Pool |-> [k \in Heals |-> NoVote]]
  /\ chain = [m \in Pool |-> NoChain]
  /\ proposals = [g \in {0, 1} |-> [k \in Heals |-> [b \in Ballots |-> None]]]
  /\ votes = {}
  /\ pbal = [m \in Pool |-> [k \in Heals |-> 0]]
  /\ pgen = [m \in Pool |-> [k \in Heals |-> 0]]
  /\ pvote = [m \in Pool |-> [k \in Heals |-> NoVote]]
  /\ reports = {}
  /\ carried = None

\* m serves generation g: it is active for it (`generation_refusal` refuses
\* every other).
Serves(m, g) == gen[m] = g /\ phase[m] = "active"

\* A value is chosen for heal k: a Phase-2 quorum of one generation voted
\* it at one ballot.
ChosenIn(k, v, g) ==
  \E b \in Ballots :
    \E Q \in Majorities(Set(g)) : \A m \in Q : <<m, k, b, v, g>> \in votes
Chosen(k, v) == ChosenIn(k, v, 0) \/ ChosenIn(k, v, 1)

-----------------------------------------------------------------------------
(* The decree of each heal *)

\* Phase 1: m promises ballot b for heal k, at or above its promise (the
\* shared `Acceptor` refuses only a lower ballot), and answers with its
\* generation and its vote. A member that does not serve the generation of
\* the request refuses it, and its promise stays.
Promise(m, k, b) ==
  /\ promise[m][k] <= b
  /\ Serves(m, gen[m])
  /\ promise' = [promise EXCEPT ![m][k] = b]
  /\ pbal' = IF Stale THEN [pbal EXCEPT ![m][k] = b] ELSE pbal
  /\ pgen' = IF Stale THEN [pgen EXCEPT ![m][k] = gen[m]] ELSE pgen
  /\ pvote' = IF Stale THEN [pvote EXCEPT ![m][k] = vote[m][k]] ELSE pvote
  /\ UNCHANGED <<gen, phase, vote, chain, proposals, votes, reports, carried>>

\* The bases a node may open heal k on.
Bases(k, g) ==
  IF k = 1 THEN {S0}
  ELSE IF Base = "chain"
       THEN {chain[m][k - 1] : m \in {a \in Pool : Serves(a, g)}} \ {None}
  ELSE {vote[m][k - 1].val : m \in Pool} \ {None}

\* m answered the Phase 1 of ballot b of heal k in a way that a proposer of
\* generation g counts: its last `Promised` is of b, and it sent it while it
\* served g (the rule: a `Promised` names its generation, and the `Healer`
\* drops one of another), or of any generation under the control "mixed".
\* A vote or an activation since does not take the answer back. A later
\* promise does, in the model only: the `Healer` still counts a `Promised`
\* at b that comes late, which is the plain Phase 1 of Paxos (a member
\* never votes below a ballot it promised), and keeping every answer of
\* every member multiplies the states past what a check can explore.
AnsweredIn(m, k, b, g) ==
  pbal[m][k] = b /\ (Fence = "mixed" \/ pgen[m][k] = g)

\* The proposer of ballot b for heal k, with a Phase-1 quorum of
\* generation g that promised b: it proposes the highest vote that the
\* quorum reports (P2c), else a value of its own on a base it read. It
\* gathers the answers over time, as the `Healer` does: a member that
\* promised can freeze, report, stop serving and even activate in the new
\* set before the quorum closes, and its promise still counts, with the
\* vote that it reported then. Under the rule, a node opens a ballot once
\* in every generation: its heal round is durable, and each decree opens
\* above it (#1229). Each member that promised has one vote to report at
\* b in one generation before b is proposed (a vote at a higher ballot
\* raises the promise past b), so the vote of its last `Promised` is the
\* vote that the proposer heard.
Propose(k, b, g) ==
  /\ \A h \in (IF Fence = "none" THEN {g} ELSE {0, 1}) : proposals[h][k][b] = None
  /\ \E Q \in Majorities(Set(g)) :
       /\ IF Stale THEN \A m \in Q : AnsweredIn(m, k, b, g)
                   ELSE \A m \in Q : Serves(m, g) /\ promise[m][k] = b
       /\ LET heard == IF Stale THEN {pvote[m][k] : m \in Q} ELSE {vote[m][k] : m \in Q}
              hv == HighestOf(heard) IN
            IF hv.bal > 0
            THEN proposals' = [proposals EXCEPT ![g][k][b] = hv.val]
            ELSE \E base \in Bases(k, g), p \in Picks :
                   proposals' = [proposals EXCEPT ![g][k][b] = <<base, p>>]
  /\ UNCHANGED <<gen, phase, promise, vote, chain, votes, reports, carried, pbal, pgen, pvote>>

\* Phase 2: m votes the proposal of ballot b for heal k. A frozen member
\* votes only under the control Frozen.
Accept(m, k, b) ==
  /\ proposals[gen[m]][k][b] # None
  /\ (Serves(m, gen[m]) \/ (Frozen /\ phase[m] = "frozen")) = TRUE
  /\ promise[m][k] <= b
  /\ promise' = [promise EXCEPT ![m][k] = b]
  /\ vote' = [vote EXCEPT ![m][k] = [bal |-> b, val |-> proposals[gen[m]][k][b]]]
  /\ votes' = votes \cup {<<m, k, b, proposals[gen[m]][k][b], gen[m]>>}
  /\ UNCHANGED <<gen, phase, chain, proposals, reports, carried, pbal, pgen, pvote>>

\* A node publishes heal k into the chain of m: the value that a Phase-2
\* quorum of the generation of m chose, which the node saw in the answers
\* of that generation (or, under the control, the value of a proposal). A
\* member that does not serve refuses it. A heal that the old set chose
\* reaches the chain of the new set only through the close. A write of a record that the chain holds
\* writes the same value, since every write of heal k writes the one chosen
\* value.
Publish(m, k, v) ==
  /\ (IF Source = "chosen" THEN ChosenIn(k, v, gen[m])
      ELSE \E g \in {0, 1}, b \in Ballots : proposals[g][k][b] = v) = TRUE
  /\ chain' = [chain EXCEPT ![m][k] = IF Serves(m, gen[m]) THEN v ELSE @]
  /\ UNCHANGED <<gen, phase, promise, vote, proposals, votes, reports, carried, pbal, pgen, pvote>>

-----------------------------------------------------------------------------
(* The handover *)

Stop(m) ==
  /\ m \in M0 /\ gen[m] = 0 /\ phase[m] = "active"
  /\ phase' = [phase EXCEPT ![m] = "frozen"]
  /\ reports' = reports \cup {<<m, promise[m], vote[m], chain[m]>>}
  /\ UNCHANGED <<gen, promise, vote, chain, proposals, votes, carried, pbal, pgen, pvote>>

\* The chain of a set of reports, merged (each record is chosen, so two
\* records of one heal agree; the first one found stands for both).
MergeChains(S) ==
  [k \in Heals |-> IF \E r \in S : r[4][k] # None
                   THEN (CHOOSE r \in S : r[4][k] # None)[4][k]
                   ELSE None]

CloseStop(Q) ==
  /\ carried = None
  /\ Q \in Majorities(M0)
  /\ \A m \in Q : \E r \in reports : r[1] = m
  /\ LET R   == {r \in reports : r[1] \in Q}
         one == CHOOSE r \in R : TRUE
         ps  == [k \in Heals |-> Max({r[2][k] : r \in R})]
         vs  == [k \in Heals |-> HighestOf({r[3][k] : r \in R})]
     IN  carried' = CASE Carry = "votes" ->
                           [promise |-> ps, vote |-> vs, chain |-> MergeChains(R)]
                      [] Carry = "one" ->
                           [promise |-> one[2], vote |-> one[3], chain |-> MergeChains(R)]
                      [] Carry = "chain" ->
                           [promise |-> [k \in Heals |-> 0],
                            vote |-> [k \in Heals |-> NoVote],
                            chain |-> MergeChains(R)]
  /\ UNCHANGED <<gen, phase, promise, vote, chain, proposals, votes, reports, pbal, pgen, pvote>>

\* A member of M1 activates generation 1 with the successor state, merged
\* into what it holds.
Activate(m) ==
  /\ carried # None
  /\ m \in M1 /\ gen[m] = 0
  /\ gen' = [gen EXCEPT ![m] = 1]
  /\ phase' = [phase EXCEPT ![m] = "active"]
  /\ promise' = [promise EXCEPT ![m] = [k \in Heals |-> Up(@[k], carried.promise[k])]]
  /\ vote' = [vote EXCEPT ![m] = [k \in Heals |-> Higher(@[k], carried.vote[k])]]
  /\ chain' = [chain EXCEPT ![m] = [k \in Heals |->
                 IF @[k] # None THEN @[k] ELSE carried.chain[k]]]
  /\ UNCHANGED <<proposals, votes, reports, carried, pbal, pgen, pvote>>

Next ==
  \/ \E m \in Pool, k \in Heals, b \in Ballots : Promise(m, k, b) \/ Accept(m, k, b)
  \/ \E k \in Heals, b \in Ballots, g \in {0, 1} : Propose(k, b, g)
  \/ \E m \in Pool, k \in Heals : \E v \in Values(k) : Publish(m, k, v)
  \/ Handover /\ \E m \in Pool : Stop(m) \/ Activate(m)
  \/ Handover /\ \E Q \in SUBSET M0 : CloseStop(Q)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* What must hold *)

\* One value is chosen for each heal, in the two sets together.
ChosenOnce ==
  \A k \in Heals : \A v, w \in Values(k) : Chosen(k, v) /\ Chosen(k, w) => v = w

\* Every record of the chain is the chosen value of its heal.
ChainTrue ==
  \A m \in Pool, k \in Heals : chain[m][k] # None => Chosen(k, chain[m][k])

\* A chosen heal changes the set that the heal before it chose: the heals
\* are one sequence of sets.
Based ==
  \A k \in Heals \ {1} : \A v \in Values(k) :
    Chosen(k, v) => Chosen(k - 1, v[1])

\* Each vote is of a value of its heal, a frozen member is a member of the
\* old set, and an active member serves the set of its generation.
TypeOK ==
  /\ \A m \in Pool, k \in Heals :
       vote[m][k].bal > 0 => vote[m][k].val \in Values(k)
  /\ \A m \in Pool : phase[m] = "frozen" => m \in M0 /\ gen[m] = 0
  /\ \A m \in Pool : phase[m] = "active" => m \in Set(gen[m])

\* One value is voted at each ballot of each heal, in the two sets together.
OneValue ==
  \A x, y \in votes : x[2] = y[2] /\ x[3] = y[3] => x[4] = y[4]

Safe == TypeOK /\ ChosenOnce /\ ChainTrue /\ Based /\ OneValue

\* The close runs once (`close_stop` leaves the stopping phase of the
\* reconfigurer): the successor state never changes once it is closed. A
\* close that ran again over more reports could carry another state; the
\* model does not explore it.
CarriedOnce == [][carried # None => carried' = carried]_vars


\* Reach checks (each must be violated: the case is reached).
\* A heal that the old set chose is published by a member of the new set.
NoCarriedHeal ==
  ~ \E m \in M1 \ M0, k \in Heals :
      /\ gen[m] = 1 /\ chain[m][k] # None
      /\ \E b \in Ballots, Q \in Majorities(M0) :
           \A a \in Q : <<a, k, b, chain[m][k], 0>> \in votes
\* The new set chooses a heal over a vote that the close carried.
NoCarriedVote ==
  ~ \E k \in Heals : \E v \in Values(k), b \in Ballots :
      /\ \E a \in M0 : <<a, k, b, v, 0>> \in votes
      /\ \E b2 \in Ballots, Q \in Majorities(M1) :
           b2 > b /\ \A a \in Q : <<a, k, b2, v, 1>> \in votes
\* The old set chooses heal 1, and the new set chooses heal 2 on it.
NoHealOnCarried ==
  ~ \E v \in Values(2) :
      /\ \E b \in Ballots, Q \in Majorities(M0) : \A a \in Q : <<a, 1, b, v[1], 0>> \in votes
      /\ \E b \in Ballots, Q \in Majorities(M1) : \A a \in Q : <<a, 2, b, v, 1>> \in votes
\* Two heals are chosen, the second on the first.
NoTwoHeals ==
  ~ \E v \in Values(NH) : Chosen(NH, v)
=============================================================================
