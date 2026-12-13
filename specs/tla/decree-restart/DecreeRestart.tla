----------------------------- MODULE DecreeRestart ----------------------------
(***************************************************************************)
(* The ballot of the handover's decree across a restart of the owner that  *)
(* runs it, for #1229 (a stale `Stopped` reply reuses a decree ballot) and *)
(* rule 4 of #1766 (the owner keeps nothing on disk).                      *)
(*                                                                         *)
(* One owner runs the matchmaker set handover (`MatchmakerReconfigurer`).  *)
(* It sends `Stop` to the matchmakers of the old generation, counts the    *)
(* first `Stopped` of each member until a majority answered, and opens the *)
(* successor decree at round max(round, floor) + 1, where the floor is the *)
(* highest decree promise that the counted `Stopped` replies carry. Then   *)
(* it runs single-decree Paxos over the matchmakers (`decree.rs`). The     *)
(* node can restart: its volatile state is lost and a new incarnation      *)
(* starts the handover again, with another target.                         *)
(*                                                                         *)
(* A message is never lost from `msgs`, so a message can arrive late, two  *)
(* times, or never. A `Stopped` reply sent to an earlier incarnation can   *)
(* so reach a later one. The ballots of other nodes are not modelled: a    *)
(* ballot names its node, so they never equal a ballot of this node.       *)
(*                                                                         *)
(* As in the code, an acceptor promises again at an equal ballot           *)
(* (`acceptor.rs`), the proposer counts a `Promised` and an `Accepted` by  *)
(* sender and ballot, and an `Accepted` carries no value (`message.rs`):   *)
(* the proposer learns the value it proposed once a majority sent          *)
(* `Accepted` at its ballot.                                               *)
(*                                                                         *)
(* Constants:                                                              *)
(*   Bind   how a new incarnation avoids a ballot of an earlier one.       *)
(*          "run": the rule of #1766, rule 4. The owner keeps nothing on   *)
(*            disk. Each incarnation (a run of a controller task) draws an *)
(*            id that no earlier run had, and a decree ballot is the pair  *)
(*            <<round, id>>, ordered by round, then by id. A new run       *)
(*            starts from round 0 and can draw a lower id than an earlier  *)
(*            run: two runs never share a ballot all the same. Two         *)
(*            controllers at one time are two runs with two ids: this     *)
(*            model has one live proposer, and an earlier run acts only   *)
(*            through its messages in flight; many live proposers on      *)
(*            distinct ballots are `decree/`. The ids must be unique, also *)
(*            across controllers at one time (a random 64-bit draw).      *)
(*          "durable": the node writes its decree round to disk before it  *)
(*            sends the `Prepare` of that round, and a new incarnation     *)
(*            starts from it (`ReconfigurerReady::round`, the rule of the  *)
(*            code before #1766). Every run has the same id.               *)
(*          "none": a control, nothing ties a `Stopped` reply to an        *)
(*            incarnation, and every run has the same id. A new           *)
(*            incarnation counts the old replies and opens its decree at   *)
(*            a ballot that an earlier one used.                           *)
(*   NR     the highest round of a decree.                                 *)
(*   Restarts how many times the node may restart.                         *)
(*   Retries  TRUE: an incarnation may open its decree again at a higher   *)
(*            round. FALSE keeps the CI checks small.                      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Acceptors, Values, NR, Restarts, Retries, Quorums, Bind

ASSUME Bind \in {"run", "durable", "none"}
ASSUME Retries \in BOOLEAN
ASSUME \A Q, R \in Quorums : Q \cap R # {}

Rounds == 1..NR
None == "none"
Max(a, b) == IF a > b THEN a ELSE b

\* The ids that runs draw. With Bind = "run" each run draws one that no
\* earlier run had; else every run has id 1.
Ids == 1..(Restarts + 1)
\* A decree ballot: <<round, id>>. Zero is no ballot (no promise, no vote).
Ballots == Rounds \X Ids
Zero == <<0, 0>>
Less(a, b) == a[1] < b[1] \/ (a[1] = b[1] /\ a[2] < b[2])
LessEq(a, b) == Less(a, b) \/ a = b
MaxB(a, b) == IF Less(a, b) THEN b ELSE a

VARIABLES prom,    \* acceptor: the highest ballot it promised or voted at
          vbal,    \* acceptor: the ballot of its vote, Zero when it has none
          vval,    \* acceptor: the value of its vote
          msgs,    \* every message sent
          inc,     \* node: its incarnation
          id,      \* node, volatile: the id of this run
          used,    \* the ids that a run drew so far
          dround,  \* node, on disk: the decree round (Bind = "durable")
          round,   \* node, volatile: the last round this incarnation used
          phase,   \* node, volatile: "idle", "stop", "p1", "p2", "done"
          target,  \* node, volatile: the value it proposes
          acks,    \* node, volatile: the members whose `Stopped` counted
          floor,   \* node, volatile: the highest promise of those replies (a ballot)
          learned  \* the values a node learned as chosen

vars == <<prom, vbal, vval, msgs, inc, id, used, dround, round, phase, target, acks, floor, learned>>

Msg ==
  [type : {"stop"}, inc : 0..Restarts]
    \cup [type : {"stopped"}, acc : Acceptors, inc : 0..Restarts, prom : Ballots \cup {Zero}]
    \cup [type : {"1a"}, bal : Ballots]
    \cup [type : {"1b"}, acc : Acceptors, bal : Ballots, vbal : Ballots \cup {Zero}, vval : Values \cup {None}]
    \cup [type : {"2a"}, bal : Ballots, val : Values]
    \cup [type : {"2b"}, acc : Acceptors, bal : Ballots, val : Values]

TypeOK ==
  /\ prom \in [Acceptors -> Ballots \cup {Zero}]
  /\ vbal \in [Acceptors -> Ballots \cup {Zero}]
  /\ vval \in [Acceptors -> Values \cup {None}]
  /\ msgs \subseteq Msg
  /\ inc \in 0..Restarts
  /\ id \in (IF Bind = "run" THEN Ids ELSE {1})
  /\ used \subseteq Ids
  /\ id \in used
  /\ dround \in 0..NR
  /\ round \in 0..NR
  /\ phase \in {"idle", "stop", "p1", "p2", "done"}
  /\ target \in Values \cup {None}
  /\ acks \subseteq Acceptors
  /\ floor \in Ballots \cup {Zero}
  /\ learned \subseteq Values

Init ==
  /\ prom = [a \in Acceptors |-> Zero]
  /\ vbal = [a \in Acceptors |-> Zero]
  /\ vval = [a \in Acceptors |-> None]
  /\ msgs = {}
  /\ inc = 0
  /\ id \in (IF Bind = "run" THEN Ids ELSE {1})
  /\ used = {id}
  /\ dround = 0
  /\ round = 0
  /\ phase = "idle"
  /\ target = None
  /\ acks = {}
  /\ floor = Zero
  /\ learned = {}

Send(m) == msgs' = msgs \cup {m}
Acc == <<prom, vbal, vval>>

\* The node starts a handover that proposes v: it sends `Stop`.
Start(v) ==
  /\ phase = "idle"
  /\ phase' = "stop"
  /\ target' = v
  /\ acks' = {}
  /\ floor' = Zero
  /\ Send([type |-> "stop", inc |-> inc])
  /\ UNCHANGED <<prom, vbal, vval, inc, id, used, dround, round, learned>>

\* A matchmaker answers the `Stop` of incarnation i with its decree promise,
\* at any time after the `Stop` was sent.
\* The model sends one answer for each member and incarnation (the network
\* can still deliver it late, two times, or to a later incarnation): a
\* second answer to one incarnation is left out to keep the state space
\* small. The reconfigurer counts one answer of each member anyway.
Stopped(a) ==
  /\ \E i \in 0..inc :
       /\ [type |-> "stop", inc |-> i] \in msgs
       /\ ~\E m \in msgs : m.type = "stopped" /\ m.acc = a /\ m.inc = i
       /\ Send([type |-> "stopped", acc |-> a, inc |-> i, prom |-> prom[a]])
  /\ UNCHANGED <<prom, vbal, vval, inc, id, used, dround, round, phase, target, acks, floor, learned>>

\* The node counts the first `Stopped` of each member (`fold_stopping`).
FoldStopped ==
  /\ phase = "stop"
  /\ \E m \in msgs :
       /\ m.type = "stopped"
       /\ m.acc \notin acks
       /\ acks' = acks \cup {m.acc}
       /\ floor' = MaxB(floor, m.prom)
  /\ UNCHANGED <<prom, vbal, vval, msgs, inc, id, used, dround, round, phase, target, learned>>

\* The round from which a new decree opens: the volatile round, the round on
\* disk, and the round of the stop quorum's floor.
Base ==
  Max(IF Bind = "durable" THEN Max(round, dround) ELSE round, floor[1])

\* The ballot of this run at round r.
Bal(r) == <<r, id>>

\* A majority answered `Stop`: the decree opens at round Base + 1 and sends
\* its `Prepare`. With Bind = "durable" the round is on disk first.
Open ==
  /\ phase = "stop"
  /\ \E Q \in Quorums : Q \subseteq acks
  /\ Base + 1 \in Rounds
  /\ round' = Base + 1
  /\ dround' = IF Bind = "durable" THEN Base + 1 ELSE dround
  /\ phase' = "p1"
  /\ Send([type |-> "1a", bal |-> Bal(Base + 1)])
  /\ UNCHANGED <<prom, vbal, vval, inc, id, used, target, acks, floor, learned>>

\* A preempted decree opens again at a higher round (`abort`, then `start`:
\* within one incarnation the round only rises).
Retry ==
  /\ Retries
  /\ phase \in {"p1", "p2"}
  /\ phase' = "stop"
  /\ acks' = {}
  /\ floor' = Zero
  /\ Send([type |-> "stop", inc |-> inc])
  /\ UNCHANGED <<prom, vbal, vval, inc, id, used, dround, round, target, learned>>

\* A matchmaker promises ballot b, or promises it again, and reports its vote.
Promise(a, b) ==
  /\ [type |-> "1a", bal |-> b] \in msgs
  /\ LessEq(prom[a], b)
  /\ prom' = [prom EXCEPT ![a] = b]
  /\ Send([type |-> "1b", acc |-> a, bal |-> b, vbal |-> vbal[a], vval |-> vval[a]])
  /\ UNCHANGED <<vbal, vval, inc, id, used, dround, round, phase, target, acks, floor, learned>>

\* The value Phase 1 selects from the promises S (P2c), else the target.
Selected(S) ==
  LET rep == {m \in S : m.vbal # Zero}
      top == CHOOSE m \in rep : \A n \in rep : LessEq(n.vbal, m.vbal)
  IN IF rep = {} THEN target ELSE top.vval

\* Phase 1 closes on one promise of each member of a majority, any promise
\* at the round of this decree (the code counts them by sender and ballot),
\* and Phase 2 sends `Accept`.
Propose ==
  /\ phase = "p1"
  \* S can hold two promises of one member at this round (the code keeps
  \* one): each is a promise at the round, so P2c holds for the highest
  \* vote among all of them.
  /\ \E S \in SUBSET {m \in msgs : m.type = "1b" /\ m.bal = Bal(round)} :
       /\ \E Q \in Quorums : Q = {m.acc : m \in S}
       /\ target' = Selected(S)
       /\ Send([type |-> "2a", bal |-> Bal(round), val |-> Selected(S)])
  /\ phase' = "p2"
  /\ UNCHANGED <<prom, vbal, vval, inc, id, used, dround, round, acks, floor, learned>>

\* A matchmaker votes for the value of an `Accept` at round b. A vote for a
\* second value at one round is the assertion of `acceptor.rs`; the model
\* lets it happen so that `OneValuePerRound` reports it. A second vote for
\* the same value at b is a stutter while a round has one value.
Accept(a, b) ==
  /\ LessEq(prom[a], b)
  /\ \E m \in msgs :
       /\ m.type = "2a" /\ m.bal = b
       /\ prom' = [prom EXCEPT ![a] = b]
       /\ vbal' = [vbal EXCEPT ![a] = b]
       /\ vval' = [vval EXCEPT ![a] = m.val]
       /\ Send([type |-> "2b", acc |-> a, bal |-> b, val |-> m.val])
  /\ UNCHANGED <<inc, id, used, dround, round, phase, target, acks, floor, learned>>

\* A majority sent `Accepted` at the round of this decree: the node learns
\* its own value. `Accepted` carries no value, so a vote for another value
\* at this round counts too.
\* The node counts `Accepted` only once its Phase 2 is open: a vote at
\* round can be a stale vote of an earlier incarnation, which the code never
\* counts before Phase 2 (`DoneFromP2`).
Learn ==
  /\ phase = "p2"
  /\ \E Q \in Quorums : \A a \in Q : \E m \in msgs :
       m.type = "2b" /\ m.acc = a /\ m.bal = Bal(round)
  /\ learned' = learned \cup {target}
  /\ phase' = "done"
  /\ UNCHANGED <<prom, vbal, vval, msgs, inc, id, used, dround, round, target, acks, floor>>

\* The node restarts: its volatile state is gone, its disk stays. With
\* Bind = "run" the new run draws an id that no run had (any one, lower or
\* higher); else it keeps id 1.
Restart ==
  /\ inc < Restarts
  /\ inc' = inc + 1
  /\ IF Bind = "run"
     THEN \E i \in Ids \ used : id' = i /\ used' = used \cup {i}
     ELSE UNCHANGED <<id, used>>
  /\ round' = 0
  /\ phase' = "idle"
  /\ target' = None
  /\ acks' = {}
  /\ floor' = Zero
  /\ UNCHANGED <<prom, vbal, vval, msgs, dround, learned>>

Next ==
  \/ \E v \in Values : Start(v)
  \/ \E a \in Acceptors : Stopped(a)
  \/ FoldStopped \/ Open \/ Retry \/ Propose \/ Learn \/ Restart
  \/ \E a \in Acceptors, b \in Ballots : Promise(a, b) \/ Accept(a, b)

Spec == Init /\ [][Next]_vars

\* A value is chosen once a majority voted for it at one round.
ChosenAt(b, v) == \E Q \in Quorums : \A a \in Q : [type |-> "2b", acc |-> a, bal |-> b, val |-> v] \in msgs
Chosen(v) == \E b \in Ballots : ChosenAt(b, v)

\* Safety: one successor is chosen, and a node learns only that one.
Agreement == \A v, w \in Values : Chosen(v) /\ Chosen(w) => v = w
LearnOnlyChosen == \A v \in learned : Chosen(v)

\* One ballot, one value: no two votes of one ballot differ. A break is the
\* panic of `proposer.rs` (two Phase-1 reports of one ballot) or of
\* `acceptor.rs` (an `Accept` of a second value at a voted ballot).
OneValuePerRound ==
  \A m, n \in msgs :
    (m.type = "2b" /\ n.type = "2b" /\ m.bal = n.bal) => m.val = n.val

\* A matchmaker answers only a request that a node sent: a `Stopped`
\* answers a `Stop` of its incarnation, and a promise answers a `Prepare`
\* of its round. The floor that a reply carries so comes from the rounds
\* of this node.
Asked ==
  /\ \A m \in msgs : m.type = "stopped" => [type |-> "stop", inc |-> m.inc] \in msgs
  /\ \A m \in msgs : m.type = "1b" => [type |-> "1a", bal |-> m.bal] \in msgs

\* The stop quorum: the node counts replies in phase "stop" only, one
\* reply of each member, and clears them as it starts a stop again. A
\* reply counted twice could only raise the floor, but it is not the
\* code's count.
FoldOnce ==
  [][\/ acks' = {} /\ floor' = Zero
     \/ phase = "stop" /\ acks' # acks
     \/ UNCHANGED <<acks, floor>>]_vars

\* The node learns only from Phase 2: the code has no tally of `Accepted`
\* before its Phase 2 opens.
DoneFromP2 == [][phase' = "done" /\ phase # "done" => phase = "p2"]_vars

\* Reachability controls: each must be violated.
NoLearn == learned = {}
NoLearnAfterRestart == ~(inc > 0 /\ learned # {})
\* Two runs with two ids vote two values at one round: the case of #1229
\* that `run` must see, with ballots kept apart by the ids.
NoTwoIds ==
  ~ \E m, n \in msgs :
      /\ m.type = "2b" /\ n.type = "2b"
      /\ m.bal[1] = n.bal[1] /\ m.bal[2] # n.bal[2] /\ m.val # n.val
=============================================================================
