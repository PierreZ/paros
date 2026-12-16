-------------------------------- MODULE Reads --------------------------------
(* Leaderless quorum reads on Matchmaker MultiPaxos, for #1016 (model of     *)
(* leaderless reads): the matchmaking phase, Phase 1 over every prior       *)
(* configuration, Phase 2, the acks to the clients and one leaderless read. *)
(* The Phase-1 bypass of #579 (zero-stall reconfiguration), which the core  *)
(* does not build, left the model with `zero-stall/` (at commit 3a02fe0f).  *)
(*                                                                           *)
(* A reader asks a Phase-1 quorum of the configuration of its read basis for *)
(* vote watermarks. It serves the read at the maximum of the watermarks and  *)
(* the fence of the basis (`paros-consensus`, `quorum_read.rs`). The code   *)
(* reads only through client readers (`Clients`, `reader.rs`); a reader at *)
(* an acceptor or a replica (`Readers`) is the wider case, with the gates   *)
(* `Learner` and `ReaderGate` that such a reader needs.                     *)
(*                                                                           *)
(* Owner : the owner of each ballot.                                         *)
(* Basis : "won"    = a node learns its read basis only from a leadership    *)
(*                    that won its ballot (#260).                            *)
(*         "belief" = the basis is the configuration of the ballot that the  *)
(*                    node promised, with no fence (the bug that #260 fixed).*)
(* Fence : what a `PreReadAck` carries; an answer above the basis ends the  *)
(*         read (#1099 (rework 1.10)).                                       *)
(*   "promise" = the higher of the promise and the belief ballot of the      *)
(*               acceptor (`wire_read_fence`, the code since PR #1074).      *)
(*   "belief"  = the belief ballot alone (`acceptors_since`, the code before *)
(*               PR #1074): a control.                                       *)
(*   "none"    = no ballot: a control.                                       *)
(* Laggers : the acceptors that can ignore the configuration of a ballot    *)
(*         that they promise or accept, because their pool does not hold     *)
(*         each node of it yet (`learn_config`). The promise moves all the   *)
(*         same.                                                             *)
(* Restarters : the acceptors that can restart. The promise and the votes   *)
(*         of an acceptor are durable. Its belief is volatile: it goes back  *)
(*         to the bootstrap, bound to no ballot, and the node did not hear   *)
(*         what is in force (the node of today keeps its stored              *)
(*         configuration; this model keeps the older, weaker case). A reader *)
(*         also forgets its read basis and its open read.                    *)
(*         Every acceptor answers a `PreRead`, a rebooted one too, as in      *)
(*         SRSM §3.4 (`on_pre_read`): the answer carries the durable promise. *)
(* Learner : the options of #890 (learner above the leader). A reader can   *)
(*           campaign with a stale belief: it promises its own ballot, the   *)
(*           matchmakers refuse the campaign, and it sends no Prepare.       *)
(*   "off"    = no such campaign.                                            *)
(*   "strict" = a node whose promise is above a leadership never takes it as *)
(*              its read basis, and with ReaderGate = "promise" opens and    *)
(*              serves no read on it (the code before option (b)).           *)
(*   "own"    = option (b): a node takes the                                 *)
(*              basis when the only promise above it is its own abandoned    *)
(*              campaign.                                                    *)
(*   "any"    = a node ignores its promise for the read basis.               *)
(*   Option (a), the leader campaigns above the promise, adds no rule to the *)
(*   model: it is one more ordinary campaign.                                *)
(* ReaderGate : what gates the reader itself, to open and to serve a read   *)
(*         (#1228 (stale read by a lagging reader)).                         *)
(*   "promise" = the rule `Below`: the promise of the reader, on the read    *)
(*               fence.                                                      *)
(*   "belief"  = the belief ballot of the reader alone, and the reader       *)
(*               counts its own answer with no fence (the code before the    *)
(*               fix of #1228): a control.                                   *)
(*                                                                           *)
(* Quorums : the quorum system is a parameter (#1102 (rework 1.13)). Each   *)
(*           configuration c has its Phase-1 quorums Q1s[c], its Phase-2     *)
(*           quorums Q2s[c], and the sets of acceptors that a reader asks,   *)
(*           Targets[c]: the whole membership under a majority, one row on  *)
(*           the grid (`row_of`). A read                                     *)
(*           completes on a Phase-1 quorum of the answers. `MC.tla` builds   *)
(*           the grids with `Grid.tla` (`specs/tla/grid/`).                  *)
(* Seal  : "quorum" = Phase 1 takes a Phase-1 quorum of each prior           *)
(*                    configuration (the code).                              *)
(*         "reads"  = Phase 1 also takes one promise in each read target   *)
(*                    of each prior configuration, so each row hears of the  *)
(*                    campaign (decision 31, #1209).                         *)
(*         "others" = the rule of the code (#1209): as "reads", but not for  *)
(*                    a prior configuration equal to the ballot's own one.   *)
(*                    A column of that configuration chooses at b, and each  *)
(*                    of its rows meets that column already.                 *)
(*                                                                           *)
(* ReadAgain : TRUE = a client gets the answer of a served read, and a     *)
(*         second read can start: `ReadSeesAcked` then also orders reads.    *)
(*                                                                           *)
(* Replicas : the readers that are read replicas (`replica_node.rs`), not   *)
(*         acceptors. A replica has no promise: it learns its read basis     *)
(*         only from the beat of a leadership that won, it may hear a late   *)
(*         beat of an older one, and nothing of its own gates its read. A    *)
(*         replica restart forgets its basis and its open read, and its next *)
(*         basis can be the late beat of an old leadership: a stale basis.   *)
(*         Only the answers of the acceptors end a read on a stale basis.    *)
(*                                                                           *)
(* Clients : the readers that are clients (Compartmentalized Paxos §3.4,   *)
(*         `reader.rs`): no acceptor, no replica. A client takes its read    *)
(*         basis from a replica's answer, so any basis that a won          *)
(*         leadership put in force, an old one too, at any time. Nothing   *)
(*         of its own ends its read: only the answers of the acceptors do. *)
(*         A replica serves the read once its prefix covers the index.     *)
(*                                                                           *)
(* Fill : TRUE = a leader that won proposes a `Noop` into each free slot up *)
(*         to the vote watermark of a member of its configuration            *)
(*         (`fill_to_watermark`, the code). An orphan vote of an earlier     *)
(*         ballot, outside the promise quorum, is then chosen on an idle     *)
(*         log. FALSE = a control: only the recovery and the clients propose.*)
(*                                                                           *)
(* Report : how the leader hears the vote watermark of a member, for the   *)
(*         fill (#1709 (orphan vote blocks reads)).                          *)
(*   "ack" = a member reports it on its beat ack (`BeatAck`, the             *)
(*           `watermark` of `HeartbeatAck`, the code): the leader fills up   *)
(*           to the highest watermark that it heard.                         *)
(*   "any" = the leader knows the watermark of each member with no message. *)
(*           Each watermark that a beat ack reports is one that the member   *)
(*           holds then, and a watermark only grows, so each fill that       *)
(*           "ack" allows, "any" allows too. The safety checks use "any",    *)
(*           with no variable to grow the state.                             *)
(*   The leader of the model runs no read, so without the ack it hears no   *)
(*   watermark of a member: that control is `Fill = FALSE`.                  *)
(*                                                                           *)
(* LiveLeader : TRUE = `LiveSpec` makes the campaign of the last ballot     *)
(*         fair: it registers, wins, proposes again each slot that its       *)
(*         Phase 1 reported, fills (with `Fill`), and its configuration      *)
(*         accepts each of its proposals. A client write is never fair.      *)
(*         FALSE = a control: no leader finishes the slots.                  *)
(*                                                                           *)
(* A read expires (`ReadExpire`, `READ_TTL_TICKS` in the code): it ends at   *)
(* any time and returns nothing. The step is not fair, so a liveness check  *)
(* does not rest on it.                                                      *)
(*                                                                           *)
(* Not in the model: GC watermarks, matchmaker generations, the replicas    *)
(* that only apply (the read replica is `Replicas`), an acceptor that loses  *)
(* its disk.                                                                 *)
EXTENDS Naturals, FiniteSets

CONSTANTS Acceptors, Matchmakers, Configs, Values, Slots, NB, Owner,
          Readers, Basis, Fence, Laggers, Restarters, Fill, Learner, Q1s, Q2s,
          Targets, Seal, ReaderGate, ReadAgain, LiveLeader, Replicas, Report, Clients

ASSUME Seal \in {"quorum", "reads", "others"}
ASSUME ReaderGate \in {"promise", "belief"}
ASSUME Fence \in {"promise", "belief", "none"}
ASSUME Laggers \cup Restarters \subseteq Acceptors
ASSUME Fill \in BOOLEAN
ASSUME ReadAgain \in BOOLEAN
ASSUME LiveLeader \in BOOLEAN
ASSUME Report \in {"ack", "any"}
\* A read replica is a reader and no acceptor, and learns its basis from a beat.
ASSUME Replicas \subseteq Readers /\ Replicas \cap Acceptors = {}
ASSUME Replicas # {} => Basis = "won"
\* A client reader is no acceptor and no replica, and reads on a won basis.
ASSUME Clients \subseteq Readers /\ Clients \cap (Acceptors \cup Replicas) = {}
ASSUME Clients # {} => Basis = "won" /\ Learner = "off"
\* A read replica never campaigns: the learner options are for acceptors.
ASSUME Replicas # {} => Learner = "off"
\* Paxos safety rests on this: every Phase-1 quorum meets every Phase-2 quorum.
ASSUME \A c \in Configs : \A P \in Q1s[c], C \in Q2s[c] : P \cap C # {}
\* A reader asks a set that can hold a Phase-1 quorum.
ASSUME \A c \in Configs : \A T \in Targets[c] : \E P \in Q1s[c] : P \subseteq T

Ballots == 1..NB
Free    == "free"
\* The value of a gap fill (`Control::Noop`). No client writes it.
Noop    == "noop"
ASSUME Noop \notin Values /\ Free \notin Values
AllValues == Values \cup {Noop}

VARIABLES status,    \* ballot -> "matching" | "matched" | "leading" | "abandoned"
          cfgOf,     \* ballot -> its configuration
          reg,       \* matchmaker -> set of <<ballot, config>>
          replied,   \* ballot -> matchmakers that answered its registration
          hist,      \* ballot -> union of the histories in those answers
          promised,  \* acceptor -> ballot
          votes,     \* set of <<acceptor, slot, ballot, value>>
          promises,  \* set of <<acceptor, ballot, votes of the acceptor then>>
          safe,      \* ballot -> slot -> Free | the one value allowed
          proposals, \* set of <<ballot, slot, value>>
          acked,     \* slots that a leader reported as decided to a client
          basis,     \* reader -> <<ballot, fence>> of its read basis (ballot 0: none)
          rd,        \* the one read of the model
          own,       \* reader -> the ballot of its own abandoned campaign (0: none)
          since,     \* acceptor -> the ballot of the configuration it believes
          heard,     \* acceptor -> TRUE when its belief is one it heard
          returned,  \* the slots that a read which ended returned to its client
          told       \* ballot -> the highest vote watermark that a beat ack told its leader

vars == <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe, proposals,
          acked, basis, rd, own, since, heard, returned, told>>

NoRead == [state |-> "none", node |-> CHOOSE n \in Readers : TRUE, b |-> 0, fence |-> 0,
           snap |-> {}, to |-> {}, answers |-> {}, index |-> 0]

\* Each ballot has one configuration, selected by its owner. The selection is
\* local to the owner, thus the model makes it in the initial state. A ballot
\* that no matchmaker registers is a ballot that was never used.
Init == /\ status = [b \in Ballots |-> "matching"]
        /\ cfgOf \in [Ballots -> Configs]
        /\ reg = [m \in Matchmakers |-> {}]
        /\ replied = [b \in Ballots |-> {}]
        /\ hist = [b \in Ballots |-> {}]
        /\ promised = [a \in Acceptors |-> 0]
        /\ votes = {}
        /\ promises = {}
        /\ safe = [b \in Ballots |-> [s \in Slots |-> Free]]
        /\ proposals = {}
        /\ acked = {}
        /\ basis = [n \in Readers |-> <<0, 0>>]
        /\ rd = NoRead
        /\ own = [n \in Readers |-> 0]
        \* The model starts after each acceptor heard the first configuration.
        /\ since = [a \in Acceptors |-> 0]
        /\ heard = [a \in Acceptors |-> TRUE]
        /\ returned = {}
        /\ told = [b \in Ballots |-> 0]

\* Matchmaker m registers b if it holds no ballot at or above b, and answers
\* with what it held.
\* No guard on m \notin replied[b]: once m registered b, reg[m] holds b and
\* the next guard fails.
Register(b, m) ==
    /\ status[b] = "matching"
    /\ \A r \in reg[m] : r[1] < b
    /\ reg' = [reg EXCEPT ![m] = @ \cup {<<b, cfgOf[b]>>}]
    /\ replied' = [replied EXCEPT ![b] = @ \cup {m}]
    /\ hist' = [hist EXCEPT ![b] = @ \cup reg[m]]
    /\ UNCHANGED <<status, cfgOf, promised, votes, promises, safe, proposals, acked, basis, rd, own, since, heard, returned, told>>

MatchDone(b) ==
    /\ status[b] = "matching"
    /\ 2 * Cardinality(replied[b]) > Cardinality(Matchmakers)
    /\ status' = [status EXCEPT ![b] = "matched"]
    /\ UNCHANGED <<cfgOf, reg, replied, hist, promised, votes, promises, safe, proposals, acked, basis, rd, own, since, heard, returned, told>>

PriorCfgs(b) == {r[2] : r \in hist[b]}

\* Acceptor a follows ballot b (a Prepare that it promised, an Accept that it
\* took): it learns the configuration of b when b is above its belief
\* (`learn_config`). A lagger can ignore that configuration, and its belief
\* stays where it was.
Learn(a, b) ==
    \/ /\ b > since[a]
       /\ since' = [since EXCEPT ![a] = b]
       /\ heard' = [heard EXCEPT ![a] = TRUE]
    \/ /\ b <= since[a] \/ a \in Laggers
       /\ UNCHANGED <<since, heard, returned, told>>

\* Acceptor a promises b and reports its votes. The owner of b sends a
\* Prepare once its campaign matched (PromiseMatched).
Promise(a, b) ==
    /\ status[b] \in {"matched", "leading"}
    /\ a \in UNION PriorCfgs(b)
    /\ promised[a] <= b
    /\ ~ \E p \in promises : p[1] = a /\ p[2] = b
    /\ promised' = [promised EXCEPT ![a] = b]
    /\ promises' = promises \cup
          {<<a, b, {<<w[2], w[3], w[4]>> : w \in {x \in votes : x[1] = a}}>>}
    /\ Learn(a, b)
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, votes, safe, proposals, acked, basis, rd, own, returned, told>>

PromisedAt(b) == {p[1] : p \in {q \in promises : q[2] = b}}

\* A promise quorum of EVERY prior configuration. With Seal = "reads", also
\* one promise in each read target of each; with Seal = "others", of each
\* that is not the configuration of b.
SealsReads(b, c) ==
    \/ Seal = "reads"
    \/ Seal = "others" /\ c # cfgOf[b]

Covered(b) ==
    \A c \in PriorCfgs(b) :
        /\ \E Q \in Q1s[c] : Q \subseteq PromisedAt(b)
        /\ SealsReads(b, c) => \A T \in Targets[c] : T \cap PromisedAt(b) # {}

Reports(b) == UNION {p[3] : p \in {q \in promises : q[2] = b}}

\* The value of the highest vote below b that a promise reports, or Free.
SafeAt(b, s) ==
    LET R == {r \in Reports(b) : r[1] = s /\ r[2] < b}
    IN  IF R = {} THEN Free
        ELSE (CHOOSE r \in R : \A x \in R : x[2] <= r[2])[3]

\* The normal path: a full Phase 1.
Phase1Done(b) ==
    /\ status[b] = "matched"
    /\ Covered(b)
    /\ status' = [status EXCEPT ![b] = "leading"]
    /\ safe' = [safe EXCEPT ![b] = [s \in Slots |-> SafeAt(b, s)]]
    /\ UNCHANGED <<cfgOf, reg, replied, hist, promised, votes, promises, proposals, acked, basis, rd, own, since, heard, returned, told>>

Propose(b, s, v) ==
    /\ status[b] = "leading"
    /\ ~ \E p \in proposals : p[1] = b /\ p[2] = s
    /\ safe[b][s] = Free \/ safe[b][s] = v
    /\ proposals' = proposals \cup {<<b, s, v>>}
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe, acked, basis, rd, own, since, heard, returned, told>>

\* A second Accept of the same round adds no vote. It lets a lagging acceptor
\* learn the configuration of b, as a resent Accept does. `Next` takes the
\* round from `proposals`.
Accept(a, b, s, v) ==
    /\ a \in cfgOf[b]
    /\ promised[a] <= b
    /\ promised' = [promised EXCEPT ![a] = b]
    /\ votes' = votes \cup {<<a, s, b, v>>}
    /\ Learn(a, b)
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promises, safe, proposals, acked, basis, rd, own, returned, told>>

\* ---------------------------------------------------------------------------
\* The acks and the read.

Max(S) == CHOOSE x \in S : \A y \in S : y <= x

\* Reader n campaigns at b with a stale belief. It promises b, the matchmakers
\* refuse the campaign, and no acceptor gets a Prepare for b. `Next` bounds
\* each reader to one such campaign, to keep the checks small.
OwnCampaign(n, b) ==
    /\ status[b] = "matching"
    /\ promised[n] < b
    /\ status' = [status EXCEPT ![b] = "abandoned"]
    /\ promised' = [promised EXCEPT ![n] = b]
    /\ own' = [own EXCEPT ![n] = b]
    /\ UNCHANGED <<cfgOf, reg, replied, hist, votes, promises, safe, proposals, acked,
                   basis, rd, since, heard, returned, told>>

\* The promise of reader n does not stop a read basis at ballot b.
\* A read replica and a client have no promise.
Below(n, b) ==
    IF n \in Replicas \cup Clients THEN TRUE
    ELSE \/ promised[n] <= b
         \/ Learner = "any"
         \/ Learner = "own" /\ promised[n] = own[n] /\ n \notin cfgOf[b]

\* The leader of b tells a client that slot s is decided: a Phase-2 quorum
\* at b chose the slot. It may tell it late, after a later ballot won. A
\* second ack of s changes nothing. A ballot with votes won its Phase 1, so
\* each prior configuration has a Phase-1 quorum of its promises.
Ack(b, s) ==
    /\ \E v \in AllValues : \E Q \in Q2s[cfgOf[b]] : \A a \in Q : <<a, s, b, v>> \in votes
    /\ acked' = acked \cup {s}
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, basis, rd, own, since, heard, returned, told>>

\* Everything that an earlier configuration chose is at or below the fence of
\* b: the slots that the Phase 1 of b recovered.
FenceOf(b) == Max({s \in Slots : safe[b][s] # Free} \cup {0})

\* "won": reader n hears a leadership that won b (its beat can be late, thus
\* a ballot that its owner already left counts too). A client takes the basis
\* that a replica answers, which can be older than the one it holds.
\* With Basis = "belief" nothing reads `basis`, so the step needs no guard
\* on Basis.
LearnBasis(n, b) ==
    /\ status[b] = "leading"
    /\ Below(n, b)
    /\ b > basis[n][1] \/ (n \in Clients /\ b # basis[n][1])
    /\ basis' = [basis EXCEPT ![n] = <<b, FenceOf(b)>>]
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, rd, own, since, heard, returned, told>>

\* The gate of reader n to open, keep and serve a read on a basis at b.
ReadGate(n, b) ==
    IF n \in Replicas \cup Clients THEN TRUE
    ELSE IF ReaderGate = "promise" THEN Below(n, b) ELSE since[n] <= b

BasisOf(n) == IF Basis = "won" THEN basis[n] ELSE <<promised[n], 0>>

\* Reader n opens a read and asks one read target of the basis configuration.
\* A node whose promise is above its basis opens none.
ReadStart(n) ==
    /\ rd.state = "none"
    /\ BasisOf(n)[1] > 0
    /\ ReadGate(n, BasisOf(n)[1])
    /\ \E T \in Targets[cfgOf[BasisOf(n)[1]]] :
          rd' = [state |-> "open", node |-> n, b |-> BasisOf(n)[1], fence |-> BasisOf(n)[2],
                 snap |-> acked \cup returned, to |-> T, answers |-> {}, index |-> 0]
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, basis, own, since, heard, returned, told>>

Watermark(a) == Max({w[2] : w \in {x \in votes : x[1] = a}} \cup {0})

\* The ballot that the answer of acceptor a carries (`wire_read_fence`).
AckFence(a) ==
    CASE Fence = "promise" -> IF promised[a] > since[a] THEN promised[a] ELSE since[a]
      [] Fence = "belief"  -> since[a]
      [] Fence = "none"    -> 0

\* Acceptor a answers the PreRead with its vote watermark and its fence. An
\* answer above the basis ends the read. Every acceptor answers, one that
\* did not hear since its restart too (SRSM §3.4). The reader answers itself
\* too; under ReaderGate = "belief" its own answer carries no fence.
PreReadAck(a) ==
    /\ rd.state = "open"
    /\ a \in rd.to
    /\ ~ \E x \in rd.answers : x[1] = a
    /\ rd' = IF AckFence(a) > rd.b /\ ~ (ReaderGate = "belief" /\ a = rd.node)
             THEN NoRead
             ELSE [rd EXCEPT !.answers = @ \cup {<<a, Watermark(a)>>}]
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, basis, own, since, heard, returned, told>>

\* The reader learns a newer configuration: it ends its open read.
ReadAbandon ==
    /\ rd.state = "open"
    /\ rd.node \notin Clients
    /\ BasisOf(rd.node)[1] # rd.b \/ ~ ReadGate(rd.node, rd.b)
    /\ rd' = NoRead
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, basis, own, since, heard, returned, told>>

\* The answers are a Phase-1 quorum of the basis configuration, and the
\* prefix of the reader covers the index.
ReadServe ==
    /\ rd.state = "open"
    /\ rd.node \in Clients \/ BasisOf(rd.node)[1] = rd.b
    /\ ReadGate(rd.node, rd.b)
    /\ \E Q \in Q1s[cfgOf[rd.b]] : Q \subseteq {x[1] : x \in rd.answers}
    /\ LET i == Max({x[2] : x \in rd.answers} \cup {rd.fence})
       IN  /\ \A s \in Slots : s <= i =>
                  \E v \in AllValues : \E b \in Ballots :
                      \E Q \in Q2s[cfgOf[b]] : \A a \in Q : <<a, s, b, v>> \in votes
           /\ rd' = [rd EXCEPT !.state = "done", !.index = i]
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, basis, own, since, heard, returned, told>>

\* Member a of the configuration of b acks a beat of the leader of b
\* (`on_heartbeat`): its promise is at or below b. The ack carries its vote
\* watermark, and the leader keeps the highest (`on_heartbeat_ack`). Only
\* with Report = "ack".
BeatAck(a, b) ==
    /\ Report = "ack"
    /\ status[b] = "leading"
    /\ a \in cfgOf[b]
    /\ promised[a] <= b
    /\ Watermark(a) > told[b]
    /\ told' = [told EXCEPT ![b] = Watermark(a)]
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, basis, rd, own, since, heard, returned>>

\* The watermark that the leader of b knows reaches s (Report).
Heard(b, s) ==
    IF Report = "ack" THEN told[b] >= s ELSE \E a \in cfgOf[b] : Watermark(a) >= s

\* The leader of b fills slot s with a Noop (`fill_to_watermark`): its
\* Phase 1 is done, it has not proposed s, the Phase 1 reported nothing
\* there, and it heard a watermark of a member at s or above (Report). The
\* fill is an ordinary proposal at a free slot.
FillNoop(b, s) ==
    /\ Fill
    /\ status[b] = "leading"
    /\ ~ \E p \in proposals : p[1] = b /\ p[2] = s
    /\ safe[b][s] = Free
    /\ Heard(b, s)
    /\ proposals' = proposals \cup {<<b, s, Noop>>}
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe, acked,
                   basis, rd, own, since, heard, returned, told>>

\* The open read expires (`READ_TTL_TICKS`): it returns nothing, and the
\* client may ask again.
ReadExpire ==
    /\ rd.state = "open"
    /\ rd' = NoRead
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, basis, own, since, heard, returned, told>>

\* Acceptor a restarts. The promise and the votes are durable; the belief,
\* the read basis and the open read of a reader are not.
Restart(a) ==
    /\ a \in Restarters
    /\ since' = [since EXCEPT ![a] = 0]
    /\ heard' = [heard EXCEPT ![a] = FALSE]
    /\ basis' = IF a \in Readers THEN [basis EXCEPT ![a] = <<0, 0>>] ELSE basis
    /\ rd' = IF rd.state # "none" /\ rd.node = a THEN NoRead ELSE rd
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, own, returned, told>>

\* Read replica or client n restarts: its read basis and its open read are
\* volatile.
ReplicaRestart(n) ==
    /\ basis' = [basis EXCEPT ![n] = <<0, 0>>]
    /\ rd' = IF rd.state # "none" /\ rd.node = n THEN NoRead ELSE rd
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, own, since, heard, returned, told>>

\* The membership probe of a node that did not hear: a matchmaker majority
\* answers, and the node adopts the configuration of the highest ballot that
\* the answers hold. Each ballot that an acceptor promised or accepted was
\* registered at a matchmaker majority first, thus the probe binds the belief
\* at or above it.
Probe(a) ==
    /\ ~ heard[a]
    /\ \E M \in SUBSET Matchmakers :
          /\ 2 * Cardinality(M) > Cardinality(Matchmakers)
          /\ since' = [since EXCEPT ![a] = Max({r[1] : r \in UNION {reg[m] : m \in M}} \cup {0})]
    /\ heard' = [heard EXCEPT ![a] = TRUE]
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, basis, rd, own, returned, told>>

\* With ReadAgain, the client of a served read gets its answer: the slots at
\* or below the index are what it observed, and the reader can open another
\* read.
\* No guard on a served read: an open read has index 0 and the slots start
\* at 1, so closing it returns nothing and ends it, as ReadAbandon does.
ReadClose ==
    /\ returned' = returned \cup {s \in Slots : s <= rd.index}
    /\ rd' = NoRead
    /\ UNCHANGED <<status, cfgOf, reg, replied, hist, promised, votes, promises, safe,
                   proposals, acked, basis, own, since, heard, told>>

Next ==
    \/ \E b \in Ballots, m \in Matchmakers : Register(b, m)
    \/ \E b \in Ballots : MatchDone(b) \/ Phase1Done(b)
    \/ \E a \in Acceptors, b \in Ballots : Promise(a, b)
    \* A client value, or the value that the Phase 1 of b reported (a Noop too).
    \/ \E b \in Ballots, s \in Slots : \E v \in Values \cup ({safe[b][s]} \ {Free}) : Propose(b, s, v)
    \/ \E b \in Ballots, s \in Slots : FillNoop(b, s)
    \/ \E a \in Acceptors, b \in Ballots : BeatAck(a, b)
    \/ \E a \in Acceptors, p \in proposals : Accept(a, p[1], p[2], p[3])
    \/ \E b \in Ballots, s \in Slots : Ack(b, s)
    \/ \E n \in Readers, b \in Ballots : LearnBasis(n, b)
    \/ \E n \in Readers : ReadStart(n)
    \/ \E n \in Replicas \cup Clients : ReplicaRestart(n)
    \* The switches Learner and ReadAgain take or leave whole steps here.
    \/ Learner # "off" /\ \E n \in Readers, b \in Ballots : own[n] = 0 /\ OwnCampaign(n, b)
    \/ \E a \in Acceptors : PreReadAck(a)
    \/ \E a \in Acceptors : Restart(a) \/ Probe(a)
    \/ ReadAbandon \/ ReadServe \/ ReadExpire
    \/ ReadAgain /\ ReadClose

Spec == Init /\ [][Next]_vars

\* The read steps are fair: each asked acceptor answers, a node that did not
\* hear probes, and an open read is served or abandoned. With LiveLeader, the
\* campaign of the last ballot is fair too: it registers and wins, it
\* proposes again each slot that its Phase 1 reported (the recovery), it
\* fills with `Fill`, each member acks its beats (with Report = "ack"),
\* and each member of its configuration accepts each of
\* its proposals. A client write is not fair: on an idle log, only the
\* recovery and the fill propose. Without LiveLeader, no leader finishes a
\* slot that only a minority voted (a control). Restarts and the expiry are
\* not fair.
LiveSpec ==
    /\ Spec
    /\ \A a \in Acceptors : WF_vars(PreReadAck(a)) /\ WF_vars(Probe(a))
    /\ WF_vars(ReadServe) /\ WF_vars(ReadAbandon)
    /\ LiveLeader =>
          /\ \A m \in Matchmakers : WF_vars(Register(NB, m))
          /\ WF_vars(MatchDone(NB)) /\ WF_vars(Phase1Done(NB))
          /\ \A a \in Acceptors : WF_vars(Promise(a, NB))
          /\ \A s \in Slots : WF_vars(safe[NB][s] # Free /\ Propose(NB, s, safe[NB][s]))
          /\ \A s \in Slots : WF_vars(FillNoop(NB, s))
          /\ \A a \in Acceptors : WF_vars(BeatAck(a, NB))
          /\ \A a \in Acceptors, s \in Slots :
                WF_vars(\E p \in proposals : p[1] = NB /\ p[2] = s /\ Accept(a, NB, s, p[3]))

Chosen(s, v) ==
    \E b \in Ballots :
        \E Q \in Q2s[cfgOf[b]] : \A a \in Q : <<a, s, b, v>> \in votes

\* Safety: one value for each slot.
Agreement == \A s \in Slots : \A v, w \in AllValues : (Chosen(s, v) /\ Chosen(s, w)) => v = w

\* The read half of linearizability: a served read covers each slot that was
\* acked, or that an earlier read returned, before the read started.
ReadSeesAcked == rd.state = "done" => \A s \in rd.snap : s <= rd.index

\* An open read ends with no expiry: it is served, or a fence or a newer
\* basis ends it.
ReadEnds == rd.state = "open" ~> rd.state # "open"

\* Not a real invariant. TLC must find a trace where a read that started after
\* an ack is served: this shows that the model reaches the case.
NoUsefulRead == ~ (rd.state = "done" /\ rd.snap # {})

\* Not a real invariant. TLC must find the state of #890: a leader, and a
\* reader outside its configuration whose own abandoned campaign is above it.
NoStranded ==
    ~ \E n \in Readers, b \in Ballots :
        /\ status[b] = "leading" /\ n \notin cfgOf[b]
        /\ own[n] > b /\ promised[n] = own[n]

\* Not a real invariant. TLC must find a served read of a reader whose promise
\* is above its basis: this shows that the option serves the read of #890.
NoReadAbove == ~ (rd.state = "done" /\ rd.snap # {} /\ promised[rd.node] > rd.b)

\* Not a real invariant. TLC must find a client that serves a read on a stale
\* basis: a later leadership won and a client heard an ack of it before.
NoStaleClientRead ==
    ~ (/\ rd.state = "done" /\ rd.node \in Clients /\ rd.snap # {}
       /\ \E b \in Ballots : b > rd.b /\ status[b] = "leading")

\* Not a real invariant. TLC must find a read replica that opens a read on a
\* stale basis: a later leadership won and a client heard an ack of it.
NoStaleReplicaRead ==
    ~ (/\ rd.state # "none" /\ rd.node \in Replicas /\ rd.snap # {}
       /\ \E b \in Ballots : b > rd.b /\ status[b] = "leading")

\* An acceptor promises only a ballot whose campaign matched: its owner
\* sends the Prepare after the matching phase.
PromiseMatched == \A p \in promises : status[p[2]] \in {"matched", "leading"}

\* A promise never goes down.
PromGrows == [][\A a \in Acceptors : promised'[a] >= promised[a]]_vars

\* A served read answers its client only once it is served, so each slot
\* that a read returned is chosen.
ReturnedChosen == \A s \in returned : \E v \in AllValues : Chosen(s, v)

\* One answer of each acceptor in a read (`quorum_read.rs` keeps one).
OneAnswer == \A x, y \in rd.answers : x[1] = y[1] => x = y

\* A read that was served takes no more answers: it ends, or stays as it is.
DoneFrozen == [][rd.state = "done" => rd' = rd \/ rd' = NoRead]_vars

\* The rules of a reader at an acceptor: it takes a read basis only below
\* its promise (`Below`), and it opens and serves a read only through its
\* gate and on the basis it holds.
ReaderRules ==
    [][/\ \A n \in Readers :
            basis'[n] # basis[n] /\ basis'[n][1] > 0 => Below(n, basis'[n][1])
       /\ rd.state = "none" /\ rd'.state = "open" => ReadGate(rd'.node, rd'.b)
       /\ rd.state = "open" /\ rd'.state = "done" =>
            /\ ReadGate(rd.node, rd.b)
            /\ rd.node \in Clients \/ BasisOf(rd.node)[1] = rd.b]_vars

\* The registrations of a campaign end with its matching phase.
MatchFrozen ==
    [][\A b \in Ballots : status[b] # "matching" =>
          /\ replied'[b] = replied[b]
          /\ \A m \in Matchmakers : <<b, cfgOf[b]>> \in reg'[m] => <<b, cfgOf[b]>> \in reg[m]]_vars

\* A belief goes down only at a restart, which forgets that it heard.
BeliefGrows == [][\A a \in Acceptors : since'[a] < since[a] => ~ heard'[a]]_vars

\* The probe binds the belief at or above each ballot that the acceptor
\* promised or accepted: each was registered at a matchmaker majority first.
ProbeBinds ==
    [][\A a \in Acceptors : (~ heard[a] /\ heard'[a]) =>
          /\ \A p \in promises : p[1] = a => since'[a] >= p[2]
          /\ \A w \in votes : w[1] = a => since'[a] >= w[3]]_vars

\* The matchmakers refuse only a campaign that a matchmaker majority did not
\* register: a campaign that matched is never abandoned.
MatchedKept ==
    [][\A b \in Ballots : status[b] # "matching" /\ status'[b] = "abandoned" => status[b] = "abandoned"]_vars

=============================================================================
