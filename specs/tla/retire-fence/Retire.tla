------------------------------- MODULE Retire -------------------------------
(* A small model of the retirement of an acceptor in Matchmaker Paxos, for   *)
(* #1002 (retire fence gaps). It compares the rules that decide when a       *)
(* removed node may shut down.                                               *)
(*                                                                           *)
(* The model has no values and no votes. The question is only this: after a  *)
(* node retires, can a later campaign still get a Phase-1 quorum of each     *)
(* configuration that the matchmakers give it?                               *)
(*                                                                           *)
(* Fence : "none"     = the fence `last_member_ballot` moves only when the   *)
(*                      node hears a configuration that names it (the rule   *)
(*                      before #893 (retire fence)).                         *)
(*         "volatile" = a campaign also raises the fence of the node that    *)
(*                      registers. A restart sets the fence to 0 (#893).     *)
(*         "durable"  = the same, and the fence survives a restart.          *)
(* Ask   : "none"     = the node retires on its five local conditions.       *)
(*         "quorum"   = the node first asks a matchmaker quorum. A           *)
(*                      matchmaker answers yes if it holds no registration   *)
(*                      above the watermark that names the node.             *)
(*         "quorumTomb" = the same, and a matchmaker that answers yes        *)
(*                      refuses each later registration that names the node. *)
(*         "allTomb"  = as "quorumTomb", but every matchmaker must answer.   *)
(*         "quorumPrune" = as "quorumTomb", and a candidate drops a          *)
(*                      registration from its answers when a matchmaker      *)
(*                      quorum in those answers recorded, below that         *)
(*                      registration, the retirement of a node that it names.*)
(* OperatorRule : TRUE = the operator retires no node that a                 *)
(*         reconfiguration above the watermark names, and names no retired   *)
(*         node in a reconfiguration (the operator's half, #198).            *)
(* Rejoin : what a retired node does when a later booking starts it again   *)
(*         from its kept store (#1002, PR #1037). "off" = it never comes     *)
(*         back (the model before PR #1037). "ignored" = it comes back and   *)
(*         asks every matchmaker to drop its record, and each ignores the    *)
(*         ask (a control). "early" = a matchmaker drops the record before   *)
(*         the node is back (a control). "untagged" = the node is back, then *)
(*         each matchmaker drops the record; an ask of an earlier            *)
(*         incarnation can still arrive late (a control). "tagged" = the     *)
(*         same, and a matchmaker ignores an ask of an incarnation older     *)
(*         than the last rejoin it took.                                     *)
(* Kinds : ballot -> the kind a campaign at it may have ("any", "belief" or  *)
(*         "reconf"). It keeps the rejoin checks small: a shrink, a stale   *)
(*         campaign of the old configuration, then a regrow.                *)
(* Abandon : what a leader does when matchmakers refuse its                 *)
(*         reconfiguration because it names a node they hold retired        *)
(*         (`MatchRefusal::Retired`). FALSE = it ignores the refusal and     *)
(*         waits for an answer that never comes (the rule before #1065). *)
(*         TRUE = it records the refusal, and abandons the campaign once the *)
(*         matchmakers that did not refuse cannot make a quorum (#1065       *)
(*         (retired reconfiguration)).                                       *)
(* Phase1All : TRUE = a Phase-1 quorum is every member (a flexible system    *)
(*         with q1 = n). FALSE = a majority.                                 *)
(* Crashes : how many nodes may crash for good (2026-11-14, the review of   *)
(*         the gone-node gap). A crashed node stops: it does not campaign,  *)
(*         answer or run the retire check, thus no matchmaker records it.   *)
(*         A crash stays inside what the configurations are sized for: each *)
(*         configuration that the journal still needs (`Needed`) keeps a    *)
(*         live Phase-1 quorum. A removed node whose floor is effective may *)
(*         crash, as the paper allows.                                       *)
(*                                                                           *)
(* Rebook : TRUE = a reconfiguration may name again a node that an earlier  *)
(*         configuration named and a later one removed (placement books it   *)
(*         again under the same id). FALSE = a removed node id is never      *)
(*         named again: a machine that comes back gets a new id. The guard   *)
(*         is a strict reading of rule 5 of docs/architecture/04-roles.md:   *)
(*         an id counts as removed once any reconfiguration that opened left *)
(*         it out, not only one in force. With FALSE and Rejoin = "off",     *)
(*         `NoTombNamed` holds: no reconfiguration that opens names a node   *)
(*         that a matchmaker holds retired, so no reconfiguration needs a    *)
(*         rejoin. An ordinary campaign of a stale belief can still name    *)
(*         such a node and be refused.                                       *)
(*                                                                           *)
(* Not in the model: values and votes, the promises of the acceptors,        *)
(* matchmaker generations, the pages of an answer, lost matchmaker state.    *)
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, Matchmakers, Configs, C0, Leader0, NB, Restarts, Comebacks, Rebook,
          Fence, Ask, OperatorRule, Phase1All, Rejoin, Kinds, Crashes, Abandon

Ballots == 1..NB
Belief  == "belief"
Reconf  == "reconf"

VARIABLES status,   \* ballot -> "idle" | "matching" | "matched" | "leading" | "stale"
          owner,    \* ballot -> the node that campaigns at it
          cfgOf,    \* ballot -> its configuration
          kind,     \* ballot -> Belief | Reconf
          reg,      \* matchmaker -> set of <<ballot, config, kind>>
          wm,       \* matchmaker -> GC watermark
          tomb,     \* matchmaker -> set of <<node, watermark, incarnation>>: the retirements it said yes to
          replied,  \* ballot -> matchmakers that answered its registration
          hist,     \* ballot -> union of the records in those answers
          hwm,      \* ballot -> maximum watermark in those answers
          belief,   \* node -> <<ballot, config>>: `acceptors_since`, `acceptors`
          fence,    \* node -> `last_member_ballot`
          prom,     \* node -> the highest ballot of its own campaigns (durable)
          eff,      \* the floors that a matchmaker quorum holds
          acks,     \* node -> set of <<matchmaker, watermark>>: yes answers to its ask
          retired,  \* the nodes that shut down
          restarts, \* the number of restarts (the model allows `Restarts`)
          inc,      \* node -> its incarnation: one more at each comeback
          asks,     \* the retirement asks in flight: <<node, watermark, incarnation>>
          gone,     \* matchmaker -> node -> the incarnation of the last rejoin it took
          joined,   \* node -> the matchmakers that took its rejoin
          back,     \* the nodes that came back after a retirement
          crashed,  \* the nodes that crashed for good
          refused   \* ballot -> matchmakers that refused it as naming a retired node

rvars == <<inc, asks, gone, joined, back, crashed, refused>>
vars == <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
          belief, fence, prom, eff, acks, retired, restarts, inc, asks, gone, joined, back,
          crashed, refused>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Up(a, b) == IF a >= b THEN a ELSE b

MMQuorums == {Q \in SUBSET Matchmakers : 2 * Cardinality(Q) > Cardinality(Matchmakers)}
Q1(c) == IF Phase1All THEN {c}
         ELSE {Q \in SUBSET c : 2 * Cardinality(Q) > Cardinality(c)}

\* A crashed node never answers again. Live(c): c keeps a Phase-1 quorum of
\* nodes that did not crash.
Live(c) == \E Q \in Q1(c) : Q \cap crashed = {}

\* Ballot 0 is the bootstrap: C0, led by Leader0, held by every matchmaker.
Init == /\ status = [b \in Ballots |-> "idle"]
        /\ owner = [b \in Ballots |-> Leader0]
        /\ cfgOf = [b \in Ballots |-> C0]
        /\ kind = [b \in Ballots |-> Belief]
        /\ reg = [m \in Matchmakers |-> {<<0, C0, Reconf>>}]
        /\ wm = [m \in Matchmakers |-> 0]
        /\ tomb = [m \in Matchmakers |-> {}]
        /\ replied = [b \in Ballots |-> {}]
        /\ hist = [b \in Ballots |-> {}]
        /\ hwm = [b \in Ballots |-> 0]
        /\ belief = [n \in Nodes |-> <<0, C0>>]
        /\ fence = [n \in Nodes |-> 0]
        /\ prom = [n \in Nodes |-> 0]
        /\ eff = {}
        /\ acks = [n \in Nodes |-> {}]
        /\ retired = {}
        /\ restarts = 0
        /\ inc = [n \in Nodes |-> 0]
        /\ asks = {}
        /\ gone = [m \in Matchmakers |-> [n \in Nodes |-> 0]]
        /\ joined = [n \in Nodes |-> {}]
        /\ back = {}
        /\ crashed = {}
        /\ refused = [b \in Ballots |-> {}]

Leading == {b \in Ballots : status[b] = "leading"}
\* n leads the highest ballot that won.
IsLeader(n) == IF Leading = {} THEN n = Leader0 ELSE owner[Max(Leading)] = n
LeaderBallot == IF Leading = {} THEN 0 ELSE Max(Leading)

\* A node has one open campaign at a time.
Busy(n) == \E b \in Ballots : owner[b] = n /\ status[b] \in {"matching", "matched"}

Open(n, b, c, k) ==
    /\ status[b] = "idle"
    /\ Kinds[b] \in {"any", k}
    /\ n \notin retired \cup crashed
    /\ ~ Busy(n)
    /\ b > prom[n]
    /\ status' = [status EXCEPT ![b] = "matching"]
    /\ owner' = [owner EXCEPT ![b] = n]
    /\ cfgOf' = [cfgOf EXCEPT ![b] = c]
    /\ kind' = [kind EXCEPT ![b] = k]
    /\ prom' = [prom EXCEPT ![n] = b]
    /\ fence' = [fence EXCEPT ![n] = IF Fence # "none" /\ n \in c THEN Up(@, b) ELSE @]
    /\ UNCHANGED <<reg, wm, tomb, replied, hist, hwm, belief, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

\* The nodes that a configuration named and a later reconfiguration that
\* opened left out: the ids that `Rebook = FALSE` never names again.
Removed ==
    {x \in UNION ({C0} \cup {cfgOf[b] : b \in {y \in Ballots : status[y] # "idle"}}) :
        \E r \in Ballots : status[r] # "idle" /\ kind[r] = Reconf /\ x \notin cfgOf[r]}

\* An ordinary campaign: a member of its own belief registers that belief.
Campaign(n, b) ==
    /\ n \in belief[n][2]
    /\ Open(n, b, belief[n][2], Belief)

\* A reconfiguration is a round change of the leader with a new configuration.
\* The model also lets the leader reconfigure to the configuration it
\* believes: that is a round change that a matchmaker records as a
\* reconfiguration, and the retire rules must hold for it too.
Reconfigure(n, b, c) ==
    /\ IsLeader(n)
    /\ OperatorRule => c \cap retired = {}
    /\ ~Rebook => c \cap Removed = {}
    /\ Live(c)
    /\ Open(n, b, c, Reconf)

\* Matchmaker m registers b if b is above each record it holds and not below
\* its watermark. It answers with what it holds.
Register(b, m) ==
    /\ status[b] = "matching"
    \* No guard on m \notin replied[b]: a record at b that m holds is not
    \* below b, and GC drops it only by raising wm[m] above b.
    /\ b >= wm[m]
    /\ \A r \in reg[m] : r[1] < b
    /\ \A t \in tomb[m] : t[1] \notin cfgOf[b]
    /\ reg' = [reg EXCEPT ![m] = @ \cup {<<b, cfgOf[b], kind[b]>>}]
    /\ replied' = [replied EXCEPT ![b] = @ \cup {m}]
    /\ hist' = [hist EXCEPT ![b] = @ \cup reg[m]]
    /\ hwm' = [hwm EXCEPT ![b] = Up(@, wm[m])]
    /\ UNCHANGED <<status, owner, cfgOf, kind, wm, tomb, belief, fence, prom, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

Reconfs(b) == {r \in hist[b] : r[3] = Reconf}

\* The matchmaking phase closes at a quorum. A campaign whose answers name a
\* reconfiguration above the belief of its owner stops, and the owner adopts
\* that configuration (`MatchStep::StaleConfiguration`). Its registration stays.
MatchDone(b) ==
    /\ status[b] = "matching"
    /\ replied[b] \in MMQuorums
    /\ LET n == owner[b]
           R == {r \in Reconfs(b) : r[1] > belief[n][1]}
       IN  IF R = {}
           THEN /\ status' = [status EXCEPT ![b] = "matched"]
                /\ UNCHANGED <<belief, fence, restarts>>
           ELSE LET e == CHOOSE r \in R : \A x \in R : x[1] <= r[1]
                IN  /\ status' = [status EXCEPT ![b] = "stale"]
                    /\ belief' = [belief EXCEPT ![n] = <<e[1], e[2]>>]
                    /\ fence' = [fence EXCEPT ![n] = IF n \in e[2] THEN Up(@, e[1]) ELSE @]
    /\ UNCHANGED <<owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm, prom, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

\* H_b: the configurations in the answers, at or above the maximum watermark.
PriorCfgs(b) == {r[2] : r \in {x \in hist[b] : x[1] >= hwm[b]}}

Alive(c) == \E Q \in Q1(c) : Q \cap (retired \cup crashed) = {}

\* Phase 1 needs a quorum of each configuration in H_b. A node that did not
\* retire or crash always answers, so Phase 1 closes once matching did.
Phase1Done(b) ==
    /\ status[b] = "matched"
    /\ \A c \in PriorCfgs(b) : Alive(c)
    /\ Live(cfgOf[b])
    /\ status' = [status EXCEPT ![b] = "leading"]
    /\ UNCHANGED <<owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

\* Node n follows the leadership of b: it learns the configuration, bound to b.
\* No guard on b >= prom[n]. The code follows a beat only at or above its
\* promise (`node/replication.rs`), so the model lets more: a node that
\* campaigned above b may still learn the configuration of b. Each pass
\* check holds on this larger set of behaviours, and each control of the
\* folder finds its bug with the guard too.
Hear(n, b) ==
    /\ status[b] = "leading"
    /\ n \notin retired \cup crashed
    /\ b > belief[n][1]
    /\ belief' = [belief EXCEPT ![n] = <<b, cfgOf[b]>>]
    /\ fence' = [fence EXCEPT ![n] = IF n \in cfgOf[b] THEN Up(@, b) ELSE @]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   prom, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

\* The leader of b raises the watermark of m to b. m drops the records below.
Gc(b, m) ==
    /\ status[b] = "leading"
    /\ wm[m] < b
    /\ wm' = [wm EXCEPT ![m] = b]
    /\ reg' = [reg EXCEPT ![m] = {r \in @ : r[1] >= b}]
    /\ UNCHANGED <<status, owner, cfgOf, kind, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

\* The floor b is effective: a matchmaker quorum holds it.
\* No guard on b \notin eff: a second step adds nothing.
Effective(b) ==
    /\ status[b] = "leading"
    /\ \E Q \in MMQuorums : \A m \in Q : wm[m] >= b
    /\ eff' = eff \cup {b}
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, acks, retired, restarts>>
    /\ UNCHANGED rvars

\* A restart: the belief goes back to the bootstrap. The fence too, unless
\* it is durable. A retired or crashed node does nothing after it, so the
\* model lets it restart too: its restart changes only its own scalars.
Restart(n) ==
    /\ restarts < Restarts
    /\ restarts' = restarts + 1
    /\ belief' = [belief EXCEPT ![n] = <<0, C0>>]
    /\ fence' = [fence EXCEPT ![n] = IF Fence = "durable" THEN @ ELSE 0]
    /\ acks' = [acks EXCEPT ![n] = {}]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   prom, eff, retired>>
    /\ UNCHANGED rvars

\* The membership probe: n adopts the reconfiguration that a matchmaker
\* quorum reports as effective (the `effective` scalar, which GC keeps).
EffCfg(Q) ==
    LET B == {b \in Ballots : kind[b] = Reconf /\ replied[b] \cap Q # {}}
    IN  IF B = {} THEN <<0, C0>> ELSE <<Max(B), cfgOf[Max(B)]>>

Probe(n, Q) ==
    /\ n \notin retired \cup crashed
    /\ LET e == EffCfg(Q)
       IN  /\ e[1] > belief[n][1]
           /\ belief' = [belief EXCEPT ![n] = e]
           /\ fence' = [fence EXCEPT ![n] = IF n \in e[2] THEN Up(@, e[1]) ELSE @]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   prom, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

\* The five conditions of `ColocatedNode::may_retire`.
MayRetire(n, w) ==
    /\ n \notin retired \cup crashed
    /\ w \in eff
    /\ n \notin belief[n][2]
    /\ ~ IsLeader(n)
    /\ w > fence[n]
    /\ belief[n][1] = w

\* The ask of #1002: m says yes if no record above w names n. With Rejoin
\* "off", m judges the ask while n may still retire. Otherwise the ask is a
\* message: n sends it while it may retire, and m judges it at any later time.
\* With Ask "none" no matchmaker judges an ask, and a second ask is the same
\* message, so the model lets n send it at any time it may retire.
SendAsk(n, w) ==
    /\ MayRetire(n, w)
    /\ asks' = asks \cup {<<n, w, inc[n]>>}
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts, inc, gone, joined, back,
                   crashed, refused>>

\* No guard on <<m, w, e>> \notin acks[n]: a second yes adds nothing to acks.
\* It can write the record of tomb[m] again after a rejoin that m took: with
\* "tagged" (the code) the guard on gone below refuses it; "early" is a
\* control.
AskOne(n, w, e, m) ==
    /\ IF Rejoin = "off" THEN MayRetire(n, w) /\ e = inc[n] ELSE <<n, w, e>> \in asks
    /\ \A r \in reg[m] : ~ (r[1] > w /\ n \in r[2])
    /\ Rejoin = "tagged" => e >= gone[m][n]
    /\ acks' = [acks EXCEPT ![n] = @ \cup {<<m, w, e>>}]
    /\ tomb' = [tomb EXCEPT ![m] = IF Ask # "quorum" THEN @ \cup {<<n, w, e>>} ELSE @]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, replied, hist, hwm,
                   belief, fence, prom, eff, retired, restarts>>
    /\ UNCHANGED rvars

Asked(n, w) ==
    LET A == {m \in Matchmakers : <<m, w, inc[n]>> \in acks[n]}
    IN  CASE Ask = "none" -> TRUE
          [] Ask = "allTomb" -> A = Matchmakers
          [] OTHER -> A \in MMQuorums

Retire(n, w) ==
    /\ MayRetire(n, w)
    /\ Asked(n, w)
    /\ OperatorRule =>
          ~ \E b \in Ballots : b > w /\ status[b] # "idle" /\ kind[b] = Reconf /\ n \in cfgOf[b]
    /\ retired' = retired \cup {n}
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, restarts>>
    /\ UNCHANGED rvars

\* A later booking starts the journal of a node again, from its kept store:
\* its promise and its fence are as they were. Its incarnation grows. The
\* node need not have retired: a journal booked again while it still runs
\* there (it lingered, or a matchmaker holds it retired at its incarnation
\* and refuses its campaign as `Retired`, #1065) rejoins the same way
\* (`ColocatedNode::rejoin`, called whether or not a check was asked). The
\* model lets a crashed node come back too; no check has both crashes and
\* comebacks.
Comeback(n) ==
    /\ Cardinality(back) < Comebacks
    /\ retired' = retired \ {n}
    /\ back' = back \cup {n}
    /\ inc' = [inc EXCEPT ![n] = @ + 1]
    /\ joined' = [joined EXCEPT ![n] = IF Rejoin = "early" THEN @ ELSE {}]
    /\ acks' = [acks EXCEPT ![n] = {}]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, restarts, asks, gone, crashed, refused>>

\* m takes the rejoin of n: it drops each record that names n. With "early",
\* m takes it while n is still retired. With "tagged", it drops only the
\* records of earlier incarnations: a record of the incarnation that rejoins
\* is a new retirement of the node that came back.
\* With Rejoin "off" no node comes back, so no rejoin is taken. A matchmaker
\* that took the rejoin already holds no record that the rule of the code
\* ("tagged") would drop (`Nameable`), so a second take of it changes
\* nothing.
RejoinOne(n, m) ==
    /\ IF Rejoin = "early"
       THEN n \in retired /\ Cardinality(back) < Comebacks
       ELSE n \in back /\ n \notin retired
    /\ joined' = [joined EXCEPT ![n] = @ \cup {m}]
    /\ tomb' = [tomb EXCEPT ![m] =
          CASE Rejoin = "ignored" -> @
            [] Rejoin = "tagged" -> {t \in @ : t[1] # n \/ t[3] >= inc[n]}
            [] OTHER -> {t \in @ : t[1] # n}]
    /\ gone' = [gone EXCEPT ![m][n] = IF Rejoin = "tagged" THEN inc[n] ELSE @]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts, inc, asks, back, crashed,
                   refused>>

MaxEff == IF eff = {} THEN 0 ELSE Max(eff)

\* The configurations that the journal still needs, in the fault model of the
\* paper (Matchmaker Paxos, Section 4.5): the configuration of the leader at
\* the highest effective floor (C0 before any floor), each configuration that
\* led above it, and each reconfiguration above it that registered. A
\* configuration that only a stale belief registered is not one of them.
Needed ==
    (IF MaxEff = 0 THEN {C0} ELSE {})
    \cup {cfgOf[b] : b \in {x \in Ballots : x >= MaxEff /\ status[x] = "leading"}}
    \cup {cfgOf[b] : b \in {x \in Ballots : x > MaxEff /\ kind[x] = Reconf /\ status[x] # "idle"}}

\* Node n crashes for good, with no retire check. Each configuration that the
\* journal still needs keeps a live Phase-1 quorum.
\* No guard on n \notin retired \cup crashed: a second crash changes
\* nothing. The crash of a retired node only removes steps: Live counts
\* crashed nodes, so Phase1Done and Reconfigure can stop for a
\* configuration that names it.
Crash(n) ==
    /\ Cardinality(crashed) < Crashes
    /\ \A c \in Needed : \E Q \in Q1(c) : Q \cap (crashed \cup {n}) = {}
    /\ crashed' = crashed \cup {n}
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts, inc, asks, gone, joined, back,
                   refused>>


\* Matchmaker m holds retired a node that the configuration of b names.
TombNames(m, b) == \E t \in tomb[m] : t[1] \in cfgOf[b]

\* m refuses the reconfiguration b, as `MatchRefusal::Retired`, and the
\* leader records the refusal (`Matchmaking::refuse_retired`). A matchmaker
\* refuses such a registration with and without Abandon; only
\* AbandonRetired reads the record. The code records a refusal only while
\* the campaign matches and only from a matchmaker that did not register
\* it; the model has no guard on either. A refusal of a ballot past matching
\* is read by nothing (AbandonRetired takes only a matching ballot), and
\* the abandon that a refusal may bring is always safe: it ends a campaign.
RefuseRetired(b, m) ==
    /\ kind[b] = Reconf
    /\ TombNames(m, b)
    /\ refused' = [refused EXCEPT ![b] = @ \cup {m}]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts, inc, asks, gone, joined, back,
                   crashed>>

\* The matchmakers that did not refuse cannot make a quorum
\* (`Matchmaking::quorum_reachable`): the leader abandons the campaign. It
\* keeps the belief it led under; its registrations stay where they are.
\* No guard on kind[b] = Reconf: only a reconfiguration has refusals
\* (RefusedReconf), and an empty refused set leaves every quorum.
AbandonRetired(b) ==
    /\ Abandon
    /\ status[b] = "matching"
    /\ ~ \E Q \in MMQuorums : Q \subseteq Matchmakers \ refused[b]
    /\ status' = [status EXCEPT ![b] = "abandoned"]
    /\ UNCHANGED <<owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

Next ==
    \/ \E n \in Nodes, b \in Ballots : Campaign(n, b) \/ Hear(n, b)
    \/ \E n \in Nodes, b \in Ballots, c \in Configs : Reconfigure(n, b, c)
    \/ \E b \in Ballots, m \in Matchmakers : Register(b, m) \/ Gc(b, m)
    \/ \E b \in Ballots : MatchDone(b) \/ Phase1Done(b) \/ Effective(b)
    \/ \E n \in Nodes : Restart(n)
    \/ \E n \in Nodes, Q \in MMQuorums : Probe(n, Q)
    \* The switches Rejoin and Ask take or leave whole steps here.
    \/ \E n \in Nodes, w \in Ballots : Retire(n, w)
    \/ Rejoin # "off" /\ \E n \in Nodes, w \in Ballots : SendAsk(n, w)
    \/ Ask # "none" /\ \E n \in Nodes, w \in Ballots, e \in 0..Comebacks, m \in Matchmakers :
          AskOne(n, w, e, m)
    \/ Rejoin # "off" /\ \E n \in Nodes : Comeback(n)
    \/ \E n \in Nodes, m \in Matchmakers : RejoinOne(n, m)
    \/ \E n \in Nodes : Crash(n)
    \/ \E b \in Ballots, m \in Matchmakers : RefuseRetired(b, m)
    \/ \E b \in Ballots : AbandonRetired(b)

Spec == Init /\ [][Next]_vars

\* The liveness checks: the matchmakers answer a campaign, the campaign
\* closes at a quorum, and the leader acts on refusals. No fairness on a
\* rejoin: the node that a reconfiguration names may be down for good.
Fairness ==
    /\ \A b \in Ballots, m \in Matchmakers : WF_vars(Register(b, m))
    /\ \A b \in Ballots : WF_vars(MatchDone(b))
    /\ \A b \in Ballots, m \in Matchmakers : WF_vars(RefuseRetired(b, m))
    /\ \A b \in Ballots : WF_vars(AbandonRetired(b))
LiveSpec == Spec /\ Fairness

\* What a campaign gets from the matchmaker quorum Q.
Answer(Q) ==
    LET W == Max({wm[m] : m \in Q})
    IN  {r[2] : r \in {x \in UNION {reg[m] : m \in Q} : x[1] >= W}}

\* The property: no retirement strands a campaign. Each matchmaker quorum
\* gives only configurations that still have a Phase-1 quorum.
Electable == \A Q \in MMQuorums : \A c \in Answer(Q) : Alive(c)

\* With Crashes > 0, Electable is the liveness gap of a gone node: after crashes
\* inside what the needed configurations are sized for, no matchmaker quorum
\* gives a configuration that lost its Phase-1 quorum. If one does, every later
\* campaign that hears that quorum waits for good, and only a leader can raise
\* the floor past the registration.

\* Not a real invariant. TLC must find a trace where a node crashes.
NoCrash == crashed = {}

\* The weak form: one matchmaker quorum is enough.
SomeElectable == \E Q \in MMQuorums : \A c \in Answer(Q) : Alive(c)

\* "quorumPrune": what a candidate drops when the matchmakers of A answered.
PrunedBy(A, r) ==
    /\ Ask = "quorumPrune"
    /\ \E n \in r[2] : \E T \in MMQuorums :
          /\ T \subseteq A
          /\ \A m \in T : \E t \in tomb[m] : t[1] = n /\ t[2] < r[1]

Records(A) ==
    LET W == Max({wm[m] : m \in A})
    IN  {x \in UNION {reg[m] : m \in A} : x[1] >= W}

AnswerP(A) == {r[2] : r \in {x \in Records(A) : ~ PrunedBy(A, x)}}

\* With an answer of every matchmaker, a campaign is not stranded.
ElectableAll == \A c \in AnswerP(Matchmakers) : Alive(c)

\* The same with one matchmaker down, whichever it is.
ElectableOneDown ==
    \A A \in SUBSET Matchmakers :
        Cardinality(A) + 1 >= Cardinality(Matchmakers) => \A c \in AnswerP(A) : Alive(c)

\* A candidate drops only a registration whose campaign never completed its
\* matchmaking phase. Such a campaign sent no Prepare and no Accept, thus its
\* configuration holds no vote at that ballot.
PruneSafe ==
    \A A \in SUBSET Matchmakers : A # {} =>
        \A r \in Records(A) :
            (r[1] > 0 /\ PrunedBy(A, r)) => status[r[1]] \in {"idle", "matching"}

\* A node that came back holds, at each matchmaker that took its rejoin, no
\* record of an earlier incarnation. Judged per matchmaker, so it holds for
\* any set of them: once a matchmaker quorum took the rejoin, a
\* reconfiguration naming the node registers there. Nothing waits for the
\* rejoin to reach every matchmaker (#1037 (rejoin), 2026-11-12).
Nameable ==
    \A n \in back : n \notin retired =>
        \A m \in joined[n] : \A t \in tomb[m] : t[1] = n => t[3] = inc[n]

\* Not a real invariant. TLC must find a trace where a reconfiguration that
\* names a node that came back leads.
NoRenamed ==
    ~ \E b \in Ballots : status[b] = "leading" /\ kind[b] = Reconf /\ cfgOf[b] \cap back # {}

\* A reconfiguration that a matchmaker quorum refuses as naming a retired
\* node: no matchmaker quorum can register it.
RetiredBlocked(b) ==
    /\ status[b] = "matching"
    /\ kind[b] = Reconf
    /\ ~ \E Q \in MMQuorums : \A m \in Q : m \in replied[b] \/ ~ TombNames(m, b)

\* The liveness property of #1065 (retired reconfiguration): no
\* reconfiguration stays blocked by retired-node refusals for ever. Its
\* leader can then campaign again (`Busy` holds only an open campaign).
NoRetiredLivelock == \A b \in Ballots : []<>(~ RetiredBlocked(b))

\* Not a real invariant. With OperatorRule FALSE (two journal controllers,
\* #1564 (journal controller, version 1)), TLC must find a trace where a
\* node is retired while a reconfiguration above every matchmaker's floor
\* names it: one controller retired the node, and the other ordered a
\* configuration that names it. With OperatorRule TRUE it holds (the
\* contrast check two_controllers_operator): the operator's half keeps
\* exactly this out, so the control needs the second controller. A
\* reconfiguration at or below a floor is not counted: the operator's half
\* (the guard of Retire, b > w) covers only ballots above the floor.
NoRetiredNamed ==
    \A b \in Ballots :
        (status[b] = "matching" /\ kind[b] = Reconf /\ \A m \in Matchmakers : b > wm[m])
            => cfgOf[b] \cap retired = {}

\* Only a leader reconfigures: the owner of a reconfiguration is the first
\* leader, or it led a lower ballot (a ballot that leads stays "leading").
ReconfByLeader ==
    \A b \in Ballots :
        (status[b] # "idle" /\ kind[b] = Reconf)
            => \/ owner[b] = Leader0
               \/ \E l \in Ballots : l < b /\ status[l] = "leading" /\ owner[l] = owner[b]

\* A belief only moves to a higher ballot, except at a restart, which goes
\* back to the bootstrap.
BeliefGrows ==
    [][\A n \in Nodes : belief'[n][1] >= belief[n][1] \/ belief'[n] = <<0, C0>>]_vars

\* An effective floor is a ballot that led.
EffLed == \A b \in eff : status[b] = "leading"

\* A watermark is a ballot that led: only a leader raises it.
WmLed == \A m \in Matchmakers : wm[m] > 0 => status[wm[m]] = "leading"

\* A node believes the configuration of a ballot that led, or of a
\* reconfiguration that a matchmaker registered (a probe or a stale
\* campaign adopts it).
BeliefStarted ==
  \A n \in Nodes :
    LET b == belief[n][1]
    IN  b > 0 => status[b] = "leading" \/ (kind[b] = Reconf /\ status[b] # "idle")

\* The status of a ballot moves only forward: it opens, matching ends in
\* matched, stale or abandoned, and a matched ballot leads.
StatusSteps ==
    [][\A b \in Ballots :
          status'[b] # status[b] =>
              <<status[b], status'[b]>> \in
                  {<<"idle", "matching">>, <<"matching", "matched">>, <<"matching", "stale">>,
                   <<"matching", "abandoned">>, <<"matched", "leading">>}]_vars

\* Only a reconfiguration has refusals.
RefusedReconf == \A b \in Ballots : refused[b] # {} => kind[b] = Reconf

\* An abandoned campaign has no quorum of matchmakers left that did not
\* refuse it.
AbandonedRefused ==
    \A b \in Ballots : status[b] = "abandoned" => ~ \E Q \in MMQuorums : Q \subseteq Matchmakers \ refused[b]

\* Each node comes back at most Comebacks times.
IncBound == \A n \in Nodes : inc[n] <= Comebacks

\* A retired node is not the leader, and with no restart it keeps the
\* belief it retired under: outside its configuration, at an effective floor
\* above its fence.
RetiredOut ==
    \A n \in retired :
        /\ ~ IsLeader(n)
        /\ Restarts = 0 => /\ n \notin belief[n][2]
                           /\ belief[n][1] \in eff
                           /\ belief[n][1] > fence[n]

\* A refusal is true: the matchmaker that refused b holds retired a node
\* that the configuration of b names. It holds while no node rejoins
\* (Rejoin = "off"): only a rejoin drops a record of tomb.
RefusedNamesTomb == \A b \in Ballots : \A m \in refused[b] : TombNames(m, b)

\* No reconfiguration that opens names a node that a matchmaker holds
\* retired. A rejoin exists only to name such a node again, so with this
\* property no reconfiguration needs a rejoin. A reconfiguration that opened before the
\* record can still be refused; #1065 (retired reconfiguration) abandons it.
NoTombNamed ==
    [][\A b \in Ballots :
          (status[b] = "idle" /\ status'[b] # "idle" /\ kind'[b] = Reconf)
              => \A m \in Matchmakers : \A t \in tomb[m] : t[1] \notin cfgOf'[b]]_vars

\* Not a real invariant. TLC must find a trace where a node retires: this
\* shows that the model reaches a retirement.
NoRetirement == retired = {}

\* The state that each step keeps: crash_small checks them, and ask_all_tomb
\* checks WmFloor and Phase1Live.

\* A node has one open campaign at a time.
OneCampaign ==
    \A n \in Nodes :
        Cardinality({b \in Ballots : owner[b] = n /\ status[b] \in {"matching", "matched"}}) <= 1

\* An ordinary campaign registers a belief that names its owner.
BeliefNamesOwner ==
    \A b \in Ballots : (status[b] # "idle" /\ kind[b] = Belief) => owner[b] \in cfgOf[b]

\* A matchmaker holds no record below its watermark.
WmFloor == \A m \in Matchmakers : \A r \in reg[m] : r[1] >= wm[m]

\* Each configuration that the journal still needs keeps a live Phase-1
\* quorum: the fault model of the crashes (Crash), kept by the steps that add
\* a needed configuration.
NeededLive == \A c \in Needed : Live(c)

\* The promise of a node never goes down.
PromGrows == [][\A n \in Nodes : prom'[n] >= prom[n]]_vars

\* A node that retired or crashed opens no campaign and follows no leader:
\* only a restart, or the close of a campaign it opened before, moves its
\* belief and its fence.
GoneStill ==
    [][\A n \in retired \cup crashed :
          /\ prom'[n] = prom[n]
          /\ \/ belief'[n] = belief[n] /\ fence'[n] = fence[n]
             \/ belief'[n] = <<0, C0>> /\ fence'[n] \in {fence[n], 0}
             \/ \E b \in Ballots : owner[b] = n /\ status[b] = "matching" /\ status'[b] = "stale"]_vars

\* With the operator's half, no reconfiguration names a retired node.
ReconfNamesLive ==
    [][OperatorRule =>
          \A b \in Ballots :
              (status[b] = "idle" /\ status'[b] # "idle" /\ kind'[b] = Reconf)
                  => cfgOf'[b] \cap retired = {}]_vars

\* A campaign leads only after a Phase-1 quorum of each configuration of
\* H_b, of nodes that did not retire or crash, and a live quorum of its own
\* configuration. A stale campaign may stay matched with no such quorum (in
\* ask_all_tomb, ballot 1 matched before ballot 2 retired a node of its
\* configuration), so this is a step property, not a state invariant.
Phase1Live ==
    [][\A b \in Ballots :
          (status[b] = "matched" /\ status'[b] = "leading")
              => /\ \A c \in PriorCfgs(b) : Alive(c)
                 /\ Live(cfgOf[b])]_vars

=============================================================================
