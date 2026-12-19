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
(* Kinds : ballot -> the kind a campaign at it may have ("any", "belief" or  *)
(*         "reconf"). It keeps the refusal checks small: a shrink, a stale  *)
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
(*         is a strict reading of *A retirement is final* (docs/design/      *)
(*         consensus-rules.md):                                              *)
(*         an id counts as removed once any reconfiguration that opened left *)
(*         it out, not only one in force. With FALSE, `NoTombNamed` holds:   *)
(*         no reconfiguration that opens names a node that a matchmaker      *)
(*         holds retired. A retirement is final: no node comes back, and no  *)
(*         matchmaker of the generation drops a record (the model has one    *)
(*         generation; a handover carries only the records that every frozen *)
(*         member holds, `handover-scalars/`). An ordinary campaign          *)
(*         of a stale belief can still name such a node and be refused.      *)
(*                                                                           *)
(* Spare : the one exception to `Rebook = FALSE` (#1711, "spare again").     *)
(*         "none" = no exception.                                            *)
(*         "rule" = a reconfiguration may name again a removed node that is  *)
(*                  a spare again: it runs, it knows no configuration that   *)
(*                  names it (its fence is 0 and its belief leaves it out:   *)
(*                  `NodeFeedback::named` is zero), and no matchmaker holds  *)
(*                  it retired (`MatchmakerFeedback::retired`).              *)
(*         "unvoted" = the rule of #1718 (a spare stays a spare): a removed  *)
(*                  node that runs and that no matchmaker holds retired,     *)
(*                  whatever its fence and belief say. paros adds that it    *)
(*                  never voted (`NodeFeedback::voted`); the model has no    *)
(*                  votes, so it checks the wider rule.                      *)
(*         "noTomb" = the control: the same without the matchmaker leg.      *)
(*                                                                           *)
(* Fix : the candidate rules of #1692 (no leader after a check of a named   *)
(*         node). A check whose node a reconfiguration names fails, but the  *)
(*         matchmakers that agreed first hold the node retired; when that    *)
(*         reconfiguration is the effective one, every campaign on it is     *)
(*         refused, and no leader is elected again (`Takeover`).             *)
(*         "none"    = the rule of #1002: a matchmaker that agreed keeps the *)
(*                     record for good.                                      *)
(*         "skip"    = a matchmaker refuses each campaign that names a node *)
(*                     it holds retired, and the owner learns which         *)
(*                     matchmaker holds which node (`MatchRefusal::Retired`, *)
(*                     `RetiredHeard`). A configuration is skipped when the  *)
(*                     matchmakers learned to hold a node of it leave no     *)
(*                     quorum. A node does not campaign on a skipped belief; *)
(*                     a probe and a stale campaign do not adopt a skipped   *)
(*                     reconfiguration; a skipped belief falls back to a     *)
(*                     probe, below it too, never below the highest          *)
(*                     leadership at or below it.                            *)
(*         "report"  = as "skip", and a matchmaker's probe answer also names *)
(*                     each node it holds retired that the probe's           *)
(*                     configuration (the asker's belief), its effective     *)
(*                     configuration or its highest registration names       *)
(*                     (`MatchOutcome::Probed::retired`): a node outside its *)
(*                     belief, which never campaigns on it, learns too.      *)
(*         "release" = a node whose check heard a registration that names it *)
(*                     ends the check and releases it: each matchmaker drops *)
(*                     the record of that check, and refuses a late ask of   *)
(*                     it. The node never retires on that check.             *)
(*                                                                           *)
(* Not in the model: values and votes, the promises of the acceptors,        *)
(* matchmaker generations, the pages of an answer, lost matchmaker state.    *)
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, Matchmakers, Configs, C0, Leader0, NB, Restarts, Rebook,
          Fence, Ask, OperatorRule, Phase1All, Kinds, Crashes, Abandon,
          Fix, Spare

ASSUME Spare \in {"none", "rule", "unvoted", "noTomb"}

Ballots == 1..NB
Belief  == "belief"
Reconf  == "reconf"

VARIABLES status,   \* ballot -> "idle" | "matching" | "matched" | "leading" | "stale"
          owner,    \* ballot -> the node that campaigns at it
          cfgOf,    \* ballot -> its configuration
          kind,     \* ballot -> Belief | Reconf
          reg,      \* matchmaker -> set of <<ballot, config, kind>>
          wm,       \* matchmaker -> GC watermark
          tomb,     \* matchmaker -> set of <<node, watermark>>: the retirements it said yes to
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
          crashed,  \* the nodes that crashed for good
          refused,  \* ballot -> matchmakers that refused it as naming a retired node
          failed,   \* the checks <<node, watermark>> that heard a registration naming the node
          released, \* matchmaker -> the checks <<node, watermark>> it released (Fix = "release")
          learned,  \* node -> the <<node, matchmaker>> it heard held retired in a refusal (Fix = "skip" or "report"; volatile)
          known,    \* node -> the highest ballot it knows won, 0 for none (the read basis; volatile)
          stopped   \* the ballots whose leader restarted or crashed since it won

rvars == <<crashed, refused, failed, released, learned, known, stopped>>
vars == <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
          belief, fence, prom, eff, acks, retired, restarts, crashed, refused,
          failed, released, learned, known, stopped>>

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
        /\ crashed = {}
        /\ refused = [b \in Ballots |-> {}]
        /\ failed = {}
        /\ released = [m \in Matchmakers |-> {}]
        /\ learned = [n \in Nodes |-> {}]
        /\ known = [n \in Nodes |-> 0]
        /\ stopped = {}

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

\* The removed nodes that a reconfiguration may name again (`Spare`).
SpareAgain(x) ==
    /\ x \notin retired \cup crashed
    /\ Spare # "unvoted" => fence[x] = 0 /\ x \notin belief[x][2]
    /\ Spare \in {"rule", "unvoted"} => \A m \in Matchmakers : \A t \in tomb[m] : t[1] # x
SparesAgain == IF Spare = "none" THEN {} ELSE {x \in Nodes : SpareAgain(x)}

\* The rule "skip" and its extension "report" (#1692 (no leader after a
\* check of a named node)): with "skip" alone, a node outside a dead belief
\* learns nothing.
Skip == Fix \in {"skip", "report"}

\* Fix = "skip": a node that heard L (which matchmaker holds which node
\* retired) skips c when those matchmakers leave no quorum for c.
SkippedBy(L, c) ==
    /\ Skip
    /\ ~ \E Q \in MMQuorums : \A m \in Q : ~ \E x \in c : <<x, m>> \in L
Skipped(n, c) == SkippedBy(learned[n], c)

\* An ordinary campaign: a member of its own belief registers that belief.
Campaign(n, b) ==
    /\ n \in belief[n][2]
    /\ ~ Skipped(n, belief[n][2])
    /\ Open(n, b, belief[n][2], Belief)

\* A reconfiguration is a round change of the leader with a new configuration.
\* The model also lets the leader reconfigure to the configuration it
\* believes: that is a round change that a matchmaker records as a
\* reconfiguration, and the retire rules must hold for it too.
Reconfigure(n, b, c) ==
    /\ IsLeader(n)
    /\ OperatorRule => c \cap retired = {}
    /\ ~Rebook => c \cap Removed \subseteq SparesAgain
    /\ Live(c)
    \* Fix = "skip": a leader refuses a configuration it skips
    \* (`ReconfigureRefusal::Retired`).
    /\ ~ Skipped(n, c)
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

\* Matchmaker m holds retired a node that the configuration of b names.
TombNames(m, b) == \E t \in tomb[m] : t[1] \in cfgOf[b]


\* Some matchmaker quorum holds no node of c retired: a campaign of c can
\* register.
Registrable(c) == \E Q \in MMQuorums : \A m \in Q : ~ \E t \in tomb[m] : t[1] \in c

\* The matchmaking phase closes at a quorum. A campaign whose answers name a
\* reconfiguration above the belief of its owner stops, and the owner adopts
\* that configuration (`MatchStep::StaleConfiguration`). Its registration stays.
MatchDone(b) ==
    /\ status[b] = "matching"
    /\ replied[b] \in MMQuorums
    /\ LET n == owner[b]
           R == {r \in Reconfs(b) : r[1] > belief[n][1] /\ ~ Skipped(n, r[2])}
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
    /\ known' = IF Skip THEN [known EXCEPT ![owner[b]] = Up(@, b)] ELSE known
    /\ UNCHANGED <<owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts>>
    /\ UNCHANGED <<crashed, refused, failed, released, learned, stopped>>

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
    /\ known' = IF Skip THEN [known EXCEPT ![n] = Up(@, b)] ELSE known
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   prom, eff, acks, retired, restarts>>
    /\ UNCHANGED <<crashed, refused, failed, released, learned, stopped>>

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
    /\ learned' = [learned EXCEPT ![n] = {}]
    /\ known' = IF Skip THEN [known EXCEPT ![n] = 0] ELSE known
    /\ stopped' = IF Skip
                  THEN stopped \cup {b \in Ballots : owner[b] = n /\ status[b] = "leading"}
                  ELSE stopped
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   prom, eff, retired>>
    /\ UNCHANGED <<crashed, refused, failed, released>>

\* The membership probe: n adopts the reconfiguration that a matchmaker
\* quorum reports as effective (the `effective` scalar, which GC keeps).
EffCfgBy(L, Q) ==
    LET B == {b \in Ballots : /\ kind[b] = Reconf
                              /\ replied[b] \cap Q # {}
                              /\ ~ SkippedBy(L, cfgOf[b])}
    IN  IF B = {} THEN <<0, C0>> ELSE <<Max(B), cfgOf[Max(B)]>>
EffCfg(n, Q) == EffCfgBy(learned[n], Q)

\* A probe adopts a reconfiguration above the belief. With Fix = "skip", a
\* node whose belief is skipped also adopts a lower one that it does not
\* skip, never below the leadership it knows won (`known`, volatile, as
\* the read basis of the code).
ProbeTakesBy(L, n, e) ==
    \/ e[1] > belief[n][1]
    \/ /\ SkippedBy(L, belief[n][2])
       /\ ~ SkippedBy(L, e[2])
       /\ e # belief[n]
       /\ e[1] >= known[n]
ProbeTakes(n, e) == ProbeTakesBy(learned[n], n, e)

Probe(n, Q) ==
    /\ n \notin retired \cup crashed
    /\ LET e == EffCfg(n, Q)
       IN  /\ ProbeTakes(n, e)
           /\ belief' = [belief EXCEPT ![n] = e]
           /\ fence' = [fence EXCEPT ![n] = IF n \in e[2] THEN Up(@, e[1]) ELSE @]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   prom, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

\* With Fix = "skip", a skipped belief that no answer of Q gives a
\* configuration to fall back to (none at or above the leadership in force
\* at it) falls back to that leadership's configuration
\* (`adopt_probed`). The bootstrap case is `Probe`'s: EffCfg is <<0, C0>>.
\* The highest registration of either kind that matchmaker m holds
\* (`MatchOutcome::Probed::latest`); a node drops it when it skips it.
LatestOf(L, m) ==
    LET R == {r \in reg[m] : \A x \in reg[m] : x[1] <= r[1]}
    IN  {r \in R : ~ SkippedBy(L, r[2])}
LatestBy(L, Q) == UNION {LatestOf(L, m) : m \in Q}

\* The fallback of a skipped belief that no effective configuration of Q
\* gives: the configuration of the leadership the node knows won; with none
\* known, the highest registration of Q; else the bootstrap.
FallBackBy(L, n, Q) ==
    LET R == LatestBy(L, Q)
    IN  IF known[n] # 0 THEN cfgOf[known[n]]
        ELSE IF R # {} THEN (CHOOSE r \in R : \A x \in R : x[1] <= r[1])[2]
        ELSE C0

ProbeFallBack(n, Q) ==
    /\ Skip
    /\ n \notin retired \cup crashed
    /\ SkippedBy(learned[n], belief[n][2])
    /\ LET c == FallBackBy(learned[n], n, Q)
       IN  /\ ~ ProbeTakes(n, EffCfg(n, Q))
           /\ ~ SkippedBy(learned[n], c)
           /\ c # belief[n][2]
           /\ belief' = [belief EXCEPT ![n] = <<belief[n][1], c>>]
           /\ fence' = [fence EXCEPT ![n] = IF n \in c THEN Up(@, belief[n][1]) ELSE @]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   prom, eff, acks, retired, restarts>>
    /\ UNCHANGED rvars

\* Fix = "report": what matchmaker m names in a probe answer to n. The
\* highest reconfiguration it holds (the `effective` scalar) and its
\* highest registration (`latest`).
EffOf(m) ==
    LET B == {b \in Ballots : kind[b] = Reconf /\ m \in replied[b]}
    IN  IF B = {} THEN C0 ELSE cfgOf[Max(B)]
LatestCfgs(m) == {r[2] : r \in {x \in reg[m] : \A y \in reg[m] : y[1] <= x[1]}}
Reported(n, m) ==
    {<<t[1], m>> : t \in {x \in tomb[m] :
        x[1] \in belief[n][2] \cup EffOf(m) \cup UNION LatestCfgs(m)}}

\* Fix = "report": n hears the probe answers of the quorum Q, and learns
\* which of them hold which node retired. The answer moves the belief in
\* `Probe` or `ProbeFallBack`; learning first and adopting after is a
\* larger set of behaviours than the one step of the code.
ProbeLearn(n, Q) ==
    /\ Fix = "report"
    /\ n \notin retired \cup crashed
    /\ LET L == learned[n] \cup UNION {Reported(n, m) : m \in Q}
       IN  /\ L # learned[n]
           /\ learned' = [learned EXCEPT ![n] = L]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts>>
    /\ UNCHANGED <<crashed, refused, failed, released, known, stopped>>

\* The five conditions of `ColocatedNode::may_retire`.
MayRetire(n, w) ==
    /\ n \notin retired \cup crashed
    /\ w \in eff
    /\ n \notin belief[n][2]
    /\ ~ IsLeader(n)
    /\ w > fence[n]
    /\ belief[n][1] = w

\* The ask of #1002: m says yes if no record above w names n. m judges the
\* ask while n may still retire. No guard on <<m, w>> \notin acks[n]: a
\* second yes adds nothing.
AskOne(n, w, m) ==
    /\ MayRetire(n, w)
    /\ OperatorRule =>
          ~ \E b \in Ballots : b > w /\ status[b] # "idle" /\ kind[b] = Reconf /\ n \in cfgOf[b]
    /\ <<n, w>> \notin released[m]
    /\ \A r \in reg[m] : ~ (r[1] > w /\ n \in r[2])
    /\ acks' = [acks EXCEPT ![n] = @ \cup {<<m, w>>}]
    /\ tomb' = [tomb EXCEPT ![m] = IF Ask # "quorum" THEN @ \cup {<<n, w>>} ELSE @]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, replied, hist, hwm,
                   belief, fence, prom, eff, retired, restarts>>
    /\ UNCHANGED rvars

Asked(n, w) ==
    LET A == {m \in Matchmakers : <<m, w>> \in acks[n]}
    IN  CASE Ask = "none" -> TRUE
          [] Ask = "allTomb" -> A = Matchmakers
          [] OTHER -> A \in MMQuorums

Retire(n, w) ==
    /\ MayRetire(n, w)
    /\ Asked(n, w)
    /\ <<n, w>> \notin failed
    /\ OperatorRule =>
          ~ \E b \in Ballots : b > w /\ status[b] # "idle" /\ kind[b] = Reconf /\ n \in cfgOf[b]
    /\ retired' = retired \cup {n}
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, restarts>>
    /\ UNCHANGED rvars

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
    /\ stopped' = IF Skip
                  THEN stopped \cup {b \in Ballots : owner[b] = n /\ status[b] = "leading"}
                  ELSE stopped
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts, refused,
                   failed, released, learned, known>>


\* m refuses the reconfiguration b, as `MatchRefusal::Retired`, and the
\* leader records the refusal (`Matchmaking::refuse_retired`). A matchmaker
\* refuses such a registration with and without Abandon; only
\* AbandonRetired reads the record. The code records a refusal only while
\* the campaign matches and only from a matchmaker that did not register
\* it; the model has no guard on either. A refusal of a ballot past matching
\* is read by nothing (AbandonRetired takes only a matching ballot), and
\* the abandon that a refusal may bring is always safe: it ends a campaign.
RefuseRetired(b, m) ==
    /\ kind[b] = Reconf \/ Skip
    /\ TombNames(m, b)
    /\ refused' = [refused EXCEPT ![b] = @ \cup {m}]
    /\ learned' = [learned EXCEPT ![owner[b]] =
                      IF Skip
                      THEN @ \cup {<<t[1], m>> : t \in {x \in tomb[m] : x[1] \in cfgOf[b]}}
                      ELSE @]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts, crashed,
                   failed, released, known, stopped>>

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

\* Fix = "release": m answers the running check of n at w with a
\* registration above w that names n. The check fails: n never retires on
\* it. The answer reaches n whatever n believes now.
AskFail(n, w, m) ==
    /\ Fix = "release"
    /\ n \notin retired \cup crashed
    /\ \E a \in acks[n] : a[2] = w
    /\ \E r \in reg[m] : r[1] > w /\ n \in r[2]
    /\ failed' = failed \cup {<<n, w>>}
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, tomb, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts, crashed,
                   refused, released, learned, known, stopped>>

\* n releases the failed check at m: m drops its record and refuses a late
\* ask of that check.
Release(n, w, m) ==
    /\ <<n, w>> \in failed
    /\ <<n, w>> \notin released[m]
    /\ tomb' = [tomb EXCEPT ![m] = @ \ {<<n, w>>}]
    /\ released' = [released EXCEPT ![m] = @ \cup {<<n, w>>}]
    /\ UNCHANGED <<status, owner, cfgOf, kind, reg, wm, replied, hist, hwm,
                   belief, fence, prom, eff, acks, retired, restarts, crashed,
                   refused, failed, learned, known, stopped>>

Next ==
    \/ \E n \in Nodes, b \in Ballots : Campaign(n, b) \/ Hear(n, b)
    \/ \E n \in Nodes, b \in Ballots, c \in Configs : Reconfigure(n, b, c)
    \/ \E b \in Ballots, m \in Matchmakers : Register(b, m) \/ Gc(b, m)
    \/ \E b \in Ballots : MatchDone(b) \/ Phase1Done(b) \/ Effective(b)
    \/ \E n \in Nodes : Restart(n)
    \/ \E n \in Nodes, Q \in MMQuorums : Probe(n, Q)
    \/ \E n \in Nodes, Q \in MMQuorums : ProbeFallBack(n, Q)
    \/ \E n \in Nodes, Q \in MMQuorums : ProbeLearn(n, Q)
    \* The switch Ask takes or leaves whole steps here.
    \/ \E n \in Nodes, w \in Ballots : Retire(n, w)
    \/ Ask # "none" /\ \E n \in Nodes, w \in Ballots, m \in Matchmakers : AskOne(n, w, m)
    \/ \E n \in Nodes : Crash(n)
    \/ \E b \in Ballots, m \in Matchmakers : RefuseRetired(b, m)
    \/ \E b \in Ballots : AbandonRetired(b)
    \/ \E n \in Nodes, w \in Ballots, m \in Matchmakers : AskFail(n, w, m) \/ Release(n, w, m)

Spec == Init /\ [][Next]_vars

\* The liveness checks: the matchmakers answer a campaign, the campaign
\* closes at a quorum, and the leader acts on refusals.
Fairness ==
    /\ \A b \in Ballots, m \in Matchmakers : WF_vars(Register(b, m))
    /\ \A b \in Ballots : WF_vars(MatchDone(b))
    /\ \A b \in Ballots, m \in Matchmakers : WF_vars(RefuseRetired(b, m))
    /\ \A b \in Ballots : WF_vars(AbandonRetired(b))
LiveSpec == Spec /\ Fairness

\* Fix = "release": a node hears each failed answer and releases the check
\* at each matchmaker.
ReleaseSpec ==
    /\ Spec
    /\ \A n \in Nodes, w \in Ballots, m \in Matchmakers :
          WF_vars(AskFail(n, w, m)) /\ WF_vars(Release(n, w, m))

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
\* back to the bootstrap, and with Fix = "skip" when no matchmaker quorum
\* takes it.
BeliefUp(n) ==
    \/ belief'[n][1] >= belief[n][1]
    \/ belief'[n] = <<0, C0>>
    \/ Skipped(n, belief[n][2])

BeliefGrows == [][\A n \in Nodes : BeliefUp(n)]_vars

\* Not a real property. With Fix = "skip", TLC must find a trace where a
\* skipped belief falls back below itself (`skip_falls_reach`).
NoFallBack ==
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
\* that the configuration of b names. No matchmaker drops a record of
\* tomb in its generation (the model has one).
RefusedNamesTomb == \A b \in Ballots : \A m \in refused[b] : TombNames(m, b)

\* No reconfiguration that opens names a node that a matchmaker holds
\* retired. A reconfiguration that opened before the record can still be
\* refused; #1065 (retired reconfiguration) abandons it.
NoTombNamed ==
    [][\A b \in Ballots :
          (status[b] = "idle" /\ status'[b] # "idle" /\ kind'[b] = Reconf)
              => \A m \in Matchmakers : \A t \in tomb[m] : t[1] \notin cfgOf'[b]]_vars

\* Not a real invariant. TLC must find a trace where a reconfiguration
\* names again a node that an earlier reconfiguration left out: this shows
\* that the model reaches the exception of `Spare`.
NoSpareBooked ==
    ~ \E r, b \in Ballots :
        /\ r < b
        /\ status[r] # "idle" /\ kind[r] = Reconf
        /\ status[b] # "idle" /\ kind[b] = Reconf
        /\ cfgOf[b] \ cfgOf[r] # {}

\* Not a real property. Under `Spare = "unvoted"`, TLC must find a
\* reconfiguration that names again a removed node whose fence is above 0:
\* this shows that the rule of #1718 books a node that `Spare = "rule"`
\* keeps out.
NoFencedSpareBooked ==
    [][\A b \in Ballots :
          (status[b] = "idle" /\ status'[b] # "idle" /\ kind'[b] = Reconf)
              => \A x \in cfgOf'[b] \cap Removed : fence[x] = 0]_vars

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

\* #1692 (no leader after a check of a named node): some live node can
\* still open a campaign that a matchmaker quorum registers. It may first
\* follow a leadership above its belief or take a probe. With Fix = "skip",
\* a campaign on a belief that no matchmaker quorum takes hears the refusal
\* of each matchmaker that holds a node of it retired (`Taught`), and a
\* skipped belief is no option. A node outside its belief never campaigns
\* on it: it hears no refusal, and only Fix = "report" teaches it. When it fails,
\* every live node is held on a configuration that no matchmaker quorum
\* takes: once the leader stops, no leader is elected again, since a belief
\* only goes back at a restart.
\* Only a member campaigns on its belief, so only a member hears those
\* refusals; with Fix = "report", a probe from outside hears the same nodes
\* in the answers of every matchmaker (a probe asks again on each election
\* timeout, and a late answer counts).
HeldIn(c) == UNION {{<<t[1], m>> : t \in {x \in tomb[m] : x[1] \in c}} : m \in Matchmakers}
Taught(n) ==
    learned[n] \cup
        IF ~ Skip \/ Registrable(belief[n][2]) THEN {}
        ELSE IF n \in belief[n][2] \/ Fix = "report" THEN HeldIn(belief[n][2])
        ELSE {}

Options(n) ==
    {o \in {belief[n]} : ~ SkippedBy(Taught(n), o[2])}
    \cup {<<b, cfgOf[b]>> : b \in {x \in Ballots : status[x] = "leading" /\ x \notin stopped /\ x > belief[n][1]}}
    \cup {e \in {EffCfgBy(Taught(n), Q) : Q \in MMQuorums} : ProbeTakesBy(Taught(n), n, e)}
    \cup {<<belief[n][1], c>> :
              c \in {FallBackBy(Taught(n), n, Q) :
                        Q \in {P \in MMQuorums : /\ Skip
                                                 /\ SkippedBy(Taught(n), belief[n][2])
                                                 /\ ~ SkippedBy(Taught(n), FallBackBy(Taught(n), n, P))}}}

Takeover ==
    \E n \in Nodes \ (retired \cup crashed) :
        \E o \in Options(n) : n \in o[2] /\ Registrable(o[2])

\* The same, as a liveness property: a state with no takeover never lasts.
TakeoverLive == []<>Takeover

=============================================================================
