------------------------------ MODULE NodeTrace ------------------------------
(***************************************************************************)
(* The binding of the walks of the `consensus-sim` cluster to the actions  *)
(* of `Node` (#1198 (trace checking), #1306 (trace specs extend the        *)
(* checked model)): `Node`, forced to follow the events that one walk      *)
(* recorded (`crates/sim/consensus-sim/src/cluster/trace.rs`). `l` is the  *)
(* index of the next event.                                                *)
(*                                                                         *)
(* Each event is one action of `Node` with its arguments, so TLC has       *)
(* nothing to guess. The other fields of an event are what the code        *)
(* observed, and the binding asks that they are the model's: the report of *)
(* a promise, the frontier of a win and the slots it knew learned, the     *)
(* read fence of a basis, the index of a served read. Three events are no  *)
(* step when the model already holds what they say: a `propose` of a slot  *)
(* whose `Accept` a win or a probe sent, an `accept` of the leader's own   *)
(* round that the model recorded when the round opened (`Allocate`), a     *)
(* `learn` of a slot the node learned. A `direct` is the check `Direct`.   *)
(* This module defines no step of its own.                                 *)
(*                                                                         *)
(* An event also asks for each check of the code that no rule of `Node`    *)
(* needs, so that TLC judges `Node` without it: a step the node already    *)
(* took (a vote, a record, a GC ask or ack, a step down, a fan-out, a      *)
(* close, a retire, a registration), the order of the learns of a node,    *)
(* a registration below the watermark of a matchmaker, the leader of a     *)
(* delegation, the prefix that a restart keeps, a compaction below the     *)
(* chosen prefix, a basis that moves forward, and the members a round of   *)
(* a reader counts (members of the configuration of its basis: the binding *)
(* checks the configuration, not the row the code asked).                  *)
(*                                                                         *)
(* Each trace spec of this folder extends this module, and its             *)
(* configuration names the invariants its walk must keep. The walk writes  *)
(* the constants of the run (`TraceAcceptors`, `TraceOwner`, ...), and the *)
(* bounds come from the events. Ballots are the ranks of the code's        *)
(* `(round, node)` ballots in the run, from 1. Nodes, matchmakers and      *)
(* commands are strings; `Noop` is "noop". A watermark, a fence or an      *)
(* index that is none is -1.                                               *)
(***************************************************************************)
EXTENDS Node, Trace, Grid, TLC

VARIABLE l

e == Trace[l]

-----------------------------------------------------------------------------
(* The constants of the run *)

\* The events of one kind.
Events(kind) == {i \in 1..Len(Trace) : Trace[i].event = kind}

RunRestarts == Cardinality(Events("restart"))
\* Each rotten vote, and each learned record of a prefix that a boot read
\* faulty. A learned record above the prefix that a restart lost is no fault:
\* a crash may lose it.
RunFaults ==
  Cardinality(Events("rot")) + Cardinality(Events("rotlearned"))
RunPaged == \E i \in Events("promise") : "upto" \in DOMAIN Trace[i]
RunFloors == Events("compact") \cup Events("trim") \cup Events("fold") # {}
\* The trace keeps the steps of the replicas.
RunReplicas == Events("rlearn") # {}
RunCrashes == Cardinality(Events("crash"))
RunStepDowns == Events("stepdown") # {}
RunMoves == Events("move") # {}
RunMaxPos ==
  LET P == {Trace[i].high : i \in Events("fold")} \cup {Trace[i].first : i \in Events("fold")}
  IN IF P = {} THEN 0 ELSE Max(P)
RunMatchmaking == TraceMatchmakers # {}
RunReads == Events("basis") \cup Events("applied") \cup Events("readstart") # {}

\* The configuration of plain Multi-Paxos: every acceptor.
RunStatic == TraceAcceptors

\* The quorums of configuration c: its majorities, or the grid of
\* `TraceCols` columns over its members in row-major order (`TraceLayouts`).
\* A driver may name the column of a round and the leader moves a stalled
\* round to the next column, so a Phase-2 quorum is any whole column. A ballot that selected
\* no configuration yet has no quorum.
Layout(c) == CHOOSE M \in TraceLayouts : GridMembers(M) = c
RunP1(c) ==
  IF c = {} THEN {} ELSE IF TraceCols = 0 THEN Maj(c) ELSE GridQ1(Layout(c), TraceCols, 0)
RunP2(c) ==
  IF c = {} THEN {} ELSE IF TraceCols = 0 THEN Maj(c) ELSE GridQ2(Layout(c), TraceCols)

\* Each grid configuration of the run has one layout, and it tiles its grid
\* (`QuorumSystem::admits`).
ASSUME TraceCols = 0 \/
         \A c \in TraceConfigs \cup {TraceAcceptors} :
           c \in {GridMembers(M) : M \in TraceLayouts} =>
             /\ Cardinality({M \in TraceLayouts : GridMembers(M) = c}) = 1
             /\ GridAdmits(Layout(c), TraceCols)

-----------------------------------------------------------------------------
(* The events *)

TraceInit == Init /\ l = 1

\* A malformed event is a rejection, not a TLC error.
Has(f) == f \in DOMAIN e

\* Whether an event before the current one is a `name` event that agrees
\* with the current one on each field of `fs`. The walk records some steps
\* once only (the first `propose` of a (ballot, slot)): a second record of such a step is no step of the run.
TracedBefore(name, fs) ==
  \E j \in 1..(l - 1) :
    /\ Trace[j].event = name
    /\ \A f \in fs : f \in DOMAIN Trace[j] /\ f \in DOMAIN e /\ Trace[j][f] = e[f]

IsNode(f) == Has(f) /\ e[f] \in Acceptors
IsMatchmaker == Has("mm") /\ e.mm \in Matchmakers
IsBallot == Has("bal") /\ e.bal \in Ballots
IsSlot == Has("slot") /\ e.slot \in Slots
IsValue == Has("val") /\ e.val \in Values
IsRep == Has("rep") /\ e.rep \in Replicas
IsCtx == Has("ctx") /\ e.ctx \in Ctxs
IsProxy == Has("proxy") /\ e.proxy \in Proxies
IsFloor == Has("floor") /\ e.floor \in 1..NS

\* The vote at slot s that a promise reports.
Reported(s) ==
  IF \E r \in e.rep : r.slot = s
  THEN LET r == CHOOSE r \in e.rep : r.slot = s IN [bal |-> r.bal, val |-> r.val]
  ELSE NoVote

\* The report of a promise from `lo` up to `hi` is node a's records there.
ReportHeld(a, lo, hi) ==
  /\ \A r \in e.rep : r.slot \in Slots /\ lo <= r.slot /\ r.slot < hi
  /\ \A s \in Slots : lo <= s /\ s < hi => vote[a][s] = Reported(s)

\* A promise: one page from `from` to the end, that raised the acceptor; or
\* a page up to `upto` (-1: the last page) with paged promises.
TPromise ==
  /\ e.event = "promise" /\ IsNode("acc") /\ IsBallot /\ Has("from") /\ Has("rep")
  /\ e.from \in 0..NS
  /\ IF Has("upto")
     THEN LET hi == IF e.upto < 0 THEN NS ELSE e.upto
          IN /\ hi \in 0..NS
             /\ ReportHeld(e.acc, e.from, hi)
             /\ Page(e.acc, e.bal, e.from, hi)
     ELSE /\ prom[e.acc] < e.bal
          /\ [type |-> "1a", bal |-> e.bal, from |-> e.from] \in msgs
          /\ ReportHeld(e.acc, e.from, NS)
          /\ Page(e.acc, e.bal, e.from, NS)

\* A prepare: `hist` is the code's `H_b`, the model's history less the
\* configurations that only abandoned ballots registered.
TPrepare ==
  /\ e.event = "prepare" /\ IsBallot /\ IsNode("owner") /\ Has("from") /\ Has("hist")
  /\ Owner[e.bal] = e.owner
  /\ e.from = From(e.owner)
  /\ Prepare(e.bal)
  /\ Matchmaking =>
       /\ e.hist \subseteq hist'[e.bal]
       /\ \A c \in hist'[e.bal] \ e.hist : AbandonedIn(e.bal, c, msgs')

\* A move of a leader to the next ballot it owns, with the frontier its
\* fence Phase 1 asks from. The model takes `H_b` from the matchmaker
\* answers, as the code does; a `cover` judges it. `known`: the slots the
\* leader knows chosen below its frontier, whose rounds it closed.
TMove ==
  /\ e.event = "move" /\ IsBallot /\ Has("front") /\ Has("known")
  /\ (\A k \in e.known : k.slot \in Slots /\ k.val \in Values /\ Chosen(k.slot, k.val)) = TRUE
  /\ MoveKnown(e.bal, {k.slot : k \in e.known})
  /\ front'[e.bal] = e.front

TPropose ==
  /\ e.event = "propose" /\ IsBallot /\ IsSlot /\ IsValue /\ IsNode("by")
  /\ ~TracedBefore("propose", {"bal", "slot"})
  /\ \/ leads[e.by] = e.bal /\ Allocate(e.by, e.slot, e.val)
     \/ Owner[e.bal] = e.by /\ Probe(e.bal, e.slot, e.val)
     \/ /\ [type |-> "2a", bal |-> e.bal, slot |-> e.slot, val |-> e.val] \in msgs
        /\ UNCHANGED vars

\* A learn of a slot the node holds is no step. A new learn grows the
\* chosen prefix of the node, or comes from the tally of its leader.
TLearn ==
  /\ e.event = "learn" /\ IsNode("node") /\ IsSlot /\ IsValue
  /\ IF learned[e.node][e.slot] = e.val
     THEN UNCHANGED vars
     ELSE /\ learned[e.node][e.slot] = None
          /\ (\/ \A t \in Slots : t < e.slot => Holds(e.node, t)
              \/ leads[e.node] # 0 /\ ChosenAt(leads[e.node], e.slot, e.val)) = TRUE
          /\ Learn(e.node, e.slot, e.val)

\* A vote; the first record of the leader's own round, which the model
\* wrote when the round opened, is no step.
TAccept ==
  /\ e.event = "accept" /\ IsNode("acc") /\ IsBallot /\ IsSlot /\ IsValue
  /\ \/ /\ vote[e.acc][e.slot] # [bal |-> e.bal, val |-> e.val]
        /\ Accept(e.acc, e.bal, e.slot, e.val)
     \/ /\ Has("own") /\ e.own = TRUE
        /\ ~TracedBefore("accept", {"acc", "bal", "slot"})
        /\ vote[e.acc][e.slot] = [bal |-> e.bal, val |-> e.val]
        /\ UNCHANGED vars

\* A win, with the frontier of the owner and the slots below it that the
\* owner knows chosen, each chosen with that value.
TWin ==
  /\ e.event = "win" /\ IsBallot /\ Has("front")
  /\ Win(e.bal)
  /\ nxt'[Owner[e.bal]] = e.front
  /\ front'[e.bal] = e.front
  /\ Has("known") =>
       (\A k \in e.known : k.slot \in Slots /\ k.val \in Values /\ Chosen(k.slot, k.val)) = TRUE

\* The read basis of a node, with the fence the code holds.
TBasis ==
  /\ e.event = "basis" /\ IsNode("node") /\ IsBallot /\ Has("fence")
  /\ rbasis[e.node].bal <= e.bal
  /\ Basis(e.node, e.bal)
  /\ rbasis'[e.node].fence = e.fence

\* A round of a client reader on its basis, with the fence the code holds.
\* A plain deployment reads on the zero ballot.
TReadStart ==
  /\ e.event = "readstart" /\ Has("bal") /\ e.bal \in 0..NB /\ IsCtx /\ Has("fence")
  /\ ReadStart(e.ctx, e.bal)
  /\ rds'[e.ctx].fence = e.fence

\* A node or a replica serves the reads of a round, at the index the code
\* gave.
TReadServe ==
  /\ e.event = "readserve" /\ Has("at") /\ e.at \in Acceptors \cup Replicas /\ IsCtx
  /\ Has("index")
  /\ ReadServe(e.at, e.ctx)
  /\ rds'[e.ctx].index = e.index

\* An answer to a read, with the watermark the code sent.
TReadAck ==
  /\ e.event = "readack" /\ IsNode("acc") /\ Has("ctx") /\ e.ctx \in Ctxs /\ Has("wm")
  /\ Has("fence") /\ e.fence \in -1..NB
  /\ e.wm = VoteWatermark(e.acc)
  /\ ReadAck(e.acc, e.ctx, e.fence)

Step ==
  \/ TPrepare
  \/ TPromise
  \/ TWin
  \/ TMove
  \/ e.event = "cover" /\ IsBallot /\ Cover(e.bal)
  \/ TPropose
  \/ TAccept
  \/ e.event = "record" /\ IsNode("node") /\ IsBallot /\ IsSlot /\ IsValue
       /\ vote[e.node][e.slot] # [bal |-> e.bal, val |-> e.val]
       /\ Record(e.node, e.bal, e.slot, e.val)
  \/ TLearn
  \/ e.event = "restart" /\ IsNode("node") /\ Has("upto") /\ e.upto \in 0..NS
       /\ Has("led") /\ e.led = leads[e.node]
       /\ Has("lost") /\ e.lost \subseteq Slots
       /\ Restart(e.node, e.upto, e.lost)
  \/ e.event = "stepdown" /\ IsNode("node") /\ leads[e.node] # 0 /\ StepDown(e.node)
  \/ e.event = "direct" /\ IsBallot /\ IsSlot /\ IsValue /\ Direct(e.bal, e.slot, e.val)
  \/ e.event = "delegate" /\ IsBallot /\ IsSlot /\ IsValue /\ IsProxy
       /\ Led(e.bal) /\ Proposed(e.bal, e.slot) = e.val
       /\ Delegate(e.bal, e.slot, e.proxy)
  \/ e.event = "fanout" /\ IsBallot /\ IsSlot /\ IsValue /\ IsProxy
       /\ Fanout(e.proxy, e.bal, e.slot, e.val)
  \/ e.event = "commit" /\ IsBallot /\ IsSlot /\ IsValue /\ IsProxy
       /\ round[e.proxy][e.slot][e.bal].val = e.val
       /\ Decide(e.proxy, e.slot, e.bal)
  \/ e.event = "crash" /\ IsProxy /\ Crash(e.proxy)
  \/ e.event = "select" /\ IsBallot /\ Has("cfg") /\ e.cfg \in Configs /\ Select(e.bal, e.cfg)
  \/ e.event = "register" /\ IsMatchmaker /\ IsBallot
       /\ ~(\E r \in answers[e.bal] : r.mm = e.mm)
       /\ e.bal >= wm[e.mm]
       /\ Register(e.mm, e.bal)
  \/ e.event = "gcask" /\ IsBallot /\ RunMatchmaking
     /\ [type |-> "ga", bal |-> e.bal] \notin msgs /\ GcAsk(e.bal)
  \/ e.event = "gcack" /\ IsMatchmaker /\ IsBallot
       /\ [type |-> "gb", mm |-> e.mm, bal |-> e.bal] \notin msgs /\ GcAck(e.mm, e.bal)
  \/ e.event = "retire" /\ IsNode("node") /\ Live(e.node) /\ Shutdown(e.node)
  \/ e.event = "fold" /\ IsSlot /\ Has("high") /\ Has("first")
       /\ e.high \in 0..MaxPos /\ e.first \in 0..MaxPos
       /\ Fold(e.slot, e.high, e.first)
  \/ e.event = "compact" /\ IsNode("node") /\ IsFloor
       /\ (\A s \in Slots : s < e.floor => Holds(e.node, s))
       /\ Compact(e.node, e.floor)
  \/ e.event = "trim" /\ IsNode("node") /\ IsFloor /\ Trim(e.node, e.floor)
  \/ e.event = "report" /\ IsNode("node") /\ Has("wm") /\ e.wm \in 0..NS
       /\ Report(e.node, e.wm)
  \/ e.event = "afloor" /\ IsNode("node") /\ IsFloor /\ RaiseFloor(e.node, e.floor)
  \/ e.event = "taught" /\ IsNode("node") /\ IsNode("from") /\ IsFloor
       /\ TaughtFloor(e.node, e.from, e.floor)
  \/ e.event = "rot" /\ IsNode("node") /\ IsSlot /\ IsBallot /\ Rot(e.node, e.slot, e.bal)
  \/ e.event = "rotlearned" /\ IsNode("node") /\ IsSlot /\ RotLearned(e.node, e.slot)
  \/ e.event = "hole" /\ IsNode("node") /\ Has("slot") /\ e.slot \in -1..(NS - 1)
       /\ Hole(e.node, e.slot)
  \/ e.event = "rlearn" /\ IsRep /\ IsBallot /\ IsSlot /\ IsValue
       /\ RLearn(e.rep, e.bal, e.slot, e.val)
  \/ e.event = "rapply" /\ IsRep /\ IsSlot /\ RApply(e.rep, e.slot)
  \/ e.event = "rcompact" /\ IsRep /\ IsFloor /\ RCompact(e.rep, e.floor)
  \/ e.event = "rtrim" /\ IsRep /\ IsFloor /\ RTrim(e.rep, e.floor)
  \/ e.event = "rreport" /\ IsRep /\ Has("wm") /\ e.wm \in 0..NS
       /\ (RunReplicas => \A s \in Slots : s < e.wm => RHolds(e.rep, s))
       /\ RReport(e.rep, e.wm)
  \/ e.event = "rboot" /\ IsRep /\ Has("from") /\ e.from \in 0..NS /\ RBoot(e.rep, e.from)
  \/ TReadAck
  \/ TBasis
  \/ TReadStart
  \/ e.event = "readfold" /\ IsNode("acc") /\ IsCtx
       /\ e.acc \in ReadCfg(rds[e.ctx].b)
       /\ ReadFold(e.acc, e.ctx)
  \/ TReadServe
  \/ e.event = "applied" /\ IsSlot /\ Applied(e.slot)

TraceNext == l <= Len(Trace) /\ Step /\ l' = l + 1

TraceSpec == TraceInit /\ [][TraceNext]_<<l, vars>>

\* Violated exactly when a behaviour matched every event: the trace is
\* accepted.
TraceUnfinished == l <= Len(Trace)
=============================================================================
