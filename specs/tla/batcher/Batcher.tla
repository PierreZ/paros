------------------------------- MODULE Batcher -------------------------------
(***************************************************************************)
(* The batcher and the unbatcher of Compartmentalized Paxos (section 3.5)  *)
(* as `paros-consensus` builds them (`Batcher`, `Unbatcher`), with the     *)
(* network of the batcher walk of `consensus-sim` (#1306 (trace specs      *)
(* extend the checked model)): `BatcherTrace` extends this module, and TLC *)
(* checks it here on bounded instances (`checks.txt`).                     *)
(*                                                                         *)
(* `compartments/` checks the batcher inside the log, with Paxos under it. *)
(* This model is the walk's shape: writers push writes of several          *)
(* multi-writer journals into one batcher, a batch lands whole at its      *)
(* journal's leader with no Paxos under it, and the network drops and      *)
(* duplicates batches and answers (a batch may land twice, a batch that a  *)
(* node refused goes again to a new leader, and a copy that a client sent  *)
(* again goes to every node, alone in a batch of its own: each is a second *)
(* landing, docs/knowledge/concepts/batchers.md). A batch of one write     *)
(* split out of a lane is reachable here too: a `Crash` loses the lane,    *)
(* the write is pushed again and flushed alone. `Land` lands any batch any *)
(* number of times, so the node a batcher sends to changes no rule here.   *)
(* Each write is a request of its writer, with the writer's count `k` as   *)
(* its request id. The replica runs each request of a landed batch alone,  *)
(* in batch order,                                                         *)
(* through the client table (Compartmentalized Paxos section 3.3,          *)
(* frankenpaxos `Replica`): a request whose writer already ran this one or *)
(* a later one in the journal runs nothing. The steps:                     *)
(*   - `Write`: writer w makes its write t, numbered k, of n records and   *)
(*     `bytes` bytes for journal j;                                        *)
(*   - `Push`: the write joins the lane of its journal (`Batcher::push`).  *)
(*     It fits the limits alone, and the lane with it stays within the     *)
(*     limits: a lane that would not is flushed first;                     *)
(*   - `Flush`: a batch leaves the batcher. It is the whole lane of its    *)
(*     journal, in push order, or one write alone (over the limits by      *)
(*     itself), after its lane flushed;                                    *)
(*   - `Crash`: the batcher stops and loses its lanes; a new one starts    *)
(*     empty;                                                              *)
(*   - `Land`: a batch lands at its journal, once or more: each write that *)
(*     runs takes the next positions, in batch order. An empty write takes *)
(*     none: the journal refuses it, and its answer names the position it  *)
(*     would have taken (a range of no record, as the refusal's view);     *)
(*   - `Answer`: a writer hears the range of its write, from the result    *)
(*     batch of a landing that holds it (`Unbatcher::scatter`).            *)
(*                                                                         *)
(* Constants: `Tokens`, the writes; `Writers`; `MaxK`, the highest count  *)
(* of a writer; `Journals`; `MaxRecords` and `MaxBytes`, the limits of a   *)
(* batch; `MaxN` and `MaxB`, the largest write the writers make;           *)
(* `MaxBatches`, `MaxLog` and `MaxPushes`, the bounds of a check (a writer *)
(* may push a write again, after a crash).                                 *)
(* The model is wider than the code in one place: a writer may hear its    *)
(* write from any landing once the write ran, also from a landing where it *)
(* was stale and the code sends no reply. The answer then names the range  *)
(* it ran to, as a `Repeat` does, so no rule hides behind it.              *)
(* Rules, each with a control:                                             *)
(*   Order    "push": a flush sends its lane in push order (the rule).     *)
(*            "any": a control, it sends the lane in any order.            *)
(*   Scatter  "batch": a write's position is where the replica ran it (the *)
(*            rule). "lane": a control, the landing's position plus the    *)
(*            records of the writes before it in its lane now, as an       *)
(*            unbatcher that reads the batcher's state and not the result. *)
(*   Table    "client": the replica runs a write once (the rule). "none":  *)
(*            a control, it runs each write of each landing.               *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Tokens, Writers, MaxK, Journals, MaxRecords, MaxBytes, MaxN, MaxB, MaxBatches,
          MaxLog, MaxPushes, Order, Scatter, Table

ASSUME Order \in {"push", "any"}
ASSUME Scatter \in {"batch", "lane"}
ASSUME Table \in {"client", "none"}

VARIABLES writes,  \* each write made: its writer, count, journal, records and bytes
          pushed,  \* each write pushed, in push order
          lanes,   \* journal: the writes of its lane, in push order
          batches, \* each batch sent: its journal and its writes
          logs,    \* journal: the write of each record, in landing order
          landed,  \* the landings: a batch and its position
          answers, \* the answers heard: a write, a position and a count
          ran      \* each write the replica ran: the position it took

vars == <<writes, pushed, lanes, batches, logs, landed, answers, ran>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x

RECURSIVE Records(_), Bytes(_)
\* The records and the bytes of a sequence of writes.
Records(ws) == IF ws = <<>> THEN 0 ELSE writes[Head(ws)].n + Records(Tail(ws))
Bytes(ws) == IF ws = <<>> THEN 0 ELSE writes[Head(ws)].bytes + Bytes(Tail(ws))

Made(t) == t \in DOMAIN writes

\* A write that goes alone: over the limits by itself.
Alone(t) == writes[t].n > MaxRecords \/ writes[t].bytes > MaxBytes

\* The orders of the sequence s: s itself, or with `Order = "any"` any
\* permutation of it.
Orders(s) ==
  IF Order = "push" THEN {s}
  ELSE {p \in [1..Len(s) -> {s[i] : i \in 1..Len(s)}] :
          \A i \in 1..Len(s) : Cardinality({k \in 1..Len(s) : p[k] = s[i]}) =
                               Cardinality({k \in 1..Len(s) : s[k] = s[i]})}

\* The records of the writes `ws`, in order: one entry for each record.
RECURSIVE Spread(_)
Spread(ws) == IF ws = <<>> THEN <<>>
              ELSE [i \in 1..writes[Head(ws)].n |-> Head(ws)] \o Spread(Tail(ws))

TypeOK ==
  /\ lanes \in [Journals -> Seq(Tokens)]
  /\ \A j \in Journals : Len(logs[j]) <= MaxLog

Init ==
  /\ writes = [t \in {} |-> 0]
  /\ pushed = <<>>
  /\ lanes = [j \in Journals |-> <<>>]
  /\ batches = <<>>
  /\ logs = [j \in Journals |-> <<>>]
  /\ landed = {}
  /\ answers = {}
  /\ ran = [t \in {} |-> 0]

-----------------------------------------------------------------------------

\* Writer w makes its write t, numbered k, of n records and b bytes for
\* journal j (`Next` takes j from `Journals`). A writer numbers its writes
\* with a count that grows.
Write(t, w, k, j, n, b) ==
  /\ ~Made(t)
  /\ \A u \in DOMAIN writes : writes[u].wr = w => writes[u].k < k
  /\ writes' = [x \in DOMAIN writes \cup {t} |->
                  IF x = t THEN [wr |-> w, k |-> k, jr |-> j, n |-> n, bytes |-> b]
                  ELSE writes[x]]
  /\ UNCHANGED <<pushed, lanes, batches, logs, landed, answers, ran>>

\* Write t joins the lane of its journal.
Push(t) ==
  /\ Made(t)
  /\ Len(pushed) < MaxPushes
  /\ LET j == writes[t].jr
     IN /\ ~Alone(t)
        /\ Records(lanes[j]) + writes[t].n <= MaxRecords
        /\ Bytes(lanes[j]) + writes[t].bytes <= MaxBytes
        /\ lanes' = [lanes EXCEPT ![j] = Append(@, t)]
  /\ pushed' = Append(pushed, t)
  /\ UNCHANGED <<writes, batches, logs, landed, answers, ran>>

\* Batch ws of journal j leaves the batcher (`Next` takes j from `Journals`):
\* the lane of j, never empty (`BatchFits`), or one write alone after its
\* lane flushed. The batcher gets the write that goes alone as it gets every
\* write, so it is pushed too (`SendOrder`).
Flush(j, ws) ==
  /\ Len(batches) < MaxBatches
  /\ \/ /\ lanes[j] # <<>>
        /\ ws \in Orders(lanes[j])
        /\ lanes' = [lanes EXCEPT ![j] = <<>>]
        /\ UNCHANGED pushed
     \/ /\ Len(ws) = 1
        /\ Made(ws[1]) /\ writes[ws[1]].jr = j /\ Alone(ws[1])
        /\ lanes[j] = <<>>
        /\ pushed' = Append(pushed, ws[1])
        /\ UNCHANGED lanes
  /\ batches' = Append(batches, [jr |-> j, ws |-> ws])
  /\ UNCHANGED <<writes, logs, landed, answers, ran>>

\* The batcher stops and loses its lanes.
Crash ==
  /\ lanes' = [j \in Journals |-> <<>>]
  /\ UNCHANGED <<writes, pushed, batches, logs, landed, answers, ran>>

\* The client table: a write runs nothing when its writer already ran it,
\* or a later write, in its journal (`ex`: the writes that ran).
Skip(t, ex) ==
  /\ Table = "client"
  /\ \E u \in DOMAIN ex : /\ writes[u].wr = writes[t].wr
                          /\ writes[u].jr = writes[t].jr
                          /\ writes[u].k >= writes[t].k

\* The replica runs the writes `ws` of a batch alone, in order, from
\* position `at`, over the runs `ex`: the runs after it (a write keeps the
\* position of its first run) and the writes that ran, in order.
RECURSIVE Run(_, _, _, _)
Run(ws, ex, at, out) ==
  IF ws = <<>> THEN [ex |-> ex, out |-> out]
  ELSE LET t == Head(ws)
       IN IF Skip(t, ex) THEN Run(Tail(ws), ex, at, out)
          ELSE Run(Tail(ws),
                   IF t \in DOMAIN ex THEN ex
                   ELSE [u \in DOMAIN ex \cup {t} |-> IF u = t THEN at ELSE ex[u]],
                   at + writes[t].n, Append(out, t))

\* Batch id lands at its journal when it holds seq records: the replica
\* runs its writes, each alone.
Land(id, seq) ==
  /\ id \in 1..Len(batches)
  /\ LET b == batches[id]
         r == Run(b.ws, ran, seq, <<>>)
     IN /\ seq = Len(logs[b.jr])
        /\ seq + Records(r.out) <= MaxLog
        /\ logs' = [logs EXCEPT ![b.jr] = @ \o Spread(r.out)]
        /\ ran' = r.ex
  /\ landed' = landed \cup {[id |-> id, seq |-> seq]}
  /\ UNCHANGED <<writes, pushed, lanes, batches, answers>>

\* The position the answer of write t from landing x names: where the
\* replica ran it (the rule), or the landing's position plus the records
\* of the writes before it in its lane now (the control).
Position(x, t) ==
  IF Scatter = "batch" THEN ran[t]
  ELSE LET lane == lanes[writes[t].jr]
       IN x.seq + Records(SelectSeq(lane, LAMBDA u : u # t))

\* A writer hears the range of write t: at position seq, n records, from
\* a landing of a batch that holds it, once the replica ran it. A copy of
\* an answer heard before changes nothing: it is no step, so that
\* `BatcherTrace` refuses a repeated answer (`AnswerOnce`).
Answer(t, seq, n) ==
  /\ Made(t)
  /\ t \in DOMAIN ran
  /\ n = writes[t].n
  /\ [tok |-> t, seq |-> seq, n |-> n] \notin answers
  /\ \E x \in landed : \E i \in 1..Len(batches[x.id].ws) :
       /\ batches[x.id].ws[i] = t
       /\ seq = Position(x, t)
  /\ answers' = answers \cup {[tok |-> t, seq |-> seq, n |-> n]}
  /\ UNCHANGED <<writes, pushed, lanes, batches, logs, landed, ran>>

\* The batches of one or two writes that a flush may name, as a recorded
\* event may.
Shorts == {<<t>> : t \in Tokens} \cup {<<t, u>> : t, u \in Tokens}

Next ==
  \/ \E t \in Tokens, w \in Writers, k \in 0..MaxK, j \in Journals, n \in 0..MaxN, b \in 0..MaxB :
       Write(t, w, k, j, n, b)
  \/ \E t \in Tokens : Push(t)
  \/ \E j \in Journals : \E ws \in {lanes[j]} \cup Orders(lanes[j]) \cup Shorts : Flush(j, ws)
  \/ Crash
  \/ \E id \in 1..MaxBatches, seq \in 0..MaxLog : Land(id, seq)
  \/ \E t \in Tokens, seq \in 0..MaxLog, n \in 0..MaxN : Answer(t, seq, n)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety *)

\* The range a write is answered with holds its own records.
AnswerHolds ==
  \A a \in answers :
    \A k \in 1..a.n :
      LET log == logs[writes[a.tok].jr] IN
      /\ a.seq + k \in DOMAIN log
      /\ log[a.seq + k] = a.tok

RECURSIVE Sub(_, _)
\* The sequence s is a subsequence of p.
Sub(s, p) ==
  \/ s = <<>>
  \/ /\ p # <<>>
     /\ IF Head(s) = Head(p) THEN Sub(Tail(s), Tail(p)) ELSE Sub(s, Tail(p))

\* A batch of a lane keeps the push order of its writes.
LaneOrder == \A x \in 1..Len(batches) : Len(batches[x].ws) = 1 \/ Sub(batches[x].ws, pushed)

\* A batch holds a write at least. A batch of more than one write is a lane:
\* no write in it goes alone, and it fits the limits (`Batcher::push`
\* flushes a lane that the next write would overfill).
BatchFits ==
  \A x \in 1..Len(batches) :
    LET ws == batches[x].ws
    IN /\ ws # <<>>
       /\ Len(ws) > 1 => /\ \A i \in 1..Len(ws) : ~Alone(ws[i])
                         /\ Records(ws) <= MaxRecords
                         /\ Bytes(ws) <= MaxBytes

\* The batches of a journal leave in the order that the batcher got their
\* writes: a write that goes alone flushes its lane first.
SendOrder ==
  \A j \in Journals :
    LET of == SelectSeq([x \in 1..Len(batches) |-> batches[x]], LAMBDA b : b.jr = j)
        Flat[k \in 0..Len(of)] == IF k = 0 THEN <<>> ELSE Flat[k - 1] \o of[k].ws
    IN Sub(Flat[Len(of)], pushed)

\* The replica runs each write once: its journal holds its records once.
RunOnce ==
  \A t \in DOMAIN writes :
    LET log == logs[writes[t].jr]
    IN Cardinality({p \in DOMAIN log : log[p] = t}) <= writes[t].n

\* An answer heard before enables no `Answer`: a trace that hears one
\* answer two times is refused at the copy.
AnswerOnce ==
  \A a \in answers : ~ENABLED Answer(a.tok, a.seq, a.n)

\* Reachability controls: each must be violated.
NoAnswer == answers = {}
NoTwoInBatch == \A x \in 1..Len(batches) : Len(batches[x].ws) <= 1
NoDuplicate == \A x \in 1..Len(batches) : Cardinality({l \in landed : l.id = x}) <= 1
=============================================================================
