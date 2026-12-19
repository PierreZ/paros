----------------------------- MODULE ManyWriters -----------------------------
(***************************************************************************)
(* Many writers on one multi-writer journal (`WriterMode::Multi`), as      *)
(* `paros-consensus` folds it (`journal/state.rs`, `replica.rs`).          *)
(*                                                                         *)
(* A multi-writer journal has no leader uuid and no expected position: the *)
(* journal gives a write the next position at apply, and anyone may       *)
(* truncate. So the log does not deduplicate a write, as it does for a     *)
(* single writer. Only the client table (Compartmentalized Paxos §3.3, the *)
(* frankenpaxos replica) makes a request that lands twice run once. This  *)
(* model checks that the table is enough when many writers write at once,  *)
(* through every outcome that Paxos allows for a request: it is chosen    *)
(* once, chosen at two slots (a copy, or a re-send to a new leader), or   *)
(* lost (a new leader fills its slot with a `Noop`, or frees it).          *)
(*                                                                         *)
(* The log under the journal is abstract, as in `compartments/`.          *)
(* `multi-paxos/` checks it: one value for each slot. Here the leader      *)
(* proposes a batch of the requests that reached it at a free slot, a     *)
(* Phase-2 quorum chooses it, and a leader change keeps each open slot,    *)
(* fills it with a `Noop`, or frees it. These are the outcomes that       *)
(* `multi-paxos/` allows.                                                  *)
(*                                                                         *)
(* What the model has, and the code it follows:                            *)
(*   - A writer is a client (`ClientId`) with one request in flight (the   *)
(*     paper's closed-loop client, `journal/command.rs` `Request`). Its    *)
(*     k-th operation is a write of one record (the record names the      *)
(*     writer and k) or, with `Trunc`, a `Truncate`: its `seen` is the    *)
(*     end the writer last heard of, and its `up_to` is that end or one   *)
(*     past it. A new request takes the next request id.                  *)
(*   - A writer sends its request again at any time, up to `Resends`      *)
(*     times in a run (a timeout: the request may still be on its way or  *)
(*     chosen), and always when the request is lost (it is nowhere in the *)
(*     network or the log, and no reply names it). A re-send keeps the    *)
(*     request id (`Retry = "same"`).                                      *)
(*   - The network may lose a request (`Drops`) and deliver one more time *)
(*     (`Copies`).                                                         *)
(*   - Each replica walks the chosen prefix in slot order and folds each  *)
(*     slot (`Replica::advance`, `JournalState::apply`): the client table *)
(*     first (an older id is `Stale` and gets no reply, the last id is a  *)
(*     `Repeat` of its outcome), then the op: a write takes `next`, a     *)
(*     truncate raises `first` to `min(up_to, seen, next)`. It replies to *)
(*     the writer of each request that is not `Stale`.                     *)
(*   - A replica seals its state at its fold (`sealed_state`, the base of *)
(*     a compaction or a trim-point jump), with the client table. A       *)
(*     restart folds again from the sealed state (`Replica::from_boot`).  *)
(*                                                                         *)
(* Constants:                                                              *)
(*   None, Noop  model values: no proposal or reply, and the gap fill.     *)
(*   Writers    the clients.                                               *)
(*   Ops        the operations of each writer.                             *)
(*   MaxId      the request ids of a writer (`TypeOK`).                    *)
(*   NS         the slots of the log.                                      *)
(*   Replicas   the replicas that fold the log.                            *)
(*   Leaders    how many leader changes may happen.                        *)
(*   Restarts   how many replica restarts may happen.                      *)
(*   Resends, Drops, Copies   the budgets of the faults above.            *)
(*   Trunc      TRUE: a writer may truncate.                               *)
(*   Table      "client": the client table (the code).                     *)
(*              "none": a control, no table: each copy runs.               *)
(*   Retry      "same": a re-send keeps the request id (the code).         *)
(*              "new": a control, a re-send takes a new id, as a single   *)
(*              writer may do (its log answers `Duplicate`).               *)
(*   Flight     "one": one request in flight per writer (the contract).    *)
(*              "pipeline": a control, two in flight.                      *)
(*   Seal       "table": the sealed state keeps the client table (the      *)
(*              code: `sealed_state` is the whole `JournalState`).         *)
(*              "scalars": a control, it keeps the scalars only.           *)
(*   Clamp      TRUE: a truncate stops at the end its caller saw (the code)*)
(*              FALSE: a control, it ignores `seen`: `min(up_to, next)`.   *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS None, Noop, Writers, Ops, MaxId, NS, Replicas, Leaders, Restarts,
          Resends, Drops, Copies, Trunc, Table, Retry, Flight, Seal, Clamp

ASSUME Ops \in Nat \ {0} /\ MaxId \in Nat /\ NS \in Nat
ASSUME Leaders \in Nat /\ Restarts \in Nat
ASSUME Resends \in Nat /\ Drops \in Nat /\ Copies \in Nat
ASSUME Trunc \in BOOLEAN /\ Clamp \in BOOLEAN
ASSUME Table \in {"client", "none"}
ASSUME Retry \in {"same", "new"}
ASSUME Flight \in {"one", "pipeline"}
ASSUME Seal \in {"table", "scalars"}

Slots == 0..(NS - 1)
Ks == 1..Ops
Ids == 1..MaxId
\* The positions the journal can reach (each slot holds at most two writes),
\* and one past them: a truncate may ask up to one past what it saw.
Positions == 0..(2 * NS + 1)

\* A request: its writer, its id, its operation k, and what it asks.
Requests == [w : Writers, id : Ids, k : Ks, op : {"write", "trunc"},
             up : Positions, seen : Positions]
\* A batch: one request, or two of two writers.
Len2(v) == 2 \in DOMAIN v
IsBatch(v) ==
  /\ v \notin {None, Noop}
  /\ DOMAIN v \in {1..1, 1..2}
  /\ \A i \in DOMAIN v : v[i] \in Requests
\* An outcome: a write accepted at `seq`, or a truncate applied. Both name
\* the end of the journal after them, so a writer learns where it stands.
Outcomes == [t : {"acc"}, seq : Positions, next : Positions] \cup
            [t : {"trim"}, first : Positions, next : Positions]
NoRow == [id |-> 0, out |-> None]
\* History, for the checks only: `over`, a truncate of this fold moved
\* `first` past both the old `first` and the `seen` of its request
\* (`TrimSeen`); `cross`, a truncate of this fold cut a record of another
\* writer (`NoCutOther`).
EmptyState == [next |-> 0, first |-> 0, table |-> [w \in Writers |-> NoRow], recs |-> {},
               over |-> FALSE, cross |-> FALSE]

VARIABLES
  \* The writers.
  ops,      \* the operations each writer started
  nid,      \* the last request id of each writer
  fly,      \* the requests each writer waits on
  known,    \* the end of the journal each writer last heard of
  got,      \* the answers the writers took: <<w, k, outcome>>
  resends,  \* the timeout re-sends so far
  \* The network and the log.
  net,      \* the requests on the way to the leader
  drops,    \* the requests the network lost so far
  copies,   \* the extra deliveries so far
  prop,     \* the leader's proposal at each slot: a batch, Noop, or None
  chosen,   \* the chosen value at each slot, or None
  changes,  \* the leader changes so far
  \* The replicas.
  wal,      \* how many slots each replica folded
  st,       \* each replica's journal state
  restarts, \* the replica restarts so far
  replies   \* the replies on the way to the writers: <<request, outcome>>

vars == <<ops, nid, fly, known, got, resends, net, drops, copies, prop, chosen,
          changes, wal, st, restarts, replies>>

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
Range(sq) == {sq[i] : i \in DOMAIN sq}

TypeOK ==
  /\ ops \in [Writers -> 0..Ops]
  /\ nid \in [Writers -> 0..MaxId]
  /\ fly \in [Writers -> SUBSET Requests]
  /\ known \in [Writers -> Positions]
  /\ net \subseteq Requests
  /\ \A s \in Slots : prop[s] \in {Noop, None} \/ IsBatch(prop[s])
  /\ \A s \in Slots : chosen[s] \in {Noop, None} \/ IsBatch(chosen[s])
  /\ wal \in [Replicas -> 0..NS]
  /\ replies \subseteq Requests \X Outcomes

(***************************************************************************)
(* The fold of one request and one slot (`JournalState::apply`).          *)
(***************************************************************************)

\* Run the op of request q on state s: the state after it and the outcome.
Run(s, q) ==
  IF q.op = "write"
  THEN [s |-> [s EXCEPT !.next = s.next + 1,
                        !.recs = s.recs \cup {<<s.next, q.w, q.k>>}],
        out |-> [t |-> "acc", seq |-> s.next, next |-> s.next + 1]]
  ELSE LET to == IF Clamp THEN Min(q.up, Min(q.seen, s.next)) ELSE Min(q.up, s.next)
           first == Max(s.first, to)
       IN [s |-> [s EXCEPT !.first = first,
                           !.over = s.over \/ first > Max(s.first, q.seen),
                           !.cross = s.cross \/
                             \E x \in s.recs : s.first <= x[1] /\ x[1] < first /\ x[2] # q.w],
           out |-> [t |-> "trim", first |-> first, next |-> s.next]]

\* Apply request q: the client table first. The result: the state after it,
\* and the reply (None for a stale request).
ApplyOne(s, q) ==
  LET row == s.table[q.w]
  IN IF Table = "client" /\ row.out # None /\ q.id < row.id
     THEN [s |-> s, reply |-> None]
     ELSE IF Table = "client" /\ row.out # None /\ q.id = row.id
     THEN [s |-> s, reply |-> row.out]
     ELSE LET r == Run(s, q)
          IN [s |-> [r.s EXCEPT !.table[q.w] = [id |-> q.id, out |-> r.out]],
              reply |-> r.out]

\* Apply a chosen value: a Noop moves nothing; a batch applies each request
\* in batch order. The result: the state and the set of replies.
ApplySlot(s, v) ==
  IF v = Noop THEN [s |-> s, rs |-> {}]
  ELSE LET a1 == ApplyOne(s, v[1])
           r1 == IF a1.reply = None THEN {} ELSE {<<v[1], a1.reply>>}
       IN IF Len2(v) THEN
            LET a2 == ApplyOne(a1.s, v[2])
                r2 == IF a2.reply = None THEN {} ELSE {<<v[2], a2.reply>>}
            IN [s |-> a2.s, rs |-> r1 \cup r2]
          ELSE [s |-> a1.s, rs |-> r1]

Init ==
  /\ ops = [w \in Writers |-> 0]
  /\ nid = [w \in Writers |-> 0]
  /\ fly = [w \in Writers |-> {}]
  /\ known = [w \in Writers |-> 0]
  /\ got = {}
  /\ resends = 0
  /\ net = {}
  /\ drops = 0
  /\ copies = 0
  /\ prop = [s \in Slots |-> None]
  /\ chosen = [s \in Slots |-> None]
  /\ changes = 0
  /\ wal = [r \in Replicas |-> 0]
  /\ st = [r \in Replicas |-> EmptyState]
  /\ restarts = 0
  /\ replies = {}

Unchanged_writers == UNCHANGED <<ops, nid, fly, known, got, resends>>
Unchanged_log == UNCHANGED <<net, drops, copies, prop, chosen, changes>>
Unchanged_replicas == UNCHANGED <<wal, st, restarts, replies>>

(***************************************************************************)
(* The writers.                                                            *)
(***************************************************************************)

\* Writer w starts its next operation: a new request with the next id.
Start(w) ==
  /\ ops[w] < Ops
  /\ nid[w] < MaxId
  /\ IF Flight = "one" THEN fly[w] = {} ELSE Cardinality(fly[w]) < 2
  /\ \E op \in IF Trunc THEN {"write", "trunc"} ELSE {"write"} :
     \E up \in {known[w], known[w] + 1} :
       LET q == [w |-> w, id |-> nid[w] + 1, k |-> ops[w] + 1, op |-> op,
                 up |-> IF op = "trunc" THEN up ELSE 0, seen |-> known[w]]
       IN /\ ops' = [ops EXCEPT ![w] = ops[w] + 1]
          /\ nid' = [nid EXCEPT ![w] = nid[w] + 1]
          /\ fly' = [fly EXCEPT ![w] = fly[w] \cup {q}]
          /\ net' = net \cup {q}
  /\ UNCHANGED <<known, got, resends, drops, copies, prop, chosen, changes>>
  /\ Unchanged_replicas

\* The copy of request q that a re-send carries: the same request, or, in
\* the control, the same operation under a new id.
Again(w, q) == IF Retry = "same" THEN q ELSE [q EXCEPT !.id = nid[w] + 1]

SendAgain(w, q) ==
  /\ Retry = "new" => nid[w] < MaxId
  /\ net' = net \cup {Again(w, q)}
  /\ fly' = [fly EXCEPT ![w] = (fly[w] \ {q}) \cup {Again(w, q)}]
  /\ nid' = IF Retry = "same" THEN nid ELSE [nid EXCEPT ![w] = nid[w] + 1]

\* A timeout: writer w sends request q again, wherever q is.
Resend(w, q) ==
  /\ resends < Resends
  /\ q \in fly[w]
  /\ SendAgain(w, q)
  /\ resends' = resends + 1
  /\ UNCHANGED <<ops, known, got, drops, copies, prop, chosen, changes>>
  /\ Unchanged_replicas

\* The operation of request q is nowhere: not on its way, not in the log,
\* and no reply names it.
Lost(q) ==
  /\ ~\E m \in net : m.w = q.w /\ m.k = q.k
  /\ ~\E s \in Slots : prop[s] \notin {Noop, None} /\
        \E m \in Range(prop[s]) : m.w = q.w /\ m.k = q.k
  /\ ~\E s \in Slots : chosen[s] \notin {Noop, None} /\
        \E m \in Range(chosen[s]) : m.w = q.w /\ m.k = q.k
  /\ ~\E rp \in replies : rp[1].w = q.w /\ rp[1].k = q.k

\* Writer w sends a lost request again. Fair: a writer never gives up.
Recover(w, q) ==
  /\ q \in fly[w]
  /\ Lost(q)
  /\ SendAgain(w, q)
  /\ UNCHANGED <<ops, known, got, resends, drops, copies, prop, chosen, changes>>
  /\ Unchanged_replicas

\* Writer w takes a reply to its operation k (any copy of it).
Receive(w, rp) ==
  /\ rp \in replies
  /\ rp[1].w = w
  /\ \E q \in fly[w] : q.k = rp[1].k
  /\ fly' = [fly EXCEPT ![w] = {q \in fly[w] : q.k # rp[1].k}]
  /\ got' = got \cup {<<w, rp[1].k, rp[2]>>}
  /\ known' = [known EXCEPT ![w] = Max(known[w], rp[2].next)]
  /\ replies' = replies \ {rp}
  /\ UNCHANGED <<ops, nid, resends>>
  /\ Unchanged_log
  /\ UNCHANGED <<wal, st, restarts>>

\* A reply that no writer waits on any more is dropped.
DropReply(rp) ==
  /\ rp \in replies
  /\ ~\E q \in fly[rp[1].w] : q.k = rp[1].k
  /\ replies' = replies \ {rp}
  /\ Unchanged_writers /\ Unchanged_log
  /\ UNCHANGED <<wal, st, restarts>>

(***************************************************************************)
(* The network and the log.                                                *)
(***************************************************************************)

\* The lowest free slot: no proposal and nothing chosen.
Free == {s \in Slots : prop[s] = None /\ chosen[s] = None}

\* The leader proposes the batch b of requests that reached it at the
\* lowest free slot. A delivered request leaves the network, or stays for
\* one more delivery (`Copies`).
Propose(b) ==
  /\ Free # {}
  /\ Range(b) \subseteq net
  /\ Len2(b) => b[1].w # b[2].w
  /\ LET s == CHOOSE x \in Free : \A y \in Free : x <= y
     IN prop' = [prop EXCEPT ![s] = b]
  /\ \/ /\ net' = net \ Range(b)
        /\ UNCHANGED copies
     \/ /\ copies < Copies
        /\ copies' = copies + 1
        /\ UNCHANGED net
  /\ UNCHANGED <<drops, chosen, changes>>
  /\ Unchanged_writers /\ Unchanged_replicas

\* The network loses request q.
Drop(q) ==
  /\ drops < Drops
  /\ q \in net
  /\ net' = net \ {q}
  /\ drops' = drops + 1
  /\ UNCHANGED <<copies, prop, chosen, changes>>
  /\ Unchanged_writers /\ Unchanged_replicas

\* A Phase-2 quorum chooses the proposal at slot s.
Choose(s) ==
  /\ prop[s] # None
  /\ chosen[s] = None
  /\ chosen' = [chosen EXCEPT ![s] = prop[s]]
  /\ UNCHANGED <<net, drops, copies, prop, changes>>
  /\ Unchanged_writers /\ Unchanged_replicas

\* A new leader. Each open slot keeps its proposal (a promise reported its
\* vote), takes a `Noop` (the gap fill), or is free again (no promise
\* reported it). A chosen slot keeps its value. A `Noop` fills a gap below a
\* slot that holds a value. Only the slots above the new
\* leader's frontier are free: the frontier is past every slot that is
\* chosen or keeps a value, and the gap fill gives each open slot below it
\* a value.
LeaderChange ==
  /\ changes < Leaders
  /\ \E keep \in [Slots -> {"keep", "noop", "free"}] :
       /\ \A s, t \in Slots :
            (s < t /\ prop[s] # None /\ keep[s] = "free") =>
              (chosen[t] = None /\ (prop[t] = None \/ keep[t] = "free"))
       \* A `Noop` fills a gap: a later slot is chosen or keeps a value.
       /\ \A s \in Slots :
            (prop[s] # None /\ chosen[s] = None /\ keep[s] = "noop") =>
              \E t \in Slots : t > s /\ (chosen[t] # None \/
                                        (prop[t] # None /\ keep[t] = "keep"))
       /\ prop' = [s \in Slots |->
                  IF chosen[s] # None THEN chosen[s]
                  ELSE IF prop[s] = None THEN None
                  ELSE CASE keep[s] = "keep" -> prop[s]
                         [] keep[s] = "noop" -> Noop
                         [] OTHER -> None]
  /\ changes' = changes + 1
  /\ UNCHANGED <<net, drops, copies, chosen>>
  /\ Unchanged_writers /\ Unchanged_replicas

(***************************************************************************)
(* The replicas.                                                           *)
(***************************************************************************)

\* Replica r folds its next slot and replies.
Fold(r) ==
  /\ wal[r] < NS
  /\ chosen[wal[r]] # None
  /\ LET a == ApplySlot(st[r], chosen[wal[r]])
     IN /\ st' = [st EXCEPT ![r] = a.s]
        /\ replies' = replies \cup a.rs
  /\ wal' = [wal EXCEPT ![r] = wal[r] + 1]
  /\ UNCHANGED restarts
  /\ Unchanged_writers /\ Unchanged_log

RECURSIVE FoldTo(_, _)
\* The state after folding the chosen slots below n, from the empty state.
FoldTo(s, n) == IF n = 0 THEN s ELSE ApplySlot(FoldTo(s, n - 1), chosen[n - 1]).s

\* The state that replica r sealed at slot b: the fold of the slots below
\* b, with its client table, or in the control without it.
Sealed(b) ==
  LET full == FoldTo(EmptyState, b)
  IN IF Seal = "table" THEN full
     ELSE [full EXCEPT !.table = [w \in Writers |-> NoRow]]

\* Replica r restarts and folds again from the state it sealed at some
\* slot b it had folded (the base of a compaction or a trim-point jump).
Restart(r) ==
  /\ restarts < Restarts
  /\ \E b \in 0..wal[r] :
       /\ st' = [st EXCEPT ![r] = Sealed(b)]
       /\ wal' = [wal EXCEPT ![r] = b]
  /\ restarts' = restarts + 1
  /\ UNCHANGED replies
  /\ Unchanged_writers /\ Unchanged_log

Next ==
  \/ \E w \in Writers : Start(w)
  \/ \E w \in Writers : \E q \in fly[w] : Resend(w, q) \/ Recover(w, q)
  \/ \E w \in Writers : \E rp \in replies : Receive(w, rp)
  \/ \E rp \in replies : DropReply(rp)
  \/ \E q1 \in net : Propose(<<q1>>) \/ \E q2 \in net : Propose(<<q1, q2>>)
  \/ \E q \in net : Drop(q)
  \/ \E s \in Slots : Choose(s)
  \/ LeaderChange
  \/ \E r \in Replicas : Fold(r) \/ Restart(r)

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Liveness. The faults have budgets, so they stop. A writer never gives   *)
(* up a lost request, the leader proposes what reaches it, a proposal is   *)
(* chosen, and the replicas fold.                                          *)
(***************************************************************************)
LiveSpec ==
  /\ Spec
  /\ \A w \in Writers : WF_vars(Start(w))
  /\ \A w \in Writers : SF_vars(\E q \in fly[w] : Recover(w, q))
  /\ \A w \in Writers : WF_vars(\E rp \in replies : Receive(w, rp))
  /\ WF_vars(\E q \in net : Propose(<<q>>))
  /\ \A s \in Slots : WF_vars(Choose(s))
  /\ \A r \in Replicas : WF_vars(Fold(r))

(***************************************************************************)
(* The checks.                                                             *)
(***************************************************************************)

\* Every replica holds the same record at each position both hold.
Agreement ==
  \A r1, r2 \in Replicas : \A x \in st[r1].recs, y \in st[r2].recs :
    x[1] = y[1] => x = y

\* Positions are dense: a replica holds one record at each position below
\* its next one.
Dense ==
  \A r \in Replicas :
    /\ {x[1] : x \in st[r].recs} = 0..(st[r].next - 1)
    /\ Cardinality(st[r].recs) = st[r].next

\* Each write of a writer is in the journal at most once, whatever copies of
\* it the log chose.
OnceInJournal ==
  \A r \in Replicas : \A x, y \in st[r].recs :
    (x[2] = y[2] /\ x[3] = y[3]) => x = y

\* A writer that took "accepted at seq" for its write finds its record
\* there, on every replica that holds the position.
AnswerTrue ==
  \A g \in got : g[3].t = "acc" =>
    \A r \in Replicas : \A x \in st[r].recs :
      x[1] = g[3].seq => (x[2] = g[1] /\ x[3] = g[2])

\* A truncate removes no record its caller did not see: each truncate
\* leaves the first position at most the old one or the end its own
\* request saw. With `Clamp` it holds by the clamp of `Run`, so it guards
\* the model; `clamp_none` shows that the clamp is the rule that keeps it.
TrimSeen == \A r \in Replicas : ~st[r].over

\* Every writer finishes every operation.
Ends == <>(\A w \in Writers : ops[w] = Ops /\ fly[w] = {})

(***************************************************************************)
(* Reachability: each is a violation that a `reach_*` check must find.     *)
(***************************************************************************)

\* A request runs from two slots of the log, and the table answers the copy.
NoTwoCopies ==
  ~\E r \in Replicas : \E s1, s2 \in Slots :
     /\ s1 < s2 /\ s2 < wal[r]
     /\ chosen[s1] \notin {Noop, None} /\ chosen[s2] \notin {Noop, None}
     /\ \E q \in Range(chosen[s1]) : q \in Range(chosen[s2])
\* Two writers' writes share one slot.
NoSharedSlot ==
  ~\E s \in Slots : chosen[s] \notin {Noop, None} /\ Len2(chosen[s]) /\
     chosen[s][1].op = "write" /\ chosen[s][2].op = "write"
\* A truncate cuts a record of another writer.
NoCutOther == ~\E r \in Replicas : st[r].cross
\* Every writer finishes after a leader change.
NotDone ==
  ~(/\ \A w \in Writers : ops[w] = Ops /\ fly[w] = {}
    /\ changes > 0)
\* The symmetry of the writers, for the safety checks.
WriterSymmetry == Permutations(Writers)
=============================================================================
