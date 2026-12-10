---------------------------- MODULE CheckQuorum ----------------------------
(***************************************************************************)
(* The CheckQuorum window of paros-consensus, as the code does it         *)
(* (#1136 (rework 6.7)).                                                   *)
(*                                                                         *)
(* Code read:                                                              *)
(*   proposer/authority.rs  open, renew, credit, tick, close, prove,       *)
(*                          proven, missed, holds                          *)
(*   node/authority.rs      tick_check_quorum (the window is the leader's  *)
(*                          own election timeout; an empty window resigns) *)
(*   node/replication.rs    on_heartbeat (a beat at or above the promise   *)
(*                          is acked at the beat's ballot, resets the      *)
(*                          election clock), on_heartbeat_ack (an ack at   *)
(*                          the leader's ballot from a member credits)     *)
(*   node/acceptor.rs       on_prepare (any higher Prepare is promised:    *)
(*                          no leader stickiness; it closes a live         *)
(*                          leadership and resets the election clock)      *)
(*   node/reconfigure.rs    leadership_proven (Unproven refusal): the open *)
(*                          window or the last proof is a Phase-1 quorum   *)
(*                                                                         *)
(* What is left out: Phase 2, the log, configurations other than one       *)
(* majority of Nodes (so a Phase-2 quorum, a Phase-1 quorum and a seal are *)
(* all a majority), matchmakers, proxies, Nack (a refused Prepare). Acks   *)
(* from an `Accepted` are folded into the beat ack: they credit the same   *)
(* window in the same way.                                                 *)
(*                                                                         *)
(* Time: each node has only its own tick clock (no global clock, no bound  *)
(* on drift). `Sync = TRUE` makes every candidate tick together (perfect   *)
(* clocks), to show which facts hold even then.                            *)
(*                                                                         *)
(* `Candidates` are the nodes whose election clock runs. A node outside    *)
(* it never campaigns: it promises, and it answers each beat. The bounds   *)
(* are facts of one leader on its own clock, so the checks that finish     *)
(* have one candidate; the reach checks have three.                        *)
(*                                                                         *)
(* The rule constants: the first value is the rule of the code; the other  *)
(* is a control that TLC must refuse.                                      *)
(*   Resign  "empty":  a window that closes without a quorum resigns.      *)
(*           "never":  it never resigns (control: breaks StaleBound).      *)
(*   Window  "timeout": the window is the leader's election timeout.       *)
(*           "double":  it is twice that (control: breaks ProofFresh).     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes,      \* e.g. {1, 2, 3}
          Candidates, \* the nodes whose election clock runs; the others only answer
          Timeouts,   \* the election timeouts a driver may draw, e.g. {2, 3}
          MaxRound,   \* bound on ballot rounds
          Sync,       \* TRUE: all nodes tick together
          Drops,      \* TRUE: the wire may lose a message
          Crashes,    \* TRUE: a node may restart
          Resign, Window

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Cap  == 2 * Max(Timeouts)   \* = Bound + 1: an age past the bound is all the checks need

\* A ballot is round * 10 + owner; ballot 0 is "none".
Ballot(r, n) == r * 10 + n
Owner(b) == b % 10
Round(b) == b \div 10

Majority(S) == 2 * Cardinality(S) > Cardinality(Nodes)

VARIABLES
  promised,   \* durable: the highest promise of each acceptor
  role,       \* "F", "C", "L"
  bal,        \* the ballot a node campaigns or leads at
  eElapsed,   \* election clock of a follower or candidate
  timeout,    \* the drawn election timeout (also the leader's window)
  promises,   \* the promisers of a candidate's current campaign
  acked,      \* Authority.quorum_acked_by
  wElapsed,   \* Authority.quorum_elapsed
  missed,     \* Authority.missed: member -> windows missed in a row
  proven,     \* Authority.proven: a set, or {} for None
  ackAge,     \* ghost: ticks of leader n since its last ack from m at its ballot
  msgs,       \* the wire: a set, so two equal messages in flight are one
  ticked      \* Sync only: the nodes that ticked in this global tick

vars == <<promised, role, bal, eElapsed, timeout, promises, acked, wElapsed,
          missed, proven, ackAge, msgs, ticked>>

Msg == [type : {"Prepare", "Promise", "Beat", "Ack"},
        from : Nodes, to : Nodes, b : Nat]

Init ==
  /\ promised = [n \in Nodes |-> 0]
  /\ role     = [n \in Nodes |-> "F"]
  /\ bal      = [n \in Nodes |-> 0]
  /\ eElapsed = [n \in Nodes |-> 0]
  /\ timeout  \in [Nodes -> Timeouts]
  /\ promises = [n \in Nodes |-> {}]
  /\ acked    = [n \in Nodes |-> {}]
  /\ wElapsed = [n \in Nodes |-> 0]
  /\ missed   = [n \in Nodes |-> [m \in Nodes |-> 0]]
  /\ proven   = [n \in Nodes |-> {}]
  /\ ackAge   = [n \in Nodes |-> [m \in Nodes |-> Cap]]
  /\ msgs     = {}
  /\ ticked   = {}

Send(S) == msgs' = msgs \cup S

\* Authority::clear, through Proposer::abandon.
ClearAuthority(n) ==
  /\ acked'    = [acked EXCEPT ![n] = {}]
  /\ wElapsed' = [wElapsed EXCEPT ![n] = 0]
  /\ missed'   = [missed EXCEPT ![n] = [m \in Nodes |-> 0]]
  /\ proven'   = [proven EXCEPT ![n] = {}]
  /\ ackAge'   = [ackAge EXCEPT ![n] = [m \in Nodes |-> Cap]]

Inc(x) == IF x >= Cap THEN Cap ELSE x + 1

\* The count of missed windows saturates at 2: the properties read only
\* whether it is 0, and the cap keeps the state space finite.
IncMiss(x) == IF x >= 2 THEN 2 ELSE x + 1

-----------------------------------------------------------------------------
(* One tick of node n's own clock. *)

\* A leader: beat, then tick_check_quorum.
LeaderTick(n) ==
  LET age == wElapsed[n] + 1
      win == IF Window = "timeout" THEN timeout[n] ELSE 2 * timeout[n]
      holds == Majority(acked[n])
      beats == {[type |-> "Beat", from |-> n, to |-> m, b |-> bal[n]] : m \in Nodes \ {n}}
  IN
  /\ role[n] = "L"
  /\ Send(beats)
  /\ ackAge' = [ackAge EXCEPT ![n] = [m \in Nodes |-> IF m = n THEN 0 ELSE Inc(ackAge[n][m])]]
  /\ IF age < win
       THEN /\ wElapsed' = [wElapsed EXCEPT ![n] = age]
            /\ UNCHANGED <<role, acked, missed, proven, timeout>>
       ELSE IF holds \/ Resign = "never"
         THEN \* Authority::close then renew
              /\ missed' = [missed EXCEPT ![n] =
                   [m \in Nodes |-> IF m \in acked[n] THEN 0 ELSE IncMiss(missed[n][m])]]
              /\ proven' = [proven EXCEPT ![n] = IF holds THEN acked[n] ELSE proven[n]]
              /\ acked' = [acked EXCEPT ![n] = {n}]
              /\ wElapsed' = [wElapsed EXCEPT ![n] = 0]
              /\ UNCHANGED <<role, timeout>>
         ELSE \* resign whole; the driver draws a fresh timeout
              /\ role' = [role EXCEPT ![n] = "F"]
              /\ acked' = [acked EXCEPT ![n] = {}]
              /\ wElapsed' = [wElapsed EXCEPT ![n] = 0]
              /\ missed' = [missed EXCEPT ![n] = [m \in Nodes |-> 0]]
              /\ proven' = [proven EXCEPT ![n] = {}]
              /\ \E t \in Timeouts : timeout' = [timeout EXCEPT ![n] = t]
  /\ UNCHANGED <<promised, bal, eElapsed, promises>>

\* A follower or candidate: the election clock; at the timeout, campaign
\* at a fresh ballot above everything it knows.
CanCampaign(n, r) ==
  Ballot(r, n) > promised[n] /\ Ballot(r, n) > bal[n]

OtherTick(n) ==
  /\ role[n] # "L"
  /\ n \in Candidates
  /\ IF eElapsed[n] + 1 < timeout[n]
       THEN /\ eElapsed' = [eElapsed EXCEPT ![n] = eElapsed[n] + 1]
            /\ UNCHANGED <<promised, role, bal, promises, msgs, timeout>>
       ELSE IF \E r \in 1..MaxRound : CanCampaign(n, r)
       THEN LET r == CHOOSE r \in 1..MaxRound :
                       CanCampaign(n, r) /\ \A r2 \in 1..MaxRound : CanCampaign(n, r2) => r <= r2
                b == Ballot(r, n)
            IN
              /\ role' = [role EXCEPT ![n] = "C"]
              /\ bal' = [bal EXCEPT ![n] = b]
              /\ promised' = [promised EXCEPT ![n] = b]
              /\ promises' = [promises EXCEPT ![n] = {n}]
              /\ eElapsed' = [eElapsed EXCEPT ![n] = 0]
              /\ \E t \in Timeouts : timeout' = [timeout EXCEPT ![n] = t]
              /\ Send({[type |-> "Prepare", from |-> n, to |-> m, b |-> b] : m \in Nodes \ {n}})
       ELSE \* no round left in the model: the clock stays at the timeout
            UNCHANGED <<eElapsed, promised, role, bal, promises, msgs, timeout>>
  /\ UNCHANGED <<acked, wElapsed, missed, proven, ackAge>>

\* Sync = TRUE: perfect clocks. Each node ticks once in each global tick,
\* in any order, and messages move between the ticks of one global tick.
Tick(n) ==
  /\ (LeaderTick(n) \/ OtherTick(n))
  /\ IF Sync
       THEN /\ n \notin ticked
            /\ ticked' = IF ticked \cup {n} = Candidates THEN {} ELSE ticked \cup {n}
       ELSE UNCHANGED ticked

-----------------------------------------------------------------------------
(* The wire. *)

\* Each message is consumed by its delivery. A message whose guard fails is
\* consumed and does nothing, as the code drops it. The wire is a set: a beat
\* sent while an equal beat is in flight is the same message, so "no loss"
\* (`Drops = FALSE`) still merges equal messages.
Reply(msg, S) == msgs' = (msgs \ {msg}) \cup S
Consume(msg)  == msgs' = msgs \ {msg}

\* A leader or a candidate that a message turns into a follower draws a
\* fresh election timeout (`become_follower`).
StepDownTimeout(m, taken) ==
  IF taken /\ role[m] # "F"
    THEN \E t \in Timeouts : timeout' = [timeout EXCEPT ![m] = t]
    ELSE UNCHANGED timeout

RecvPrepare(msg) ==
  LET m == msg.to IN
  /\ msg.type = "Prepare"
  /\ IF msg.b > promised[m]
     THEN
      /\ promised' = [promised EXCEPT ![m] = msg.b]
      /\ bal' = [bal EXCEPT ![m] = IF msg.b > @ THEN msg.b ELSE @]
      /\ eElapsed' = [eElapsed EXCEPT ![m] = 0]
      /\ IF role[m] # "F"
           THEN /\ role' = [role EXCEPT ![m] = "F"]
                /\ promises' = [promises EXCEPT ![m] = {}]
                /\ ClearAuthority(m)
           ELSE UNCHANGED <<role, promises, acked, wElapsed, missed, proven, ackAge>>
      /\ Reply(msg, {[type |-> "Promise", from |-> m, to |-> msg.from, b |-> msg.b]})
     ELSE \* refused: the code sends a Nack, left out here
      /\ Consume(msg)
      /\ UNCHANGED <<promised, bal, eElapsed, role, promises, acked, wElapsed, missed, proven, ackAge>>
  /\ StepDownTimeout(m, msg.b > promised[m])

RecvPromise(msg) ==
  LET n == msg.to
      ps == promises[n] \cup {msg.from}
  IN
  /\ msg.type = "Promise"
  /\ Consume(msg)
  /\ IF role[n] = "C" /\ bal[n] = msg.b
     THEN
      /\ promises' = [promises EXCEPT ![n] = ps]
      /\ IF Majority(ps)
           THEN \* win: Authority::open(fence, own vote) and prove(promisers)
                /\ role' = [role EXCEPT ![n] = "L"]
                /\ acked' = [acked EXCEPT ![n] = {n}]
                /\ wElapsed' = [wElapsed EXCEPT ![n] = 0]
                /\ missed' = [missed EXCEPT ![n] = [m \in Nodes |-> 0]]
                /\ proven' = [proven EXCEPT ![n] = ps]
                /\ ackAge' = [ackAge EXCEPT ![n] = [m \in Nodes |-> IF m \in ps THEN 0 ELSE Cap]]
           ELSE UNCHANGED <<role, acked, wElapsed, missed, proven, ackAge>>
     ELSE UNCHANGED <<promises, role, acked, wElapsed, missed, proven, ackAge>>
  /\ UNCHANGED <<promised, bal, eElapsed, timeout>>

RecvBeat(msg) ==
  LET m == msg.to IN
  /\ msg.type = "Beat"
  /\ IF msg.b >= promised[m]
     THEN
      /\ eElapsed' = [eElapsed EXCEPT ![m] = 0]
      /\ bal' = [bal EXCEPT ![m] = IF msg.b > @ THEN msg.b ELSE @]
      /\ IF role[m] # "F"
           THEN /\ role' = [role EXCEPT ![m] = "F"]
                /\ promises' = [promises EXCEPT ![m] = {}]
                /\ ClearAuthority(m)
           ELSE UNCHANGED <<role, promises, acked, wElapsed, missed, proven, ackAge>>
      /\ Reply(msg, {[type |-> "Ack", from |-> m, to |-> msg.from, b |-> msg.b]})
     ELSE \* below the promise: unacked, no Nack
      /\ Consume(msg)
      /\ UNCHANGED <<eElapsed, bal, role, promises, acked, wElapsed, missed, proven, ackAge>>
  /\ StepDownTimeout(m, msg.b >= promised[m])
  /\ UNCHANGED promised

RecvAck(msg) ==
  LET n == msg.to IN
  /\ msg.type = "Ack"
  /\ Consume(msg)
  /\ IF role[n] = "L" /\ msg.b = bal[n]
     THEN /\ acked' = [acked EXCEPT ![n] = acked[n] \cup {msg.from}]
          /\ ackAge' = [ackAge EXCEPT ![n][msg.from] = 0]
     ELSE UNCHANGED <<acked, ackAge>>
  /\ UNCHANGED <<promised, role, bal, eElapsed, timeout, promises, wElapsed,
                 missed, proven>>

Drop(msg) ==
  /\ Drops
  /\ Consume(msg)
  /\ UNCHANGED <<promised, role, bal, eElapsed, timeout, promises, acked,
                 wElapsed, missed, proven, ackAge>>

\* A restart: only the promise is durable.
Restart(n) ==
  /\ Crashes
  /\ role' = [role EXCEPT ![n] = "F"]
  /\ bal' = [bal EXCEPT ![n] = promised[n]]
  /\ eElapsed' = [eElapsed EXCEPT ![n] = 0]
  /\ promises' = [promises EXCEPT ![n] = {}]
  /\ ClearAuthority(n)
  /\ \E t \in Timeouts : timeout' = [timeout EXCEPT ![n] = t]
  /\ UNCHANGED <<promised, msgs>>

Deliver ==
  /\ \E msg \in msgs :
       \/ RecvPrepare(msg) \/ RecvPromise(msg) \/ RecvBeat(msg) \/ RecvAck(msg)
       \/ Drop(msg)
  /\ UNCHANGED ticked

Next ==
  \/ \E n \in Nodes : Tick(n)
  \/ Deliver
  \/ \E n \in Nodes : Restart(n) /\ UNCHANGED ticked

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties. *)

TypeOK ==
  /\ role \in [Nodes -> {"F", "C", "L"}]
  /\ msgs \subseteq Msg

\* Q-age of leader n: the smallest age that a majority of its acks has.
QuorumFresh(n, age) ==
  \E Q \in SUBSET Nodes : Majority(Q) /\ n \in Q /\ \A m \in Q : ackAge[n][m] <= age

Bound == 2 * Max(Timeouts) - 1

\* (1) A leader cut off from a quorum stops leading within two of its own
\* windows of its last quorum of acks.
StaleBound == \A n \in Nodes : role[n] = "L" => QuorumFresh(n, Bound)

\* (2) The proof that `reconfigure` reads (the last proof, `proven`) is at
\* most two windows old on the leader's own clock.
ProofFresh == \A n \in Nodes :
  (role[n] = "L" /\ proven[n] # {}) => \A m \in proven[n] : ackAge[n][m] <= Bound

\* (3) What the doc of `Authority::holds` says the proof means: each acceptor
\* of the proof still holds no promise above the leader's ballot. Expected
\* to FAIL: an ack proves the promise at the time it was sent.
ProofCurrent == \A n \in Nodes :
  (role[n] = "L" /\ proven[n] # {}) => \A m \in proven[n] : promised[m] <= bal[n]

\* (4) At most one leader at a time. Expected to FAIL: CheckQuorum is no
\* lease, and an acceptor promises a higher Prepare while it hears a leader.
OneLeader == Cardinality({n \in Nodes : role[n] = "L"}) <= 1

\* (5) A member that the leader counts as missed did not ack the window that
\* closed (the assertion of Authority::close), seen from the open window.
MissedSound == \A n \in Nodes : role[n] = "L" =>
  \A m \in Nodes : missed[n][m] > 0 => m \notin proven[n]

\* (6) Reach: with no loss and no crash, a member that answers every beat it
\* gets is still counted as missed (a late ack). FAIL = reached.
NoFalseMiss == \A n, m \in Nodes : missed[n][m] = 0

=============================================================================
