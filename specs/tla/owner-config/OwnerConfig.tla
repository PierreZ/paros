---------------------------- MODULE OwnerConfig ----------------------------
(***************************************************************************)
(* Where a campaign gets its configuration, for the full Matchmaker Paxos  *)
(* of paros (plan "Full Matchmaker Paxos in paros", step 1).               *)
(*                                                                         *)
(* The paper lets "an admin or external service" pick the configuration    *)
(* C_i of a round (MMP §4.2); a proposer never learns it from the          *)
(* matchmakers. In paros the owner of the configurations is the journal    *)
(* controller. A node stores the last configuration that it got (from an   *)
(* owner order or from a leader beat), and any node of the pool may        *)
(* campaign with what it stores. So the configuration of a ballot is       *)
(* any configuration: a node can store an old one, two owners can order    *)
(* different ones, and an owner that restarts remembers nothing. This      *)
(* model gives each ballot an arbitrary configuration (`Assign`), and asks *)
(* which retirement rule keeps `Agreement` and `Electable`.                *)
(*                                                                         *)
(* Nothing reads a configuration from the matchmakers, so the model has no *)
(* effective configuration, no stale-belief abort and no read fence.       *)
(*                                                                         *)
(* Single-decree Matchmaker Paxos with values and votes. Ballot 0 is the   *)
(* bootstrap: every matchmaker holds <<0, C0>>. GC as in the paper (MMP    *)
(* §3.4): the proposer of b asks for GC when its value is chosen at b or   *)
(* when its Phase 1 found no vote, and f + 1 GarbageB<b> make b effective. *)
(* GC scenario 3 (MMP §3.5, the value stored on f + 1 machines that are    *)
(* not acceptors) is left out: it adds a reason to ask for GC, not a       *)
(* retirement rule.                                                        *)
(*                                                                         *)
(* Retire selects the rule for the shutdown of an acceptor that the        *)
(* configuration of an effective floor f does not name:                    *)
(*   "all":        the rule under test. Every matchmaker checks that it    *)
(*                 keeps no registration at or above f that names the      *)
(*                 acceptor, and records it as retired in the same step (a *)
(*                 tombstone); a matchmaker refuses each later             *)
(*                 registration that names a tombstoned acceptor.          *)
(*   "paper":      control. The shutdown needs only the effective floor.   *)
(*   "all_notomb": control. The check at every matchmaker, no tombstone.   *)
(*   "quorum":     control. Check and tombstone at a matchmaker quorum.    *)
(*                                                                         *)
(* Source selects where a campaign gets its configuration:                 *)
(*   "owner": the rule under test. Any configuration (`Assign`).           *)
(*   "read":  control, the paper read of the 2026-12-08 model              *)
(*            (`config-source`): a campaign takes the configuration of the *)
(*            highest registration that a matchmaker quorum holds, and an  *)
(*            operator's reconfiguration names no retired acceptor. Each   *)
(*            such choice is also an owner choice, so "read" can only      *)
(*            pass where "owner" passes; it shows that the paper's own     *)
(*            choice already meets the trace of the shutdown rule.         *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Acceptors, Configs, C0, Matchmakers, Values, NB, Retire, Source

ASSUME Retire \in {"all", "paper", "all_notomb", "quorum"}
ASSUME Source \in {"owner", "read"}
ASSUME C0 \in Configs
ASSUME \A c \in Configs : c # {} /\ c \subseteq Acceptors

Ballots == 1..NB
None == "none"
Checked == Retire \in {"all", "all_notomb", "quorum"}
Tombs == Retire \in {"all", "quorum"}

Maj(S) == {Q \in SUBSET S : 2 * Cardinality(Q) > Cardinality(S)}
MQuorums == Maj(Matchmakers)
Max(S) == CHOOSE x \in S : \A y \in S : y <= x

VARIABLES cfg,      \* ballot: its configuration, {} before it has one
          reg,      \* matchmaker: its registrations, <<ballot, configuration>>
          wm,       \* matchmaker: its GC watermark
          answers,  \* ballot: the matchmaking answers, [mm, hist, w]
          matched,  \* ballot: TRUE once its matchmaking phase closed
          hist,     \* ballot: H_b
          p1,       \* ballot: "wait", "empty" or "found"
          prom, vbal, vval,
          retired,  \* the acceptors that shut down
          tomb,     \* matchmaker: the acceptors it recorded as retired
          chk,      \* matchmaker: the acceptors it checked
          msgs

vars == <<cfg, reg, wm, answers, matched, hist, p1, prom, vbal, vval, retired, tomb, chk, msgs>>

Entry == (0..NB) \X Configs

TypeOK ==
  /\ cfg \in [Ballots -> Configs \cup {{}}]
  /\ reg \in [Matchmakers -> SUBSET Entry]
  /\ wm \in [Matchmakers -> 0..NB]
  /\ matched \in [Ballots -> BOOLEAN]
  /\ hist \in [Ballots -> SUBSET Configs]
  /\ p1 \in [Ballots -> {"wait", "empty", "found"}]
  /\ prom \in [Acceptors -> 0..NB]
  /\ vbal \in [Acceptors -> 0..NB]
  /\ vval \in [Acceptors -> Values \cup {None}]
  /\ retired \subseteq Acceptors
  /\ tomb \in [Matchmakers -> SUBSET Acceptors]
  /\ chk \in [Matchmakers -> SUBSET Acceptors]

Init ==
  /\ cfg = [b \in Ballots |-> {}]
  /\ reg = [m \in Matchmakers |-> {<<0, C0>>}]
  /\ wm = [m \in Matchmakers |-> 0]
  /\ answers = [b \in Ballots |-> {}]
  /\ matched = [b \in Ballots |-> FALSE]
  /\ hist = [b \in Ballots |-> {}]
  /\ p1 = [b \in Ballots |-> "wait"]
  /\ prom = [a \in Acceptors |-> 0]
  /\ vbal = [a \in Acceptors |-> 0]
  /\ vval = [a \in Acceptors |-> None]
  /\ retired = {}
  /\ tomb = [m \in Matchmakers |-> {}]
  /\ chk = [m \in Matchmakers |-> {}]
  /\ msgs = {}

Send(m) == msgs' = msgs \cup {m}

\* The entries that the answers S keep: those at or above the maximum
\* watermark of S (MMP §3.2).
Kept(S) ==
  LET w == IF S = {} THEN 0 ELSE Max({r.w : r \in S})
  IN {e \in UNION {r.hist : r \in S} : e[1] >= w}

Union(S) == {e[2] : e \in Kept(S)}

ChosenAt(b, v) ==
  \E m \in msgs :
    /\ m.type = "2a" /\ m.bal = b /\ m.val = v
    /\ \E Q \in Maj(m.cfg) : \A a \in Q : [type |-> "2b", acc |-> a, bal |-> b, val |-> v] \in msgs
Chosen(v) == \E b \in Ballots : ChosenAt(b, v)

(***************************************************************************)
(* The configuration of a ballot: an owner order or a stored one          *)
(***************************************************************************)

\* The configuration of the highest registration that the matchmakers Q
\* hold (the read of `Source = "read"`).
Newest(Q) ==
  LET es == UNION {reg[m] : m \in Q}
      top == CHOOSE e \in es : \A x \in es : x[1] <= e[1]
  IN IF es = {} THEN {} ELSE top[2]

\* The campaign at b takes the configuration c: an owner's order, or what
\* its node stores. No rule limits c: an owner that restarted, a second
\* owner and a node with an old configuration can each name any
\* configuration, retired acceptors included.
Assign(b, c) ==
  /\ cfg[b] = {}
  /\ Source = "read" => \/ \E Q \in MQuorums : c = Newest(Q)
                        \/ c \cap retired = {}
  /\ cfg' = [cfg EXCEPT ![b] = c]
  /\ UNCHANGED <<reg, wm, answers, matched, hist, p1, prom, vbal, vval, retired, tomb, chk, msgs>>

(***************************************************************************)
(* Matchmaking (MMP §3.2, Algorithm 1)                                     *)
(***************************************************************************)

Register(m, b) ==
  /\ cfg[b] # {}
  /\ b >= wm[m]
  /\ ~\E e \in reg[m] : e[1] >= b
  /\ cfg[b] \cap tomb[m] = {}
  /\ reg' = [reg EXCEPT ![m] = @ \cup {<<b, cfg[b]>>}]
  /\ answers' = [answers EXCEPT ![b] = @ \cup
                   {[mm |-> m, hist |-> {e \in reg[m] : e[1] < b}, w |-> wm[m]]}]
  /\ UNCHANGED <<cfg, wm, matched, hist, p1, prom, vbal, vval, retired, tomb, chk, msgs>>

CloseMatch(b) ==
  /\ ~matched[b]
  /\ \E S \in SUBSET answers[b] :
       /\ {r.mm : r \in S} \in MQuorums
       /\ hist' = [hist EXCEPT ![b] = Union(S)]
  /\ matched' = [matched EXCEPT ![b] = TRUE]
  /\ Send([type |-> "1a", bal |-> b])
  /\ UNCHANGED <<cfg, reg, wm, answers, p1, prom, vbal, vval, retired, tomb, chk>>

(***************************************************************************)
(* Phase 1 and Phase 2                                                     *)
(***************************************************************************)

Promise(a, b) ==
  /\ a \notin retired
  /\ matched[b]
  /\ a \in UNION hist[b]
  /\ prom[a] < b
  /\ prom' = [prom EXCEPT ![a] = b]
  /\ Send([type |-> "1b", acc |-> a, bal |-> b, vbal |-> vbal[a], vval |-> vval[a]])
  /\ UNCHANGED <<cfg, reg, wm, answers, matched, hist, p1, vbal, vval, retired, tomb, chk>>

Selectable(S) ==
  LET rep == {m \in S : m.vbal > 0}
      top == CHOOSE m \in rep : \A n \in rep : n.vbal <= m.vbal
  IN IF rep = {} THEN Values ELSE {top.vval}

\* Phase 1 needs a promise quorum of every configuration of H_b, and
\* Phase 2 addresses C_b alone.
Propose(b) ==
  /\ matched[b]
  /\ p1[b] = "wait"
  /\ \E S \in SUBSET {m \in msgs : m.type = "1b" /\ m.bal = b} :
       /\ \A c \in hist[b] : \E Q \in Maj(c) : Q \subseteq {m.acc : m \in S}
       /\ p1' = [p1 EXCEPT ![b] = IF \E m \in S : m.vbal > 0 THEN "found" ELSE "empty"]
       /\ \E v \in Selectable(S) :
            Send([type |-> "2a", bal |-> b, val |-> v, cfg |-> cfg[b]])
  /\ UNCHANGED <<cfg, reg, wm, answers, matched, hist, prom, vbal, vval, retired, tomb, chk>>

Accept(a, b) ==
  /\ a \notin retired
  /\ prom[a] <= b
  /\ \E m \in msgs :
       /\ m.type = "2a" /\ m.bal = b /\ a \in m.cfg
       /\ prom' = [prom EXCEPT ![a] = b]
       /\ vbal' = [vbal EXCEPT ![a] = b]
       /\ vval' = [vval EXCEPT ![a] = m.val]
       /\ Send([type |-> "2b", acc |-> a, bal |-> b, val |-> m.val])
  /\ UNCHANGED <<cfg, reg, wm, answers, matched, hist, p1, retired, tomb, chk>>

(***************************************************************************)
(* GC and retirement (MMP §3.4)                                            *)
(***************************************************************************)

GcAsk(b) ==
  /\ p1[b] = "empty" \/ \E v \in Values : ChosenAt(b, v)
  /\ Send([type |-> "ga", bal |-> b])
  /\ UNCHANGED <<cfg, reg, wm, answers, matched, hist, p1, prom, vbal, vval, retired, tomb, chk>>

GcAck(m, b) ==
  /\ [type |-> "ga", bal |-> b] \in msgs
  /\ LET w == IF b > wm[m] THEN b ELSE wm[m]
     IN /\ wm' = [wm EXCEPT ![m] = w]
        /\ reg' = [reg EXCEPT ![m] = {e \in @ : e[1] >= w}]
  /\ Send([type |-> "gb", mm |-> m, bal |-> b])
  /\ UNCHANGED <<cfg, answers, matched, hist, p1, prom, vbal, vval, retired, tomb, chk>>

\* f + 1 matchmakers acked GarbageB<f>.
Effective(f) ==
  \E Q \in MQuorums : \A m \in Q : [type |-> "gb", mm |-> m, bal |-> f] \in msgs

\* An acceptor of a round below the effective floor f that the
\* configuration of f does not name (MMP §3.4: the acceptors of the rounds
\* below f may shut down).
Old(a, f) == a \in C0 \/ \E j \in Ballots : j < f /\ a \in cfg[j]
Leaves(a, f) == Effective(f) /\ cfg[f] # {} /\ Old(a, f) /\ a \notin cfg[f]
Removed(a) == \E f \in Ballots : Leaves(a, f)

\* The matchmaker m checks the retirement of a on the effective floor f: it
\* keeps no registration at or above f that names a. With tombstones it
\* records a as retired in the same step.
RetireCheck(m, a) ==
  /\ Checked
  /\ a \notin chk[m]
  /\ \E f \in Ballots :
       /\ Leaves(a, f)
       /\ \A e \in reg[m] : e[1] >= f => a \notin e[2]
  /\ chk' = [chk EXCEPT ![m] = @ \cup {a}]
  /\ tomb' = IF Tombs THEN [tomb EXCEPT ![m] = @ \cup {a}] ELSE tomb
  /\ UNCHANGED <<cfg, reg, wm, answers, matched, hist, p1, prom, vbal, vval, retired, msgs>>

Shutdown(a) ==
  /\ a \notin retired
  /\ Removed(a)
  /\ Retire \in {"all", "all_notomb"} => \A m \in Matchmakers : a \in chk[m]
  /\ Retire = "quorum" => \E Q \in MQuorums : \A m \in Q : a \in chk[m]
  /\ retired' = retired \cup {a}
  /\ UNCHANGED <<cfg, reg, wm, answers, matched, hist, p1, prom, vbal, vval, tomb, chk, msgs>>

Next ==
  \/ \E b \in Ballots, c \in Configs : Assign(b, c)
  \/ \E m \in Matchmakers, b \in Ballots : Register(m, b) \/ GcAck(m, b)
  \/ \E b \in Ballots : CloseMatch(b) \/ Propose(b) \/ GcAsk(b)
  \/ \E a \in Acceptors, b \in Ballots : Promise(a, b) \/ Accept(a, b)
  \/ \E a \in Acceptors : Shutdown(a)
  \/ \E m \in Matchmakers, a \in Acceptors : RetireCheck(m, a)

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

Agreement == \A v, w \in Values : Chosen(v) /\ Chosen(w) => v = w

ReadAnswers(Q) == {[mm |-> m, hist |-> reg[m], w |-> wm[m]] : m \in Q}
HistoryOf(Q) == Union(ReadAnswers(Q))

\* No retirement strands a new ballot: whatever matchmaker quorum a new
\* campaign hears, each configuration of its history keeps a live Phase-1
\* quorum.
Live(c) == \E P \in Maj(c) : P \cap retired = {}
Electable == \A Q \in MQuorums : \A c \in HistoryOf(Q) : Live(c)

\* An owner can always order a configuration that can win: some
\* configuration keeps a live Phase-1 quorum, and a matchmaker quorum holds
\* none of its acceptors retired, so its registration can close.
Orderable ==
  \E c \in Configs :
    /\ Live(c)
    /\ \E Q \in MQuorums : \A m \in Q : c \cap tomb[m] = {}

\* Reachability control: an acceptor retires.
NoRetire == retired = {}
=============================================================================
