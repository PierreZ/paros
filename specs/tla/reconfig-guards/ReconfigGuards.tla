--------------------------- MODULE ReconfigGuards ---------------------------
(***************************************************************************)
(* The two former guards of `ColocatedNode::reconfigure`                  *)
(* #1665 (model the reconfigure guards). Matchmaker Paxos §4.3: "the       *)
(* Matchmaker MultiPaxos leader of round i simply advances to round i + 1  *)
(* and selects the new configuration Cnew." paros had two refusals; both  *)
(* are gone, and the code follows `paper`. They stay here as switches:    *)
(*                                                                         *)
(*   Settled: the leader refuses while its recovery is open.               *)
(*   Proven:  the leader refuses unless a recent proof (the acks of a     *)
(*            `CheckQuorum` window) is a Phase-1 seal of the configuration *)
(*            in force: a Phase-1 quorum and a member of each row.        *)
(*                                                                         *)
(* Both guards only refuse: they never change what is chosen. `node/`     *)
(* checks `Agreement` with campaigns at any time and with any             *)
(* configuration, so this model checks liveness only: the journal keeps   *)
(* choosing slots (`KeepsWriting`).                                       *)
(*                                                                         *)
(* The model: one leader, the full grid `Old` of 2 x 3 in force, and a    *)
(* new configuration of live spares. A set `down` of acceptors of `Old`,  *)
(* chosen at the start, never answers. The leader writes while a column   *)
(* of the configuration in force is live (a new round moves a stalled     *)
(* slot to the next column, `grid-recover/`). A reconfiguration opens a   *)
(* campaign at a fresh ballot, which wins once each configuration in      *)
(* force answers a Phase-1 seal. The operator asks for at most            *)
(* `MaxReconfigs` reconfigurations, at any time (no fairness).            *)
(*                                                                         *)
(* `Faults = "f"`: at most one acceptor of `Old` is down, the fault bound *)
(* of the paper (the grid tolerates `min(rows, cols) - 1` faults).         *)
(* `Faults = "column"`: also a whole column of `Old` is down. Phase 2     *)
(* still runs on the other columns, but no Phase 1 of `Old` can form.     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Settled, Proven, Faults, MaxReconfigs

ASSUME Settled \in BOOLEAN /\ Proven \in BOOLEAN
ASSUME Faults \in {"f", "column"}
ASSUME MaxReconfigs \in Nat

Rows == 2
Cols == 3
Old == (0..(Rows - 1)) \X (0..(Cols - 1))
Column(c) == {a \in Old : a[2] = c}
Row(r) == {a \in Old : a[1] = r}

DownSets ==
  {D \in SUBSET Old : Cardinality(D) <= 1}
  \cup (IF Faults = "column" THEN {Column(c) : c \in 0..(Cols - 1)} ELSE {})

VARIABLES phase, cfg, prior, down, reconfigs, writes
vars == <<phase, cfg, prior, down, reconfigs, writes>>

\* The configurations: "old" is the grid, "new" the live spares.
Live(c) == IF c = "new" THEN Old ELSE Old \ down
\* A live column of `c` runs Phase 2. The spares of "new" are all live.
Phase2Live(c) == c = "new" \/ \E k \in 0..(Cols - 1) : Column(k) \subseteq Live(c)
\* A Phase-1 seal of `c` from live members: one of each column, one of each row.
SealLive(c) ==
  c = "new"
  \/ /\ \A k \in 0..(Cols - 1) : Column(k) \cap Live(c) # {}
     /\ \A r \in 0..(Rows - 1) : Row(r) \cap Live(c) # {}

Init ==
  /\ phase = "recover"
  /\ cfg = "old"
  /\ prior = {}
  /\ down \in DownSets
  /\ reconfigs = 0
  /\ writes = 0

\* The recovery of the won leadership re-proposes its reported slots in
\* Phase 2, on a live column.
Settle ==
  /\ phase = "recover"
  /\ Phase2Live(cfg)
  /\ phase' = "lead"
  /\ UNCHANGED <<cfg, prior, down, reconfigs, writes>>

\* The leader chooses a slot. `writes` counts modulo 2: only its change matters.
Write ==
  /\ phase = "lead"
  /\ Phase2Live(cfg)
  /\ writes' = 1 - writes
  /\ UNCHANGED <<phase, cfg, prior, down, reconfigs>>

\* `ColocatedNode::reconfigure`. The proof of `Proven` is the acks of the last
\* window: the live members of the configuration in force.
Reconfigure ==
  /\ reconfigs < MaxReconfigs
  /\ phase \in IF Settled THEN {"lead"} ELSE {"lead", "recover"}
  /\ Proven => SealLive(cfg) /\ \A c \in prior : SealLive(c)
  /\ phase' = "campaign"
  /\ prior' = prior \cup {cfg}
  /\ cfg' = "new"
  /\ reconfigs' = reconfigs + 1
  /\ UNCHANGED <<down, writes>>

\* The campaign wins on a Phase-1 seal of each configuration in force (H_b).
Win ==
  /\ phase = "campaign"
  /\ SealLive(cfg)
  /\ \A c \in prior : SealLive(c)
  /\ phase' = "recover"
  /\ UNCHANGED <<cfg, prior, down, reconfigs, writes>>

Next == Settle \/ Write \/ Reconfigure \/ Win

Spec == Init /\ [][Next]_vars /\ WF_vars(Settle) /\ WF_vars(Write) /\ WF_vars(Win)

TypeOK ==
  /\ phase \in {"recover", "lead", "campaign"}
  /\ cfg \in {"old", "new"}
  /\ prior \subseteq {"old"}
  /\ down \in DownSets
  /\ reconfigs \in 0..MaxReconfigs
  /\ writes \in 0..1

\* The journal chooses slots for ever, whatever the operator asks.
KeepsWriting == []<><<Write>>_vars

\* Reach: a reconfiguration is refused while the old grid still writes.
NoRefusedReconfig == ~(phase = "lead" /\ cfg = "old" /\ reconfigs = 0 /\ ~ENABLED Reconfigure)
=============================================================================
