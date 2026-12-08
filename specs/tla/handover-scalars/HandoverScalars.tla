--------------------------- MODULE HandoverScalars ---------------------------
(***************************************************************************)
(* The scalars of a journal across one handover of its matchmaker set, for *)
(* #1230 (rules no check tests), items "retirement records across a        *)
(* matchmaker handover" and "the effective configuration".                 *)
(*                                                                         *)
(* `handover-gc/` carries the GC floor and the registrations across a      *)
(* handover. A journal's scalars (`JournalScalars`,                        *)
(* `matchmaker/state.rs`) also hold two things that a registration does    *)
(* not:                                                                    *)
(*   - The retired nodes (#1002 (retire fence gaps)). A retirement check   *)
(*     (`MatchPurpose::Retire`) records the node as retired, for good: a   *)
(*     removed node id is never booked again (`retire-fence/`,             *)
(*     `Rebook = FALSE`). A check completes only when EVERY matchmaker of  *)
(*     one generation agreed (`RetireCheck::all_agreed`).                  *)
(*   - The effective configuration: the highest ballot of a reconfiguration *)
(*     registration that the matchmaker took. Unlike the registration, the *)
(*     GC floor never drops it.                                            *)
(*                                                                         *)
(* The set M0 is replaced by M1 (`handover-gc/`). A member of M0 freezes   *)
(* and reports its scalars (`Stopped`); a frozen member answers no check   *)
(* and takes no registration of its generation (`generation_refusal`).    *)
(* The successor state is built from a majority of reports (`close_stop`): *)
(* the union of the retired nodes, the maximum effective configuration    *)
(* and the maximum floor. A member of M1 activates with the state merged   *)
(* into its own (the union of the retired nodes in the activation).        *)
(*                                                                         *)
(* Constants (the first value is the code; each other is a control):      *)
(*   Ask        "all": a check completes when every matchmaker of its      *)
(*              generation agreed. "quorum": a majority is enough.         *)
(*   Frozen     FALSE: a frozen member answers no check. TRUE: it answers  *)
(*              and records, after its report left.                        *)
(*   Close      "merge": the retired nodes of every report of the stop     *)
(*              quorum. "one": the retired nodes of one report.            *)
(*   Eff        "scalar": the successor's effective configuration is the   *)
(*              maximum of the reports' scalars. "history": it is the      *)
(*              highest reconfiguration among the registrations carried    *)
(*              above the floor (what a matchmaker without the scalar      *)
(*              could rebuild).                                            *)
(*   Nodes      the nodes that retire.                                     *)
(*   NB, Reconf the ballots of registrations, and those that reconfigure.  *)
(*                                                                         *)
(* Not in the model: the registrations that block a retirement (a check    *)
(* agrees only when no registration at or above its floor names the node; *)
(* `retire-fence/` checks that rule), Phase 1, the decree that chooses the *)
(* successor (one choice, in one step), lost matchmaker state, more than   *)
(* one handover (`generations/` chains them for the floor and the          *)
(* registrations). A matchmaker serves one journal.                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS M0, M1, Nodes, NB, Reconf, Ask, Frozen, Close, Eff

ASSUME Ask \in {"all", "quorum"}
ASSUME Frozen \in BOOLEAN
ASSUME Close \in {"merge", "one"}
ASSUME Eff \in {"scalar", "history"}
ASSUME Reconf \subseteq 1..NB

Pool    == M0 \cup M1
Gens    == {0, 1}
Ballots == 1..NB
None    == <<>>

Max(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
Up(a, b) == IF a >= b THEN a ELSE b
Set(g) == IF g = 0 THEN M0 ELSE M1
Majorities(S) == {Q \in SUBSET S : 2 * Cardinality(Q) > Cardinality(S)}

VARIABLES gen,      \* matchmaker -> its generation (0 or 1)
          phase,    \* matchmaker -> "active" | "frozen" | "inactive"
          rec,      \* matchmaker -> the nodes it holds retired
          wm,       \* matchmaker -> GC floor
          regs,     \* matchmaker -> registered ballots at or above the floor
          eff,      \* matchmaker -> the effective configuration (a ballot, 0: none)
          agreed,   \* <<node, generation>> -> matchmakers that agreed
          done,     \* set of <<node, generation>>: completed checks
          matched,  \* set of <<ballot, generation>>: registered at a majority
          reports,  \* set of <<matchmaker, rec, floor, regs, eff>>
          chosen    \* None, or the successor state [rec, wm, regs, eff]

vars == <<gen, phase, rec, wm, regs, eff, agreed, done, matched, reports, chosen>>

Keys == Nodes \X Gens

Init ==
  /\ gen = [m \in Pool |-> 0]
  /\ phase = [m \in Pool |-> IF m \in M0 THEN "active" ELSE "inactive"]
  /\ rec = [m \in Pool |-> {}]
  /\ wm = [m \in Pool |-> 0]
  /\ regs = [m \in Pool |-> {}]
  /\ eff = [m \in Pool |-> 0]
  /\ agreed = [k \in Keys |-> {}]
  /\ done = {}
  /\ matched = {}
  /\ reports = {}
  /\ chosen = None

\* m serves generation g now.
Serves(m, g) == m \in Set(g) /\ gen[m] = g /\ phase[m] = "active"

\* m answers a check of generation g: it serves g, or (control) it is a
\* frozen member of g whose report already left.
Answers(m, g) ==
  \/ Serves(m, g)
  \/ Frozen /\ m \in Set(g) /\ gen[m] = g /\ phase[m] = "frozen"

-----------------------------------------------------------------------------
(* The node *)

\* A retirement check of the node reaches m (`answer_probe`, `retire`): m
\* records the node as retired and agrees.
RetireAt(n, g, m) ==
  /\ Answers(m, g)
  /\ rec' = [rec EXCEPT ![m] = @ \cup {n}]
  /\ agreed' = [agreed EXCEPT ![<<n, g>>] = @ \cup {m}]
  /\ UNCHANGED <<gen, phase, wm, regs, eff, done, matched, reports, chosen>>

\* A check completes: every matchmaker of its generation agreed (the code),
\* or a majority (the control).
Complete(k) ==
  /\ IF Ask = "all" THEN Set(k[2]) \subseteq agreed[k]
     ELSE agreed[k] \in Majorities(Set(k[2])) \/ Set(k[2]) \subseteq agreed[k]
  /\ done' = done \cup {k}
  /\ UNCHANGED <<gen, phase, rec, wm, regs, eff, agreed, matched, reports, chosen>>

-----------------------------------------------------------------------------
(* Registrations and the GC floor *)

\* m serving g takes the registration of b; a reconfiguration raises its
\* effective configuration (`raise_effective`).
Register(b, g, m) ==
  /\ Serves(m, g)
  /\ b >= wm[m]
  /\ regs' = [regs EXCEPT ![m] = @ \cup {b}]
  /\ eff' = IF b \in Reconf THEN [eff EXCEPT ![m] = Up(@, b)] ELSE eff
  /\ UNCHANGED <<gen, phase, rec, wm, agreed, done, matched, reports, chosen>>

Match(b, g) ==
  /\ \E Q \in Majorities(Set(g)) : \A m \in Q : gen[m] = g /\ b \in regs[m]
  /\ matched' = matched \cup {<<b, g>>}
  /\ UNCHANGED <<gen, phase, rec, wm, regs, eff, agreed, done, reports, chosen>>

\* The leader of a matched ballot b raises the floor of m to b: m drops its
\* registrations below it. The effective configuration stays.
Gc(b, g, m) ==
  /\ <<b, g>> \in matched
  /\ Serves(m, g)
  /\ wm' = [wm EXCEPT ![m] = Up(@, b)]
  /\ regs' = [regs EXCEPT ![m] = {r \in @ : r >= Up(wm[m], b)}]
  /\ UNCHANGED <<gen, phase, rec, eff, agreed, done, matched, reports, chosen>>

-----------------------------------------------------------------------------
(* The handover *)

Stop(m) ==
  /\ m \in M0 /\ gen[m] = 0 /\ phase[m] = "active"
  /\ phase' = [phase EXCEPT ![m] = "frozen"]
  /\ reports' = reports \cup {<<m, rec[m], wm[m], regs[m], eff[m]>>}
  /\ UNCHANGED <<gen, rec, wm, regs, eff, agreed, done, matched, chosen>>

CloseStop(Q) ==
  /\ chosen = None
  /\ Q \in Majorities(M0)
  /\ \A m \in Q : \E r \in reports : r[1] = m
  /\ LET R  == {r \in reports : r[1] \in Q}
         one == CHOOSE r \in R : TRUE
         f  == Max({r[3] : r \in R})
         carried == {b \in UNION {r[4] : r \in R} : b >= f}
         recs == IF Close = "merge" THEN UNION {r[2] : r \in R} ELSE one[2]
         e  == IF Eff = "scalar" THEN Max({r[5] : r \in R})
               ELSE Max(carried \cap Reconf)
     IN  chosen' = [rec |-> recs, wm |-> f, regs |-> carried, eff |-> e]
  /\ UNCHANGED <<gen, phase, rec, wm, regs, eff, agreed, done, matched, reports>>

\* A member of M1 activates generation 1 with the successor state, merged
\* into what it holds.
Activate(m) ==
  /\ chosen # None
  /\ m \in M1 /\ gen[m] = 0
  /\ gen' = [gen EXCEPT ![m] = 1]
  /\ phase' = [phase EXCEPT ![m] = "active"]
  /\ rec' = [rec EXCEPT ![m] = @ \cup chosen.rec]
  /\ wm' = [wm EXCEPT ![m] = Up(@, chosen.wm)]
  /\ regs' = [regs EXCEPT ![m] = {b \in chosen.regs : b >= Up(wm[m], chosen.wm)}]
  /\ eff' = [eff EXCEPT ![m] = Up(@, chosen.eff)]
  /\ UNCHANGED <<agreed, done, matched, reports, chosen>>

Next ==
  \/ \E n \in Nodes, g \in Gens, m \in Pool : RetireAt(n, g, m)
  \/ \E k \in Keys : Complete(k)
  \/ \E b \in Ballots, g \in Gens, m \in Pool : Register(b, g, m) \/ Gc(b, g, m)
  \/ \E b \in Ballots, g \in Gens : Match(b, g)
  \/ \E m \in Pool : Stop(m) \/ Activate(m)
  \/ \E Q \in SUBSET M0 : CloseStop(Q)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties *)

\* A completed retirement is held by every member that serves its
\* generation or a later one: the member refuses a registration that names
\* the node (`MatchRefusal::Retired`).
RetireHeld ==
  \A k \in done :
    \A g \in Gens, m \in Pool : g >= k[2] /\ Serves(m, g) => k[1] \in rec[m]

\* The same, for the later generation only: what the handover carries. With
\* `Ask = "quorum"` the generation of the check itself already breaks
\* `RetireHeld` (`retire-fence/ask_quorum`); this one isolates the handover.
RetireCarried ==
  \A k \in done :
    \A m \in Pool : k[2] < gen[m] /\ Serves(m, gen[m]) => k[1] \in rec[m]

\* A reconfiguration registered at a majority of g is the effective
\* configuration (or a later one) at each member that serves a later
\* generation, and at a member of each majority of g that serves it.
EffCarried ==
  \A k \in matched : k[1] \in Reconf =>
    /\ \A m \in Pool : k[2] < gen[m] /\ Serves(m, gen[m]) => eff[m] >= k[1]
    /\ \A Q \in Majorities(Set(k[2])) :
         (\A m \in Q : Serves(m, k[2])) => \E m \in Q : eff[m] >= k[1]

\* A matchmaker holds no registration below its floor: it refuses one
\* (`b >= wm`), and the GC and the activation drop them.
RegsAboveFloor == \A m \in Pool : \A r \in regs[m] : r >= wm[m]

\* Each GC floor is a ballot that a majority of a generation registered:
\* the GC follows a matched ballot (`node/gc.rs`), and the activation takes
\* the floor of the reports.
FloorMatched == \A m \in Pool : wm[m] > 0 => \E g \in Gens : <<wm[m], g>> \in matched

\* A member that does not serve holds what it held: an inactive member of
\* M1 holds no floor and no registration, and a frozen member of M0 holds
\* the floor and the registrations that it reported.
NoServeNoChange ==
  /\ \A m \in Pool : phase[m] = "inactive" => wm[m] = 0 /\ regs[m] = {}
  /\ \A m \in Pool : phase[m] = "frozen" =>
       \E r \in reports : r[1] = m /\ r[3] = wm[m] /\ r[4] = regs[m]

\* An active matchmaker serves a generation whose set holds it.
ActiveInSet == \A m \in Pool : phase[m] = "active" => m \in Set(gen[m])

\* The successor state is chosen once.
ChosenOnce == [][chosen # None => chosen' = chosen]_vars

\* Reachability controls: TLC must find a state for each.
\* A retirement completes at generation 0 and every member of M1 is active.
NoRetireCarried ==
  ~ (/\ \E k \in done : k[2] = 0
     /\ \A m \in M1 : gen[m] = 1)
\* The floor passes a matched reconfiguration before the handover.
NoEffBelowFloor ==
  ~ (/\ \E b \in Reconf : <<b, 0>> \in matched
     /\ \E r \in reports : \E b \in Reconf : r[3] > b /\ r[5] = b
     /\ chosen # None)
=============================================================================
