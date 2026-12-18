--------------------------- MODULE HandoverScalars ---------------------------
(***************************************************************************)
(* The scalars of a journal across one handover of its matchmaker set, for *)
(* #1230 (rules no check tests), item "retirement records across a         *)
(* matchmaker handover".                                                   *)
(*                                                                         *)
(* `handover-gc/` carries the GC floor and the registrations across a      *)
(* handover. A journal's scalars (`JournalScalars`,                        *)
(* `matchmaker/state.rs`) also hold a thing that a registration does not:  *)
(* the retired nodes (#1002 (retire fence gaps)). A retirement check       *)
(* (`MatchPurpose::Retire`) records the node as retired, for good: a       *)
(* removed node id is never booked again (`retire-fence/`,                 *)
(* `Rebook = FALSE`). A check completes only when EVERY matchmaker of one  *)
(* generation agreed (`RetireCheck::all_agreed`).                          *)
(*                                                                         *)
(* The set M0 is replaced by M1 (`handover-gc/`). A member of M0 freezes   *)
(* and reports its scalars (`Stopped`); a frozen member answers no check   *)
(* and takes no registration of its generation (`generation_refusal`).    *)
(* The successor state is built from a majority of reports (`close_stop`): *)
(* the retired nodes that EVERY report holds and the maximum floor. A     *)
(* member of M1 activates with the retired nodes of the successor state    *)
(* in place of its own.                                                    *)
(*                                                                         *)
(* A check agrees at m only when m holds no registration at or above the   *)
(* check's floor that names the node, and m refuses a registration naming *)
(* a node it holds retired. So a check that did not complete can leave the *)
(* node retired at some matchmakers while a majority registers a           *)
(* configuration that names it. A union of the reports then carries the   *)
(* node retired into M1 next to that configuration: M1 refuses every       *)
(* registration of the configuration in force, and no candidate can run   *)
(* (`NoRetiredNamed`).                                                     *)
(*                                                                         *)
(* Constants (the first value is the code; each other is a control):      *)
(*   Ask        "all": a check completes when every matchmaker of its      *)
(*              generation agreed. "quorum": a majority is enough.         *)
(*   Frozen     FALSE: a frozen member answers no check. TRUE: it answers  *)
(*              and records, after its report left.                        *)
(*   Close      "meet": the retired nodes that every report of the stop    *)
(*              quorum holds. "merge": those of any report. "one": those   *)
(*              of one report.                                             *)
(*   Own        "drop": an activating member takes the retired nodes of    *)
(*              the successor state. "keep": it adds its own to them.      *)
(*   Nodes      the nodes that retire.                                     *)
(*   NB         the ballots of registrations.                              *)
(*   Names      the ballots whose configuration names every node of Nodes. *)
(*   Floor      the floor of every retirement check.                       *)
(*                                                                         *)
(* Not in the model: Phase 1, the decree that chooses the                  *)
(* successor (one choice, in one step), lost matchmaker state, more than   *)
(* one handover (`generations/` chains them for the floor and the          *)
(* registrations). A matchmaker serves one journal.                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS M0, M1, Nodes, NB, Ask, Frozen, Close, Own, Names, Floor

ASSUME Ask \in {"all", "quorum"}
ASSUME Frozen \in BOOLEAN
ASSUME Close \in {"meet", "merge", "one"}
ASSUME Own \in {"drop", "keep"}
ASSUME Names \subseteq 1..NB
ASSUME Floor \in Nat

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
          agreed,   \* <<node, generation>> -> matchmakers that agreed
          done,     \* set of <<node, generation>>: completed checks
          matched,  \* set of <<ballot, generation>>: registered at a majority
          reports,  \* set of <<matchmaker, rec, floor, regs>>
          chosen    \* None, or the successor state [rec, wm, regs]

vars == <<gen, phase, rec, wm, regs, agreed, done, matched, reports, chosen>>

Keys == Nodes \X Gens

Init ==
  /\ gen = [m \in Pool |-> 0]
  /\ phase = [m \in Pool |-> IF m \in M0 THEN "active" ELSE "inactive"]
  /\ rec = [m \in Pool |-> {}]
  /\ wm = [m \in Pool |-> 0]
  /\ regs = [m \in Pool |-> {}]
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

\* m holds a registration at or above the check floor that names a node.
NamedAt(m) == \E r \in regs[m] : r \in Names /\ r >= Floor

\* A retirement check of the node reaches m (`answer_retire_check`, `retire`): no
\* registration of m at or above the floor names the node, so m records the
\* node as retired and agrees.
RetireAt(n, g, m) ==
  /\ Answers(m, g)
  /\ ~ NamedAt(m)
  /\ rec' = [rec EXCEPT ![m] = @ \cup {n}]
  /\ agreed' = [agreed EXCEPT ![<<n, g>>] = @ \cup {m}]
  /\ UNCHANGED <<gen, phase, wm, regs, done, matched, reports, chosen>>

\* A check completes: every matchmaker of its generation agreed (the code),
\* or a majority (the control).
Complete(k) ==
  /\ IF Ask = "all" THEN Set(k[2]) \subseteq agreed[k]
     ELSE agreed[k] \in Majorities(Set(k[2])) \/ Set(k[2]) \subseteq agreed[k]
  /\ done' = done \cup {k}
  /\ UNCHANGED <<gen, phase, rec, wm, regs, agreed, matched, reports, chosen>>

-----------------------------------------------------------------------------
(* Registrations and the GC floor *)

\* m serving g takes the registration of b, unless b names a node that m
\* holds retired (`MatchRefusal::Retired`).
Register(b, g, m) ==
  /\ Serves(m, g)
  /\ b >= wm[m]
  /\ ~ (b \in Names /\ rec[m] \cap Nodes # {})
  /\ regs' = [regs EXCEPT ![m] = @ \cup {b}]
  /\ UNCHANGED <<gen, phase, rec, wm, agreed, done, matched, reports, chosen>>

Match(b, g) ==
  /\ \E Q \in Majorities(Set(g)) : \A m \in Q : gen[m] = g /\ b \in regs[m]
  /\ matched' = matched \cup {<<b, g>>}
  /\ UNCHANGED <<gen, phase, rec, wm, regs, agreed, done, reports, chosen>>

\* The leader of a matched ballot b raises the floor of m to b: m drops its
\* registrations below it.
Gc(b, g, m) ==
  /\ <<b, g>> \in matched
  /\ Serves(m, g)
  /\ wm' = [wm EXCEPT ![m] = Up(@, b)]
  /\ regs' = [regs EXCEPT ![m] = {r \in @ : r >= Up(wm[m], b)}]
  /\ UNCHANGED <<gen, phase, rec, agreed, done, matched, reports, chosen>>

-----------------------------------------------------------------------------
(* The handover *)

Stop(m) ==
  /\ m \in M0 /\ gen[m] = 0 /\ phase[m] = "active"
  /\ phase' = [phase EXCEPT ![m] = "frozen"]
  /\ reports' = reports \cup {<<m, rec[m], wm[m], regs[m]>>}
  /\ UNCHANGED <<gen, rec, wm, regs, agreed, done, matched, chosen>>

CloseStop(Q) ==
  /\ chosen = None
  /\ Q \in Majorities(M0)
  /\ \A m \in Q : \E r \in reports : r[1] = m
  /\ LET R  == {r \in reports : r[1] \in Q}
         one == CHOOSE r \in R : TRUE
         f  == Max({r[3] : r \in R})
         carried == {b \in UNION {r[4] : r \in R} : b >= f}
         recs == CASE Close = "meet"  -> {n \in Nodes : \A r \in R : n \in r[2]}
                   [] Close = "merge" -> UNION {r[2] : r \in R}
                   [] Close = "one"   -> one[2]
     IN  chosen' = [rec |-> recs, wm |-> f, regs |-> carried]
  /\ UNCHANGED <<gen, phase, rec, wm, regs, agreed, done, matched, reports>>

\* A member of M1 activates generation 1 with the successor state: the
\* registrations and the floor merged into what it holds, the retired nodes
\* of the successor state in place of its own (the control keeps its own).
Activate(m) ==
  /\ chosen # None
  /\ m \in M1 /\ gen[m] = 0
  /\ gen' = [gen EXCEPT ![m] = 1]
  /\ phase' = [phase EXCEPT ![m] = "active"]
  /\ rec' = [rec EXCEPT ![m] = IF Own = "drop" THEN chosen.rec ELSE @ \cup chosen.rec]
  /\ wm' = [wm EXCEPT ![m] = Up(@, chosen.wm)]
  /\ regs' = [regs EXCEPT ![m] = {b \in chosen.regs : b >= Up(wm[m], chosen.wm)}]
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

\* A configuration that a majority of M0 registered at or above the check
\* floor names the node (every ballot of `Names` at or above `Floor` is such
\* a configuration; a check agrees only when none is retained, so the
\* invariant asks no more than the code's contract): no member that serves M1 holds the node retired.
\* Else M1 refuses every registration of that configuration, and a check
\* that names the node never completes, so no candidate can run again.
NoRetiredNamed ==
  \A b \in Names :
    b >= Floor /\ <<b, 0>> \in matched =>
      \A m \in Pool : Serves(m, 1) => rec[m] \cap Nodes = {}

\* Reachability controls: TLC must find a state for each.
\* A retirement completes at generation 0 and every member of M1 is active.
NoRetireCarried ==
  ~ (/\ \E k \in done : k[2] = 0
     /\ \A m \in M1 : gen[m] = 1)
\* A retirement completes at generation 0, every member of M1 is active, and
\* a member of M1 holds a registration below the check floor that names
\* the node: `RetireCarried` is not vacuous next to a configuration that
\* names the node.
NoNamedRetireCarried ==
  ~ (/\ \E k \in done : k[2] = 0
     /\ \A m \in M1 : gen[m] = 1
     /\ \E m \in M1, b \in Names : b < Floor /\ b \in regs[m])
\* A member of M1 activates with a GC floor and a registration above it
\* that the handover carried.
NoFloorCarried ==
  ~ \E m \in M1 : gen[m] = 1 /\ wm[m] > 0 /\ regs[m] # {}
=============================================================================
