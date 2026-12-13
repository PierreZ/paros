----------------------------- MODULE HandoverHeal -----------------------------
(* The heal of a matchmaker set off a member that never serves it, for      *)
(* #1736 (no component replaces a matchmaker that stays Inactive in the set *)
(* in force). The handover protocol is `handover/` and `handover-chain/`;   *)
(* this model adds the caller that starts it with nobody watching: the      *)
(* journal controller (`paros-controller`, rule 3b).                        *)
(*                                                                           *)
(* A handover needs every member of its target to hold the bootstrap before *)
(* the decree chooses the set (`reconfigurer.rs`), and a member serves the  *)
(* chosen set only once it activates that bootstrap. A member of a chosen   *)
(* set can still never serve it: its machine stops for good (`Crash`, a     *)
(* fault), before or after it activated the set. The set in force then runs *)
(* with one member short. Quorum steps work, but a retirement check needs every member of   *)
(* the set (`retire_check.rs`), so no node retires under it.                 *)
(*                                                                           *)
(* The rule: when a member of the set in force is stuck (it does not serve  *)
(* the set, and it holds no bootstrap of it, so no `Chosen` can activate    *)
(* it), a majority of the set serves (rule 3 of the controller), and no     *)
(* handover runs, the controller starts a handover to the set with a        *)
(* matchmaker outside it in place of the stuck member. The code cannot see  *)
(* the bootstrap that a member holds, so it waits: the member must stay     *)
(* inactive for `Policy::install_ticks` ticks after the set first serves.   *)
(* The guard here is that wait taken to its limit; the control `eager`      *)
(* shows why the code waits.                                                *)
(*                                                                           *)
(* One client operation, a registration that completes at a serving         *)
(* majority (MMP §3.2), checks that a handover off a stuck member still     *)
(* carries what completed (MMP §5, Appendix B). An operator hands the set   *)
(* over too, to any set of the same size (journal-sim's operator).          *)
(*                                                                           *)
(* Pool     : every matchmaker of the journal.                              *)
(* First    : the set of generation 0.                                      *)
(* MaxGen   : the last generation (keeps the state space finite).           *)
(* MaxLost  : the faults: machines that stop for good (silent).            *)
(* MaxOps   : the handovers of the operator.                                *)
(* Rule     : "heal"  = the rule;                                           *)
(*            "none"  = a control: no controller;                           *)
(*            "eager" = a control: the controller does not wait, it also    *)
(*                      replaces a member that holds the bootstrap and only *)
(*                      waits for its `Chosen`.                             *)
(* Shrink   : "majority" = with no matchmaker outside the set left, the     *)
(*                      controller hands the set over without the stuck     *)
(*                      member, while the others are a majority of it (the  *)
(*                      shrink of rule 3b, as rule 3a's of `handover/`);    *)
(*            "one"   = a control: it drops only the stuck member it acts   *)
(*                      on, so a target can keep a second stuck member.     *)
(*            "none"  = a control: it never shrinks, and a fault with no    *)
(*                      spare left is never healed.                         *)
(* MaxPause : the machines outside the set that go down for a while and   *)
(*            come back (a restart): while down, no spare is left.          *)
(* Grow     : TRUE = a set smaller than the goal grows back by one          *)
(*                      matchmaker outside it, once no member is stuck      *)
(*                      (rule 3b); FALSE = a control: a shrunk set stays    *)
(*                      small, and `Restored` breaks.                       *)
(* Sizes    : the sizes of the sets that the operator may name.             *)
(* Goal     : "chosen" = growth aims at the size of the set that the        *)
(*                      operator named last (the size of `First` before);   *)
(*            "fixed" = a control: growth aims at the size of `First`, so   *)
(*                      it undoes an operator that chose a smaller set, and *)
(*                      `KeepsChoice` breaks.                               *)
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS Pool, First, MaxGen, MaxLost, MaxOps, MaxPause, Rule, Shrink, Grow,
          Sizes, Goal

ASSUME First \subseteq Pool
ASSUME Rule \in {"heal", "none", "eager"}
ASSUME Shrink \in {"majority", "one", "none"}
ASSUME Grow \in BOOLEAN
ASSUME Goal \in {"chosen", "fixed"}
ASSUME Sizes \subseteq 1..Cardinality(Pool)
ASSUME MaxGen >= 1

\* No bootstrap: generation -1 is never chosen.
None == << -1, FALSE >>
Size == Cardinality(First)
Majorities(S) == {Q \in SUBSET S : 2 * Cardinality(Q) > Cardinality(S)}

VARIABLES sets,    \* the chosen sets, generation g at sets[g + 1]
          gen,     \* machine -> the generation it holds (-1: nothing)
          phase,   \* machine -> "none" | "active" | "frozen"
          reg,     \* machine -> TRUE once it holds the registration
          boot,    \* machine -> <<generation, registration>> or None
          ho,      \* the target of the running handover, or {}
          lost,    \* the faults so far
          ops,     \* the handovers of the operator so far
          done,    \* TRUE once the registration completed
          dead,    \* the machines that stopped for good
          paused,  \* the machines outside the set that are down for a while
          pauses,  \* the pauses so far
          chosen   \* the size of the set that the operator named last

vars == <<sets, gen, phase, reg, boot, ho, lost, ops, done, dead, paused, pauses,
          chosen>>

InForce == Len(sets) - 1
Set(g) == sets[g + 1]
Current == Set(InForce)

Serves(m) == gen[m] = InForce /\ phase[m] = "active"
\* m can still serve the set in force: it serves it, or it holds its
\* bootstrap, so a `Chosen` activates it.
CanServe(m) == Serves(m) \/ boot[m][1] = InForce
Stuck(m) == m \in Current /\ ~ CanServe(m)
\* m serves the set in force, will, or froze it for the running handover.
Alive(m) == CanServe(m) \/ (gen[m] = InForce /\ phase[m] = "frozen")
Healed == \A m \in Current : Serves(m)

Init == /\ sets = << First >>
        /\ gen = [m \in Pool |-> IF m \in First THEN 0 ELSE -1]
        /\ phase = [m \in Pool |-> IF m \in First THEN "active" ELSE "none"]
        /\ reg = [m \in Pool |-> FALSE]
        /\ boot = [m \in Pool |-> None]
        /\ ho = {}
        /\ lost = 0
        /\ ops = 0
        /\ done = FALSE
        /\ dead = {}
        /\ paused = {}
        /\ pauses = 0
        /\ chosen = Size

-----------------------------------------------------------------------------
(* The client: one registration, at a majority of the set in force where    *)
(* every member serves.                                                     *)
Register ==
    /\ ~ done
    /\ \E Q \in Majorities(Current) :
          /\ \A m \in Q : Serves(m)
          /\ reg' = [m \in Pool |-> reg[m] \/ m \in Q]
    /\ done' = TRUE
    /\ UNCHANGED <<sets, gen, phase, boot, ho, lost, ops, dead, paused, pauses, chosen>>

-----------------------------------------------------------------------------
(* The handover (`reconfigurer.rs`), one at a time.                         *)

Start(T) ==
    /\ ho = {}
    /\ InForce < MaxGen
    /\ T # {}
    /\ T # Current
    /\ ho' = T
    /\ UNCHANGED <<sets, gen, phase, reg, boot, lost, done, dead, paused, pauses>>

\* The operator hands over to any set of a size of `Sizes`. Its size is
\* the size that a shrunk set grows back to.
\* It names no machine that stopped for good: a handover whose target lost
\* a machine is the retarget of the handover (`handover/`, `live.cfg`), not
\* this model's.
Operator(T) ==
    /\ ops < MaxOps
    /\ Cardinality(T) \in Sizes
    /\ T \cap (dead \cup paused) = {}
    /\ Start(T)
    /\ ops' = ops + 1
    /\ chosen' = Cardinality(T)

\* The controller's rule. `eager` drops the wait: a member that holds the
\* bootstrap and only waits for its `Chosen` counts as stuck too.
Candidate(m) ==
    IF Rule = "eager" THEN m \in Current /\ ~ Serves(m) ELSE Stuck(m)

\* With no matchmaker outside the set left (`Shrink`), the controller hands
\* the set over without every stuck member, while the others are a majority
\* of the set. Dropping only one of two stuck members names a target with a
\* stuck member, and that handover never ends (the control `shrink_one`).
Spares == Pool \ (Current \cup dead \cup paused)

Controller ==
    /\ Rule # "none"
    /\ \E Q \in Majorities(Current) : \A n \in Q : Serves(n)
    /\ \E m \in Current :
          /\ Candidate(m)
          /\ \/ \E s \in Spares : Start((Current \ {m}) \cup {s})
             \/ /\ Shrink # "none"
                /\ Spares = {}
                /\ LET kept == IF Shrink = "one" THEN Current \ {m}
                               ELSE {n \in Current : ~ Candidate(n)} IN
                   /\ kept \in Majorities(Current)
                   /\ Start(kept)
    /\ UNCHANGED <<ops, dead, paused, pauses, chosen>>

\* A set that a shrink left smaller than the goal grows back by one
\* matchmaker outside it, once no member is stuck and a majority serves:
\* the size, and so the faults that the set survives, come back as soon as
\* a spare answers.
GoalSize == IF Goal = "chosen" THEN chosen ELSE Size

Grows ==
    /\ Rule # "none"
    /\ Grow
    /\ Cardinality(Current) < GoalSize
    /\ \A m \in Current : ~ Candidate(m)
    /\ \E Q \in Majorities(Current) : \A n \in Q : Serves(n)
    /\ \E s \in Spares : Start(Current \cup {s})
    /\ UNCHANGED <<ops, dead, paused, pauses, chosen>>

\* A member of the set in force freezes for the running handover.
Freeze(m) ==
    /\ ho # {}
    /\ m \notin dead
    /\ Serves(m)
    /\ phase' = [phase EXCEPT ![m] = "frozen"]
    /\ UNCHANGED <<sets, gen, reg, boot, ho, lost, ops, done, dead, paused, pauses, chosen>>

\* The reconfigurer sends the bootstrap that the frozen quorum Q gives to the
\* member m of the target (MMP §5); a member keeps the first one.
Bootstrap(m) ==
    /\ ho # {}
    /\ m \notin dead
    /\ m \in ho
    /\ boot[m][1] # InForce + 1
    /\ \E Q \in Majorities(Current) :
          /\ \A n \in Q : gen[n] = InForce /\ phase[n] = "frozen"
          /\ boot' = [boot EXCEPT ![m] = << InForce + 1, \E n \in Q : reg[n] >>]
    /\ UNCHANGED <<sets, gen, phase, reg, ho, lost, ops, done, dead, paused, pauses, chosen>>

\* Every member of the target holds the bootstrap: the decree chooses it.
Decide ==
    /\ ho # {}
    /\ \A m \in ho : boot[m][1] = InForce + 1
    /\ sets' = Append(sets, ho)
    /\ ho' = {}
    /\ UNCHANGED <<gen, phase, reg, boot, lost, ops, done, dead, paused, pauses, chosen>>

\* A `Chosen` reaches m: it activates the bootstrap it holds, whole.
Activate(m) ==
    /\ m \in Current
    /\ ~ Serves(m)
    /\ boot[m][1] = InForce
    /\ gen' = [gen EXCEPT ![m] = InForce]
    /\ phase' = [phase EXCEPT ![m] = "active"]
    /\ reg' = [reg EXCEPT ![m] = boot[m][2]]
    /\ boot' = [boot EXCEPT ![m] = None]
    /\ UNCHANGED <<sets, ho, lost, ops, done, dead, paused, pauses, chosen>>

-----------------------------------------------------------------------------
\* The fault: machine m stops for good, whatever it held (crash-stop, MMP
\* §2.1). Its store never boots again empty under its id (a duplicate
\* `Bootstrap` could then activate a stale registry; `12-known-limits-v1.md`,
\* L28). It leaves a
\* majority of the set in force that can serve it, and it is no member of
\* the target of a running handover (that is the retarget, as above).
Crash(m) ==
    /\ lost < MaxLost
    /\ m \notin dead
    /\ m \notin ho
    /\ LET after == {n \in Current : n # m /\ Alive(n)} IN
       \E Q \in Majorities(Current) : Q \subseteq after
    /\ dead' = dead \cup {m}
    /\ gen' = [gen EXCEPT ![m] = -1]
    /\ phase' = [phase EXCEPT ![m] = "none"]
    /\ reg' = [reg EXCEPT ![m] = FALSE]
    /\ boot' = [boot EXCEPT ![m] = None]
    /\ lost' = lost + 1
    /\ UNCHANGED <<sets, ho, ops, done, paused, pauses, chosen>>

\* A machine outside the set in force and outside the running handover goes
\* down for a while (a restart), and comes back.
Pause(m) ==
    /\ pauses < MaxPause
    /\ m \notin Current \cup ho \cup dead \cup paused
    /\ paused' = paused \cup {m}
    /\ pauses' = pauses + 1
    /\ UNCHANGED <<sets, gen, phase, reg, boot, ho, lost, ops, done, dead, chosen>>

Resume(m) ==
    /\ m \in paused
    /\ paused' = paused \ {m}
    /\ UNCHANGED <<sets, gen, phase, reg, boot, ho, lost, ops, done, dead, pauses, chosen>>

-----------------------------------------------------------------------------

Next ==
    \/ Register
    \/ \E T \in SUBSET Pool : Operator(T)
    \/ Controller
    \/ Grows
    \/ \E m \in Pool : Freeze(m) \/ Bootstrap(m) \/ Activate(m) \/ Crash(m)
    \/ \E m \in Pool : Pause(m) \/ Resume(m)
    \/ Decide

Spec == Init /\ [][Next]_vars

\* The steps that the system takes with nobody watching are fair: the
\* handover runs to its end, a `Chosen` reaches each member, and the
\* controller acts. The operator, the client and the faults are not.
LiveSpec ==
    /\ Spec
    /\ WF_vars(Controller)
    /\ WF_vars(Grows)
    /\ \A m \in Pool : WF_vars(Freeze(m)) /\ WF_vars(Bootstrap(m))
                       /\ WF_vars(Activate(m)) /\ WF_vars(Resume(m))
    /\ WF_vars(Decide)

-----------------------------------------------------------------------------
(* The properties. *)

TypeOK ==
    /\ gen \in [Pool -> -1..MaxGen]
    /\ phase \in [Pool -> {"none", "active", "frozen"}]
    /\ reg \in [Pool -> BOOLEAN]
    /\ lost \in 0..MaxLost
    /\ ops \in 0..MaxOps
    /\ dead \subseteq Pool
    /\ paused \subseteq Pool
    /\ pauses \in 0..MaxPause
    /\ chosen \in 1..Cardinality(Pool)

\* A completed registration stays in every serving majority of the set in
\* force (MMP Appendix B), across each handover off a stuck member.
RegistrationCarried ==
    done =>
        \A Q \in Majorities(Current) :
            (\A m \in Q : Serves(m)) => \E m \in Q : reg[m]

\* The set in force always keeps a majority that serves it, will, or froze
\* it for the running handover: the faults stay inside what a handover can
\* heal.
MajorityKept ==
    \E Q \in Majorities(Current) : \A m \in Q : Alive(m)

\* After the faults and the operator stop, every member of the set in force
\* serves it, for good.
Heals == <>[] Healed

\* After the faults and the operator stop, the set in force has the size
\* that the operator named last again, or no matchmaker outside it is left to grow it.
Restored == <>[] (Cardinality(Current) >= chosen \/ Spares = {})

\* Growth never takes the set above the size that the operator named last.
KeepsChoice == [][Grows => Cardinality(Current) < chosen]_vars

\* Not a real invariant. TLC must find a trace: a member of the set in force
\* is stuck (the case that the rule heals).
NoStuck == \A m \in Current : ~ Stuck(m)
=============================================================================
