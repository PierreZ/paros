------------------------------ MODULE Handover ------------------------------
(* The handover of a matchmaker set onto a target that the caller names, as *)
(* `matchmaker/reconfigurer.rs` builds it (MMP §5, #1097 (rework 1.8),       *)
(* #1668 (named target in Stop, close at f+1)). It extends `handover-gc/`    *)
(* (#1014): the floor crosses the handover as there, and the registrations  *)
(* cross it too.                                                             *)
(*                                                                           *)
(* The set M0 (generation 0) is replaced by a set that a caller names        *)
(* (generation 1). The steps are those of `matchmaker/reconfigurer.rs`:     *)
(*                                                                           *)
(*   Issue      a caller (the coordinator) starts a reconfigurer on a       *)
(*              target of live members. It can name a new target when a     *)
(*              member of the last one is down.                             *)
(*   Shrink     when no named target is whole any more (no spare is left    *)
(*              to replace a member that is down), the caller starts a      *)
(*              reconfigurer on the named target without its members that   *)
(*              are down, with every live spare, never below a majority of  *)
(*              the size of the named target: the part of the target that   *)
(*              the handover declares durable.                              *)
(*   Stop       a member of M0 freezes and keeps the target that the first  *)
(*              `Stop` named, durably. A later `Stop` changes nothing.      *)
(*   Close      a reconfigurer closes the stop at the `Stopped` that        *)
(*              completes a majority of M0 (f + 1 members, MMP §5 `StopB`), *)
(*              and builds the state of the successor: the maximum floor    *)
(*              and the union of the registrations. It proposes its own     *)
(*              target. A node that meets a frozen member with no chosen    *)
(*              successor finishes the handover: it starts a reconfigurer   *)
(*              on the target that the member keeps, so a finish proposes   *)
(*              a target that a caller started.                             *)
(*   Bootstrap  a member of the proposed set stores that state.             *)
(*   Decide     the decree over M0 chooses one proposal (one step here; the *)
(*              decree itself is `decree/`).                                *)
(*   Activate   a member of the chosen set serves generation 1.             *)
(*   Wipe       a member of M0 at generation 0 loses its store. The store   *)
(*              has a format marker that the init writes, so the            *)
(*              member boots inactive (`MatchmakerHardState::formatted`,    *)
(*              #1670 (wiped matchmaker guard)).                            *)
(*                                                                           *)
(* Beside the handover, the clients of the matchmakers: a candidate          *)
(* registers its ballot b (MMP §3.2; a member refuses a ballot below one it  *)
(* holds), and a leader raises the GC floor (§3.4).                         *)
(*                                                                           *)
(* Constants select the rule. The first value is the rule of the code.      *)
(*                                                                           *)
(* Finish     : "target"    = a finish proposes the target that the frozen  *)
(*                 member keeps.                                            *)
(*              "answerers" = a control: a finish proposes the members that *)
(*                 answered the freeze, thinned to an odd count.            *)
(* FirstWrite : "every"    = the decree chooses a proposal only when every  *)
(*                 member of it holds the bootstrap.                        *)
(*              "majority" = a majority of the proposed set is enough.      *)
(* WipeBoots  : "inactive" = a member of M0 that lost its store boots       *)
(*                 inactive (the rule).                                     *)
(*              "active"   = a control: it boots active and empty, as a     *)
(*                 bootstrap member with no format marker would.            *)
(* Retarget   : TRUE = the caller names a new target when a member of the   *)
(*                 current one is down.                                     *)
(* Shrink     : "majority" = with no whole named target left, the caller    *)
(*                 drops the members that are down, down to a majority of   *)
(*                 the named target (the rule).                             *)
(*              "none" = a control: the caller never shrinks a target.      *)
(* Clients    : TRUE = the candidates and the leader act (safety checks).   *)
(* Faults     : the most machines that are down at one time, for good.      *)
(* Wipes      : the most stores that are lost (in the whole run).           *)
(* FrozenServes : FALSE = a frozen member serves nothing (the rule).        *)
(*                 TRUE = a control: a frozen member still serves its       *)
(*                 clients.                                                 *)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS M0, Targets, Finish, FirstWrite, WipeBoots, Retarget, Shrink,
          Clients, Faults, Wipes, FrozenServes

ASSUME Finish \in {"target", "answerers"}
ASSUME FirstWrite \in {"every", "majority"}
ASSUME WipeBoots \in {"inactive", "active"}
ASSUME Shrink \in {"majority", "none"}

Pool    == M0 \cup UNION {Targets[i] : i \in 1..Len(Targets)}
TIdx    == 1..Len(Targets)
Ballots == {1, 2}
Gens    == {0, 1}
None    == <<>>

VARIABLES gen,      \* machine -> its generation (0 or 1)
          phase,    \* machine -> "active" | "frozen" | "inactive"
          up,       \* machine -> FALSE once it is down for good
          wm,       \* machine -> GC floor
          regs,     \* machine -> the ballots it registered
          tgt,      \* machine -> the target its first Stop named ({}: none)
          named,    \* the target of Targets that the caller named last ({}: none)
          issued,   \* the target that the caller started on last ({}: none)
          started,  \* the targets that a reconfigurer started on
          wiped,    \* the machines that lost their store
          props,    \* set of <<proposed set, successor state>>
          boot,     \* set of <<machine, proposal>>: bootstraps stored
          chosen,   \* None, or the proposal that the decree chose
          done,     \* set of <<b, g>>: the registration of b completed at g
          floors    \* set of <<b, g>>: the floor b is effective at generation g

vars == <<gen, phase, up, wm, regs, tgt, named, issued, started, wiped, props,
          boot, chosen, done, floors>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Up(a, b) == IF a >= b THEN a ELSE b
Majorities(S) == {Q \in SUBSET S : 2 * Cardinality(Q) > Cardinality(S)}
\* The smallest majorities: f + 1 members of a set of 2f + 1.
Smallest(S) == {Q \in Majorities(S) : Cardinality(Q) = Cardinality(S) \div 2 + 1}

\* The members of generation g.
Set(g) == IF g = 0 THEN M0 ELSE IF chosen = None THEN {} ELSE chosen[1]

\* m serves generation g now.
Serves(m, g) ==
    /\ m \in Set(g) /\ gen[m] = g /\ up[m]
    /\ phase[m] = "active" \/ (FrozenServes /\ phase[m] = "frozen")

\* A quorum of generation g where every member serves.
Serving(g) == {Q \in Majorities(Set(g)) : \A m \in Q : Serves(m, g)}

Down == {m \in Pool : ~ up[m]}

Init == /\ gen = [m \in Pool |-> 0]
        /\ phase = [m \in Pool |-> IF m \in M0 THEN "active" ELSE "inactive"]
        /\ up = [m \in Pool |-> TRUE]
        /\ wm = [m \in Pool |-> 0]
        /\ regs = [m \in Pool |-> {}]
        /\ tgt = [m \in Pool |-> {}]
        /\ named = {}
        /\ issued = {}
        /\ started = {}
        /\ wiped = {}
        /\ props = {}
        /\ boot = {}
        /\ chosen = None
        /\ done = {}
        /\ floors = {}

-----------------------------------------------------------------------------
(* The clients of the matchmakers. Each client step reaches a whole quorum   *)
(* of generation 0 at once: `handover-chain/` has the clients that reach one *)
(* member at a time. The clients of generation 1 follow the same rules and   *)
(* are left out: the properties only ask what generation 1 holds when it    *)
(* starts.                                                                   *)

\* A candidate registers ballot b at the quorum Q. A member refuses a ballot
\* below one it holds, and a refusal stops the registration.
Register(b, Q) ==
    /\ Q \in Serving(0)
    /\ \A m \in Q : \A x \in regs[m] : x <= b
    /\ regs' = [m \in Pool |-> IF m \in Q THEN regs[m] \cup {b} ELSE regs[m]]
    /\ done' = done \cup {<<b, 0>>}
    /\ UNCHANGED <<gen, phase, up, wm, tgt, named, issued, started, wiped, props,
                   boot, chosen, floors>>

\* The leader raises the GC floor to 1 at the quorum Q: the floor is
\* effective (the applied acks of `handover-gc/`).
Gc(Q) ==
    /\ Q \in Serving(0)
    /\ wm' = [m \in Pool |-> IF m \in Q THEN 1 ELSE wm[m]]
    /\ floors' = floors \cup {<<1, 0>>}
    /\ UNCHANGED <<gen, phase, up, regs, tgt, named, issued, started, wiped, props,
                   boot, chosen, done>>

-----------------------------------------------------------------------------
(* The faults and the caller. *)

\* The caller starts a reconfigurer on a target of live members. It names a
\* new one only when a member of the last one is down.
Issue(i) ==
    /\ \A m \in Targets[i] : up[m]
    /\ IF issued = {} THEN TRUE
       ELSE Retarget /\ \E m \in issued : ~ up[m]
    /\ named' = Targets[i]
    /\ issued' = Targets[i]
    /\ started' = started \cup {Targets[i]}
    /\ UNCHANGED <<gen, phase, up, wm, regs, tgt, wiped, props, boot, chosen,
                   done, floors>>

\* A whole named target: every member is up.
Whole == {i \in TIdx : \A m \in Targets[i] : up[m]}

\* The caller started on a target with a member down, and no named target is
\* whole: no spare is left to replace that member. It starts a reconfigurer
\* on the named target without its members that are down, with every live
\* machine outside it (the spares that answer, as rule 3a takes them). With the
\* rule the new target is a majority of the size of the named target, the
\* majority that the handover declares durable.
ShrinkTarget ==
    /\ Shrink # "none"
    /\ issued # {}
    /\ \E m \in issued : ~ up[m]
    /\ Whole = {}
    /\ LET kept == (named \ Down) \cup (Pool \ (named \cup Down)) IN
       /\ kept # {}
       /\ kept # issued
       /\ 2 * Cardinality(kept) > Cardinality(named)
       /\ issued' = kept
       /\ started' = started \cup {kept}
    /\ UNCHANGED <<gen, phase, up, wm, regs, tgt, named, wiped, props, boot,
                   chosen, done, floors>>

\* A machine stops for good. It leaves a majority of M0 up: the stop must
\* close (with one fault and three members it never binds).
Crash(m) ==
    /\ Cardinality(Down) < Faults
    /\ M0 \ (Down \cup {m}) \in Majorities(M0)
    /\ up' = [up EXCEPT ![m] = FALSE]
    /\ UNCHANGED <<gen, phase, wm, regs, tgt, named, issued, started, wiped, props,
                   boot, chosen, done, floors>>

\* A member of M0 at generation 0 loses its store: the floor, the
\* registrations, the stop and the bootstraps it stored. With the rule the
\* store has no format marker, so the member boots inactive and waits for a
\* bootstrap. The control boots it active and empty.
Wipe(m) ==
    /\ Cardinality(wiped) < Wipes
    /\ m \in M0 /\ gen[m] = 0 /\ up[m] /\ m \notin wiped
    /\ wiped' = wiped \cup {m}
    /\ phase' = [phase EXCEPT ![m] = IF WipeBoots = "active" THEN "active"
                                     ELSE "inactive"]
    /\ wm' = [wm EXCEPT ![m] = 0]
    /\ regs' = [regs EXCEPT ![m] = {}]
    /\ tgt' = [tgt EXCEPT ![m] = {}]
    /\ boot' = {x \in boot : x[1] # m}
    /\ UNCHANGED <<gen, up, named, issued, started, props, chosen, done, floors>>

-----------------------------------------------------------------------------
(* The handover. *)

\* A reconfigurer that started on target t stops m: m freezes at
\* generation 0 and keeps t. A frozen member keeps its state and its first
\* target, so a later `Stop` is a step that changes nothing.
Stop(m, t) ==
    /\ t \in started
    /\ m \in M0 /\ gen[m] = 0 /\ up[m] /\ phase[m] = "active"
    /\ phase' = [phase EXCEPT ![m] = "frozen"]
    /\ tgt' = [tgt EXCEPT ![m] = t]
    /\ UNCHANGED <<gen, up, wm, regs, named, issued, started, wiped, props, boot,
                   chosen, done, floors>>

\* The members that answered, thinned to an odd count (the control).
OddAnswerers(Q) ==
    IF Cardinality(Q) % 2 = 1 THEN Q ELSE Q \ {CHOOSE m \in Q : TRUE}

\* The successor state that a frozen quorum Q gives (MMP §5): the maximum
\* floor and the union of the registrations.
Reconstruct(Q) ==
    <<Max({wm[m] : m \in Q}), UNION {regs[m] : m \in Q}>>

\* A reconfigurer on target t closes the stop on the f + 1 frozen members
\* Q and proposes its target.
Close(Q, t) ==
    /\ t \in started
    /\ Q \in Smallest(M0)
    /\ \A m \in Q : phase[m] = "frozen" /\ up[m]
    /\ props' = props \cup {<<t, Reconstruct(Q)>>}
    /\ UNCHANGED <<gen, phase, up, wm, regs, tgt, named, issued, started, wiped,
                   boot, chosen, done, floors>>

\* A node meets the frozen member m, which names no successor, and finishes
\* the handover. With the rule it starts a reconfigurer on the target that m
\* keeps (the `target` of `MatchRefusal::Stopped`), so its close is a
\* `Close` on that target. The control closes on the f + 1 frozen members Q
\* and proposes them, thinned to an odd count.
FinishFrom(m, Q) ==
    /\ m \in M0 /\ phase[m] = "frozen" /\ up[m] /\ chosen = None
    /\ IF Finish = "target"
       THEN /\ started' = started \cup {tgt[m]}
            /\ UNCHANGED props
       ELSE /\ Q \in Smallest(M0)
            /\ \A x \in Q : phase[x] = "frozen" /\ up[x]
            /\ props' = props \cup {<<OddAnswerers(Q), Reconstruct(Q)>>}
            /\ UNCHANGED started
    /\ UNCHANGED <<gen, phase, up, wm, regs, tgt, named, issued, wiped, boot, chosen,
                   done, floors>>

Bootstrap(m, p) ==
    /\ m \in p[1] /\ up[m] /\ gen[m] = 0
    /\ boot' = boot \cup {<<m, p>>}
    /\ UNCHANGED <<gen, phase, up, wm, regs, tgt, named, issued, started, wiped,
                   props, chosen, done, floors>>

Booted(p) == {m \in p[1] : <<m, p>> \in boot}

\* The decree over M0 chooses p, once. Its acceptors are the members of M0,
\* so it needs a live majority of them; every check keeps one up (one fault
\* of three), so the model does not test it again here.
Decide(p) ==
    /\ chosen = None
    /\ IF FirstWrite = "every" THEN Booted(p) = p[1]
       ELSE Booted(p) \in Majorities(p[1])
    /\ chosen' = p
    /\ UNCHANGED <<gen, phase, up, wm, regs, tgt, named, issued, started, wiped,
                   props, boot, done, floors>>

\* A member of the chosen set activates with its bootstrap (only a member of
\* the set holds one, and a bootstrap names a proposal, so the decree
\* chose). It keeps its own floor if it is higher, and installs the
\* registrations whole. Activating again changes nothing.
Activate(m) ==
    /\ <<m, chosen>> \in boot
    /\ LET s == chosen[2] IN
       /\ gen' = [gen EXCEPT ![m] = 1]
       /\ phase' = [phase EXCEPT ![m] = "active"]
       /\ wm' = [wm EXCEPT ![m] = Up(@, s[1])]
       /\ regs' = [regs EXCEPT ![m] = s[2]]
    /\ UNCHANGED <<up, tgt, named, issued, started, wiped, props, boot, chosen,
                   done, floors>>

-----------------------------------------------------------------------------

ClientNext ==
    /\ Clients
    /\ \E Q \in SUBSET M0 :
         \/ \E b \in Ballots : Register(b, Q)
         \/ Gc(Q)

HandoverNext ==
    \/ \E i \in TIdx : Issue(i)
    \/ ShrinkTarget
    \/ \E m \in M0, t \in started : Stop(m, t)
    \/ \E Q \in SUBSET M0, t \in started : Close(Q, t)
    \/ \E m \in M0, Q \in SUBSET M0 : FinishFrom(m, Q)
    \/ \E m \in Pool, p \in props : Bootstrap(m, p)
    \/ \E p \in props : Decide(p)
    \/ \E m \in Pool : Activate(m)

Next ==
    \/ ClientNext
    \/ HandoverNext
    \/ \E m \in Pool : Crash(m) \/ Wipe(m)

Spec == Init /\ [][Next]_vars

\* The handover steps are fair; the clients and the faults are not.
LiveSpec ==
    /\ Spec
    /\ WF_vars(\E i \in TIdx : Issue(i))
    /\ WF_vars(ShrinkTarget)
    /\ \A m \in M0 : WF_vars(\E t \in started : Stop(m, t))
    /\ WF_vars(\E Q \in SUBSET M0, t \in started : Close(Q, t))
    /\ \A m \in Pool : WF_vars(\E p \in props : Bootstrap(m, p))
    /\ WF_vars(\E p \in props : Decide(p))
    /\ \A m \in Pool : WF_vars(Activate(m))

-----------------------------------------------------------------------------
(* The properties. *)

TypeOK ==
    /\ gen \in [Pool -> Gens]
    /\ phase \in [Pool -> {"active", "frozen", "inactive"}]
    /\ up \in [Pool -> BOOLEAN]
    /\ wm \in [Pool -> {0, 1}]
    /\ regs \in [Pool -> SUBSET Ballots]
    /\ tgt \in [Pool -> SUBSET Pool]
    /\ named \in {{}} \cup {Targets[i] : i \in TIdx}
    /\ issued \in SUBSET Pool
    /\ started \subseteq SUBSET Pool
    /\ wiped \subseteq M0

\* The chosen set is a target that a caller started a reconfigurer on: a
\* finish proposes a target, never a set of its own.
TargetKept ==
    chosen # None => chosen[1] \in started

\* A frozen member keeps a target that a caller started on.
StopKept == \A m \in M0 : phase[m] = "frozen" => tgt[m] \in started

\* The first write to a new set needs every new member: the decree chooses
\* only a set where every member holds the state of the successor.
FirstWriteFull ==
    [][chosen = None /\ chosen' # None => Booted(chosen') = chosen'[1]]_vars

\* An effective floor stays held: each serving quorum of the generation that
\* reported it, and of each later generation, holds it.
FloorCarried ==
    \A f \in floors : \A g \in Gens : g >= f[2] =>
        \A Q \in Serving(g) : Max({wm[m] : m \in Q}) >= f[1]

\* A completed registration stays in every history (MMP §3.3): each serving
\* quorum of that generation or a later one holds it.
RegistrationCarried ==
    \A d \in done : \A g \in Gens : g >= d[2] =>
        \A Q \in Serving(g) : d[1] \in UNION {regs[m] : m \in Q}

\* The decree chooses one set, one time.
ChosenOnce == [][chosen # None => chosen' = chosen]_vars

\* The handover ends: the decree chose a set, and each live member of it
\* serves generation 1, from then on.
Ends == <>[](chosen # None /\ \A m \in chosen[1] : up[m] => gen[m] = 1 /\ phase[m] = "active")

\* Once a caller started a handover, it ends: also when a fault leaves no
\* whole named target (no spare is left), so the caller shrinks it.
EndsOnceIssued ==
    [](issued # {} =>
        <>[](chosen # None /\ \A m \in chosen[1] : up[m] => gen[m] = 1 /\ phase[m] = "active"))

\* Not a real invariant. TLC must find a trace: the handover ends after a
\* registration and an effective floor, with a member of M0 down and a
\* store lost.
NoHandoverWithState ==
    ~ (/\ chosen # None
       /\ \A m \in chosen[1] : gen[m] = 1
       /\ <<1, 0>> \in done
       /\ <<1, 0>> \in floors
       /\ Down # {}
       /\ wiped # {})
=============================================================================
