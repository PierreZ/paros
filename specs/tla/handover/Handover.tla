------------------------------ MODULE Handover ------------------------------
(* The handover of a matchmaker set by its owner, the journal controller,   *)
(* for #1766 (matchmaker failure: one owner) and #1767 (its TLA+ models).   *)
(* It follows MMP §5 and the `Reconfigurer` of frankenpaxos, with two       *)
(* changes: rule 6 (the first write at a majority) is checked here; rule 4 *)
(* (no disk at the owner) is the reboot `Forget` here, and its decree      *)
(* ballot is `decree-restart/`.                                            *)
(*                                                                           *)
(* The set M0 (generation 0) is replaced by one target (generation 1). The  *)
(* steps are those of `matchmaker/reconfigurer.rs`:                         *)
(*                                                                           *)
(*   Start      an owner starts a reconfigurer on its own target, at any    *)
(*              time before a set is chosen. Many owners can run at one    *)
(*              time (two controllers, a controller that changed), each on *)
(*              its own target. A majority of the target must answer. A    *)
(*              target can be M0 itself, and it can hold a lost member.    *)
(*              After the decree chose, an owner starts again only on the  *)
(*              chosen set, to send the bootstrap to the members that do   *)
(*              not hold it (rule 7, "publish until reported").            *)
(*   Stop       a member of M0 freezes. A `Stop` names no target (rule 5). *)
(*   Close      a reconfigurer closes the stop on f + 1 frozen members     *)
(*              (MMP §5 `StopB`) and builds the successor state: the       *)
(*              maximum floor and the union of the registrations. It       *)
(*              proposes its own target.                                    *)
(*   Bootstrap  a member of the proposed set stores that state.             *)
(*   Decide     the decree over M0 chooses one proposal (one step here; the *)
(*              decree itself is `decree/`, and the ballot of an owner     *)
(*              across its runs is `decree-restart/`). It needs a live     *)
(*              majority of M0, and the first write (`FirstWrite`).        *)
(*   Activate   a member of the chosen set serves generation 1 with a      *)
(*              bootstrap of that set. The decree chooses the member list  *)
(*              only, so two members can activate with two states.         *)
(*   Forget     every owner reboots. An owner keeps nothing on disk         *)
(*              (rule 4): it forgets every start and every proposal. All   *)
(*              owners reboot at once; a proposal is not tied to an owner, *)
(*              so this covers the reboot of one owner while another runs, *)
(*              as far as the matchmakers can see.                         *)
(*   Lose       a member loses its store, at any generation, at any time.  *)
(*                                                                           *)
(* Beside the handover, the clients of the matchmakers act at generation 0  *)
(* and at generation 1: a candidate registers its ballot b (MMP §3.2; a     *)
(* member refuses a ballot below one it holds), and a leader raises the GC  *)
(* floor (§3.4). So a member that activates late is judged too.            *)
(*                                                                           *)
(* Constants select the rule. The first value is the rule of #1766.         *)
(*                                                                           *)
(* FirstWrite : "majority" = the decree chooses a set once a majority of it *)
(*                 holds the bootstrap (rule 6). The owner sends it to the  *)
(*                 others again, also after the decree chose.              *)
(*              "every" = a control: every member must hold it (MMP §5,    *)
(*                 frankenpaxos, and paros before #1766).                  *)
(*              "one"   = a control: one member is enough.                 *)
(* Lost       : "gone"   = a member that lost its store never runs again    *)
(*                 under its id: the identity mark of its store is gone,   *)
(*                 at every generation (rule 1). It can come back only as  *)
(*                 a new spare with a new id, which is another machine.    *)
(*              "reboot" = a control: it boots again empty and inactive    *)
(*                 under its id, and takes a bootstrap again (L28).        *)
(* Budget     : "count" = at most Faults losses in the run.                 *)
(*              "keep"  = at most Faults losses, and each loss keeps a      *)
(*                 majority of whole copies of the set that serves or will *)
(*                 serve (rule 2: the matchmaker shard declares            *)
(*                 `keep = Majority` of its whole copies).                 *)
(* Faults     : the most stores lost in the run.                            *)
(* Reboots    : the most times that the owners reboot.                      *)
(* Clients    : TRUE = the candidates and the leader act.                   *)
(* FrozenServes : FALSE = a frozen member serves nothing (the rule).        *)
(*                 TRUE = a control: it still serves its clients.          *)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS M0, Targets, FirstWrite, Lost, Budget, Faults, Reboots, Clients,
          FrozenServes

ASSUME FirstWrite \in {"every", "majority", "one"}
ASSUME Lost \in {"gone", "reboot"}
ASSUME Budget \in {"count", "keep"}
ASSUME FrozenServes \in BOOLEAN

Pool    == M0 \cup UNION {Targets[i] : i \in 1..Len(Targets)}
TIdx    == 1..Len(Targets)
Ballots == {1, 2}
Gens    == {0, 1}
None    == <<>>

VARIABLES gen,      \* machine -> its generation (0 or 1)
          phase,    \* machine -> "active" | "frozen" | "inactive"
          up,       \* machine -> FALSE once it is gone for good
          wm,       \* machine -> GC floor
          regs,     \* machine -> the ballots it registered
          started,  \* the indexes of the targets that a running owner started on
          lost,     \* the machines that lost their store
          props,    \* set of <<proposed set, successor state>> of the running owners
          boot,     \* set of <<machine, proposal>>: bootstraps stored
          chosen,   \* None, or the proposal that the decree chose
          done,     \* set of <<b, g>>: the registration of b completed at g
          floors,   \* set of <<b, g>>: the floor b is effective at generation g
          reboots,  \* how many times the owners rebooted
          offered   \* the member sets that an owner ever proposed (history)

vars == <<gen, phase, up, wm, regs, started, lost, props, boot, chosen, done,
          floors, reboots, offered>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Majorities(S) == {Q \in SUBSET S : 2 * Cardinality(Q) > Cardinality(S)}
\* The smallest majorities: f + 1 members of a set of 2f + 1.
Smallest(S) == {Q \in Majorities(S) : Cardinality(Q) = Cardinality(S) \div 2 + 1}

\* The members of generation g.
Set(g) == IF g = 0 THEN M0 ELSE IF chosen = None THEN {} ELSE chosen[1]

Serves(m, g) ==
    /\ m \in Set(g) /\ gen[m] = g /\ up[m]
    /\ phase[m] = "active" \/ (FrozenServes /\ phase[m] = "frozen")

\* A quorum of generation g where every member serves.
Serving(g) == {Q \in Majorities(Set(g)) : \A m \in Q : Serves(m, g)}

Init == /\ gen = [m \in Pool |-> 0]
        /\ phase = [m \in Pool |-> IF m \in M0 THEN "active" ELSE "inactive"]
        /\ up = [m \in Pool |-> TRUE]
        /\ wm = [m \in Pool |-> 0]
        /\ regs = [m \in Pool |-> {}]
        /\ started = {}
        /\ lost = {}
        /\ props = {}
        /\ boot = {}
        /\ chosen = None
        /\ done = {}
        /\ floors = {}
        /\ reboots = 0
        /\ offered = {}

-----------------------------------------------------------------------------
(* The clients, at generation g. Each step reaches a whole quorum at once;  *)
(* `handover-chain/` has the clients that reach one member at a time.       *)

Register(b, Q, g) ==
    /\ Q \in Serving(g)
    /\ \A m \in Q : \A x \in regs[m] : x <= b
    /\ regs' = [m \in Pool |-> IF m \in Q THEN regs[m] \cup {b} ELSE regs[m]]
    /\ done' = done \cup {<<b, g>>}
    /\ UNCHANGED <<gen, phase, up, wm, started, lost, props, boot, chosen,
                   floors, reboots, offered>>

Gc(Q, g) ==
    /\ Q \in Serving(g)
    /\ wm' = [m \in Pool |-> IF m \in Q THEN 1 ELSE wm[m]]
    /\ floors' = floors \cup {<<1, g>>}
    /\ UNCHANGED <<gen, phase, up, regs, started, lost, props, boot, chosen,
                   done, reboots, offered>>

-----------------------------------------------------------------------------
(* The loss of a store. *)

\* The whole copies: before the decree, the live members of M0 with their
\* store; after it, the live members of the chosen set that hold its
\* bootstrap.
Whole == IF chosen = None THEN {m \in M0 : up[m] /\ m \notin lost}
         ELSE {m \in chosen[1] : up[m] /\ \E p \in boot : p[1] = m /\ p[2][1] = chosen[1]}
Home == IF chosen = None THEN M0 ELSE chosen[1]

\* With Budget = "keep", a loss never takes a whole copy that the set needs
\* for its majority. A copy that is not whole (a spare, a member of the old
\* set once the decree chose, a member that holds no bootstrap yet) is not in
\* the shard that the owner declares, so the fault engine may take it.
Lose(m) ==
    /\ Cardinality(lost) < Faults
    /\ up[m] /\ m \notin lost
    /\ Budget = "keep" => m \notin Whole \/ (Whole \ {m}) \in Majorities(Home)
    /\ lost' = lost \cup {m}
    /\ boot' = {x \in boot : x[1] # m}
    /\ wm' = [wm EXCEPT ![m] = 0]
    /\ regs' = [regs EXCEPT ![m] = {}]
    /\ phase' = [phase EXCEPT ![m] = "inactive"]
    /\ gen' = [gen EXCEPT ![m] = 0]
    /\ up' = [up EXCEPT ![m] = (Lost = "reboot")]
    /\ UNCHANGED <<started, props, chosen, done, floors, reboots, offered>>

-----------------------------------------------------------------------------
(* The handover. *)

\* An owner starts a reconfigurer on target i. A majority of the target
\* answers (the reconfigurer refuses a target of which no majority answers).
\* After the decree chose, an owner starts only on the chosen set.
Start(i) ==
    /\ {m \in Targets[i] : up[m]} \in Majorities(Targets[i])
    /\ chosen # None => Targets[i] = chosen[1]
    /\ started' = started \cup {i}
    /\ UNCHANGED <<gen, phase, up, wm, regs, lost, props, boot, chosen, done,
                   floors, reboots, offered>>

\* A member of M0 freezes. The `Stop` names no target.
Stop(m) ==
    /\ started # {}
    /\ m \in M0 /\ gen[m] = 0 /\ up[m] /\ phase[m] = "active"
    /\ phase' = [phase EXCEPT ![m] = "frozen"]
    /\ UNCHANGED <<gen, up, wm, regs, started, lost, props, boot, chosen,
                   done, floors, reboots, offered>>

\* Every owner reboots: it forgets what it started and proposed.
Forget ==
    /\ reboots < Reboots
    /\ reboots' = reboots + 1
    /\ started' = {}
    /\ props' = {}
    /\ UNCHANGED <<gen, phase, up, wm, regs, lost, boot, chosen, done, floors,
                   offered>>

\* The successor state that a frozen quorum Q gives (MMP §5).
Reconstruct(Q) ==
    <<Max({wm[m] : m \in Q}), UNION {regs[m] : m \in Q}>>

Close(Q, i) ==
    /\ i \in started
    /\ Q \in Smallest(M0)
    /\ \A m \in Q : phase[m] = "frozen" /\ up[m] /\ gen[m] = 0
    /\ props' = props \cup {<<Targets[i], Reconstruct(Q)>>}
    /\ offered' = offered \cup {Targets[i]}
    /\ UNCHANGED <<gen, phase, up, wm, regs, started, lost, boot, chosen,
                   done, floors, reboots>>

Bootstrap(m, p) ==
    /\ m \in p[1] /\ up[m] /\ gen[m] = 0
    /\ boot' = boot \cup {<<m, p>>}
    /\ UNCHANGED <<gen, phase, up, wm, regs, started, lost, props, chosen,
                   done, floors, reboots, offered>>

\* The members of the set S that hold a bootstrap of S.
Booted(S) == {m \in S : \E x \in boot : x[1] = m /\ x[2][1] = S}

Decide(p) ==
    /\ chosen = None
    /\ p \in props
    /\ \E Q \in Majorities(M0) : \A m \in Q : up[m] /\ m \notin lost
    /\ CASE FirstWrite = "every"    -> Booted(p[1]) = p[1]
         [] FirstWrite = "majority" -> Booted(p[1]) \in Majorities(p[1])
         [] OTHER                   -> Booted(p[1]) # {}
    /\ chosen' = p
    /\ UNCHANGED <<gen, phase, up, wm, regs, started, lost, props, boot, done,
                   floors, reboots, offered>>

\* A member of the chosen set activates with a bootstrap of that set that it
\* holds. It keeps its own floor if it is higher.
Activate(m, s) ==
    /\ chosen # None
    /\ <<m, <<chosen[1], s>>>> \in boot /\ up[m] /\ gen[m] = 0
    /\ gen' = [gen EXCEPT ![m] = 1]
    /\ phase' = [phase EXCEPT ![m] = "active"]
    /\ wm' = [wm EXCEPT ![m] = IF wm[m] >= s[1] THEN wm[m] ELSE s[1]]
    /\ regs' = [regs EXCEPT ![m] = s[2]]
    /\ UNCHANGED <<up, started, lost, props, boot, chosen, done, floors,
                   reboots, offered>>

-----------------------------------------------------------------------------

States == {<<f, r>> : f \in {0, 1}, r \in SUBSET Ballots}

ClientNext ==
    /\ Clients
    /\ \E Q \in SUBSET Pool, g \in Gens :
         \/ \E b \in Ballots : Register(b, Q, g)
         \/ Gc(Q, g)

HandoverNext ==
    \/ \E i \in TIdx : Start(i)
    \/ \E m \in M0 : Stop(m)
    \/ \E Q \in SUBSET M0, i \in TIdx : Close(Q, i)
    \/ \E m \in Pool, p \in props : Bootstrap(m, p)
    \/ \E p \in props : Decide(p)
    \/ \E m \in Pool, s \in States : Activate(m, s)

Next == ClientNext \/ HandoverNext \/ Forget \/ \E m \in Pool : Lose(m)

Spec == Init /\ [][Next]_vars

\* The steps of the owners and the matchmakers are fair; the clients, the
\* reboots and the losses are not.
LiveSpec ==
    /\ Spec
    /\ WF_vars(\E i \in TIdx : Start(i))
    /\ \A m \in M0 : WF_vars(Stop(m))
    /\ WF_vars(\E Q \in SUBSET M0, i \in TIdx : Close(Q, i))
    /\ \A m \in Pool : WF_vars(\E p \in props : Bootstrap(m, p))
    /\ WF_vars(\E p \in props : Decide(p))
    /\ \A m \in Pool : WF_vars(\E s \in States : Activate(m, s))

-----------------------------------------------------------------------------
(* The properties. *)

TypeOK ==
    /\ gen \in [Pool -> Gens]
    /\ phase \in [Pool -> {"active", "frozen", "inactive"}]
    /\ up \in [Pool -> BOOLEAN]
    /\ wm \in [Pool -> {0, 1}]
    /\ regs \in [Pool -> SUBSET Ballots]
    /\ started \subseteq TIdx
    /\ lost \subseteq Pool
    /\ reboots \in 0..Reboots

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

\* The decree chooses one set, one time (a sanity check: `Decide` has the
\* guard `chosen = None`).
ChosenOnce == [][chosen # None => chosen' = chosen]_vars

\* The chosen set is a target that an owner proposed (a sanity check).
ChosenOffered == chosen # None => chosen[1] \in offered

\* The matchmakers serve again: in the end a majority of the set in force
\* serves, for good. A set that stays stopped breaks it.
Available ==
    <>[](\/ chosen = None /\ Serving(0) # {}
         \/ chosen # None /\ Serving(1) # {})

\* Reachability controls, not real invariants: TLC must find a trace.
\* A handover ends after a registration, a floor and a loss.
NoHandoverWithState ==
    ~ (/\ chosen # None /\ Serving(1) # {}
       /\ <<1, 0>> \in done /\ <<1, 0>> \in floors /\ lost # {})
\* Two owners proposed two sets, an owner rebooted, and a set serves.
NoTwoOwnersReboot ==
    ~ (Cardinality(offered) >= 2 /\ reboots > 0 /\ chosen # None
       /\ Serving(1) # {})
\* A member activates after a registration of generation 1 completed.
NoLateMember ==
    ~ (\E b \in Ballots : <<b, 1>> \in done
       /\ \E m \in Set(1) : gen[m] = 1 /\ b \notin regs[m])
=============================================================================
