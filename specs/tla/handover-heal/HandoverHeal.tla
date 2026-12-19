----------------------------- MODULE HandoverHeal -----------------------------
(* The one matchmaker rule of the journal controller, the owner of the      *)
(* matchmaker set, for #1766 (rule 8: one rule in place of the rules 3a, 3b *)
(* and 15) and #1767. The handover protocol is `handover/` and              *)
(* `handover-chain/`; this model adds the owners that run it with nobody    *)
(* watching, many generations, and the machines that stop for good.         *)
(*                                                                           *)
(* The rule. An owner (a run of a journal controller) that runs no handover *)
(* starts one when:                                                          *)
(*   (a) the set in force is stopped (a member froze it) and no handover    *)
(*       that can still end runs: an owner that ran it rebooted, or the     *)
(*       target lost its majority. The target is the set in force with each *)
(*       stuck member replaced by a spare, or the set itself when no spare  *)
(*       is left.                                                           *)
(*   (b) a member of the set in force is stuck and a majority of the set    *)
(*       serves: the target is the set with a spare in its place. With no   *)
(*       spare, a stuck member that is alive (it reports, but does not      *)
(*       serve) gets a handover of the set to itself: the frozen majority   *)
(*       sends it a new bootstrap. A silent member with no spare makes the  *)
(*       owner hold (`NoSpareMatchmaker`).                                   *)
(* A member is stuck when it can never serve the set in force: its machine *)
(* stopped for good, or it holds no bootstrap of the set and no frozen      *)
(* majority of the set before is left to build one. The code cannot see    *)
(* the bootstrap that a member holds, so it waits `Policy::install_ticks`  *)
(* ticks; the guard here is that wait taken to its limit, and the control   *)
(* `eager` shows why the code waits.                                         *)
(* The rule (c) of the code, "publish to a party behind" (item M3), is the  *)
(* fairness of `Activate` and of `Bootstrap` here: an owner sends the       *)
(* bootstrap and the `Chosen` again until each member of the set serves. A  *)
(* `Chosen` comes only from a party that knows the set was chosen         *)
(* (`Told`): an owner that holds it in memory, a member of the set that     *)
(* serves it (item M3 publishes the set that a member reports active), a    *)
(* frozen member of the set before that knows no successor (item M1 runs   *)
(* the decree again and learns the chosen set), or, with the rule "heal",  *)
(* a member of the set before that recorded the successor: the feedback of  *)
(* a matchmaker carries the successor it knows, and item M3 publishes it.   *)
(* The fault `Forget` is a member that crashes after it activated, before  *)
(* the activation is durable: it boots again with the bootstrap only. When  *)
(* every member of the set does so after the owner that chose it stopped,   *)
(* only the set before knows the set; the control `nosucc` shows that item  *)
(* M3 must publish the successor that it reports.                           *)
(*                                                                           *)
(* The handover (`reconfigurer.rs`, rules 5 and 6 of #1766): the members of *)
(* the set in force freeze; an owner builds the successor state on a frozen *)
(* majority and sends it to its target; the decree chooses a target once a  *)
(* majority of it holds the bootstrap; an owner keeps sending the bootstrap *)
(* to the other members of the chosen set while a frozen majority of the    *)
(* set before is left. Two owners can run at one time, each on its own      *)
(* target, and an owner can reboot: it forgets its handover (rule 4).       *)
(*                                                                           *)
(* One client operation, a registration that completes at a serving         *)
(* majority (MMP §3.2), checks that each handover carries what completed    *)
(* (MMP §5, Appendix B). An operator hands the set over too, to any set of  *)
(* the same size (journal-sim's operator): it asks an owner.                *)
(*                                                                           *)
(* Pool     : every matchmaker of the journal.                              *)
(* First    : the set of generation 0.                                      *)
(* Owners   : the owners (journal controllers) that run at one time.        *)
(* MaxGen   : the last generation (keeps the state space finite).           *)
(* MaxLost  : the faults: machines that stop for good (silent).            *)
(* MaxOps   : the handovers of the operator.                                *)
(* MaxBoots : the reboots of the owners.                                    *)
(* MaxForget: the activations lost before they were durable.               *)
(* Rule     : "heal"    = the rule;                                         *)
(*            "none"    = a control: no owner acts by itself;               *)
(*            "eager"   = a control: the owner does not wait, it also       *)
(*                        replaces a member that only waits for its         *)
(*                        bootstrap or its `Chosen`;                        *)
(*            "nostop"  = a control: rule (a) is left out, so a set that an *)
(*                        owner stopped before it rebooted stays stopped.   *)
(*            "nopub"   = a control: an owner keeps no bootstrap in memory  *)
(*                        after the decree.                                 *)
(*            "noself"  = a control: with no spare, a live member that does *)
(*                        not serve gets no handover of the set to itself.  *)
(*            "nogiveup" = a control: an owner never gives up a handover    *)
(*                        whose target lost its majority.                   *)
(*            "nosucc"  = a control: item M3 publishes only the set that a  *)
(*                        member reports active, never the successor that a *)
(*                        member of the set before recorded.                *)
(*            "norebuild" = a control: an owner builds the bootstrap of a   *)
(*                        chosen set again only while no member serves it,  *)
(*                        and an owner whose decree adopted the target of   *)
(*                        another owner keeps no bootstrap (the code before *)
(*                        #1841 (a later owner cannot bootstrap a chosen set *)
(*                        again)).                                          *)
(* Keep     : what the faults keep (the shards of the fault engine):       *)
(*            "whole"   = a majority of whole copies of the set in force;   *)
(*            "booking" = the bookings of #1841: a majority of the set in   *)
(*                        force and of each running target alive, and a     *)
(*                        majority of the holders of the set in force;     *)
(*            "knower"  = a control: the holders replaced by the knower of  *)
(*                        the set before (`Knower`).                        *)
(*            "target"  = a control: the booking with no holders.           *)
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS Pool, First, Owners, MaxGen, MaxLost, MaxOps, MaxBoots, MaxForget, Rule,
          Keep

ASSUME First \subseteq Pool
ASSUME Rule \in {"heal", "none", "eager", "nostop", "nopub", "noself", "nogiveup",
                  "nosucc", "norebuild"}
ASSUME Keep \in {"whole", "booking", "knower", "target"}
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
          ho,      \* owner -> the target of its handover, or {}
          pub,     \* owner -> the bootstrap of the set it saw chosen, or None
          lost,    \* the faults so far
          ops,     \* the handovers of the operator so far
          boots,   \* the reboots of the owners so far
          done,    \* TRUE once the registration completed
          dead,    \* the machines that stopped for good
          succ,    \* machine -> the successor generation it recorded (-1: none)
          prev,    \* machine -> <<gen, phase, reg, succ>> before its last activation
          durable, \* machine -> FALSE while its last activation is not durable
          forgot   \* the activations lost so far

vars == <<sets, gen, phase, reg, boot, ho, pub, lost, ops, boots, done, dead,
          succ, prev, durable, forgot>>
lossVars == <<succ, prev, durable, forgot>>

InForce == Len(sets) - 1
Set(g) == sets[g + 1]
Current == Set(InForce)
Running == {ho[o] : o \in Owners} \ {{}}

Serves(m) == gen[m] = InForce /\ phase[m] = "active"
\* m is a member of the set before the set in force that holds the
\* bootstrap of that set and never activated it: no owner told it the set
\* was chosen. A rebuilding owner tells it (`ActivateBefore`).
BehindBefore(m) ==
    /\ InForce > 0
    /\ m \in Set(InForce - 1) /\ m \notin dead
    /\ gen[m] < InForce - 1 /\ boot[m][1] = InForce - 1
\* m is a member of the set before the set in force that froze it, or that
\* an owner can still freeze (`FreezeBefore`), after it activates it
\* (`ActivateBefore`): it never activated the set in force.
Freezable(m) ==
    /\ InForce > 0
    /\ m \in Set(InForce - 1) /\ m \notin dead
    /\ \/ /\ gen[m] = InForce - 1
          /\ phase[m] = "frozen" \/ (phase[m] = "active" /\ Rule # "none")
       \/ BehindBefore(m) /\ Rule # "none"
\* A majority of the set before the set in force is frozen, or can still be
\* frozen, and alive, so an owner can still build a bootstrap of the set in
\* force.
CanRebuild ==
    InForce > 0 /\
    \E Q \in Majorities(Set(InForce - 1)) : \A n \in Q : Freezable(n)
\* An owner still holds, in memory, a bootstrap of the set in force.
Published == \E o \in Owners : pub[o][1] = InForce
\* A majority of the set in force serves it.
MajorityServes == \E Q \in Majorities(Current) : \A n \in Q : Serves(n)
\* An owner builds a bootstrap of the set in force again from a frozen
\* majority of the set before (item M1 of the controller runs the handover
\* of the set before toward the chosen set) only while no majority of the
\* set in force serves: with a majority that serves, item M2 replaces a
\* member that does not serve. With "norebuild", only while no member
\* serves (the latest generation that a matchmaker reports is then the
\* stopped set before, and item M1 fires on it).
RebuildGate ==
    IF Rule = "norebuild" THEN \A n \in Current : ~ Serves(n)
    ELSE ~ MajorityServes
Rebuilds == CanRebuild /\ RebuildGate
\* m can still serve the set in force: it serves it, it holds its bootstrap
\* (a `Chosen` activates it), or an owner can still send it one.
CanServe(m) ==
    /\ m \notin dead
    /\ Serves(m) \/ boot[m][1] = InForce \/ Rebuilds \/ Published
\* m serves the set in force, will, or froze it.
Alive(m) == CanServe(m) \/ (m \notin dead /\ gen[m] = InForce /\ phase[m] = "frozen")
\* m is stuck: it can never serve the set in force, and it holds no frozen
\* copy of it either.
Stuck(m) == m \in Current /\ ~ Alive(m)
\* m holds a whole copy of the set in force: it serves it, froze it, or holds
\* its bootstrap. The matchmaker shard lists these copies (rule 2).
Whole(m) ==
    /\ m \notin dead
    /\ \/ Serves(m)
       \/ boot[m][1] = InForce
       \/ gen[m] = InForce /\ phase[m] = "frozen"
Healed == \A m \in Current : Serves(m)
Stopped == \E m \in Current : gen[m] = InForce /\ phase[m] = "frozen"
\* A running target can still end: a majority of it is alive.
CanEnd(T) == {m \in T : m \notin dead} \in Majorities(T)
Spares == Pool \ (Current \cup dead)
\* The members of the set before the set in force that froze it, are alive
\* and recorded no successor (`succ`), and those that recorded it.
FrozenOld(rec) ==
    IF InForce = 0 THEN {}
    ELSE {n \in Set(InForce - 1) :
            /\ n \notin dead
            /\ gen[n] = InForce - 1 /\ phase[n] = "frozen"
            /\ (succ[n] = InForce) = rec}
\* The parties that know the set in force on disk: a member that serves it
\* (item M3 publishes the set that a member reports active); a frozen
\* majority of the set before with a member that recorded no successor
\* (item M1 fires on that member and runs the decree again over the frozen
\* majority, which adopts the chosen set; with no live majority the stop
\* cannot close); and, with the rule, a member of the set before that
\* recorded the set as its successor (item M3 publishes the successor that
\* a matchmaker reports).
Recorded ==
    \/ \E n \in Current : Serves(n)
    \/ /\ FrozenOld(FALSE) # {}
       /\ (FrozenOld(FALSE) \cup FrozenOld(TRUE)) \in Majorities(Set(InForce - 1))
    \/ Rule # "nosucc" /\ FrozenOld(TRUE) # {}
\* A party can send the `Chosen` of the set in force: an owner that holds
\* it in memory, an owner that runs a handover of it, or a party of
\* `Recorded`. The running owner over-approximates the code: it tells only
\* a member of the set that refuses its stop as inactive or behind
\* (`take_handover_reply`), which is the member that `Freeze` waits for.
Told ==
    \/ Published
    \/ Running # {}
    \/ Recorded

Init == /\ sets = << First >>
        /\ gen = [m \in Pool |-> IF m \in First THEN 0 ELSE -1]
        /\ phase = [m \in Pool |-> IF m \in First THEN "active" ELSE "none"]
        /\ reg = [m \in Pool |-> FALSE]
        /\ boot = [m \in Pool |-> None]
        /\ ho = [o \in Owners |-> {}]
        /\ pub = [o \in Owners |-> None]
        /\ lost = 0
        /\ ops = 0
        /\ boots = 0
        /\ done = FALSE
        /\ dead = {}
        /\ succ = [m \in Pool |-> -1]
        /\ prev = [m \in Pool |-> << -1, "none", FALSE, -1 >>]
        /\ durable = [m \in Pool |-> TRUE]
        /\ forgot = 0

\* The bookings of #1841, as the shards of the fault engine keep them, over
\* the machines that stay alive (`D`: the machines that stopped for good).
\* They name machines, not what a machine holds: the engine cannot see a
\* bootstrap or an activation.
MajorityAlive(X, D) == 2 * Cardinality(X \ D) > Cardinality(X)
\* The members of the set in force that activated it or hold its bootstrap.
Holders == {n \in Current : gen[n] = InForce \/ boot[n][1] = InForce}
\* `Keep = "knower"`: the set `O` before a target `T` keeps a frozen
\* majority whatever members of `T` activate. A member of both sets stops
\* holding the frozen copy of `O` once it activates `T`, so when the two
\* sets share fewer members than a majority of `O`, a majority of the
\* members of `O` outside `T` stays alive; else every member of `O` does.
\* It counts every member of `O` as a frozen copy, also one that never held
\* the set `O`: the control `knower_two` shows that this is not enough.
Knower(O, T, D) ==
    IF 2 * Cardinality(O \cap T) > Cardinality(O)
    THEN O \cap D = {}
    ELSE 2 * Cardinality((O \ T) \ D) > Cardinality(O)
\* The set in force keeps a majority alive (its set shard), and each running
\* target keeps a majority alive (the owner books it from its first
\* request). With `booking`, while not every member serves the set in force,
\* a majority of it holds the state of the set: the owner books each member
\* of its target that takes the bootstrap (`book_owner`), and declares the
\* set shard over these holders once the decree chooses the set; a later
\* set shard replaces it only once every member serves. With `knower`, the
\* set before keeps its knower instead, while not every member serves.
Booked(D) ==
    /\ MajorityAlive(Current, D)
    /\ \A T \in Running : MajorityAlive(T, D)
    /\ Keep = "booking" /\ InForce > 0 /\ ~ Healed =>
          2 * Cardinality(Holders \ D) > Cardinality(Current)
    /\ Keep = "knower" =>
          /\ InForce > 0 /\ ~ Healed => Knower(Set(InForce - 1), Current, D)
          /\ \A T \in Running : Knower(Current, T, D)

-----------------------------------------------------------------------------
(* The client: one registration, at a majority of the set in force where    *)
(* every member serves.                                                     *)
Register ==
    /\ ~ done
    /\ \E Q \in Majorities(Current) :
          /\ \A m \in Q : Serves(m) /\ durable[m]
          /\ reg' = [m \in Pool |-> reg[m] \/ m \in Q]
    /\ done' = TRUE
    /\ UNCHANGED <<sets, gen, phase, boot, ho, pub, lost, ops, boots, dead>>
    /\ UNCHANGED lossVars

-----------------------------------------------------------------------------
(* The owners. *)

\* Owner o starts a handover toward T, of the size of the set.
Start(o, T) ==
    /\ ho[o] = {}
    /\ InForce < MaxGen
    /\ Cardinality(T) = Size
    /\ CanEnd(T)
    /\ ho' = [ho EXCEPT ![o] = T]
    /\ UNCHANGED <<sets, gen, phase, reg, boot, pub, lost, boots, done, dead>>
    /\ UNCHANGED lossVars

\* The operator asks an owner to hand over to any other set of the size.
Operator(o, T) ==
    /\ ops < MaxOps
    /\ T \cap dead = {}
    /\ T # Current
    /\ Start(o, T)
    /\ ops' = ops + 1
    /\ UNCHANGED boots

\* The target that replaces each member of B with a spare. With fewer spares
\* than members to replace, the target keeps the rest.
Replace(B, s) == (Current \ B) \cup s

\* The rule (a): the set in force is stopped, and no handover that can end
\* runs. The target replaces the stuck members with spares, as many as
\* there are, and else is the set itself.
RuleStopped(o) ==
    /\ Rule # "none" /\ Rule # "nostop"
    /\ Stopped
    /\ \A T \in Running : ~ CanEnd(T)
    /\ LET B == {m \in Current : Stuck(m)} IN
       \E s \in SUBSET Spares :
          /\ Cardinality(s) = IF Cardinality(Spares) >= Cardinality(B)
                              THEN Cardinality(B) ELSE Cardinality(Spares)
          /\ \E k \in SUBSET B :
                /\ Cardinality(k) = Cardinality(s)
                /\ Start(o, Replace(k, s))

\* The rule (b): a member is stuck (with `eager`, a member that does not
\* serve) and a majority serves. With no spare, a live member gets a
\* handover of the set to itself, and a stopped machine makes the owner
\* hold: no step. A member that froze no generation and holds no bootstrap
\* is left behind when its set moves on (the first write needs a majority
\* only), so this is the case that the hand over to itself heals.
Candidate(m) ==
    IF Rule = "eager" THEN m \in Current /\ ~ Serves(m) ELSE Stuck(m)

RuleStuck(o) ==
    /\ Rule # "none"
    /\ \E Q \in Majorities(Current) : \A n \in Q : Serves(n)
    /\ \E m \in Current :
          /\ Candidate(m)
          /\ IF Spares # {}
             THEN \E s \in Spares : Start(o, Replace({m}, {s}))
             ELSE Rule # "noself" /\ m \notin dead /\ Start(o, Current)

\* An owner gives its handover up when its target lost its majority: the
\* reconfigurer refuses a target of which no majority answers. Rule (a)
\* then starts another one.
GiveUp(o) ==
    /\ Rule # "nogiveup"
    /\ ho[o] # {}
    /\ ~ CanEnd(ho[o])
    /\ ho' = [ho EXCEPT ![o] = {}]
    /\ UNCHANGED <<sets, gen, phase, reg, boot, pub, lost, done, dead>>
    /\ UNCHANGED lossVars

Owner(o) ==
    /\ RuleStopped(o) \/ RuleStuck(o) \/ GiveUp(o)
    /\ UNCHANGED <<ops, boots>>

\* An owner reboots: it forgets its handover and what it publishes.
Reboot(o) ==
    /\ boots < MaxBoots
    /\ ho[o] # {} \/ pub[o] # None
    /\ ho' = [ho EXCEPT ![o] = {}]
    /\ pub' = [pub EXCEPT ![o] = None]
    /\ boots' = boots + 1
    /\ UNCHANGED <<sets, gen, phase, reg, boot, lost, ops, done, dead>>
    /\ UNCHANGED lossVars

\* A member of the set in force freezes for a running handover.
Freeze(m) ==
    /\ Running # {}
    /\ m \notin dead
    /\ Serves(m)
    /\ durable[m]
    /\ phase' = [phase EXCEPT ![m] = "frozen"]
    /\ UNCHANGED <<sets, gen, reg, boot, ho, pub, lost, ops, boots, done, dead>>
    /\ UNCHANGED lossVars

\* A member of the set before the set in force that still serves it
\* freezes for a handover of that set, which an owner runs toward the set in
\* force when no majority serves it (item M1b of the controller, #1841): a
\* member of the set before reports it stopped. With `Keep = "whole"` a
\* majority of the set in force stays whole, so no rebuild is needed: the
\* checks of the other rules keep their state space.
FreezeBefore(m) ==
    /\ Rule # "none"
    /\ Keep # "whole"
    /\ RebuildGate
    /\ Freezable(m) /\ phase[m] = "active"
    /\ durable[m]
    /\ FrozenOld(FALSE) \cup FrozenOld(TRUE) # {}
    /\ phase' = [phase EXCEPT ![m] = "frozen"]
    /\ UNCHANGED <<sets, gen, reg, boot, ho, pub, lost, ops, boots, done, dead>>
    /\ UNCHANGED lossVars

\* A member of the set before the set in force holds its bootstrap and never
\* activated it. An owner that rebuilds (item M1b of the controller) stops
\* the set before, and this member refuses the stop with an older set: the
\* owner sends it the `Chosen` of the set before, which it activates (#1841).
\* No registration completes at the set before any more: a majority of it
\* froze or moved on before the set in force was chosen.
ActivateBefore(m) ==
    /\ Rule # "none"
    /\ Keep # "whole"
    /\ RebuildGate
    /\ BehindBefore(m)
    /\ durable[m]
    /\ FrozenOld(FALSE) \cup FrozenOld(TRUE) # {}
    /\ gen' = [gen EXCEPT ![m] = InForce - 1]
    /\ phase' = [phase EXCEPT ![m] = "active"]
    /\ reg' = [reg EXCEPT ![m] = boot[m][2]]
    /\ boot' = [boot EXCEPT ![m] = None]
    /\ UNCHANGED <<sets, ho, pub, lost, ops, boots, done, dead>>
    /\ UNCHANGED lossVars

\* The successor state of a frozen majority Q of generation g.
FrozenQ(g) == {Q \in Majorities(Set(g)) :
                  \A n \in Q : n \notin dead /\ gen[n] = g /\ phase[n] = "frozen"}

\* An owner sends the bootstrap that a frozen majority of the set in force
\* gives to a member of its target (MMP §5). A member keeps the bootstrap of
\* the highest generation that reached it: a later one replaces it, an
\* earlier one does not.
Bootstrap(m) ==
    /\ m \notin dead
    /\ durable[m]
    /\ \E T \in Running : m \in T
    /\ boot[m][1] < InForce + 1
    /\ \E Q \in FrozenQ(InForce) :
          boot' = [boot EXCEPT ![m] = << InForce + 1, \E n \in Q : reg[n] >>]
    /\ UNCHANGED <<sets, gen, phase, reg, ho, pub, lost, ops, boots, done, dead>>
    /\ UNCHANGED lossVars

\* After the decree, an owner sends the bootstrap again to a member of the
\* set in force that holds none (rules 6 and 7 of #1766): the one it holds
\* in memory, or one built on a frozen majority of the set before
\* (`RebuildGate`, #1841): after a reboot, or when its run meets the chosen
\* set as a member that serves it.
Resend(m) ==
    /\ InForce > 0
    /\ m \in Current /\ m \notin dead
    /\ gen[m] < InForce /\ boot[m][1] < InForce
    /\ durable[m]
    /\ \/ \E o \in Owners :
            /\ pub[o][1] = InForce
            /\ boot' = [boot EXCEPT ![m] = pub[o]]
       \/ /\ RebuildGate
          /\ \E Q \in FrozenQ(InForce - 1) :
                boot' = [boot EXCEPT ![m] = << InForce, \E n \in Q : reg[n] >>]
    /\ UNCHANGED <<sets, gen, phase, reg, ho, pub, lost, ops, boots, done, dead>>
    /\ UNCHANGED lossVars

\* A majority of a running target holds the bootstrap: the decree over the
\* set in force chooses it. Every owner learns the outcome and ends its run;
\* an owner that ran a handover keeps the bootstrap it built (on a frozen
\* majority) in memory, to publish it, also when the decree chose the
\* target of another owner: the registry it built is the same state, for
\* the chosen set (#1841).
Decide ==
    /\ \E T \in Running :
          /\ {m \in T : boot[m][1] = InForce + 1} \in Majorities(T)
          /\ sets' = Append(sets, T)
          /\ \E R \in [Owners -> BOOLEAN] :
                /\ \A o \in Owners : ho[o] # {} =>
                      \E Q \in FrozenQ(InForce) : R[o] = \E n \in Q : reg[n]
                /\ pub' = [o \in Owners |->
                            IF /\ ho[o] # {} /\ Rule # "nopub"
                               /\ Rule # "norebuild" \/ ho[o] = T
                            THEN << InForce + 1, R[o] >> ELSE pub[o]]
    /\ ho' = [o \in Owners |-> {}]
    /\ UNCHANGED <<gen, phase, reg, boot, lost, ops, boots, done, dead>>
    /\ UNCHANGED lossVars

\* A `Chosen` reaches m from a party that knows the set (`Told`): it
\* activates the bootstrap it holds, whole. The activation is a write that
\* is not durable yet (`Persist`).
Activate(m) ==
    /\ m \in Current
    /\ ~ Serves(m)
    /\ boot[m][1] = InForce
    /\ Told
    /\ gen' = [gen EXCEPT ![m] = InForce]
    /\ phase' = [phase EXCEPT ![m] = "active"]
    /\ reg' = [reg EXCEPT ![m] = boot[m][2]]
    /\ boot' = [boot EXCEPT ![m] = None]
    \* A member of the set before records the successor in the same write.
    /\ succ' = IF MaxForget > 0 /\ InForce > 0 /\ m \in Set(InForce - 1)
               THEN [succ EXCEPT ![m] = InForce] ELSE succ
    \* With no lost activation to check, nothing tracks durability: the
    \* checks of the other rules keep their state space.
    /\ IF MaxForget = 0 THEN UNCHANGED <<prev, durable>>
       ELSE /\ prev' = [prev EXCEPT ![m] = << gen[m], phase[m], reg[m], succ[m] >>]
            /\ durable' = [durable EXCEPT ![m] = FALSE]
    /\ UNCHANGED <<sets, ho, pub, lost, ops, boots, done, dead, forgot>>

\* The activation of m is durable.
Persist(m) ==
    /\ ~ durable[m]
    /\ durable' = [durable EXCEPT ![m] = TRUE]
    /\ UNCHANGED <<sets, gen, phase, reg, boot, ho, pub, lost, ops, boots, done,
                   dead, succ, prev, forgot>>

\* A `Chosen` reaches a frozen member of the set before the set in force,
\* from a party that knows the set: it records the set as its successor.
\* Only the checks of lost activations (`MaxForget > 0`) track the record:
\* in the others no member records a successor, so `Recorded` counts fewer
\* parties and `Crash` stops fewer machines than the code allows. That
\* keeps those checks small and never makes a heal easier.
LearnSucc(m) ==
    /\ MaxForget > 0
    /\ InForce > 0
    /\ m \in Set(InForce - 1) /\ m \notin dead
    /\ gen[m] = InForce - 1 /\ phase[m] = "frozen"
    /\ succ[m] # InForce
    /\ Told
    /\ succ' = [succ EXCEPT ![m] = InForce]
    /\ UNCHANGED <<sets, gen, phase, reg, boot, ho, pub, lost, ops, boots, done,
                   dead, prev, durable, forgot>>

\* The fault: a member m of the set in force crashes after it activated,
\* before the activation is durable. It boots again with what it held before, and with the
\* bootstrap that it activated: the bootstrap was durable before the
\* decree counted it. A member of the set before records the successor in
\* the write that activates it, so the record is lost too. Nothing that m
\* did since is lost: a registration, a freeze and a bootstrap wait until
\* the activation is durable.
Forget(m) ==
    /\ forgot < MaxForget
    /\ m \in Current /\ m \notin dead
    \* While an owner holds the set in memory or runs a handover of it,
    \* `Told` holds and `Activate` stays enabled whatever was lost, so the
    \* check leaves those cases out to keep its state space small.
    /\ ~ Published /\ Running = {}
    /\ phase[m] = "active" /\ ~ durable[m]
    /\ gen' = [gen EXCEPT ![m] = prev[m][1]]
    /\ phase' = [phase EXCEPT ![m] = prev[m][2]]
    /\ reg' = [reg EXCEPT ![m] = prev[m][3]]
    /\ succ' = [succ EXCEPT ![m] = prev[m][4]]
    /\ boot' = [boot EXCEPT ![m] = << gen[m], reg[m] >>]
    /\ durable' = [durable EXCEPT ![m] = TRUE]
    /\ forgot' = forgot + 1
    /\ UNCHANGED <<sets, ho, pub, lost, ops, boots, done, dead, prev>>

-----------------------------------------------------------------------------
\* The fault: machine m stops for good, whatever it held (crash-stop, MMP
\* §2.1, and rule 1 of #1766: a lost store never runs again under its id).
\* It leaves a majority of whole copies of the set in force (rule 2: the
\* matchmaker shard keeps a majority of whole copies). A member of a running
\* target can stop too; an owner whose target lost its majority starts
\* again (rule (a)).
Crash(m) ==
    /\ lost < MaxLost
    /\ m \notin dead
    /\ IF Keep = "whole"
       THEN LET after == {n \in Current : n # m /\ Whole(n)} IN
            \E Q \in Majorities(Current) : Q \subseteq after
       ELSE Booked(dead \cup {m})
    /\ dead' = dead \cup {m}
    /\ gen' = [gen EXCEPT ![m] = -1]
    /\ phase' = [phase EXCEPT ![m] = "none"]
    /\ reg' = [reg EXCEPT ![m] = FALSE]
    /\ boot' = [boot EXCEPT ![m] = None]
    /\ succ' = [succ EXCEPT ![m] = -1]
    /\ durable' = [durable EXCEPT ![m] = TRUE]
    /\ lost' = lost + 1
    /\ UNCHANGED <<sets, ho, pub, ops, boots, done, prev, forgot>>
    \* The fault keeps a party that knows the set in force on disk while a
    \* member does not serve it (`Recorded`): a machine that stops for good
    \* takes what it knows with it, an owner forgets at a reboot, and when no
    \* party is left (the frozen majority of the set before stopped, and the
    \* owner rebooted before any `Chosen`), no rule can tell a bootstrap that
    \* was chosen from one that was not. This is a duty of the fault engine
    \* (#1770 (journal-sim matchmaker faults)): the simulations stop no
    \* matchmaker for good today.
    /\ Healed' \/ Recorded'

-----------------------------------------------------------------------------

Next ==
    \/ Register
    \/ \E o \in Owners : \/ \E T \in SUBSET Pool : Operator(o, T)
                         \/ Owner(o)
                         \/ Reboot(o)
    \/ \E m \in Pool : Freeze(m) \/ FreezeBefore(m) \/ ActivateBefore(m)
                       \/ Bootstrap(m) \/ Resend(m)
                       \/ Activate(m) \/ Persist(m) \/ LearnSucc(m) \/ Crash(m) \/ Forget(m)
    \/ Decide

Spec == Init /\ [][Next]_vars

\* The steps that the system takes with nobody watching are fair: the owners
\* act, the handover runs to its end, a bootstrap and a `Chosen` reach each
\* member. The operator, the client, the reboots and the faults are not.
LiveSpec ==
    /\ Spec
    /\ \A o \in Owners : WF_vars(Owner(o))
    /\ \A m \in Pool : WF_vars(Freeze(m)) /\ WF_vars(FreezeBefore(m))
                       /\ WF_vars(ActivateBefore(m))
                       /\ WF_vars(Bootstrap(m))
                       /\ WF_vars(Resend(m)) /\ WF_vars(Activate(m))
                       /\ WF_vars(Persist(m)) /\ WF_vars(LearnSucc(m))
    /\ WF_vars(Decide)

-----------------------------------------------------------------------------
(* The properties. *)

TypeOK ==
    /\ gen \in [Pool -> -1..MaxGen]
    /\ phase \in [Pool -> {"none", "active", "frozen"}]
    /\ reg \in [Pool -> BOOLEAN]
    /\ lost \in 0..MaxLost
    /\ ops \in 0..MaxOps
    /\ boots \in 0..MaxBoots
    /\ dead \subseteq Pool
    /\ succ \in [Pool -> -1..MaxGen]
    /\ durable \in [Pool -> BOOLEAN]
    /\ forgot \in 0..MaxForget

\* A completed registration stays in every serving majority of the set in
\* force (MMP Appendix B), across each handover.
RegistrationCarried ==
    done =>
        \A Q \in Majorities(Current) :
            (\A m \in Q : Serves(m)) => \E m \in Q : reg[m]

\* The set in force always keeps a majority that serves it, will, or froze
\* it: the faults stay inside what a handover can heal.
MajorityKept ==
    \E Q \in Majorities(Current) : \A m \in Q : Alive(m)

\* After the faults, the reboots and the operator stop, every member of the
\* set in force serves it, for good.
Heals == <>[] Healed

\* With no spare left, a majority of the set in force serves, for good: the
\* hold `NoSpareMatchmaker` never leaves a stopped set. The simulations never
\* reach this hold (the fault engine never takes more matchmakers than the
\* spares can replace); the model checks it as a fallback outside that budget.
Serving == <>[] (\E Q \in Majorities(Current) : \A m \in Q : Serves(m))

\* Not a real invariant. TLC must find a trace: a member of the set in force
\* is stuck (the case that rule (b) heals).
NoStuck == \A m \in Current : ~ Stuck(m)
\* Not a real invariant: an owner hands the set in force over to itself.
NoSelfStart == \A o \in Owners : ho[o] # Current
\* Not a real invariant: every member of the set in force lost its
\* activation, no owner holds the set, and only a member of the set before
\* that recorded the successor knows it (the case that the publication of
\* the successor heals).
NoForgotten ==
    ~ /\ InForce > 0
      /\ \A m \in Current : ~ Serves(m) /\ boot[m][1] = InForce
      /\ ~ Published
      /\ \E n \in Set(InForce - 1) : succ[n] = InForce /\ n \notin Current
\* Not a real invariant: a member of the set in force stopped for good, and
\* a live member holds no bootstrap and does not serve (the case of #1841:
\* only a bootstrap built again lets the set reach a majority).
NoRebuildNeeded ==
    ~ /\ InForce > 0
      /\ Current \cap dead # {}
      /\ \E n \in Current : n \notin dead /\ ~ Serves(n) /\ boot[n][1] # InForce
      /\ ~ MajorityServes
\* Not a real invariant: two owners run two targets at one time.
NoTwoOwners == Cardinality({o \in Owners : ho[o] # {}}) < 2
=============================================================================
