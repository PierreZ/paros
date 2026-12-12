------------------------------ MODULE Stranded ------------------------------
\* Rule 2 of `paros-controller` (crates/lib/paros-controller/src/rules.rs):
\* the step-down of a leader that nodes stranded above it keep from a GC
\* floor (#1711 (a retire stuck after a matchmaker handover)).
\*
\* A node reports a ballot above the ballot of the leader `L` and does not
\* lead. While its own belief names it, it campaigns, and the campaign ends:
\* it wins, or it hears a configuration that leaves it outside and stops.
\* A node whose belief leaves it outside never campaigns again, so its
\* ballot stays above `L` until a leadership at a higher round reaches it.
\* The members follow `L`, so only an order of the controller opens that
\* round. An election after a step-down opens a round above the ballots
\* it reaches, or below a stranded ballot (a stranded campaign that
\* registered at no matchmaker); rule 2 then orders again.
\*
\* The constant `Rule` is the guard of the step-down:
\*   "belief"   a node above `L` is stranded when it does not lead and its
\*              own belief leaves it outside (the rule of the code);
\*   "outside"  the same, and it is also outside the configuration of `L`
\*              (the control: a member of that configuration whose belief
\*              leaves it outside holds the step-down for ever).
\* `Settles`: after the faults, no node stays above a leader for ever.
\* A step-down changes no promise and no record, so this model judges only
\* liveness; the safety of an election is the matchmaker and node models.
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, MaxRound, Rule

ASSUME Rule \in {"belief", "outside"}

VARIABLES
  leader,  \* the node that leads, or 0 after a step-down
  lb,      \* the ballot of the last leader
  b,       \* the ballot that each node reports
  inC,     \* whether the configuration of the leader names the node
  self     \* whether the node's own belief names it

vars == <<leader, lb, b, inC, self>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Top == Max({b[n] : n \in Nodes} \cup {lb})

Above(n) == n # leader /\ b[n] > lb

Stranded(n) ==
  IF Rule = "belief" THEN ~self[n] ELSE ~self[n] /\ ~inC[n]

TypeOK ==
  /\ leader \in Nodes \cup {0}
  /\ lb \in 0..MaxRound
  /\ b \in [Nodes -> 0..MaxRound]
  /\ inC \in [Nodes -> BOOLEAN]
  /\ self \in [Nodes -> BOOLEAN]

Init ==
  /\ leader \in Nodes
  /\ lb \in 1..2
  /\ b \in [Nodes -> 0..3]
  /\ b[leader] = lb
  /\ inC \in [Nodes -> BOOLEAN]
  /\ self \in [Nodes -> BOOLEAN]
  /\ inC[leader] /\ self[leader]
  \* Each node above the leader campaigns; a stranded node comes from Abandon.
  /\ \A n \in Nodes : (n # leader /\ b[n] > lb) => self[n]

\* A campaign above `L` wins: its node leads at its ballot.
Win(n) ==
  /\ leader # 0 /\ Above(n) /\ self[n]
  /\ leader' = n
  /\ lb' = b[n]
  /\ inC' = [m \in Nodes |-> m = n \/ inC[m]]
  /\ UNCHANGED <<b, self>>

\* A campaign above `L` hears a configuration that leaves its node
\* outside, and stops. The ballot stays.
Abandon(n) ==
  /\ leader # 0 /\ Above(n) /\ self[n]
  /\ self' = [self EXCEPT ![n] = FALSE]
  /\ UNCHANGED <<leader, lb, b, inC>>

\* A member that believes itself outside probes again and hears a belief
\* that names it (#270): it campaigns again, at a round above every
\* ballot. No fairness: a probe may keep the belief that no matchmaker
\* quorum takes. Rounds are bounded, so a member re-probes finitely often.
Reprobe(n) ==
  /\ leader # 0 /\ Above(n) /\ inC[n] /\ ~self[n]
  /\ Top + 1 <= MaxRound
  /\ self' = [self EXCEPT ![n] = TRUE]
  /\ b' = [b EXCEPT ![n] = Top + 1]
  /\ UNCHANGED <<leader, lb, inC>>

\* Rule 2: each node above `L` is stranded, so `L` steps down.
StepDown ==
  /\ leader # 0
  /\ \E n \in Nodes : Above(n)
  /\ \A n \in Nodes : Above(n) => Stranded(n)
  /\ leader' = 0
  /\ UNCHANGED <<lb, b, inC, self>>

\* A member whose belief names it wins an election at a round above the
\* last leader. A round above every ballot reaches each node: each one
\* promises it and learns the configuration.
Elect ==
  /\ leader = 0
  /\ \E m \in Nodes, r \in (lb + 1)..(Top + 1) :
       /\ inC[m] /\ self[m]
       /\ r <= MaxRound
       /\ leader' = m
       /\ lb' = r
       /\ IF r > Top
            THEN /\ b' = [n \in Nodes |-> r]
                 /\ self' = [n \in Nodes |-> inC[n]]
            ELSE /\ b' = [b EXCEPT ![m] = r]
                 /\ UNCHANGED self
       /\ UNCHANGED inC

Next ==
  \/ \E n \in Nodes : Win(n) \/ Abandon(n) \/ Reprobe(n)
  \/ StepDown
  \/ Elect

Spec ==
  /\ Init /\ [][Next]_vars
  /\ \A n \in Nodes : WF_vars(Win(n) \/ Abandon(n))
  /\ WF_vars(StepDown)
  /\ WF_vars(Elect)

Settled == leader # 0 /\ \A n \in Nodes : ~Above(n)

\* After the faults, the journal settles: no node stays above a leader.
Settles == <>Settled

\* Reach: a member of the leader's configuration is stranded above it.
NoMemberStranded ==
  ~(leader # 0 /\ \E n \in Nodes : Above(n) /\ inC[n] /\ ~self[n])
=============================================================================
