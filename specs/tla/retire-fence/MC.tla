--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write. *)
EXTENDS Retire, TLC

\* A shrink from three members to two. With q1 = n, the old configuration
\* needs each of its members, thus it needs the node that leaves.
Shrink == {{"n0", "n1", "n2"}, {"n0", "n1"}}
Boot == {"n0", "n1", "n2"}

Symmetry == Permutations(Matchmakers)

\* Each ballot may have either kind.
AnyKind == [b \in 1..3 |-> "any"]
\* The refusal checks: a shrink, a stale campaign of the old configuration,
\* then a regrow that names the node that left.
RefuseKinds == <<"reconf", "belief", "reconf">>
\* The checks of #1692 (no leader after a check of a named node): a
\* shrink, a reconfiguration that names the node again, then a campaign.
TakeoverKinds == <<"reconf", "reconf", "belief">>
=============================================================================
