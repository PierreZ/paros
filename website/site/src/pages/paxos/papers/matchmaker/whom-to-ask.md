---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: whom-to-ask
scenes: "whom-to-ask"
description: "Phase 1 of a round asks the configurations of the lower rounds, not its own."
---

Paxos uses one configuration for every round. Matchmaker Paxos lets each round have a different
one, and `C0` and `C1` can have no acceptor in common. What must a new round do with the old
acceptors?

<div data-scene="whom-to-ask"><p class="aside">The animation needs JavaScript.</p></div>

**Phase 1 of round `i` must ask every configuration that a round below `i` used, not the
configuration of round `i`.** Phase 2 of round `i` then uses only `Ci`.

The two purposes of Phase 1 do not change:

- It learns a value that an older round possibly chose.
- It makes sure that no older round chooses a value later.

Both concern the **old** acceptors. So a new acceptor needs no copy of the old state: the proposer
brings it the value.

## The open question

Every round can have a different configuration, and other proposers can own the other rounds. A
proposer can start round 0 and then crash, with no message to the proposer of round 1.

So how does the proposer know which configurations to ask? It cannot guess, and one missing
configuration can break safety, as in the first half of the drawing. The paper adds `2f+1` machines
for this task: the **matchmakers**.

<aside class="callout" data-tag="In paros">

Phase 1 waits for the old configurations, with [two differences](../phase-1-every-configuration/). paros also sends `Prepare` to the new configuration, so
that its members learn the ballot before Phase 2 (`Election::targets` in
[`election.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer/election.rs)).

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../one-round/">How does one round of Matchmaker Paxos run?</a></nav>
