---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: when-to-shut-down
scenes: "when-to-shut-down"
description: The old machines may stop when every slot is safe without them and f+1 matchmakers confirmed it.
---

The new acceptors work, and the writes run. When exactly can the old machines shut down?

<div data-scene="when-to-shut-down"><p class="aside">The animation needs JavaScript.</p></div>

**The old machines may stop when every slot satisfies one of the three scenarios, and then `f+1`
matchmakers answered `GarbageB(i)`.** One round uses one configuration for the whole log. So one
slot without a scenario keeps all the old machines necessary.

A machine that is also in the new configuration `Ci` continues, of course (our reading).

Each region of the log has its own scenario:

| Region | Why no old acceptor is necessary | What the leader waits for |
|---|---|---|
| 3, not used | [no value is chosen below round `i`](../gc-nothing-chosen/) | its Phase 1 |
| 2, in progress | [a value is chosen in round `i`](../gc-value-chosen/) | Phase 2 on `Ci` |
| 1, chosen before | [the value is stored on replicas](../gc-value-stored/) | `f+1` replicas, then a Phase 2 quorum of `Ci` |

For Region 1, the paper deploys `2f+1` replicas in place of `f+1`. So `f+1` of them can store
the slots although `f` are down.

The clients do not wait for these steps. Writes run as soon as Phase 2 starts.

Two events do **not** mean that the old machines can stop:

- The new configuration is active.
- The leader sent `GarbageA(i)`, but `f+1` answers did not arrive.

The replicas must keep the log after this. To make the log shorter is a different problem, for
example with snapshots. The paper does not say how an old machine learns that it can stop.

<aside class="callout" data-tag="In paros">

The rule is stricter. Regions 1 and 2 use one rule, close to Scenario 3
([departure M9](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)). Then **every** matchmaker must agree before a removed node stops
(departure M1).

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../proof-gc/">Why is garbage collection safe?</a></nav>
