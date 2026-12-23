---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: experiment-leader
scenes: "experiment-leader experiment-leader-2"
description: After a leader failure, the paper sees no visible cost of the matchmaking phase.
---

A new leader must run matchmaking *before* its Phase 1, and no leader serves the clients during
that time. Is this additional round trip a problem?

The machines and the clients are the same as in the first experiment. Each run is 20 seconds,
and the leader fails at second 7.

<div data-scene="experiment-leader"><p class="aside">The animation needs JavaScript.</p></div>

**After a leader failure, the wait for the election dominates; the additional round trip of
matchmaking is negligible.** The throughput is zero while there is no leader. Latency and
throughput are normal again within two seconds after the election.

<div data-scene="experiment-leader-2"><p class="aside">The animation needs JavaScript.</p></div>

The delay of 5 seconds is arbitrary. The paper says that an election can be faster.

| Figure 13 | 1 client | 4 clients | 8 clients |
|---|---|---|---|
| Commands/s before the failure | 4,000 | 12,500 | 16,000 |
| Commands/s at the end | 4,200 | 13,000 | 16,600 |

These figures are approximate, our reading of the plot; the paper gives no table. The plot also draws the
failure near second 8, not 7.

Figure 14 shows Horizontal MultiPaxos in the same test. It has the same form: zero, then a
return. With 4 clients the return takes some seconds more there, and the paper does not discuss
it.

## What the experiment does not isolate

The paper gives no separate time for the matchmaking phase. It concludes from the complete
curve, where one round trip in one availability zone is small beside 5 seconds.

This cost is for a **new** leader. A leader that stays and changes its acceptors [skips Phase 1](../phase-1-bypass/)
for new commands, so [its clients do not wait](../no-stall/).

<aside class="callout" data-tag="In paros">

On a matchmaker deployment, a candidate also runs matchmaking before Phase 1
([`matchmaking.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaking.rs)). The driver sets the election timeout
(`ColocatedNode::set_election_timeout`). This repository has no measurement of either.

</aside>
