---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: read-scalability
scenes: "read-scalability read-scalability-batches"
description: With reads only, the throughput grows linearly with the replicas. With writes only, it almost does not grow.
---

The tests before this page have writes only. But Compartmentalized MultiPaxos sends a read to
[one replica](../scale-reads/). How does the throughput grow when the paper adds replicas?

<div data-scene="read-scalability"><p class="aside">The animation needs JavaScript.</p></div>

**The more reads in the load, the higher the throughput, and the more each new replica gives.**

With reads only, 6 replicas and no batches, the paper measures about 650,000 commands per second
(section 8.5). With batches, it measures about 17.5 million. Both grow linearly with the replicas.

<div data-scene="read-scalability-batches"><p class="aside">The animation needs JavaScript.</p></div>

The deployments of section 8.5:

| Item | Value |
|---|---|
| Replicas | 2, 3, 4, 5 and 6 |
| Reads | 0%, 60%, 90%, 100% |
| Proxy leaders, acceptors | the best count for each case |
| Batches | none, or 50 commands |

In the test with batches, the clients make the batches, and there are no batchers or unbatchers.
This is only to use fewer client machines, and the authors say that it does not change the
throughput. The write-only tests did not need this, because their peaks are much lower.

**Weaker reads** ([sequentially](../sequential-reads/) and [eventually](../eventual-reads/)
consistent) need far fewer acceptors. The paper says that their throughput is similar to that of
linearizable reads (section 8.5). But with 90% reads, its plot shows more for eventual reads.

For 6 replicas, no batches, in thousand commands per second, read from Figures 32a
and 34:

| Reads | Linearizable | Sequential | Eventual |
|---|---|---|---|
| 0% | 158 | 148 | 158 |
| 60% | 245 | 262 | 280 |
| 90% | 380 | 420 | 477 |
| 100% | 663 | 687 | 664 |

The 663 is from the plot. The text of the paper says "roughly 650,000" for the same point.

## In paros

- paros publishes no measurement of its own. Its
  [leaderless read](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs)
  is the read of the paper, with
  [additions](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos)
  (D5, D6, D12).
