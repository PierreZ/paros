---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: scalog-comparison
scenes: "scalog-comparison scalog-comparison-peaks"
description: Scalog makes batches very well, but its replicas are the bottleneck. You must remove every bottleneck, not one.
---

[Scalog](../scalog-method/) is a replicated shared log. It is fast because of an idea near to
batchers and unbatchers. Is this one idea sufficient?

The servers of Scalog are in groups, the *shards*. A *local cut* tells what a server has, and an
*aggregator* collects the local cuts (our reading).

You cannot compare the two directly: Scalog has no state machine replicas. So the authors wrote their
own Scalog and added replicas (section 8.7).

<div data-scene="scalog-comparison"><p class="aside">The animation needs JavaScript.</p></div>

**Scalog makes batches very efficiently, but here the bottleneck is the replicas. You must remove
every bottleneck, not one.**

<div data-scene="scalog-comparison-peaks"><p class="aside">The animation needs JavaScript.</p></div>

The peaks of section 8.7, writes only, with batches, in commands per second:

| System | Machines | Peak |
|---|---|---|
| Scalog, 5 replicas | 17 | about 400,000 |
| Scalog, 2 replicas, 4 proxy replicas | 18 (our count) | about 650,000 |
| Compartmentalized MultiPaxos | 15 | 800,000 |

So the method also works on a part of Scalog. With the split replicas, the paper measures 1.625 times
the throughput with 1.05 times the machines (section 8.7).

The paper counts 17 machines for Scalog. Its list has 6 servers, 1 aggregator and 5 replicas: 12 by
our count. It does not name the other 5.

The test is the one of [section 8.1](../evaluation-setup/): the paper adds clients, and measures the
latency and the throughput. The median latency at each throughput, read from
Figure 36:

| System | Before the peak | At the peak |
|---|---|---|
| Scalog | up to 385,000: 2 to 3 ms | 380,000 to 395,000: 3 to 6.5 ms |
| Scalog, split replicas | up to 610,000: 2 to 3 ms | about 640,000: 3 to 6 ms |
| Compartmentalized MultiPaxos | up to 690,000: less than 2 ms | 750,000 to 790,000: 2 to 5 ms |

## In paros

- paros publishes no measurement of its own, and it does not build Scalog.
