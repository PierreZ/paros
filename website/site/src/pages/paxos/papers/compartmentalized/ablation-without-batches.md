---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: ablation-without-batches
scenes: "ablation-without-batches ablation-bottleneck-moves"
description: The paper adds one step at a time and measures the peak. When one bottleneck goes, another one appears.
---

How much does each step of the method give? You cannot measure one step alone, because a step helps
only if its component is the bottleneck.

So the paper does an ablation study. It starts from MultiPaxos and adds the steps in the order in
which the bottlenecks appear. It measures the peak after each one.

<div data-scene="ablation-without-batches"><p class="aside">The animation needs JavaScript.</p></div>

**When one bottleneck goes, another component becomes the bottleneck.**

<div data-scene="ablation-bottleneck-moves"><p class="aside">The animation needs JavaScript.</p></div>

The values of the text of section 8.4, in commands per second (`f = 1`, writes only, no batches):

| Deployment | Peak | Then the limit is |
|---|---|---|
| MultiPaxos | about 25,000 | the leader |
| the roles split | about 70,000 | proxy leaders |
| 7 proxy leaders | about 135,000 | replicas |
| 3 replicas | no increase | proxy leaders |
| 9 proxy leaders | about 150,000 (plot) | proxy leaders |
| 10 proxy leaders | about 150,000 | the leader |

The split deployment has the minimum of each role: 2 proposers, 2 proxy leaders, 3 acceptors and 2
replicas.

The text and the plot of the paper differ a little. Figure 31a shows about 141,000 with the third
replica, about 150,000 with 9 proxy leaders, and about 160,000 at the end.

The third replica gives nothing at first. Each proxy leader sends each command to all the replicas,
so a new replica gives the proxy leaders more work.

**The acceptors** are never the bottleneck in this test, so more acceptors do not help. This is true only because the load has no reads. With reads, more acceptors are critical for a
high throughput.

## In paros

- paros publishes no measurement of its own. All the results on this page are from the paper.
