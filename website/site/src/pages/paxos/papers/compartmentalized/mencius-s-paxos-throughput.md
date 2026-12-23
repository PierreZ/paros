---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: mencius-s-paxos-throughput
scenes: "mencius-s-paxos-throughput mencius-s-paxos-batches"
description: For Mencius and S-Paxos, the paper measures more than 8 times the throughput without batches, and more than 4 times with them.
---

[Mencius](../mencius-log/) and [S-Paxos](../s-paxos/) already help the leader. Is there still
something to gain? The paper repeats [its write-only test](../evaluation-setup/) on both.

<div data-scene="mencius-s-paxos-throughput"><p class="aside">The animation needs JavaScript.</p></div>

**For both protocols, the paper measures more than 8 times the throughput without batches, and more
than 4 times with batches (sections 8.2 and 8.3).**

<div data-scene="mencius-s-paxos-batches"><p class="aside">The animation needs JavaScript.</p></div>

The peaks of sections 8.2 and 8.3, in commands per second:

| Protocol | Before | After | Gain |
|---|---|---|---|
| Mencius | about 30,000 | about 250,000 | 8.3× |
| with batches | nearly 200,000 | 850,000 | 4.25× |
| S-Paxos | 22,000 | 180,000 | 8.2× |
| with batches | 180,000 | 750,000 | 4.16× |

Look at the "before" values. In the same test, MultiPaxos has about 25,000 without batches (section
8.1). Mencius and S-Paxos each remove one bottleneck, and their peaks are near that value.

Our reading: the large gain comes only when all the bottlenecks go.

The S-Paxos values are lower than the others. The authors give the reason: their S-Paxos code is not
as optimized as their other two implementations.

The paper gives no list of machines for these two protocols. For S-Paxos, it also gives no plot.
Figure 30 is the plot of Mencius: there, as in the test of MultiPaxos, the unreplicated system is
the upper limit.

## In paros

- paros does not build Mencius or S-Paxos, and it publishes no measurement of its own.
