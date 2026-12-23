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

The paper says that the absolute values of S-Paxos are lower, because its S-Paxos code is less
optimized than its other two implementations (section 8.3). One value does not fit this: without
batches, Compartmentalized S-Paxos (180,000) is above Compartmentalized MultiPaxos (about 150,000).

The paper gives no list of machines for these two protocols. For S-Paxos, it also gives no plot.
Figure 30 is the plot of Mencius: there, as in the test of MultiPaxos, the unreplicated system is
the upper limit.

For Mencius with batches, Figure 30 shows about 168,000, less than the "nearly 200,000" of the text.
The median latency at each throughput, read from Figure 30:

| System | Before the peak | At the peak |
|---|---|---|
| Mencius | up to 15,000: less than 4 ms | about 30,000: 8 to 27 ms |
| Compartmentalized Mencius | up to 220,000: about 2 ms or less | about 250,000: 3 to 4 ms |
| Unreplicated | up to 270,000: less than 2 ms | about 290,000: 6 to 10 ms |
| **With batches** | | |
| Mencius | up to 40,000: about 2 ms or less | about 168,000: 22 ms |
| Compartmentalized Mencius | up to 750,000: less than 2 ms | about 845,000: 3 ms |
| Unreplicated | up to 960,000: less than 2 ms | about 1,090,000: 2 ms |

## In paros

- paros does not build Mencius or S-Paxos, and it publishes no measurement of its own.
